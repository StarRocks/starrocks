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

package com.starrocks.sql.optimizer.rule.transformation;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Pair;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveUtils;
import com.starrocks.planner.PartitionPruner;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.ExpressionAnalyzer;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.OperatorFunctionChecker;
import com.starrocks.sql.optimizer.operator.scalar.PredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.rewrite.PartitionExpressionEvaluator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriter;
import com.starrocks.sql.optimizer.transformer.SqlToScalarOperatorTranslator;
import com.starrocks.sql.plan.ScalarOperatorToExpr;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

public class ListPartitionPruner implements PartitionPruner {
    private static final Logger LOG = LogManager.getLogger(ListPartitionPruner.class);

    // example:
    // partition keys                    partition id
    // date_col=2021-01-01/int_col=0     0
    // date_col=2021-01-01/int_col=1     1
    // date_col=2021-01-01/int_col=2     2
    // date_col=2021-01-02/int_col=0     3
    // date_col=2021-01-02/int_col=null  4
    // date_col=null/int_col=1           5

    // partitionColumnName -> (LiteralExpr -> partitionIds)
    // no null partitions in this map
    //
    // "date_col" -> (2021-01-01 -> set(0,1,2),
    //                2021-01-02 -> set(3,4))
    // "int_col"  -> (0 -> set(0,3),
    //                1 -> set(1,5),
    //                2 -> set(2))

    private final Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap;
    // Store partitions with null partition values separately
    // partitionColumnName -> null partitionIds
    //
    // "date_col" -> set(5)
    // "int_col"  -> set(4)
    private final Map<ColumnRefOperator, Set<Long>> columnToNullPartitions;
    private final List<ScalarOperator> partitionConjuncts;
    // Conjuncts that not eval in partition pruner, and will be sent to backend.
    private final List<ScalarOperator> noEvalConjuncts = Lists.newArrayList();
    // Partition expression conjuncts (also in noEvalConjuncts) that fold to a definite result on every candidate
    // partition, so the selected partitions hold exactly the rows that satisfy them.
    private final List<ScalarOperator> fullyAppliedExpressionConjuncts = Lists.newArrayList();
    // Partition conjuncts that narrowed the selected partitions only in part: they removed some partitions but kept
    // others whose rows may not satisfy them, so the selected partitions are a superset of theirs.
    private final List<ScalarOperator> inexactPruningConjuncts = Lists.newArrayList();
    // Whether the conjuncts the pruner applied exactly alone keep the selected partitions: the others (inexact ones
    // and ranges derived only to prune) removed none they keep.
    private boolean keptByExactConjuncts = true;

    private final Set<Long> allPartitions;
    private final List<ColumnRefOperator> partitionColumnRefs;
    private final List<Long> specifyPartitionIds;
    private final ListPartitionInfo listPartitionInfo;

    private boolean deduceExtraConjuncts = false;
    // see enablePartitionExpressionPruning
    private boolean partitionExpressionPruning = false;
    private LogicalScanOperator scanOperator;

    public ListPartitionPruner(
            Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap,
            Map<ColumnRefOperator, Set<Long>> columnToNullPartitions,
            List<ScalarOperator> partitionConjuncts, List<Long> specifyPartitionIds) {
        this(columnToPartitionValuesMap, columnToNullPartitions, partitionConjuncts, specifyPartitionIds, null);
    }

    public ListPartitionPruner(
            Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap,
            Map<ColumnRefOperator, Set<Long>> columnToNullPartitions,
            List<ScalarOperator> partitionConjuncts, List<Long> specifyPartitionIds,
            ListPartitionInfo listPartitionInfo) {
        this.columnToPartitionValuesMap = columnToPartitionValuesMap;
        this.columnToNullPartitions = columnToNullPartitions;
        this.partitionConjuncts = partitionConjuncts;
        this.allPartitions = getAllPartitions();
        this.partitionColumnRefs = getPartitionColumnRefs();
        this.specifyPartitionIds = specifyPartitionIds;
        this.listPartitionInfo = listPartitionInfo;
    }

    private Set<Long> getAllPartitions() {
        Set<Long> allPartitions = Sets.newHashSet();
        for (ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValuesMap : columnToPartitionValuesMap.values()) {
            for (Set<Long> partitions : partitionValuesMap.values()) {
                allPartitions.addAll(partitions);
            }
        }
        for (Set<Long> partitions : columnToNullPartitions.values()) {
            allPartitions.addAll(partitions);
        }
        return allPartitions;
    }

    private List<ColumnRefOperator> getPartitionColumnRefs() {
        List<ColumnRefOperator> partitionColumnRefOperators = Lists.newArrayList();
        partitionColumnRefOperators.addAll(columnToPartitionValuesMap.keySet());
        return partitionColumnRefOperators;
    }

    public List<ScalarOperator> getNoEvalConjuncts() {
        return noEvalConjuncts;
    }

    public List<ScalarOperator> getPartitionConjuncts() {
        return partitionConjuncts;
    }

    /**
     * The partition expression conjuncts the pruning applied exactly: each one folds to a definite true or false on
     * every partition it was evaluated on, so no partition was kept for an indeterminate result (a NULL or unbound
     * value, a multi-value partition, a fold failure). They stay in {@link #getNoEvalConjuncts()} all the same.
     */
    public List<ScalarOperator> getFullyAppliedExpressionConjuncts() {
        return fullyAppliedExpressionConjuncts;
    }

    /**
     * The partition conjuncts that narrowed the selected partitions without applying exactly: each one was evaluated
     * on the partition values and removed partitions, but kept some it could not decide (an OR with a branch it could
     * not evaluate, a value a CAST does not convert, an expression that does not fold on every partition, or
     * {@code CAST(col AS t) IS NOT NULL}, which keeps a partition whose value the cast turns into NULL). The selected
     * partitions then hold a superset of their rows, which is not the rows of any conjunct of the predicate.
     */
    public List<ScalarOperator> getInexactPruningConjuncts() {
        return inexactPruningConjuncts;
    }

    /**
     * Whether the partition conjuncts the pruner applied exactly, other than ranges the optimizer derived only to prune
     * ({@link ScalarOperator#isFromPredicateRangeDerive()}), alone keep the selected partitions: every other conjunct
     * (an inexact one, see {@link #getInexactPruningConjuncts()}, or a derived range) removed no partition they keep.
     * The selected partitions are then those of the exact conjuncts, whatever the others are.
     */
    public boolean isKeptByExactConjuncts() {
        return keptByExactConjuncts;
    }

    /**
     * Return a list of partitions left after applying the conjuncts on partition columns.
     * Null is returned if all partitions.
     * An empty set is returned if no match partitions.
     */
    @Override
    public List<Long> prune() throws AnalysisException {
        Preconditions.checkNotNull(columnToPartitionValuesMap);
        Preconditions.checkNotNull(columnToNullPartitions);
        Preconditions.checkArgument(columnToPartitionValuesMap.size() == columnToNullPartitions.size());
        Preconditions.checkNotNull(partitionConjuncts);
        if (columnToPartitionValuesMap.isEmpty()) {
            // no partition columns, notEvalConjuncts is same with conjuncts
            noEvalConjuncts.addAll(partitionConjuncts);
            return null;
        }

        deduceExtraConjuncts();

        if (partitionConjuncts.isEmpty()) {
            // no conjuncts, notEvalConjuncts is empty
            return specifyPartitionIds;
        }

        List<ConjunctPruning> pruning = partitionConjuncts.stream().map(ConjunctPruning::new).toList();
        Set<Long> valueMatches = pruneByPartitionValues(pruning);
        Set<Long> matches = partitionExpressionPruning ? pruneByPartitionExpressions(pruning, valueMatches)
                : valueMatches;
        decideExpressionUses(pruning, matches);
        collectConjunctUses(pruning);
        keptByExactConjuncts = keptByExactConjuncts(pruning, valueMatches);

        // Null represents the full set. If a partition is specified,
        // the intersection of the full set and the specified partition is the specified partition.
        // If a match is found, the intersection data is taken.
        // If no partition is specified, the match result will be taken
        if (matches == null) {
            if (CollectionUtils.isNotEmpty(specifyPartitionIds)) {
                return specifyPartitionIds;
            } else {
                return null;
            }
        } else {
            if (CollectionUtils.isNotEmpty(specifyPartitionIds)) {
                // intersect
                return specifyPartitionIds.stream().filter(matches::contains).collect(Collectors.toList());
            } else {
                return new ArrayList<>(matches);
            }
        }
    }

    /**
     * How the pruning used a partition conjunct. This alone decides whether the backend still evaluates the conjunct
     * ({@link #getNoEvalConjuncts()}), and how the statistics take it ({@link #getFullyAppliedExpressionConjuncts()},
     * {@link #getInexactPruningConjuncts()}: the two INEXACT uses).
     */
    private enum ConjunctUse {
        // references a column that is not a partition column
        NOT_ON_PARTITION_COLUMNS(true, false),
        // decided on the partition values of every partition (see ValueEvaluation#exact): the backend need not
        // evaluate it
        PARTITION_VALUES_EXACT(false, false),
        // evaluated on the partition values, keeping some partitions it could not decide
        PARTITION_VALUES_INEXACT(true, false),
        // folded per partition to a definite result on every selected partition
        PARTITION_EXPRESSION_EXACT(true, true),
        // folded per partition, keeping some selected partitions it could not decide
        PARTITION_EXPRESSION_INEXACT(true, false),
        // not evaluated on the partitions
        NOT_EVALUATED(true, false);

        private final boolean evaluatedByBackend;
        private final boolean fullyAppliedExpression;

        ConjunctUse(boolean evaluatedByBackend, boolean fullyAppliedExpression) {
            this.evaluatedByBackend = evaluatedByBackend;
            this.fullyAppliedExpression = fullyAppliedExpression;
        }
    }

    // What the pruning found out about one partition conjunct.
    private static final class ConjunctPruning {
        private final ScalarOperator conjunct;
        private ConjunctUse use = ConjunctUse.NOT_EVALUATED;
        // the partitions the partition values keep for it; null when it was not evaluated on them
        private Set<Long> valueMatches;
        // the candidate partitions its partition expression folded to no definite result; null when it was not folded
        private Set<Long> undecided;
        // whether folding its partition expression removed a candidate partition
        private boolean expressionPruned;

        private ConjunctPruning(ScalarOperator conjunct) {
            this.conjunct = conjunct;
        }
    }

    /**
     * Step 1: evaluates every conjunct on the partition columns on the partition value maps, and returns the partitions
     * they keep together (null: all).
     */
    private Set<Long> pruneByPartitionValues(List<ConjunctPruning> pruning) {
        Set<Long> matches = null;
        for (ConjunctPruning conjunctPruning : pruning) {
            ScalarOperator operator = conjunctPruning.conjunct;
            if (!partitionColumnRefs.containsAll(Utils.extractColumnRef(operator))) {
                conjunctPruning.use = ConjunctUse.NOT_ON_PARTITION_COLUMNS;
                continue;
            }
            ValueEvaluation evaluation = evalPartitionPruneFilter(operator);
            LOG.debug("prune by expr: {}, partitions: {}", operator.toString(), evaluation.partitions());
            if (evaluation.partitions() == null) {
                continue;
            }
            conjunctPruning.valueMatches = evaluation.partitions();
            conjunctPruning.use = evaluation.exact() ? ConjunctUse.PARTITION_VALUES_EXACT
                    : ConjunctUse.PARTITION_VALUES_INEXACT;
            if (matches == null) {
                matches = Sets.newHashSet(evaluation.partitions());
            } else {
                matches.retainAll(evaluation.partitions());
            }
        }
        return matches;
    }

    /**
     * Step 2: folds each conjunct the partition values could not evaluate per partition, over the partitions kept so
     * far, and returns the partitions kept then (null: all).
     */
    private Set<Long> pruneByPartitionExpressions(List<ConjunctPruning> pruning, Set<Long> matches) {
        for (ConjunctPruning conjunctPruning : pruning) {
            if (conjunctPruning.use != ConjunctUse.NOT_EVALUATED) {
                continue;
            }
            if (matches != null && matches.isEmpty()) {
                break;
            }
            Collection<Long> candidates = matches == null ? allPartitions : matches;
            int candidateCount = candidates.size();
            Set<Long> undecided = new HashSet<>();
            Set<Long> expressionMatches = evalPartitionExpression(conjunctPruning.conjunct, candidates, undecided);
            if (expressionMatches != null) {
                matches = expressionMatches;
                conjunctPruning.undecided = undecided;
                conjunctPruning.expressionPruned = expressionMatches.size() < candidateCount;
            }
        }
        return matches;
    }

    /**
     * Step 3: whether a folded partition expression applied exactly is decided on the partitions finally selected: a
     * partition one conjunct cannot decide (a NULL value, say) does not make it inexact when another conjunct removes
     * that partition, in whichever order.
     */
    private void decideExpressionUses(List<ConjunctPruning> pruning, Set<Long> selected) {
        for (ConjunctPruning conjunctPruning : pruning) {
            if (conjunctPruning.undecided == null) {
                continue;
            }
            boolean exact = conjunctPruning.undecided.stream()
                    .noneMatch(id -> selected.contains(id)
                            && (CollectionUtils.isEmpty(specifyPartitionIds) || specifyPartitionIds.contains(id)));
            conjunctPruning.use = exact ? ConjunctUse.PARTITION_EXPRESSION_EXACT
                    : ConjunctUse.PARTITION_EXPRESSION_INEXACT;
        }
    }

    private void collectConjunctUses(List<ConjunctPruning> pruning) {
        for (ConjunctPruning conjunctPruning : pruning) {
            if (conjunctPruning.use.evaluatedByBackend) {
                noEvalConjuncts.add(conjunctPruning.conjunct);
            }
            if (conjunctPruning.use.fullyAppliedExpression) {
                fullyAppliedExpressionConjuncts.add(conjunctPruning.conjunct);
            }
        }
        // the conjuncts of the partition values first, then the partition expressions, in the order they ran
        for (ConjunctUse use : List.of(ConjunctUse.PARTITION_VALUES_INEXACT,
                ConjunctUse.PARTITION_EXPRESSION_INEXACT)) {
            for (ConjunctPruning conjunctPruning : pruning) {
                if (conjunctPruning.use == use) {
                    inexactPruningConjuncts.add(conjunctPruning.conjunct);
                }
            }
        }
    }

    /**
     * See {@link #isKeptByExactConjuncts()}. On the partition values: the exact conjuncts that were not derived only to
     * prune keep the partitions all of them keep together. Then no folded partition expression that is inexact or
     * derived only to prune removed a partition.
     */
    private boolean keptByExactConjuncts(List<ConjunctPruning> pruning, Set<Long> valueMatches) {
        Set<Long> exactMatches = null;
        for (ConjunctPruning conjunctPruning : pruning) {
            if (conjunctPruning.use == ConjunctUse.PARTITION_VALUES_EXACT
                    && !conjunctPruning.conjunct.isFromPredicateRangeDerive()) {
                if (exactMatches == null) {
                    exactMatches = Sets.newHashSet(conjunctPruning.valueMatches);
                } else {
                    exactMatches.retainAll(conjunctPruning.valueMatches);
                }
            }
        }
        if (!(exactMatches == null ? allPartitions : exactMatches)
                .equals(valueMatches == null ? allPartitions : valueMatches)) {
            return false;
        }
        return pruning.stream().noneMatch(conjunctPruning -> conjunctPruning.expressionPruned
                && (conjunctPruning.use == ConjunctUse.PARTITION_EXPRESSION_INEXACT
                || conjunctPruning.conjunct.isFromPredicateRangeDerive()));
    }

    /**
     * TODO: support more cases
     * Only some simple conjuncts can be pruned
     */
    public static boolean canPruneWithConjunct(ScalarOperator conjunct) {
        if (!(conjunct instanceof CompoundPredicateOperator) && containsUnevaluableCast(conjunct)) {
            return false;
        }
        if (conjunct instanceof BinaryPredicateOperator) {
            BinaryPredicateOperator bop = conjunct.cast();
            return bop.getBinaryType().isEqualOrRange() && evaluateConstant(bop.getChild(1)) != null;
        } else if (conjunct instanceof InPredicateOperator) {
            InPredicateOperator inOp = conjunct.cast();
            return !inOp.isNotIn() && inOp.getChildren().stream().skip(1).allMatch(ScalarOperator::isConstant);
        } else if (conjunct instanceof IsNullPredicateOperator) {
            // CAST(col AS t) IS NULL does not prune (see evalIsNullPredicate), so it must stay in the estimate
            IsNullPredicateOperator isNull = conjunct.cast();
            return isNull.isNotNull() || isNull.getChild(0).isColumnRef();
        } else if (conjunct instanceof CompoundPredicateOperator) {
            CompoundPredicateOperator cop = conjunct.cast();
            // all children should be pruneable
            if (cop.getChildren().stream().anyMatch(conj -> !canPruneWithConjunct(conj))) {
                return false;
            }
            return true;
        }
        return false;
    }

    /**
     * Can we use this conjunct to deduce extract pruneable-conjuncts
     * Example:
     * - conjunct: dt >= '2024-01-01'
     * - generate-expr: month=date_trunc('MONTH', dt)
     */
    public static List<String> deduceGenerateColumns(LogicalScanOperator scanOperator) {
        List<String> partitionColumnNames = scanOperator.getTable().getPartitionColumnNames();
        if (CollectionUtils.isEmpty(partitionColumnNames)) {
            return Lists.newArrayList();
        }
        List<String> result = Lists.newArrayList(partitionColumnNames);

        Function<SlotRef, ColumnRefOperator> slotRefResolver = (slot) -> {
            return scanOperator.getColumnNameToColRefMap().get(slot.getColumnName());
        };
        Consumer<SlotRef> slotRefConsumer = (slot) -> {
            ColumnRefOperator ref = scanOperator.getColumnNameToColRefMap().get(slot.getColumnName());
            slot.setType(ref.getType());
        };
        for (String partitionColumn : partitionColumnNames) {
            Column column = scanOperator.getTable().getColumn(partitionColumn);
            if (column != null && column.isGeneratedColumn()) {
                Expr generatedExpr = column.getGeneratedColumnExpr(scanOperator.getTable().getBaseSchema());
                ExpressionAnalyzer.analyzeExpressionResolveSlot(generatedExpr, ConnectContext.get(), slotRefConsumer);
                ScalarOperator call =
                        SqlToScalarOperatorTranslator.translateWithSlotRef(generatedExpr, slotRefResolver);

                if (call instanceof CallOperator &&
                        OperatorFunctionChecker.onlyContainIncreasingFunctions((CallOperator) call).first) {
                    List<ColumnRefOperator> columnRefOperatorList = Utils.extractColumnRef(call);
                    for (ColumnRefOperator ref : columnRefOperatorList) {
                        result.add(ref.getName());
                    }
                }
            }
        }

        return result;
    }

    public void prepareDeduceExtraConjuncts(LogicalScanOperator scanOperator) {
        this.deduceExtraConjuncts = true;
        this.scanOperator = scanOperator;
    }

    /**
     * Also prune with conjuncts on partition columns that the value-map evaluation cannot handle, e.g.
     * {@code concat(y, m, d) = '20260901'} or {@code p1 + p2 = 3}, by folding them per partition (see
     * {@link PartitionExpressionEvaluator}). Such a conjunct still goes to noEvalConjuncts.
     */
    public void enablePartitionExpressionPruning() {
        this.partitionExpressionPruning = true;
    }

    public void setScanOperator(LogicalScanOperator scanOperator) {
        this.scanOperator = scanOperator;
    }

    // Infer equivalent partitions columns based on the partition-conjuncts.
    // Suppose the query has an expression c1 >= '2024-01-02', and the table is partitioned by
    // a GeneratedColumn c3=date_trunc('month', c1), so we can infer the expression:
    // c3 >= date_trunc('month', '2024-01-02')
    // This optimization is only applied to the case that the table's partition column is actually a GeneratedColumn
    // which is monotonic function
    private void deduceExtraConjuncts() {
        if (!deduceExtraConjuncts) {
            return;
        }
        Function<SlotRef, ColumnRefOperator> slotRefResolver = (slot) -> {
            return scanOperator.getColumnNameToColRefMap().get(slot.getColumnName());
        };
        // The GeneratedColumn doesn't have the correct type info, let's help it
        Consumer<SlotRef> slotRefConsumer = (slot) -> {
            ColumnRefOperator ref = scanOperator.getColumnNameToColRefMap().get(slot.getColumnName());
            slot.setType(ref.getType());
        };

        // Build a map of c1 -> c3, in which c3=fn(c1)
        Map<ColumnRefOperator, Pair<ColumnRefOperator, ScalarOperator>> refedGeneratedColumnMap = Maps.newHashMap();
        for (ColumnRefOperator partitionColumn : partitionColumnRefs) {
            Column column = scanOperator.getTable().getColumn(partitionColumn.getName());
            if (column != null && column.isGeneratedColumn()) {
                Expr generatedExpr = column.getGeneratedColumnExpr(scanOperator.getTable().getBaseSchema());
                ExpressionAnalyzer.analyzeExpressionResolveSlot(generatedExpr, ConnectContext.get(), slotRefConsumer);
                ScalarOperator call =
                        SqlToScalarOperatorTranslator.translateWithSlotRef(generatedExpr, slotRefResolver);

                if (call instanceof CallOperator) {
                    List<ColumnRefOperator> columnRefOperatorList = Utils.extractColumnRef(call);

                    for (ColumnRefOperator ref : columnRefOperatorList) {
                        refedGeneratedColumnMap.put(ref, Pair.create(partitionColumn, call));
                    }
                }
            }
        }

        // No GeneratedColumn with partition column
        if (refedGeneratedColumnMap.isEmpty()) {
            return;
        }

        List<ScalarOperator> extraConjuncts = Lists.newArrayList();
        for (ScalarOperator conjunct : partitionConjuncts) {
            List<ColumnRefOperator> columnRefOperatorList = Utils.extractColumnRef(conjunct);
            if (!checkDeduceConjunct(partitionColumnRefs, conjunct, columnRefOperatorList)) {
                continue;
            }

            ColumnRefOperator referenced = columnRefOperatorList.get(0);
            Pair<ColumnRefOperator, ScalarOperator> pair = refedGeneratedColumnMap.get(referenced);
            if (pair == null) {
                // No GeneratedColumn
                continue;
            }
            ColumnRefOperator generatedColumn = pair.first;
            ScalarOperator generatedExpr = pair.second;

            if (conjunct instanceof BinaryPredicateOperator) {
                BinaryPredicateOperator binaryPredicate = (BinaryPredicateOperator) conjunct;
                // Only support fe constant function
                if (!OperatorFunctionChecker.onlyContainFEConstantFunctions((CallOperator) generatedExpr).first) {
                    continue;
                }
                if (!binaryPredicate.getBinaryType().isEqual()) {
                    if (!OperatorFunctionChecker.onlyContainIncreasingFunctions((CallOperator) generatedExpr).first) {
                        // skip non-monotonic function for not equal predicate
                        continue;
                    }
                }
            }

            ScalarOperator result = buildDeducedConjunct(conjunct, generatedExpr, generatedColumn);
            if (result != null) {
                extraConjuncts.add(keepNullPartitions(result, generatedColumn));
            }
        }

        partitionConjuncts.addAll(extraConjuncts);
    }

    /**
     * A deduced conjunct only describes the rows whose partition value is not NULL.
     * <p>
     * The deduction rewrites a predicate on the source column into a predicate on the generated
     * partition column, which is sound only where the generating function is defined. For a row it
     * maps to NULL - for example from_unixtime(ts) of a negative ts, which lands the row in the NULL
     * (default) partition - the source predicate can still be true while the deduced predicate is
     * not, and every comparison against the partition value map drops the NULL partitions
     * (evalBinaryPredicate only ever unions matches out of partitionValueMap). Pruning with the
     * deduced conjunct alone therefore removes partitions that hold matching rows, and the rows are
     * silently missing from the result.
     * <p>
     * OR-ing "generated column IS NULL" keeps exactly those partitions: what the deduced predicate
     * says nothing about, it may not prune. Where the table has no NULL partition the added branch
     * matches nothing and pruning is unchanged.
     */
    private static ScalarOperator keepNullPartitions(ScalarOperator deduced, ColumnRefOperator generatedColumn) {
        return Utils.compoundOr(deduced, new IsNullPredicateOperator(generatedColumn));
    }

    public static boolean checkDeduceConjunct(List<ColumnRefOperator> partitionColumnRefs,
                                              ScalarOperator conjunct, List<ColumnRefOperator> columnRefs) {
        // The conjunct should not contain partition-column
        if (partitionColumnRefs.containsAll(columnRefs)) {
            return false;
        }
        // Only one Column-Ref
        if (columnRefs.size() != 1) {
            return false;
        }
        // Only support predicate
        if (!(conjunct instanceof PredicateOperator)) {
            return false;
        }
        // Left child should be a column-ref
        if (!conjunct.getChild(0).isColumnRef()) {
            return false;
        }

        return true;
    }

    /**
     * Input:
     * - conjunct: c1 >= '2024-01-02'
     * - monoExpr: date_trunc('MONTH', c1)
     * - generatedColumn: c3
     * <p>
     * Deducted result: c3 >= date_trunc('MONTH', '2024-01-02')
     */
    public static ScalarOperator buildDeducedConjunct(ScalarOperator conjunct,
                                                      ScalarOperator monoExpr,
                                                      ColumnRefOperator generatedColumn) {
        ScalarOperatorVisitor<ScalarOperator, Void> visitor = new ScalarOperatorVisitor<>() {

            private ScalarOperator replaceExpr(int index) {
                Map<ColumnRefOperator, ScalarOperator> mapping = Maps.newHashMap();
                ReplaceColumnRefRewriter rewriter = new ReplaceColumnRefRewriter(mapping);
                mapping.put(Utils.extractColumnRef(monoExpr).get(0), conjunct.getChild((index)));
                return rewriter.rewrite(monoExpr);
            }

            @Override
            public ScalarOperator visit(ScalarOperator scalarOperator, Void context) {
                // Not supported
                return null;
            }

            @Override
            public ScalarOperator visitBinaryPredicate(BinaryPredicateOperator operator, Void context) {
                BinaryPredicateOperator result = operator.normalizeNonStrictMonotonic();
                if (result == null) {
                    return null;
                }
                result.setChild(0, generatedColumn);
                result.setChild(1, replaceExpr(1));
                return result;
            }

            @Override
            public ScalarOperator visitInPredicate(InPredicateOperator operator, Void context) {
                // The deduced conjunct may only widen the rows it keeps: c1 IN (a, b) implies
                // f(c1) IN (f(a), f(b)), but c1 NOT IN (a, b) does not imply f(c1) NOT IN (f(a), f(b))
                // unless f is one-to-one. With f = date_trunc('day', c1), '2024-01-02 13:00' is not in
                // ('2024-01-02 12:00'), yet its partition value is, and that partition would be pruned
                // with the row still in it. NOT EQUAL is refused for the same reason in
                // normalizeNonStrictMonotonic().
                if (operator.isNotIn()) {
                    return null;
                }
                ScalarOperator result = operator.clone();
                result.setChild(0, generatedColumn);
                for (int i = 1; i < operator.getChildren().size(); i++) {
                    result.setChild(i, replaceExpr(i));
                }
                return result;
            }

        };
        ScalarOperator result = conjunct.accept(visitor, null);
        if (result == null) {
            return null;
        }

        ScalarOperatorRewriter rewriter = new ScalarOperatorRewriter();
        // implicit cast
        result = rewriter.rewrite(result, ScalarOperatorRewriter.DEFAULT_TYPE_CAST_RULE);
        // fold constant
        result = rewriter.rewrite(result, ScalarOperatorRewriter.FOLD_CONSTANT_RULES);
        return result;
    }


    /**
     * What the partition value maps say about a conjunct: the partitions that may hold a row satisfying it, null when
     * it cannot be evaluated on them, and whether it is exact: decided on every partition, keeping none for a value it
     * could not decide. With one value per partition, an exact conjunct keeps exactly the partitions whose rows satisfy
     * it, so the backend need not evaluate it.
     */
    private record ValueEvaluation(Set<Long> partitions, boolean exact) {
        private static final ValueEvaluation NOT_EVALUATED = new ValueEvaluation(null, false);
    }

    private ValueEvaluation evalPartitionPruneFilter(ScalarOperator operator) {
        // LiteralExprFactory does not implement explicit CHAR(N) truncation, and a cast that turns a DECIMAL past its
        // precision into NULL is followed only on the partition column (see containsUnevaluableCast). Keep these
        // predicates for execution instead of pruning with different values. Compound predicates recurse so an
        // independent AND branch can still prune; an unevaluable OR branch retains all partitions.
        if (!(operator instanceof CompoundPredicateOperator) && containsUnevaluableCast(operator)) {
            return ValueEvaluation.NOT_EVALUATED;
        }
        Set<Long> matches = null;
        boolean exact = true;
        // Partitions whose value cannot be converted for a CAST'ed column are kept, not pruned. Their rows have
        // not been checked against the predicate, so it must also stay for execution (external scans only
        // evaluate noEvalConjuncts at runtime).
        Set<Long> unconverted = Sets.newHashSet();
        if (operator instanceof BinaryPredicateOperator) {
            matches = evalBinaryPredicate((BinaryPredicateOperator) operator, unconverted);
        } else if (operator instanceof InPredicateOperator) {
            matches = evalInPredicate((InPredicateOperator) operator, unconverted);
        } else if (operator instanceof IsNullPredicateOperator isNull) {
            matches = evalIsNullPredicate(isNull);
            // CAST(col AS t) IS NOT NULL prunes only the NULL partitions and keeps those whose value the cast turns
            // into NULL, as CAST('abc' AS INT), so their rows still need the predicate at execution
            exact = !isNull.isNotNull() || isNull.getChild(0).isColumnRef();
        } else if (operator instanceof CompoundPredicateOperator) {
            ValueEvaluation evaluation = evalCompoundPredicate((CompoundPredicateOperator) operator);
            matches = evaluation.partitions();
            exact = evaluation.exact();
        }
        if (matches != null && !unconverted.isEmpty()) {
            matches = Sets.newHashSet(matches);
            matches.addAll(unconverted);
            exact = false;
        }
        return matches == null ? ValueEvaluation.NOT_EVALUATED : new ValueEvaluation(matches, exact);
    }

    /**
     * The partitions among {@code candidates} that may satisfy {@code conjunct}, by folding it once per distinct tuple
     * of the partition values it references; null if it cannot be evaluated this way. A partition is kept unless the
     * conjunct definitely folds to false or NULL for it: a value that does not bind, a NULL value the conjunct does
     * not propagate (see {@link PartitionExpressionEvaluator#propagatesNull}), or a partition with several values for
     * a referenced column keeps it.
     */
    private Set<Long> evalPartitionExpression(ScalarOperator conjunct, Collection<Long> candidates,
                                              Set<Long> undecided) {
        if (containsValueChangingCast(conjunct)
                || !PartitionExpressionEvaluator.isEvaluable(conjunct, columnToPartitionValuesMap::containsKey)
                || !PartitionExpressionEvaluator.isFoldSafe(conjunct)) {
            return null;
        }
        Set<Long> candidateSet = candidates instanceof Set<Long> set ? set : new HashSet<>(candidates);
        List<ColumnRefOperator> refs = conjunct.getColumnRefs().stream().distinct().collect(Collectors.toList());
        Map<Long, ConstantOperator[]> partitionValues = new HashMap<>();
        Set<Long> unbound = Sets.newHashSet();
        for (int i = 0; i < refs.size(); i++) {
            ColumnRefOperator ref = refs.get(i);
            for (Map.Entry<LiteralExpr, Set<Long>> entry : columnToPartitionValuesMap.get(ref).entrySet()) {
                ConstantOperator value = null;
                boolean bound = false;
                for (Long id : entry.getValue()) {
                    if (!candidateSet.contains(id)) {
                        continue;
                    }
                    if (!bound) {
                        value = bindPartitionValue(entry.getKey(), ref.getType());
                        bound = true;
                    }
                    ConstantOperator[] values = partitionValues.computeIfAbsent(id, k -> new ConstantOperator[refs.size()]);
                    if (value == null || values[i] != null) {
                        // not bindable, or a partition with several values (a multi-value list partition)
                        unbound.add(id);
                    }
                    values[i] = value;
                }
            }
            for (Long id : columnToNullPartitions.getOrDefault(ref, Set.of())) {
                if (!candidateSet.contains(id)) {
                    continue;
                }
                ConstantOperator[] values = partitionValues.computeIfAbsent(id, k -> new ConstantOperator[refs.size()]);
                if (values[i] != null) {
                    // NULL next to other values (a multi-value list partition)
                    unbound.add(id);
                }
                values[i] = ConstantOperator.createNull(ref.getType());
            }
        }

        // partition value tuple -> partitions, so the conjunct is folded once per tuple
        Map<List<ConstantOperator>, List<Long>> tupleToPartitions = new HashMap<>();
        Set<Long> tupled = new HashSet<>();
        for (Map.Entry<Long, ConstantOperator[]> entry : partitionValues.entrySet()) {
            ConstantOperator[] values = entry.getValue();
            if (!unbound.contains(entry.getKey()) && Arrays.stream(values).allMatch(v -> v != null)) {
                tupleToPartitions.computeIfAbsent(Arrays.asList(values), k -> new ArrayList<>()).add(entry.getKey());
                tupled.add(entry.getKey());
            }
        }
        // Partitions not in a tuple (unbound values) are kept, undecided. Only the undecided ones are recorded:
        // the sets are kept until every conjunct ran.
        Set<Long> matches = Sets.newHashSet(candidateSet);
        for (Long id : candidateSet) {
            if (!tupled.contains(id)) {
                undecided.add(id);
            }
        }
        Map<ColumnRefOperator, ConstantOperator> binding = new HashMap<>();
        for (Map.Entry<List<ConstantOperator>, List<Long>> entry : tupleToPartitions.entrySet()) {
            for (int i = 0; i < refs.size(); i++) {
                binding.put(refs.get(i), entry.getKey().get(i));
            }
            Boolean result = PartitionExpressionEvaluator.evaluate(conjunct, binding);
            if (result == null) {
                undecided.addAll(entry.getValue());
            } else if (!result) {
                entry.getValue().forEach(matches::remove);
            }
        }
        LOG.debug("prune by partition expression: {}, {} of {} partitions, {} tuples folded", conjunct,
                matches.size(), candidateSet.size(), tupleToPartitions.size());
        return matches;
    }

    // The partition value as a constant of the column's type, or null when it does not convert. A CHAR value with a NUL
    // character is not bound: the backend reads a stored CHAR only up to its first NUL.
    private static ConstantOperator bindPartitionValue(LiteralExpr literal, Type type) {
        if (ExprUtils.IS_NULL_LITERAL.apply(literal)) {
            return null;
        }
        if (type.isChar() && literal.getStringValue().indexOf('\0') >= 0) {
            return null;
        }
        try {
            return PartitionExpressionEvaluator.asType(
                    ConstantOperator.createObject(literal.getRealObjectValue(), literal.getType()), type);
        } catch (RuntimeException e) {
            LOG.debug("partition value {} does not bind as {}", literal, type, e);
            return null;
        }
    }

    // A cast the value maps cannot follow. The explicit cast of the partition column to a DECIMAL on the left of a
    // comparison, IN or IS [NOT] NULL is not one: getCastPartitionValueMap turns a value past the precision into
    // NULL, as the BE does. A FLOAT or DOUBLE is the exception, which the BE rounds by its binary value.
    private static boolean containsUnevaluableCast(ScalarOperator operator) {
        if ((operator instanceof BinaryPredicateOperator || operator instanceof InPredicateOperator
                || operator instanceof IsNullPredicateOperator)
                && operator.getChild(0) instanceof CastOperator cast && cast.getChild(0).isColumnRef()
                && !cast.isTruncatingCharCast() && !cast.getChild(0).getType().isFloatingPointType()) {
            return operator.getChildren().stream().skip(1).anyMatch(ListPartitionPruner::containsValueChangingCast);
        }
        return containsValueChangingCast(operator);
    }

    private static boolean containsValueChangingCast(ScalarOperator operator) {
        if (operator instanceof CastOperator && (((CastOperator) operator).isTruncatingCharCast()
                || ((CastOperator) operator).checksDecimalPrecision())) {
            return true;
        }
        return operator.getChildren().stream().anyMatch(ListPartitionPruner::containsValueChangingCast);
    }

    private boolean isSinglePartitionColumn(ScalarOperator predicate) {
        return isSinglePartitionColumn(predicate, partitionColumnRefs);
    }

    private static boolean isSinglePartitionColumn(ScalarOperator predicate,
                                                   List<ColumnRefOperator> partitionColumnRefs) {
        List<ColumnRefOperator> columnRefOperatorList = Utils.extractColumnRef(predicate);
        if (columnRefOperatorList.size() == 1 && partitionColumnRefs.contains(columnRefOperatorList.get(0))) {
            // such int_part_column + 1 = 11 can't prune partition
            if (predicate.getChild(0).isColumnRef() ||
                    (predicate.getChild(0) instanceof CastOperator &&
                            predicate.getChild(0).getChild(0).isColumnRef())) {
                return true;
            }
        }
        return false;
    }

    private static LiteralExpr castLiteralExpr(LiteralExpr literalExpr, Type type) {
        LiteralExpr result = null;
        String value = literalExpr.getStringValue();
        if (literalExpr.getType().isDate() && type.isNumericType()) {
            value = String.valueOf(literalExpr.getLongValue() / 1000000);
        } else if (literalExpr.getType().isBoolean()) {
            // A BOOLEAN casts to 1/0 at run time, to numbers and strings alike; its text is TRUE/FALSE.
            value = String.valueOf(literalExpr.getLongValue());
        }
        try {
            result = LiteralExprFactory.create(value, type);
        } catch (Exception e) {
            // Expected for values that do not convert; callers keep such partitions or skip pruning.
            LOG.debug("Failed to execute LiteralExprFactory.create", e);
            throw new StarRocksConnectorException("can not cast literal value " + literalExpr.getStringValue() +
                    " to target type " + type.prettyPrint());
        }
        return result;
    }

    public ConcurrentNavigableMap<LiteralExpr, Set<Long>> normalizePartitionValueMap(
            ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueMap) {

        if (scanOperator == null || !scanOperator.getTable().isHiveTable()) {
            return partitionValueMap;
        }
        // Normalizing a key to its own type only changes a DECIMAL (its scale). The keys of a column share its type,
        // so the map of any other column is used as it is: a copy per predicate is costly with many partitions.
        if (partitionValueMap.isEmpty() || !(partitionValueMap.firstKey() instanceof DecimalLiteral)) {
            return partitionValueMap;
        }

        ConcurrentNavigableMap<LiteralExpr, Set<Long>> newMap =
                new ConcurrentSkipListMap<>(partitionValueMap.comparator());

        partitionValueMap.forEach((key, valueSet) -> {
            LiteralExpr newKey = HiveUtils.normalizeKey(key, key.getType());
            newMap.computeIfAbsent(newKey, k -> new HashSet<>()).addAll(valueSet);
        });

        return newMap;
    }    

    // generate new partition value map using cast operator' type.
    // eg. string partition value cast to int
    // string_col = '01'  1
    // string_col = '1'   2
    // string_col = '001' 3
    // will generate new partition value map
    // int_col = 1  [1, 2, 3]
    //
    // A partition value that does not convert ('hello' to double, '1.3' to bigint) is left out of the
    // map and its partitions are added to {@code unconverted}; the caller must keep them. The
    // conversion here parses the value's text as a literal of the target type, which is not what the
    // CAST does at run time (CAST(1.3 AS BIGINT) is 1), so a failure says nothing about the row and
    // only the rows can decide.
    //
    // An explicit cast to a DECIMAL turns a value with more digits than the precision into NULL: such a value is
    // left out of the map and its partitions are added to {@code castToNull}, which the caller takes for NULL
    // partitions. With ERROR_IF_OVERFLOW the cast raises an error instead, so they go to {@code unconverted}.
    private ConcurrentNavigableMap<LiteralExpr, Set<Long>> getCastPartitionValueMap(CastOperator castOperator,
                                            ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueMap,
                                            Set<Long> unconverted, Set<Long> castToNull) {
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> newPartitionValueMap = castOperator.getType().isFloatingPointType()
                ? new ConcurrentSkipListMap<>(ListPartitionPruner::compareFloatingKeys) : new ConcurrentSkipListMap<>();
        Type type = castOperator.getType();
        boolean checksPrecision = type.isDecimalV3() && castOperator.checksDecimalPrecision();
        Set<Long> pastPrecision = checksPrecision && ConstantOperator.isErrorIfOverflow() ? unconverted : castToNull;

        for (Map.Entry<LiteralExpr, Set<Long>> entry : partitionValueMap.entrySet()) {
            LiteralExpr key = entry.getKey();
            LiteralExpr literalExpr;
            try {
                literalExpr = castLiteralExpr(key, castOperator.getType());
            } catch (StarRocksConnectorException e) {
                unconverted.addAll(entry.getValue());
                continue;
            }
            if (checksPrecision && literalExpr instanceof DecimalLiteral decimal
                    && !DecimalLiteral.checkLiteralOverflowInDecimalStyle(decimal.getValue(), (ScalarType) type)) {
                pastPrecision.addAll(entry.getValue());
                continue;
            }
            Set<Long> partitions = newPartitionValueMap.computeIfAbsent(literalExpr, k -> Sets.newHashSet());
            partitions.addAll(entry.getValue());
        }
        return newPartitionValueMap;
    }

    private static int compareFloatingKeys(LiteralExpr left, LiteralExpr right) {
        // SQL equality groups both signs of zero, unlike Double.compare in FloatLiteral.
        if (left instanceof FloatLiteral && right instanceof FloatLiteral &&
                left.getDoubleValue() == right.getDoubleValue()) {
            return 0;
        }
        return left.compareLiteral(right);
    }

    private static ConstantOperator evaluateConstant(ScalarOperator operator) {
        if (operator.isConstantRef()) {
            return (ConstantOperator) operator;
        }
        if (operator instanceof CastOperator && operator.getChild(0).isConstantRef()) {
            ConstantOperator child = (ConstantOperator) operator.getChild(0);
            ScalarOperatorToExpr.FormatterContext formatterContext =
                    new ScalarOperatorToExpr.FormatterContext(new HashMap<>());
            LiteralExpr literal = (LiteralExpr) ScalarOperatorToExpr.buildExecExpression(child, formatterContext);
            try {
                literal = castLiteralExpr(literal, operator.getType());
                return ConstantOperator.createObject(literal.getRealObjectValue(), operator.getType());
            } catch (Exception e) {
                LOG.warn("can not cast literal value " + literal.getStringValue() +
                        " to target type " + operator.getType().prettyPrint());
                return null;
            }
        }
        return null;
    }

    private Set<Long> evalBinaryPredicate(BinaryPredicateOperator binaryPredicate, Set<Long> unconverted) {
        Preconditions.checkNotNull(binaryPredicate);
        ScalarOperator right = binaryPredicate.getChild(1);
        // eval the right child only if it is a constant or cast(constant)
        ConstantOperator rightChild = evaluateConstant(right);
        if (rightChild == null) {
            return null;
        }

        if (!isSinglePartitionColumn(binaryPredicate)) {
            return null;
        }
        ColumnRefOperator leftChild = Utils.extractColumnRef(binaryPredicate).get(0);

        Set<Long> matches = Sets.newHashSet();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueMap = columnToPartitionValuesMap.get(leftChild);
        Set<Long> columnNullPartitions = columnToNullPartitions.get(leftChild);
        if (partitionValueMap != null) {
            partitionValueMap = normalizePartitionValueMap(partitionValueMap);
        }

        Set<Long> castToNull = Sets.newHashSet();
        if (binaryPredicate.getChild(0) instanceof CastOperator && partitionValueMap != null) {
            // partitionValueMap need cast to target type
            partitionValueMap = getCastPartitionValueMap((CastOperator) binaryPredicate.getChild(0),
                    partitionValueMap, unconverted, castToNull);
        }

        if (partitionValueMap == null || columnNullPartitions == null || partitionValueMap.isEmpty()) {
            return null;
        }
        // a value the cast turns into NULL is a NULL to the predicate
        Set<Long> nullPartitions =
                castToNull.isEmpty() ? columnNullPartitions : Sets.union(columnNullPartitions, castToNull);

        ScalarOperatorToExpr.FormatterContext formatterContext =
                new ScalarOperatorToExpr.FormatterContext(new HashMap<>());
        LiteralExpr literal = (LiteralExpr) ScalarOperatorToExpr.buildExecExpression(rightChild, formatterContext);

        BinaryType type = binaryPredicate.getBinaryType();
        switch (type) {
            case EQ:
                // SlotRef = Literal
                if (partitionValueMap.containsKey(literal)) {
                    matches.addAll(partitionValueMap.get(literal));
                }
                return matches;
            case EQ_FOR_NULL:
                // SlotRef <=> Literal
                if (ExprUtils.IS_NULL_LITERAL.apply(literal)) {
                    // null
                    matches.addAll(nullPartitions);
                } else {
                    // same as EQ
                    if (partitionValueMap.containsKey(literal)) {
                        matches.addAll(partitionValueMap.get(literal));
                    }
                }
                return matches;
            case NE:
                // SlotRef != Literal
                matches.addAll(allPartitions);
                // remove NULL-only partitions
                matches.removeIf(id -> nullPartitions.contains(id)
                        && (listPartitionInfo == null || listPartitionInfo.isSingleValuePartition(id)));
                // remove partition matches literal
                if (partitionValueMap.containsKey(literal)) {
                    if (listPartitionInfo == null) {
                        // external table
                        matches.removeAll(partitionValueMap.get(literal));
                    } else {
                        Set<Long> partitionIds = partitionValueMap.get(literal);
                        for (Long id : partitionIds) {
                            if (listPartitionInfo.isSingleValuePartition(id)) {
                                matches.remove(id);
                            }
                        }
                    }
                }
                return matches;
            case LE:
            case LT:
            case GE:
            case GT:
                NavigableMap<LiteralExpr, Set<Long>> rangeValueMap;
                if (type == BinaryType.LE || type == BinaryType.LT) {
                    rangeValueMap = partitionValueMap.headMap(literal, type == BinaryType.LE);
                } else {
                    rangeValueMap = partitionValueMap.tailMap(literal, type == BinaryType.GE);
                }
                for (Set<Long> partitions : rangeValueMap.values()) {
                    if (partitions != null) {
                        matches.addAll(partitions);
                    }
                }
                return matches;
            default:
                break;
        }
        return null;
    }

    private Set<Long> evalInPredicate(InPredicateOperator inPredicate, Set<Long> unconverted) {
        Preconditions.checkNotNull(inPredicate);
        if (!inPredicate.allValuesMatch(ScalarOperator::isConstantRef)) {
            return null;
        }
        if (inPredicate.getChild(0).isConstant()) {
            // If child(0) of the in predicate is a constant expression,
            // then other children of in predicate should not be used as a condition for partition prune.
            // Such as "where  'Hi' in ('Hi', 'hello') and ... "
            return null;
        }

        if (!isSinglePartitionColumn(inPredicate)) {
            return null;
        }
        ColumnRefOperator child = Utils.extractColumnRef(inPredicate).get(0);

        Set<Long> matches = Sets.newHashSet();
        ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueMap = columnToPartitionValuesMap.get(child);
        Set<Long> columnNullPartitions = columnToNullPartitions.get(child);

        if (partitionValueMap != null) {
            partitionValueMap = normalizePartitionValueMap(partitionValueMap);
        }

        Set<Long> castToNull = Sets.newHashSet();
        if (inPredicate.getChild(0) instanceof CastOperator && partitionValueMap != null) {
            // partitionValueMap need cast to target type
            partitionValueMap = getCastPartitionValueMap((CastOperator) inPredicate.getChild(0),
                    partitionValueMap, unconverted, castToNull);
        }

        if (partitionValueMap == null || columnNullPartitions == null || partitionValueMap.isEmpty()) {
            return null;
        }
        // a value the cast turns into NULL is a NULL to the predicate
        Set<Long> nullPartitions =
                castToNull.isEmpty() ? columnNullPartitions : Sets.union(columnNullPartitions, castToNull);

        if (inPredicate.isNotIn()) {
            // Column NOT IN (Literal, ..., Literal)
            // If there is a NullLiteral, return an empty set.
            if (inPredicate.hasAnyNullValues()) {
                return Sets.newHashSet();
            }

            // all partitions but remove NULL-only partitions
            matches.addAll(allPartitions);
            matches.removeIf(id -> nullPartitions.contains(id)
                    && (listPartitionInfo == null || listPartitionInfo.isSingleValuePartition(id)));
        }

        for (int i = 1; i < inPredicate.getChildren().size(); ++i) {
            ScalarOperatorToExpr.FormatterContext formatterContext =
                    new ScalarOperatorToExpr.FormatterContext(new HashMap<>());
            LiteralExpr literal =
                    (LiteralExpr) ScalarOperatorToExpr.buildExecExpression(inPredicate.getChild(i), formatterContext);
            Set<Long> partitions = partitionValueMap.get(literal);
            if (partitions != null) {
                if (inPredicate.isNotIn()) {
                    // external table, one partition column for one partition can only have one value
                    if (listPartitionInfo == null) {
                        matches.removeAll(partitions);
                    } else {
                        // for olap table, if one partition is multi value partition like PARTITION pCalifornia VALUES IN ("Los Angeles","San Francisco","San Diego")
                        // and we have a not in predicate like city not in ("Los Angeles"), it's not safe to remove this partition
                        for (Long id : partitions) {
                            if (listPartitionInfo.isSingleValuePartition(id)) {
                                matches.remove(id);
                            }
                        }
                    }
                } else {
                    matches.addAll(partitions);
                }
            }
        }

        return matches;
    }

    private Set<Long> evalIsNullPredicate(IsNullPredicateOperator isNullPredicate) {
        Preconditions.checkNotNull(isNullPredicate);
        if (!isSinglePartitionColumn(isNullPredicate)) {
            return null;
        }
        // CAST(col AS t) IS NULL also holds for the values the cast turns into NULL, as CAST(bj AS INT), so
        // the NULL partitions are only enough for the bare column. IS NOT NULL keeps a superset either way.
        if (!isNullPredicate.isNotNull() && !isNullPredicate.getChild(0).isColumnRef()) {
            return null;
        }
        ColumnRefOperator child = Utils.extractColumnRef(isNullPredicate).get(0);

        Set<Long> matches = Sets.newHashSet();
        Set<Long> nullPartitions = columnToNullPartitions.get(child);
        if (nullPartitions == null) {
            return null;
        }
        if (isNullPredicate.isNotNull()) {
            // is not null
            matches.addAll(allPartitions);
            // all partitions but remove NULL-only partitions
            matches.removeIf(id -> nullPartitions.contains(id)
                    && (listPartitionInfo == null || listPartitionInfo.isSingleValuePartition(id)));
        } else {
            // is null
            matches.addAll(nullPartitions);
        }
        return matches;
    }

    // Exact when both sides are. An AND with one side not evaluated keeps the partitions of the other, inexact; an OR
    // with one side not evaluated is not evaluated.
    private ValueEvaluation evalCompoundPredicate(CompoundPredicateOperator compoundPredicate) {
        Preconditions.checkNotNull(compoundPredicate);
        if (compoundPredicate.getCompoundType() == CompoundPredicateOperator.CompoundType.NOT) {
            return ValueEvaluation.NOT_EVALUATED;
        }

        ValueEvaluation left = evalPartitionPruneFilter(compoundPredicate.getChild(0));
        Set<Long> lefts = left.partitions();

        ValueEvaluation right = evalPartitionPruneFilter(compoundPredicate.getChild(1));
        Set<Long> rights = right.partitions();

        boolean exact = left.exact() && right.exact();

        if (lefts == null && rights == null) {
            return ValueEvaluation.NOT_EVALUATED;
        }

        if (compoundPredicate.getCompoundType() == CompoundPredicateOperator.CompoundType.AND) {
            if (lefts == null) {
                return new ValueEvaluation(rights, exact);
            } else if (rights == null) {
                return new ValueEvaluation(lefts, exact);
            } else {
                lefts.retainAll(rights);
            }
        } else if (compoundPredicate.getCompoundType() == CompoundPredicateOperator.CompoundType.OR) {
            if (lefts == null || rights == null) {
                return ValueEvaluation.NOT_EVALUATED;
            } else {
                lefts.addAll(rights);
            }
        }
        return new ValueEvaluation(lefts, exact);
    }

    public static void collectOlapTablePartitionValuesMap(
            OlapTable olapTable,
            Set<Long> partitionIds,
            Map<Column, ColumnRefOperator> columnRefOperatorMap,
            Map<ColumnRefOperator, ConcurrentNavigableMap<LiteralExpr, Set<Long>>> columnToPartitionValuesMap,
            Map<ColumnRefOperator, Set<Long>> columnToNullPartitions,
            boolean isStrict) {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (!partitionInfo.isListPartition()) {
            return;
        }
        ListPartitionInfo listPartitionInfo = (ListPartitionInfo) partitionInfo;
        // single item list partition has only one column mapper
        Map<Long, List<LiteralExpr>> literalExprValuesMap = listPartitionInfo.getLiteralExprValues();
        List<Column> partitionColumns = listPartitionInfo.getPartitionColumns(olapTable.getIdToColumn());
        if (!CollectionUtils.sizeIsEmpty(literalExprValuesMap)) {
            Set<Long> nullPartitionIds = new HashSet<>();
            ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueToIds = new ConcurrentSkipListMap<>();
            for (Map.Entry<Long, List<LiteralExpr>> entry : literalExprValuesMap.entrySet()) {
                Long partitionId = entry.getKey();
                if (!partitionIds.contains(partitionId)) {
                    continue;
                }
                List<LiteralExpr> values = entry.getValue();
                if (CollectionUtils.isEmpty(values)) {
                    continue;
                }
                if (values.size() == 1 || !isStrict) {
                    for (LiteralExpr value : values) {
                        // store null partition value seperated from non-null partition values
                        if (value.isConstantNull()) {
                            nullPartitionIds.add(partitionId);
                        } else {
                            putValueMapItem(partitionValueToIds, partitionId, value);
                        }
                    }
                }
            }
            // single item list partition has only one column
            Column column = partitionColumns.get(0);
            ColumnRefOperator columnRefOperator = columnRefOperatorMap.get(column);
            columnToPartitionValuesMap.put(columnRefOperator, partitionValueToIds);
            columnToNullPartitions.put(columnRefOperator, nullPartitionIds);
        }

        // multiItem list partition mapper
        Map<Long, List<List<LiteralExpr>>> multiLiteralExprValues = listPartitionInfo.getMultiLiteralExprValues();
        if (multiLiteralExprValues != null && multiLiteralExprValues.size() > 0) {
            for (int i = 0; i < partitionColumns.size(); i++) {
                ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueToIds = new ConcurrentSkipListMap<>();
                Set<Long> nullPartitionIds = new HashSet<>();
                for (Map.Entry<Long, List<List<LiteralExpr>>> entry : multiLiteralExprValues.entrySet()) {
                    Long partitionId = entry.getKey();
                    if (!partitionIds.contains(partitionId)) {
                        continue;
                    }
                    List<List<LiteralExpr>> multiValues = entry.getValue();
                    if (CollectionUtils.isEmpty(multiValues)) {
                        continue;
                    }
                    if (multiValues.size() == 1 || !isStrict) {
                        for (List<LiteralExpr> values : multiValues) {
                            LiteralExpr value = values.get(i);
                            // store null partition value seperated from non-null partition values
                            if (value.isConstantNull()) {
                                nullPartitionIds.add(partitionId);
                            } else {
                                putValueMapItem(partitionValueToIds, partitionId, value);
                            }
                        }
                    }
                }
                Column column = partitionColumns.get(i);
                ColumnRefOperator columnRefOperator = columnRefOperatorMap.get(column);
                columnToPartitionValuesMap.put(columnRefOperator, partitionValueToIds);
                columnToNullPartitions.put(columnRefOperator, nullPartitionIds);
            }
        }
    }

    private static void putValueMapItem(ConcurrentNavigableMap<LiteralExpr, Set<Long>> partitionValueToIds,
                                        Long partitionId,
                                        LiteralExpr value) {
        partitionValueToIds.computeIfAbsent(value, ignored -> Sets.newHashSet())
                .add(partitionId);
    }
}
