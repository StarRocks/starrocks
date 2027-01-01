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

package com.starrocks.sql.optimizer.rule.join;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.JoinOperator;
import com.starrocks.sql.optimizer.ExpressionContext;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.LogicalProperty;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorBuilderFactory;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalJoinOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rule.Rule;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.StatisticsCalculator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.starrocks.sql.optimizer.statistics.StatisticsCalcUtils.ensureStatistics;

public class ReorderJoinRule extends Rule {
    public ReorderJoinRule() {
        super(RuleType.TF_MULTI_JOIN_ORDER, Pattern.create(OperatorType.PATTERN));
    }

    private void extractRootInnerJoin(OptExpression parent, int childIdx, OptExpression root,
                                      List<Pair<OptExpression, Pair<OptExpression, Integer>>> results,
                                      boolean findNewRoot) {
        Operator operator = root.getOp();
        if (operator instanceof LogicalJoinOperator) {
            // If the user specifies joinHint, then no reorder
            if (!((LogicalJoinOperator) operator).getJoinHint().isEmpty()) {
                return;
            }
            LogicalJoinOperator joinOperator = (LogicalJoinOperator) operator;
            // For A inner join (B inner join C), we only think A is root tree
            if (joinOperator.isInnerOrCrossJoin()) {
                boolean hasProjectRelyOnTwoChildren = MultiJoinNode.hasProjectRelyOnTwoChildren(root);
                // if findNewRoot == true && hasProjectRelyOnTwoChildren
                // like below:
                //      B
                //    /   \
                //   A     C
                //        /  \
                //       D    E
                // if C has project rely on two child, then C is an atom for join tree with B as root,
                // but we still can reorder join tree whose root is C
                if (!findNewRoot || hasProjectRelyOnTwoChildren) {
                    findNewRoot = true;
                    results.add(Pair.create(root, Pair.create(parent, childIdx)));
                }
            } else {
                findNewRoot = false;
            }
        } else {
            findNewRoot = false;
        }

        for (int i = 0; i < root.getInputs().size(); ++i) {
            OptExpression child = root.inputAt(i);
            extractRootInnerJoin(root, i, child, results, findNewRoot);
        }
    }

    Optional<OptExpression> enumerate(JoinOrder reorderAlgorithm, OptimizerContext context, OptExpression innerJoinRoot,
                                      MultiJoinNode multiJoinNode, boolean copyIntoMemo) {
        try (Timer ignore = Tracers.watchScope(Tracers.Module.OPTIMIZER, reorderAlgorithm.getClass().getSimpleName())) {
            reorderAlgorithm.reorder(Lists.newArrayList(multiJoinNode.getAtoms()),
                    multiJoinNode.getPredicates(), multiJoinNode.getExpressionMap());
        }

        List<OptExpression> reorderTopKResult = reorderAlgorithm.getResult();
        LogicalJoinOperator oldRoot = (LogicalJoinOperator) innerJoinRoot.getOp();

        // Set limit to top join if needed
        if (oldRoot.hasLimit()) {
            for (OptExpression joinExpr : reorderTopKResult) {
                joinExpr.getOp().setLimit(oldRoot.getLimit());
            }
        }

        OutputColumnsPrune prune = new OutputColumnsPrune(context);
        for (OptExpression joinExpr : reorderTopKResult) {
            ColumnRefSet outputColumns = new ColumnRefSet();
            Map<ColumnRefOperator, ScalarOperator> projectMap = new HashMap<>();
            if (oldRoot.getProjection() == null) {
                innerJoinRoot.getInputs().forEach(opt -> outputColumns.union(opt.getOutputColumns()));

                projectMap.putAll(outputColumns.getStream()
                        .map(context.getColumnRefFactory()::getColumnRef)
                        .collect(Collectors.toMap(Function.identity(), Function.identity())));
            } else {
                outputColumns.union(oldRoot.getProjection().getOutputColumns());
                projectMap.putAll(oldRoot.getProjection().getColumnRefMap());
            }

            ColumnRefSet newRootInputColumns = new ColumnRefSet();
            joinExpr.getInputs().forEach(opt -> newRootInputColumns.union(opt.getOutputColumns()));
            ColumnRefSet expressionKeys = new ColumnRefSet(new ArrayList<>(multiJoinNode.getExpressionMap().keySet()));
            for (int id : outputColumns.getColumnIds()) {
                // If the ColumnRef contained in the output before reorder does not exist after reorder.
                // Explain that this is an expression that is not referenced by onPredicate,
                // but the upstream node does depend on this input,
                // so we need to restore this expression at this position
                if (!newRootInputColumns.contains(id) && expressionKeys.contains(id)) {
                    ScalarOperator scalarOperator =
                            multiJoinNode.getExpressionMap().get(context.getColumnRefFactory().getColumnRef(id));
                    // The expression map in multiJoinNode could have map like this :
                    //  21 -> cast(20 as varchar)
                    //  20 -> constant operator
                    // The expression map key 21 should use replaceColumnRewriter to rewrite the value instead of use
                    // its value cast operator directly.
                    ReplaceColumnRefRewriter replaceColumnRefRewriter =
                            new ReplaceColumnRefRewriter(multiJoinNode.getExpressionMap(), true);
                    projectMap.put(context.getColumnRefFactory().getColumnRef(id),
                            replaceColumnRefRewriter.rewrite(scalarOperator));
                }
            }
            joinExpr.getOp().setProjection(new Projection(projectMap));
            ColumnRefSet requireInputColumns = ((LogicalJoinOperator) joinExpr.getOp()).getRequiredChildInputColumns();
            requireInputColumns.union(outputColumns);

            for (int i = 0; i < joinExpr.arity(); ++i) {
                OptExpression optExpression = prune.rewrite(joinExpr.inputAt(i), requireInputColumns);
                joinExpr.setChild(i, optExpression);
            }

            joinExpr = new RemoveDuplicateProject(context).rewrite(joinExpr);
            if (copyIntoMemo) {
                context.getMemo().copyIn(innerJoinRoot.getGroupExpression().getGroup(), joinExpr);
            } else {
                joinExpr.deriveLogicalPropertyItself();
                ExpressionContext expressionContext = new ExpressionContext(joinExpr);
                StatisticsCalculator statisticsCalculator =
                        new StatisticsCalculator(expressionContext, context.getColumnRefFactory(), context);
                statisticsCalculator.estimatorStats();
                joinExpr.setStatistics(expressionContext.getStatistics());
                return Optional.of(joinExpr);
            }
        }
        return Optional.empty();
    }

    // This method is only called in RBO phase, so it return the rewritten plan instead of copying its into memo,
    // it adopts JoinReorderCardinalityPreserving algorithm to reorder multi-joins to adapt to table pruning.
    public OptExpression rewrite(OptExpression input, OptimizerContext context) {
        return rewrite(input, JoinReorderFactory.createJoinReorderCardinalityPreserving(), context);
    }

    public OptExpression rewriteForDistinctJoin(OptExpression input, OptimizerContext context) {
        return rewrite(input, JoinReorderFactory.createJoinReorderDrivingTable(), context);
    }

    public OptExpression rewrite(OptExpression input, JoinReorderFactory joinReorderFactory, OptimizerContext context) {
        List<Pair<OptExpression, Pair<OptExpression, Integer>>> innerJoinTreesAndParents = Lists.newArrayList();
        extractRootInnerJoin(null, -1, input, innerJoinTreesAndParents, false);
        if (!innerJoinTreesAndParents.isEmpty()) {
            // A kept written order relies on the memo reordering the joins again, which adds the left-deep order back
            // as an alternative. Without that it would be the only order left, with whatever build sides it has.
            boolean keepWrittenOrder = joinReorderFactory.keepJoinOrderWithoutStatistics() &&
                    memoReordersJoins(input, context);
            // In order to reorder the bottom join tree firstly
            Collections.reverse(innerJoinTreesAndParents);
            for (Pair<OptExpression, Pair<OptExpression, Integer>> innerJoinRoot : innerJoinTreesAndParents) {
                OptExpression child = innerJoinRoot.first;
                OptExpression parent = innerJoinRoot.second.first;
                Integer childIdx = innerJoinRoot.second.second;

                MultiJoinNode multiJoinNode = MultiJoinNode.toMultiJoinNode(child);
                // A single atom means the root itself can't be flattened, e.g. it has a non-deterministic predicate
                if (multiJoinNode.getAtoms().size() < 2 || !multiJoinNode.checkDependsPredicate()) {
                    continue;
                }

                List<JoinOrder> orderAlgorithms = joinReorderFactory.create(context, multiJoinNode);
                Optional<OptExpression> newChild = Optional.empty();
                boolean withoutStatistics = false;
                for (JoinOrder orderAlgorithm : orderAlgorithms) {
                    newChild = enumerate(orderAlgorithm, context, child, multiJoinNode, false);
                    if (newChild.isEmpty()) {
                        break;
                    }
                    // If there is no statistical information, the DP and greedy reorder algorithm are disabled,
                    // and the query plan degenerates to the left deep tree
                    if (Utils.hasUnknownColumnsStats(innerJoinRoot.first) &&
                            (!FeConstants.runningUnitTest || FeConstants.isReplayFromQueryDump)) {
                        withoutStatistics = true;
                        break;
                    }
                }

                if (newChild.isPresent()) {
                    int prevNumCrossJoins =
                            Utils.countJoinNodeSize(child, Sets.newHashSet(JoinOperator.CROSS_JOIN));
                    int numCrossJoins =
                            Utils.countJoinNodeSize(newChild.get(), Sets.newHashSet(JoinOperator.CROSS_JOIN));
                    // we adopt result of reorder only if the number of cross joins is reduced
                    if (numCrossJoins != 0 && prevNumCrossJoins <= numCrossJoins) {
                        continue;
                    }
                    // Without statistics the left-deep order ranks the atoms by row count alone. In a join graph
                    // with a cycle that can join a large atom on fewer of its join conjuncts than the written order
                    // does, and once the written order is replaced here the memo can't choose it anymore.
                    if (withoutStatistics && keepWrittenOrder && numCrossJoins >= prevNumCrossJoins &&
                            joinsLargerAtomOnFewerConjuncts(newChild.get(), child, multiJoinNode)) {
                        continue;
                    }
                    if (parent != null) {
                        parent.setChild(childIdx, newChild.get());
                    } else {
                        return newChild.get();
                    }
                }
            }
        }
        return input;
    }

    // Whether QueryOptimizer#memoOptimize reorders the joins of the tree: in cost-based optimization, with join
    // reorder enabled, and when the tree has fewer than cbo_max_reorder_node inner and cross joins.
    private static boolean memoReordersJoins(OptExpression tree, OptimizerContext context) {
        SessionVariable sv = context.getSessionVariable();
        return !context.getOptimizerOptions().isRuleBased() && !sv.isDisableJoinReorder() &&
                Utils.countJoinNodeSize(tree, JoinOperator.innerCrossJoinSet()) < sv.getCboMaxReorderNode();
    }

    // The written order is kept only if the atom the reordered tree joins on fewer conjuncts has more than this many
    // times the rows of every atom the written tree joins on fewer conjuncts. When both orders shortchange atoms of
    // similar size, neither is clearly safer, so the left-deep order stays.
    private static final double LARGER_ATOM_ROW_RATIO = 10;

    // Whether the reordered tree joins an atom on fewer of its join conjuncts than the written tree, and that atom
    // has more than LARGER_ATOM_ROW_RATIO times the rows of every atom the written tree joins on fewer conjuncts
    // than the reordered one. Only a join graph with a cycle leaves a choice of conjuncts. TPC-DS q24's left-deep
    // order joins customer_address on c_birth_country = upper(ca_country) alone and brings s_zip = ca_zip with
    // store a join later, close to a cross product, while the written order joins store first and
    // customer_address on both conjuncts.
    private static boolean joinsLargerAtomOnFewerConjuncts(OptExpression reordered, OptExpression written,
                                                           MultiJoinNode multiJoinNode) {
        List<OptExpression> atoms = new ArrayList<>(multiJoinNode.getAtoms());
        List<ColumnRefSet> atomColumns =
                atoms.stream().map(OptExpression::getOutputColumns).collect(Collectors.toList());
        Map<ColumnRefOperator, ScalarOperator> expressionMap = multiJoinNode.getExpressionMap();
        int[] reorderedConjuncts = countConjunctsJoiningAtoms(reordered, atomColumns, expressionMap);
        int[] writtenConjuncts = countConjunctsJoiningAtoms(written, atomColumns, expressionMap);
        double largestWeakenedByReorder = -1;
        double largestWeakenedByWritten = -1;
        for (int i = 0; i < atoms.size(); i++) {
            Statistics statistics = atoms.get(i).getStatistics();
            double rows = statistics == null ? 0 : statistics.getOutputRowCount();
            if (reorderedConjuncts[i] < writtenConjuncts[i]) {
                largestWeakenedByReorder = Math.max(largestWeakenedByReorder, rows);
            } else if (writtenConjuncts[i] < reorderedConjuncts[i]) {
                largestWeakenedByWritten = Math.max(largestWeakenedByWritten, rows);
            }
        }
        if (largestWeakenedByReorder < 0) {
            return false;
        }
        return largestWeakenedByWritten < 0 ||
                largestWeakenedByReorder > LARGER_ATOM_ROW_RATIO * largestWeakenedByWritten;
    }

    // For each atom of the multi join, the number of conjuncts referring to it in the join that joins it first.
    private static int[] countConjunctsJoiningAtoms(OptExpression tree, List<ColumnRefSet> atomColumns,
                                                    Map<ColumnRefOperator, ScalarOperator> expressionMap) {
        Set<OptExpression> atoms = Sets.newIdentityHashSet();
        atoms.addAll(MultiJoinNode.toMultiJoinNode(tree).getAtoms());
        int[] counts = new int[atomColumns.size()];
        countConjunctsJoiningAtoms(tree, atoms, atomColumns, expressionMap, counts);
        return counts;
    }

    private static void countConjunctsJoiningAtoms(OptExpression join, Set<OptExpression> atoms,
                                                   List<ColumnRefSet> atomColumns,
                                                   Map<ColumnRefOperator, ScalarOperator> expressionMap,
                                                   int[] counts) {
        List<ScalarOperator> conjuncts =
                Lists.newArrayList(Utils.extractConjuncts(((LogicalJoinOperator) join.getOp()).getOnPredicate()));
        conjuncts.addAll(Utils.extractConjuncts(join.getOp().getPredicate()));
        for (OptExpression input : join.getInputs()) {
            if (!atoms.contains(input)) {
                if (input.getOp() instanceof LogicalJoinOperator) {
                    countConjunctsJoiningAtoms(input, atoms, atomColumns, expressionMap, counts);
                }
                continue;
            }
            // A reordered atom can output fewer columns than the original one, but no column of another atom.
            for (int i = 0; i < atomColumns.size(); i++) {
                ColumnRefSet columns = atomColumns.get(i);
                if (columns.isIntersect(input.getOutputColumns())) {
                    counts[i] = (int) conjuncts.stream()
                            .filter(conjunct -> usedColumns(conjunct, expressionMap).isIntersect(columns))
                            .count();
                    break;
                }
            }
        }
    }

    // The columns a conjunct uses, including those of the multi join's expressions it refers to.
    private static ColumnRefSet usedColumns(ScalarOperator conjunct,
                                            Map<ColumnRefOperator, ScalarOperator> expressionMap) {
        ColumnRefSet used = conjunct.getUsedColumns().clone();
        for (ColumnRefOperator column : conjunct.getColumnRefs()) {
            ScalarOperator expression = expressionMap.get(column);
            if (expression != null) {
                used.union(expression.getUsedColumns());
            }
        }
        return used;
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        List<Pair<OptExpression, Pair<OptExpression, Integer>>> innerJoinTreesAndParents = Lists.newArrayList();
        extractRootInnerJoin(null, -1, input, innerJoinTreesAndParents, false);
        List<OptExpression> innerJoinTrees =
                innerJoinTreesAndParents.stream().map(p -> p.first).collect(Collectors.toList());
        if (!innerJoinTrees.isEmpty()) {
            // In order to reorder the bottom join tree firstly
            Collections.reverse(innerJoinTrees);
            for (OptExpression innerJoinRoot : innerJoinTrees) {
                MultiJoinNode multiJoinNode = MultiJoinNode.toMultiJoinNode(innerJoinRoot);
                // A single atom means the root itself can't be flattened, e.g. it has a non-deterministic predicate
                if (multiJoinNode.getAtoms().size() < 2 || !multiJoinNode.checkDependsPredicate()) {
                    continue;
                }
                enumerate(new JoinReorderLeftDeep(context), context, innerJoinRoot, multiJoinNode, true);
                // If there is no statistical information, the DP and greedy reorder algorithm are disabled,
                // and the query plan degenerates to the left deep tree, unless
                // cbo_join_reorder_with_unknown_stats asks to reorder on the estimates anyway
                if (Utils.hasUnknownColumnsStats(innerJoinRoot) &&
                        !context.getSessionVariable().isCboJoinReorderWithUnknownStats() &&
                        (!FeConstants.runningUnitTest || FeConstants.isReplayFromQueryDump)) {
                    continue;
                }
                int atomSize = multiJoinNode.getAtoms().size();
                // Hard cap DP join reorder to avoid pathological cases.
                // DP enumerates bipartitions (exponential); also the subset enumeration uses a long mask.
                if (atomSize <= 62 && atomSize <= context.getSessionVariable().getCboMaxReorderNodeUseDP()
                        && context.getSessionVariable().isCboEnableDPJoinReorder()) {
                    // 10 table join reorder takes more than 100ms,
                    // so the join reorder using dp is currently controlled below 10.
                    enumerate(new JoinReorderDP(context), context, innerJoinRoot, multiJoinNode, true);
                }

                if (context.getSessionVariable().isCboEnableGreedyJoinReorder() &&
                        multiJoinNode.getAtoms().size() <= context.getSessionVariable().getCboMaxReorderNodeUseGreedy()) {
                    enumerate(new JoinReorderGreedy(context), context, innerJoinRoot, multiJoinNode, true);
                }
            }
        }
        return Collections.emptyList();
    }

    /**
     * Because the order of Join has changed,
     * the outputColumns of Join will also change accordingly.
     * Here we need to perform column cropping again on Join.
     */
    public static class OutputColumnsPrune extends OptExpressionVisitor<OptExpression, ColumnRefSet> {
        private final OptimizerContext optimizerContext;

        public OutputColumnsPrune(OptimizerContext optimizerContext) {
            this.optimizerContext = optimizerContext;
        }

        public OptExpression rewrite(OptExpression optExpression, ColumnRefSet requiredColumns) {
            Operator operator = optExpression.getOp();
            // The operator consumes the columns referenced by its own predicate (the filter is applied
            // before the projection). Treat them as required so projection pruning below cannot drop a
            // pass-through column that the predicate still references -- otherwise the rebuilt statistics
            // would lack that column and statistics estimation throws "missing statistic of col".
            if (operator.getPredicate() != null) {
                requiredColumns.union(operator.getPredicate().getUsedColumns());
            }
            if (operator.getProjection() != null) {
                Projection projection = operator.getProjection();

                List<ColumnRefOperator> outputColumns = Lists.newArrayList();
                for (ColumnRefOperator key : projection.getColumnRefMap().keySet()) {
                    if (requiredColumns.contains(key)) {
                        outputColumns.add(key);
                    }
                }

                if (outputColumns.size() == 0) {
                    outputColumns.add(Utils.findSmallestColumnRef(projection.getOutputColumns()));
                }

                if (outputColumns.size() != projection.getColumnRefMap().size()) {
                    Map<ColumnRefOperator, ScalarOperator> newOutputProjections = Maps.newHashMap();
                    for (ColumnRefOperator ref : outputColumns) {
                        newOutputProjections.put(ref, projection.getColumnRefMap().get(ref));
                    }
                    optExpression = deriveNewOptExpression(optExpression, newOutputProjections);
                }

                for (ScalarOperator value : optExpression.getOp().getProjection().getColumnRefMap().values()) {
                    requiredColumns.union(value.getUsedColumns());
                }
            }

            return optExpression.getOp().accept(this, optExpression, requiredColumns);
        }

        @Override
        public OptExpression visit(OptExpression optExpression, ColumnRefSet pruneOutputColumns) {
            return optExpression;
        }

        @Override
        public OptExpression visitLogicalJoin(OptExpression optExpression, ColumnRefSet requireColumns) {
            // use children output columns as join output columns.
            ColumnRefSet outputColumns = optExpression.inputAt(0).getOutputColumns().clone();
            outputColumns.union(optExpression.inputAt(1).getOutputColumns());
            ColumnRefSet newOutputColumns = new ColumnRefSet();
            for (int id : outputColumns.getColumnIds()) {
                if (requireColumns.contains(id)) {
                    newOutputColumns.union(id);
                }
            }

            LogicalJoinOperator joinOperator = (LogicalJoinOperator) optExpression.getOp();
            if (joinOperator.getProjection() == null && !newOutputColumns.isEmpty()) {
                joinOperator = new LogicalJoinOperator.Builder()
                        .withOperator((LogicalJoinOperator) optExpression.getOp())
                        .setProjection(new Projection(newOutputColumns.getStream()
                                .map(optimizerContext.getColumnRefFactory()::getColumnRef)
                                .collect(Collectors.toMap(Function.identity(), Function.identity()))))
                        .build();
            }

            requireColumns = ((LogicalJoinOperator) optExpression.getOp()).getRequiredChildInputColumns();
            requireColumns.union(newOutputColumns);
            OptExpression left = rewrite(optExpression.inputAt(0), requireColumns.clone());
            OptExpression right = rewrite(optExpression.inputAt(1), requireColumns.clone());
            ensureStatistics(left, optimizerContext);
            ensureStatistics(right, optimizerContext);

            OptExpression joinOpt = OptExpression.create(joinOperator, Lists.newArrayList(left, right));
            joinOpt.deriveLogicalPropertyItself();

            ExpressionContext expressionContext = new ExpressionContext(joinOpt);
            StatisticsCalculator statisticsCalculator = new StatisticsCalculator(
                    expressionContext, optimizerContext.getColumnRefFactory(), optimizerContext);
            statisticsCalculator.estimatorStats();
            joinOpt.setStatistics(expressionContext.getStatistics());
            return joinOpt;
        }

        private OptExpression deriveNewOptExpression(OptExpression optExpression,
                                                     Map<ColumnRefOperator, ScalarOperator> newOutputProjections) {
            Operator operator = optExpression.getOp();
            ColumnRefSet newCols = new ColumnRefSet(newOutputProjections.keySet());
            LogicalProperty newProperty = new LogicalProperty(optExpression.getLogicalProperty());
            newProperty.setOutputColumns(newCols);

            // Estimating this operator requires statistics for its children, which may also be missing.
            ensureStatistics(optExpression, optimizerContext);
            Statistics oldStats = optExpression.getStatistics();
            Statistics.Builder newStatsBuilder = Statistics.builder()
                    .setOutputRowCount(oldStats.getOutputRowCount())
                    .setTableRowCountMayInaccurate(oldStats.isTableRowCountMayInaccurate())
                    .setShadowColumns(oldStats.getShadowColumns())
                    .addMultiColumnStatistics(oldStats.getMultiColumnCombinedStats());
            oldStats.getColumnStatistics().forEach((col, stat) -> {
                if (newCols.contains(col)) {
                    newStatsBuilder.addColumnStatistic(col, stat);
                }
            });
            Statistics newStats = newStatsBuilder.build();
            Operator.Builder builder = OperatorBuilderFactory.build(operator);
            Operator newOp = builder.withOperator(operator)
                    .setProjection(new Projection(newOutputProjections))
                    .build();

            OptExpression newOpt = OptExpression.create(newOp, optExpression.getInputs());
            newOpt.setLogicalProperty(newProperty);
            newOpt.setStatistics(newStats);
            return newOpt;
        }
    }

    public static class RemoveDuplicateProject extends OptExpressionVisitor<OptExpression, Void> {
        private final OptimizerContext optimizerContext;

        public RemoveDuplicateProject(OptimizerContext optimizerContext) {
            this.optimizerContext = optimizerContext;
        }

        public OptExpression rewrite(OptExpression optExpression) {
            Operator operator = optExpression.getOp();
            if (operator.getProjection() != null) {
                Projection projection = operator.getProjection();

                for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : projection.getColumnRefMap().entrySet()) {
                    if (!entry.getValue().isColumnRef()) {
                        return optExpression;
                    }

                    if (!entry.getKey().equals(entry.getValue())) {
                        return optExpression;
                    }
                }
            }

            return optExpression.getOp().accept(this, optExpression, null);
        }

        @Override
        public OptExpression visit(OptExpression optExpression, Void context) {
            return optExpression;
        }

        @Override
        public OptExpression visitLogicalJoin(OptExpression optExpression, Void context) {
            ColumnRefSet childInputColumns = new ColumnRefSet();
            optExpression.getInputs().forEach(opt -> childInputColumns.union(
                    ((LogicalOperator) opt.getOp()).getOutputColumns(new ExpressionContext(opt))));

            OptExpression left = rewrite(optExpression.inputAt(0));
            OptExpression right = rewrite(optExpression.inputAt(1));
            ensureStatistics(left, optimizerContext);
            ensureStatistics(right, optimizerContext);

            ColumnRefSet outputColumns = new ColumnRefSet();
            if (optExpression.getOp().getProjection() != null) {
                outputColumns = new ColumnRefSet(optExpression.getOp().getProjection().getOutputColumns());
            }

            if (childInputColumns.equals(outputColumns)) {
                LogicalJoinOperator joinOperator = new LogicalJoinOperator.Builder().withOperator(
                                (LogicalJoinOperator) optExpression.getOp())
                        .setProjection(null).build();
                OptExpression joinOpt = OptExpression.create(joinOperator, Lists.newArrayList(left, right));
                joinOpt.deriveLogicalPropertyItself();

                ExpressionContext expressionContext = new ExpressionContext(joinOpt);
                StatisticsCalculator statisticsCalculator = new StatisticsCalculator(
                        expressionContext, optimizerContext.getColumnRefFactory(), optimizerContext);
                statisticsCalculator.estimatorStats();
                joinOpt.setStatistics(expressionContext.getStatistics());
                return joinOpt;
            } else {
                optExpression.setChild(0, left);
                optExpression.setChild(1, right);
                return optExpression;
            }
        }
    }
}
