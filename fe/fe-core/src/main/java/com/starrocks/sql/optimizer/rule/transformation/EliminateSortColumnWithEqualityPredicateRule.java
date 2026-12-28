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

import com.google.common.collect.Lists;
<<<<<<< HEAD
import com.starrocks.analysis.BinaryType;
=======
import com.google.common.collect.Maps;
import com.starrocks.sql.ast.expression.BinaryType;
>>>>>>> b4d27b4 ([BugFix] Do not turn a RANK TopN into a LIMIT when all sort columns are pinned (#88454))
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorVisitor;
import com.starrocks.sql.optimizer.rewrite.ReplaceColumnRefRewriter;
import com.starrocks.sql.optimizer.rule.RuleType;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class EliminateSortColumnWithEqualityPredicateRule extends TransformationRule {
    public EliminateSortColumnWithEqualityPredicateRule() {
        super(RuleType.TF_ELIMINATE_SORT_COLUMN_WITH_EQUALITY_PREDICATE,
                Pattern.create(OperatorType.LOGICAL_TOPN, OperatorType.PATTERN_SCAN));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalScanOperator scan = (LogicalScanOperator) input.getInputs().get(0).getOp();
        return scan.getPredicate() != null;
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalTopNOperator topn = (LogicalTopNOperator) input.getOp();
        LogicalScanOperator scan = (LogicalScanOperator) input.getInputs().get(0).getOp();
        List<Ordering> reservedOrdering = new ArrayList<>();

        for (Ordering ordering : topn.getOrderByElements()) {
            ColumnRefOperator column = ordering.getColumnRef();
            if (!allPredicatesAreEquality(scan, column)) {
                reservedOrdering.add(ordering);
            }
        }

        if (reservedOrdering.isEmpty()) {
            // All the rows tie on the sort columns. A LIMIT can replace a plain TopN only: RANK and DENSE_RANK keep
            // every tied row, and a partition TopN limits each partition.
            boolean plainTopN = topn.getTopNType() == TopNType.ROW_NUMBER &&
                    CollectionUtils.isEmpty(topn.getPartitionByColumns());
            // the operators above read the results of the pre-aggregation
            if ((topn.hasLimit() && !plainTopN) || MapUtils.isNotEmpty(topn.getPartitionPreAggCall())) {
                return Lists.newArrayList();
            }
            // if topn has projection, we should merge topn's projection into scan's projection
            if (topn.getProjection() != null) {
                if (scan.getProjection() == null) {
                    scan.setProjection(topn.getProjection());
                } else {
                    Map<ColumnRefOperator, ScalarOperator> scanProjectMap = scan.getProjection().getColumnRefMap();
                    // topn's projection reads the outputs of scan's projection, not the columns of the scan
                    ReplaceColumnRefRewriter rewriter =
                            new ReplaceColumnRefRewriter(Maps.newHashMap(scanProjectMap));
                    topn.getProjection().getColumnRefMap().forEach(((columnRefOperator, scalarOperator) -> {
                        if (!scanProjectMap.containsKey(columnRefOperator)) {
                            scanProjectMap.put(columnRefOperator, rewriter.rewrite(scalarOperator));
                        }

                    }));
                }
            }

            if (topn.hasLimit()) {
                // Eliminating the sort removes the only operator that would force a global merge.
                // This rule runs after the limit split/merge rules, so emitting an init-phase limit
                // would never be split and would fail in the implementation phase. Emit a GLOBAL
                // limit instead, which is enforced after the gather. Without it the bound would be
                // applied independently per tablet and inflate downstream aggregates such as count(*).
                scan.setLimit(topn.getLimit() + topn.getOffset());
                LogicalLimitOperator global = LogicalLimitOperator.global(topn.getLimit(), topn.getOffset());
                return Lists.newArrayList(OptExpression.create(global, input.getInputs()));
            }
            return input.getInputs();
        } else {
            LogicalTopNOperator newTopn = LogicalTopNOperator.builder().withOperator(topn)
                    .setOrderByElements(reservedOrdering).build();
            return Lists.newArrayList(OptExpression.create(newTopn, input.getInputs()));
        }
    }

    private boolean allPredicatesAreEquality(LogicalScanOperator scanOperator, ColumnRefOperator column) {
        return scanOperator.getPredicate().accept(new Visitor(column), null);
    }

    private static class Visitor extends ScalarOperatorVisitor<Boolean, Void> {
        private final ColumnRefOperator column;

        @Override
        public Boolean visit(ScalarOperator scalarOperator, Void context) {
            return false;
        }

        public Visitor(ColumnRefOperator column) {
            this.column = column;
        }

        @Override
        public Boolean visitBinaryPredicate(BinaryPredicateOperator predicate, Void context) {
            return predicate.getBinaryType() == BinaryType.EQ && predicate.getChildren().get(0).equals(column) &&
                    predicate.getChildren().get(1).isConstant();
        }

        @Override
        public Boolean visitCompoundPredicate(CompoundPredicateOperator predicate, Void context) {
            if (predicate.isAnd()) {
                List<ScalarOperator> conjuncts = Utils.extractConjuncts(predicate).stream()
                        .filter(x -> x.getUsedColumns().contains(column.getId()))
                        .collect(Collectors.toList());

                if (conjuncts.size() == 1) {
                    return conjuncts.get(0).accept(this, null);
                }
            }
            return false;
        }
    }
}
