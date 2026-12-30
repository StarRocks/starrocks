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

package com.starrocks.sql.optimizer.rule.tree;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnAccessPath;
import com.starrocks.catalog.ComplexTypeAccessGroup;
import com.starrocks.common.FeConstants;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.RowOutputInfo;
import com.starrocks.sql.optimizer.operator.ColumnOutputInfo;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHashAggregateOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalJoinOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTableFunctionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CollectionElementOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.SubfieldOperator;
import com.starrocks.sql.optimizer.task.TaskContext;
import com.starrocks.type.ArrayType;
import com.starrocks.type.MapType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;

import java.util.List;
import java.util.Map;

public class PruneSubfieldsForComplexType implements TreeRewriteRule {

    private static final MarkSubfieldsOptVisitor MARK_SUBFIELDS_OPT_VISITOR = new MarkSubfieldsOptVisitor();

    private static final PruneSubfieldsOptVisitor PRUNE_SUBFIELDS_OPT_VISITOR =
            new PruneSubfieldsOptVisitor();

    @Override
    public OptExpression rewrite(OptExpression root, TaskContext taskContext) {
        boolean canPrune = taskContext.getOptimizerContext().getSessionVariable().getEnablePruneComplexTypes();
        if (!canPrune) {
            return root;
        }
        // Store all operator's context, used for PRUNE_SUBFIELDS_OPT_VISITOR.
        // globalContext contains all physical operators' context
        PruneComplexTypeUtil.Context context = new PruneComplexTypeUtil.Context(
                taskContext.getOptimizerContext().getSessionVariable().getEnablePruneComplexTypesInUnnest());
        collectScanOutputs(root, context);
        root.getOp().accept(MARK_SUBFIELDS_OPT_VISITOR, root, context);
        if (context.getEnablePruneComplexTypes()) {
            // Still do prune
            root.getOp().accept(PRUNE_SUBFIELDS_OPT_VISITOR, root, context);
        }
        return root;
    }

    private static void collectScanOutputs(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
        if (optExpression.getOp() instanceof PhysicalScanOperator) {
            ((PhysicalScanOperator) optExpression.getOp()).getColRefToColumnMetaMap().keySet()
                    .forEach(context::addScanOutput);
        }
        for (OptExpression input : optExpression.getInputs()) {
            collectScanOutputs(input, context);
        }
    }

    private static class MarkSubfieldsOptVisitor extends OptExpressionVisitor<Void, PruneComplexTypeUtil.Context> {

        @Override
        public Void visit(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            // collect output ColumnRefOperator
            RowOutputInfo rowOutputInfo = optExpression.getOp().getRowOutputInfo(optExpression.getInputs());
            List<ColumnOutputInfo> columnOutputInfos = rowOutputInfo.getColumnOutputInfo();
            for (ColumnOutputInfo columnOutputInfo : columnOutputInfos) {
                context.add(columnOutputInfo.getColumnRef(), columnOutputInfo.getScalarOp());
            }

            ScalarOperator predicate = optExpression.getOp().getPredicate();
            if (predicate != null) {
                context.add(null, predicate);
            }

            for (OptExpression opt : optExpression.getInputs()) {
                opt.getOp().accept(this, opt, context);
            }
            return null;
        }

        @Override
        public Void visitPhysicalTableFunction(OptExpression optExpression,
                                               PruneComplexTypeUtil.Context context) {
            PhysicalTableFunctionOperator tableFunctionOperator = (PhysicalTableFunctionOperator) optExpression.getOp();
            // only prune type in unnest()
            if (context.isEnablePruneComplexTypesInUnnest() &&
                    tableFunctionOperator.getFn().functionName().equalsIgnoreCase("unnest") &&
                    tableFunctionOperator.getFnParamColumnRefs().size() == tableFunctionOperator.getFnResultColRefs().size()) {
                context.setUnnest(tableFunctionOperator);
            }
            return visit(optExpression, context);
        }

        @Override
        public Void visitPhysicalAnalytic(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            PhysicalWindowOperator physicalWindowOperator = (PhysicalWindowOperator) optExpression.getOp();
            for (Map.Entry<ColumnRefOperator, CallOperator> entry : physicalWindowOperator.getAnalyticCall()
                    .entrySet()) {
                context.add(entry.getKey(), entry.getValue());
            }
            return visit(optExpression, context);
        }

        @Override
        public Void visitPhysicalHashAggregate(OptExpression optExpression,
                                               PruneComplexTypeUtil.Context context) {
            PhysicalHashAggregateOperator physicalHashAggregateOperator =
                    (PhysicalHashAggregateOperator) optExpression.getOp();
            if (physicalHashAggregateOperator.getAggregations() != null) {
                for (Map.Entry<ColumnRefOperator, CallOperator> entry : physicalHashAggregateOperator.getAggregations()
                        .entrySet()) {
                    context.add(entry.getKey(), entry.getValue());
                }
            }
            return visit(optExpression, context);
        }

        @Override
        public Void visitPhysicalJoin(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            PhysicalJoinOperator physicalJoinOperator = (PhysicalJoinOperator) optExpression.getOp();
            ScalarOperator predicate = physicalJoinOperator.getOnPredicate();
            if (predicate != null) {
                context.add(null, predicate);
            }
            return visit(optExpression, context);
        }

        @Override
        public Void visitPhysicalScan(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            PhysicalScanOperator physicalScanOperator = (PhysicalScanOperator) optExpression.getOp();
            Projection projection = optExpression.getOp().getProjection();
            if (projection == null) {
                for (ColumnRefOperator columnRefOperator : physicalScanOperator.getOutputColumns()) {
                    if ((columnRefOperator.getType().isMapType() || columnRefOperator.getType().isStructType()) &&
                            !context.hasUnnestColRefMapValue(columnRefOperator)) {
                        context.add(columnRefOperator, columnRefOperator);
                    }
                }
            }
            for (Map.Entry<ColumnRefOperator, Column> entry : physicalScanOperator.getColRefToColumnMetaMap()
                    .entrySet()) {
                if (isPruneBoundary(physicalScanOperator, entry.getKey(), entry.getValue())) {
                    context.addScan(entry.getKey());
                    if (!isPrunedByAccessPath(physicalScanOperator)) {
                        context.addElementPrunableScan(entry.getKey());
                    }
                }
            }
            return visit(optExpression, context);
        }

        // A scan column is only a prune boundary if BE really materializes just the subfields we keep:
        // pruneForComplexType() narrows such a column's declared type and resolvePrunedType()
        // narrows an UNNEST output down to it, and both end up in the descriptor the receiving side of
        // an exchange decodes with.
        //
        // An OLAP scan builds its output columns from the TABLET schema and narrows them only in
        // OlapChunkSource::_prune_schema_by_access_paths, i.e. when a ColumnAccessPath was pushed down
        // for the column, has children and is not predicate-only - the same conditions BE checks. With
        // no such path BE hands out the full struct while FE declares a narrower one; since the chunk
        // encoding is positional and only the first chunk of an exchange carries the meta, that
        // mismatch makes the receiver walk the wrong number of sub-columns.
        //
        // NOTE on ordering: EliminateOveruseColumnAccessPathRule runs AFTER this rule and can drop
        // paths, so in principle a path seen here could be gone by the time the plan is executed.
        // Today the two cannot overlap - a path is only "overuse" when the parent already consumes
        // the whole column, and then the access group covers every subfield so nothing is narrowed
        // in the first place - and this rule cannot simply be moved after it, because it must stay
        // before ScalarOperatorsReuseRule (it walks Projection#getCommonSubOperatorMap). Should that
        // invariant ever break, PlanValidator's PrunedComplexTypeChecker runs on the final plan and
        // will reject the result rather than letting it reach the BE.
        private static boolean isPruneBoundary(PhysicalScanOperator scanOperator, ColumnRefOperator ref,
                                               Column column) {
<<<<<<< HEAD
            if (!ref.getType().isComplexType() ||
                    !OperatorType.PHYSICAL_OLAP_SCAN.equals(scanOperator.getOpType())) {
=======
            if (!ref.getType().isComplexType() || !isPrunedByAccessPath(scanOperator)) {
>>>>>>> e7da44c3dd0 ([BugFix][RB-3139] Fix wrong results and BE crash when UNNEST output type differs from its input array (#75946))
                return true;
            }
            for (ColumnAccessPath path : scanOperator.getColumnAccessPaths()) {
                if (path.isFromPredicate() || !path.hasChildPath()) {
                    continue;
                }
                // Match on the column id, not the name: a path is rooted at the storage-side id
                // (PruneSubfieldRule and computeAllColumnAccessPath both name it after
                // Column#getColumnId), and a renamed column keeps that id while its name changes.
                // Matching the name would stop recognising the path after a rename, leaving the
                // declared type full while BE still prunes by the path - the same width disagreement
                // as before, just the other way round.
                if (path.getPath().equalsIgnoreCase(column.getColumnId().getId())) {
                    return true;
                }
            }
            return false;
        }

        // True if BE prunes the scan's complex columns by ColumnAccessPath and ignores the declared type.
        private static boolean isPrunedByAccessPath(PhysicalScanOperator scanOperator) {
            OperatorType scanType = scanOperator.getOpType();
            return scanType == OperatorType.PHYSICAL_OLAP_SCAN || scanType == OperatorType.PHYSICAL_CHANGES_SCAN;
        }
    }

    private static class PruneSubfieldsOptVisitor extends OptExpressionVisitor<Void, PruneComplexTypeUtil.Context> {
        @Override
        public Void visit(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            Projection projection = optExpression.getOp().getProjection();

            if (projection != null) {
                pruneForColumnRefMap(projection.getColumnRefMap(), context);
                pruneForColumnRefMap(projection.getCommonSubOperatorMap(), context);
            }

            for (OptExpression opt : optExpression.getInputs()) {
                opt.getOp().accept(this, opt, context);
            }
            return null;
        }

        @Override
        public Void visitPhysicalScan(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            PhysicalScanOperator physicalScanOperator = (PhysicalScanOperator) optExpression.getOp();

            if (OperatorType.PHYSICAL_OLAP_SCAN.equals(physicalScanOperator.getOpType()) && !FeConstants.runningUnitTest) {
                // olap scan operator prune column not in this rule
                return null;
            }

            for (Map.Entry<ColumnRefOperator, Column> entry : physicalScanOperator.getColRefToColumnMetaMap()
                    .entrySet()) {
                if (entry.getKey().getType().isComplexType()) {
                    pruneForComplexType(entry.getKey(), context);
                }
            }
            return visit(optExpression, context);
        }

        @Override
        public Void visitPhysicalTableFunction(OptExpression optExpression, PruneComplexTypeUtil.Context context) {
            PhysicalTableFunctionOperator operator = (PhysicalTableFunctionOperator) optExpression.getOp();
            List<ColumnRefOperator> paramColRefs = operator.getFnParamColumnRefs();
            for (int i = 0; i < operator.getFnResultColRefs().size() && i < paramColRefs.size(); i++) {
                ColumnRefOperator output = operator.getFnResultColRefs().get(i);
                ColumnRefOperator input = paramColRefs.get(i);
                if (output.getType().isComplexType() && context.hasUnnestColRefMapKey(output)) {
                    // The output must declare exactly the element BE materializes for the input array. A
                    // narrower or wider struct makes the receiver of an exchange decode the wrong columns
                    // ("encode size does not equal when decoding", wrong values, or a crash).
                    Type inputType = resolvePrunedType(input, context, optExpression);
                    if (inputType == null || !inputType.isArrayType()) {
                        continue;
                    }
                    output.setType(((ArrayType) inputType).getItemType());
                    operator.getFn().getTableFnReturnTypes().set(i, output.getType());
                }
            }
            return visit(optExpression, context);
        }

        // The type BE materializes for a column, or null if it is not known to be narrower than declared:
        //   - a scan column that BE prunes by its declared type has the type pruneForComplexType() gives it,
        //     which covers every access to the column. A scan pruned by ColumnAccessPath does not qualify:
        //     UNNEST reads its input array whole, so the path ends at the array (/s/items, never /s/items/b)
        //     and BE materializes the full element;
        //   - an UNNEST output (stacked UNNEST) has the element type of its own input;
        //   - a column computed by a child Project, e.g. unnest(c3.c3_sub1), has the type of its definition,
        //     and is narrowed to it here.
        private static Type resolvePrunedType(ColumnRefOperator column, PruneComplexTypeUtil.Context context,
                                              OptExpression optExpression) {
            if (context.getScanRefs().contains(column)) {
                ComplexTypeAccessGroup accessGroup = context.getVisitedAccessGroup(column);
                if (accessGroup == null || !column.getType().isComplexType() ||
                        !context.isElementPrunableScan(column)) {
                    return null;
                }
                return pruneType(column.getType(), accessGroup);
            }
            ColumnRefOperator unnestInput = context.getUnnestInput(column);
            if (unnestInput != null) {
                Type inputType = resolvePrunedType(unnestInput, context, optExpression);
                return inputType != null && inputType.isArrayType() ? ((ArrayType) inputType).getItemType() : null;
            }
            ScalarOperator definition = findDefiningExpr(column, optExpression);
            if (definition == null) {
                return null;
            }
            Type type = resolvePrunedType(definition, context, optExpression);
            if (type != null) {
                // The column itself may cross an exchange below the UNNEST, so it has to declare that type too.
                column.setType(type);
            }
            return type;
        }

        // Only expressions that select a nested part of a column follow the column's type. Any other one, such
        // as array_map or array_distinct, builds its own value, whose type is the declared one.
        private static Type resolvePrunedType(ScalarOperator operator, PruneComplexTypeUtil.Context context,
                                              OptExpression optExpression) {
            if (operator instanceof ColumnRefOperator column) {
                return resolvePrunedType(column, context, optExpression);
            }
            if (!(operator instanceof SubfieldOperator) && !(operator instanceof CollectionElementOperator)) {
                return null;
            }
            Type type = resolvePrunedType(operator.getChild(0), context, optExpression);
            if (type == null) {
                return null;
            }
            if (operator instanceof SubfieldOperator subfield) {
                for (String fieldName : subfield.getFieldNames()) {
                    type = ((StructType) type).getField(fieldName).getType();
                }
                return type;
            }
            return type.isMapType() ? ((MapType) type).getValueType() : ((ArrayType) type).getItemType();
        }

        // Find the scalar expression that defines a (derived) column by searching projections in the
        // table function's input subtree; null if the column is not produced by a projection.
        private static ScalarOperator findDefiningExpr(ColumnRefOperator col, OptExpression optExpression) {
            for (OptExpression child : optExpression.getInputs()) {
                Projection projection = child.getOp().getProjection();
                ScalarOperator definition = projection == null ? null : projection.getColumnRefMap().get(col);
                if (definition != null && !definition.equals(col)) {
                    return definition;
                }
                // Not in this projection, or only passed through it: look further down.
                definition = findDefiningExpr(col, child);
                if (definition != null) {
                    return definition;
                }
            }
            return null;
        }

        private static void pruneForColumnRefMap(Map<ColumnRefOperator, ScalarOperator> map,
                                                 PruneComplexTypeUtil.Context context) {
            for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : map.entrySet()) {
                if (entry.getKey().getType().isComplexType()) {
                    pruneForComplexType(entry.getKey(), context);
                    entry.getValue().setType(entry.getKey().getType());
                }
            }
        }

        private static void pruneForComplexType(ColumnRefOperator columnRefOperator,
                                                PruneComplexTypeUtil.Context context) {
            ComplexTypeAccessGroup accessGroup = context.getVisitedAccessGroup(columnRefOperator);
            if (accessGroup == null || !context.getScanRefs().contains(columnRefOperator)) {
                return;
            }
            columnRefOperator.setType(pruneType(columnRefOperator.getType(), accessGroup));
        }

        private static Type pruneType(Type type, ComplexTypeAccessGroup accessGroup) {
            // Clone a new type for prune
            Type cloneType = type.clone();
            PruneComplexTypeUtil.setAccessGroup(cloneType, accessGroup);
            cloneType.pruneUnusedSubfields();
            return cloneType;
        }
    }
}
