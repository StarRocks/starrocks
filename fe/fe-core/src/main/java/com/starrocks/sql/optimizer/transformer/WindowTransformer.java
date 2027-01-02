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

package com.starrocks.sql.optimizer.transformer;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.AnalyticWindow;
import com.starrocks.sql.ast.expression.AnalyticWindowBoundary;
import com.starrocks.sql.ast.expression.ArithmeticExpr;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.CaseExpr;
import com.starrocks.sql.ast.expression.CaseWhenClause;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprCastFunction;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.IntervalLiteral;
import com.starrocks.sql.ast.expression.LargeIntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr;
import com.starrocks.sql.common.TypeManager;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.logical.LogicalWindowOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperatorUtil;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import org.apache.commons.collections.CollectionUtils;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class WindowTransformer {
    /**
     * If necessary, rewrites the analytic function, window, and/or order-by elements into
     * a standard format for the purpose of simpler backend execution, as follows:
     * 1. row_number():
     * Set a window from UNBOUNDED PRECEDING to CURRENT_ROW.
     * 2. lead()/lag():
     * Explicitly set the default arguments to for BE simplicity.
     * Set a window for lead(): UNBOUNDED PRECEDING to OFFSET FOLLOWING.
     * Set a window for lag(): UNBOUNDED PRECEDING to OFFSET PRECEDING.
     * 3. UNBOUNDED FOLLOWING windows:
     * Reverse the ordering and window if the start bound is not UNBOUNDED PRECEDING.
     * Flip first_value() and last_value().
     * 4. first_value():
     * Set the upper boundary to CURRENT_ROW if the lower boundary is
     * UNBOUNDED_PRECEDING.
     * 5. Explicitly set the default window if no window was given but there
     * are order-by elements.
     * 6. FIRST_VALUE without UNBOUNDED PRECEDING gets rewritten to use a different window
     * and change the function to return the last value. We either set the fn to be
     * 'last_value' or 'first_value_rewrite', which simply wraps the 'last_value'
     * implementation but allows us to handle the first rows in a partition in a special
     * way in the backend. There are a few cases:
     * a) Start bound is X FOLLOWING or CURRENT ROW (X=0):
     * Use 'last_value' with a window where both bounds are X FOLLOWING (or
     * CURRENT ROW). Setting the start bound to X following is necessary because the
     * X rows at the end of a partition have no rows in their window. Note that X
     * FOLLOWING could be rewritten as lead(X) but that would not work for CURRENT
     * ROW.
     * b) Start bound is X PRECEDING and end bound is CURRENT ROW or FOLLOWING:
     * Use 'first_value_rewrite' and a window with an end bound X PRECEDING. An
     * extra parameter '-1' is added to indicate to the backend that NULLs should
     * not be added for the first X rows.
     * c) Start bound is X PRECEDING and end bound is Y PRECEDING:
     * Use 'first_value_rewrite' and a window with an end bound X PRECEDING. The
     * first Y rows in a partition have empty windows and should be NULL. An extra
     * parameter with the integer constant Y is added to indicate to the backend
     * that NULLs should be added for the first Y rows.
     */
    public static WindowOperator standardize(AnalyticExpr analyticExpr) {
        FunctionCallExpr callExpr = analyticExpr.getFnCall();
        AnalyticWindow windowFrame = analyticExpr.getWindow();
        List<OrderByElement> orderByElements = analyticExpr.getOrderByElements();
        // The function name the window is evaluated with. It differs from callExpr's when the window is reversed.
        String fnName = callExpr.getFunctionName();
        Pair<String, Function> reversedFunction = null;

        // Set a window from UNBOUNDED PRECEDING to CURRENT_ROW for row_number().
        if (isRowNumberFn(callExpr.getFn())) {
            Preconditions.checkState(windowFrame == null, "Unexpected window set for row_numer()");
            windowFrame = AnalyticWindow.DEFAULT_ROWS_WINDOW;
        } else if (isNtileFn(callExpr.getFn())) {
            Preconditions.checkState(windowFrame == null, "Unexpected window set for NTILE()");
            windowFrame = AnalyticWindow.DEFAULT_ROWS_WINDOW;

            try {
                ExprCastFunction.uncheckedCastChild(callExpr, IntegerType.BIGINT, 0);
            } catch (AnalysisException e) {
                throw new SemanticException(e.getMessage());
            }
        } else if (isCumeFn(callExpr.getFn())) {
            Preconditions.checkState(windowFrame == null, "Unexpected window set for "
                    + callExpr.getFn().getFunctionName() + "()");
            windowFrame = AnalyticWindow.DEFAULT_WINDOW;
        } else if (isOffsetFn(callExpr.getFn())) {
            try {
                Preconditions.checkState(windowFrame == null);
                Type firstType = callExpr.getChild(0).getType();
                // In old planner, the NullLiteral will cast to function arg type.
                // But in new planner, the NullLiteral type is still null.
                if (callExpr.getChild(0) instanceof NullLiteral) {
                    firstType = callExpr.getFn().getArgs()[0];
                }

                if (callExpr.getChildren().size() == 1) {
                    callExpr.addChild(new IntLiteral("1", IntegerType.BIGINT));
                    callExpr.addChild(NullLiteral.create(firstType));
                } else if (callExpr.getChildren().size() == 2) {
                    callExpr.addChild(NullLiteral.create(firstType));
                }

                checkDefaultValue(callExpr);
                // check the value whether out of range
                ExprCastFunction.uncheckedCastChild(callExpr, IntegerType.BIGINT, 1);

                AnalyticWindowBoundary.BoundaryType rightBoundaryType = AnalyticWindowBoundary.BoundaryType.FOLLOWING;
                if (callExpr.getFunctionName().equalsIgnoreCase(AnalyticExpr.LAG)) {
                    rightBoundaryType = AnalyticWindowBoundary.BoundaryType.PRECEDING;
                }

                Expr rightBoundary;
                if (callExpr.getChild(1) != null) {
                    rightBoundary = callExpr.getChild(1);
                } else {
                    rightBoundary = new DecimalLiteral(BigDecimal.valueOf(1));
                }
                BigDecimal offsetValue = BigDecimal.valueOf(ExprUtils.getConstFromExpr(rightBoundary));

                windowFrame = new AnalyticWindow(AnalyticWindow.Type.ROWS,
                        new AnalyticWindowBoundary(AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING, null),
                        new AnalyticWindowBoundary(rightBoundaryType, rightBoundary, offsetValue));
            } catch (AnalysisException e) {
                throw new SemanticException(e.getMessage());
            }
        } else if (isApproxTopKFn(callExpr.getFn())) {
            Preconditions.checkState(CollectionUtils.isEmpty(orderByElements),
                    "Unexpected order by clause for approx_top_k()");
            Preconditions.checkState(windowFrame == null, "Unexpected window set for approx_top_k()");
            windowFrame = AnalyticWindow.DEFAULT_UNBOUNDED_WINDOW;
        }

        // Reverse the ordering and window for windows ending with UNBOUNDED FOLLOWING,
        // and not starting with UNBOUNDED PRECEDING.
        if (windowFrame != null
                && windowFrame.getRightBoundary().getBoundaryType() == AnalyticWindowBoundary.BoundaryType.UNBOUNDED_FOLLOWING
                && windowFrame.getLeftBoundary().getBoundaryType() != AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING) {
            orderByElements = OrderByElement.reverse(orderByElements);
            windowFrame = windowFrame.reverse();

            // Also flip first_value()/last_value(). For other analytic functions there is no
            // need to also change the function.
            String reversedFnName = null;

            if (callExpr.getFunctionName().equalsIgnoreCase(AnalyticExpr.FIRSTVALUE)) {
                reversedFnName = FunctionSet.LAST_VALUE;
            } else if (callExpr.getFunctionName().equalsIgnoreCase(AnalyticExpr.LASTVALUE)) {
                reversedFnName = FunctionSet.FIRST_VALUE;
            }

            if (reversedFnName != null) {
                Function analyzedFn = callExpr.getFn();
                Function builtinFn = ExprUtils.getBuiltinFunction(reversedFnName,
                        analyzedFn.getArgs(), Function.CompareMode.IS_IDENTICAL);
                Preconditions.checkState(builtinFn != null, "No builtin function %s for %s",
                        reversedFnName, analyzedFn);
                // The builtin signature uses wildcard types such as DECIMAL128(-1, -1). Keep the
                // argument and return types the analyzer resolved, or BE builds the result column
                // with an invalid precision and scale.
                // Do not rename callExpr in place: the same AST can be planned more than once (for example
                // INSERT OVERWRITE and MV refresh), and a renamed function would be reversed a second time.
                fnName = reversedFnName;
                reversedFunction = Pair.create(reversedFnName, ScalarOperatorUtil.withConcreteTypes(builtinFn,
                        analyzedFn.getArgs(), analyzedFn.getReturnType()));
            }
        }

        if (windowFrame != null
                && windowFrame.getLeftBoundary().getBoundaryType() == AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING
                && windowFrame.getRightBoundary().getBoundaryType() != AnalyticWindowBoundary.BoundaryType.PRECEDING
                && fnName.equalsIgnoreCase(AnalyticExpr.FIRSTVALUE) &&
                !callExpr.getIgnoreNulls()) {
            windowFrame = new AnalyticWindow(windowFrame.getType(), windowFrame.getLeftBoundary(),
                    new AnalyticWindowBoundary(AnalyticWindowBoundary.BoundaryType.CURRENT_ROW, null),
                    windowFrame.getPos());
        }

        // Set the default window.
        if (!orderByElements.isEmpty() && windowFrame == null) {
            windowFrame = AnalyticWindow.DEFAULT_WINDOW;
        }

        // Check if range window has order by clause
        if (windowFrame != null
                && AnalyticWindow.Type.RANGE.equals(windowFrame.getType())) {
            Preconditions.checkState(!orderByElements.isEmpty(), "Range window frame requires order by columns");
        }

        // Change first_value/last_value RANGE windows to ROWS only when peer-group semantics cannot affect the result.
        if (canRewriteRangeFirstLastValueToRows(fnName, callExpr.getIgnoreNulls(), windowFrame)) {
            windowFrame = new AnalyticWindow(AnalyticWindow.Type.ROWS, windowFrame.getLeftBoundary(),
                    windowFrame.getRightBoundary());
        }

        // remove duplicate partition expr
        Set<Expr> duplicateCheck = Sets.newHashSet();
        List<Expr> partitions = Lists.newArrayList();
        for (Expr partitionExpression : analyticExpr.getPartitionExprs()) {
            if (!duplicateCheck.contains(partitionExpression)) {
                duplicateCheck.add(partitionExpression);
                partitions.add(partitionExpression);
            }
        }
        analyticExpr.getPartitionExprs().clear();
        analyticExpr.getPartitionExprs().addAll(partitions);

        // remove duplicate sort expr
        duplicateCheck.clear();
        List<OrderByElement> orderings = Lists.newArrayList();
        for (OrderByElement orderByElement : analyticExpr.getOrderByElements()) {
            if (!duplicateCheck.contains(orderByElement.getExpr())) {
                duplicateCheck.add(orderByElement.getExpr());
                orderings.add(orderByElement);
            }
        }

        analyticExpr.getOrderByElements().clear();
        analyticExpr.getOrderByElements().addAll(orderings);
        windowFrame = withAnalyzedRangeBoundaryExprs(windowFrame, orderByElements);
        WindowOperator windowOperator = new WindowOperator(analyticExpr, analyticExpr.getPartitionExprs(),
                orderByElements, windowFrame);
        if (reversedFunction != null) {
            windowOperator.reversedFunctions.put(analyticExpr, reversedFunction);
        }
        return windowOperator;
    }

    private static AnalyticWindow withAnalyzedRangeBoundaryExprs(AnalyticWindow windowFrame,
                                                                 List<OrderByElement> orderByElements) {
        if (windowFrame == null || windowFrame.getType() != AnalyticWindow.Type.RANGE) {
            return windowFrame;
        }
        Preconditions.checkState(!orderByElements.isEmpty(), "Range window frame requires order by columns");
        OrderByElement orderByElement = orderByElements.get(0);
        if (!hasOffsetBoundary(windowFrame)) {
            return windowFrame;
        }

        Expr orderByExpr = orderByElement.getExpr();
        AnalyticWindowBoundary leftBoundary = withAnalyzedRangeBoundaryExpr(
                windowFrame.getLeftBoundary(), orderByExpr, orderByElement.getIsAsc());
        AnalyticWindowBoundary rightBoundary = withAnalyzedRangeBoundaryExpr(
                windowFrame.getRightBoundary(), orderByExpr, orderByElement.getIsAsc());
        return new AnalyticWindow(windowFrame.getType(), leftBoundary, rightBoundary, windowFrame.getPos());
    }

    private static AnalyticWindowBoundary withAnalyzedRangeBoundaryExpr(AnalyticWindowBoundary boundary, Expr orderByExpr,
                                                                       boolean orderByIsAsc) {
        if (boundary == null || !boundary.getBoundaryType().isOffset()) {
            return boundary;
        }
        return boundary.withAnalyzedRangeBoundaryExpr(buildRangeBoundaryExpr(boundary, orderByExpr, orderByIsAsc));
    }

    private static Expr buildRangeBoundaryExpr(AnalyticWindowBoundary boundary, Expr orderByExpr,
                                               boolean orderByIsAsc) {
        boolean addOffset =
                (orderByIsAsc && boundary.getBoundaryType() == AnalyticWindowBoundary.BoundaryType.FOLLOWING) ||
                        (!orderByIsAsc && boundary.getBoundaryType() == AnalyticWindowBoundary.BoundaryType.PRECEDING);
        ArithmeticExpr.Operator op = addOffset ? ArithmeticExpr.Operator.ADD : ArithmeticExpr.Operator.SUBTRACT;
        // AnalyticAnalyzer has already normalized RANGE order keys: DATE keys become DATETIME, and numeric
        // keys become the common key type. This builder only creates the boundary arithmetic expression.
        if (orderByExpr.getType().isDateType()) {
            Preconditions.checkState(orderByExpr.getType().isDatetime(),
                    "DATE RANGE order key should be cast to DATETIME before boundary expression construction");
            IntervalLiteral interval = (IntervalLiteral) boundary.getExpr();
            Expr orderKey = orderByExpr.clone();
            Expr intervalValue = TypeManager.addCastExpr(interval.getValue().clone(), IntegerType.INT);
            TimestampArithmeticExpr timestampExpr = new TimestampArithmeticExpr(
                    op, orderKey, intervalValue, interval.getUnitIdentifier().getDescription(), false);
            timestampExpr.setType(DateType.DATETIME);
            return timestampExpr;
        }

        Type rangeKeyType = orderByExpr.getType();
        Preconditions.checkState(rangeKeyType.isNumericType(), "RANGE boundary requires a numeric order key");
        Expr orderKey = orderByExpr.clone();
        Expr offset = TypeManager.addCastExpr(boundary.getExpr().clone(), rangeKeyType);
        ArithmeticExpr arithmeticExpr = new ArithmeticExpr(op, orderKey, offset);
        arithmeticExpr.setType(rangeKeyType);
        if (!rangeKeyType.isFixedPointType()) {
            return arithmeticExpr;
        }

        // key +/- offset wraps around near the limit of an integer type. Leave the boundary NULL there: BE takes a
        // NULL boundary of a non-NULL key as one beyond every key of the partition.
        LiteralExpr limit;
        if (rangeKeyType.isLargeint()) {
            limit = addOffset ? LargeIntLiteral.createMaxValue() : LargeIntLiteral.createMinValue();
        } else {
            limit = addOffset ? IntLiteral.createMaxValue(rangeKeyType) : IntLiteral.createMinValue(rangeKeyType);
        }
        ArithmeticExpr lastKey = new ArithmeticExpr(
                addOffset ? ArithmeticExpr.Operator.SUBTRACT : ArithmeticExpr.Operator.ADD, limit, offset.clone());
        lastKey.setType(rangeKeyType);
        BinaryPredicate inRange = new BinaryPredicate(
                addOffset ? BinaryType.LE : BinaryType.GE, orderByExpr.clone(), lastKey);
        inRange.setType(BooleanType.BOOLEAN);
        CaseExpr guarded = new CaseExpr(null, List.of(new CaseWhenClause(inRange, arithmeticExpr)), null);
        guarded.setType(rangeKeyType);
        return guarded;
    }

    private static boolean hasOffsetBoundary(AnalyticWindow windowFrame) {
        return windowFrame.getLeftBoundary().getBoundaryType().isOffset() ||
                windowFrame.getRightBoundary().getBoundaryType().isOffset();
    }

    private static boolean canRewriteRangeFirstLastValueToRows(String fnName, boolean ignoreNulls,
                                                               AnalyticWindow windowFrame) {
        if (windowFrame == null || windowFrame.getType() != AnalyticWindow.Type.RANGE || hasOffsetBoundary(windowFrame)) {
            return false;
        }

        boolean isFirstValue = fnName.equalsIgnoreCase(AnalyticExpr.FIRSTVALUE);
        boolean isLastValue = fnName.equalsIgnoreCase(AnalyticExpr.LASTVALUE);
        if (!isFirstValue && !isLastValue) {
            return false;
        }

        AnalyticWindowBoundary.BoundaryType leftBoundaryType = windowFrame.getLeftBoundary().getBoundaryType();
        AnalyticWindowBoundary.BoundaryType rightBoundaryType = windowFrame.getRightBoundary().getBoundaryType();
        if (leftBoundaryType == AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING
                && rightBoundaryType == AnalyticWindowBoundary.BoundaryType.UNBOUNDED_FOLLOWING) {
            return true;
        }

        return isFirstValue && !ignoreNulls
                && leftBoundaryType == AnalyticWindowBoundary.BoundaryType.UNBOUNDED_PRECEDING
                && rightBoundaryType == AnalyticWindowBoundary.BoundaryType.CURRENT_ROW;
    }

    /**
     * Reorder window function and build SortGroup
     * SortGroup represent the window functions that can be calculated in one SortNode
     * to reduce the generation of SortNode
     */
    public static List<LogicalWindowOperator> reorderWindowOperator(
            List<WindowOperator> windowOperators, ColumnRefFactory columnRefFactory, OptExprBuilder subOpt) {
        /*
         * Generate a LogicalAnalyticOperator for each group of
         * window function with the same window frame, partition and order by
         */
        List<LogicalWindowOperator> logicalWindowOperators = new ArrayList<>();
        for (WindowOperator windowOperator : windowOperators) {
            Map<ColumnRefOperator, CallOperator> analyticCall = new HashMap<>();

            for (AnalyticExpr analyticExpr : windowOperator.getWindowFunctions()) {
                // The conversion here cannot only convert functionCall,
                // because it may conflict with the function of the same name
                // in the aggregation and be converted into the expression generated on agg
                // eg. select sum(v1), sum(v1) over(order by v2) from foo
                ScalarOperator agg =
                        SqlToScalarOperatorTranslator.translate(analyticExpr, subOpt.getExpressionMapping(),
                                columnRefFactory);
                Pair<String, Function> reversedFunction = windowOperator.reversedFunctions.get(analyticExpr);
                if (reversedFunction != null) {
                    CallOperator call = (CallOperator) agg;
                    CallOperator reversedCall = new CallOperator(reversedFunction.first, call.getType(),
                            call.getChildren(), reversedFunction.second, call.isDistinct());
                    reversedCall.setIgnoreNulls(call.getIgnoreNulls());
                    agg = reversedCall;
                }
                ColumnRefOperator columnRefOperator =
                        columnRefFactory.create(agg.toString(), agg.getType(), agg.isNullable());
                analyticCall.put(columnRefOperator, (CallOperator) agg);
                subOpt.getExpressionMapping().put(analyticExpr, columnRefOperator);
            }

            List<ScalarOperator> partitions = new ArrayList<>();
            for (Expr partitionExpression : windowOperator.getPartitionExprs()) {
                ScalarOperator operator = SqlToScalarOperatorTranslator
                        .translate(partitionExpression, subOpt.getExpressionMapping(), columnRefFactory);
                partitions.add(operator);
            }

            List<Ordering> orderings = new ArrayList<>();
            for (OrderByElement orderByElement : windowOperator.getOrderByElements()) {
                ColumnRefOperator col =
                        (ColumnRefOperator) SqlToScalarOperatorTranslator
                                .translate(orderByElement.getExpr(), subOpt.getExpressionMapping(), columnRefFactory);
                orderings.add(new Ordering(col, orderByElement.getIsAsc(),
                        OrderByElement.nullsFirst(orderByElement.getNullsFirstParam())));
            }

            // Each LogicalWindowOperator will belong to a SortGroup,
            // so we need to record sortProperty to ensure that only one SortNode is enforced
            List<Ordering> sortEnforceProperty = new ArrayList<>();
            if (!windowOperator.useHashBasedPartition) {
                partitions.forEach(p -> sortEnforceProperty.add(new Ordering((ColumnRefOperator) p, true, true)));
            }
            for (Ordering ordering : orderings) {
                if (sortEnforceProperty.stream()
                        .noneMatch(sp -> sp.getColumnRef().equals(ordering.getColumnRef()))) {
                    sortEnforceProperty.add(ordering);
                }
            }

            // Translate skewColumn and skewValues if present
            ScalarOperator skewColumnOp = null;
            List<ScalarOperator> skewValueOps = List.of();
            if (windowOperator.getSkewColumn() != null) {
                skewColumnOp = SqlToScalarOperatorTranslator
                        .translate(windowOperator.getSkewColumn(), subOpt.getExpressionMapping(), columnRefFactory);
            }
            if (windowOperator.getSkewValues() != null && !windowOperator.getSkewValues().isEmpty()) {
                skewValueOps = windowOperator.getSkewValues().stream()
                        .map(v -> SqlToScalarOperatorTranslator
                                .translate(v, subOpt.getExpressionMapping(), columnRefFactory))
                        .toList();
            }

            logicalWindowOperators.add(new LogicalWindowOperator.Builder()
                    .setWindowCall(analyticCall)
                    .setPartitionExpressions(partitions)
                    .setOrderByElements(orderings)
                    .setAnalyticWindow(windowOperator.getWindow())
                    .setEnforceSortColumns(sortEnforceProperty.stream().distinct().collect(Collectors.toList()))
                    .setUseHashBasedPartition(windowOperator.useHashBasedPartition)
                    .setIsSkewed(windowOperator.isSkewed)
                    .setForceMergeSort(windowOperator.forceMergeSort)
                    .setSkewColumn(skewColumnOp)
                    .setSkewValues(skewValueOps)
                    .build());
        }

        List<LogicalWindowOperator> hashBasedWindowOperators = logicalWindowOperators.stream()
                .filter(LogicalWindowOperator::isUseHashBasedPartition)
                .collect(Collectors.toList());
        List<LogicalWindowOperator> sortBasedWindowOperators = logicalWindowOperators.stream()
                .filter(op -> !op.isUseHashBasedPartition())
                .collect(Collectors.toList());

        List<PartitionGroup<?>> partitionGroups = new ArrayList<>();

        partitionGroups.addAll(reorderHashBasedWindowOperator(hashBasedWindowOperators));
        partitionGroups.addAll(reorderSortedBasedWindowOperator(sortBasedWindowOperators));

        partitionGroups.sort(Comparator.comparingInt(p -> p.partitionExpressions.size() * -1));

        List<LogicalWindowOperator> reorderedWindowOperators = new ArrayList<>();
        for (PartitionGroup<?> partitionGroup : partitionGroups) {
            for (Object item : partitionGroup.getItems()) {
                if (item instanceof SortGroup) {
                    SortGroup sortGroup = (SortGroup) item;
                    for (LogicalWindowOperator windowOperator : sortGroup.getWindowOperators()) {
                        reorderedWindowOperators.add(new LogicalWindowOperator.Builder()
                                .withOperator(windowOperator)
                                .setEnforceSortColumns(sortGroup.getEnforceSortColumns())
                                .build());
                    }
                } else if (item instanceof LogicalWindowOperator) {
                    reorderedWindowOperators.add((LogicalWindowOperator) item);
                }
            }
        }

        return reorderedWindowOperators;
    }

    private static List<PartitionGroup<LogicalWindowOperator>> reorderHashBasedWindowOperator(
            List<LogicalWindowOperator> hashBasedWindowOperators) {

        List<PartitionGroup<LogicalWindowOperator>> partitionGroups = new ArrayList<>();

        for (LogicalWindowOperator windowOperator : hashBasedWindowOperators) {
            PartitionGroup<LogicalWindowOperator> partitionGroup = new PartitionGroup<>();
            partitionGroup.setPartitionExpressions(windowOperator.getPartitionExpressions());
            partitionGroup.addItem(windowOperator);
            partitionGroups.add(partitionGroup);
        }

        return partitionGroups;
    }

    private static List<PartitionGroup<SortGroup>> reorderSortedBasedWindowOperator(
            List<LogicalWindowOperator> sortBasedWindowOperators) {

        /*
         * Step 1.
         * SortGroup represent the window functions that can be calculated in one SortNode
         * to reduce the generation of SortNode
         */
        List<SortGroup> sortedGroups = new ArrayList<>();
        for (LogicalWindowOperator windowOperator : sortBasedWindowOperators) {
            boolean find = false;
            for (SortGroup windowInSorted : sortedGroups) {
                if (!isPrefixHyperPartitionSet(windowOperator.getPartitionExpressions(),
                        windowInSorted.getPartitionExprs())
                        && !isPrefixHyperPartitionSet(windowInSorted.getPartitionExprs(),
                        windowOperator.getPartitionExpressions())) {
                    continue;
                }

                if (isPrefixHyperSortSet(windowOperator.getEnforceSortColumns(),
                        windowInSorted.getEnforceSortColumns())) {
                    windowInSorted.setEnforceSortColumns(windowOperator.getEnforceSortColumns());
                } else if (!isPrefixHyperSortSet(windowInSorted.getEnforceSortColumns(),
                        windowOperator.getEnforceSortColumns())) {
                    continue;
                }
                if (isPrefixHyperPartitionSet(windowOperator.getPartitionExpressions(),
                        windowInSorted.getPartitionExprs())) {
                    windowInSorted.setPartitionExpressions(windowOperator.getPartitionExpressions());
                }
                windowInSorted.addWindowOperator(windowOperator);
                find = true;
                break;
            }

            if (!find) {
                SortGroup sortGroup = new SortGroup(
                        windowOperator.getEnforceSortColumns(), windowOperator.getPartitionExpressions());
                sortGroup.addWindowOperator(windowOperator);
                sortedGroups.add(sortGroup);
            }
        }

        /*
         * Step 2.
         * For Each Sort Group, Put the nodes with more partition columns at the top of the query plan
         * to ensure that the Enforce operation can meet the conditions, and only one ExchangeNode will be generated
         * If two window ops in the same sort group and same partition size, put rank-related window operator upper
         * which help PushDownLimitRankingWindowRule and PushDownPredicateRankingWindowRule rule to check plan's shape
         */
        sortedGroups.forEach(sortGroup -> sortGroup.getWindowOperators()
                .sort(Comparator
                        .<LogicalWindowOperator>comparingInt(w -> w.getPartitionExpressions().size())
                        .thenComparing(w -> {
                            String fnName = w.getWindowCall().values().iterator().next().getFnName();
                            return FunctionSet.RANK_RALATED_FUNCTIONS.contains(fnName) ? 1 : 0;
                        })));

        /*
         * Step 3.
         * The nodes with the same partition group are placed together to reduce the generation of Exchange nodes.
         */
        List<PartitionGroup<SortGroup>> partitionGroups = new ArrayList<>();
        for (SortGroup sortGroup : sortedGroups) {
            boolean find = false;
            for (PartitionGroup<SortGroup> partitionGroup : partitionGroups) {
                if (isPrefixHyperPartitionSet(sortGroup.partitionExpressions, partitionGroup.partitionExpressions)) {
                    partitionGroup.addItem(sortGroup);
                    find = true;
                    break;
                } else if (isPrefixHyperPartitionSet(partitionGroup.partitionExpressions,
                        sortGroup.partitionExpressions)) {
                    partitionGroup.setPartitionExpressions(sortGroup.partitionExpressions);
                    partitionGroup.addItem(sortGroup);
                    find = true;
                    break;
                }
            }
            if (!find) {
                PartitionGroup<SortGroup> partitionGroup = new PartitionGroup<>();
                partitionGroup.setPartitionExpressions(sortGroup.partitionExpressions);
                partitionGroup.addItem(sortGroup);
                partitionGroups.add(partitionGroup);
            }
        }
        partitionGroups.forEach(partitionGroup -> partitionGroup.items.sort(
                Comparator.comparingInt(s -> s.getPartitionExprs().size())));

        return partitionGroups;
    }

    private static boolean isPrefixHyperPartitionSet(List<ScalarOperator> hyperSet, List<ScalarOperator> subSet) {
        if (hyperSet.isEmpty() && subSet.isEmpty()) {
            return true;
        }

        return hyperSet.containsAll(subSet) && !subSet.isEmpty();
    }

    private static boolean isPrefixHyperSortSet(List<Ordering> hyperSet, List<Ordering> subSet) {
        List<List<Ordering>> partitionPrefix = IntStream.rangeClosed(0, hyperSet.size())
                .mapToObj(i -> hyperSet.subList(0, i)).collect(Collectors.toList());
        return partitionPrefix.contains(subSet);
    }

    public static boolean isAnalyticFn(Function fn) {
        return fn instanceof AggregateFunction
                && ((AggregateFunction) fn).isAnalyticFn();
    }

    public static boolean isOffsetFn(Function fn) {
        if (!isAnalyticFn(fn)) {
            return false;
        }

        return fn.functionName().equalsIgnoreCase(AnalyticExpr.LEAD) || fn.functionName().equalsIgnoreCase(AnalyticExpr.LAG);
    }

    public static boolean isNtileFn(Function fn) {
        if (!isAnalyticFn(fn)) {
            return false;
        }

        return fn.functionName().equalsIgnoreCase(AnalyticExpr.NTILE);
    }

    public static boolean isCumeFn(Function fn) {
        if (!isAnalyticFn(fn)) {
            return false;
        }

        return fn.functionName().equalsIgnoreCase(AnalyticExpr.CUMEDIST) || fn.functionName().equalsIgnoreCase(
                AnalyticExpr.PERCENTRANK);
    }

    public static boolean isRowNumberFn(Function fn) {
        if (!isAnalyticFn(fn)) {
            return false;
        }

        return fn.functionName().equalsIgnoreCase(AnalyticExpr.ROWNUMBER);
    }

    public static boolean isApproxTopKFn(Function fn) {
        if (!isAnalyticFn(fn)) {
            return false;
        }

        return fn.functionName().equalsIgnoreCase(AnalyticExpr.APPROX_TOP_K);
    }

    /**
     * check the value out of range in lag/lead() function
     */
    public static void checkDefaultValue(FunctionCallExpr call) throws AnalysisException {
        Expr val = call.getChild(2);

        if (!(val instanceof LiteralExpr)) {
            return;
        }

        if (!call.getChild(0).getType().getPrimitiveType().isNumericType()) {
            return;
        }

        double value = ExprUtils.getConstFromExpr(val);
        PrimitiveType type = call.getChild(0).getType().getPrimitiveType();
        boolean out = false;

        if (type == PrimitiveType.TINYINT) {
            if (value > Byte.MAX_VALUE) {
                out = true;
            }
        } else if (type == PrimitiveType.SMALLINT) {
            if (value > Short.MAX_VALUE) {
                out = true;
            }
        } else if (type == PrimitiveType.INT) {
            if (value > Integer.MAX_VALUE) {
                out = true;
            }
        } else if (type == PrimitiveType.BIGINT) {
            if (value > Long.MAX_VALUE) {
                out = true;
            }
        } else if (type == PrimitiveType.FLOAT) {
            if (value > Float.MAX_VALUE) {
                out = true;
            }
        } else if (type == PrimitiveType.DOUBLE) {
            if (value > Double.MAX_VALUE) {
                out = true;
            }
        } else {
            return;
        }

        if (out) {
            throw new AnalysisException("Column type="
                    + call.getChildren().get(0).getType() + ", value is out of range ");
        }
    }

    /**
     * SortGroup represent the window functions that can be calculated in one SortNode
     * to reduce the generation of SortNode
     * eg. select sum(v1) over(partition by v2 order by v3), avg(v1) over(partition by v2 order by v3, v1) from t0;
     * sort(v3, v1) satisfy the demand of sort(v3), so two window operator will place in the same sortGroup
     */
    public static class SortGroup {
        private final List<LogicalWindowOperator> windowOperators = new ArrayList<>();
        private List<Ordering> enforceSortColumns;
        private List<ScalarOperator> partitionExpressions;

        public SortGroup(List<Ordering> enforceSortColumns, List<ScalarOperator> partitionExpressions) {
            this.enforceSortColumns = enforceSortColumns;
            this.partitionExpressions = partitionExpressions;
        }

        public List<ScalarOperator> getPartitionExprs() {
            return partitionExpressions;
        }

        public void setPartitionExpressions(List<ScalarOperator> partitionExpressions) {
            this.partitionExpressions = partitionExpressions;
        }

        public List<Ordering> getEnforceSortColumns() {
            if (enforceSortColumns == null) {
                return new ArrayList<>();
            } else {
                return enforceSortColumns;
            }
        }

        public void setEnforceSortColumns(List<Ordering> enforceSortColumns) {
            this.enforceSortColumns = enforceSortColumns;
        }

        public void addWindowOperator(LogicalWindowOperator windowOperator) {
            windowOperators.add(windowOperator);
        }

        public List<LogicalWindowOperator> getWindowOperators() {
            return windowOperators;
        }
    }

    public static class PartitionGroup<T> {
        private final List<T> items;
        private List<ScalarOperator> partitionExpressions;

        public PartitionGroup() {
            items = new ArrayList<>();
        }

        public void addItem(T item) {
            items.add(item);
        }

        public List<T> getItems() {
            return items;
        }

        public void setPartitionExpressions(
                List<ScalarOperator> partitionExpressions) {
            this.partitionExpressions = partitionExpressions;
        }
    }

    public static class WindowOperator {
        private final List<AnalyticExpr> windowFunctions = Lists.newArrayList();
        // first_value/last_value evaluated as the other one because the window is reversed, keyed by identity.
        private final Map<AnalyticExpr, Pair<String, Function>> reversedFunctions = new IdentityHashMap<>();
        private final List<Expr> partitionExprs;
        private final List<Expr> orderedPartitionExprs;
        private List<OrderByElement> orderByElements;
        private final AnalyticWindow window;
        private final boolean useHashBasedPartition;
        // If there are multiply window functions sharing the same window clause but only one of which has skew hint,
        // it will be also treated as the same window clause. So this field should not be involved in the equals and
        // hashCode method.
        private boolean isSkewed;
        // Set by the [merge_sort] hint. Like isSkewed, it must stay out of equals/hashCode so that
        // window functions sharing a window clause still merge into one WindowOperator when only
        // some of them carry the hint.
        private boolean forceMergeSort;

        // Skew hint with explicit column and values: [skew|t.column(value1, value2, ...)]
        private Expr skewColumn;
        private List<Expr> skewValues;

        public WindowOperator(AnalyticExpr analyticExpr, List<Expr> partitionExprs,
                              List<OrderByElement> orderByElements, AnalyticWindow window) {
            this.windowFunctions.add(analyticExpr);
            this.partitionExprs = partitionExprs;
            // AnalyticExpr with the iso-window can merged into one WindowOperator;
            // partition exprs are unordered, the same partition exprs may have
            // different permutations, so we sort them for normalization and it used for equals
            // and hashCode methods.
            this.orderedPartitionExprs = Optional.ofNullable(partitionExprs)
                    .map(partitions -> partitions.stream().sorted(Comparator.comparing(ExprToSql::toSql)).toList())
                    .orElse(List.of());
            this.orderByElements = orderByElements;
            this.window = window;
            SessionVariable sessionVariable = ConnectContext.get().getSessionVariable();
            if (!partitionExprs.isEmpty() && orderByElements.isEmpty()) {
                if (!sessionVariable.isEnablePipelineEngine()) {
                    this.useHashBasedPartition = false;
                } else {
                    if (analyticExpr.getPartitionHint() == null) {
                        // Respect session variable if there is no hint
                        this.useHashBasedPartition = sessionVariable.getWindowPartitionMode() == 2;
                    } else {
                        // Respect hint if it exists
                        this.useHashBasedPartition = analyticExpr.isUseHashBasedPartition();
                    }
                }
            } else {
                this.useHashBasedPartition = false;
            }
            if (!partitionExprs.isEmpty()) {
                this.isSkewed = analyticExpr.isSkewed();
                this.skewColumn = analyticExpr.getSkewColumn();
                this.skewValues = analyticExpr.getSkewValues();
                this.forceMergeSort = analyticExpr.isForceMergeSort();
            } else {
                this.isSkewed = false;
                this.skewColumn = null;
                this.skewValues = List.of();
                this.forceMergeSort = false;
            }
        }

        public void addFunction(AnalyticExpr analyticExpr, WindowOperator standardized) {
            if (!windowFunctions.contains(analyticExpr)) {
                windowFunctions.add(analyticExpr);
                Pair<String, Function> reversedFunction = standardized.reversedFunctions.get(analyticExpr);
                if (reversedFunction != null) {
                    reversedFunctions.put(analyticExpr, reversedFunction);
                }
            }
        }

        public List<AnalyticExpr> getWindowFunctions() {
            return windowFunctions;
        }

        public List<Expr> getPartitionExprs() {
            return partitionExprs;
        }

        public List<OrderByElement> getOrderByElements() {
            return orderByElements;
        }

        public void setOrderByElements(List<OrderByElement> orderByElements) {
            this.orderByElements = orderByElements;
        }

        public AnalyticWindow getWindow() {
            return window;
        }

        public boolean isSkewed() {
            return isSkewed;
        }

        public void setSkewed() {
            this.isSkewed = true;
        }

        public boolean isForceMergeSort() {
            return forceMergeSort;
        }

        public void setForceMergeSort() {
            this.forceMergeSort = true;
        }

        public void setSkewColumn(Expr skewColumn) {
            this.skewColumn = skewColumn;
        }

        public void setSkewValues(List<Expr> skewValues) {
            this.skewValues = skewValues;
        }

        public Expr getSkewColumn() {
            return skewColumn;
        }

        public List<Expr> getSkewValues() {
            return skewValues;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            WindowOperator that = (WindowOperator) o;
            return Objects.equals(orderedPartitionExprs, that.orderedPartitionExprs) &&
                    Objects.equals(orderByElements, that.orderByElements) &&
                    Objects.equals(window, that.window) &&
                    Objects.equals(useHashBasedPartition, that.useHashBasedPartition);
        }

        @Override
        public int hashCode() {
            return Objects.hash(orderedPartitionExprs, orderByElements, window, useHashBasedPartition);
        }
    }
}
