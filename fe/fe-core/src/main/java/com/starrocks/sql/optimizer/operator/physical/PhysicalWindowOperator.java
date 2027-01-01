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

package com.starrocks.sql.optimizer.operator.physical;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.starrocks.sql.ast.expression.AnalyticWindow;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.RowOutputInfo;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.ColumnOutputInfo;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.starrocks.sql.optimizer.operator.OperatorType.PHYSICAL_WINDOW;

public class PhysicalWindowOperator extends PhysicalOperator {
    private final Map<ColumnRefOperator, CallOperator> analyticCall;
    private final List<ScalarOperator> partitionExpressions;
    private final List<Ordering> orderByElements;
    private final AnalyticWindow analyticWindow;
    private final List<Ordering> enforceOrderBy;
    private final boolean useHashBasedPartition;
    private final boolean isSkewed;

    /**
     * Feed the AnalyticNode from a single globally-ordered stream instead of hash-shuffling the
     * partition keys. Set by the [merge_sort] hint.
     */
    private final boolean forceMergeSort;

    // Skew hint with explicit column and values: [skew|t.column(value1, value2, ...)]
    private final ScalarOperator skewColumn;
    private final List<ScalarOperator> skewValues;

    // only true when rank <=1 with preAgg optimization is triggered, imply this window should merge input instead of update
    // please refer to PushDownPredicateRankingWindowRule and PushDownLimitRankingWindowRule  for more details
    private boolean inputIsBinary;

    public PhysicalWindowOperator(Map<ColumnRefOperator, CallOperator> analyticCall,
                                  List<ScalarOperator> partitionExpressions,
                                  List<Ordering> orderByElements,
                                  AnalyticWindow analyticWindow,
                                  List<Ordering> enforceOrderBy,
                                  boolean useHashBasedPartition,
                                  boolean isSkewed,
                                  ScalarOperator skewColumn,
                                  List<ScalarOperator> skewValues,
                                  boolean forceMergeSort,
                                  boolean inputIsBinary,
                                  long limit,
                                  ScalarOperator predicate,
                                  Projection projection) {
        super(PHYSICAL_WINDOW);
        this.analyticCall = analyticCall;
        this.partitionExpressions = partitionExpressions;
        this.orderByElements = orderByElements;
        this.analyticWindow = analyticWindow;
        this.enforceOrderBy = enforceOrderBy;
        this.useHashBasedPartition = useHashBasedPartition;
        this.isSkewed = isSkewed;
        this.skewColumn = skewColumn;
        this.skewValues = skewValues;
        this.forceMergeSort = forceMergeSort;
        this.inputIsBinary = inputIsBinary;
        this.limit = limit;
        this.predicate = predicate;
        this.projection = projection;
    }

    public Map<ColumnRefOperator, CallOperator> getAnalyticCall() {
        return analyticCall;
    }

    /** Copy execution bindings without weakening the immutability of window settings. */
    public PhysicalWindowOperator withAnalyticCalls(Map<ColumnRefOperator, CallOperator> calls) {
        PhysicalWindowOperator result = new PhysicalWindowOperator(ImmutableMap.copyOf(calls), partitionExpressions,
                orderByElements, analyticWindow, enforceOrderBy, useHashBasedPartition, isSkewed, skewColumn,
                skewValues, forceMergeSort, inputIsBinary, limit, predicate, projection);
        result.orderSpec = orderSpec;
        result.distributionSpec = distributionSpec;
        result.predicateCommonOperators = predicateCommonOperators;
        result.salt = salt;
        result.equivalentOp = equivalentOp;
        result.opRuleBits = (BitSet) opRuleBits.clone();
        result.opAppliedMVs = new HashSet<>(opAppliedMVs);
        result.planNodeId = planNodeId;
        result.operatorId = operatorId;
        // Leave rowOutputInfo and domainProperty unset: these derived caches must describe the new bindings.
        return result;
    }

    public List<ScalarOperator> getPartitionExpressions() {
        return partitionExpressions;
    }

    public List<Ordering> getOrderByElements() {
        return orderByElements;
    }

    public AnalyticWindow getAnalyticWindow() {
        return analyticWindow;
    }

    public List<Ordering> getEnforceOrderBy() {
        return enforceOrderBy;
    }

    public boolean isUseHashBasedPartition() {
        return useHashBasedPartition;
    }

    public boolean isSkewed() {
        return isSkewed;
    }

    public ScalarOperator getSkewColumn() {
        return skewColumn;
    }

    public List<ScalarOperator> getSkewValues() {
        return skewValues;
    }

    public boolean isForceMergeSort() {
        return forceMergeSort;
    }

    public boolean isInputIsBinary() {
        return inputIsBinary;
    }

    @Override
    public RowOutputInfo deriveRowOutputInfo(List<OptExpression> inputs) {
        List<ColumnOutputInfo> columnOutputInfoList = Lists.newArrayList();
        for (Map.Entry<ColumnRefOperator, CallOperator> entry : analyticCall.entrySet()) {
            columnOutputInfoList.add(new ColumnOutputInfo(entry.getKey(), entry.getValue()));
        }
        for (ColumnOutputInfo entry : inputs.get(0).getRowOutputInfo().getColumnOutputInfo()) {
            columnOutputInfoList.add(new ColumnOutputInfo(entry.getColumnRef(), entry.getColumnRef()));
        }
        return new RowOutputInfo(columnOutputInfoList);
    }

    @Override
    public <R, C> R accept(OperatorVisitor<R, C> visitor, C context) {
        return visitor.visitPhysicalAnalytic(this, context);
    }

    @Override
    public <R, C> R accept(OptExpressionVisitor<R, C> visitor, OptExpression optExpression, C context) {
        return visitor.visitPhysicalAnalytic(optExpression, context);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (!super.equals(o)) {
            return false;
        }

        PhysicalWindowOperator that = (PhysicalWindowOperator) o;
        return Objects.equals(analyticCall, that.analyticCall) &&
                Objects.equals(partitionExpressions, that.partitionExpressions) &&
                Objects.equals(orderByElements, that.orderByElements) &&
                Objects.equals(analyticWindow, that.analyticWindow) &&
                Objects.equals(useHashBasedPartition, that.useHashBasedPartition) &&
                Objects.equals(isSkewed, that.isSkewed) &&
                Objects.equals(forceMergeSort, that.forceMergeSort) &&
                Objects.equals(skewColumn, that.skewColumn) &&
                Objects.equals(skewValues, that.skewValues) &&
                Objects.equals(inputIsBinary, that.inputIsBinary);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), analyticCall, partitionExpressions, orderByElements, analyticWindow,
                useHashBasedPartition, isSkewed, forceMergeSort, skewColumn, skewValues, inputIsBinary);
    }

    @Override
    public ColumnRefSet getUsedColumns() {
        ColumnRefSet set = super.getUsedColumns();
        analyticCall.values().forEach(d -> set.union(d.getUsedColumns()));
        partitionExpressions.forEach(d -> set.union(d.getUsedColumns()));
        orderByElements.forEach(o -> set.union(o.getColumnRef()));
        return set;
    }
}
