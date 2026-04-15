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

import com.google.common.collect.Lists;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptExpressionVisitor;
import com.starrocks.sql.optimizer.RowOutputInfo;
import com.starrocks.sql.optimizer.operator.ColumnOutputInfo;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public class PhysicalCTEConsumeOperator extends PhysicalOperator {
    private final int cteId;

    // Value type is ScalarOperator (not ColumnRefOperator) so that CloneDuplicateColRefRule
    // can wrap duplicated producer column refs in a CloneOperator in place. At construction
    // time the values are always ColumnRefOperator; CloneOperator values are only introduced
    // by CloneDuplicateColRefRule near the end of optimization.
    private final Map<ColumnRefOperator, ScalarOperator> cteOutputColumnRefMap;

    private final Map<Integer, ScalarOperator> globalDictsExpr;

<<<<<<< HEAD
    public PhysicalCTEConsumeOperator(int cteId, Map<ColumnRefOperator, ScalarOperator> cteOutputColumnRefMap,
=======
    public PhysicalCTEConsumeOperator(int cteId, Map<ColumnRefOperator, ColumnRefOperator> cteOutputColumnRefMap,
>>>>>>> 71e9b33 ([Enhancement] Implemneting suport for dictification for CTEConsume and CTEProduce operators (#71169))
                                      long limit, ScalarOperator predicate, Projection projection,
                                      Map<Integer, ScalarOperator> globalDictExprs) {
        super(OperatorType.PHYSICAL_CTE_CONSUME);
        this.cteId = cteId;
        this.cteOutputColumnRefMap = cteOutputColumnRefMap;
        this.limit = limit;
        this.predicate = predicate;
        this.projection = projection;
        this.globalDictsExpr = globalDictExprs;
    }

    public int getCteId() {
        return cteId;
    }

    public Map<ColumnRefOperator, ScalarOperator> getCteOutputColumnRefMap() {
        return cteOutputColumnRefMap;
    }

    @Override
    public RowOutputInfo deriveRowOutputInfo(List<OptExpression> inputs) {
        List<ColumnOutputInfo> entryList = Lists.newArrayList();
        for (Map.Entry<ColumnRefOperator, ScalarOperator> entry : cteOutputColumnRefMap.entrySet()) {
            entryList.add(new ColumnOutputInfo(entry.getKey(), entry.getValue()));
        }
        return new RowOutputInfo(entryList);
    }

    @Override
    public <R, C> R accept(OptExpressionVisitor<R, C> visitor, OptExpression optExpression, C context) {
        return visitor.visitPhysicalCTEConsume(optExpression, context);
    }

    @Override
    public <R, C> R accept(OperatorVisitor<R, C> visitor, C context) {
        return visitor.visitPhysicalCTEConsume(this, context);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (!super.equals(o)) {
            return false;
        }

        PhysicalCTEConsumeOperator that = (PhysicalCTEConsumeOperator) o;
        return Objects.equals(cteId, that.cteId) &&
                Objects.equals(cteOutputColumnRefMap, that.cteOutputColumnRefMap);
    }

    public Map<Integer, ScalarOperator> getGlobalDictsExpr() {
        return this.globalDictsExpr;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), cteId, cteOutputColumnRefMap);
    }

    @Override
    public String toString() {
        return "PhysicalCTEConsumeOperator{" +
                "cteId='" + cteId + '\'' +
                ", limit=" + limit +
                ", predicate=" + predicate +
                ", outputColumns='" + getCteOutputColumnRefMap() + '\'' +
                '}';
    }
}
