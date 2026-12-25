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

package com.starrocks.sql.optimizer.operator.logical;

import com.google.common.base.Preconditions;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.LanceTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.lance.LanceAnnQuery;
import com.starrocks.sql.ast.VectorSearchRelation;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.Map;
import java.util.Objects;

public class LogicalLanceScanOperator extends LogicalScanOperator {
    private LanceAnnQuery annQuery;
    private VectorSearchRelation.Options searchOptions;
    private ScanOperatorPredicates predicates = new ScanOperatorPredicates();

    public LogicalLanceScanOperator(Table table,
                                   Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                   Map<Column, ColumnRefOperator> columnMetaToColRefMap,
                                   long limit, ScalarOperator predicate) {
        this(table, colRefToColumnMetaMap, columnMetaToColRefMap, limit, predicate, null);
    }

    public LogicalLanceScanOperator(Table table,
                                   Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                   Map<Column, ColumnRefOperator> columnMetaToColRefMap,
                                   long limit, ScalarOperator predicate, VectorSearchRelation.Options searchOptions) {
        super(OperatorType.LOGICAL_LANCE_SCAN, table, colRefToColumnMetaMap, columnMetaToColRefMap, limit,
                predicate, null);
        Preconditions.checkState(table instanceof LanceTable);
        this.searchOptions = searchOptions;
    }

    private LogicalLanceScanOperator() {
        super(OperatorType.LOGICAL_LANCE_SCAN);
    }

    @Override
    public <R, C> R accept(OperatorVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalLanceScan(this, context);
    }

    @Override
    public ScanOperatorPredicates getScanOperatorPredicates() {
        return this.predicates;
    }

    @Override
    public void setScanOperatorPredicates(ScanOperatorPredicates predicates) {
        this.predicates = predicates;
    }

    public LanceAnnQuery getAnnQuery() {
        return annQuery;
    }

    public VectorSearchRelation.Options getSearchOptions() {
        return searchOptions;
    }

    @Override
    public boolean equals(Object other) {
        return super.equals(other) && Objects.equals(annQuery, ((LogicalLanceScanOperator) other).annQuery)
                && Objects.equals(searchOptions, ((LogicalLanceScanOperator) other).searchOptions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), annQuery, searchOptions);
    }

    public static class Builder
            extends LogicalScanOperator.Builder<LogicalLanceScanOperator, LogicalLanceScanOperator.Builder> {

        @Override
        protected LogicalLanceScanOperator newInstance() {
            return new LogicalLanceScanOperator();
        }

        @Override
        public LogicalLanceScanOperator.Builder withOperator(LogicalLanceScanOperator scanOperator) {
            super.withOperator(scanOperator);
            builder.predicates = scanOperator.predicates.clone();
            builder.annQuery = scanOperator.annQuery;
            builder.searchOptions = scanOperator.searchOptions;
            return this;
        }

        public Builder setAnnQuery(LanceAnnQuery query) {
            builder.annQuery = query;
            return this;
        }
    }
}
