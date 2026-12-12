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
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.connector.paimon.PaimonAnnQuery;
import com.starrocks.connector.paimon.PaimonAppliedConjunctResolver;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.ScanOperatorPredicates;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.scan.AppliedConjunctResolver;

import java.util.Map;
import java.util.Objects;

public class LogicalPaimonScanOperator extends LogicalScanOperator {
    private ScanOperatorPredicates predicates = new ScanOperatorPredicates();
    private boolean hasUnknownColumn;
    private PaimonAnnQuery annQuery;

    public LogicalPaimonScanOperator(Table table,
                                     Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                     Map<Column, ColumnRefOperator> columnMetaToColRefMap,
                                     long limit, ScalarOperator predicate) {
        this(table, colRefToColumnMetaMap, columnMetaToColRefMap, limit, predicate, TvrTableSnapshot.empty());
    }

    public LogicalPaimonScanOperator(Table table,
                                     Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
                                     Map<Column, ColumnRefOperator> columnMetaToColRefMap,
                                     long limit, ScalarOperator predicate, TvrVersionRange versionRange) {
        super(OperatorType.LOGICAL_PAIMON_SCAN, table, colRefToColumnMetaMap, columnMetaToColRefMap, limit,
                predicate, null, versionRange);
        Preconditions.checkState(table instanceof PaimonTable);
    }

    private LogicalPaimonScanOperator() {
        super(OperatorType.LOGICAL_PAIMON_SCAN);
    }

    @Override
    public <R, C> R accept(OperatorVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalPaimonScan(this, context);
    }

    @Override
    public ScanOperatorPredicates getScanOperatorPredicates() {
        return this.predicates;
    }

    @Override
    public boolean isEmptyOutputRows() {
        return !table.isUnPartitioned() && predicates.getSelectedPartitionIds().isEmpty();
    }

    public boolean hasUnknownColumn() {
        return hasUnknownColumn;
    }

    public void setHasUnknownColumn(boolean hasUnknownColumn) {
        this.hasUnknownColumn = hasUnknownColumn;
    }


    @Override
    public void setScanOperatorPredicates(ScanOperatorPredicates predicates) {
        this.predicates = predicates;
    }

    public PaimonAnnQuery getAnnQuery() {
        return annQuery;
    }

    @Override
    public boolean equals(Object other) {
        return super.equals(other) && Objects.equals(annQuery, ((LogicalPaimonScanOperator) other).annQuery);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), annQuery);
    }

    public static class Builder
            extends LogicalScanOperator.Builder<LogicalPaimonScanOperator, LogicalPaimonScanOperator.Builder> {

        @Override
        protected LogicalPaimonScanOperator newInstance() {
            return new LogicalPaimonScanOperator();
        }

        @Override
        public LogicalPaimonScanOperator.Builder withOperator(LogicalPaimonScanOperator scanOperator) {
            super.withOperator(scanOperator);
            builder.predicates = scanOperator.predicates.clone();
            builder.hasUnknownColumn = scanOperator.hasUnknownColumn;
            builder.annQuery = scanOperator.annQuery;
            return this;
        }

        public Builder setAnnQuery(PaimonAnnQuery annQuery) {
            builder.annQuery = annQuery;
            return this;
        }
    }

    @Override
    public AppliedConjunctResolver appliedConjunctResolver() {
        return PaimonAppliedConjunctResolver.INSTANCE;
    }
}
