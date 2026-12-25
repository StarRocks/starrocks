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

package com.starrocks.sql.optimizer.rule.tree.lazymaterialize;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.LanceTable;
import com.starrocks.common.Pair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.LogicalProperty;
import com.starrocks.sql.optimizer.operator.physical.PhysicalLanceScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.ColumnDict;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;

import java.util.List;
import java.util.Map;

final class LanceScanLazyMaterializationSupport implements LazyMaterializationSupport {
    private static final String ROW_SOURCE = "_row_source_id";
    private static final String ROW_ID = "_rowid";

    @Override
    public boolean supports(PhysicalScanOperator scan) {
        ConnectContext context = ConnectContext.get();
        if (context == null || !context.getSessionVariable().isEnableLanceLateMaterialization()) {
            return false;
        }
        LanceTable table = (LanceTable) scan.getTable();
        // Both phases must resolve the same directory snapshot. Never shadow a physical column.
        return table.getDatasetVersion() > 0 && table.getColumn(ROW_SOURCE) == null && table.getColumn(ROW_ID) == null;
    }

    @Override
    public ColumnRefSet predicateUsedColumns(PhysicalScanOperator scan) {
        ColumnRefSet used = ((PhysicalLanceScanOperator) scan).getScanOperatorPredicates().getUsedColumns();
        if (scan.getPredicate() != null) {
            used.union(scan.getPredicate().getUsedColumns());
        }
        return used;
    }

    @Override
    public List<ColumnRefOperator> addRowIdColumns(PhysicalScanOperator scan, ColumnRefFactory factory) {
        // Lance row IDs are unsigned. Use the native reader's lossless UInt64 mapping.
        Type rowType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 20, 0);
        return List.of(locator(scan, factory, ROW_SOURCE, IntegerType.INT), locator(scan, factory, ROW_ID, rowType));
    }

    private ColumnRefOperator locator(PhysicalScanOperator scan, ColumnRefFactory factory, String name, Type type) {
        ColumnRefOperator ref = factory.create(name, type, true);
        factory.updateColumnRefToColumns(ref, new Column(name, type, true), scan.getTable());
        return ref;
    }

    @Override
    public Pair<Integer, ColumnDict> getGlobalDict(PhysicalScanOperator scan, ColumnRefOperator column) {
        return null;
    }

    @Override
    public OptExpression updateOutputColumns(OptExpression scan, Map<ColumnRefOperator, Column> outputs) {
        PhysicalLanceScanOperator updated = new PhysicalLanceScanOperator.Builder()
                .withOperator((PhysicalLanceScanOperator) scan.getOp())
                .setColRefToColumnMetaMap(outputs)
                .setEnableGlobalLateMaterialization(true)
                .build();
        OptExpression result = OptExpression.builder().with(scan).setOp(updated).build();
        LogicalProperty property = new LogicalProperty(scan.getLogicalProperty());
        property.setOutputColumns(new ColumnRefSet(outputs.keySet()));
        result.setLogicalProperty(property);
        return result;
    }
}
