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

package com.starrocks.sql.plan;

import com.starrocks.catalog.Column;
import com.starrocks.planner.HdfsScanNode;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.physical.PhysicalHiveScanOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalTopNOperator;

// Restrict the optimization to a root TopN directly over an unfiltered Hive scan.
// Keep both TopN stages: priority is a hint and asynchronous file listing can reorder ranges.
final class HivePartitionTopNRule {
    private HivePartitionTopNRule() {
    }

    private static boolean eligible(PhysicalTopNOperator top, long threshold) {
        return top.getLimit() > 0 && top.getLimit() <= threshold && top.getOffset() == 0
                && top.getTopNType() == TopNType.ROW_NUMBER && !top.isEnforced()
                && top.getOrderSpec().getOrderDescs().size() == 1 && top.getPredicate() == null
                && (top.getPartitionByColumns() == null || top.getPartitionByColumns().isEmpty())
                && (top.getPreAggCall() == null || top.getPreAggCall().isEmpty());
    }

    static void apply(ExecPlan context, OptExpression scanExpr, HdfsScanNode scan) {
        if (context.getConnectContext() == null) {
            return;
        }
        long threshold = context.getConnectContext().getSessionVariable().getHivePartitionTopnThreshold();
        OptExpression root = context.getPhysicalPlan();
        if (threshold <= 0 || root == null || !(root.getOp() instanceof PhysicalTopNOperator top)
                || !eligible(top, threshold)) {
            return;
        }
        OptExpression child = root.inputAt(0);
        if (top.isSplit()) {
            if (!(child.getOp() instanceof PhysicalTopNOperator partial) || !eligible(partial, threshold)
                    || partial.getLimit() != top.getLimit()
                    || !partial.getOrderSpec().getOrderDescs().equals(top.getOrderSpec().getOrderDescs())) {
                return;
            }
            child = child.inputAt(0);
        }
        if (child != scanExpr || !(child.getOp() instanceof PhysicalHiveScanOperator source)
                || source.hasLimit() || source.getPredicate() != null || source.getProjection() != null
                || !scan.getScanNodePredicates().getNonPartitionConjuncts().isEmpty()
                || !scan.getScanNodePredicates().getNoEvalPartitionConjuncts().isEmpty()) {
            return;
        }
        Ordering order = top.getOrderSpec().getOrderDescs().get(0);
        Column key = source.getColRefToColumnMetaMap().get(order.getColumnRef());
        if (key == null || !(key.getType().isVarchar() || key.getType().isDate() || key.getType().isIntegerType())) {
            return;
        }
        if (scan.getHiveTable().getPartitionColumnNames().contains(key.getName())) {
            scan.setPartitionTopN(top.getLimit());
        }
    }
}
