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

package com.starrocks.sql.optimizer.base;

import com.google.common.collect.Lists;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Table;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;

import java.util.List;

/**
 * Delta Lake {@link ConnectorSinkShuffleSpec}. Delta partition columns are identity columns, and the sink takes its
 * output as the data columns followed by the partition columns, so the hash key is the trailing output columns.
 *
 * <p>Only FORCE shuffles. The adaptive check estimates the partition count from the table's partitions, which for Delta
 * lists every file of the snapshot.
 */
public class DeltaLakeSinkShuffleSpec implements ConnectorSinkShuffleSpec {
    private final DeltaLakeTable deltaLakeTable;

    public DeltaLakeSinkShuffleSpec(DeltaLakeTable deltaLakeTable) {
        this.deltaLakeTable = deltaLakeTable;
    }

    @Override
    public Table table() {
        return deltaLakeTable;
    }

    @Override
    public boolean shouldEnableAdaptiveGlobalShuffle(InsertStmt insertStmt, SessionVariable sv) {
        return false;
    }

    @Override
    public PreOptimizeResult prepare(InsertStmt insertStmt,
                                     List<ColumnRefOperator> outputColumns,
                                     ColumnRefFactory columnRefFactory,
                                     OptExpression root,
                                     ColumnRefSet requiredColumns) {
        int partitionCount = deltaLakeTable.getPartitionColumnNames().size();
        List<Integer> partitionColumnIds = Lists.newArrayList();
        for (ColumnRefOperator column : outputColumns.subList(outputColumns.size() - partitionCount,
                outputColumns.size())) {
            partitionColumnIds.add(column.getId());
        }
        return new PreOptimizeResult(root, requiredColumns, partitionColumnIds);
    }
}
