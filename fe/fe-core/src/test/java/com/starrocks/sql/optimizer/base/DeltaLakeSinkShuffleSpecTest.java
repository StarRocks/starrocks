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

import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.sql.optimizer.base.ConnectorSinkShuffleSpec.PreOptimizeResult;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

public class DeltaLakeSinkShuffleSpecTest {
    private static DeltaLakeTable table(List<String> partitionColumns) {
        DeltaLakeTable table = Mockito.mock(DeltaLakeTable.class);
        Mockito.when(table.getPartitionColumnNames()).thenReturn(partitionColumns);
        return table;
    }

    @Test
    public void testTheSpecIsChosenForADeltaLakeTable() {
        DeltaLakeTable table = table(List.of("p"));
        ConnectorSinkShuffleSpec spec = ConnectorSinkShuffleSpec.forTable(table).orElseThrow();
        Assertions.assertInstanceOf(DeltaLakeSinkShuffleSpec.class, spec);
        Assertions.assertSame(table, spec.table());
        // only FORCE shuffles: the adaptive estimate would list every file of the snapshot
        Assertions.assertFalse(spec.shouldEnableAdaptiveGlobalShuffle(null, null));
    }

    @Test
    public void testThePartitionColumnsAreTheTrailingOutputColumns() {
        DeltaLakeSinkShuffleSpec spec = new DeltaLakeSinkShuffleSpec(table(List.of("p1", "p2")));
        List<ColumnRefOperator> output = List.of(new ColumnRefOperator(10, IntegerType.INT, "c", true),
                new ColumnRefOperator(11, IntegerType.INT, "p1", true),
                new ColumnRefOperator(12, IntegerType.INT, "p2", true));

        PreOptimizeResult result = spec.prepare(null, output, null, null, null);

        Assertions.assertEquals(List.of(11, 12), result.partitionColumnIDs);
    }

    @Test
    public void testAnUnpartitionedTableHasNoShuffleKey() {
        DeltaLakeSinkShuffleSpec spec = new DeltaLakeSinkShuffleSpec(table(List.of()));
        List<ColumnRefOperator> output = List.of(new ColumnRefOperator(10, IntegerType.INT, "c", true));

        PreOptimizeResult result = spec.prepare(null, output, null, null, null);

        Assertions.assertTrue(result.partitionColumnIDs.isEmpty());
    }
}
