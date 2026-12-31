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

package com.starrocks.connector.delta;

import com.starrocks.catalog.Column;
import com.starrocks.type.IntegerType;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class DeltaLakeWriteLayoutTest {
    private static List<Column> columns(String... names) {
        return java.util.Arrays.stream(names).map(name -> new Column(name, IntegerType.INT)).toList();
    }

    @Test
    public void testPartitionColumnsMoveAfterTheDataColumns() {
        List<Column> schema = columns("dt", "id", "region", "name");
        List<Integer> order = DeltaLakeWriteLayout.sinkOrder(schema, List.of("region", "dt"));
        assertEquals(List.of(1, 3, 2, 0), order);
        assertEquals(List.of("id", "name", "region", "dt"),
                DeltaLakeWriteLayout.inSinkOrder(schema, order).stream().map(Column::getName).toList());
    }

    @Test
    public void testUnpartitionedKeepsSchemaOrderAndPartitionNamesAreCaseInsensitive() {
        List<Column> schema = columns("a", "B", "c");
        assertEquals(List.of(0, 1, 2), DeltaLakeWriteLayout.sinkOrder(schema, List.of()));
        assertEquals(List.of(0, 2, 1), DeltaLakeWriteLayout.sinkOrder(schema, List.of("b")));
        assertThrows(RuntimeException.class, () -> DeltaLakeWriteLayout.sinkOrder(schema, List.of("missing")));
    }

    private static StructType wideSchema(int columns) {
        StructType schema = new StructType();
        for (int i = 0; i < columns; i++) {
            schema = schema.add("c" + i, LongType.LONG);
        }
        return schema;
    }

    @Test
    public void testStatsColumnsDefaultToTheFirst32Columns() {
        List<String> stats = DeltaLakeWriteLayout.statsColumns(wideSchema(40), List.of(), Map.of());
        assertEquals(32, stats.size());
        assertEquals("c0", stats.get(0));
        assertEquals("c31", stats.get(31));
    }

    @Test
    public void testNumIndexedColsAndPartitionColumns() {
        // partition columns are not data columns, so they use none of the limit
        List<String> stats = DeltaLakeWriteLayout.statsColumns(wideSchema(6), List.of("c0", "C1"),
                Map.of("delta.dataSkippingNumIndexedCols", "3"));
        assertEquals(List.of("c2", "c3", "c4"), stats);
        assertEquals(List.of(), DeltaLakeWriteLayout.statsColumns(wideSchema(6), List.of(),
                Map.of("delta.dataSkippingNumIndexedCols", "0")));
        assertEquals(6, DeltaLakeWriteLayout.statsColumns(wideSchema(6), List.of(),
                Map.of("delta.dataSkippingNumIndexedCols", "-1")).size());
        assertEquals(6, DeltaLakeWriteLayout.statsColumns(wideSchema(6), List.of(),
                Map.of("delta.dataSkippingNumIndexedCols", "not a number")).size());
    }

    @Test
    public void testStatsColumnsPropertyWinsAndOnlyTopLevelPrimitivesCount() {
        StructType schema = new StructType().add("a", LongType.LONG).add("b", StringType.STRING)
                .add("s", new StructType().add("x", LongType.LONG).add("y", LongType.LONG))
                .add("arr", new ArrayType(LongType.LONG, true)).add("d", DateType.DATE);
        assertEquals(List.of("b", "a"), DeltaLakeWriteLayout.statsColumns(schema, List.of(),
                Map.of("delta.dataSkippingStatsColumns", "B, a, s.x, arr, nope, s, a")));

        // a struct uses as many of the limit as it has leaves, an array or a map one: a, b, s.x and s.y make 4
        assertEquals(List.of("a", "b"), DeltaLakeWriteLayout.statsColumns(schema, List.of(),
                Map.of("delta.dataSkippingNumIndexedCols", "4")));
        assertEquals(List.of("a", "b", "d"), DeltaLakeWriteLayout.statsColumns(schema, List.of(),
                Map.of("delta.dataSkippingNumIndexedCols", "6")));
    }

    @Test
    public void testFloatingPointColumnsStillGetNullCounts() {
        StructType schema = new StructType().add("f", DoubleType.DOUBLE);
        assertEquals(List.of("f"), DeltaLakeWriteLayout.statsColumns(schema, List.of(), Map.of()));
    }
}
