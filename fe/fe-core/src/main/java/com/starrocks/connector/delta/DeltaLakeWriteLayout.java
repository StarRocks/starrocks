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
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The column order of a Delta Lake sink and the columns it collects statistics for.
 *
 * <p>The backend sink takes the data columns first and the partition columns after them, in the order of the table's
 * partition columns, because it does not write partition columns into the data files. A Delta table may declare its
 * partition columns anywhere in the schema, so the INSERT planner reorders its output with {@link #sinkOrder}.
 */
public final class DeltaLakeWriteLayout {
    static final String STATS_COLUMNS_PROPERTY = "delta.dataSkippingStatsColumns";
    static final String NUM_INDEXED_COLS_PROPERTY = "delta.dataSkippingNumIndexedCols";
    static final int DEFAULT_NUM_INDEXED_COLS = 32;

    private DeltaLakeWriteLayout() {
    }

    /**
     * The positions in {@code schema} of the columns in sink order: the data columns in schema order, then the
     * partition columns in the order of {@code partitionColumns}.
     */
    public static List<Integer> sinkOrder(List<Column> schema, List<String> partitionColumns) {
        List<Integer> order = new ArrayList<>();
        for (int i = 0; i < schema.size(); i++) {
            if (indexOfIgnoreCase(partitionColumns, schema.get(i).getName()) < 0) {
                order.add(i);
            }
        }
        for (String partitionColumn : partitionColumns) {
            int position = -1;
            for (int i = 0; i < schema.size(); i++) {
                if (schema.get(i).getName().equalsIgnoreCase(partitionColumn)) {
                    position = i;
                    break;
                }
            }
            if (position < 0) {
                throw DeltaLakeWriteSupport.refuse("the partition column '%s' is not in the table schema",
                        partitionColumn);
            }
            order.add(position);
        }
        return order;
    }

    /** {@code values} permuted into sink order. */
    public static <T> List<T> inSinkOrder(List<T> values, List<Integer> sinkOrder) {
        List<T> result = new ArrayList<>(sinkOrder.size());
        for (int position : sinkOrder) {
            result.add(values.get(position));
        }
        return result;
    }

    /**
     * The top-level data columns to collect statistics for: those named by {@code delta.dataSkippingStatsColumns}
     * when it is set, otherwise the first {@code delta.dataSkippingNumIndexedCols} (default 32; -1 for all) leaf
     * columns of the data columns, as Delta Spark counts them. Only primitive top-level columns are returned: the
     * backend reports statistics per top-level column, and a column left out has no statistics, which readers treat as
     * unknown.
     */
    public static List<String> statsColumns(StructType schema, List<String> partitionColumns,
                                            Map<String, String> tableProperties) {
        List<String> result = new ArrayList<>();
        String declared = tableProperties.get(STATS_COLUMNS_PROPERTY);
        if (declared != null && !declared.trim().isEmpty()) {
            for (String name : declared.split(",")) {
                String trimmed = name.trim();
                StructField field = findField(schema, trimmed);
                if (field != null && isPrimitive(field.getDataType())
                        && indexOfIgnoreCase(partitionColumns, field.getName()) < 0
                        && !result.contains(field.getName())) {
                    result.add(field.getName());
                }
            }
            return result;
        }

        int limit = DEFAULT_NUM_INDEXED_COLS;
        String indexed = tableProperties.get(NUM_INDEXED_COLS_PROPERTY);
        if (indexed != null) {
            try {
                limit = Integer.parseInt(indexed.trim());
            } catch (NumberFormatException e) {
                limit = DEFAULT_NUM_INDEXED_COLS;
            }
        }
        long counted = 0;
        for (StructField field : schema.fields()) {
            if (indexOfIgnoreCase(partitionColumns, field.getName()) >= 0) {
                continue;
            }
            if (limit >= 0 && counted >= limit) {
                break;
            }
            if (isPrimitive(field.getDataType())) {
                result.add(field.getName());
            }
            counted += leafCount(field.getDataType());
        }
        return result;
    }

    private static StructField findField(StructType schema, String name) {
        for (StructField field : schema.fields()) {
            if (field.getName().equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    // A struct counts its leaves; an array or a map counts as one column.
    private static long leafCount(DataType type) {
        if (type instanceof StructType structType) {
            long leaves = 0;
            for (StructField field : structType.fields()) {
                leaves += leafCount(field.getDataType());
            }
            return leaves;
        }
        return 1;
    }

    static boolean isPrimitive(DataType type) {
        return !(type instanceof StructType || type instanceof ArrayType || type instanceof MapType);
    }

    private static int indexOfIgnoreCase(List<String> names, String name) {
        for (int i = 0; i < names.size(); i++) {
            if (names.get(i).toLowerCase(Locale.ROOT).equals(name.toLowerCase(Locale.ROOT))) {
                return i;
            }
        }
        return -1;
    }
}
