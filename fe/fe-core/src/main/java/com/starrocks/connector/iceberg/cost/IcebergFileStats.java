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


package com.starrocks.connector.iceberg.cost;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.starrocks.connector.iceberg.IcebergUtil;
import com.starrocks.sql.optimizer.Utils;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toSet;

public class IcebergFileStats {
    private Map<Integer, Type.PrimitiveType> idToTypeMapping;
    private List<Types.NestedField> nonPartitionPrimitiveColumns;
    private long recordCount;
    // Rows the counted files' deletion vectors delete. The bounds and null counts still describe the files' raw rows;
    // only the live row count subtracts these.
    private long deletionVectorRowCount;
    private long fileCount;
    private long size;
    private Map<Integer, Object> minValues;
    private Map<Integer, Object> maxValues;
    private Map<Integer, Long> nullCounts;
    private Map<Integer, Long> columnSizes;
    // Columns whose lower (upper) bound is unknown: a counted file has rows for them but no lower (upper) bound.
    // Tracked per side, so a file missing only one bound keeps the other side usable.
    private Set<Integer> corruptedMinStats;
    private Set<Integer> corruptedMaxStats;
    private boolean hasValidColumnMetrics;
    private Map<Integer, Long> columnSizeRecordCounts;

    public IcebergFileStats(
            Map<Integer, Type.PrimitiveType> idToTypeMapping,
            List<Types.NestedField> nonPartitionPrimitiveColumns,
            long recordCount,
            long size,
            Map<Integer, Object> minValues,
            Map<Integer, Object> maxValues,
            Map<Integer, Long> nullCounts,
            Map<Integer, Long> columnSizes) {
        this.idToTypeMapping = ImmutableMap.copyOf(requireNonNull(idToTypeMapping, "idToTypeMapping is null"));
        this.nonPartitionPrimitiveColumns = ImmutableList.copyOf(
                requireNonNull(nonPartitionPrimitiveColumns, "nonPartitionPrimitiveColumns is null"));
        this.recordCount = recordCount;
        this.fileCount = 1;
        this.size = size;
        if (minValues == null || maxValues == null || nullCounts == null) {
            this.minValues = null;
            this.maxValues = null;
            this.nullCounts = null;
            this.columnSizes = null;
            corruptedMinStats = null;
            corruptedMaxStats = null;
        } else {
            this.minValues = new HashMap<>(minValues);
            this.maxValues = new HashMap<>(maxValues);
            this.corruptedMinStats = missingBounds(nonPartitionPrimitiveColumns, minValues, nullCounts, recordCount);
            this.corruptedMaxStats = missingBounds(nonPartitionPrimitiveColumns, maxValues, nullCounts, recordCount);
            this.nullCounts = new HashMap<>(nullCounts);
            this.columnSizes = columnSizes != null ? new HashMap<>(columnSizes) : new HashMap<>();
            this.columnSizeRecordCounts = new HashMap<>();
            if (columnSizes != null) {
                for (Integer fieldId : columnSizes.keySet()) {
                    columnSizeRecordCounts.put(fieldId, recordCount);
                }
            }
            hasValidColumnMetrics = true;
        }
    }

    // A bound may be absent only when every value of the column in the file is null.
    private static Set<Integer> missingBounds(List<Types.NestedField> columns, Map<Integer, Object> bounds,
                                              Map<Integer, Long> nullCounts, long recordCount) {
        return columns.stream()
                .map(Types.NestedField::fieldId)
                .filter(id -> !bounds.containsKey(id) &&
                        (!nullCounts.containsKey(id) || nullCounts.get(id) != recordCount))
                .collect(toSet());
    }

    public IcebergFileStats(long recordCount) {
        this.recordCount = recordCount;
    }

    public Map<Integer, Type.PrimitiveType> getIdToTypeMapping() {
        return idToTypeMapping;
    }

    public List<Types.NestedField> getNonPartitionPrimitiveColumns() {
        return nonPartitionPrimitiveColumns;
    }

    public long getRecordCount() {
        return recordCount;
    }

    // The rows the counted files leave after their deletion vectors, a lower bound of the rows the scan returns.
    public long getLiveRecordCount() {
        return Math.max(recordCount - deletionVectorRowCount, 0);
    }

    public void incrementDeletionVectorRowCount(long rows) {
        this.deletionVectorRowCount += rows;
    }

    public long getSize() {
        return size;
    }

    public Map<Integer, Object> getMinValues() {
        return minValues;
    }

    public Optional<Double> getMinValue(Integer fieldId) {
        return getBoundStatistic(fieldId, minValues);
    }

    public boolean canUseStats(Integer fieldId, Map<Integer, Object> values) {
        if (idToTypeMapping == null || values == null) {
            return false;
        }
        // Once a file without column metrics was folded in, the bounds of the files before it no longer cover the
        // live values.
        if (!hasValidColumnMetrics) {
            return false;
        }

        return idToTypeMapping.get(fieldId) != null && values.get(fieldId) != null;
    }

    private Optional<Double> getBoundStatistic(Integer fieldId, Map<Integer, Object> boundValues) {
        if (idToTypeMapping == null || boundValues == null) {
            return Optional.empty();
        }
        if (idToTypeMapping.get(fieldId) == null || boundValues.get(fieldId) == null) {
            return Optional.empty();
        }
        // same as canUseStats: the bounds folded before a file without column metrics do not cover its values, so
        // the NDV fallback must not derive a range from them either
        if (!hasValidColumnMetrics) {
            return Optional.empty();
        }
        Type.PrimitiveType type = idToTypeMapping.get(fieldId);
        Object value = boundValues.get(fieldId);
        return convertObjectToOptionalDouble(type, value);
    }


    public Optional<Double> getMaxValue(Integer fieldId) {
        return getBoundStatistic(fieldId, maxValues);
    }

    public Map<Integer, Object> getMaxValues() {
        return maxValues;
    }

    public Map<Integer, Long> getNullCounts() {
        return nullCounts;
    }

    public Map<Integer, Long> getColumnSizes() {
        return columnSizes;
    }

    // The corrupted set of the side `bounds` belongs to (getMinValues() or getMaxValues()).
    public Set<Integer> getCorruptedStats(Map<Integer, Object> bounds) {
        return bounds == maxValues ? corruptedMaxStats : corruptedMinStats;
    }

    public boolean hasValidColumnMetrics() {
        return hasValidColumnMetrics;
    }

    public void incrementRecordCount(long count) {
        this.recordCount += count;
    }

    public void incrementColumnSizeRecordCounts(Set<Integer> fieldIds, long recordCount) {
        if (columnSizeRecordCounts == null) {
            columnSizeRecordCounts = new HashMap<>();
        }
        for (Integer fieldId : fieldIds) {
            columnSizeRecordCounts.merge(fieldId, recordCount, Long::sum);
        }
    }

    public long getColumnSizeRecordCount(Integer fieldId) {
        if (columnSizeRecordCounts == null) {
            return 0;
        }
        return columnSizeRecordCounts.getOrDefault(fieldId, 0L);
    }

    public void incrementFileCount() {
        this.fileCount++;
    }

    public void incrementSize(long numberOfBytes) {
        this.size += numberOfBytes;
    }

    public void updateStats(Map<Integer, Object> current,
                            Map<Integer, Object> newStat,
                            Map<Integer, Long> nullCounts,
                            long recordCount,
                            Predicate<Integer> predicate) {
        if (!hasValidColumnMetrics) {
            return;
        }
        if (newStat == null || nullCounts == null) {
            hasValidColumnMetrics = false;
            return;
        }
        Set<Integer> corruptedStats = getCorruptedStats(current);
        for (Types.NestedField column : nonPartitionPrimitiveColumns) {
            int id = column.fieldId();

            if (corruptedStats.contains(id)) {
                continue;
            }

            Object newValue = newStat.get(id);
            // it is expected to not have min/max if all values are null for a column in the datafile and it is not a case of corrupted stats.
            if (newValue == null) {
                Long nullCount = nullCounts.get(id);
                if ((nullCount == null) || (nullCount != recordCount)) {
                    current.remove(id);
                    corruptedStats.add(id);
                }
                continue;
            }

            Object oldValue = current.putIfAbsent(id, newValue);
            if (oldValue != null) {
                Comparator<Object> comparator = Comparators.forType(idToTypeMapping.get(id));
                if (predicate.test(comparator.compare(oldValue, newValue))) {
                    current.put(id, newValue);
                }
            }
        }
    }

    public void updateNullCount(Map<Integer, Long> nullCounts) {
        if (!hasValidColumnMetrics) {
            return;
        }
        if (nullCounts == null) {
            hasValidColumnMetrics = false;
            return;
        }
        nullCounts.forEach((key, counts) ->
                this.nullCounts.merge(key, counts, Long::sum));
    }

    public static Map<Integer, Object> toMap(Map<Integer, Type.PrimitiveType> idToTypeMapping,
                                             Map<Integer, ByteBuffer> idToMetricMap) {
        if (idToMetricMap == null) {
            return null;
        }
        ImmutableMap.Builder<Integer, Object> map = ImmutableMap.builder();
        idToMetricMap.forEach((id, value) -> {
            // SR on Iceberg only support primitive type now, idToTypeMapping do not contains the corresponding id
            // for complex types like struct, map etc.
            Type.PrimitiveType type = idToTypeMapping.get(id);
            // Spatial bounds are bounding box corners and cannot be compared as scalar min/max.
            if (type != null && type.typeId() != Type.TypeID.GEOGRAPHY && type.typeId() != Type.TypeID.GEOMETRY
                    && !IcebergUtil.isPromotedDateBound(type, value)) {
                map.put(id, Conversions.fromByteBuffer(type, value));
            }
        });
        return map.build();
    }

    public static Optional<Double> convertObjectToOptionalDouble(Type.PrimitiveType type, Object value) {
        double valueConvert;
        if (type instanceof Types.BooleanType) {
            valueConvert = (boolean) value ? 1 : 0;
        } else if (type instanceof Types.IntegerType) {
            valueConvert = (int) value;
        } else if (type instanceof Types.LongType) {
            valueConvert = (long) value;
        } else if (type instanceof Types.FloatType) {
            valueConvert = (float) value;
        } else if (type instanceof Types.DoubleType) {
            valueConvert = (double) value;
        } else if (type instanceof Types.TimestampType ts) {
            long micros = (long) value;
            if (ts.shouldAdjustToUTC()) {
                // a UTC instant: its epoch second is what the optimizer encodes for the same instant
                valueConvert = (double) micros / 1000000;
            } else {
                // a wall time: encode it like a DATETIME literal, i.e. the whole epoch second of that wall time in the
                // FE time zone (Utils.getLongFromDateTime drops the fraction, so the bound drops it too)
                long seconds = Math.floorDiv(micros, 1000000L);
                valueConvert = Utils.getLongFromDateTime(LocalDateTime.ofEpochSecond(seconds, 0, ZoneOffset.UTC));
            }
        } else if (type instanceof Types.DateType) {
            // The optimizer encodes a DATE literal as the epoch second of its start of day in the FE time zone
            // (Utils.getLongFromDateTime), so a bound has to be encoded the same way to overlap with a predicate.
            valueConvert = Utils.getLongFromDateTime(LocalDate.ofEpochDay((int) value).atStartOfDay());
        } else if (type instanceof Types.DecimalType) {
            valueConvert = ((BigDecimal) value).doubleValue();
        } else {
            return Optional.empty();
        }

        return Optional.of(valueConvert);
    }
}
