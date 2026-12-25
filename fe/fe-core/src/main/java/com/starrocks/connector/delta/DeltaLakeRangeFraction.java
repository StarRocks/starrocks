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

import com.starrocks.connector.statistics.InterpolationRange;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The share of a Delta data file's rows that the accepted data-column conjuncts keep, from the file's min/max and
 * null counts: the conjuncts' range of each column over the file's value range of that column, assuming the values
 * spread evenly over it (the same estimate as the Iceberg file source's IcebergRangeFraction). The conjuncts are
 * intersected per column first, and the NULLs of a column, which no comparison keeps, are taken out once.
 * <p>
 * Only a comparison (=, <, <=, >, >=) of a data column of an integer, decimal, floating point, DATE or TIMESTAMP_NTZ
 * type with a constant is interpolable. A file without the min/max of such a column (no stats, a column the writer
 * did not collect, a value it cannot parse) has no fraction: the caller declines the count.
 */
final class DeltaLakeRangeFraction {
    private static final long MICROS_PER_SECOND = 1_000_000L;
    // Delta writes TIMESTAMP_NTZ min/max in milliseconds, the max truncated: a file's values reach 999us past it.
    private static final long TRUNCATED_MAX_MICROS = 999L;

    // The range the conjuncts keep, by column name, with the column's Delta type.
    private final Map<String, InterpolationRange> query;
    private final Map<String, DataType> types;

    private DeltaLakeRangeFraction(Map<String, InterpolationRange> query, Map<String, DataType> types) {
        this.query = query;
        this.types = types;
    }

    /**
     * The data column an interpolable conjunct compares, or null when the conjunct is not one: a comparison of a
     * non-partition column of an interpolable type with a non-null constant of a matching type.
     */
    static String interpolableColumn(ScalarOperator conjunct, StructType schema, Set<String> partitionColumns) {
        Comparison comparison = Comparison.of(conjunct);
        if (comparison == null || partitionColumns.contains(comparison.column)) {
            return null;
        }
        if (schema.indexOf(comparison.column) < 0) {
            return null;
        }
        StructField field = schema.get(comparison.column);
        double unit = unit(field.getDataType());
        if (Double.isNaN(unit) || Double.isNaN(literal(comparison.value, field.getDataType()))) {
            return null;
        }
        if (comparison.op == InterpolationRange.Comparison.EQ && unit == 0) {
            // a point of a continuous column has no width to compare
            return null;
        }
        return comparison.column;
    }

    /** The fraction of the conjuncts, each of them interpolable ({@link #interpolableColumn}). */
    static DeltaLakeRangeFraction of(List<ScalarOperator> conjuncts, StructType schema) {
        Map<String, InterpolationRange> query = new HashMap<>();
        Map<String, DataType> types = new HashMap<>();
        for (ScalarOperator conjunct : conjuncts) {
            Comparison comparison = Comparison.of(conjunct);
            DataType type = schema.get(comparison.column).getDataType();
            types.put(comparison.column, type);
            InterpolationRange range = query.computeIfAbsent(comparison.column, name -> new InterpolationRange());
            if (!range.keep(comparison.op, literal(comparison.value, type), unit(type))) {
                throw new IllegalArgumentException("not interpolable: " + conjunct);
            }
        }
        return new DeltaLakeRangeFraction(query, types);
    }

    /** The columns the conjuncts compare. */
    Set<String> columns() {
        return query.keySet();
    }

    /**
     * The share in [0, 1] of the file's rows the conjuncts keep, or NaN when the file's stats do not give the range
     * and the null count of every column.
     */
    double of(DeltaLakeAddFileStatsSerDe stats) {
        if (stats == null || stats.numRecords <= 0) {
            return stats != null && stats.numRecords == 0 ? 0 : Double.NaN;
        }
        double fraction = 1;
        for (Map.Entry<String, InterpolationRange> entry : query.entrySet()) {
            String column = entry.getKey();
            double nulls = nullCount(stats, column);
            if (Double.isNaN(nulls)) {
                // without the null count the share of rows the comparison can keep is unknown
                return Double.NaN;
            }
            if (nulls >= stats.numRecords) {
                // all NULL: no comparison keeps a row, and the writer records no min/max
                return 0;
            }
            DataType type = types.get(column);
            double lo = bound(stats.minValues, column, type, false);
            double hi = bound(stats.maxValues, column, type, true);
            if (Double.isNaN(lo) || Double.isNaN(hi) || lo > hi) {
                return Double.NaN;
            }
            InterpolationRange file = new InterpolationRange();
            file.keepBounds(lo, hi, unit(type));
            fraction *= entry.getValue().shareOf(file);
            fraction *= Math.max(0, 1 - nulls / stats.numRecords);
        }
        return fraction;
    }

    // The file's null count of the column; NaN when the writer did not record it.
    private static double nullCount(DeltaLakeAddFileStatsSerDe stats, String column) {
        if (stats.nullCount == null) {
            return Double.NaN;
        }
        Object value = stats.nullCount.get(column);
        return value instanceof Number number ? number.doubleValue() : Double.NaN;
    }

    // A file's min (or max) of the column in the domain of literal(); NaN when absent, not parsed, or not exact in a
    // double (see literal()).
    private static double bound(Map<String, Object> values, String column, DataType type, boolean max) {
        if (values == null) {
            return Double.NaN;
        }
        Object value = values.get(column);
        if (value == null) {
            return Double.NaN;
        }
        try {
            if (type instanceof DateType) {
                return value instanceof String s ? LocalDate.parse(s).toEpochDay() : Double.NaN;
            }
            if (type instanceof TimestampNTZType) {
                if (!(value instanceof String s)) {
                    return Double.NaN;
                }
                long micros = micros(LocalDateTime.parse(s));
                return InterpolationRange.exact(max ? micros + TRUNCATED_MAX_MICROS : micros, unit(type));
            }
        } catch (DateTimeParseException e) {
            return Double.NaN;
        }
        if (!(value instanceof Number number)) {
            return Double.NaN;
        }
        return InterpolationRange.exact(number.doubleValue(), unit(type));
    }

    // The constant in the domain of the column's bounds: the number itself, a DATE's epoch day, a TIMESTAMP_NTZ's
    // epoch microseconds (UTC, as Delta writes them); NaN for a constant of another type, or a discrete value a double
    // cannot hold exactly (a TIMESTAMP_NTZ outside the years 1685 to 2255), whose one-value step would vanish.
    private static double literal(ConstantOperator constant, DataType type) {
        if (constant.isNull()) {
            return Double.NaN;
        }
        com.starrocks.type.Type constantType = constant.getType();
        if (type instanceof DateType) {
            return constantType.isDate() ? constant.getDate().toLocalDate().toEpochDay() : Double.NaN;
        }
        if (type instanceof TimestampNTZType) {
            return constantType.isDatetime()
                    ? InterpolationRange.exact(micros(constant.getDatetime()), unit(type)) : Double.NaN;
        }
        double unit = unit(type);
        if (unit > 0) {
            if (!constantType.isIntegerType()) {
                return Double.NaN;
            }
            return InterpolationRange.exact(((Number) constant.getValue()).doubleValue(), unit);
        }
        if (constantType.isDecimalOfAnyVersion()) {
            return constant.getDecimal().doubleValue();
        }
        if (constantType.isNumericType() && constant.getValue() instanceof Number number) {
            return number.doubleValue();
        }
        return Double.NaN;
    }

    // Exact in a long for any year a TIMESTAMP_NTZ holds; the callers check it is exact in a double too.
    private static long micros(LocalDateTime time) {
        return time.toEpochSecond(ZoneOffset.UTC) * MICROS_PER_SECOND + time.getNano() / 1000;
    }

    // The width of one value of a discrete type, 0 for a continuous one, NaN for a type not interpolated.
    private static double unit(DataType type) {
        if (type instanceof ByteType || type instanceof ShortType || type instanceof IntegerType
                || type instanceof LongType || type instanceof DateType || type instanceof TimestampNTZType) {
            return 1;
        }
        if (type instanceof FloatType || type instanceof DoubleType || type instanceof DecimalType) {
            return 0;
        }
        return Double.NaN;
    }

    // `column op value`, with the constant moved to the right.
    private record Comparison(String column, InterpolationRange.Comparison op, ConstantOperator value) {
        static Comparison of(ScalarOperator conjunct) {
            if (!(conjunct instanceof BinaryPredicateOperator predicate)) {
                return null;
            }
            BinaryType op = predicate.getBinaryType();
            ScalarOperator left = predicate.getChild(0);
            ScalarOperator right = predicate.getChild(1);
            if (left instanceof ConstantOperator && right instanceof ColumnRefOperator) {
                ScalarOperator swap = left;
                left = right;
                right = swap;
                op = op.commutative();
            }
            if (!(left instanceof ColumnRefOperator column) || !(right instanceof ConstantOperator constant)) {
                return null;
            }
            InterpolationRange.Comparison comparison = switch (op) {
                case EQ -> InterpolationRange.Comparison.EQ;
                case LT -> InterpolationRange.Comparison.LT;
                case LE -> InterpolationRange.Comparison.LE;
                case GT -> InterpolationRange.Comparison.GT;
                case GE -> InterpolationRange.Comparison.GE;
                default -> null;
            };
            return comparison == null ? null : new Comparison(column.getName(), comparison, constant);
        }
    }
}
