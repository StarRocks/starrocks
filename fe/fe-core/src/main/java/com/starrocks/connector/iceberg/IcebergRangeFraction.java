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

package com.starrocks.connector.iceberg;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.BoundReference;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The share of a data file's rows that a partition predicate keeps when the file's partition only partly matches it
 * (a 4-hour range over a day partition): the predicate's range over the file's value range of each column, assuming
 * the values spread evenly over it. The file's range comes from its column bounds when the entry carries them, else
 * from its partition value through a monotonic transform (identity, year, month, day, hour, integer truncate).
 * <p>
 * Only a conjunction of range comparisons on such columns is estimated; anything else (OR, NOT, IN, an IS NOT NULL
 * the file's partition does not decide, a column without a known range, an integer too large for a double to step by
 * one) is NaN, and the caller declines instead.
 */
final class IcebergRangeFraction {
    private static final long MICROS_PER_DAY = 86_400_000_000L;
    private static final long MICROS_PER_HOUR = 3_600_000_000L;

    private IcebergRangeFraction() {
    }

    // Integers beyond 2^53 lose their unit step as doubles (v + 1 == v).
    private static final double EXACT_INTEGER_LIMIT = 9_007_199_254_740_992D;

    // The values of a column between lo and hi, as doubles. A discrete type (integers, dates, timestamps) counts one
    // unit for each value, so `x <= 5` is [-inf, 6); a continuous one keeps whether each end is included, so a single
    // value (a file whose bounds are equal) can be compared with `<=` and `>` alike.
    private static final class Range {
        double lo = Double.NEGATIVE_INFINITY;
        double hi = Double.POSITIVE_INFINITY;
        boolean loIncluded = true;
        boolean hiIncluded = false;

        void intersectLo(double value, boolean included) {
            if (value > lo || (value == lo && !included)) {
                lo = value;
                loIncluded = included;
            }
        }

        void intersectHi(double value, boolean included) {
            if (value < hi || (value == hi && !included)) {
                hi = value;
                hiIncluded = included;
            }
        }

        boolean contains(double value) {
            return (value > lo || (value == lo && loIncluded)) && (value < hi || (value == hi && hiIncluded));
        }
    }

    /**
     * The share in [0, 1] of the file's rows the residual keeps, or NaN when it cannot be estimated.
     *
     * @param interpolatedFieldIds receives the ids of the columns whose range was interpolated
     */
    static double of(Expression residual, ContentFile<?> file, PartitionSpec spec, Set<Integer> interpolatedFieldIds) {
        Map<Integer, Range> query = new HashMap<>();
        if (!collect(residual, spec, query)) {
            return Double.NaN;
        }
        double fraction = 1;
        for (Map.Entry<Integer, Range> entry : query.entrySet()) {
            int fieldId = entry.getKey();
            Type type = spec.schema().findType(fieldId);
            Range fileRange = fileRange(file, spec, fieldId, type);
            if (fileRange == null) {
                return Double.NaN;
            }
            Range keep = entry.getValue();
            double width = fileRange.hi - fileRange.lo;
            if (!(width > 0)) {
                // a single value (a continuous column with equal bounds): kept or not
                fraction *= keep.contains(fileRange.lo) ? 1 : 0;
                continue;
            }
            double overlap = Math.min(fileRange.hi, keep.hi) - Math.max(fileRange.lo, keep.lo);
            fraction *= Math.max(0, Math.min(overlap / width, 1));
        }
        // The range is of the non-NULL values, which no comparison keeps. A file whose partition holds the column's
        // value has none, and an IS NOT NULL left to decide declines above; a writer's null count is honored anyway.
        Map<Integer, Long> nullCounts = file.nullValueCounts();
        if (nullCounts != null && file.recordCount() > 0) {
            for (int fieldId : query.keySet()) {
                Long nulls = nullCounts.get(fieldId);
                if (nulls != null && nulls > 0) {
                    fraction *= Math.max(0, 1 - (double) nulls / file.recordCount());
                }
            }
        }
        interpolatedFieldIds.addAll(query.keySet());
        return fraction;
    }

    // The ranges the residual keeps, by column; false for a residual other than a conjunction of range comparisons.
    private static boolean collect(Expression expression, PartitionSpec spec, Map<Integer, Range> query) {
        switch (expression.op()) {
            case TRUE:
                return true;
            case AND:
                And and = (And) expression;
                return collect(and.left(), spec, query) && collect(and.right(), spec, query);
            case NOT_NULL:
            case LT:
            case LT_EQ:
            case GT:
            case GT_EQ:
            case EQ:
                break;
            default:
                return false;
        }
        Expression bound = expression instanceof UnboundPredicate<?> unbound
                ? unbound.bind(spec.schema().asStruct(), false) : expression;
        if (!(bound instanceof BoundPredicate<?> predicate) || !(predicate.term() instanceof BoundReference<?>)) {
            return bound.op() == Expression.Operation.TRUE;
        }
        if (predicate.op() == Expression.Operation.NOT_NULL) {
            // Left over only where the file's partition does not decide it (a file written before the column was
            // partitioned): the file's NULL rows are not known apart, so nothing is estimated.
            return false;
        }
        double unit = unit(predicate.ref().type());
        if (Double.isNaN(unit) || !predicate.isLiteralPredicate()) {
            return false;
        }
        Range range = query.computeIfAbsent(predicate.ref().fieldId(), id -> new Range());
        double value = toDouble(predicate.asLiteralPredicate().literal().value(), unit);
        if (Double.isNaN(value)) {
            return false;
        }
        boolean discrete = unit > 0;
        switch (predicate.op()) {
            case LT:
                range.intersectHi(value, false);
                return true;
            case LT_EQ:
                if (discrete) {
                    range.intersectHi(value + unit, false);
                } else {
                    range.intersectHi(value, true);
                }
                return true;
            case GT:
                if (discrete) {
                    range.intersectLo(value + unit, true);
                } else {
                    range.intersectLo(value, false);
                }
                return true;
            case GT_EQ:
                range.intersectLo(value, true);
                return true;
            case EQ:
                // a point of a continuous column has no width to compare
                if (!discrete) {
                    return false;
                }
                range.intersectLo(value, true);
                range.intersectHi(value + unit, false);
                return true;
            default:
                return false;
        }
    }

    // The width of one value of a discrete type, 0 for a continuous one, NaN for a type without an order to estimate.
    private static double unit(Type type) {
        switch (type.typeId()) {
            case INTEGER:
            case LONG:
            case DATE:
            case TIMESTAMP:
            case TIMESTAMP_NANO:
                return 1;
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
                return 0;
            default:
                return Double.NaN;
        }
    }

    // Integers, dates and timestamps (as their day or microsecond ordinals), floating point and decimals; NaN for a
    // discrete value beyond the integers a double holds exactly (nanosecond timestamps, huge BIGINTs).
    private static double toDouble(Object value, double unit) {
        if (!(value instanceof Number number)) {
            return Double.NaN;
        }
        double v = number.doubleValue();
        return unit > 0 && Math.abs(v) >= EXACT_INTEGER_LIMIT ? Double.NaN : v;
    }

    // The values the file can hold in the column: its bounds, within its partition's range. Null when neither is
    // known.
    private static Range fileRange(ContentFile<?> file, PartitionSpec spec, int fieldId, Type type) {
        double unit = unit(type);
        Range range = new Range();
        boolean known = false;
        List<PartitionField> fields = spec.fields();
        for (int i = 0; i < fields.size(); i++) {
            PartitionField field = fields.get(i);
            if (field.sourceId() != fieldId) {
                continue;
            }
            Object value = file.partition().get(i, Object.class);
            double[] partitionRange = value == null ? null : partitionRange(field.transform().toString(), type,
                    value, unit);
            if (partitionRange != null) {
                if (Math.abs(partitionRange[0]) >= EXACT_INTEGER_LIMIT
                        || Math.abs(partitionRange[1]) >= EXACT_INTEGER_LIMIT) {
                    return null;
                }
                range.intersectLo(partitionRange[0], true);
                range.intersectHi(partitionRange[1], false);
                known = true;
            }
        }
        Map<Integer, ByteBuffer> lower = file.lowerBounds();
        Map<Integer, ByteBuffer> upper = file.upperBounds();
        if (lower != null && upper != null && lower.get(fieldId) != null && upper.get(fieldId) != null) {
            double lo = toDouble(Conversions.fromByteBuffer(type, lower.get(fieldId)), unit);
            double hi = toDouble(Conversions.fromByteBuffer(type, upper.get(fieldId)), unit);
            if (!Double.isNaN(lo) && !Double.isNaN(hi) && lo <= hi) {
                // both bounds are values of the file
                range.intersectLo(lo, true);
                if (unit > 0) {
                    range.intersectHi(hi + unit, false);
                } else {
                    range.intersectHi(hi, true);
                }
                known = true;
            }
        }
        if (!known) {
            return null;
        }
        // bounds outside the partition (a writer's error): the partition's range alone
        if (range.hi < range.lo) {
            return null;
        }
        return range;
    }

    // [lo, hi) of the source values of a partition value, or null for a transform that does not keep the order.
    private static double[] partitionRange(String transform, Type type, Object value, double unit) {
        if (transform.equals("identity")) {
            double v = toDouble(value, unit);
            return Double.isNaN(v) ? null : new double[] {v, v + unit};
        }
        if (transform.startsWith("truncate[")
                && (type.typeId() == Type.TypeID.INTEGER || type.typeId() == Type.TypeID.LONG)) {
            int width = Integer.parseInt(transform.substring("truncate[".length(), transform.length() - 1));
            double v = toDouble(value, unit);
            return Double.isNaN(v) ? null : new double[] {v, v + width};
        }
        if (!(value instanceof Integer ordinal)) {
            return null;
        }
        // the start and end in days (month and year) or in the transform's own unit
        long scale;
        long start;
        long end;
        switch (transform) {
            case "year":
                start = LocalDate.ofEpochDay(0).plusYears(ordinal).toEpochDay();
                end = LocalDate.ofEpochDay(0).plusYears(ordinal + 1L).toEpochDay();
                scale = dayScale(type);
                break;
            case "month":
                start = LocalDate.ofEpochDay(0).plusMonths(ordinal).toEpochDay();
                end = LocalDate.ofEpochDay(0).plusMonths(ordinal + 1L).toEpochDay();
                scale = dayScale(type);
                break;
            case "day":
                start = ordinal;
                end = ordinal + 1L;
                scale = dayScale(type);
                break;
            case "hour":
                start = ordinal;
                end = ordinal + 1L;
                scale = type.typeId() == Type.TypeID.TIMESTAMP ? MICROS_PER_HOUR
                        : type.typeId() == Type.TypeID.TIMESTAMP_NANO ? MICROS_PER_HOUR * 1000 : 0;
                break;
            default:
                return null;
        }
        if (scale == 0) {
            return null;
        }
        return new double[] {(double) start * scale, (double) end * scale};
    }

    // Source values per day: 1 for a date, the microseconds or nanoseconds of a day for a timestamp.
    private static long dayScale(Type type) {
        switch (type.typeId()) {
            case DATE:
                return 1;
            case TIMESTAMP:
                return MICROS_PER_DAY;
            case TIMESTAMP_NANO:
                return MICROS_PER_DAY * 1000;
            default:
                return 0;
        }
    }
}
