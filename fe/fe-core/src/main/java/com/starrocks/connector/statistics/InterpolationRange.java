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

package com.starrocks.connector.statistics;

/**
 * The values of a column between lo and hi, as doubles, for the file-level sources that interpolate a comparison
 * over a file's min/max (the share of the file's value range the comparison keeps, values spread evenly).
 * <p>
 * A discrete type (integers, dates, timestamps) counts one {@code unit} for each value, so {@code x <= 5} is
 * [-inf, 6); a continuous one (unit 0) keeps whether each end is included, so a single value (a file whose bounds
 * are equal) can be compared with {@code <=} and {@code >} alike.
 */
public final class InterpolationRange {
    // Integers beyond 2^53 lose their unit step as doubles (v + 1 == v).
    private static final double EXACT_INTEGER_LIMIT = 9_007_199_254_740_992D;

    /** A comparison of a column with a constant: {@code column op value}. */
    public enum Comparison {
        EQ, LT, LE, GT, GE
    }

    private double lo = Double.NEGATIVE_INFINITY;
    private double hi = Double.POSITIVE_INFINITY;
    private boolean loIncluded = true;
    private boolean hiIncluded = false;

    public double lo() {
        return lo;
    }

    public double hi() {
        return hi;
    }

    public void intersectLo(double value, boolean included) {
        if (value > lo || (value == lo && !included)) {
            lo = value;
            loIncluded = included;
        }
    }

    public void intersectHi(double value, boolean included) {
        if (value < hi || (value == hi && !included)) {
            hi = value;
            hiIncluded = included;
        }
    }

    public boolean contains(double value) {
        return (value > lo || (value == lo && loIncluded)) && (value < hi || (value == hi && hiIncluded));
    }

    /**
     * Narrows the range to the values {@code column op value} keeps. False, leaving it unchanged, for an equality
     * on a continuous type: a point has no width to compare.
     */
    public boolean keep(Comparison op, double value, double unit) {
        boolean discrete = unit > 0;
        switch (op) {
            case LT:
                intersectHi(value, false);
                return true;
            case LE:
                if (discrete) {
                    intersectHi(value + unit, false);
                } else {
                    intersectHi(value, true);
                }
                return true;
            case GT:
                if (discrete) {
                    intersectLo(value + unit, true);
                } else {
                    intersectLo(value, false);
                }
                return true;
            case GE:
                intersectLo(value, true);
                return true;
            case EQ:
                if (!discrete) {
                    return false;
                }
                intersectLo(value, true);
                intersectHi(value + unit, false);
                return true;
            default:
                return false;
        }
    }

    /** Narrows the range to a file's values, its min and max both being values of the file. */
    public void keepBounds(double min, double max, double unit) {
        intersectLo(min, true);
        if (unit > 0) {
            intersectHi(max + unit, false);
        } else {
            intersectHi(max, true);
        }
    }

    /**
     * The share in [0, 1] of the values of {@code file}, spread evenly over it, this range keeps: the overlap over
     * the file's width, or for a single value whether it is kept.
     */
    public double shareOf(InterpolationRange file) {
        double width = file.hi - file.lo;
        if (!(width > 0)) {
            return contains(file.lo) ? 1 : 0;
        }
        double overlap = Math.min(file.hi, hi) - Math.max(file.lo, lo);
        return Math.max(0, Math.min(overlap / width, 1));
    }

    /**
     * The value as a double for a type of the unit: NaN for a NaN or infinite one, or a discrete value beyond the
     * integers a double holds exactly.
     */
    public static double exact(double value, double unit) {
        return Double.isNaN(value) || Double.isInfinite(value)
                || (unit > 0 && Math.abs(value) >= EXACT_INTEGER_LIMIT) ? Double.NaN : value;
    }
}
