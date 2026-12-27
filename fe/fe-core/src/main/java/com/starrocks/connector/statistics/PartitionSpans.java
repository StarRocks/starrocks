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

import com.starrocks.sql.optimizer.Utils;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;

/**
 * The values the analyzed partitions of one numeric column can hold, as sorted, disjoint [start, end) spans:
 * each partition spans its whole partition unit (the hour / day / month / year its values fall in, an identity
 * value), not just the rows ANALYZE saw, and adjacent partitions merge. A value outside every span would belong
 * to a partition ANALYZE has not seen.
 *
 * <p>Time units are cut in the FE's local wall clock, the domain the statistics use for a DATETIME; a TIMESTAMPTZ
 * partitioned in UTC is therefore off by the zone offset. That is accepted: the spans only decide whether to trust
 * the summaries, and the rows of each partition stay exact.
 */
final class PartitionSpans {
    private static final double HOUR = 3600;
    private static final double DAY = 86400;
    private static final double MONTH = 28 * 86400;
    private static final double YEAR = 365 * 86400;

    private final double granule;
    private final boolean isDate;
    private final boolean isIntegral;
    private final double[] starts;
    private final double[] ends;

    private PartitionSpans(double granule, boolean isDate, boolean isIntegral, double[] starts, double[] ends) {
        this.granule = granule;
        this.isDate = isDate;
        this.isIntegral = isIntegral;
        this.starts = starts;
        this.ends = ends;
    }

    boolean matches(double granule, boolean isDate, boolean isIntegral) {
        return this.granule == granule && this.isDate == isDate && this.isIntegral == isIntegral;
    }

    static PartitionSpans of(ConnectorPartitionSummary summary, double granule, boolean isDate, boolean isIntegral) {
        int n = 0;
        double[][] spans = new double[summary.size()][];
        for (int i = 0; i < summary.size(); i++) {
            double min = summary.min(i);
            double max = summary.max(i);
            if (summary.rowCount(i) > summary.nullCount(i) && !Double.isNaN(min) && !Double.isNaN(max)) {
                spans[n++] = new double[] {start(min, granule),
                        end(max, granule, isDate, isIntegral)};
            }
        }
        double[][] sorted = Arrays.copyOf(spans, n);
        Arrays.sort(sorted, (a, b) -> Double.compare(a[0], b[0]));
        double[] starts = new double[n];
        double[] ends = new double[n];
        int m = 0;
        for (double[] span : sorted) {
            if (m > 0 && span[0] <= ends[m - 1]) {
                ends[m - 1] = Math.max(ends[m - 1], span[1]);
            } else {
                starts[m] = span[0];
                ends[m] = span[1];
                m++;
            }
        }
        return new PartitionSpans(granule, isDate, isIntegral, Arrays.copyOf(starts, m), Arrays.copyOf(ends, m));
    }

    boolean isEmpty() {
        return starts.length == 0;
    }

    double first() {
        return starts[0];
    }

    // exclusive
    double last() {
        return ends[ends.length - 1];
    }

    boolean covers(double value) {
        int k = Arrays.binarySearch(starts, value);
        int span = k >= 0 ? k : -k - 2;
        return span >= 0 && value < ends[span];
    }

    // Whether [lo, hi] (hi excluded when hiOpen) holds a value in a hole between two spans.
    boolean crossesHole(double lo, double hi, boolean hiOpen) {
        for (int k = 0; k + 1 < starts.length; k++) {
            double holeStart = ends[k];
            double holeEnd = starts[k + 1];
            if ((hiOpen ? hi > holeStart : hi >= holeStart) && lo < holeEnd) {
                return true;
            }
        }
        return false;
    }

    private static double start(double value, double granule) {
        if (granule > 0) {
            return Utils.getLongFromDateTime(truncate(Utils.getDatetimeFromLong((long) value), granule));
        }
        return value;
    }

    private static double end(double value, double granule, boolean isDate, boolean isIntegral) {
        if (granule > 0) {
            LocalDateTime start = truncate(Utils.getDatetimeFromLong((long) value), granule);
            return Utils.getLongFromDateTime(next(start, granule));
        }
        if (isDate) {
            return Utils.getLongFromDateTime(Utils.getDatetimeFromLong((long) value).plusDays(1));
        }
        // whole numbers are 1 apart; other values can sit arbitrarily close to an analyzed one
        return isIntegral ? value + 1 : Math.nextUp(value);
    }

    private static LocalDateTime truncate(LocalDateTime time, double granule) {
        if (granule == HOUR) {
            return time.truncatedTo(ChronoUnit.HOURS);
        } else if (granule == DAY) {
            return time.truncatedTo(ChronoUnit.DAYS);
        } else if (granule == MONTH) {
            return time.truncatedTo(ChronoUnit.DAYS).withDayOfMonth(1);
        } else if (granule == YEAR) {
            return time.truncatedTo(ChronoUnit.DAYS).withDayOfYear(1);
        }
        return time;
    }

    private static LocalDateTime next(LocalDateTime start, double granule) {
        if (granule == HOUR) {
            return start.plusHours(1);
        } else if (granule == DAY) {
            return start.plusDays(1);
        } else if (granule == MONTH) {
            return start.plusMonths(1);
        } else if (granule == YEAR) {
            return start.plusYears(1);
        }
        // an unknown unit: only the second the value is in
        return start.plusSeconds(1);
    }
}
