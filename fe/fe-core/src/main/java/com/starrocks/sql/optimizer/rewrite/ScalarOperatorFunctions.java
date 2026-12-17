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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/sql/optimizer/rewrite/ScalarOperatorFunctions.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.sql.optimizer.rewrite;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.re2j.Matcher;
import com.google.re2j.Pattern;
import com.google.re2j.PatternSyntaxException;
import com.starrocks.authorization.AuthorizationMgr;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import net.openhft.hashing.LongHashFunction;
import org.apache.commons.lang.StringUtils;
import org.apache.http.NameValuePair;
import org.apache.http.client.utils.URLEncodedUtils;
import org.joda.time.DateTime;
import org.joda.time.format.DateTimeFormat;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoUnit;
import java.time.temporal.IsoFields;
import java.time.temporal.TemporalAdjusters;
import java.time.temporal.TemporalUnit;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.sql.analyzer.FunctionAnalyzer.HAS_TIME_PART;
import static com.starrocks.type.PrimitiveType.BIGINT;
import static com.starrocks.type.PrimitiveType.BITMAP;
import static com.starrocks.type.PrimitiveType.BOOLEAN;
import static com.starrocks.type.PrimitiveType.DATE;
import static com.starrocks.type.PrimitiveType.DATETIME;
import static com.starrocks.type.PrimitiveType.DECIMAL128;
import static com.starrocks.type.PrimitiveType.DECIMAL256;
import static com.starrocks.type.PrimitiveType.DECIMAL32;
import static com.starrocks.type.PrimitiveType.DECIMAL64;
import static com.starrocks.type.PrimitiveType.DECIMALV2;
import static com.starrocks.type.PrimitiveType.DOUBLE;
import static com.starrocks.type.PrimitiveType.FLOAT;
import static com.starrocks.type.PrimitiveType.HLL;
import static com.starrocks.type.PrimitiveType.INT;
import static com.starrocks.type.PrimitiveType.JSON;
import static com.starrocks.type.PrimitiveType.LARGEINT;
import static com.starrocks.type.PrimitiveType.PERCENTILE;
import static com.starrocks.type.PrimitiveType.SMALLINT;
import static com.starrocks.type.PrimitiveType.TIME;
import static com.starrocks.type.PrimitiveType.TINYINT;
import static com.starrocks.type.PrimitiveType.VARCHAR;

/**
 * Constant Functions List
 */
public class ScalarOperatorFunctions {
    public static final Set<String> SUPPORT_JAVA_STYLE_DATETIME_FORMATTER =
            ImmutableSet.<String>builder().add("yyyy-MM-dd").add("yyyy-MM-dd HH:mm:ss").add("yyyyMMdd").build();

    private static final int CONSTANT_128 = 128;
    private static final BigInteger INT_128_OPENER = BigInteger.ONE.shiftLeft(CONSTANT_128 + 1);
    private static final BigInteger[] INT_128_MASK1_ARR1 = new BigInteger[CONSTANT_128];

    private static final int YEAR_MIN = 0;
    private static final int YEAR_MAX = 9999;
    private static final int DAY_OF_YEAR_MIN = 1;
    private static final int DAY_OF_YEAR_MAX = 366;

    private static final LocalDateTime TIME_SLICE_START = LocalDateTime.of(1, 1, 1, 0, 0);

    private static final Map<String, TemporalUnit> TIME_SLICE_UNIT_MAPPING;

    private static final int MAX_NOW_PRECISION = 6;
    private static final Integer[] NOW_PRECISION_FACTORS = new Integer[MAX_NOW_PRECISION];

    static {
        for (int shiftBy = 0; shiftBy < CONSTANT_128; ++shiftBy) {
            INT_128_MASK1_ARR1[shiftBy] = INT_128_OPENER.subtract(BigInteger.ONE).shiftRight(shiftBy + 1);
        }

        TIME_SLICE_UNIT_MAPPING = ImmutableMap.<String, TemporalUnit>builder()
                .put("second", ChronoUnit.SECONDS)
                .put("minute", ChronoUnit.MINUTES)
                .put("hour", ChronoUnit.HOURS)
                .put("day", ChronoUnit.DAYS)
                .put("month", ChronoUnit.MONTHS)
                .put("year", ChronoUnit.YEARS)
                .put("week", ChronoUnit.WEEKS)
                .put("quarter", IsoFields.QUARTER_YEARS)
                .build();
        for (int i = 0, val = 100000000; i < 6; i++, val /= 10) {
            NOW_PRECISION_FACTORS[i] = val;
        }
    }

    // NOTE: Have to be consistent with BE implementation in `time_functions.cpp`
    public static class TimeFunctions {
        static final int NUMBER_OF_LEAP_YEAR = 366;
        static final int NUMBER_OF_NON_LEAP_YEAR = 365;

        static long computeDayNR(long year, long month, long day) {
            long y = year;
            if (y == 0 && month == 0) {
                return 0;
            }
            long delsum = NUMBER_OF_NON_LEAP_YEAR * y + 31 * (month - 1) + day;
            if (month <= 2) {
                y--;
            } else {
                delsum -= (month * 4 + 23) / 10;
            }
            long tmp = ((y / 100 + 1) * 3) / 4;
            long result = delsum + y / 4 - tmp;
            Preconditions.checkArgument(result >= 0);
            return result;
        }

        static long computeWeekDay(long days, boolean sundayFirstDayOfWeek) {
            return (days + 5 + (sundayFirstDayOfWeek ? 1 : 0)) % 7;
        }

        static long computeDaysInYear(long year) {
            return (year & 3) == 0 && ((year % 100 != 0) || (year % 400 == 0 && (year != 0))) ? NUMBER_OF_LEAP_YEAR
                    : NUMBER_OF_NON_LEAP_YEAR;
        }

        public static Pair<Long, Long> computeYearWeekValue(long year, long month, long day, int weekBehaviour) {
            weekBehaviour = weekBehaviour & 0x7;
            if ((weekBehaviour & 0x1) == 0) {
                weekBehaviour ^= 0x4;
            }

            long days = 0;
            long dayNR = computeDayNR(year, month, day);
            long firstDayNR = computeDayNR(year, 1, 1);
            boolean bMondayFirst = (weekBehaviour & 0x1) != 0;
            boolean bWeekYear = (weekBehaviour & 0x2) != 0;
            boolean bFirstWeekDay = (weekBehaviour & 0x4) != 0;

            long weekDay = computeWeekDay(firstDayNR, !bMondayFirst);
            long yearLocal = year;
            if (month == 1 && day <= (7 - weekDay)) {
                if (!bWeekYear && ((bFirstWeekDay && weekDay != 0) || (!bFirstWeekDay && weekDay >= 4))) {
                    return Pair.create(yearLocal, (long) 0);
                }
                bWeekYear = true;
                yearLocal--;
                days = computeDaysInYear(yearLocal);
                firstDayNR -= days;
                weekDay = (weekDay + 53 * 7 - days) % 7;
            }

            if ((bFirstWeekDay && weekDay != 0) || (!bFirstWeekDay && weekDay >= 4)) {
                days = dayNR - (firstDayNR + 7 - weekDay);
            } else {
                days = dayNR - (firstDayNR - weekDay);
            }
            if (bWeekYear && days >= 52 * 7) {
                weekDay = (weekDay + computeDaysInYear(yearLocal)) % 7;
                if ((!bFirstWeekDay && weekDay < 4) || (bFirstWeekDay && weekDay == 0)) {
                    yearLocal++;
                    return Pair.create(yearLocal, (long) 1);
                }
            }
            return Pair.create(yearLocal, days / 7 + 1);
        }

        public static long computeWeek(long year, long month, long day, int weekBehaviour) {
            Pair<Long, Long> value = computeYearWeekValue(year, month, day, weekBehaviour);
            return value.second;
        }

        public static long computeYearWeek(long year, long month, long day, int weekBehaviour) {
            Pair<Long, Long> value = computeYearWeekValue(year, month, day, weekBehaviour | 2);
            return value.first * 100 + value.second;
        }
    }

    public static class HashFunctions {
        private static final int XX_HASH32_SEED = 0;
        private static final long XX_HASH64_SEED = 0;
        private static final long XX_HASH3_64_SEED = 0;
        private static final int XX_HASH32_PRIME1 = 0x9E3779B1;
        private static final int XX_HASH32_PRIME2 = 0x85EBCA77;
        private static final int XX_HASH32_PRIME3 = 0xC2B2AE3D;
        private static final int XX_HASH32_PRIME4 = 0x27D4EB2F;
        private static final int XX_HASH32_PRIME5 = 0x165667B1;

        public static int hash32(String value, int seed) {
            byte[] data = value.getBytes(StandardCharsets.UTF_8);
            return xxHash32(data, seed);
        }

        public static long hash64(String value, long seed) {
            byte[] data = value.getBytes(StandardCharsets.UTF_8);
            LongHashFunction hasher = LongHashFunction.xx(seed);
            return hasher.hashBytes(data, 0, data.length);
        }

        public static long hash3_64(String value, long seed) {
            byte[] data = value.getBytes(StandardCharsets.UTF_8);
            LongHashFunction hasher = LongHashFunction.xx3(seed);
            return hasher.hashBytes(data, 0, data.length);
        }

        private static int xxHash32(byte[] data, int seed) {
            int offset = 0;
            int hash;

            if (data.length >= 16) {
                int limit = data.length - 16;
                int v1 = seed + XX_HASH32_PRIME1 + XX_HASH32_PRIME2;
                int v2 = seed + XX_HASH32_PRIME2;
                int v3 = seed;
                int v4 = seed - XX_HASH32_PRIME1;

                do {
                    v1 = round(v1, readIntLE(data, offset));
                    offset += 4;
                    v2 = round(v2, readIntLE(data, offset));
                    offset += 4;
                    v3 = round(v3, readIntLE(data, offset));
                    offset += 4;
                    v4 = round(v4, readIntLE(data, offset));
                    offset += 4;
                } while (offset <= limit);

                hash = Integer.rotateLeft(v1, 1) + Integer.rotateLeft(v2, 7) + Integer.rotateLeft(v3, 12)
                        + Integer.rotateLeft(v4, 18);
            } else {
                hash = seed + XX_HASH32_PRIME5;
            }

            hash += data.length;

            while (offset <= data.length - 4) {
                hash += readIntLE(data, offset) * XX_HASH32_PRIME3;
                hash = Integer.rotateLeft(hash, 17) * XX_HASH32_PRIME4;
                offset += 4;
            }

            while (offset < data.length) {
                hash += (data[offset] & 0xFF) * XX_HASH32_PRIME5;
                hash = Integer.rotateLeft(hash, 11) * XX_HASH32_PRIME1;
                offset++;
            }

            hash ^= hash >>> 15;
            hash *= XX_HASH32_PRIME2;
            hash ^= hash >>> 13;
            hash *= XX_HASH32_PRIME3;
            hash ^= hash >>> 16;
            return hash;
        }

        private static int round(int accumulator, int input) {
            accumulator += input * XX_HASH32_PRIME2;
            accumulator = Integer.rotateLeft(accumulator, 13);
            accumulator *= XX_HASH32_PRIME1;
            return accumulator;
        }

        private static int readIntLE(byte[] data, int offset) {
            return (data[offset] & 0xFF) | ((data[offset + 1] & 0xFF) << 8) | ((data[offset + 2] & 0xFF) << 16)
                    | ((data[offset + 3] & 0xFF) << 24);
        }
    }

    @ConstantFunction(name = "xx_hash32", argTypes = {VARCHAR}, returnType = INT)
    public static ConstantOperator xxHash32(ConstantOperator... input) {
        Preconditions.checkArgument(input.length > 0);
        int hashValue = HashFunctions.XX_HASH32_SEED;
        for (ConstantOperator constantOperator : input) {
            if (constantOperator.isNull()) {
                return ConstantOperator.createNull(IntegerType.INT);
            }
            hashValue = HashFunctions.hash32(constantOperator.getVarchar(), hashValue);
        }
        return ConstantOperator.createInt(hashValue);
    }

    @ConstantFunction(name = "xx_hash64", argTypes = {VARCHAR}, returnType = BIGINT)
    public static ConstantOperator xxHash64(ConstantOperator... input) {
        Preconditions.checkArgument(input.length > 0);
        long hashValue = HashFunctions.XX_HASH64_SEED;
        for (ConstantOperator constantOperator : input) {
            if (constantOperator.isNull()) {
                return ConstantOperator.createNull(IntegerType.BIGINT);
            }
            hashValue = HashFunctions.hash64(constantOperator.getVarchar(), hashValue);
        }
        return ConstantOperator.createBigint(hashValue);
    }

    @ConstantFunction(name = "xx_hash3_64", argTypes = {VARCHAR}, returnType = BIGINT)
    public static ConstantOperator xxHash3_64(ConstantOperator... input) {
        Preconditions.checkArgument(input.length > 0);
        long hashValue = HashFunctions.XX_HASH3_64_SEED;
        for (ConstantOperator constantOperator : input) {
            if (constantOperator.isNull()) {
                return ConstantOperator.createNull(IntegerType.BIGINT);
            }
            hashValue = HashFunctions.hash3_64(constantOperator.getVarchar(), hashValue);
        }
        return ConstantOperator.createBigint(hashValue);
    }

    /**
     * date and time function
     */
    @ConstantFunction(name = "timediff", argTypes = {DATETIME, DATETIME}, returnType = TIME, isMonotonic = true)
    public static ConstantOperator timeDiff(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTime(Duration.between(second.getDatetime(), first.getDatetime()).getSeconds());
    }

    @ConstantFunction(name = "datediff", argTypes = {DATETIME, DATETIME}, returnType = INT, isMonotonic = true)
    public static ConstantOperator dateDiff(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt((int) Duration.between(
                second.getDatetime().truncatedTo(ChronoUnit.DAYS),
                first.getDatetime().truncatedTo(ChronoUnit.DAYS)).toDays());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "to_days", argTypes = {DATETIME}, returnType = INT, isMonotonic = true),
            @ConstantFunction(name = "to_days", argTypes = {DATE}, returnType = INT, isMonotonic = true)
    })
    public static ConstantOperator to_days(ConstantOperator first) {
        ConstantOperator second = ConstantOperator.createDatetime(LocalDateTime.of(0000, 01, 01, 00, 00, 00));
        return ConstantOperator.createInt((int) Duration.between(
                second.getDatetime().truncatedTo(ChronoUnit.DAYS),
                first.getDatetime().truncatedTo(ChronoUnit.DAYS)).toDays());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "dayofweek", argTypes = {DATETIME}, returnType = INT),
            @ConstantFunction(name = "dayofweek", argTypes = {DATE}, returnType = INT),
            @ConstantFunction(name = "dayofweek", argTypes = {INT}, returnType = INT)
    })
    public static ConstantOperator dayofweek(ConstantOperator date) {
        // LocalDateTime.getDayOfWeek is return day of the week, such as monday is 1 and sunday is 7.
        // function of dayofweek in starrocks monday is 2 and sunday is 1, so need mod 7 and plus 1.
        return ConstantOperator.createInt((date.getDatetime().getDayOfWeek().getValue()) % 7 + 1);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "years_add", argTypes = {DATETIME,
                    INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "years_add", argTypes = {DATE, INT}, returnType = DATE, isMonotonic = true)
    })
    public static ConstantOperator yearsAdd(ConstantOperator date, ConstantOperator year) {
        if (date.getType().isDate()) {
            return ConstantOperator.createDateOrNull(date.getDatetime().plusYears(year.getInt()));
        } else {
            return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusYears(year.getInt()));
        }
    }

    @ConstantFunction(name = "quarters_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator quartersAdd(ConstantOperator date, ConstantOperator quarter) {
        return ConstantOperator.createDatetimeOrNull(
                date.getDatetime().plus(quarter.getInt(), IsoFields.QUARTER_YEARS));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "months_add", argTypes = {DATETIME,
                    INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "add_months", argTypes = {DATETIME,
                    INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "months_add", argTypes = {DATE, INT}, returnType = DATE, isMonotonic = true),
            @ConstantFunction(name = "add_months", argTypes = {DATE, INT}, returnType = DATE, isMonotonic = true)
    })
    public static ConstantOperator monthsAdd(ConstantOperator date, ConstantOperator month) {
        if (date.getType().isDate()) {
            return ConstantOperator.createDateOrNull(date.getDate().plusMonths(month.getInt()));
        } else {
            return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusMonths(month.getInt()));
        }
    }

    @ConstantFunction(name = "weeks_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator weeksAdd(ConstantOperator date, ConstantOperator week) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusWeeks(week.getInt()));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "adddate", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "date_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "days_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    })
    public static ConstantOperator daysAdd(ConstantOperator date, ConstantOperator day) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusDays(day.getInt()));
    }

    @ConstantFunction(name = "hours_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator hoursAdd(ConstantOperator date, ConstantOperator hour) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusHours(hour.getInt()));
    }

    @ConstantFunction(name = "minutes_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator minutesAdd(ConstantOperator date, ConstantOperator minute) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusMinutes(minute.getInt()));
    }

    @ConstantFunction(name = "seconds_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator secondsAdd(ConstantOperator date, ConstantOperator second) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plusSeconds(second.getInt()));
    }

    @ConstantFunction(name = "milliseconds_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator millisecondsAdd(ConstantOperator date, ConstantOperator millisecond) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plus(millisecond.getInt(), ChronoUnit.MILLIS));
    }

    @ConstantFunction(name = "microseconds_add", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator microsecondsAdd(ConstantOperator date, ConstantOperator microsecond) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().plus(microsecond.getInt(), ChronoUnit.MICROS));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "date_trunc", argTypes = {VARCHAR, DATETIME}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "date_trunc", argTypes = {VARCHAR, DATE}, returnType = DATE, isMonotonic = true)
    })
    public static ConstantOperator dateTrunc(ConstantOperator fmt, ConstantOperator date) {
        if (date.getType().isDate()) {
            switch (fmt.getVarchar()) {
                case "day":
                    return ConstantOperator.createDateOrNull(date.getDate().truncatedTo(ChronoUnit.DAYS));
                case "month":
                    return ConstantOperator.createDateOrNull(
                            date.getDate().with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS));
                case "year":
                    return ConstantOperator.createDateOrNull(
                            date.getDate().with(TemporalAdjusters.firstDayOfYear()).truncatedTo(ChronoUnit.DAYS));
                case "week":
                    return ConstantOperator.createDateOrNull(
                            date.getDate().with(DayOfWeek.MONDAY).truncatedTo(ChronoUnit.DAYS));
                case "quarter":
                    int year = date.getDate().getYear();
                    int month = date.getDate().getMonthValue();
                    int quarterMonth = (month - 1) / 3 * 3 + 1;
                    LocalDateTime quarterDate = LocalDateTime.of(year, quarterMonth, 1, 0, 0);
                    return ConstantOperator.createDateOrNull(quarterDate);
                default:
                    throw new IllegalArgumentException(fmt + " not supported in date_trunc format string");
            }

        } else {
            switch (fmt.getVarchar()) {
                case "second":
                    return ConstantOperator.createDatetimeOrNull(date.getDatetime().truncatedTo(ChronoUnit.SECONDS));
                case "minute":
                    return ConstantOperator.createDatetimeOrNull(date.getDatetime().truncatedTo(ChronoUnit.MINUTES));
                case "hour":
                    return ConstantOperator.createDatetimeOrNull(date.getDatetime().truncatedTo(ChronoUnit.HOURS));
                case "day":
                    return ConstantOperator.createDatetimeOrNull(date.getDatetime().truncatedTo(ChronoUnit.DAYS));
                case "month":
                    return ConstantOperator.createDatetimeOrNull(
                            date.getDatetime().with(TemporalAdjusters.firstDayOfMonth()).truncatedTo(ChronoUnit.DAYS));
                case "year":
                    return ConstantOperator.createDatetimeOrNull(
                            date.getDatetime().with(TemporalAdjusters.firstDayOfYear()).truncatedTo(ChronoUnit.DAYS));
                case "week":
                    return ConstantOperator.createDatetimeOrNull(
                            date.getDatetime().with(DayOfWeek.MONDAY).truncatedTo(ChronoUnit.DAYS));
                case "quarter":
                    int year = date.getDatetime().getYear();
                    int month = date.getDatetime().getMonthValue();
                    int quarterMonth = (month - 1) / 3 * 3 + 1;
                    LocalDateTime quarterDate = LocalDateTime.of(year, quarterMonth, 1, 0, 0);
                    return ConstantOperator.createDatetimeOrNull(quarterDate);
                default:
                    throw new IllegalArgumentException(fmt + " not supported in date_trunc format string");
            }
        }

    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "date_format", argTypes = {DATETIME, VARCHAR}, returnType = VARCHAR, isMonotonic = true),
            @ConstantFunction(name = "date_format", argTypes = {DATE, VARCHAR}, returnType = VARCHAR, isMonotonic = true)
    })
    public static ConstantOperator dateFormat(ConstantOperator date, ConstantOperator fmtLiteral) {
        String format = fmtLiteral.getVarchar();
        if (format.isEmpty()) {
            return ConstantOperator.createNull(VarcharType.VARCHAR);
        }
        // unix style
        if (!SUPPORT_JAVA_STYLE_DATETIME_FORMATTER.contains(format.trim())) {
            DateTimeFormatter builder = DateUtils.unixDatetimeFormatter(fmtLiteral.getVarchar());
            return ConstantOperator.createVarchar(builder.format(date.getDatetime()));
        } else {
            String result = date.getDatetime().format(DateTimeFormatter.ofPattern(fmtLiteral.getVarchar()));
            return ConstantOperator.createVarchar(result);
        }
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "jodatime_format", argTypes = {DATETIME, VARCHAR},
                    returnType = VARCHAR, isMonotonic = true),
            @ConstantFunction(name = "jodatime_format", argTypes = {DATE, VARCHAR},
                    returnType = VARCHAR, isMonotonic = true)
    })
    public static ConstantOperator jodatimeFormat(ConstantOperator date, ConstantOperator fmtLiteral) {
        String format = fmtLiteral.getVarchar();
        if (format.isEmpty()) {
            return ConstantOperator.createNull(VarcharType.VARCHAR);
        }
        org.joda.time.format.DateTimeFormatter formatter = DateTimeFormat.forPattern(format);
        DateTime jodaDateTime = new DateTime(date.getDatetime()
                .atZone(ZoneId.systemDefault()) // Associate with the default time zone of the system
                .toInstant()
                .toEpochMilli());
        return ConstantOperator.createVarchar(jodaDateTime.toString(formatter));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "last_day", argTypes = {DATE}, returnType = DATE, isMonotonic = true),
            @ConstantFunction(name = "last_day", argTypes = {DATETIME}, returnType = DATE, isMonotonic = true),
            @ConstantFunction(name = "last_day", argTypes = {DATE, VARCHAR}, returnType = DATE, isMonotonic = true),
            @ConstantFunction(name = "last_day", argTypes = {DATETIME, VARCHAR}, returnType = DATE, isMonotonic = true),
    })
    public static ConstantOperator lastDay(ConstantOperator date, ConstantOperator... unitArgs) {
        if (date.isNull()) {
            return ConstantOperator.createNull(date.getType());
        }

        String unit = "month";
        if (unitArgs.length > 0) {
            if (unitArgs[0].isNull()) {
                return ConstantOperator.createNull(date.getType());
            }
            unit = unitArgs[0].getVarchar().toLowerCase();
        }

        LocalDateTime dt = date.getDatetime();
        LocalDate resultDate;
        switch (unit) {
            case "month":
                resultDate = dt.with(TemporalAdjusters.lastDayOfMonth()).toLocalDate();
                break;
            case "quarter":
                int currentQuarter = (dt.getMonthValue() - 1) / 3;
                Month lastMonthOfQuarter = Month.of((currentQuarter + 1) * 3);
                LocalDate quarterEnd = LocalDate.of(dt.getYear(), lastMonthOfQuarter, 1)
                        .with(TemporalAdjusters.lastDayOfMonth());
                resultDate = quarterEnd;
                break;
            case "year":
                resultDate = LocalDate.of(dt.getYear(), 12, 31);
                break;
            default:
                throw new IllegalArgumentException("Invalid unit for last_day(): " + unit);
        }

        return ConstantOperator.createDateOrNull(resultDate.atStartOfDay());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "to_iso8601", argTypes = {DATETIME}, returnType = VARCHAR, isMonotonic = true),
            @ConstantFunction(name = "to_iso8601", argTypes = {DATE}, returnType = VARCHAR, isMonotonic = true)
    })
    public static ConstantOperator toISO8601(ConstantOperator date) {
        if (date.getType().isDatetime()) {
            DateTimeFormatter fmt = DateUtils.unixDatetimeFormatter("%Y-%m-%dT%H:%i:%s.%f", true);
            String result = date.getDatetime().format(fmt);
            return ConstantOperator.createVarchar(result);
        }
        String result = date.getDate().format(DateUtils.DATE_FORMATTER_UNIX);
        return ConstantOperator.createVarchar(result);
    }

    @ConstantFunction(name = "str_to_date", argTypes = {VARCHAR, VARCHAR}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator dateParse(ConstantOperator date, ConstantOperator fmtLiteral) {
        DateTimeFormatter builder = DateUtils.unixDatetimeFormatter(fmtLiteral.getVarchar(), false);
        String dateStr = StringUtils.strip(date.getVarchar(), "\r\n\t ");
        boolean allowThrowException = ConnectContext.get() != null
                && SqlModeHelper.check(ConnectContext.get().getSessionVariable().getSqlMode(),
                SqlModeHelper.MODE_ALLOW_THROW_EXCEPTION);
        try {
            if (HAS_TIME_PART.matcher(fmtLiteral.getVarchar()).matches()) {
                LocalDateTime ldt;
                try {
                    ldt = LocalDateTime.from(builder.withResolverStyle(ResolverStyle.STRICT).parse(dateStr));
                } catch (DateTimeParseException e) {
                    // If parsing fails, it can be re-parsed from the position of the successful prefix string.
                    // This way datetime string can use incomplete format
                    // eg. str_to_date('2022-10-18 00:00:00','%Y-%m-%d %H:%s');
                    ldt = LocalDateTime.from(builder.withResolverStyle(ResolverStyle.STRICT)
                            .parse(dateStr.substring(0, e.getErrorIndex())));
                }
                return ConstantOperator.createDatetimeOrNull(ldt);
            } else {
                LocalDate ld = LocalDate.from(builder.withResolverStyle(ResolverStyle.STRICT).parse(dateStr));
                return ConstantOperator.createDatetimeOrNull(ld.atTime(0, 0, 0));
            }
        } catch (DateTimeParseException e) {
            if (allowThrowException) {
                throw new StarRocksPlannerException("Fail to parse date", ErrorType.USER_ERROR);
            } else {
                throw e;
            }
        }
    }

    @ConstantFunction(name = "str2date", argTypes = {VARCHAR, VARCHAR}, returnType = DATE, isMonotonic = true)
    public static ConstantOperator str2Date(ConstantOperator date, ConstantOperator fmtLiteral) {
        DateTimeFormatterBuilder builder = DateUtils.unixDatetimeFormatBuilder(fmtLiteral.getVarchar(), false);
        boolean allowThrowException = ConnectContext.get() != null
                && SqlModeHelper.check(ConnectContext.get().getSessionVariable().getSqlMode(),
                SqlModeHelper.MODE_ALLOW_THROW_EXCEPTION);
        try {
            LocalDate ld = LocalDate.from(builder.toFormatter().withResolverStyle(ResolverStyle.STRICT).parse(
                    StringUtils.strip(date.getVarchar(), "\r\n\t ")));
            return ConstantOperator.createDatetime(ld.atTime(0, 0, 0), DateType.DATE);
        } catch (DateTimeParseException e) {
            if (allowThrowException) {
                throw new StarRocksPlannerException("Fail to parse date", ErrorType.USER_ERROR);
            } else {
                throw e;
            }
        }
    }

    @ConstantFunction(name = "to_date", argTypes = {DATETIME}, returnType = DATE, isMonotonic = true)
    public static ConstantOperator toDate(ConstantOperator dateTime) {
        LocalDateTime dt = dateTime.getDatetime();
        LocalDateTime newDt = dt.truncatedTo(ChronoUnit.DAYS);
        return ConstantOperator.createDateOrNull(newDt);
    }

    @ConstantFunction(name = "years_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator yearsSub(ConstantOperator date, ConstantOperator year) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusYears(year.getInt()));
    }

    @ConstantFunction(name = "quarters_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator quartersSub(ConstantOperator date, ConstantOperator quarter) {
        return ConstantOperator.createDatetimeOrNull(
                date.getDatetime().minus(quarter.getInt(), IsoFields.QUARTER_YEARS));
    }

    @ConstantFunction(name = "months_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator monthsSub(ConstantOperator date, ConstantOperator month) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusMonths(month.getInt()));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "subdate", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "date_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true),
            @ConstantFunction(name = "days_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    })
    public static ConstantOperator daysSub(ConstantOperator date, ConstantOperator day) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusDays(day.getInt()));
    }

    @ConstantFunction(name = "weeks_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator weeksSub(ConstantOperator date, ConstantOperator week) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusWeeks(week.getInt()));
    }

    @ConstantFunction(name = "hours_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator hoursSub(ConstantOperator date, ConstantOperator hour) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusHours(hour.getInt()));
    }

    @ConstantFunction(name = "minutes_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator minutesSub(ConstantOperator date, ConstantOperator minute) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusMinutes(minute.getInt()));
    }

    @ConstantFunction(name = "seconds_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator secondsSub(ConstantOperator date, ConstantOperator second) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minusSeconds(second.getInt()));
    }

    @ConstantFunction(name = "milliseconds_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator millisecondsSub(ConstantOperator date, ConstantOperator millisecond) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minus(millisecond.getInt(), ChronoUnit.MILLIS));
    }

    @ConstantFunction(name = "microseconds_sub", argTypes = {DATETIME, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator microsecondsSub(ConstantOperator date, ConstantOperator microsecond) {
        return ConstantOperator.createDatetimeOrNull(date.getDatetime().minus(microsecond.getInt(), ChronoUnit.MICROS));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "year", argTypes = {DATETIME}, returnType = SMALLINT, isMonotonic = true),
            @ConstantFunction(name = "year", argTypes = {DATE}, returnType = SMALLINT, isMonotonic = true)
    })
    public static ConstantOperator year(ConstantOperator arg) {
        return ConstantOperator.createSmallInt((short) arg.getDatetime().getYear());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "week", argTypes = {DATETIME}, returnType = INT),
            @ConstantFunction(name = "week", argTypes = {DATE}, returnType = INT)
    })
    public static ConstantOperator week(ConstantOperator arg) {
        LocalDateTime dt = arg.getDatetime();
        long result =
                TimeFunctions.computeWeek(dt.getYear(), dt.getMonthValue(), dt.getDayOfMonth(), 0);
        return ConstantOperator.createInt((int) result);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "week", argTypes = {DATETIME, INT}, returnType = INT),
            @ConstantFunction(name = "week", argTypes = {DATE, INT}, returnType = INT)
    })
    public static ConstantOperator weekWithMode(ConstantOperator arg, ConstantOperator mode) {
        LocalDateTime dt = arg.getDatetime();
        long result = TimeFunctions.computeWeek(dt.getYear(), dt.getMonthValue(), dt.getDayOfMonth(), mode.getInt());
        return ConstantOperator.createInt((int) result);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "yearweek", argTypes = {DATETIME}, returnType = INT),
            @ConstantFunction(name = "yearweek", argTypes = {DATE}, returnType = INT)
    })
    public static ConstantOperator yearWeek(ConstantOperator arg) {
        LocalDateTime dt = arg.getDatetime();
        long result =
                TimeFunctions.computeYearWeek(dt.getYear(), dt.getMonthValue(), dt.getDayOfMonth(), 0);
        return ConstantOperator.createInt((int) result);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "yearweek", argTypes = {DATETIME, INT}, returnType = INT),
            @ConstantFunction(name = "yearweek", argTypes = {DATE, INT}, returnType = INT)
    })
    public static ConstantOperator yearWeekWithMode(ConstantOperator arg, ConstantOperator mode) {
        LocalDateTime dt = arg.getDatetime();
        long result = TimeFunctions.computeYearWeek(dt.getYear(), dt.getMonthValue(), dt.getDayOfMonth(), mode.getInt());
        return ConstantOperator.createInt((int) result);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "month", argTypes = {DATETIME}, returnType = TINYINT),
            @ConstantFunction(name = "month", argTypes = {DATE}, returnType = TINYINT)
    })
    public static ConstantOperator month(ConstantOperator arg) {
        return ConstantOperator.createTinyInt((byte) arg.getDatetime().getMonthValue());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "day", argTypes = {DATETIME}, returnType = TINYINT),
            @ConstantFunction(name = "day", argTypes = {DATE}, returnType = TINYINT)
    })
    public static ConstantOperator day(ConstantOperator arg) {
        return ConstantOperator.createTinyInt((byte) arg.getDatetime().getDayOfMonth());
    }

    @ConstantFunction(name = "date", argTypes = {DATETIME}, returnType = DATE)
    public static ConstantOperator date(ConstantOperator arg) {
        LocalDateTime datetime = LocalDateTime.of(arg.getDate().toLocalDate(), LocalTime.MIN);
        return ConstantOperator.createDateOrNull(datetime);
    }

    @ConstantFunction(name = "timestamp", argTypes = {DATETIME}, returnType = DATETIME)
    public static ConstantOperator timestamp(ConstantOperator arg) throws AnalysisException {
        return arg;
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "convert_tz", argTypes = {DATE, VARCHAR, VARCHAR}, returnType = DATETIME),
            @ConstantFunction(name = "convert_tz", argTypes = {DATETIME, VARCHAR, VARCHAR}, returnType = DATETIME)
    })
    public static ConstantOperator convert_tz(ConstantOperator arg, ConstantOperator fromTz, ConstantOperator toTz) {
        LocalDateTime dt = arg.getDatetime();
        ZoneId oldZone = ZoneId.of(fromTz.getVarchar());

        ZoneId newZone = ZoneId.of(toTz.getVarchar());
        LocalDateTime newDateTime = dt.atZone(oldZone).withZoneSameInstant(newZone).toLocalDateTime();
        return ConstantOperator.createDatetime(newDateTime);
    }

    @ConstantFunction(name = "current_timezone", argTypes = {}, returnType = VARCHAR)
    public static ConstantOperator current_timezone() {
        return ConstantOperator.createVarchar(TimeUtils.getTimeZone().getID());
    }

    @ConstantFunction(name = "unix_timestamp", argTypes = {}, returnType = BIGINT)
    public static ConstantOperator unixTimestampNow() {
        return unixTimestamp(now());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "unix_timestamp", argTypes = {DATETIME}, returnType = BIGINT, isMonotonic = true),
            @ConstantFunction(name = "unix_timestamp", argTypes = {DATE}, returnType = BIGINT, isMonotonic = true)
    })
    public static ConstantOperator unixTimestamp(ConstantOperator arg) {
        LocalDateTime dt = arg.getDatetime();
        ZonedDateTime zdt = ZonedDateTime.of(dt, TimeUtils.getTimeZone().toZoneId());
        long value = zdt.toEpochSecond();
        if (value < 0 || value > TimeUtils.MAX_UNIX_TIMESTAMP) {
            value = 0;
        }
        return ConstantOperator.createBigint(value);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "from_unixtime", argTypes = {INT}, returnType = VARCHAR, isMonotonic = true),
            @ConstantFunction(name = "from_unixtime", argTypes = {BIGINT}, returnType = VARCHAR, isMonotonic = true)
    })
    public static ConstantOperator fromUnixTime(ConstantOperator unixTime) throws AnalysisException {
        long value = 0;
        if (unixTime.getType().isInt()) {
            value = unixTime.getInt();
        } else {
            value = unixTime.getBigint();
        }
        if (value < 0 || value > TimeUtils.MAX_UNIX_TIMESTAMP) {
            throw new AnalysisException(
                    "unixtime should larger than zero and less than " + TimeUtils.MAX_UNIX_TIMESTAMP);
        }
        ConstantOperator dl = ConstantOperator.createDatetime(
                LocalDateTime.ofInstant(Instant.ofEpochSecond(value), TimeUtils.getTimeZone().toZoneId()));
        return ConstantOperator.createVarchar(dl.toString());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "from_unixtime_ms", argTypes = {BIGINT}, returnType = VARCHAR, isMonotonic = true),
    })
    public static ConstantOperator fromUnixTimeMs(ConstantOperator unixTime) throws AnalysisException {
        long millisecond = unixTime.getBigint();

        if (millisecond < 0 || millisecond > TimeUtils.MAX_UNIX_TIMESTAMP * 1000) {
            throw new AnalysisException(
                    "unixtime should larger than zero and less than " + TimeUtils.MAX_UNIX_TIMESTAMP);
        }
        long second = millisecond / 1000;
        ConstantOperator dl = ConstantOperator.createDatetime(
                LocalDateTime.ofInstant(Instant.ofEpochSecond(second), TimeUtils.getTimeZone().toZoneId()));
        return ConstantOperator.createVarchar(dl.toString());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "from_unixtime", argTypes = {INT, VARCHAR}, returnType = VARCHAR, isMonotonic = true),
            @ConstantFunction(name = "from_unixtime", argTypes = {BIGINT, VARCHAR}, returnType = VARCHAR, isMonotonic = true)
    })
    public static ConstantOperator fromUnixTime(ConstantOperator unixTime, ConstantOperator fmtLiteral)
            throws AnalysisException {
        long value = 0;
        if (unixTime.getType().isInt()) {
            value = unixTime.getInt();
        } else {
            value = unixTime.getBigint();
        }
        if (value < 0 || value > TimeUtils.MAX_UNIX_TIMESTAMP) {
            throw new AnalysisException(
                    "unixtime should larger than zero and less than " + TimeUtils.MAX_UNIX_TIMESTAMP);
        }
        ConstantOperator dl = ConstantOperator.createDatetime(
                LocalDateTime.ofInstant(Instant.ofEpochSecond(value), TimeUtils.getTimeZone().toZoneId()));
        return dateFormat(dl, fmtLiteral);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "from_unixtime", argTypes = {INT, VARCHAR, VARCHAR},
                              returnType = VARCHAR, isMonotonic = true),
            @ConstantFunction(name = "from_unixtime", argTypes = {BIGINT, VARCHAR, VARCHAR},
                              returnType = VARCHAR, isMonotonic = true)
    })
    public static ConstantOperator fromUnixTime(ConstantOperator unixTime, ConstantOperator fmtLiteral, ConstantOperator timezone)
            throws AnalysisException {
        long value = 0;
        if (unixTime.getType().isInt()) {
            value = unixTime.getInt();
        } else {
            value = unixTime.getBigint();
        }
        if (value < 0 || value > TimeUtils.MAX_UNIX_TIMESTAMP) {
            throw new AnalysisException(
                    "unixtime should larger than zero and less than " + TimeUtils.MAX_UNIX_TIMESTAMP);
        }
        ConstantOperator dl = ConstantOperator.createDatetime(
                LocalDateTime.ofInstant(Instant.ofEpochSecond(value),
                TimeUtils.getOrSystemTimeZone(timezone.getVarchar()).toZoneId()));
        return dateFormat(dl, fmtLiteral);
    }

    @ConstantFunction(name = "to_datetime", argTypes = {BIGINT, INT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator toDatetime(ConstantOperator unixtime, ConstantOperator scale) {
        long seconds = unixtime.getBigint();
        long nanos = 0;
        int scaleValue = 0;
        if (scale != null && scale.getInt() > 0) {
            scaleValue = scale.getInt();
        }
        switch (scaleValue) {
            case 0:
                break;
            case 3:
                nanos = (seconds % 1000) * 1000_000;
                seconds /= 1000;
                break;
            case 6:
                nanos = (seconds % 1000_000) * 1000;
                seconds /= 1000_000;
                break;
            default:
                return ConstantOperator.NULL;
        }

        if (seconds < 0 || seconds > TimeUtils.MAX_UNIX_TIMESTAMP || nanos < 0) {
            return ConstantOperator.NULL;
        }

        if (scaleValue == 0) {
            return ConstantOperator.createDatetime(
                    LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds), TimeUtils.getTimeZone().toZoneId()));
        } else {
            return ConstantOperator.createDatetime(
                    LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds).plusNanos(nanos),
                            TimeUtils.getTimeZone().toZoneId()));
        }
    }

    @ConstantFunction(name = "to_datetime", argTypes = {BIGINT}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator toDatetime(ConstantOperator unixtime) {
        long seconds = unixtime.getBigint();
        if (seconds < 0 || seconds > TimeUtils.MAX_UNIX_TIMESTAMP) {
            return ConstantOperator.NULL;
        }
        return ConstantOperator.createDatetime(
                LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds), TimeUtils.getTimeZone().toZoneId()));
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "curtime", argTypes = {}, returnType = TIME),
            @ConstantFunction(name = "current_time", argTypes = {}, returnType = TIME)
    })
    public static ConstantOperator curTime() {
        ConnectContext connectContext = ConnectContext.get();
        LocalDateTime startTime = Instant.ofEpochMilli(connectContext.getStartTime() / 1000 * 1000)
                .atZone(TimeUtils.getTimeZone().toZoneId()).toLocalDateTime();
        double second = startTime.getHour() * 3600D + startTime.getMinute() * 60D + startTime.getSecond();
        return ConstantOperator.createTime(second);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "now", argTypes = {}, returnType = DATETIME),
            @ConstantFunction(name = "current_timestamp", argTypes = {}, returnType = DATETIME),
            @ConstantFunction(name = "localtime", argTypes = {}, returnType = DATETIME),
            @ConstantFunction(name = "localtimestamp", argTypes = {}, returnType = DATETIME)
    })
    public static ConstantOperator now() {
        ConnectContext connectContext = ConnectContext.get();
        LocalDateTime startTime = Instant.ofEpochMilli(connectContext.getStartTime() / 1000 * 1000)
                .atZone(TimeUtils.getTimeZone().toZoneId()).toLocalDateTime();
        return ConstantOperator.createDatetimeOrNull(startTime);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "now", argTypes = {INT}, returnType = DATETIME),
            @ConstantFunction(name = "current_timestamp", argTypes = {INT}, returnType = DATETIME)
    })
    public static ConstantOperator now(ConstantOperator fsp) throws AnalysisException {
        int fspVal = fsp.getInt();
        if (fspVal == 0) {
            return now();
        }
        // Although there is a check here, it will not take effect and will be forwarded to BE.
        if (fspVal < 0) {
            throw new AnalysisException("precision must be greater than 0.");
        }
        if (fspVal > 6) {
            throw new AnalysisException("Too-big precision " + fspVal + "specified for 'now'. Maximum is 6.");
        }

        ConnectContext connectContext = ConnectContext.get();
        Instant instant = connectContext.getStartTimeInstant();
        int factor = NOW_PRECISION_FACTORS[fspVal - 1];
        LocalDateTime startTime = Instant.ofEpochSecond(
                        instant.getEpochSecond(), instant.getNano() / factor * factor)
                .atZone(TimeUtils.getTimeZone().toZoneId()).toLocalDateTime();
        return ConstantOperator.createDatetimeOrNull(startTime);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "curdate", argTypes = {}, returnType = DATE),
            @ConstantFunction(name = "current_date", argTypes = {}, returnType = DATE)
    })
    public static ConstantOperator curDate() {
        ConnectContext connectContext = ConnectContext.get();
        LocalDateTime startTime = Instant.ofEpochMilli(connectContext.getStartTime())
                .atZone(TimeUtils.getTimeZone().toZoneId()).toLocalDateTime();
        return ConstantOperator.createDateOrNull(startTime.truncatedTo(ChronoUnit.DAYS));
    }

    @ConstantFunction(name = "utc_timestamp", argTypes = {}, returnType = DATETIME)
    public static ConstantOperator utcTimestamp() {
        // for consistency with mysql, ignore milliseconds
        LocalDateTime utcStartTime = Instant.ofEpochMilli(ConnectContext.get().getStartTime() / 1000 * 1000)
                .atZone(ZoneOffset.UTC).toLocalDateTime();
        return ConstantOperator.createDatetimeOrNull(utcStartTime);
    }

    @ConstantFunction(name = "next_day", argTypes = {DATETIME, VARCHAR}, returnType = DATE, isMonotonic = true)
    public static ConstantOperator nextDay(ConstantOperator date, ConstantOperator dow) {
        int dateDowValue = date.getDate().getDayOfWeek().getValue();
        switch (dow.getVarchar()) {
            case "Sunday":
            case "Sun":
            case "Su":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((13L - dateDowValue) % 7 + 1L));
            case "Monday":
            case "Mon":
            case "Mo":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((7L - dateDowValue) % 7 + 1L));
            case "Tuesday":
            case "Tue":
            case "Tu":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((8L - dateDowValue) % 7 + 1L));
            case "Wednesday":
            case "Wed":
            case "We":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((9L - dateDowValue) % 7 + 1L));
            case "Thursday":
            case "Thu":
            case "Th":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((10L - dateDowValue) % 7 + 1L));
            case "Friday":
            case "Fri":
            case "Fr":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((11L - dateDowValue) % 7 + 1L));
            case "Saturday":
            case "Sat":
            case "Sa":
                return ConstantOperator.createDateOrNull(date.getDate().plusDays((12L - dateDowValue) % 7 + 1L));
            default:
                throw new IllegalArgumentException(dow + " not supported in next_day dow_string");
        }
    }

    @ConstantFunction(name = "previous_day", argTypes = {DATETIME, VARCHAR}, returnType = DATE, isMonotonic = true)
    public static ConstantOperator previousDay(ConstantOperator date, ConstantOperator dow) {
        int dateDowValue = date.getDate().getDayOfWeek().getValue();
        switch (dow.getVarchar()) {
            case "Sunday":
            case "Sun":
            case "Su":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays((dateDowValue - 1L) % 7 + 1L));
            case "Monday":
            case "Mon":
            case "Mo":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays((dateDowValue + 5L) % 7 + 1L));
            case "Tuesday":
            case "Tue":
            case "Tu":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays((dateDowValue + 4L) % 7 + 1L));
            case "Wednesday":
            case "Wed":
            case "We":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays((dateDowValue + 3L) % 7 + 1L));
            case "Thursday":
            case "Thu":
            case "Th":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays((dateDowValue + 2L) % 7 + 1L));
            case "Friday":
            case "Fri":
            case "Fr":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays((dateDowValue + 1L) % 7 + 1L));
            case "Saturday":
            case "Sat":
            case "Sa":
                return ConstantOperator.createDateOrNull(date.getDate().minusDays(dateDowValue % 7 + 1L));
            default:
                throw new IllegalArgumentException(dow + " not supported in previous_day dow_string");
        }
    }

    @ConstantFunction(name = "makedate", argTypes = {INT, INT}, returnType = DATETIME)
    public static ConstantOperator makeDate(ConstantOperator year, ConstantOperator dayOfYear) {
        if (year.isNull() || dayOfYear.isNull()) {
            return ConstantOperator.createNull(DateType.DATE);
        }

        int yearInt = year.getInt();
        if (yearInt < YEAR_MIN || yearInt > YEAR_MAX) {
            return ConstantOperator.createNull(DateType.DATE);
        }

        int dayOfYearInt = dayOfYear.getInt();
        if (dayOfYearInt < DAY_OF_YEAR_MIN || dayOfYearInt > DAY_OF_YEAR_MAX) {
            return ConstantOperator.createNull(DateType.DATE);
        }

        LocalDate ld = LocalDate.of(yearInt, 1, 1)
                .plusDays(dayOfYearInt - 1);

        if (ld.getYear() != year.getInt()) {
            return ConstantOperator.createNull(DateType.DATE);
        }

        return ConstantOperator.createDateOrNull(ld.atTime(0, 0, 0));
    }

    @ConstantFunction(name = "time_slice", argTypes = {DATETIME, INT, VARCHAR}, returnType = DATETIME, isMonotonic = true)
    public static ConstantOperator timeSlice(ConstantOperator datetime, ConstantOperator interval,
                                             ConstantOperator unit) throws AnalysisException {
        return timeSlice(datetime, interval, unit, ConstantOperator.createVarchar("floor"));
    }

    @ConstantFunction(name = "time_slice", argTypes = {DATETIME, INT, VARCHAR, VARCHAR}, returnType = DATETIME,
            isMonotonic = true)
    public static ConstantOperator timeSlice(ConstantOperator datetime, ConstantOperator interval,
                                             ConstantOperator unit, ConstantOperator boundary)
            throws AnalysisException {
        TemporalUnit timeUnit = TIME_SLICE_UNIT_MAPPING.get(unit.getVarchar());
        if (timeUnit == null) {
            throw new IllegalArgumentException(unit + " not supported in time_slice unit param");
        }
        boolean isEnd;
        switch (boundary.getVarchar()) {
            case "floor":
                isEnd = false;
                break;
            case "ceil":
                isEnd = true;
                break;
            default:
                throw new IllegalArgumentException(boundary + " not supported in time_slice boundary param");
        }
        long duration = TIME_SLICE_START.until(datetime.getDatetime(), timeUnit);
        if (duration < 0) {
            throw new AnalysisException("time used with time_slice can't before 0001-01-01 00:00:00");
        }
        long epoch = duration - (duration % interval.getInt());
        if (isEnd) {
            epoch += interval.getInt();
        }
        return ConstantOperator.createDatetimeOrNull(TIME_SLICE_START.plus(epoch, timeUnit));
    }

    /**
     * Math function
     */

    @ConstantFunction(name = "floor", argTypes = {DOUBLE}, returnType = BIGINT)
    public static ConstantOperator floor(ConstantOperator expr) {
        return ConstantOperator.createBigint((long) Math.floor(expr.getDouble()));
    }

    /**
     * Arithmetic function
     */

    @ConstantFunction(name = "add", argTypes = {TINYINT, TINYINT}, returnType = TINYINT, isMonotonic = true)
    public static ConstantOperator addTinyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTinyInt((byte) Math.addExact(first.getTinyInt(), second.getTinyInt()));
    }
    @ConstantFunction(name = "add", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT, isMonotonic = true)
    public static ConstantOperator addSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) Math.addExact(first.getSmallint(), second.getSmallint()));
    }

    @ConstantFunction(name = "add", argTypes = {INT, INT}, returnType = INT, isMonotonic = true)
    public static ConstantOperator addInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(Math.addExact(first.getInt(), second.getInt()));
    }

    @ConstantFunction(name = "add", argTypes = {BIGINT, BIGINT}, returnType = BIGINT, isMonotonic = true)
    public static ConstantOperator addBigInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(Math.addExact(first.getBigint(), second.getBigint()));
    }

    @ConstantFunction(name = "add", argTypes = {DOUBLE, DOUBLE}, returnType = DOUBLE)
    public static ConstantOperator addDouble(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createDouble(first.getDouble() + second.getDouble());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "add", argTypes = {DECIMALV2, DECIMALV2}, returnType = DECIMALV2),
            @ConstantFunction(name = "add", argTypes = {DECIMAL32, DECIMAL32}, returnType = DECIMAL32),
            @ConstantFunction(name = "add", argTypes = {DECIMAL64, DECIMAL64}, returnType = DECIMAL64),
            @ConstantFunction(name = "add", argTypes = {DECIMAL128, DECIMAL128}, returnType = DECIMAL128),
            @ConstantFunction(name = "add", argTypes = {DECIMAL256, DECIMAL256}, returnType = DECIMAL256)
    })
    public static ConstantOperator addDecimal(ConstantOperator first, ConstantOperator second) {
        return createDecimalConstant(first.getDecimal().add(second.getDecimal()));
    }

    @ConstantFunction(name = "add", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT, isMonotonic = true)
    public static ConstantOperator addLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().add(second.getLargeInt()));
    }

    @ConstantFunction(name = "subtract", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT, isMonotonic = true)
    public static ConstantOperator subtractSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) Math.subtractExact(first.getSmallint(), second.getSmallint()));
    }

    @ConstantFunction(name = "subtract", argTypes = {INT, INT}, returnType = INT, isMonotonic = true)
    public static ConstantOperator subtractInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(Math.subtractExact(first.getInt(), second.getInt()));
    }

    @ConstantFunction(name = "subtract", argTypes = {BIGINT, BIGINT}, returnType = BIGINT, isMonotonic = true)
    public static ConstantOperator subtractBigInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(Math.subtractExact(first.getBigint(), second.getBigint()));
    }

    @ConstantFunction(name = "subtract", argTypes = {DOUBLE, DOUBLE}, returnType = DOUBLE)
    public static ConstantOperator subtractDouble(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createDouble(first.getDouble() - second.getDouble());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "subtract", argTypes = {DECIMALV2, DECIMALV2}, returnType = DECIMALV2),
            @ConstantFunction(name = "subtract", argTypes = {DECIMAL32, DECIMAL32}, returnType = DECIMAL32),
            @ConstantFunction(name = "subtract", argTypes = {DECIMAL64, DECIMAL64}, returnType = DECIMAL64),
            @ConstantFunction(name = "subtract", argTypes = {DECIMAL128, DECIMAL128}, returnType = DECIMAL128),
            @ConstantFunction(name = "subtract", argTypes = {DECIMAL256, DECIMAL256}, returnType = DECIMAL256)
    })
    public static ConstantOperator subtractDecimal(ConstantOperator first, ConstantOperator second) {
        return createDecimalConstant(first.getDecimal().subtract(second.getDecimal()));
    }

    @ConstantFunction(name = "subtract", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT, isMonotonic = true)
    public static ConstantOperator subtractLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().subtract(second.getLargeInt()));
    }

    @ConstantFunction(name = "multiply", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT)
    public static ConstantOperator multiplySmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) Math.multiplyExact(first.getSmallint(), second.getSmallint()));
    }

    @ConstantFunction(name = "multiply", argTypes = {INT, INT}, returnType = INT)
    public static ConstantOperator multiplyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(Math.multiplyExact(first.getInt(), second.getInt()));
    }

    @ConstantFunction(name = "multiply", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator multiplyBigInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(Math.multiplyExact(first.getBigint(), second.getBigint()));
    }

    @ConstantFunction(name = "multiply", argTypes = {DOUBLE, DOUBLE}, returnType = DOUBLE)
    public static ConstantOperator multiplyDouble(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createDouble(first.getDouble() * second.getDouble());
    }

    // TODO(stephen): support auto scale up decimal precision
    @ConstantFunction.List(list = {
            @ConstantFunction(name = "multiply", argTypes = {DECIMALV2, DECIMALV2}, returnType = DECIMALV2),
            @ConstantFunction(name = "multiply", argTypes = {DECIMAL32, DECIMAL32}, returnType = DECIMAL32),
            @ConstantFunction(name = "multiply", argTypes = {DECIMAL64, DECIMAL64}, returnType = DECIMAL64),
            @ConstantFunction(name = "multiply", argTypes = {DECIMAL128, DECIMAL128}, returnType = DECIMAL128),
            @ConstantFunction(name = "multiply", argTypes = {DECIMAL256, DECIMAL256}, returnType = DECIMAL256)
    })
    public static ConstantOperator multiplyDecimal(ConstantOperator first, ConstantOperator second) {
        return createDecimalConstant(first.getDecimal().multiply(second.getDecimal()));
    }

    @ConstantFunction(name = "multiply", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT)
    public static ConstantOperator multiplyLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().multiply(second.getLargeInt()));
    }

    private static ConstantOperator handleDivisionByZero(Type type) {
        if (ConnectContext.get() != null
                && SqlModeHelper.check(ConnectContext.get().getSessionVariable().getSqlMode(),
                SqlModeHelper.MODE_ERROR_FOR_DIVISION_BY_ZERO)) {
            throw new StarRocksPlannerException("Division by zero", ErrorType.USER_ERROR);
        }
        return ConstantOperator.createNull(type);
    }

    @ConstantFunction(name = "divide", argTypes = {DOUBLE, DOUBLE}, returnType = DOUBLE)
    public static ConstantOperator divideDouble(ConstantOperator first, ConstantOperator second) {
        if (second.getDouble() == 0.0) {
            return handleDivisionByZero(FloatType.DOUBLE);
        }
        return ConstantOperator.createDouble(first.getDouble() / second.getDouble());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "divide", argTypes = {DECIMALV2, DECIMALV2}, returnType = DECIMALV2),
            @ConstantFunction(name = "divide", argTypes = {DECIMAL32, DECIMAL32}, returnType = DECIMAL32),
            @ConstantFunction(name = "divide", argTypes = {DECIMAL64, DECIMAL64}, returnType = DECIMAL64),
            @ConstantFunction(name = "divide", argTypes = {DECIMAL128, DECIMAL128}, returnType = DECIMAL128),
            @ConstantFunction(name = "divide", argTypes = {DECIMAL256, DECIMAL256}, returnType = DECIMAL256)
    })
    public static ConstantOperator divideDecimal(ConstantOperator first, ConstantOperator second) {
        if (BigDecimal.ZERO.compareTo(second.getDecimal()) == 0) {
            return handleDivisionByZero(second.getType());
        }
        return createDecimalConstant(first.getDecimal().divide(second.getDecimal()));
    }

    @ConstantFunction(name = "int_divide", argTypes = {TINYINT, TINYINT}, returnType = TINYINT)
    public static ConstantOperator intDivideTinyInt(ConstantOperator first, ConstantOperator second) {
        if (second.getTinyInt() == 0) {
            return handleDivisionByZero(IntegerType.TINYINT);
        }
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() / second.getTinyInt()));
    }

    @ConstantFunction(name = "int_divide", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT)
    public static ConstantOperator intDivideSmallInt(ConstantOperator first, ConstantOperator second) {
        if (second.getSmallint() == 0) {
            return handleDivisionByZero(IntegerType.SMALLINT);
        }
        return ConstantOperator.createSmallInt((short) (first.getSmallint() / second.getSmallint()));
    }

    @ConstantFunction(name = "int_divide", argTypes = {INT, INT}, returnType = INT)
    public static ConstantOperator intDivideInt(ConstantOperator first, ConstantOperator second) {
        if (second.getInt() == 0) {
            return handleDivisionByZero(IntegerType.INT);
        }
        return ConstantOperator.createInt(first.getInt() / second.getInt());
    }

    @ConstantFunction(name = "int_divide", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator intDivideBigint(ConstantOperator first, ConstantOperator second) {
        if (second.getBigint() == 0) {
            return handleDivisionByZero(IntegerType.BIGINT);
        }
        return ConstantOperator.createBigint(first.getBigint() / second.getBigint());
    }

    @ConstantFunction(name = "int_divide", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT)
    public static ConstantOperator intDivideLargeInt(ConstantOperator first, ConstantOperator second) {
        if (second.getLargeInt().equals(BigInteger.ZERO)) {
            return handleDivisionByZero(IntegerType.LARGEINT);
        }
        return ConstantOperator.createLargeInt(first.getLargeInt().divide(second.getLargeInt()));
    }

    @ConstantFunction(name = "mod", argTypes = {TINYINT, TINYINT}, returnType = TINYINT)
    public static ConstantOperator modTinyInt(ConstantOperator first, ConstantOperator second) {
        if (second.getTinyInt() == 0) {
            return handleDivisionByZero(IntegerType.TINYINT);
        }
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() % second.getTinyInt()));
    }

    @ConstantFunction(name = "mod", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT)
    public static ConstantOperator modSMALLINT(ConstantOperator first, ConstantOperator second) {
        if (second.getSmallint() == 0) {
            return handleDivisionByZero(IntegerType.SMALLINT);
        }
        return ConstantOperator.createSmallInt((short) (first.getSmallint() % second.getSmallint()));
    }

    @ConstantFunction(name = "mod", argTypes = {INT, INT}, returnType = INT)
    public static ConstantOperator modInt(ConstantOperator first, ConstantOperator second) {
        if (second.getInt() == 0) {
            return handleDivisionByZero(IntegerType.INT);
        }
        return ConstantOperator.createInt(first.getInt() % second.getInt());
    }

    @ConstantFunction(name = "mod", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator modBigInt(ConstantOperator first, ConstantOperator second) {
        if (second.getBigint() == 0) {
            return handleDivisionByZero(IntegerType.BIGINT);
        }
        return ConstantOperator.createBigint(first.getBigint() % second.getBigint());
    }

    @ConstantFunction(name = "mod", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT)
    public static ConstantOperator modLargeInt(ConstantOperator first, ConstantOperator second) {
        if (second.getLargeInt().equals(BigInteger.ZERO)) {
            return handleDivisionByZero(IntegerType.LARGEINT);
        }
        return ConstantOperator.createLargeInt(first.getLargeInt().remainder(second.getLargeInt()));
    }

    @ConstantFunction(name = "mod", argTypes = {DOUBLE, DOUBLE}, returnType = DOUBLE)
    public static ConstantOperator modDouble(ConstantOperator first, ConstantOperator second) {
        if (second.getDouble() == 0.0) {
            return handleDivisionByZero(FloatType.DOUBLE);
        }
        return ConstantOperator.createDouble(first.getDouble() % second.getDouble());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "mod", argTypes = {DECIMALV2, DECIMALV2}, returnType = DECIMALV2),
            @ConstantFunction(name = "mod", argTypes = {DECIMAL32, DECIMAL32}, returnType = DECIMAL32),
            @ConstantFunction(name = "mod", argTypes = {DECIMAL64, DECIMAL64}, returnType = DECIMAL64),
            @ConstantFunction(name = "mod", argTypes = {DECIMAL128, DECIMAL128}, returnType = DECIMAL128),
            @ConstantFunction(name = "mod", argTypes = {DECIMAL256, DECIMAL256}, returnType = DECIMAL256)
    })
    public static ConstantOperator modDecimal(ConstantOperator first, ConstantOperator second) {
        if (BigDecimal.ZERO.compareTo(second.getDecimal()) == 0) {
            return handleDivisionByZero(first.getType());
        }

        return createDecimalConstant(first.getDecimal().remainder(second.getDecimal()));
    }

    /**
     * Bitwise operation function
     */
    @ConstantFunction(name = "bitand", argTypes = {TINYINT, TINYINT}, returnType = TINYINT)
    public static ConstantOperator bitandTinyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() & second.getTinyInt()));
    }

    @ConstantFunction(name = "bitand", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT)
    public static ConstantOperator bitandSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) (first.getSmallint() & second.getSmallint()));
    }

    @ConstantFunction(name = "bitand", argTypes = {INT, INT}, returnType = INT)
    public static ConstantOperator bitandInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(first.getInt() & second.getInt());
    }

    @ConstantFunction(name = "bitand", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator bitandBigint(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(first.getBigint() & second.getBigint());
    }

    @ConstantFunction(name = "bitand", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT)
    public static ConstantOperator bitandLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().and(second.getLargeInt()));
    }

    @ConstantFunction(name = "bitor", argTypes = {TINYINT, TINYINT}, returnType = TINYINT)
    public static ConstantOperator bitorTinyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() | second.getTinyInt()));
    }

    @ConstantFunction(name = "bitor", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT)
    public static ConstantOperator bitorSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) (first.getSmallint() | second.getSmallint()));
    }

    @ConstantFunction(name = "bitor", argTypes = {INT, INT}, returnType = INT)
    public static ConstantOperator bitorInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(first.getInt() | second.getInt());
    }

    @ConstantFunction(name = "bitor", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator bitorBigint(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(first.getBigint() | second.getBigint());
    }

    @ConstantFunction(name = "bitor", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT)
    public static ConstantOperator bitorLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().or(second.getLargeInt()));
    }

    @ConstantFunction(name = "bitxor", argTypes = {TINYINT, TINYINT}, returnType = TINYINT)
    public static ConstantOperator bitxorTinyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() ^ second.getTinyInt()));
    }

    @ConstantFunction(name = "bitxor", argTypes = {SMALLINT, SMALLINT}, returnType = SMALLINT)
    public static ConstantOperator bitxorSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) (first.getSmallint() ^ second.getSmallint()));
    }

    @ConstantFunction(name = "bitxor", argTypes = {INT, INT}, returnType = INT)
    public static ConstantOperator bitxorInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(first.getInt() ^ second.getInt());
    }

    @ConstantFunction(name = "bitxor", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator bitxorBigint(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(first.getBigint() ^ second.getBigint());
    }

    @ConstantFunction(name = "bitxor", argTypes = {LARGEINT, LARGEINT}, returnType = LARGEINT)
    public static ConstantOperator bitxorLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().xor(second.getLargeInt()));
    }

    @ConstantFunction(name = "bitShiftLeft", argTypes = {TINYINT, BIGINT}, returnType = TINYINT)
    public static ConstantOperator bitShiftLeftTinyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() << second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftLeft", argTypes = {SMALLINT, BIGINT}, returnType = SMALLINT)
    public static ConstantOperator bitShiftLeftSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) (first.getSmallint() << second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftLeft", argTypes = {INT, BIGINT}, returnType = INT)
    public static ConstantOperator bitShiftLeftInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(first.getInt() << second.getBigint());
    }

    @ConstantFunction(name = "bitShiftLeft", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator bitShiftLeftBigint(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(first.getBigint() << second.getBigint());
    }

    @ConstantFunction(name = "bitShiftLeft", argTypes = {LARGEINT, BIGINT}, returnType = LARGEINT)
    public static ConstantOperator bitShiftLeftLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().shiftLeft((int) second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftRight", argTypes = {TINYINT, BIGINT}, returnType = TINYINT)
    public static ConstantOperator bitShiftRightTinyInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createTinyInt((byte) (first.getTinyInt() >> second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftRight", argTypes = {SMALLINT, BIGINT}, returnType = SMALLINT)
    public static ConstantOperator bitShiftRightSmallInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createSmallInt((short) (first.getSmallint() >> second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftRight", argTypes = {INT, BIGINT}, returnType = INT)
    public static ConstantOperator bitShiftRightInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(first.getInt() >> second.getBigint());
    }

    @ConstantFunction(name = "bitShiftRight", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator bitShiftRightBigint(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(first.getBigint() >> second.getBigint());
    }

    @ConstantFunction(name = "bitShiftRight", argTypes = {LARGEINT, BIGINT}, returnType = LARGEINT)
    public static ConstantOperator bitShiftRightLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(first.getLargeInt().shiftRight((int) second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftRightLogical", argTypes = {TINYINT, BIGINT}, returnType = TINYINT)
    public static ConstantOperator bitShiftRightLogicalTinyInt(ConstantOperator first, ConstantOperator second) {
        byte b = first.getTinyInt();
        int i = b >= 0 ? b : (((int) b) + 256);
        return ConstantOperator.createTinyInt((byte) (i >>> second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftRightLogical", argTypes = {SMALLINT, BIGINT}, returnType = SMALLINT)
    public static ConstantOperator bitShiftRightLogicalSmallInt(ConstantOperator first, ConstantOperator second) {
        short s = first.getSmallint();
        int i = s >= 0 ? s : (((int) s) + 65536);
        return ConstantOperator.createSmallInt((short) (i >>> second.getBigint()));
    }

    @ConstantFunction(name = "bitShiftRightLogical", argTypes = {INT, BIGINT}, returnType = INT)
    public static ConstantOperator bitShiftRightLogicalInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createInt(first.getInt() >>> second.getBigint());
    }

    @ConstantFunction(name = "bitShiftRightLogical", argTypes = {BIGINT, BIGINT}, returnType = BIGINT)
    public static ConstantOperator bitShiftRightLogicalBigint(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createBigint(first.getBigint() >>> second.getBigint());
    }

    @ConstantFunction(name = "bitShiftRightLogical", argTypes = {LARGEINT, BIGINT}, returnType = LARGEINT)
    public static ConstantOperator bitShiftRightLogicalLargeInt(ConstantOperator first, ConstantOperator second) {
        return ConstantOperator.createLargeInt(
                bitShiftRightLogicalForInt128(first.getLargeInt(), (int) second.getBigint()));
    }

    @ConstantFunction(name = "concat", argTypes = {VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator concat(ConstantOperator... values) {
        Preconditions.checkArgument(values.length > 0);
        final StringBuilder resultBuilder = new StringBuilder();
        for (ConstantOperator value : values) {
            resultBuilder.append(value.getVarchar());
        }
        return ConstantOperator.createVarchar(resultBuilder.toString());
    }

    @ConstantFunction(name = "concat_ws", argTypes = {VARCHAR, VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator concat_ws(ConstantOperator split, ConstantOperator... values) {
        Preconditions.checkArgument(values.length > 0);
        if (split.isNull()) {
            return ConstantOperator.createNull(VarcharType.VARCHAR);
        }
        String separator = split.getVarchar();
        return ConstantOperator.createVarchar(
                Arrays.stream(values)
                        .filter(v -> !v.isNull())
                        .map(ConstantOperator::getVarchar)
                        .collect(Collectors.joining(separator))
        );
    }

    @ConstantFunction(name = "version", argTypes = {}, returnType = VARCHAR)
    public static ConstantOperator version() {
        return ConstantOperator.createVarchar(Config.mysql_server_version);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "substring", argTypes = {VARCHAR, INT}, returnType = VARCHAR),
            @ConstantFunction(name = "substring", argTypes = {VARCHAR, INT, INT}, returnType = VARCHAR),
            @ConstantFunction(name = "substr", argTypes = {VARCHAR, INT}, returnType = VARCHAR),
            @ConstantFunction(name = "substr", argTypes = {VARCHAR, INT, INT}, returnType = VARCHAR)
    })
    public static ConstantOperator substring(ConstantOperator value, ConstantOperator... index) {
        Preconditions.checkArgument(index.length == 1 || index.length == 2);

        String string = value.getVarchar();
        /// If index out of bounds, the substring method will throw exception, we need avoid it,
        /// otherwise, the Constant Evaluation will fail.
        /// Besides, the implementation of `substring` function in starrocks includes beginIndex and length,
        /// and the index is start from 1 and can negative, so we need carefully handle it.
        /// Positions and lengths count characters (code points), as in the BE, not UTF-16 code units.
        int length = string.codePointCount(0, string.length());
        int beginIndex = index[0].getInt() >= 0 ? index[0].getInt() - 1 : length + index[0].getInt();
        int endIndex = (index.length == 2) ? (int) Math.min((long) beginIndex + index[1].getInt(), length) : length;

        if (beginIndex < 0 || beginIndex > endIndex) {
            return ConstantOperator.createVarchar("");
        }
        int begin = string.offsetByCodePoints(0, beginIndex);
        return ConstantOperator.createVarchar(
                string.substring(begin, string.offsetByCodePoints(begin, endIndex - beginIndex)));
    }

    @ConstantFunction(name = "lower", argTypes = {VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator lower(ConstantOperator str) {
        return ConstantOperator.createVarchar(StringUtils.lowerCase(str.getVarchar()));
    }

    @ConstantFunction(name = "upper", argTypes = {VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator upper(ConstantOperator str) {
        return ConstantOperator.createVarchar(StringUtils.upperCase(str.getVarchar()));
    }

    @ConstantFunction(name = "replace", argTypes = {VARCHAR, VARCHAR, VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator replace(ConstantOperator value, ConstantOperator target,
                                           ConstantOperator replacement) {
        return ConstantOperator.createVarchar(
                StringUtils.replace(value.getVarchar(), target.getVarchar(), replacement.getVarchar()));
    }

    @ConstantFunction(name = "regexp_replace", argTypes = {VARCHAR, VARCHAR, VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator regexpReplace(ConstantOperator value, ConstantOperator pattern,
                                                 ConstantOperator replacement) {
        String patternText = pattern.getVarchar();
        if (patternText.isEmpty()) {
            throw new IllegalArgumentException("empty regex falls back to BE");
        }

        final Pattern compiled;
        try {
            compiled = Pattern.compile(patternText, Pattern.DOTALL);
        } catch (PatternSyntaxException e) {
            throw new IllegalArgumentException("invalid regex falls back to BE", e);
        }

        boolean globalMode = !patternText.startsWith("^") && !patternText.endsWith("$");
        String replaced = regexpReplaceWithBERewrite(value.getVarchar(), compiled, replacement.getVarchar(), globalMode);
        return ConstantOperator.createVarchar(replaced);
    }

    private static String regexpReplaceWithBERewrite(String input, Pattern pattern, String rewrite, boolean globalMode) {
        Matcher matcher = pattern.matcher(input);
        if (!matcher.find()) {
            return input;
        }

        StringBuilder result = new StringBuilder(input.length());
        int lastEnd = 0;
        do {
            int start = matcher.start();
            int end = matcher.end();
            if (start == end) {
                if (globalMode && start == input.length()) {
                    break;
                }
                throw new IllegalArgumentException("zero-length regex match falls back to BE");
            }
            result.append(input, lastEnd, start);
            appendBEStyleRegexRewrite(result, rewrite, matcher);
            lastEnd = end;
            if (!globalMode) {
                break;
            }
        } while (matcher.find());

        result.append(input, lastEnd, input.length());
        return result.toString();
    }

    private static void appendBEStyleRegexRewrite(StringBuilder out, String rewrite, Matcher matcher) {
        for (int i = 0; i < rewrite.length(); i++) {
            char ch = rewrite.charAt(i);
            if (ch != '\\') {
                out.append(ch);
                continue;
            }

            if (i + 1 >= rewrite.length()) {
                throw new IllegalArgumentException("dangling replacement escape falls back to BE");
            }

            char next = rewrite.charAt(++i);
            if (next == '\\') {
                out.append('\\');
                continue;
            }

            if (next >= '0' && next <= '9') {
                int group = next - '0';
                if (group > matcher.groupCount()) {
                    throw new IllegalArgumentException("replacement group falls back to BE");
                }
                String groupValue = matcher.group(group);
                if (groupValue != null) {
                    out.append(groupValue);
                }
                continue;
            }

            throw new IllegalArgumentException("unsupported replacement escape falls back to BE");
        }
    }

    private static ConstantOperator createDecimalConstant(BigDecimal result) {
        Type type;
        if (!Config.enable_decimal_v3) {
            type = DecimalType.DECIMALV2;
        } else {
            int precision = DecimalLiteral.getRealPrecision(result);
            int scale = DecimalLiteral.getRealScale(result);
            type = TypeFactory.createDecimalV3NarrowestType(precision, scale);
        }

        return ConstantOperator.createDecimal(result, type);
    }

    private static BigInteger bitShiftRightLogicalForInt128(BigInteger l, int shiftBy) {
        if (shiftBy <= 0) {
            return l.shiftRight(shiftBy);
        }
        if (shiftBy >= CONSTANT_128) {
            shiftBy = shiftBy & 127;
        }
        if (l.signum() >= 0) {
            return l.shiftRight(shiftBy);
        }
        BigInteger opened = l.subtract(INT_128_OPENER);
        return opened.shiftRight(shiftBy).and(INT_128_MASK1_ARR1[shiftBy]);
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "coalesce", argTypes = {BOOLEAN}, returnType = BOOLEAN),
            @ConstantFunction(name = "coalesce", argTypes = {TINYINT}, returnType = TINYINT),
            @ConstantFunction(name = "coalesce", argTypes = {SMALLINT}, returnType = SMALLINT),
            @ConstantFunction(name = "coalesce", argTypes = {INT}, returnType = INT),
            @ConstantFunction(name = "coalesce", argTypes = {BIGINT}, returnType = BIGINT),
            @ConstantFunction(name = "coalesce", argTypes = {LARGEINT}, returnType = LARGEINT),
            @ConstantFunction(name = "coalesce", argTypes = {FLOAT}, returnType = FLOAT),
            @ConstantFunction(name = "coalesce", argTypes = {DOUBLE}, returnType = DOUBLE),
            @ConstantFunction(name = "coalesce", argTypes = {DATETIME}, returnType = DATETIME),
            @ConstantFunction(name = "coalesce", argTypes = {DATE}, returnType = DATE),
            @ConstantFunction(name = "coalesce", argTypes = {DECIMALV2}, returnType = DECIMALV2),
            @ConstantFunction(name = "coalesce", argTypes = {DECIMAL32}, returnType = DECIMAL32),
            @ConstantFunction(name = "coalesce", argTypes = {DECIMAL64}, returnType = DECIMAL64),
            @ConstantFunction(name = "coalesce", argTypes = {DECIMAL128}, returnType = DECIMAL128),
            @ConstantFunction(name = "coalesce", argTypes = {VARCHAR}, returnType = VARCHAR),
            @ConstantFunction(name = "coalesce", argTypes = {BITMAP}, returnType = BITMAP),
            @ConstantFunction(name = "coalesce", argTypes = {PERCENTILE}, returnType = PERCENTILE),
            @ConstantFunction(name = "coalesce", argTypes = {HLL}, returnType = HLL),
            @ConstantFunction(name = "coalesce", argTypes = {TIME}, returnType = TIME),
            @ConstantFunction(name = "coalesce", argTypes = {JSON}, returnType = JSON)
    })
    public static ConstantOperator coalesce(ConstantOperator... values) {
        Preconditions.checkArgument(values.length > 0);
        for (ConstantOperator value : values) {
            if (!value.isNull()) {
                return value;
            }
        }
        return values[values.length - 1];
    }

    @ConstantFunction(name = "url_extract_parameter", argTypes = {VARCHAR, VARCHAR}, returnType = VARCHAR)
    public static ConstantOperator urlExtractParameter(ConstantOperator url, ConstantOperator parameter) {
        List<NameValuePair> parametersAndValues = null;
        try {
            parametersAndValues = URLEncodedUtils.parse(new URI(url.getVarchar()), Charset.forName("UTF-8"));
            String parameterName = parameter.getVarchar();
            for (NameValuePair nv : parametersAndValues) {
                if (nv.getName().equals(parameterName)) {
                    return ConstantOperator.createVarchar(nv.getValue());
                }
            }
        } catch (URISyntaxException e) {
            return ConstantOperator.createNull(VarcharType.VARCHAR);
        }
        return ConstantOperator.createNull(VarcharType.VARCHAR);
    }

    @ConstantFunction(name = "is_role_in_session", argTypes = {VARCHAR}, returnType = BOOLEAN)
    public static ConstantOperator isRoleInSession(ConstantOperator role) {
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        Set<String> roleNames = new HashSet<>();
        ConnectContext connectContext = ConnectContext.get();

        for (Long roleId : connectContext.getCurrentRoleIds()) {
            manager.getRecursiveRole(roleNames, roleId);
        }

        return ConstantOperator.createBoolean(roleNames.contains(role.getVarchar()));
    }

    @ConstantFunction(name = "typeof_internal", returnType = VARCHAR, argTypes = {VARCHAR})
    public static ConstantOperator typeofInternal(ConstantOperator value) {
        return ConstantOperator.createVarchar(value.getVarchar());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "hour", argTypes = {DATETIME}, returnType = TINYINT),
            @ConstantFunction(name = "hour", argTypes = {DATE}, returnType = TINYINT)
    })
    public static ConstantOperator hour(ConstantOperator value) {
        return ConstantOperator.createTinyInt((byte) value.getDatetime().getHour());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "minute", argTypes = {DATETIME}, returnType = TINYINT),
            @ConstantFunction(name = "minute", argTypes = {DATE}, returnType = TINYINT)
    })
    public static ConstantOperator minute(ConstantOperator value) {
        return ConstantOperator.createTinyInt((byte) value.getDatetime().getMinute());
    }

    @ConstantFunction.List(list = {
            @ConstantFunction(name = "second", argTypes = {DATETIME}, returnType = TINYINT),
            @ConstantFunction(name = "second", argTypes = {DATE}, returnType = TINYINT)
    })
    public static ConstantOperator second(ConstantOperator value) {
        return ConstantOperator.createTinyInt((byte) value.getDatetime().getSecond());
    }
}
