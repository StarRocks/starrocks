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

package com.starrocks.common.util;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSerializer;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.sql.analyzer.SemanticException;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.WeekFields;

public class DateUtils {
    // These are marked as deprecated because they don't support year 0000 parsing
    @Deprecated
    public static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    @Deprecated
    public static final DateTimeFormatter DATEKEY_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd");
    @Deprecated
    public static final DateTimeFormatter DATE_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    @Deprecated
    public static final DateTimeFormatter MINUTE_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMddHHmm");
    @Deprecated
    public static final DateTimeFormatter HOUR_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMddHH");
    @Deprecated
    public static final DateTimeFormatter YEAR_FORMATTER = DateTimeFormatter.ofPattern("yyyy");
    @Deprecated
    public static final DateTimeFormatter QUARTER_FORMATTER = DateTimeFormatter.ofPattern("yyyy'Q'q");
    @Deprecated
    public static final DateTimeFormatter MONTH_FORMATTER = DateTimeFormatter.ofPattern("yyyyMM");

    public static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");

    public static final DateTimeFormatter DATE_FORMATTER_UNIX = unixDatetimeFormatter("%Y-%m-%d");
    public static final DateTimeFormatter DATEKEY_FORMATTER_UNIX = unixDatetimeFormatter("%Y%m%d");
    public static final DateTimeFormatter DATE_TIME_FORMATTER_UNIX = unixDatetimeFormatter("%Y-%m-%d %H:%i:%s");
    public static final DateTimeFormatter DATE_TIME_MS_FORMATTER_UNIX = unixDatetimeFormatter("%Y-%m-%d %H:%i:%s.%f");
    public static final DateTimeFormatter SECOND_FORMATTER_UNIX = unixDatetimeFormatter("%Y%m%d%H%i%s");
    public static final DateTimeFormatter MINUTE_FORMATTER_UNIX = unixDatetimeFormatter("%Y%m%d%H%i");
    public static final DateTimeFormatter DATE_TIME_S_FORMATTER_UNIX = unixDatetimeFormatter("%Y%m%d%H%i%s");
    public static final DateTimeFormatter HOUR_FORMATTER_UNIX = unixDatetimeFormatter("%Y%m%d%H");
    public static final DateTimeFormatter YEAR_FORMATTER_UNIX = unixDatetimeFormatter("%Y");
    public static final DateTimeFormatter MONTH_FORMATTER_UNIX = unixDatetimeFormatter("%Y%m");

    private static final JsonSerializer<LocalDateTime> LOCAL_DATETIME_PRINTER =
            (dateTime, type, cx) -> new JsonPrimitive(dateTime.format(DATE_TIME_FORMATTER_UNIX));

    public static final Gson GSON_PRINTER = new GsonBuilder()
            .addSerializationExclusionStrategy(new GsonUtils.HiddenAnnotationExclusionStrategy())
            .addDeserializationExclusionStrategy(new GsonUtils.HiddenAnnotationExclusionStrategy())
            .enableComplexMapKeySerialization()
            .disableHtmlEscaping()
            .registerTypeAdapter(LocalDateTime.class, LOCAL_DATETIME_PRINTER)
            .create();
    /*
     * Dates containing two-digit year values are ambiguous because the century is unknown.
     * MySQL interprets two-digit year values using these rules:
     * Year values in the range 70-99 are converted to 1970-1999.
     * Year values in the range 00-69 are converted to 2000-2069.
     * */
    private static final DateTimeFormatter STRICT_DATE_FORMATTER =
            unixDatetimeStrictFormatter("%Y-%m-%e", false);
    private static final DateTimeFormatter STRICT_DATE_FORMATTER_TWO_DIGIT =
            unixDatetimeStrictFormatter("%y-%m-%e", false);
    private static final DateTimeFormatter STRICT_DATE_NO_SPLIT_FORMATTER =
            unixDatetimeStrictFormatter("%Y%m%e", true);

    // isTwoDigit, withMs, withSplitT, withSec -> formatter
    private static final DateTimeFormatter[][][][] DATETIME_FORMATTERS = new DateTimeFormatter[2][2][2][2];

    static {
        // isTwoDigit, withMs, withSplitT, withSec -> formatter
        DATETIME_FORMATTERS[0][0][0][0] = unixDatetimeStrictFormatter("%Y-%m-%e %H:%i", false);
        DATETIME_FORMATTERS[0][0][0][1] = unixDatetimeStrictFormatter("%Y-%m-%e %H:%i:%s", false);
        DATETIME_FORMATTERS[0][0][1][0] = unixDatetimeStrictFormatter("%Y-%m-%eT%H:%i", false);
        DATETIME_FORMATTERS[0][0][1][1] = unixDatetimeStrictFormatter("%Y-%m-%eT%H:%i:%s", false);
        DATETIME_FORMATTERS[0][1][0][1] = unixDatetimeStrictFormatter("%Y-%m-%e %H:%i:%s.%f", false);
        DATETIME_FORMATTERS[0][1][1][1] = unixDatetimeStrictFormatter("%Y-%m-%eT%H:%i:%s.%f", false);
        DATETIME_FORMATTERS[1][0][0][0] = unixDatetimeStrictFormatter("%y-%m-%e %H:%i", false);
        DATETIME_FORMATTERS[1][0][0][1] = unixDatetimeStrictFormatter("%y-%m-%e %H:%i:%s", false);
        DATETIME_FORMATTERS[1][0][1][0] = unixDatetimeStrictFormatter("%y-%m-%eT%H:%i", false);
        DATETIME_FORMATTERS[1][0][1][1] = unixDatetimeStrictFormatter("%y-%m-%eT%H:%i:%s", false);
        DATETIME_FORMATTERS[1][1][0][1] = unixDatetimeStrictFormatter("%y-%m-%e %H:%i:%s.%f", false);
        DATETIME_FORMATTERS[1][1][1][1] = unixDatetimeStrictFormatter("%y-%m-%eT%H:%i:%s.%f", false);
    }

    public static String formatDateTimeUnix(LocalDateTime dateTime) {
        if (dateTime == null) {
            return null;
        }
        return dateTime.format(DATE_TIME_FORMATTER_UNIX);
    }

    public static LocalDateTime fromEpochMillis(long epochMilli, ZoneId zoneId) {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMilli), zoneId);
    }

    public static LocalDateTime parseUnixDateTime(String str) {
        return LocalDateTime.parse(str, DATE_TIME_FORMATTER_UNIX);
    }

    public static LocalDateTime parseStrictDateTime(String str) {
        if (str == null || str.length() < 5) {
            throw new IllegalArgumentException("Invalid datetime string: " + str);
        }
        if (str.endsWith("Z") || str.endsWith("]")) {
            return parseIsoZonedDateTimeString(str);
        } else if (str.contains("+")) {
            return parseOffsetDateTimeString(str);
        } else if (str.contains(":")) {
            // datetime
            int isTwoDigit = str.split("-")[0].length() == 2 ? 1 : 0;
            int withSec = str.split(":").length > 2 ? 1 : 0;
            int withMs = str.contains(".") ? 1 : 0;
            int withSplitT = str.contains("T") ? 1 : 0;
            DateTimeFormatter formatter = DATETIME_FORMATTERS[isTwoDigit][withMs][withSplitT][withSec];
            return parseStringWithDefaultHSM(str, formatter);
        } else {
            // date
            DateTimeFormatter formatter;
            if (str.split("-")[0].length() == 2) {
                formatter = STRICT_DATE_FORMATTER_TWO_DIGIT;
            } else if (str.split("-").length == 3) {
                formatter = STRICT_DATE_FORMATTER;
            } else if (str.length() == 8) {
                // 20200202
                formatter = STRICT_DATE_NO_SPLIT_FORMATTER;
            } else if (str.length() == 14) {
                formatter = DATE_TIME_S_FORMATTER_UNIX;
            } else {
                formatter = STRICT_DATE_FORMATTER;
            }
            return parseStringWithDefaultHSM(str, formatter);
        }
    }

    private static LocalDateTime parseIsoZonedDateTimeString(String datetime) {
        ZonedDateTime zonedDateTime = ZonedDateTime.parse(datetime, DateTimeFormatter.ISO_ZONED_DATE_TIME);
        ZonedDateTime localDateTimeWithZone = zonedDateTime.withZoneSameInstant(ZoneId.systemDefault());
        return localDateTimeWithZone.toLocalDateTime();
    }

    private static LocalDateTime parseOffsetDateTimeString(String datetime) {
        OffsetDateTime offsetDateTime = OffsetDateTime.parse(datetime, DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        ZonedDateTime localDateTimeWithZone = offsetDateTime.atZoneSameInstant(ZoneId.systemDefault());
        return localDateTimeWithZone.toLocalDateTime();
    }

<<<<<<< HEAD
=======
    // Mirrors BE DAYS_IN_MONTH, indexed by [leap][month].
    private static final int[][] DAYS_IN_MONTH = {
            {0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31},
            {0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}};
    private static final int[] POW10 = {1, 10, 100, 1000, 10000, 100000, 1000000};

    /**
     * Parses a datetime string without a zone the way the BE casts VARCHAR to DATETIME
     * ({@code date::from_string_to_datetime} in be/src/types/time_types.cpp): an ISO fast path,
     * then the generic MySQL-compatible parser. Constant folding must accept every string the BE
     * accepts, otherwise the cast stays in the plan and partition pruning is lost.
     * <p>
     * One deliberate difference: the BE silently ignores some characters it cannot parse
     * (e.g. {@code '2026-11-18 12:00:00abc'}). This method rejects them, so such a cast is left to the BE
     * instead of being folded. Strings the BE casts to NULL (see {@link #isDateWithBadTimeSeparatorLikeBE})
     * are rejected too. Fraction digits beyond the sixth are truncated like the BE does.
     */
    public static LocalDateTime parseDateTimeLikeBE(String str) {
        int begin = 0;
        int end = str.length();
        for (int i = 0; i < end; i++) {
            // The BE parses UTF-8 bytes: a non-ASCII character is several bytes, never a digit, separator or
            // space, so the BE never reads such a string fully (e.g. it returns NULL for '2026年11月18').
            if (str.charAt(i) >= 128) {
                throw parseError(str, i);
            }
        }
        while (begin < end && isSpaceLikeBE(str.charAt(begin))) {
            begin++;
        }
        while (begin < end && isSpaceLikeBE(str.charAt(end - 1))) {
            end--;
        }
        if (end - begin < 10 || !isDateFastPath(str, begin)) {
            return parseDateTimeGeneric(str, begin, end);
        }
        int year = digitsValue(str, begin, 4);
        int month = digitsValue(str, begin + 5, 2);
        int day = digitsValue(str, begin + 8, 2);
        if (!isValidDate(year, month, day)) {
            return parseDateTimeGeneric(str, begin, end);
        }
        if (end - begin == 10) {
            return LocalDateTime.of(year, month, day, 0, 0);
        }

        int timePos;
        char sep = str.charAt(begin + 10);
        if (sep == 'T') {
            timePos = begin + 11;
        } else if (isSpaceLikeBE(sep)) {
            timePos = begin + 10;
            while (timePos < end && isSpaceLikeBE(str.charAt(timePos))) {
                timePos++;
            }
        } else {
            // The BE returns NULL here, see isDateWithBadTimeSeparatorLikeBE.
            throw parseError(str, begin + 10);
        }
        if (timePos == end) {
            return LocalDateTime.of(year, month, day, 0, 0);
        }
        if (end - timePos < 8 || !isTimeFastPath(str, timePos)) {
            return parseDateTimeGeneric(str, begin, end);
        }
        int hour = digitsValue(str, timePos, 2);
        int minute = digitsValue(str, timePos + 3, 2);
        int second = digitsValue(str, timePos + 6, 2);
        if (hour > 23 || minute > 59 || second > 59) {
            return parseDateTimeGeneric(str, begin, end);
        }

        int pos = timePos + 8;
        int micro = 0;
        if (pos < end && str.charAt(pos) == '.') {
            pos++;
            int digits = 0;
            while (pos < end && isDigit(str.charAt(pos)) && digits < 6) {
                micro = micro * 10 + (str.charAt(pos++) - '0');
                digits++;
            }
            micro *= POW10[6 - digits];
            if (pos < end && str.charAt(pos) != 'Z') {
                // More than six fraction digits or trailing text: the BE retries with the generic parser.
                return parseDateTimeGeneric(str, begin, end);
            }
        }
        // The BE ignores a 'Z' (and anything after it) here; only a trailing 'Z' is accepted.
        if (pos < end && !(str.charAt(pos) == 'Z' && pos + 1 == end)) {
            if (str.charAt(pos) == 'Z') {
                throw parseError(str, pos + 1);
            }
            return parseDateTimeGeneric(str, begin, end);
        }
        return LocalDateTime.of(year, month, day, hour, minute, second, micro * 1000);
    }

    /**
     * Whether the BE casts {@code str} to NULL because a valid {@code YYYY-MM-DD} prefix is followed by
     * something other than {@code 'T'} or spaces, e.g. {@code '2026-11-18X12:00:00'} or {@code '2026-11-18abc'}
     * ({@code date::from_string_to_datetime} in be/src/types/time_types.cpp).
     */
    public static boolean isDateWithBadTimeSeparatorLikeBE(String str) {
        int begin = 0;
        int end = str.length();
        while (begin < end && isSpaceLikeBE(str.charAt(begin))) {
            begin++;
        }
        while (begin < end && isSpaceLikeBE(str.charAt(end - 1))) {
            end--;
        }
        if (end - begin <= 10) {
            return false;
        }
        // The BE reads UTF-8 bytes: positions only match when the prefix up to the separator is ASCII.
        for (int i = begin; i <= begin + 10; i++) {
            if (str.charAt(i) >= 128) {
                return false;
            }
        }
        if (!isDateFastPath(str, begin)) {
            return false;
        }
        if (!isValidDate(digitsValue(str, begin, 4), digitsValue(str, begin + 5, 2), digitsValue(str, begin + 8, 2))) {
            return false;
        }
        char sep = str.charAt(begin + 10);
        return sep != 'T' && !isSpaceLikeBE(sep);
    }

    // Port of BE date::from_string. Fields: year, month, day, hour, minute, second, microsecond.
    private static LocalDateTime parseDateTimeGeneric(String str, int begin, int end) {
        final int maxDateParts = 8;
        // Only a date-time separator (after field 2) and the part after microseconds (field 6) may contain spaces.
        final int allowSpaceMask = 4 | 64;
        int[] dateVal = new int[maxDateParts];
        int[] dateLen = new int[maxDateParts];

        int ptr = begin;
        if (ptr == end || !isDigit(str.charAt(ptr))) {
            throw parseError(str, ptr);
        }
        int pos = ptr;
        while (pos < end && (isDigit(str.charAt(pos)) || str.charAt(pos) == 'T')) {
            pos++;
        }
        int yearLen = 4;
        int digits = pos - ptr;
        boolean isIntervalFormat = false;
        // MySQL compatible: YYYYMMDD / YYYYMMDDHHMMSS use four-digit years, other digit runs two-digit years.
        if (pos == end || str.charAt(pos) == '.') {
            yearLen = (digits == 4 || digits == 8 || digits >= 14) ? 4 : 2;
            isIntervalFormat = true;
        }

        int fieldIdx = 0;
        int fieldLen = yearLen;
        while (ptr < end && isDigit(str.charAt(ptr)) && fieldIdx < maxDateParts - 1) {
            int start = ptr;
            long value = 0;
            boolean scanToDelim = !isIntervalFormat && fieldIdx != 6;
            while (ptr < end && isDigit(str.charAt(ptr)) && (scanToDelim || fieldLen-- > 0)) {
                value = value * 10 + (str.charAt(ptr++) - '0');
                if (value > 999999L) {
                    throw parseError(str, start);
                }
            }
            dateVal[fieldIdx] = (int) value;
            dateLen[fieldIdx] = ptr - start;
            fieldLen = 2;
            if (fieldIdx == 6) {
                // Not in the BE, which stops at the sixth fraction digit and ignores the rest of the string:
                // consume (truncate) the extra fraction digits here so the trailing check below still applies.
                while (ptr < end && isDigit(str.charAt(ptr))) {
                    ptr++;
                }
            }

            if (ptr == end) {
                fieldIdx++;
                break;
            }
            if (fieldIdx == 2 && str.charAt(ptr) == 'T') {
                // YYYYMMDDTHHMMSS: skip 'T'.
                ptr++;
                fieldIdx++;
                continue;
            }
            if (fieldIdx == 5) {
                if (str.charAt(ptr) == '.') {
                    ptr++;
                    fieldLen = 6;
                } else if (isDigit(str.charAt(ptr))) {
                    fieldIdx++;
                    break;
                }
                fieldIdx++;
                continue;
            }
            while (ptr < end && (isPunctLikeBE(str.charAt(ptr)) || isSpaceLikeBE(str.charAt(ptr)))) {
                if (isSpaceLikeBE(str.charAt(ptr)) && ((1 << fieldIdx) & allowSpaceMask) == 0) {
                    throw parseError(str, ptr);
                }
                ptr++;
            }
            fieldIdx++;
        }
        if (fieldIdx < 3) {
            throw parseError(str, ptr);
        }
        if (ptr != end) {
            // The BE ignores the rest of the string here.
            throw parseError(str, ptr);
        }
        if (!isIntervalFormat) {
            yearLen = dateLen[0];
        }

        int year = dateVal[0];
        int micro = dateVal[6];
        if (micro != 0 && dateLen[6] < 6) {
            micro *= POW10[6 - dateLen[6]];
        }
        if (yearLen == 2) {
            year += year < 70 ? 2000 : 1900;
        }
        if (year > 9999 || !isValidDate(year, dateVal[1], dateVal[2])) {
            throw parseError(str, begin);
        }
        if (fieldIdx > 3 && (dateVal[3] > 23 || dateVal[4] > 59 || dateVal[5] > 59)) {
            throw parseError(str, begin);
        }
        return LocalDateTime.of(year, dateVal[1], dateVal[2], dateVal[3], dateVal[4], dateVal[5], micro * 1000);
    }

    // YYYY?MM?DD where '?' is any non-digit.
    private static boolean isDateFastPath(String str, int p) {
        for (int i = 0; i < 10; i++) {
            if (isDigit(str.charAt(p + i)) == (i == 4 || i == 7)) {
                return false;
            }
        }
        return true;
    }

    // HH:MM:SS
    private static boolean isTimeFastPath(String str, int p) {
        for (int i = 0; i < 8; i++) {
            char c = str.charAt(p + i);
            if ((i == 2 || i == 5) ? c != ':' : !isDigit(c)) {
                return false;
            }
        }
        return true;
    }

    private static int digitsValue(String str, int p, int n) {
        int v = 0;
        for (int i = 0; i < n; i++) {
            v = v * 10 + (str.charAt(p + i) - '0');
        }
        return v;
    }

    // Like BE date::is_leap: year 0 is not a leap year.
    private static boolean isValidDate(int year, int month, int day) {
        boolean leap = year % 4 == 0 && (year % 100 != 0 || (year % 400 == 0 && year != 0));
        return month >= 1 && month <= 12 && day >= 1 && day <= DAYS_IN_MONTH[leap ? 1 : 0][month];
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    // C isspace: ' ', \t, \n, \v, \f, \r.
    private static boolean isSpaceLikeBE(char c) {
        return c == ' ' || (c >= 9 && c <= 13);
    }

    // C ispunct in the "C" locale: printable ASCII that is neither alphanumeric nor space.
    private static boolean isPunctLikeBE(char c) {
        return c > ' ' && c < 127 && !Character.isLetterOrDigit(c);
    }

    private static DateTimeParseException parseError(String str, int index) {
        return new DateTimeParseException("Invalid datetime string: " + str, str, index);
    }

>>>>>>> e84a886 ([BugFix] Cast a date followed by a stray character to NULL instead of dropping the time (#85072))
    public static DateTimeFormatter probeFormat(String dateTimeStr) {
        if (dateTimeStr.length() == 8) {
            return DATEKEY_FORMATTER;
        } else if (dateTimeStr.length() == 10) {
            return DATE_FORMATTER_UNIX;
        } else if (dateTimeStr.length() == 19) {
            return DATE_TIME_FORMATTER_UNIX;
        } else if (dateTimeStr.length() == 26) {
            return DATE_TIME_MS_FORMATTER_UNIX;
        } else if (dateTimeStr.length() == 14) {
            return DATE_TIME_S_FORMATTER_UNIX;
        } else {
            throw new SemanticException("can not probe datetime format:" + dateTimeStr);
        }
    }

    public static String convertDateFormaterToDateKeyFormater(String datetime) {
        LocalDate date = LocalDate.parse(datetime, DATE_FORMATTER);
        String convertedDate = date.format(DATEKEY_FORMATTER_UNIX);
        return convertedDate;
    }

    public static String convertDateTimeFormaterToSecondFormater(String datetime) {
        LocalDateTime date = LocalDateTime.parse(datetime, DATE_TIME_FORMATTER);
        String convertedDatetime = date.format(SECOND_FORMATTER_UNIX);
        return convertedDatetime;
    }

    public static String formatTimestampInSeconds(long timestampInSeconds) {
        return formatTimestampInSeconds(timestampInSeconds, TimeUtils.getSystemTimeZone().toZoneId());
    }

    public static String formatTimestampInSeconds(long timestampInSeconds, ZoneId timeZoneId) {
        return formatTimeStampInMill(timestampInSeconds * 1000, timeZoneId);
    }

    public static String formatTimeStampInMill(long timestampInSeconds, ZoneId timeZoneId) {
        ZonedDateTime createTime = Instant.ofEpochMilli(timestampInSeconds).atZone(timeZoneId);
        return DATE_TIME_FORMATTER_UNIX.format(createTime);
    }

    /*
     * Parse datetime string use formatter, and if hour/minute/second is null will fill 00:00:00
     * */
    public static LocalDateTime parseStringWithDefaultHSM(String datetime, DateTimeFormatter formatter) {
        TemporalAccessor temporal = formatter.parse(datetime);
        if (temporal.isSupported(ChronoField.HOUR_OF_DAY) && temporal.isSupported(ChronoField.SECOND_OF_MINUTE) &&
                temporal.isSupported(ChronoField.MINUTE_OF_HOUR)) {
            return LocalDateTime.from(temporal);
        } else {
            return LocalDateTime.of(LocalDate.from(temporal), LocalTime.of(0, 0, 0));
        }
    }

    public static LocalDateTime parseDatTimeString(String datetime) {
        DateTimeFormatter dateTimeFormatter = probeFormat(datetime);
        return parseStringWithDefaultHSM(datetime, dateTimeFormatter);
    }

    public static DateTimeFormatter unixDatetimeFormatter(String pattern) {
        return unixDatetimeFormatBuilder(pattern, true).toFormatter();
    }

    public static DateTimeFormatter unixDatetimeFormatter(String pattern, boolean isOutputFormat) {
        return unixDatetimeFormatBuilder(pattern, isOutputFormat).toFormatter();
    }

    private static DateTimeFormatter unixDatetimeStrictFormatter(String pattern, boolean isOutputFormat) {
        // DATETIME literals can carry client nanoseconds; MICRO_OF_SECOND truncates them like the BE.
        return unixDatetimeFormatBuilder(pattern, isOutputFormat, 9).toFormatter().withResolverStyle(ResolverStyle.STRICT);
    }

    public static DateTimeFormatterBuilder unixDatetimeFormatBuilder(String pattern, boolean isOutputFormat) {
        // Keep custom formats at six digits so %f does not consume a following numeric field.
        return unixDatetimeFormatBuilder(pattern, isOutputFormat, 6);
    }

    private static DateTimeFormatterBuilder unixDatetimeFormatBuilder(String pattern, boolean isOutputFormat,
                                                                     int maxFractionDigits) {
        DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder();
        boolean escaped = false;
        for (int i = 0; i < pattern.length(); i++) {
            char character = pattern.charAt(i);
            if (escaped) {
                switch (character) {
                    case 'c': // %c Month, numeric (0..12)
                        builder.appendValue(ChronoField.MONTH_OF_YEAR, 1, 2, SignStyle.NORMAL);
                        break;
                    case 'm': // %m Month, numeric (00..12)
                        if (isOutputFormat) {
                            builder.appendValue(ChronoField.MONTH_OF_YEAR, 2);
                        } else {
                            builder.appendValue(ChronoField.MONTH_OF_YEAR, 1, 2, SignStyle.NORMAL);
                        }
                        break;
                    case 'd': // %d Day of the month, numeric (00..31)
                        if (isOutputFormat) {
                            builder.appendValue(ChronoField.DAY_OF_MONTH, 2);
                        } else {
                            builder.appendValue(ChronoField.DAY_OF_MONTH, 1, 2, SignStyle.NORMAL);
                        }
                        break;
                    case 'e': // %e Day of the month, numeric (0..31)
                        builder.appendValue(ChronoField.DAY_OF_MONTH, 1, 2, SignStyle.NORMAL);
                        break;
                    case 'H': // %H Hour (00..23). 
                        if (isOutputFormat) {
                            builder.appendValue(ChronoField.HOUR_OF_DAY, 2);
                        } else {
                            builder.appendValue(ChronoField.HOUR_OF_DAY, 1, 2, SignStyle.NORMAL);
                        }
                        break;
                    case 'k': // %k Hour (0..23)
                        builder.appendValue(ChronoField.HOUR_OF_DAY, 1, 2, SignStyle.NORMAL);
                        break;
                    case 'h': // %h Hour (01..12)
                    case 'I': // %I Hour (01..12)
                        builder.appendValue(ChronoField.CLOCK_HOUR_OF_AMPM, 2);
                        break;
                    case 'l': // %l Hour (1..12)
                        builder.appendValue(ChronoField.CLOCK_HOUR_OF_AMPM, 1, 2, SignStyle.NORMAL);
                        break;
                    case 'i': // %i Minutes, numeric (00..59)
                        if (isOutputFormat) {
                            builder.appendValue(ChronoField.MINUTE_OF_HOUR, 2);
                        } else {
                            builder.appendValue(ChronoField.MINUTE_OF_HOUR, 1, 2, SignStyle.NORMAL);
                        }
                        break;
                    case 'j': // %j Day of year (001..366)
                        builder.appendValue(ChronoField.DAY_OF_YEAR, 3);
                        break;
                    case 'S': // %S Seconds (00..59)
                    case 's': // %s Seconds (00..59)
                        if (isOutputFormat) {
                            builder.appendValue(ChronoField.SECOND_OF_MINUTE, 2);
                        } else {
                            builder.appendValue(ChronoField.SECOND_OF_MINUTE, 1, 2, SignStyle.NORMAL);
                        }
                        break;
                    case 'T': // %T Time, 24-hour (hh:mm:ss)
                        if (isOutputFormat) {
                            builder.appendValue(ChronoField.HOUR_OF_DAY, 2).appendLiteral(':')
                                    .appendValue(ChronoField.MINUTE_OF_HOUR, 2).appendLiteral(':')
                                    .appendValue(ChronoField.SECOND_OF_MINUTE, 2);
                        } else {
                            builder.appendValue(ChronoField.HOUR_OF_DAY, 1, 2, SignStyle.NORMAL).appendLiteral(':')
                                    .appendValue(ChronoField.MINUTE_OF_HOUR, 1, 2, SignStyle.NORMAL).appendLiteral(':')
                                    .appendValue(ChronoField.SECOND_OF_MINUTE, 1, 2, SignStyle.NORMAL);
                        }
                        break;
                    case 'v': // %v Week (01..53), where Monday is the first day of the week; used with %x
                        final WeekFields weekFields = WeekFields.of(DayOfWeek.MONDAY, 4);
                        builder.appendValue(weekFields.weekOfWeekBasedYear(), 2);
                        break;
                    case 'Y': // %Y Year, numeric, four digits
                        builder.appendValue(ChronoField.YEAR, 4);
                        break;
                    case 'y': // %y Year, numeric (two digits)
                        builder.appendValueReduced(ChronoField.YEAR_OF_ERA, 2, 2, 1970)
                                .parseDefaulting(ChronoField.ERA, 1);
                        break;
                    case 'f': // %f Microseconds (000000..999999)
                        if (isOutputFormat) {
                            builder.appendFraction(ChronoField.MICRO_OF_SECOND, 6, 6, false);
                        } else {
                            builder.appendFraction(ChronoField.MICRO_OF_SECOND, 1, maxFractionDigits, false);
                        }
                        break;
                    case 'u': // %u Week (00..53), where Monday is the first day of the week
                        builder.appendValueReduced(ChronoField.ALIGNED_WEEK_OF_YEAR, 2, 2, 0);
                        break;
                    case 'r': // %r Time, 12-hour (hh:mm:ss followed by AM or PM), Java can't convert language
                    case 'p': // %p AM or PM, Java can't convert language
                    case 'w': // %w Day of the week (0=Sunday..6=Saturday), Java only support 1~7
                    case 'U': // %U Week (00..53), where Sunday is the first day of the week
                    case 'W': // %W Weekday name (Sunday..Saturday)
                    case 'x': // %x Year for the week, where Monday is the first day of the week, numeric, four digits; used with %v
                    case 'M': // %M Month name (January..December)
                    case 'a': // %a Abbreviated weekday name (Sun..Sat)
                    case 'b': // %b Abbreviated month name (Jan..Dec)
                    case 'V': // %V Week (01..53), where Sunday is the first day of the week; used with %X
                    case 'X': // %X Year for the week where Sunday is the first day of the week, numeric, four digits; used with %V
                    case 'D': // %D Day of the month with English suffix (0th, 1st, 2nd, 3rd, ...)
                        throw new IllegalArgumentException(
                                String.format("%%%s not supported in date format string", character));
                    case '%': // %% A literal "%" character
                        builder.appendLiteral('%');
                        break;
                    default: // %<x> The literal character represented by <x>
                        builder.appendLiteral(character);
                        break;
                }
                escaped = false;
            } else if (character == '%') {
                escaped = true;
            } else {
                builder.appendLiteral(character);
            }
        }
        return builder;
    }
}
