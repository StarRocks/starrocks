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

package com.starrocks.sql.optimizer.operator.operator;

import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.DecimalType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

public class ConstantOperatorTest {
    @Test
    public void testCastToCharTruncatesToLength() {
        // POST-1335 / QuickSight: CAST(1775580223839 AS CHAR(10)) -> "1775580223" (first 10 chars).
        ConstantOperator bigint = ConstantOperator.createBigint(1775580223839L);
        ConstantOperator asChar10 = bigint.castToExplicitly(new CharType(10)).get();
        Assertions.assertEquals("1775580223", asChar10.getVarchar());
        Assertions.assertEquals(10, asChar10.getVarchar().length());

        // Chained: CAST(CAST(1775580223839 AS CHAR(10)) AS DECIMAL) -> 1775580223.
        ConstantOperator asDecimal = asChar10.castTo(DecimalType.DEFAULT_DECIMAL128).get();
        Assertions.assertEquals(1775580223L, asDecimal.getDecimal().longValue());

        // String source truncates too.
        Assertions.assertEquals("hello",
                ConstantOperator.createVarchar("hello world").castToExplicitly(new CharType(5)).get().getVarchar());
    }

    @Test
    public void testCastToVarcharAndWildcardCharDoNotTruncate() {
        ConstantOperator bigint = ConstantOperator.createBigint(1775580223839L);
        // VARCHAR(N) is not truncated.
        Assertions.assertEquals("1775580223839", bigint.castTo(new VarcharType(10)).get().getVarchar());
        // Wildcard CHAR (no length, len == -1) is not truncated.
        Assertions.assertEquals("1775580223839", bigint.castTo(CharType.CHAR).get().getVarchar());
    }

    @Test
    public void testGenericCharConversionPreservesOversizedValues() {
        Assertions.assertEquals("1775580223839",
                ConstantOperator.createBigint(1775580223839L).castTo(new CharType(10)).get().getVarchar());
        Assertions.assertEquals("hello world",
                ConstantOperator.createVarchar("hello world").castTo(new CharType(5)).get().getVarchar());
    }

    @Test
    public void testExplicitCharCastCountsCodePoints() {
        ConstantOperator value = ConstantOperator.createVarchar("中😀文abc");
        Assertions.assertEquals("中😀", value.castToExplicitly(new CharType(2)).get().getVarchar());
        Assertions.assertEquals("", value.castToExplicitly(new CharType(0)).get().getVarchar());
        Assertions.assertEquals("中😀文abc", value.castToExplicitly(new CharType(6)).get().getVarchar());
    }

    @Test
    public void testCastToDateValid() throws Exception {
        String[][] testCases = {
                // YYYY-MM-dd or yy-MM-dd
                {"1997-10-07", "1997-10-07T00:00", "1997-10-07T00:00"},
                {"0097-10-07", "0097-10-07T00:00", "0097-10-07T00:00"},
                {"2020-02-29", "2020-02-29T00:00", "2020-02-29T00:00"}, // Leap year.
                {"97-10-07", "1997-10-07T00:00", "1997-10-07T00:00"},
                {"99-10-07", "1999-10-07T00:00", "1999-10-07T00:00"},
                {"70-10-07", "1970-10-07T00:00", "1970-10-07T00:00"},
                {"69-10-07", "2069-10-07T00:00", "2069-10-07T00:00"},
                {"00-10-07", "2000-10-07T00:00", "2000-10-07T00:00"},
                {"1997-1-07", "1997-01-07T00:00", "1997-01-07T00:00"},
                {"1997-1-7", "1997-01-07T00:00", "1997-01-07T00:00"},
                {"19971117", "1997-11-17T00:00", "1997-11-17T00:00"},

                // YYYY-MM-dd HH:mm:ss or yy-MM-dd HH:mm:ss
                {"1997-10-07 10:11:12", "1997-10-07T00:00", "1997-10-07T10:11:12"},
                {"0097-10-07 10:11:12", "0097-10-07T00:00", "0097-10-07T10:11:12"},
                {"2020-02-29 10:11:12", "2020-02-29T00:00", "2020-02-29T10:11:12"}, // Leap year.
                {"97-10-07 10:11:12", "1997-10-07T00:00", "1997-10-07T10:11:12"},
                {"99-10-07 10:11:12", "1999-10-07T00:00", "1999-10-07T10:11:12"},
                {"70-10-07 10:11:12", "1970-10-07T00:00", "1970-10-07T10:11:12"},
                {"69-10-07 10:11:12", "2069-10-07T00:00", "2069-10-07T10:11:12"},
                {"00-10-07 10:11:12", "2000-10-07T00:00", "2000-10-07T10:11:12"},
                // YYYY-MM-dd HH:mm:ss.SSS
                {"1997-10-07 10:11:12.123", "1997-10-07T00:00", "1997-10-07T10:11:12.123"},
                {"0097-10-07 10:11:12.123", "0097-10-07T00:00", "0097-10-07T10:11:12.123"},
                {"2020-02-29 10:11:12.123", "2020-02-29T00:00", "2020-02-29T10:11:12.123"}, // Leap year.
                {"2019-05-31 10:11:12.1234567", "2019-05-31T00:00", "2019-05-31T10:11:12.123456"},
                {"2019-05-31 23:59:59.999999999", "2019-05-31T00:00", "2019-05-31T23:59:59.999999"},
                {"2019-05-31 10:11:12.1234567890", "2019-05-31T00:00", "2019-05-31T10:11:12.123456"},
                // Other year lengths and separators, as the BE casts them.
                {"1-05-31", "0001-05-31T00:00", "0001-05-31T00:00"},
                {"1-05-31 10:11:12.123", "0001-05-31T00:00", "0001-05-31T10:11:12.123"},
                {"1997/10/07 10:11:12", "1997-10-07T00:00", "1997-10-07T10:11:12"},
                {"19971007101112", "1997-10-07T00:00", "1997-10-07T10:11:12"},
        };

        for (String[] c : testCases) {
            ConstantOperator in = ConstantOperator.createVarchar(c[0]);
            Assertions.assertEquals(c[1], in.castTo(DateType.DATE).get().getDate().toString());
            Assertions.assertEquals(c[2], in.castTo(DateType.DATETIME).get().getDate().toString());
        }
    }

    @Test
    public void testCastToDateInvalid() {
        String[] testCases = {
                // Invalid year.
                "20190-05-31",
                "20190-05-31 10:11:12",
                "20190-05-31 10:11:12.123",
                // Invalid month.
                "2019-16-31",
                "2019-16-31 10:11:12",
                "2019-16-31 10:11:12.123",
                "1997117",
                "199711",
                // Invalid day.
                "2019-02-29",
                "2019-02-29 10:11:12",
                "2019-02-29 10:11:12.123",
                "2019-04-31",
                "2019-04-31 10:11:12",
                "2019-04-31 10:11:12.123",
                "2019-05-32",
                "2019-05-32 10:11:12",
                "2019-05-32 10:11:12.123",
                // Invalid hour, minute, or second.
                "2019-05-31 25:11:12",
                "2019-05-31 25:11:12.123",
                "2019-05-31 10:61:12",
                "2019-05-31 10:61:12.123",
                "2019-05-31 10:11:61",
                "2019-05-31 10:11:61.123",

                // Other invalid formats.
                "2019-05-31-1",
                "2019-05-31-1 10:11:12",
                "2019-05-31-1 10:11:12.123",
                "not-date",
        };
        for (String c : testCases) {
            ConstantOperator in = ConstantOperator.createVarchar(c);
            Assertions.assertFalse(in.castTo(DateType.DATE).isPresent());
            Assertions.assertFalse(in.castTo(DateType.DATETIME).isPresent());
        }
    }

    @Test
    public void testCastDateWithBadTimeSeparator() {
        // The BE casts these to NULL. An explicit cast folds to NULL; an implicit one (e.g. an INSERT sink
        // adaptation) is left to the BE so strict mode still sees the failed cast.
        for (String value : new String[] {"2026-11-18X12:00:00", "2026-11-18--12::00::00", "2026-11-18abc",
                "2026-10-27UTC", "2026-10-27+00:00", "1981-09-06t03:40:33", "2026-11-18t00:00:00Z",
                "2026-11-18t00:00:00+00:00"}) {
            ConstantOperator in = ConstantOperator.createVarchar(value);
            for (Type type : new Type[] {DateType.DATE, DateType.DATETIME}) {
                ConstantOperator folded = in.castToExplicitly(type).orElseThrow();
                Assertions.assertTrue(folded.isNull(), value);
                Assertions.assertEquals(type, folded.getType(), value);
                Assertions.assertTrue(in.castTo(type).isEmpty(), value);
            }
        }
        Assertions.assertEquals("2026-11-18T12:00",
                ConstantOperator.createVarchar("2026-11-18T12:00:00").castToExplicitly(DateType.DATETIME)
                        .orElseThrow().getDatetime().toString());
        // An uppercase 'T' with a zone still goes through the zone-aware parser.
        Assertions.assertTrue(ConstantOperator.createVarchar("2026-11-18T00:00:00Z").castTo(DateType.DATETIME).isPresent());
    }

    @Test
    public void testCastDateWithBadTimeSeparatorKeptWhenSqlModeErrors() {
        // These SQL modes turn the failed cast into an error, so the cast must stay in the plan.
        ConstantOperator in = ConstantOperator.createVarchar("2026-11-18X12:00:00");
        for (long mode : new long[] {SqlModeHelper.MODE_ALLOW_THROW_EXCEPTION, SqlModeHelper.MODE_FORBID_INVALID_DATE}) {
            ConnectContext ctx = new ConnectContext();
            ctx.getSessionVariable().setSqlMode(ctx.getSessionVariable().getSqlMode() | mode);
            ctx.setThreadLocalInfo();
            try {
                Assertions.assertTrue(in.castToExplicitly(DateType.DATETIME).isEmpty(), String.valueOf(mode));
                Assertions.assertTrue(in.castTo(DateType.DATETIME).isEmpty(), String.valueOf(mode));
            } finally {
                ConnectContext.remove();
            }
        }
    }

    @Test
    public void testCastNumberToDate() {
        // YYYYMMDD and YYYYMMDDHHMMSS numbers mean the same as the strings and are folded.
        Assertions.assertEquals("2026-11-18T00:00",
                ConstantOperator.createInt(20261118).castTo(DateType.DATE).get().getDate().toString());
        Assertions.assertEquals("2026-11-18T12:00",
                ConstantOperator.createBigint(20261118120000L).castTo(DateType.DATETIME).get().getDate().toString());
        // Other numbers follow the BE numeric rules (11111 -> 2001-11-11), so they are left to the BE.
        Assertions.assertFalse(ConstantOperator.createInt(11111).castTo(DateType.DATETIME).isPresent());
        Assertions.assertFalse(ConstantOperator.createInt(261118).castTo(DateType.DATE).isPresent());
        Assertions.assertFalse(ConstantOperator.createDouble(20261118.5).castTo(DateType.DATETIME).isPresent());
        // The same text as a string uses the string rules.
        Assertions.assertEquals("2011-11-01T00:00",
                ConstantOperator.createVarchar("11111").castTo(DateType.DATETIME).get().getDate().toString());
    }

    @Test
    public void testCastSqlTimestampWithOffsetPreservesWallClock() {
        String[][] testCases = {
                {"2026-10-20 08:42:44.205260+00:00", "2026-10-20T08:42:44.205260"},
                {"2026-10-20 08:42:44.205260-00:00", "2026-10-20T08:42:44.205260"},
                {"2026-10-20 08:42:44.205260+05:30", "2026-10-20T08:42:44.205260"},
                {"2026-10-20 08:42:44.205260-07:00", "2026-10-20T08:42:44.205260"},
                {"2026-10-20 08:42:44+00:00", "2026-10-20T08:42:44"},
                {"2026-10-20 08:42:44.2+05:30", "2026-10-20T08:42:44.200"},
                {"2026-10-20 08:42:44.205-07:00", "2026-10-20T08:42:44.205"},
                {"2024-02-29 23:59:59.999999-12:00", "2024-02-29T23:59:59.999999"},
                {"0001-01-01 00:00:00+14:00", "0001-01-01T00:00:00"},
                {" \t2026-10-20 08:42:44.205260+00:00\r\n", "2026-10-20T08:42:44.205260"},
        };
        for (String[] testCase : testCases) {
            ConstantOperator input = ConstantOperator.createVarchar(testCase[0]);
            LocalDateTime expected = LocalDateTime.parse(testCase[1]);
            Assertions.assertEquals(expected, input.castTo(DateType.DATETIME).orElseThrow().getDatetime(), testCase[0]);
            Assertions.assertEquals(expected, input.castToExplicitly(DateType.DATETIME).orElseThrow().getDatetime(),
                    testCase[0]);
            Assertions.assertEquals(expected.toLocalDate().atStartOfDay(),
                    input.castTo(DateType.DATE).orElseThrow().getDatetime(), testCase[0]);
        }
    }

    @Test
    public void testCastSqlTimestampWithUtcSuffixPreservesWallClock() {
        for (String fraction : List.of("", ".2", ".20", ".205", ".2052", ".20526", ".205260")) {
            String value = "2026-10-20 08:42:44" + fraction + " UTC";
            LocalDateTime expected = LocalDateTime.parse("2026-10-20T08:42:44" + fraction);
            ConstantOperator input = ConstantOperator.createVarchar(value);
            Assertions.assertEquals(expected, input.castTo(DateType.DATETIME).orElseThrow().getDatetime(), value);
            Assertions.assertEquals(expected,
                    input.castToExplicitly(DateType.DATETIME).orElseThrow().getDatetime(), value);
            Assertions.assertEquals(expected.toLocalDate().atStartOfDay(),
                    input.castTo(DateType.DATE).orElseThrow().getDatetime(), value);
        }
        for (String value : List.of("0001-01-01 00:00:00 UTC", "2000-02-29 23:59:59.999999 UTC",
                "9999-12-31 23:59:59.999999 UTC")) {
            Assertions.assertEquals(LocalDateTime.parse(value.substring(0, value.length() - 4).replace(' ', 'T')),
                    ConstantOperator.createVarchar(value).castTo(DateType.DATETIME).orElseThrow().getDatetime(), value);
        }
        Assertions.assertEquals(LocalDateTime.of(2026, 10, 20, 8, 42, 44, 205260000),
                ConstantOperator.createVarchar(" \t2026-10-20 08:42:44.205260 UTC\r\n")
                        .castTo(DateType.DATETIME).orElseThrow().getDatetime());
    }

    @Test
    public void testCastDateOnlyUtcUsesMidnightWallClock() {
        for (String date : List.of("0001-01-01", "1600-02-29", "1900-02-28", "1969-12-31", "1970-01-01",
                "2000-02-29", "2026-01-31", "2026-10-27", "2026-11-03", "9999-12-31")) {
            LocalDateTime expected = LocalDate.parse(date).atStartOfDay();
            for (String value : List.of(date + " UTC", " \t" + date + " UTC\r\n")) {
                ConstantOperator input = ConstantOperator.createVarchar(value);
                Assertions.assertEquals(expected, input.castTo(DateType.DATETIME).orElseThrow().getDatetime(), value);
                Assertions.assertEquals(expected, input.castToExplicitly(DateType.DATETIME)
                        .orElseThrow().getDatetime(), value);
                Assertions.assertEquals(expected, input.castTo(DateType.DATE).orElseThrow().getDate(), value);
            }
        }
    }

    @Test
    public void testUnsupportedDateOnlyUtcRemainsRuntimeEvaluation() {
        for (String value : List.of("0000-01-01 UTC", "0000-02-29 UTC", "1900-02-29 UTC", "2026-02-29 UTC",
                "2026-02-30 UTC", "2026-04-31 UTC", "2026-00-10 UTC", "2026-13-01 UTC", "2026-01-00 UTC",
                "+2026-10-27 UTC", "02026-10-27 UTC", "10000-01-01 UTC", "2026-1-27 UTC", "2026-10-7 UTC",
                "2026/10/27 UTC", "2026-10-27 utc", "2026-10-27 GMT", "2026-10-27 Asia/Kolkata",
                "2026-10-27  UTC", "2026-10-27\tUTC", "2026-10-27UTC", "2026-10-27 UTCjunk",
                "2026-10-27 UTC+00:00", "2026-10-27 UTC trailing", "2026-10-27+00:00")) {
            ConstantOperator input = ConstantOperator.createVarchar(value);
            Assertions.assertTrue(input.castTo(DateType.DATETIME).isEmpty(), value);
            Optional<ConstantOperator> explicit = input.castToExplicitly(DateType.DATETIME);
            if (value.equals("2026-10-27UTC") || value.equals("2026-10-27+00:00")) {
                // Preserve the target's explicit bad-separator cast contract; implicit casts stay for the BE.
                Assertions.assertTrue(explicit.isPresent(), value);
                Assertions.assertTrue(explicit.orElseThrow().isNull(), value);
                Assertions.assertEquals(DateType.DATETIME, explicit.orElseThrow().getType(), value);
            } else {
                Assertions.assertTrue(explicit.isEmpty(), value);
            }
            Assertions.assertTrue(input.castTo(DateType.DATE).isEmpty(), value);
        }
    }

    @Test
    public void testCastUnsupportedUtcTimestampKeepsRuntimeEvaluation() {
        for (String value : List.of("2026-02-29 08:42:44 UTC", "1900-02-29 08:42:44 UTC",
                "2026-10-20 24:00:00 UTC", "2026-10-20 08:60:00 UTC", "2026-10-20 08:42:60 UTC",
                "2026-10-20 08:42:44.2052601 UTC", "2026-10-20 08:42 UTC",
                "2026-10-20 08:42:44 UTC trailing", "2026-10-20 08:42:44 UTC+01:00",
                "2026-10-20 08:42:44 utc", "2026-10-20 08:42:44 GMT", "2026-10-20 08:42:44 Asia/Kolkata",
                "2026-10-20T08:42:44 UTC", "0000-01-01 00:00:00 UTC", "0000-02-29 00:00:00 UTC",
                "+02026-10-20 08:42:44 UTC", "02026-10-20 08:42:44 UTC", "+10000-01-01 00:00:00 UTC")) {
            ConstantOperator input = ConstantOperator.createVarchar(value);
            Assertions.assertTrue(input.castTo(DateType.DATETIME).isEmpty(), value);
            Assertions.assertTrue(input.castToExplicitly(DateType.DATETIME).isEmpty(), value);
            Assertions.assertTrue(input.castTo(DateType.DATE).isEmpty(), value);
        }
    }

    @Test
    public void testCastUnsupportedSqlTimestampWithOffsetKeepsRuntimeEvaluation() {
        String[] testCases = {
                "2026-02-29 08:42:44+00:00",
                "2026-10-20 24:00:00+00:00",
                "2026-10-20 08:42:60+00:00",
                "2026-10-20 08:42:44+24:00",
                "2026-10-20 08:42:44+05:60",
                "2026-10-20 08:42:44.2052601+00:00",
                "2026-10-20 08:42+00:00",
                "2026-10-20 08:42:44+00:00 trailing",
                "2026-10-20 08:42:44+00:00:01",
                "2026-10-20 08:42:44Z",
                "2026-10-20T08:42:44-07:00",
                "0000-02-29 08:42:44+00:00",
                "0000-01-01 08:42:44+00:00",
                "+02026-10-20 08:42:44+00:00",
                "+00001-01-01 08:42:44+00:00",
                "02026-10-20 08:42:44+00:00",
                "+10000-01-01 08:42:44+00:00",
        };
        for (String testCase : testCases) {
            ConstantOperator input = ConstantOperator.createVarchar(testCase);
            Assertions.assertTrue(input.castTo(DateType.DATETIME).isEmpty(), testCase);
            Assertions.assertTrue(input.castToExplicitly(DateType.DATETIME).isEmpty(), testCase);
            Assertions.assertTrue(input.castTo(DateType.DATE).isEmpty(), testCase);
        }
    }

    @Test
    public void testCastDateToNumber() throws Exception {
        ConstantOperator date = ConstantOperator.createDate(LocalDateTime.of(2023, 01, 01, 0, 0));
        ConstantOperator datetime = ConstantOperator.createDatetime(LocalDateTime.of(2023, 01, 01, 0, 0, 0));

        ConstantOperator intNumber = ConstantOperator.createInt(20230101);
        Assertions.assertEquals(intNumber, date.castTo(IntegerType.INT).get());

        ConstantOperator dateBigintNumber = ConstantOperator.createBigint(20230101L);
        Assertions.assertEquals(dateBigintNumber, date.castTo(IntegerType.BIGINT).get());

        ConstantOperator datetimeBigintNumber = ConstantOperator.createBigint(20230101000000L);
        Assertions.assertEquals(datetimeBigintNumber, datetime.castTo(IntegerType.BIGINT).get());

        ConstantOperator dateLargeintNumber = ConstantOperator.createLargeInt(new BigInteger("20230101"));
        Assertions.assertEquals(dateLargeintNumber, date.castTo(IntegerType.LARGEINT).get());

        ConstantOperator datetimeLargeintNumber = ConstantOperator.createLargeInt(new BigInteger("20230101000000"));
        Assertions.assertEquals(datetimeLargeintNumber, datetime.castTo(IntegerType.LARGEINT).get());

        ConstantOperator dateFloatNumber = ConstantOperator.createFloat(20230101);
        Assertions.assertEquals(dateFloatNumber, date.castTo(FloatType.FLOAT).get());

        ConstantOperator datetimeFloatNumber = ConstantOperator.createFloat(20230101000000L);
        Assertions.assertEquals(datetimeFloatNumber, datetime.castTo(FloatType.FLOAT).get());

        ConstantOperator dateDoubleNumber = ConstantOperator.createDouble(20230101);
        Assertions.assertEquals(dateDoubleNumber, date.castTo(FloatType.DOUBLE).get());

        ConstantOperator datetimeDoubleNumber = ConstantOperator.createDouble(20230101000000L);
        Assertions.assertEquals(datetimeDoubleNumber, datetime.castTo(FloatType.DOUBLE).get());
    }

    @Test
    public void testCastTimeToDateTime() {
        LocalDateTime now = LocalDateTime.now().withNano(0);
        ConstantOperator time = ConstantOperator.createTime(now.getHour() * 3600D + now.getMinute() * 60D + now.getSecond());
        ConstantOperator datetime = ConstantOperator.createDatetime(now);
        Assertions.assertEquals(datetime, time.castTo(DateType.DATETIME).get());
    }

    @Test
    public void testExplicitBinaryCharCastTruncatesDecodedUtf8() {
        ConstantOperator binary = ConstantOperator.createBinary("中😀文".getBytes(StandardCharsets.UTF_8),
                VarbinaryType.VARBINARY);
        Assertions.assertEquals("中😀", binary.castToExplicitly(new CharType(2)).get().getVarchar());
        Assertions.assertEquals("中😀文", binary.castTo(new CharType(2)).get().getVarchar());
        ConstantOperator invalid = ConstantOperator.createBinary(new byte[] {(byte) 0xe4, (byte) 0xb8},
                VarbinaryType.VARBINARY);
        Assertions.assertTrue(invalid.castToExplicitly(new CharType(1)).isEmpty());
    }

    @Test
    public void testCastBinaryToStringKeepsTheBytes() {
        byte[] bytes = "zz".getBytes(StandardCharsets.UTF_8);
        ConstantOperator binary = ConstantOperator.createBinary(bytes, VarbinaryType.VARBINARY);

        // The BE casts binary to string by handing the underlying bytes over untouched, folding must agree.
        String folded = binary.castTo(VarcharType.VARCHAR).get().getVarchar();
        Assertions.assertEquals("zz", folded);
        Assertions.assertFalse(folded.startsWith("[B@"), folded);

        // The folded value used to be the identity hash code of the byte[], so it differed on every call.
        Assertions.assertEquals(folded, binary.castTo(VarcharType.VARCHAR).get().getVarchar());
        Assertions.assertEquals(binary.castTo(VarcharType.VARCHAR).get(), binary.castTo(VarcharType.VARCHAR).get());

        // An equal but distinct constant, i.e. a different byte[] instance, folds to the same value.
        ConstantOperator otherInstance =
                ConstantOperator.createBinary("zz".getBytes(StandardCharsets.UTF_8), VarbinaryType.VARBINARY);
        Assertions.assertEquals(folded, otherInstance.castTo(VarcharType.VARCHAR).get().getVarchar());

        // CHAR and sized VARCHAR take the same path, the BE does not truncate to the target length either.
        Assertions.assertEquals("zz", binary.castTo(CharType.CHAR).get().getVarchar());
        Assertions.assertEquals("zz", binary.castTo(TypeFactory.createVarcharType(1)).get().getVarchar());
    }

    @Test
    public void testCastBinaryToBinaryKeepsTheBytes() {
        byte[] bytes = "zz".getBytes(StandardCharsets.UTF_8);
        ConstantOperator binary = ConstantOperator.createBinary(bytes, VarbinaryType.VARBINARY);

        Assertions.assertArrayEquals(bytes, binary.castTo(VarbinaryType.VARBINARY).get().getBinary());
        Assertions.assertArrayEquals(bytes, binary.castTo(TypeFactory.createVarbinary(10)).get().getBinary());
    }

    @Test
    public void testCastNonUtf8BinaryToStringIsNotFolded() {
        // 0xFF is not valid UTF-8: decoding it would substitute U+FFFD and the folded constant would no
        // longer carry the bytes the BE would produce, so the cast has to be left to the BE.
        ConstantOperator binary = ConstantOperator.createBinary(new byte[] {(byte) 0xFF}, VarbinaryType.VARBINARY);
        Assertions.assertEquals(Optional.empty(), binary.castTo(VarcharType.VARCHAR));
        Assertions.assertEquals(Optional.empty(), binary.castTo(CharType.CHAR));
    }

    @Test
    public void testCastBinaryToOtherTypesIsNotFolded() {
        ConstantOperator binary =
                ConstantOperator.createBinary("12".getBytes(StandardCharsets.UTF_8), VarbinaryType.VARBINARY);

        // The BE only supports casting a binary value to a string, folding anything else would make the
        // constant path disagree with the non-folded one.
        Assertions.assertEquals(Optional.empty(), binary.castTo(IntegerType.INT));
        Assertions.assertEquals(Optional.empty(), binary.castTo(IntegerType.BIGINT));
        Assertions.assertEquals(Optional.empty(), binary.castTo(FloatType.DOUBLE));
        Assertions.assertEquals(Optional.empty(), binary.castTo(DateType.DATE));

        // A null binary constant used to be folded into the literal string "null".
        Assertions.assertEquals(Optional.empty(),
                ConstantOperator.createNull(VarbinaryType.VARBINARY).castTo(VarcharType.VARCHAR));
    }

    @Test
    public void testDistance() {
        {
            // tinyint
            ConstantOperator var1 = ConstantOperator.createTinyInt((byte) 10);
            ConstantOperator var2 = ConstantOperator.createTinyInt((byte) 20);
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }

        {
            // smallint
            ConstantOperator var1 = ConstantOperator.createSmallInt((short) 10);
            ConstantOperator var2 = ConstantOperator.createSmallInt((short) 20);
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }

        {
            // int
            ConstantOperator var1 = ConstantOperator.createInt(10);
            ConstantOperator var2 = ConstantOperator.createInt(20);
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }

        {
            // long
            ConstantOperator var1 = ConstantOperator.createBigint(10);
            ConstantOperator var2 = ConstantOperator.createBigint(20);
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }

        {
            // large int
            ConstantOperator var1 = ConstantOperator.createLargeInt(BigInteger.valueOf(10));
            ConstantOperator var2 = ConstantOperator.createLargeInt(BigInteger.valueOf(20));
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }

        {
            // date
            ConstantOperator var1 = ConstantOperator.createDate(LocalDateTime.of(2023, 10, 5, 0, 0, 0));
            ConstantOperator var2 = ConstantOperator.createDate(LocalDateTime.of(2023, 10, 15, 0, 0, 0));
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }

        {
            // datetime
            ConstantOperator var1 = ConstantOperator.createDatetime(LocalDateTime.of(2023, 10, 5, 0, 0, 0));
            ConstantOperator var2 = ConstantOperator.createDatetime(LocalDateTime.of(2023, 10, 5, 0, 0, 10));
            Assertions.assertEquals(10, var1.distance(var2));
            Assertions.assertEquals(-10, var2.distance(var1));
        }
    }

    @Test
    public void testCharAndVarcharWithOneValueHashAlike() {
        // equals() treats CHAR and VARCHAR as one type, so hashCode() has to as well
        ConstantOperator asChar = ConstantOperator.createChar("abc%", new CharType(4));
        ConstantOperator asVarchar = ConstantOperator.createVarchar("abc%");
        Assertions.assertEquals(asChar, asVarchar);
        Assertions.assertEquals(asChar.hashCode(), asVarchar.hashCode());
    }

    @Test
    public void testCompareToNegativeZero() {
        // #80066: -0.0 and +0.0 must compare equal (IEEE-754), matching the BE's runtime evaluation.
        // Double.compare used to order -0.0 below +0.0, which made the FE fold "-0.0 = 0.0" to false
        // and "-0.0 < 0" to true.
        Assertions.assertEquals(0,
                ConstantOperator.createDouble(-0.0).compareTo(ConstantOperator.createDouble(0.0)));
        Assertions.assertEquals(0,
                ConstantOperator.createDouble(0.0).compareTo(ConstantOperator.createDouble(-0.0)));
        Assertions.assertEquals(0,
                ConstantOperator.createFloat(-0.0).compareTo(ConstantOperator.createFloat(0.0)));

        // Ordering of ordinary values is unchanged.
        Assertions.assertTrue(
                ConstantOperator.createDouble(-1.0).compareTo(ConstantOperator.createDouble(0.0)) < 0);
        Assertions.assertTrue(
                ConstantOperator.createDouble(2.0).compareTo(ConstantOperator.createDouble(1.0)) > 0);
        Assertions.assertEquals(0,
                ConstantOperator.createDouble(1.5).compareTo(ConstantOperator.createDouble(1.5)));
    }

    @Test
    public void testCompareBinary() {
        // BINARY / VARBINARY had no branch and compared as "less" whatever the bytes
        ConstantOperator a = ConstantOperator.createBinary(new byte[] {0x01}, VarbinaryType.VARBINARY);
        ConstantOperator a2 = ConstantOperator.createBinary(new byte[] {0x01}, VarbinaryType.VARBINARY);
        ConstantOperator b = ConstantOperator.createBinary(new byte[] {0x02}, VarbinaryType.VARBINARY);
        ConstantOperator ab = ConstantOperator.createBinary(new byte[] {0x01, 0x00}, VarbinaryType.VARBINARY);
        ConstantOperator high = ConstantOperator.createBinary(new byte[] {(byte) 0xff}, VarbinaryType.VARBINARY);
        Assertions.assertEquals(0, a.compareTo(a2));
        Assertions.assertTrue(a.compareTo(b) < 0);
        Assertions.assertTrue(b.compareTo(a) > 0);
        // a prefix is smaller
        Assertions.assertTrue(a.compareTo(ab) < 0);
        // bytes compare unsigned, as in the BE
        Assertions.assertTrue(high.compareTo(a) > 0);
    }

    @Test
    public void testCompareStringByCodePoint() {
        // The BE orders strings by unsigned UTF-8 bytes, which is code point order:
        // '，' U+FF0C (EF BC 8C) < '😀' U+1F600 (F0 9F 98 80) < '😁' U+1F601 < '𠀀' U+20000 (F0 A0 80 80).
        // In UTF-16 '😀' is the surrogate pair D83D DE00, which String.compareTo puts below U+FF0C.
        ConstantOperator comma = ConstantOperator.createVarchar("，");
        ConstantOperator emoji = ConstantOperator.createVarchar("😀");
        Assertions.assertTrue(comma.compareTo(emoji) < 0);
        // CHAR compares the same way, also against VARCHAR
        Assertions.assertTrue(ConstantOperator.createChar("，").compareTo(emoji) < 0);

        // agrees with unsigned UTF-8 bytes for well-formed strings: the order inside the BMP, BMP against supplementary
        // characters, the first different character deciding, an equal prefix sorting first, and a NUL after it
        List<String> values = List.of("", "a", "b", "a\u0000b", "z", "中", "，", "ｚ", "😀", "😁", "𠀀",
                "\uFFFD", // replacement character
                "，a", "😀a", "a，", "a😀");
        for (String x : values) {
            for (String y : values) {
                int expected = Integer.signum(Arrays.compareUnsigned(
                        x.getBytes(StandardCharsets.UTF_8), y.getBytes(StandardCharsets.UTF_8)));
                Assertions.assertEquals(expected, Integer.signum(
                        ConstantOperator.createVarchar(x).compareTo(ConstantOperator.createVarchar(y))), x + " vs " + y);
                // StringLiteral treats a longer string whose next byte is NUL as equal; compare the rest only
                if (!x.contains("\u0000") && !y.contains("\u0000")) {
                    Assertions.assertEquals(expected,
                            Integer.signum(new StringLiteral(x).compareLiteral(new StringLiteral(y))), x + " vs " + y);
                }
            }
        }
    }

    @Test
    public void testCompareStringIsATotalOrderWithUnpairedSurrogates() {
        // unpaired surrogates, written as chars to avoid unicode escapes in the source
        String high = String.valueOf((char) 0xD83D);
        String low = String.valueOf((char) 0xDE00);
        List<ConstantOperator> values = List.of(high, low, high + "x", "x" + low, "，", "😀", "a", "")
                .stream().map(ConstantOperator::createVarchar).toList();
        for (ConstantOperator x : values) {
            for (ConstantOperator y : values) {
                int xy = Integer.signum(x.compareTo(y));
                Assertions.assertEquals(-xy, Integer.signum(y.compareTo(x)));
                Assertions.assertEquals(x.equals(y), xy == 0);
                for (ConstantOperator z : values) {
                    if (xy <= 0 && y.compareTo(z) <= 0) {
                        Assertions.assertTrue(x.compareTo(z) <= 0, x + " " + y + " " + z);
                    }
                }
            }
        }
    }

    @Test
    public void testBinaryEqualsAndHashByBytes() {
        // Two binary constants built from separate arrays with the same bytes are equal and hash alike
        ConstantOperator a = ConstantOperator.createBinary(new byte[] {0x01, (byte) 0xAB}, VarbinaryType.VARBINARY);
        ConstantOperator a2 = ConstantOperator.createBinary(new byte[] {0x01, (byte) 0xAB}, VarbinaryType.VARBINARY);
        ConstantOperator b = ConstantOperator.createBinary(new byte[] {0x01}, VarbinaryType.VARBINARY);
        ConstantOperator binary = ConstantOperator.createBinary(new byte[] {0x01, (byte) 0xAB},
                new ScalarType(PrimitiveType.BINARY));
        Assertions.assertEquals(a, a2);
        Assertions.assertEquals(a.hashCode(), a2.hashCode());
        Assertions.assertEquals(1, new HashSet<>(List.of(a, a2)).size());
        Assertions.assertNotEquals(a, b);
        Assertions.assertNotEquals(a, binary);
        // same length, same Arrays.hashCode (992), different bytes
        ConstantOperator collision1 = ConstantOperator.createBinary(new byte[] {1, 0}, VarbinaryType.VARBINARY);
        ConstantOperator collision2 = ConstantOperator.createBinary(new byte[] {0, 31}, VarbinaryType.VARBINARY);
        Assertions.assertEquals(collision1.hashCode(), collision2.hashCode());
        Assertions.assertNotEquals(collision1, collision2);
        // a typed NULL is not an empty value
        Assertions.assertNotEquals(ConstantOperator.createNull(VarbinaryType.VARBINARY),
                ConstantOperator.createBinary(new byte[0], VarbinaryType.VARBINARY));
        // other values hash as before
        Assertions.assertEquals(Objects.hash(7, PrimitiveType.INT, false), ConstantOperator.createInt(7).hashCode());
    }
}
