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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/common/util/BrokerUtilTest.java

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

package com.starrocks.common.util;

import com.starrocks.sql.optimizer.Utils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

public class DateUtilsTest {

    @Test
    public void testParseNanosecondFractionsTruncatesToMicroseconds() {
        String[][] cases = {
                {"1", "100000"}, {"123456", "123456"},
                {"2638326", "263832"}, {"26383261", "263832"},
                {"263832618", "263832"}, {"263832000", "263832"},
                {"999999999", "999999"}, {"000000999", "000000"}
        };
        for (String date : new String[] {"2026-11-18", "26-11-18"}) {
            for (String separator : new String[] {" ", "T"}) {
                for (String[] testCase : cases) {
                    String input = date + separator + "23:59:59." + testCase[0];
                    LocalDateTime expected = LocalDateTime.of(2026, 11, 18, 23, 59, 59,
                            Integer.parseInt(testCase[1]) * 1000);
                    Assertions.assertEquals(expected, DateUtils.parseStrictDateTime(input), input);
                    Assertions.assertEquals("2026-11-18 23:59:59." + testCase[1],
                            expected.format(DateUtils.DATE_TIME_MS_FORMATTER_UNIX));
                }
            }
        }
        Assertions.assertThrows(DateTimeParseException.class,
                () -> DateUtils.parseStrictDateTime("2026-11-18 23:59:59.1234567890"));
        Assertions.assertThrows(DateTimeParseException.class,
                () -> DateUtils.parseStrictDateTime("2026-11-18 23:59:59.123456xyz"));
        Assertions.assertThrows(DateTimeParseException.class,
                () -> DateUtils.parseStrictDateTime("2026-11-18 24:00:00.123456789"));
    }

    @Test
    public void testCustomFractionFormatKeepsFollowingField() {
        DateTimeFormatter formatter = DateUtils.unixDatetimeFormatter("%Y-%m-%d %H:%i%f%s", false);
        Assertions.assertEquals(LocalDateTime.of(2026, 11, 18, 18, 17, 0, 263832000),
                DateUtils.parseStringWithDefaultHSM("2026-11-18 18:1726383200", formatter));
    }

    @Test
    public void testParseDatTimeString() {
        try {
            {
                String datetime1 = "2023-04-27 21:06:11";
                Assertions.assertThrows(DateTimeParseException.class,
                        () -> DateUtils.parseStringWithDefaultHSM(datetime1, DateUtils.DATE_TIME_MS_FORMATTER_UNIX));
                LocalDateTime lt1 = DateUtils.parseStringWithDefaultHSM(datetime1, DateUtils.DATE_TIME_FORMATTER_UNIX);
                LocalDateTime lt2 = DateUtils.parseDatTimeString(datetime1);
                Assertions.assertEquals(lt1, lt2);
                long ts = Utils.getLongFromDateTime(lt2);
                Assertions.assertEquals(ts, 1682600771);
            }

            {
                String datetime1 = "2023-04-27 21:06:11.108000";
                Assertions.assertThrows(DateTimeParseException.class,
                        () -> DateUtils.parseStringWithDefaultHSM(datetime1, DateUtils.DATE_TIME_FORMATTER_UNIX));
                LocalDateTime lt1 = DateUtils.parseStringWithDefaultHSM(datetime1, DateUtils.DATE_TIME_MS_FORMATTER_UNIX);
                LocalDateTime lt2 = DateUtils.parseDatTimeString(datetime1);
                Assertions.assertEquals(lt1, lt2);
                long ts = Utils.getLongFromDateTime(lt2);
                Assertions.assertEquals(ts, 1682600771);
            }

            {
                String datetime1 = "2024-01-27T21:06";
                LocalDateTime lt1 = DateUtils.parseStrictDateTime(datetime1);
                Assertions.assertEquals(lt1.toString(), "2024-01-27T21:06");
                String datetime2 = "2024-01-27T21:06:00";
                LocalDateTime lt2 = DateUtils.parseStrictDateTime(datetime2);
                Assertions.assertEquals(lt2.toString(), "2024-01-27T21:06");
                Assertions.assertEquals(Utils.getLongFromDateTime(lt1), Utils.getLongFromDateTime(lt2));
                String datetime3 = "2024-01-27 21:06:01";
                LocalDateTime lt3 = DateUtils.parseStrictDateTime(datetime3);
                Assertions.assertEquals(lt3.toString(), "2024-01-27T21:06:01");
                String datetime4 = "20250225112345";
                LocalDateTime lt4 = DateUtils.parseStrictDateTime(datetime4);
                Assertions.assertEquals(lt4.toString(), "2025-02-25T11:23:45");
            }

        } catch (Exception e) {
            Assertions.fail();
        }
    }

    @Test
    public void testParseStrictDateTimeUnpaddedTime() {
        LocalDateTime midnight = LocalDateTime.of(2026, 9, 27, 0, 0, 0);
        Assertions.assertEquals(midnight, DateUtils.parseStrictDateTime("2026-9-27 0:0:0"));
        Assertions.assertEquals(midnight, DateUtils.parseStrictDateTime("2026-09-27 00:00:00"));
        Assertions.assertEquals(LocalDateTime.of(2026, 9, 27, 1, 2, 3),
                DateUtils.parseStrictDateTime("2026-9-27 1:2:3"));
        Assertions.assertThrows(DateTimeException.class,
                () -> DateUtils.parseStrictDateTime("2026-9-27 24:0:0"));
    }

<<<<<<< HEAD
=======
    // Expected values come from the BE cast (date::from_string_to_datetime); null means the FE must not fold.
    @Test
    public void testParseStrictDateTimeLikeBE() {
        String[][] cases = {
                // ISO fast path and the generic MySQL-compatible parser
                {"2026-11-18", "2026-11-18T00:00"},
                {"2026-11-18 12:00:00", "2026-11-18T12:00"},
                {"2026-11-18T12:00:00.123", "2026-11-18T12:00:00.123"},
                {"2026-11-18 12:00:00.", "2026-11-18T12:00"},
                {"2026-11-18 12:00", "2026-11-18T12:00"},
                {"2026-11-18 12", "2026-11-18T12:00"},
                {"2026-11-18T", "2026-11-18T00:00"},
                {"2026-9-27T0:0:0", "2026-09-27T00:00"},
                {"  2026-11-18 12:00:00\t", "2026-11-18T12:00"},
                {"2026-11-18   12:00:00", "2026-11-18T12:00"},
                // any punctuation separates fields
                {"2026/11/18 12:00:00", "2026-11-18T12:00"},
                {"2026.11.18", "2026-11-18T00:00"},
                {"2026--11--18", "2026-11-18T00:00"},
                // two-digit years (00-69 -> 20xx, 70-99 -> 19xx) and other year lengths
                {"26-11-18 12:00:00", "2026-11-18T12:00"},
                {"70-01-01", "1970-01-01T00:00"},
                {"69-12-31", "2069-12-31T00:00"},
                {"026-11-18", "0026-11-18T00:00"},
                {"1-1-1", "0001-01-01T00:00"},
                // digits only
                {"20261118", "2026-11-18T00:00"},
                {"20261118120000", "2026-11-18T12:00"},
                {"20261118T120000", "2026-11-18T12:00"},
                {"20261118120000.5", "2026-11-18T12:00:00.500"},
                {"261118", "2026-11-18T00:00"},
                {"261118120000", "2026-11-18T12:00"},
                {"11111", "2011-11-01T00:00"},
                // range checks; the BE treats year 0 as a non-leap year
                {"2024-02-29", "2024-02-29T00:00"},
                {"0000-01-01", "0000-01-01T00:00"},
                {"9999-12-31 23:59:59.999999", "9999-12-31T23:59:59.999999"},
                {"0000-02-29", null},
                {"2026-02-29", null},
                {"2026-11-31", null},
                {"2026-13-01", null},
                {"10000-01-01", null},
                {"2026-11-18 24:00:00", null},
                {"20261118240000", null},
                {"2026-11-18 23:60:00", null},
                {"2026111812", null},
                {"20261118T12", null},
                {"20261118 120000", null},
                {"2026-11-18 12 :00:00", null},
                {"2026 -11-18", null},
                {"abc", null},
                // the BE casts these to NULL: only 'T' or spaces may follow the date
                {"2026-11-18abc", null},
                {"2026-11-18X12:00:00", null},
                {"2026-11-18--12::00::00", null},
                // the BE ignores the rest of these strings; the FE does not fold them
                {"2026-11-18 12:00:00abc", null},
                {"2026-11-18 12:00:00Zabc", null},
                {"2026-11-18 12:00:00.123abc", null},
                {"2026-11-18 12:00:00 .123", null},
                {"2026-11-18 12:00:00-08:00", null},
                {"202611181200001", null},
                // the BE reads UTF-8 bytes, so a non-ASCII separator is never a field separator
                {"2026年11月18", null},
                {"2026－11－18 12:00:00", null},
        };
        for (String[] testCase : cases) {
            if (testCase[1] == null) {
                Assertions.assertThrows(DateTimeParseException.class,
                        () -> DateUtils.parseStrictDateTime(testCase[0]), testCase[0]);
            } else {
                Assertions.assertEquals(LocalDateTime.parse(testCase[1]), DateUtils.parseStrictDateTime(testCase[0]),
                        testCase[0]);
            }
        }
    }

>>>>>>> e84a886 ([BugFix] Cast a date followed by a stray character to NULL instead of dropping the time (#85072))
    @Test
    public void testIsDateWithBadTimeSeparatorLikeBE() {
        for (String str : new String[] {"2026-11-18abc", "2026-11-18X12:00:00", "2026-11-18--12::00::00",
                "2026-11-18-", "2026-11-18.123", "  2026-11-18X  "}) {
            Assertions.assertTrue(DateUtils.isDateWithBadTimeSeparatorLikeBE(str), str);
        }
        for (String str : new String[] {"2026-11-18", "2026-11-18 ", "2026-11-18T", "2026-11-18 12:00:00",
                "2026-11-18T12:00:00", "2026-11-18\t12:00:00", "2026-11-31X", "2026/11/18 12:00:00",
                "26-11-18X", "20261118120000", "2026-11-18é", "2026年11月18", "2026－11－18X", "abc", ""}) {
            Assertions.assertFalse(DateUtils.isDateWithBadTimeSeparatorLikeBE(str), str);
        }
    }

    @Test
    public void testProbeFormat() {
        try {
            String datetime = "20250225112345";
            DateTimeFormatter dateTimeFormatter = DateUtils.probeFormat(datetime);
            Assertions.assertEquals(dateTimeFormatter, DateUtils.DATE_TIME_S_FORMATTER_UNIX);
        } catch (Exception e) {
            Assertions.fail();
        }
    }

    @Test
    public void testParseStringWithDefaultHSM() {
        try {
            String datetime1 = "20250225112345";
            LocalDateTime localDateTime1 =
                    DateUtils.parseStringWithDefaultHSM(datetime1, DateUtils.probeFormat(datetime1));
            Assertions.assertTrue(localDateTime1.getYear() == 2025 && localDateTime1.getMonthValue() == 2 &&
                    localDateTime1.getDayOfMonth() == 25
                    && localDateTime1.getHour() == 11 && localDateTime1.getMinute() == 23 &&
                    localDateTime1.getSecond() == 45);

            String datetime2 = "2025-02-25 11:23:45";
            LocalDateTime localDateTime2 =
                    DateUtils.parseStringWithDefaultHSM(datetime2, DateUtils.probeFormat(datetime2));
            Assertions.assertTrue(localDateTime2.getYear() == 2025 && localDateTime2.getMonthValue() == 2 &&
                    localDateTime2.getDayOfMonth() == 25
                    && localDateTime2.getHour() == 11 && localDateTime2.getMinute() == 23 &&
                    localDateTime2.getSecond() == 45);

            String datetime3 = "2025-02-25";
            LocalDateTime localDateTime3 =
                    DateUtils.parseStringWithDefaultHSM(datetime3, DateUtils.probeFormat(datetime3));
            Assertions.assertTrue(localDateTime3.getYear() == 2025 && localDateTime3.getMonthValue() == 2 &&
                    localDateTime3.getDayOfMonth() == 25
                    && localDateTime3.getHour() == 0 && localDateTime3.getMinute() == 0 &&
                    localDateTime3.getSecond() == 0);

        } catch (Exception e) {
            Assertions.fail();
        }
    }

}
