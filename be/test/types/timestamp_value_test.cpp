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

#include <glog/logging.h>
#include <gtest/gtest.h>

#define private public

#include <cmath>
#include <cstdio>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "base/time/timezone_utils.h"
#include "types/date_value.h"
#include "types/datetime_value.h"
#include "types/time_types.h"
#include "types/timestamp_value.h"

namespace starrocks {

TEST(TimestampValueTest, normal) {
    LOG(INFO) << "MAX: " << timestamp::from_julian_and_time(date::MAX_DATE, 86400 * USECS_PER_SEC - 1);
    LOG(INFO) << "MIN: " << timestamp::from_julian_and_time(date::MIN_DATE, 0);

    {
        auto v = TimestampValue::create(2004, 1, 1, 18, 30, 30);

        LOG(INFO) << "UNIX SECONDS: " << v.to_unix_second();

        TimestampValue a;
        a.from_unix_second(v.to_unix_second());
        LOG(INFO) << "UNIX TIMESTAMP: " << a;
        ASSERT_EQ(20040101183030, v.to_timestamp_literal());
        ASSERT_EQ("2004-01-01 18:30:30", v.to_string());
    }

    {
        auto v = TimestampValue::create(1004, 1, 1, 18, 30, 30);

        LOG(INFO) << "UNIX SECONDS: " << v.to_unix_second();

        TimestampValue a;
        a.from_unix_second(v.to_unix_second());
        LOG(INFO) << "UNIX TIMESTAMP: " << a;
    }
}

TEST(TimestampValueTest, timeToLiteral) {
    // [-]HHMMSS
    ASSERT_EQ(0, timestamp::time_to_literal(0));
    ASSERT_EQ(10, timestamp::time_to_literal(10));
    ASSERT_EQ(130, timestamp::time_to_literal(90));
    ASSERT_EQ(4000, timestamp::time_to_literal(2400));
    ASSERT_EQ(212102, timestamp::time_to_literal(76862));
    // 838:59:59, the largest TIME
    ASSERT_EQ(8385959, timestamp::time_to_literal(3020399));

    ASSERT_EQ(-10, timestamp::time_to_literal(-10));
    ASSERT_EQ(-130, timestamp::time_to_literal(-90));
    ASSERT_EQ(-4000, timestamp::time_to_literal(-2400));
    ASSERT_EQ(-212102, timestamp::time_to_literal(-76862));
    ASSERT_EQ(-8385959, timestamp::time_to_literal(-3020399));

    // a fraction of a second is dropped
    ASSERT_EQ(10, timestamp::time_to_literal(10.9));
    ASSERT_EQ(-10, timestamp::time_to_literal(-10.9));
    ASSERT_EQ(0, timestamp::time_to_literal(-0.5));
    // not -0
    ASSERT_FALSE(std::signbit(timestamp::time_to_literal(-0.5)));
    // A TIME of more than 2^63 / 10000 hours, which a cast from a large integer can make: the literal must not overflow
    ASSERT_EQ(1e19, timestamp::time_to_literal(3.6e18));
    ASSERT_EQ(-1e19, timestamp::time_to_literal(-3.6e18));
}

TEST(TimestampValueTest, toString) {
    {
        auto v = TimestampValue::create(2004, 1, 1, 18, 30, 30);
        ASSERT_EQ("2004-01-01 18:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30);
        ASSERT_EQ("2004-02-29 23:30:30", v.to_string());
    }
}

TEST(TimestampValueTest, calculate) {
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::SECOND>(30);
        ASSERT_EQ("2004-02-29 23:31:00", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::MINUTE>(30);
        ASSERT_EQ("2004-03-01 00:00:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::HOUR>(1);
        ASSERT_EQ("2004-03-01 00:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::DAY>(30);
        ASSERT_EQ("2004-03-30 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::DAY>(365);
        ASSERT_EQ("2005-02-28 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 3, 29, 23, 30, 30).add<TimeUnit::DAY>(365);
        ASSERT_EQ("2005-03-29 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::DAY>(-365);
        ASSERT_EQ("2003-03-01 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::YEAR>(1);
        ASSERT_EQ("2005-02-28 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::YEAR>(8);
        ASSERT_EQ("2012-02-29 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::MONTH>(8);
        ASSERT_EQ("2004-10-29 23:30:30", v.to_string());
    }
    {
        auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30).add<TimeUnit::MONTH>(13);
        ASSERT_EQ("2005-03-29 23:30:30", v.to_string());
    }
}

// An offset that leaves the date range must give an invalid timestamp (NULL in SQL), never a wrapped
// value that happens to fall back inside the range.
TEST(TimestampValueTest, add_out_of_range) {
    const TimestampValue base = TimestampValue::create(2020, 1, 1, 0, 0, 0);
    ASSERT_FALSE(base.add<TimeUnit::MONTH>(141206412).is_valid());
    ASSERT_FALSE(base.add<TimeUnit::QUARTER>(47068804).is_valid());
    ASSERT_FALSE(base.add<TimeUnit::WEEK>(613566757).is_valid());
    ASSERT_FALSE(TimestampValue::create(9999, 12, 1, 12, 0, 0).add<TimeUnit::MONTH>(1).is_valid());
    ASSERT_EQ("9999-12-31 12:00:00",
              TimestampValue::create(9999, 1, 31, 12, 0, 0).add<TimeUnit::MONTH>(11).to_string());

    // seconds_sub(ts, INT_MIN) adds 2^31 seconds; negating the count in 32 bits used to subtract them instead.
    const int64_t minus_int_min = -int64_t(std::numeric_limits<int32_t>::min());
    ASSERT_EQ("2088-01-19 03:14:08", base.add<TimeUnit::SECOND>(minus_int_min).to_string());
    ASSERT_EQ("2088-01-19 03:14:08",
              TimestampValue{timestamp::sub<TimeUnit::SECOND>(base.timestamp(), std::numeric_limits<int32_t>::min())}
                      .to_string());

    // A 64-bit count is rejected before any arithmetic, so it can neither overflow nor wrap back into range:
    // a day-or-longer count outside INT, a sub-day count whose microseconds overflow, and -INT64_MIN in sub().
    for (int64_t count : {minus_int_min, std::numeric_limits<int64_t>::max(), std::numeric_limits<int64_t>::min()}) {
        ASSERT_FALSE(base.add<TimeUnit::DAY>(count).is_valid()) << count;
        ASSERT_FALSE(base.add<TimeUnit::YEAR>(count).is_valid()) << count;
    }
    for (int64_t count : {std::numeric_limits<int64_t>::max(), std::numeric_limits<int64_t>::min()}) {
        ASSERT_FALSE(base.add<TimeUnit::MICROSECOND>(count).is_valid()) << count;
        ASSERT_FALSE(base.add<TimeUnit::HOUR>(count).is_valid()) << count;
        ASSERT_FALSE(TimestampValue{timestamp::sub<TimeUnit::SECOND>(base.timestamp(), count)}.is_valid()) << count;
    }
}

TEST(TimestampValueTest, cast) {
    auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30);
    DateValue date = (DateValue)v;
    ASSERT_EQ("2004-02-29", date.to_string());
    ASSERT_EQ(1078012800000, date.to_unixtime());
}

TEST(TimestampValueTest, from_string_rejects_bad_char_after_date) {
    // Only 'T' or spaces may follow the date; anything else must not silently drop the time part.
    for (const std::string s :
         {"2026-11-18X12:00:00", "2026-11-18--12::00::00", "2026-11-18abc", "2026-11-18-", "2026-11-18.123"}) {
        TimestampValue ts;
        ASSERT_FALSE(ts.from_string(s.data(), s.size())) << s;
        DateValue d;
        ASSERT_FALSE(d.from_string(s.data(), s.size())) << s;
    }

    // Forms that keep their meaning.
    std::vector<std::pair<std::string, std::string>> cases = {
            {"2026-11-18", "2026-11-18 00:00:00"},
            {"2026-11-18T", "2026-11-18 00:00:00"},
            {"2026-11-18 ", "2026-11-18 00:00:00"},
            {"  2026-11-18  ", "2026-11-18 00:00:00"},
            {"2026-11-18 12:00:00", "2026-11-18 12:00:00"},
            {"2026-11-18T12:00:00", "2026-11-18 12:00:00"},
            {"2026-11-18   12:00:00", "2026-11-18 12:00:00"},
            {"2026-11-18 12:00", "2026-11-18 12:00:00"},
            {"20261118120000", "2026-11-18 12:00:00"},
    };
    for (const auto& [in, expected] : cases) {
        TimestampValue ts;
        ASSERT_TRUE(ts.from_string(in.data(), in.size())) << in;
        ASSERT_EQ(expected, ts.to_string()) << in;
        DateValue d;
        ASSERT_TRUE(d.from_string(in.data(), in.size())) << in;
        ASSERT_EQ(expected.substr(0, 10), d.to_string()) << in;
    }
}

TEST(TimestampValueTest, unixTime) {
    auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30);
    ASSERT_EQ(1078097430000, v.to_unixtime());
    ASSERT_EQ(1078097430000, v.to_unixtime(cctz::utc_time_zone()));
}

TEST(TimestampValueTest, from_uncommon_format_str_microsecond) {
    // Test that from_uncommon_format_str preserves microseconds parsed from %f
    {
        TimestampValue ts;
        std::string format = "%Y-%m-%dT%H:%i:%s.%f";
        std::string value = "2026-02-09T00:15:01.535569";
        bool result = ts.from_uncommon_format_str(format.c_str(), format.size(), value.c_str(), value.size());
        ASSERT_TRUE(result);
        EXPECT_EQ("2026-02-09 00:15:01.535569", ts.to_string());
    }
    // Test with fewer than 6 fractional digits
    {
        TimestampValue ts;
        std::string format = "%Y-%m-%d %H:%i:%s.%f";
        std::string value = "2026-02-09 12:30:45.123";
        bool result = ts.from_uncommon_format_str(format.c_str(), format.size(), value.c_str(), value.size());
        ASSERT_TRUE(result);
        EXPECT_EQ("2026-02-09 12:30:45.123000", ts.to_string());
    }
    // Test with zero microseconds
    {
        TimestampValue ts;
        std::string format = "%Y-%m-%d %H:%i:%s.%f";
        std::string value = "2026-02-09 12:30:45.000000";
        bool result = ts.from_uncommon_format_str(format.c_str(), format.size(), value.c_str(), value.size());
        ASSERT_TRUE(result);
        EXPECT_EQ("2026-02-09 12:30:45", ts.to_string());
    }
}

TEST(TimestampValueTest, from_date_format_str_rejects_zero_day_or_month) {
    TimestampValue ts;
    const char* fmt = "%Y-%m-%d";
    ASSERT_FALSE(ts.from_date_format_str("0000-01-00", 10, fmt));
    ASSERT_FALSE(ts.from_date_format_str("0000-00-01", 10, fmt));
    ASSERT_TRUE(ts.from_date_format_str("2020-01-01", 10, fmt));

    TimestampValue ts2;
    const char* dt_fmt = "%Y-%m-%d %H:%i:%s";
    ASSERT_FALSE(ts2.from_datetime_format_str("0000-01-00 00:00:00", 19, dt_fmt));
    ASSERT_TRUE(ts2.from_datetime_format_str("2020-01-01 00:00:00", 19, dt_fmt));
}

// from_unixtime_with_offset, given the zone's offset at the instant, builds exactly what from_unixtime builds with a
// cctz conversion, for TimestampValue and DateTimeValue: random instants over years 1..9999 and beyond, the edges of
// that range, negative and carried microseconds, and DST and fixed zones.
TEST(TimestampValueTest, from_unixtime_with_offset_matches_cctz) {
    std::mt19937_64 rng(5);
    std::vector<int64_t> seconds = {0,
                                    -1,
                                    1,
                                    timestamp::MIN_CIVIL_UNIX_SECOND,
                                    timestamp::MIN_CIVIL_UNIX_SECOND + 2 * SECS_PER_DAY,
                                    timestamp::MIN_CIVIL_UNIX_SECOND + 2 * SECS_PER_DAY - 1,
                                    timestamp::MAX_CIVIL_UNIX_SECOND,
                                    timestamp::MAX_CIVIL_UNIX_SECOND - 2 * SECS_PER_DAY,
                                    timestamp::MAX_CIVIL_UNIX_SECOND - 2 * SECS_PER_DAY + 1,
                                    timestamp::MIN_CIVIL_UNIX_SECOND - 86400 * 400,
                                    timestamp::MAX_CIVIL_UNIX_SECOND + 86400 * 400,
                                    std::numeric_limits<int64_t>::min() / 1000000,
                                    std::numeric_limits<int64_t>::max() / 1000000};
    for (int i = 0; i < 20000; i++) {
        seconds.push_back(timestamp::MIN_CIVIL_UNIX_SECOND +
                          static_cast<int64_t>(rng() % static_cast<uint64_t>(timestamp::MAX_CIVIL_UNIX_SECOND -
                                                                             timestamp::MIN_CIVIL_UNIX_SECOND)));
        seconds.push_back(static_cast<int64_t>(rng() % 4000000000ULL) - 1000000000LL);
    }
    for (const std::string name : {"America/Los_Angeles", "Europe/London", "Asia/Kolkata", "UTC", "-03:30"}) {
        cctz::time_zone tz;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(name, tz)) << name;
        for (size_t i = 0; i < seconds.size(); i++) {
            const int64_t second = seconds[i];
            const int64_t microsecond = static_cast<int64_t>(i % 5) * 250000 - 500000;
            // The offset a TzOffsetCache gives: cctz's at the instant.
            const cctz::time_point<cctz::seconds> tp =
                    std::chrono::time_point_cast<cctz::seconds>(std::chrono::system_clock::from_time_t(0)) +
                    cctz::seconds(second);
            const int64_t exact_offset = tz.lookup_offset(tp).offset;

            TimestampValue want;
            want.from_unixtime(second, microsecond, tz);
            TimestampValue got;
            got.from_unixtime_with_offset(second, microsecond, exact_offset);
            ASSERT_EQ(want.timestamp(), got.timestamp()) << name << " second=" << second << " us=" << microsecond;

            DateTimeValue want_dtv;
            ASSERT_TRUE(want_dtv.from_unixtime(second, microsecond, tz));
            DateTimeValue got_dtv;
            got_dtv.from_unixtime_with_offset(second, microsecond, exact_offset);
            ASSERT_EQ(want_dtv.year(), got_dtv.year()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.month(), got_dtv.month()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.day(), got_dtv.day()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.hour(), got_dtv.hour()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.minute(), got_dtv.minute()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.second(), got_dtv.second()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.microsecond(), got_dtv.microsecond()) << name << " second=" << second;
            ASSERT_EQ(want_dtv.type(), got_dtv.type()) << name << " second=" << second;
            char want_buf[64];
            char got_buf[64];
            want_dtv.to_string(want_buf);
            got_dtv.to_string(got_buf);
            ASSERT_STREQ(want_buf, got_buf) << name << " second=" << second;
        }
    }
}

// The inline "YYYY-MM-DD HH:MM:SS[.ffffff]" path of from_string() must decide exactly as the general
// parser does, and must be taken for every valid string of that shape.
TEST(TimestampValueTest, from_string_fast_path_matches_general) {
    auto expect_same = [](const std::string& str) {
        TimestampValue fast{0};
        TimestampValue general{0};
        bool fast_ok = fast.from_string(str.data(), str.size());
        bool general_ok = general.from_string_general(str.data(), str.size());
        ASSERT_EQ(general_ok, fast_ok) << str;
        if (general_ok) {
            ASSERT_EQ(general._timestamp, fast._timestamp) << str;
        }
    };

    char buf[64];
    for (int year : {0, 1970, 2000, 2023, 2024, 2100, 9999}) {
        for (int month : {0, 1, 2, 12, 13}) {
            for (int day : {0, 1, 28, 29, 30, 31, 32}) {
                for (int hms : {0, 1, 235959, 240000, 236000, 235960, 123456}) {
                    for (char sep : {' ', 'T'}) {
                        snprintf(buf, sizeof(buf), "%04d-%02d-%02d%c%02d:%02d:%02d", year, month, day, sep, hms / 10000,
                                 hms / 100 % 100, hms % 100);
                        expect_same(buf);
                        Timestamp ts;
                        bool valid = date::check(year, month, day) && hms / 10000 < 24 && hms / 100 % 100 < 60 &&
                                     hms % 100 < 60;
                        ASSERT_EQ(valid, TimestampValue::parse_common_datetime(buf, strlen(buf), &ts)) << buf;
                    }
                }
            }
        }
    }

    // Fractions of every length, and what follows the seconds.
    const std::string base = "2024-02-29 23:59:58";
    for (const char* tail :
         {"",     ".",   ".1", ".12",   ".123", ".1234", ".12345", ".123456", ".1234567", ".000001", ".999999",
          ".12a", ".-1", "Z",  ".123Z", " ",    "  ",    ".123 ",  "+08:00",  ":",        "1"}) {
        expect_same(base + tail);
        expect_same("2024-02-29T23:59:58" + std::string(tail));
    }

    // A wrong byte at each position, other separators, and other shapes.
    for (size_t pos = 0; pos < base.size(); ++pos) {
        for (char c : {'0', '9', '-', ' ', ':', 'T', '/', 'a', '\t', static_cast<char>(0x80)}) {
            std::string str = base;
            str[pos] = c;
            expect_same(str);
            expect_same(str + ".5");
        }
    }
    for (const char* str : {"2024-02-29", "2024-02-29 ", "2024-02-29  23:59:58", " 2024-02-29 23:59:58",
                            "2024-02-29 23:59:58 ", "2024-02-29 23:59", "2024-02-29 3:59:58", "20240229235958",
                            "2024-02-29\t23:59:58", "2024/02/29 23:59:58", "2024-02-29t23:59:58"}) {
        expect_same(str);
    }
}

} // namespace starrocks
