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

#include <cstdio>
#include <cstring>
#include <limits>
#include <string>
#include <type_traits>

#include "types/date_value.h"
#include "types/time_types.h"
#include "types/timestamp_value.h"

namespace starrocks {
namespace {
class DateValueTestEnv : public ::testing::Environment {
public:
    void SetUp() override { date::init_date_cache(); }
};

::testing::Environment* kDateValueTestEnv = ::testing::AddGlobalTestEnvironment(new DateValueTestEnv());
} // namespace

TEST(DateValueTest, normalDate) {
    ASSERT_EQ(1, std::is_pod_v<starrocks::DateValue>);
    ASSERT_EQ(1, std::is_pod_v<starrocks::TimestampValue>);

    LOG(WARNING) << "0000-1-1: " << date::from_date(0000, 1, 1);
    LOG(WARNING) << "2000-1-1: " << date::from_date(2000, 1, 1);
    LOG(WARNING) << "3560-1-1: " << date::from_date(3560, 1, 1);
    LOG(WARNING) << "1970-1-1: " << date::from_date(1970, 1, 1);
    LOG(WARNING) << "1971-1-1: " << date::from_date(1971, 1, 1);
    LOG(WARNING) << "1971-2-1: " << date::from_date(1971, 2, 1);
    LOG(WARNING) << "1971-2-2: " << date::from_date(1971, 2, 2);
    LOG(WARNING) << "2001-2-2: " << date::from_date(2001, 2, 2);
    LOG(WARNING) << "2004-2-2: " << date::from_date(2004, 2, 2);
    LOG(WARNING) << "2004-1-1: " << date::from_date(2004, 1, 1);
    LOG(WARNING) << "2005-1-1: " << date::from_date(2005, 1, 1);
    LOG(WARNING) << "2006-1-1: " << date::from_date(2006, 1, 1);
    LOG(WARNING) << "2007-1-1: " << date::from_date(2007, 1, 1);
    LOG(WARNING) << "2008-1-1: " << date::from_date(2008, 1, 1);
    LOG(WARNING) << "2009-1-1: " << date::from_date(2009, 1, 1);
    LOG(WARNING) << "BC 0000: " << date::from_date(0000, 1, 1);
    LOG(WARNING) << "UNIX: " << date::from_date(1970, 1, 1);
    LOG(WARNING) << "MIN: " << date::from_date(-2000, 1, 1);
    LOG(WARNING) << "MAX: " << date::from_date(9999, 12, 31);

    {
        int year, month, day;
        date::to_date(0, &year, &month, &day);
        LOG(WARNING) << year << "-" << month << "-" << day;
    }

    {
        // BCE
        int year, month, day;
        auto julian = date::from_date(-200, 1, 1);
        date::to_date(julian, &year, &month, &day);

        ASSERT_EQ(-200, year);
        ASSERT_EQ(1, month);
        ASSERT_EQ(1, day);
    }

    {
        int year, month, day;
        auto julian = date::from_date(1971, 1, 1);
        date::to_date(julian, &year, &month, &day);

        ASSERT_EQ(1971, year);
        ASSERT_EQ(1, month);
        ASSERT_EQ(1, day);
    }
    {
        int year, month, day;
        auto julian = date::from_date(2003, 2, 28);
        date::to_date(julian, &year, &month, &day);

        LOG(INFO) << "2003-2-28: " << julian;
        ASSERT_EQ(2003, year);
        ASSERT_EQ(2, month);
        ASSERT_EQ(28, day);

        date::to_date(julian + 1, &year, &month, &day);
        LOG(WARNING) << year << "-" << month << "-" << day;

        date::to_date(julian + 2, &year, &month, &day);
        LOG(WARNING) << year << "-" << month << "-" << day;
    }

    {
        int year, month, day;
        auto julian = date::from_date(2004, 2, 29);
        date::to_date(julian, &year, &month, &day);

        LOG(INFO) << "2004-2-29: " << julian;
        ASSERT_EQ(2004, year);
        ASSERT_EQ(2, month);
        ASSERT_EQ(29, day);

        date::to_date(julian + 1, &year, &month, &day);
        LOG(WARNING) << year << "-" << month << "-" << day;

        date::to_date(julian + 2, &year, &month, &day);
        LOG(WARNING) << year << "-" << month << "-" << day;
    }
}

TEST(DateValueTest, normalTimestamp) {
    {
        int year, month, day, hour, minute, sec, usec;
        auto timestamp = timestamp::from_datetime(2004, 2, 29, 12, 1, 2, 1);

        timestamp::to_datetime(timestamp, &year, &month, &day, &hour, &minute, &sec, &usec);

        ASSERT_EQ(2004, year);
        ASSERT_EQ(2, month);
        ASSERT_EQ(29, day);
        ASSERT_EQ(12, hour);
        ASSERT_EQ(1, minute);
        ASSERT_EQ(1, usec);
    }

    {
        int year, month, day, hour, minute, sec, usec;
        auto timestamp = timestamp::from_datetime(1993, 2, 1, 12, 1, 2, 1);

        timestamp::to_datetime(timestamp, &year, &month, &day, &hour, &minute, &sec, &usec);

        ASSERT_EQ(1993, year);
        ASSERT_EQ(2, month);
        ASSERT_EQ(1, day);
        ASSERT_EQ(12, hour);
        ASSERT_EQ(1, minute);
        ASSERT_EQ(1, usec);
    }

    {
        int year, month, day, hour, minute, sec, usec;
        auto timestamp = timestamp::from_datetime(-2000, 2, 1, 20, 1, 2, 1);

        timestamp::to_datetime(timestamp, &year, &month, &day, &hour, &minute, &sec, &usec);

        ASSERT_EQ(-2000, year);
        ASSERT_EQ(2, month);
        ASSERT_EQ(1, day);
        ASSERT_EQ(20, hour);
        ASSERT_EQ(1, minute);
        ASSERT_EQ(1, usec);
    }

    {
        // MIN
        int year, month, day, hour, minute, sec, usec;
        timestamp::to_datetime(INT64_MIN, &year, &month, &day, &hour, &minute, &sec, &usec);

        LOG(WARNING) << year << "-" << month << "-" << day << " " << hour << ":" << minute << ":" << sec;
    }

    {
        // MAX
        int year, month, day, hour, minute, sec, usec;
        timestamp::to_datetime(INT64_MAX, &year, &month, &day, &hour, &minute, &sec, &usec);

        LOG(WARNING) << year << "-" << month << "-" << day << " " << hour << ":" << minute << ":" << sec;
    }
}

TEST(DateValueTest, getOffsetByTimezone) {
    {
        auto timestampInDST = timestamp::from_datetime(1986, 8, 25, 0, 0, 0, 0);
        auto timezone = "Asia/Shanghai";
        cctz::time_zone ctz;
        TimezoneUtils::find_cctz_time_zone(timezone, ctz);

        auto offset = timestamp::get_timezone_offset_by_timestamp(timestampInDST, ctz);

        ASSERT_EQ(32400, offset);
    }

    {
        auto timestampOutOfDST = timestamp::from_datetime(2004, 8, 25, 0, 0, 0, 0);
        auto timezone = "Asia/Shanghai";
        cctz::time_zone ctz;
        TimezoneUtils::find_cctz_time_zone(timezone, ctz);

        auto offset = timestamp::get_timezone_offset_by_timestamp(timestampOutOfDST, ctz);

        ASSERT_EQ(28800, offset);
    }
}

TEST(DateValueTest, calculate) {
    DateValue dv;
    {
        dv.from_date(2004, 2, 20);
        auto v = dv.add<TimeUnit::DAY>(10);
        ASSERT_EQ("2004-03-01", v.to_string());
    }
    {
        dv.from_date(2004, 2, 29);
        auto v = dv.add<TimeUnit::YEAR>(1);
        ASSERT_EQ("2005-02-28", v.to_string());
    }
    {
        dv.from_date(2004, 2, 29);
        auto v = dv.add<TimeUnit::DAY>(365);
        ASSERT_EQ("2005-02-28", v.to_string());
    }
    {
        dv.from_date(2004, 2, 29);
        auto v = dv.add<TimeUnit::YEAR>(-1);
        ASSERT_EQ("2003-02-28", v.to_string());
    }

    {
        dv.from_date(2004, 2, 29);
        auto v = dv.add<TimeUnit::YEAR>(-1);
        ASSERT_EQ("2003-02-28", v.to_string());
    }
    {
        dv.from_date(2004, 2, 29);
        auto v = dv.add<TimeUnit::YEAR>(-1);
        ASSERT_EQ("2003-02-28", v.to_string());
    }
    {
        dv.from_date(2003, 12, 29);
        auto v = dv.add<TimeUnit::MONTH>(2);
        ASSERT_EQ("2004-02-29", v.to_string());
    }
    {
        dv.from_date(2003, 12, 29);
        auto v = dv.add<TimeUnit::MONTH>(12);
        ASSERT_EQ("2004-12-29", v.to_string());
    }
    {
        dv.from_date(2003, 12, 29);
        auto v = dv.add<TimeUnit::MONTH>(13);
        ASSERT_EQ("2005-01-29", v.to_string());
    }
    {
        dv.from_date(2003, 12, 31);
        auto v = dv.add<TimeUnit::MONTH>(1);
        ASSERT_EQ("2004-01-31", v.to_string());
    }
    {
        dv.from_date(2004, 3, 31);
        auto v = dv.add<TimeUnit::MONTH>(-3);
        ASSERT_EQ("2003-12-31", v.to_string());
    }
}

// An offset that leaves [0000-01-01, 9999-12-31] must give an invalid date (NULL in SQL), never a
// wrapped date that happens to fall back inside the range.
TEST(DateValueTest, add_out_of_range) {
    const DateValue base = DateValue::create(2020, 1, 1);
    // These used to come back as valid dates: the month count had no upper bound (from_date() then
    // overflowed on a year past 9999), and 7 * 613566757 wrapped to +3 days in 32 bits.
    ASSERT_FALSE(base.add<TimeUnit::MONTH>(141206412).is_valid());
    ASSERT_FALSE(base.add<TimeUnit::QUARTER>(47068804).is_valid());
    ASSERT_FALSE(base.add<TimeUnit::WEEK>(613566757).is_valid());
    for (int count : {std::numeric_limits<int>::max(), std::numeric_limits<int>::min()}) {
        ASSERT_FALSE(base.add<TimeUnit::DAY>(count).is_valid()) << count;
        ASSERT_FALSE(base.add<TimeUnit::WEEK>(count).is_valid()) << count;
        ASSERT_FALSE(base.add<TimeUnit::MONTH>(count).is_valid()) << count;
        ASSERT_FALSE(base.add<TimeUnit::QUARTER>(count).is_valid()) << count;
        ASSERT_FALSE(base.add<TimeUnit::YEAR>(count).is_valid()) << count;
    }

    // Both sides of the upper and lower bounds.
    ASSERT_EQ("9999-12-31", DateValue::create(9999, 1, 31).add<TimeUnit::MONTH>(11).to_string());
    ASSERT_EQ("9999-12-01", DateValue::create(9999, 12, 1).add<TimeUnit::MONTH>(0).to_string());
    ASSERT_FALSE(DateValue::create(9999, 12, 1).add<TimeUnit::MONTH>(1).is_valid());
    ASSERT_FALSE(DateValue::create(9999, 12, 31).add<TimeUnit::DAY>(1).is_valid());
    ASSERT_FALSE(DateValue::create(9999, 12, 31).add<TimeUnit::WEEK>(1).is_valid());
    ASSERT_EQ("0000-01-01", DateValue::create(0, 12, 1).add<TimeUnit::MONTH>(-11).to_string());
    ASSERT_FALSE(DateValue::create(0, 1, 1).add<TimeUnit::MONTH>(-1).is_valid());
    ASSERT_FALSE(DateValue::create(0, 1, 1).add<TimeUnit::DAY>(-1).is_valid());
}

TEST(DateValueTest, cast) {
    DateValue dv;
    dv.from_date(2004, 3, 31);
    auto v = (TimestampValue)dv;
    ASSERT_EQ("2004-03-31 00:00:00", v.to_string());
}

TEST(DateValueTest, weekday) {
    DateValue dv;
    dv.from_date(2020, 5, 31);
    ASSERT_EQ(0, dv.weekday()); // Sunday
    dv.from_date(2020, 6, 1);
    ASSERT_EQ(1, dv.weekday()); // Monday
    dv.from_date(2020, 6, 2);
    ASSERT_EQ(2, dv.weekday()); // Tuesday
    dv.from_date(2020, 6, 3);
    ASSERT_EQ(3, dv.weekday()); // Wednesday
    dv.from_date(2020, 6, 4);
    ASSERT_EQ(4, dv.weekday()); // Thursday
    dv.from_date(2020, 6, 5);
    ASSERT_EQ(5, dv.weekday()); // Friday
    dv.from_date(2020, 6, 6);
    ASSERT_EQ(6, dv.weekday()); // Saturday
    dv.from_date(2020, 6, 7);
    ASSERT_EQ(0, dv.weekday()); // Sunday
}

// The vectorized function framework evaluates the data column of a NullableColumn as a whole, so
// DateValue methods are fed the arbitrary payload sitting under the null flags as well. weekday()
// must stay inside [0, 6] for any julian value, otherwise trunc_to_week() reads out of bounds.
TEST(DateValueTest, weekday_out_of_range_julian) {
    for (int32_t julian : {std::numeric_limits<int32_t>::min(), -100000000, -8, -7, -6, -5, -4, -3, -2, -1, 0,
                           std::numeric_limits<int32_t>::max()}) {
        DateValue dv{julian};
        int weekday = dv.weekday();
        ASSERT_GE(weekday, 0) << "julian=" << julian;
        ASSERT_LE(weekday, 6) << "julian=" << julian;

        // must not read out of bounds of the day-of-week table
        dv.trunc_to_week();
    }
}

TEST(DateValueTest, test_trunc_to_month) {
    for (DateValue date = DateValue::MIN_DATE_VALUE; date <= DateValue::MAX_DATE_VALUE; date._julian++) {
        DateValue res_date = date;
        res_date.trunc_to_month();

        int year0, month0, day0;
        date::to_date_with_cache(date.julian(), &year0, &month0, &day0);
        int year1, month1, day1;
        date::to_date_with_cache(res_date.julian(), &year1, &month1, &day1);

        ASSERT_EQ(year0, year1);
        ASSERT_EQ(month0, month1);
        ASSERT_EQ(1, day1);
    }
}

TEST(DateValueTest, test_trunc_to_quarter) {
    static int month_to_quarter[13] = {0, 1, 1, 1, 4, 4, 4, 7, 7, 7, 10, 10, 10};

    for (DateValue date = DateValue::MIN_DATE_VALUE; date <= DateValue::MAX_DATE_VALUE; date._julian++) {
        DateValue res_date = date;
        res_date.trunc_to_quarter();

        int year0, month0, day0;
        date::to_date_with_cache(date.julian(), &year0, &month0, &day0);
        int year1, month1, day1;
        date::to_date_with_cache(res_date.julian(), &year1, &month1, &day1);

        ASSERT_EQ(year0, year1);
        ASSERT_EQ(month_to_quarter[month0], month1);
        ASSERT_EQ(1, day1);
    }
}

TEST(DateValueTest, to_string_buffer) {
    DateValue dv;
    dv.from_date(2020, 2, 3);

    // Buffer exactly the required size: writes 10 chars, no null terminator.
    char buf[16];
    std::memset(buf, '#', sizeof(buf));
    int len = dv.to_string(buf, 10);
    ASSERT_EQ(10, len);
    ASSERT_EQ(std::string("2020-02-03"), std::string(buf, len));
    // Bytes beyond the written range must be untouched.
    ASSERT_EQ('#', buf[10]);

    // Larger buffer still writes exactly 10 chars.
    std::memset(buf, '#', sizeof(buf));
    len = dv.to_string(buf, sizeof(buf));
    ASSERT_EQ(10, len);
    ASSERT_EQ(std::string("2020-02-03"), std::string(buf, len));
    ASSERT_EQ('#', buf[10]);

    // Single-digit month/day are zero-padded.
    dv.from_date(1, 1, 1);
    len = dv.to_string(buf, 10);
    ASSERT_EQ(10, len);
    ASSERT_EQ(std::string("0001-01-01"), std::string(buf, len));

    dv.from_date(9999, 12, 31);
    len = dv.to_string(buf, 10);
    ASSERT_EQ(10, len);
    ASSERT_EQ(std::string("9999-12-31"), std::string(buf, len));

    // Matches the std::string overload.
    dv.from_date(2020, 2, 3);
    len = dv.to_string(buf, 10);
    ASSERT_EQ(std::string(buf, len), dv.to_string());

    // Undersized buffer returns -1 and does not write.
    std::memset(buf, '#', sizeof(buf));
    ASSERT_EQ(-1, dv.to_string(buf, 9));
    ASSERT_EQ('#', buf[0]);
    ASSERT_EQ(-1, dv.to_string(buf, 0));
    ASSERT_EQ('#', buf[0]);

    ASSERT_EQ(10, DateValue::max_string_length());
}

// The inline "YYYY-MM-DD" path of from_string() must decide exactly as the general parser does.
TEST(DateValueTest, from_string_fast_path_matches_general) {
    auto expect_same = [](const std::string& str) {
        DateValue fast{0};
        DateValue general{0};
        bool fast_ok = fast.from_string(str.data(), str.size());
        bool general_ok = general.from_string_general(str.data(), str.size());
        ASSERT_EQ(general_ok, fast_ok) << str;
        if (general_ok) {
            ASSERT_EQ(general._julian, fast._julian) << str;
        }
    };

    // Every day of a leap and a non-leap year, the century years, and year 0, which is_leap() treats as
    // a non-leap year; plus the out-of-range months and days around them.
    char buf[16];
    for (int year : {0, 1, 4, 99, 100, 1582, 1900, 1970, 2000, 2023, 2024, 2100, 2400, 9999}) {
        for (int month = 0; month <= 13; ++month) {
            for (int day = 0; day <= 32; ++day) {
                snprintf(buf, sizeof(buf), "%04d-%02d-%02d", year, month, day);
                expect_same(buf);
                // Every valid date of this shape takes the fast path.
                JulianDate julian;
                ASSERT_EQ(date::check(year, month, day), DateValue::parse_ten_byte_date(buf, &julian)) << buf;
            }
        }
    }

    // Other separators, a digit or a non-digit in the wrong place at each position, and other lengths.
    const std::string base = "2024-02-29";
    for (char sep : {'/', '.', ' ', 'x', '\0', static_cast<char>(0x80), static_cast<char>(0xff)}) {
        std::string str = base;
        str[4] = sep;
        str[7] = sep;
        expect_same(str);
    }
    for (size_t pos = 0; pos < base.size(); ++pos) {
        for (char c : {'0', '9', '-', ' ', '/', ':', 'a', static_cast<char>(0x80)}) {
            std::string str = base;
            str[pos] = c;
            expect_same(str);
        }
    }
    for (const char* str : {"", "2024-2-29", " 2024-02-29", "2024-02-29 ", "2024-02-29T", "2024-02-29 01:02:03",
                            "20240229", "24-02-29", "2024-02-2", "2024-002-29"}) {
        expect_same(str);
    }
}

} // namespace starrocks
