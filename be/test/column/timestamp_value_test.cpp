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

#include <cmath>

#define private public

#include "butil/time.h"
#include "column/fixed_length_column.h"
#include "runtime/time_types.h"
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

TEST(TimestampValueTest, cast) {
    auto v = TimestampValue::create(2004, 2, 29, 23, 30, 30);
    DateValue date = (DateValue)v;
    ASSERT_EQ("2004-02-29", date.to_string());
    ASSERT_EQ(1078012800000, date.to_unixtime());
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

} // namespace starrocks
