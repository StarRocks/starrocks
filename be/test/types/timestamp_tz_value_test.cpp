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

#include "types/timestamp_tz_value.h"

#include <gtest/gtest.h>

#include <unordered_set>

namespace starrocks {

namespace {

ZoneKey zone(std::string_view name) {
    ZoneKey key = -1;
    EXPECT_TRUE(ZoneKeys::from_string(name, &key)) << name;
    return key;
}

TimestampTzValue parse(std::string_view text, std::string_view default_zone = "UTC") {
    TimestampTzValue v;
    EXPECT_TRUE(TimestampTzValue::from_string(text, zone(default_zone), &v)) << text;
    return v;
}

int64_t utc_micros(int year, int month, int day, int hour, int minute, int second, int usec = 0) {
    return TimestampValue::create(year, month, day, hour, minute, second, usec).to_unix_microsecond();
}

TimestampValue local_of(const TimestampTzValue& v) {
    TimestampValue local;
    EXPECT_TRUE(v.to_local(&local));
    return local;
}

} // namespace

TEST(TimestampTzValueTest, layout) {
    EXPECT_EQ(16u, sizeof(TimestampTzValue));
    TimestampTzValue v = TimestampTzValue::create(123, zone("Asia/Tokyo"));
    EXPECT_EQ(0, v.reserved0);
    EXPECT_EQ(0, v.reserved1);
}

TEST(TimestampTzValueTest, from_string_with_zone) {
    TimestampTzValue v = parse("2024-08-19 14:36:41 America/Bogota");
    EXPECT_EQ(utc_micros(2024, 8, 19, 19, 36, 41), v.utc_micros);
    EXPECT_EQ(zone("America/Bogota"), v.zone_key);
    EXPECT_EQ("2024-08-19 14:36:41 America/Bogota", v.to_string());

    v = parse("2024-08-19 14:36:41.123 +05:30");
    EXPECT_EQ(utc_micros(2024, 8, 19, 9, 6, 41, 123000), v.utc_micros);
    EXPECT_EQ("2024-08-19 14:36:41.123000 +05:30", v.to_string());
    EXPECT_EQ("2024-08-19 14:36:41.123 +05:30", v.to_string(3));
    EXPECT_EQ("2024-08-19 14:36:41 +05:30", v.to_string(0));

    // Attached offsets and Z.
    EXPECT_EQ(utc_micros(2024, 8, 19, 22, 36, 41, 500000), parse("2024-08-19T14:36:41.5-08:00").utc_micros);
    EXPECT_EQ(utc_micros(2024, 8, 19, 14, 36, 41), parse("2024-08-19 14:36:41Z").utc_micros);
    EXPECT_EQ(ZoneKeys::UTC_KEY, parse("2024-08-19 14:36:41Z").zone_key);

    // A date with a zone is midnight in that zone.
    v = parse("2014-09-17 Europe/Berlin");
    EXPECT_EQ(utc_micros(2014, 9, 16, 22, 0, 0), v.utc_micros);
    EXPECT_EQ("2014-09-17 00:00:00 Europe/Berlin", v.to_string());
    EXPECT_EQ(utc_micros(2014, 9, 16, 22, 0, 0), parse("2014-09-17+02:00").utc_micros);
    EXPECT_EQ(utc_micros(2014, 9, 17, 0, 0, 0), parse("2014-09-17Z").utc_micros);
    EXPECT_EQ(utc_micros(2014, 9, 17, 8, 0, 0), parse("2014-09-17-08:00").utc_micros);
    // Compact forms.
    EXPECT_EQ(utc_micros(2026, 11, 18, 12, 0, 0), parse("20261118120000Z").utc_micros);
    EXPECT_EQ(utc_micros(2026, 11, 18, 6, 30, 0), parse("20261118120000+05:30").utc_micros);

    // Zone names are case-insensitive and printed canonically.
    EXPECT_EQ("2024-08-19 14:36:41 Asia/Tokyo", parse("2024-08-19 14:36:41 ASIA/TOKYO").to_string());
    EXPECT_EQ("2024-08-19 14:36:41 UTC", parse("2024-08-19 14:36:41 Etc/UTC").to_string());
}

TEST(TimestampTzValueTest, from_string_without_zone) {
    TimestampTzValue v = parse("2024-08-19 14:36:41", "Asia/Tokyo");
    EXPECT_EQ(utc_micros(2024, 8, 19, 5, 36, 41), v.utc_micros);
    EXPECT_EQ(zone("Asia/Tokyo"), v.zone_key);
    // A date alone; its '-' are not an offset.
    v = parse("2024-08-19", "-08:00");
    EXPECT_EQ(utc_micros(2024, 8, 19, 8, 0, 0), v.utc_micros);
    EXPECT_EQ(zone("-08:00"), v.zone_key);
}

TEST(TimestampTzValueTest, from_string_invalid) {
    TimestampTzValue v;
    for (std::string_view bad : {"", "  ", "2024-08-19 14:36:41 Mars/Olympus", "2024-13-01 00:00:00 UTC",
                                 "2024-08-19 25:00:00 UTC", "UTC", "2024-08-19 14:36:41 +15:00", "not a timestamp"}) {
        EXPECT_FALSE(TimestampTzValue::from_string(bad, ZoneKeys::UTC_KEY, &v)) << bad;
    }
    // A wall clock skipped by the DST spring-forward transition does not exist.
    EXPECT_FALSE(TimestampTzValue::from_string("2026-03-08 02:30:00 America/New_York", ZoneKeys::UTC_KEY, &v));
    EXPECT_FALSE(TimestampTzValue::from_string("2026-03-08 02:30:00", zone("America/New_York"), &v));
}

TEST(TimestampTzValueTest, dst_fall_back_takes_earlier_instant) {
    // 01:30 happens twice in New York on 2026-11-01: at -04:00 (05:30Z) and at -05:00 (06:30Z).
    TimestampTzValue v = parse("2026-11-01 01:30:00 America/New_York");
    EXPECT_EQ(utc_micros(2026, 11, 1, 5, 30, 0), v.utc_micros);

    // Both instants print as the same wall clock but stay distinct values.
    TimestampTzValue later = TimestampTzValue::create(utc_micros(2026, 11, 1, 6, 30, 0), zone("America/New_York"));
    EXPECT_EQ(v.to_string(), later.to_string());
    EXPECT_NE(v, later);
    EXPECT_LT(v, later);

    // Berlin, 2026-10-25: 02:15 at +02:00 is 00:15Z.
    EXPECT_EQ(utc_micros(2026, 10, 25, 0, 15, 0), parse("2026-10-25 02:15:00 Europe/Berlin").utc_micros);
}

TEST(TimestampTzValueTest, equality_uses_only_the_instant) {
    TimestampTzValue utc = parse("2024-08-19 14:36:41 UTC");
    TimestampTzValue bogota = parse("2024-08-19 09:36:41 America/Bogota");
    EXPECT_EQ(utc, bogota);
    EXPECT_FALSE(utc.identical(bogota));
    EXPECT_TRUE(utc.identical(parse("2024-08-19 14:36:41 GMT")));
    EXPECT_EQ(std::hash<TimestampTzValue>()(utc), std::hash<TimestampTzValue>()(bogota));

    std::unordered_set<TimestampTzValue> set{utc, bogota, parse("2024-08-19 23:36:41 Asia/Tokyo")};
    EXPECT_EQ(1u, set.size());

    TimestampTzValue earlier = parse("2024-08-19 14:36:41 Asia/Tokyo");
    EXPECT_LT(earlier, utc);
    EXPECT_LE(earlier, utc);
    EXPECT_GT(utc, earlier);
    EXPECT_GE(utc, bogota);
}

TEST(TimestampTzValueTest, to_local) {
    TimestampTzValue v = parse("2024-08-19 01:36:41 Asia/Tokyo");
    EXPECT_EQ(TimestampValue::create(2024, 8, 19, 1, 36, 41), local_of(v));

    TimestampValue local;
    ASSERT_TRUE(v.to_local(cctz::utc_time_zone(), &local));
    EXPECT_EQ(TimestampValue::create(2024, 8, 18, 16, 36, 41), local);
    cctz::time_zone new_york;
    ASSERT_TRUE(ZoneKeys::to_cctz(zone("America/New_York"), &new_york));
    ASSERT_TRUE(v.to_local(new_york, &local));
    EXPECT_EQ(TimestampValue::create(2024, 8, 18, 12, 36, 41), local);

    // Instants before 1970 and fractional seconds.
    v = parse("1969-12-31 23:59:59.999999 UTC");
    EXPECT_EQ(-1, v.utc_micros);
    EXPECT_EQ(TimestampValue::create(1969, 12, 31, 23, 59, 59, 999999), local_of(v));
}

TEST(TimestampTzValueTest, round_trip_from_local) {
    for (std::string_view name : {"UTC", "+05:45", "-09:30", "America/New_York", "Europe/Berlin", "Asia/Kolkata",
                                  "Australia/Lord_Howe", "Pacific/Chatham"}) {
        const ZoneKey key = zone(name);
        for (const TimestampValue& local :
             {TimestampValue::create(1900, 1, 1, 0, 0, 0), TimestampValue::create(1970, 1, 1, 0, 0, 0),
              TimestampValue::create(2000, 2, 29, 12, 34, 56, 789012), TimestampValue::create(2026, 7, 1, 23, 59, 59),
              TimestampValue::create(9999, 12, 31, 0, 0, 0)}) {
            TimestampTzValue v;
            ASSERT_TRUE(TimestampTzValue::from_local(local, key, &v)) << name << " " << local.to_string();
            EXPECT_EQ(local, local_of(v)) << name << " " << local.to_string();
            EXPECT_TRUE(v.is_valid());
            TimestampTzValue reparsed;
            ASSERT_TRUE(TimestampTzValue::from_string(v.to_string(), ZoneKeys::UTC_KEY, &reparsed)) << v.to_string();
            EXPECT_TRUE(v.identical(reparsed)) << v.to_string();
        }
    }
}

TEST(TimestampTzValueTest, invalid_values) {
    EXPECT_FALSE(TimestampTzValue::create(0, -1).is_valid());
    EXPECT_FALSE(TimestampTzValue::create(0, ZoneKeys::MAX_OFFSET_MINUTES + 1).is_valid());
    EXPECT_EQ("", TimestampTzValue::create(0, -1).to_string());
    // Far outside years 1 to 9999.
    EXPECT_FALSE(TimestampTzValue::create(INT64_MAX, ZoneKeys::UTC_KEY).is_valid());
    EXPECT_FALSE(TimestampTzValue::create(INT64_MIN, ZoneKeys::UTC_KEY).is_valid());
    // Wall clocks at the ends of the DATETIME range are valid even when the instant is outside it in UTC.
    for (const auto& [local, name] : {std::pair{TimestampValue::create(1, 1, 1, 0, 0, 0), "+14:00"},
                                      std::pair{TimestampValue::create(9999, 12, 31, 23, 59, 59, 999999), "-14:00"}}) {
        TimestampTzValue v;
        ASSERT_TRUE(TimestampTzValue::from_local(local, zone(name), &v)) << name;
        EXPECT_TRUE(v.is_valid()) << name;
        EXPECT_EQ(local, local_of(v)) << name;
        EXPECT_FALSE(v.to_string().empty()) << name;
    }
    // Year 0 is a valid DATETIME, so it is a valid wall clock too.
    TimestampTzValue year_zero = parse("0000-01-01 00:00:00 UTC");
    EXPECT_TRUE(year_zero.is_valid());
    EXPECT_EQ("0000-01-01 00:00:00 UTC", year_zero.to_string());
    EXPECT_TRUE(parse("0000-01-01 00:00:00 +14:00").is_valid());
    // 9999-12-31 23:00 UTC is 10000-01-01 in Tokyo.
    EXPECT_FALSE(TimestampTzValue::create(utc_micros(9999, 12, 31, 23, 0, 0), zone("Asia/Tokyo")).is_valid());
    EXPECT_TRUE(TimestampTzValue::create(utc_micros(9999, 12, 31, 23, 0, 0), ZoneKeys::UTC_KEY).is_valid());
}

} // namespace starrocks
