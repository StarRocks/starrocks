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

#include "base/time/zone_key.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "base/testutil/parallel_test.h"

namespace starrocks {

namespace {

ZoneKey key_of(std::string_view name) {
    ZoneKey key = -1;
    EXPECT_TRUE(ZoneKeys::from_string(name, &key)) << name;
    return key;
}

bool resolves(std::string_view name) {
    ZoneKey key;
    return ZoneKeys::from_string(name, &key);
}

} // namespace

PARALLEL_TEST(ZoneKeyTest, utc_equivalents) {
    for (std::string_view name : {"UTC",       "utc",    "Etc/UTC", "Etc/UCT", "UCT",       "Universal", "Zulu",
                                  "Z",         "UT",     "GMT",     "GMT0",    "Etc/GMT",   "Etc/GMT+0", "Etc/GMT-0",
                                  "Greenwich", "+00:00", "-00:00",  "+0",      "UTC+00:00", "GMT-0"}) {
        EXPECT_EQ(ZoneKeys::UTC_KEY, key_of(name)) << name;
    }
    EXPECT_EQ("UTC", ZoneKeys::to_string(ZoneKeys::UTC_KEY));
}

PARALLEL_TEST(ZoneKeyTest, fixed_offsets) {
    EXPECT_EQ(841 + 330, key_of("+05:30"));
    EXPECT_EQ(841 + 330, key_of("+0530"));
    EXPECT_EQ(841 + 330, key_of("UTC+05:30"));
    EXPECT_EQ(841 - 480, key_of("-08:00"));
    EXPECT_EQ(841 - 480, key_of("-8"));
    EXPECT_EQ(841 - 480, key_of("GMT-08"));
    EXPECT_EQ(1, key_of("-14:00"));
    EXPECT_EQ(1681, key_of("+14:00"));

    EXPECT_EQ("+05:30", ZoneKeys::to_string(key_of("+0530")));
    EXPECT_EQ("-08:00", ZoneKeys::to_string(key_of("-8")));
    EXPECT_EQ("-14:00", ZoneKeys::to_string(1));
    EXPECT_EQ("+14:00", ZoneKeys::to_string(1681));

    for (std::string_view bad : {"+14:01", "-15", "+05:60", "+5:30", "+123", "+05:3", "+", "05:30", "UTC+", "UTC+x"}) {
        EXPECT_FALSE(resolves(bad)) << bad;
    }

    for (int minutes = -ZoneKeys::MAX_OFFSET_MINUTES; minutes <= ZoneKeys::MAX_OFFSET_MINUTES; ++minutes) {
        ZoneKey key;
        ASSERT_TRUE(ZoneKeys::from_offset_minutes(minutes, &key));
        ASSERT_TRUE(ZoneKeys::is_valid(key));
        ASSERT_TRUE(ZoneKeys::is_fixed_offset(key));
        ASSERT_EQ(minutes, ZoneKeys::offset_minutes(key));
        ASSERT_EQ(key, key_of(ZoneKeys::to_string(key)));
    }
    ZoneKey key;
    EXPECT_FALSE(ZoneKeys::from_offset_minutes(ZoneKeys::MAX_OFFSET_MINUTES + 1, &key));
    // +00:00 resolves to UTC, so its slot in the offset range is never a valid key.
    EXPECT_FALSE(ZoneKeys::is_valid(ZoneKeys::MAX_OFFSET_MINUTES + 1));
    EXPECT_FALSE(ZoneKeys::is_fixed_offset(ZoneKeys::MAX_OFFSET_MINUTES + 1));
    EXPECT_EQ("", ZoneKeys::to_string(ZoneKeys::MAX_OFFSET_MINUTES + 1));
    EXPECT_EQ("", ZoneKeys::to_string(-1));
    EXPECT_EQ("", ZoneKeys::to_string(ZoneKeys::FIRST_REGION_KEY + ZoneKeys::num_region_keys()));
}

PARALLEL_TEST(ZoneKeyTest, regions) {
    const ZoneKey new_york = key_of("America/New_York");
    EXPECT_GE(new_york, ZoneKeys::FIRST_REGION_KEY);
    EXPECT_FALSE(ZoneKeys::is_fixed_offset(new_york));
    EXPECT_EQ("America/New_York", ZoneKeys::to_string(new_york));
    EXPECT_EQ(new_york, key_of("AMERICA/NEW_YORK"));
    EXPECT_EQ(new_york, key_of("america/new_york"));
    // IANA Etc/GMT+5 is UTC-05:00. It is a region id, not the offset +05:00.
    EXPECT_NE(key_of("Etc/GMT+5"), key_of("+05:00"));

    for (std::string_view bad : {"", "America/Nowhere", "SystemV/EST5", "America/New_York ", "Mars/Olympus"}) {
        EXPECT_FALSE(resolves(bad)) << bad;
    }
    EXPECT_FALSE(ZoneKeys::is_valid(ZoneKeys::FIRST_REGION_KEY - 1));
    EXPECT_FALSE(ZoneKeys::is_valid(ZoneKeys::FIRST_REGION_KEY + ZoneKeys::num_region_keys()));
    EXPECT_FALSE(ZoneKeys::is_valid(-1));
}

PARALLEL_TEST(ZoneKeyTest, aliases) {
    // CST is Asia/Shanghai, as in StarRocks session time zones (TimeUtils.TIME_ZONE_ALIAS_MAP on FE).
    EXPECT_EQ(key_of("Asia/Shanghai"), key_of("CST"));
    EXPECT_EQ(key_of("Asia/Shanghai"), key_of("cst"));
    EXPECT_EQ("Asia/Shanghai", ZoneKeys::to_string(key_of("CST")));
}

// Keys are persisted, so the keys of existing ids must never change. These are spot checks of the
// first, last and a few common ids of the initial table.
PARALLEL_TEST(ZoneKeyTest, keys_are_stable) {
    EXPECT_EQ(2048, key_of("Africa/Abidjan"));
    EXPECT_EQ("Africa/Abidjan", ZoneKeys::to_string(2048));
    EXPECT_EQ(2621, key_of("WET"));
    EXPECT_EQ(2625, key_of("ROC"));
    EXPECT_EQ("ROC", ZoneKeys::to_string(2625));
}

PARALLEL_TEST(ZoneKeyTest, round_trip_all_region_keys) {
    for (int i = 0; i < ZoneKeys::num_region_keys(); ++i) {
        const auto key = static_cast<ZoneKey>(ZoneKeys::FIRST_REGION_KEY + i);
        if (!ZoneKeys::is_valid(key)) {
            continue;
        }
        ASSERT_EQ(key, key_of(ZoneKeys::to_string(key))) << ZoneKeys::to_string(key);
    }
}

PARALLEL_TEST(ZoneKeyTest, to_cctz) {
    cctz::time_zone tz;
    ASSERT_TRUE(ZoneKeys::to_cctz(ZoneKeys::UTC_KEY, &tz));
    EXPECT_EQ(cctz::utc_time_zone(), tz);

    ASSERT_TRUE(ZoneKeys::to_cctz(key_of("+05:30"), &tz));
    const auto epoch = std::chrono::time_point_cast<cctz::seconds>(std::chrono::system_clock::from_time_t(0));
    EXPECT_EQ(cctz::civil_second(1970, 1, 1, 5, 30, 0), cctz::convert(epoch, tz));

    ASSERT_TRUE(ZoneKeys::to_cctz(key_of("America/New_York"), &tz));
    // 2026-11-01 05:30:00Z and 06:30:00Z are both 01:30 in New York (the DST fall-back hour).
    const auto first = cctz::convert(cctz::civil_second(2026, 11, 1, 5, 30, 0), cctz::utc_time_zone());
    const auto second = cctz::convert(cctz::civil_second(2026, 11, 1, 6, 30, 0), cctz::utc_time_zone());
    EXPECT_EQ(cctz::civil_second(2026, 11, 1, 1, 30, 0), cctz::convert(first, tz));
    EXPECT_EQ(cctz::civil_second(2026, 11, 1, 1, 30, 0), cctz::convert(second, tz));

    EXPECT_FALSE(ZoneKeys::to_cctz(ZoneKeys::MAX_OFFSET_MINUTES + 1, &tz));
    EXPECT_FALSE(ZoneKeys::to_cctz(-1, &tz));
}

// Every zone the BE already caches (timezone.dat) must have a key, and its key must load in cctz.
PARALLEL_TEST(ZoneKeyTest, covers_cached_time_zones) {
    static const std::vector<std::string> cached = {
#include "base/time/timezone_data/timezone.dat"
    };
    for (const auto& name : cached) {
        ZoneKey key;
        ASSERT_TRUE(ZoneKeys::from_string(name, &key)) << name;
        cctz::time_zone tz;
        EXPECT_TRUE(ZoneKeys::to_cctz(key, &tz)) << name;
    }
}

} // namespace starrocks
