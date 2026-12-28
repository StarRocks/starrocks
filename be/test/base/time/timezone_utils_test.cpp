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

#include "base/time/timezone_utils.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "base/testutil/parallel_test.h"

namespace starrocks {

class TimezoneUtilTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}
};

PARALLEL_TEST(TimezoneUtilTest, utc_to_offset) {
    cctz::time_zone ctz;
    bool ok = TimezoneUtils::find_cctz_time_zone("Asia/Shanghai", ctz);
    EXPECT_TRUE(ok);
    int64_t offset = TimezoneUtils::to_utc_offset(ctz);
    EXPECT_EQ(offset, 28800);

    ok = TimezoneUtils::find_cctz_time_zone("+08:00", ctz);
    EXPECT_TRUE(ok);
    offset = TimezoneUtils::to_utc_offset(ctz);
    EXPECT_EQ(offset, 28800);

    ok = TimezoneUtils::find_cctz_time_zone("-08:00", ctz);
    EXPECT_TRUE(ok);
    offset = TimezoneUtils::to_utc_offset(ctz);
    EXPECT_EQ(offset, -28800);
}

PARALLEL_TEST(TimezoneUtilTest, find_offset_time_zone) {
    // the zone and its offset from UTC in seconds
    std::vector<std::pair<std::string, int64_t>> test_cases{
            {"+08:00", 8 * 3600},
            {"+8:00", 8 * 3600},
            {"-05:30", -(5 * 3600 + 30 * 60)},
            {"GMT+08:00", 8 * 3600},
            {"UTC-5:30", -(5 * 3600 + 30 * 60)},
            {"GMT+7", 7 * 3600},
            {"UTC-12", -12 * 3600},
            {"UTC+14", 14 * 3600},
            {"GMT+0", 0},
            {"UTC+5:45", 5 * 3600 + 45 * 60},
    };
    for (const auto& [zone, offset] : test_cases) {
        cctz::time_zone ctz;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(zone, ctz)) << zone;
        EXPECT_EQ(offset, TimezoneUtils::to_utc_offset(ctz)) << zone;
    }
}

PARALLEL_TEST(TimezoneUtilTest, find_time_zone) {
    std::vector<std::pair<std::string, bool>> test_cases{
            {"Asia/Shanghai", true},
            {"-08:00", true},
            {"GMT+08:00", true},
            {"GMT-08:00", true},
            {"Asia/Shanghaia", false},
            // single-digit hour with minutes
            {"+8:00", true},
            {"-8:00", true},
            {"GMT+8:00", true},
            {"GMT-8:00", true},
            {"UTC+8:00", true},
            {"UTC-5:30", true},
            // hour-only formats without minutes
            {"GMT+7", true},
            {"GMT-12", true},
            {"GMT+1", true},
            {"UTC+7", true},
            {"UTC-12", true},
            {"UTC+14", true},
            // out-of-range should fail
            {"GMT+15", false},
            {"GMT-13", false},
            {"UTC+15", false},
            // malformed offsets
            {"+8", false},
            {"+008:00", false},
            {"+08:0", false},
            {"+08:000", false},
            {"+08-00", false},
            {"++8:00", false},
            {"GMT+", false},
            {"GMT+8:", false},
            {"UTC+:30", false},
            {"gmt+8", false},
            {"GMT 8", false},
    };
    cctz::time_zone ctz;
    for (const auto& test_case : test_cases) {
        EXPECT_EQ(TimezoneUtils::find_cctz_time_zone(test_case.first, ctz), test_case.second) << test_case.first;
    }
}

} // namespace starrocks
