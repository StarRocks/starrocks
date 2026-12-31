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
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <utility>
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

namespace {

void append_be32(std::string* out, int32_t v) {
    for (int shift = 24; shift >= 0; shift -= 8) {
        out->push_back(static_cast<char>((static_cast<uint32_t>(v) >> shift) & 0xff));
    }
}

void append_be64(std::string* out, int64_t v) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        out->push_back(static_cast<char>((static_cast<uint64_t>(v) >> shift) & 0xff));
    }
}

void append_tzif_header(std::string* out, int32_t timecnt, int32_t typecnt, int32_t charcnt) {
    out->append("TZif2");
    out->append(15, '\0');
    // isutcnt, isstdcnt, leapcnt
    append_be32(out, 0);
    append_be32(out, 0);
    append_be32(out, 0);
    append_be32(out, timecnt);
    append_be32(out, typecnt);
    append_be32(out, charcnt);
}

// A TZif file shaped like the Africa/Casablanca zone of older tzdata releases (2025b, for example): the last two
// transitions go to +00 for Ramadan and back to +01 (marked DST), and the POSIX footer describes
// +01 as DST all year. cctz before 2.4 cannot extend this footer and fails to load the zone.
std::string all_year_dst_tzif() {
    std::string data;
    // Version 1 block, which readers of version 2 files skip.
    append_tzif_header(&data, 0, 1, 4);
    append_be32(&data, 0);
    data.push_back(0);
    data.push_back(0);
    data.append("+00", 4);

    // Version 2 block.
    append_tzif_header(&data, 2, 2, 8);
    append_be64(&data, 3699828000); // 2087-03-30 02:00:00 UTC, to +00
    append_be64(&data, 3703456800); // 2087-05-11 02:00:00 UTC, to +01 DST
    data.push_back(0);
    data.push_back(1);
    // Type 0: +00, not DST, abbreviation at 0.
    append_be32(&data, 0);
    data.push_back(0);
    data.push_back(0);
    // Type 1: +01, DST, abbreviation at 4.
    append_be32(&data, 3600);
    data.push_back(1);
    data.push_back(4);
    data.append("+00", 4);
    data.append("+01", 4);
    data.append("\n<+00>0<+01>,0/0,J365/25\n");
    return data;
}

int64_t utc_offset_at(const cctz::time_zone& ctz, int64_t unix_seconds) {
    return ctz.lookup(std::chrono::system_clock::from_time_t(unix_seconds)).offset;
}

} // namespace

TEST(TimezoneUtilTest, load_zone_with_all_year_dst_rule) {
    const auto dir =
            std::filesystem::temp_directory_path() / ("starrocks_timezone_utils_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(dir);
    const auto path = dir / "all_year_dst";
    {
        const std::string data = all_year_dst_tzif();
        std::ofstream out(path, std::ios::binary);
        out.write(data.data(), data.size());
        ASSERT_TRUE(out.good());
    }

    cctz::time_zone ctz;
    const bool ok = TimezoneUtils::find_cctz_time_zone(path.string(), ctz);
    std::filesystem::remove_all(dir);
    ASSERT_TRUE(ok);

    EXPECT_EQ(0, utc_offset_at(ctz, 3701894400));    // 2087-04-23 00:00:00 UTC, during the +00 period
    EXPECT_EQ(3600, utc_offset_at(ctz, 3705004800)); // 2087-05-29 00:00:00 UTC
    // Later instants come from the all-year DST rule.
    EXPECT_EQ(3600, utc_offset_at(ctz, 3723753600)); // 2088-01-01 00:00:00 UTC
    EXPECT_EQ(3600, utc_offset_at(ctz, 3743193600)); // 2088-08-13 00:00:00 UTC
    EXPECT_EQ(3600, utc_offset_at(ctz, 4118342400)); // 2100-07-04 00:00:00 UTC
}

} // namespace starrocks
