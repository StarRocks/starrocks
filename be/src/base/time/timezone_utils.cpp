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
//   https://github.com/apache/incubator-doris/blob/master/be/src/util/timezone_utils.cpp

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
//

#include "base/time/timezone_utils.h"

#include <cctz/time_zone.h>

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "base/logging.h"
#include "base/phmap/phmap.h"

namespace starrocks {

const std::string TimezoneUtils::default_time_zone = "+08:00";

static phmap::flat_hash_map<std::string_view, cctz::time_zone> _s_cached_timezone;
static phmap::flat_hash_map<std::pair<std::string_view, std::string_view>, int64_t> _s_cached_offsets;

cctz::time_zone TimezoneUtils::local_time_zone() {
    return cctz::local_time_zone();
}

void TimezoneUtils::init_time_zones() {
    // timezone cache list
    // We cannot add a time zone to the cache that contains both daylight saving time and winter time
    static std::vector<std::string> timezones = {
#include "base/time/timezone_data/timezone.dat"
    };
    for (const auto& timezone : timezones) {
        cctz::time_zone ctz;
        if (cctz::load_time_zone(timezone, &ctz)) {
            _s_cached_timezone.emplace(timezone, ctz);
        } else {
            VLOG(1) << "not found timezone:" << timezone;
        }
    }
    auto civil = cctz::civil_second(2021, 12, 1, 8, 30, 1);
    for (const auto& [timezone1, _] : _s_cached_timezone) {
        for (const auto& [timezone2, _] : _s_cached_timezone) {
            const auto tp1 = cctz::convert(civil, _s_cached_timezone[timezone1]);
            const auto tp2 = cctz::convert(civil, _s_cached_timezone[timezone2]);
            std::pair<std::string_view, std::string_view> key = {timezone1, timezone2};
            _s_cached_offsets[key] = tp1.time_since_epoch().count() - tp2.time_since_epoch().count();
        }
    }

    // other cached timezone
    // only cache CCTZ, won't caculate offsets
    static std::vector<std::string> other_timezones = {
#include "base/time/timezone_data/othertimezone.dat"
    };
    for (const auto& timezone : other_timezones) {
        cctz::time_zone ctz;
        if (cctz::load_time_zone(timezone, &ctz)) {
            _s_cached_timezone.emplace(timezone, ctz);
        } else {
            VLOG(1) << "not found timezone:" << timezone;
        }
    }
}

namespace {
bool is_digit(char c) {
    return c >= '0' && c <= '9';
}
} // namespace

// _match_cctz_time_zone parses a UTC offset: [GMT|UTC](+|-)H[H][:MM], such as +08:00, -8:00, GMT+08:00, UTC-5:30,
// GMT+7 or UTC-12. The minutes can be left out only after the GMT or UTC prefix. GMT+7 is 7 hours ahead of UTC.
bool TimezoneUtils::_match_cctz_time_zone(std::string_view timezone, cctz::time_zone& ctz) {
    std::string_view value = timezone;
    bool prefixed = false;
    if (value.starts_with("GMT") || value.starts_with("UTC")) {
        value.remove_prefix(3);
        prefixed = true;
    }
    if (value.empty() || (value[0] != '+' && value[0] != '-')) {
        return false;
    }
    bool positive = (value[0] == '+');
    value.remove_prefix(1);

    // one or two digits of hours
    size_t hour_digits = 0;
    while (hour_digits < value.size() && hour_digits < 3 && is_digit(value[hour_digits])) {
        ++hour_digits;
    }
    if (hour_digits == 0 || hour_digits > 2) {
        return false;
    }
    int hour = hour_digits == 1 ? value[0] - '0' : (value[0] - '0') * 10 + (value[1] - '0');
    value.remove_prefix(hour_digits);

    // then :MM, which only GMT+H and UTC+H can leave out
    int minute = 0;
    if (value.empty()) {
        if (!prefixed) {
            return false;
        }
    } else if (value.size() == 3 && value[0] == ':' && is_digit(value[1]) && is_digit(value[2])) {
        minute = (value[1] - '0') * 10 + (value[2] - '0');
    } else {
        return false;
    }

    // timezone offsets around the world extended from -12:00 to +14:00
    if (!positive && hour > 12) {
        return false;
    } else if (positive && hour > 14) {
        return false;
    }
    int offset = hour * 60 * 60 + minute * 60;
    offset *= positive ? 1 : -1;
    ctz = cctz::fixed_time_zone(cctz::seconds(offset));
    return true;
}

bool TimezoneUtils::find_cctz_time_zone(std::string_view timezone, cctz::time_zone& ctz) {
    if (auto iter = _s_cached_timezone.find(timezone); iter != _s_cached_timezone.end()) {
        ctz = iter->second;
        return true;
    } else if (_match_cctz_time_zone(timezone, ctz)) {
        return true;
    } else if (timezone == "CST") {
        // Supports offset and region timezone type, "CST" use here is compatibility purposes.
        ctz = cctz::fixed_time_zone(cctz::seconds(8 * 60 * 60));
        return true;
    } else {
        return cctz::load_time_zone(std::string(timezone), &ctz);
    }
}

bool TimezoneUtils::timezone_offsets(std::string_view src, std::string_view dst, int64_t* offset) {
    if (const auto iter = _s_cached_offsets.find(std::make_pair(src, dst)); iter != _s_cached_offsets.end()) {
        *offset = iter->second;
        return true;
    }
    return false;
}

int64_t TimezoneUtils::to_utc_offset(const cctz::time_zone& ctz) {
    cctz::time_zone utc = cctz::utc_time_zone();
    const std::chrono::time_point<std::chrono::system_clock> tp;
    const cctz::time_zone::absolute_lookup a = ctz.lookup(tp);
    const cctz::time_zone::absolute_lookup b = utc.lookup(tp);
    return a.cs - b.cs;
}

} // namespace starrocks
