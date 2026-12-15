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

#include <cstdio>
#include <ostream>

namespace starrocks {

namespace {

constexpr int64_t kMicrosPerSecond = 1000000;

int64_t floor_div(int64_t a, int64_t b) {
    int64_t q = a / b;
    return (a % b != 0 && (a < 0) != (b < 0)) ? q - 1 : q;
}

std::string_view trim(std::string_view s) {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) {
        s.remove_prefix(1);
    }
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) {
        s.remove_suffix(1);
    }
    return s;
}

bool parse_local(std::string_view text, TimestampValue* local) {
    return !text.empty() && local->from_string(text.data(), text.size()) && local->is_valid();
}

// Splits "<datetime><zone>" where the zone is attached without a space: a trailing "Z", or an offset after the
// time part, as in "2024-08-19T14:36:41.5-08:00", "20261118120000+05:30" or "2014-09-17+02:00".
bool split_attached_zone(std::string_view text, std::string_view* datetime, std::string_view* zone) {
    if (text.size() < 2) {
        return false;
    }
    if (text.back() == 'Z' || text.back() == 'z') {
        *datetime = text.substr(0, text.size() - 1);
        *zone = text.substr(text.size() - 1);
        return true;
    }
    const size_t sign = text.find_last_of("+-");
    if (sign == std::string_view::npos || sign == 0) {
        return false;
    }
    // A '-' of a dashed date is not an offset: "2014-09-17" is not "2014-09" at "-17". So an offset must come
    // after the time separator, or, for a date alone, after the whole "yyyy-MM-dd" or a compact date.
    constexpr size_t kDashedDateLength = 10;
    const size_t time_start = text.find_first_of(" T");
    if (time_start != std::string_view::npos) {
        if (sign <= time_start) {
            return false;
        }
    } else if (sign < kDashedDateLength && text.substr(0, sign).find('-') != std::string_view::npos) {
        return false;
    }
    *datetime = text.substr(0, sign);
    *zone = text.substr(sign);
    return true;
}

// Instants whose wall clock may be a valid DATETIME in some zone: the DATETIME range widened by a day on each
// side, since offsets are less than a day. Bounding them also keeps the offset arithmetic from overflowing.
bool in_civil_range(int64_t seconds) {
    constexpr int64_t kSecondsPerDay = 86400;
    static const int64_t min_seconds =
            TimestampValue::MIN_TIMESTAMP_VALUE.to_unix_microsecond() / kMicrosPerSecond - kSecondsPerDay;
    static const int64_t max_seconds =
            TimestampValue::MAX_TIMESTAMP_VALUE.to_unix_microsecond() / kMicrosPerSecond + kSecondsPerDay;
    return seconds >= min_seconds && seconds <= max_seconds;
}

} // namespace

bool TimestampTzValue::from_local(const TimestampValue& local, ZoneKey zone_key, TimestampTzValue* out) {
    cctz::time_zone tz;
    if (!local.is_valid() || !ZoneKeys::to_cctz(zone_key, &tz)) {
        return false;
    }
    int year, month, day, hour, minute, second, usec;
    local.to_timestamp(&year, &month, &day, &hour, &minute, &second, &usec);
    const auto lookup = tz.lookup(cctz::civil_second(year, month, day, hour, minute, second));
    if (lookup.kind == cctz::time_zone::civil_lookup::SKIPPED) {
        return false;
    }
    // For a repeated wall clock, `pre` uses the offset before the transition: the earlier instant.
    const int64_t seconds = lookup.pre.time_since_epoch().count();
    if (!in_civil_range(seconds)) {
        return false;
    }
    *out = create(seconds * kMicrosPerSecond + usec, zone_key);
    return true;
}

bool TimestampTzValue::from_string(std::string_view text, ZoneKey default_zone, TimestampTzValue* out) {
    text = trim(text);
    TimestampValue local;
    ZoneKey zone_key;
    // "<datetime> <zone>": the zone is the last space-separated token.
    if (const size_t space = text.find_last_of(" \t"); space != std::string_view::npos) {
        if (ZoneKeys::from_string(text.substr(space + 1), &zone_key) &&
            parse_local(trim(text.substr(0, space)), &local)) {
            return from_local(local, zone_key, out);
        }
    }
    std::string_view datetime;
    std::string_view zone;
    if (split_attached_zone(text, &datetime, &zone) && ZoneKeys::from_string(zone, &zone_key) &&
        parse_local(datetime, &local)) {
        return from_local(local, zone_key, out);
    }
    return parse_local(text, &local) && from_local(local, default_zone, out);
}

bool TimestampTzValue::to_local(TimestampValue* out) const {
    cctz::time_zone tz;
    return ZoneKeys::to_cctz(zone_key, &tz) && to_local(tz, out);
}

bool TimestampTzValue::to_local(const cctz::time_zone& tz, TimestampValue* out) const {
    const int64_t seconds = floor_div(utc_micros, kMicrosPerSecond);
    if (!in_civil_range(seconds)) {
        return false;
    }
    const int64_t micros = utc_micros - seconds * kMicrosPerSecond;
    const cctz::time_point<cctz::seconds> tp{cctz::seconds(seconds)};
    out->from_unixtime_with_offset(seconds, micros, tz.lookup(tp).offset);
    return out->is_valid();
}

bool TimestampTzValue::is_valid() const {
    TimestampValue local;
    return ZoneKeys::is_valid(zone_key) && to_local(&local);
}

std::string TimestampTzValue::to_string(int scale) const {
    TimestampValue local;
    if (!to_local(&local)) {
        return {};
    }
    std::string result = local.to_string(true);
    int hour, minute, second, usec;
    local.to_time(&hour, &minute, &second, &usec);
    if (scale < 0) {
        scale = usec == 0 ? 0 : 6;
    } else if (scale > 6) {
        scale = 6;
    }
    if (scale > 0) {
        char fraction[8];
        snprintf(fraction, sizeof(fraction), ".%06d", usec);
        result.append(fraction, 1 + scale);
    }
    result.push_back(' ');
    result.append(ZoneKeys::to_string(zone_key));
    return result;
}

std::ostream& operator<<(std::ostream& os, const TimestampTzValue& value) {
    return os << value.to_string();
}

} // namespace starrocks
