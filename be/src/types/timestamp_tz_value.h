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

#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "base/time/zone_key.h"
#include "types/timestamp_value.h"

namespace starrocks {

// The value of a TIMESTAMP WITH TIME ZONE: an instant and the time zone it is shown in.
//
// The instant is microseconds since 1970-01-01 00:00:00 UTC. The zone is a ZoneKey (UTC, a fixed offset or a
// region id). As in Trino, equality, ordering and hashing use only the instant:
// 2024-08-19 14:36:41 UTC == 2024-08-19 09:36:41 America/Bogota. Use identical() to also compare the zone.
//
// A value is valid if its zone key is valid and its wall clock in that zone is a valid DATETIME.
struct TimestampTzValue {
    int64_t utc_micros = 0;
    ZoneKey zone_key = ZoneKeys::UTC_KEY;
    // Padding, always zero so that equal values have equal bytes.
    int16_t reserved0 = 0;
    int32_t reserved1 = 0;

    static TimestampTzValue create(int64_t utc_micros, ZoneKey zone_key) {
        TimestampTzValue v;
        v.utc_micros = utc_micros;
        v.zone_key = zone_key;
        return v;
    }

    // The instant whose wall clock in zone_key is `local`. Fails if the zone is unknown or the wall clock does
    // not exist in the zone (skipped by a DST transition). An ambiguous wall clock (repeated by a DST
    // transition) takes the earlier instant, i.e. the offset before the transition, as Trino does.
    static bool from_local(const TimestampValue& local, ZoneKey zone_key, TimestampTzValue* out);

    // Parses "<datetime> <zone>", where <datetime> is any form TimestampValue::from_string accepts and <zone>
    // is any name ZoneKeys::from_string accepts. The space may be left out before an offset or "Z", e.g.
    // "2024-08-19T14:36:41.5-08:00". Without a zone, the wall clock is taken in default_zone.
    static bool from_string(std::string_view text, ZoneKey default_zone, TimestampTzValue* out);

    // The wall clock of the instant in its own zone. Fails if the zone is unknown or the wall clock is not a
    // valid DATETIME.
    bool to_local(TimestampValue* out) const;

    // The wall clock of the instant in `tz`, e.g. the session time zone. Fails if it is not a valid DATETIME.
    bool to_local(const cctz::time_zone& tz, TimestampValue* out) const;

    // "yyyy-MM-dd HH:mm:ss[.ffffff] <zone>", the wall clock in its own zone and the zone's canonical name.
    // scale < 0 prints the microseconds only when they are not zero, like DATETIME; scale 0 to 6 prints
    // exactly that many fractional digits, truncating. Returns an empty string for an invalid value.
    std::string to_string(int scale = -1) const;

    bool is_valid() const;

    // Same instant and same zone.
    bool identical(const TimestampTzValue& other) const {
        return utc_micros == other.utc_micros && zone_key == other.zone_key;
    }

    bool operator==(const TimestampTzValue& other) const { return utc_micros == other.utc_micros; }
    bool operator!=(const TimestampTzValue& other) const { return utc_micros != other.utc_micros; }
    bool operator<(const TimestampTzValue& other) const { return utc_micros < other.utc_micros; }
    bool operator<=(const TimestampTzValue& other) const { return utc_micros <= other.utc_micros; }
    bool operator>(const TimestampTzValue& other) const { return utc_micros > other.utc_micros; }
    bool operator>=(const TimestampTzValue& other) const { return utc_micros >= other.utc_micros; }
};

static_assert(sizeof(TimestampTzValue) == 16, "TimestampTzValue must be 16 bytes");

std::ostream& operator<<(std::ostream& os, const TimestampTzValue& value);

} // namespace starrocks

namespace std {
// Hashes only the instant, consistent with operator==.
template <>
struct hash<starrocks::TimestampTzValue> {
    size_t operator()(const starrocks::TimestampTzValue& v) const { return std::hash<int64_t>()(v.utc_micros); }
};
} // namespace std
