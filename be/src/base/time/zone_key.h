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

#include "cctz/time_zone.h"

namespace starrocks {

// A ZoneKey is the stable 16-bit id of a time zone, the zone part of a TIMESTAMP WITH TIME ZONE value.
// FE and BE share the same keys (gensrc/script/zone_index.txt, see the rules there):
//   * 0 is UTC;
//   * 1 to 1681 are fixed offsets from -14:00 to +14:00, key = 841 + offset minutes (+00:00 is key 0);
//   * keys from 2048 are IANA region ids such as America/New_York.
using ZoneKey = int16_t;

class ZoneKeys {
public:
    static constexpr ZoneKey UTC_KEY = 0;
    static constexpr int MAX_OFFSET_MINUTES = 14 * 60;
    static constexpr ZoneKey FIRST_REGION_KEY = 2048;

    // Resolves a zone name to its key. Accepts, case-insensitively:
    //   * a region id such as "America/New_York";
    //   * UTC and its equivalents ("UTC", "Etc/UTC", "GMT", "Z", "Zulu", ...);
    //   * an alias of a region id ("CST" is Asia/Shanghai, as in StarRocks session time zones);
    //   * a fixed offset "+h", "+hh", "+hhmm" or "+hh:mm" (or with "-"), optionally after "UTC", "GMT" or "UT",
    //     from -14:00 to +14:00.
    // Returns false if the name is none of these.
    static bool from_string(std::string_view name, ZoneKey* key);

    // Key of a fixed offset in minutes. Returns false if the offset is outside -14:00 to +14:00.
    static bool from_offset_minutes(int offset_minutes, ZoneKey* key);

    static bool is_valid(ZoneKey key);

    // True for UTC and the fixed-offset keys, whose offset never changes. Implies is_valid(key).
    static bool is_fixed_offset(ZoneKey key);

    // Offset in minutes of a fixed-offset key (0 for UTC). Requires is_fixed_offset(key).
    static int offset_minutes(ZoneKey key);

    // Canonical name of a key: "UTC", an offset such as "+05:30" or "-08:00", or the region id.
    // Empty for an invalid key.
    static std::string to_string(ZoneKey key);

    // The cctz zone of a valid key. Region zones are loaded once and cached. Returns false if the region
    // is not in this host's time zone database.
    static bool to_cctz(ZoneKey key, cctz::time_zone* tz);

    // Number of region keys, including retired ones.
    static int num_region_keys();
};

} // namespace starrocks
