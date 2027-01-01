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

#include <cstdio>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace starrocks {

namespace {

// Region ids indexed by key - FIRST_REGION_KEY. nullptr marks a retired key.
constexpr const char* kRegionIds[] = {
#include "gen_cpp/zone_index/region_ids.inc"
};
constexpr int kNumRegionKeys = sizeof(kRegionIds) / sizeof(kRegionIds[0]);
static_assert(ZoneKeys::FIRST_REGION_KEY + kNumRegionKeys - 1 <= INT16_MAX, "zone keys must fit in 16 bits");

// Ids that mean UTC. They have no key of their own and resolve to UTC_KEY, as in Trino.
constexpr const char* kUtcIds[] = {
#include "gen_cpp/zone_index/utc_ids.inc"
};

// {alias, target region id} pairs, e.g. CST is Asia/Shanghai.
constexpr const char* kAliases[][2] = {
#include "gen_cpp/zone_index/aliases.inc"
};

std::string to_lower(std::string_view s) {
    std::string out(s);
    for (char& c : out) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c - 'A' + 'a');
        }
    }
    return out;
}

const std::unordered_map<std::string, ZoneKey>& name_to_key() {
    static const auto* map = [] {
        auto* m = new std::unordered_map<std::string, ZoneKey>();
        for (int i = 0; i < kNumRegionKeys; ++i) {
            if (kRegionIds[i] != nullptr) {
                m->emplace(to_lower(kRegionIds[i]), static_cast<ZoneKey>(ZoneKeys::FIRST_REGION_KEY + i));
            }
        }
        for (const char* id : kUtcIds) {
            m->emplace(to_lower(id), ZoneKeys::UTC_KEY);
        }
        for (const auto& alias : kAliases) {
            m->emplace(to_lower(alias[0]), m->at(to_lower(alias[1])));
        }
        return m;
    }();
    return *map;
}

bool parse_digits(std::string_view s, int* value) {
    if (s.empty()) {
        return false;
    }
    int v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') {
            return false;
        }
        v = v * 10 + (c - '0');
    }
    *value = v;
    return true;
}

// Parses "+h", "+hh", "+hhmm" or "+hh:mm" (or with '-') into minutes.
bool parse_offset(std::string_view s, int* offset_minutes) {
    if (s.size() < 2 || (s[0] != '+' && s[0] != '-')) {
        return false;
    }
    const int sign = s[0] == '-' ? -1 : 1;
    std::string_view rest = s.substr(1);
    std::string_view hours_text;
    std::string_view minutes_text;
    if (rest.size() <= 2) {
        hours_text = rest;
    } else if (rest.size() == 4) {
        hours_text = rest.substr(0, 2);
        minutes_text = rest.substr(2);
    } else if (rest.size() == 5 && rest[2] == ':') {
        hours_text = rest.substr(0, 2);
        minutes_text = rest.substr(3);
    } else {
        return false;
    }
    int hours = 0;
    int minutes = 0;
    if (!parse_digits(hours_text, &hours) || (!minutes_text.empty() && !parse_digits(minutes_text, &minutes))) {
        return false;
    }
    if (minutes >= 60) {
        return false;
    }
    *offset_minutes = sign * (hours * 60 + minutes);
    return true;
}

struct RegionCache {
    std::unique_ptr<std::once_flag[]> once{new std::once_flag[kNumRegionKeys]};
    std::unique_ptr<cctz::time_zone[]> zones{new cctz::time_zone[kNumRegionKeys]};
    std::unique_ptr<bool[]> loaded{new bool[kNumRegionKeys]()};
};

RegionCache& region_cache() {
    static auto* cache = new RegionCache();
    return *cache;
}

} // namespace

bool ZoneKeys::from_offset_minutes(int offset_minutes, ZoneKey* key) {
    if (offset_minutes < -MAX_OFFSET_MINUTES || offset_minutes > MAX_OFFSET_MINUTES) {
        return false;
    }
    *key = offset_minutes == 0 ? UTC_KEY : static_cast<ZoneKey>(MAX_OFFSET_MINUTES + 1 + offset_minutes);
    return true;
}

bool ZoneKeys::from_string(std::string_view name, ZoneKey* key) {
    if (name.empty()) {
        return false;
    }
    if (name[0] == '+' || name[0] == '-') {
        int minutes = 0;
        return parse_offset(name, &minutes) && from_offset_minutes(minutes, key);
    }
    const std::string lower = to_lower(name);
    const auto& map = name_to_key();
    if (auto it = map.find(lower); it != map.end()) {
        *key = it->second;
        return true;
    }
    // "UTC+05:30", "GMT-8", "UT+01".
    for (std::string_view prefix : {std::string_view("utc"), std::string_view("gmt"), std::string_view("ut")}) {
        if (lower.size() > prefix.size() && std::string_view(lower).substr(0, prefix.size()) == prefix &&
            (lower[prefix.size()] == '+' || lower[prefix.size()] == '-')) {
            int minutes = 0;
            return parse_offset(std::string_view(lower).substr(prefix.size()), &minutes) &&
                   from_offset_minutes(minutes, key);
        }
    }
    return false;
}

bool ZoneKeys::is_valid(ZoneKey key) {
    if (is_fixed_offset(key)) {
        return true;
    }
    const int index = key - FIRST_REGION_KEY;
    return index >= 0 && index < kNumRegionKeys && kRegionIds[index] != nullptr;
}

bool ZoneKeys::is_fixed_offset(ZoneKey key) {
    // Key 841 would be +00:00, which is UTC_KEY instead, so it is not a key.
    return key >= UTC_KEY && key <= 2 * MAX_OFFSET_MINUTES + 1 && key != MAX_OFFSET_MINUTES + 1;
}

int ZoneKeys::offset_minutes(ZoneKey key) {
    return key == UTC_KEY ? 0 : key - (MAX_OFFSET_MINUTES + 1);
}

std::string ZoneKeys::to_string(ZoneKey key) {
    if (!is_valid(key)) {
        return {};
    }
    if (key == UTC_KEY) {
        return "UTC";
    }
    if (is_fixed_offset(key)) {
        const int minutes = offset_minutes(key);
        const int abs_minutes = minutes < 0 ? -minutes : minutes;
        char buf[8];
        snprintf(buf, sizeof(buf), "%c%02d:%02d", minutes < 0 ? '-' : '+', abs_minutes / 60, abs_minutes % 60);
        return buf;
    }
    return kRegionIds[key - FIRST_REGION_KEY];
}

bool ZoneKeys::to_cctz(ZoneKey key, cctz::time_zone* tz) {
    if (!is_valid(key)) {
        return false;
    }
    if (is_fixed_offset(key)) {
        *tz = key == UTC_KEY ? cctz::utc_time_zone() : cctz::fixed_time_zone(cctz::seconds(offset_minutes(key) * 60));
        return true;
    }
    const int index = key - FIRST_REGION_KEY;
    RegionCache& cache = region_cache();
    std::call_once(cache.once[index],
                   [&] { cache.loaded[index] = cctz::load_time_zone(kRegionIds[index], &cache.zones[index]); });
    if (!cache.loaded[index]) {
        return false;
    }
    *tz = cache.zones[index];
    return true;
}

int ZoneKeys::num_region_keys() {
    return kNumRegionKeys;
}

} // namespace starrocks
