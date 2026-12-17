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

#include "storage/index/inverted/builtin/builtin_gin_wildcard.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>

namespace starrocks {

BuiltinGinWildcardPattern::BuiltinGinWildcardPattern(const Slice& pattern) {
    if (pattern.get_size() == 0) {
        return;
    }
    _starts_with_wildcard = pattern[0] == '%';
    _ends_with_wildcard = pattern[pattern.get_size() - 1] == '%';

    // Split '%%key%word%%' into ['key', 'word']: skip a run of '%', then take everything up to the next '%'.
    int64_t left = 0;
    const auto size = static_cast<int64_t>(pattern.get_size());
    while (left < size) {
        while (left < size && pattern[left] == '%') {
            ++left;
        }
        if (left >= size) {
            break;
        }
        int64_t right = pattern.find('%', left);
        if (right == -1) {
            right = size;
        }
        _keywords.emplace_back(pattern.data + left, right - left);
        left = right;
    }
    _searchers.reserve(_keywords.size());
    for (const auto& keyword : _keywords) {
        _searchers.emplace_back(keyword.data(), keyword.size());
    }
}

bool BuiltinGinWildcardPattern::matches(const Slice& term) const {
    // Find each keyword in order, checking the start/end anchors.
    const char* pos = term.data;
    const char* const end = term.data + term.size;
    for (size_t i = 0; i < _keywords.size(); ++i) {
        const Slice keyword(_keywords[i]);

        if (i == _keywords.size() - 1 && !_ends_with_wildcard) {
            // The last keyword must align to the end. Use the last possible position instead of the first
            // occurrence to avoid rejecting cases like "a%c" on "acc".
            return term.ends_with(keyword) && end - keyword.size >= pos;
        }
        if (i == 0 && !_starts_with_wildcard) {
            // The first keyword must be at the start when the pattern does not start with '%'.
            if (!term.starts_with(keyword)) {
                return false;
            }
            pos += keyword.size;
            continue;
        }

        const char* found;
        if (keyword.size <= 16) {
            // StringSearcher compares bytes as uint8_t (UTF-8 bytes >= 0x80 included)
            const auto* haystack_end = reinterpret_cast<const uint8_t*>(end);
            const auto* hit = _searchers[i].search(reinterpret_cast<const uint8_t*>(pos), haystack_end);
            found = hit == haystack_end ? nullptr : reinterpret_cast<const char*>(hit);
        } else {
            found = static_cast<const char*>(memmem(pos, end - pos, keyword.data, keyword.size));
        }
        if (found == nullptr) {
            return false;
        }
        pos = found + keyword.size;
    }
    return true;
}

namespace {

// The bytes of the UTF-8 character that starts with |lead|; a stray continuation byte counts as one.
size_t utf8_char_size(uint8_t lead) {
    if (lead < 0xC0) return 1;
    if (lead < 0xE0) return 2;
    if (lead < 0xF0) return 3;
    return 4;
}

} // namespace

bool builtin_gin_single_char_match(const Slice& term, const Slice& pattern) {
    size_t t = 0;
    size_t p = 0;
    size_t star_p = std::string::npos;
    size_t star_t = 0;
    while (t < term.size) {
        if (p < pattern.size && pattern[p] == '_') {
            t += std::min(utf8_char_size(static_cast<uint8_t>(term[t])), term.size - t);
            ++p;
        } else if (p < pattern.size && pattern[p] == '%') {
            star_p = p++;
            star_t = t;
        } else if (p < pattern.size && pattern[p] == term[t]) {
            ++t;
            ++p;
        } else if (star_p != std::string::npos) {
            // Let the last '%' take one more character and retry the rest of the pattern after it.
            star_t += std::min(utf8_char_size(static_cast<uint8_t>(term[star_t])), term.size - star_t);
            t = star_t;
            p = star_p + 1;
        } else {
            return false;
        }
    }
    while (p < pattern.size && pattern[p] == '%') {
        ++p;
    }
    return p == pattern.size;
}

} // namespace starrocks
