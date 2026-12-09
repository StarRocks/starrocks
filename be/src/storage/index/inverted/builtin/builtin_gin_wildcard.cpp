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
    _next.reserve(_keywords.size());
    for (const auto& keyword : _keywords) {
        _next.emplace_back(Slice(keyword).build_next());
    }
}

bool BuiltinGinWildcardPattern::matches(const Slice& term) const {
    if (_keywords.empty()) {
        return true;
    }

    // Find each keyword in order, checking the start/end anchors.
    int64_t last_pos = 0;
    for (size_t i = 0; i < _keywords.size(); ++i) {
        Slice keyword(_keywords[i]);

        if (i == _keywords.size() - 1 && !_ends_with_wildcard) {
            // The last keyword must align to the end. Use the last possible position instead of the first
            // occurrence to avoid rejecting cases like "a%c" on "acc".
            if (!term.ends_with(keyword)) {
                return false;
            }
            auto required_pos = static_cast<int64_t>(term.get_size() - keyword.get_size());
            if (required_pos < last_pos) {
                return false;
            }
            last_pos = required_pos + keyword.get_size();
            continue;
        }

        last_pos = term.find(keyword, _next[i], last_pos);
        if (last_pos == -1) {
            return false;
        }

        // The first keyword must be at the start when the pattern does not start with '%'.
        if (i == 0 && !_starts_with_wildcard && last_pos != 0) {
            return false;
        }

        last_pos += keyword.get_size();
    }
    return true;
}

} // namespace starrocks
