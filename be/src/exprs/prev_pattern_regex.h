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

#include <re2/re2.h>

#include <cstring>
#include <optional>
#include <string>

#include "base/string/slice.h"

namespace starrocks {

// When the pattern is not a constant it has to be compiled per row, and compiling an RE2
// costs orders of magnitude more than comparing the pattern string. A non-constant pattern
// column very often repeats the same pattern on consecutive rows -- one joined in from a
// small dimension table, or a column that is constant in practice without being a literal.
//
// Remembering just the previous pattern turns a run of identical patterns into a single
// compile. There is deliberately no cache to size or evict: the worst case (every row a
// different pattern) adds one length check and one memcmp per row on top of a compile that
// already dominates them.
//
// The RE2 options are a per-call argument and do not vary across rows, so they take no part
// in the lookup.
class PrevPatternRegex {
public:
    // Returns the compiled regex for `pattern`, or nullptr if it does not compile. The
    // result is owned here and stays valid until the next call. A pattern that failed to
    // compile is remembered too, so a repeated bad pattern is not recompiled per row.
    re2::RE2* get(const Slice& pattern, const re2::RE2::Options& options) {
        if (_differs_from_remembered(pattern)) {
            _remember(pattern);
            // Held by value rather than behind a unique_ptr: when the pattern differs on
            // every row, allocating and freeing the RE2 object itself is measurable next to
            // the compile it wraps, and the code this replaced built RE2 on the stack.
            _re.emplace(_pattern, options);
        }
        return _re->ok() ? &*_re : nullptr;
    }

    // Same, for callers whose regex source is a translation of the pattern -- LIKE patterns
    // are rewritten into regex syntax before being compiled. The lookup key stays the
    // untranslated pattern, so `translate` runs only on a miss and repeated patterns skip
    // the translation as well as the compile.
    //
    // Anything else `translate` depends on (the escape character, for one) must not vary
    // across the rows sharing one PrevPatternRegex, or a hit would return a regex built
    // under the earlier value.
    template <class Translate>
    re2::RE2* get_translated(const Slice& pattern, const re2::RE2::Options& options, Translate&& translate) {
        if (_differs_from_remembered(pattern)) {
            _remember(pattern);
            _re.emplace(translate(pattern), options);
        }
        return _re->ok() ? &*_re : nullptr;
    }

private:
    bool _differs_from_remembered(const Slice& pattern) const {
        return !_re.has_value() || _pattern.size() != pattern.size ||
               memcmp(_pattern.data(), pattern.data, pattern.size) != 0;
    }

    // assign() reuses the buffer, unlike the per-row to_string() this replaced.
    void _remember(const Slice& pattern) { _pattern.assign(pattern.data, pattern.size); }

    std::string _pattern;
    std::optional<re2::RE2> _re;
};

} // namespace starrocks
