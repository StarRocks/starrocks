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

#include <string>
#include <vector>

#include "base/string/slice.h"
#include "base/string/string_searcher.h"

namespace starrocks {

// A wildcard MATCH pattern as the builtin GIN index applies it to one term: '%' matches any run of bytes
// (including none) and every other byte, '_' included, is literal. The pattern anchors at both ends unless
// it starts / ends with '%'.
//
// Shared by the index (which tests dictionary terms) and the row-by-row MATCH evaluation (which tests the
// terms of one value), so both resolve a pattern identically.
class BuiltinGinWildcardPattern {
public:
    explicit BuiltinGinWildcardPattern(const Slice& pattern);

    BuiltinGinWildcardPattern(const BuiltinGinWildcardPattern&) = delete;
    BuiltinGinWildcardPattern& operator=(const BuiltinGinWildcardPattern&) = delete;

    // The '%'-free pieces of the pattern, in order. Empty when the pattern consists of '%' only.
    size_t num_keywords() const { return _keywords.size(); }
    Slice keyword(size_t i) const { return Slice(_keywords[i]); }

    // Whether `term` matches the pattern.
    bool matches(const Slice& term) const;

private:
    std::vector<std::string> _keywords;
    // One SSE substring searcher per keyword, built once per pattern: dictionary terms can be long (a whole value on
    // an untokenized index), and a byte-by-byte search costs as much as reading them. Each points into its keyword.
    // It compares 16 bytes of a position at once and the rest of a longer keyword byte by byte, which is quadratic
    // on repetitive terms ('aaa...ab' in 'aaaa...'), so a keyword of more than 16 bytes is searched with memmem(),
    // which is linear.
    std::vector<StringSearcher> _searchers;
    bool _starts_with_wildcard = false;
    bool _ends_with_wildcard = false;
};

// Whether `term` matches the MATCH `pattern` as a builtin english index reads it: '%' matches any run of
// characters and '_' exactly one (UTF-8) character; every other byte is literal. An english index keeps only
// letters and digits in its terms, so a '_' there can never match itself.
//
// Shared by the index and the row-by-row MATCH evaluation, like BuiltinGinWildcardPattern.
bool builtin_gin_single_char_match(const Slice& term, const Slice& pattern);

} // namespace starrocks
