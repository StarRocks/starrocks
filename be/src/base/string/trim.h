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

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "base/string/byte_set.h"

namespace starrocks {

namespace detail {

const char* skip_leading_char_simd(const char* begin, const char* end, char c) noexcept;
const char* skip_leading_char_scalar(const char* begin, const char* end, char c) noexcept;
const char* skip_trailing_char_simd(const char* begin, const char* end, char c) noexcept;
const char* skip_trailing_char_scalar(const char* begin, const char* end, char c) noexcept;
const char* skip_leading_byteset_simd(const char* begin, const char* end, const ByteSet& set) noexcept;
const char* skip_leading_byteset_scalar(const char* begin, const char* end, const ByteSet& set) noexcept;
const char* skip_trailing_byteset_simd(const char* begin, const char* end, const ByteSet& set) noexcept;
const char* skip_trailing_byteset_scalar(const char* begin, const char* end, const ByteSet& set) noexcept;

} // namespace detail

template <bool Simd = true>
inline const char* skip_leading_char(const char* begin, const char* end, char c) noexcept {
    if (begin == nullptr || begin >= end || *begin != c) {
        return begin;
    }
    if constexpr (Simd) {
        return detail::skip_leading_char_simd(begin, end, c);
    } else {
        return detail::skip_leading_char_scalar(begin, end, c);
    }
}

template <bool Simd = true>
inline const char* skip_trailing_char(const char* begin, const char* end, char c) noexcept {
    if (begin == nullptr || begin >= end || *(end - 1) != c) {
        return end;
    }
    if constexpr (Simd) {
        return detail::skip_trailing_char_simd(begin, end, c);
    } else {
        return detail::skip_trailing_char_scalar(begin, end, c);
    }
}

template <bool Simd = true>
inline const char* skip_leading_byteset(const char* begin, const char* end, const ByteSet& set) noexcept {
    if (begin == nullptr || begin >= end || !set.contains(static_cast<uint8_t>(*begin))) {
        return begin;
    }
    if constexpr (Simd) {
        return detail::skip_leading_byteset_simd(begin, end, set);
    } else {
        return detail::skip_leading_byteset_scalar(begin, end, set);
    }
}

template <bool Simd = true>
inline const char* skip_trailing_byteset(const char* begin, const char* end, const ByteSet& set) noexcept {
    if (begin == nullptr || begin >= end || !set.contains(static_cast<uint8_t>(*(end - 1)))) {
        return end;
    }
    if constexpr (Simd) {
        return detail::skip_trailing_byteset_simd(begin, end, set);
    } else {
        return detail::skip_trailing_byteset_scalar(begin, end, set);
    }
}

// Removes the leading and trailing ASCII spaces (0x20) of `str` and returns the remaining
// substring, which still points into the buffer owned by the caller.
//
// Only the space character is removed. Callers such as the CSV `trim_space` option and URL
// parsing treat a tab, a newline or a carriage return as data, so widening this to the whole
// whitespace set would silently change what they parse. Use StripWhiteSpace() from
// gutil/strings/strip.h when the full whitespace set should be removed instead.
inline std::string_view trim_spaces(std::string_view str) {
    const char* begin = str.data();
    const char* end = begin + str.size();
    if (begin == end) {
        return str;
    }
    if (*begin == ' ') {
        begin = skip_leading_char<true>(begin + 1, end, ' ');
        if (begin == end) {
            return {begin, 0};
        }
    }
    if (*(end - 1) == ' ') {
        end = skip_trailing_char<true>(begin, end - 1, ' ');
    }
    return {begin, static_cast<size_t>(end - begin)};
}

} // namespace starrocks
