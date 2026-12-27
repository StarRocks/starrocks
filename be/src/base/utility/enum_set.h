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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>

namespace starrocks {

namespace enum_set_detail {
// Deliberately not constexpr: reaching it during constant evaluation makes the program ill-formed,
// so a constexpr EnumSet holding an out-of-range value is a compile error.
[[noreturn]] inline void value_out_of_range() {
    std::abort();
}
} // namespace enum_set_detail

// A set of enumerators backed by a bitmap, usable at compile time and at run time.
// Members must lie in [0, N). The same constexpr set can back both a runtime predicate and a
// compile-time one, so the two cannot drift apart.
template <typename E, size_t N>
class EnumSet {
    static constexpr size_t kBitsPerWord = 64;
    static constexpr size_t kWords = (N + kBitsPerWord - 1) / kBitsPerWord;

public:
    constexpr EnumSet() = default;

    constexpr EnumSet(std::initializer_list<E> values) {
        for (E v : values) {
            add(v);
        }
    }

    // A value outside [0, N) is never a member, so untrusted values are safe to test.
    constexpr bool contains(E v) const {
        const auto i = static_cast<size_t>(v);
        return i < N && ((_words[i / kBitsPerWord] >> (i % kBitsPerWord)) & 1) != 0;
    }

    constexpr bool empty() const {
        for (uint64_t w : _words) {
            if (w != 0) return false;
        }
        return true;
    }

    constexpr size_t size() const {
        size_t n = 0;
        for (uint64_t w : _words) {
            n += std::popcount(w);
        }
        return n;
    }

    constexpr EnumSet operator|(const EnumSet& rhs) const {
        EnumSet r;
        for (size_t i = 0; i < kWords; ++i) r._words[i] = _words[i] | rhs._words[i];
        return r;
    }

    constexpr EnumSet operator&(const EnumSet& rhs) const {
        EnumSet r;
        for (size_t i = 0; i < kWords; ++i) r._words[i] = _words[i] & rhs._words[i];
        return r;
    }

    constexpr EnumSet operator-(const EnumSet& rhs) const {
        EnumSet r;
        for (size_t i = 0; i < kWords; ++i) r._words[i] = _words[i] & ~rhs._words[i];
        return r;
    }

    constexpr bool operator==(const EnumSet&) const = default;

private:
    constexpr void add(E v) {
        const auto i = static_cast<size_t>(v);
        if (i >= N) enum_set_detail::value_out_of_range();
        _words[i / kBitsPerWord] |= uint64_t{1} << (i % kBitsPerWord);
    }

    std::array<uint64_t, kWords> _words{};
};

} // namespace starrocks
