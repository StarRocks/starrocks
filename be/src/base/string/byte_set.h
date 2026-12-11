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
#include <string_view>

namespace starrocks {

struct ByteSet {
    // 256-bit membership bitset (StringZilla sz_byteset_t layout):
    // byte `b` is present iff (bitmap[b >> 6] >> (b & 63)) & 1ULL.
    uint64_t bitmap[4] = {0, 0, 0, 0};

    // 16-byte SIMD nibble lookup tables for pshufb / vqtbl1q_u8.
    // A byte `b` with low nibble `L = b & 0x0F` and high nibble `H = b >> 4`
    // matches the SIMD filter iff (low_nibble_lut[L] & high_nibble_lut[H]) != 0.
    alignas(16) uint8_t low_nibble_lut[16] = {0};
    alignas(16) uint8_t high_nibble_lut[16] = {0};

    // True when (low_nibble_lut[L] & high_nibble_lut[H]) != 0 is 100% exact
    // with zero false positives across all 256 byte values.
    // Guaranteed to be `true` for ANY subset of ASCII (0x00..0x7F) of any size,
    // and for any byte set (0x00..0xFF) with <= 8 distinct non-empty high-nibble rows.
    bool exact_nibble_lut = true;

    constexpr void clear() noexcept {
        for (uint64_t& w : bitmap) {
            w = 0;
        }
        for (uint8_t& v : low_nibble_lut) {
            v = 0;
        }
        for (uint8_t& v : high_nibble_lut) {
            v = 0;
        }
        exact_nibble_lut = true;
    }

    constexpr void add(uint8_t b) noexcept {
        bitmap[b >> 6] |= (1ULL << (b & 63));
        exact_nibble_lut = false;
    }

    constexpr bool contains(uint8_t b) const noexcept { return ((bitmap[b >> 6] >> (b & 63)) & 1ULL) != 0; }

    constexpr bool nibble_matches(uint8_t b) const noexcept {
        return (low_nibble_lut[b & 0x0F] & high_nibble_lut[b >> 4]) != 0;
    }

    void finalize_lut() noexcept;

    static ByteSet from_bytes(std::string_view bytes) noexcept;
};

} // namespace starrocks
