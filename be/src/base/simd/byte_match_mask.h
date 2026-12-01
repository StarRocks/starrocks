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

#include <cassert>
#include <cstddef>
#include <cstdint>

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__SSE2__)
#include <emmintrin.h>
#elif defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace SIMD {

// Maximum number of bytes one mask can describe: one bit per byte in a uint64_t.
inline constexpr size_t kByteMatchMaskWidth = 64;

namespace byte_match_detail {

#if defined(__AVX2__)
inline uint64_t eq_any2_32(__m256i v, __m256i va, __m256i vb) {
    const __m256i eq = _mm256_or_si256(_mm256_cmpeq_epi8(v, va), _mm256_cmpeq_epi8(v, vb));
    return static_cast<uint32_t>(_mm256_movemask_epi8(eq));
}
#endif

#if defined(__SSE2__)
inline uint64_t eq_any2_16(__m128i v, __m128i va, __m128i vb) {
    const __m128i eq = _mm_or_si128(_mm_cmpeq_epi8(v, va), _mm_cmpeq_epi8(v, vb));
    return static_cast<uint32_t>(_mm_movemask_epi8(eq));
}
#elif defined(__ARM_NEON) && defined(__aarch64__)
// NEON has no movemask. Keep one distinct bit per byte lane, then add the lanes of each 8-byte
// half: the bits never collide, so the sum is the 8-bit mask of that half.
inline uint64_t eq_any2_16(uint8x16_t v, uint8x16_t va, uint8x16_t vb) {
    static const uint8_t kLaneBit[16] = {0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80,
                                         0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80};
    const uint8x16_t eq = vorrq_u8(vceqq_u8(v, va), vceqq_u8(v, vb));
    const uint8x16_t bits = vandq_u8(eq, vld1q_u8(kLaneBit));
    const uint64_t lo = vaddv_u8(vget_low_u8(bits));
    const uint64_t hi = vaddv_u8(vget_high_u8(bits));
    return lo | (hi << 8);
}
#endif

} // namespace byte_match_detail

// Computes two bitmasks over data[0, len) with one pass over the bytes:
//   bit i of *ab_mask is set iff data[i] == a || data[i] == b,
//   bit i of *cd_mask is set iff data[i] == c || data[i] == d.
// Bit 0 is the first byte. |len| must not exceed kByteMatchMaskWidth. No byte outside data[0, len)
// is read, so the range may end exactly at the end of an allocation.
inline void byte_eq_any2_mask_pair(const char* data, size_t len, char a, char b, char c, char d, uint64_t* ab_mask,
                                   uint64_t* cd_mask) {
    assert(len <= kByteMatchMaskWidth);
    uint64_t ab = 0;
    uint64_t cd = 0;
    size_t i = 0;

#if defined(__AVX2__)
    {
        const __m256i va = _mm256_set1_epi8(a);
        const __m256i vb = _mm256_set1_epi8(b);
        const __m256i vc = _mm256_set1_epi8(c);
        const __m256i vd = _mm256_set1_epi8(d);
        for (; i + 32 <= len; i += 32) {
            const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            ab |= byte_match_detail::eq_any2_32(v, va, vb) << i;
            cd |= byte_match_detail::eq_any2_32(v, vc, vd) << i;
        }
    }
#endif

#if defined(__SSE2__)
    {
        const __m128i va = _mm_set1_epi8(a);
        const __m128i vb = _mm_set1_epi8(b);
        const __m128i vc = _mm_set1_epi8(c);
        const __m128i vd = _mm_set1_epi8(d);
        for (; i + 16 <= len; i += 16) {
            const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
            ab |= byte_match_detail::eq_any2_16(v, va, vb) << i;
            cd |= byte_match_detail::eq_any2_16(v, vc, vd) << i;
        }
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    {
        const uint8x16_t va = vdupq_n_u8(static_cast<uint8_t>(a));
        const uint8x16_t vb = vdupq_n_u8(static_cast<uint8_t>(b));
        const uint8x16_t vc = vdupq_n_u8(static_cast<uint8_t>(c));
        const uint8x16_t vd = vdupq_n_u8(static_cast<uint8_t>(d));
        for (; i + 16 <= len; i += 16) {
            const uint8x16_t v = vld1q_u8(reinterpret_cast<const uint8_t*>(data + i));
            ab |= byte_match_detail::eq_any2_16(v, va, vb) << i;
            cd |= byte_match_detail::eq_any2_16(v, vc, vd) << i;
        }
    }
#endif

    // Fewer than 16 bytes remain (or no SIMD is available).
    for (; i < len; ++i) {
        const char ch = data[i];
        ab |= static_cast<uint64_t>(ch == a || ch == b) << i;
        cd |= static_cast<uint64_t>(ch == c || ch == d) << i;
    }
    *ab_mask = ab;
    *cd_mask = cd;
}

// Returns a bitmask over data[0, len): bit i is set iff data[i] == a || data[i] == b.
// Same contract as byte_eq_any2_mask_pair.
inline uint64_t byte_eq_any2_mask(const char* data, size_t len, char a, char b) {
    assert(len <= kByteMatchMaskWidth);
    uint64_t mask = 0;
    size_t i = 0;

#if defined(__AVX2__)
    {
        const __m256i va = _mm256_set1_epi8(a);
        const __m256i vb = _mm256_set1_epi8(b);
        for (; i + 32 <= len; i += 32) {
            const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            mask |= byte_match_detail::eq_any2_32(v, va, vb) << i;
        }
    }
#endif

#if defined(__SSE2__)
    {
        const __m128i va = _mm_set1_epi8(a);
        const __m128i vb = _mm_set1_epi8(b);
        for (; i + 16 <= len; i += 16) {
            const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
            mask |= byte_match_detail::eq_any2_16(v, va, vb) << i;
        }
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    {
        const uint8x16_t va = vdupq_n_u8(static_cast<uint8_t>(a));
        const uint8x16_t vb = vdupq_n_u8(static_cast<uint8_t>(b));
        for (; i + 16 <= len; i += 16) {
            const uint8x16_t v = vld1q_u8(reinterpret_cast<const uint8_t*>(data + i));
            mask |= byte_match_detail::eq_any2_16(v, va, vb) << i;
        }
    }
#endif

    for (; i < len; ++i) {
        const char ch = data[i];
        mask |= static_cast<uint64_t>(ch == a || ch == b) << i;
    }
    return mask;
}

// Returns a bitmask over data[0, len): bit i is set iff data[i] == c. See byte_eq_any2_mask.
inline uint64_t byte_eq_mask(const char* data, size_t len, char c) {
    return byte_eq_any2_mask(data, len, c, c);
}

} // namespace SIMD
