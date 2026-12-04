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
#include <cstring>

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
// NEON has no movemask. Both helpers below keep one distinct bit per byte lane and then add lanes:
// the bits never collide, so a sum of 8 lanes is the 8-bit mask of those 8 bytes.
inline constexpr uint8_t kLaneBit[16] = {0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80,
                                         0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80};

inline uint64_t eq_any2_16(uint8x16_t v, uint8x16_t va, uint8x16_t vb) {
    const uint8x16_t eq = vorrq_u8(vceqq_u8(v, va), vceqq_u8(v, vb));
    const uint8x16_t bits = vandq_u8(eq, vld1q_u8(kLaneBit));
    const uint64_t lo = vaddv_u8(vget_low_u8(bits));
    const uint64_t hi = vaddv_u8(vget_high_u8(bits));
    return lo | (hi << 8);
}

// The 64-bit mask of a whole block from the compare results of its four 16-byte parts: bit i is
// set iff byte i of the block compared equal. Three pairwise adds fold the lane bits of 64 bytes
// into 8 bytes, which is much cheaper than eight horizontal adds.
inline uint64_t bitmask_64(uint8x16_t eq0, uint8x16_t eq1, uint8x16_t eq2, uint8x16_t eq3) {
    const uint8x16_t lane_bit = vld1q_u8(kLaneBit);
    uint8x16_t sum0 = vpaddq_u8(vandq_u8(eq0, lane_bit), vandq_u8(eq1, lane_bit));
    const uint8x16_t sum1 = vpaddq_u8(vandq_u8(eq2, lane_bit), vandq_u8(eq3, lane_bit));
    sum0 = vpaddq_u8(sum0, sum1);
    sum0 = vpaddq_u8(sum0, sum0);
    return vgetq_lane_u64(vreinterpretq_u64_u8(sum0), 0);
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
        if (len == kByteMatchMaskWidth) {
            const uint8_t* u = reinterpret_cast<const uint8_t*>(data);
            const uint8x16_t v0 = vld1q_u8(u);
            const uint8x16_t v1 = vld1q_u8(u + 16);
            const uint8x16_t v2 = vld1q_u8(u + 32);
            const uint8x16_t v3 = vld1q_u8(u + 48);
            const auto eq = [](uint8x16_t v, uint8x16_t x, uint8x16_t y) {
                return vorrq_u8(vceqq_u8(v, x), vceqq_u8(v, y));
            };
            *ab_mask = byte_match_detail::bitmask_64(eq(v0, va, vb), eq(v1, va, vb), eq(v2, va, vb), eq(v3, va, vb));
            *cd_mask = byte_match_detail::bitmask_64(eq(v0, vc, vd), eq(v1, vc, vd), eq(v2, vc, vd), eq(v3, vc, vd));
            return;
        }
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
        if (len == kByteMatchMaskWidth) {
            const uint8_t* u = reinterpret_cast<const uint8_t*>(data);
            const auto eq = [&](size_t offset) {
                const uint8x16_t v = vld1q_u8(u + offset);
                return vorrq_u8(vceqq_u8(v, va), vceqq_u8(v, vb));
            };
            return byte_match_detail::bitmask_64(eq(0), eq(16), eq(32), eq(48));
        }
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

// Returns whether any byte of data[0, kByteMatchMaskWidth) equals one of a, b, c, d. Reads exactly
// kByteMatchMaskWidth bytes. See byte_eq_any_in_block.
inline bool byte_eq_any4_in_block(const char* data, char a, char b, char c, char d) {
#if defined(__AVX2__)
    const __m256i va = _mm256_set1_epi8(a);
    const __m256i vb = _mm256_set1_epi8(b);
    const __m256i vc = _mm256_set1_epi8(c);
    const __m256i vd = _mm256_set1_epi8(d);
    const auto load_eq = [&](size_t offset) {
        const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + offset));
        return _mm256_or_si256(_mm256_or_si256(_mm256_cmpeq_epi8(v, va), _mm256_cmpeq_epi8(v, vb)),
                               _mm256_or_si256(_mm256_cmpeq_epi8(v, vc), _mm256_cmpeq_epi8(v, vd)));
    };
    const __m256i eq = _mm256_or_si256(load_eq(0), load_eq(32));
    return !_mm256_testz_si256(eq, eq);
#elif defined(__SSE2__)
    const __m128i va = _mm_set1_epi8(a);
    const __m128i vb = _mm_set1_epi8(b);
    const __m128i vc = _mm_set1_epi8(c);
    const __m128i vd = _mm_set1_epi8(d);
    const auto load_eq = [&](size_t offset) {
        const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + offset));
        return _mm_or_si128(_mm_or_si128(_mm_cmpeq_epi8(v, va), _mm_cmpeq_epi8(v, vb)),
                            _mm_or_si128(_mm_cmpeq_epi8(v, vc), _mm_cmpeq_epi8(v, vd)));
    };
    const __m128i eq = _mm_or_si128(_mm_or_si128(load_eq(0), load_eq(16)), _mm_or_si128(load_eq(32), load_eq(48)));
    return _mm_movemask_epi8(eq) != 0;
#elif defined(__ARM_NEON) && defined(__aarch64__)
    const uint8x16_t va = vdupq_n_u8(static_cast<uint8_t>(a));
    const uint8x16_t vb = vdupq_n_u8(static_cast<uint8_t>(b));
    const uint8x16_t vc = vdupq_n_u8(static_cast<uint8_t>(c));
    const uint8x16_t vd = vdupq_n_u8(static_cast<uint8_t>(d));
    const uint8_t* u = reinterpret_cast<const uint8_t*>(data);
    const auto load_eq = [&](size_t offset) {
        const uint8x16_t v = vld1q_u8(u + offset);
        return vorrq_u8(vorrq_u8(vceqq_u8(v, va), vceqq_u8(v, vb)), vorrq_u8(vceqq_u8(v, vc), vceqq_u8(v, vd)));
    };
    const uint8x16_t eq = vorrq_u8(vorrq_u8(load_eq(0), load_eq(16)), vorrq_u8(load_eq(32), load_eq(48)));
    return vmaxvq_u8(eq) != 0;
#else
    uint64_t ab = 0;
    uint64_t cd = 0;
    byte_eq_any2_mask_pair(data, kByteMatchMaskWidth, a, b, c, d, &ab, &cd);
    return (ab | cd) != 0;
#endif
}

// Returns whether any byte of data[0, kByteMatchMaskWidth) equals c. Reads exactly
// kByteMatchMaskWidth bytes. Cheaper than byte_eq_mask over the same bytes when only whether, not
// where, matters: it compares and combines the bytes but does not build a bit per byte.
inline bool byte_eq_any_in_block(const char* data, char c) {
#if defined(__AVX2__)
    const __m256i vc = _mm256_set1_epi8(c);
    const __m256i lo = _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), vc);
    const __m256i hi = _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 32)), vc);
    const __m256i eq = _mm256_or_si256(lo, hi);
    return !_mm256_testz_si256(eq, eq);
#elif defined(__SSE2__)
    const __m128i vc = _mm_set1_epi8(c);
    const auto load_eq = [&](size_t offset) {
        return _mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data + offset)), vc);
    };
    const __m128i eq = _mm_or_si128(_mm_or_si128(load_eq(0), load_eq(16)), _mm_or_si128(load_eq(32), load_eq(48)));
    return _mm_movemask_epi8(eq) != 0;
#elif defined(__ARM_NEON) && defined(__aarch64__)
    const uint8x16_t vc = vdupq_n_u8(static_cast<uint8_t>(c));
    const uint8_t* u = reinterpret_cast<const uint8_t*>(data);
    const uint8x16_t eq = vorrq_u8(vorrq_u8(vceqq_u8(vld1q_u8(u), vc), vceqq_u8(vld1q_u8(u + 16), vc)),
                                   vorrq_u8(vceqq_u8(vld1q_u8(u + 32), vc), vceqq_u8(vld1q_u8(u + 48), vc)));
    return vmaxvq_u8(eq) != 0;
#else
    return memchr(data, c, kByteMatchMaskWidth) != nullptr;
#endif
}

// Returns whether any byte of data[0, 2 * kByteMatchMaskWidth) equals c. Reads exactly that many
// bytes. One test for two blocks: for skipping a long run of bytes that are not c.
inline bool byte_eq_any_in_two_blocks(const char* data, char c) {
#if defined(__AVX2__)
    const __m256i vc = _mm256_set1_epi8(c);
    const auto load_eq = [&](size_t offset) {
        return _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + offset)), vc);
    };
    const __m256i eq =
            _mm256_or_si256(_mm256_or_si256(load_eq(0), load_eq(32)), _mm256_or_si256(load_eq(64), load_eq(96)));
    return !_mm256_testz_si256(eq, eq);
#else
    return byte_eq_any_in_block(data, c) || byte_eq_any_in_block(data + kByteMatchMaskWidth, c);
#endif
}

} // namespace SIMD
