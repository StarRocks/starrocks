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

#if defined(__AVX2__) || defined(__SSE2__)
#include <immintrin.h>
#elif defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
#include <arm_neon.h>
#endif

namespace SIMD {

// Sparse stream compaction: copies elements from `src[0..count)` to `dst` where `mask[i]`
// is selected (`mask[i] != 0` when PositiveSelect is true, `mask[i] == 0` otherwise).
// Uses SIMD bitmask extraction + CTZ iteration so sparse masks skip unselected runs in
// O(count / vector_width + selected) without over-writing past `dst + selected`.
// Unlike SIMD::Filter::filter_range, `dst` and `src` must not alias.
template <bool PositiveSelect = true, typename T>
inline size_t sparse_filter(T* __restrict dst, const T* __restrict src, const uint8_t* __restrict mask, size_t count) {
    if (mask == nullptr || count == 0) {
        return 0;
    }

    T* __restrict out = dst;
    size_t i = 0;

#if defined(__AVX2__)
    const __m256i zero256 = _mm256_setzero_si256();
    for (; i + 32 <= count; i += 32) {
        const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(mask + i));
        const uint32_t zero_bits = static_cast<uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, zero256)));
        uint32_t bits = PositiveSelect ? ~zero_bits : zero_bits;
        while (bits != 0) {
            const uint32_t bit = static_cast<uint32_t>(__builtin_ctz(bits));
            *out++ = src[i + bit];
            bits &= (bits - 1);
        }
    }
#elif defined(__SSE2__)
    const __m128i zero128 = _mm_setzero_si128();
    for (; i + 16 <= count; i += 16) {
        const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(mask + i));
        const uint32_t zero_bits = static_cast<uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, zero128)));
        uint32_t bits = PositiveSelect ? (zero_bits ^ 0xFFFFu) : zero_bits;
        while (bits != 0) {
            const uint32_t bit = static_cast<uint32_t>(__builtin_ctz(bits));
            *out++ = src[i + bit];
            bits &= (bits - 1);
        }
    }
#elif defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
    const uint8x16_t zero128 = vdupq_n_u8(0);
    for (; i + 16 <= count; i += 16) {
        const uint8x16_t eq_zero = vceqq_u8(vld1q_u8(mask + i), zero128);
        const uint8x16_t sel = PositiveSelect ? vmvnq_u8(eq_zero) : eq_zero;
        uint64_t bits = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(sel), 4)), 0) &
                        0x1111111111111111ULL;
        while (bits != 0) {
            const uint32_t lane = static_cast<uint32_t>(__builtin_ctzll(bits)) >> 2;
            *out++ = src[i + lane];
            bits &= (bits - 1);
        }
    }
#endif

    for (; i < count; ++i) {
        const bool selected = PositiveSelect ? (mask[i] != 0) : (mask[i] == 0);
        if (selected) {
            *out++ = src[i];
        }
    }

    return static_cast<size_t>(out - dst);
}

} // namespace SIMD
