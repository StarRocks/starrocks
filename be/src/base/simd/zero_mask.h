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

#include "base/simd/multi_version.h"

#if defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace SIMD {

namespace detail {

inline void fill_zero_mask_u32_scalar(const uint32_t* __restrict src, uint8_t* __restrict dst, size_t count) {
    for (size_t i = 0; i < count; ++i) {
        dst[i] = (src[i] == 0) ? 1 : 0;
    }
}

inline size_t extract_zero_indices_scalar(const uint8_t* __restrict src, size_t start, size_t end,
                                          uint32_t* __restrict out_indices, size_t max_out,
                                          size_t* __restrict next_pos) {
    if (max_out == 0 || start >= end) {
        *next_pos = start;
        return 0;
    }

    size_t match_count = 0;
    size_t i = start;
    for (; i < end; ++i) {
        if (src[i] == 0) {
            out_indices[match_count++] = static_cast<uint32_t>(i);
            if (match_count == max_out) {
                *next_pos = i + 1;
                return match_count;
            }
        }
    }
    *next_pos = i;
    return match_count;
}

#if defined(__GNUC__) && defined(__x86_64__)

// 2.25 KiB lookup table mapping an 8-bit zero bitmask to its packed lane offsets [0..7] and
// popcount [0..8]. Used by extract_zero_indices_avx2 to emit up to 8 uint32_t indices per byte
// branchlessly without requiring hardware POPCNT or serial ctz chains on dense-zero inputs.
struct ByteZeroExtractTable {
    alignas(64) uint8_t offsets[256][8]{};
    alignas(64) uint8_t counts[256]{};
};

inline constexpr ByteZeroExtractTable make_byte_zero_extract_table() {
    ByteZeroExtractTable table{};
    for (uint32_t mask = 0; mask < 256; ++mask) {
        uint8_t count = 0;
        for (uint8_t bit = 0; bit < 8; ++bit) {
            if ((mask & (1u << bit)) != 0) {
                table.offsets[mask][count++] = bit;
            }
        }
        table.counts[mask] = count;
    }
    return table;
}

inline constexpr ByteZeroExtractTable kByteZeroExtractTable = make_byte_zero_extract_table();

MFV_AVX2(void fill_zero_mask_u32_avx2(const uint32_t* __restrict src, uint8_t* __restrict dst, size_t count) {
    const __m256i zero = _mm256_setzero_si256();
    const __m256i ones = _mm256_set1_epi8(1);
    // _mm256_packs_epi32 and _mm256_packs_epi16 operate within each 128-bit lane, so after
    // packing four 8x32-bit comparison results into 32 bytes the 8 dwords (4 bytes each) sit in
    // order [0, 8, 16, 24 | 4, 12, 20, 28]. This permutation restores [0, 4, 8, 12, 16, 20, 24, 28].
    const __m256i perm = _mm256_setr_epi32(0, 4, 1, 5, 2, 6, 3, 7);

    size_t i = 0;
    for (; count - i >= 32; i += 32) {
        const __m256i c0 = _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i)), zero);
        const __m256i c1 = _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i + 8)), zero);
        const __m256i c2 = _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i + 16)), zero);
        const __m256i c3 = _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i + 24)), zero);

        const __m256i p01 = _mm256_packs_epi32(c0, c1);
        const __m256i p23 = _mm256_packs_epi32(c2, c3);
        const __m256i packed = _mm256_packs_epi16(p01, p23);
        const __m256i ordered = _mm256_permutevar8x32_epi32(packed, perm);
        const __m256i mask = _mm256_and_si256(ordered, ones);
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i), mask);
    }

    for (; i < count; ++i) {
        dst[i] = (src[i] == 0) ? 1 : 0;
    }
})

MFV_AVX2(size_t extract_zero_indices_avx2(const uint8_t* __restrict src, size_t start, size_t end,
                                          uint32_t* __restrict out_indices, size_t max_out,
                                          size_t* __restrict next_pos) {
    if (max_out == 0 || start >= end) {
        *next_pos = start;
        return 0;
    }

    const __m256i zero = _mm256_setzero_si256();
    const __m256i seq0 = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
    const __m256i seq1 = _mm256_setr_epi32(8, 9, 10, 11, 12, 13, 14, 15);
    const __m256i seq2 = _mm256_setr_epi32(16, 17, 18, 19, 20, 21, 22, 23);
    const __m256i seq3 = _mm256_setr_epi32(24, 25, 26, 27, 28, 29, 30, 31);
    const __m256i step8 = _mm256_set1_epi32(8);

    size_t match_count = 0;
    size_t i = start;
    for (; end - i >= 32; i += 32) {
        const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i));
        uint32_t mask = static_cast<uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, zero)));
        if (mask == 0) {
            continue;
        }
        if (max_out - match_count >= 32) {
            const __m256i base0 = _mm256_set1_epi32(static_cast<int32_t>(i));
            if (mask == 0xFFFFFFFFu) {
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count),
                                    _mm256_add_epi32(base0, seq0));
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count + 8),
                                    _mm256_add_epi32(base0, seq1));
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count + 16),
                                    _mm256_add_epi32(base0, seq2));
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count + 24),
                                    _mm256_add_epi32(base0, seq3));
                match_count += 32;
                if (match_count == max_out) {
                    *next_pos = i + 32;
                    return match_count;
                }
                continue;
            }

            // Since max_out - match_count >= 32 and each byte emits at most 8 indices, all four
            // 8-element vector stores stay strictly within out_indices[0, min(max_out, end - start)).
            const uint32_t b0 = mask & 0xFFu;
            const uint32_t b1 = (mask >> 8) & 0xFFu;
            const uint32_t b2 = (mask >> 16) & 0xFFu;
            const uint32_t b3 = mask >> 24;

            const __m256i off0 = _mm256_cvtepu8_epi32(
                    _mm_loadl_epi64(reinterpret_cast<const __m128i*>(kByteZeroExtractTable.offsets[b0])));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count), _mm256_add_epi32(base0, off0));
            match_count += kByteZeroExtractTable.counts[b0];

            const __m256i base1 = _mm256_add_epi32(base0, step8);
            const __m256i off1 = _mm256_cvtepu8_epi32(
                    _mm_loadl_epi64(reinterpret_cast<const __m128i*>(kByteZeroExtractTable.offsets[b1])));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count), _mm256_add_epi32(base1, off1));
            match_count += kByteZeroExtractTable.counts[b1];

            const __m256i base2 = _mm256_add_epi32(base1, step8);
            const __m256i off2 = _mm256_cvtepu8_epi32(
                    _mm_loadl_epi64(reinterpret_cast<const __m128i*>(kByteZeroExtractTable.offsets[b2])));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count), _mm256_add_epi32(base2, off2));
            match_count += kByteZeroExtractTable.counts[b2];

            const __m256i base3 = _mm256_add_epi32(base2, step8);
            const __m256i off3 = _mm256_cvtepu8_epi32(
                    _mm_loadl_epi64(reinterpret_cast<const __m128i*>(kByteZeroExtractTable.offsets[b3])));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(out_indices + match_count), _mm256_add_epi32(base3, off3));
            match_count += kByteZeroExtractTable.counts[b3];
        } else {
            if (mask == 0xFFFFFFFFu) {
                const size_t rem = max_out - match_count;
                const uint32_t base = static_cast<uint32_t>(i);
                for (size_t k = 0; k < rem; ++k) {
                    out_indices[match_count + k] = base + static_cast<uint32_t>(k);
                }
                *next_pos = i + rem;
                return max_out;
            }

            const uint32_t base = static_cast<uint32_t>(i);
            while (mask != 0) {
                const uint32_t bit = static_cast<uint32_t>(__builtin_ctz(mask));
                out_indices[match_count++] = base + bit;
                if (match_count == max_out) {
                    *next_pos = i + bit + 1;
                    return match_count;
                }
                mask &= mask - 1;
            }
        }
    }

    for (; i < end; ++i) {
        if (src[i] == 0) {
            out_indices[match_count++] = static_cast<uint32_t>(i);
            if (match_count == max_out) {
                *next_pos = i + 1;
                return match_count;
            }
        }
    }
    *next_pos = i;
    return match_count;
})

#elif defined(__ARM_NEON) && defined(__aarch64__)

inline void fill_zero_mask_u32_neon(const uint32_t* __restrict src, uint8_t* __restrict dst, size_t count) {
    const uint32x4_t zero = vdupq_n_u32(0);
    const uint8x16_t ones = vdupq_n_u8(1);

    size_t i = 0;
    for (; count - i >= 16; i += 16) {
        const uint32x4_t c0 = vceqq_u32(vld1q_u32(src + i), zero);
        const uint32x4_t c1 = vceqq_u32(vld1q_u32(src + i + 4), zero);
        const uint32x4_t c2 = vceqq_u32(vld1q_u32(src + i + 8), zero);
        const uint32x4_t c3 = vceqq_u32(vld1q_u32(src + i + 12), zero);

        const uint16x8_t p01 = vcombine_u16(vmovn_u32(c0), vmovn_u32(c1));
        const uint16x8_t p23 = vcombine_u16(vmovn_u32(c2), vmovn_u32(c3));
        const uint8x16_t packed = vcombine_u8(vmovn_u16(p01), vmovn_u16(p23));
        vst1q_u8(dst + i, vandq_u8(packed, ones));
    }

    for (; i < count; ++i) {
        dst[i] = (src[i] == 0) ? 1 : 0;
    }
}

inline size_t extract_zero_indices_neon(const uint8_t* __restrict src, size_t start, size_t end,
                                        uint32_t* __restrict out_indices, size_t max_out, size_t* __restrict next_pos) {
    if (max_out == 0 || start >= end) {
        *next_pos = start;
        return 0;
    }

    const uint8x16_t zero = vdupq_n_u8(0);
    static constexpr uint8_t kLaneBit[16] = {0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80,
                                             0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80};
    const uint8x16_t lane_bit = vld1q_u8(kLaneBit);
    static constexpr uint32_t kSeq[16] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    const uint32x4_t seq0 = vld1q_u32(kSeq);
    const uint32x4_t seq1 = vld1q_u32(kSeq + 4);
    const uint32x4_t seq2 = vld1q_u32(kSeq + 8);
    const uint32x4_t seq3 = vld1q_u32(kSeq + 12);

    size_t match_count = 0;
    size_t i = start;
    for (; end - i >= 16; i += 16) {
        const uint8x16_t v = vld1q_u8(src + i);
        const uint8x16_t eq = vceqq_u8(v, zero);
        if (vmaxvq_u8(eq) == 0) {
            continue;
        }
        if (vminvq_u8(eq) != 0) {
            if (max_out - match_count >= 16) {
                const uint32x4_t base_vec = vdupq_n_u32(static_cast<uint32_t>(i));
                vst1q_u32(out_indices + match_count, vaddq_u32(base_vec, seq0));
                vst1q_u32(out_indices + match_count + 4, vaddq_u32(base_vec, seq1));
                vst1q_u32(out_indices + match_count + 8, vaddq_u32(base_vec, seq2));
                vst1q_u32(out_indices + match_count + 12, vaddq_u32(base_vec, seq3));
                match_count += 16;
                if (match_count == max_out) {
                    *next_pos = i + 16;
                    return match_count;
                }
            } else {
                const size_t rem = max_out - match_count;
                const uint32_t base = static_cast<uint32_t>(i);
                for (size_t k = 0; k < rem; ++k) {
                    out_indices[match_count + k] = base + static_cast<uint32_t>(k);
                }
                *next_pos = i + rem;
                return max_out;
            }
            continue;
        }

        const uint8x16_t bits = vandq_u8(eq, lane_bit);
        uint32_t mask = static_cast<uint32_t>(vaddv_u8(vget_low_u8(bits))) |
                        (static_cast<uint32_t>(vaddv_u8(vget_high_u8(bits))) << 8);
        const uint32_t base = static_cast<uint32_t>(i);
        if (max_out - match_count >= 16) {
            while (mask != 0) {
                out_indices[match_count++] = base + static_cast<uint32_t>(__builtin_ctz(mask));
                mask &= mask - 1;
            }
        } else {
            while (mask != 0) {
                const uint32_t bit = static_cast<uint32_t>(__builtin_ctz(mask));
                out_indices[match_count++] = base + bit;
                if (match_count == max_out) {
                    *next_pos = i + bit + 1;
                    return match_count;
                }
                mask &= mask - 1;
            }
        }
    }

    for (; i < end; ++i) {
        if (src[i] == 0) {
            out_indices[match_count++] = static_cast<uint32_t>(i);
            if (match_count == max_out) {
                *next_pos = i + 1;
                return match_count;
            }
        }
    }
    *next_pos = i;
    return match_count;
}

#endif

} // namespace detail

// Sets dst[i] = (src[i] == 0) ? 1 : 0 for i in [0, count).
inline void fill_zero_mask_u32(const uint32_t* __restrict src, uint8_t* __restrict dst, size_t count) {
#if defined(__GNUC__) && defined(__x86_64__)
#if defined(__AVX2__)
    detail::fill_zero_mask_u32_avx2(src, dst, count);
#else
    if (__builtin_cpu_supports("avx2")) {
        detail::fill_zero_mask_u32_avx2(src, dst, count);
        return;
    }
    detail::fill_zero_mask_u32_scalar(src, dst, count);
#endif
#elif defined(__ARM_NEON) && defined(__aarch64__)
    detail::fill_zero_mask_u32_neon(src, dst, count);
#else
    detail::fill_zero_mask_u32_scalar(src, dst, count);
#endif
}

// Scans src[i] for i in [start, end), writing each static_cast<uint32_t>(i) where src[i] == 0 into
// out_indices, stopping as soon as match_count == max_out or i == end.
// Never writes more than max_out elements to out_indices. Sets *next_pos to the exact next
// unexamined index in [start, end] (or start if max_out == 0 or start >= end).
inline size_t extract_zero_indices(const uint8_t* __restrict src, size_t start, size_t end,
                                   uint32_t* __restrict out_indices, size_t max_out, size_t* __restrict next_pos) {
#if defined(__GNUC__) && defined(__x86_64__)
#if defined(__AVX2__)
    return detail::extract_zero_indices_avx2(src, start, end, out_indices, max_out, next_pos);
#else
    if (__builtin_cpu_supports("avx2")) {
        return detail::extract_zero_indices_avx2(src, start, end, out_indices, max_out, next_pos);
    }
    return detail::extract_zero_indices_scalar(src, start, end, out_indices, max_out, next_pos);
#endif
#elif defined(__ARM_NEON) && defined(__aarch64__)
    return detail::extract_zero_indices_neon(src, start, end, out_indices, max_out, next_pos);
#else
    return detail::extract_zero_indices_scalar(src, start, end, out_indices, max_out, next_pos);
#endif
}

} // namespace SIMD
