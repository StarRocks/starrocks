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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "base/simd/multi_version.h"

#if defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace SIMD {

namespace detail {

// ============================================================================
// Portable scalar fallbacks (auto-vectorisable when built with -O3).
// ============================================================================

[[maybe_unused]] static bool max_offset_length_bounded_scalar(const uint32_t* __restrict offsets, size_t count,
                                                              uint32_t limit, uint32_t& out_max) {
    uint32_t max_len = 0;
    for (size_t i = 0; i < count; ++i) {
        const uint32_t len = offsets[i + 1] - offsets[i];
        if (len > limit) {
            return false;
        }
        if (len > max_len) {
            max_len = len;
        }
    }
    out_max = max_len;
    return true;
}

[[maybe_unused]] static bool minmax_int32_scalar(const int32_t* __restrict data, size_t count, int32_t& out_min,
                                                 int32_t& out_max) {
    if (count == 0) {
        return false;
    }
    int32_t mn = data[0];
    int32_t mx = data[0];
    for (size_t i = 1; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

[[maybe_unused]] static bool minmax_int64_scalar(const int64_t* __restrict data, size_t count, int64_t& out_min,
                                                 int64_t& out_max) {
    if (count == 0) {
        return false;
    }
    int64_t mn = data[0];
    int64_t mx = data[0];
    for (size_t i = 1; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

// ============================================================================
// x86_64 AVX2 & AVX-512F kernels (runtime-dispatched via __builtin_cpu_supports).
// Uses per-function target attributes directly (same ISA semantics as MFV_AVX2 /
// MFV_AVX512F in multi_version.h) while preserving per-line debug/coverage info.
// ============================================================================

#if defined(__GNUC__) && defined(__x86_64__)

__attribute__((target("avx2"))) [[maybe_unused]] static inline uint32_t hmax_epu32_avx2(__m256i v) {
    const __m128i lo = _mm256_castsi256_si128(v);
    const __m128i hi = _mm256_extracti128_si256(v, 1);
    __m128i m = _mm_max_epu32(lo, hi);
    m = _mm_max_epu32(m, _mm_shuffle_epi32(m, _MM_SHUFFLE(1, 0, 3, 2)));
    m = _mm_max_epu32(m, _mm_shuffle_epi32(m, _MM_SHUFFLE(2, 3, 0, 1)));
    return static_cast<uint32_t>(_mm_cvtsi128_si32(m));
}

__attribute__((target("avx2"))) [[maybe_unused]] static inline int32_t hmin_epi32_avx2(__m256i v) {
    const __m128i lo = _mm256_castsi256_si128(v);
    const __m128i hi = _mm256_extracti128_si256(v, 1);
    __m128i m = _mm_min_epi32(lo, hi);
    m = _mm_min_epi32(m, _mm_shuffle_epi32(m, _MM_SHUFFLE(1, 0, 3, 2)));
    m = _mm_min_epi32(m, _mm_shuffle_epi32(m, _MM_SHUFFLE(2, 3, 0, 1)));
    return _mm_cvtsi128_si32(m);
}

__attribute__((target("avx2"))) [[maybe_unused]] static inline int32_t hmax_epi32_avx2(__m256i v) {
    const __m128i lo = _mm256_castsi256_si128(v);
    const __m128i hi = _mm256_extracti128_si256(v, 1);
    __m128i m = _mm_max_epi32(lo, hi);
    m = _mm_max_epi32(m, _mm_shuffle_epi32(m, _MM_SHUFFLE(1, 0, 3, 2)));
    m = _mm_max_epi32(m, _mm_shuffle_epi32(m, _MM_SHUFFLE(2, 3, 0, 1)));
    return _mm_cvtsi128_si32(m);
}

__attribute__((target("avx2"))) [[maybe_unused]] static inline __m256i min_epi64_avx2(__m256i a, __m256i b) {
    const __m256i gt = _mm256_cmpgt_epi64(a, b);
    return _mm256_blendv_epi8(a, b, gt);
}

__attribute__((target("avx2"))) [[maybe_unused]] static inline __m256i max_epi64_avx2(__m256i a, __m256i b) {
    const __m256i gt = _mm256_cmpgt_epi64(b, a);
    return _mm256_blendv_epi8(a, b, gt);
}

__attribute__((target("avx2"))) [[maybe_unused]] static inline int64_t hmin_epi64_avx2(__m256i v) {
    alignas(32) int64_t tmp[4];
    _mm256_store_si256(reinterpret_cast<__m256i*>(tmp), v);
    return std::min(std::min(tmp[0], tmp[1]), std::min(tmp[2], tmp[3]));
}

__attribute__((target("avx2"))) [[maybe_unused]] static inline int64_t hmax_epi64_avx2(__m256i v) {
    alignas(32) int64_t tmp[4];
    _mm256_store_si256(reinterpret_cast<__m256i*>(tmp), v);
    return std::max(std::max(tmp[0], tmp[1]), std::max(tmp[2], tmp[3]));
}

// Unsigned-safe bounded offset-length scan on AVX2:
//   diff <= limit (as uint32_t)  <=>  max_epu32(diff, limit) == limit
// Unrolling 4x (32 elements/iter) amortises the movemask/branch check and breaks
// the loop-carried dependency chain on `vmax`.
__attribute__((target("avx2"))) [[maybe_unused]] static bool max_offset_length_bounded_avx2(
        const uint32_t* __restrict offsets, size_t count, uint32_t limit, uint32_t& out_max) {
    const __m256i vlimit = _mm256_set1_epi32(static_cast<int32_t>(limit));
    __m256i vmax = _mm256_setzero_si256();
    size_t i = 0;

    for (; i + 32 <= count; i += 32) {
        const __m256i d0 = _mm256_sub_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 1)),
                                            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i)));
        const __m256i d1 = _mm256_sub_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 9)),
                                            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 8)));
        const __m256i d2 = _mm256_sub_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 17)),
                                            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 16)));
        const __m256i d3 = _mm256_sub_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 25)),
                                            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 24)));
        const __m256i m = _mm256_max_epu32(_mm256_max_epu32(d0, d1), _mm256_max_epu32(d2, d3));
        const __m256i ok = _mm256_cmpeq_epi32(_mm256_max_epu32(m, vlimit), vlimit);
        if (_mm256_movemask_epi8(ok) != -1) {
            return false;
        }
        vmax = _mm256_max_epu32(vmax, m);
    }

    for (; i + 8 <= count; i += 8) {
        const __m256i diff = _mm256_sub_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i + 1)),
                                              _mm256_loadu_si256(reinterpret_cast<const __m256i*>(offsets + i)));
        const __m256i ok = _mm256_cmpeq_epi32(_mm256_max_epu32(diff, vlimit), vlimit);
        if (_mm256_movemask_epi8(ok) != -1) {
            return false;
        }
        vmax = _mm256_max_epu32(vmax, diff);
    }

    uint32_t max_len = hmax_epu32_avx2(vmax);
    for (; i < count; ++i) {
        const uint32_t len = offsets[i + 1] - offsets[i];
        if (len > limit) {
            return false;
        }
        if (len > max_len) {
            max_len = len;
        }
    }
    out_max = max_len;
    return true;
}

// 4x-unrolled AVX2 int32 min/max: four independent accumulator pairs break the
// loop-carried dependency chain that otherwise throttles 1x AVX2 and compiler
// auto-vectorisation.
__attribute__((target("avx2"))) [[maybe_unused]] static bool minmax_int32_avx2(const int32_t* __restrict data,
                                                                               size_t count, int32_t& out_min,
                                                                               int32_t& out_max) {
    if (count == 0) {
        return false;
    }
    size_t i = 0;
    int32_t mn = data[0];
    int32_t mx = data[0];

    if (count >= 32) {
        __m256i vmin0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
        __m256i vmin1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 8));
        __m256i vmin2 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 16));
        __m256i vmin3 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 24));
        __m256i vmax0 = vmin0;
        __m256i vmax1 = vmin1;
        __m256i vmax2 = vmin2;
        __m256i vmax3 = vmin3;

        for (i = 32; i + 32 <= count; i += 32) {
            const __m256i v0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            const __m256i v1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i + 8));
            const __m256i v2 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i + 16));
            const __m256i v3 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i + 24));
            vmin0 = _mm256_min_epi32(vmin0, v0);
            vmax0 = _mm256_max_epi32(vmax0, v0);
            vmin1 = _mm256_min_epi32(vmin1, v1);
            vmax1 = _mm256_max_epi32(vmax1, v1);
            vmin2 = _mm256_min_epi32(vmin2, v2);
            vmax2 = _mm256_max_epi32(vmax2, v2);
            vmin3 = _mm256_min_epi32(vmin3, v3);
            vmax3 = _mm256_max_epi32(vmax3, v3);
        }

        __m256i vmin = _mm256_min_epi32(_mm256_min_epi32(vmin0, vmin1), _mm256_min_epi32(vmin2, vmin3));
        __m256i vmax = _mm256_max_epi32(_mm256_max_epi32(vmax0, vmax1), _mm256_max_epi32(vmax2, vmax3));
        for (; i + 8 <= count; i += 8) {
            const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            vmin = _mm256_min_epi32(vmin, v);
            vmax = _mm256_max_epi32(vmax, v);
        }
        mn = hmin_epi32_avx2(vmin);
        mx = hmax_epi32_avx2(vmax);
    } else if (count >= 8) {
        __m256i vmin = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
        __m256i vmax = vmin;
        for (i = 8; i + 8 <= count; i += 8) {
            const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            vmin = _mm256_min_epi32(vmin, v);
            vmax = _mm256_max_epi32(vmax, v);
        }
        mn = hmin_epi32_avx2(vmin);
        mx = hmax_epi32_avx2(vmax);
    }

    for (; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

// 4x-unrolled AVX2 int64 min/max via cmpgt_epi64 + blendv_epi8.
__attribute__((target("avx2"))) [[maybe_unused]] static bool minmax_int64_avx2(const int64_t* __restrict data,
                                                                               size_t count, int64_t& out_min,
                                                                               int64_t& out_max) {
    if (count == 0) {
        return false;
    }
    size_t i = 0;
    int64_t mn = data[0];
    int64_t mx = data[0];

    if (count >= 16) {
        __m256i vmin0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
        __m256i vmin1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 4));
        __m256i vmin2 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 8));
        __m256i vmin3 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 12));
        __m256i vmax0 = vmin0;
        __m256i vmax1 = vmin1;
        __m256i vmax2 = vmin2;
        __m256i vmax3 = vmin3;

        for (i = 16; i + 16 <= count; i += 16) {
            const __m256i v0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            const __m256i v1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i + 4));
            const __m256i v2 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i + 8));
            const __m256i v3 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i + 12));
            vmin0 = min_epi64_avx2(vmin0, v0);
            vmax0 = max_epi64_avx2(vmax0, v0);
            vmin1 = min_epi64_avx2(vmin1, v1);
            vmax1 = max_epi64_avx2(vmax1, v1);
            vmin2 = min_epi64_avx2(vmin2, v2);
            vmax2 = max_epi64_avx2(vmax2, v2);
            vmin3 = min_epi64_avx2(vmin3, v3);
            vmax3 = max_epi64_avx2(vmax3, v3);
        }

        __m256i vmin = min_epi64_avx2(min_epi64_avx2(vmin0, vmin1), min_epi64_avx2(vmin2, vmin3));
        __m256i vmax = max_epi64_avx2(max_epi64_avx2(vmax0, vmax1), max_epi64_avx2(vmax2, vmax3));
        for (; i + 4 <= count; i += 4) {
            const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            vmin = min_epi64_avx2(vmin, v);
            vmax = max_epi64_avx2(vmax, v);
        }
        mn = hmin_epi64_avx2(vmin);
        mx = hmax_epi64_avx2(vmax);
    } else if (count >= 4) {
        __m256i vmin = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
        __m256i vmax = vmin;
        for (i = 4; i + 4 <= count; i += 4) {
            const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
            vmin = min_epi64_avx2(vmin, v);
            vmax = max_epi64_avx2(vmax, v);
        }
        mn = hmin_epi64_avx2(vmin);
        mx = hmax_epi64_avx2(vmax);
    }

    for (; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

// AVX-512F kernels. Uses valignd to halve unaligned loads on the offset scan and
// native 512-bit vpminsd/vpmaxsd/vpminsq/vpmaxsq for int32/int64 min/max.
// Runtime dispatch skips AVX-512 under ASan (zmm-spill redzone trap) and requires
// avx512vbmi2 so pre-Ice Lake CPUs stay on the AVX2 path.
__attribute__((target("avx512f"))) [[maybe_unused]] static bool max_offset_length_bounded_avx512(
        const uint32_t* __restrict offsets, size_t count, uint32_t limit, uint32_t& out_max) {
    const __m512i vlimit = _mm512_set1_epi32(static_cast<int32_t>(limit));
    __m512i vmax = _mm512_setzero_si512();
    size_t i = 0;

    // Each iteration loads up to offsets[i + 64 .. i + 79], which stays within
    // offsets[0 .. count] whenever i + 79 <= count.
    if (count >= 79) {
        __m512i v0 = _mm512_loadu_si512(offsets);
        for (; i <= count - 79; i += 64) {
            const __m512i v1 = _mm512_loadu_si512(offsets + i + 16);
            const __m512i v2 = _mm512_loadu_si512(offsets + i + 32);
            const __m512i v3 = _mm512_loadu_si512(offsets + i + 48);
            const __m512i v4 = _mm512_loadu_si512(offsets + i + 64);
            const __m512i d0 = _mm512_sub_epi32(_mm512_alignr_epi32(v1, v0, 1), v0);
            const __m512i d1 = _mm512_sub_epi32(_mm512_alignr_epi32(v2, v1, 1), v1);
            const __m512i d2 = _mm512_sub_epi32(_mm512_alignr_epi32(v3, v2, 1), v2);
            const __m512i d3 = _mm512_sub_epi32(_mm512_alignr_epi32(v4, v3, 1), v3);
            v0 = v4;
            const __m512i m = _mm512_max_epu32(_mm512_max_epu32(d0, d1), _mm512_max_epu32(d2, d3));
            if (_mm512_cmpgt_epu32_mask(m, vlimit) != 0) {
                return false;
            }
            vmax = _mm512_max_epu32(vmax, m);
        }
    }

    for (; i + 16 <= count; i += 16) {
        const __m512i diff = _mm512_sub_epi32(_mm512_loadu_si512(offsets + i + 1), _mm512_loadu_si512(offsets + i));
        if (_mm512_cmpgt_epu32_mask(diff, vlimit) != 0) {
            return false;
        }
        vmax = _mm512_max_epu32(vmax, diff);
    }

    uint32_t max_len = _mm512_reduce_max_epu32(vmax);
    for (; i < count; ++i) {
        const uint32_t len = offsets[i + 1] - offsets[i];
        if (len > limit) {
            return false;
        }
        if (len > max_len) {
            max_len = len;
        }
    }
    out_max = max_len;
    return true;
}

__attribute__((target("avx512f"))) [[maybe_unused]] static bool minmax_int32_avx512(const int32_t* __restrict data,
                                                                                    size_t count, int32_t& out_min,
                                                                                    int32_t& out_max) {
    if (count == 0) {
        return false;
    }
    size_t i = 0;
    int32_t mn = data[0];
    int32_t mx = data[0];

    if (count >= 32) {
        __m512i vmin0 = _mm512_loadu_si512(data);
        __m512i vmin1 = _mm512_loadu_si512(data + 16);
        __m512i vmax0 = vmin0;
        __m512i vmax1 = vmin1;

        for (i = 32; i + 32 <= count; i += 32) {
            const __m512i v0 = _mm512_loadu_si512(data + i);
            const __m512i v1 = _mm512_loadu_si512(data + i + 16);
            vmin0 = _mm512_min_epi32(vmin0, v0);
            vmax0 = _mm512_max_epi32(vmax0, v0);
            vmin1 = _mm512_min_epi32(vmin1, v1);
            vmax1 = _mm512_max_epi32(vmax1, v1);
        }

        __m512i vmin = _mm512_min_epi32(vmin0, vmin1);
        __m512i vmax = _mm512_max_epi32(vmax0, vmax1);
        for (; i + 16 <= count; i += 16) {
            const __m512i v = _mm512_loadu_si512(data + i);
            vmin = _mm512_min_epi32(vmin, v);
            vmax = _mm512_max_epi32(vmax, v);
        }
        mn = _mm512_reduce_min_epi32(vmin);
        mx = _mm512_reduce_max_epi32(vmax);
    } else if (count >= 16) {
        const __m512i v = _mm512_loadu_si512(data);
        i = 16;
        mn = _mm512_reduce_min_epi32(v);
        mx = _mm512_reduce_max_epi32(v);
    }

    for (; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

__attribute__((target("avx512f"))) [[maybe_unused]] static bool minmax_int64_avx512(const int64_t* __restrict data,
                                                                                    size_t count, int64_t& out_min,
                                                                                    int64_t& out_max) {
    if (count == 0) {
        return false;
    }
    size_t i = 0;
    int64_t mn = data[0];
    int64_t mx = data[0];

    if (count >= 16) {
        __m512i vmin0 = _mm512_loadu_si512(data);
        __m512i vmin1 = _mm512_loadu_si512(data + 8);
        __m512i vmax0 = vmin0;
        __m512i vmax1 = vmin1;

        for (i = 16; i + 16 <= count; i += 16) {
            const __m512i v0 = _mm512_loadu_si512(data + i);
            const __m512i v1 = _mm512_loadu_si512(data + i + 8);
            vmin0 = _mm512_min_epi64(vmin0, v0);
            vmax0 = _mm512_max_epi64(vmax0, v0);
            vmin1 = _mm512_min_epi64(vmin1, v1);
            vmax1 = _mm512_max_epi64(vmax1, v1);
        }

        __m512i vmin = _mm512_min_epi64(vmin0, vmin1);
        __m512i vmax = _mm512_max_epi64(vmax0, vmax1);
        for (; i + 8 <= count; i += 8) {
            const __m512i v = _mm512_loadu_si512(data + i);
            vmin = _mm512_min_epi64(vmin, v);
            vmax = _mm512_max_epi64(vmax, v);
        }
        mn = _mm512_reduce_min_epi64(vmin);
        mx = _mm512_reduce_max_epi64(vmax);
    } else if (count >= 8) {
        const __m512i v = _mm512_loadu_si512(data);
        i = 8;
        mn = _mm512_reduce_min_epi64(v);
        mx = _mm512_reduce_max_epi64(v);
    }

    for (; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

#elif defined(__ARM_NEON) && defined(__aarch64__)

// ============================================================================
// ARM64 NEON kernels.
// ============================================================================

inline bool max_offset_length_bounded_neon(const uint32_t* __restrict offsets, size_t count, uint32_t limit,
                                           uint32_t& out_max) {
    uint32x4_t vmax = vdupq_n_u32(0);
    size_t i = 0;

    for (; i + 16 <= count; i += 16) {
        const uint32x4_t d0 = vsubq_u32(vld1q_u32(offsets + i + 1), vld1q_u32(offsets + i));
        const uint32x4_t d1 = vsubq_u32(vld1q_u32(offsets + i + 5), vld1q_u32(offsets + i + 4));
        const uint32x4_t d2 = vsubq_u32(vld1q_u32(offsets + i + 9), vld1q_u32(offsets + i + 8));
        const uint32x4_t d3 = vsubq_u32(vld1q_u32(offsets + i + 13), vld1q_u32(offsets + i + 12));
        const uint32x4_t m = vmaxq_u32(vmaxq_u32(d0, d1), vmaxq_u32(d2, d3));
        if (vmaxvq_u32(m) > limit) {
            return false;
        }
        vmax = vmaxq_u32(vmax, m);
    }

    for (; i + 4 <= count; i += 4) {
        const uint32x4_t diff = vsubq_u32(vld1q_u32(offsets + i + 1), vld1q_u32(offsets + i));
        if (vmaxvq_u32(diff) > limit) {
            return false;
        }
        vmax = vmaxq_u32(vmax, diff);
    }

    uint32_t max_len = vmaxvq_u32(vmax);
    for (; i < count; ++i) {
        const uint32_t len = offsets[i + 1] - offsets[i];
        if (len > limit) {
            return false;
        }
        if (len > max_len) {
            max_len = len;
        }
    }
    out_max = max_len;
    return true;
}

inline bool minmax_int32_neon(const int32_t* __restrict data, size_t count, int32_t& out_min, int32_t& out_max) {
    if (count == 0) {
        return false;
    }
    size_t i = 0;
    int32_t mn = data[0];
    int32_t mx = data[0];

    if (count >= 16) {
        int32x4_t vmin0 = vld1q_s32(data);
        int32x4_t vmin1 = vld1q_s32(data + 4);
        int32x4_t vmin2 = vld1q_s32(data + 8);
        int32x4_t vmin3 = vld1q_s32(data + 12);
        int32x4_t vmax0 = vmin0;
        int32x4_t vmax1 = vmin1;
        int32x4_t vmax2 = vmin2;
        int32x4_t vmax3 = vmin3;

        for (i = 16; i + 16 <= count; i += 16) {
            const int32x4_t v0 = vld1q_s32(data + i);
            const int32x4_t v1 = vld1q_s32(data + i + 4);
            const int32x4_t v2 = vld1q_s32(data + i + 8);
            const int32x4_t v3 = vld1q_s32(data + i + 12);
            vmin0 = vminq_s32(vmin0, v0);
            vmax0 = vmaxq_s32(vmax0, v0);
            vmin1 = vminq_s32(vmin1, v1);
            vmax1 = vmaxq_s32(vmax1, v1);
            vmin2 = vminq_s32(vmin2, v2);
            vmax2 = vmaxq_s32(vmax2, v2);
            vmin3 = vminq_s32(vmin3, v3);
            vmax3 = vmaxq_s32(vmax3, v3);
        }

        int32x4_t vmin = vminq_s32(vminq_s32(vmin0, vmin1), vminq_s32(vmin2, vmin3));
        int32x4_t vmax = vmaxq_s32(vmaxq_s32(vmax0, vmax1), vmaxq_s32(vmax2, vmax3));
        for (; i + 4 <= count; i += 4) {
            const int32x4_t v = vld1q_s32(data + i);
            vmin = vminq_s32(vmin, v);
            vmax = vmaxq_s32(vmax, v);
        }
        mn = vminvq_s32(vmin);
        mx = vmaxvq_s32(vmax);
    } else if (count >= 4) {
        int32x4_t vmin = vld1q_s32(data);
        int32x4_t vmax = vmin;
        for (i = 4; i + 4 <= count; i += 4) {
            const int32x4_t v = vld1q_s32(data + i);
            vmin = vminq_s32(vmin, v);
            vmax = vmaxq_s32(vmax, v);
        }
        mn = vminvq_s32(vmin);
        mx = vmaxvq_s32(vmax);
    }

    for (; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

inline int64x2_t min_s64_neon(int64x2_t a, int64x2_t b) {
    return vbslq_s64(vcgtq_s64(a, b), b, a);
}

inline int64x2_t max_s64_neon(int64x2_t a, int64x2_t b) {
    return vbslq_s64(vcgtq_s64(b, a), b, a);
}

inline bool minmax_int64_neon(const int64_t* __restrict data, size_t count, int64_t& out_min, int64_t& out_max) {
    if (count == 0) {
        return false;
    }
    size_t i = 0;
    int64_t mn = data[0];
    int64_t mx = data[0];

    if (count >= 8) {
        int64x2_t vmin0 = vld1q_s64(data);
        int64x2_t vmin1 = vld1q_s64(data + 2);
        int64x2_t vmin2 = vld1q_s64(data + 4);
        int64x2_t vmin3 = vld1q_s64(data + 6);
        int64x2_t vmax0 = vmin0;
        int64x2_t vmax1 = vmin1;
        int64x2_t vmax2 = vmin2;
        int64x2_t vmax3 = vmin3;

        for (i = 8; i + 8 <= count; i += 8) {
            const int64x2_t v0 = vld1q_s64(data + i);
            const int64x2_t v1 = vld1q_s64(data + i + 2);
            const int64x2_t v2 = vld1q_s64(data + i + 4);
            const int64x2_t v3 = vld1q_s64(data + i + 6);
            vmin0 = min_s64_neon(vmin0, v0);
            vmax0 = max_s64_neon(vmax0, v0);
            vmin1 = min_s64_neon(vmin1, v1);
            vmax1 = max_s64_neon(vmax1, v1);
            vmin2 = min_s64_neon(vmin2, v2);
            vmax2 = max_s64_neon(vmax2, v2);
            vmin3 = min_s64_neon(vmin3, v3);
            vmax3 = max_s64_neon(vmax3, v3);
        }

        int64x2_t vmin = min_s64_neon(min_s64_neon(vmin0, vmin1), min_s64_neon(vmin2, vmin3));
        int64x2_t vmax = max_s64_neon(max_s64_neon(vmax0, vmax1), max_s64_neon(vmax2, vmax3));
        for (; i + 2 <= count; i += 2) {
            const int64x2_t v = vld1q_s64(data + i);
            vmin = min_s64_neon(vmin, v);
            vmax = max_s64_neon(vmax, v);
        }
        mn = std::min(vgetq_lane_s64(vmin, 0), vgetq_lane_s64(vmin, 1));
        mx = std::max(vgetq_lane_s64(vmax, 0), vgetq_lane_s64(vmax, 1));
    } else if (count >= 2) {
        int64x2_t vmin = vld1q_s64(data);
        int64x2_t vmax = vmin;
        for (i = 2; i + 2 <= count; i += 2) {
            const int64x2_t v = vld1q_s64(data + i);
            vmin = min_s64_neon(vmin, v);
            vmax = max_s64_neon(vmax, v);
        }
        mn = std::min(vgetq_lane_s64(vmin, 0), vgetq_lane_s64(vmin, 1));
        mx = std::max(vgetq_lane_s64(vmax, 0), vgetq_lane_s64(vmax, 1));
    }

    for (; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
    }
    out_min = mn;
    out_max = mx;
    return true;
}

#endif

} // namespace detail

// Given monotonically non-decreasing `offsets[0..count]` representing `count`
// element lengths `len[i] = offsets[i + 1] - offsets[i]`, returns `false` as
// soon as any `len[i] > limit` (leaving `out_max` untouched); otherwise sets
// `out_max = max(len[i])` (or `0` if `count == 0`) and returns `true`.
inline bool max_offset_length_bounded(const uint32_t* __restrict offsets, size_t count, uint32_t limit,
                                      uint32_t& out_max) {
    if (count == 0) {
        out_max = 0;
        return true;
    }
#if defined(__GNUC__) && defined(__x86_64__)
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
    if (__builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vbmi2")) {
        return detail::max_offset_length_bounded_avx512(offsets, count, limit, out_max);
    }
#endif
    if (__builtin_cpu_supports("avx2")) {
        return detail::max_offset_length_bounded_avx2(offsets, count, limit, out_max);
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    return detail::max_offset_length_bounded_neon(offsets, count, limit, out_max);
#endif
    return detail::max_offset_length_bounded_scalar(offsets, count, limit, out_max);
}

// Single-pass SIMD min/max over `data[0..count)`. Returns `false` if `count == 0`
// (leaving `out_min` and `out_max` untouched); otherwise stores the exact min
// and max and returns `true`.
inline bool minmax(const int32_t* __restrict data, size_t count, int32_t& out_min, int32_t& out_max) {
    if (count == 0) {
        return false;
    }
#if defined(__GNUC__) && defined(__x86_64__)
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
    if (__builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vbmi2")) {
        return detail::minmax_int32_avx512(data, count, out_min, out_max);
    }
#endif
    if (__builtin_cpu_supports("avx2")) {
        return detail::minmax_int32_avx2(data, count, out_min, out_max);
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    return detail::minmax_int32_neon(data, count, out_min, out_max);
#endif
    return detail::minmax_int32_scalar(data, count, out_min, out_max);
}

inline bool minmax(const int64_t* __restrict data, size_t count, int64_t& out_min, int64_t& out_max) {
    if (count == 0) {
        return false;
    }
#if defined(__GNUC__) && defined(__x86_64__)
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
    if (__builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vbmi2")) {
        return detail::minmax_int64_avx512(data, count, out_min, out_max);
    }
#endif
    if (__builtin_cpu_supports("avx2")) {
        return detail::minmax_int64_avx2(data, count, out_min, out_max);
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    return detail::minmax_int64_neon(data, count, out_min, out_max);
#endif
    return detail::minmax_int64_scalar(data, count, out_min, out_max);
}

} // namespace SIMD
