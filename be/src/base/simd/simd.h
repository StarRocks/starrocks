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
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <vector>

#ifdef __SSE2__
#include <emmintrin.h>
#elif defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_acle.h>
#include <arm_neon.h>
#endif
#ifdef __AVX2__
#include <emmintrin.h>
#include <immintrin.h>
#endif

namespace SIMD {

template <typename T>
concept Integer8BitType = std::is_same_v<T, int8_t> || std::is_same_v<T, uint8_t>;

template <typename T>
concept Integer32BitType = std::is_same_v<T, int32_t> || std::is_same_v<T, uint32_t>;

// Count the number of zeros of 8-bit integers.
template <Integer8BitType T>
inline size_t count_zero(const T* data, size_t size) {
    if (size == 0) {
        return 0;
    }
    size_t count = 0;
    const T* end = data + size;

#if defined(__AVX2__) && defined(__POPCNT__)
    if (size <= 64) {
        if (size >= 32) {
            const __m256i zero256 = _mm256_setzero_si256();
            const uint32_t m0 = static_cast<uint32_t>(_mm256_movemask_epi8(
                    _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256)));
            const uint32_t m1 = static_cast<uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(
                    _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + size - 32)), zero256)));
            const uint64_t hi = (static_cast<uint64_t>(m1) >> (64 - size)) << 32u;
            return static_cast<size_t>(__builtin_popcountll(static_cast<uint64_t>(m0) | hi));
        }
        if (size >= 16) {
            const __m128i zero16 = _mm_setzero_si128();
            const uint32_t m0 = static_cast<uint32_t>(
                    _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data)), zero16)));
            const uint32_t m1 = static_cast<uint32_t>(_mm_movemask_epi8(
                    _mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data + size - 16)), zero16)));
            const uint32_t hi = (m1 >> (32 - size)) << 16u;
            return static_cast<size_t>(__builtin_popcount(m0 | hi));
        }
        // size in [1, 15]: 4-byte unrolled loop keeps trip count <= 3 and avoids dead auto-vectorized tails.
        size_t rem = size;
        while (rem >= 4) {
            count += (data[0] == 0) + (data[1] == 0) + (data[2] == 0) + (data[3] == 0);
            data += 4;
            rem -= 4;
        }
        while (rem > 0) {
            count += (*data == 0);
            ++data;
            --rem;
        }
        return count;
    }

    const __m256i zero256 = _mm256_setzero_si256();
    if (size >= 256) {
        // 2-accumulator deferred SAD: steps 64 B (one cache line) per iteration so compilers keep
        // strictly sequential cache-line accesses (preventing cold-DRAM prefetcher stalls on Intel Xeon),
        // accumulating up to 255 iterations (16,320 B) per uint8 lane before each horizontal reduction.
        __m256i total_sad = _mm256_setzero_si256();
        size_t rem = size;
        while (rem >= 64) {
            const size_t iters = std::min<size_t>(rem >> 6u, 255);
            __m256i acc0 = _mm256_setzero_si256();
            __m256i acc1 = _mm256_setzero_si256();
            const T* chunk_end = data + (iters << 6u);
            for (; data < chunk_end; data += 64) {
                acc0 = _mm256_sub_epi8(
                        acc0, _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256));
                acc1 = _mm256_sub_epi8(
                        acc1,
                        _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 32)), zero256));
            }
            const __m256i s01 = _mm256_add_epi64(_mm256_sad_epu8(acc0, zero256), _mm256_sad_epu8(acc1, zero256));
            total_sad = _mm256_add_epi64(total_sad, s01);
            rem -= (iters << 6u);
        }
        const __m128i sad128 = _mm_add_epi64(_mm256_castsi256_si128(total_sad), _mm256_extracti128_si256(total_sad, 1));
        count += static_cast<size_t>(_mm_cvtsi128_si64(sad128) + _mm_extract_epi64(sad128, 1));
        if (rem == 0) {
            return count;
        }
        if (rem >= 32) {
            const uint32_t m = static_cast<uint32_t>(_mm256_movemask_epi8(
                    _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256)));
            count += static_cast<size_t>(__builtin_popcount(m));
            rem -= 32;
        }
        if (rem > 0) {
            const uint32_t m = static_cast<uint32_t>(_mm256_movemask_epi8(
                    _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(end - 32)), zero256)));
            count += static_cast<size_t>(__builtin_popcount(m >> (32 - rem)));
        }
        return count;
    }

    // 65..255 bytes: 64-byte movemask + popcnt64 (avoids SAD epilogue overhead on medium sizes).
    const T* end64 = data + (size & ~size_t(63));
    for (; data < end64; data += 64) {
        const uint32_t m0 = static_cast<uint32_t>(_mm256_movemask_epi8(
                _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256)));
        const uint32_t m1 = static_cast<uint32_t>(_mm256_movemask_epi8(
                _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 32)), zero256)));
        count += static_cast<size_t>(
                __builtin_popcountll(static_cast<uint64_t>(m0) | (static_cast<uint64_t>(m1) << 32u)));
    }
    size_t rem = size & size_t(63);
    if (rem == 0) {
        return count;
    }
    if (rem >= 32) {
        const uint32_t m = static_cast<uint32_t>(_mm256_movemask_epi8(
                _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256)));
        count += static_cast<size_t>(__builtin_popcount(m));
        rem -= 32;
    }
    if (rem > 0) {
        const uint32_t m = static_cast<uint32_t>(_mm256_movemask_epi8(
                _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(end - 32)), zero256)));
        count += static_cast<size_t>(__builtin_popcount(m >> (32 - rem)));
    }
    return count;
#elif defined(__SSE2__) && defined(__POPCNT__)
    const __m128i zero16 = _mm_setzero_si128();
    const T* end64 = data + (size & ~size_t(63));

    for (; data < end64; data += 64) {
        count += __builtin_popcountll(static_cast<uint64_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(
                                              _mm_loadu_si128(reinterpret_cast<const __m128i*>(data)), zero16))) |
                                      (static_cast<uint64_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(
                                               _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 16)), zero16)))
                                       << 16u) |
                                      (static_cast<uint64_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(
                                               _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 32)), zero16)))
                                       << 32u) |
                                      (static_cast<uint64_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(
                                               _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 48)), zero16)))
                                       << 48u));
    }

    const size_t tail_bytes = static_cast<size_t>(end - data);
    const T* end16 = data + (tail_bytes & ~size_t(15));
    for (; data < end16; data += 16) {
        count += __builtin_popcount(static_cast<uint32_t>(
                _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data)), zero16))));
    }

    const size_t rem = static_cast<size_t>(end - data);
    if (rem > 0 && size >= 16) {
        const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(end - 16));
        const uint32_t m = static_cast<uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, _mm_setzero_si128())));
        count += __builtin_popcount(m >> (16 - rem));
        return count;
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    if (size < 16) {
        size_t rem = size;
        while (rem >= 4) {
            count += (data[0] == 0) + (data[1] == 0) + (data[2] == 0) + (data[3] == 0);
            data += 4;
            rem -= 4;
        }
        while (rem > 0) {
            count += (*data == 0);
            ++data;
            --rem;
        }
        return count;
    }

    const uint8x16_t zero_vec = vdupq_n_u8(0);
    size_t rem = size;

    // 4-accumulator deferred NEON: 64 B/iter across up to 255 iterations (16,320 B) per reduction,
    // breaking single-accumulator serial latency chains on wide out-of-order cores (e.g. Neoverse V2).
    while (rem >= 64) {
        const size_t iters = std::min<size_t>(rem >> 6u, 255);
        uint8x16_t acc0 = vdupq_n_u8(0);
        uint8x16_t acc1 = vdupq_n_u8(0);
        uint8x16_t acc2 = vdupq_n_u8(0);
        uint8x16_t acc3 = vdupq_n_u8(0);
        const T* chunk_end = data + (iters << 6u);
        for (; data < chunk_end; data += 64) {
            const uint8_t* udata = reinterpret_cast<const uint8_t*>(data);
            acc0 = vsubq_u8(acc0, vceqq_u8(vld1q_u8(udata), zero_vec));
            acc1 = vsubq_u8(acc1, vceqq_u8(vld1q_u8(udata + 16), zero_vec));
            acc2 = vsubq_u8(acc2, vceqq_u8(vld1q_u8(udata + 32), zero_vec));
            acc3 = vsubq_u8(acc3, vceqq_u8(vld1q_u8(udata + 48), zero_vec));
        }
        uint16x8_t sum16 = vaddl_u8(vget_low_u8(acc0), vget_high_u8(acc0));
        sum16 = vaddw_u8(sum16, vget_low_u8(acc1));
        sum16 = vaddw_u8(sum16, vget_high_u8(acc1));
        sum16 = vaddw_u8(sum16, vget_low_u8(acc2));
        sum16 = vaddw_u8(sum16, vget_high_u8(acc2));
        sum16 = vaddw_u8(sum16, vget_low_u8(acc3));
        sum16 = vaddw_u8(sum16, vget_high_u8(acc3));
        count += vaddlvq_u16(sum16);
        rem -= (iters << 6u);
    }

    if (rem == 0) {
        return count;
    }

    uint8x16_t tail_acc = vdupq_n_u8(0);
    while (rem >= 16) {
        tail_acc = vsubq_u8(tail_acc, vceqq_u8(vld1q_u8(reinterpret_cast<const uint8_t*>(data)), zero_vec));
        data += 16;
        rem -= 16;
    }
    if (rem > 0) {
        static constexpr uint8_t kLaneIdx[16] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
        const uint8x16_t keep = vcgeq_u8(vld1q_u8(kLaneIdx), vdupq_n_u8(static_cast<uint8_t>(16 - rem)));
        const uint8x16_t eq = vceqq_u8(vld1q_u8(reinterpret_cast<const uint8_t*>(end - 16)), zero_vec);
        tail_acc = vsubq_u8(tail_acc, vandq_u8(eq, keep));
    }
    count += vaddlvq_u8(tail_acc);
    return count;
#endif

    for (; data < end; ++data) {
        count += (*data == 0);
    }
    return count;
}

// Count the number of zeros of 32-bit integers.
template <Integer32BitType T>
inline size_t count_zero(const T* data, size_t size) {
    if (size == 0) {
        return 0;
    }
    size_t count = 0;
    const T* end = data + size;

#if defined(__AVX2__) && defined(__POPCNT__)
    if (size <= 16) {
        if (size >= 8) {
            const __m256i zero256 = _mm256_setzero_si256();
            const uint32_t m0 = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                    _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256))));
            const uint32_t m1 = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(_mm256_cmpeq_epi32(
                    _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + size - 8)), zero256))));
            return static_cast<size_t>(__builtin_popcount(m0 | ((m1 >> (16 - size)) << 8u)));
        }
        if (size >= 4) {
            const __m128i zero16 = _mm_setzero_si128();
            const uint32_t m0 = static_cast<uint32_t>(_mm_movemask_ps(_mm_castsi128_ps(
                    _mm_cmpeq_epi32(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data)), zero16))));
            const uint32_t m1 = static_cast<uint32_t>(_mm_movemask_ps(_mm_castsi128_ps(
                    _mm_cmpeq_epi32(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data + size - 4)), zero16))));
            return static_cast<size_t>(__builtin_popcount(m0 | ((m1 >> (8 - size)) << 4u)));
        }
        for (size_t i = 0; i < size; ++i) {
            count += (data[i] == 0);
        }
        return count;
    }

    const __m256i zero256 = _mm256_setzero_si256();
    if (size >= 64) {
        // 4-accumulator vpsubd loop avoids Intel port-0 vmovmskps contention and Clang pack/shuffle
        // lowering; outer chunking at <= 2^30 iterations guarantees each uint32 lane never overflows.
        size_t rem = size;
        while (rem >= 32) {
            const size_t iters = std::min<size_t>(rem >> 5u, size_t(1) << 30u);
            __m256i acc0 = _mm256_setzero_si256();
            __m256i acc1 = _mm256_setzero_si256();
            __m256i acc2 = _mm256_setzero_si256();
            __m256i acc3 = _mm256_setzero_si256();
            const T* chunk_end = data + (iters << 5u);
            for (; data < chunk_end; data += 32) {
                acc0 = _mm256_sub_epi32(
                        acc0, _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256));
                acc1 = _mm256_sub_epi32(
                        acc1,
                        _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 8)), zero256));
                acc2 = _mm256_sub_epi32(
                        acc2,
                        _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 16)), zero256));
                acc3 = _mm256_sub_epi32(
                        acc3,
                        _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 24)), zero256));
            }
            const __m256i s01 = _mm256_add_epi32(acc0, acc1);
            const __m256i s23 = _mm256_add_epi32(acc2, acc3);
            const __m256i w =
                    _mm256_add_epi64(_mm256_add_epi64(_mm256_cvtepu32_epi64(_mm256_castsi256_si128(s01)),
                                                      _mm256_cvtepu32_epi64(_mm256_extracti128_si256(s01, 1))),
                                     _mm256_add_epi64(_mm256_cvtepu32_epi64(_mm256_castsi256_si128(s23)),
                                                      _mm256_cvtepu32_epi64(_mm256_extracti128_si256(s23, 1))));
            const __m128i w128 = _mm_add_epi64(_mm256_castsi256_si128(w), _mm256_extracti128_si256(w, 1));
            count += static_cast<size_t>(_mm_cvtsi128_si64(w128) + _mm_extract_epi64(w128, 1));
            rem -= (iters << 5u);
        }
        if (rem == 0) {
            return count;
        }
        if (rem >= 16) {
            const uint32_t m0 = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                    _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256))));
            const uint32_t m1 = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                    _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 8)), zero256))));
            count += static_cast<size_t>(__builtin_popcount(m0 | (m1 << 8u)));
            data += 16;
            rem -= 16;
        }
        if (rem >= 8) {
            const uint32_t m = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                    _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256))));
            count += static_cast<size_t>(__builtin_popcount(m));
            rem -= 8;
        }
        if (rem > 0) {
            const uint32_t m = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                    _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(end - 8)), zero256))));
            count += static_cast<size_t>(__builtin_popcount(m >> (8 - rem)));
        }
        return count;
    }

    // 17..63 elements: 16-element AVX2 steps + single overlap tail.
    const T* end16 = data + (size & ~size_t(15));
    for (; data < end16; data += 16) {
        const uint32_t m0 = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256))));
        const uint32_t m1 = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + 8)), zero256))));
        count += static_cast<size_t>(__builtin_popcount(m0 | (m1 << 8u)));
    }
    size_t rem = size & size_t(15);
    if (rem == 0) {
        return count;
    }
    if (rem >= 8) {
        const uint32_t m = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(data)), zero256))));
        count += static_cast<size_t>(__builtin_popcount(m));
        rem -= 8;
    }
    if (rem > 0) {
        const uint32_t m = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(
                _mm256_cmpeq_epi32(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(end - 8)), zero256))));
        count += static_cast<size_t>(__builtin_popcount(m >> (8 - rem)));
    }
    return count;
#elif defined(__SSE2__) && defined(__POPCNT__)
    // Count per 16 ints
    const __m128i zero16 = _mm_setzero_si128();
    const T* end16 = data + (size & ~size_t(15));

    for (; data < end16; data += 16) {
        count += __builtin_popcountll(static_cast<uint64_t>(_mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(
                                              _mm_loadu_si128(reinterpret_cast<const __m128i*>(data)), zero16)))) |
                                      (static_cast<uint64_t>(_mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(
                                               _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 4)), zero16))))
                                       << 4u) |
                                      (static_cast<uint64_t>(_mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(
                                               _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 8)), zero16))))
                                       << 8u) |
                                      (static_cast<uint64_t>(_mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(
                                               _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 12)), zero16))))
                                       << 12u));
    }

    const size_t tail_elems = static_cast<size_t>(end - data);
    const T* end4 = data + (tail_elems & ~size_t(3));
    for (; data < end4; data += 4) {
        count += __builtin_popcount(static_cast<uint32_t>(_mm_movemask_ps(
                _mm_castsi128_ps(_mm_cmpeq_epi32(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data)), zero16)))));
    }

    const size_t rem = static_cast<size_t>(end - data);
    if (rem > 0 && size >= 4) {
        const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(end - 4));
        const uint32_t m =
                static_cast<uint32_t>(_mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(v, _mm_setzero_si128()))));
        count += __builtin_popcount(m >> (4 - rem));
        return count;
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    if (size < 4) {
        for (size_t i = 0; i < size; ++i) {
            count += (data[i] == 0);
        }
        return count;
    }

    const uint32x4_t zero32 = vdupq_n_u32(0);
    size_t rem = size;

    // 4-accumulator vsubq_u32 loop breaks single-accumulator serial latency chains (fixing Clang
    // NEON regressions); chunking at <= 2^29 iterations keeps summed uint32 lanes < 2^31.
    while (rem >= 16) {
        const size_t iters = std::min<size_t>(rem >> 4u, size_t(1) << 29u);
        uint32x4_t acc0 = vdupq_n_u32(0);
        uint32x4_t acc1 = vdupq_n_u32(0);
        uint32x4_t acc2 = vdupq_n_u32(0);
        uint32x4_t acc3 = vdupq_n_u32(0);
        const T* chunk_end = data + (iters << 4u);
        for (; data < chunk_end; data += 16) {
            const uint32_t* udata = reinterpret_cast<const uint32_t*>(data);
            acc0 = vsubq_u32(acc0, vceqq_u32(vld1q_u32(udata), zero32));
            acc1 = vsubq_u32(acc1, vceqq_u32(vld1q_u32(udata + 4), zero32));
            acc2 = vsubq_u32(acc2, vceqq_u32(vld1q_u32(udata + 8), zero32));
            acc3 = vsubq_u32(acc3, vceqq_u32(vld1q_u32(udata + 12), zero32));
        }
        const uint32x4_t sum = vaddq_u32(vaddq_u32(acc0, acc1), vaddq_u32(acc2, acc3));
        count += vaddlvq_u32(sum);
        rem -= (iters << 4u);
    }

    if (rem == 0) {
        return count;
    }

    uint32x4_t tail_acc = vdupq_n_u32(0);
    while (rem >= 4) {
        tail_acc = vsubq_u32(tail_acc, vceqq_u32(vld1q_u32(reinterpret_cast<const uint32_t*>(data)), zero32));
        data += 4;
        rem -= 4;
    }
    if (rem > 0) {
        static constexpr uint32_t kLaneIdx[4] = {0, 1, 2, 3};
        const uint32x4_t keep = vcgeq_u32(vld1q_u32(kLaneIdx), vdupq_n_u32(static_cast<uint32_t>(4 - rem)));
        const uint32x4_t eq = vceqq_u32(vld1q_u32(reinterpret_cast<const uint32_t*>(end - 4)), zero32);
        tail_acc = vsubq_u32(tail_acc, vandq_u32(eq, keep));
    }
    count += vaddlvq_u32(tail_acc);
    return count;
#endif

    for (; data < end; ++data) {
        count += (*data == 0);
    }
    return count;
}

template <typename Container, typename T = typename Container::value_type>
inline size_t count_zero(const Container& nums) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t) || sizeof(T) == sizeof(uint32_t)),
                  "only 8-bit or 32-bit integral types are supported");
    return count_zero(nums.data(), nums.size());
}

template <typename Container, typename T = typename Container::value_type>
inline size_t count_zero(const Container& nums, size_t size) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t) || sizeof(T) == sizeof(uint32_t)),
                  "only 8-bit or 32-bit integral types are supported");
    return count_zero(nums.data(), size);
}

template <typename T>
inline size_t count_nonzero(const T* data, size_t size) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t) || sizeof(T) == sizeof(uint32_t)),
                  "only 8-bit or 32-bit integral types are supported");
    return size - count_zero(data, size);
}

template <typename Container, typename T = typename Container::value_type>
inline size_t count_nonzero(const Container& nums) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t) || sizeof(T) == sizeof(uint32_t)),
                  "only 8-bit or 32-bit integral types are supported");
    return count_nonzero(nums.data(), nums.size());
}

// NOTE: memchr is much faster than a plain SIMD implementation
template <typename Container, typename T = typename Container::value_type>
inline static size_t find_byte(const Container& list, size_t start, size_t count, T byte) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");

    if (start >= list.size()) {
        return start;
    }
    count = std::min(count, list.size() - start);
    const void* p = std::memchr((const void*)(list.data() + start), byte, count);
    if (p == nullptr) {
        return start + count;
    }
    return (T*)p - list.data();
}

template <typename Container, typename T = typename Container::value_type>
inline static size_t find_byte(const Container& list, size_t start, T byte) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");

    if (start >= list.size()) {
        return start;
    }
    const void* p = std::memchr((const void*)(list.data() + start), byte, list.size() - start);
    if (p == nullptr) {
        return list.size();
    }
    return (T*)p - list.data();
}

// Find position for zero byte, return size of list if not found
template <typename Container, typename T = typename Container::value_type>
inline size_t find_zero(const Container& list, size_t start) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return find_byte(list, start, static_cast<T>(0));
}

template <typename Container, typename T = typename Container::value_type>
inline size_t find_zero(const Container& list, size_t start, size_t count) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return find_byte(list, start, count, static_cast<T>(0));
}

template <typename Container, typename T = typename Container::value_type>
inline size_t find_nonzero(const Container& list, size_t start) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return find_byte(list, start, static_cast<T>(1));
}

template <typename Container, typename T = typename Container::value_type>
inline size_t find_nonzero(const Container& list, size_t start, size_t count) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return find_byte(list, start, count, static_cast<T>(1));
}

template <Integer8BitType T>
inline bool contain_zero(const T* data, size_t size) {
    return size > 0 && std::memchr(data, 0, size) != nullptr;
}

template <typename Container, typename T = typename Container::value_type>
inline bool contain_zero(const Container& list) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return contain_zero(reinterpret_cast<const uint8_t*>(list.data()), list.size());
}

template <typename Container, typename T = typename Container::value_type>
inline bool contain_nonzero(const Container& list) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return find_nonzero(list, 0) < list.size();
}

template <typename Container, typename T = typename Container::value_type>
inline bool contain_nonzero(const Container& list, size_t start) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    return find_nonzero(list, start) < list.size();
}

template <typename Container, typename T = typename Container::value_type>
inline bool contain_nonzero(const Container& list, size_t start, size_t count) {
    static_assert(std::is_integral<T>::value && (sizeof(T) == sizeof(uint8_t)),
                  "only 8-bit integral types are supported");
    size_t pos = find_nonzero(list, start, count);
    return pos < list.size() && pos < start + count;
}

/// NOTE that `contains_nonzero_bit` is different from `contain_nonzero`.
/// - `contains_nonzero_bit` returns true if any element of data is not zero.
/// - `contain_nonzero` returns true if any element of data is **ONE**.
template <Integer8BitType T>
inline bool contains_nonzero_bit(const T* data, size_t size) {
    const T* end = data + size;

#if defined(__AVX2__)
    constexpr size_t W = 32;
    const T* end32 = data + (size / W * W);
    for (; data < end32; data += W) {
        const __m256i vdata = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
        if (!_mm256_testz_si256(vdata, vdata)) {
            return true;
        }
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    constexpr size_t W = 16;
    const T* end16 = data + (size / W * W);
    for (; data < end16; data += W) {
        uint8x16_t vdata = vld1q_u8(reinterpret_cast<const uint8_t*>(data));
        if (vmaxvq_u8(vdata) != 0) {
            return true;
        }
    }
#endif

    for (; data < end; ++data) {
        if (*data != 0) {
            return true;
        }
    }

    return false;
}

template <typename Container, typename T = typename Container::value_type>
inline bool contains_nonzero_bit(const Container& data) {
    static_assert(std::is_integral<T>::value && sizeof(T) == sizeof(uint8_t),
                  "only 8-bit integral types are supported");
    return contains_nonzero_bit(data.data(), data.size());
}

/// Check if all bytes are zero (early exit on first non-zero).
/// Equivalent to count_zero(data, size) == size, but faster.
template <Integer8BitType T>
inline bool all_zeros(const T* data, size_t size) {
    return !contains_nonzero_bit(data, size);
}

template <typename Container, typename T = typename Container::value_type>
inline bool all_zeros(const Container& data) {
    static_assert(std::is_integral<T>::value && sizeof(T) == sizeof(uint8_t),
                  "only 8-bit integral types are supported");
    return all_zeros(data.data(), data.size());
}

/// Check if all bytes are non-zero (early exit on first zero).
/// Equivalent to count_zero(data, size) == 0, but faster.
/// Uses memchr for optimal performance (libc is highly optimized for this).
template <Integer8BitType T>
inline bool all_ones(const T* data, size_t size) {
    // memchr is extremely fast for finding a byte - uses SIMD internally in glibc/musl.
    return size == 0 || std::memchr(data, 0, size) == nullptr;
}

template <typename Container, typename T = typename Container::value_type>
inline bool all_ones(const Container& data) {
    static_assert(std::is_integral<T>::value && sizeof(T) == sizeof(uint8_t),
                  "only 8-bit integral types are supported");
    return all_ones(data.data(), data.size());
}

#if defined(__ARM_NEON) && defined(__aarch64__)

/// Returns a 64-bit mask, each 4-bit represents a byte of the input.
/// The input containes 16 bytes and is expected to either 0x00 or 0xff for each byte.
/// The returned 4-bit is 0x if the corresponding byte of the input is 0x00, otherwise it is 0xf.
inline uint64_t get_nibble_mask(uint8x16_t values) {
    // vshrn_n_u16(values, 4) operates on each 16 bits. It right shifts 4 bits and then keeps the low 8 bits.
    // Therefore, 2 bytes of value can be compressed into 1 byte.
    // For example, 0x00'00 -> 0x00, 0xff'00 -> 0xf0, 0x00'ff -> 0x0f, 0xff'ff -> 0xff,
    return vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(values), 4)), 0);
}

#endif

} // namespace SIMD
