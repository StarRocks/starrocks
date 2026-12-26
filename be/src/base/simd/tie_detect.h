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
#include <cstring>
#include <type_traits>

#include "base/simd/multi_version.h"

#if defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
#include <arm_neon.h>
#endif

namespace SIMD {

namespace detail {

// Scalar fallback over stride-2 interleaved pairs {Key key; Key payload;} starting at index `start_j` (>= 1).
// Uses memcpy over byte offsets so callers passing pointers to trivially-copyable pair structs obey strict aliasing.
template <typename Key>
inline void detect_ties_scalar_stride2(const Key* interleaved_pairs, size_t start_j, size_t n, uint8_t* tie,
                                       bool& has_ties) {
    static_assert(std::is_same_v<Key, uint32_t> || std::is_same_v<Key, uint64_t>,
                  "detect_ties_scalar_stride2 only supports uint32_t and uint64_t keys");
    if (n <= 1 || start_j >= n) {
        return;
    }
    const size_t begin = (start_j < 1) ? 1 : start_j;
    const auto* base = reinterpret_cast<const unsigned char*>(interleaved_pairs);
    constexpr size_t kStride = 2 * sizeof(Key);

    Key prev{};
    std::memcpy(&prev, base + (begin - 1) * kStride, sizeof(Key));
    for (size_t j = begin; j < n; ++j) {
        Key curr{};
        std::memcpy(&curr, base + j * kStride, sizeof(Key));
        uint8_t eq = static_cast<uint8_t>(tie[j] != 0) & static_cast<uint8_t>(prev == curr);
        tie[j] = eq;
        has_ties |= (eq != 0);
        prev = curr;
    }
}

#if defined(__GNUC__) && defined(__x86_64__)
inline bool cpu_supports_avx512bw() noexcept {
#if defined(ADDRESS_SANITIZER) || defined(__SANITIZE_ADDRESS__)
    return false;
#else
    static const bool supported = __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512bw");
    return supported;
#endif
}

inline bool cpu_supports_avx2() noexcept {
    static const bool supported = __builtin_cpu_supports("avx2");
    return supported;
}

// Processes 8 stride-2 uint32_t pairs (64 bytes) per iteration starting at index `j` (>= 1).
// Returns the first unprocessed index in [j, n].
MFV_AVX512BW(size_t detect_ties_avx512_u32(const uint32_t* interleaved_pairs, size_t j, size_t n, uint8_t* tie,
                                           bool& has_ties) {
    if (n <= 1 || j >= n) {
        return j;
    }
    if (j < 1) {
        j = 1;
    }
    for (; j + 8 <= n; j += 8) {
        __m512i vprev = _mm512_loadu_si512(reinterpret_cast<const void*>(interleaved_pairs + 2 * (j - 1)));
        __m512i vcurr = _mm512_loadu_si512(reinterpret_cast<const void*>(interleaved_pairs + 2 * j));
        uint32_t mask = static_cast<uint32_t>(_mm512_cmpeq_epi32_mask(vprev, vcurr));
        uint8_t any = 0;
        for (size_t k = 0; k < 8; ++k) {
            uint8_t eq = static_cast<uint8_t>(((mask >> (2 * k)) & 1U) & static_cast<uint32_t>(tie[j + k] != 0));
            tie[j + k] = eq;
            any |= eq;
        }
        has_ties |= (any != 0);
    }
    return j;
})

// Processes 4 stride-2 uint64_t pairs (64 bytes) per iteration starting at index `j` (>= 1).
// Returns the first unprocessed index in [j, n].
MFV_AVX512BW(size_t detect_ties_avx512_u64(const uint64_t* interleaved_pairs, size_t j, size_t n, uint8_t* tie,
                                           bool& has_ties) {
    if (n <= 1 || j >= n) {
        return j;
    }
    if (j < 1) {
        j = 1;
    }
    for (; j + 4 <= n; j += 4) {
        __m512i vprev = _mm512_loadu_si512(reinterpret_cast<const void*>(interleaved_pairs + 2 * (j - 1)));
        __m512i vcurr = _mm512_loadu_si512(reinterpret_cast<const void*>(interleaved_pairs + 2 * j));
        uint32_t mask = static_cast<uint32_t>(_mm512_cmpeq_epi64_mask(vprev, vcurr));
        uint8_t eq0 = static_cast<uint8_t>(((mask >> 0) & 1U) & static_cast<uint32_t>(tie[j] != 0));
        uint8_t eq1 = static_cast<uint8_t>(((mask >> 2) & 1U) & static_cast<uint32_t>(tie[j + 1] != 0));
        uint8_t eq2 = static_cast<uint8_t>(((mask >> 4) & 1U) & static_cast<uint32_t>(tie[j + 2] != 0));
        uint8_t eq3 = static_cast<uint8_t>(((mask >> 6) & 1U) & static_cast<uint32_t>(tie[j + 3] != 0));
        tie[j] = eq0;
        tie[j + 1] = eq1;
        tie[j + 2] = eq2;
        tie[j + 3] = eq3;
        has_ties |= ((eq0 | eq1 | eq2 | eq3) != 0);
    }
    return j;
})

// Processes 4 stride-2 uint32_t pairs (32 bytes) per iteration starting at index `j` (>= 1).
// Returns the first unprocessed index in [j, n].
MFV_AVX2(size_t detect_ties_avx2_u32(const uint32_t* interleaved_pairs, size_t j, size_t n, uint8_t* tie,
                                     bool& has_ties) {
    if (n <= 1 || j >= n) {
        return j;
    }
    if (j < 1) {
        j = 1;
    }
    for (; j + 4 <= n; j += 4) {
        __m256i vprev = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(interleaved_pairs + 2 * (j - 1)));
        __m256i vcurr = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(interleaved_pairs + 2 * j));
        __m256i cmp = _mm256_cmpeq_epi32(vprev, vcurr);
        uint32_t mask = static_cast<uint32_t>(_mm256_movemask_ps(_mm256_castsi256_ps(cmp)));
        uint8_t eq0 = static_cast<uint8_t>(((mask >> 0) & 1U) & static_cast<uint32_t>(tie[j] != 0));
        uint8_t eq1 = static_cast<uint8_t>(((mask >> 2) & 1U) & static_cast<uint32_t>(tie[j + 1] != 0));
        uint8_t eq2 = static_cast<uint8_t>(((mask >> 4) & 1U) & static_cast<uint32_t>(tie[j + 2] != 0));
        uint8_t eq3 = static_cast<uint8_t>(((mask >> 6) & 1U) & static_cast<uint32_t>(tie[j + 3] != 0));
        tie[j] = eq0;
        tie[j + 1] = eq1;
        tie[j + 2] = eq2;
        tie[j + 3] = eq3;
        has_ties |= ((eq0 | eq1 | eq2 | eq3) != 0);
    }
    return j;
})

// Processes 2 stride-2 uint64_t pairs (32 bytes) per iteration starting at index `j` (>= 1).
// Returns the first unprocessed index in [j, n].
MFV_AVX2(size_t detect_ties_avx2_u64(const uint64_t* interleaved_pairs, size_t j, size_t n, uint8_t* tie,
                                     bool& has_ties) {
    if (n <= 1 || j >= n) {
        return j;
    }
    if (j < 1) {
        j = 1;
    }
    for (; j + 2 <= n; j += 2) {
        __m256i vprev = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(interleaved_pairs + 2 * (j - 1)));
        __m256i vcurr = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(interleaved_pairs + 2 * j));
        __m256i cmp = _mm256_cmpeq_epi64(vprev, vcurr);
        uint32_t mask = static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(cmp)));
        uint8_t eq0 = static_cast<uint8_t>(((mask >> 0) & 1U) & static_cast<uint32_t>(tie[j] != 0));
        uint8_t eq1 = static_cast<uint8_t>(((mask >> 2) & 1U) & static_cast<uint32_t>(tie[j + 1] != 0));
        tie[j] = eq0;
        tie[j + 1] = eq1;
        has_ties |= ((eq0 | eq1) != 0);
    }
    return j;
})
#endif // defined(__GNUC__) && defined(__x86_64__)

#if defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
inline size_t detect_ties_neon_u32(const uint32_t* interleaved_pairs, size_t j, size_t n, uint8_t* tie,
                                   bool& has_ties) {
    if (n <= 1 || j >= n) {
        return j;
    }
    if (j < 1) {
        j = 1;
    }
    for (; j + 4 <= n; j += 4) {
        uint32x4x2_t prev_pair = vld2q_u32(interleaved_pairs + 2 * (j - 1));
        uint32x4x2_t curr_pair = vld2q_u32(interleaved_pairs + 2 * j);
        uint32x4_t cmp = vceqq_u32(prev_pair.val[0], curr_pair.val[0]);
        uint32x4_t eq32 = vshrq_n_u32(cmp, 31);
        uint16x4_t eq16 = vmovn_u32(eq32);
        uint8x8_t eq8 = vmovn_u16(vcombine_u16(eq16, vdup_n_u16(0)));

        uint32_t existing_raw = 0;
        std::memcpy(&existing_raw, &tie[j], 4);
        uint8x8_t tie_bytes = vreinterpret_u8_u32(vdup_n_u32(existing_raw));
        uint8x8_t tie_nz = vand_u8(vtst_u8(tie_bytes, tie_bytes), vdup_n_u8(1));
        uint8x8_t res8 = vand_u8(eq8, tie_nz);

        uint32_t out_raw = vget_lane_u32(vreinterpret_u32_u8(res8), 0);
        std::memcpy(&tie[j], &out_raw, 4);
        has_ties |= (out_raw != 0);
    }
    return j;
}

inline size_t detect_ties_neon_u64(const uint64_t* interleaved_pairs, size_t j, size_t n, uint8_t* tie,
                                   bool& has_ties) {
    if (n <= 1 || j >= n) {
        return j;
    }
    if (j < 1) {
        j = 1;
    }
    for (; j + 2 <= n; j += 2) {
        uint64x2x2_t prev_pair = vld2q_u64(interleaved_pairs + 2 * (j - 1));
        uint64x2x2_t curr_pair = vld2q_u64(interleaved_pairs + 2 * j);
        uint64x2_t cmp = vceqq_u64(prev_pair.val[0], curr_pair.val[0]);
        uint8_t eq0 = static_cast<uint8_t>((vgetq_lane_u64(cmp, 0) & 1ULL) & static_cast<uint64_t>(tie[j] != 0));
        uint8_t eq1 = static_cast<uint8_t>((vgetq_lane_u64(cmp, 1) & 1ULL) & static_cast<uint64_t>(tie[j + 1] != 0));
        tie[j] = eq0;
        tie[j + 1] = eq1;
        has_ties |= ((eq0 | eq1) != 0);
    }
    return j;
}
#endif // defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)

} // namespace detail

// Detects adjacent equal 32-bit keys across `n` interleaved 8-byte {uint32_t key; uint32_t payload;} pairs.
// For each j in [1, n), updates:
//   tie[j] = static_cast<uint8_t>((tie[j] != 0) && (interleaved_pairs[2 * (j - 1)] == interleaved_pairs[2 * j]))
// Leaves tie[0] untouched, returns immediately if n <= 1, and ORs any detected tie into `range_has_ties`.
inline void detect_adjacent_ties_stride2(const uint32_t* interleaved_pairs, size_t n, uint8_t* tie,
                                         bool& range_has_ties) {
    if (n <= 1) {
        return;
    }
    bool has_ties = false;
    size_t j = 1;

#if defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
    j = detail::detect_ties_neon_u32(interleaved_pairs, j, n, tie, has_ties);
#elif defined(__GNUC__) && defined(__x86_64__)
    if (detail::cpu_supports_avx512bw()) {
        j = detail::detect_ties_avx512_u32(interleaved_pairs, j, n, tie, has_ties);
    }
    if (detail::cpu_supports_avx2()) {
        j = detail::detect_ties_avx2_u32(interleaved_pairs, j, n, tie, has_ties);
    }
#endif

    detail::detect_ties_scalar_stride2<uint32_t>(interleaved_pairs, j, n, tie, has_ties);
    range_has_ties |= has_ties;
}

// Detects adjacent equal 64-bit keys across `n` interleaved 16-byte {uint64_t key; uint64_t payload;} pairs.
// For each j in [1, n), updates:
//   tie[j] = static_cast<uint8_t>((tie[j] != 0) && (interleaved_pairs[2 * (j - 1)] == interleaved_pairs[2 * j]))
// Leaves tie[0] untouched, returns immediately if n <= 1, and ORs any detected tie into `range_has_ties`.
inline void detect_adjacent_ties_stride2(const uint64_t* interleaved_pairs, size_t n, uint8_t* tie,
                                         bool& range_has_ties) {
    if (n <= 1) {
        return;
    }
    bool has_ties = false;
    size_t j = 1;

#if defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
    j = detail::detect_ties_neon_u64(interleaved_pairs, j, n, tie, has_ties);
#elif defined(__GNUC__) && defined(__x86_64__)
    if (detail::cpu_supports_avx512bw()) {
        j = detail::detect_ties_avx512_u64(interleaved_pairs, j, n, tie, has_ties);
    }
    if (detail::cpu_supports_avx2()) {
        j = detail::detect_ties_avx2_u64(interleaved_pairs, j, n, tie, has_ties);
    }
#endif

    detail::detect_ties_scalar_stride2<uint64_t>(interleaved_pairs, j, n, tie, has_ties);
    range_has_ties |= has_ties;
}

// Typed convenience overload for any standard-layout, trivially-copyable pair struct `Item`
// whose `Key` (`uint32_t` or `uint64_t`) sits at byte offset 0 and `sizeof(Item) == 2 * sizeof(Key)`.
template <typename Key, typename Item>
inline void detect_adjacent_ties_stride2(const Item* items, size_t n, uint8_t* tie, bool& range_has_ties) {
    static_assert(std::is_same_v<Key, uint32_t> || std::is_same_v<Key, uint64_t>, "Key must be uint32_t or uint64_t");
    static_assert(sizeof(Item) == 2 * sizeof(Key), "Item size must equal 2 * sizeof(Key)");
    static_assert(alignof(Item) >= alignof(Key), "Item alignment must be at least alignof(Key)");
    static_assert(std::is_standard_layout_v<Item> && std::is_trivially_copyable_v<Item>,
                  "Item must be standard-layout and trivially copyable");
    detect_adjacent_ties_stride2(reinterpret_cast<const Key*>(items), n, tie, range_has_ties);
}

// Generic scalar adjacent-pair tie detection over contiguous items `items[0..n)`.
// Updates tie[j] = static_cast<uint8_t>((tie[j] != 0) && (items[j - 1] == items[j])) for j in [1, n).
template <typename T>
inline void detect_adjacent_ties_scalar(const T* items, size_t n, uint8_t* tie, bool& range_has_ties) {
    if (n <= 1) {
        return;
    }
    bool has_ties = false;
    for (size_t j = 1; j < n; ++j) {
        uint8_t eq = static_cast<uint8_t>(tie[j] != 0) & static_cast<uint8_t>(items[j - 1] == items[j]);
        tie[j] = eq;
        has_ties |= (eq != 0);
    }
    range_has_ties |= has_ties;
}

} // namespace SIMD
