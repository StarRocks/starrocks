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
#include <cstring>

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace starrocks::simd::block_split_bloom_filter {

inline constexpr uint32_t kBytesPerBlock = 32;
inline constexpr int kBitsSetPerBlock = 8;

// Canonical 8 odd 32-bit salt constants from Putze et al. / Parquet Split Block Bloom Filter spec.
alignas(32) inline constexpr uint32_t kSalt[kBitsSetPerBlock] = {
        0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU, 0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
};

// Portable, unaligned-safe scalar oracle helpers (also used as non-SIMD fallback).
inline void insert_block_scalar(uint8_t* block, uint32_t key) {
    for (int i = 0; i < kBitsSetPerBlock; ++i) {
        const uint32_t mask = 1U << ((key * kSalt[i]) >> 27);
        uint32_t word = 0;
        std::memcpy(&word, block + i * sizeof(uint32_t), sizeof(uint32_t));
        word |= mask;
        std::memcpy(block + i * sizeof(uint32_t), &word, sizeof(uint32_t));
    }
}

inline bool test_block_scalar(const uint8_t* block, uint32_t key) {
    for (int i = 0; i < kBitsSetPerBlock; ++i) {
        const uint32_t mask = 1U << ((key * kSalt[i]) >> 27);
        uint32_t word = 0;
        std::memcpy(&word, block + i * sizeof(uint32_t), sizeof(uint32_t));
        if ((word & mask) == 0) {
            return false;
        }
    }
    return true;
}

namespace detail {

#if defined(__AVX2__)
inline __m256i compute_mask_avx2(uint32_t key) {
    const __m256i v_key = _mm256_set1_epi32(static_cast<int32_t>(key));
    const __m256i v_salt = _mm256_load_si256(reinterpret_cast<const __m256i*>(kSalt));
    const __m256i v_shifts = _mm256_srli_epi32(_mm256_mullo_epi32(v_key, v_salt), 27);
    return _mm256_sllv_epi32(_mm256_set1_epi32(1), v_shifts);
}
#elif defined(__ARM_NEON) && defined(__aarch64__)
inline void compute_mask_neon(uint32_t key, uint32x4_t* mask_lo, uint32x4_t* mask_hi) {
    const uint32x4_t ones = vdupq_n_u32(1);
    const int32x4_t shift_lo = vreinterpretq_s32_u32(vshrq_n_u32(vmulq_n_u32(vld1q_u32(kSalt), key), 27));
    const int32x4_t shift_hi = vreinterpretq_s32_u32(vshrq_n_u32(vmulq_n_u32(vld1q_u32(kSalt + 4), key), 27));
    *mask_lo = vshlq_u32(ones, shift_lo);
    *mask_hi = vshlq_u32(ones, shift_hi);
}
#endif

} // namespace detail

// Set the 8 salt-derived bits for `key` inside a 32-byte Bloom filter block (unaligned-safe).
inline void insert_block(uint8_t* block, uint32_t key) {
#if defined(__AVX2__)
    const __m256i v_block = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(block));
    const __m256i v_mask = detail::compute_mask_avx2(key);
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(block), _mm256_or_si256(v_block, v_mask));
#elif defined(__ARM_NEON) && defined(__aarch64__)
    const uint32x4_t block_lo = vreinterpretq_u32_u8(vld1q_u8(block));
    const uint32x4_t block_hi = vreinterpretq_u32_u8(vld1q_u8(block + 16));
    uint32x4_t mask_lo;
    uint32x4_t mask_hi;
    detail::compute_mask_neon(key, &mask_lo, &mask_hi);
    vst1q_u8(block, vreinterpretq_u8_u32(vorrq_u32(block_lo, mask_lo)));
    vst1q_u8(block + 16, vreinterpretq_u8_u32(vorrq_u32(block_hi, mask_hi)));
#else
    insert_block_scalar(block, key);
#endif
}

// Test whether all 8 salt-derived bits for `key` are set in a 32-byte block (unaligned-safe).
inline bool test_block(const uint8_t* block, uint32_t key) {
#if defined(__AVX2__)
    const __m256i v_block = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(block));
    const __m256i v_mask = detail::compute_mask_avx2(key);
    return _mm256_testc_si256(v_block, v_mask) != 0;
#elif defined(__ARM_NEON) && defined(__aarch64__)
    const uint32x4_t block_lo = vreinterpretq_u32_u8(vld1q_u8(block));
    const uint32x4_t block_hi = vreinterpretq_u32_u8(vld1q_u8(block + 16));
    uint32x4_t mask_lo;
    uint32x4_t mask_hi;
    detail::compute_mask_neon(key, &mask_lo, &mask_hi);
    const uint32x4_t diff = vorrq_u32(vbicq_u32(mask_lo, block_lo), vbicq_u32(mask_hi, block_hi));
    return vmaxvq_u32(diff) == 0;
#else
    return test_block_scalar(block, key);
#endif
}

} // namespace starrocks::simd::block_split_bloom_filter
