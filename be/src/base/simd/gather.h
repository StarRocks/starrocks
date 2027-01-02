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

#include <type_traits>
#ifdef __AVX2__
#include <emmintrin.h>
#include <immintrin.h>
#endif

#include <cstddef>
#include <cstdint>

namespace starrocks {

struct SIMDGather {
    // https://johnysswlab.com/when-vectorization-hits-the-memory-wall-investigating-the-avx2-memory-gather-instruction
    // 512K
    static constexpr const int max_process_size = 512 * 1024;
    // b[i] = a[c[i]];
    // T was int32_t or uint32_t
    template <class TB, class TC>
    static void gather(TB* b, const int16_t* a, const TC* c, size_t buckets, int num_rows) {
        static_assert(sizeof(TB) == 4);
        static_assert(std::is_integral_v<TB>);
        static_assert(sizeof(TC) == 4);
        static_assert(std::is_integral_v<TC>);
        int i = 0;
#ifdef __AVX2__
        if (buckets > 0 && buckets < max_process_size && num_rows >= 8) {
            // _mm256_i32gather_epi32 loads 4 bytes starting at a + c[k]. To avoid reading 2 bytes past
            // a + buckets when c[k] == buckets - 1, pre-fill lanes with a[buckets - 1] and only gather
            // lanes where c[k] < buckets - 1, then arithmetic sign-extend the lower 16 bits of each
            // 32-bit lane to match the scalar tail and non-AVX2 paths.
            const int32_t last_bucket = static_cast<int32_t>(buckets - 1);
            const __m256i last_idx = _mm256_set1_epi32(last_bucket);
            const __m256i last_val = _mm256_set1_epi32(static_cast<int32_t>(a[last_bucket]));
            for (; i + 8 <= num_rows; i += 8) {
                __m256i loaded = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(c));
                __m256i gather_mask = _mm256_cmpgt_epi32(last_idx, loaded);
                __m256i gathered = _mm256_mask_i32gather_epi32(last_val, reinterpret_cast<const int32_t*>(a), loaded,
                                                               gather_mask, 2);
                __m256i extended = _mm256_srai_epi32(_mm256_slli_epi32(gathered, 16), 16);
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(b), extended);
                c += 8;
                b += 8;
            }
            _mm256_zeroupper();
        }
#else
        (void)buckets;
#endif
        for (; i < num_rows; i++) {
            *b = a[*c];
            b++;
            c++;
        }
    }

    static constexpr uint32_t simd_register_bitwidth() {
#ifdef __AVX2__
        return 256;
#elif defined(__ARM_NEON) && defined(__aarch64__)
        return 128;
#else
        return 128;
#endif
    }

    /// dest[i] = src[indexes[i]]
    template <typename DataType, typename IndexType>
    static void gather(DataType* dest, const DataType* src, const IndexType* indexes, size_t num_rows) {
        static_assert(std::is_integral_v<IndexType>);

        static constexpr uint32_t SIMD_WIDTH = simd_register_bitwidth();
        static constexpr uint32_t NUM_BATCH_VALUES = SIMD_WIDTH / (8 * sizeof(DataType));

        size_t i = 0;

        // Skip batch processing when NUM_BATCH_VALUES = 0 to avoid infinite loop
        // This happens for large data types (e.g., int256_t) on small SIMD registers (e.g., ARM NEON 128-bit)
        if constexpr (NUM_BATCH_VALUES > 0) {
            DataType buffer[NUM_BATCH_VALUES];

            for (; i + NUM_BATCH_VALUES <= num_rows; i += NUM_BATCH_VALUES) {
                for (int j = 0; j < NUM_BATCH_VALUES; j++) {
                    buffer[j] = src[indexes[i + j]];
                }

                for (int j = 0; j < NUM_BATCH_VALUES; j++) {
                    dest[i + j] = buffer[j];
                }
            }
        }

        for (; i < num_rows; i++) {
            dest[i] = src[indexes[i]];
        }
    }

    /// dest[i] = is_filtered[i] == 0 ? src[indexes[i]] : 0
    template <typename DataType, typename IndexType, typename CondType>
    static void gather(DataType* dest, const DataType* src, const IndexType* indexes, const CondType* is_filtered,
                       size_t num_rows) {
        static_assert(std::is_integral_v<IndexType>);

        static constexpr uint32_t SIMD_WIDTH = simd_register_bitwidth();
        static constexpr uint32_t NUM_BATCH_VALUES = SIMD_WIDTH / (8 * sizeof(DataType));

        size_t i = 0;

        // Skip batch processing when NUM_BATCH_VALUES = 0 to avoid infinite loop
        // This happens for large data types (e.g., int256_t) on small SIMD registers (e.g., ARM NEON 128-bit)
        if constexpr (NUM_BATCH_VALUES > 0) {
            DataType buffer[NUM_BATCH_VALUES];

            for (; i + NUM_BATCH_VALUES <= num_rows; i += NUM_BATCH_VALUES) {
                for (int j = 0; j < NUM_BATCH_VALUES; j++) {
                    if (is_filtered[i + j] == 0) {
                        buffer[j] = src[indexes[i + j]];
                    } else {
                        buffer[j] = 0;
                    }
                }

                for (int j = 0; j < NUM_BATCH_VALUES; j++) {
                    dest[i + j] = buffer[j];
                }
            }
        }

        for (; i < num_rows; i++) {
            if (is_filtered[i] == 0) {
                dest[i] = src[indexes[i]];
            } else {
                dest[i] = 0;
            }
        }
    }
};
} // namespace starrocks
