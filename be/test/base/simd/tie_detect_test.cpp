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

#include "base/simd/tie_detect.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace starrocks {
namespace {

constexpr size_t kTestSizes[] = {0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65};

template <typename Key>
struct Stride2Pair {
    Key key;
    Key payload;
};

template <typename Key>
std::vector<Key> make_interleaved(const std::vector<Key>& keys, bool distinct_payloads) {
    std::vector<Key> pairs(keys.size() * 2);
    for (size_t i = 0; i < keys.size(); ++i) {
        pairs[2 * i] = keys[i];
        pairs[2 * i + 1] = distinct_payloads ? static_cast<Key>(0x9E3779B9u + i) : static_cast<Key>(0xCAFEBABEu);
    }
    return pairs;
}

template <typename Key>
void run_scalar_oracle(const std::vector<Key>& pairs, size_t n, std::vector<uint8_t>& tie, bool& has_ties) {
    bool local_ties = false;
    SIMD::detail::detect_ties_scalar_stride2<Key>(pairs.data(), 1, n, tie.data(), local_ties);
    has_ties |= local_ties;
}

template <typename Key>
void verify_all_kernels(const std::vector<Key>& keys, const std::vector<uint8_t>& initial_tie, bool initial_has_ties,
                        bool distinct_payloads) {
    const size_t n = keys.size();
    const auto pairs = make_interleaved(keys, distinct_payloads);

    std::vector<uint8_t> expected_tie = initial_tie;
    bool expected_has_ties = initial_has_ties;
    run_scalar_oracle(pairs, n, expected_tie, expected_has_ties);

    // Public stride-2 dispatcher.
    {
        std::vector<uint8_t> tie = initial_tie;
        bool has_ties = initial_has_ties;
        SIMD::detect_adjacent_ties_stride2(pairs.data(), n, tie.data(), has_ties);
        ASSERT_EQ(tie, expected_tie) << "dispatcher n=" << n;
        ASSERT_EQ(has_ties, expected_has_ties) << "dispatcher n=" << n;
    }

    // Typed struct stride-2 overload.
    {
        std::vector<Stride2Pair<Key>> items(n);
        for (size_t i = 0; i < n; ++i) {
            items[i] = {pairs[2 * i], pairs[2 * i + 1]};
        }
        std::vector<uint8_t> tie = initial_tie;
        bool has_ties = initial_has_ties;
        SIMD::detect_adjacent_ties_stride2<Key>(items.data(), n, tie.data(), has_ties);
        ASSERT_EQ(tie, expected_tie) << "typed-pair n=" << n;
        ASSERT_EQ(has_ties, expected_has_ties) << "typed-pair n=" << n;
    }

    // Generic contiguous scalar helper.
    {
        std::vector<uint8_t> tie = initial_tie;
        bool has_ties = initial_has_ties;
        SIMD::detect_adjacent_ties_scalar(keys.data(), n, tie.data(), has_ties);
        ASSERT_EQ(tie, expected_tie) << "scalar n=" << n;
        ASSERT_EQ(has_ties, expected_has_ties) << "scalar n=" << n;
    }

#if defined(__GNUC__) && defined(__x86_64__)
    if (__builtin_cpu_supports("avx2")) {
        std::vector<uint8_t> tie = initial_tie;
        bool local_ties = false;
        size_t j = 1;
        if constexpr (sizeof(Key) == 4) {
            j = SIMD::detail::detect_ties_avx2_u32(pairs.data(), j, n, tie.data(), local_ties);
        } else {
            j = SIMD::detail::detect_ties_avx2_u64(pairs.data(), j, n, tie.data(), local_ties);
        }
        SIMD::detail::detect_ties_scalar_stride2<Key>(pairs.data(), j, n, tie.data(), local_ties);
        bool has_ties = initial_has_ties | local_ties;
        ASSERT_EQ(tie, expected_tie) << "avx2 n=" << n;
        ASSERT_EQ(has_ties, expected_has_ties) << "avx2 n=" << n;
    }
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
    if (__builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512bw")) {
        std::vector<uint8_t> tie = initial_tie;
        bool local_ties = false;
        size_t j = 1;
        if constexpr (sizeof(Key) == 4) {
            j = SIMD::detail::detect_ties_avx512_u32(pairs.data(), j, n, tie.data(), local_ties);
        } else {
            j = SIMD::detail::detect_ties_avx512_u64(pairs.data(), j, n, tie.data(), local_ties);
        }
        SIMD::detail::detect_ties_scalar_stride2<Key>(pairs.data(), j, n, tie.data(), local_ties);
        bool has_ties = initial_has_ties | local_ties;
        ASSERT_EQ(tie, expected_tie) << "avx512 n=" << n;
        ASSERT_EQ(has_ties, expected_has_ties) << "avx512 n=" << n;
    }
#endif
#elif defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
    {
        std::vector<uint8_t> tie = initial_tie;
        bool local_ties = false;
        size_t j = 1;
        if constexpr (sizeof(Key) == 4) {
            j = SIMD::detail::detect_ties_neon_u32(pairs.data(), j, n, tie.data(), local_ties);
        } else {
            j = SIMD::detail::detect_ties_neon_u64(pairs.data(), j, n, tie.data(), local_ties);
        }
        SIMD::detail::detect_ties_scalar_stride2<Key>(pairs.data(), j, n, tie.data(), local_ties);
        bool has_ties = initial_has_ties | local_ties;
        ASSERT_EQ(tie, expected_tie) << "neon n=" << n;
        ASSERT_EQ(has_ties, expected_has_ties) << "neon n=" << n;
    }
#endif
}

template <typename Key>
void run_pattern_suite() {
    for (size_t n : kTestSizes) {
        // 1. All-equal keys with distinct payloads (payload differences must not clear ties).
        {
            std::vector<Key> keys(n, static_cast<Key>(42));
            std::vector<uint8_t> tie(n, 1);
            if (n > 0) tie[0] = 0xAB;
            verify_all_kernels(keys, tie, false, /*distinct_payloads=*/true);

            // Verify expected semantics directly via dispatcher.
            const auto pairs = make_interleaved(keys, true);
            bool has_ties = false;
            SIMD::detect_adjacent_ties_stride2(pairs.data(), n, tie.data(), has_ties);
            EXPECT_EQ(has_ties, n > 1);
            if (n > 0) {
                EXPECT_EQ(tie[0], 0xAB);
            }
            for (size_t j = 1; j < n; ++j) {
                EXPECT_EQ(tie[j], 1);
            }
        }

        // 2. All-distinct keys with identical payloads (equal payloads must not produce ties).
        {
            std::vector<Key> keys(n);
            for (size_t i = 0; i < n; ++i) keys[i] = static_cast<Key>(i * 3 + 1);
            std::vector<uint8_t> tie(n, 1);
            verify_all_kernels(keys, tie, false, /*distinct_payloads=*/false);
            // Existing range_has_ties == true must be preserved even when no new ties are found.
            verify_all_kernels(keys, tie, true, /*distinct_payloads=*/false);
        }

        // 3. Alternating ties (pairs of equal keys separated by distinct values).
        {
            std::vector<Key> keys(n);
            for (size_t i = 0; i < n; ++i) keys[i] = static_cast<Key>(i / 2);
            std::vector<uint8_t> tie(n, 1);
            verify_all_kernels(keys, tie, false, /*distinct_payloads=*/true);
        }

        // 4. Pre-existing tie[j] == 0 masks out equal keys, and arbitrary non-zero bytes normalize to 0/1.
        {
            std::vector<Key> keys(n);
            std::vector<uint8_t> tie(n);
            for (size_t i = 0; i < n; ++i) {
                keys[i] = static_cast<Key>((i / 3) * 100);
                tie[i] = (i % 3 == 0) ? uint8_t{0} : ((i % 2 == 0) ? uint8_t{0xFF} : uint8_t{2});
            }
            if (n > 0) tie[0] = 0x5A;
            verify_all_kernels(keys, tie, false, /*distinct_payloads=*/true);

            const auto pairs = make_interleaved(keys, true);
            bool has_ties = false;
            SIMD::detect_adjacent_ties_stride2(pairs.data(), n, tie.data(), has_ties);
            if (n > 0) {
                EXPECT_EQ(tie[0], 0x5A);
            }
            for (size_t j = 1; j < n; ++j) {
                EXPECT_LE(tie[j], 1u) << "tie byte must normalize to 0/1 at j=" << j;
            }
        }

        // 5. All-equal keys completely masked out by tie[j] == 0 must leave range_has_ties == false.
        {
            std::vector<Key> keys(n, static_cast<Key>(7));
            std::vector<uint8_t> tie(n, 0);
            verify_all_kernels(keys, tie, false, /*distinct_payloads=*/true);

            const auto pairs = make_interleaved(keys, true);
            bool has_ties = false;
            SIMD::detect_adjacent_ties_stride2(pairs.data(), n, tie.data(), has_ties);
            EXPECT_FALSE(has_ties);
        }
    }
}

} // namespace

TEST(TieDetectTest, Stride2Uint32PatternsAndIsas) {
    run_pattern_suite<uint32_t>();
}

TEST(TieDetectTest, Stride2Uint64PatternsAndIsas) {
    run_pattern_suite<uint64_t>();
}

TEST(TieDetectTest, EmptyAndSingleElementSafety) {
    bool has_ties_false = false;
    bool has_ties_true = true;
    SIMD::detect_adjacent_ties_stride2(static_cast<const uint32_t*>(nullptr), 0, nullptr, has_ties_false);
    SIMD::detect_adjacent_ties_stride2(static_cast<const uint64_t*>(nullptr), 0, nullptr, has_ties_true);
    SIMD::detect_adjacent_ties_scalar(static_cast<const uint32_t*>(nullptr), 0, nullptr, has_ties_false);
    EXPECT_FALSE(has_ties_false);
    EXPECT_TRUE(has_ties_true);

    const uint32_t single_u32[2] = {7, 99};
    uint8_t tie_u32[1] = {0xCC};
    SIMD::detect_adjacent_ties_stride2(single_u32, 1, tie_u32, has_ties_false);
    EXPECT_FALSE(has_ties_false);
    EXPECT_EQ(tie_u32[0], 0xCC);

    const uint64_t single_u64[2] = {7, 99};
    uint8_t tie_u64[1] = {0xDD};
    SIMD::detect_adjacent_ties_stride2(single_u64, 1, tie_u64, has_ties_true);
    EXPECT_TRUE(has_ties_true);
    EXPECT_EQ(tie_u64[0], 0xDD);
}

TEST(TieDetectTest, HighBitKeysUint32AndUint64) {
    // Ensure unsigned high-bit keys (MSB set) compare cleanly without signed-comparison pitfalls.
    const std::vector<uint32_t> keys32 = {0x80000000u, 0x80000000u, 0xFFFFFFFFu, 0xFFFFFFFFu, 0x7FFFFFFFu,
                                          0x80000000u, 0x00000000u, 0x00000000u, 0xFFFFFFFFu, 0xFFFFFFFFu};
    verify_all_kernels(keys32, std::vector<uint8_t>(keys32.size(), 0xFF), false, true);

    const std::vector<uint64_t> keys64 = {0x8000000000000000ull, 0x8000000000000000ull, 0xFFFFFFFFFFFFFFFFull,
                                          0xFFFFFFFFFFFFFFFFull, 0x7FFFFFFFFFFFFFFFull, 0x8000000000000000ull,
                                          0x0000000000000000ull, 0x0000000000000000ull};
    verify_all_kernels(keys64, std::vector<uint8_t>(keys64.size(), 2), false, true);
}

} // namespace starrocks
