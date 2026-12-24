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

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "base/hash/hash.h"
#include "base/string/slice.h"
#include "base/types/int128.h"
#include "exec/join/join_hash_map_helper.h"

namespace starrocks {
namespace {

struct Key16 {
    uint64_t lo;
    uint64_t hi;
};
static_assert(sizeof(Key16) == 16);
static_assert(sizeof(int128_t) == 16);
static_assert(sizeof(Slice) == 16);

constexpr std::array<std::pair<uint32_t, uint32_t>, 4> kBucketConfigs = {{
        {1U, 0U},
        {16U, 4U},
        {1024U, 10U},
        {1U << 20, 20U},
}};

constexpr std::array<size_t, 11> kSliceLengths = {0, 1, 3, 4, 7, 8, 9, 15, 16, 36, 128};

std::string make_pattern_string(size_t len, uint8_t seed) {
    std::string out(len, '\0');
    for (size_t i = 0; i < len; ++i) {
        out[i] = static_cast<char>((i * 131U + seed * 17U + 29U) & 0xFFU);
    }
    return out;
}

TEST(JoinKeyHashTest, Int128ParityBoundsAndDeterminism) {
    const std::vector<int128_t> values = {
            static_cast<int128_t>(0),
            static_cast<int128_t>(1),
            static_cast<int128_t>(-1),
            (static_cast<int128_t>(0x0123456789ABCDEFULL) << 64) | static_cast<int128_t>(0xFEDCBA9876543210ULL),
            (static_cast<int128_t>(0xDEADBEEFCAFEBABEULL) << 64) | static_cast<int128_t>(0x1122334455667788ULL),
    };

    const JoinKeyHash<int128_t> hasher;
    for (const auto& [num_buckets, num_log_buckets] : kBucketConfigs) {
        for (const int128_t val : values) {
            const uint32_t h1 = hasher(val, num_buckets, num_log_buckets);
            const uint32_t h2 = hasher(val, num_buckets, num_log_buckets);
            EXPECT_EQ(h1, h2);
            EXPECT_LT(h1, num_buckets);

            const uint64_t expected_raw = crc_hash_64(&val, sizeof(val), JoinKeyHash<int128_t>::CRC_SEED);
            const uint32_t expected = static_cast<uint32_t>(expected_raw) & (num_buckets - 1);
            EXPECT_EQ(h1, expected);

            // Verify JoinHashMapHelper::calc_bucket_num matches directly.
            EXPECT_EQ(JoinHashMapHelper::calc_bucket_num(val, num_buckets, num_log_buckets), expected);
        }
    }
}

TEST(JoinKeyHashTest, Key16StructParityBoundsAndDeterminism) {
    const std::vector<Key16> keys = {
            {0ULL, 0ULL},
            {1ULL, 0ULL},
            {0ULL, 1ULL},
            {0xFFFFFFFFFFFFFFFFULL, 0xFFFFFFFFFFFFFFFFULL},
            {0x123456789ABCDEF0ULL, 0x0FEDCBA987654321ULL},
    };

    const JoinKeyHash<Key16> hasher;
    for (const auto& [num_buckets, num_log_buckets] : kBucketConfigs) {
        for (const Key16& key : keys) {
            const uint32_t h1 = hasher(key, num_buckets, num_log_buckets);
            const uint32_t h2 = hasher(key, num_buckets, num_log_buckets);
            EXPECT_EQ(h1, h2);
            EXPECT_LT(h1, num_buckets);

            const uint64_t expected_raw = crc_hash_64(&key, sizeof(key), JoinKeyHash<Key16>::CRC_SEED);
            const uint32_t expected = static_cast<uint32_t>(expected_raw) & (num_buckets - 1);
            EXPECT_EQ(h1, expected);

            // Key16 and int128_t with identical bit representation must produce identical hashes.
            int128_t as_i128 = 0;
            std::memcpy(&as_i128, &key, sizeof(as_i128));
            EXPECT_EQ(h1, JoinKeyHash<int128_t>()(as_i128, num_buckets, num_log_buckets));
        }
    }
}

TEST(JoinKeyHashTest, SixteenByteSingleBitSensitivity) {
    constexpr uint32_t kNumBuckets = 1U << 20;
    constexpr uint32_t kLogBuckets = 20U;

    const Key16 base_key{0x243F6A8885A308D3ULL, 0x13198A2E03707344ULL};
    int128_t base_i128 = 0;
    std::memcpy(&base_i128, &base_key, sizeof(base_i128));

    const JoinKeyHash<Key16> key16_hasher;
    const JoinKeyHash<int128_t> i128_hasher;

    const uint32_t base_key16_bucket = key16_hasher(base_key, kNumBuckets, kLogBuckets);
    const uint32_t base_i128_bucket = i128_hasher(base_i128, kNumBuckets, kLogBuckets);
    ASSERT_EQ(base_key16_bucket, base_i128_bucket);

    // Flip every bit in the low 64-bit half.
    for (unsigned bit = 0; bit < 64; ++bit) {
        Key16 mutated = base_key;
        mutated.lo ^= (1ULL << bit);
        int128_t mutated_i128 = 0;
        std::memcpy(&mutated_i128, &mutated, sizeof(mutated_i128));

        const uint32_t mutated_key16_bucket = key16_hasher(mutated, kNumBuckets, kLogBuckets);
        const uint32_t mutated_i128_bucket = i128_hasher(mutated_i128, kNumBuckets, kLogBuckets);
        EXPECT_EQ(mutated_key16_bucket, mutated_i128_bucket);
        EXPECT_NE(mutated_key16_bucket, base_key16_bucket) << "Low half bit " << bit << " did not change bucket";
    }

    // Flip every bit in the high 64-bit half.
    for (unsigned bit = 0; bit < 64; ++bit) {
        Key16 mutated = base_key;
        mutated.hi ^= (1ULL << bit);
        int128_t mutated_i128 = 0;
        std::memcpy(&mutated_i128, &mutated, sizeof(mutated_i128));

        const uint32_t mutated_key16_bucket = key16_hasher(mutated, kNumBuckets, kLogBuckets);
        const uint32_t mutated_i128_bucket = i128_hasher(mutated_i128, kNumBuckets, kLogBuckets);
        EXPECT_EQ(mutated_key16_bucket, mutated_i128_bucket);
        EXPECT_NE(mutated_key16_bucket, base_key16_bucket) << "High half bit " << bit << " did not change bucket";
    }
}

TEST(JoinKeyHashTest, SliceParityBoundsAndDeterminism) {
    const JoinKeyHash<Slice> hasher;

    // Explicit null-pointer empty slice must be safe and match crc_hash_32.
    for (const auto& [num_buckets, num_log_buckets] : kBucketConfigs) {
        const Slice empty_null(static_cast<const char*>(nullptr), 0);
        const Slice empty_str("", 0);
        const uint32_t expected = crc_hash_32("", 0, JoinKeyHash<Slice>::CRC_SEED) & (num_buckets - 1);
        EXPECT_EQ(hasher(empty_null, num_buckets, num_log_buckets), expected);
        EXPECT_EQ(hasher(empty_str, num_buckets, num_log_buckets), expected);
        EXPECT_LT(hasher(empty_null, num_buckets, num_log_buckets), num_buckets);
    }

    // Backward-compatibility check matching existing JoinHashMapTest.JoinKeyHash expectation.
    EXPECT_EQ(hasher(Slice{"abcd", 4}, 1U << 16, 16U), 11538U);

    for (const size_t len : kSliceLengths) {
        const std::string data = make_pattern_string(len, static_cast<uint8_t>(len + 3));
        const std::string data_copy = data;
        const Slice s1(data.data(), data.size());
        const Slice s2(data_copy.data(), data_copy.size());

        for (const auto& [num_buckets, num_log_buckets] : kBucketConfigs) {
            const uint32_t h1 = hasher(s1, num_buckets, num_log_buckets);
            const uint32_t h2 = hasher(s1, num_buckets, num_log_buckets);
            const uint32_t h_copy = hasher(s2, num_buckets, num_log_buckets);

            EXPECT_EQ(h1, h2) << "len=" << len << " num_buckets=" << num_buckets;
            // Ensures JoinKeyHash<Slice> hashes slice content, not the 16-byte Slice struct address/header.
            EXPECT_EQ(h1, h_copy) << "len=" << len << " num_buckets=" << num_buckets;
            EXPECT_LT(h1, num_buckets) << "len=" << len << " num_buckets=" << num_buckets;

            uint32_t expected = 0;
            if (len < 8) {
                expected = crc_hash_32(s1.data, static_cast<int32_t>(s1.size), JoinKeyHash<Slice>::CRC_SEED) &
                           (num_buckets - 1);
            } else {
                expected = static_cast<uint32_t>(
                                   crc_hash_64(s1.data, static_cast<int32_t>(s1.size), JoinKeyHash<Slice>::CRC_SEED)) &
                           (num_buckets - 1);
            }
            EXPECT_EQ(h1, expected) << "len=" << len << " num_buckets=" << num_buckets;
            EXPECT_EQ(JoinHashMapHelper::calc_bucket_num(s1, num_buckets, num_log_buckets), expected);
        }
    }
}

TEST(JoinKeyHashTest, SliceSingleBitSensitivityLowAndHighHalves) {
    constexpr uint32_t kNumBuckets = 1U << 20;
    constexpr uint32_t kLogBuckets = 20U;
    const JoinKeyHash<Slice> hasher;

    // Test 16-byte slice across all 128 bits (low 64 bits: bytes 0..7, high 64 bits: bytes 8..15).
    const std::string base16 = make_pattern_string(16, 42);
    const uint32_t base16_bucket = hasher(Slice(base16.data(), base16.size()), kNumBuckets, kLogBuckets);
    for (size_t byte_idx = 0; byte_idx < 16; ++byte_idx) {
        for (unsigned bit = 0; bit < 8; ++bit) {
            std::string mutated = base16;
            mutated[byte_idx] ^= static_cast<char>(1U << bit);
            const uint32_t mutated_bucket = hasher(Slice(mutated.data(), mutated.size()), kNumBuckets, kLogBuckets);
            EXPECT_NE(mutated_bucket, base16_bucket)
                    << "16B Slice byte=" << byte_idx << " bit=" << bit << " did not change bucket";
        }
    }

    // Also test tail bytes of non-8-byte-aligned lengths (e.g. 9, 15, 36) and short lengths (1, 4, 7).
    for (const size_t len :
         {size_t{1}, size_t{4}, size_t{7}, size_t{8}, size_t{9}, size_t{15}, size_t{36}, size_t{128}}) {
        const std::string base = make_pattern_string(len, 99);
        const uint32_t base_bucket = hasher(Slice(base.data(), base.size()), kNumBuckets, kLogBuckets);

        // Flip first byte and last byte.
        std::string flip_first = base;
        flip_first.front() ^= 0x01;
        EXPECT_NE(hasher(Slice(flip_first.data(), flip_first.size()), kNumBuckets, kLogBuckets), base_bucket)
                << "len=" << len << " first byte flip";

        std::string flip_last = base;
        flip_last.back() ^= 0x80;
        EXPECT_NE(hasher(Slice(flip_last.data(), flip_last.size()), kNumBuckets, kLogBuckets), base_bucket)
                << "len=" << len << " last byte flip";
    }
}

TEST(JoinKeyHashTest, CalcBucketNumAndFp) {
    constexpr uint32_t kNumBuckets = 1024U;
    constexpr uint32_t kLogBuckets = 10U;

    const Key16 key{0xABCDEF0123456789ULL, 0x9876543210FEDCBAULL};
    const auto [k_bucket, k_fp] = JoinHashMapHelper::calc_bucket_num_and_fp(key, kNumBuckets, kLogBuckets);
    EXPECT_LT(k_bucket, kNumBuckets);
    EXPECT_GE(k_fp, 0x80U);

    for (const size_t len : {size_t{4}, size_t{16}, size_t{36}}) {
        const std::string str = make_pattern_string(len, 7);
        const auto [s_bucket, s_fp] =
                JoinHashMapHelper::calc_bucket_num_and_fp(Slice(str.data(), str.size()), kNumBuckets, kLogBuckets);
        EXPECT_LT(s_bucket, kNumBuckets);
        EXPECT_GE(s_fp, 0x80U);
    }
}

} // namespace
} // namespace starrocks
