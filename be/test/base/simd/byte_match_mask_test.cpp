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

#include "base/simd/byte_match_mask.h"

#include <cstring>
#include <memory>
#include <random>

#include "gtest/gtest.h"

namespace starrocks {

namespace {
uint64_t reference_mask(const char* data, size_t len, char a, char b) {
    uint64_t mask = 0;
    for (size_t i = 0; i < len; ++i) {
        if (data[i] == a || data[i] == b) {
            mask |= uint64_t{1} << i;
        }
    }
    return mask;
}
} // namespace

TEST(ByteMatchMaskTest, empty_range) {
    EXPECT_EQ(uint64_t{0}, SIMD::byte_eq_mask(nullptr, 0, ','));
    EXPECT_EQ(uint64_t{0}, SIMD::byte_eq_any2_mask(nullptr, 0, ',', '"'));
}

TEST(ByteMatchMaskTest, every_position_at_every_length) {
    for (size_t len = 1; len <= SIMD::kByteMatchMaskWidth; ++len) {
        for (size_t hit = 0; hit < len; ++hit) {
            // An exact-size allocation lets ASAN catch a read past data[len).
            std::unique_ptr<char[]> data(new char[len]);
            memset(data.get(), 'x', len);
            data[hit] = ',';
            ASSERT_EQ(uint64_t{1} << hit, SIMD::byte_eq_mask(data.get(), len, ',')) << len << " " << hit;
            ASSERT_EQ(uint64_t{1} << hit, SIMD::byte_eq_any2_mask(data.get(), len, '"', ',')) << len << " " << hit;
            ASSERT_EQ(uint64_t{0}, SIMD::byte_eq_mask(data.get(), len, '"')) << len << " " << hit;
            uint64_t ab_mask = 0;
            uint64_t cd_mask = 0;
            SIMD::byte_eq_any2_mask_pair(data.get(), len, '"', '\\', '\n', ',', &ab_mask, &cd_mask);
            ASSERT_EQ(uint64_t{0}, ab_mask) << len << " " << hit;
            ASSERT_EQ(uint64_t{1} << hit, cd_mask) << len << " " << hit;
        }
    }
}

TEST(ByteMatchMaskTest, any_in_block_every_position) {
    // An exact-size allocation lets ASAN catch a read past the block.
    std::unique_ptr<char[]> data(new char[SIMD::kByteMatchMaskWidth]);
    memset(data.get(), 'x', SIMD::kByteMatchMaskWidth);
    EXPECT_FALSE(SIMD::byte_eq_any_in_block(data.get(), ','));
    for (size_t hit = 0; hit < SIMD::kByteMatchMaskWidth; ++hit) {
        data[hit] = ',';
        ASSERT_TRUE(SIMD::byte_eq_any_in_block(data.get(), ',')) << hit;
        ASSERT_FALSE(SIMD::byte_eq_any_in_block(data.get(), '"')) << hit;
        data[hit] = 'x';
    }
    for (size_t hit = 0; hit < SIMD::kByteMatchMaskWidth; ++hit) {
        // Each of the four characters must be looked for, at every position.
        const char chars[] = {',', '"', '\\', '\n'};
        for (size_t which = 0; which < 4; ++which) {
            data[hit] = chars[which];
            ASSERT_TRUE(SIMD::byte_eq_any4_in_block(data.get(), ',', '"', '\\', '\n')) << hit << " " << which;
            ASSERT_FALSE(SIMD::byte_eq_any4_in_block(data.get(), 'a', 'b', 'c', 'd')) << hit << " " << which;
        }
        data[hit] = 'x';
    }
    EXPECT_FALSE(SIMD::byte_eq_any4_in_block(data.get(), ',', '"', '\\', '\n'));
    // Bytes with the high bit set, which a signed compare would get wrong.
    data[63] = static_cast<char>(0xFF);
    EXPECT_TRUE(SIMD::byte_eq_any_in_block(data.get(), static_cast<char>(0xFF)));
    EXPECT_FALSE(SIMD::byte_eq_any_in_block(data.get(), static_cast<char>(0x7F)));
}

TEST(ByteMatchMaskTest, any_in_two_blocks_every_position) {
    // An exact-size allocation lets ASAN catch a read past the two blocks.
    const size_t size = 2 * SIMD::kByteMatchMaskWidth;
    std::unique_ptr<char[]> data(new char[size]);
    memset(data.get(), 'x', size);
    EXPECT_FALSE(SIMD::byte_eq_any_in_two_blocks(data.get(), ','));
    for (size_t hit = 0; hit < size; ++hit) {
        data[hit] = ',';
        ASSERT_TRUE(SIMD::byte_eq_any_in_two_blocks(data.get(), ',')) << hit;
        ASSERT_FALSE(SIMD::byte_eq_any_in_two_blocks(data.get(), '"')) << hit;
        data[hit] = 'x';
    }
    data[size - 1] = static_cast<char>(0xFF);
    EXPECT_TRUE(SIMD::byte_eq_any_in_two_blocks(data.get(), static_cast<char>(0xFF)));
    EXPECT_FALSE(SIMD::byte_eq_any_in_two_blocks(data.get(), static_cast<char>(0x7F)));
}

TEST(ByteMatchMaskTest, all_and_none) {
    char data[SIMD::kByteMatchMaskWidth];
    memset(data, ',', sizeof(data));
    EXPECT_EQ(~uint64_t{0}, SIMD::byte_eq_mask(data, sizeof(data), ','));
    EXPECT_EQ(uint64_t{0}, SIMD::byte_eq_mask(data, sizeof(data), 'x'));
    EXPECT_EQ((uint64_t{1} << 17) - 1, SIMD::byte_eq_mask(data, 17, ','));
}

TEST(ByteMatchMaskTest, matches_reference_on_random_data) {
    // Includes NUL and 0xFF, which a signed compare or a zero-padded tail would get wrong.
    const char alphabet[] = {',', '"', '\n', '\\', 'a', '\0', static_cast<char>(0xFF), ' ', '\r'};
    std::mt19937_64 rng(20261119);
    for (int iter = 0; iter < 20000; ++iter) {
        const size_t len = rng() % (SIMD::kByteMatchMaskWidth + 1);
        // An exact-size allocation lets ASAN catch a read past data[len).
        std::unique_ptr<char[]> data(new char[len]);
        for (size_t i = 0; i < len; ++i) {
            data[i] = alphabet[rng() % sizeof(alphabet)];
        }
        const char a = alphabet[rng() % sizeof(alphabet)];
        const char b = alphabet[rng() % sizeof(alphabet)];
        ASSERT_EQ(reference_mask(data.get(), len, a, b), SIMD::byte_eq_any2_mask(data.get(), len, a, b));
        ASSERT_EQ(reference_mask(data.get(), len, a, a), SIMD::byte_eq_mask(data.get(), len, a));

        const char c = alphabet[rng() % sizeof(alphabet)];
        const char d = alphabet[rng() % sizeof(alphabet)];
        // Start from wrong values: both outputs must be overwritten, not or-ed into.
        uint64_t ab_mask = ~uint64_t{0};
        uint64_t cd_mask = ~uint64_t{0};
        SIMD::byte_eq_any2_mask_pair(data.get(), len, a, b, c, d, &ab_mask, &cd_mask);
        ASSERT_EQ(reference_mask(data.get(), len, a, b), ab_mask);
        ASSERT_EQ(reference_mask(data.get(), len, c, d), cd_mask);
    }
}

} // namespace starrocks
