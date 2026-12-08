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

#include "storage/rowset/bitshuffle_block_decoder.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <random>
#include <vector>

#include "base/string/faststring.h"
#include "base/testutil/assert.h"
#include "storage/rowset/bitshuffle_wrapper.h"

namespace starrocks {

namespace {

constexpr size_t kBlock = BitShuffleBlockDecoder::kBlockElements;

// Runs of random bytes, so that LZ4 has something to compress.
std::vector<uint8_t> random_elements(size_t n, uint32_t seed) {
    std::mt19937 rng(seed);
    std::vector<uint8_t> elements(n);
    for (size_t i = 0; i < n;) {
        size_t run = std::min<size_t>(1 + rng() % 64, n - i);
        std::fill_n(elements.begin() + i, run, static_cast<uint8_t>(rng()));
        i += run;
    }
    return elements;
}

std::vector<uint8_t> compress(std::vector<uint8_t> elements) {
    std::vector<uint8_t> compressed(bitshuffle::compress_lz4_bound(elements.size(), 1, 0));
    int64_t size = bitshuffle::compress_lz4(elements.data(), compressed.data(), elements.size(), 1, 0);
    CHECK_GT(size, 0);
    compressed.resize(size);
    return compressed;
}

// The offset of each block: a 4-byte big-endian size followed by its LZ4 data.
std::vector<size_t> block_offsets(const std::vector<uint8_t>& compressed) {
    std::vector<size_t> offsets;
    for (size_t offset = 0; offset < compressed.size();) {
        offsets.push_back(offset);
        offset += 4 + ((uint32_t(compressed[offset]) << 24) | (uint32_t(compressed[offset + 1]) << 16) |
                       (uint32_t(compressed[offset + 2]) << 8) | uint32_t(compressed[offset + 3]));
    }
    return offsets;
}

Slice slice_of(std::vector<uint8_t>& bytes) {
    return {bytes.data(), bytes.size()};
}

} // namespace

// Each block of what bitshuffle::compress_lz4 writes decodes on its own, in any order, to the elements it holds.
TEST(BitShuffleBlockDecoderTest, decodes_each_block) {
    for (size_t n : {size_t(8), kBlock - 8, kBlock, kBlock + 8, 3 * kBlock, size_t(200008)}) {
        auto elements = random_elements(n, n);
        auto compressed = compress(elements);
        ASSERT_EQ((n + kBlock - 1) / kBlock, block_offsets(compressed).size()) << n;

        ASSIGN_OR_ABORT(auto decoder, BitShuffleBlockDecoder::create(slice_of(compressed), n));
        ASSERT_EQ((n + kBlock - 1) / kBlock, decoder.num_blocks()) << n;
        ASSERT_EQ(kBlock, decoder.block_elements());
        for (size_t b = decoder.num_blocks(); b-- > 0;) {
            size_t block_elements = decoder.elements_of_block(b);
            ASSERT_EQ(std::min(kBlock, n - b * kBlock), block_elements) << n << " " << b;
            std::vector<uint8_t> out(block_elements);
            ASSERT_OK(decoder.decode_block(b, out.data()));
            ASSERT_TRUE(std::equal(out.begin(), out.end(), elements.begin() + b * kBlock)) << n << " " << b;
        }
        faststring all;
        ASSERT_OK(decoder.decode_all(&all));
        ASSERT_EQ(n, all.size());
        ASSERT_TRUE(std::equal(all.data(), all.data() + n, elements.begin())) << n;
    }
}

TEST(BitShuffleBlockDecoderTest, rejects_block_sizes_that_dont_add_up) {
    const size_t n = 3 * kBlock + 8;
    auto compressed = compress(random_elements(n, 1));
    auto offsets = block_offsets(compressed);
    ASSERT_EQ(4u, offsets.size());
    ASSERT_OK(BitShuffleBlockDecoder::create(slice_of(compressed), n).status());

    {
        auto bytes = compressed;
        bytes.pop_back();
        ASSERT_FALSE(BitShuffleBlockDecoder::create(slice_of(bytes), n).ok());
    }
    {
        auto bytes = compressed;
        bytes.insert(bytes.end(), 4, 0);
        ASSERT_FALSE(BitShuffleBlockDecoder::create(slice_of(bytes), n).ok());
    }
    {
        // Ends right after a block, but holds fewer blocks than the elements need.
        std::vector<uint8_t> bytes(compressed.begin(), compressed.begin() + offsets[3]);
        ASSERT_FALSE(BitShuffleBlockDecoder::create(slice_of(bytes), n).ok());
    }
    {
        // A header cut off at the end.
        std::vector<uint8_t> bytes(compressed.begin(), compressed.begin() + offsets[3] + 2);
        ASSERT_FALSE(BitShuffleBlockDecoder::create(slice_of(bytes), n).ok());
    }
    // bitshuffle stores the elements past a multiple of 8 outside the blocks.
    ASSERT_FALSE(BitShuffleBlockDecoder::create(slice_of(compressed), n - 1).ok());
}

TEST(BitShuffleBlockDecoderTest, reports_blocks_that_fail_to_decode) {
    const size_t n = 3 * kBlock;
    auto elements = random_elements(n, 2);
    auto compressed = compress(elements);
    auto offsets = block_offsets(compressed);
    ASSERT_EQ(3u, offsets.size());
    auto expect_block = [&](const BitShuffleBlockDecoder& decoder, size_t b) {
        std::vector<uint8_t> out(kBlock);
        ASSERT_OK(decoder.decode_block(b, out.data()));
        ASSERT_TRUE(std::equal(out.begin(), out.end(), elements.begin() + b * kBlock)) << b;
    };
    {
        // Bad LZ4 data in block 1.
        auto bytes = compressed;
        std::fill(bytes.begin() + offsets[1] + 4, bytes.begin() + offsets[2], 0xFF);
        ASSIGN_OR_ABORT(auto decoder, BitShuffleBlockDecoder::create(slice_of(bytes), n));
        std::vector<uint8_t> out(kBlock);
        ASSERT_FALSE(decoder.decode_block(1, out.data()).ok());
        expect_block(decoder, 0);
        expect_block(decoder, 2);
        faststring all;
        ASSERT_FALSE(decoder.decode_all(&all).ok());
    }
    {
        // Block 1 replaced by a block of half as many elements: the sizes still add up, but block 1 decodes to fewer
        // elements than it should hold.
        std::vector<uint8_t> half(bitshuffle::compress_lz4_bound(kBlock / 2, 1, kBlock / 2));
        int64_t half_size = bitshuffle::compress_lz4(elements.data() + kBlock, half.data(), kBlock / 2, 1, kBlock / 2);
        ASSERT_GT(half_size, 4);
        std::vector<uint8_t> bytes(compressed.begin(), compressed.begin() + offsets[1]);
        bytes.insert(bytes.end(), half.begin(), half.begin() + half_size);
        bytes.insert(bytes.end(), compressed.begin() + offsets[2], compressed.end());
        ASSIGN_OR_ABORT(auto decoder, BitShuffleBlockDecoder::create(slice_of(bytes), n));
        std::vector<uint8_t> out(kBlock);
        ASSERT_FALSE(decoder.decode_block(1, out.data()).ok());
        expect_block(decoder, 0);
        expect_block(decoder, 2);
        faststring all;
        ASSERT_FALSE(decoder.decode_all(&all).ok());
    }
}

} // namespace starrocks
