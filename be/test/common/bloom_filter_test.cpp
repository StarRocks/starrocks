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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/segment_v2/block_bloom_filter_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "common/bloom_filter.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <random>
#include <vector>

#include "base/simd/block_split_bloom_filter_simd.h"
#include "base/string/slice.h"

namespace starrocks {

class BlockBloomFilterTest : public testing::Test {
public:
    ~BlockBloomFilterTest() override = default;

private:
    uint64_t _expected_num = 1024;
    double _fpp = 0.05;
};

// Test for int
TEST_F(BlockBloomFilterTest, Normal) {
    // test write
    std::unique_ptr<BloomFilter> bf;
    // now CLASSIC_BLOOM_FILTER is not supported
    auto st = BloomFilter::create(CLASSIC_BLOOM_FILTER, &bf);
    ASSERT_FALSE(st.ok());
    ASSERT_EQ(nullptr, bf);
    st = BloomFilter::create(BLOCK_BLOOM_FILTER, &bf);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(nullptr, bf);
    st = bf->init(_expected_num, _fpp, HASH_MURMUR3_X64_64);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(bf->size() > 0);
    int num = 1000;
    uint32_t values[1000];
    for (int i = 0; i < num; ++i) {
        values[i] = random();
    }
    for (int i = 0; i < num; ++i) {
        bf->add_bytes((char*)&values[i], sizeof(uint32_t));
    }
    // add nullptr
    bf->add_bytes(nullptr, 1);
    for (int i = 0; i < num; ++i) {
        ASSERT_TRUE(bf->test_bytes((char*)&values[i], sizeof(uint32_t)));
    }
    // test nullptr
    ASSERT_TRUE(bf->test_bytes(nullptr, 1));

    // test read
    std::unique_ptr<BloomFilter> bf2;
    st = BloomFilter::create(BLOCK_BLOOM_FILTER, &bf2);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(nullptr, bf2);
    st = bf2->init(bf->data(), bf->size(), HASH_MURMUR3_X64_64);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(bf2->size() > 0);
    for (int i = 0; i < num; ++i) {
        ASSERT_TRUE(bf2->test_bytes((char*)&values[i], sizeof(uint32_t)));
    }
    // test nullptr
    ASSERT_TRUE(bf2->test_bytes(nullptr, 1));

    bf->reset();
    char* data = bf->data();
    // data is reset to 0
    for (int i = 0; i < bf->size(); ++i) {
        ASSERT_EQ(*data, 0);
        data++;
    }
}

// Test for int
TEST_F(BlockBloomFilterTest, SP) {
    // test write
    std::unique_ptr<BloomFilter> bf;
    auto st = BloomFilter::create(BLOCK_BLOOM_FILTER, &bf);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(nullptr, bf);
    st = bf->init(_expected_num, _fpp, HASH_MURMUR3_X64_64);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(bf->size() > 0);

    std::unique_ptr<BloomFilter> bf2;
    st = BloomFilter::create(BLOCK_BLOOM_FILTER, &bf2);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(nullptr, bf2);
    st = bf2->init(_expected_num, _fpp, HASH_MURMUR3_X64_64);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(bf2->size() > 0);

    int num = _expected_num;
    int32_t values[num];
    for (int32_t i = 0; i < num; ++i) {
        values[i] = i * 10 + 1;
        bf->add_bytes((char*)&values[i], sizeof(int32_t));
    }

    int32_t values2[num];
    for (int32_t i = 0; i < num; ++i) {
        values2[i] = 15360 + i * 10 + 1;
        bf2->add_bytes((char*)&values2[i], sizeof(int32_t));
    }

    // true test
    for (int i = 0; i < num; ++i) {
        ASSERT_TRUE(bf->test_bytes((char*)&values[i], 4));
        ASSERT_TRUE(bf2->test_bytes((char*)&values2[i], 4));
    }

    // false test
    int false_count1 = 0;
    int false_count2 = 0;
    for (int i = 0; i < num; ++i) {
        int32_t to_check1 = values[i];
        for (int j = 1; j < 10; ++j) {
            ++to_check1;
            false_count1 += bf->test_bytes((char*)&to_check1, 4);
        }

        int32_t to_check2 = values2[i];
        for (int j = 1; j < 10; ++j) {
            ++to_check2;
            false_count2 += bf2->test_bytes((char*)&to_check2, 4);
        }
    }
    ASSERT_LE((double)false_count1 / (num * 9), _fpp);
    ASSERT_LE((double)false_count2 / (num * 9), _fpp);
}

// Test for slice
TEST_F(BlockBloomFilterTest, slice) {
    // test write
    std::unique_ptr<BloomFilter> bf;
    auto st = BloomFilter::create(BLOCK_BLOOM_FILTER, &bf);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(nullptr, bf);
    st = bf->init(_expected_num, _fpp, HASH_MURMUR3_X64_64);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(bf->size() > 0);

    int num = 1024;
    std::string values[1024];
    for (int32_t i = 0; i < 1024; ++i) {
        values[i] = "prefix_" + std::to_string(10000 + i);
    }
    Slice slices[1024];
    for (int32_t i = 0; i < 1024; ++i) {
        slices[i] = Slice(values[i]);
    }

    for (int i = 0; i < num; ++i) {
        bf->add_bytes(slices[i].data, slices[i].size);
    }

    std::string value_not_exist = "char_value_not_exist";
    auto s = Slice(value_not_exist);
    ASSERT_FALSE(bf->test_bytes(s.data, s.size));
}

namespace {
uint32_t mod_inverse_u32(uint32_t a) {
    // Newton's method for modular inverse mod 2^32 (valid for all odd a).
    uint32_t inv = 1;
    for (int i = 0; i < 5; ++i) {
        inv *= 2U - a * inv;
    }
    return inv;
}
} // namespace

TEST_F(BlockBloomFilterTest, SimdKernelEdgeKeysAndShiftBounds) {
    namespace bf_simd = simd::block_split_bloom_filter;

    std::vector<uint32_t> edge_keys = {
            0U, 1U, std::numeric_limits<uint32_t>::max(), 0x80000000U, 0x7FFFFFFFU, 0xAAAAAAAAU, 0x55555555U,
    };

    // Construct keys that hit shift 0 (non-zero product) and shift 31 in every lane 0..7.
    for (int lane = 0; lane < bf_simd::kBitsSetPerBlock; ++lane) {
        const uint32_t inv = mod_inverse_u32(bf_simd::kSalt[lane]);
        const uint32_t key_shift0 = (1U << 26) * inv;
        const uint32_t key_shift31 = (31U << 27) * inv;
        ASSERT_EQ(0U, (key_shift0 * bf_simd::kSalt[lane]) >> 27);
        ASSERT_EQ(31U, (key_shift31 * bf_simd::kSalt[lane]) >> 27);
        edge_keys.push_back(key_shift0);
        edge_keys.push_back(key_shift31);
    }

    for (uint32_t key : edge_keys) {
        alignas(32) uint8_t block_simd[bf_simd::kBytesPerBlock] = {0};
        alignas(32) uint8_t block_scalar[bf_simd::kBytesPerBlock] = {0};

        EXPECT_FALSE(bf_simd::test_block(block_simd, key)) << "key=" << key;
        EXPECT_FALSE(bf_simd::test_block_scalar(block_scalar, key)) << "key=" << key;

        bf_simd::insert_block(block_simd, key);
        bf_simd::insert_block_scalar(block_scalar, key);

        ASSERT_EQ(0, std::memcmp(block_simd, block_scalar, bf_simd::kBytesPerBlock)) << "key=" << key;
        EXPECT_TRUE(bf_simd::test_block(block_simd, key)) << "key=" << key;
        EXPECT_TRUE(bf_simd::test_block_scalar(block_scalar, key)) << "key=" << key;

        // Clearing any single lane's set bit must make test_block return false.
        for (int lane = 0; lane < bf_simd::kBitsSetPerBlock; ++lane) {
            uint8_t mutated[bf_simd::kBytesPerBlock];
            std::memcpy(mutated, block_simd, sizeof(mutated));
            uint32_t word = 0;
            std::memcpy(&word, mutated + lane * sizeof(uint32_t), sizeof(uint32_t));
            const uint32_t mask = 1U << ((key * bf_simd::kSalt[lane]) >> 27);
            ASSERT_NE(0U, word & mask);
            word &= ~mask;
            std::memcpy(mutated + lane * sizeof(uint32_t), &word, sizeof(uint32_t));
            EXPECT_FALSE(bf_simd::test_block(mutated, key)) << "key=" << key << " lane=" << lane;
            EXPECT_FALSE(bf_simd::test_block_scalar(mutated, key)) << "key=" << key << " lane=" << lane;
        }
    }
}

TEST_F(BlockBloomFilterTest, SimdKernelUnalignedOffsets) {
    namespace bf_simd = simd::block_split_bloom_filter;
    constexpr uint8_t kCanary = 0xA5;
    constexpr size_t kBufSize = 64;

    std::mt19937 rng(0x12345678U);
    std::vector<uint32_t> insert_keys(32);
    std::vector<uint32_t> probe_keys(64);
    for (auto& k : insert_keys) {
        k = rng();
    }
    for (auto& k : probe_keys) {
        k = rng();
    }

    for (size_t offset = 0; offset < 16; ++offset) {
        alignas(32) uint8_t buf_simd[kBufSize];
        alignas(32) uint8_t buf_scalar[kBufSize];
        std::memset(buf_simd, kCanary, kBufSize);
        std::memset(buf_scalar, kCanary, kBufSize);
        std::memset(buf_simd + offset, 0, bf_simd::kBytesPerBlock);
        std::memset(buf_scalar + offset, 0, bf_simd::kBytesPerBlock);

        for (uint32_t key : insert_keys) {
            bf_simd::insert_block(buf_simd + offset, key);
            bf_simd::insert_block_scalar(buf_scalar + offset, key);
        }

        ASSERT_EQ(0, std::memcmp(buf_simd, buf_scalar, kBufSize)) << "offset=" << offset;
        for (size_t i = 0; i < offset; ++i) {
            ASSERT_EQ(kCanary, buf_simd[i]) << "prefix canary corrupted at offset=" << offset << " idx=" << i;
        }
        for (size_t i = offset + bf_simd::kBytesPerBlock; i < kBufSize; ++i) {
            ASSERT_EQ(kCanary, buf_simd[i]) << "suffix canary corrupted at offset=" << offset << " idx=" << i;
        }

        for (uint32_t key : insert_keys) {
            EXPECT_TRUE(bf_simd::test_block(buf_simd + offset, key)) << "offset=" << offset;
            EXPECT_TRUE(bf_simd::test_block_scalar(buf_scalar + offset, key)) << "offset=" << offset;
        }
        for (uint32_t key : probe_keys) {
            EXPECT_EQ(bf_simd::test_block_scalar(buf_scalar + offset, key), bf_simd::test_block(buf_simd + offset, key))
                    << "offset=" << offset << " key=" << key;
        }
    }
}

TEST_F(BlockBloomFilterTest, SimdKernelRandomized100kParity) {
    namespace bf_simd = simd::block_split_bloom_filter;
    constexpr size_t kNumBlocks = 256;
    constexpr size_t kNumKeys = 100000;

    std::vector<uint8_t> blocks_simd(kNumBlocks * bf_simd::kBytesPerBlock, 0);
    std::vector<uint8_t> blocks_scalar(kNumBlocks * bf_simd::kBytesPerBlock, 0);

    std::mt19937 rng(0x5A17BEEFU);
    for (size_t i = 0; i < kNumKeys; ++i) {
        const size_t block_offset = (rng() & (kNumBlocks - 1)) * bf_simd::kBytesPerBlock;
        const uint32_t key = rng();

        ASSERT_EQ(bf_simd::test_block_scalar(blocks_scalar.data() + block_offset, key),
                  bf_simd::test_block(blocks_simd.data() + block_offset, key))
                << "pre-insert i=" << i << " key=" << key;

        bf_simd::insert_block(blocks_simd.data() + block_offset, key);
        bf_simd::insert_block_scalar(blocks_scalar.data() + block_offset, key);

        ASSERT_EQ(0, std::memcmp(blocks_simd.data() + block_offset, blocks_scalar.data() + block_offset,
                                 bf_simd::kBytesPerBlock))
                << "post-insert i=" << i << " key=" << key;
        ASSERT_TRUE(bf_simd::test_block(blocks_simd.data() + block_offset, key)) << "i=" << i;
    }

    ASSERT_EQ(blocks_scalar, blocks_simd);

    for (size_t i = 0; i < kNumKeys; ++i) {
        const size_t block_offset = (rng() & (kNumBlocks - 1)) * bf_simd::kBytesPerBlock;
        const uint32_t key = rng();
        ASSERT_EQ(bf_simd::test_block_scalar(blocks_scalar.data() + block_offset, key),
                  bf_simd::test_block(blocks_simd.data() + block_offset, key))
                << "probe i=" << i << " key=" << key;
    }
}

TEST_F(BlockBloomFilterTest, OnDiskCompatibilityAndFprBounds) {
    namespace bf_simd = simd::block_split_bloom_filter;
    constexpr uint64_t kNumKeys = 10000;
    constexpr uint64_t kNumProbes = 50000;
    constexpr double kFpp = 0.05;

    std::unique_ptr<BloomFilter> bf;
    ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf).ok());
    ASSERT_TRUE(bf->init(kNumKeys, kFpp, HASH_MURMUR3_X64_64).ok());

    const uint32_t num_bytes = bf->num_bytes();
    const uint32_t num_blocks = num_bytes / bf_simd::kBytesPerBlock;
    ASSERT_EQ(0U, num_blocks & (num_blocks - 1));
    std::vector<uint8_t> expected_bytes(bf->size(), 0);

    std::mt19937_64 rng(0xC0FFEE123456789ULL);
    std::vector<uint64_t> inserted_hashes;
    inserted_hashes.reserve(kNumKeys + 4);
    inserted_hashes.push_back(0ULL);
    inserted_hashes.push_back(std::numeric_limits<uint64_t>::max());
    inserted_hashes.push_back(0x8000000000000000ULL);
    inserted_hashes.push_back(0x0000000080000000ULL);
    for (uint64_t i = 0; i < kNumKeys; ++i) {
        inserted_hashes.push_back(rng());
    }

    for (uint64_t h : inserted_hashes) {
        bf->add_hash(h);
        const uint32_t block_index = static_cast<uint32_t>(h >> 32) & (num_blocks - 1);
        bf_simd::insert_block_scalar(expected_bytes.data() + static_cast<size_t>(block_index) * bf_simd::kBytesPerBlock,
                                     static_cast<uint32_t>(h));
    }

    // Exact on-disk byte-for-byte parity with legacy scalar layout.
    ASSERT_EQ(0, std::memcmp(bf->data(), expected_bytes.data(), bf->size()));

    // Deserialize raw bytes into a second filter and verify zero false negatives.
    std::unique_ptr<BloomFilter> bf_roundtrip;
    ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf_roundtrip).ok());
    ASSERT_TRUE(bf_roundtrip
                        ->init(reinterpret_cast<const char*>(expected_bytes.data()), expected_bytes.size(),
                               HASH_MURMUR3_X64_64)
                        .ok());

    for (uint64_t h : inserted_hashes) {
        ASSERT_TRUE(bf->test_hash(h));
        ASSERT_TRUE(bf_roundtrip->test_hash(h));
    }

    // Probe non-member hashes: exact parity with scalar oracle and within FPR bounds.
    uint64_t false_positives = 0;
    for (uint64_t i = 0; i < kNumProbes; ++i) {
        const uint64_t h = rng();
        const uint32_t block_index = static_cast<uint32_t>(h >> 32) & (num_blocks - 1);
        const bool expected = bf_simd::test_block_scalar(
                expected_bytes.data() + static_cast<size_t>(block_index) * bf_simd::kBytesPerBlock,
                static_cast<uint32_t>(h));
        const bool actual = bf_roundtrip->test_hash(h);
        ASSERT_EQ(expected, actual) << "probe i=" << i;
        if (actual) {
            ++false_positives;
        }
    }
    const double observed_fpr = static_cast<double>(false_positives) / static_cast<double>(kNumProbes);
    EXPECT_LT(observed_fpr, 0.08);
}

TEST_F(BlockBloomFilterTest, BatchedAddAndTestHashesParity) {
    const std::vector<size_t> sizes = {0, 1, 7, 8, 9, 15, 16, 17, 23, 24, 25, 48, 49, 1024, 100000};
    std::mt19937_64 rng(0xBADC0FFEE0DDF00DULL);

    // Nullptr with count == 0 must be a safe no-op.
    {
        std::unique_ptr<BloomFilter> bf;
        ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf).ok());
        ASSERT_TRUE(bf->init(64, 0.05, HASH_MURMUR3_X64_64).ok());
        bf->add_hashes(nullptr, 0);
        bf->test_hashes(nullptr, 0, nullptr);
    }

    for (size_t n : sizes) {
        const uint64_t expected_num = std::max<uint64_t>(n, 64);
        std::unique_ptr<BloomFilter> bf_single;
        std::unique_ptr<BloomFilter> bf_batch;
        ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf_single).ok());
        ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf_batch).ok());
        ASSERT_TRUE(bf_single->init(expected_num, 0.05, HASH_MURMUR3_X64_64).ok());
        ASSERT_TRUE(bf_batch->init(expected_num, 0.05, HASH_MURMUR3_X64_64).ok());

        std::vector<uint64_t> insert_hashes(n);
        for (size_t i = 0; i < n; ++i) {
            insert_hashes[i] = rng();
        }

        for (uint64_t h : insert_hashes) {
            bf_single->add_hash(h);
        }
        bf_batch->add_hashes(insert_hashes.data(), insert_hashes.size());

        ASSERT_EQ(bf_single->size(), bf_batch->size()) << "n=" << n;
        ASSERT_EQ(0, std::memcmp(bf_single->data(), bf_batch->data(), bf_single->size())) << "n=" << n;

        // Mix inserted keys and fresh non-member keys for probe parity.
        std::vector<uint64_t> probe_hashes(n);
        for (size_t i = 0; i < n; ++i) {
            probe_hashes[i] = (i % 2 == 0) ? insert_hashes[i] : rng();
        }
        std::vector<uint8_t> batch_results(n, 0xFF);
        bf_batch->test_hashes(probe_hashes.data(), probe_hashes.size(), batch_results.data());

        for (size_t i = 0; i < n; ++i) {
            const uint8_t expected = bf_single->test_hash(probe_hashes[i]) ? 1 : 0;
            ASSERT_EQ(expected, batch_results[i]) << "n=" << n << " i=" << i;
        }
    }
}

TEST_F(BlockBloomFilterTest, InitValidationAlignmentAndOptimalBitNum) {
    // 1. _optimal_bit_num / estimate_bytes edge cases (overflow, huge n, invalid fpp, exact max clamp).
    EXPECT_EQ(BloomFilter::MINIMUM_BYTES + 1, BloomFilter::estimate_bytes(0, 0.05));
    EXPECT_EQ(BloomFilter::MINIMUM_BYTES + 1, BloomFilter::estimate_bytes(1024, 0.0));
    EXPECT_EQ(BloomFilter::MINIMUM_BYTES + 1, BloomFilter::estimate_bytes(1024, -0.5));
    EXPECT_EQ(BloomFilter::MINIMUM_BYTES + 1, BloomFilter::estimate_bytes(1024, 1.0));
    EXPECT_EQ(BloomFilter::MINIMUM_BYTES + 1, BloomFilter::estimate_bytes(1024, 1.5));
    EXPECT_EQ(BloomFilter::MINIMUM_BYTES + 1,
              BloomFilter::estimate_bytes(1024, std::numeric_limits<double>::quiet_NaN()));
    // Huge n must clamp to MAXIMUM_BYTES (128 MiB), never wrap or double to 256 MiB.
    EXPECT_EQ(BloomFilter::MAXIMUM_BYTES + 1, BloomFilter::estimate_bytes(10000000000ULL, 0.05));
    EXPECT_EQ(BloomFilter::MAXIMUM_BYTES + 1, BloomFilter::estimate_bytes(100000000ULL, 0.001));

    // 2. Buffer validation in init(buf, size, ...).
    std::unique_ptr<BloomFilter> bf;
    ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf).ok());
    // reset() before init must be a safe no-op.
    bf->reset();

    std::vector<char> buf(128, 0);
    EXPECT_FALSE(bf->init(nullptr, 33, HASH_MURMUR3_X64_64).ok());
    EXPECT_FALSE(bf->init(buf.data(), 0, HASH_MURMUR3_X64_64).ok());
    EXPECT_FALSE(bf->init(buf.data(), 1, HASH_MURMUR3_X64_64).ok());
    EXPECT_FALSE(bf->init(buf.data(), 32, HASH_MURMUR3_X64_64).ok()); // num_bytes=31 < 32
    EXPECT_FALSE(bf->init(buf.data(), 34, HASH_MURMUR3_X64_64).ok()); // num_bytes=33 not multiple of 32
    EXPECT_FALSE(bf->init(buf.data(), 97, HASH_MURMUR3_X64_64).ok()); // num_bytes=96 not power of 2
    EXPECT_FALSE(bf->init(buf.data(), 33, static_cast<Hasher::HashStrategy>(99), 0).ok());

    // Valid power-of-2 init + 64-byte cache-line alignment.
    ASSERT_TRUE(bf->init(buf.data(), 65, HASH_MURMUR3_X64_64).ok());
    EXPECT_EQ(0U, reinterpret_cast<uintptr_t>(bf->data()) % 64U);
    EXPECT_EQ(64U, bf->num_bytes());

    // Re-init on the same object must succeed cleanly without leaking and preserve 64-byte alignment.
    ASSERT_TRUE(bf->init(1024, 0.05, HASH_MURMUR3_X64_64).ok());
    EXPECT_EQ(0U, reinterpret_cast<uintptr_t>(bf->data()) % 64U);
    bf->add_hash(0x123456789ABCDEF0ULL);
    EXPECT_TRUE(bf->test_hash(0x123456789ABCDEF0ULL));
}

TEST_F(BlockBloomFilterTest, ZeroCopyInitViewAndLargePrefetchParity) {
    // Build a > 64KB filter (so prefetch path is exercised) with both hits and null flag set.
    constexpr uint64_t kNumKeys = 100000;
    std::unique_ptr<BloomFilter> bf;
    ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf).ok());
    ASSERT_TRUE(bf->init(kNumKeys, 0.05, HASH_MURMUR3_X64_64).ok());
    ASSERT_GT(bf->num_bytes(), 64U * 1024U);

    std::mt19937_64 rng(0xFEEDFACE12345678ULL);
    std::vector<uint64_t> hashes(512);
    for (auto& h : hashes) {
        h = rng();
    }
    bf->add_hashes(hashes.data(), hashes.size());
    bf->set_has_null(true);

    // Copy into an unaligned offset inside a caller-owned buffer and bind via zero-copy init_view.
    std::vector<char> raw(bf->size() + 7, 0x5A);
    const char* unaligned_ptr = raw.data() + 3;
    std::memcpy(raw.data() + 3, bf->data(), bf->size());

    std::unique_ptr<BloomFilter> view;
    ASSERT_TRUE(BloomFilter::create(BLOCK_BLOOM_FILTER, &view).ok());
    EXPECT_FALSE(view->init_view(nullptr, 33, HASH_MURMUR3_X64_64).ok());
    EXPECT_FALSE(view->init_view(unaligned_ptr, 32, HASH_MURMUR3_X64_64).ok());
    EXPECT_FALSE(view->init_view(unaligned_ptr, 97, HASH_MURMUR3_X64_64).ok());
    ASSERT_TRUE(view->init_view(unaligned_ptr, bf->size(), HASH_MURMUR3_X64_64).ok());
    // Must point directly at caller buffer (zero copy).
    EXPECT_EQ(unaligned_ptr, view->data());
    EXPECT_TRUE(view->has_null());

    std::vector<uint64_t> probes(1024);
    for (size_t i = 0; i < probes.size(); ++i) {
        probes[i] = (i < hashes.size()) ? hashes[i] : rng();
    }
    std::vector<uint8_t> hits_owned(probes.size(), 0xFF);
    std::vector<uint8_t> hits_view(probes.size(), 0xFF);
    bf->test_hashes(probes.data(), probes.size(), hits_owned.data());
    view->test_hashes(probes.data(), probes.size(), hits_view.data());
    ASSERT_EQ(hits_owned, hits_view);
    for (size_t i = 0; i < hashes.size(); ++i) {
        EXPECT_EQ(1, hits_view[i]);
    }
}

} // namespace starrocks
