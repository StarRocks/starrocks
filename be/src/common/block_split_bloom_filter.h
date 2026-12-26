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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/block_split_bloom_filter.h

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

#pragma once

#include "base/simd/block_split_bloom_filter_simd.h"
#include "common/bloom_filter.h"

namespace starrocks {

// This Bloom filter is implemented using block-based Bloom filter algorithm
// from Putze et al.'s "Cache-, Hash- and Space-Efficient Bloom filters". The basic
// idea is to hash the item to a tiny Bloom filter which size fit a single cache line
// or smaller. This implementation sets 8 bits in each tiny Bloom filter. Each tiny
// Bloom filter is 32 bytes to take advantage of 32-byte SIMD instruction.
class BlockSplitBloomFilter : public BloomFilter {
public:
    BlockSplitBloomFilter() = default;

    ~BlockSplitBloomFilter() override = default;

    void add_hash(uint64_t hash) override;

    bool test_hash(uint64_t hash) const override;

    void add_hashes(const uint64_t* hashes, size_t count) override;

    void test_hashes(const uint64_t* hashes, size_t count, uint8_t* results) const override;

protected:
    bool _validate_num_bytes(uint32_t num_bytes) const override {
        return num_bytes >= BYTES_PER_BLOCK && (num_bytes & (num_bytes - 1)) == 0;
    }

    // Bytes in a tiny Bloom filter block.
    static constexpr uint32_t BYTES_PER_BLOCK = simd::block_split_bloom_filter::kBytesPerBlock;

    // The number of bits to set in a tiny Bloom filter block.
    static constexpr int BITS_SET_PER_BLOCK = simd::block_split_bloom_filter::kBitsSetPerBlock;
};

} // namespace starrocks
