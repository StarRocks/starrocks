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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/block_split_bloom_filter.cpp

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

#include "common/block_split_bloom_filter.h"

#include "base/simd/block_split_bloom_filter_simd.h"
#include "common/util/debug_util.h"

namespace starrocks {

void BlockSplitBloomFilter::add_hash(uint64_t hash) {
    // most significant 32 bit mod block size as block index(BTW:block size is
    // power of 2)
    DCHECK(_num_bytes >= BYTES_PER_BLOCK);
    uint32_t num_blocks = _num_bytes / BYTES_PER_BLOCK;
    uint32_t block_index = static_cast<uint32_t>(hash >> 32) & (num_blocks - 1);
    auto key = static_cast<uint32_t>(hash);
    auto* block = reinterpret_cast<uint8_t*>(_data) + static_cast<size_t>(block_index) * BYTES_PER_BLOCK;
    simd::block_split_bloom_filter::insert_block(block, key);
}

bool BlockSplitBloomFilter::test_hash(uint64_t hash) const {
    // most significant 32 bit mod block size as block index(BTW:block size is
    // power of 2)
    DCHECK(_num_bytes >= BYTES_PER_BLOCK);
    uint32_t num_blocks = _num_bytes / BYTES_PER_BLOCK;
    uint32_t block_index = static_cast<uint32_t>(hash >> 32) & (num_blocks - 1);
    auto key = static_cast<uint32_t>(hash);
    const auto* block = reinterpret_cast<const uint8_t*>(_data) + static_cast<size_t>(block_index) * BYTES_PER_BLOCK;
    return simd::block_split_bloom_filter::test_block(block, key);
}

void BlockSplitBloomFilter::add_hashes(const uint64_t* hashes, size_t count) {
    if (count == 0) {
        return;
    }
    DCHECK(_num_bytes >= BYTES_PER_BLOCK);
    const uint32_t block_mask = (_num_bytes / BYTES_PER_BLOCK) - 1;
    auto* data = reinterpret_cast<uint8_t*>(_data);
    constexpr uint32_t kNoPrefetchMaxBytes = 64 * 1024;
    constexpr size_t kPrefetchDistance = 24;
    if (_num_bytes <= kNoPrefetchMaxBytes || count <= kPrefetchDistance) {
        for (size_t i = 0; i < count; ++i) {
            const uint64_t hash = hashes[i];
            const uint32_t block_index = static_cast<uint32_t>(hash >> 32) & block_mask;
            simd::block_split_bloom_filter::insert_block(data + static_cast<size_t>(block_index) * BYTES_PER_BLOCK,
                                                         static_cast<uint32_t>(hash));
        }
        return;
    }
    size_t i = 0;
    for (; i + kPrefetchDistance < count; ++i) {
        const uint32_t prefetch_block_index = static_cast<uint32_t>(hashes[i + kPrefetchDistance] >> 32) & block_mask;
        __builtin_prefetch(data + static_cast<size_t>(prefetch_block_index) * BYTES_PER_BLOCK, 1, 3);
        const uint64_t hash = hashes[i];
        const uint32_t block_index = static_cast<uint32_t>(hash >> 32) & block_mask;
        simd::block_split_bloom_filter::insert_block(data + static_cast<size_t>(block_index) * BYTES_PER_BLOCK,
                                                     static_cast<uint32_t>(hash));
    }
    for (; i < count; ++i) {
        const uint64_t hash = hashes[i];
        const uint32_t block_index = static_cast<uint32_t>(hash >> 32) & block_mask;
        simd::block_split_bloom_filter::insert_block(data + static_cast<size_t>(block_index) * BYTES_PER_BLOCK,
                                                     static_cast<uint32_t>(hash));
    }
}

void BlockSplitBloomFilter::test_hashes(const uint64_t* hashes, size_t count, uint8_t* results) const {
    if (count == 0) {
        return;
    }
    DCHECK(_num_bytes >= BYTES_PER_BLOCK);
    const uint32_t block_mask = (_num_bytes / BYTES_PER_BLOCK) - 1;
    const auto* data = reinterpret_cast<const uint8_t*>(_data);
    constexpr uint32_t kNoPrefetchMaxBytes = 64 * 1024;
    constexpr size_t kPrefetchDistance = 24;
    if (_num_bytes <= kNoPrefetchMaxBytes || count <= kPrefetchDistance) {
        for (size_t i = 0; i < count; ++i) {
            const uint64_t hash = hashes[i];
            const uint32_t block_index = static_cast<uint32_t>(hash >> 32) & block_mask;
            results[i] = simd::block_split_bloom_filter::test_block(
                                 data + static_cast<size_t>(block_index) * BYTES_PER_BLOCK, static_cast<uint32_t>(hash))
                                 ? 1
                                 : 0;
        }
        return;
    }
    size_t i = 0;
    for (; i + kPrefetchDistance < count; ++i) {
        const uint32_t prefetch_block_index = static_cast<uint32_t>(hashes[i + kPrefetchDistance] >> 32) & block_mask;
        __builtin_prefetch(data + static_cast<size_t>(prefetch_block_index) * BYTES_PER_BLOCK, 0, 3);
        const uint64_t hash = hashes[i];
        const uint32_t block_index = static_cast<uint32_t>(hash >> 32) & block_mask;
        results[i] = simd::block_split_bloom_filter::test_block(
                             data + static_cast<size_t>(block_index) * BYTES_PER_BLOCK, static_cast<uint32_t>(hash))
                             ? 1
                             : 0;
    }
    for (; i < count; ++i) {
        const uint64_t hash = hashes[i];
        const uint32_t block_index = static_cast<uint32_t>(hash >> 32) & block_mask;
        results[i] = simd::block_split_bloom_filter::test_block(
                             data + static_cast<size_t>(block_index) * BYTES_PER_BLOCK, static_cast<uint32_t>(hash))
                             ? 1
                             : 0;
    }
}

} // namespace starrocks
