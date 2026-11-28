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

#include "formats/parquet/parquet_block_split_bloom_filter.h"

#include "base/simd/block_split_bloom_filter_simd.h"
#include "common/util/debug_util.h"

namespace starrocks {

void ParquetBlockSplitBloomFilter::add_hash(uint64_t hash) {
    DCHECK(_num_bytes >= BYTES_PER_BLOCK);
    uint32_t num_blocks = _num_bytes / BYTES_PER_BLOCK;
    uint32_t block_index = static_cast<uint32_t>(((hash >> 32) * num_blocks) >> 32);
    auto key = static_cast<uint32_t>(hash);
    auto* block = reinterpret_cast<uint8_t*>(_data) + static_cast<size_t>(block_index) * BYTES_PER_BLOCK;
    simd::block_split_bloom_filter::insert_block(block, key);
}

bool ParquetBlockSplitBloomFilter::test_hash(uint64_t hash) const {
    DCHECK(_num_bytes >= BYTES_PER_BLOCK);
    uint32_t num_blocks = _num_bytes / BYTES_PER_BLOCK;
    uint32_t block_index = static_cast<uint32_t>(((hash >> 32) * num_blocks) >> 32);
    auto key = static_cast<uint32_t>(hash);
    const auto* block = reinterpret_cast<const uint8_t*>(_data) + static_cast<size_t>(block_index) * BYTES_PER_BLOCK;
    return simd::block_split_bloom_filter::test_block(block, key);
}

} // namespace starrocks
