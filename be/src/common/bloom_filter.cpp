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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bloom_filter.cpp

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

#include <cmath>
#include <cstdint>
#include <functional>
#include <memory>

#include "base/hash/hash_util.hpp"
#include "common/block_split_bloom_filter.h"
#include "gen_cpp/segment.pb.h"
#include "gutil/strings/substitute.h"

namespace starrocks {

uint64_t MurmurHasher::hash(const void* buf, uint32_t size) const {
    uint64_t hash_code;
    murmur_hash3_x64_64(buf, size, _seed, &hash_code);
    return hash_code;
}

uint64_t XXHasher::hash(const void* buf, uint32_t size) const {
    return HashUtil::xx_hash64(buf, size, _seed);
}

std::unique_ptr<Hasher> HasherFactory::create(Hasher::HashStrategy strategy, uint32_t seed) {
    if (strategy == Hasher::HashStrategy::HASH_MURMUR3_X64_64) {
        return std::make_unique<MurmurHasher>(seed);
    } else if (strategy == Hasher::HashStrategy::XXHASH64) {
        return std::make_unique<XXHasher>(seed);
    } else {
        return nullptr;
    }
}

Status BloomFilter::create(BloomFilterAlgorithmPB algorithm, std::unique_ptr<BloomFilter>* bf) {
    if (algorithm == BLOCK_BLOOM_FILTER) {
        *bf = std::make_unique<BlockSplitBloomFilter>();
    } else {
        return Status::InternalError(strings::Substitute("invalid bloom filter algorithm:$0", algorithm));
    }
    return Status::OK();
}

uint64_t BloomFilter::hash(const char* buf, uint32_t size) const {
    if (_hash_strategy == Hasher::HashStrategy::XXHASH64) {
        return HashUtil::xx_hash64(buf, size, _seed);
    }
    uint64_t hash_code = 0;
    murmur_hash3_x64_64(buf, size, _seed, &hash_code);
    return hash_code;
}

inline uint32_t used_bits(uint64_t value) {
    // counting leading zero, builtin function, this will generate BSR(Bit Scan Reverse)
    // instruction for X86
    if (value == 0) {
        return 0;
    }
    return 64 - __builtin_clzll(value);
}

uint32_t BloomFilter::_optimal_bit_num(uint64_t n, double fpp) {
    // ref parquet bloom_filter branch(BlockSplitBloomFilter.java)
    constexpr uint32_t kMinBits = MINIMUM_BYTES << 3;
    constexpr uint32_t kMaxBits = MAXIMUM_BYTES << 3;
    if (n == 0 || !(fpp > 0.0 && fpp < 1.0)) {
        return kMinBits;
    }
    const double raw_bits = -8.0 * static_cast<double>(n) / std::log(1.0 - std::pow(fpp, 1.0 / 8.0));
    if (!std::isfinite(raw_bits) || raw_bits >= static_cast<double>(kMaxBits)) {
        return kMaxBits;
    }
    if (raw_bits <= static_cast<double>(kMinBits)) {
        return kMinBits;
    }
    uint32_t num_bits = static_cast<uint32_t>(raw_bits);
    // Get closest power of 2 if bits is not power of 2.
    if ((num_bits & (num_bits - 1)) != 0) {
        num_bits = 1U << used_bits(num_bits);
    }
    if (num_bits < kMinBits) {
        num_bits = kMinBits;
    } else if (num_bits > kMaxBits) {
        num_bits = kMaxBits;
    }
    return num_bits;
}

} // namespace starrocks
