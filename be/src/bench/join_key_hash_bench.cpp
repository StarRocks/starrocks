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

#include <benchmark/benchmark.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "base/hash/hash.h"
#include "base/string/slice.h"
#include "base/types/int128.h"
#include "exec/join/join_hash_map_helper.h"

namespace starrocks {
namespace {

constexpr uint32_t kNumBuckets = 1U << 20;
constexpr uint32_t kNumLogBuckets = 20U;

// Exact upstream/main baseline formulas using crc_hash_32.
struct BaselineJoinKeyHashInt128 {
    static constexpr uint32_t CRC_SEED = 0x811C9DC5;
    uint32_t operator()(const int128_t& value, uint32_t num_buckets, uint32_t /*num_log_buckets*/) const {
        const size_t hash = crc_hash_32(&value, sizeof(int128_t), CRC_SEED);
        return static_cast<uint32_t>(hash) & (num_buckets - 1);
    }
};

struct BaselineJoinKeyHashSlice {
    static constexpr uint32_t CRC_SEED = 0x811C9DC5;
    uint32_t operator()(const Slice& slice, uint32_t num_buckets, uint32_t /*num_log_buckets*/) const {
        const size_t hash = crc_hash_32(slice.data, static_cast<int32_t>(slice.size), CRC_SEED);
        return static_cast<uint32_t>(hash) & (num_buckets - 1);
    }
};

inline uint64_t splitmix64(uint64_t& state) {
    uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

std::vector<int128_t> make_int128_keys(size_t count) {
    std::vector<int128_t> keys(count);
    uint64_t rng = 0x123456789ABCDEF0ULL;
    for (size_t i = 0; i < count; ++i) {
        const uint64_t lo = splitmix64(rng);
        const uint64_t hi = splitmix64(rng);
        keys[i] = (static_cast<int128_t>(hi) << 64) | static_cast<int128_t>(lo);
    }
    return keys;
}

struct SliceDataset {
    std::vector<char> storage;
    std::vector<Slice> slices;
};

SliceDataset make_slice_dataset(size_t count, size_t len) {
    SliceDataset ds;
    ds.slices.resize(count);
    if (len == 0) {
        ds.storage.resize(1, '\0');
        for (size_t i = 0; i < count; ++i) {
            ds.slices[i] = Slice(ds.storage.data(), 0);
        }
        return ds;
    }

    ds.storage.resize(count * len);
    uint64_t rng = 0xCAFEBABE13579BDFULL ^ (static_cast<uint64_t>(len) * 0x9E3779B97F4A7C15ULL);
    size_t pos = 0;
    const size_t total = ds.storage.size();
    while (pos + 8 <= total) {
        const uint64_t v = splitmix64(rng);
        std::memcpy(ds.storage.data() + pos, &v, 8);
        pos += 8;
    }
    while (pos < total) {
        ds.storage[pos] = static_cast<char>(splitmix64(rng) & 0xFFU);
        ++pos;
    }
    for (size_t i = 0; i < count; ++i) {
        ds.slices[i] = Slice(ds.storage.data() + i * len, len);
    }
    return ds;
}

template <typename Hasher>
static void BM_JoinKeyHash_Int128(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    const auto keys = make_int128_keys(n);
    std::vector<uint32_t> buckets(n);
    const Hasher hasher;

    for (auto _ : state) {
        for (size_t i = 0; i < n; ++i) {
            buckets[i] = hasher(keys[i], kNumBuckets, kNumLogBuckets);
        }
        benchmark::DoNotOptimize(buckets.data());
        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n));
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n * sizeof(int128_t)));
}

template <typename Hasher>
static void BM_JoinKeyHash_Slice(benchmark::State& state) {
    const size_t len = static_cast<size_t>(state.range(0));
    const size_t n = static_cast<size_t>(state.range(1));
    const auto ds = make_slice_dataset(n, len);
    std::vector<uint32_t> buckets(n);
    const Hasher hasher;

    for (auto _ : state) {
        for (size_t i = 0; i < n; ++i) {
            buckets[i] = hasher(ds.slices[i], kNumBuckets, kNumLogBuckets);
        }
        benchmark::DoNotOptimize(buckets.data());
        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n));
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n * len));
}

BENCHMARK_TEMPLATE(BM_JoinKeyHash_Int128, BaselineJoinKeyHashInt128)
        ->Name("JoinKeyHash_Int128_Baseline_CRC32")
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

BENCHMARK_TEMPLATE(BM_JoinKeyHash_Int128, JoinKeyHash<int128_t>)
        ->Name("JoinKeyHash_Int128_Candidate_CRC64")
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

static void SliceBenchArgs(benchmark::internal::Benchmark* b) {
    for (int64_t len : {0, 4, 7, 8, 12, 16, 36, 128}) {
        for (int64_t n : {65536, 1000000}) {
            b->Args({len, n});
        }
    }
}

BENCHMARK_TEMPLATE(BM_JoinKeyHash_Slice, BaselineJoinKeyHashSlice)
        ->Name("JoinKeyHash_Slice_Baseline_CRC32")
        ->Apply(SliceBenchArgs);

BENCHMARK_TEMPLATE(BM_JoinKeyHash_Slice, JoinKeyHash<Slice>)
        ->Name("JoinKeyHash_Slice_Candidate_CRC64")
        ->Apply(SliceBenchArgs);

} // namespace
} // namespace starrocks

BENCHMARK_MAIN();
