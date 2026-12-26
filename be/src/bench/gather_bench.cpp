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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <random>
#include <tuple>
#include <utility>
#include <vector>

#include "base/simd/gather.h"

namespace starrocks {

namespace {

// 4M elements = 16 MiB (int32) / 32 MiB (int64), exceeding per-core L2 and straddling L3.
// 64M elements = 256 MiB (int32) / 512 MiB (int64), exceeding typical LLCs.
constexpr int64_t kSmallPool = 4 * 1024 * 1024;
constexpr int64_t kBigPool = 64 * 1024 * 1024;

// Pre-generate at least 4M indexes (16 MiB) and rotate through disjoint num_rows slices across
// timed iterations so small-batch runs do not stay warm in L1/L2 after the untimed self-check.
constexpr size_t kMinIndexRingSize = 4 * 1024 * 1024;

size_t index_ring_size(size_t num_rows) {
    const size_t min_slices = std::max<size_t>(2, (kMinIndexRingSize + num_rows - 1) / num_rows);
    return min_slices * num_rows;
}

template <typename T>
const std::vector<T>& cached_source(size_t pool_size) {
    static std::map<size_t, std::vector<T>> cache;
    auto [it, inserted] = cache.try_emplace(pool_size);
    if (inserted) {
        it->second.resize(pool_size);
        for (size_t i = 0; i < pool_size; ++i) {
            it->second[i] = static_cast<T>(i * 17 + 1);
        }
    }
    return it->second;
}

const std::vector<uint32_t>& cached_random_indexes(size_t pool_size, size_t num_rows) {
    const size_t ring_size = index_ring_size(num_rows);
    static std::map<std::pair<size_t, size_t>, std::vector<uint32_t>> cache;
    auto [it, inserted] = cache.try_emplace(std::make_pair(pool_size, ring_size));
    if (inserted) {
        std::mt19937 rng(12345);
        std::uniform_int_distribution<uint32_t> dist(0, static_cast<uint32_t>(pool_size - 1));
        it->second.resize(ring_size);
        for (auto& idx : it->second) {
            idx = dist(rng);
        }
    }
    return it->second;
}

const std::vector<uint32_t>& cached_low_cardinality_indexes(size_t pool_size, size_t num_rows, size_t unique_keys) {
    const size_t ring_size = index_ring_size(num_rows);
    static std::map<std::tuple<size_t, size_t, size_t>, std::vector<uint32_t>> cache;
    auto [it, inserted] = cache.try_emplace(std::make_tuple(pool_size, ring_size, unique_keys));
    if (inserted) {
        std::mt19937 palette_rng(67890 + unique_keys);
        std::uniform_int_distribution<uint32_t> pool_dist(0, static_cast<uint32_t>(pool_size - 1));
        std::vector<uint32_t> palette(unique_keys);
        for (auto& p : palette) {
            p = pool_dist(palette_rng);
        }
        std::mt19937 ring_rng(12345 + unique_keys);
        std::uniform_int_distribution<size_t> key_dist(0, unique_keys - 1);
        it->second.resize(ring_size);
        for (auto& idx : it->second) {
            idx = palette[key_dist(ring_rng)];
        }
    }
    return it->second;
}

const std::vector<uint8_t>& cached_filter_ring(size_t num_rows, int null_pct) {
    const size_t ring_size = index_ring_size(num_rows);
    static std::map<std::pair<size_t, int>, std::vector<uint8_t>> cache;
    auto [it, inserted] = cache.try_emplace(std::make_pair(ring_size, null_pct));
    if (inserted) {
        it->second.assign(ring_size, static_cast<uint8_t>(null_pct >= 100 ? 1 : 0));
        if (null_pct > 0 && null_pct < 100) {
            std::mt19937 rng(54321);
            std::uniform_int_distribution<int> dist(0, 99);
            for (auto& f : it->second) {
                f = (dist(rng) < null_pct) ? 1 : 0;
            }
        }
    }
    return it->second;
}

// One page-aligned destination buffer per (element type, num_rows), shared by every benchmark variant
// so variants see identical 4K-aliasing / cache-set layout for the store stream.
struct AlignedFree {
    void operator()(void* p) const { std::free(p); }
};

template <typename T>
struct AlignedBuffer {
    static constexpr size_t kAlign = 4096;
    explicit AlignedBuffer(size_t n) {
        const size_t bytes = (n * sizeof(T) + kAlign + kAlign - 1) / kAlign * kAlign;
        data.reset(static_cast<T*>(std::aligned_alloc(kAlign, bytes)));
    }
    std::unique_ptr<T, AlignedFree> data;
};

template <typename T>
T* shared_dest(size_t num_rows) {
    static std::map<size_t, AlignedBuffer<T>> cache;
    auto it = cache.find(num_rows);
    if (it == cache.end()) {
        it = cache.emplace(num_rows, AlignedBuffer<T>(num_rows)).first;
    }
    return it->second.data.get();
}

template <typename T>
bool self_check(const T* dest, const std::vector<T>& src, const uint32_t* indexes, size_t num_rows) {
    for (size_t i = 0; i < num_rows; ++i) {
        if (dest[i] != src[indexes[i]]) {
            return false;
        }
    }
    return true;
}

template <typename T>
bool self_check_filtered(const T* dest, const std::vector<T>& src, const uint32_t* indexes, const uint8_t* is_filtered,
                         size_t num_rows) {
    for (size_t i = 0; i < num_rows; ++i) {
        const T expected = (is_filtered[i] == 0) ? src[indexes[i]] : static_cast<T>(0);
        if (dest[i] != expected) {
            return false;
        }
    }
    return true;
}

template <typename T, typename GatherFn>
void run_gather_fn(benchmark::State& state, const std::vector<T>& src, const std::vector<uint32_t>& index_ring,
                   size_t num_rows, GatherFn&& gather_fn) {
    if (num_rows == 0 || index_ring.size() < num_rows) {
        state.SkipWithError("invalid index ring size for num_rows");
        return;
    }
    T* dest = shared_dest<T>(num_rows);
    if (dest == nullptr) {
        state.SkipWithError("destination allocation failed");
        return;
    }
    std::fill(dest, dest + num_rows, static_cast<T>(-1));
    for (size_t i = 0; i < num_rows; ++i) {
        if (src[index_ring[i]] == static_cast<T>(-1)) {
            dest[i] = static_cast<T>(0);
        }
    }

    gather_fn(dest, src.data(), index_ring.data(), num_rows);
    if (!self_check(dest, src, index_ring.data(), num_rows)) {
        state.SkipWithError("gathered value mismatch");
        return;
    }

    const size_t ring_size = index_ring.size();
    size_t offset = (num_rows < ring_size) ? num_rows : 0;
    for (auto _ : state) {
        gather_fn(dest, src.data(), index_ring.data() + offset, num_rows);
        benchmark::DoNotOptimize(dest);
        benchmark::ClobberMemory();
        offset += num_rows;
        if (offset + num_rows > ring_size) {
            offset = 0;
        }
    }
    state.SetBytesProcessed(state.iterations() * num_rows * sizeof(T));
    state.SetItemsProcessed(state.iterations() * num_rows);
}

template <typename T, typename GatherFn>
void run_filtered_gather_fn(benchmark::State& state, const std::vector<T>& src, const std::vector<uint32_t>& index_ring,
                            const std::vector<uint8_t>& filter_ring, size_t num_rows, GatherFn&& gather_fn) {
    if (num_rows == 0 || index_ring.size() < num_rows || filter_ring.size() < index_ring.size()) {
        state.SkipWithError("invalid index or filter ring size for num_rows");
        return;
    }
    T* dest = shared_dest<T>(num_rows);
    if (dest == nullptr) {
        state.SkipWithError("destination allocation failed");
        return;
    }
    std::fill(dest, dest + num_rows, static_cast<T>(-1));
    for (size_t i = 0; i < num_rows; ++i) {
        const T expected = (filter_ring[i] == 0) ? src[index_ring[i]] : static_cast<T>(0);
        if (expected == static_cast<T>(-1)) {
            dest[i] = static_cast<T>(1);
        }
    }

    gather_fn(dest, src.data(), index_ring.data(), filter_ring.data(), num_rows);
    if (!self_check_filtered(dest, src, index_ring.data(), filter_ring.data(), num_rows)) {
        state.SkipWithError("filtered gathered value mismatch");
        return;
    }

    const size_t ring_size = index_ring.size();
    size_t offset = (num_rows < ring_size) ? num_rows : 0;
    for (auto _ : state) {
        gather_fn(dest, src.data(), index_ring.data() + offset, filter_ring.data() + offset, num_rows);
        benchmark::DoNotOptimize(dest);
        benchmark::ClobberMemory();
        offset += num_rows;
        if (offset + num_rows > ring_size) {
            offset = 0;
        }
    }
    state.SetBytesProcessed(state.iterations() * num_rows * sizeof(T));
    state.SetItemsProcessed(state.iterations() * num_rows);
}

bool valid_pool_args(benchmark::State& state, size_t num_rows, size_t pool_size) {
    if (num_rows == 0 || pool_size == 0 || pool_size - 1 > std::numeric_limits<uint32_t>::max()) {
        state.SkipWithError("benchmark arguments out of range for uint32 indexes");
        return false;
    }
    return true;
}

template <typename T, typename GatherFn>
void run_random(benchmark::State& state, GatherFn&& fn) {
    const size_t num_rows = state.range(0);
    const size_t pool_size = state.range(1);
    if (!valid_pool_args(state, num_rows, pool_size)) {
        return;
    }
    try {
        run_gather_fn(state, cached_source<T>(pool_size), cached_random_indexes(pool_size, num_rows), num_rows,
                      std::forward<GatherFn>(fn));
    } catch (const std::bad_alloc&) {
        state.SkipWithError("out of memory building benchmark pools");
    }
}

template <typename T, typename GatherFn>
void run_filtered(benchmark::State& state, GatherFn&& fn) {
    const size_t num_rows = state.range(0);
    const size_t pool_size = state.range(1);
    const int null_pct = static_cast<int>(state.range(2));
    if (!valid_pool_args(state, num_rows, pool_size)) {
        return;
    }
    try {
        run_filtered_gather_fn(state, cached_source<T>(pool_size), cached_random_indexes(pool_size, num_rows),
                               cached_filter_ring(num_rows, null_pct), num_rows, std::forward<GatherFn>(fn));
    } catch (const std::bad_alloc&) {
        state.SkipWithError("out of memory building benchmark pools");
    }
}

template <typename T, typename GatherFn>
void run_low_cardinality(benchmark::State& state, GatherFn&& fn) {
    const size_t num_rows = state.range(0);
    const size_t pool_size = state.range(1);
    const size_t unique_keys = state.range(2);
    if (!valid_pool_args(state, num_rows, pool_size) || unique_keys == 0) {
        state.SkipWithError("benchmark arguments out of range for uint32 indexes");
        return;
    }
    try {
        run_gather_fn(state, cached_source<T>(pool_size),
                      cached_low_cardinality_indexes(pool_size, num_rows, unique_keys), num_rows,
                      std::forward<GatherFn>(fn));
    } catch (const std::bad_alloc&) {
        state.SkipWithError("out of memory building benchmark pools");
    }
}

} // namespace

template <typename T>
static void BM_Gather_Baseline(benchmark::State& state) {
    run_random<T>(state, [](T* d, const T* s, const uint32_t* idx, size_t n) { SIMDGather::gather(d, s, idx, n); });
}

template <typename T>
static void BM_Gather_CallerInformed(benchmark::State& state) {
    const size_t pool_size = state.range(1);
    run_random<T>(state, [pool_size](T* d, const T* s, const uint32_t* idx, size_t n) {
        SIMDGather::gather(d, s, idx, n, SourcePoolSize{pool_size});
    });
}

template <typename T>
static void BM_Gather_Filtered_Baseline(benchmark::State& state) {
    run_filtered<T>(state, [](T* d, const T* s, const uint32_t* idx, const uint8_t* flt, size_t n) {
        SIMDGather::gather(d, s, idx, flt, n);
    });
}

template <typename T>
static void BM_Gather_Filtered_CallerInformed(benchmark::State& state) {
    const size_t pool_size = state.range(1);
    run_filtered<T>(state, [pool_size](T* d, const T* s, const uint32_t* idx, const uint8_t* flt, size_t n) {
        SIMDGather::gather(d, s, idx, flt, n, SourcePoolSize{pool_size});
    });
}

template <typename T>
static void BM_Gather_LowCardinality_Baseline(benchmark::State& state) {
    run_low_cardinality<T>(state,
                           [](T* d, const T* s, const uint32_t* idx, size_t n) { SIMDGather::gather(d, s, idx, n); });
}

template <typename T>
static void BM_Gather_LowCardinality_CallerInformed(benchmark::State& state) {
    const size_t pool_size = state.range(1);
    run_low_cardinality<T>(state, [pool_size](T* d, const T* s, const uint32_t* idx, size_t n) {
        SIMDGather::gather(d, s, idx, n, SourcePoolSize{pool_size});
    });
}

// Focused apples-to-apples matrix: small gated-off pools (4K, 1M) + large pools (4M=16/32 MiB, 8M=32/64 MiB, 64M=256/512 MiB).
#define STARROCKS_GATHER_SIZES \
    ArgsProduct({{512, 4096}, {4096, 1024 * 1024, kSmallPool, 8 * 1024 * 1024, kBigPool}})->ArgNames({"rows", "pool"})

#define STARROCKS_GATHER_FILTERED_SIZES \
    ArgsProduct({{512, 4096}, {kSmallPool, kBigPool}, {0, 50, 100}})->ArgNames({"rows", "pool", "null_pct"})

#define STARROCKS_GATHER_LOCALITY_SIZES                                                 \
    ArgsProduct({{512, 4096}, {kSmallPool, 16 * 1024 * 1024, kBigPool}, {1, 64, 4096}}) \
            ->ArgNames({"rows", "pool", "unique_keys"})

BENCHMARK_TEMPLATE(BM_Gather_Baseline, int32_t)->STARROCKS_GATHER_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_Baseline, int64_t)->STARROCKS_GATHER_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_CallerInformed, int32_t)->STARROCKS_GATHER_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_CallerInformed, int64_t)->STARROCKS_GATHER_SIZES;

BENCHMARK_TEMPLATE(BM_Gather_Filtered_Baseline, int32_t)->STARROCKS_GATHER_FILTERED_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_Filtered_Baseline, int64_t)->STARROCKS_GATHER_FILTERED_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_Filtered_CallerInformed, int32_t)->STARROCKS_GATHER_FILTERED_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_Filtered_CallerInformed, int64_t)->STARROCKS_GATHER_FILTERED_SIZES;

BENCHMARK_TEMPLATE(BM_Gather_LowCardinality_Baseline, int32_t)->STARROCKS_GATHER_LOCALITY_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_LowCardinality_Baseline, int64_t)->STARROCKS_GATHER_LOCALITY_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_LowCardinality_CallerInformed, int32_t)->STARROCKS_GATHER_LOCALITY_SIZES;
BENCHMARK_TEMPLATE(BM_Gather_LowCardinality_CallerInformed, int64_t)->STARROCKS_GATHER_LOCALITY_SIZES;

} // namespace starrocks

BENCHMARK_MAIN();
