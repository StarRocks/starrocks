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

#include <cstdint>
#include <cstring>
#include <random>
#include <vector>

#include "base/simd/zero_mask.h"

namespace starrocks {

namespace {

constexpr size_t kChunkSize = 4096;

std::vector<uint32_t> make_u32_data(size_t n, int zero_pct) {
    std::mt19937_64 rng(42);
    std::vector<uint32_t> data(n);
    for (size_t i = 0; i < n; ++i) {
        if (zero_pct == 0) {
            data[i] = static_cast<uint32_t>(i + 1);
        } else if (zero_pct == 100) {
            data[i] = 0;
        } else if (static_cast<int>(rng() % 100) < zero_pct) {
            data[i] = 0;
        } else {
            data[i] = static_cast<uint32_t>((rng() & 0xFFFFu) + 1);
        }
    }
    return data;
}

std::vector<uint8_t> make_u8_data(size_t n, int zero_pct) {
    std::mt19937_64 rng(42);
    std::vector<uint8_t> data(n);
    for (size_t i = 0; i < n; ++i) {
        if (zero_pct == 0) {
            data[i] = 1;
        } else if (zero_pct == 100) {
            data[i] = 0;
        } else if (static_cast<int>(rng() % 100) < zero_pct) {
            data[i] = 0;
        } else {
            data[i] = 1;
        }
    }
    return data;
}

// Exact scalar baseline from JoinHashMap::_copy_build_column (join_hash_map.hpp):
// zero-initializes dst, then sets dst[i] = 1 whenever build_index[i] == 0.
inline void fill_zero_mask_u32_join_baseline(const uint32_t* __restrict src, uint8_t* __restrict dst, size_t count) {
    std::memset(dst, 0, count);
    for (size_t i = 0; i < count; ++i) {
        if (src[i] == 0) {
            dst[i] = 1;
        }
    }
}

// Exact scalar baseline from JoinHashMap::_search_ht_remain (join_hash_map.hpp).
inline size_t extract_zero_indices_join_baseline(const uint8_t* __restrict src, size_t start, size_t end,
                                                 uint32_t* __restrict out_indices, size_t max_out,
                                                 size_t* __restrict next_pos) {
    size_t match_count = 0;
    size_t i = start;
    for (; i < end; ++i) {
        if (src[i] == 0) {
            out_indices[match_count] = static_cast<uint32_t>(i);
            match_count++;
            if (match_count >= max_out) {
                i++;
                *next_pos = i;
                return match_count;
            }
        }
    }
    *next_pos = i;
    return match_count;
}

static void BM_FillZeroMaskU32_ScalarBaseline(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    const int zero_pct = static_cast<int>(state.range(1));
    auto src = make_u32_data(n, zero_pct);
    std::vector<uint8_t> dst(n);

    for (auto _ : state) {
        fill_zero_mask_u32_join_baseline(src.data(), dst.data(), n);
        benchmark::DoNotOptimize(dst.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(n));
    state.SetBytesProcessed(state.iterations() * static_cast<int64_t>(n * (sizeof(uint32_t) + sizeof(uint8_t))));
}

static void BM_FillZeroMaskU32_Simd(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    const int zero_pct = static_cast<int>(state.range(1));
    auto src = make_u32_data(n, zero_pct);
    std::vector<uint8_t> dst(n);

    for (auto _ : state) {
        SIMD::fill_zero_mask_u32(src.data(), dst.data(), n);
        benchmark::DoNotOptimize(dst.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(n));
    state.SetBytesProcessed(state.iterations() * static_cast<int64_t>(n * (sizeof(uint32_t) + sizeof(uint8_t))));
}

static void BM_ExtractZeroIndices_ScalarBaseline(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    const int zero_pct = static_cast<int>(state.range(1));
    auto src = make_u8_data(n, zero_pct);
    std::vector<uint32_t> out(kChunkSize);

    for (auto _ : state) {
        size_t pos = 0;
        size_t total = 0;
        while (pos < n) {
            size_t next_pos = pos;
            total += extract_zero_indices_join_baseline(src.data(), pos, n, out.data(), kChunkSize, &next_pos);
            benchmark::DoNotOptimize(out.data());
            pos = next_pos;
        }
        benchmark::DoNotOptimize(total);
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(n));
    state.SetBytesProcessed(state.iterations() * static_cast<int64_t>(n));
}

static void BM_ExtractZeroIndices_Simd(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    const int zero_pct = static_cast<int>(state.range(1));
    auto src = make_u8_data(n, zero_pct);
    std::vector<uint32_t> out(kChunkSize);

    for (auto _ : state) {
        size_t pos = 0;
        size_t total = 0;
        while (pos < n) {
            size_t next_pos = pos;
            total += SIMD::extract_zero_indices(src.data(), pos, n, out.data(), kChunkSize, &next_pos);
            benchmark::DoNotOptimize(out.data());
            pos = next_pos;
        }
        benchmark::DoNotOptimize(total);
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * static_cast<int64_t>(n));
    state.SetBytesProcessed(state.iterations() * static_cast<int64_t>(n));
}

BENCHMARK(BM_FillZeroMaskU32_ScalarBaseline)->ArgsProduct({{64, 512, 4096, 65536}, {0, 10, 50, 100}});
BENCHMARK(BM_FillZeroMaskU32_Simd)->ArgsProduct({{64, 512, 4096, 65536}, {0, 10, 50, 100}});

BENCHMARK(BM_ExtractZeroIndices_ScalarBaseline)->ArgsProduct({{4096, 65536, 1000000}, {0, 1, 10, 50, 95, 100}});
BENCHMARK(BM_ExtractZeroIndices_Simd)->ArgsProduct({{4096, 65536, 1000000}, {0, 1, 10, 50, 95, 100}});

} // namespace

} // namespace starrocks

BENCHMARK_MAIN();
