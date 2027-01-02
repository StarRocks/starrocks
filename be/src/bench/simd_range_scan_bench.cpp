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

// Apples-to-apples microbenchmarks for SIMD::max_offset_length_bounded and
// SIMD::minmax (int32_t / int64_t) against the exact scalar baselines in
// be/src/exec/join/join_hash_table.cpp.

#include <benchmark/benchmark.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <vector>

#include "base/simd/range_scan.h"

namespace starrocks {

namespace {

// Exact join_hash_table.cpp baseline for _get_binary_column_max_size: full
// non-early-exit scan over offsets[0..count].
static bool baseline_max_offset_length_bounded(const uint32_t* __restrict offsets, size_t count, uint32_t limit,
                                               uint32_t& out_max) {
    int64_t max_size = 0;
    for (size_t i = 0; i < count; ++i) {
        max_size = std::max<int64_t>(max_size, static_cast<int64_t>(offsets[i + 1] - offsets[i]));
    }
    if (max_size <= static_cast<int64_t>(limit)) {
        out_max = static_cast<uint32_t>(max_size);
        return true;
    }
    return false;
}

// Exact join_hash_table.cpp baseline for _try_use_range_direct_mapping: 2-pass
// std::min_element + std::max_element.
template <typename T>
static bool baseline_minmax(const T* __restrict data, size_t count, T& out_min, T& out_max) {
    if (count == 0) {
        return false;
    }
    out_min = *std::min_element(data, data + count);
    out_max = *std::max_element(data, data + count);
    return true;
}

enum class ExceedPosition {
    NONE,
    FIRST,
    MIDDLE,
    LAST,
};

std::vector<uint32_t> make_benchmark_offsets(size_t count, uint32_t limit, ExceedPosition exceed_pos) {
    std::vector<uint32_t> offsets(count + 1);
    std::mt19937 rng(0xBADC0FFE);
    std::uniform_int_distribution<uint32_t> dist(0, limit);
    offsets[0] = 0;
    size_t bad_idx = count;
    switch (exceed_pos) {
    case ExceedPosition::NONE:
        bad_idx = count;
        break;
    case ExceedPosition::FIRST:
        bad_idx = 0;
        break;
    case ExceedPosition::MIDDLE:
        bad_idx = count / 2;
        break;
    case ExceedPosition::LAST:
        bad_idx = count - 1;
        break;
    }
    for (size_t i = 0; i < count; ++i) {
        const uint32_t len = (i == bad_idx) ? (limit + 1) : dist(rng);
        offsets[i + 1] = offsets[i] + len;
    }
    return offsets;
}

template <ExceedPosition Pos, bool UseSimd>
static void BM_MaxOffsetLengthBounded(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    constexpr uint32_t kLimit = 16;
    const auto offsets = make_benchmark_offsets(n, kLimit, Pos);
    uint32_t out_max = 0;
    for (auto _ : state) {
        bool ok = false;
        if constexpr (UseSimd) {
            ok = SIMD::max_offset_length_bounded(offsets.data(), n, kLimit, out_max);
        } else {
            ok = baseline_max_offset_length_bounded(offsets.data(), n, kLimit, out_max);
        }
        benchmark::DoNotOptimize(ok);
        benchmark::DoNotOptimize(out_max);
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n));
}

template <typename T, bool UseSimd>
static void BM_MinMax(benchmark::State& state) {
    const size_t n = static_cast<size_t>(state.range(0));
    std::vector<T> data(n);
    std::mt19937_64 rng(0x123456789ABCDEF0ULL);
    std::uniform_int_distribution<T> dist(std::numeric_limits<T>::min(), std::numeric_limits<T>::max());
    for (auto& v : data) {
        v = dist(rng);
    }
    T mn = 0;
    T mx = 0;
    for (auto _ : state) {
        bool ok = false;
        if constexpr (UseSimd) {
            ok = SIMD::minmax(data.data(), n, mn, mx);
        } else {
            ok = baseline_minmax(data.data(), n, mn, mx);
        }
        benchmark::DoNotOptimize(ok);
        benchmark::DoNotOptimize(mn);
        benchmark::DoNotOptimize(mx);
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(n));
}

} // namespace

BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::NONE, false)
        ->Name("OffsetScan_AllWithin/Baseline")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);
BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::NONE, true)
        ->Name("OffsetScan_AllWithin/SIMD")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::FIRST, false)
        ->Name("OffsetScan_ExceedAt0/Baseline")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);
BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::FIRST, true)
        ->Name("OffsetScan_ExceedAt0/SIMD")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::MIDDLE, false)
        ->Name("OffsetScan_ExceedAt50pct/Baseline")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);
BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::MIDDLE, true)
        ->Name("OffsetScan_ExceedAt50pct/SIMD")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::LAST, false)
        ->Name("OffsetScan_ExceedAtLast/Baseline")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);
BENCHMARK_TEMPLATE(BM_MaxOffsetLengthBounded, ExceedPosition::LAST, true)
        ->Name("OffsetScan_ExceedAtLast/SIMD")
        ->Arg(64)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

BENCHMARK_TEMPLATE(BM_MinMax, int32_t, false)
        ->Name("MinMax_Int32/Baseline")
        ->Arg(64)
        ->Arg(512)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);
BENCHMARK_TEMPLATE(BM_MinMax, int32_t, true)
        ->Name("MinMax_Int32/SIMD")
        ->Arg(64)
        ->Arg(512)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

BENCHMARK_TEMPLATE(BM_MinMax, int64_t, false)
        ->Name("MinMax_Int64/Baseline")
        ->Arg(64)
        ->Arg(512)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);
BENCHMARK_TEMPLATE(BM_MinMax, int64_t, true)
        ->Name("MinMax_Int64/SIMD")
        ->Arg(64)
        ->Arg(512)
        ->Arg(4096)
        ->Arg(65536)
        ->Arg(1000000);

} // namespace starrocks

BENCHMARK_MAIN();
