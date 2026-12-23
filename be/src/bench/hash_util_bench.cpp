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
#include <zlib.h>

#include <cstring>
#include <mutex>
#include <vector>

#include "base/hash/hash_util.hpp"
#include "base/hash/xxh3.h"

namespace starrocks {

static char __attribute__((aligned((64)))) g_bench_buf[2048];
static std::once_flag g_bench_buf_init;

static void init_bench_buffer() {
    for (size_t i = 0; i < sizeof(g_bench_buf); ++i) {
        g_bench_buf[i] = static_cast<char>((i * 31 + 17) & 0xff);
    }
}

static void BM_HashUtil_Hash32(benchmark::State& state) {
    std::call_once(g_bench_buf_init, init_bench_buffer);
    int32_t len = state.range(0);
    uint32_t seed = 0x811C9DC5;
    uint32_t res = 0;
    for (auto _ : state) {
        res ^= HashUtil::hash(g_bench_buf, len, seed);
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(len));
}

static void BM_HashUtil_Hash64(benchmark::State& state) {
    std::call_once(g_bench_buf_init, init_bench_buffer);
    int32_t len = state.range(0);
    uint64_t seed = 0x1234567890abcdefULL;
    uint64_t res = 0;
    for (auto _ : state) {
        res ^= HashUtil::hash64(g_bench_buf, len, seed);
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(len));
}

static void BM_HashUtil_CrcHash32(benchmark::State& state) {
    std::call_once(g_bench_buf_init, init_bench_buffer);
    int32_t len = state.range(0);
    uint32_t seed = 0x13579bdu;
    uint32_t res = 0;
    for (auto _ : state) {
        res ^= HashUtil::crc_hash(g_bench_buf, len, seed);
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(len));
}

static void BM_HashUtil_CrcHash64(benchmark::State& state) {
    std::call_once(g_bench_buf_init, init_bench_buffer);
    int32_t len = state.range(0);
    uint64_t seed = 0x12345678abcdef90ULL;
    uint64_t res = 0;
    for (auto _ : state) {
        res ^= HashUtil::crc_hash64(g_bench_buf, len, seed);
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(len));
}

struct RowsetIdMock {
    int64_t hi{0x1234567890abcdefULL};
    int64_t mi{0x0fedcba987654321ULL};
    int64_t lo{0x55aa55aa33cc33ccULL};
};

static void BM_HashUtil_RowsetIdHash64(benchmark::State& state) {
    RowsetIdMock rowset_id;
    uint64_t res = 0;
    for (auto _ : state) {
        uint64_t seed = 0;
        seed = HashUtil::hash64(&rowset_id.hi, sizeof(rowset_id.hi), seed);
        seed = HashUtil::hash64(&rowset_id.mi, sizeof(rowset_id.mi), seed);
        seed = HashUtil::hash64(&rowset_id.lo, sizeof(rowset_id.lo), seed);
        res ^= seed;
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * 24);
}

static void BM_HashUtil_ZlibSoftwareCrc32(benchmark::State& state) {
    std::call_once(g_bench_buf_init, init_bench_buffer);
    int32_t len = state.range(0);
    uint32_t seed = 0x13579bdu;
    uint32_t res = 0;
    const char* buf = g_bench_buf;
    for (auto _ : state) {
        benchmark::DoNotOptimize(buf);
        res ^= static_cast<uint32_t>(
                ::crc32(seed, reinterpret_cast<const unsigned char*>(buf), static_cast<uInt>(len)));
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(len));
}

static void BM_HashUtil_ZlibCrcHash(benchmark::State& state) {
    std::call_once(g_bench_buf_init, init_bench_buffer);
    int32_t len = state.range(0);
    uint32_t seed = 0x13579bdu;
    uint32_t res = 0;
    const char* buf = g_bench_buf;
    for (auto _ : state) {
        benchmark::DoNotOptimize(buf);
        res ^= HashUtil::zlib_crc_hash(buf, len, seed);
        benchmark::DoNotOptimize(res);
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(len));
}

ALWAYS_INLINE static inline uint32_t xxh3_hash_inlined(const void* data, int32_t bytes, uint32_t seed) {
    if (__builtin_constant_p(bytes) && bytes >= 0) {
        if (bytes <= 16) {
            uint64_t h = XXH3_len_0to16_64b(static_cast<const xxh_u8*>(data), static_cast<size_t>(bytes), XXH3_kSecret,
                                            seed);
#if defined(__aarch64__)
            XXH_COMPILER_GUARD(h);
#endif
            return static_cast<uint32_t>(h);
        }
        if (bytes <= 128) {
            return static_cast<uint32_t>(XXH3_len_17to128_64b(static_cast<const xxh_u8*>(data),
                                                              static_cast<size_t>(bytes), XXH3_kSecret,
                                                              sizeof(XXH3_kSecret), seed));
        }
    }
    return static_cast<uint32_t>(
            XXH3_64bits_withSeed(data, UNLIKELY(bytes < 0) ? 0 : static_cast<size_t>(bytes), seed));
}

struct alignas(16) BenchInt256 {
    uint64_t v[4];
};

template <typename T>
static void init_fixed_bench_data(std::vector<T>& data) {
    auto* raw = reinterpret_cast<uint8_t*>(data.data());
    const size_t total_bytes = data.size() * sizeof(T);
    for (size_t i = 0; i < total_bytes; ++i) {
        raw[i] = static_cast<uint8_t>((i * 131u + 17u) & 0xffu);
    }
}

template <typename T>
static void BM_ColumnHash_XXH3_Baseline(benchmark::State& state) {
    constexpr size_t kChunkSize = 4096;
    std::vector<T> data(kChunkSize);
    init_fixed_bench_data(data);
    std::vector<uint32_t> hashes(kChunkSize, HashUtil::XXH3_SEED_32);
    for (auto _ : state) {
        for (size_t i = 0; i < kChunkSize; ++i) {
            hashes[i] = static_cast<uint32_t>(XXH3_64bits_withSeed(&data[i], sizeof(T), hashes[i]));
        }
        benchmark::DoNotOptimize(hashes.data());
        benchmark::ClobberMemory();
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(kChunkSize * sizeof(T)));
    state.SetItemsProcessed(int64_t(state.iterations()) * int64_t(kChunkSize));
}

template <typename T>
static void BM_ColumnHash_XXH3_Inlined(benchmark::State& state) {
    constexpr size_t kChunkSize = 4096;
    std::vector<T> data(kChunkSize);
    init_fixed_bench_data(data);
    std::vector<uint32_t> hashes(kChunkSize, HashUtil::XXH3_SEED_32);
    for (auto _ : state) {
        for (size_t i = 0; i < kChunkSize; ++i) {
            hashes[i] = xxh3_hash_inlined(&data[i], sizeof(T), hashes[i]);
        }
        benchmark::DoNotOptimize(hashes.data());
        benchmark::ClobberMemory();
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(kChunkSize * sizeof(T)));
    state.SetItemsProcessed(int64_t(state.iterations()) * int64_t(kChunkSize));
}

static void BM_ColumnHash_XXH3_String_Baseline(benchmark::State& state) {
    constexpr size_t kChunkSize = 4096;
    const uint32_t len = static_cast<uint32_t>(state.range(0));
    std::vector<uint8_t> buf(kChunkSize * len, 0x3c);
    std::vector<uint32_t> offsets(kChunkSize + 1);
    for (size_t i = 0; i <= kChunkSize; ++i) {
        offsets[i] = static_cast<uint32_t>(i * len);
    }
    std::vector<uint32_t> hashes(kChunkSize, HashUtil::XXH3_SEED_32);
    for (auto _ : state) {
        for (size_t i = 0; i < kChunkSize; ++i) {
            uint32_t row_len = offsets[i + 1] - offsets[i];
            if (row_len > 0) {
                hashes[i] = static_cast<uint32_t>(
                        XXH3_64bits_withSeed(buf.data() + offsets[i], static_cast<size_t>(row_len), hashes[i]));
            }
        }
        benchmark::DoNotOptimize(hashes.data());
        benchmark::ClobberMemory();
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(kChunkSize * len));
    state.SetItemsProcessed(int64_t(state.iterations()) * int64_t(kChunkSize));
}

static void BM_ColumnHash_XXH3_String_Inlined(benchmark::State& state) {
    constexpr size_t kChunkSize = 4096;
    const uint32_t len = static_cast<uint32_t>(state.range(0));
    std::vector<uint8_t> buf(kChunkSize * len, 0x3c);
    std::vector<uint32_t> offsets(kChunkSize + 1);
    for (size_t i = 0; i <= kChunkSize; ++i) {
        offsets[i] = static_cast<uint32_t>(i * len);
    }
    std::vector<uint32_t> hashes(kChunkSize, HashUtil::XXH3_SEED_32);
    for (auto _ : state) {
        for (size_t i = 0; i < kChunkSize; ++i) {
            uint32_t row_len = offsets[i + 1] - offsets[i];
            if (row_len > 0) {
                hashes[i] = xxh3_hash_inlined(buf.data() + offsets[i], static_cast<int32_t>(row_len), hashes[i]);
            }
        }
        benchmark::DoNotOptimize(hashes.data());
        benchmark::ClobberMemory();
    }
    state.SetBytesProcessed(int64_t(state.iterations()) * int64_t(kChunkSize * len));
    state.SetItemsProcessed(int64_t(state.iterations()) * int64_t(kChunkSize));
}

BENCHMARK(BM_HashUtil_Hash32)->Arg(0)->Arg(4)->Arg(8)->Arg(16)->Arg(32)->Arg(128)->Arg(1024);
BENCHMARK(BM_HashUtil_Hash64)->Arg(0)->Arg(8)->Arg(32)->Arg(128)->Arg(1024);
BENCHMARK(BM_HashUtil_CrcHash32)->Arg(0)->Arg(4)->Arg(8)->Arg(16)->Arg(32)->Arg(128)->Arg(1024);
BENCHMARK(BM_HashUtil_CrcHash64)->Arg(0)->Arg(8)->Arg(32)->Arg(128)->Arg(1024);
BENCHMARK(BM_HashUtil_RowsetIdHash64);
BENCHMARK(BM_HashUtil_ZlibSoftwareCrc32)->Arg(4)->Arg(8)->Arg(16)->Arg(32)->Arg(128)->Arg(1024);
BENCHMARK(BM_HashUtil_ZlibCrcHash)->Arg(4)->Arg(8)->Arg(16)->Arg(32)->Arg(128)->Arg(1024);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Baseline, int8_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Inlined, int8_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Baseline, int16_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Inlined, int16_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Baseline, int32_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Inlined, int32_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Baseline, int64_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Inlined, int64_t);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Baseline, __int128);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Inlined, __int128);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Baseline, BenchInt256);
BENCHMARK_TEMPLATE(BM_ColumnHash_XXH3_Inlined, BenchInt256);
BENCHMARK(BM_ColumnHash_XXH3_String_Baseline)->Arg(8)->Arg(24)->Arg(50)->Arg(100);
BENCHMARK(BM_ColumnHash_XXH3_String_Inlined)->Arg(8)->Arg(24)->Arg(50)->Arg(100);

} // namespace starrocks

BENCHMARK_MAIN();
