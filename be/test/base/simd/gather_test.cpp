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

#include "base/simd/gather.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <random>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "base/testutil/parallel_test.h"

namespace starrocks {
namespace {

constexpr size_t kPoolSize = 200003;
// Written past the end of every destination to catch out-of-bounds stores.
constexpr size_t kGuard = 64;

template <typename T>
T make_value(size_t i) {
    return static_cast<T>(i * 2654435761ULL + 7);
}

template <typename T>
const std::vector<T>& cached_source() {
    static const std::vector<T> src = []() {
        std::vector<T> v(kPoolSize);
        for (size_t i = 0; i < kPoolSize; ++i) {
            v[i] = make_value<T>(i);
        }
        return v;
    }();
    return src;
}

template <typename IndexType>
std::vector<IndexType> make_indexes(size_t n, uint32_t seed, size_t max_index = kPoolSize) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<uint32_t> dist(0, static_cast<uint32_t>(max_index - 1));
    std::vector<IndexType> indexes(n);
    for (auto& index : indexes) {
        index = static_cast<IndexType>(dist(rng));
    }
    return indexes;
}

enum class FilterKind { AllZeros, AllOnes, Mixed };

std::vector<uint8_t> make_filter(size_t num_rows, FilterKind kind) {
    if (kind == FilterKind::AllZeros) return std::vector<uint8_t>(num_rows, 0);
    if (kind == FilterKind::AllOnes) return std::vector<uint8_t>(num_rows, 1);
    std::vector<uint8_t> flt(num_rows);
    for (size_t i = 0; i < num_rows; ++i) {
        const size_t pick = (i * 7 + num_rows) % 5;
        flt[i] = static_cast<uint8_t>(pick == 0 ? 1 : (pick == 1 ? 2 : 0));
    }
    return flt;
}

template <typename T, typename IndexType>
void verify_gather(const std::vector<T>& src, const std::vector<IndexType>& indexes, const T& sentinel,
                   std::optional<SourcePoolSize> pool_hint = std::nullopt) {
    const size_t n = indexes.size();
    std::vector<T> dest(n + kGuard, sentinel);
    if (pool_hint.has_value()) {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), n, *pool_hint);
    } else {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), n);
    }
    for (size_t i = 0; i < n; ++i) {
        ASSERT_EQ(src[indexes[i]], dest[i]) << "n=" << n << " i=" << i;
    }
    for (size_t i = n; i < dest.size(); ++i) {
        ASSERT_EQ(sentinel, dest[i]) << "write past end, n=" << n << " i=" << i;
    }
}

template <typename T, typename IndexType>
void verify_filtered_gather(const std::vector<T>& src, std::vector<IndexType> indexes,
                            const std::vector<uint8_t>& is_filtered, const T& sentinel, const T& filtered_expected,
                            std::optional<SourcePoolSize> pool_hint = std::nullopt,
                            bool poison_filtered_indices = false) {
    const size_t n = indexes.size();
    if (poison_filtered_indices) {
        for (size_t i = 0; i < n; ++i) {
            if (is_filtered[i] != 0) {
                indexes[i] = static_cast<IndexType>(src.size() + 50000 + i);
            }
        }
    }
    std::vector<T> dest(n + kGuard, sentinel);
    if (pool_hint.has_value()) {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), is_filtered.data(), n, *pool_hint);
    } else {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), is_filtered.data(), n);
    }
    for (size_t i = 0; i < n; ++i) {
        const T expected = (is_filtered[i] == 0) ? src[indexes[i]] : filtered_expected;
        ASSERT_EQ(expected, dest[i]) << "n=" << n << " i=" << i << " poison=" << poison_filtered_indices;
    }
    for (size_t i = n; i < dest.size(); ++i) {
        ASSERT_EQ(sentinel, dest[i]) << "write past end, n=" << n << " i=" << i;
    }
}

std::vector<uint32_t> make_palette_indexes(size_t n, size_t unique_keys, uint32_t stride, uint32_t seed, bool cyclic) {
    std::vector<uint32_t> indexes(n);
    std::mt19937 rng(seed);
    std::uniform_int_distribution<size_t> dist(0, unique_keys - 1);
    for (size_t i = 0; i < n; ++i) {
        const size_t slot = cyclic ? (i % unique_keys) : dist(rng);
        indexes[i] = static_cast<uint32_t>(slot * stride);
    }
    return indexes;
}

template <typename T>
void check_type_suite() {
    const auto& src = cached_source<T>();
    const T sentinel = make_value<T>(999983);
    const size_t threshold = SIMDGather::kPrefetchPoolBytes / sizeof(T);
    const std::vector<size_t> row_counts = {0, 1, 7, 8, 15, 16, 17, 511, 512, 513, 520, 528, 4095, 4096};
    const std::vector<std::optional<SourcePoolSize>> hints = {
            std::nullopt,
            SourcePoolSize{0},
            SourcePoolSize{threshold - 1},
            SourcePoolSize{threshold},
            SourcePoolSize{threshold + 1},
    };
    for (const auto& hint : hints) {
        for (size_t n : row_counts) {
            const auto idx_u32 = make_indexes<uint32_t>(n, 12345 + static_cast<uint32_t>(n));
            const auto idx_i32 = make_indexes<int32_t>(n, 23456 + static_cast<uint32_t>(n));
            verify_gather(src, idx_u32, sentinel, hint);
            verify_gather(src, idx_i32, sentinel, hint);
            for (FilterKind kind : {FilterKind::AllZeros, FilterKind::AllOnes, FilterKind::Mixed}) {
                const auto flt = make_filter(n, kind);
                verify_filtered_gather(src, idx_u32, flt, sentinel, T(0), hint, false);
                verify_filtered_gather(src, idx_i32, flt, sentinel, T(0), hint, true);
            }
        }
    }
}

struct TestPOD {
    int64_t x{0};
    int64_t y{0};
    TestPOD() = default;
    TestPOD(int64_t x_, int64_t y_) : x(x_), y(y_) {}
    bool operator==(const TestPOD& o) const = default;
};
static_assert(std::is_trivially_copyable_v<TestPOD> && !std::is_constructible_v<TestPOD, int>);

struct NonZeroDefaultIntWrapper {
    int32_t value{7};
    constexpr NonZeroDefaultIntWrapper() = default;
    constexpr explicit NonZeroDefaultIntWrapper(int v) : value(v) {}
    bool operator==(const NonZeroDefaultIntWrapper& o) const = default;
};
static_assert(std::is_trivially_copyable_v<NonZeroDefaultIntWrapper> &&
              std::is_constructible_v<NonZeroDefaultIntWrapper, int>);

template <typename... Args>
using gather_call_t = decltype(SIMDGather::gather(std::declval<Args>()...));

template <typename Void, typename... Args>
struct IsGatherCallable : std::false_type {};

template <typename... Args>
struct IsGatherCallable<std::void_t<gather_call_t<Args...>>, Args...> : std::true_type {};

template <typename... Args>
constexpr bool is_gather_callable_v = IsGatherCallable<void, Args...>::value;

} // namespace

PARALLEL_TEST(SIMDGatherTest, arithmetic_types_default_and_prefetch_boundaries) {
    check_type_suite<int8_t>();
    check_type_suite<int16_t>();
    check_type_suite<uint32_t>();
    check_type_suite<int32_t>();
    check_type_suite<int64_t>();
    check_type_suite<uint64_t>();
}

TEST(SIMDGatherTest, custom_types_and_non_trivial_strings) {
    constexpr size_t kCustomPool = 1024;
    const std::vector<size_t> row_counts = {0, 1, 7, 8, 511, 512, 520};

    std::vector<std::string> str_src(kCustomPool);
    std::vector<TestPOD> pod_src(kCustomPool);
    std::vector<NonZeroDefaultIntWrapper> wrap_src(kCustomPool);
    for (size_t i = 0; i < kCustomPool; ++i) {
        str_src[i] = std::string(i % 40, static_cast<char>('a' + (i % 26))) + std::to_string(i);
        pod_src[i] = TestPOD{static_cast<int64_t>(i * 3 + 1), static_cast<int64_t>(i * 7 + 2)};
        wrap_src[i] = NonZeroDefaultIntWrapper(static_cast<int>(i * 5 + 11));
    }
    const std::vector<std::string> str_src_copy = str_src;
    const std::string str_sentinel = "GUARD_SENTINEL";
    const TestPOD pod_sentinel{-1, -1};
    const NonZeroDefaultIntWrapper wrap_sentinel(999983);
    const std::vector<std::optional<SourcePoolSize>> hints = {std::nullopt, SourcePoolSize{0},
                                                              SourcePoolSize{16 * 1024 * 1024}};

    for (size_t n : row_counts) {
        const auto indexes = make_indexes<uint32_t>(n, 99 + static_cast<uint32_t>(n), kCustomPool);
        for (const auto& hint : hints) {
            // std::string exercises the non-trivially-copyable branch of gather_8_unrolled.
            verify_gather(str_src, indexes, str_sentinel, hint);
            verify_gather(pod_src, indexes, pod_sentinel, hint);
            for (FilterKind kind : {FilterKind::AllZeros, FilterKind::AllOnes, FilterKind::Mixed}) {
                const auto flt = make_filter(n, kind);
                // TestPOD exercises DataType{} default; NonZeroDefaultIntWrapper exercises DataType(0).
                verify_filtered_gather(pod_src, indexes, flt, pod_sentinel, TestPOD{}, hint, true);
                verify_filtered_gather(wrap_src, indexes, flt, wrap_sentinel, NonZeroDefaultIntWrapper(0), hint, true);
            }
        }
    }
    ASSERT_EQ(str_src_copy, str_src);
}

TEST(SIMDGatherTest, compile_time_contracts_and_template_dispatch) {
    // Reject raw (size_t, size_t) tails to prevent accidental swaps with legacy (buckets, num_rows).
    static_assert(!is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, size_t, size_t>);
    static_assert(!is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, const uint8_t*, size_t, size_t>);
    static_assert(is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, size_t, SourcePoolSize>);
    static_assert(
            is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, const uint8_t*, size_t, SourcePoolSize>);
    static_assert(is_gather_callable_v<int32_t*, const int16_t*, const uint32_t*, size_t, int>);
    static_assert(!std::is_convertible_v<size_t, SourcePoolSize>);
    static_assert(SourcePoolSize{7}.elements == 7);

    // Pin tuned prefetch and locality-gate constants.
    static_assert(SIMDGather::kPrefetchMinRows == 512);
    static_assert(SIMDGather::kPrefetchPoolBytes == 16 * 1024 * 1024);
    static_assert(SIMDGather::kPrefetchLookahead == 8);
    static_assert(SIMDGather::kPrefetchEarlySampleRows == 32);
    static_assert(SIMDGather::kPrefetchEarlyMaxUniqueBits == 12);
    static_assert(SIMDGather::kPrefetchMidSampleRows == 64);
    static_assert(SIMDGather::kPrefetchMidMaxUniqueBits == 46);
    static_assert(SIMDGather::kPrefetchLocalitySampleRows == 128);
    static_assert(SIMDGather::kPrefetchMinUniqueSampleBits == 72);

    // Explicitly exercise template-dispatched forwarding to out-of-line uint32_t/int32_t overloads in gather.cpp.
    const auto& usrc = cached_source<uint32_t>();
    const auto& isrc = cached_source<int32_t>();
    const auto indexes = make_indexes<uint32_t>(16, 42);
    const auto flt = make_filter(16, FilterKind::Mixed);
    std::vector<uint32_t> udest(16, 0);
    std::vector<int32_t> idest(16, 0);

    SIMDGather::gather<uint32_t, uint32_t>(udest.data(), usrc.data(), indexes.data(), 16, SourcePoolSize{16});
    SIMDGather::gather<int32_t, uint32_t>(idest.data(), isrc.data(), indexes.data(), 16, SourcePoolSize{16});
    for (size_t i = 0; i < 16; ++i) {
        ASSERT_EQ(usrc[indexes[i]], udest[i]);
        ASSERT_EQ(isrc[indexes[i]], idest[i]);
    }
    SIMDGather::gather<uint32_t, uint32_t, uint8_t>(udest.data(), usrc.data(), indexes.data(), flt.data(), 16,
                                                    SourcePoolSize{16});
    SIMDGather::gather<int32_t, uint32_t, uint8_t>(idest.data(), isrc.data(), indexes.data(), flt.data(), 16,
                                                   SourcePoolSize{16});
    for (size_t i = 0; i < 16; ++i) {
        ASSERT_EQ(flt[i] != 0 ? 0u : usrc[indexes[i]], udest[i]);
        ASSERT_EQ(flt[i] != 0 ? 0 : isrc[indexes[i]], idest[i]);
    }
}

TEST(SIMDGatherTest, locality_gate_stages_and_end_to_end) {
    constexpr size_t kSampleRows = SIMDGather::kPrefetchLocalitySampleRows;

    // Stage 0: Uniform (1-key) rejects immediately in O(1).
    for (uint32_t val : {0u, 1024u, 4194304u}) {
        std::vector<uint32_t> uniform(kSampleRows, val);
        EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(uniform.data()));
        EXPECT_FALSE(SIMDGather::should_prefetch_indexes<int64_t>(uniform.data()));
        EXPECT_FALSE(SIMDGather::should_prefetch_indexes(uniform.data(), sizeof(uint32_t)));
    }

    // Stage 1 (2..16 keys) & Stage 2 (32, 64 keys): both cyclic and random draws must reject.
    for (size_t unique_keys : {size_t(2), size_t(8), size_t(16), size_t(32), size_t(64)}) {
        for (bool cyclic : {true, false}) {
            const auto indexes = make_palette_indexes(kSampleRows, unique_keys, 2048, 54321 + unique_keys, cyclic);
            EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(indexes.data()));
            EXPECT_FALSE(SIMDGather::should_prefetch_indexes<int64_t>(indexes.data()));
        }
    }

    // Sequential contiguous indices reject in Stage 1.
    std::vector<uint32_t> seq(kSampleRows);
    for (size_t i = 0; i < kSampleRows; ++i) seq[i] = static_cast<uint32_t>(i);
    EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(seq.data()));

    // Stage 3 false branch: 64 distinct cache lines in rows 0..63 repeated in 64..127 (< 72 unique bits).
    std::vector<uint32_t> stage3_reject(kSampleRows);
    for (size_t i = 0; i < kSampleRows; ++i) stage3_reject[i] = static_cast<uint32_t>((i % 64) * 1024);
    EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(stage3_reject.data()));

    // Stage 3 true branch: high cardinality (4096 and 16M scattered keys) enables prefetching.
    for (size_t unique_keys : {size_t(4096), size_t(16 * 1024 * 1024)}) {
        std::mt19937 rng(static_cast<uint32_t>(100 + unique_keys));
        std::uniform_int_distribution<size_t> dist(0, unique_keys - 1);
        std::vector<uint32_t> high_u32(kSampleRows);
        std::vector<int32_t> high_i32(kSampleRows);
        for (size_t i = 0; i < kSampleRows; ++i) {
            const uint32_t idx = static_cast<uint32_t>(dist(rng) * 37);
            high_u32[i] = idx;
            high_i32[i] = static_cast<int32_t>(idx & 0x7FFFFFFFu);
        }
        EXPECT_TRUE(SIMDGather::should_prefetch_indexes<uint32_t>(high_u32.data()));
        EXPECT_TRUE(SIMDGather::should_prefetch_indexes<int64_t>(high_u32.data()));
        EXPECT_TRUE(SIMDGather::should_prefetch_indexes<int64_t>(high_i32.data()));
    }

    // End-to-end verification of locality-rejected (64 keys) vs prefetched (4096 keys) large-pool gathers.
    for (size_t unique_keys : {size_t(64), size_t(4096)}) {
        const auto indexes = make_palette_indexes(520, unique_keys, 37, 200 + unique_keys, false);
        verify_gather(cached_source<int32_t>(), indexes, int32_t{-123456789}, SourcePoolSize{16 * 1024 * 1024});
        verify_gather(cached_source<int64_t>(), indexes, int64_t{-123456789012345LL}, SourcePoolSize{16 * 1024 * 1024});
    }
}

} // namespace starrocks
