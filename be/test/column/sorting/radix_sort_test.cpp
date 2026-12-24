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

#include "column/sorting/radix_sort.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <latch>
#include <limits>
#include <random>
#include <thread>
#include <vector>

#include "base/orlp/pdqsort.h"
#include "base/string/slice.h"
#include "base/testutil/sync_point.h"
#include "base/types/decimal12.h"
#include "base/types/int128.h"
#include "base/types/int256.h"
#include "base/types/int96.h"
#include "base/types/uint24.h"
#include "column/column_sorter_comparator.h"
#include "column/sorting/sort_permute.h"
#include "common/config_exec_flow_fwd.h"
#include "types/date_value.h"
#include "types/decimalv2_value.h"
#include "types/timestamp_value.h"

namespace starrocks {
namespace {

TEST(RadixSortTest, ConceptSatisfaction) {
    static_assert(RadixSortable<uint8_t> && RadixSortable<uint16_t> && RadixSortable<uint32_t> &&
                  RadixSortable<uint64_t> && RadixSortable<int8_t> && RadixSortable<int16_t> &&
                  RadixSortable<int32_t> && RadixSortable<int64_t> && RadixSortable<float> && RadixSortable<double> &&
                  RadixSortable<DateValue> && RadixSortable<TimestampValue>);
    static_assert(!RadixSortable<int128_t> && !RadixSortable<int256_t> && !RadixSortable<DecimalV2Value> &&
                  !RadixSortable<uint24_t> && !RadixSortable<int96_t> && !RadixSortable<decimal12_t> &&
                  !RadixSortable<Slice>);
    SUCCEED();
}

template <RadixSortable T>
void verify_ordered_keys(const std::vector<T>& sorted_values) {
    for (size_t i = 1; i < sorted_values.size(); ++i) {
        EXPECT_LT(RadixSortTraits<T>::to_radix_key(sorted_values[i - 1], true),
                  RadixSortTraits<T>::to_radix_key(sorted_values[i], true));
        EXPECT_GT(RadixSortTraits<T>::to_radix_key(sorted_values[i - 1], false),
                  RadixSortTraits<T>::to_radix_key(sorted_values[i], false));
    }
}

template <typename... IntTs>
void verify_int_traits() {
    auto check = []<typename IntT>() {
        using L = std::numeric_limits<IntT>;
        if constexpr (std::is_signed_v<IntT>) {
            verify_ordered_keys<IntT>({L::min(), static_cast<IntT>(-100), -1, 0, 1, static_cast<IntT>(100), L::max()});
        } else {
            const IntT mid = static_cast<IntT>(IntT(1) << (sizeof(IntT) * 8 - 1));
            verify_ordered_keys<IntT>({0, 1, static_cast<IntT>(mid - 1), mid, L::max()});
        }
    };
    (check.template operator()<IntTs>(), ...);
}

template <typename FloatT, typename UIntT>
std::vector<FloatT> float_special_values(UIntT nan1_bits, UIntT nan2_bits) {
    using L = std::numeric_limits<FloatT>;
    FloatT nan1, nan2;
    std::memcpy(&nan1, &nan1_bits, sizeof(FloatT));
    std::memcpy(&nan2, &nan2_bits, sizeof(FloatT));
    // [0..10] strictly ordered (-inf..+inf); [11..16] all canonicalize to +0.0 (index 5)
    std::vector<FloatT> v = {-L::infinity(),  -L::max(),        static_cast<FloatT>(-1.0),
                             -L::min(),       -L::denorm_min(), static_cast<FloatT>(+0.0),
                             L::denorm_min(), L::min(),         static_cast<FloatT>(1.0),
                             L::max(),        L::infinity()};
    for (FloatT z : {static_cast<FloatT>(-0.0), L::quiet_NaN(), L::signaling_NaN(), -L::quiet_NaN(), nan1, nan2}) {
        v.push_back(z);
    }
    return v;
}

template <typename FloatT, typename UIntT>
void verify_float_traits(UIntT nan1_bits, UIntT nan2_bits) {
    auto vals = float_special_values<FloatT, UIntT>(nan1_bits, nan2_bits);
    verify_ordered_keys<FloatT>({vals.begin(), vals.begin() + 11});
    for (bool asc : {true, false}) {
        auto k_zero = RadixSortTraits<FloatT>::to_radix_key(vals[5], asc);
        for (size_t i = 11; i < vals.size(); ++i) {
            EXPECT_EQ(k_zero, RadixSortTraits<FloatT>::to_radix_key(vals[i], asc));
        }
    }
}

TEST(RadixSortTest, TraitsMonotonicityAndSpecialValues) {
    verify_int_traits<int8_t, int16_t, int32_t, int64_t, uint8_t, uint16_t, uint32_t, uint64_t>();
    verify_ordered_keys<DateValue>({DateValue{std::numeric_limits<int32_t>::min()}, DateValue{-100000}, DateValue{-1},
                                    DateValue{0}, DateValue{1}, DateValue{2459000},
                                    DateValue{std::numeric_limits<int32_t>::max()}});
    verify_ordered_keys<TimestampValue>({TimestampValue{std::numeric_limits<int64_t>::min()},
                                         TimestampValue{-1000000000LL}, TimestampValue{-1}, TimestampValue{0},
                                         TimestampValue{1}, TimestampValue{1000000000LL},
                                         TimestampValue{std::numeric_limits<int64_t>::max()}});
    verify_float_traits<float, uint32_t>(0x7fc01234U, 0xffc00abcU);
    verify_float_traits<double, uint64_t>(0x7ff8000000001234ULL, 0xfff8000012345678ULL);
}

template <RadixSortable T>
InlinePermutation<T> make_items(const std::vector<T>& values) {
    InlinePermutation<T> items(values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        items[i] = InlinePermuteItem<T>{values[i], static_cast<uint32_t>(i)};
    }
    return items;
}

template <RadixSortable T>
void verify_radix_sort_equivalence(const std::vector<T>& values, bool asc) {
    const size_t n = values.size();
    auto radix_items = make_items(values);
    auto radix_tie_items = make_items(values);
    auto ref_items = make_items(values);

    auto cmp_val = [](const InlinePermuteItem<T>& a, const InlinePermuteItem<T>& b) -> int {
        return SorterComparator<T>::compare(a.inline_value, b.inline_value);
    };
    ::pdqsort(ref_items.begin(), ref_items.end(), [&](const InlinePermuteItem<T>& a, const InlinePermuteItem<T>& b) {
        int c = cmp_val(a, b);
        return c != 0 ? (asc ? (c < 0) : (c > 0)) : (a.index_in_chunk < b.index_in_chunk);
    });

    Tie ref_tie(n, 1), actual_tie(n, 1);
    bool ref_has_ties = false, actual_has_ties = false;
    if (n > 0) {
        ref_tie[0] = actual_tie[0] = 0;
        for (size_t i = 1; i < n; ++i) {
            uint8_t eq = static_cast<uint8_t>(cmp_val(ref_items[i - 1], ref_items[i]) == 0);
            ref_tie[i] = eq;
            ref_has_ties |= (eq != 0);
        }
    }

    InlinePermutation<T> scratch(n);
    bool cancel = false;
    radix_sort_inlined(cancel, radix_items.data(), scratch.data(), n, asc);
    radix_sort_inlined_and_tie(cancel, radix_tie_items.data(), scratch.data(), 0, n, asc, actual_tie, actual_has_ties);

    EXPECT_EQ(actual_has_ties, ref_has_ties) << "n=" << n << " asc=" << asc;
    for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(radix_items[i].index_in_chunk, ref_items[i].index_in_chunk) << "i=" << i;
        EXPECT_EQ(radix_tie_items[i].index_in_chunk, ref_items[i].index_in_chunk) << "i=" << i;
        EXPECT_EQ(actual_tie[i], ref_tie[i]) << "i=" << i;
        if (i > 0 && actual_tie[i] == 1) {
            EXPECT_LT(radix_tie_items[i - 1].index_in_chunk, radix_tie_items[i].index_in_chunk) << "i=" << i;
        }
        // Public contract: inline_value is overwritten with bit-transformed UnsignedKey across all paths
        typename RadixSortTraits<T>::UnsignedKey stored_key = 0;
        std::memcpy(&stored_key, &radix_tie_items[i].inline_value, sizeof(stored_key));
        EXPECT_EQ(stored_key, RadixSortTraits<T>::to_radix_key(values[radix_tie_items[i].index_in_chunk], asc));
    }
}

template <RadixSortable T, typename GenFunc>
void test_type_distributions(GenFunc gen) {
    for (size_t n : {0U, 1U, 2U, 3U, 5U, 15U, 16U, 17U, 33U, 64U, 255U, 256U, 257U, 260U, 511U, 1024U}) {
        std::vector<T> random_vals(n);
        for (size_t i = 0; i < n; ++i) {
            random_vals[i] = gen();
        }
        std::vector<T> sorted_vals = random_vals;
        std::sort(sorted_vals.begin(), sorted_vals.end(), [](const T& a, const T& b) {
            return RadixSortTraits<T>::to_radix_key(a, true) < RadixSortTraits<T>::to_radix_key(b, true);
        });
        std::vector<T> rev_vals(sorted_vals.rbegin(), sorted_vals.rend());
        std::vector<T> identical_vals(n, n > 0 ? random_vals[0] : T{});
        for (bool asc : {true, false}) {
            verify_radix_sort_equivalence(random_vals, asc);
            verify_radix_sort_equivalence(sorted_vals, asc);
            verify_radix_sort_equivalence(rev_vals, asc);
            if (n > 0) {
                verify_radix_sort_equivalence(identical_vals, asc);
            }
        }
    }
}

TEST(RadixSortTest, All12SupportedTypesDistributionsAndSizes) {
    std::mt19937_64 rng(42);
    test_type_distributions<uint8_t>([&] { return static_cast<uint8_t>(rng() % 50); });
    test_type_distributions<int8_t>([&] { return static_cast<int8_t>(static_cast<int>(rng() % 50) - 25); });
    test_type_distributions<uint16_t>([&] { return static_cast<uint16_t>(rng() % 200); });
    test_type_distributions<int16_t>([&] { return static_cast<int16_t>(static_cast<int>(rng() % 200) - 100); });
    test_type_distributions<uint32_t>([&] { return static_cast<uint32_t>(rng() % 500); });
    test_type_distributions<int32_t>([&] { return static_cast<int32_t>(static_cast<int64_t>(rng() % 500) - 250); });
    test_type_distributions<uint64_t>([&] { return static_cast<uint64_t>(rng() % 500); });
    test_type_distributions<int64_t>([&] { return static_cast<int64_t>(rng() % 500) - 250; });
    test_type_distributions<float>([&] { return static_cast<float>(static_cast<int>(rng() % 200) - 100) * 0.5f; });
    test_type_distributions<double>([&] { return static_cast<double>(static_cast<int>(rng() % 200) - 100) * 0.25; });
    test_type_distributions<DateValue>([&] { return DateValue{static_cast<int32_t>(rng() % 300) - 150 + 2450000}; });
    test_type_distributions<TimestampValue>([&] { return TimestampValue{static_cast<int64_t>(rng() % 300) - 150}; });
}

TEST(RadixSortTest, SpecialValuesPrefixSharingAndSkewedDistributions) {
    std::mt19937_64 rng(0x5EED1234ULL);

    // 1. High prefix sharing: 1 active pass (odd -> memcpy back) on uint32_t, 2 active passes (even) on uint64_t
    std::vector<uint32_t> prefix32(1024);
    std::vector<uint64_t> prefix64(1024);
    for (size_t i = 0; i < 1024; ++i) {
        prefix32[i] = 0x12345600U | static_cast<uint32_t>(rng() & 0xFFU);
        prefix64[i] = 0xCAFEBABE00000000ULL | (static_cast<uint64_t>(rng() & 0xFFFFULL) << 8);
    }

    // 2. Float & double special values (-0.0, +0.0, custom NaNs, +/-Inf, denorms) repeated to 512 rows
    auto repeat512 = [](const auto& base) {
        std::remove_cvref_t<decltype(base)> out(512);
        for (size_t i = 0; i < 512; ++i) {
            out[i] = base[i % base.size()];
        }
        return out;
    };
    auto specials_f32 = repeat512(float_special_values<float, uint32_t>(0x7fc00001U, 0xffc00abcU));
    auto specials_f64 = repeat512(float_special_values<double, uint64_t>(0x7ff8000000000001ULL, 0xfff8000000000abcULL));

    for (bool asc : {true, false}) {
        verify_radix_sort_equivalence(prefix32, asc);
        verify_radix_sort_equivalence(prefix64, asc);
        verify_radix_sort_equivalence(specials_f32, asc);
        verify_radix_sort_equivalence(specials_f64, asc);
    }

    // 3. Strictly reverse-sorted + skewed / nearly-sorted / 90%-prefix / Zipfian distributions
    for (size_t n : {1U, 7U, 64U, 256U, 1024U}) {
        std::vector<int64_t> non_neg_low(n), zipfian(n);
        std::vector<int32_t> nearly_sorted(n), strict_rev(n);
        std::vector<double> prefix_sorted(n);
        const size_t prefix = (n * 9) / 10;
        for (size_t i = 0; i < n; ++i) {
            non_neg_low[i] = static_cast<int64_t>(rng() % 100);
            strict_rev[i] = static_cast<int32_t>(n - i);
            nearly_sorted[i] = static_cast<int32_t>(static_cast<int64_t>(i) - static_cast<int64_t>(n / 2));
            prefix_sorted[i] = i < prefix ? static_cast<double>(static_cast<int64_t>(i) - static_cast<int64_t>(n / 2))
                                          : static_cast<double>(static_cast<int64_t>(rng() % 2000) - 1000) * 0.125;
            zipfian[i] =
                    ((rng() % 5) != 0) ? static_cast<int64_t>(rng() & 3ULL) : static_cast<int64_t>(rng() & 1023ULL);
        }
        if (n > 1) {
            for (size_t s = 0; s < std::max<size_t>(1, n / 100); ++s) {
                std::swap(nearly_sorted[rng() % n], nearly_sorted[rng() % n]);
            }
        }
        for (bool asc : {true, false}) {
            verify_radix_sort_equivalence(non_neg_low, asc);
            verify_radix_sort_equivalence(strict_rev, asc);
            verify_radix_sort_equivalence(nearly_sorted, asc);
            verify_radix_sort_equivalence(prefix_sorted, asc);
            verify_radix_sort_equivalence(zipfian, asc);
        }
    }
}

TEST(RadixSortTest, SubRangeIsolationAndPreExistingTiePreservation) {
    constexpr size_t total = 500, first = 50, last = 350;
    std::mt19937 rng(999);
    std::vector<int32_t> raw(total);
    for (auto& v : raw) {
        v = static_cast<int32_t>(rng() % 16) - 8;
    }
    auto items = make_items(raw);
    const auto original_items = items;

    Tie tie(total, 1);
    for (size_t idx : {size_t(0), size_t(25), first, size_t(120), size_t(240), last, size_t(420)}) {
        tie[idx] = 0;
    }
    const Tie original_tie = tie;

    InlinePermutation<int32_t> scratch(last - first);
    bool cancel = false, range_has_ties = false;
    radix_sort_inlined_and_tie(cancel, items.data(), scratch.data(), first, last, true, tie, range_has_ties);

    bool expected_has_ties = false;
    for (size_t i = 0; i < total; ++i) {
        if (i < first || i >= last) {
            EXPECT_EQ(items[i].inline_value, original_items[i].inline_value);
            EXPECT_EQ(items[i].index_in_chunk, original_items[i].index_in_chunk);
            EXPECT_EQ(tie[i], original_tie[i]);
        } else if (i > first) {
            int32_t prev_val = raw[items[i - 1].index_in_chunk];
            int32_t curr_val = raw[items[i].index_in_chunk];
            ASSERT_LE(prev_val, curr_val);
            uint8_t eq = static_cast<uint8_t>(original_tie[i] != 0) & static_cast<uint8_t>(prev_val == curr_val);
            EXPECT_EQ(tie[i], eq) << "i=" << i;
            expected_has_ties |= (eq != 0);
        }
    }
    for (size_t idx : {first, size_t(120), size_t(240)}) {
        EXPECT_EQ(tie[idx], 0);
    }
    EXPECT_EQ(range_has_ties, expected_has_ties);

    // is_sorted fast-path + pre-existing 0 boundaries + empty sub-range (last <= first) on both overloads
    std::vector<int64_t> sorted_raw(total);
    std::generate(sorted_raw.begin(), sorted_raw.end(), [i = 0]() mutable { return static_cast<int64_t>((i++) / 4); });
    auto sorted_items = make_items(sorted_raw);
    Tie tie2 = original_tie;
    InlinePermutation<int64_t> scratch64(last - first), empty_scratch;
    radix_sort_inlined_and_tie(cancel, sorted_items.data(), scratch64.data(), first, last, true, tie2);
    for (size_t idx : {first, size_t(120), size_t(240), last}) {
        EXPECT_EQ(tie2[idx], 0);
    }
    EXPECT_EQ(tie2[first + 1], 1);

    radix_sort_inlined_and_tie(cancel, sorted_items.data(), scratch64.data(), 10, 10, true, tie2);
    radix_sort_inlined_and_tie(cancel, sorted_items.data(), empty_scratch, 10, 10, true, tie2);
    EXPECT_EQ(empty_scratch.capacity(), 0U);
}

TEST(RadixSortTest, CancellationAndLazyScratch) {
    constexpr size_t n = 1024;
    std::vector<int64_t> sorted(n), reversed(n), identical(n, 42);
    for (size_t i = 0; i < n; ++i) {
        sorted[i] = static_cast<int64_t>(i);
        reversed[i] = static_cast<int64_t>(n - i);
    }

    // 1. Pre-cancelled bool & atomic<bool> across pointer and lazy-scratch overloads
    auto rev_items = make_items(reversed);
    InlinePermutation<int64_t> scratch(n), lazy_scratch;
    Tie tie(n, 1);
    tie[0] = 0;
    auto check_precancel = [&](const auto& cancel_flag) {
        bool has_ties = false;
        radix_sort_inlined(cancel_flag, rev_items.data(), scratch.data(), n, true);
        radix_sort_inlined(cancel_flag, rev_items.data(), lazy_scratch, n, true);
        radix_sort_inlined_and_tie(cancel_flag, rev_items.data(), scratch.data(), 0, n, true, tie, has_ties);
        radix_sort_inlined_and_tie(cancel_flag, rev_items.data(), lazy_scratch, 0, n, true, tie, has_ties);
        radix_sort_inlined_and_tie(cancel_flag, rev_items.data(), scratch.data(), 0, n, true, tie);
        EXPECT_FALSE(has_ties);
        EXPECT_EQ(lazy_scratch.capacity(), 0U);
    };
    bool b_cancel = true;
    std::atomic<bool> a_cancel{true};
    check_precancel(b_cancel);
    check_precancel(a_cancel);

    // 2. Lazy scratch stays unallocated when no scatter passes run; allocates once and reuses on unsorted
    a_cancel.store(false, std::memory_order_relaxed);
    for (const auto& vals : {std::vector<int64_t>{}, std::vector<int64_t>{-7}, sorted, reversed, identical}) {
        auto it1 = make_items(vals), it2 = make_items(vals);
        Tie t(vals.size(), 1);
        if (!vals.empty()) {
            t[0] = 0;
        }
        radix_sort_inlined(a_cancel, it1.data(), lazy_scratch, vals.size(), true);
        radix_sort_inlined_and_tie(a_cancel, it2.data(), lazy_scratch, 0, vals.size(), true, t);
        EXPECT_EQ(lazy_scratch.capacity(), 0U);
    }

    std::mt19937_64 rng(20261025);
    std::vector<int64_t> raw_vals(n);
    std::generate(raw_vals.begin(), raw_vals.end(), [&] { return static_cast<int64_t>(rng() % 10000) - 5000; });
    auto unsorted = make_items(raw_vals), unsorted2 = make_items(raw_vals);
    Tie t_unsorted(n, 1);
    t_unsorted[0] = 0;
    radix_sort_inlined_and_tie(a_cancel, unsorted.data(), lazy_scratch, 0, n, true, t_unsorted);
    ASSERT_GE(lazy_scratch.size(), n);
    const size_t cap = lazy_scratch.capacity();
    radix_sort_inlined(a_cancel, unsorted2.data(), lazy_scratch, n, false);
    EXPECT_EQ(lazy_scratch.capacity(), cap);
    for (size_t i = 1; i < n; ++i) {
        int64_t prev_v = raw_vals[unsorted[i - 1].index_in_chunk], curr_v = raw_vals[unsorted[i].index_in_chunk];
        EXPECT_LE(prev_v, curr_v);
        EXPECT_EQ(t_unsorted[i], static_cast<uint8_t>(prev_v == curr_v));
        if (prev_v == curr_v) {
            EXPECT_LT(unsorted[i - 1].index_in_chunk, unsorted[i].index_in_chunk);
        }
    }

    // 3. Deterministic mid-sort concurrent cancellation via SyncPoint barrier
    constexpr size_t mid_n = 4096;
    std::vector<uint64_t> work_vals(mid_n);
    for (size_t i = 0; i < mid_n; ++i) {
        work_vals[i] = static_cast<uint64_t>(i) * 6364136223846793005ULL + 1442695040888963407ULL;
    }
    auto work_items = make_items(work_vals);
    InlinePermutation<uint64_t> work_scratch;
    Tie work_tie(mid_n, 1);
    std::atomic<bool> mid_cancel{false};
    std::atomic<int> pass_count{0};
    std::latch in_flight_reached(1), cancel_stored(1);

    auto* sp = SyncPoint::GetInstance();
    sp->ClearAllCallBacks();
    sp->SetCallBack("radix_sort_core::after_scatter_pass", [&](void*) {
        if (pass_count.fetch_add(1, std::memory_order_relaxed) == 0) {
            in_flight_reached.count_down();
            cancel_stored.wait();
        }
    });
    sp->EnableProcessing();
    std::thread worker([&]() {
        radix_sort_inlined_and_tie(mid_cancel, work_items.data(), work_scratch, 0, mid_n, true, work_tie);
        if (pass_count.load(std::memory_order_relaxed) == 0) {
            in_flight_reached.count_down();
        }
    });
    in_flight_reached.wait();
    mid_cancel.store(true, std::memory_order_release);
    cancel_stored.count_down();
    worker.join();
    sp->DisableProcessing();
    sp->ClearAllCallBacks();

    EXPECT_EQ(pass_count.load(std::memory_order_relaxed), 1);
    EXPECT_EQ(work_scratch.size(), mid_n);
    EXPECT_EQ(work_tie[0], 1);
    EXPECT_EQ(work_tie[1], 1);
}

class RadixSortConfigEnv : public ::testing::Environment {
public:
    void SetUp() override {
        setenv("STARROCKS_HOME", ".", 0);
        setenv("UDF_RUNTIME_DIR", ".", 0);
        ASSERT_TRUE(config::init(nullptr));
    }
};
[[maybe_unused]] const ::testing::Environment* const kRadixSortConfigEnv =
        ::testing::AddGlobalTestEnvironment(new RadixSortConfigEnv);

TEST(RadixSortTest, ConfigThresholdDefaultAndMutable) {
    EXPECT_EQ(config::radix_sort_threshold, 256);
    const int32_t old_val = config::radix_sort_threshold;
    for (int32_t val : {512, 0, old_val}) {
        config::radix_sort_threshold = val;
        EXPECT_EQ(config::radix_sort_threshold, val);
    }
}

} // namespace
} // namespace starrocks
