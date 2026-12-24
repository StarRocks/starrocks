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

#include <gtest/gtest.h>

#include <atomic>
#include <cmath>
#include <cstring>
#include <latch>
#include <limits>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/const_column.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/sorting/radix_sort.h"
#include "column/sorting/sort_helper.h"
#include "column/sorting/sort_permute.h"
#include "column/sorting/sorting.h"
#include "common/config_exec_flow_fwd.h"
#include "types/date_value.h"
#include "types/timestamp_value.h"

namespace starrocks {
namespace {

ColumnPtr int_column(const std::vector<int32_t>& values) {
    auto column = Int32Column::create();
    for (auto value : values) {
        column->append(value);
    }
    return column;
}

TEST(ColumnSortCoreTest, sort_and_tie_columns_orders_single_column) {
    std::atomic<bool> cancel{false};
    Columns columns{int_column({3, 1, 2})};
    SortDescs sort_desc(std::vector<int>{1}, std::vector<int>{-1});
    auto perm = create_small_permutation(3);

    ASSERT_OK(sort_and_tie_columns(cancel, columns, sort_desc, perm));

    ASSERT_EQ(3, perm.size());
    EXPECT_EQ(1, perm[0].index_in_chunk);
    EXPECT_EQ(2, perm[1].index_in_chunk);
    EXPECT_EQ(0, perm[2].index_in_chunk);
}

TEST(ColumnSortCoreTest, sort_and_tie_columns_orders_nullable_column) {
    std::atomic<bool> cancel{false};
    auto nullable = NullableColumn::create(Int32Column::create(), NullColumn::create());
    nullable->append_datum(Datum(3));
    nullable->append_nulls(1);
    nullable->append_datum(Datum(1));
    Columns columns{std::move(nullable)};
    SortDescs sort_desc(std::vector<int>{1}, std::vector<int>{-1});
    auto perm = create_small_permutation(3);

    ASSERT_OK(sort_and_tie_columns(cancel, columns, sort_desc, perm));

    ASSERT_EQ(3, perm.size());
    EXPECT_EQ(1, perm[0].index_in_chunk);
    EXPECT_EQ(2, perm[1].index_in_chunk);
    EXPECT_EQ(0, perm[2].index_in_chunk);
}

TEST(ColumnSortCoreTest, stable_sort_and_tie_columns_preserves_equal_order) {
    std::atomic<bool> cancel{false};
    Columns columns{int_column({2, 1, 1, 2})};
    SortDescs sort_desc(std::vector<int>{1}, std::vector<int>{-1});
    auto perm = create_small_permutation(4);

    ASSERT_OK(stable_sort_and_tie_columns(cancel, columns, sort_desc, &perm));

    ASSERT_EQ(4, perm.size());
    EXPECT_EQ(1, perm[0].index_in_chunk);
    EXPECT_EQ(2, perm[1].index_in_chunk);
    EXPECT_EQ(0, perm[2].index_in_chunk);
    EXPECT_EQ(3, perm[3].index_in_chunk);
}

TEST(ColumnSortCoreTest, materialize_column_by_permutation_single_reorders_values) {
    auto input = Int32Column::create();
    input->append(10);
    input->append(20);
    input->append(30);
    auto output = Int32Column::create();
    SmallPermutation perm{{2}, {0}, {1}};

    materialize_column_by_permutation_single(output.get(), input.get(), perm);

    ASSERT_EQ("[30, 10, 20]", output->debug_string());
}

// Regression test for https://github.com/StarRocks/starrocks/issues/77374
//
// A full sort compares the rows twice: once when a buffered run is sorted, and once when the sorted runs are
// merged. The merge phase compares by `compare_chunk_row`, so a run sorted by `sort_and_tie_columns` must be
// ordered by the very same comparator, no matter where the NULLs nested in an ARRAY/MAP/STRUCT end up.
class NestedNullSortTest : public testing::TestWithParam<std::pair<SortDescs, std::vector<uint32_t>>> {
protected:
    // The `arr` values of issue #77374
    static ColumnPtr array_column() {
        const std::vector<std::vector<std::optional<int32_t>>> arrays = {
                {std::nullopt}, {5}, {4}, {3}, {std::nullopt, 2}, {7}, {std::nullopt, 9}, {8}};

        auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto offsets = UInt32Column::create();
        offsets->append(0);
        uint32_t offset = 0;
        for (const auto& array : arrays) {
            for (const auto& element : array) {
                if (element.has_value()) {
                    elements->append_datum(Datum(element.value()));
                } else {
                    elements->append_nulls(1);
                }
                offset++;
            }
            offsets->append(offset);
        }
        return ArrayColumn::create(std::move(elements), std::move(offsets));
    }
};

TEST_P(NestedNullSortTest, sorted_run_agrees_with_the_merge_comparator) {
    const auto& [sort_desc, expected] = GetParam();
    std::atomic<bool> cancel{false};
    Columns columns{array_column()};
    auto perm = create_small_permutation(columns[0]->size());

    ASSERT_OK(sort_and_tie_columns(cancel, columns, sort_desc, perm));

    std::vector<uint32_t> sorted;
    for (const auto& item : perm) {
        sorted.push_back(item.index_in_chunk);
    }
    EXPECT_EQ(expected, sorted);

    // The order of the run must be non-descending for the comparator the merge phase uses
    for (size_t i = 1; i < perm.size(); i++) {
        EXPECT_LE(compare_chunk_row(sort_desc, columns, columns, perm[i - 1].index_in_chunk, perm[i].index_in_chunk), 0)
                << "row " << perm[i - 1].index_in_chunk << " must not succeed row " << perm[i].index_in_chunk;
    }
}

INSTANTIATE_TEST_SUITE_P(ArrayWithNestedNull, NestedNullSortTest,
                         testing::Values(
                                 // asc, null first
                                 std::make_pair(SortDescs(std::vector<int>{1}, std::vector<int>{-1}),
                                                std::vector<uint32_t>{0, 4, 6, 3, 2, 1, 5, 7}),
                                 // desc, null last: the reverse of `asc, null first`
                                 std::make_pair(SortDescs(std::vector<int>{-1}, std::vector<int>{-1}),
                                                std::vector<uint32_t>{7, 5, 1, 2, 3, 6, 4, 0}),
                                 // asc, null last
                                 std::make_pair(SortDescs(std::vector<int>{1}, std::vector<int>{1}),
                                                std::vector<uint32_t>{3, 2, 1, 5, 7, 0, 4, 6}),
                                 // desc, null first: the reverse of `asc, null last`
                                 std::make_pair(SortDescs(std::vector<int>{-1}, std::vector<int>{1}),
                                                std::vector<uint32_t>{6, 4, 0, 7, 5, 1, 2, 3})));

struct ThresholdRestoreGuard {
    int32_t saved;
    ThresholdRestoreGuard() : saved(config::radix_sort_threshold) {}
    ~ThresholdRestoreGuard() { config::radix_sort_threshold = saved; }
};

template <typename ColT, typename ValT = typename ColT::ValueType>
ColumnPtr make_numeric_col(size_t n, size_t mul, size_t mod, int64_t bias) {
    auto col = ColT::create();
    for (size_t i = 0; i < n; ++i) {
        col->append(static_cast<ValT>(static_cast<int64_t>((i * mul) % mod) - bias));
    }
    return col;
}

template <typename ColT, typename FloatT, typename UIntT>
ColumnPtr make_float_special_col(size_t n, UIntT nan1_bits, UIntT nan2_bits, size_t stride) {
    using L = std::numeric_limits<FloatT>;
    FloatT nan1, nan2;
    std::memcpy(&nan1, &nan1_bits, sizeof(FloatT));
    std::memcpy(&nan2, &nan2_bits, sizeof(FloatT));
    const std::vector<FloatT> pool = {static_cast<FloatT>(-0.0),
                                      static_cast<FloatT>(+0.0),
                                      -L::infinity(),
                                      L::infinity(),
                                      L::quiet_NaN(),
                                      L::signaling_NaN(),
                                      -L::quiet_NaN(),
                                      nan1,
                                      nan2,
                                      static_cast<FloatT>(-100.5),
                                      static_cast<FloatT>(-1.0),
                                      -L::denorm_min(),
                                      L::denorm_min(),
                                      static_cast<FloatT>(1.0),
                                      static_cast<FloatT>(100.5)};
    auto col = ColT::create();
    for (size_t i = 0; i < n; ++i) {
        col->append(pool[(i * stride) % pool.size()]);
    }
    return col;
}

template <typename ColT, typename ValT>
ColumnPtr make_decimal_col(size_t n, int precision, int scale, size_t mul, size_t mod, int64_t bias) {
    auto col = ColT::create(precision, scale);
    for (size_t i = 0; i < n; ++i) {
        col->append(static_cast<ValT>(static_cast<int64_t>((i * mul) % mod) - bias));
    }
    return col;
}

template <bool ExpectStableSingleCol = true, typename BuilderFn>
void verify_column_across_thresholds_and_sizes(BuilderFn&& build_col) {
    const std::vector<size_t> sizes = {0, 1, 64, 255, 256, 257, 512, 1024};
    const std::vector<int32_t> thresholds = {256, 16, 0};
    std::atomic<bool> cancel{false};

    for (size_t n : sizes) {
        ColumnPtr col = build_col(n);
        for (bool asc : {true, false}) {
            SortDesc single_desc(asc, true);
            SortDescs multi_desc(std::vector<bool>{asc}, std::vector<bool>{true});

            std::vector<SmallPermutation> stable_perms;
            std::vector<Tie> single_ties;

            for (int32_t thresh : thresholds) {
                config::radix_sort_threshold = thresh;

                // 1. sort_and_tie_column with build_tie = true
                SmallPermutation perm_single = create_small_permutation(static_cast<uint32_t>(n));
                Tie tie_single(n, 1);
                ASSERT_OK(sort_and_tie_column(cancel, col, single_desc, perm_single, tie_single,
                                              {0, static_cast<int>(n)}, true));
                if constexpr (ExpectStableSingleCol) {
                    if (thresh > 0 && n >= static_cast<size_t>(thresh)) {
                        for (size_t i = 1; i < n; ++i) {
                            if (tie_single[i] == 1) {
                                EXPECT_LT(perm_single[i - 1].index_in_chunk, perm_single[i].index_in_chunk);
                            }
                        }
                    }
                }
                single_ties.push_back(std::move(tie_single));

                // 2. sort_and_tie_column with build_tie = false (exercises radix_sort_inlined branch)
                if (n == 512 && thresh == 256) {
                    SmallPermutation perm_notie = create_small_permutation(static_cast<uint32_t>(n));
                    Tie tie_unused(n, 1);
                    ASSERT_OK(sort_and_tie_column(cancel, col, single_desc, perm_notie, tie_unused,
                                                  {0, static_cast<int>(n)}, false));
                    if constexpr (ExpectStableSingleCol) {
                        EXPECT_EQ(perm_notie, perm_single);
                    }
                }

                // 3. stable_sort_and_tie_columns
                SmallPermutation perm_stable = create_small_permutation(static_cast<uint32_t>(n));
                Columns cols{col};
                ASSERT_OK(stable_sort_and_tie_columns(cancel, cols, multi_desc, &perm_stable));
                stable_perms.push_back(std::move(perm_stable));
            }

            EXPECT_EQ(single_ties[0], single_ties[1]) << "N=" << n << " asc=" << asc;
            EXPECT_EQ(single_ties[0], single_ties[2]) << "N=" << n << " asc=" << asc;
            EXPECT_EQ(stable_perms[0], stable_perms[1]) << "N=" << n << " asc=" << asc;
            EXPECT_EQ(stable_perms[0], stable_perms[2]) << "N=" << n << " asc=" << asc;

            for (size_t i = 1; i < n; ++i) {
                if (single_ties[0][i] == 1) {
                    EXPECT_LT(stable_perms[0][i - 1].index_in_chunk, stable_perms[0][i].index_in_chunk);
                }
            }
        }
    }
}

TEST(SortCoreTest, RadixSortThresholdBoundariesAndKillSwitch) {
    ThresholdRestoreGuard guard;

    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<Int8Column>(n, 13, 31, 15); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<Int16Column>(n, 37, 101, 50); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<Int32Column>(n, 73, 127, 63); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<Int64Column>(n, 97, 131, 65); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<UInt8Column>(n, 11, 29, 0); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<UInt16Column>(n, 41, 103, 0); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<UInt32Column>(n, 59, 137, 0); });
    verify_column_across_thresholds_and_sizes([](size_t n) { return make_numeric_col<UInt64Column>(n, 83, 149, 0); });
    verify_column_across_thresholds_and_sizes([](size_t n) {
        return make_float_special_col<FloatColumn, float, uint32_t>(n, 0x7fc00123U, 0xffc04567U, 7);
    });
    verify_column_across_thresholds_and_sizes([](size_t n) {
        return make_float_special_col<DoubleColumn, double, uint64_t>(n, 0x7ff8000000000123ULL, 0xfff8000000004567ULL,
                                                                      11);
    });
    verify_column_across_thresholds_and_sizes([](size_t n) -> ColumnPtr {
        auto col = DateColumn::create();
        for (size_t i = 0; i < n; ++i) {
            col->append(DateValue{static_cast<int32_t>(2450000 + static_cast<int>((i * 19) % 47) - 23)});
        }
        return col;
    });
    verify_column_across_thresholds_and_sizes([](size_t n) -> ColumnPtr {
        auto col = TimestampColumn::create();
        for (size_t i = 0; i < n; ++i) {
            col->append(TimestampValue{static_cast<int64_t>((i * 23) % 53) - 26});
        }
        return col;
    });
    verify_column_across_thresholds_and_sizes(
            [](size_t n) { return make_decimal_col<Decimal32Column, int32_t>(n, 9, 2, 29, 61, 30); });
    verify_column_across_thresholds_and_sizes(
            [](size_t n) { return make_decimal_col<Decimal64Column, int64_t>(n, 18, 4, 31, 67, 33); });
    verify_column_across_thresholds_and_sizes<false>(
            [](size_t n) { return make_decimal_col<Decimal128Column, int128_t>(n, 38, 6, 43, 71, 35); });
}

template <typename BuilderFn>
void verify_stable_multi_column_matches_pdqsort(BuilderFn&& build_cols, const SortDescs& descs, int32_t radix_thresh,
                                                bool reversed_init = false) {
    std::atomic<bool> cancel{false};
    Columns cols_radix = build_cols();
    Columns cols_pdq = build_cols();
    const size_t n = cols_radix[0]->size();

    auto make_perm = [&]() {
        SmallPermutation p = create_small_permutation(static_cast<uint32_t>(n));
        if (reversed_init) {
            for (size_t i = 0; i < n; ++i) {
                p[i].index_in_chunk = static_cast<uint32_t>(n - 1 - i);
            }
        }
        return p;
    };

    SmallPermutation perm_radix = make_perm();
    SmallPermutation perm_pdq = make_perm();

    config::radix_sort_threshold = radix_thresh;
    ASSERT_OK(stable_sort_and_tie_columns(cancel, cols_radix, descs, &perm_radix));

    config::radix_sort_threshold = 0;
    ASSERT_OK(stable_sort_and_tie_columns(cancel, cols_pdq, descs, &perm_pdq));

    EXPECT_EQ(perm_radix, perm_pdq);
    for (size_t i = 1; i < n; ++i) {
        uint32_t prev = perm_radix[i - 1].index_in_chunk;
        uint32_t curr = perm_radix[i].index_in_chunk;
        int cmp = compare_chunk_row(descs, cols_radix, cols_radix, prev, curr);
        ASSERT_LE(cmp, 0) << "Ordering violated at i=" << i;
        if (cmp == 0) {
            EXPECT_LT(prev, curr) << "Stability violated at i=" << i;
        }
    }
}

TEST(SortCoreTest, MultiColumnMixedRadixAndPdqsortStability) {
    ThresholdRestoreGuard guard;

    // 1. All-radix (Int32 + Float, N=1024, tie groups >= 256) eliding post-sort stabilization
    verify_stable_multi_column_matches_pdqsort(
            []() {
                auto c0 = make_numeric_col<Int32Column>(1024, 7, 3, 1);
                auto c1 = FloatColumn::create();
                for (size_t i = 0; i < 1024; ++i) {
                    c1->append(static_cast<float>(static_cast<int>((i * 13) % 5) - 2) * 1.5f);
                }
                return Columns{std::move(c0), std::move(c1)};
            },
            SortDescs(std::vector<bool>{true, false}, std::vector<bool>{true, true}), 256);

    // 2. Mixed radix primary (N=512 >= 256) + pdqsort secondary (tie groups of 16 < 256)
    verify_stable_multi_column_matches_pdqsort(
            []() {
                return Columns{make_numeric_col<Int32Column>(512, 9, 32, 0),
                               make_numeric_col<Int64Column>(512, 5, 3, 0)};
            },
            SortDescs(std::vector<bool>{true, true}, std::vector<bool>{true, true}), 256);

    // 3. NullableColumn (both nulls_first=true/false; std::partition forces _is_stable_sorted=false) + Int32
    for (bool nulls_first : {true, false}) {
        verify_stable_multi_column_matches_pdqsort(
                []() {
                    auto data = Int32Column::create();
                    auto nulls = NullColumn::create();
                    for (size_t i = 0; i < 600; ++i) {
                        bool is_null = (i % 3 == 0);
                        data->append(is_null ? static_cast<int32_t>(i) : static_cast<int32_t>((i * 7) % 2));
                        nulls->append(is_null ? 1 : 0);
                    }
                    return Columns{NullableColumn::create(std::move(data), std::move(nulls)),
                                   make_numeric_col<Int32Column>(600, 11, 2, 0)};
                },
                SortDescs(std::vector<bool>{true, true}, std::vector<bool>{nulls_first, true}), 16);
    }

    // 4. Int32Column (radix) + BinaryColumn (pdqsort)
    verify_stable_multi_column_matches_pdqsort(
            []() {
                auto bin = BinaryColumn::create();
                const std::vector<std::string> pool = {"alpha", "beta", "gamma"};
                for (size_t i = 0; i < 600; ++i) {
                    bin->append(Slice(pool[(i * 5) % pool.size()]));
                }
                return Columns{make_numeric_col<Int32Column>(600, 11, 2, 0), std::move(bin)};
            },
            SortDescs(std::vector<bool>{true, true}, std::vector<bool>{true, true}), 256);

    // 5. ConstColumn + Int32Column (ConstColumn::do_visit sets _is_stable_sorted = true)
    verify_stable_multi_column_matches_pdqsort(
            []() {
                return Columns{ConstColumn::create(int_column({42}), 512),
                               make_numeric_col<Int32Column>(512, 1, 17, 0)};
            },
            SortDescs(std::vector<bool>{true, true}, std::vector<bool>{true, true}), 256);
}

TEST(SortCoreTest, RadixSortMidExecutionCancellationReturnsCancelled) {
    ThresholdRestoreGuard guard;
    config::radix_sort_threshold = 256;

    // 1. Pre-set atomic cancellation
    {
        constexpr size_t N = 1024;
        ColumnPtr col = make_numeric_col<Int64Column>(N, 97, 100003, 0);
        std::atomic<bool> cancel{true};
        SmallPermutation perm = create_small_permutation(N);
        Tie tie(N, 1);
        ASSERT_TRUE(sort_and_tie_column(cancel, col, SortDesc(1, 1), perm, tie, {0, static_cast<int>(N)}, false)
                            .is_cancelled());
        Columns cols{col};
        SortDescs descs(std::vector<bool>{true}, std::vector<bool>{true});
        ASSERT_TRUE(stable_sort_and_tie_columns(cancel, cols, descs, &perm).is_cancelled());
    }

    // 2. Deterministic mid-execution concurrent cancellation across a 4-column dataset via SyncPoint
    constexpr size_t kRows = 4096;
    auto col0 = Int32Column::create();
    auto col1 = Int32Column::create();
    auto col2 = Int64Column::create();
    auto col3 = Int64Column::create();
    for (size_t i = 0; i < kRows; ++i) {
        col0->append(static_cast<int32_t>(i % 16));
        col1->append(static_cast<int32_t>((i / 16) % 4));
        col2->append(static_cast<int64_t>(i * 6364136223846793005ULL + 1442695040888963407ULL));
        col3->append(static_cast<int64_t>(i * 2862933555777941757ULL + 3037000493ULL));
    }
    Columns cols{col0, col1, col2, col3};
    SortDescs descs(std::vector<bool>{true, true, true, true}, std::vector<bool>{true, true, true, true});

    for (bool test_stable : {false, true}) {
        std::atomic<bool> cancel{false};
        std::atomic<int> pass_count{0};
        SmallPermutation perm = create_small_permutation(kRows);
        Status st;
        std::latch in_flight_reached(1);
        std::latch cancel_stored(1);

        auto* sp = SyncPoint::GetInstance();
        sp->ClearAllCallBacks();
        sp->SetCallBack("radix_sort_core::after_scatter_pass", [&](void*) {
            if (pass_count.fetch_add(1, std::memory_order_relaxed) + 1 == 2) {
                in_flight_reached.count_down();
                cancel_stored.wait();
            }
        });
        sp->EnableProcessing();

        std::thread worker([&]() {
            st = test_stable ? stable_sort_and_tie_columns(cancel, cols, descs, &perm)
                             : sort_and_tie_columns(cancel, cols, descs, perm);
            if (pass_count.load(std::memory_order_relaxed) < 2) {
                in_flight_reached.count_down();
            }
        });

        in_flight_reached.wait();
        cancel.store(true, std::memory_order_release);
        cancel_stored.count_down();
        worker.join();

        sp->DisableProcessing();
        sp->ClearAllCallBacks();

        EXPECT_GE(pass_count.load(std::memory_order_relaxed), 2);
        bool is_identity = true;
        for (size_t i = 0; i < perm.size() && is_identity; ++i) {
            is_identity = (perm[i].index_in_chunk == static_cast<uint32_t>(i));
        }
        EXPECT_FALSE(is_identity);
        EXPECT_TRUE(st.is_cancelled()) << "test_stable=" << test_stable;
    }
}

TEST(SortCoreTest, StableSortNonIdentityInitialPermutationAndRanges) {
    ThresholdRestoreGuard guard;

    // 1. Single column with 512 identical keys + reversed initial SmallPermutation
    verify_stable_multi_column_matches_pdqsort([]() { return Columns{make_numeric_col<Int64Column>(512, 0, 1, -42)}; },
                                               SortDescs(std::vector<bool>{true}, std::vector<bool>{true}), 256,
                                               /*reversed_init=*/true);

    // 2. Two columns (2 tie groups of 300 rows + identical secondary) + reversed initial SmallPermutation
    verify_stable_multi_column_matches_pdqsort(
            []() {
                return Columns{make_numeric_col<Int32Column>(600, 1, 2, 0),
                               make_numeric_col<Int64Column>(600, 0, 1, -99)};
            },
            SortDescs(std::vector<bool>{true, true}, std::vector<bool>{true, true}), 256, /*reversed_init=*/true);

    // 3. Ranges overload (IS_RANGES == true, range length >= 256)
    constexpr size_t N = 600;
    auto col0 = Int32Column::create();
    for (size_t i = 0; i < N; ++i) {
        col0->append(static_cast<int32_t>((N - i) % 53));
    }
    std::vector<const Column*> raw_cols{col0.get()};
    SortDescs descs(std::vector<bool>{true}, std::vector<bool>{true});
    std::vector<uint32_t> offsets = {0, 300, 600};
    std::span<const uint32_t> src_offsets(offsets);
    std::vector<std::span<const uint32_t>> offsets_per_key{src_offsets};

    std::atomic<bool> cancel{false};
    config::radix_sort_threshold = 256;
    SmallPermutation perm_ranges;
    ASSERT_OK(sort_and_tie_columns(cancel, raw_cols, descs, perm_ranges, src_offsets, offsets_per_key));
    ASSERT_EQ(perm_ranges.size(), N);
    const auto d0 = col0->immutable_data();
    for (size_t r = 0; r < 2; ++r) {
        for (size_t i = offsets[r] + 1; i < offsets[r + 1]; ++i) {
            EXPECT_LE(d0[perm_ranges[i - 1].index_in_chunk], d0[perm_ranges[i].index_in_chunk]);
            EXPECT_GE(perm_ranges[i].index_in_chunk, offsets[r]);
            EXPECT_LT(perm_ranges[i].index_in_chunk, offsets[r + 1]);
        }
    }
}

struct CountingTrivialValue {
    int32_t v;
    CountingTrivialValue() noexcept : v(12345) { ++default_ctor_calls; }
    explicit CountingTrivialValue(int32_t x) noexcept : v(x) {}
    bool operator==(const CountingTrivialValue& rhs) const noexcept { return v == rhs.v; }
    static inline size_t default_ctor_calls = 0;
};

TEST(SortCoreTest, CreateInlinePermutationSkipsZeroFillOnlyWhenUncheckedAndTrivial) {
    static_assert(can_resize_inline_permutation_uninitialized<int32_t, false> &&
                  can_resize_inline_permutation_uninitialized<int64_t, false> &&
                  can_resize_inline_permutation_uninitialized<double, false> &&
                  can_resize_inline_permutation_uninitialized<DateValue, false> &&
                  can_resize_inline_permutation_uninitialized<TimestampValue, false>);
    static_assert(!can_resize_inline_permutation_uninitialized<int32_t, true> &&
                  !can_resize_inline_permutation_uninitialized<int64_t, true> &&
                  !can_resize_inline_permutation_uninitialized<Slice, false> &&
                  !can_resize_inline_permutation_uninitialized<GermanString, false> &&
                  !can_resize_inline_permutation_uninitialized<CountingTrivialValue, false>);

    // Empty permutation edge case
    EXPECT_TRUE(
            (create_inline_permutation<int64_t, false>(create_small_permutation(0), std::vector<int64_t>{})).empty());

    // CheckBound == false populates all slots accurately for trivial types
    constexpr uint32_t kRows = 16;
    SmallPermutation small = create_small_permutation(kRows);
    std::vector<int64_t> int_container(kRows);
    std::vector<CountingTrivialValue> custom_container;
    custom_container.reserve(kRows);
    for (uint32_t i = 0; i < kRows; ++i) {
        int_container[i] = static_cast<int64_t>(i * 10) - 80;
        custom_container.emplace_back(static_cast<int32_t>(i + 1));
    }
    auto inlined_unchecked = create_inline_permutation<int64_t, false>(small, int_container);
    ASSERT_EQ(inlined_unchecked.size(), kRows);
    for (uint32_t i = 0; i < kRows; ++i) {
        EXPECT_EQ(inlined_unchecked[i].index_in_chunk, i);
        EXPECT_EQ(inlined_unchecked[i].inline_value, int_container[i]);
    }

    // CheckBound == true value-initializes slots so out-of-bounds skipped indices retain default values
    small[5].index_in_chunk = 999;
    small[15].index_in_chunk = 888;
    auto inlined_int = create_inline_permutation<int64_t, true>(small, int_container);
    CountingTrivialValue::default_ctor_calls = 0;
    auto inlined_custom = create_inline_permutation<CountingTrivialValue, true>(small, custom_container);
    EXPECT_EQ(CountingTrivialValue::default_ctor_calls, kRows);
    for (uint32_t i = 0; i < kRows; ++i) {
        bool oob = (i == 5 || i == 15);
        EXPECT_EQ(inlined_int[i].inline_value, oob ? 0 : int_container[i]);
        EXPECT_EQ(inlined_custom[i].inline_value.v, oob ? 12345 : static_cast<int32_t>(i + 1));
    }
}

} // namespace
} // namespace starrocks
