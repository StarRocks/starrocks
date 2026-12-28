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

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

#include "column/adaptive_nullable_column.h"
#include "column/append_with_mask.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/column_view/column_view.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "gtest/gtest.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

namespace {

template <typename ColType>
typename ColType::MutablePtr make_int_col(size_t n, int64_t base = 0) {
    using ValueType = typename ColType::ValueType;
    auto col = ColType::create();
    for (size_t i = 0; i < n; ++i) {
        col->append(static_cast<ValueType>(base + static_cast<int64_t>(i)));
    }
    return col;
}

BinaryColumn::MutablePtr make_binary_col(size_t n, const std::string& prefix = "val_") {
    auto col = BinaryColumn::create();
    for (size_t i = 0; i < n; ++i) {
        col->append(prefix + std::to_string(i));
    }
    return col;
}

NullableColumn::MutablePtr make_nullable_int64_col(size_t n, bool with_nulls) {
    auto col = NullableColumn::create(Int64Column::create(), NullColumn::create());
    for (size_t i = 0; i < n; ++i) {
        if (with_nulls && (i % 5 == 0)) {
            col->append_nulls(1);
        } else {
            col->append_datum(Datum(static_cast<int64_t>(i * 3)));
        }
    }
    return col;
}

template <bool PositiveSelect>
size_t count_expected(const std::vector<uint8_t>& mask) {
    return static_cast<size_t>(
            std::count_if(mask.begin(), mask.end(), [](uint8_t v) { return PositiveSelect ? (v != 0) : (v == 0); }));
}

template <bool PositiveSelect>
void verify_core_columns(const std::vector<uint8_t>& mask, bool pass_precomputed, bool prefill_dst) {
    const size_t n = mask.size();
    const size_t expected = count_expected<PositiveSelect>(mask);
    const std::optional<size_t> hint = pass_precomputed ? std::optional<size_t>(expected) : std::nullopt;

    auto int_src = make_int_col<Int64Column>(n, 1000);
    auto bin_src = make_binary_col(n);
    auto null_with_src = make_nullable_int64_col(n, true);
    auto null_no_src = make_nullable_int64_col(n, false);

    auto int_dst = Int64Column::create();
    auto bin_dst = BinaryColumn::create();
    auto null_with_dst = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto null_no_dst = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto non_null_to_null_dst = NullableColumn::create(Int64Column::create(), NullColumn::create());

    const size_t prefix = prefill_dst ? 1 : 0;
    if (prefill_dst) {
        int_dst->append(static_cast<int64_t>(99));
        bin_dst->append("prefix");
        null_with_dst->append_datum(Datum(static_cast<int64_t>(99)));
        null_no_dst->append_datum(Datum(static_cast<int64_t>(99)));
        non_null_to_null_dst->append_datum(Datum(static_cast<int64_t>(99)));
    }

    ASSERT_TRUE(append_with_mask<PositiveSelect>(int_dst.get(), *int_src, mask.data(), n, hint).ok());
    ASSERT_TRUE(append_with_mask<PositiveSelect>(bin_dst.get(), *bin_src, mask.data(), n, hint).ok());
    ASSERT_TRUE(append_with_mask<PositiveSelect>(null_with_dst.get(), *null_with_src, mask.data(), n, hint).ok());
    ASSERT_TRUE(append_with_mask<PositiveSelect>(null_no_dst.get(), *null_no_src, mask.data(), n, hint).ok());
    ASSERT_TRUE(append_with_mask<PositiveSelect>(non_null_to_null_dst.get(), *int_src, mask.data(), n, hint).ok());

    ASSERT_EQ(prefix + expected, int_dst->size());
    ASSERT_EQ(prefix + expected, bin_dst->size());
    ASSERT_EQ(prefix + expected, null_with_dst->size());
    ASSERT_EQ(prefix + expected, null_no_dst->size());
    ASSERT_EQ(prefix + expected, non_null_to_null_dst->size());
    EXPECT_FALSE(null_no_dst->has_null());
    EXPECT_FALSE(non_null_to_null_dst->has_null());

    if (prefill_dst) {
        EXPECT_EQ(99, int_dst->get_data()[0]);
        EXPECT_EQ("prefix", bin_dst->get_slice(0).to_string());
    }

    size_t out = prefix;
    bool expected_has_null = false;
    for (size_t i = 0; i < n; ++i) {
        if (PositiveSelect ? (mask[i] != 0) : (mask[i] == 0)) {
            EXPECT_EQ(int_src->get_data()[i], int_dst->get_data()[out]);
            EXPECT_EQ(bin_src->get_slice(i).to_string(), bin_dst->get_slice(out).to_string());
            EXPECT_EQ(null_with_src->is_null(i), null_with_dst->is_null(out));
            if (null_with_src->is_null(i)) {
                expected_has_null = true;
            } else {
                EXPECT_EQ(null_with_src->get(i).get_int64(), null_with_dst->get(out).get_int64());
            }
            EXPECT_EQ(null_no_src->get(i).get_int64(), null_no_dst->get(out).get_int64());
            EXPECT_EQ(int_src->get_data()[i], non_null_to_null_dst->get(out).get_int64());
            ++out;
        }
    }
    EXPECT_EQ(expected_has_null, null_with_dst->has_null());
}

} // namespace

TEST(AppendWithMaskCoreTest, appendFixedLengthWithPositiveAndNegativeMask) {
    auto src = make_int_col<Int32Column>(5, 1);
    const uint8_t mask[] = {1, 0, 1, 0, 1};

    auto positive = Int32Column::create();
    ASSERT_TRUE(append_with_mask<true>(positive.get(), *src, mask, 5).ok());
    EXPECT_EQ("[1, 3, 5]", positive->debug_string());

    auto negative = Int32Column::create();
    ASSERT_TRUE(append_with_mask<false>(negative.get(), *src, mask, 5).ok());
    EXPECT_EQ("[2, 4]", negative->debug_string());
}

TEST(AppendWithMaskCoreTest, appendBinaryColumnWithMask) {
    auto src = ColumnTestHelper::build_column<Slice>({"alpha", "beta", "gamma", "delta"});
    const uint8_t mask[] = {0, 1, 1, 0};

    auto dst = BinaryColumn::create();
    ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, mask, 4).ok());
    EXPECT_EQ("['beta', 'gamma']", dst->debug_string());
}

TEST(AppendWithMaskCoreTest, appendNullableColumnWithMask) {
    auto src = NullableColumn::create(Int32Column::create(), NullColumn::create());
    src->append_datum(Datum(static_cast<int32_t>(10)));
    src->append_nulls(1);
    src->append_datum(Datum(static_cast<int32_t>(30)));
    const uint8_t mask[] = {1, 1, 0};

    auto dst = NullableColumn::create(Int32Column::create(), NullColumn::create());
    ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, mask, 3).ok());
    ASSERT_EQ("[10, NULL]", dst->debug_string());
}

TEST(AppendWithMaskCoreTest, tableDrivenMaskPatternsAndPrecomputedCount) {
    // 1. All-selected, none-selected, mixed, arbitrary non-zero bytes, contiguous runs, and sparse masks
    std::vector<std::vector<uint8_t>> masks;
    masks.emplace_back(64, 1);
    masks.emplace_back(64, 0);

    std::vector<uint8_t> mixed(64, 0);
    for (size_t i = 0; i < mixed.size(); i += 3) {
        mixed[i] = static_cast<uint8_t>((i % 4 == 0) ? 0xFF : ((i % 4 == 1) ? 0x80 : 2));
    }
    masks.push_back(std::move(mixed));

    // Contiguous runs: 100 on, 10 off, 50 on, 5 off, 1 on, 2 off, 30 on
    std::vector<uint8_t> runs;
    for (auto [len, val] :
         std::vector<std::pair<size_t, uint8_t>>{{100, 1}, {10, 0}, {50, 1}, {5, 0}, {1, 1}, {2, 0}, {30, 1}}) {
        runs.insert(runs.end(), len, val);
    }
    masks.push_back(std::move(runs));

    // Sparse (<5% selectivity, exercises SIMD::sparse_filter path)
    std::vector<uint8_t> sparse(128, 0);
    sparse[1] = 1;
    sparse[63] = 0x7F;
    sparse[127] = 0xFF;
    masks.push_back(std::move(sparse));

    for (const auto& mask : masks) {
        for (bool precomputed : {false, true}) {
            for (bool prefill : {false, true}) {
                verify_core_columns<true>(mask, precomputed, prefill);
                verify_core_columns<false>(mask, precomputed, prefill);
            }
        }
    }
}

TEST(AppendWithMaskCoreTest, appendViewsConstNullAndFallbackPaths) {
    // 1. Binary ColumnView fallback (partial + all-selected)
    auto base_bin = ColumnTestHelper::build_column<Slice>({"apple", "banana", "cherry", "date"});
    auto view = ColumnView::create(BinaryColumn::create(), 1, -1);
    view->append(*base_bin, 0, base_bin->size());
    ASSERT_TRUE(view->is_view());

    const uint8_t partial_mask[] = {1, 0, 1, 0};
    auto bin_dst = BinaryColumn::create();
    ASSERT_TRUE(append_with_mask<true>(bin_dst.get(), *view, partial_mask, 4).ok());
    EXPECT_EQ("['apple', 'cherry']", bin_dst->debug_string());

    // 2. ColumnView -> NullableColumn (all-selected and partial) + NullableColumn wrapping ColumnView
    const uint8_t all_mask[] = {1, 1, 1, 1};
    auto null_dst1 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    ASSERT_TRUE(append_with_mask<true>(null_dst1.get(), *view, all_mask, 4).ok());
    ASSERT_EQ(4u, null_dst1->size());
    EXPECT_EQ("cherry", down_cast<const BinaryColumn*>(null_dst1->data_column().get())->get_slice(2).to_string());

    auto null_col = NullColumn::create(4, 0);
    null_col->get_data()[1] = 1;
    auto null_with_view = NullableColumn::create(view, std::move(null_col));
    auto null_dst2 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    ASSERT_TRUE(append_with_mask<true>(null_dst2.get(), *null_with_view, all_mask, 4).ok());
    ASSERT_EQ(4u, null_dst2->size());
    EXPECT_TRUE(null_dst2->is_null(1));
    EXPECT_EQ("date", down_cast<const BinaryColumn*>(null_dst2->data_column().get())->get_slice(3).to_string());

    // 3. ConstColumn(only_null) -> NullableColumn (positive & negative, all / none / partial)
    auto const_null = ColumnHelper::create_const_null_column(6);
    const uint8_t mask6[] = {1, 0, 1, 0, 1, 0};
    auto null_pos = NullableColumn::create(Int32Column::create(), NullColumn::create());
    ASSERT_TRUE(append_with_mask<true>(null_pos.get(), *const_null, mask6, 6).ok());
    ASSERT_EQ(3u, null_pos->size());
    EXPECT_TRUE(null_pos->has_null());

    auto null_neg = NullableColumn::create(Int32Column::create(), NullColumn::create());
    ASSERT_TRUE(append_with_mask<false>(null_neg.get(), *const_null, mask6, 6).ok());
    ASSERT_EQ(3u, null_neg->size());
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_TRUE(null_neg->is_null(i));
    }

    // 4. ConstColumn(non-null) -> FixedLengthColumn & NullableColumn (partial & all-selected)
    auto const_int = ConstColumn::create(make_int_col<Int32Column>(1, 77), 4);
    auto int_dst = Int32Column::create();
    ASSERT_TRUE(append_with_mask<true>(int_dst.get(), *const_int, partial_mask, 4).ok());
    EXPECT_EQ("[77, 77]", int_dst->debug_string());

    auto null_const_dst = NullableColumn::create(Int32Column::create(), NullColumn::create());
    ASSERT_TRUE(append_with_mask<true>(null_const_dst.get(), *const_int, all_mask, 4).ok());
    EXPECT_FALSE(null_const_dst->has_null());
    EXPECT_EQ("[77, 77, 77, 77]", null_const_dst->debug_string());
}

TEST(AppendWithMaskCoreTest, appendAdaptiveNullableColumnStates) {
    // 1. Materialised with nulls (positive & negative)
    {
        auto src = AdaptiveNullableColumn::create(Int32Column::create(), NullColumn::create());
        src->append_datum(Datum(static_cast<int32_t>(10)));
        src->append_nulls(2);
        src->append_datum(Datum(static_cast<int32_t>(40)));
        src->append_datum(Datum(static_cast<int32_t>(50)));

        const uint8_t pos_mask[] = {1, 1, 1, 0, 1};
        auto pos_dst = NullableColumn::create(Int32Column::create(), NullColumn::create());
        ASSERT_TRUE(append_with_mask<true>(pos_dst.get(), *src, pos_mask, 5).ok());
        EXPECT_EQ("[10, NULL, NULL, 50]", pos_dst->debug_string());

        const uint8_t neg_mask[] = {1, 0, 1, 0, 0};
        auto neg_dst = NullableColumn::create(Int32Column::create(), NullColumn::create());
        ASSERT_TRUE(append_with_mask<false>(neg_dst.get(), *src, neg_mask, 5).ok());
        EXPECT_EQ("[NULL, 40, 50]", neg_dst->debug_string());
    }

    // 2. Unmaterialised kNotConstant (partial & all-selected)
    {
        auto src = AdaptiveNullableColumn::create(Int32Column::create(), NullColumn::create());
        for (int32_t v : {100, 200, 300, 400}) {
            src->append_datum(Datum(v));
        }
        ASSERT_EQ(AdaptiveNullableColumn::State::kNotConstant, src->state());

        const uint8_t partial[] = {0, 1, 0, 1};
        auto dst = NullableColumn::create(Int32Column::create(), NullColumn::create());
        ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, partial, 4).ok());
        EXPECT_FALSE(dst->has_null());
        EXPECT_EQ("[200, 400]", dst->debug_string());

        auto src_all = AdaptiveNullableColumn::create(Int32Column::create(), NullColumn::create());
        for (int32_t v : {7, 8, 9}) {
            src_all->append_datum(Datum(v));
        }
        const uint8_t all[] = {1, 1, 1};
        auto dst_all = NullableColumn::create(Int32Column::create(), NullColumn::create());
        ASSERT_TRUE(append_with_mask<true>(dst_all.get(), *src_all, all, 3).ok());
        EXPECT_EQ("[7, 8, 9]", dst_all->debug_string());
    }

    // 3. Unmaterialised kConstant & kNull
    {
        auto src_const = AdaptiveNullableColumn::create(Int32Column::create(), NullColumn::create());
        for (int i = 0; i < 3; ++i) {
            src_const->append_default_not_null_value();
        }
        ASSERT_EQ(AdaptiveNullableColumn::State::kConstant, src_const->state());
        const uint8_t mask3[] = {1, 0, 1};
        auto dst_const = NullableColumn::create(Int32Column::create(), NullColumn::create());
        ASSERT_TRUE(append_with_mask<true>(dst_const.get(), *src_const, mask3, 3).ok());
        ASSERT_EQ(2u, dst_const->size());
        EXPECT_FALSE(dst_const->has_null());

        auto src_null = AdaptiveNullableColumn::create(Int32Column::create(), NullColumn::create());
        src_null->append_nulls(4);
        ASSERT_EQ(AdaptiveNullableColumn::State::kNull, src_null->state());
        const uint8_t mask4[] = {1, 0, 1, 0};
        auto dst_null = NullableColumn::create(Int32Column::create(), NullColumn::create());
        ASSERT_TRUE(append_with_mask<true>(dst_null.get(), *src_null, mask4, 4).ok());
        ASSERT_EQ(2u, dst_null->size());
        EXPECT_TRUE(dst_null->is_null(0));
        EXPECT_TRUE(dst_null->is_null(1));
    }
}

TEST(AppendWithMaskCoreTest, asanBoundaryPaddingAndCapacityBounds) {
    // 1. Strict buffer boundaries for Int32 and Int64 across SIMD batch sizes
    for (size_t count : {size_t(32), size_t(48), size_t(64), size_t(128), size_t(256)}) {
        auto src32 = make_int_col<Int32Column>(count, 0);
        auto src64 = make_int_col<Int64Column>(count, 10000);
        for (std::vector<size_t> picks :
             std::vector<std::vector<size_t>>{{0}, {count - 1}, {count / 2, count / 2 + 1}, {1, count - 2}}) {
            std::vector<uint8_t> mask(count, 0);
            for (size_t idx : picks) {
                mask[idx] = 1;
            }
            auto dst32 = Int32Column::create();
            auto dst64 = Int64Column::create();
            ASSERT_TRUE(append_with_mask<true>(dst32.get(), *src32, mask.data(), count).ok());
            ASSERT_TRUE(append_with_mask<true>(dst64.get(), *src64, mask.data(), count).ok());
            ASSERT_EQ(picks.size(), dst32->size());
            ASSERT_EQ(picks.size(), dst64->size());
            for (size_t j = 0; j < picks.size(); ++j) {
                EXPECT_EQ(static_cast<int32_t>(picks[j]), dst32->get_data()[j]);
                EXPECT_EQ(static_cast<int64_t>(10000 + picks[j]), dst64->get_data()[j]);
            }
        }
    }

    // 2. Sparse vs moderate selectivity capacity bounds + tightly reserved SIMD store pad
    constexpr size_t kCount = 4096;
    auto src = make_int_col<Int32Column>(kCount, 0);

    // Extreme sparsity (2/4096 < 5%): takes sparse_filter without 4096-element reserve
    {
        std::vector<uint8_t> mask(kCount, 0);
        mask[17] = 1;
        mask[3999] = 1;
        auto dst = Int32Column::create();
        ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, mask.data(), kCount).ok());
        ASSERT_EQ(2u, dst->size());
        EXPECT_LT(dst->get_data().capacity(), 64u);
    }

    // Moderate density (410/4096 = 10% >= 5%): SIMD filter_range with bounded padding, but no reallocation when
    // the selected rows fit and only the pad does not
    {
        std::vector<uint8_t> mask(kCount, 0);
        for (size_t i = 0; i < 410; ++i) {
            mask[i * 10] = 1;
        }
        auto dst = Int32Column::create();
        ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, mask.data(), kCount).ok());
        ASSERT_EQ(410u, dst->size());
        EXPECT_GE(dst->get_data().capacity(), 410u + kAppendWithMaskSimdStorePadBytes / sizeof(int32_t));
        EXPECT_LE(dst->get_data().capacity(), 1024u);

        auto reserved_dst = Int32Column::create();
        reserved_dst->get_data().reserve(410);
        const auto* reserved_data = reserved_dst->get_data().data();
        ASSERT_TRUE(append_with_mask<true>(reserved_dst.get(), *src, mask.data(), kCount).ok());
        ASSERT_EQ(410u, reserved_dst->size());
        EXPECT_EQ(reserved_data, reserved_dst->get_data().data());
        for (size_t i = 0; i < 410; ++i) {
            ASSERT_EQ(static_cast<int32_t>(i * 10), dst->get_data()[i]);
            ASSERT_EQ(static_cast<int32_t>(i * 10), reserved_dst->get_data()[i]);
        }
    }

    // Small batch (< 32): bypasses SIMD padding
    {
        std::vector<uint8_t> mask(16, 0);
        for (size_t i = 0; i < 16; i += 2) {
            mask[i] = 1;
        }
        auto dst = Int32Column::create();
        ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, mask.data(), 16).ok());
        ASSERT_EQ(8u, dst->size());
        EXPECT_LE(dst->get_data().capacity(), 16u);
    }
}

// Repeated masked appends to one column must keep the geometric growth of std::vector.
template <typename ColType>
void verify_repeated_append_growth() {
    using ValueType = typename ColType::ValueType;
    constexpr size_t kBatch = 64;
    constexpr size_t kSelected = kBatch / 2;
    constexpr size_t kAppends = 1000;

    auto src = make_int_col<ColType>(kBatch);
    std::vector<uint8_t> mask(kBatch, 0);
    for (size_t i = 0; i < kBatch; i += 2) {
        mask[i] = 1;
    }

    auto dst = ColType::create();
    size_t reallocations = 0;
    size_t capacity = dst->get_data().capacity();
    for (size_t i = 0; i < kAppends; ++i) {
        ASSERT_TRUE(append_with_mask<true>(dst.get(), *src, mask.data(), kBatch).ok());
        if (dst->get_data().capacity() != capacity) {
            capacity = dst->get_data().capacity();
            ++reallocations;
        }
    }
    ASSERT_EQ(kAppends * kSelected, dst->size());
    EXPECT_LE(reallocations, 20u);
    for (size_t i = 0; i < dst->size(); ++i) {
        ASSERT_EQ(static_cast<ValueType>((i % kSelected) * 2), dst->get_data()[i]);
    }

    // Filling a column up to exactly its reserved capacity does not reallocate.
    auto reserved_dst = ColType::create();
    reserved_dst->get_data().reserve(4096);
    const auto* reserved_data = reserved_dst->get_data().data();
    for (size_t i = 0; i < 4096 / kSelected; ++i) {
        ASSERT_TRUE(append_with_mask<true>(reserved_dst.get(), *src, mask.data(), kBatch).ok());
    }
    ASSERT_EQ(4096u, reserved_dst->size());
    EXPECT_EQ(reserved_data, reserved_dst->get_data().data());
}

TEST(AppendWithMaskCoreTest, repeatedAppendsKeepGeometricGrowth) {
    verify_repeated_append_growth<UInt8Column>();
    verify_repeated_append_growth<Int32Column>();
    verify_repeated_append_growth<Int64Column>();
    verify_repeated_append_growth<Int128Column>();
}

} // namespace starrocks
