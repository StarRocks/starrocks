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

#include "column/array_column.h"

#include <gtest/gtest.h>

#include <cstdint>

#include "base/testutil/parallel_test.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"

namespace starrocks {

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_create) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));
    ASSERT_TRUE(column->is_array());
    ASSERT_FALSE(column->is_nullable());
    ASSERT_EQ(0, column->size());
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_get_elements) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append_datum(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    ASSERT_EQ("[1,2,3]", column->debug_item(0));
    ASSERT_EQ("[4,5,6]", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_byte_size) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append_datum(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    ASSERT_EQ(2, column->size());

    // elements has six element, with 24 + 6(null) bytes.
    // offsets has three element, with 12 bytes.
    ASSERT_EQ(42, column->byte_size());
    // elements 0 with 12 + 3(null) bytes.
    // offset 0 with 4 bytes.
    ASSERT_EQ(19, column->byte_size(0, 1));
    ASSERT_EQ(19, column->byte_size(0));

    // elements 1 with 12 + 3(null) bytes.
    // offset 1 with 4 bytes.
    ASSERT_EQ(19, column->byte_size(1, 1));
    ASSERT_EQ(19, column->byte_size(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_filter) {
    // ARRAY<INT>
    {
        auto column = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                          UInt32Column::create());
        // The width of AVX2 register is 256 bits, aka 32 bytes, make the column size equals
        // to 2 * 32 + 31 in order to cover both the SIMD instructions and non-SIMD instructions.
        const int N = 2 * 32 + 31;
        for (int32_t i = 0; i < N; i++) {
            column->append_datum(DatumArray{i, i * 2});
        }

        Filter filter(N, 1);

        column->filter_range(filter, 0, N);
        column->filter_range(filter, N / 10, N);
        column->filter_range(filter, N / 5, N);
        column->filter_range(filter, N / 2, N);
        ASSERT_EQ(N, column->size()) << column->debug_string();
        for (int i = 0; i < N; i++) {
            auto array = column->get(i).get_array();
            ASSERT_EQ(2, array.size());
            ASSERT_EQ(i, array[0].get_int32());
            ASSERT_EQ(i * 2, array[1].get_int32());
        }

        filter.clear();
        filter.resize(N, 0);
        for (int i = N - 40; i < N; i++) {
            filter[i] = (i % 2 == 1);
        }
        column->filter_range(filter, N - 40, N);
        ASSERT_EQ(N - 20, column->size()) << column->debug_string();
        // First N-40 elements should keep unchanged.
        for (int i = 0; i < N - 40; i++) {
            auto array = column->get(i).get_array();
            ASSERT_EQ(2, array.size());
            ASSERT_EQ(i, array[0].get_int32());
            ASSERT_EQ(i * 2, array[1].get_int32());
        }
        // Check the last 5 elements.
        int j = 0;
        for (int i = N - 40; i < N; i++) {
            if (i % 2 == 1) {
                auto array = column->get(N - 40 + j).get_array();
                ASSERT_EQ(2, array.size());
                ASSERT_EQ(i, array[0].get_int32());
                ASSERT_EQ(i * 2, array[1].get_int32());
                j++;
            }
        }

        // Remove the last 20 elements.
        filter.clear();
        filter.resize(column->size(), 0);
        column->filter_range(filter, N - 40, N - 20);
        ASSERT_EQ(N - 40, column->size());
        // First N-40 elements should keep unchanged.
        for (int i = 0; i < N - 40; i++) {
            auto array = column->get(i).get_array();
            ASSERT_EQ(2, array.size());
            ASSERT_EQ(i, array[0].get_int32());
            ASSERT_EQ(i * 2, array[1].get_int32());
        }

        size_t expect_size = 0;
        filter.clear();
        filter.resize(column->size(), 0);
        for (int i = 0; i < filter.size(); i++) {
            filter[i] = (i % 2 == 0);
            expect_size += filter[i];
        }
        column->filter_range(filter, 0, filter.size());
        EXPECT_EQ(expect_size, column->size());
        j = 0;
        for (int i = 0; i < N - 40; i++) {
            if (i % 2 == 0) {
                auto array = column->get(j).get_array();
                ASSERT_EQ(2, array.size());
                ASSERT_EQ(i, array[0].get_int32());
                ASSERT_EQ(i * 2, array[1].get_int32());
                j++;
            }
        }
    }
    // ARRAY<INT>
    {
        auto column = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                          UInt32Column::create());
        // The width of AVX2 register is 256 bits, aka 32 bytes, make the column size equals
        // to 2 * 32 + 31 in order to cover both the SIMD instructions and non-SIMD instructions.
        const int N = 3 * 32 + 31;
        for (int32_t i = 0; i < N; i++) {
            column->append_datum(DatumArray{i, i * 2});
        }

        Filter filter(N, 0);
        for (int i = 0; i < 32; i++) {
            filter[i] = i % 2;
        }
        for (int i = 32; i < 96; i++) {
            filter[i] = 1;
        }

        column->filter_range(filter, 0, N);
        ASSERT_EQ(80, column->size());
        int j = 0;
        for (int i = 0; i < 96; i++) {
            if (i < 32 && i % 2) {
                auto array = column->get(j).get_array();
                ASSERT_EQ(2, array.size());
                ASSERT_EQ(i, array[0].get_int32());
                ASSERT_EQ(i * 2, array[1].get_int32());
                j++;
            } else if (32 <= i) {
                auto array = column->get(j).get_array();
                ASSERT_EQ(2, array.size());
                ASSERT_EQ(i, array[0].get_int32());
                ASSERT_EQ(i * 2, array[1].get_int32());
                j++;
            }
        }
        ASSERT_EQ(80, j);
    }
    // ARRAY<INT> with the number of elements > 2^16
    {
        auto column = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                          UInt32Column::create());
        column->reserve(4096);
        for (int i = 0; i < 4096; i++) {
            DatumArray array;
            array.reserve(20);
            for (int j = 1; j <= 20; j++) {
                array.emplace_back(i * j);
            }
            column->append_datum(array);
        }
        Filter filter(4096);
        for (int i = 0; i < 4096; i++) {
            filter[i] = i % 2;
        }
        column->filter_range(filter, 0, 4096);
        ASSERT_EQ(2048, column->size());
        int j = 0;
        for (int i = 0; i < 4096; i++) {
            if (i % 2) {
                auto array = column->get(j).get_array();
                ASSERT_EQ(20, array.size());
                for (int k = 1; k <= 20; k++) {
                    ASSERT_EQ(i * k, array[k - 1].get_int32());
                }
                j++;
            }
        }
        filter.clear();
        filter.resize(column->size(), 0);
        column->filter(filter);
        ASSERT_EQ(0, column->size());
        ASSERT_EQ(0, column->elements_column()->size());
    }
    // ARRAY<ARRAY<INT>>
    {
        const int N = 100;
        auto elements = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                            UInt32Column::create());
        auto nullable_elements = NullableColumn::create(std::move(elements), NullColumn::create());
        auto offsets = UInt32Column ::create();
        auto column = ArrayColumn::create(std::move(nullable_elements), std::move(offsets));

        for (int i = 0; i < N; i++) {
            column->append_datum(DatumArray{DatumArray{i * 3, i * 3 + 1}, DatumArray{i * 2, i * 2 + 1}});
        }

        Filter filter(N, 1);
        column->filter_range(filter, 0, N);
        column->filter_range(filter, N / 10, N);
        column->filter_range(filter, N / 2, N);
        ASSERT_EQ(N, column->size());
        for (int i = 0; i < N; i++) {
            auto array = column->get(i).get_array();
            ASSERT_EQ(2, array.size());
            auto sub_array0 = array[0].get_array();
            auto sub_array1 = array[1].get_array();
            ASSERT_EQ(2, sub_array0.size());
            ASSERT_EQ(i * 3, sub_array0[0].get_int32());
            ASSERT_EQ(i * 3 + 1, sub_array0[1].get_int32());
            ASSERT_EQ(2, sub_array1.size());
            ASSERT_EQ(i * 2, sub_array1[0].get_int32());
            ASSERT_EQ(i * 2 + 1, sub_array1[1].get_int32());
        }

        size_t expect_size = 0;
        for (int i = 0; i < N; i++) {
            filter[i] = (i % 3 != 0);
            expect_size += filter[i];
        }
        column->filter(filter);
        ASSERT_EQ(expect_size, column->size());
        int j = 0;
        for (int i = 0; i < N; i++) {
            if (i % 3 != 0) {
                auto array = column->get(j).get_array();
                ASSERT_EQ(2, array.size());
                auto sub_array0 = array[0].get_array();
                auto sub_array1 = array[1].get_array();
                ASSERT_EQ(2, sub_array0.size());
                ASSERT_EQ(i * 3, sub_array0[0].get_int32());
                ASSERT_EQ(i * 3 + 1, sub_array0[1].get_int32());
                ASSERT_EQ(2, sub_array1.size());
                ASSERT_EQ(i * 2, sub_array1[0].get_int32());
                ASSERT_EQ(i * 2 + 1, sub_array1[1].get_int32());
                j++;
            }
        }
        filter.clear();
        filter.resize(column->size(), 0);
        for (int i = filter.size() - 10; i < filter.size(); i++) {
            filter[i] = 1;
        }
        // No record should be filtered out.
        column->filter_range(filter, filter.size() - 10, filter.size());
        EXPECT_EQ(filter.size(), column->size());
        j = 0;
        for (int i = 0; i < N; i++) {
            if (i % 3 != 0) {
                auto array = column->get(j).get_array();
                ASSERT_EQ(2, array.size());
                auto sub_array0 = array[0].get_array();
                auto sub_array1 = array[1].get_array();
                ASSERT_EQ(2, sub_array0.size());
                ASSERT_EQ(i * 3, sub_array0[0].get_int32());
                ASSERT_EQ(i * 3 + 1, sub_array0[1].get_int32());
                ASSERT_EQ(2, sub_array1.size());
                ASSERT_EQ(i * 2, sub_array1[0].get_int32());
                ASSERT_EQ(i * 2 + 1, sub_array1[1].get_int32());
                j++;
            }
        }
        filter.clear();
        filter.resize(column->size(), 0);
        // All records will be filtered out.
        column->filter_range(filter, 0, filter.size());
        ASSERT_EQ(0, column->size());
        ASSERT_EQ(1, column->offsets_column()->size());
        ASSERT_EQ(0, column->elements_column()->size());
    }
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_filter_noncanonical_bytes) {
    const std::vector<uint8_t> non_zero_bytes = {0x01, 0x02, 0x7f, 0x80, 0xff};
    for (size_t n : {size_t(16), size_t(32), size_t(48), size_t(64), size_t(65), size_t(97)}) {
        auto column = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                          UInt32Column::create());
        Filter filter(n, 0);
        std::vector<int32_t> expected_first_elem;
        for (size_t i = 0; i < n; ++i) {
            column->append_datum(DatumArray{static_cast<int32_t>(i), static_cast<int32_t>(i * 10)});
            bool select_row = ((n == 64 || n == 97) && i >= 32 && i < 64) ? true : (i % 2 == 0);
            if (select_row) {
                filter[i] = non_zero_bytes[expected_first_elem.size() % non_zero_bytes.size()];
                expected_first_elem.push_back(static_cast<int32_t>(i));
            }
        }
        size_t ret = column->filter_range(filter, 0, n);
        ASSERT_EQ(expected_first_elem.size(), ret) << "n=" << n;
        ASSERT_EQ(expected_first_elem.size(), column->size()) << "n=" << n;
        for (size_t i = 0; i < expected_first_elem.size(); ++i) {
            auto arr = column->get(i).get_array();
            ASSERT_EQ(2u, arr.size()) << "n=" << n << " i=" << i;
            ASSERT_EQ(expected_first_elem[i], arr[0].get_int32()) << "n=" << n << " i=" << i;
            ASSERT_EQ(expected_first_elem[i] * 10, arr[1].get_int32()) << "n=" << n << " i=" << i;
        }
    }
    // Exact multiples of AVX2 batch width (N = 32 and N = 64) across all-zero, all-nonzero
    // (including non-canonical truthy bytes 0x02, 0x80, 0xFF), single-winner, and mixed patterns.
    {
        const uint8_t non_canonical_truthy[3] = {0x02, 0x80, 0xff};
        // Pattern 0: all-zero
        // Pattern 1: all-nonzero cycling {0x02, 0x80, 0xff}
        // Pattern 2: all-nonzero uniform 0x80
        // Pattern 3: all-nonzero uniform 0xff
        // Pattern 4: single-winner at first lane (index 0)
        // Pattern 5: single-winner at last lane of final 32-row batch (index n - 1)
        // Pattern 6: single-winner per 32-row batch (lane 0 in batch 0, lane 31 in batch 1)
        // Pattern 7: mixed (for N = 64: batch 0 sparse/all-zero -> batch 1 all-nonzero memmove fast path on final batch)
        for (size_t n : {size_t(32), size_t(64)}) {
            for (int pat : {0, 1, 2, 3, 4, 5, 6, 7}) {
                auto column = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                                  UInt32Column::create());
                Filter filter(n, 0);
                std::vector<int32_t> expected_first_elem;
                for (size_t i = 0; i < n; ++i) {
                    column->append_datum(DatumArray{static_cast<int32_t>(i), static_cast<int32_t>(i * 10)});
                    uint8_t f_byte = 0;
                    switch (pat) {
                    case 0:
                        f_byte = 0x00;
                        break;
                    case 1:
                        f_byte = non_canonical_truthy[i % 3];
                        break;
                    case 2:
                        f_byte = 0x80;
                        break;
                    case 3:
                        f_byte = 0xff;
                        break;
                    case 4:
                        f_byte = (i == 0) ? 0x02 : 0x00;
                        break;
                    case 5:
                        f_byte = (i == n - 1) ? 0x80 : 0x00;
                        break;
                    case 6: {
                        size_t batch = i / 32;
                        size_t lane = i % 32;
                        size_t target_lane = (batch == 0) ? 0 : 31;
                        f_byte = (lane == target_lane) ? non_canonical_truthy[batch % 3] : 0x00;
                        break;
                    }
                    case 7:
                        if (n == 64) {
                            // Batch 0 has 2 hits so result_offset != check_offset when batch 1 (all-nonzero)
                            // executes the memmove fast path on the final 32-row batch (check_offset + 32 == to).
                            if (i < 32) {
                                f_byte = (i == 3 || i == 19) ? 0x02 : 0x00;
                            } else {
                                f_byte = non_canonical_truthy[i % 3];
                            }
                        } else {
                            f_byte = ((i % 3) == 1) ? non_canonical_truthy[i % 3] : 0x00;
                        }
                        break;
                    }
                    filter[i] = f_byte;
                    if (f_byte != 0) {
                        expected_first_elem.push_back(static_cast<int32_t>(i));
                    }
                }
                size_t ret = column->filter_range(filter, 0, n);
                ASSERT_EQ(expected_first_elem.size(), ret) << "n=" << n << " pat=" << pat;
                ASSERT_EQ(expected_first_elem.size(), column->size()) << "n=" << n << " pat=" << pat;
                for (size_t i = 0; i < expected_first_elem.size(); ++i) {
                    auto arr = column->get(i).get_array();
                    ASSERT_EQ(2u, arr.size()) << "n=" << n << " pat=" << pat << " i=" << i;
                    ASSERT_EQ(expected_first_elem[i], arr[0].get_int32()) << "n=" << n << " pat=" << pat << " i=" << i;
                    ASSERT_EQ(expected_first_elem[i] * 10, arr[1].get_int32())
                            << "n=" << n << " pat=" << pat << " i=" << i;
                }
            }
        }
    }
    // All-empty column (elements_end == 0): exercises empty element_filter (data() == nullptr)
    // across all-hit SIMD batch, mixed-hit SIMD batch, and scalar tail.
    {
        constexpr size_t n = 97;
        auto col = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                       UInt32Column::create());
        Filter filter(n, 0);
        size_t expected_kept = 0;
        for (size_t i = 0; i < n; ++i) {
            col->append_datum(DatumArray{});
            bool select_row = (i >= 32 && i < 64) ? true : (i % 2 == 0);
            if (select_row) {
                filter[i] = non_zero_bytes[expected_kept % non_zero_bytes.size()];
                ++expected_kept;
            }
        }
        ASSERT_EQ(0u, col->elements_column()->size());
        size_t ret = col->filter_range(filter, 0, n);
        ASSERT_EQ(expected_kept, ret);
        ASSERT_EQ(expected_kept, col->size());
        ASSERT_EQ(0u, col->elements_column()->size());
        for (size_t i = 0; i < expected_kept; ++i) {
            ASSERT_EQ(0u, col->get(i).get_array().size()) << "i=" << i;
        }
    }
    // Non-empty prefix [0, from) followed by all-empty sub-range [from, to) (elements_end == elements_start > 0),
    // plus empty range (from == to).
    {
        constexpr size_t from = 4;
        constexpr size_t to = 69;
        const std::vector<uint8_t> sub_non_zero_bytes = {0x01, 0x80, 0xff};
        auto col = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                       UInt32Column::create());
        for (size_t i = 0; i < from; ++i) {
            col->append_datum(DatumArray{static_cast<int32_t>(i + 100)});
        }
        for (size_t i = from; i < to; ++i) {
            col->append_datum(DatumArray{});
        }
        Filter filter(to, 0);
        size_t expected_kept = 0;
        for (size_t i = from; i < to; ++i) {
            bool select_row = (i >= 36 && i < 68) ? true : ((i - from) % 2 == 0);
            if (select_row) {
                filter[i] = sub_non_zero_bytes[expected_kept % sub_non_zero_bytes.size()];
                ++expected_kept;
            }
        }
        ASSERT_EQ(to, col->filter_range(filter, to, to));
        ASSERT_EQ(to, col->size());

        size_t ret = col->filter_range(filter, from, to);
        ASSERT_EQ(from + expected_kept, ret);
        ASSERT_EQ(from + expected_kept, col->size());
        ASSERT_EQ(from, col->elements_column()->size());
        for (size_t i = 0; i < from; ++i) {
            auto arr = col->get(i).get_array();
            ASSERT_EQ(1u, arr.size()) << "i=" << i;
            ASSERT_EQ(static_cast<int32_t>(i + 100), arr[0].get_int32()) << "i=" << i;
        }
        for (size_t i = from; i < col->size(); ++i) {
            ASSERT_EQ(0u, col->get(i).get_array().size()) << "i=" << i;
        }
    }
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_append_array) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append_datum(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append_datum(6);

    // append [7, 8, 9]
    column->elements_column_raw_ptr()->append_datum(7);
    column->elements_column_raw_ptr()->append_datum(8);
    column->elements_column_raw_ptr()->append_datum(9);
    column->offsets_column_raw_ptr()->append(9);

    ASSERT_EQ("[7,8,9]", column->debug_item(2));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_append_nulls) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));
    auto null_column = NullColumn::create();
    auto nullable_column = NullableColumn::create(std::move(column), std::move(null_column));

    ASSERT_TRUE(nullable_column->append_nulls(1));

    auto* array_col = down_cast<ArrayColumn*>(nullable_column->data_column_raw_ptr());
    auto* null_col = down_cast<NullColumn*>(nullable_column->null_column_raw_ptr());

    // insert [1, 2, 3], [4, 5, 6]
    null_col->append(0);
    array_col->elements_column_raw_ptr()->append_datum(1);
    array_col->elements_column_raw_ptr()->append_datum(2);
    array_col->elements_column_raw_ptr()->append_datum(3);
    array_col->offsets_column_raw_ptr()->append(3);

    null_col->append(0);
    array_col->elements_column_raw_ptr()->append_datum(4);
    array_col->elements_column_raw_ptr()->append_datum(5);
    array_col->elements_column_raw_ptr()->append_datum(6);
    array_col->offsets_column_raw_ptr()->append(6);

    ASSERT_EQ(3, nullable_column->size());
    ASSERT_TRUE(nullable_column->is_null(0));
    ASSERT_EQ("[4,5,6]", nullable_column->debug_item(2));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_append_defaults) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append_datum(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    // append_default
    column->append_default(2);

    ASSERT_EQ(4, column->size());
    ASSERT_EQ("[]", column->debug_item(2));
    ASSERT_EQ("[]", column->debug_item(3));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_compare_at) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    auto offsets_2 = UInt32Column::create();
    auto elements_2 = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column_2 = ArrayColumn::create(std::move(elements_2), std::move(offsets_2));

    // insert [4, 5, 6], [7, 8, 9]
    column_2->elements_column_raw_ptr()->append_datum(4);
    column_2->elements_column_raw_ptr()->append_datum(5);
    column_2->elements_column_raw_ptr()->append_datum(6);
    column_2->offsets_column_raw_ptr()->append(3);

    column_2->elements_column_raw_ptr()->append_datum(7);
    column_2->elements_column_raw_ptr()->append_datum(8);
    column_2->elements_column_raw_ptr()->append_datum(9);
    column_2->offsets_column_raw_ptr()->append(6);

    ASSERT_EQ(2, column->size());
    ASSERT_EQ(2, column_2->size());

    ASSERT_EQ(0, column->compare_at(1, 0, *column_2, -1));

    std::vector<int8_t> cmp_res;
    column->compare_column(*column_2, &cmp_res);
    std::vector<int8_t> expected{-1, -1};
    ASSERT_EQ(expected, cmp_res);
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, equals) {
    // lhs: [1,2,3], [4,5], [1,2]
    // rhs: [3,2,1], [4,5], [1,null]
    ArrayColumn::MutablePtr lhs = ArrayColumn::create(
            NullableColumn::create(Int32Column::create(), NullColumn::create()), UInt32Column::create());

    {
        lhs->elements_column_raw_ptr()->append_datum(Datum(1));
        lhs->elements_column_raw_ptr()->append_datum(Datum(2));
        lhs->elements_column_raw_ptr()->append_datum(Datum(3));
        lhs->offsets_column_raw_ptr()->append_datum(Datum(3));
    }
    {
        lhs->elements_column_raw_ptr()->append_datum(Datum(4));
        lhs->elements_column_raw_ptr()->append_datum(Datum(5));
        lhs->offsets_column_raw_ptr()->append_datum(Datum(5));
    }
    {
        lhs->elements_column_raw_ptr()->append_datum(Datum(1));
        lhs->elements_column_raw_ptr()->append_datum(Datum(2));
        lhs->offsets_column_raw_ptr()->append_datum(Datum(7));
    }

    ArrayColumn::MutablePtr rhs = ArrayColumn::create(
            NullableColumn::create(Int32Column::create(), NullColumn::create()), UInt32Column::create());

    {
        rhs->elements_column_raw_ptr()->append_datum(Datum(3));
        rhs->elements_column_raw_ptr()->append_datum(Datum(2));
        rhs->elements_column_raw_ptr()->append_datum(Datum(1));
        rhs->offsets_column_raw_ptr()->append_datum(Datum(3));
    }
    {
        rhs->elements_column_raw_ptr()->append_datum(Datum(4));
        rhs->elements_column_raw_ptr()->append_datum(Datum(5));
        rhs->offsets_column_raw_ptr()->append_datum(Datum(5));
    }
    {
        rhs->elements_column_raw_ptr()->append_datum(Datum(1));
        rhs->elements_column_raw_ptr()->append_datum(Datum());
        rhs->offsets_column_raw_ptr()->append_datum(Datum(7));
    }

    ASSERT_FALSE(lhs->equals(0, *rhs, 0));
    ASSERT_TRUE(lhs->equals(1, *rhs, 1));
    ASSERT_FALSE(lhs->equals(2, *rhs, 2));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_multi_dimension_array) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto offsets_1 = UInt32Column::create();
    auto elements_1 =
            NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)), NullColumn::create());

    auto column = ArrayColumn::create(std::move(elements_1), std::move(offsets_1));

    auto& e1_col = down_cast<NullableColumn&>(column->elements());
    auto& inner_arr = down_cast<ArrayColumn&>(e1_col.data_column_ref());
    auto& elements_ref = down_cast<NullableColumn&>(inner_arr.elements());
    auto& offsets_ref = inner_arr.offsets();
    auto& elements_1_ref = e1_col;
    auto& offsets_1_ref = column->offsets();

    // insert [[1, 2, 3], [4, 5, 6]], [[7], [8], [9]]
    elements_ref.append_datum(1);
    elements_ref.append_datum(2);
    elements_ref.append_datum(3);
    elements_1_ref.null_column_ref().append(0);
    offsets_ref.append(3);

    elements_ref.append_datum(4);
    elements_ref.append_datum(5);
    elements_ref.append_datum(6);
    elements_1_ref.null_column_ref().append(0);
    offsets_ref.append(6);
    offsets_1_ref.append(2);

    elements_ref.append_datum(7);
    elements_1_ref.null_column_ref().append(0);
    offsets_ref.append(7);

    elements_ref.append_datum(8);
    elements_1_ref.null_column_ref().append(0);
    offsets_ref.append(8);

    elements_ref.append_datum(9);
    elements_1_ref.null_column_ref().append(0);
    offsets_ref.append(9);
    offsets_1_ref.append(5);

    ASSERT_EQ("[[1,2,3],[4,5,6]]", column->debug_item(0));
    ASSERT_EQ("[[7],[8],[9]]", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_resize) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6], [7, 8, 9]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    column->elements_column_raw_ptr()->append_datum(7);
    column->elements_column_raw_ptr()->append_datum(8);
    column->elements_column_raw_ptr()->append_datum(9);
    column->offsets_column_raw_ptr()->append(9);

    column->resize(1);
    ASSERT_EQ(1, column->size());
    ASSERT_EQ("[1,2,3]", column->debug_item(0));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_reset_column) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6], [7, 8, 9]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    column->elements_column_raw_ptr()->append_datum(7);
    column->elements_column_raw_ptr()->append_datum(8);
    column->elements_column_raw_ptr()->append_datum(9);
    column->offsets_column_raw_ptr()->append(9);

    column->reset_column();
    ASSERT_EQ(0, column->size());
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_swap_column) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    auto offsets_2 = UInt32Column::create();
    auto elements_2 = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column_2 = ArrayColumn::create(std::move(elements_2), std::move(offsets_2));

    // insert [4, 5, 6], [7, 8, 9]
    column_2->elements_column_raw_ptr()->append_datum(4);
    column_2->elements_column_raw_ptr()->append_datum(5);
    column_2->elements_column_raw_ptr()->append_datum(6);
    column_2->offsets_column_raw_ptr()->append(3);

    column_2->elements_column_raw_ptr()->append_datum(7);
    column_2->elements_column_raw_ptr()->append_datum(8);
    column_2->elements_column_raw_ptr()->append_datum(9);
    column_2->offsets_column_raw_ptr()->append(6);

    column->swap_column(*column_2);
    ASSERT_EQ("[4,5,6]", column->debug_item(0));
    ASSERT_EQ("[7,8,9]", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_copy_constructor) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    auto c1 = ArrayColumn::static_pointer_cast(c0->clone());
    c0->reset_column();
    ASSERT_EQ("[1,2,3]", c1->debug_item(0));
    ASSERT_EQ("[4,5,6]", c1->debug_item(1));
    ASSERT_TRUE(c1->elements_column()->use_count() == 1);
    ASSERT_TRUE(c1->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_move_constructor) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    ArrayColumn c1(std::move(*c0));
    ASSERT_EQ("[1,2,3]", c1.debug_item(0));
    ASSERT_EQ("[4,5,6]", c1.debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_copy_assignment) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    auto c1 = ArrayColumn::static_pointer_cast(c0->clone());
    c0->reset_column();
    ASSERT_EQ("[1,2,3]", c1->debug_item(0));
    ASSERT_EQ("[4,5,6]", c1->debug_item(1));
    ASSERT_TRUE(c1->elements_column()->use_count() == 1);
    ASSERT_TRUE(c1->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_move_assignment) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    ArrayColumn c1(NullableColumn::create(Int32Column ::create(), NullColumn::create()), UInt32Column::create());
    c1 = std::move(*c0);
    ASSERT_EQ("[1,2,3]", c1.debug_item(0));
    ASSERT_EQ("[4,5,6]", c1.debug_item(1));
    ASSERT_TRUE(c1.elements_column()->use_count() == 1);
    ASSERT_TRUE(c1.offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_clone) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    auto c1 = c0->clone();
    c0->reset_column();
    ASSERT_EQ("[1,2,3]", c1->debug_item(0));
    ASSERT_EQ("[4,5,6]", c1->debug_item(1));
    ASSERT_TRUE(down_cast<ArrayColumn*>(c1.get())->elements_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<ArrayColumn*>(c1.get())->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_clone_shared) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    auto c1 = c0->clone();
    c0->reset_column();
    ASSERT_EQ("[1,2,3]", c1->debug_item(0));
    ASSERT_EQ("[4,5,6]", c1->debug_item(1));
    ASSERT_TRUE(c1->use_count() == 1);
    ASSERT_TRUE(down_cast<ArrayColumn*>(c1.get())->elements_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<ArrayColumn*>(c1.get())->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_clone_column) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    auto cloned_column = c0->clone_empty();
    ASSERT_TRUE(cloned_column->is_array());
    ASSERT_EQ(0, cloned_column->size());
    ASSERT_EQ(0, down_cast<ArrayColumn*>(cloned_column.get())->elements_column()->size());
    ASSERT_EQ(1, down_cast<ArrayColumn*>(cloned_column.get())->offsets_column()->size());
}

PARALLEL_TEST(ArrayColumnTest, test_array_hash) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    size_t array_size_1 = 3;
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    size_t array_size_2 = 3;
    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->offsets_column_raw_ptr()->append(6);

    uint32_t hash_value[2] = {0, 0};
    c0->crc32_hash(hash_value, 0, 2);

    uint32_t hash_value_1 = HashUtil::zlib_crc_hash(&array_size_1, sizeof(array_size_1), 0);
    for (int i = 0; i < 3; ++i) {
        c0->elements_column()->crc32_hash(&hash_value_1 - i, i, i + 1);
    }
    uint32_t hash_value_2 = HashUtil::zlib_crc_hash(&array_size_2, sizeof(array_size_2), 0);
    for (int i = 3; i < 6; ++i) {
        c0->elements_column()->crc32_hash(&hash_value_2 - i, i, i + 1);
    }
    ASSERT_EQ(hash_value_1, hash_value[0]);
    ASSERT_EQ(hash_value_2, hash_value[1]);

    uint32_t hash_value_fnv[2] = {0, 0};
    c0->fnv_hash(hash_value_fnv, 0, 2);
    uint32_t hash_value_1_fnv = HashUtil::fnv_hash(&array_size_1, sizeof(array_size_1), 0);
    for (int i = 0; i < 3; ++i) {
        c0->elements_column()->fnv_hash(&hash_value_1_fnv - i, i, i + 1);
    }
    uint32_t hash_value_2_fnv = HashUtil::fnv_hash(&array_size_2, sizeof(array_size_2), 0);
    for (int i = 3; i < 6; ++i) {
        c0->elements_column()->fnv_hash(&hash_value_2_fnv - i, i, i + 1);
    }

    ASSERT_EQ(hash_value_1_fnv, hash_value_fnv[0]);
    ASSERT_EQ(hash_value_2_fnv, hash_value_fnv[1]);

    // overflow test
    for (int i = 0; i < 100000; ++i) {
        c0->elements_column_raw_ptr()->append_datum(i);
    }
    c0->offsets_column_raw_ptr()->append(c0->elements_column()->size());
    uint32_t hash_value_overflow_test[3] = {0, 0, 0};
    c0->crc32_hash(hash_value_overflow_test, 0, 3);

    auto& offset_values = c0->offsets();
    size_t sz = offset_values.get_data()[offset_values.size() - 1] - offset_values.get_data()[offset_values.size() - 2];

    uint32_t hash_value_overflow = HashUtil::zlib_crc_hash(&sz, sizeof(sz), 0);
    for (int i = 0; i < 100000; ++i) {
        uint32_t value = i;
        hash_value_overflow = HashUtil::zlib_crc_hash(&value, sizeof(value), hash_value_overflow);
    }

    ASSERT_EQ(hash_value_overflow, hash_value_overflow_test[2]);
}

PARALLEL_TEST(ArrayColumnTest, test_xor_checksum) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto c0 = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6, 7]
    c0->elements_column_raw_ptr()->append_datum(1);
    c0->elements_column_raw_ptr()->append_datum(2);
    c0->elements_column_raw_ptr()->append_datum(3);
    c0->offsets_column_raw_ptr()->append(3);

    c0->elements_column_raw_ptr()->append_datum(4);
    c0->elements_column_raw_ptr()->append_datum(5);
    c0->elements_column_raw_ptr()->append_datum(6);
    c0->elements_column_raw_ptr()->append_datum(7);
    c0->elements_column_raw_ptr()->append_datum(8);
    c0->offsets_column_raw_ptr()->append(8);

    int64_t checksum = c0->xor_checksum(0, 2);
    int64_t expected_checksum = 14;

    ASSERT_EQ(checksum, expected_checksum);
}

PARALLEL_TEST(ArrayColumnTest, test_update_rows) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    // append [7, 8, 9]
    column->elements_column_raw_ptr()->append_datum(7);
    column->elements_column_raw_ptr()->append_datum(8);
    column->elements_column_raw_ptr()->append_datum(9);
    column->offsets_column_raw_ptr()->append(9);

    // append [10, 11, 12]
    column->elements_column_raw_ptr()->append_datum(10);
    column->elements_column_raw_ptr()->append_datum(11);
    column->elements_column_raw_ptr()->append_datum(12);
    column->offsets_column_raw_ptr()->append(12);

    auto offset_col1 = UInt32Column::create();
    auto element_col1 = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto replace_col1 = ArrayColumn::create(std::move(element_col1), std::move(offset_col1));

    // insert [101, 102], [103, 104]
    replace_col1->elements_column_raw_ptr()->append_datum(101);
    replace_col1->elements_column_raw_ptr()->append_datum(102);
    replace_col1->offsets_column_raw_ptr()->append(2);

    replace_col1->elements_column_raw_ptr()->append_datum(103);
    replace_col1->elements_column_raw_ptr()->append_datum(104);
    replace_col1->offsets_column_raw_ptr()->append(4);

    std::vector<uint32_t> replace_idxes = {1, 3};
    column->update_rows(*replace_col1.get(), replace_idxes.data());

    ASSERT_EQ("[[1,2,3], [101,102], [7,8,9], [103,104]]", column->debug_string());

    auto offset_col2 = UInt32Column::create();
    auto element_col2 = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto replace_col2 = ArrayColumn::create(std::move(element_col2), std::move(offset_col2));

    // insert [201, 202], [203, 204]
    replace_col2->elements_column_raw_ptr()->append_datum(201);
    replace_col2->elements_column_raw_ptr()->append_datum(202);
    replace_col2->offsets_column_raw_ptr()->append(2);

    replace_col2->elements_column_raw_ptr()->append_datum(203);
    replace_col2->elements_column_raw_ptr()->append_datum(204);
    replace_col2->offsets_column_raw_ptr()->append(4);

    column->update_rows(*replace_col2.get(), replace_idxes.data());

    ASSERT_EQ("[[1,2,3], [201,202], [7,8,9], [203,204]]", column->debug_string());
}

PARALLEL_TEST(ArrayColumnTest, test_assign) {
    /// test assign comment arrays
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    // assign
    column->assign(4, 0);
    ASSERT_EQ("[[1,2,3], [1,2,3], [1,2,3], [1,2,3]]", column->debug_string());

    /// test assign [null]
    offsets = UInt32Column::create();
    elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    column = ArrayColumn::create(std::move(elements), std::move(offsets));
    column->append_datum(DatumArray{Datum()});

    column->assign(5, 0);
    ASSERT_EQ(5, column->size());
    ASSERT_TRUE(column->get(0).get_array()[0].is_null());
    ASSERT_TRUE(column->get(4).get_array()[0].is_null());

    /// test assign []
    column->reset_column();
    column->append_datum(DatumArray{});

    column->assign(5, 0);
    ASSERT_EQ(5, column->size());
    ASSERT_TRUE(column->get(0).get_array().empty());
    ASSERT_TRUE(column->get(4).get_array().empty());

    /// test assign [null,null]
    column->reset_column();
    column->append_datum(DatumArray{Datum(), Datum()});

    column->assign(5, 0);
    ASSERT_EQ(5, column->size());
    ASSERT_TRUE(column->get(0).get_array()[0].is_null());
    ASSERT_TRUE(column->get(4).get_array()[1].is_null());
}

PARALLEL_TEST(ArrayColumnTest, test_empty_null_array) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);

    NullColumnPtr null_map = NullColumn::create(2, 0);
    auto res = column->empty_null_in_complex_column(null_map->immutable_data(),
                                                    column->offsets_column()->immutable_data());
    ASSERT_FALSE(res);
    ASSERT_EQ("[[1,2,3], [4,5,6]]", column->debug_string());

    auto mutable_null_map = NullColumn::static_pointer_cast(null_map->as_mutable_ptr());
    mutable_null_map->get_data()[0] = 1;
    res = column->empty_null_in_complex_column(null_map->immutable_data(), column->offsets_column()->immutable_data());
    ASSERT_TRUE(res);
    ASSERT_EQ("[[], [4,5,6]]", column->debug_string());

    mutable_null_map->get_data()[1] = 1;
    res = column->empty_null_in_complex_column(null_map->immutable_data(), column->offsets_column()->immutable_data());
    ASSERT_TRUE(res);
    ASSERT_EQ("[[], []]", column->debug_string());
}

PARALLEL_TEST(ArrayColumnTest, test_replicate) {
    auto offsets = UInt32Column::create();
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6],[]
    column->elements_column_raw_ptr()->append_datum(1);
    column->elements_column_raw_ptr()->append_datum(2);
    column->elements_column_raw_ptr()->append_datum(3);
    column->offsets_column_raw_ptr()->append(3);

    column->elements_column_raw_ptr()->append_datum(4);
    column->elements_column_raw_ptr()->append_datum(5);
    column->elements_column_raw_ptr()->append_datum(6);
    column->offsets_column_raw_ptr()->append(6);
    column->offsets_column_raw_ptr()->append(6);

    Buffer<uint32_t> off;
    off.emplace_back(0);
    off.emplace_back(3);
    off.emplace_back(5);
    off.emplace_back(7);

    auto res = column->replicate(off).value();

    ASSERT_EQ("[1,2,3]", res->debug_item(0));
    ASSERT_EQ("[1,2,3]", res->debug_item(1));
    ASSERT_EQ("[1,2,3]", res->debug_item(2));
    ASSERT_EQ("[4,5,6]", res->debug_item(3));
    ASSERT_EQ("[4,5,6]", res->debug_item(4));
    ASSERT_EQ("[]", res->debug_item(5));
    ASSERT_EQ("[]", res->debug_item(6));
}

PARALLEL_TEST(ArrayColumnTest, test_reference_memory_usage) {
    {
        auto offsets = UInt32Column::create();
        auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

        // insert [],[1],[2, 3],[4, 5, 6]
        column->offsets_column_raw_ptr()->append(0);

        column->elements_column_raw_ptr()->append_datum(1);
        column->offsets_column_raw_ptr()->append(1);

        column->elements_column_raw_ptr()->append_datum(2);
        column->elements_column_raw_ptr()->append_datum(3);
        column->offsets_column_raw_ptr()->append(3);

        column->elements_column_raw_ptr()->append_datum(4);
        column->elements_column_raw_ptr()->append_datum(5);
        column->elements_column_raw_ptr()->append_datum(6);
        column->offsets_column_raw_ptr()->append(6);

        ASSERT_EQ("[]", column->debug_item(0));
        ASSERT_EQ("[1]", column->debug_item(1));
        ASSERT_EQ("[2,3]", column->debug_item(2));
        ASSERT_EQ("[4,5,6]", column->debug_item(3));

        // fixed-length elements have no reference memory
        ASSERT_EQ(0, column->Column::reference_memory_usage());
    }

    {
        auto offsets = UInt32Column::create();
        auto elements = NullableColumn::create(JsonColumn::create(), NullColumn::create());
        auto column = ArrayColumn::create(std::move(elements), std::move(offsets));

        auto append_json_value = [&](const std::string& json_str) {
            auto json_value = JsonValue::parse(json_str).value();
            column->elements_column_raw_ptr()->append_datum(&json_value);
        };
        // insert [],["1"],["2","3"],["4","5","6"]
        column->offsets_column_raw_ptr()->append(0);

        append_json_value("1");
        column->offsets_column_raw_ptr()->append(1);

        append_json_value("2");
        append_json_value("3");
        column->offsets_column_raw_ptr()->append(3);

        append_json_value("4");
        append_json_value("5");
        append_json_value("6");
        column->offsets_column_raw_ptr()->append(6);

        std::cout << "json size: " << column->Column::reference_memory_usage() << std::endl;
        ASSERT_EQ(12, column->Column::reference_memory_usage());

        ASSERT_EQ(0, column->reference_memory_usage(0, 1));
        ASSERT_EQ(2, column->reference_memory_usage(0, 2));
        ASSERT_EQ(6, column->reference_memory_usage(0, 3));
        ASSERT_EQ(12, column->reference_memory_usage(0, 4));
        ASSERT_EQ(2, column->reference_memory_usage(1, 1));
        ASSERT_EQ(6, column->reference_memory_usage(1, 2));
        ASSERT_EQ(12, column->reference_memory_usage(1, 3));
        ASSERT_EQ(4, column->reference_memory_usage(2, 1));
        ASSERT_EQ(10, column->reference_memory_usage(2, 2));
        ASSERT_EQ(6, column->reference_memory_usage(3, 1));
    }
}

// Builds an ArrayColumn from row-major data. The nulls of the wrapping NullableColumn are supplied
// separately, which is exactly the shape null_rows_are_empty() takes.
static ArrayColumn::MutablePtr make_array_column(const std::vector<std::vector<int32_t>>& rows) {
    auto column = ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                      UInt32Column::create());
    uint32_t offset = 0;
    for (const auto& row : rows) {
        for (int32_t v : row) {
            column->elements_column_raw_ptr()->append_datum(Datum(v));
        }
        offset += static_cast<uint32_t>(row.size());
        column->offsets_column_raw_ptr()->append(offset);
    }
    return column;
}

// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_null_rows_are_empty) {
    // No NULL row at all: there is nothing that could disagree with the offsets.
    {
        auto column = make_array_column({{10, 20}, {30}, {40, 50}});
        Filter nulls{0, 0, 0};
        ASSERT_TRUE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // A NULL row whose payload was cleared - what append_nulls() produces, and what the zero-copy
    // UNNEST path relies on: the offsets already say the row expands to nothing.
    {
        auto column = make_array_column({{10, 20}, {}, {40, 50}});
        Filter nulls{0, 1, 0};
        ASSERT_TRUE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // A NULL row that still carries elements: the offsets would claim rows that do not logically
    // exist, so the caller has to rebuild instead of forwarding them.
    {
        auto column = make_array_column({{10, 20}, {30}, {40, 50}});
        Filter nulls{0, 1, 0};
        ASSERT_FALSE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // Same, in the last position - the loop must not stop one row early.
    {
        auto column = make_array_column({{10}, {20}});
        Filter nulls{0, 1};
        ASSERT_FALSE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // Same, in the first position.
    {
        auto column = make_array_column({{10}, {20}});
        Filter nulls{1, 0};
        ASSERT_FALSE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // A row count that does not match the column is rejected rather than read out of bounds.
    {
        auto column = make_array_column({{10, 20}, {30}});
        Filter nulls{1};
        ASSERT_FALSE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // Empty column: vacuously true, and the null buffer is never dereferenced.
    {
        auto column = make_array_column({});
        ASSERT_TRUE(column->null_rows_are_empty(nullptr, 0));
    }
}

// The predicate behind null_rows_are_empty() is hand-vectorized eight rows at a time, so the cases
// above - all shorter than one vector step - only ever reach the scalar tail. Walk a dirty row
// across a column long enough to cover both, including the boundaries where a vector step ends.
// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_null_rows_are_empty_across_vector_steps) {
    constexpr size_t kRows = 40;
    std::vector<std::vector<int32_t>> rows(kRows, std::vector<int32_t>{1});

    // Every row carries an element, but none of them is marked NULL.
    {
        auto column = make_array_column(rows);
        Filter nulls(kRows, 0);
        ASSERT_TRUE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // Every row is marked NULL and every payload was cleared.
    {
        auto column = make_array_column(std::vector<std::vector<int32_t>>(kRows));
        Filter nulls(kRows, 1);
        ASSERT_TRUE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    }
    // One NULL row still carrying its element, at each interesting position: inside the first
    // vector step, on both sides of a step boundary, and in the scalar tail.
    for (size_t dirty : {size_t{0}, size_t{7}, size_t{8}, size_t{15}, size_t{16}, size_t{31}, size_t{32}, size_t{39}}) {
        auto column = make_array_column(rows);
        Filter nulls(kRows, 0);
        nulls[dirty] = 1;
        ASSERT_FALSE(column->null_rows_are_empty(nulls.data(), nulls.size())) << "dirty row " << dirty;

        // The same row marked NULL after its payload was cleared is clean again.
        auto cleared_rows = rows;
        cleared_rows[dirty].clear();
        auto cleared = make_array_column(cleared_rows);
        ASSERT_TRUE(cleared->null_rows_are_empty(nulls.data(), nulls.size())) << "dirty row " << dirty;
    }
}

// null_rows_are_empty() is the check for the invariant that fill_default() establishes, so one is the
// inverse of the other over the same filter.
// NOLINTNEXTLINE
PARALLEL_TEST(ArrayColumnTest, test_fill_default_establishes_null_rows_are_empty) {
    auto column = make_array_column({{10, 20}, {30}, {40, 50}});
    Filter nulls{0, 1, 0};
    ASSERT_FALSE(column->null_rows_are_empty(nulls.data(), nulls.size()));

    column->fill_default(nulls);

    ASSERT_TRUE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    ASSERT_EQ(3, column->size());
    ASSERT_EQ(2, column->get_element_size(0));
    ASSERT_EQ(0, column->get_element_size(1));
    ASSERT_EQ(2, column->get_element_size(2));

    // fill_default() on an already-clean column is a no-op.
    column->fill_default(nulls);
    ASSERT_TRUE(column->null_rows_are_empty(nulls.data(), nulls.size()));
    ASSERT_EQ(0, column->get_element_size(1));
}

} // namespace starrocks
