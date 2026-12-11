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

#include "column/map_column.h"

#include <gtest/gtest.h>

#include <cstdint>

#include "base/testutil/parallel_test.h"
#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"

namespace starrocks {

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_create) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto values_null = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));
    ASSERT_TRUE(column->is_map());
    ASSERT_FALSE(column->is_nullable());
    ASSERT_EQ(0, column->size());
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_get_kvs) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto values_null = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    ASSERT_EQ("{1:11,2:22,3:33}", column->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_byte_size) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto values_null = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    ASSERT_EQ(2, column->size());

    // keys data has six element, with 24 bytes.
    // keys null has six element, with 6 bytes.
    // values data has six element, with 24 bytes.
    // values null has six element, with 6 bytes.
    // offsets has three element, with 12 bytes.
    ASSERT_EQ(72, column->byte_size());
    // keys 0 data with 12 bytes.
    // keys 0 null with 3 bytes.
    // values 0 data with 12 bytes.
    // values 0 null with 3 bytes.
    // offset 0 with 4 bytes.
    ASSERT_EQ(34, column->byte_size(0, 1));
    ASSERT_EQ(34, column->byte_size(0));

    // keys 1 data with 12 bytes.
    // keys 1 null with 3 bytes.
    // values 1 data with 12 bytes.
    // values 1 null with 3 bytes.
    // offset 1 with 4 bytes.
    ASSERT_EQ(34, column->byte_size(1, 1));
    ASSERT_EQ(34, column->byte_size(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_filter) {
    // MAP<INT->INT>
    {
        auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        UInt32Column::create());
        // The width of AVX2 register is 256 bits, aka 32 bytes, make the column size equals
        // to 2 * 32 + 31 in order to cover both the SIMD instructions and non-SIMD instructions.
        const int N = 2 * 32 + 31;
        for (int32_t i = 0; i < N; i++) {
            column->append_datum(DatumMap{{i, i + 1}});
        }

        Filter filter(N, 1);

        column->filter_range(filter, 0, N);
        column->filter_range(filter, N / 10, N);
        column->filter_range(filter, N / 5, N);
        column->filter_range(filter, N / 2, N);
        ASSERT_EQ(N, column->size()) << column->debug_string();
        for (int i = 0; i < N; i++) {
            auto map = column->get(i).get<DatumMap>();
            ASSERT_EQ(1, map.size());
            ASSERT_EQ(i + 1, map.find(i)->second.get_int32());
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
            auto map = column->get(i).get<DatumMap>();
            ASSERT_EQ(1, map.size());
            ASSERT_EQ(i + 1, map.find(i)->second.get_int32());
        }
        // Check the last elements.
        int j = 0;
        for (int i = N - 40; i < N; i++) {
            if (i % 2 == 1) {
                auto map = column->get(N - 40 + j).get<DatumMap>();
                ASSERT_EQ(1, map.size());
                ASSERT_EQ(i + 1, map.find(i)->second.get_int32());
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
            auto map = column->get(i).get<DatumMap>();
            ASSERT_EQ(1, map.size());
            ASSERT_EQ(i + 1, map.find(i)->second.get_int32());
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
                auto map = column->get(j).get<DatumMap>();
                ASSERT_EQ(1, map.size());
                ASSERT_EQ(i + 1, map.find(i)->second.get_int32());
                j++;
            }
        }
    }
    // MAP<INT->INT>
    {
        auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        UInt32Column::create());
        // The width of AVX2 register is 256 bits, aka 32 bytes, make the column size equals
        // to 2 * 32 + 31 in order to cover both the SIMD instructions and non-SIMD instructions.
        const int N = 3 * 32 + 31;
        for (int32_t i = 0; i < N; i++) {
            column->append_datum(DatumMap{{i, i * 2}});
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
                auto map = column->get(j).get<DatumMap>();
                ASSERT_EQ(1, map.size());
                ASSERT_EQ(i * 2, map.find(i)->second.get_int32());
                j++;
            } else if (32 <= i) {
                auto map = column->get(j).get<DatumMap>();
                ASSERT_EQ(1, map.size());
                ASSERT_EQ(i * 2, map.find(i)->second.get_int32());
                j++;
            }
        }
        ASSERT_EQ(80, j);
    }
    // MAP<INT->INT> with the number of elements > 2^16
    {
        auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        UInt32Column::create());
        column->reserve(4096);
        for (int i = 0; i < 4096; i++) {
            DatumMap map;
            for (int j = 1; j <= 20; j++) {
                map.insert({j, j * i});
            }
            column->append_datum(map);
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
                auto map = column->get(j).get<DatumMap>();
                ASSERT_EQ(20, map.size());
                for (int k = 1; k <= 20; k++) {
                    ASSERT_EQ(i * k, map.find(k)->second.get_int32());
                }
                j++;
            }
        }
        filter.clear();
        filter.resize(column->size(), 0);
        column->filter(filter);
        ASSERT_EQ(0, column->size());
        ASSERT_EQ(0, column->keys_column()->size());
        ASSERT_EQ(0, column->values_column()->size());
    }
    // MAP<INT->ARRAY<INT>>
    {
        const int N = 100;
        auto array_nullable = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto value_column = NullableColumn::create(
                ArrayColumn::create(std::move(array_nullable), UInt32Column::create()), NullColumn::create());
        auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        std::move(value_column), UInt32Column::create());

        for (int i = 0; i < N; i++) {
            column->append_datum(DatumMap{{i, DatumArray{i + 1, i + 2}}, {i + 1, DatumArray{i + 1, i + 2}}});
        }

        Filter filter(N, 1);
        column->filter_range(filter, 0, N);
        column->filter_range(filter, N / 10, N);
        column->filter_range(filter, N / 2, N);
        ASSERT_EQ(N, column->size());
        for (int i = 0; i < N; i++) {
            auto map = column->get(i).get<DatumMap>();
            ASSERT_EQ(2, map.size());
            auto sub_array0 = map.find(i)->second.get_array();
            auto sub_array1 = map.find(i + 1)->second.get_array();
            ASSERT_EQ(2, sub_array0.size());
            ASSERT_EQ(i + 1, sub_array0[0].get_int32());
            ASSERT_EQ(i + 2, sub_array0[1].get_int32());
            ASSERT_EQ(2, sub_array1.size());
            ASSERT_EQ(i + 1, sub_array1[0].get_int32());
            ASSERT_EQ(i + 2, sub_array1[1].get_int32());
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
                auto map = column->get(j).get<DatumMap>();
                ASSERT_EQ(2, map.size());
                auto sub_array0 = map.find(i)->second.get_array();
                auto sub_array1 = map.find(i + 1)->second.get_array();
                ASSERT_EQ(2, sub_array0.size());
                ASSERT_EQ(i + 1, sub_array0[0].get_int32());
                ASSERT_EQ(i + 2, sub_array0[1].get_int32());
                ASSERT_EQ(2, sub_array1.size());
                ASSERT_EQ(i + 1, sub_array1[0].get_int32());
                ASSERT_EQ(i + 2, sub_array1[1].get_int32());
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
                auto map = column->get(j).get<DatumMap>();
                ASSERT_EQ(2, map.size());
                auto sub_array0 = map.find(i)->second.get_array();
                auto sub_array1 = map.find(i + 1)->second.get_array();
                ASSERT_EQ(2, sub_array0.size());
                ASSERT_EQ(i + 1, sub_array0[0].get_int32());
                ASSERT_EQ(i + 2, sub_array0[1].get_int32());
                ASSERT_EQ(2, sub_array1.size());
                ASSERT_EQ(i + 1, sub_array1[0].get_int32());
                ASSERT_EQ(i + 2, sub_array1[1].get_int32());
                j++;
            }
        }
        filter.clear();
        filter.resize(column->size(), 0);
        // All records will be filtered out.
        column->filter_range(filter, 0, filter.size());
        ASSERT_EQ(0, column->size());
        ASSERT_EQ(1, column->offsets_column()->size());
        ASSERT_EQ(0, column->keys_column()->size());
        ASSERT_EQ(0, column->values_column()->size());
    }
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_filter_noncanonical_bytes) {
    const std::vector<uint8_t> non_zero_bytes = {0x01, 0x02, 0x7f, 0x80, 0xff};
    for (size_t n : {size_t(16), size_t(32), size_t(48), size_t(64), size_t(65), size_t(97)}) {
        auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                        UInt32Column::create());
        Filter filter(n, 0);
        std::vector<int32_t> expected_key;
        for (size_t i = 0; i < n; ++i) {
            column->append_datum(DatumMap{{static_cast<int32_t>(i), static_cast<int32_t>(i * 10)}});
            bool select_row = ((n == 64 || n == 97) && i >= 32 && i < 64) ? true : (i % 2 == 0);
            if (select_row) {
                filter[i] = non_zero_bytes[expected_key.size() % non_zero_bytes.size()];
                expected_key.push_back(static_cast<int32_t>(i));
            }
        }
        size_t ret = column->filter_range(filter, 0, n);
        ASSERT_EQ(expected_key.size(), ret) << "n=" << n;
        ASSERT_EQ(expected_key.size(), column->size()) << "n=" << n;
        for (size_t i = 0; i < expected_key.size(); ++i) {
            auto map = column->get(i).get<DatumMap>();
            ASSERT_EQ(1u, map.size()) << "n=" << n << " i=" << i;
            auto it = map.find(expected_key[i]);
            ASSERT_NE(map.end(), it) << "n=" << n << " i=" << i;
            ASSERT_EQ(expected_key[i] * 10, it->second.get_int32()) << "n=" << n << " i=" << i;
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
                auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                                UInt32Column::create());
                Filter filter(n, 0);
                std::vector<int32_t> expected_key;
                for (size_t i = 0; i < n; ++i) {
                    column->append_datum(DatumMap{{static_cast<int32_t>(i), static_cast<int32_t>(i * 10)}});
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
                        expected_key.push_back(static_cast<int32_t>(i));
                    }
                }
                size_t ret = column->filter_range(filter, 0, n);
                ASSERT_EQ(expected_key.size(), ret) << "n=" << n << " pat=" << pat;
                ASSERT_EQ(expected_key.size(), column->size()) << "n=" << n << " pat=" << pat;
                for (size_t i = 0; i < expected_key.size(); ++i) {
                    auto map = column->get(i).get<DatumMap>();
                    ASSERT_EQ(1u, map.size()) << "n=" << n << " pat=" << pat << " i=" << i;
                    auto it = map.find(expected_key[i]);
                    ASSERT_NE(map.end(), it) << "n=" << n << " pat=" << pat << " i=" << i;
                    ASSERT_EQ(expected_key[i] * 10, it->second.get_int32())
                            << "n=" << n << " pat=" << pat << " i=" << i;
                }
            }
        }
    }
    // All-empty column (elements_end == 0): exercises empty element_filter (data() == nullptr)
    // across all-hit SIMD batch, mixed-hit SIMD batch, and scalar tail.
    {
        constexpr size_t n = 97;
        auto col = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                     NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                     UInt32Column::create());
        Filter filter(n, 0);
        size_t expected_kept = 0;
        for (size_t i = 0; i < n; ++i) {
            col->append_datum(DatumMap{});
            bool select_row = (i >= 32 && i < 64) ? true : (i % 2 == 0);
            if (select_row) {
                filter[i] = non_zero_bytes[expected_kept % non_zero_bytes.size()];
                ++expected_kept;
            }
        }
        ASSERT_EQ(0u, col->keys_column()->size());
        ASSERT_EQ(0u, col->values_column()->size());
        size_t ret = col->filter_range(filter, 0, n);
        ASSERT_EQ(expected_kept, ret);
        ASSERT_EQ(expected_kept, col->size());
        ASSERT_EQ(0u, col->keys_column()->size());
        ASSERT_EQ(0u, col->values_column()->size());
        for (size_t i = 0; i < expected_kept; ++i) {
            ASSERT_EQ(0u, col->get(i).get<DatumMap>().size()) << "i=" << i;
        }
    }
    // Non-empty prefix [0, from) followed by all-empty sub-range [from, to) (elements_end == elements_start > 0),
    // plus empty range (from == to).
    {
        constexpr size_t from = 4;
        constexpr size_t to = 69;
        const std::vector<uint8_t> sub_non_zero_bytes = {0x01, 0x80, 0xff};
        auto col = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                     NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                     UInt32Column::create());
        for (size_t i = 0; i < from; ++i) {
            col->append_datum(DatumMap{{static_cast<int32_t>(i), static_cast<int32_t>(i + 100)}});
        }
        for (size_t i = from; i < to; ++i) {
            col->append_datum(DatumMap{});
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
        ASSERT_EQ(from, col->keys_column()->size());
        ASSERT_EQ(from, col->values_column()->size());
        for (size_t i = 0; i < from; ++i) {
            auto map = col->get(i).get<DatumMap>();
            ASSERT_EQ(1u, map.size()) << "i=" << i;
            auto it = map.find(static_cast<int32_t>(i));
            ASSERT_NE(map.end(), it) << "i=" << i;
            ASSERT_EQ(static_cast<int32_t>(i + 100), it->second.get_int32()) << "i=" << i;
        }
        for (size_t i = from; i < col->size(); ++i) {
            ASSERT_EQ(0u, col->get(i).get<DatumMap>().size()) << "i=" << i;
        }
    }
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_append_datumMap_with_null_value) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto values_null = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    DatumMap map2;
    map2[(int32_t)7] = (int32_t)77;
    map2[(int32_t)8] = Datum();
    column->append_datum(map2);

    ASSERT_EQ("{7:77,8:NULL}", column->debug_item(2));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_append_nulls) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto values_null = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    ASSERT_TRUE(column->append_nulls(1));

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    ASSERT_EQ(3, column->size());
    ASSERT_EQ("{}", column->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", column->debug_item(2));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_append_defaults) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    // append_default
    column->append_default(2);

    ASSERT_EQ(4, column->size());
    ASSERT_EQ("{}", column->debug_item(2));
    ASSERT_EQ("{}", column->debug_item(3));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_string_key) {
    auto offsets = UInt32Column::create();
    auto keys_data = BinaryColumn::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert ["a"->1, "b"->2, "c"->3], ["d"->4, "e"->5]
    DatumMap map;
    map[(Slice) "a"] = (int32_t)1;
    map[(Slice) "b"] = (int32_t)2;
    map[(Slice) "c"] = (int32_t)3;
    column->append_datum(map);

    DatumMap map1;
    map1[(Slice) "def"] = (int32_t)4;
    map1[(Slice) "g h"] = (int32_t)5;
    column->append_datum(map1);

    ASSERT_EQ("{'a':1,'b':2,'c':3}", column->debug_item(0));
    ASSERT_EQ("{'def':4,'g h':5}", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_string_value) {
    auto offsets = UInt32Column::create();
    auto keys_data = BinaryColumn::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = BinaryColumn::create();
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert ["a"->1, "b"->2, "c"->3], ["d"->4, "e"->5]
    DatumMap map;
    map[(Slice) "a"] = (Slice) "hello";
    map[(Slice) "b"] = (Slice) " ";
    map[(Slice) "c"] = (Slice) "world";
    column->append_datum(map);

    DatumMap map1;
    map1[(Slice) "def"] = (Slice) "haha";
    map1[(Slice) "g h"] = (Slice) "let's dance";
    column->append_datum(map1);

    ASSERT_EQ("{'a':'hello','b':' ','c':'world'}", column->debug_item(0));
    ASSERT_EQ("{'def':'haha','g h':'let's dance'}", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_array_value) {
    auto offsets = UInt32Column::create();
    auto keys_data = BinaryColumn::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto array_offsets = UInt32Column::create();
    auto array_elements_data = Int32Column::create();
    auto array_elements_null = NullColumn::create();
    auto array_elements = NullableColumn::create(std::move(array_elements_data), std::move(array_elements_null));
    auto values_data = ArrayColumn::create(std::move(array_elements), std::move(array_offsets));
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert ["a"->[1, 2, 3], "b"->[2, 3, 4], "c"->[3]], ["def"->[4, 5, 6, 7], "g h"->[5]]
    DatumMap map;
    DatumArray array_a(3);
    array_a[0] = (int32_t)1;
    array_a[1] = (int32_t)2;
    array_a[2] = (int32_t)3;
    map[(Slice) "a"] = array_a;
    DatumArray array_b(3);
    array_b[0] = (int32_t)2;
    array_b[1] = (int32_t)3;
    array_b[2] = (int32_t)4;
    map[(Slice) "b"] = array_b;
    DatumArray array_c(1);
    array_c[0] = (int32_t)3;
    map[(Slice) "c"] = array_c;
    column->append_datum(map);

    DatumMap map1;
    DatumArray array_d(4);
    array_d[0] = (int32_t)4;
    array_d[1] = (int32_t)5;
    array_d[2] = (int32_t)6;
    array_d[3] = (int32_t)7;
    map1[(Slice) "def"] = array_d;
    DatumArray array_e(1);
    array_e[0] = (int32_t)5;
    map1[(Slice) "g h"] = array_e;
    column->append_datum(map1);

    ASSERT_EQ("{'a':[1,2,3],'b':[2,3,4],'c':[3]}", column->debug_item(0));
    ASSERT_EQ("{'def':[4,5,6,7],'g h':[5]}", column->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_resize) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6], [7, 8, 9]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    DatumMap map3;
    map3[(int32_t)7] = (int32_t)77;
    map3[(int32_t)8] = (int32_t)88;
    map3[(int32_t)9] = (int32_t)99;
    column->append_datum(map3);

    column->resize(1);
    ASSERT_EQ(1, column->size());
    ASSERT_EQ("{1:11,2:22,3:33}", column->debug_item(0));
    ASSERT_EQ(3, column->keys_column()->size());
    ASSERT_EQ(3, column->values_column()->size());
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_reset_column) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6], [7, 8, 9]
    // insert [1, 2, 3], [4, 5, 6], [7, 8, 9]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    DatumMap map3;
    map3[(int32_t)7] = (int32_t)77;
    map3[(int32_t)8] = (int32_t)88;
    map3[(int32_t)9] = (int32_t)99;
    column->append_datum(map3);

    column->reset_column();
    ASSERT_EQ(0, column->size());
    ASSERT_EQ(0, column->keys_column()->size());
    ASSERT_EQ(0, column->values_column()->size());
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_swap_column) {
    auto offsets = UInt32Column::create();
    auto keys_data = Int32Column::create();
    auto keys_null = NullColumn::create();
    auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
    auto values_data = Int32Column::create();
    auto null_column = NullColumn::create();
    auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
    auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    column->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    column->append_datum(map1);

    auto offsets2 = UInt32Column::create();
    auto keys2_data = Int32Column::create();
    auto keys2_null = NullColumn::create();
    auto keys2 = NullableColumn::create(std::move(keys2_data), std::move(keys2_null));
    auto values_data2 = Int32Column::create();
    auto null_column2 = NullColumn::create();
    auto values2 = NullableColumn::create(std::move(values_data2), std::move(null_column2));
    auto column2 = MapColumn::create(std::move(keys2), std::move(values2), std::move(offsets2));

    // insert [7, 8, 9]
    DatumMap map3;
    map3[(int32_t)7] = (int32_t)77;
    map3[(int32_t)8] = (int32_t)88;
    map3[(int32_t)9] = (int32_t)99;
    column2->append_datum(map3);

    column->swap_column(*column2);
    ASSERT_EQ(1, column->size());
    ASSERT_EQ("{7:77,8:88,9:99}", column->debug_item(0));
    ASSERT_EQ(2, column2->size());
    ASSERT_EQ("{1:11,2:22,3:33}", column2->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", column2->debug_item(1));
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_copy_constructor) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    auto c1 = MapColumn::static_pointer_cast(c0->clone());
    c0->reset_column();
    ASSERT_EQ("{1:11,2:22,3:33}", c1->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", c1->debug_item(1));
    ASSERT_TRUE(c1->keys_column()->use_count() == 1);
    ASSERT_TRUE(c1->values_column()->use_count() == 1);
    ASSERT_TRUE(c1->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_move_constructor) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    MapColumn c1(std::move(*c0));
    ASSERT_EQ("{1:11,2:22,3:33}", c1.debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", c1.debug_item(1));
    ASSERT_TRUE(c1.keys_column()->use_count() == 1);
    ASSERT_TRUE(c1.values_column()->use_count() == 1);
    ASSERT_TRUE(c1.offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_copy_assignment) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    auto c1 = MapColumn::static_pointer_cast(c0->clone());
    c0->reset_column();
    ASSERT_EQ("{1:11,2:22,3:33}", c1->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", c1->debug_item(1));
    ASSERT_TRUE(c1->keys_column()->use_count() == 1);
    ASSERT_TRUE(c1->values_column()->use_count() == 1);
    ASSERT_TRUE(c1->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_move_assignment) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    MapColumn c1(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                 NullableColumn::create(Int32Column::create(), NullColumn::create()), UInt32Column::create());
    c1 = std::move(*c0);
    ASSERT_EQ("{1:11,2:22,3:33}", c1.debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", c1.debug_item(1));
    ASSERT_TRUE(c1.keys_column()->use_count() == 1);
    ASSERT_TRUE(c1.values_column()->use_count() == 1);
    ASSERT_TRUE(c1.offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_clone) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    auto c1 = c0->clone();
    c0->reset_column();
    ASSERT_EQ("{1:11,2:22,3:33}", down_cast<MapColumn*>(c1.get())->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", down_cast<MapColumn*>(c1.get())->debug_item(1));
    ASSERT_TRUE(down_cast<MapColumn*>(c1.get())->keys_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<MapColumn*>(c1.get())->values_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<MapColumn*>(c1.get())->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_clone_shared) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    auto c1 = c0->clone();
    c0->reset_column();
    ASSERT_EQ("{1:11,2:22,3:33}", down_cast<MapColumn*>(c1.get())->debug_item(0));
    ASSERT_EQ("{4:44,5:55,6:66}", down_cast<MapColumn*>(c1.get())->debug_item(1));
    ASSERT_TRUE(c1->use_count() == 1);
    ASSERT_TRUE(down_cast<MapColumn*>(c1.get())->keys_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<MapColumn*>(c1.get())->values_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<MapColumn*>(c1.get())->offsets_column()->use_count() == 1);
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_clone_column) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[(int32_t)1] = (int32_t)11;
    map[(int32_t)2] = (int32_t)22;
    map[(int32_t)3] = (int32_t)33;
    c0->append_datum(map);

    DatumMap map1;
    map1[(int32_t)4] = (int32_t)44;
    map1[(int32_t)5] = (int32_t)55;
    map1[(int32_t)6] = (int32_t)66;
    c0->append_datum(map1);

    auto cloned_column = c0->clone_empty();
    ASSERT_TRUE(cloned_column->is_map());
    ASSERT_EQ(0, cloned_column->size());
    ASSERT_EQ(0, down_cast<MapColumn*>(cloned_column.get())->keys_column()->size());
    ASSERT_EQ(0, down_cast<MapColumn*>(cloned_column.get())->values_column()->size());
    ASSERT_EQ(1, down_cast<MapColumn*>(cloned_column.get())->offsets_column()->size());
}

PARALLEL_TEST(MapColumnTest, test_update_rows) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[1] = 11;
    map[2] = 22;
    map[3] = 33;
    c0->append_datum(map);

    DatumMap map1;
    map1[4] = 44;
    map1[5] = 55;
    map1[6] = 66;
    c0->append_datum(map1);

    c0->append_nulls(1);

    // append [7, 8, 9]
    DatumMap map2;
    map2[7] = 77;
    map2[8] = 88;
    map2[9] = 99;
    c0->append_datum(map2);

    auto c1 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [101, 102], [103, 104]
    DatumMap map3;
    map3[101] = 111;
    map3[102] = 112;
    c1->append_datum(map3);

    DatumMap map4;
    map4[103] = 113;
    map4[104] = 114;
    c1->append_datum(map4);

    std::vector<uint32_t> replace_idxes = {1, 3};
    c0->update_rows(*c1.get(), replace_idxes.data());

    ASSERT_EQ(4, c0->size());
    ASSERT_EQ("{1:11,2:22,3:33}", c0->debug_item(0));
    ASSERT_EQ("{101:111,102:112}", c0->debug_item(1));
    ASSERT_EQ("{}", c0->debug_item(2));
    ASSERT_EQ("{103:113,104:114}", c0->debug_item(3));

    auto c2 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [201, 202], [203, 204]
    DatumMap map5;
    map5[201] = 211;
    map5[202] = 212;
    c2->append_datum(map5);

    DatumMap map6;
    map6[203] = 213;
    map6[204] = 214;
    c2->append_datum(map6);

    std::vector<uint32_t> replace_idxes_new = {1, 2};
    c0->update_rows(*c2.get(), replace_idxes_new.data());

    ASSERT_EQ(4, c0->size());
    ASSERT_EQ("{1:11,2:22,3:33}", c0->debug_item(0));
    ASSERT_EQ("{201:211,202:212}", c0->debug_item(1));
    ASSERT_EQ("{203:213,204:214}", c0->debug_item(2));
    ASSERT_EQ("{103:113,104:114}", c0->debug_item(3));
}

PARALLEL_TEST(MapColumnTest, test_assign) {
    auto c0 = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create());

    // insert [1, 2, 3], [4, 5, 6]
    DatumMap map;
    map[1] = 11;
    map[2] = 22;
    map[3] = 33;
    c0->append_datum(map);

    DatumMap map1;
    map1[4] = 44;
    map1[5] = 55;
    map1[6] = 66;
    c0->append_datum(map1);

    // assign
    c0->assign(4, 0);
    ASSERT_EQ(4, c0->size());
    ASSERT_EQ("{1:11,2:22,3:33}", c0->debug_item(0));
    ASSERT_EQ("{1:11,2:22,3:33}", c0->debug_item(1));
    ASSERT_EQ("{1:11,2:22,3:33}", c0->debug_item(2));
    ASSERT_EQ("{1:11,2:22,3:33}", c0->debug_item(3));

    /// test assign [key->null]
    c0->reset_column();
    DatumMap map2;
    map2[1] = Datum();
    c0->append_datum(map2);
    c0->assign(5, 0);
    ASSERT_EQ(5, c0->size());
    ASSERT_EQ(6, c0->offsets_column()->size());
    ASSERT_EQ(5, c0->keys_column()->size());
    ASSERT_EQ(5, c0->values_column()->size());
    ASSERT_EQ(5, down_cast<const NullableColumn*>(c0->values_column().get())->data_column()->size());
    ASSERT_EQ(5, down_cast<const NullableColumn*>(c0->values_column().get())->null_column()->size());

    /// test assign []
    c0->reset_column();
    c0->append_datum(DatumMap{});

    c0->assign(5, 0);
    ASSERT_EQ(5, c0->size());
    ASSERT_TRUE(c0->get(0).get<DatumMap>().empty());
    ASSERT_TRUE(c0->get(4).get<DatumMap>().empty());
    ASSERT_EQ(0, c0->keys_column()->size());
    ASSERT_EQ(0, c0->values_column()->size());
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_euqals) {
    // lhs: {1:1,2:2}, {4:4,3:3}, {null:null}, {1:null}
    // rhs: {2:2,1:1}, {4:4}, {null, 1}, {1, 1}
    auto lhs = []() {
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        return MapColumn::create(std::move(keys), std::move(values), std::move(offsets));
    }();
    {
        DatumMap map;
        map[(int32_t)1] = (int32_t)1;
        map[(int32_t)2] = (int32_t)2;
        lhs->append_datum(map);
    }
    {
        DatumMap map;
        map[(int32_t)4] = (int32_t)4;
        map[(int32_t)3] = (int32_t)3;
        lhs->append_datum(map);
    }
    {
        lhs->keys_column_raw_ptr()->append_nulls(1);
        lhs->values_column_raw_ptr()->append_nulls(1);
        lhs->offsets_column_raw_ptr()->append(lhs->keys_column()->size());
    }
    {
        DatumMap map;
        map[(int32_t)1] = Datum();
        lhs->append_datum(map);
    }

    auto rhs = []() {
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        return MapColumn::create(std::move(keys), std::move(values), std::move(offsets));
    }();
    {
        DatumMap map;
        map[(int32_t)2] = (int32_t)2;
        map[(int32_t)1] = (int32_t)1;
        rhs->append_datum(map);
    }
    {
        DatumMap map;
        map[(int32_t)3] = (int32_t)4;
        map[(int32_t)4] = (int32_t)4;
        rhs->append_datum(map);
    }
    {
        rhs->keys_column_raw_ptr()->append_nulls(1);
        rhs->values_column_raw_ptr()->append_datum(Datum((int32_t)1));
        rhs->offsets_column_raw_ptr()->append(rhs->keys_column()->size());
    }
    {
        DatumMap map;
        map[(int32_t)1] = (int32_t)1;
        rhs->append_datum(map);
    }
    ASSERT_TRUE(lhs->equals(0, *rhs, 0));
    ASSERT_FALSE(lhs->equals(1, *rhs, 1));
    ASSERT_FALSE(lhs->equals(2, *rhs, 2));
    ASSERT_FALSE(lhs->equals(3, *rhs, 3));
}

PARALLEL_TEST(MapColumnTest, test_reference_memory_usage) {
    auto column = MapColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                    NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                    UInt32Column::create());

    // {}, {1:2},{3:4,5:6}
    column->append_datum(DatumMap{});
    column->append_datum(DatumMap{{1, 2}});
    column->append_datum(DatumMap{{3, 4}, {5, 6}});

    ASSERT_EQ(0, column->Column::reference_memory_usage());
}

// NOLINTNEXTLINE
PARALLEL_TEST(MapColumnTest, test_remove_duplicated_keys) {
    {
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

        DatumMap map;
        map[(int32_t)1] = (int32_t)11;
        map[(int32_t)22] = (int32_t)22;
        map[(int32_t)22] = (int32_t)33;
        column->append_datum(map);

        DatumMap map1;
        map1[(int32_t)4] = (int32_t)44;
        map1[(int32_t)4] = (int32_t)55;
        map1[(int32_t)4] = (int32_t)66;
        column->append_datum(map1);

        DatumMap map3;
        map3[(int32_t)3] = Datum();
        column->append_datum(map3);

        // {} empty
        column->append_datum(DatumMap());

        column->remove_duplicated_keys(true);

        ASSERT_EQ("{1:11,22:33}", column->debug_item(0));
        ASSERT_EQ("{4:66}", column->debug_item(1));
        ASSERT_EQ("{3:NULL}", column->debug_item(2));
        ASSERT_EQ("{}", column->debug_item(3));
    }
    {
        auto offsets = UInt32Column::create();
        auto keys_data = BinaryColumn::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values_data = BinaryColumn::create();
        auto null_column = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
        auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

        DatumMap map;
        map[(Slice) "a"] = (Slice) "hello";
        map[(Slice) "b"] = (Slice) " ";
        map[(Slice) "a"] = (Slice) "world";
        column->append_datum(map);

        DatumMap map1;
        map1[(Slice) "def"] = (Slice) "haha";
        map1[(Slice) "g h"] = (Slice) "let's dance";
        column->append_datum(map1);

        column->remove_duplicated_keys(true);

        ASSERT_EQ("{'a':'world','b':' '}", column->debug_item(0));
        ASSERT_EQ("{'def':'haha','g h':'let's dance'}", column->debug_item(1));
    }
    { // nested map
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto nest_keys = keys->clone_empty();
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

        DatumMap map;
        map[(int32_t)1] = (int32_t)11;
        map[(int32_t)22] = (int32_t)22;
        map[(int32_t)22] = (int32_t)33;
        column->append_datum(map);

        DatumMap map1;
        map1[(int32_t)4] = (int32_t)44;
        map1[(int32_t)4] = (int32_t)55;
        map1[(int32_t)4] = (int32_t)66;
        column->append_datum(map1);

        DatumMap map3;
        map3[(int32_t)3] = Datum();
        column->append_datum(map3);

        // {} empty
        column->append_datum(DatumMap());

        auto nest_offsets = UInt32Column::create();
        nest_keys->append_datum(1);
        nest_keys->append_datum(1);
        nest_keys->append_datum(1);
        nest_keys->append_datum(1);
        nest_offsets->get_data().emplace_back(0);
        nest_offsets->get_data().emplace_back(2);
        nest_offsets->get_data().emplace_back(4);

        auto nest_map =
                MapColumn::create(std::move(nest_keys), ColumnHelper::cast_to_nullable_column(std::move(column)),
                                  std::move(nest_offsets));
        nest_map->remove_duplicated_keys(true);

        ASSERT_EQ("{1:{4:66}}", nest_map->debug_item(0));
        ASSERT_EQ("{1:{}}", nest_map->debug_item(1));
    }
    {
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

        DatumMap map;
        map[(int32_t)1] = (int32_t)11;
        map[(int32_t)22] = (int32_t)22;
        map[(int32_t)22] = (int32_t)33;
        map[(int32_t)33] = (int32_t)44;
        map[(int32_t)33] = (int32_t)55;
        map[(int32_t)33] = (int32_t)66;
        map[(int32_t)44] = (int32_t)44;
        map[(int32_t)44] = (int32_t)55;
        map[(int32_t)100] = (int32_t)100;
        column->append_datum(map);

        DatumMap map1;
        map1[(int32_t)4] = (int32_t)44;
        map1[(int32_t)4] = (int32_t)55;
        map1[(int32_t)4] = (int32_t)66;
        column->append_datum(map1);

        DatumMap map3;
        map3[(int32_t)3] = Datum();
        column->append_datum(map3);

        // {} empty
        column->append_datum(DatumMap());

        column->remove_duplicated_keys(true);

        ASSERT_EQ("{1:11,22:33,33:66,44:55,100:100}", column->debug_item(0));
        ASSERT_EQ("{4:66}", column->debug_item(1));
        ASSERT_EQ("{3:NULL}", column->debug_item(2));
        ASSERT_EQ("{}", column->debug_item(3));
    }
    {
        auto offsets = UInt32Column::create();
        auto keys_data = BinaryColumn::create();
        auto keys_null = NullColumn::create();
        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values_data = BinaryColumn::create();
        auto null_column = NullColumn::create();
        auto values = NullableColumn::create(std::move(values_data), std::move(null_column));
        auto column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

        DatumMap map;
        map[(Slice) "a"] = (Slice) "aaa";
        map[(Slice) "b"] = (Slice) "bbb";
        map[(Slice) "a"] = (Slice) "aaaa";
        map[(Slice) "b"] = (Slice) "bbbb";
        map[(Slice) "a"] = (Slice) "aaaaa";
        map[(Slice) "b"] = (Slice) "bbbbb";
        column->append_datum(map);

        column->remove_duplicated_keys(true);

        ASSERT_EQ("{'a':'aaaaa','b':'bbbbb'}", column->debug_item(0));
    }
}

// NOLINTNEXTLINE
TEST(MapColumnTest, test_hash) {
    ColumnPtr column = nullptr;
    ColumnPtr column1 = nullptr;

    {
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();

        offsets->append(0);
        offsets->append(3);

        keys_null->append(0);
        keys_null->append(0);
        keys_null->append(0);

        keys_data->append(1);
        keys_data->append(2);
        keys_data->append(3);

        values_null->append(0);
        values_null->append(0);
        values_null->append(0);

        values_data->append(11);
        values_data->append(21);
        values_data->append(31);

        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        column = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));
    }

    {
        auto offsets = UInt32Column::create();
        auto keys_data = Int32Column::create();
        auto keys_null = NullColumn::create();
        auto values_data = Int32Column::create();
        auto values_null = NullColumn::create();

        offsets->append(0);
        offsets->append(3);

        keys_null->append(0);
        keys_null->append(0);
        keys_null->append(0);

        keys_data->append(2);
        keys_data->append(1);
        keys_data->append(3);

        values_null->append(0);
        values_null->append(0);
        values_null->append(0);

        values_data->append(21);
        values_data->append(11);
        values_data->append(31);

        auto keys = NullableColumn::create(std::move(keys_data), std::move(keys_null));
        auto values = NullableColumn::create(std::move(values_data), std::move(values_null));
        column1 = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));
    }

    ASSERT_EQ("{1:11,2:21,3:31}", column->debug_item(0));
    ASSERT_EQ("{2:21,1:11,3:31}", column1->debug_item(0));

    uint32_t hash = 0;
    uint32_t hash1 = 0;
    column->fnv_hash_at(&hash, 0);
    column1->fnv_hash_at(&hash1, 0);

    ASSERT_EQ(hash, hash1);

    hash = 0;
    hash1 = 0;
    column->crc32_hash_at(&hash, 0);
    column1->crc32_hash_at(&hash1, 0);

    ASSERT_EQ(hash, hash1);
}

} // namespace starrocks
