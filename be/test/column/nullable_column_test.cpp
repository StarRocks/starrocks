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

#include "column/nullable_column.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <utility>

#include "base/testutil/parallel_test.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/fixed_length_column.h"
#include "column/mysql_row_buffer.h"
#include "column/sorting/sorting.h"

namespace starrocks {

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_copy_constructor) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    c0->append_datum({}); // NULL
    c0->append_datum((int32_t)1);
    c0->append_datum((int32_t)2);
    c0->append_datum((int32_t)3);

    auto c1 = NullableColumn::static_pointer_cast(c0->clone());
    c0->reset_column();

    ASSERT_EQ(4, c1->size());
    ASSERT_TRUE(c1->data_column()->use_count() == 1);
    ASSERT_TRUE(c1->null_column()->use_count() == 1);
    ASSERT_EQ(4, c1->data_column()->size());
    ASSERT_EQ(4, c1->null_column()->size());
    ASSERT_TRUE(c1->get(0).is_null());
    ASSERT_EQ(1, c1->get(1).get_int32());
    ASSERT_EQ(2, c1->get(2).get_int32());
    ASSERT_EQ(3, c1->get(3).get_int32());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_move_constructor) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    c0->append_datum({}); // NULL
    c0->append_datum((int32_t)1);
    c0->append_datum((int32_t)2);
    c0->append_datum((int32_t)3);

    NullableColumn c1(std::move(*c0));

    ASSERT_EQ(4, c1.size());
    ASSERT_TRUE(c1.data_column()->use_count() == 1);
    ASSERT_TRUE(c1.null_column()->use_count() == 1);
    ASSERT_EQ(4, c1.data_column()->size());
    ASSERT_EQ(4, c1.null_column()->size());
    ASSERT_TRUE(c1.get(0).is_null());
    ASSERT_EQ(1, c1.get(1).get_int32());
    ASSERT_EQ(2, c1.get(2).get_int32());
    ASSERT_EQ(3, c1.get(3).get_int32());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_copy_assignment) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    c0->append_datum({}); // NULL
    c0->append_datum((int32_t)1);
    c0->append_datum((int32_t)2);
    c0->append_datum((int32_t)3);

    auto c1 = NullableColumn::static_pointer_cast(c0->clone());
    c0->reset_column();

    ASSERT_EQ(4, c1->size());
    ASSERT_TRUE(c1->data_column()->use_count() == 1);
    ASSERT_TRUE(c1->null_column()->use_count() == 1);
    ASSERT_EQ(4, c1->data_column()->size());
    ASSERT_EQ(4, c1->null_column()->size());
    ASSERT_TRUE(c1->get(0).is_null());
    ASSERT_EQ(1, c1->get(1).get_int32());
    ASSERT_EQ(2, c1->get(2).get_int32());
    ASSERT_EQ(3, c1->get(3).get_int32());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_move_assignment) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    c0->append_datum({}); // NULL
    c0->append_datum((int32_t)1);
    c0->append_datum((int32_t)2);
    c0->append_datum((int32_t)3);

    auto c1 = NullableColumn::static_pointer_cast(c0->clone());

    ASSERT_EQ(4, c1->size());
    ASSERT_TRUE(c1->data_column()->use_count() == 1);
    ASSERT_TRUE(c1->null_column()->use_count() == 1);
    ASSERT_EQ(4, c1->data_column()->size());
    ASSERT_EQ(4, c1->null_column()->size());
    ASSERT_TRUE(c1->get(0).is_null());
    ASSERT_EQ(1, c1->get(1).get_int32());
    ASSERT_EQ(2, c1->get(2).get_int32());
    ASSERT_EQ(3, c1->get(3).get_int32());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_clone) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto c1 = c0->clone();
    ASSERT_TRUE(c1->is_nullable());
    ASSERT_EQ(0, c1->size());
    ASSERT_TRUE(down_cast<NullableColumn*>(c1.get()) != nullptr);
    ASSERT_TRUE(down_cast<NullableColumn*>(c1.get())->data_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<NullableColumn*>(c1.get())->null_column()->use_count() == 1);
    ASSERT_EQ(0, down_cast<NullableColumn*>(c1.get())->data_column()->size());
    ASSERT_EQ(0, down_cast<NullableColumn*>(c1.get())->null_column()->size());

    c1->append_datum({}); // NULL
    c1->append_datum({(int32_t)1});
    c1->append_datum({(int32_t)2});
    c1->append_datum({(int32_t)3});

    auto c2 = c1->clone();
    c1->reset_column();

    ASSERT_TRUE(c2->is_nullable());
    ASSERT_EQ(4, c2->size());
    ASSERT_EQ(4, down_cast<NullableColumn*>(c2.get())->data_column()->size());
    ASSERT_EQ(4, down_cast<NullableColumn*>(c2.get())->null_column()->size());
    ASSERT_TRUE(c2->get(0).is_null());
    ASSERT_EQ(1, c2->get(1).get_int32());
    ASSERT_EQ(2, c2->get(2).get_int32());
    ASSERT_EQ(3, c2->get(3).get_int32());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_clone_shared) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto c1 = c0->clone();
    ASSERT_TRUE(c1->use_count() == 1);
    ASSERT_TRUE(c1->is_nullable());
    ASSERT_EQ(0, c1->size());
    ASSERT_TRUE(NullableColumn::dynamic_pointer_cast(c1) != nullptr);
    ASSERT_TRUE(NullableColumn::dynamic_pointer_cast(c1)->data_column()->use_count() == 1);
    ASSERT_TRUE(NullableColumn::dynamic_pointer_cast(c1)->null_column()->use_count() == 1);
    ASSERT_EQ(0, NullableColumn::dynamic_pointer_cast(c1)->data_column()->size());
    ASSERT_EQ(0, NullableColumn::dynamic_pointer_cast(c1)->null_column()->size());

    c1->append_datum({}); // NULL
    c1->append_datum({(int32_t)1});
    c1->append_datum({(int32_t)2});
    c1->append_datum({(int32_t)3});

    auto c2 = c1->clone();
    c1->reset_column();

    ASSERT_TRUE(c2->use_count() == 1);
    ASSERT_TRUE(c2->is_nullable());
    ASSERT_EQ(4, c2->size());
    ASSERT_TRUE(NullableColumn::dynamic_pointer_cast(c2) != nullptr);
    ASSERT_TRUE(NullableColumn::dynamic_pointer_cast(c2)->data_column()->use_count() == 1);
    ASSERT_TRUE(NullableColumn::dynamic_pointer_cast(c2)->null_column()->use_count() == 1);
    ASSERT_EQ(4, NullableColumn::dynamic_pointer_cast(c2)->data_column()->size());
    ASSERT_EQ(4, NullableColumn::dynamic_pointer_cast(c2)->null_column()->size());
    ASSERT_TRUE(c2->get(0).is_null());
    ASSERT_EQ(1, c2->get(1).get_int32());
    ASSERT_EQ(2, c2->get(2).get_int32());
    ASSERT_EQ(3, c2->get(3).get_int32());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_clone_empty) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto c1 = c0->clone_empty();
    ASSERT_TRUE(c1->is_nullable());
    ASSERT_EQ(0, c1->size());
    ASSERT_TRUE(down_cast<NullableColumn*>(c1.get()) != nullptr);
    ASSERT_TRUE(down_cast<NullableColumn*>(c1.get())->data_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<NullableColumn*>(c1.get())->null_column()->use_count() == 1);
    ASSERT_EQ(0, down_cast<NullableColumn*>(c1.get())->data_column()->size());
    ASSERT_EQ(0, down_cast<NullableColumn*>(c1.get())->null_column()->size());

    c1->append_datum({}); // NULL
    c1->append_datum({(int32_t)1});
    c1->append_datum({(int32_t)2});
    c1->append_datum({(int32_t)3});

    auto c2 = c1->clone_empty();

    ASSERT_TRUE(c2->is_nullable());
    ASSERT_EQ(0, c2->size());
    ASSERT_TRUE(down_cast<NullableColumn*>(c2.get()) != nullptr);
    ASSERT_TRUE(down_cast<NullableColumn*>(c2.get())->data_column()->use_count() == 1);
    ASSERT_TRUE(down_cast<NullableColumn*>(c2.get())->null_column()->use_count() == 1);
    ASSERT_EQ(0, down_cast<NullableColumn*>(c2.get())->data_column()->size());
    ASSERT_EQ(0, down_cast<NullableColumn*>(c2.get())->null_column()->size());
}

PARALLEL_TEST(NullableColumnTest, test_update_rows) {
    auto column = NullableColumn::create(Int32Column::create(), NullColumn::create());
    column->append_datum((int32_t)1);
    column->append_datum((int32_t)2);
    column->append_datum({});
    column->append_datum((int32_t)4);
    column->append_datum({});

    auto replace_col1 = NullableColumn::create(Int32Column::create(), NullColumn::create());
    replace_col1->append_datum({});
    replace_col1->append_datum((int32_t)5);

    std::vector<uint32_t> replace_idxes = {1, 4};
    column->update_rows(*replace_col1.get(), replace_idxes.data());
    ASSERT_EQ(5, column->size());
    ASSERT_TRUE(column->data_column()->use_count() == 1);
    ASSERT_TRUE(column->null_column()->use_count() == 1);
    ASSERT_EQ(5, column->data_column()->size());
    ASSERT_EQ(5, column->null_column()->size());

    ASSERT_EQ(1, column->get(0).get_int32());
    ASSERT_TRUE(column->get(1).is_null());
    ASSERT_TRUE(column->get(2).is_null());
    ASSERT_EQ(4, column->get(3).get_int32());
    ASSERT_EQ(5, column->get(4).get_int32());

    auto column1 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    column1->append_datum("abc");
    column1->append_datum("def");
    column1->append_datum({});
    column1->append_datum("ghi");
    column1->append_datum({});

    auto replace_col2 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    replace_col2->append_datum({});
    replace_col2->append_datum("jk");

    column1->update_rows(*replace_col2.get(), replace_idxes.data());
    ASSERT_EQ(5, column1->size());
    ASSERT_TRUE(column1->data_column()->use_count() == 1);
    ASSERT_TRUE(column1->null_column()->use_count() == 1);
    ASSERT_EQ(5, column1->data_column()->size());
    ASSERT_EQ(5, column1->null_column()->size());

    ASSERT_EQ("abc", column1->get(0).get_slice().to_string());
    ASSERT_TRUE(column1->get(1).is_null());
    ASSERT_TRUE(column1->get(2).is_null());
    ASSERT_EQ("ghi", column1->get(3).get_slice().to_string());
    ASSERT_EQ("jk", column1->get(4).get_slice().to_string());
}

PARALLEL_TEST(NullableColumnTest, test_murmur_hash_varbinary) {
    auto c0 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());

    c0->append_datum({});
    // 00 01 02 03
    std::vector<uint8_t> data{0, 1, 2, 3};
    Slice slice = Slice(data.data(), 4);
    c0->append_strings(&slice, 1);

    std::vector<uint32_t> hash_values(2);
    c0->murmur_hash3_x86_32(hash_values.data(), 0, 2);

    ASSERT_EQ(0, hash_values[0]);
    ASSERT_EQ(-188683207, *reinterpret_cast<int32_t*>(&hash_values[1]));
}

PARALLEL_TEST(NullableColumnTest, test_murmur_hash_uuid) {
    auto c0 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    // f79c3e09-677c-4bbd-a479-3f349cb785e7
    std::vector<uint8_t> data{0xf7, 0x9c, 0x3e, 0x09, 0x67, 0x7c, 0x4b, 0xbd,
                              0xa4, 0x79, 0x3f, 0x34, 0x9c, 0xb7, 0x85, 0xe7};
    Slice slice = Slice(data.data(), 16);
    c0->append_strings(&slice, 1);

    std::vector<uint32_t> hash_values(1);
    c0->murmur_hash3_x86_32(hash_values.data(), 0, 1);

    ASSERT_EQ(1488055340, hash_values[0]);
}

PARALLEL_TEST(NullableColumnTest, test_xor_checksum) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    c0->append_datum({}); // NULL
    for (int i = 0; i <= 1000; i++) {
        c0->append_datum((int32_t)i);
    }

    int64_t checksum = c0->xor_checksum(0, 1002);
    int64_t expected_checksum = 1001;

    ASSERT_EQ(checksum, expected_checksum);

    checksum = c0->xor_checksum(0, 502);
    expected_checksum = 501;
    ASSERT_EQ(checksum, expected_checksum);
}

PARALLEL_TEST(NullableColumnTest, test_compare_row) {
    auto c0 = NullableColumn::create(Int32Column::create(), NullColumn::create());
    c0->append_datum({});
    c0->append_datum(1);
    c0->append_datum(2);
    c0->append_datum({});
    c0->append_datum({});
    c0->append_datum(7);
    c0->append_datum({});
    c0->append_datum(8);
    c0->append_datum({});
    auto correct = [&](const Datum& rhs_value, int sort_order, int null_first) {
        CompareVector res;
        auto rhs_column = NullableColumn::create(Int32Column::create(), NullColumn::create());
        rhs_column->append_datum(rhs_value);

        auto desc = SortDesc(sort_order, null_first);

        for (size_t i = 0; i < c0->size(); i++) {
            if (c0->is_null(i) || rhs_value.is_null()) {
                auto cmp_res0 = c0->compare_at(i, 0, *rhs_column, desc.nan_direction());
                auto cmp_res1 = c0->compare_at(i, 0, *rhs_column, desc.null_first) * sort_order;
                EXPECT_EQ(cmp_res0, cmp_res1);
                res.emplace_back(cmp_res0);
            } else {
                res.emplace_back(c0->compare_at(i, 0, *rhs_column, desc.null_first) * sort_order);
            }
        }
        return res;
    };
    auto execute = [&](Datum rhs_value, int sort_order, int null_first) {
        CompareVector cmp_result(c0->size(), 0);
        compare_column(c0, cmp_result, std::move(rhs_value), SortDesc(sort_order, null_first));
        return cmp_result;
    };

    std::vector<Datum> rhs_values = {{0}, {1}, {3}, {4}, {7}, {10}, {}};
    for (const Datum& datum : rhs_values) {
        std::string datum_str = datum.is_null() ? "NULL" : std::to_string(datum.get_int32());
        for (int sort_order : std::vector<int>{1, -1}) {
            for (int null_first : std::vector<int>{1, -1}) {
                fmt::print("Column::compare_row rhs={} sort_order={} null_first={}\n", datum_str, sort_order,
                           null_first);
                EXPECT_EQ(correct(datum, sort_order, null_first), execute(datum, sort_order, null_first));
            }
        }
    }
}

PARALLEL_TEST(NullableColumnTest, test_compare_row_no_null) {
    std::vector<int64_t> values = {-100, 0, 1, 2, 5, 8, 13, 21, 34, 55};
    auto data_col = Int64Column::create();
    for (int64_t v : values) {
        data_col->append(v);
    }
    auto null_col = NullColumn::create(values.size(), 0);
    auto c0 = NullableColumn::create(std::move(data_col), std::move(null_col));
    ASSERT_FALSE(c0->has_null());

    std::vector<Datum> rhs_values = {Datum(int64_t(-200)),
                                     Datum(int64_t(-100)),
                                     Datum(int64_t(0)),
                                     Datum(int64_t(5)),
                                     Datum(int64_t(55)),
                                     Datum(int64_t(100)),
                                     Datum()};

    std::vector<CompareVector> init_cmp_vectors;
    // all-zero initial state
    init_cmp_vectors.push_back(CompareVector(c0->size(), 0));
    // pre-populated ({-1, 0, 1}) initial state
    CompareVector prepopulated = {-1, 0, 1, -1, 0, 1, -1, 0, 1, -1};
    init_cmp_vectors.push_back(prepopulated);

    auto oracle = [&](const CompareVector& init_cmp, const Datum& rhs_value, int sort_order, int null_first) {
        CompareVector expected_vec = init_cmp;
        auto rhs_column = NullableColumn::create(Int64Column::create(), NullColumn::create());
        rhs_column->append_datum(rhs_value);
        auto desc = SortDesc(sort_order, null_first);

        for (size_t i = 0; i < c0->size(); i++) {
            if (expected_vec[i] == 0) {
                int cmp_res = 0;
                if (c0->is_null(i) || rhs_value.is_null()) {
                    cmp_res = c0->compare_at(i, 0, *rhs_column, desc.nan_direction());
                } else {
                    cmp_res = c0->compare_at(i, 0, *rhs_column, desc.null_first) * sort_order;
                }
                expected_vec[i] = static_cast<int8_t>(cmp_res);
            }
        }
        int expected_equal_count = 0;
        for (size_t i = 0; i < expected_vec.size(); i++) {
            if (expected_vec[i] == 0) {
                expected_equal_count++;
            }
        }
        return std::make_pair(expected_equal_count, expected_vec);
    };

    for (const auto& init_cmp : init_cmp_vectors) {
        for (const auto& rhs_value : rhs_values) {
            for (int sort_order : {1, -1}) {
                for (int null_first : {1, -1}) {
                    auto [expected_equal_count, expected_cmp_vec] = oracle(init_cmp, rhs_value, sort_order, null_first);

                    CompareVector cmp_result = init_cmp;
                    int actual_equal_count =
                            compare_column(c0, cmp_result, rhs_value, SortDesc(sort_order, null_first));

                    EXPECT_EQ(expected_equal_count, actual_equal_count);
                    EXPECT_EQ(expected_cmp_vec, cmp_result);
                }
            }
        }
    }
}

PARALLEL_TEST(NullableColumnTest, test_replicate) {
    auto column = NullableColumn::create(Int32Column::create(), NullColumn::create());
    column->append_datum((int32_t)1);
    column->append_datum({});
    column->append_datum((int32_t)4);

    Buffer<uint32_t> offsets;
    offsets.emplace_back(0);
    offsets.emplace_back(2);
    offsets.emplace_back(4);
    offsets.emplace_back(7);
    auto c2 = column->replicate(offsets).value();

    ASSERT_EQ(1, c2->get(0).get_int32());
    ASSERT_EQ(1, c2->get(1).get_int32());
    ASSERT_TRUE(c2->get(2).is_null());
    ASSERT_TRUE(c2->get(3).is_null());
    ASSERT_EQ(4, c2->get(4).get_int32());
    ASSERT_EQ(4, c2->get(5).get_int32());
    ASSERT_EQ(4, c2->get(6).get_int32());
}

PARALLEL_TEST(NullableColumnTest, test_remove_first_n_values) {
    auto column = NullableColumn::create(Int32Column::create(), NullColumn::create());
    column->append_datum((int32_t)1);
    column->append_datum({});
    column->append_datum((int32_t)4);

    ASSERT_TRUE(column->has_null());
    column->remove_first_n_values(1);
    ASSERT_TRUE(column->has_null());
    column->remove_first_n_values(1);
    ASSERT_FALSE(column->has_null());
    column->remove_first_n_values(1);
    ASSERT_FALSE(column->has_null());
}

// NOLINTNEXTLINE
PARALLEL_TEST(NullableColumnTest, test_binary_row_null_bitmap_after_array) {
    // Serialize the binary result row (17, [1, -2, 3], NULL).
    auto number = Int32Column::create();
    number->append(17);
    auto array = NullableColumn::create(
            ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create()),
            NullColumn::create());
    array->append_datum(DatumArray{1, -2, 3});
    auto text = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    text->append_datum({});

    MysqlRowBuffer buf(true);
    buf.start_binary_row(3);
    buf.update_field_pos();
    number->put_mysql_row_buffer(&buf, 0, true);
    array->put_mysql_row_buffer(&buf, 0, true);
    text->put_mysql_row_buffer(&buf, 0, true);

    // Byte 0 is the row header. The third column is NULL, so bitmap bit 2 + 2 is set.
    ASSERT_GE(buf.length(), 2);
    ASSERT_EQ(0x10, static_cast<uint8_t>(buf.data()[1]));
}

} // namespace starrocks
