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

#include <algorithm>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "column/array_column.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "column/json_column.h"
#include "column/map_column.h"
#include "column/struct_column.h"
#include "common/memory/column_allocator.h"
#include "storage_primitive/aggregate_type.h"
#include "storage_primitive/column_aggregate_func.h"
#include "types/decimalv2_value.h"
#include "types/geo_type_info.h"
#include "types/type_descriptor.h"
#include "types/type_info.h"

namespace starrocks {

TEST(ColumnAggregator, testLegacyDecimalAggregation) {
    for (LogicalType type : {TYPE_DECIMAL, TYPE_DECIMALV2}) {
        for (bool nullable : {false, true}) {
            for (StorageAggregateType method : {STORAGE_AGGREGATE_MIN, STORAGE_AGGREGATE_MAX, STORAGE_AGGREGATE_SUM}) {
                SCOPED_TRACE(::testing::Message()
                             << "type=" << type << ", nullable=" << nullable << ", method=" << method);
                auto field = std::make_shared<Field>(1, "decimal", type, nullable);
                field->set_aggregate_method(method);
                ASSERT_EQ(-1, field->type()->precision());
                ASSERT_EQ(-1, field->type()->scale());

                auto result = ColumnAggregatorFactory::create_value_column_aggregator(field);
                ASSERT_TRUE(result.ok()) << result.status();
                auto aggregator = std::move(result).value();
                auto type_desc = TypeDescriptor::create_decimalv2_type(27, 9);
                auto src = ColumnHelper::create_column(type_desc, nullable);
                src->append_datum(Datum(DecimalV2Value("1.25")));
                src->append_datum(Datum(DecimalV2Value("2.5")));
                if (nullable) {
                    src->append_datum(Datum());
                }
                auto dst = ColumnHelper::create_column(type_desc, nullable);
                aggregator->update_aggregate(dst.get());
                aggregator->update_source(src);
                uint32_t loops[] = {static_cast<uint32_t>(src->size())};
                aggregator->aggregate_values(0, 1, loops, false);
                aggregator->finalize();

                ASSERT_EQ(1, dst->size());
                ASSERT_FALSE(dst->is_null(0));
                const char* expected =
                        method == STORAGE_AGGREGATE_MIN ? "1.25" : method == STORAGE_AGGREGATE_MAX ? "2.5" : "3.75";
                ASSERT_EQ(DecimalV2Value(expected), dst->get(0).get_decimal());
            }
        }
    }
}

TEST(ColumnAggregator, testIntSum) {
    FieldPtr field = std::make_shared<Field>(1, "test", LogicalType::TYPE_INT, false);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_SUM);

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();

    auto src1 = Int32Column::create();
    auto src2 = Int32Column::create();
    auto src3 = Int32Column::create();

    for (int i = 0; i < 1024; i++) {
        src1->append(1);
        src2->append(1);
        src3->append(1);
    }

    auto agg1 = Int32Column::create();

    aggregator->update_aggregate(agg1.get());
    aggregator->update_source(src1);

    std::vector<uint32_t> loops;
    loops.emplace_back(2);
    loops.emplace_back(1022);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    ASSERT_EQ(1, agg1->size());
    ASSERT_EQ(2, agg1->immutable_data()[0]);

    aggregator->update_source(src2);

    loops.clear();
    loops.emplace_back(3);
    loops.emplace_back(100);
    loops.emplace_back(921);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    ASSERT_EQ(3, agg1->size());
    ASSERT_EQ(2, agg1->immutable_data()[0]);
    ASSERT_EQ(1025, agg1->immutable_data()[1]);
    ASSERT_EQ(100, agg1->immutable_data()[2]);

    aggregator->update_source(src3);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1023);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    aggregator->finalize();

    ASSERT_EQ(6, agg1->size());
    ASSERT_EQ(2, agg1->immutable_data()[0]);
    ASSERT_EQ(1025, agg1->immutable_data()[1]);
    ASSERT_EQ(100, agg1->immutable_data()[2]);
    ASSERT_EQ(921, agg1->immutable_data()[3]);
    ASSERT_EQ(1, agg1->immutable_data()[4]);
    ASSERT_EQ(1023, agg1->immutable_data()[5]);
}

TEST(ColumnAggregator, testNullIntSum) {
    FieldPtr field = std::make_shared<Field>(1, "test", LogicalType::TYPE_INT, true);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_SUM);

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();

    auto src1 = Int32Column::create();
    auto null1 = NullColumn ::create();

    auto src2 = Int32Column::create();
    auto null2 = NullColumn::create();

    auto src3 = Int32Column::create();
    auto null3 = NullColumn::create();

    for (int i = 0; i < 1024; i++) {
        src1->append(1);
        null1->append(0);
    }

    for (int i = 0; i < 1024; i++) {
        src2->append(1);
        null2->append(1);
    }

    for (int i = 0; i < 1024; i++) {
        src3->append(1);
        null3->append(i % 2 == 0);
    }

    auto nsrc1 = NullableColumn::create(std::move(src1), std::move(null1));
    auto nsrc2 = NullableColumn::create(std::move(src2), std::move(null2));
    auto nsrc3 = NullableColumn::create(std::move(src3), std::move(null3));

    auto agg1 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto dst = ColumnHelper::as_raw_column<Int32Column>(agg1->data_column().get());
    auto ndst = ColumnHelper::as_raw_column<NullColumn>(agg1->null_column().get());

    aggregator->update_aggregate(agg1.get());
    aggregator->update_source(nsrc1);

    std::vector<uint32_t> loops;
    loops.emplace_back(2);
    loops.emplace_back(1022);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    ASSERT_EQ(1, agg1->size());
    ASSERT_EQ(2, dst->get_data()[0]);
    ASSERT_EQ(0, ndst->get_data()[0]);
    ASSERT_EQ(false, agg1->is_null(0));

    aggregator->update_source(nsrc2);

    loops.clear();
    loops.emplace_back(3);
    loops.emplace_back(100);
    loops.emplace_back(921);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    ASSERT_EQ(3, agg1->size());
    ASSERT_EQ(2, dst->get_data()[0]);
    ASSERT_EQ(0, ndst->get_data()[0]);

    ASSERT_EQ(1022, dst->get_data()[1]);
    ASSERT_EQ(0, ndst->get_data()[1]);

    ASSERT_EQ(1, ndst->get_data()[2]);

    aggregator->update_source(nsrc3);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1023);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    aggregator->finalize();

    ASSERT_EQ(6, agg1->size());

    ASSERT_EQ(2, dst->get_data()[0]);
    ASSERT_EQ(0, ndst->get_data()[0]);

    ASSERT_EQ(1022, dst->get_data()[1]);
    ASSERT_EQ(0, ndst->get_data()[1]);

    ASSERT_EQ(1, ndst->get_data()[2]);

    ASSERT_EQ(1, ndst->get_data()[3]);

    ASSERT_EQ(1, ndst->get_data()[4]);

    ASSERT_EQ(512, dst->get_data()[5]);
    ASSERT_EQ(0, ndst->get_data()[5]);

    ASSERT_EQ(false, agg1->is_null(0));
    ASSERT_EQ(false, agg1->is_null(1));
    ASSERT_EQ(true, agg1->is_null(2));
    ASSERT_EQ(true, agg1->is_null(3));
    ASSERT_EQ(true, agg1->is_null(4));
    ASSERT_EQ(false, agg1->is_null(5));
}

TEST(ColumnAggregator, testIntMax) {
    FieldPtr field = std::make_shared<Field>(1, "test", LogicalType::TYPE_INT, false);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_MAX);

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();

    auto src1 = Int32Column::create();
    auto src2 = Int32Column::create();
    auto src3 = Int32Column::create();

    for (int i = 0; i < 1024; i++) {
        src1->append(i);
        src2->append(i * 3);
        src3->append(i * 2);
    }

    auto agg1 = Int32Column::create();

    aggregator->update_aggregate(agg1.get());
    aggregator->update_source(src1);

    std::vector<uint32_t> loops;
    loops.emplace_back(2);
    loops.emplace_back(1022);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    ASSERT_EQ(1, agg1->size());
    ASSERT_EQ(1, agg1->immutable_data()[0]);

    aggregator->update_source(src2);

    loops.clear();
    loops.emplace_back(3);
    loops.emplace_back(100);
    loops.emplace_back(921);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    ASSERT_EQ(3, agg1->size());
    ASSERT_EQ(1, agg1->immutable_data()[0]);
    ASSERT_EQ(1023, agg1->immutable_data()[1]);
    ASSERT_EQ(306, agg1->immutable_data()[2]);

    aggregator->update_source(src3);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1023);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    aggregator->finalize();

    ASSERT_EQ(6, agg1->size());
    ASSERT_EQ(1, agg1->immutable_data()[0]);
    ASSERT_EQ(1023, agg1->get_data()[1]);
    ASSERT_EQ(306, agg1->get_data()[2]);
    ASSERT_EQ(3069, agg1->get_data()[3]);
    ASSERT_EQ(0, agg1->get_data()[4]);
    ASSERT_EQ(2046, agg1->get_data()[5]);
}

TEST(ColumnAggregator, testStringMin) {
    FieldPtr field = std::make_shared<Field>(1, "test", LogicalType::TYPE_VARCHAR, false);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_MIN);

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();

    auto src1 = BinaryColumn::create();
    auto src2 = BinaryColumn::create();
    auto src3 = BinaryColumn::create();

    for (int i = 0; i < 1024; i++) {
        src1->append(Slice(std::to_string(i + 1000)));
        src2->append(Slice(std::to_string(i + 3000)));
        src3->append(Slice(std::to_string(i + 2000)));
    }

    auto agg1 = BinaryColumn::create();

    aggregator->update_aggregate(agg1.get());
    aggregator->update_source(src1);

    std::vector<uint32_t> loops;
    loops.emplace_back(2);
    loops.emplace_back(1022);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    ASSERT_EQ(1, agg1->size());
    ASSERT_EQ("1000", agg1->immutable_data()[0].to_string());

    aggregator->update_source(src2);

    loops.clear();
    loops.emplace_back(3);
    loops.emplace_back(100);
    loops.emplace_back(921);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    EXPECT_EQ(3, agg1->size());
    ASSERT_EQ("['1000', '1002', '3003']", agg1->debug_string());

    aggregator->update_source(src3);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1023);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    aggregator->finalize();

    EXPECT_EQ(6, agg1->size());
    ASSERT_EQ("['1000', '1002', '3003', '3103', '2000', '2001']", agg1->debug_string());
}

TEST(ColumnAggregator, testNullBooleanMin) {
    FieldPtr field = std::make_shared<Field>(1, "test_boolean", LogicalType::TYPE_BOOLEAN, true);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_MIN);

    auto agg = NullableColumn::create(BooleanColumn::create(), NullColumn::create());
    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
    aggregator->update_aggregate(agg.get());
    std::vector<uint32_t> loops;

    // first chunk column
    auto src = NullableColumn::create(BooleanColumn::create(), NullColumn::create());
    src->append_nulls(1);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 1, loops.data(), false);

    ASSERT_EQ(0, agg->size());

    // second chunk column
    src->reset_column();
    uint8_t val = 1;
    src->append_numbers(&val, 1);
    src->append_nulls(1);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    ASSERT_EQ("[NULL, 1]", agg->debug_string());

    // third chunk column
    src->reset_column();
    val = 0;
    src->append_numbers(&val, 1);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 1, loops.data(), false);

    aggregator->finalize();

    ASSERT_EQ(3, agg->size());
    ASSERT_EQ("0", agg->debug_item(2));

    // check agg data and null column
    ASSERT_EQ("[1, 0, 0]", agg->null_column()->debug_string());
    ASSERT_TRUE(agg->data_column()->get(1).get_uint8());
    ASSERT_FALSE(agg->data_column()->get(2).get_uint8());
}

TEST(ColumnAggregator, testNullIntReplaceIfNotNull) {
    FieldPtr field = std::make_shared<Field>(1, "test", LogicalType::TYPE_INT, true);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL);

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();

    auto src1 = Int32Column::create();
    auto null1 = NullColumn ::create();

    auto src2 = Int32Column::create();
    auto null2 = NullColumn::create();

    auto src3 = Int32Column::create();
    auto null3 = NullColumn::create();

    for (int i = 0; i < 1024; i++) {
        src1->append(i);
        null1->append(0);
    }

    for (int i = 0; i < 1024; i++) {
        src2->append(i);
        null2->append(1);
    }

    for (int i = 0; i < 1024; i++) {
        src3->append(i);
        null3->append(i > 512);
    }

    auto nsrc1 = NullableColumn::create(std::move(src1), std::move(null1));
    auto nsrc2 = NullableColumn::create(std::move(src2), std::move(null2));
    auto nsrc3 = NullableColumn::create(std::move(src3), std::move(null3));

    auto agg1 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto dst = down_cast<Int32Column*>(agg1->data_column_raw_ptr());
    auto ndst = down_cast<NullColumn*>(agg1->null_column_raw_ptr());

    aggregator->update_aggregate(agg1.get());
    aggregator->update_source(nsrc1);

    std::vector<uint32_t> loops;
    loops.emplace_back(2);
    loops.emplace_back(1022);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    EXPECT_EQ(1, agg1->size());
    EXPECT_EQ(1, dst->get_data()[0]);
    EXPECT_EQ(0, ndst->get_data()[0]);
    EXPECT_EQ(false, agg1->is_null(0));

    aggregator->update_source(nsrc2);

    loops.clear();
    loops.emplace_back(3);
    loops.emplace_back(100);
    loops.emplace_back(921);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    EXPECT_EQ(3, agg1->size());
    EXPECT_EQ(1, dst->get_data()[0]);
    EXPECT_EQ(0, ndst->get_data()[0]);

    EXPECT_EQ(1023, dst->get_data()[1]);
    EXPECT_EQ(0, ndst->get_data()[1]);

    EXPECT_EQ(1, ndst->get_data()[2]);

    aggregator->update_source(nsrc3);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1023);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    aggregator->finalize();

    EXPECT_EQ(6, agg1->size());

    EXPECT_EQ(1, dst->get_data()[0]);
    EXPECT_EQ(0, ndst->get_data()[0]);

    EXPECT_EQ(1023, dst->get_data()[1]);
    EXPECT_EQ(0, ndst->get_data()[1]);

    EXPECT_EQ(1, ndst->get_data()[2]);

    EXPECT_EQ(1, ndst->get_data()[3]);

    EXPECT_EQ(0, dst->get_data()[4]);
    EXPECT_EQ(0, ndst->get_data()[4]);

    EXPECT_EQ(512, dst->get_data()[5]);
    EXPECT_EQ(0, ndst->get_data()[5]);

    EXPECT_EQ(false, agg1->is_null(0));
    EXPECT_EQ(false, agg1->is_null(1));
    EXPECT_EQ(true, agg1->is_null(2));
    EXPECT_EQ(true, agg1->is_null(3));
    EXPECT_EQ(false, agg1->is_null(4));
    EXPECT_EQ(false, agg1->is_null(5));
}

TEST(ColumnAggregator, testNullIntReplace) {
    FieldPtr field = std::make_shared<Field>(1, "test", LogicalType::TYPE_INT, true);
    field->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_REPLACE);

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();

    auto src1 = Int32Column::create();
    auto null1 = NullColumn ::create();

    auto src2 = Int32Column::create();
    auto null2 = NullColumn::create();

    auto src3 = Int32Column::create();
    auto null3 = NullColumn::create();

    for (int i = 0; i < 1024; i++) {
        src1->append(i);
        null1->append(0);
    }

    for (int i = 0; i < 1024; i++) {
        src2->append(i);
        null2->append(1);
    }

    for (int i = 0; i < 1024; i++) {
        src3->append(i);
        null3->append(i > 512);
    }

    auto nsrc1 = NullableColumn::create(std::move(src1), std::move(null1));
    auto nsrc2 = NullableColumn::create(std::move(src2), std::move(null2));
    auto nsrc3 = NullableColumn::create(std::move(src3), std::move(null3));

    auto agg1 = NullableColumn::create(Int32Column::create(), NullColumn::create());

    auto dst = down_cast<Int32Column*>(agg1->data_column_raw_ptr());
    auto ndst = down_cast<NullColumn*>(agg1->null_column_raw_ptr());

    aggregator->update_aggregate(agg1.get());
    aggregator->update_source(nsrc1);

    std::vector<uint32_t> loops;
    loops.emplace_back(2);
    loops.emplace_back(1022);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    EXPECT_EQ(1, agg1->size());
    EXPECT_EQ(1, dst->get_data()[0]);
    EXPECT_EQ(0, ndst->get_data()[0]);
    EXPECT_EQ(false, agg1->is_null(0));

    aggregator->update_source(nsrc2);

    loops.clear();
    loops.emplace_back(3);
    loops.emplace_back(100);
    loops.emplace_back(921);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    EXPECT_EQ(3, agg1->size());
    EXPECT_EQ(1, dst->get_data()[0]);
    EXPECT_EQ(0, ndst->get_data()[0]);

    EXPECT_EQ(2, dst->get_data()[1]);
    EXPECT_EQ(1, ndst->get_data()[1]);

    EXPECT_EQ(102, dst->get_data()[2]);
    EXPECT_EQ(1, ndst->get_data()[2]);

    aggregator->update_source(nsrc3);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1023);

    aggregator->aggregate_values(0, 2, loops.data(), true);

    aggregator->finalize();

    EXPECT_EQ(6, agg1->size());

    EXPECT_EQ(1, dst->get_data()[0]);
    EXPECT_EQ(0, ndst->get_data()[0]);

    EXPECT_EQ(2, dst->get_data()[1]);
    EXPECT_EQ(1, ndst->get_data()[1]);

    EXPECT_EQ(102, dst->get_data()[2]);
    EXPECT_EQ(1, ndst->get_data()[2]);

    EXPECT_EQ(1023, dst->get_data()[3]);
    EXPECT_EQ(1, ndst->get_data()[3]);

    EXPECT_EQ(0, dst->get_data()[4]);
    EXPECT_EQ(0, ndst->get_data()[4]);

    EXPECT_EQ(1023, dst->get_data()[5]);
    EXPECT_EQ(1, ndst->get_data()[5]);

    EXPECT_EQ(false, agg1->is_null(0));
    EXPECT_EQ(true, agg1->is_null(1));
    EXPECT_EQ(true, agg1->is_null(2));
    EXPECT_EQ(true, agg1->is_null(3));
    EXPECT_EQ(false, agg1->is_null(4));
    EXPECT_EQ(true, agg1->is_null(5));
}

TEST(ColumnAggregator, testArrayReplace) {
    auto array_type_info = get_array_type_info(get_type_info(LogicalType::TYPE_VARCHAR));
    FieldPtr field = std::make_shared<Field>(1, "test_array", array_type_info,
                                             StorageAggregateType::STORAGE_AGGREGATE_REPLACE, 1, false, false);

    auto agg_elements = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto agg_offsets = UInt32Column::create();
    auto agg = ArrayColumn::create(std::move(agg_elements), std::move(agg_offsets));

    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
    aggregator->update_aggregate(agg.get());
    std::vector<uint32_t> loops;

    // first chunk column
    auto elements = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto offsets = UInt32Column::create();
    auto src = ArrayColumn::create(elements, offsets);
    for (int i = 0; i < 10; ++i) {
        elements->append_datum(Slice(std::to_string(i)));
    }
    offsets->append(2);
    offsets->append(5);
    offsets->append(10);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(2);
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 2, loops.data(), false);

    ASSERT_EQ(1, agg->size());
    EXPECT_EQ("['2','3','4']", agg->debug_item(0));

    // second chunk column
    src->as_mutable_raw_ptr()->reset_column();
    for (int i = 10; i < 20; ++i) {
        elements->append_datum(Slice(std::to_string(i)));
    }
    offsets->append(2);
    offsets->append(7);
    offsets->append(9);
    offsets->append(10);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(2);
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 3, loops.data(), false);

    EXPECT_EQ(3, agg->size());
    EXPECT_EQ("['10','11']", agg->debug_item(1));
    EXPECT_EQ("['17','18']", agg->debug_item(2));

    // third chunk column
    src->as_mutable_raw_ptr()->reset_column();
    for (int i = 20; i < 30; ++i) {
        elements->append_datum(Slice(std::to_string(i)));
    }
    offsets->append(10);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 1, loops.data(), true);

    aggregator->finalize();

    EXPECT_EQ(5, agg->size());
    EXPECT_EQ("['19']", agg->debug_item(3));
    EXPECT_EQ("['20','21','22','23','24','25','26','27','28','29']", agg->debug_item(4));
}

// NOLINTNEXTLINE
TEST(ColumnAggregator, testNullArrayReplaceIfNotNull2) {
    auto array_type_info = get_array_type_info(get_type_info(LogicalType::TYPE_INT));
    FieldPtr field =
            std::make_shared<Field>(1, "test_array", array_type_info,
                                    StorageAggregateType::STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL, 1, false, true);
    auto agg = NullableColumn::create(
            ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create()),
            NullColumn::create());
    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
    aggregator->update_aggregate(agg.get());

    // first chunk column
    auto src = NullableColumn::create(
            ArrayColumn::create(NullableColumn::create(Int32Column::create(), NullColumn::create()),
                                UInt32Column::create()),
            NullColumn::create());
    DatumArray array_3{Datum((int32_t)(3))};
    DatumArray array_4{Datum((int32_t)(4))};
    DatumArray array_8{Datum((int32_t)(8))};
    DatumArray array_11{Datum((int32_t)(11))};
    DatumArray array_13{Datum((int32_t)(13))};
    DatumArray array_14{Datum((int32_t)(14))};
    DatumArray array_15{Datum((int32_t)(15))};

    src->append_nulls(1);
    src->append_datum(Datum(array_3));
    src->append_datum(Datum(array_4));
    src->append_datum(Datum(array_8));
    src->append_nulls(1);

    aggregator->update_source(src);

    std::vector<uint32_t> loops{1, 1, 1, 2};

    aggregator->aggregate_values(0, 4, loops.data(), false);

    src->reset_column();

    src->append_nulls(1);
    src->append_datum(Datum(array_11));
    src->append_datum(Datum(array_13));
    src->append_datum(Datum(array_14));
    src->append_datum(Datum(array_15));

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);
    loops.emplace_back(1);
    loops.emplace_back(1);
    loops.emplace_back(1);
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 1, loops.data(), false);
    aggregator->finalize();

    ASSERT_EQ(agg->size(), 4);
    ASSERT_TRUE(agg->get(0).is_null());
    ASSERT_EQ(agg->get(1).get_array()[0].get_int32(), 3);
    ASSERT_EQ(agg->get(2).get_array()[0].get_int32(), 4);
    ASSERT_EQ(agg->get(3).get_array()[0].get_int32(), 8);

    agg->reset_column();
    aggregator->update_aggregate(agg.get());

    aggregator->aggregate_values(1, 4, loops.data(), false);
    aggregator->finalize();

    ASSERT_EQ(agg->size(), 4);
    ASSERT_EQ(agg->get(0).get_array()[0].get_int32(), 11);
    ASSERT_EQ(agg->get(1).get_array()[0].get_int32(), 13);
    ASSERT_EQ(agg->get(2).get_array()[0].get_int32(), 14);
    ASSERT_EQ(agg->get(3).get_array()[0].get_int32(), 15);
}

// insert into tbl values (key, null);
TEST(ColumnAggregator, testNullArrayReplaceIfNotNull) {
    auto array_type_info = get_array_type_info(get_type_info(LogicalType::TYPE_VARCHAR));
    FieldPtr field =
            std::make_shared<Field>(1, "test_array", array_type_info,
                                    StorageAggregateType::STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL, 1, false, true);

    auto agg = NullableColumn::create(
            ArrayColumn::create(NullableColumn::create(BinaryColumn::create(), NullColumn::create()),
                                UInt32Column::create()),
            NullColumn::create());
    auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
    aggregator->update_aggregate(agg.get());
    std::vector<uint32_t> loops;

    // first chunk column
    auto src = NullableColumn::create(
            ArrayColumn::create(NullableColumn::create(BinaryColumn::create(), NullColumn::create()),
                                UInt32Column::create()),
            NullColumn::create());
    src->append_nulls(1);

    aggregator->update_source(src);

    loops.clear();
    loops.emplace_back(1);

    aggregator->aggregate_values(0, 1, loops.data(), false);

    ASSERT_EQ(0, agg->size());

    aggregator->finalize();

    ASSERT_EQ(1, agg->size());
    ASSERT_EQ("NULL", agg->debug_item(0));
}

namespace {

using namespace std::literals;

// POINT (1 2), little endian.
constexpr auto kGeoPointLe =
        "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00"
        "\x00\x00\x00\x00\x40"sv;
// POINT (3 4), big endian.
constexpr auto kGeoPointBe =
        "\x00\x00\x00\x00\x01\x40\x08\x00\x00\x00\x00\x00\x00\x40\x10\x00"
        "\x00\x00\x00\x00\x00"sv;
// LINESTRING EMPTY.
constexpr auto kGeoEmpty = "\x01\x02\x00\x00\x00\x00\x00\x00\x00"sv;
// LINESTRING (1 2, 2 3).
constexpr auto kGeoLine =
        "\x00\x00\x00\x00\x02\x00\x00\x00\x02\x3f\xf0\x00\x00\x00\x00\x00"
        "\x00\x40\x00\x00\x00\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00"
        "\x00\x40\x08\x00\x00\x00\x00\x00\x00"sv;
// POLYGON ((0 0, 2 0, 0 2, 0 0)).
constexpr auto kGeoPolygon =
        "\x01\x03\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x40\x00\x00\x00"
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"sv;
// MULTIPOINT ((1 2)).
constexpr auto kGeoMultiPoint =
        "\x00\x00\x00\x00\x04\x00\x00\x00\x01\x01\x01\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40"sv;
// MULTILINESTRING ((1 2, 2 3)).
constexpr auto kGeoMultiLine =
        "\x01\x05\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00"
        "\x00\x02\x3f\xf0\x00\x00\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00"
        "\x00\x00\x40\x00\x00\x00\x00\x00\x00\x00\x40\x08\x00\x00\x00\x00"
        "\x00\x00"sv;
// MULTIPOLYGON (((0 0, 2 0, 0 2, 0 0))).
constexpr auto kGeoMultiPolygon =
        "\x00\x00\x00\x00\x06\x00\x00\x00\x01\x01\x03\x00\x00\x00\x01\x00"
        "\x00\x00\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x40\x00\x00"
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\x00\x00"sv;
// GEOMETRYCOLLECTION (POINT (1 2), LINESTRING EMPTY).
constexpr auto kGeoCollection =
        "\x01\x07\x00\x00\x00\x02\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00"
        "\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40\x01\x02"
        "\x00\x00\x00\x00\x00\x00\x00"sv;

constexpr std::string_view kGeoNull;
const GeoTypeDescriptor kGeoReplaceDescriptors[] = {
        {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
        {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857},
        {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
        {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY", std::nullopt},
};
constexpr StorageAggregateType kGeoReplaceMethods[] = {STORAGE_AGGREGATE_REPLACE,
                                                       STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL};

FieldPtr geo_replace_field(const GeoTypeDescriptor& descriptor, StorageAggregateType method, bool nullable) {
    const auto type = descriptor.logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? TYPE_GEOGRAPHY : TYPE_GEOMETRY;
    auto info = get_geo_type_info(TypeDescriptor::create_geo_type(type, descriptor));
    auto field = std::make_shared<Field>(1, "geo", info.value(), nullable);
    field->set_aggregate_method(method);
    return field;
}

void append_geo_replace_row(NullableColumn& column, std::string_view wkb) {
    // Give SQL NULL a different payload so clearing the mask or borrowing the old source is observable.
    down_cast<GeoColumn*>(column.data_column_raw_ptr())->append_wkb(Slice(wkb.empty() ? kGeoPointBe : wkb));
    column.null_column_data().push_back(wkb.empty());
    column.update_has_null();
}

void expect_geo_replace_rows(const NullableColumn& column, const GeoTypeDescriptor& descriptor,
                             const std::vector<std::string_view>& expected) {
    auto* data = down_cast<const GeoColumn*>(column.data_column_raw_ptr());
    EXPECT_EQ(GeoColumnDescriptor{descriptor}, data->descriptor());
    ASSERT_EQ(expected.size(), data->size());
    ASSERT_EQ(expected.size(), column.null_column_data().size());
    bool has_null = false;
    for (size_t row = 0; row < expected.size(); ++row) {
        SCOPED_TRACE(row);
        const bool is_null = expected[row].empty();
        has_null |= is_null;
        EXPECT_EQ(static_cast<uint8_t>(is_null), column.null_column_data()[row]);
        if (!is_null) {
            EXPECT_EQ(expected[row], static_cast<std::string_view>(data->get_wkb(row)));
        }
    }
    EXPECT_EQ(has_null, column.has_null());
}

} // namespace

TEST(ColumnAggregator, testNullableGeoReplace) {
    struct TestGroup {
        std::initializer_list<std::string_view> rows;
        std::string_view replace;
        std::string_view replace_if_not_null;
    };
    const TestGroup groups[] = {
            {{kGeoPointLe, kGeoPointBe}, kGeoPointBe, kGeoPointBe},
            {{kGeoPointLe, kGeoNull}, kGeoNull, kGeoPointLe},
            {{kGeoNull, kGeoPointLe}, kGeoPointLe, kGeoPointLe},
            {{kGeoNull, kGeoNull}, kGeoNull, kGeoNull},
            {{kGeoPointLe, kGeoNull, kGeoPointBe}, kGeoPointBe, kGeoPointBe},
            {{kGeoPointLe, kGeoPointBe, kGeoNull}, kGeoNull, kGeoPointBe},
            {{kGeoPointLe, kGeoNull, kGeoNull}, kGeoNull, kGeoPointLe},
            {{kGeoEmpty, kGeoNull}, kGeoNull, kGeoEmpty},
            {{kGeoNull, kGeoEmpty}, kGeoEmpty, kGeoEmpty},
            {{kGeoPointLe, kGeoEmpty}, kGeoEmpty, kGeoEmpty},
            {{kGeoNull, kGeoNull}, kGeoNull, kGeoNull},
    };

    for (const auto& descriptor : kGeoReplaceDescriptors) {
        SCOPED_TRACE(descriptor.crs);
        for (const auto method : kGeoReplaceMethods) {
            SCOPED_TRACE(method);
            const auto field = geo_replace_field(descriptor, method, true);
            auto src = ChunkFactory::column_from_field(*field);
            auto dst = ChunkFactory::column_from_field(*field);
            auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
            std::vector<uint32_t> runs;
            std::vector<std::string_view> expected;
            for (const auto& group : groups) {
                runs.push_back(group.rows.size());
                expected.push_back(method == STORAGE_AGGREGATE_REPLACE ? group.replace : group.replace_if_not_null);
                for (const auto wkb : group.rows) {
                    append_geo_replace_row(*down_cast<NullableColumn*>(src.get()), wkb);
                }
            }
            aggregator->update_aggregate(dst.get());
            aggregator->update_source(src);
            aggregator->aggregate_values(0, runs.size(), runs.data(), false);
            aggregator->finalize();
            expect_geo_replace_rows(*down_cast<NullableColumn*>(dst.get()), descriptor, expected);

            // Rebind the same output after clearing it, including its previous has_null flag.
            dst->reset_column();
            src->reset_column();
            append_geo_replace_row(*down_cast<NullableColumn*>(src.get()), kGeoPointLe);
            constexpr uint32_t one[] = {1};
            aggregator->update_aggregate(dst.get());
            aggregator->update_source(src);
            aggregator->aggregate_values(0, 1, one, false);
            aggregator->finalize();
            expect_geo_replace_rows(*down_cast<NullableColumn*>(dst.get()), descriptor, {kGeoPointLe});
        }
    }
}

TEST(ColumnAggregator, testGeoReplaceReusesInputBuffer) {
    constexpr uint32_t one[] = {1};
    for (const auto& descriptor : kGeoReplaceDescriptors) {
        SCOPED_TRACE(descriptor.crs);
        for (const auto method : kGeoReplaceMethods) {
            SCOPED_TRACE(method);
            const auto field = geo_replace_field(descriptor, method, true);
            auto src = ChunkFactory::column_from_field(*field);
            auto dst = ChunkFactory::column_from_field(*field);
            auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
            for (const bool next_key : {false, true}) {
                SCOPED_TRACE(next_key);
                dst->reset_column();
                aggregator->update_aggregate(dst.get());
                const auto add_chunk = [&](std::string_view value, bool previous_neq) {
                    src->reset_column();
                    append_geo_replace_row(*down_cast<NullableColumn*>(src.get()), value);
                    aggregator->update_source(src);
                    aggregator->aggregate_values(0, 1, one, previous_neq);
                };
                add_chunk(kGeoPointLe, false);
                add_chunk(kGeoNull, false);
                add_chunk(kGeoNull, false);
                const auto first = method == STORAGE_AGGREGATE_REPLACE ? kGeoNull : kGeoPointLe;
                if (next_key) {
                    add_chunk(kGeoNull, true);
                }
                src->reset_column();
                aggregator->finalize();
                expect_geo_replace_rows(*down_cast<NullableColumn*>(dst.get()), descriptor,
                                        next_key ? std::vector{first, kGeoNull} : std::vector{first});
            }
        }
    }
}

TEST(ColumnAggregator, testNonNullableGeoReplacePreservesWkb) {
    const std::string_view winners[] = {kGeoPointLe,      kGeoLine,       kGeoPolygon, kGeoMultiPoint, kGeoMultiLine,
                                        kGeoMultiPolygon, kGeoCollection, kGeoEmpty,   kGeoPointBe};
    for (const auto& descriptor : kGeoReplaceDescriptors) {
        SCOPED_TRACE(descriptor.crs);
        for (const auto method : kGeoReplaceMethods) {
            SCOPED_TRACE(method);
            const auto field = geo_replace_field(descriptor, method, false);
            auto src = ChunkFactory::column_from_field(*field);
            auto dst = ChunkFactory::column_from_field(*field);
            auto* source = down_cast<GeoColumn*>(src.get());
            std::vector<uint32_t> runs;
            for (const auto winner : winners) {
                source->append_wkb(Slice(kGeoPointLe));
                source->append_wkb(Slice(winner));
                runs.push_back(2);
            }
            auto aggregator = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
            aggregator->update_aggregate(dst.get());
            aggregator->update_source(src);
            aggregator->aggregate_values(0, runs.size(), runs.data(), false);
            src->reset_column();
            aggregator->finalize();

            auto* result = down_cast<const GeoColumn*>(dst.get());
            EXPECT_EQ(GeoColumnDescriptor{descriptor}, result->descriptor());
            ASSERT_EQ(std::size(winners), result->size());
            for (size_t row = 0; row < std::size(winners); ++row) {
                EXPECT_EQ(winners[row], static_cast<std::string_view>(result->get_wkb(row)));
            }
        }
    }
}

TEST(ColumnAggregator, testGeoReplaceCopiesOnlySelectedRow) {
    struct AllocationProbe final : MemHookAllocator {
        void* checked_alloc(size_t bytes) override {
            largest = std::max(largest, bytes);
            return MemHookAllocator::checked_alloc(bytes);
        }
        size_t largest = 0;
    };

    // A little-endian MULTIPOINT with 256 embedded POINTs.
    std::string large_wkb("\x01\x04\x00\x00\x00\x00\x01\x00\x00", 9);
    for (int i = 0; i < 256; ++i) {
        large_wkb.append(kGeoPointLe);
    }
    constexpr uint32_t rows[] = {64};
    for (const auto& descriptor : kGeoReplaceDescriptors) {
        for (auto method : kGeoReplaceMethods) {
            for (bool mixed : {false, true}) {
                SCOPED_TRACE(descriptor.crs);
                SCOPED_TRACE(method);
                SCOPED_TRACE(mixed);
                auto field = geo_replace_field(descriptor, method, true);
                auto src = ChunkFactory::column_from_field(*field);
                auto dst = ChunkFactory::column_from_field(*field);
                auto* input = down_cast<NullableColumn*>(src.get());
                auto agg = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
                agg->update_aggregate(dst.get());
                append_geo_replace_row(*input, large_wkb);
                constexpr uint32_t one[] = {1};
                agg->update_source(src);
                agg->aggregate_values(0, 1, one, false);
                for (int i = 0; i < 2; ++i) {
                    src->reset_column();
                    append_geo_replace_row(*input, kGeoNull);
                    agg->update_source(src);
                    agg->aggregate_values(0, 1, one, false);
                }
                src->reset_column();
                for (uint32_t i = 1; i < rows[0]; ++i) {
                    append_geo_replace_row(*input, mixed && i % 2 == 0 ? kGeoNull : large_wkb);
                }
                append_geo_replace_row(*input, kGeoPointBe);
                agg->update_source(src);
                AllocationProbe probe;
                {
                    ThreadLocalColumnAllocatorSetter allocator(&probe);
                    agg->aggregate_values(0, 1, rows, false);
                }
                EXPECT_LE(probe.largest, kGeoPointBe.size() * 2);
                src->reset_column();
                agg->finalize();
                expect_geo_replace_rows(*down_cast<NullableColumn*>(dst.get()), descriptor, {kGeoPointBe});
            }
        }
    }
}

TEST(ColumnAggregator, testGeoReplaceIfNotNullSavesEarlierValueAtEndOfSource) {
    const auto& descriptor = kGeoReplaceDescriptors[0];
    auto field = geo_replace_field(descriptor, STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL, true);
    auto src = ChunkFactory::column_from_field(*field);
    auto dst = ChunkFactory::column_from_field(*field);
    auto* input = down_cast<NullableColumn*>(src.get());
    append_geo_replace_row(*input, kGeoPointLe);
    append_geo_replace_row(*input, kGeoNull);
    auto agg = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
    constexpr uint32_t one[] = {1};
    agg->update_aggregate(dst.get());
    agg->update_source(src);
    agg->aggregate_values(0, 1, one, false);
    agg->aggregate_values(1, 1, one, false);
    src->reset_column();
    append_geo_replace_row(*input, kGeoPointBe);
    agg->finalize();
    expect_geo_replace_rows(*down_cast<NullableColumn*>(dst.get()), descriptor, {kGeoPointLe});
}

TEST(ColumnAggregator, testComplexReplaceOwnsSelectedRow) {
    auto nullable_int = [] { return NullableColumn::create(Int32Column::create(), NullColumn::create()); };
    auto array = ArrayColumn::create(nullable_int(), UInt32Column::create());
    array->append_default();
    array->append_datum(DatumArray{int32_t{7}, Datum{}});
    auto map = MapColumn::create(nullable_int(), nullable_int(), UInt32Column::create());
    map->append_default();
    map->append_datum(DatumMap{{int32_t{7}, Datum{}}});
    MutableColumns fields;
    fields.emplace_back(nullable_int());
    fields.emplace_back(nullable_int());
    auto structure = StructColumn::create(std::move(fields), {"id", "value"});
    structure->append_default();
    structure->append_datum(DatumStruct{int32_t{7}, Datum{}});
    auto json = JsonColumn::create();
    json->append(JsonValue::from_int(7));
    json->append(JsonValue::from_null());
    auto flat = JsonColumn::create();
    auto flat_values = nullable_int();
    flat_values->append_datum(int32_t{7});
    flat_values->append_nulls(1);
    MutableColumns flat_fields;
    flat_fields.emplace_back(std::move(flat_values));
    flat->set_flat_columns({"value"}, {TYPE_INT}, std::move(flat_fields));

    const auto int_type = get_type_info(TYPE_INT);
    const std::pair<TypeInfoPtr, const Column*> cases[] = {
            {get_array_type_info(int_type), array.get()},
            {get_map_type_info(int_type, int_type), map.get()},
            {get_struct_type_info({int_type, int_type}), structure.get()},
            {get_type_info(TYPE_JSON), json.get()},
            {get_type_info(TYPE_JSON), flat.get()}};
    constexpr uint32_t groups[] = {1, 1};
    for (const auto& [type, values] : cases) {
        for (auto method : kGeoReplaceMethods) {
            SCOPED_TRACE(values->debug_item(1));
            auto field = std::make_shared<Field>(1, "value", type, method, 0, false, true);
            auto src = NullableColumn::create(values->clone(), NullColumn::create(2, 0));
            auto dst = src->clone_empty();
            auto agg = ColumnAggregatorFactory::create_value_column_aggregator(field).value();
            agg->update_aggregate(dst.get());
            agg->update_source(src);
            agg->aggregate_values(0, 2, groups, false);
            src->reset_column();
            ASSERT_TRUE(src->append_nulls(1));
            agg->update_source(src);
            const bool replace = method == STORAGE_AGGREGATE_REPLACE;
            agg->aggregate_values(0, 1, groups, replace);
            src->reset_column();
            agg->finalize();
            ASSERT_EQ(replace ? 3 : 2, dst->size());
            ColumnPtr plain;
            if (values == flat.get()) {
                const auto* output = down_cast<const NullableColumn*>(dst.get())->data_column().get();
                EXPECT_EQ(!replace, down_cast<const JsonColumn*>(output)->is_flat_json());
                // Appending a plain JSON payload under SQL NULL can degrade an existing flat destination.
                if (replace) {
                    plain = flat->unflatten();
                }
            }
            for (int i = 0; i < 2; ++i) {
                EXPECT_FALSE(dst->is_null(i));
                EXPECT_EQ((plain ? plain.get() : values)->debug_item(i), dst->debug_item(i));
            }
            if (replace) {
                EXPECT_TRUE(dst->is_null(2));
            }
        }
    }
}

} // namespace starrocks
