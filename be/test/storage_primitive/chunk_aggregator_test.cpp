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

#include "storage_primitive/chunk_aggregator.h"

#include <gtest/gtest.h>

#include <memory>
#include <string_view>
#include <vector>

#include "base/testutil/assert.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "storage_primitive/column_aggregate_func.h"
#include "types/geo_type_info.h"
#include "types/type_descriptor.h"

namespace starrocks {

TEST(ChunkAggregatorTest, testNoneAggregator) {
    FieldPtr key = std::make_shared<Field>(1, "key", LogicalType::TYPE_INT, false);
    key->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_NONE);
    key->set_is_key(true);

    FieldPtr value = std::make_shared<Field>(1, "value", LogicalType::TYPE_INT, false);
    value->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_SUM);
    value->set_is_key(false);

    Fields fields;
    fields.emplace_back(key);
    fields.emplace_back(value);

    SchemaPtr schema = std::make_shared<Schema>(fields);

    ChunkAggregator aggregator(schema.get(), 1024, 0.9);
    ASSERT_OK(aggregator.prepare());

    ASSERT_EQ(true, aggregator.source_exhausted());

    auto k_col = Int32Column::create();
    auto v_col = Int32Column::create();

    for (int i = 0; i < 1024; ++i) {
        k_col->append(1);
        v_col->append(1);
    }

    Columns cols({std::move(k_col), std::move(v_col)});

    ChunkPtr chunk = std::make_shared<Chunk>(std::move(cols), schema);

    aggregator.update_source(chunk);
    ASSERT_EQ(true, aggregator.is_do_aggregate());

    ASSERT_EQ(false, aggregator.source_exhausted());

    aggregator.aggregate();

    ASSERT_EQ(true, aggregator.source_exhausted());

    ASSERT_EQ(true, aggregator.has_aggregate_data());
    ASSERT_EQ(false, aggregator.is_finish());

    auto ck = aggregator.aggregate_result();

    ASSERT_EQ(1, ck->num_rows());

    auto r_col = down_cast<const Int32Column*>(ck->get_column_raw_ptr_by_index(1));

    ASSERT_EQ(1024, r_col->get_data()[0]);

    ASSERT_EQ(false, aggregator.is_finish());
}

TEST(ChunkAggregatorTest, testVarbinaryKey) {
    FieldPtr key = std::make_shared<Field>(1, "key", LogicalType::TYPE_VARBINARY, false);
    key->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_NONE);
    key->set_is_key(true);

    FieldPtr value = std::make_shared<Field>(2, "value", LogicalType::TYPE_INT, false);
    value->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_SUM);
    value->set_is_key(false);

    SchemaPtr schema = std::make_shared<Schema>(Fields{key, value});
    ChunkAggregator aggregator(schema.get(), 1024, 0);
    ASSERT_OK(aggregator.prepare());

    auto k_col = BinaryColumn::create();
    auto v_col = Int32Column::create();
    const std::vector<Slice> keys{Slice("", 0), Slice("\x01", 1), Slice("\x01", 1), Slice("\x01\x00", 2)};
    for (const Slice& k : keys) {
        k_col->append(k);
        v_col->append(1);
    }
    ChunkPtr chunk = std::make_shared<Chunk>(Columns({std::move(k_col), std::move(v_col)}), schema);
    aggregator.update_source(chunk);
    ASSERT_TRUE(aggregator.is_do_aggregate());
    aggregator.aggregate();

    auto result = aggregator.aggregate_result();
    ASSERT_EQ(3, result->num_rows());
    EXPECT_EQ(Slice("", 0), result->get_column_by_index(0)->get(0).get_slice());
    EXPECT_EQ(Slice("\x01", 1), result->get_column_by_index(0)->get(1).get_slice());
    EXPECT_EQ(Slice("\x01\x00", 2), result->get_column_by_index(0)->get(2).get_slice());
    EXPECT_EQ(1, result->get_column_by_index(1)->get(0).get_int32());
    EXPECT_EQ(2, result->get_column_by_index(1)->get(1).get_int32());
    EXPECT_EQ(1, result->get_column_by_index(1)->get(2).get_int32());
}

TEST(ChunkAggregatorTest, testNonKeyColumnsByMask) {
    FieldPtr value = std::make_shared<Field>(1, "value", LogicalType::TYPE_INT, false);
    value->set_aggregate_method(StorageAggregateType::STORAGE_AGGREGATE_SUM);
    value->set_is_key(false);

    Fields fields;
    fields.emplace_back(value);

    SchemaPtr schema = std::make_shared<Schema>(fields);

    ChunkAggregator aggregator(schema.get(), 1024, 0, true, false);
    ASSERT_OK(aggregator.prepare());
    ASSERT_EQ(true, aggregator.source_exhausted());

    auto v_col = Int32Column::create();
    std::vector<RowSourceMask> source_masks;
    for (int i = 0; i < 1024; ++i) {
        v_col->append(1);
        if (i % 2 == 0) {
            source_masks.emplace_back(RowSourceMask{0, false});
        } else {
            source_masks.emplace_back(RowSourceMask{0, true});
        }
    }
    Columns cols{std::move(v_col)};
    ChunkPtr chunk = std::make_shared<Chunk>(std::move(cols), schema);

    aggregator.update_source(chunk, &source_masks);
    ASSERT_EQ(true, aggregator.is_do_aggregate());
    ASSERT_EQ(false, aggregator.source_exhausted());

    aggregator.aggregate();

    ASSERT_EQ(true, aggregator.source_exhausted());
    ASSERT_EQ(true, aggregator.has_aggregate_data());
    ASSERT_EQ(false, aggregator.is_finish());
    ASSERT_EQ(512, aggregator._aggregate_rows);

    auto ck = aggregator.aggregate_result();
    ASSERT_EQ(512, ck->num_rows());
    auto r_col = down_cast<const Int32Column*>(ck->get_column_raw_ptr_by_index(0));
    for (size_t i = 0; i < ck->num_rows(); ++i) {
        ASSERT_EQ(2, r_col->get_data()[i]);
    }

    ASSERT_EQ(false, aggregator.is_finish());
}

TEST(ChunkAggregatorTest, testGeoReplaceAtChunkBoundaries) {
    const GeoTypeDescriptor descriptor{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY",
                                       std::nullopt};
    auto key = std::make_shared<Field>(0, "key", TYPE_INT, false);
    key->set_is_key(true);
    auto info = get_geo_type_info(TypeDescriptor::create_geo_type(TYPE_GEOMETRY, descriptor));
    auto value = std::make_shared<Field>(1, "value", info.value(), true);
    const Slice point("\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40", 21);
    const Slice empty("\x00\x00\x00\x00\x02\x00\x00\x00\x00", 9);
    for (auto method : {STORAGE_AGGREGATE_REPLACE, STORAGE_AGGREGATE_REPLACE_IF_NOT_NULL}) {
        value->set_aggregate_method(method);
        const Schema schema(Fields{key, value});
        auto agg = ChunkAggregator::create(&schema, 2, 0).value();
        ChunkPtr src = ChunkFactory::new_chunk(schema, 3);
        auto append = [&](int key_value, Slice wkb) {
            down_cast<Int32Column*>(src->get_column_raw_ptr_by_index(0))->append(key_value);
            auto* col = down_cast<NullableColumn*>(src->get_column_raw_ptr_by_index(1));
            if (wkb.empty()) {
                col->append_nulls(1);
            } else {
                down_cast<GeoColumn*>(col->data_column_raw_ptr())->append_wkb(wkb);
                col->null_column_data().push_back(0);
            }
        };
        append(1, point);
        agg->update_source(src);
        agg->aggregate();
        src->reset();
        append(1, {});
        agg->update_source(src);
        agg->aggregate();
        src->reset();
        append(1, {});
        append(2, empty);
        append(3, point);
        agg->update_source(src);
        agg->aggregate();
        ASSERT_FALSE(agg->source_exhausted());
        auto result = agg->aggregate_result();
        const auto* col = down_cast<const NullableColumn*>(result->get_column_raw_ptr_by_index(1));
        const auto* data = down_cast<const GeoColumn*>(col->data_column_raw_ptr());
        ASSERT_EQ(2, col->size());
        EXPECT_EQ(GeoColumnDescriptor{descriptor}, data->descriptor());
        ASSERT_EQ(method == STORAGE_AGGREGATE_REPLACE, col->is_null(0));
        if (!col->is_null(0)) {
            EXPECT_EQ(static_cast<std::string_view>(point), static_cast<std::string_view>(data->get_wkb(0)));
        }
        EXPECT_FALSE(col->is_null(1));
        EXPECT_EQ(static_cast<std::string_view>(empty), static_cast<std::string_view>(data->get_wkb(1)));

        agg->aggregate_reset();
        agg->aggregate();
        ASSERT_TRUE(agg->source_exhausted());
        src->reset();
        src.reset();
        auto last = agg->aggregate_result();
        ASSERT_EQ(1, last->num_rows());
        const auto* last_col = down_cast<const NullableColumn*>(last->get_column_raw_ptr_by_index(1));
        EXPECT_FALSE(last_col->is_null(0));
        const auto* last_data = down_cast<const GeoColumn*>(last_col->data_column_raw_ptr());
        EXPECT_EQ(static_cast<std::string_view>(point), static_cast<std::string_view>(last_data->get_wkb(0)));
    }
}

} // namespace starrocks
