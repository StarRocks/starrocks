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

#include "column/array_column.h"
#include "column/chunk.h"
#include "column/const_column.h"
#include "column/geo_column.h"
#include "column/map_column.h"
#include "column/struct_column.h"
#include "exprs/cast_expr.h"
#include "exprs/column_ref.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "testutil/column_test_helper.h"
#include "testutil/type_test_helper.h"

namespace starrocks {
namespace {

class GeoNullCastTest : public ::testing::TestWithParam<LogicalType> {
protected:
    TypeDescriptor geo_type() const {
        bool geography = GetParam() == TYPE_GEOGRAPHY;
        return TypeDescriptor::create_geo_type(GetParam(),
                                               {geography ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY,
                                                geography ? GEO_EDGE_ALGORITHM_KARNEY : GEO_EDGE_ALGORITHM_PLANAR,
                                                geography ? "OGC:CRS84" : "EPSG:3857", geography ? 4326 : 3857});
    }

    static auto offsets(std::initializer_list<uint32_t> values) {
        auto result = UInt32Column::create();
        result->append_numbers(values.begin(), values.size() * sizeof(uint32_t));
        return result;
    }

    static void check_offsets(const UInt32Column& column, std::initializer_list<uint32_t> values) {
        auto data = column.get_data();
        EXPECT_TRUE(std::equal(values.begin(), values.end(), data.begin(), data.end()));
    }

    static auto nullable(MutableColumnPtr data, std::initializer_list<uint8_t> flags) {
        auto mask = NullColumn::create();
        mask->append_numbers(flags.begin(), flags.size());
        return NullableColumn::create(std::move(data), std::move(mask));
    }

    static auto nulls(size_t size) {
        auto result = ColumnHelper::create_column(TYPE_BOOLEAN_DESC, true);
        result->append_nulls(size);
        return result;
    }

    static TypeDescriptor struct_type(const TypeDescriptor& field) {
        TypeDescriptor result(TYPE_STRUCT);
        result.children = {field};
        result.field_names = {"g"};
        return result;
    }

    static StatusOr<ColumnPtr> cast(ColumnPtr input, const TypeDescriptor& from, const TypeDescriptor& to,
                                    bool clone = false) {
        ObjectPool pool;
        ASSIGN_OR_RETURN(auto* expr, VectorizedCastExprFactory::create_cast_expr(&pool, from, to, false));
        pool.add(expr);
        expr->add_child(pool.add(new ColumnRef(from, 0)));
        Chunk chunk;
        chunk.append_column(std::move(input), 0);
        return (clone ? Expr::copy(&pool, expr) : expr)->evaluate_checked(nullptr, &chunk);
    }

    static auto struct_with_hidden_boolean() {
        MutableColumns fields;
        fields.emplace_back(nullable(BooleanColumn::create(3, 0), {1, 0, 1}));
        return nullable(StructColumn::create(std::move(fields), std::vector<std::string>{"g"}), {0, 1, 0});
    }

    ColumnPtr identity_values() const {
        // POINT (1 2) in little and big endian, then a little-endian empty GEOMETRYCOLLECTION.
        static constexpr uint8_t little_point[] = {1,    1,    0, 0, 0, 0, 0, 0, 0, 0,   0,
                                                   0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0x40};
        static constexpr uint8_t big_point[] = {0, 0, 0, 0, 1, 0x3f, 0xf0, 0, 0, 0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0, 0, 0};
        static constexpr uint8_t empty[] = {1, 7, 0, 0, 0, 0, 0, 0, 0};
        auto geo = GeoColumn::create(GeoColumnDescriptor{*geo_type().geo_type});
        geo->append_wkb(Slice(little_point, sizeof(little_point)));
        geo->append_wkb(Slice(big_point, sizeof(big_point)));
        geo->append_wkb(Slice(empty, sizeof(empty)));
        geo->append_default();
        return nullable(std::move(geo), {0, 0, 0, 1});
    }

    static void check_identity(const ColumnPtr& expected, const ColumnPtr& actual) {
        ASSERT_EQ(expected->size(), actual->size());
        EXPECT_EQ(expected->is_constant(), actual->is_constant());
        auto* from = down_cast<const GeoColumn*>(ColumnHelper::get_data_column(expected));
        auto* to = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(actual));
        ASSERT_NE(nullptr, to);
        EXPECT_EQ(from->descriptor(), to->descriptor());
        ASSERT_EQ(from->size(), to->size());
        for (size_t i = 0; i < from->size(); ++i) {
            EXPECT_EQ(expected->is_null(i), actual->is_null(i));
            EXPECT_EQ(from->get_wkb(i), to->get_wkb(i));
        }
    }

    void check_geo(const ColumnPtr& column) const {
        ASSERT_TRUE(column->is_nullable());
        auto* data = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(column.get()));
        ASSERT_NE(nullptr, data);
        EXPECT_EQ(*geo_type().geo_type, data->descriptor().type);
        EXPECT_EQ(column->size(), ColumnHelper::count_nulls(column));
    }
};

TEST_P(GeoNullCastTest, ScalarNull) {
    for (auto from : {TYPE_NULL, TYPE_BOOLEAN}) {
        for (size_t size : {0, 1, 3}) {
            auto result = cast(nulls(size), TypeDescriptor(from), geo_type(), true);
            ASSERT_TRUE(result.ok()) << result.status();
            EXPECT_EQ(size, result.value()->size());
            EXPECT_TRUE(result.value()->only_null());
            check_geo(ColumnHelper::unfold_const_column(geo_type(), size, *result));
        }
        auto result = cast(ConstColumn::create(nulls(1), 5), TypeDescriptor(from), geo_type());
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_EQ(5, result.value()->size());
        EXPECT_TRUE(result.value()->only_null());
        check_geo(ColumnHelper::unfold_const_column(geo_type(), 5, *result));
    }
}

TEST_P(GeoNullCastTest, ExchangePreservesColumnAfterNullCast) {
    const auto geo = geo_type();
    for (const auto& target : {geo, array_type(geo), TypeDescriptor::create_map_type(TYPE_INT_DESC, geo),
                               struct_type(geo), array_type(struct_type(array_type(geo)))}) {
        SCOPED_TRACE(target.debug_string());
        auto result = cast(nulls(3), TypeDescriptor(TYPE_NULL), target);
        ASSERT_TRUE(result.ok()) << result.status();
        Chunk chunk;
        chunk.append_column(*result, 0);
        chunk.append_column(ColumnTestHelper::build_column<int32_t>({17, 23, 42}), 1);

        auto wire = serde::ProtobufChunkSerde::serialize(chunk);
        ASSERT_TRUE(wire.ok()) << wire.status();
        // Query exchange gets slot types from the plan and physical column flags from the sender.
        serde::ProtobufChunkMeta meta;
        meta.types = {target, TYPE_INT_DESC};
        meta.slot_id_to_index = chunk.get_slot_id_to_index_map();
        meta.is_nulls.assign(wire->is_nulls().begin(), wire->is_nulls().end());
        meta.is_consts.assign(wire->is_consts().begin(), wire->is_consts().end());
        int64_t consumed = 0;
        auto decoded = serde::ProtobufChunkDeserializer(meta).deserialize(wire->data(), &consumed);
        ASSERT_TRUE(decoded.ok()) << decoded.status();
        EXPECT_EQ(wire->serialized_size(), consumed);
        ASSERT_EQ(3, decoded->num_rows());
        EXPECT_TRUE(decoded->get_column_by_slot_id(0)->only_null());
        const auto& ids = decoded->get_column_by_slot_id(1);
        for (size_t row = 0; row < ids->size(); ++row) {
            EXPECT_EQ(chunk.get_column_by_slot_id(1)->get(row).get_int32(), ids->get(row).get_int32());
        }
    }
}

TEST_P(GeoNullCastTest, ArrayNulls) {
    auto from = array_type(TYPE_BOOLEAN);
    auto to = array_type(geo_type());
    auto input = nullable(ArrayColumn::create(nulls(3), offsets({0, 2, 2, 2, 3})), {0, 0, 1, 0});
    auto result = cast(input, from, to, true);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(4, result.value()->size());
    EXPECT_EQ(1, ColumnHelper::count_nulls(result.value()));
    EXPECT_TRUE(result.value()->is_null(2));
    auto* data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value().get()));
    check_offsets(data->offsets(), {0, 2, 2, 2, 3});
    EXPECT_EQ(3, data->elements_column()->size());
    check_geo(data->elements_column());

    result = cast(ArrayColumn::create(nulls(0), offsets({0, 0})), from, to);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(1, result.value()->size());
    data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value().get()));
    EXPECT_EQ(0, data->elements_column()->size());
    check_geo(data->elements_column());

    auto constant = ConstColumn::create(ArrayColumn::create(nulls(2), offsets({0, 2})), 5);
    result = cast(constant, from, to);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(5, result.value()->size());
    EXPECT_TRUE(result.value()->is_constant());
    data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value().get()));
    check_offsets(data->offsets(), {0, 2});
    check_geo(data->elements_column());

    result = cast(ColumnHelper::create_const_null_column(3), from, to);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(3, result.value()->size());
    EXPECT_TRUE(result.value()->only_null());
    auto materialized = ColumnHelper::unfold_const_column(to, 3, result.value());
    data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(materialized.get()));
    check_geo(data->elements_column());
}

TEST_P(GeoNullCastTest, MapValue) {
    for (auto key : {TYPE_TINYINT, TYPE_INT}) {
        TypeDescriptor from(TYPE_MAP);
        from.children = {TypeDescriptor(key), TYPE_BOOLEAN_DESC};
        TypeDescriptor to(TYPE_MAP);
        to.children = {TYPE_INT_DESC, geo_type()};
        auto keys = key == TYPE_INT ? ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3})
                                    : ColumnTestHelper::build_nullable_column<int8_t>({1, 2, 3});
        auto input = nullable(MapColumn::create(std::move(keys), nulls(3), offsets({0, 2, 2, 2, 3})), {0, 0, 1, 0});
        auto result = cast(input, from, to);
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_EQ(4, result.value()->size());
        EXPECT_EQ(1, ColumnHelper::count_nulls(result.value()));
        EXPECT_TRUE(result.value()->is_null(2));
        auto* data = down_cast<const MapColumn*>(ColumnHelper::get_data_column(result.value().get()));
        check_offsets(data->offsets(), {0, 2, 2, 2, 3});
        EXPECT_EQ(3, data->values_column()->size());
        check_geo(data->values_column());
    }
}

TEST_P(GeoNullCastTest, StructField) {
    MutableColumns fields;
    fields.emplace_back(nulls(3));
    auto input = nullable(StructColumn::create(std::move(fields), std::vector<std::string>{"g"}), {0, 1, 0});
    auto result = cast(input, struct_type(TYPE_BOOLEAN_DESC), struct_type(geo_type()));
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(3, result.value()->size());
    EXPECT_TRUE(result.value()->is_null(1));
    auto* data = down_cast<const StructColumn*>(ColumnHelper::get_data_column(result.value().get()));
    EXPECT_EQ(std::vector<std::string>{"g"}, data->field_names());
    check_geo(data->fields()[0]);
}

TEST_P(GeoNullCastTest, NestedArrayStructArray) {
    MutableColumns fields;
    fields.emplace_back(nullable(ArrayColumn::create(nulls(3), offsets({0, 0, 1, 3})), {0, 1, 0}));
    auto structs = nullable(StructColumn::create(std::move(fields), std::vector<std::string>{"g"}), {0, 0, 1});
    auto input = ArrayColumn::create(std::move(structs), offsets({0, 2, 3}));
    auto result = cast(input, array_type(struct_type(array_type(TYPE_BOOLEAN))),
                       array_type(struct_type(array_type(geo_type()))), true);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(2, result.value()->size());
    auto* outer = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value().get()));
    check_offsets(outer->offsets(), {0, 2, 3});
    EXPECT_TRUE(outer->elements_column()->is_null(2));
    auto* structure = down_cast<const StructColumn*>(ColumnHelper::get_data_column(outer->elements_column().get()));
    EXPECT_TRUE(structure->fields()[0]->is_null(1));
    auto* inner = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(structure->fields()[0].get()));
    check_offsets(inner->offsets(), {0, 0, 1, 3});
    check_geo(inner->elements_column());
}

TEST_P(GeoNullCastTest, NullStructWithHiddenBoolean) {
    auto result = cast(struct_with_hidden_boolean(), struct_type(TYPE_BOOLEAN_DESC), struct_type(geo_type()));
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(3, result.value()->size());
    EXPECT_EQ(1, ColumnHelper::count_nulls(result.value()));
    EXPECT_TRUE(result.value()->is_null(1));
    auto* data = down_cast<const StructColumn*>(ColumnHelper::get_data_column(result.value().get()));
    check_geo(data->fields()[0]);
}

TEST_P(GeoNullCastTest, ArrayWithNullStructElement) {
    auto input = ArrayColumn::create(struct_with_hidden_boolean(), offsets({0, 2, 3}));
    auto result = cast(input, array_type(struct_type(TYPE_BOOLEAN_DESC)), array_type(struct_type(geo_type())));
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(2, result.value()->size());
    auto* array = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value().get()));
    check_offsets(array->offsets(), {0, 2, 3});
    EXPECT_EQ(1, ColumnHelper::count_nulls(array->elements_column()));
    EXPECT_TRUE(array->elements_column()->is_null(1));
    auto* data = down_cast<const StructColumn*>(ColumnHelper::get_data_column(array->elements_column().get()));
    check_geo(data->fields()[0]);
}

TEST_P(GeoNullCastTest, IdentityScalar) {
    auto type = geo_type();
    auto varying = identity_values();
    for (size_t row : {0, 1, 2, 3}) {
        auto value = varying->clone_empty();
        value->append(*varying, row, 1);
        auto input = ConstColumn::create(std::move(value), 4);
        auto result = cast(input, type, type, true);
        ASSERT_TRUE(result.ok()) << result.status();
        check_identity(input, result.value());
    }
    auto result = cast(varying, type, type);
    ASSERT_TRUE(result.ok()) << result.status();
    check_identity(varying, result.value());
}

TEST_P(GeoNullCastTest, IdentityArrayAndMapWithWiderKey) {
    auto values = identity_values();
    auto array = array_type(geo_type());
    auto constant = ConstColumn::create(ArrayColumn::create(values, offsets({0, 4})), 3);
    auto result = cast(constant, array, array, true);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result.value()->is_constant());
    EXPECT_EQ(3, result.value()->size());
    auto* array_data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value()));
    check_identity(values, array_data->elements_column());

    auto from = TypeDescriptor::create_map_type(TYPE_INT_DESC, geo_type());
    auto to = TypeDescriptor::create_map_type(TYPE_BIGINT_DESC, geo_type());
    auto keys = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3, 4});
    auto maps = MapColumn::create(std::move(keys), values, offsets({0, 2, 2, 4}));
    result = cast(ArrayColumn::create(NullableColumn::wrap_if_necessary(std::move(maps)), offsets({0, 2, 3})),
                  array_type(from), array_type(to));
    ASSERT_TRUE(result.ok()) << result.status();
    array_data = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.value()));
    check_offsets(array_data->offsets(), {0, 2, 3});
    auto* map = down_cast<const MapColumn*>(ColumnHelper::get_data_column(array_data->elements_column()));
    check_offsets(map->offsets(), {0, 2, 2, 4});
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(i + 1, map->keys_column()->get(i).get_int64());
    }
    check_identity(values, map->values_column());
}

TEST_P(GeoNullCastTest, IdentityStruct) {
    auto values = identity_values();
    auto type = struct_type(geo_type());
    MutableColumns fields;
    fields.emplace_back(Column::mutate(ColumnPtr(values)));
    auto input = nullable(StructColumn::create(std::move(fields), std::vector<std::string>{"g"}), {0, 1, 0, 0});
    auto result = cast(input, type, type);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result.value()->is_null(1));
    auto* data = down_cast<const StructColumn*>(ColumnHelper::get_data_column(result.value()));
    check_identity(values, data->fields()[0]);

    auto row = input->clone_empty();
    row->append(*input, 0, 1);
    auto* expected = down_cast<const StructColumn*>(ColumnHelper::get_data_column(row.get()));
    auto expected_field = expected->fields()[0];
    result = cast(ConstColumn::create(std::move(row), 4), type, type);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result.value()->is_constant());
    EXPECT_EQ(4, result.value()->size());
    data = down_cast<const StructColumn*>(ColumnHelper::get_data_column(result.value()));
    check_identity(expected_field, data->fields()[0]);
}

TEST_P(GeoNullCastTest, IdentityRequiresMatchingDescriptor) {
    const auto from = geo_type();
    auto other = from;
    other.geo_type->srid.reset();
    for (const auto& types : {std::pair{from, other}, std::pair{array_type(from), array_type(other)},
                              std::pair{struct_type(from), struct_type(other)},
                              std::pair{TypeDescriptor::create_map_type(TYPE_INT_DESC, from),
                                        TypeDescriptor::create_map_type(TYPE_BIGINT_DESC, other)}}) {
        ObjectPool pool;
        auto expr = VectorizedCastExprFactory::create_cast_expr(&pool, types.first, types.second, false);
        ASSERT_FALSE(expr.ok());
        EXPECT_TRUE(expr.status().is_not_supported());
        EXPECT_NE(std::string::npos, expr.status().to_string().find("requires identical descriptors"));
    }
}

INSTANTIATE_TEST_SUITE_P(NativeGeo, GeoNullCastTest, ::testing::Values(TYPE_GEOGRAPHY, TYPE_GEOMETRY));

} // namespace
} // namespace starrocks
