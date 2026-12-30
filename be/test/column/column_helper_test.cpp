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

#include "column/column_helper.h"

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/adaptive_nullable_column.h"
#include "column/array_column.h"
#include "column/column_builder.h"
#include "column/geo_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "common/config_cow_fwd.h"
#include "gtest/gtest.h"
#include "gutil/casts.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

class ColumnHelperTest : public testing::Test {
public:
    void SetUp() override {}
    void TearDown() override {}

protected:
    static TypeDescriptor geo_type(LogicalType primitive) {
        const bool geography = primitive == TYPE_GEOGRAPHY;
        return TypeDescriptor::create_geo_type(
                primitive, GeoTypeDescriptor{geography ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY,
                                             geography ? GEO_EDGE_ALGORITHM_KARNEY : GEO_EDGE_ALGORITHM_PLANAR,
                                             "custom:geo-crs", 4326});
    }

    MutableColumnPtr create_column() {
        ColumnBuilder<TYPE_VARCHAR> builder(1);
        builder.append(Slice("v1"));
        return builder.build(false);
    }

    MutableColumnPtr create_nullable_column() {
        ColumnBuilder<TYPE_VARCHAR> builder(1);
        builder.append(Slice("v1"), true);
        return builder.build(false);
    }

    MutableColumnPtr create_const_column() {
        ColumnBuilder<TYPE_VARCHAR> builder(1);
        builder.append(Slice("v1"));
        return builder.build(true);
    }

    MutableColumnPtr create_only_null_column() {
        ColumnBuilder<TYPE_VARCHAR> builder(1);
        builder.append_null();
        return builder.build(true);
    }
};

// release_nullable_column() hands over the builder's own columns, while build_nullable_column() copies them when
// enable_cow_optimization is off.
TEST_F(ColumnHelperTest, ColumnBuilderReleaseNullableColumnDoesNotCopy) {
    const bool saved = config::enable_cow_optimization;
    DeferOp restore([saved] { config::enable_cow_optimization = saved; });
    config::enable_cow_optimization = false;

    ColumnBuilder<TYPE_VARCHAR> builder(2);
    builder.append(Slice("v1"));
    builder.append_null();
    const auto* data = builder.data_column_raw_ptr();
    const auto* nulls = builder.null_column_raw_ptr();
    auto released = std::move(builder).release_nullable_column();
    ASSERT_TRUE(released->is_nullable());
    const auto* nullable = down_cast<const NullableColumn*>(released.get());
    EXPECT_EQ(data, nullable->data_column().get());
    EXPECT_EQ(nulls, nullable->null_column().get());
    ASSERT_EQ(2, released->size());
    EXPECT_EQ("v1", released->get(0).get_slice().to_string());
    EXPECT_TRUE(released->is_null(1));
    EXPECT_TRUE(released->has_null());

    ColumnBuilder<TYPE_VARCHAR> copied(1);
    copied.append(Slice("v2"));
    const auto* copied_data = copied.data_column_raw_ptr();
    auto built = copied.build_nullable_column();
    const auto* built_nullable = down_cast<const NullableColumn*>(built.get());
    EXPECT_NE(copied_data, built_nullable->data_column().get());
    EXPECT_EQ("v2", built->get(0).get_slice().to_string());
    EXPECT_FALSE(built->has_null());
}

// release(is_const) returns what build(is_const) does, but hands over the builder's own columns.
TEST_F(ColumnHelperTest, ColumnBuilderReleaseDoesNotCopy) {
    const bool saved = config::enable_cow_optimization;
    DeferOp restore([saved] { config::enable_cow_optimization = saved; });
    config::enable_cow_optimization = false;

    {
        // No NULL: the data column itself.
        ColumnBuilder<TYPE_VARCHAR> builder(2);
        builder.append(Slice("v1"));
        builder.append(Slice("v2"));
        const Column* data = builder.data_column_raw_ptr();
        auto released = std::move(builder).release(false);
        EXPECT_EQ(data, released.get());
        EXPECT_FALSE(released->is_nullable());
        ASSERT_EQ(2, released->size());
        EXPECT_EQ("v1", released->get(0).get_slice().to_string());
        EXPECT_EQ("v2", released->get(1).get_slice().to_string());
    }
    {
        // With a NULL: both columns, in a NullableColumn.
        ColumnBuilder<TYPE_VARCHAR> builder(2);
        builder.append(Slice("v1"));
        builder.append_null();
        const Column* data = builder.data_column_raw_ptr();
        const Column* nulls = builder.null_column_raw_ptr();
        auto released = std::move(builder).release(false);
        ASSERT_TRUE(released->is_nullable());
        const auto* nullable = down_cast<const NullableColumn*>(released.get());
        EXPECT_EQ(data, nullable->data_column().get());
        EXPECT_EQ(nulls, nullable->null_column().get());
        ASSERT_EQ(2, released->size());
        EXPECT_FALSE(released->is_null(0));
        EXPECT_TRUE(released->is_null(1));
        EXPECT_TRUE(released->has_null());
    }
    {
        // Constant: the data column, in a ConstColumn.
        ColumnBuilder<TYPE_VARCHAR> builder(1);
        builder.append(Slice("v1"));
        const Column* data = builder.data_column_raw_ptr();
        auto released = std::move(builder).release(true);
        ASSERT_TRUE(released->is_constant());
        EXPECT_FALSE(released->only_null());
        EXPECT_EQ(data, down_cast<const ConstColumn*>(released.get())->data_column().get());
        ASSERT_EQ(1, released->size());
        EXPECT_EQ("v1", released->get(0).get_slice().to_string());
    }
    {
        // Constant NULL.
        ColumnBuilder<TYPE_VARCHAR> builder(1);
        builder.append_null();
        auto released = std::move(builder).release(true);
        ASSERT_TRUE(released->is_constant());
        EXPECT_TRUE(released->only_null());
        EXPECT_EQ(1, released->size());
    }
    {
        // Empty.
        ColumnBuilder<TYPE_VARCHAR> builder(0);
        auto released = std::move(builder).release(false);
        EXPECT_FALSE(released->is_nullable());
        EXPECT_EQ(0, released->size());
    }
}

// A const column may report size 1 for a chunk of N rows; the row count comes from a non-const column (RB-1379).
TEST_F(ColumnHelperTest, num_packed_rows_with_size_one_const) {
    auto const_data = Int32Column::create();
    const_data->append(7);
    ColumnPtr const_column = ConstColumn::create(std::move(const_data), 1);
    auto vector_data = Int32Column::create();
    for (int32_t v : {1, 2, 3, 4}) {
        vector_data->append(v);
    }
    ColumnPtr vector_column = std::move(vector_data);

    auto [all_const, num_rows] = ColumnHelper::num_packed_rows(Columns{const_column, vector_column});
    ASSERT_FALSE(all_const);
    ASSERT_EQ(4, num_rows);

    std::tie(all_const, num_rows) = ColumnHelper::num_packed_rows(Columns{vector_column, const_column});
    ASSERT_FALSE(all_const);
    ASSERT_EQ(4, num_rows);

    std::tie(all_const, num_rows) = ColumnHelper::num_packed_rows(Columns{const_column, const_column});
    ASSERT_TRUE(all_const);
    ASSERT_EQ(1, num_rows);
}

TEST_F(ColumnHelperTest, mark_binary_columns_skips_const_null) {
    const auto binary_type = TYPE_VARBINARY_DESC;
    for (const auto& type : {binary_type, TypeDescriptor::create_array_type(binary_type)}) {
        ColumnPtr column = ColumnHelper::create_const_null_column(1);
        ColumnHelper::mark_binary_columns(column, type);
        EXPECT_TRUE(column->only_null());
        EXPECT_TRUE(column->is_null(0));
        EXPECT_EQ(1, column->size());
    }
}

TEST_F(ColumnHelperTest, cast_to_nullable_column) {
    auto col = ColumnHelper::cast_to_nullable_column(create_column());
    ASSERT_TRUE(col->is_nullable());
    ASSERT_FALSE(col->is_constant());

    col = ColumnHelper::cast_to_nullable_column(create_nullable_column());
    ASSERT_TRUE(col->is_nullable());
    ASSERT_FALSE(col->is_constant());
}

TEST_F(ColumnHelperTest, align_return_type) {
    auto nullable_column = create_nullable_column();
    auto not_null_column = create_column();
    auto col_size = not_null_column->size();
    nullable_column->append(
            *ColumnHelper::align_return_type(std::move(not_null_column), TYPE_VARCHAR_DESC, col_size, true));
    ASSERT_TRUE(nullable_column->is_nullable());
    ASSERT_FALSE(nullable_column->is_constant());
}

TEST_F(ColumnHelperTest, materialize_const_column) {
    // A NULL literal is a Nullable(Int8) column; materializing it must give an all-NULL column of the given type.
    auto null_col =
            ColumnHelper::materialize_const_column(TYPE_VARCHAR_DESC, 3, ColumnHelper::create_const_null_column(1));
    ASSERT_FALSE(null_col->is_constant());
    ASSERT_FALSE(null_col->only_null());
    ASSERT_EQ(3, null_col->size());
    ASSERT_TRUE(down_cast<const NullableColumn*>(null_col.get())->data_column()->is_binary());
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(null_col->is_null(i));
    }

    // A non-NULL constant is duplicated, and a shared reference to it is left untouched.
    auto inner = Int32Column::create();
    inner->append(7);
    ColumnPtr const_col = ConstColumn::create(std::move(inner), 1);
    ColumnPtr shared = const_col;
    auto col = ColumnHelper::materialize_const_column(TYPE_INT_DESC, 3, std::move(const_col));
    ASSERT_FALSE(col->is_constant());
    ASSERT_EQ(3, col->size());
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_EQ(7, col->get(i).get_int32());
    }
    ASSERT_EQ(1, shared->size());
    ASSERT_EQ(1, down_cast<const ConstColumn*>(shared.get())->data_column()->size());

    // A shared non-constant column is copied on write: the result keeps the contents, and the other owner is untouched.
    const Column* plain_addr = col.get();
    ColumnPtr plain = col;
    auto copied = ColumnHelper::materialize_const_column(TYPE_INT_DESC, 3, std::move(col));
    ASSERT_NE(plain_addr, copied.get());
    ASSERT_EQ(plain_addr, plain.get());
    ASSERT_EQ(3, copied->size());
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_EQ(7, copied->get(i).get_int32());
        ASSERT_EQ(7, plain->get(i).get_int32());
    }

    // A non-constant column owned only by the caller is returned as is.
    ASSERT_EQ(plain_addr, ColumnHelper::materialize_const_column(TYPE_INT_DESC, 3, std::move(plain)).get());
}

TEST_F(ColumnHelperTest, get_data_column_by_type) {
    auto column = create_nullable_column();
    const auto* data_column = ColumnHelper::get_data_column_by_type<TYPE_VARCHAR>(column.get());
    ASSERT_TRUE(data_column->is_binary());

    column = create_column();
    data_column = ColumnHelper::get_data_column_by_type<TYPE_VARCHAR>(column.get());
    ASSERT_TRUE(data_column->is_binary());

    column = create_const_column();
    data_column = ColumnHelper::get_data_column_by_type<TYPE_VARCHAR>(column.get());
    ASSERT_TRUE(data_column->is_binary());
}

TEST_F(ColumnHelperTest, get_null_column) {
    auto column = create_nullable_column();
    const auto* null_column = ColumnHelper::get_null_column(column.get());
    ASSERT_EQ(null_column->get_name(), "integral-1");

    column = create_column();
    null_column = ColumnHelper::get_null_column(column.get());
    ASSERT_TRUE(null_column == nullptr);

    column = create_const_column();
    null_column = ColumnHelper::get_null_column(column.get());
    ASSERT_EQ(null_column->get_name(), "integral-1");
}

// GetContainer::get_data
TEST_F(ColumnHelperTest, get_container_fixed_length) {
    auto col = ColumnTestHelper::build_column<int32_t>({1, 2, 3});
    auto data = GetContainer<TYPE_INT>::get_data(col.get());
    ASSERT_EQ(data.size(), 3);
    EXPECT_EQ(data[0], 1);
    EXPECT_EQ(data[1], 2);
    EXPECT_EQ(data[2], 3);
}

TEST_F(ColumnHelperTest, get_container_varchar) {
    auto col = ColumnTestHelper::build_column<Slice>({"hello", "world"});
    auto data = GetContainer<TYPE_VARCHAR>::get_data(col.get());
    ASSERT_EQ(data.size(), 2);
    EXPECT_EQ(data[0].to_string(), "hello");
    EXPECT_EQ(data[1].to_string(), "world");
}

// GetContainer::get_data(column, row)
TEST_F(ColumnHelperTest, get_container_get_data_with_row_fixed_length) {
    auto col = ColumnTestHelper::build_column<int32_t>({10, 20, 30});
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(col.get(), 0), 10);
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(col.get(), 1), 20);
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(col.get(), 2), 30);
}

TEST_F(ColumnHelperTest, get_container_get_data_with_row_const_column) {
    // ConstColumn: is_constant() == true, index is always 0
    auto inner = ColumnTestHelper::build_column<int32_t>({42});
    auto const_col = ConstColumn::create(std::move(inner), 5);
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(const_col.get(), 0), 42);
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(const_col.get(), 3), 42);
}

TEST_F(ColumnHelperTest, get_container_get_data_with_row_nullable) {
    // NullableColumn: get_data_column unwraps it, row index used as-is
    auto col = ColumnTestHelper::build_nullable_column<int32_t>({10, 20, 30});
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(col.get(), 0), 10);
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(col.get(), 1), 20);
    EXPECT_EQ(GetContainer<TYPE_INT>::get_data(col.get(), 2), 30);
}

TEST_F(ColumnHelperTest, get_data_column_from_const_nullable_column) {
    auto data_column = ColumnTestHelper::build_column<Slice>({"v1"});
    auto null_column = NullColumn::create();
    null_column->append(0);
    ColumnPtr nullable_column = NullableColumn::create(std::move(data_column), std::move(null_column));
    ColumnPtr const_nullable_column = ConstColumn::create(nullable_column, 4);

    const Column* const_data = ColumnHelper::get_data_column(const_nullable_column.get());
    ASSERT_FALSE(const_data->is_nullable());
    ASSERT_FALSE(const_data->is_constant());
    ASSERT_TRUE(const_data->is_binary());

    const auto* typed_data = ColumnHelper::get_data_column_by_type<TYPE_VARCHAR>(const_nullable_column.get());
    ASSERT_TRUE(typed_data->is_binary());
    ASSERT_EQ(typed_data->get_slice(0).to_string(), "v1");
}

// ColumnHelper::append_column_value
TEST_F(ColumnHelperTest, append_column_value_int32) {
    auto col = Int32Column::create();
    ColumnHelper::append_column_value<TYPE_INT>(col.get(), 42);
    ColumnHelper::append_column_value<TYPE_INT>(col.get(), 99);
    EXPECT_EQ(col->debug_string(), "[42, 99]");
}

TEST_F(ColumnHelperTest, append_column_value_varchar) {
    auto col = BinaryColumn::create();
    ColumnHelper::append_column_value<TYPE_VARCHAR>(col.get(), Slice("hello"));
    ColumnHelper::append_column_value<TYPE_VARCHAR>(col.get(), Slice("world"));
    EXPECT_EQ(col->debug_string(), "['hello', 'world']");
}

TEST_F(ColumnHelperTest, append_column_value_varbinary) {
    auto col = BinaryColumn::create();
    ColumnHelper::append_column_value<TYPE_VARBINARY>(col.get(), Slice("foo"));
    ColumnHelper::append_column_value<TYPE_VARBINARY>(col.get(), Slice("bar"));
    EXPECT_EQ(col->debug_string(), "['foo', 'bar']");
}

// ColumnHelper::build_slices
TEST_F(ColumnHelperTest, build_slices_binary_column) {
    auto col = ColumnTestHelper::build_column<Slice>({"foo", "bar", "baz"});

    Buffer<Slice> slices;
    ColumnHelper::build_slices(col.get(), slices);
    ASSERT_EQ(slices.size(), 3);
    EXPECT_EQ(slices[0].to_string(), "foo");
    EXPECT_EQ(slices[1].to_string(), "bar");
    EXPECT_EQ(slices[2].to_string(), "baz");
}

TEST_F(ColumnHelperTest, build_slices_nullable_column) {
    auto nullable = ColumnTestHelper::build_nullable_column<Slice>({"a", "bb"});

    Buffer<Slice> slices;
    ColumnHelper::build_slices(nullable.get(), slices);
    ASSERT_EQ(slices.size(), 2);
    EXPECT_EQ(slices[0].to_string(), "a");
    EXPECT_EQ(slices[1].to_string(), "bb");
}

TEST_F(ColumnHelperTest, build_slices_const_column) {
    auto inner = ColumnTestHelper::build_column<Slice>({"const"});
    ColumnPtr const_col = ConstColumn::create(std::move(inner), 3);

    Buffer<Slice> slices;
    ColumnHelper::build_slices(const_col.get(), slices);
    ASSERT_EQ(slices.size(), 1);
    EXPECT_EQ(slices[0].to_string(), "const");
}

// GetStorageContainer::get_data
TEST_F(ColumnHelperTest, get_storage_container_fixed_length) {
    auto col = ColumnTestHelper::build_column<int32_t>({1, 2, 3});
    auto data = GetStorageContainer<TYPE_INT>::get_data(col.get());
    ASSERT_EQ(data.size(), 3);
    EXPECT_EQ(data[0], 1);
    EXPECT_EQ(data[1], 2);
    EXPECT_EQ(data[2], 3);
}

TEST_F(ColumnHelperTest, get_storage_container_nullable) {
    auto col = ColumnTestHelper::build_nullable_column<int32_t>({10, 20, 30});
    auto data = GetStorageContainer<TYPE_INT>::get_data(col.get());
    ASSERT_EQ(data.size(), 3);
    EXPECT_EQ(data[0], 10);
    EXPECT_EQ(data[1], 20);
    EXPECT_EQ(data[2], 30);
}

TEST_F(ColumnHelperTest, get_storage_container_const_column) {
    auto inner = ColumnTestHelper::build_column<int32_t>({42});
    auto const_col = ConstColumn::create(std::move(inner), 3);
    auto data = GetStorageContainer<TYPE_INT>::get_data(const_col.get());
    ASSERT_EQ(data.size(), 1);
    EXPECT_EQ(data[0], 42);
}

TEST_F(ColumnHelperTest, get_storage_container_varchar) {
    auto col = ColumnTestHelper::build_column<Slice>({"hello", "world"});
    auto data = GetStorageContainer<TYPE_VARCHAR>::get_data(col.get());
    ASSERT_EQ(data.size(), 2);
    EXPECT_EQ(data[0].to_string(), "hello");
    EXPECT_EQ(data[1].to_string(), "world");
}

TEST_F(ColumnHelperTest, get_storage_container_nullable_varchar) {
    auto col = ColumnTestHelper::build_nullable_column<Slice>({"foo", "bar"});
    auto data = GetStorageContainer<TYPE_VARCHAR>::get_data(col.get());
    ASSERT_EQ(data.size(), 2);
    EXPECT_EQ(data[0].to_string(), "foo");
    EXPECT_EQ(data[1].to_string(), "bar");
}

TEST_F(ColumnHelperTest, get_storage_container_mutable_column_ptr) {
    auto col = ColumnTestHelper::build_column<int32_t>({5, 6, 7});
    MutableColumnPtr mutable_col = std::move(col);
    auto data = GetStorageContainer<TYPE_INT>::get_data(mutable_col);
    ASSERT_EQ(data.size(), 3);
    EXPECT_EQ(data[0], 5);
    EXPECT_EQ(data[1], 6);
    EXPECT_EQ(data[2], 7);
}

// GetStorageContainer::get_data(column, row)
TEST_F(ColumnHelperTest, get_storage_container_get_data_with_row_fixed_length) {
    auto col = ColumnTestHelper::build_column<int32_t>({10, 20, 30});
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(col.get(), 0), 10);
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(col.get(), 1), 20);
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(col.get(), 2), 30);
}

TEST_F(ColumnHelperTest, get_storage_container_get_data_with_row_const_column) {
    auto inner = ColumnTestHelper::build_column<int32_t>({99});
    auto const_col = ConstColumn::create(std::move(inner), 5);
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(const_col.get(), 0), 99);
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(const_col.get(), 4), 99);
}

TEST_F(ColumnHelperTest, get_storage_container_get_data_with_row_nullable) {
    auto col = ColumnTestHelper::build_nullable_column<int32_t>({10, 20, 30});
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(col.get(), 0), 10);
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(col.get(), 1), 20);
    EXPECT_EQ(GetStorageContainer<TYPE_INT>::get_data(col.get(), 2), 30);
}

// Verify update_nested_has_null recurses into STRUCT subfield columns.
// Mirrors the post-write step a STRUCT-returning Java UDF goes through:
// the Java side memcpys raw null bytes into subfield bitmaps without touching
// each NullableColumn's `_has_null` cache, and update_nested_has_null is
// expected to refresh the cache field-by-field.
TEST_F(ColumnHelperTest, update_nested_has_null_struct) {
    TypeDescriptor td(TYPE_STRUCT);
    td.children.emplace_back(TYPE_INT);
    td.children.emplace_back(TYPE_VARCHAR);
    td.field_names = {"a", "b"};
    auto col = ColumnHelper::create_column(td, true);
    auto* outer = down_cast<NullableColumn*>(col.get());
    outer->resize(3);

    auto* sc = down_cast<StructColumn*>(outer->data_column_raw_ptr());
    ASSERT_EQ(sc->fields_size(), 2);
    auto* a_col = down_cast<NullableColumn*>(sc->field_column_raw_ptr(0));
    auto* b_col = down_cast<NullableColumn*>(sc->field_column_raw_ptr(1));

    // Drop a null straight into subfield a's bitmap, bypassing the bookkeeping
    // that maintains _has_null. Pre-condition is the stale `false`.
    a_col->null_column_data()[1] = 1;
    ASSERT_FALSE(a_col->has_null());

    ASSERT_OK(ColumnHelper::update_nested_has_null(col.get()));

    EXPECT_TRUE(a_col->has_null());
    EXPECT_FALSE(b_col->has_null());
}

#ifndef NDEBUG
TEST(ColumnHelperDeathTest, create_geo_requires_descriptor) {
    testing::FLAGS_gtest_death_test_style = "threadsafe";
    for (const auto primitive : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        EXPECT_DEATH((void)ColumnHelper::create_column(TypeDescriptor(primitive), false), "geo_type");
        TypeDescriptor mismatched(primitive);
        mismatched.geo_type = GeoTypeDescriptor{};
        mismatched.geo_type->logical_type =
                primitive == TYPE_GEOGRAPHY ? GEO_LOGICAL_TYPE_GEOMETRY : GEO_LOGICAL_TYPE_GEOGRAPHY;
        EXPECT_DEATH((void)ColumnHelper::create_column(mismatched, false), "Check failed");
    }
}
#endif

TEST_F(ColumnHelperTest, create_geo_placeholder_and_copy) {
    for (const auto primitive : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        const auto type = geo_type(primitive);
        auto column = ColumnHelper::create_column(type, false, false, 3);
        auto* geo = dynamic_cast<GeoColumn*>(column.get());
        ASSERT_NE(nullptr, geo);
        EXPECT_EQ(3, geo->size());
        EXPECT_FALSE(geo->is_binary());
        // Generic creation preserves semantic metadata; storage starts unvalidated.
        EXPECT_EQ(*type.geo_type, geo->descriptor().type);
        for (size_t i = 0; i < geo->size(); ++i) {
            EXPECT_TRUE(geo->get_wkb(i).empty());
        }

        // Physical ingestion copies opaque bytes; it does not infer geometry semantics.
        geo->append_wkb(Slice("payload"));
        auto copy = geo->clone();
        const auto* copied_geo = dynamic_cast<const GeoColumn*>(copy.get());
        ASSERT_NE(nullptr, copied_geo);
        EXPECT_EQ(geo->descriptor(), copied_geo->descriptor());
        EXPECT_EQ("payload", copied_geo->get_wkb(3).to_string());

        auto destination = ColumnHelper::create_column(type, false);
        destination->append(*column, 3, 1);
        const auto* destination_geo = dynamic_cast<const GeoColumn*>(destination.get());
        ASSERT_NE(nullptr, destination_geo);
        EXPECT_EQ(geo->descriptor(), destination_geo->descriptor());
        EXPECT_EQ("payload", destination_geo->get_wkb(0).to_string());
    }
}

TEST_F(ColumnHelperTest, create_geo_nullable_const_and_adaptive) {
    for (const auto primitive : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        const auto type = geo_type(primitive);
        for (const bool adaptive : {false, true}) {
            auto column = ColumnHelper::create_column(type, true, false, 3, adaptive);
            auto* nullable = dynamic_cast<NullableColumn*>(column.get());
            ASSERT_NE(nullptr, nullable);
            EXPECT_EQ(adaptive, dynamic_cast<AdaptiveNullableColumn*>(column.get()) != nullptr);
            EXPECT_EQ(3, nullable->size());
            EXPECT_TRUE(nullable->is_null(0));
            EXPECT_TRUE(nullable->is_null(2));
            const auto* geo = dynamic_cast<const GeoColumn*>(nullable->data_column().get());
            ASSERT_NE(nullptr, geo);
            EXPECT_EQ(*type.geo_type, geo->descriptor().type);
            EXPECT_EQ(3, geo->size());
            column->check_or_die();
        }

        auto constant = ColumnHelper::create_column(type, false, true, 3);
        ASSERT_TRUE(constant->is_constant());
        EXPECT_EQ(3, constant->size());
        const auto* constant_geo = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(constant.get()));
        ASSERT_NE(nullptr, constant_geo);
        EXPECT_EQ(1, constant_geo->size());
        EXPECT_EQ(*type.geo_type, constant_geo->descriptor().type);
        constant->check_or_die();

        auto nulls = ColumnHelper::create_column(type, true, true, 3);
        ASSERT_TRUE(nulls->only_null());
        auto aligned = ColumnHelper::align_return_type(std::move(nulls), type, 3, true);
        ASSERT_TRUE(aligned->is_nullable());
        EXPECT_EQ(3, aligned->size());
        EXPECT_TRUE(aligned->is_null(0));
        EXPECT_TRUE(aligned->is_null(2));
        const auto* aligned_geo = dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(aligned.get()));
        ASSERT_NE(nullptr, aligned_geo);
        EXPECT_EQ(*type.geo_type, aligned_geo->descriptor().type);
        aligned->check_or_die();
    }
}

TEST_F(ColumnHelperTest, create_nested_geo_columns) {
    for (const auto primitive : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        const auto type = geo_type(primitive);
        const auto array_type = TypeDescriptor::create_array_type(type);
        const auto map_type = TypeDescriptor::create_map_type(TYPE_INT_DESC, array_type);
        const auto struct_type =
                TypeDescriptor::create_struct_type({"direct", "array", "map"}, {type, array_type, map_type});
        auto column = ColumnHelper::create_column(struct_type, false);
        auto* structure = dynamic_cast<StructColumn*>(column.get());
        ASSERT_NE(nullptr, structure);
        ASSERT_EQ(3, structure->fields_size());
        const auto* direct =
                dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(structure->field_column_raw_ptr(0)));
        ASSERT_NE(nullptr, direct);
        EXPECT_EQ(*type.geo_type, direct->descriptor().type);

        const auto* array =
                dynamic_cast<const ArrayColumn*>(ColumnHelper::get_data_column(structure->field_column_raw_ptr(1)));
        ASSERT_NE(nullptr, array);
        const auto* array_geo =
                dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(array->elements_column_raw_ptr()));
        ASSERT_NE(nullptr, array_geo);
        EXPECT_EQ(direct->descriptor(), array_geo->descriptor());

        const auto* map =
                dynamic_cast<const MapColumn*>(ColumnHelper::get_data_column(structure->field_column_raw_ptr(2)));
        ASSERT_NE(nullptr, map);
        const auto* values =
                dynamic_cast<const ArrayColumn*>(ColumnHelper::get_data_column(map->values_column_raw_ptr()));
        ASSERT_NE(nullptr, values);
        const auto* map_geo =
                dynamic_cast<const GeoColumn*>(ColumnHelper::get_data_column(values->elements_column_raw_ptr()));
        ASSERT_NE(nullptr, map_geo);
        EXPECT_EQ(direct->descriptor(), map_geo->descriptor());
        column->check_or_die();
    }
}

TEST_F(ColumnHelperTest, merge_nullable_filter_preserves_non_canonical_truthy_bytes) {
    const std::vector<uint8_t> raw_bytes = {0x00, 0x01, 0x02, 0x7f, 0x80, 0xff};

    // Case 1: NullableColumn with has_null() == false (all nulls == 0).
    {
        auto data_col = BooleanColumn::create();
        data_col->get_data().assign(raw_bytes.begin(), raw_bytes.end());
        auto null_col = NullColumn::create(raw_bytes.size(), 0);
        auto nullable_col = NullableColumn::create(std::move(data_col), std::move(null_col));
        ASSERT_FALSE(nullable_col->has_null());

        Filter& merged = ColumnHelper::merge_nullable_filter(nullable_col.get());
        ASSERT_EQ(raw_bytes.size(), merged.size());
        EXPECT_EQ(0u, merged[0]);
        for (size_t i = 1; i < raw_bytes.size(); ++i) {
            EXPECT_NE(0u, merged[i]) << "i=" << i << " byte=" << static_cast<int>(raw_bytes[i]);
        }
    }

    // Case 2: NullableColumn with has_null() == true (null on selected indices, non-null on others).
    {
        auto data_col = BooleanColumn::create();
        data_col->get_data().assign(raw_bytes.begin(), raw_bytes.end());
        auto null_col = NullColumn::create(raw_bytes.size(), 0);
        null_col->get_data()[2] = 1; // null out 0x02 at index 2
        null_col->get_data()[5] = 1; // null out 0xff at index 5
        auto nullable_col = NullableColumn::create(std::move(data_col), std::move(null_col));
        nullable_col->update_has_null();
        ASSERT_TRUE(nullable_col->has_null());

        Filter& merged = ColumnHelper::merge_nullable_filter(nullable_col.get());
        ASSERT_EQ(raw_bytes.size(), merged.size());
        EXPECT_EQ(0u, merged[0]);
        EXPECT_NE(0u, merged[1]); // 0x01 not null -> truthy
        EXPECT_EQ(0u, merged[2]); // 0x02 is null  -> 0
        EXPECT_NE(0u, merged[3]); // 0x7f not null -> truthy
        EXPECT_NE(0u, merged[4]); // 0x80 not null -> truthy
        EXPECT_EQ(0u, merged[5]); // 0xff is null  -> 0
    }
}

} // namespace starrocks
