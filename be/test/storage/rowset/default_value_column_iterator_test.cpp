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

#include "storage/rowset/default_value_column_iterator.h"

#include "column/array_column.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "gtest/gtest.h"
#include "storage/column_predicate.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/unread_column.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"

namespace starrocks {
class DefaultValueColumnIteratorTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}
};

// NOLINTNEXTLINE
TEST_F(DefaultValueColumnIteratorTest, delete_after_column) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    DefaultValueColumnIterator iter(false, "", true, type_info, 0, 10);

    ColumnIteratorOptions opts;
    Status st = iter.init(opts);
    ASSERT_TRUE(st.ok());

    std::vector<const ColumnPredicate*> preds;
    std::unique_ptr<ColumnPredicate> del_pred(new_column_null_predicate(type_info, 1, true));
    SparseRange<> row_ranges;
    st = iter.get_row_ranges_by_zone_map(preds, del_pred.get(), &row_ranges, CompoundNodeType::AND);
    ASSERT_TRUE(st.ok());

    TypeDescriptor type_desc(LogicalType::TYPE_INT);
    MutableColumnPtr column = ColumnHelper::create_column(type_desc, true);

    size_t num_rows = 10;
    st = iter.next_batch(&num_rows, column.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(column->delete_state(), DEL_PARTIAL_SATISFIED);
    ASSERT_EQ(num_rows, 10);
    ASSERT_EQ(column->size(), 10);
    for (size_t i = 0; i < 10; i++) {
        ASSERT_TRUE(column->is_null(i));
    }
}

namespace {

TabletColumn make_column(const std::string& name, LogicalType type, int32_t length) {
    TabletColumn col;
    col.set_unique_id(1);
    col.set_name(name);
    col.set_type(type);
    col.set_is_nullable(true);
    col.set_length(length);
    return col;
}

TypeInfoPtr array_varchar_type_info() {
    TabletColumn col = make_column("c_array", TYPE_ARRAY, 24);
    col.add_sub_column(make_column("element", TYPE_VARCHAR, 64));
    return get_type_info(col);
}

TypeInfoPtr map_varchar_int_type_info() {
    TabletColumn col = make_column("c_map", TYPE_MAP, 24);
    col.add_sub_column(make_column("key", TYPE_VARCHAR, 64));
    col.add_sub_column(make_column("value", TYPE_INT, 4));
    return get_type_info(col);
}

const TypeDescriptor kArrayVarchar = TypeDescriptor::create_array_type(TypeDescriptor::create_varchar_type(64));
const TypeDescriptor kMapVarcharInt =
        TypeDescriptor::create_map_type(TypeDescriptor::create_varchar_type(64), TypeDescriptor(TYPE_INT));

// ROOT -> |type|
std::unique_ptr<ColumnAccessPath> make_path(TAccessPathType::type type) {
    auto root = ColumnAccessPath::create(TAccessPathType::type::ROOT, "c", 0).value();
    root->children().emplace_back(ColumnAccessPath::create(type, "p", 0).value());
    return root;
}

ArrayColumn* array_of(Column* column) {
    return down_cast<ArrayColumn*>(down_cast<NullableColumn*>(column)->data_column().get());
}

MapColumn* map_of(Column* column) {
    return down_cast<MapColumn*>(down_cast<NullableColumn*>(column)->data_column().get());
}

} // namespace

// A nullable ARRAY column added by schema change reads back as NULL. Through a path that reads only its offsets,
// the elements are a placeholder, as ArrayColumnIterator leaves them for a segment that stores the column.
TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_null_default) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(false, "", true, array_varchar_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

    MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());
    ASSERT_TRUE(iter.next_batch(SparseRange<>(3, 4), column.get()).ok());

    ASSERT_EQ(4, column->size());
    ASSERT_TRUE(column->has_null());
    ASSERT_TRUE(column->is_null(3));
    auto* array = array_of(column.get());
    ASSERT_EQ(0, array->offsets().get_data().back());
    ASSERT_TRUE(array->elements_column()->is_constant());
    ASSERT_EQ(0, array->elements_column()->size());
}

// The chunks of one scan are appended into one another, in either order, whether they come from a segment that
// stores the column or from one that lacks it.
TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_appends_with_stored_column) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(false, "", true, array_varchar_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    MutableColumnPtr missing = ColumnHelper::create_column(kArrayVarchar, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, missing.get()).ok());

    // What ArrayColumnIterator reads for two NULL arrays through an OFFSET-only path.
    auto stored_nulls = [] {
        MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
        column->append_nulls(2);
        append_unread_rows(array_of(column.get())->elements_column(), 0);
        return column;
    };

    MutableColumnPtr stored_first = stored_nulls();
    stored_first->append(*missing, 0, missing->size());
    MutableColumnPtr missing_first = missing->clone();
    missing_first->append(*stored_nulls(), 0, 2);

    for (auto* column : {stored_first.get(), missing_first.get()}) {
        ASSERT_EQ(5, column->size());
        auto* array = array_of(column);
        ASSERT_EQ(0, array->offsets().get_data().back());
        ASSERT_TRUE(array->elements_column()->is_constant());
    }
}

// A path that reads the elements, or no path, still gets plain NULL arrays.
TEST_F(DefaultValueColumnIteratorTest, array_null_default_read_in_full) {
    auto all_path = make_path(TAccessPathType::type::ALL);
    for (const ColumnAccessPath* path :
         {static_cast<const ColumnAccessPath*>(nullptr), static_cast<const ColumnAccessPath*>(all_path.get())}) {
        DefaultValueColumnIterator iter(false, "", true, array_varchar_type_info(), 24, 10, path);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
        MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
        size_t n = 3;
        ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

        ASSERT_EQ(3, column->size());
        ASSERT_TRUE(column->is_null(2));
        ASSERT_FALSE(array_of(column.get())->elements_column()->is_constant());
    }
}

TEST_F(DefaultValueColumnIteratorTest, map_key_path_null_default_reads_keys_only) {
    auto path = make_path(TAccessPathType::type::KEY);
    DefaultValueColumnIterator iter(false, "", true, map_varchar_int_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    MutableColumnPtr column = ColumnHelper::create_column(kMapVarcharInt, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    ASSERT_EQ(3, column->size());
    ASSERT_TRUE(column->is_null(0));
    auto* map = map_of(column.get());
    ASSERT_EQ(0, map->offsets_column()->get_data().back());
    ASSERT_FALSE(map->keys_column()->is_constant());
    ASSERT_TRUE(map->values_column()->is_constant());
}

TEST_F(DefaultValueColumnIteratorTest, map_offset_path_null_default_reads_neither_keys_nor_values) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(false, "", true, map_varchar_int_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    MutableColumnPtr column = ColumnHelper::create_column(kMapVarcharInt, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    ASSERT_EQ(3, column->size());
    auto* map = map_of(column.get());
    ASSERT_EQ(0, map->offsets_column()->get_data().back());
    ASSERT_TRUE(map->keys_column()->is_constant());
    ASSERT_TRUE(map->values_column()->is_constant());
}

} // namespace starrocks
