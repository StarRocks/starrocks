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

#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/geo_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "common/config_rowset_fwd.h"
#include "exprs/cast_expr.h"
#include "gtest/gtest.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/unread_column.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"
#include "storage_primitive/column_or_predicate.h"
#include "storage_primitive/column_predicate_factory.h"
#include "types/decimalv3.h"
#include "types/geo_type_info.h"
#include "types/json_value.h"
#include "types/type_descriptor.h"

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
    // An empty predicate list must keep every row: the delete predicate alone never prunes.
    ASSERT_EQ(1u, row_ranges.size());
    ASSERT_EQ(10u, row_ranges.span_size());

    MutableColumnPtr column = ColumnHelper::create_column(TYPE_INT_DESC, true);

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

// A GEO column added by schema change can be read back as NULL. A non-NULL default has no row
// conversion (GeoTypeInfo::from_string is NotSupported), so init() reports it instead of materializing it.
TEST_F(DefaultValueColumnIteratorTest, geo_default_value) {
    const GeoTypeDescriptor descriptor{GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84",
                                       std::nullopt};
    TypeInfoPtr type_info = get_geo_type_info(TypeDescriptor::create_geo_type(TYPE_GEOGRAPHY, descriptor)).value();

    {
        // FE sends no default for `DEFAULT NULL`, and none for a nullable column without one.
        DefaultValueColumnIterator iter(false, "", true, type_info, 0, 4);
        ColumnIteratorOptions opts;
        ASSERT_TRUE(iter.init(opts).ok());

        auto column = NullableColumn::create(GeoColumn::create(GeoColumnDescriptor{descriptor}), NullColumn::create());
        size_t num_rows = 4;
        ASSERT_TRUE(iter.next_batch(&num_rows, column.get()).ok());
        ASSERT_EQ(4, column->size());
        for (size_t i = 0; i < 4; i++) {
            ASSERT_TRUE(column->is_null(i));
        }
    }

    DefaultValueColumnIterator iter(true, "POINT(1 2)", true, type_info, 0, 4);
    ColumnIteratorOptions opts;
    Status st = iter.init(opts);
    ASSERT_TRUE(st.is_not_supported()) << st;
}

// Test that DefaultValueColumnIterator properly destroys placement-new'd Datum
// for complex types (ARRAY/MAP/STRUCT), preventing memory leaks.
// This test is designed to be run under ASAN to detect leaks.
TEST_F(DefaultValueColumnIteratorTest, no_leak_for_array_default_value) {
    // Build an ARRAY<INT> TypeInfo via TabletColumn
    TabletColumn array_col;
    array_col.set_unique_id(0);
    array_col.set_name("c_array");
    array_col.set_type(TYPE_ARRAY);
    array_col.set_is_nullable(true);
    array_col.set_length(24);

    TabletColumn int_col;
    int_col.set_unique_id(1);
    int_col.set_name("element");
    int_col.set_type(TYPE_INT);
    int_col.set_is_nullable(false);
    int_col.set_length(4);
    array_col.add_sub_column(int_col);

    TypeInfoPtr type_info = get_type_info(array_col);
    ASSERT_NE(type_info, nullptr);

    // JSON representation of [1, 2, 3]
    std::string default_value = "[1, 2, 3]";

    {
        // Scope the iterator so its destructor runs before test ends.
        // Under ASAN, a missing Datum destructor call would be reported as a leak.
        DefaultValueColumnIterator iter(true, default_value, true, type_info, 24, 10);

        ColumnIteratorOptions opts;
        ASSERT_TRUE(iter.init(opts).ok());

        // Read a batch to ensure the default value is actually used
        TypeDescriptor type_desc(LogicalType::TYPE_ARRAY);
        type_desc.children.emplace_back(LogicalType::TYPE_INT);
        MutableColumnPtr column = ColumnHelper::create_column(type_desc, true);

        size_t num_rows = 5;
        ASSERT_TRUE(iter.next_batch(&num_rows, column.get()).ok());
        ASSERT_EQ(column->size(), 5);
    }
    // If the destructor doesn't call Datum::~Datum(), ASAN will report a leak here.
}

TEST_F(DefaultValueColumnIteratorTest, no_leak_for_map_default_value) {
    TabletColumn map_col;
    map_col.set_unique_id(0);
    map_col.set_name("c_map");
    map_col.set_type(TYPE_MAP);
    map_col.set_is_nullable(true);
    map_col.set_length(24);

    TabletColumn key_col;
    key_col.set_unique_id(1);
    key_col.set_name("key");
    key_col.set_type(TYPE_VARCHAR);
    key_col.set_is_nullable(false);
    key_col.set_length(128);
    map_col.add_sub_column(key_col);

    TabletColumn val_col;
    val_col.set_unique_id(2);
    val_col.set_name("value");
    val_col.set_type(TYPE_INT);
    val_col.set_is_nullable(true);
    val_col.set_length(4);
    map_col.add_sub_column(val_col);

    TypeInfoPtr type_info = get_type_info(map_col);
    ASSERT_NE(type_info, nullptr);

    std::string default_value = R"({"a": 1, "b": 2})";

    {
        DefaultValueColumnIterator iter(true, default_value, true, type_info, 24, 10);
        ColumnIteratorOptions opts;
        ASSERT_TRUE(iter.init(opts).ok());

        TypeDescriptor type_desc(LogicalType::TYPE_MAP);
        type_desc.children.emplace_back(LogicalType::TYPE_VARCHAR);
        type_desc.children.back().len = 128;
        type_desc.children.emplace_back(LogicalType::TYPE_INT);
        MutableColumnPtr column = ColumnHelper::create_column(type_desc, true);

        size_t num_rows = 3;
        ASSERT_TRUE(iter.next_batch(&num_rows, column.get()).ok());
        ASSERT_EQ(column->size(), 3);
    }
}

TEST_F(DefaultValueColumnIteratorTest, no_leak_for_struct_default_value) {
    TabletColumn struct_col;
    struct_col.set_unique_id(0);
    struct_col.set_name("c_struct");
    struct_col.set_type(TYPE_STRUCT);
    struct_col.set_is_nullable(true);
    struct_col.set_length(24);

    TabletColumn field1;
    field1.set_unique_id(1);
    field1.set_name("f1");
    field1.set_type(TYPE_INT);
    field1.set_is_nullable(true);
    field1.set_length(4);
    struct_col.add_sub_column(field1);

    TabletColumn field2;
    field2.set_unique_id(2);
    field2.set_name("f2");
    field2.set_type(TYPE_VARCHAR);
    field2.set_is_nullable(true);
    field2.set_length(128);
    struct_col.add_sub_column(field2);

    TypeInfoPtr type_info = get_type_info(struct_col);
    ASSERT_NE(type_info, nullptr);

    std::string default_value = R"([42, "hello"])";

    {
        DefaultValueColumnIterator iter(true, default_value, true, type_info, 24, 10);
        ColumnIteratorOptions opts;
        ASSERT_TRUE(iter.init(opts).ok());

        TypeDescriptor type_desc(LogicalType::TYPE_STRUCT);
        type_desc.children.emplace_back(LogicalType::TYPE_INT);
        type_desc.children.emplace_back(LogicalType::TYPE_VARCHAR);
        type_desc.children.back().len = 128;
        type_desc.field_names.emplace_back("f1");
        type_desc.field_names.emplace_back("f2");
        MutableColumnPtr column = ColumnHelper::create_column(type_desc, true);

        size_t num_rows = 3;
        ASSERT_TRUE(iter.next_batch(&num_rows, column.get()).ok());
        ASSERT_EQ(column->size(), 3);
    }
}

<<<<<<< HEAD
=======
// A CHAR default value whose column declares no width.
//
// The width handed to this iterator is TabletColumn::length(), an int32_t. A materialized CHAR
// column always declares one in [1, 255], but an extended JSON subfield column does not: it is
// minted per scan from the query's cast target type, and `CAST(j->'$.x' AS char)` declares no
// length, so the frontend sends -1. The constructor takes the width as size_t, so that -1 arrived
// as ~SIZE_MAX and cast back to a negative int32_t inside init(): _pool.allocate() handed back a
// non-null pointer for a nonsensical size, the null check did not fire, and the memset walked off
// the end of the pool -- SIGSEGV, taking the whole BE down.
TEST_F(DefaultValueColumnIteratorTest, char_default_value_without_declared_length) {
    // Mint the width through TabletColumn, the way the extended-column producers do, so the
    // int32_t -> size_t conversion under test is the production one.
    TabletColumn column;
    column.set_unique_id(0);
    column.set_name("j.f2");
    column.set_type(TYPE_CHAR);
    column.set_is_nullable(true);
    column.set_length(-1);
    ASSERT_EQ(-1, column.length());

    DefaultValueColumnIterator iter(true, "hello", true, get_type_info(TYPE_CHAR), column.length(), 3);
    ColumnIteratorOptions opts;
    ASSERT_TRUE(iter.init(opts).ok());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor::create_char_type(-1), true);
    size_t num_rows = 3;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_EQ(3, dst->size());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_FALSE(dst->is_null(i));
        // No declared width means nothing to cut the value to, so it comes back as it is -- which is
        // also what the same subfield reads back out of a segment that does store it.
        ASSERT_EQ("hello", dst->get(i).get_slice().to_string());
    }
}

// The other side of the guard above: a CHAR column that does declare a width. Its default reads like a
// stored value: cut to the width when written and at the first zero byte when read. The zero bytes a
// writer pads the value with must not come back: with them the value does not equal 'abc'.
TEST_F(DefaultValueColumnIteratorTest, char_default_value_reads_like_a_stored_value) {
    struct Case {
        std::string default_value;
        std::string expected;
    };
    const std::vector<Case> cases = {
            {"abc", "abc"}, {"", ""}, {"abcdef", "abcdef"}, {"abcdefgh", "abcdef"}, {std::string("a\0b", 3), "a"}};
    for (const auto& c : cases) {
        SCOPED_TRACE(c.default_value);
        DefaultValueColumnIterator iter(true, c.default_value, true, get_type_info(TYPE_CHAR), 6, 3);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

        MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor::create_char_type(6), true);
        size_t num_rows = 1;
        ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
        ASSERT_TRUE(iter.next_batch(SparseRange<>(1, 2), dst.get()).ok());
        ASSERT_TRUE(iter.fetch_values_by_rowid(nullptr, 1, dst.get()).ok());
        ASSERT_EQ(3, dst->size());
        for (size_t i = 0; i < dst->size(); i++) {
            ASSERT_FALSE(dst->is_null(i));
            ASSERT_EQ(c.expected, dst->get(i).get_slice().to_string());
        }
    }
}

// A string column declared `DEFAULT 'NULL'` holds the four-character string "NULL", which is what an INSERT
// that leaves the column out writes. FE sends no default at all for `DEFAULT NULL` (Column.toThrift() leaves
// TColumn.default_value unset), so the text of a declared default never means SQL NULL. Both ways BE fills
// a default must return the string: a scan of a segment written before the column was added, and a partial
// update that inserts a new key (fetch_values_by_rowid with no rowids).
TEST_F(DefaultValueColumnIteratorTest, string_null_default_is_a_string) {
    const TypeDescriptor varchar_type = TypeDescriptor::create_varchar_type(10);
    for (bool is_nullable : {true, false}) {
        SCOPED_TRACE(is_nullable);
        DefaultValueColumnIterator iter(true, "NULL", is_nullable, get_type_info(TYPE_VARCHAR), 10, 4);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
        ASSERT_FALSE(iter.only_nulls());

        MutableColumnPtr scanned = ColumnHelper::create_column(varchar_type, is_nullable);
        size_t num_rows = 4;
        ASSERT_TRUE(iter.next_batch(&num_rows, scanned.get()).ok());
        ASSERT_EQ(4, scanned->size());
        ASSERT_FALSE(scanned->has_null());
        for (size_t i = 0; i < scanned->size(); i++) {
            ASSERT_EQ("NULL", scanned->get(i).get_slice().to_string());
        }

        MutableColumnPtr filled = ColumnHelper::create_column(varchar_type, is_nullable);
        ASSERT_TRUE(iter.fetch_values_by_rowid(nullptr, 3, filled.get()).ok());
        ASSERT_EQ(3, filled->size());
        ASSERT_FALSE(filled->has_null());
        for (size_t i = 0; i < filled->size(); i++) {
            ASSERT_EQ("NULL", filled->get(i).get_slice().to_string());
        }
    }

    // Only a nullable column without a declared default reads NULL.
    DefaultValueColumnIterator no_default(false, "", true, get_type_info(TYPE_VARCHAR), 10, 2);
    ASSERT_TRUE(no_default.init(ColumnIteratorOptions()).ok());
    ASSERT_TRUE(no_default.only_nulls());
    MutableColumnPtr nulls = ColumnHelper::create_column(varchar_type, true);
    size_t num_rows = 2;
    ASSERT_TRUE(no_default.next_batch(&num_rows, nulls.get()).ok());
    ASSERT_EQ(2, nulls->size());
    ASSERT_TRUE(nulls->is_null(0));
    ASSERT_TRUE(nulls->is_null(1));
}

// The default 'NULL' of a CHAR column is a string too, and it comes without the zero bytes that pad it to the declared
// width in a segment, like any other CHAR default.
TEST_F(DefaultValueColumnIteratorTest, char_null_default_is_an_unpadded_string) {
    DefaultValueColumnIterator iter(true, "NULL", true, get_type_info(TYPE_CHAR), 8, 2);
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    ASSERT_FALSE(iter.only_nulls());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor::create_char_type(8), true);
    size_t num_rows = 2;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_TRUE(iter.fetch_values_by_rowid(nullptr, 1, dst.get()).ok());
    ASSERT_EQ(3, dst->size());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_FALSE(dst->is_null(i));
        ASSERT_EQ("NULL", dst->get(i).get_slice().to_string());
    }
}

// A JSON column's default 'NULL' is the same text. An INSERT that leaves the column out writes
// CAST('NULL' AS JSON), which parse_json_or_string() makes the JSON string "NULL", so the filled default is
// that JSON string too, not SQL NULL.
TEST_F(DefaultValueColumnIteratorTest, json_null_text_default_is_a_json_string) {
    DefaultValueColumnIterator iter(true, "NULL", true, get_type_info(TYPE_JSON), 0, 2);
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    ASSERT_FALSE(iter.only_nulls());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor(TYPE_JSON), true);
    size_t num_rows = 2;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_EQ(2, dst->size());
    const JsonValue expected = JsonValue::parse_json_or_string(Slice("NULL")).value();
    ASSERT_EQ(R"("NULL")", expected.to_string().value());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_FALSE(dst->is_null(i));
        ASSERT_EQ(expected, *dst->get(i).get_json());
    }
}

>>>>>>> 433c7acc8b9 ([BugFix][RB-2877] Read a CHAR column default without its zero padding (#75209))
// ---------------------------------------------------------------------------
// Constant folding of the zone map for a column that is physically absent from
// the segment. Every row of such a column holds the same value, so the zone map
// degenerates to min == max and predicates can be evaluated against it exactly.
// ---------------------------------------------------------------------------

namespace {

constexpr ordinal_t kNumRows = 10;

// Runs the folding entry point and returns the resulting row range.
SparseRange<> zone_map_ranges(DefaultValueColumnIterator* iter, const std::vector<const ColumnPredicate*>& preds,
                              const ColumnPredicate* del_pred = nullptr,
                              CompoundNodeType relation = CompoundNodeType::AND, const Range<>* src_range = nullptr) {
    SparseRange<> ranges;
    Status st = iter->get_row_ranges_by_zone_map(preds, del_pred, &ranges, relation, src_range);
    EXPECT_TRUE(st.ok()) << st;
    return ranges;
}

// The iterator must never hand a non-OK Status back to the query, so "cannot fold" always shows up
// as "kept everything" rather than as an error.
void expect_full_range(const SparseRange<>& ranges) {
    ASSERT_EQ(1u, ranges.size());
    ASSERT_EQ(kNumRows, ranges.span_size());
}

void expect_pruned(const SparseRange<>& ranges) {
    // Do not probe begin()/end() here: they index _ranges[0]/_ranges.back(), which is out of bounds
    // on an empty SparseRange.
    ASSERT_TRUE(ranges.empty());
    ASSERT_EQ(0u, ranges.span_size());
}

std::unique_ptr<DefaultValueColumnIterator> make_iter(bool has_default_value, const std::string& default_value,
                                                      bool is_nullable, const TypeInfoPtr& type_info,
                                                      size_t schema_length = 0) {
    auto iter = std::make_unique<DefaultValueColumnIterator>(has_default_value, default_value, is_nullable, type_info,
                                                             schema_length, kNumRows);
    ColumnIteratorOptions opts;
    EXPECT_TRUE(iter->init(opts).ok());
    return iter;
}

DelCondSatisfied read_delete_state(DefaultValueColumnIterator* iter, LogicalType lt) {
    TypeDescriptor type_desc(lt);
    MutableColumnPtr column = ColumnHelper::create_column(type_desc, true);
    size_t n = kNumRows;
    EXPECT_TRUE(iter->next_batch(&n, column.get()).ok());
    return column->delete_state();
}

} // namespace

TEST_F(DefaultValueColumnIteratorTest, fold_int_matching_and_non_matching) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);

    auto iter = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    expect_full_range(zone_map_ranges(iter.get(), {hit.get()}));

    auto iter2 = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_pruned(zone_map_ranges(iter2.get(), {miss.get()}));

    // Range predicates fold just as exactly: min == max means no false positives at all.
    auto iter3 = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> gt(new_column_gt_predicate(type_info, 0, Slice("41")));
    expect_full_range(zone_map_ranges(iter3.get(), {gt.get()}));

    auto iter4 = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(type_info, 0, Slice("43")));
    expect_pruned(zone_map_ranges(iter4.get(), {ge.get()}));
}

TEST_F(DefaultValueColumnIteratorTest, fold_respects_src_range) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    const Range<> src(3, 7);

    auto iter = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    SparseRange<> kept = zone_map_ranges(iter.get(), {hit.get()}, nullptr, CompoundNodeType::AND, &src);
    ASSERT_EQ(1u, kept.size());
    ASSERT_EQ(3u, kept.begin());
    ASSERT_EQ(7u, kept.end());

    auto iter2 = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_pruned(zone_map_ranges(iter2.get(), {miss.get()}, nullptr, CompoundNodeType::AND, &src));
}

TEST_F(DefaultValueColumnIteratorTest, fold_empty_predicates_keeps_everything) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    const Range<> src(3, 7);

    // Callers pass an empty predicate list for delete-only columns; both relations must keep
    // everything, exactly like ColumnReader::_zone_map_filter.
    for (auto relation : {CompoundNodeType::AND, CompoundNodeType::OR}) {
        auto iter = make_iter(true, "42", false, type_info);
        expect_full_range(zone_map_ranges(iter.get(), {}, nullptr, relation));

        auto iter2 = make_iter(true, "42", false, type_info);
        SparseRange<> bounded = zone_map_ranges(iter2.get(), {}, nullptr, relation, &src);
        ASSERT_EQ(1u, bounded.size());
        ASSERT_EQ(4u, bounded.span_size());
    }
}

TEST_F(DefaultValueColumnIteratorTest, fold_honours_pred_relation) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    std::unique_ptr<ColumnPredicate> hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    std::unique_ptr<ColumnPredicate> miss2(new_column_eq_predicate(type_info, 0, Slice("8")));

    // OR: one satisfied disjunct is enough.
    auto or_hit = make_iter(true, "42", false, type_info);
    expect_full_range(zone_map_ranges(or_hit.get(), {miss.get(), hit.get()}, nullptr, CompoundNodeType::OR));

    auto or_miss = make_iter(true, "42", false, type_info);
    expect_pruned(zone_map_ranges(or_miss.get(), {miss.get(), miss2.get()}, nullptr, CompoundNodeType::OR));

    // AND: one unsatisfied conjunct prunes the whole segment.
    auto and_miss = make_iter(true, "42", false, type_info);
    expect_pruned(zone_map_ranges(and_miss.get(), {hit.get(), miss.get()}, nullptr, CompoundNodeType::AND));

    auto and_hit = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> ge(new_column_ge_predicate(type_info, 0, Slice("40")));
    expect_full_range(zone_map_ranges(and_hit.get(), {hit.get(), ge.get()}, nullptr, CompoundNodeType::AND));
}

TEST_F(DefaultValueColumnIteratorTest, fold_all_null_column) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);

    // A nullable column with no declared default is NULL on every row.
    auto is_null_iter = make_iter(false, "", true, type_info);
    std::unique_ptr<ColumnPredicate> is_null(new_column_null_predicate(type_info, 0, true));
    expect_full_range(zone_map_ranges(is_null_iter.get(), {is_null.get()}));

    auto is_not_null_iter = make_iter(false, "", true, type_info);
    std::unique_ptr<ColumnPredicate> is_not_null(new_column_null_predicate(type_info, 0, false));
    expect_pruned(zone_map_ranges(is_not_null_iter.get(), {is_not_null.get()}));

    // A comparison can never match NULL either.
    auto eq_iter = make_iter(false, "", true, type_info);
    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(type_info, 0, Slice("42")));
    expect_pruned(zone_map_ranges(eq_iter.get(), {eq.get()}));

    // ... and the mirror image: a non-NULL default is never NULL.
    auto valued = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> is_null2(new_column_null_predicate(type_info, 0, true));
    expect_pruned(zone_map_ranges(valued.get(), {is_null2.get()}));

    auto valued2 = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> is_not_null2(new_column_null_predicate(type_info, 0, false));
    expect_full_range(zone_map_ranges(valued2.get(), {is_not_null2.get()}));
}

// The folded CHAR value must be byte-identical to what next_batch() materialises, or the zone map prunes
// rows that the row-level predicate keeps. Ask both and compare.
TEST_F(DefaultValueColumnIteratorTest, fold_char_agrees_with_the_rows) {
    TypeInfoPtr type_info = get_type_info(TYPE_CHAR);
    constexpr size_t kCharLen = 6;

    auto check = [&](const std::string& default_value, ColumnPredicate* raw_pred, bool keep) {
        std::unique_ptr<ColumnPredicate> pred(raw_pred);
        SCOPED_TRACE(default_value + " " + pred->debug_string());
        ASSERT_TRUE(pred->padding_zeros(kCharLen));
        auto iter = make_iter(true, default_value, false, type_info, kCharLen);
        auto ranges = zone_map_ranges(iter.get(), {pred.get()});
        if (keep) {
            expect_full_range(ranges);
        } else {
            expect_pruned(ranges);
        }

        MutableColumnPtr rows = ColumnHelper::create_column(TypeDescriptor::create_char_type(kCharLen), false);
        size_t num_rows = kNumRows;
        ASSERT_TRUE(iter->next_batch(&num_rows, rows.get()).ok());
        std::vector<uint8_t> selection(kNumRows);
        ASSERT_TRUE(pred->evaluate(rows.get(), selection.data(), 0, kNumRows).ok());
        ASSERT_EQ(std::vector<uint8_t>(kNumRows, keep ? 1 : 0), selection);
    };

    check("abc", new_column_eq_predicate(type_info, 0, Slice("abc")), true);
    check("abc", new_column_in_predicate(type_info, 0, {"abc", "zz"}), true);
    check("abc", new_column_le_predicate(type_info, 0, Slice("abc")), true);
    check("abc", new_column_gt_predicate(type_info, 0, Slice("abc")), false);
    check("abc", new_column_gt_predicate(type_info, 0, Slice("ab")), true);
    // The text NULL is a value like any other.
    check("NULL", new_column_eq_predicate(type_info, 0, Slice("NULL")), true);
    // The rows hold a longer default cut to the width, and so must the fold.
    check("abcdefgh", new_column_eq_predicate(type_info, 0, Slice("abcdef")), true);
}

TEST_F(DefaultValueColumnIteratorTest, fold_varchar) {
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    auto hit_iter = make_iter(true, "hello", false, type_info);
    std::unique_ptr<ColumnPredicate> hit(new_column_eq_predicate(type_info, 0, Slice("hello")));
    expect_full_range(zone_map_ranges(hit_iter.get(), {hit.get()}));

    auto miss_iter = make_iter(true, "hello", false, type_info);
    std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("world")));
    expect_pruned(zone_map_ranges(miss_iter.get(), {miss.get()}));

    auto empty_iter = make_iter(true, "hello", false, type_info);
    std::unique_ptr<ColumnPredicate> empty(new_column_eq_predicate(type_info, 0, Slice("")));
    expect_pruned(zone_map_ranges(empty_iter.get(), {empty.get()}));
}

// The folded zone map of a string column declared `DEFAULT 'NULL'` holds the string, so `c = 'NULL'` keeps
// every row and `c IS NULL` none, the same answers the rows themselves give.
TEST_F(DefaultValueColumnIteratorTest, fold_varchar_null_text_default) {
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    auto eq_iter = make_iter(true, "NULL", true, type_info);
    std::unique_ptr<ColumnPredicate> eq(new_column_eq_predicate(type_info, 0, Slice("NULL")));
    expect_full_range(zone_map_ranges(eq_iter.get(), {eq.get()}));

    auto is_null_iter = make_iter(true, "NULL", true, type_info);
    std::unique_ptr<ColumnPredicate> is_null(new_column_null_predicate(type_info, 0, true));
    expect_pruned(zone_map_ranges(is_null_iter.get(), {is_null.get()}));

    auto is_not_null_iter = make_iter(true, "NULL", true, type_info);
    std::unique_ptr<ColumnPredicate> is_not_null(new_column_null_predicate(type_info, 0, false));
    expect_full_range(zone_map_ranges(is_not_null_iter.get(), {is_not_null.get()}));
}

// Decimal defaults are human literals ("1.23"), not the scaled integer a persisted zone map holds,
// so they must be parsed with the column's own DecimalTypeInfo. Parsing them with the delegate
// integer type would silently compare 1 against the predicate's 123.
TEST_F(DefaultValueColumnIteratorTest, fold_decimal_respects_scale) {
    for (auto lt : {TYPE_DECIMAL32, TYPE_DECIMAL64, TYPE_DECIMAL128}) {
        TypeInfoPtr type_info = get_type_info(lt, 10, 2);
        ASSERT_NE(nullptr, type_info);

        auto hit_iter = make_iter(true, "1.23", false, type_info);
        std::unique_ptr<ColumnPredicate> hit(new_column_eq_predicate(type_info, 0, Slice("1.23")));
        expect_full_range(zone_map_ranges(hit_iter.get(), {hit.get()}));

        auto miss_iter = make_iter(true, "1.23", false, type_info);
        std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("1.24")));
        expect_pruned(zone_map_ranges(miss_iter.get(), {miss.get()}));

        // The discriminating case: a delegate-typed fold would produce 1 instead of 123 and wrongly
        // decide that 1 > 100 is false.
        auto gt_iter = make_iter(true, "1.23", false, type_info);
        std::unique_ptr<ColumnPredicate> gt(new_column_gt_predicate(type_info, 0, Slice("1.00")));
        expect_full_range(zone_map_ranges(gt_iter.get(), {gt.get()}));
    }
}

TEST_F(DefaultValueColumnIteratorTest, fold_date_and_datetime) {
    TypeInfoPtr date_type = get_type_info(TYPE_DATE);
    auto date_iter = make_iter(true, "2024-01-02", false, date_type);
    std::unique_ptr<ColumnPredicate> date_miss(new_column_eq_predicate(date_type, 0, Slice("2024-01-03")));
    expect_pruned(zone_map_ranges(date_iter.get(), {date_miss.get()}));

    auto date_iter2 = make_iter(true, "2024-01-02", false, date_type);
    std::unique_ptr<ColumnPredicate> date_hit(new_column_eq_predicate(date_type, 0, Slice("2024-01-02")));
    expect_full_range(zone_map_ranges(date_iter2.get(), {date_hit.get()}));

    TypeInfoPtr dt_type = get_type_info(TYPE_DATETIME);
    auto dt_iter = make_iter(true, "2024-01-02 03:04:05", false, dt_type);
    std::unique_ptr<ColumnPredicate> dt_miss(new_column_lt_predicate(dt_type, 0, Slice("2024-01-01 00:00:00")));
    expect_pruned(zone_map_ranges(dt_iter.get(), {dt_miss.get()}));
}

// A predicate reads the zone-map Datum through its own TypeInfo, so a type or scale mismatch must
// disable folding entirely rather than risk a bad_variant_access or a silent wrong answer.
TEST_F(DefaultValueColumnIteratorTest, fold_rejects_mismatched_predicate_type) {
    TypeInfoPtr int_type = get_type_info(TYPE_INT);
    auto iter = make_iter(true, "42", false, int_type);
    std::unique_ptr<ColumnPredicate> bigint_pred(new_column_eq_predicate(get_type_info(TYPE_BIGINT), 0, Slice("7")));
    expect_full_range(zone_map_ranges(iter.get(), {bigint_pred.get()}));

    TypeInfoPtr dec_type = get_type_info(TYPE_DECIMAL64, 10, 2);
    auto dec_iter = make_iter(true, "1.23", false, dec_type);
    std::unique_ptr<ColumnPredicate> other_scale(
            new_column_eq_predicate(get_type_info(TYPE_DECIMAL64, 10, 3), 0, Slice("9.99")));
    expect_full_range(zone_map_ranges(dec_iter.get(), {other_scale.get()}));

    // All-or-nothing: one mismatched predicate disables folding for the whole call, because dropping
    // it from an OR disjunction would shrink the kept set.
    auto mixed_iter = make_iter(true, "42", false, int_type);
    std::unique_ptr<ColumnPredicate> int_miss(new_column_eq_predicate(int_type, 0, Slice("7")));
    expect_full_range(
            zone_map_ranges(mixed_iter.get(), {int_miss.get(), bigint_pred.get()}, nullptr, CompoundNodeType::AND));

    // Same for a mismatched delete predicate.
    auto del_iter = make_iter(true, "42", false, int_type);
    std::unique_ptr<ColumnPredicate> bigint_del(new_column_eq_predicate(get_type_info(TYPE_BIGINT), 0, Slice("7")));
    expect_full_range(zone_map_ranges(del_iter.get(), {int_miss.get()}, bigint_del.get()));
    ASSERT_EQ(DEL_PARTIAL_SATISFIED, read_delete_state(del_iter.get(), TYPE_INT));
}

TEST_F(DefaultValueColumnIteratorTest, unsupported_types_fall_back_to_full_range) {
    // JSON: init() stores the raw default as a Slice, but a JSON Datum holds a JsonValue*.
    TabletColumn json_col;
    json_col.set_unique_id(0);
    json_col.set_name("c_json");
    json_col.set_type(TYPE_JSON);
    json_col.set_is_nullable(true);
    json_col.set_length(16);
    TypeInfoPtr json_type = get_type_info(json_col);

    auto json_iter = make_iter(true, R"({"a":1})", true, json_type, 16);
    std::unique_ptr<ColumnPredicate> json_not_null(new_column_null_predicate(json_type, 0, false));
    expect_full_range(zone_map_ranges(json_iter.get(), {json_not_null.get()}));

    auto json_iter2 = make_iter(true, R"({"a":1})", true, json_type, 16);
    std::unique_ptr<ColumnPredicate> json_is_null(new_column_null_predicate(json_type, 0, true));
    expect_full_range(zone_map_ranges(json_iter2.get(), {json_is_null.get()}));

    // An unparsable JSON default is downgraded to NULL by init(); the type gate still rejects it, so
    // it must not be folded into an "all NULL" zone map either.
    auto broken_iter = make_iter(true, "{not json", true, json_type, 16);
    std::unique_ptr<ColumnPredicate> broken_not_null(new_column_null_predicate(json_type, 0, false));
    expect_full_range(zone_map_ranges(broken_iter.get(), {broken_not_null.get()}));

    // ARRAY: init() placement-news a Datum into _mem_value instead of a scalar.
    TabletColumn array_col;
    array_col.set_unique_id(0);
    array_col.set_name("c_array");
    array_col.set_type(TYPE_ARRAY);
    array_col.set_is_nullable(true);
    array_col.set_length(24);
    TabletColumn element_col;
    element_col.set_unique_id(1);
    element_col.set_name("element");
    element_col.set_type(TYPE_INT);
    element_col.set_is_nullable(false);
    element_col.set_length(4);
    array_col.add_sub_column(element_col);
    TypeInfoPtr array_type = get_type_info(array_col);

    auto array_iter = make_iter(true, "[1, 2, 3]", true, array_type, 24);
    std::unique_ptr<ColumnPredicate> array_not_null(new_column_null_predicate(array_type, 0, false));
    expect_full_range(zone_map_ranges(array_iter.get(), {array_not_null.get()}));
}

// The delete predicate never prunes the row range; it only decides whether the batch has to be
// re-checked against the delete condition row by row.
TEST_F(DefaultValueColumnIteratorTest, delete_predicate_is_exact_on_a_constant_column) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);

    // The delete condition cannot match the constant default: no row is deleted, so the batch does
    // not need the per-row delete check.
    auto clean = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> del_miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_full_range(zone_map_ranges(clean.get(), {}, del_miss.get()));
    ASSERT_EQ(DEL_NOT_SATISFIED, read_delete_state(clean.get(), TYPE_INT));

    // The delete condition matches the constant default: stay conservative.
    auto dirty = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> del_hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    expect_full_range(zone_map_ranges(dirty.get(), {}, del_hit.get()));
    ASSERT_EQ(DEL_PARTIAL_SATISFIED, read_delete_state(dirty.get(), TYPE_INT));

    // A delete predicate is never allowed to shrink the row range, not even when it cannot match.
    auto with_query_pred = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> query_hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    std::unique_ptr<ColumnPredicate> del_miss2(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_full_range(zone_map_ranges(with_query_pred.get(), {query_hit.get()}, del_miss2.get()));
}

// A call that carries no delete predicate must not be read as "no delete condition touches this
// column": there are paths (zone-map config off, read-state-cache replay) where _del_predicates is
// empty even though the tablet has delete predicates, and the runtime filter pass still calls in
// with a null argument. Naively writing `_may_contain_deleted_row = del != nullptr && filter()`
// would clear the flag here and let already-deleted rows through.
TEST_F(DefaultValueColumnIteratorTest, delete_flag_survives_a_null_delete_predicate_call) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    auto iter = make_iter(true, "42", false, type_info);

    std::unique_ptr<ColumnPredicate> del_hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    expect_full_range(zone_map_ranges(iter.get(), {}, del_hit.get()));

    // SegmentIterator::_apply_del_predicate() shape: the delete group arrives in |predicates| and the
    // delete predicate argument is null.
    std::unique_ptr<ColumnPredicate> child(new_column_eq_predicate(type_info, 0, Slice("42")));
    ColumnOrPredicate or_pred(type_info, 0);
    or_pred.add_child(child.get());
    const Range<> bound(0, kNumRows);
    expect_full_range(zone_map_ranges(iter.get(), {&or_pred}, nullptr, CompoundNodeType::OR, &bound));

    ASSERT_EQ(DEL_PARTIAL_SATISFIED, read_delete_state(iter.get(), TYPE_INT));

    // A null delete predicate is conservative on its own too, even when nothing proved a hit first.
    auto fresh = make_iter(true, "42", false, type_info);
    expect_full_range(zone_map_ranges(fresh.get(), {}, nullptr));
    ASSERT_EQ(DEL_PARTIAL_SATISFIED, read_delete_state(fresh.get(), TYPE_INT));
}

// Pins the OR-accumulate itself: a second call carrying a delete predicate that cannot match must
// not clear a hit the first call proved. No current SegmentIterator call site produces this ordering
// (they all resolve the same _del_predicates[cid] entry, so repeated calls agree), so this asserts
// the function's contract rather than a reachable sequence -- but it is what makes replacing `|=`
// with `=` fail instead of shipping silently.
TEST_F(DefaultValueColumnIteratorTest, delete_flag_accumulates_across_differing_predicates) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    auto iter = make_iter(true, "42", false, type_info);

    std::unique_ptr<ColumnPredicate> del_hit(new_column_eq_predicate(type_info, 0, Slice("42")));
    expect_full_range(zone_map_ranges(iter.get(), {}, del_hit.get()));

    std::unique_ptr<ColumnPredicate> del_miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_full_range(zone_map_ranges(iter.get(), {}, del_miss.get()));

    ASSERT_EQ(DEL_PARTIAL_SATISFIED, read_delete_state(iter.get(), TYPE_INT));
}

// _apply_del_predicate's shape: the delete group arrives in |predicates|, so an empty range there
// means "no row of this column can be deleted", not "no row survives".
TEST_F(DefaultValueColumnIteratorTest, delete_group_in_predicates_collapses_range) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    const Range<> bound(0, kNumRows);

    auto iter = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> child(new_column_eq_predicate(type_info, 0, Slice("7")));
    ColumnOrPredicate or_pred(type_info, 0);
    or_pred.add_child(child.get());
    expect_pruned(zone_map_ranges(iter.get(), {&or_pred}, nullptr, CompoundNodeType::OR, &bound));
}

// A runtime-filter placeholder never reads the zone-map Datum, so it must not disable folding for
// the real predicates beside it. On a DECIMAL column the placeholder's TypeInfo carries no
// precision/scale, which is exactly where a strict type gate would silently give up.
TEST_F(DefaultValueColumnIteratorTest, placeholder_predicate_does_not_disable_folding) {
    TypeInfoPtr type_info = get_type_info(TYPE_DECIMAL64, 10, 2);
    auto iter = make_iter(true, "1.23", false, type_info);

    std::unique_ptr<ColumnPredicate> placeholder(new_column_placeholder_predicate(get_type_info(TYPE_DECIMAL64), 0));
    std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("9.99")));
    expect_pruned(zone_map_ranges(iter.get(), {placeholder.get(), miss.get()}, nullptr, CompoundNodeType::AND));

    // Under OR the placeholder answers "keep", so nothing may be pruned.
    auto iter2 = make_iter(true, "1.23", false, type_info);
    std::unique_ptr<ColumnPredicate> miss2(new_column_eq_predicate(type_info, 0, Slice("9.99")));
    expect_full_range(zone_map_ranges(iter2.get(), {placeholder.get(), miss2.get()}, nullptr, CompoundNodeType::OR));
}

TEST_F(DefaultValueColumnIteratorTest, config_off_restores_legacy_behaviour) {
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    const bool saved = config::enable_default_value_column_zonemap_filter;
    config::enable_default_value_column_zonemap_filter = false;
    DeferOp reset([&]() { config::enable_default_value_column_zonemap_filter = saved; });

    auto iter = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_full_range(zone_map_ranges(iter.get(), {miss.get()}));

    auto del_iter = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> del_miss(new_column_eq_predicate(type_info, 0, Slice("7")));
    expect_full_range(zone_map_ranges(del_iter.get(), {}, del_miss.get()));
    ASSERT_EQ(DEL_PARTIAL_SATISFIED, read_delete_state(del_iter.get(), TYPE_INT));

    // The fallback must honour src_range too, not widen it back to [0, _num_rows).
    const Range<> src(3, 7);
    auto bounded_iter = make_iter(true, "42", false, type_info);
    std::unique_ptr<ColumnPredicate> miss2(new_column_eq_predicate(type_info, 0, Slice("7")));
    SparseRange<> bounded = zone_map_ranges(bounded_iter.get(), {miss2.get()}, nullptr, CompoundNodeType::AND, &src);
    ASSERT_EQ(1u, bounded.size());
    ASSERT_EQ(4u, bounded.span_size());
}

// A CHAR default value whose column declares no width.
//
// The width handed to this iterator is TabletColumn::length(), an int32_t. A materialized CHAR
// column always declares one in [1, 255], but an extended JSON subfield column does not: it is
// minted per scan from the query's cast target type, and `CAST(j->'$.x' AS char)` declares no
// length, so the frontend sends -1. The constructor takes the width as size_t, so that -1 arrived
// as ~SIZE_MAX and cast back to a negative int32_t inside init(): _pool.allocate() handed back a
// non-null pointer for a nonsensical size, the null check did not fire, and the memset walked off
// the end of the pool -- SIGSEGV, taking the whole BE down.
TEST_F(DefaultValueColumnIteratorTest, char_default_value_without_declared_length) {
    // Mint the width through TabletColumn, the way the extended-column producers do, so the
    // int32_t -> size_t conversion under test is the production one.
    TabletColumn column;
    column.set_unique_id(0);
    column.set_name("j.f2");
    column.set_type(TYPE_CHAR);
    column.set_is_nullable(true);
    column.set_length(-1);
    ASSERT_EQ(-1, column.length());

    DefaultValueColumnIterator iter(true, "hello", true, get_type_info(TYPE_CHAR), column.length(), 3);
    ColumnIteratorOptions opts;
    ASSERT_TRUE(iter.init(opts).ok());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor::create_char_type(-1), true);
    size_t num_rows = 3;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_EQ(3, dst->size());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_FALSE(dst->is_null(i));
        // No declared width means nothing to pad out to, so the value comes back as it is -- which is
        // also what the same subfield reads back out of a segment that does store it.
        ASSERT_EQ("hello", dst->get(i).get_slice().to_string());
    }
}

// The other side of the guard above: a CHAR column that does declare a width still pads the default
// value out to it, because that is how a materialized CHAR column is stored.
TEST_F(DefaultValueColumnIteratorTest, char_default_value_keeps_declared_padding) {
    DefaultValueColumnIterator iter(true, "hello", true, get_type_info(TYPE_CHAR), 20, 2);
    ColumnIteratorOptions opts;
    ASSERT_TRUE(iter.init(opts).ok());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor::create_char_type(20), true);
    size_t num_rows = 2;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_EQ(2, dst->size());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_EQ(std::string("hello") + std::string(15, '\0'), dst->get(i).get_slice().to_string());
    }
}

// A string column declared `DEFAULT 'NULL'` holds the four-character string "NULL", which is what an INSERT
// that leaves the column out writes. FE sends no default at all for `DEFAULT NULL` (Column.toThrift() leaves
// TColumn.default_value unset), so the text of a declared default never means SQL NULL. Both ways BE fills
// a default must return the string: a scan of a segment written before the column was added, and a partial
// update that inserts a new key (fetch_values_by_rowid with no rowids).
TEST_F(DefaultValueColumnIteratorTest, string_null_default_is_a_string) {
    const TypeDescriptor varchar_type = TypeDescriptor::create_varchar_type(10);
    for (bool is_nullable : {true, false}) {
        SCOPED_TRACE(is_nullable);
        DefaultValueColumnIterator iter(true, "NULL", is_nullable, get_type_info(TYPE_VARCHAR), 10, 4);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
        ASSERT_FALSE(iter.only_nulls());

        MutableColumnPtr scanned = ColumnHelper::create_column(varchar_type, is_nullable);
        size_t num_rows = 4;
        ASSERT_TRUE(iter.next_batch(&num_rows, scanned.get()).ok());
        ASSERT_EQ(4, scanned->size());
        ASSERT_FALSE(scanned->has_null());
        for (size_t i = 0; i < scanned->size(); i++) {
            ASSERT_EQ("NULL", scanned->get(i).get_slice().to_string());
        }

        MutableColumnPtr filled = ColumnHelper::create_column(varchar_type, is_nullable);
        ASSERT_TRUE(iter.fetch_values_by_rowid(nullptr, 3, filled.get()).ok());
        ASSERT_EQ(3, filled->size());
        ASSERT_FALSE(filled->has_null());
        for (size_t i = 0; i < filled->size(); i++) {
            ASSERT_EQ("NULL", filled->get(i).get_slice().to_string());
        }
    }

    // Only a nullable column without a declared default reads NULL.
    DefaultValueColumnIterator no_default(false, "", true, get_type_info(TYPE_VARCHAR), 10, 2);
    ASSERT_TRUE(no_default.init(ColumnIteratorOptions()).ok());
    ASSERT_TRUE(no_default.only_nulls());
    MutableColumnPtr nulls = ColumnHelper::create_column(varchar_type, true);
    size_t num_rows = 2;
    ASSERT_TRUE(no_default.next_batch(&num_rows, nulls.get()).ok());
    ASSERT_EQ(2, nulls->size());
    ASSERT_TRUE(nulls->is_null(0));
    ASSERT_TRUE(nulls->is_null(1));
}

// CHAR pads the string default 'NULL' out to the declared width like any other string default.
TEST_F(DefaultValueColumnIteratorTest, char_null_default_is_a_padded_string) {
    DefaultValueColumnIterator iter(true, "NULL", true, get_type_info(TYPE_CHAR), 8, 2);
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor::create_char_type(8), true);
    size_t num_rows = 2;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_EQ(2, dst->size());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_FALSE(dst->is_null(i));
        ASSERT_EQ(std::string("NULL") + std::string(4, '\0'), dst->get(i).get_slice().to_string());
    }
}

// A JSON column's default 'NULL' is the same text. An INSERT that leaves the column out writes
// CAST('NULL' AS JSON), which parse_json_or_string() makes the JSON string "NULL", so the filled default is
// that JSON string too, not SQL NULL.
TEST_F(DefaultValueColumnIteratorTest, json_null_text_default_is_a_json_string) {
    DefaultValueColumnIterator iter(true, "NULL", true, get_type_info(TYPE_JSON), 0, 2);
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    ASSERT_FALSE(iter.only_nulls());

    MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor(TYPE_JSON), true);
    size_t num_rows = 2;
    ASSERT_TRUE(iter.next_batch(&num_rows, dst.get()).ok());
    ASSERT_EQ(2, dst->size());
    const JsonValue expected = JsonValue::parse_json_or_string(Slice("NULL")).value();
    ASSERT_EQ(R"("NULL")", expected.to_string().value());
    for (size_t i = 0; i < dst->size(); i++) {
        ASSERT_FALSE(dst->is_null(i));
        ASSERT_EQ(expected, *dst->get(i).get_json());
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
        TypeDescriptor::create_map_type(TypeDescriptor::create_varchar_type(64), TYPE_INT_DESC);

// ROOT -> |type|
std::unique_ptr<ColumnAccessPath> make_path(TAccessPathType::type type) {
    auto root = ColumnAccessPath::create(TAccessPathType::type::ROOT, "c", 0).value();
    root->children().emplace_back(ColumnAccessPath::create(type, "p", 0).value());
    return root;
}

ArrayColumn* array_of(Column* column) {
    return down_cast<ArrayColumn*>(down_cast<NullableColumn*>(column)->data_column_raw_ptr());
}

MapColumn* map_of(Column* column) {
    return down_cast<MapColumn*>(down_cast<NullableColumn*>(column)->data_column_raw_ptr());
}

} // namespace

TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_null_default) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(false, "", true, array_varchar_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

    MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
    size_t n = 4;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    ASSERT_EQ(4, column->size());
    ASSERT_TRUE(column->has_null());
    ASSERT_TRUE(column->is_null(3));
    auto* array = array_of(column.get());
    ASSERT_EQ(0, array->offsets().get_data().back());
    ASSERT_TRUE(array->elements_column()->is_constant());
    ASSERT_EQ(0, array->elements_column()->size());
}

TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_value_default) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(true, R"(["a", "bb"])", true, array_varchar_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

    MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());
    ASSERT_TRUE(iter.next_batch(SparseRange<>(3, 5), column.get()).ok());

    ASSERT_EQ(5, column->size());
    ASSERT_FALSE(column->has_null());
    auto* array = array_of(column.get());
    const auto& offsets = array->offsets().get_data();
    for (size_t i = 0; i < 5; ++i) {
        ASSERT_EQ(2, offsets[i + 1] - offsets[i]);
    }
    ASSERT_TRUE(array->elements_column()->is_constant());
    ASSERT_EQ(10, array->elements_column()->size());
}

// The chunks of one scan are appended into one another (ChunkPipelineAccumulator), in either order, whether
// they come from a segment that stores the column or from one that lacks it.
TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_appends_with_stored_column) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(true, R"(["a"])", true, array_varchar_type_info(), 24, 10, path.get());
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
        ASSERT_EQ(3, array->offsets().get_data().back());
        ASSERT_TRUE(array->elements_column()->is_constant());
        ASSERT_EQ(3, array->elements_column()->size());
    }
}

// A path that reads the elements, or no path, still gets the default value itself.
TEST_F(DefaultValueColumnIteratorTest, array_default_read_in_full) {
    auto all_path = make_path(TAccessPathType::type::ALL);
    for (const ColumnAccessPath* path :
         {static_cast<const ColumnAccessPath*>(nullptr), static_cast<const ColumnAccessPath*>(all_path.get())}) {
        DefaultValueColumnIterator iter(true, R"(["a", "bb"])", true, array_varchar_type_info(), 24, 10, path);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
        MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
        size_t n = 3;
        ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

        auto* array = array_of(column.get());
        ASSERT_FALSE(array->elements_column()->is_constant());
        ASSERT_EQ(6, array->elements_column()->size());
        ASSERT_EQ("bb", array->elements_column()->get(1).get_slice().to_string());
    }
}

TEST_F(DefaultValueColumnIteratorTest, map_key_path_reads_keys_only) {
    auto path = make_path(TAccessPathType::type::KEY);
    DefaultValueColumnIterator iter(true, R"({"a": 1, "b": 2})", true, map_varchar_int_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    MutableColumnPtr column = ColumnHelper::create_column(kMapVarcharInt, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    auto* map = map_of(column.get());
    ASSERT_EQ(6, map->offsets_column()->get_data().back());
    ASSERT_FALSE(map->keys_column()->is_constant());
    ASSERT_EQ(6, map->keys_column()->size());
    ASSERT_EQ("b", map->keys_column()->get(5).get_slice().to_string());
    ASSERT_TRUE(map->values_column()->is_constant());
    ASSERT_EQ(6, map->values_column()->size());
}

TEST_F(DefaultValueColumnIteratorTest, map_offset_path_reads_neither_keys_nor_values) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(true, R"({"a": 1, "b": 2})", true, map_varchar_int_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    MutableColumnPtr column = ColumnHelper::create_column(kMapVarcharInt, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    auto* map = map_of(column.get());
    ASSERT_EQ(6, map->offsets_column()->get_data().back());
    ASSERT_TRUE(map->keys_column()->is_constant());
    ASSERT_EQ(6, map->keys_column()->size());
    ASSERT_TRUE(map->values_column()->is_constant());
    ASSERT_EQ(6, map->values_column()->size());
}

template <typename Span>
std::vector<typename Span::value_type> to_vector(const Span& span) {
    return {span.begin(), span.end()};
}

// Reading a part of the value must not change what that part says: the offsets of an ARRAY, and the keys and
// offsets of a MAP, are the same as when the whole default value is read.
TEST_F(DefaultValueColumnIteratorTest, part_of_default_value_matches_full_read) {
    struct Case {
        TypeInfoPtr type_info;
        TypeDescriptor desc;
        std::string default_value;
        TAccessPathType::type path_type;
    };
    std::vector<Case> cases = {
            {array_varchar_type_info(), kArrayVarchar, R"(["a", "", "ccc"])", TAccessPathType::type::OFFSET},
            {array_varchar_type_info(), kArrayVarchar, "[]", TAccessPathType::type::OFFSET},
            {map_varchar_int_type_info(), kMapVarcharInt, R"({"a": 1, "b": 2})", TAccessPathType::type::KEY},
            {map_varchar_int_type_info(), kMapVarcharInt, R"({"a": 1, "b": 2})", TAccessPathType::type::OFFSET},
            {map_varchar_int_type_info(), kMapVarcharInt, "{}", TAccessPathType::type::KEY},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.default_value);
        auto read = [&](const ColumnAccessPath* path) {
            DefaultValueColumnIterator iter(true, c.default_value, true, c.type_info, 24, 10, path);
            CHECK(iter.init(ColumnIteratorOptions()).ok());
            MutableColumnPtr column = ColumnHelper::create_column(c.desc, true);
            size_t n = 3;
            CHECK(iter.next_batch(&n, column.get()).ok());
            CHECK(iter.next_batch(SparseRange<>(3, 5), column.get()).ok());
            return column;
        };
        auto path = make_path(c.path_type);
        MutableColumnPtr part = read(path.get());
        MutableColumnPtr full = read(nullptr);
        ASSERT_EQ(full->size(), part->size());

        if (c.desc.type == TYPE_ARRAY) {
            ASSERT_EQ(to_vector(array_of(full.get())->offsets().get_data()),
                      to_vector(array_of(part.get())->offsets().get_data()));
            ASSERT_TRUE(array_of(part.get())->elements_column()->is_constant());
            ASSERT_EQ(array_of(full.get())->elements_column()->size(), array_of(part.get())->elements_column()->size());
        } else {
            auto* full_map = map_of(full.get());
            auto* part_map = map_of(part.get());
            ASSERT_EQ(to_vector(full_map->offsets_column()->get_data()),
                      to_vector(part_map->offsets_column()->get_data()));
            if (c.path_type == TAccessPathType::type::KEY) {
                ASSERT_FALSE(part_map->keys_column()->is_constant());
                for (size_t i = 0; i < full_map->keys_column()->size(); ++i) {
                    ASSERT_EQ(full_map->keys_column()->debug_item(i), part_map->keys_column()->debug_item(i));
                }
            } else {
                ASSERT_TRUE(part_map->keys_column()->is_constant());
            }
            ASSERT_TRUE(part_map->values_column()->is_constant());
            ASSERT_EQ(full_map->values_column()->size(), part_map->values_column()->size());
        }
    }
}

// A NOT NULL column with a default value: the destination is not nullable.
TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_not_null_default) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(true, R"(["x"])", false, array_varchar_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

    MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, false);
    size_t n = 4;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    auto* array = down_cast<ArrayColumn*>(column.get());
    ASSERT_EQ(4, array->size());
    ASSERT_EQ(4, array->offsets().get_data().back());
    ASSERT_TRUE(array->elements_column()->is_constant());
    ASSERT_EQ(4, array->elements_column()->size());
}

// The default value of an ARRAY, MAP or STRUCT column reaches the iterator as the JSON form of the evaluated
// default expression, in which a NULL element, MAP value or STRUCT field is a JSON null. A segment that does not
// store the column must read it back as NULL, as a segment that stores the default value does.
TEST_F(DefaultValueColumnIteratorTest, null_inside_complex_default_value) {
    const TypeDescriptor array_int = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    const TypeDescriptor array_decimal =
            TypeDescriptor::create_array_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2));
    const TypeDescriptor array_boolean = TypeDescriptor::create_array_type(TYPE_BOOLEAN_DESC);
    const TypeDescriptor array_date = TypeDescriptor::create_array_type(TYPE_DATE_DESC);
    const TypeDescriptor array_datetime = TypeDescriptor::create_array_type(TYPE_DATETIME_DESC);
    const TypeDescriptor array_array_int = TypeDescriptor::create_array_type(array_int);
    const TypeDescriptor struct_int_varchar =
            TypeDescriptor::create_struct_type({"f1", "f2"}, {TYPE_INT_DESC, TypeDescriptor::create_varchar_type(64)});

    struct Case {
        TypeDescriptor desc;
        std::string default_value;
        Datum expected;
    };
    std::vector<Case> cases = {
            {kArrayVarchar, R"(["a", null])", Datum(DatumArray{Datum(Slice("a")), Datum()})},
            {kArrayVarchar, "[null]", Datum(DatumArray{Datum()})},
            {array_int, "[1, null, 3]", Datum(DatumArray{Datum(int32_t{1}), Datum(), Datum(int32_t{3})})},
            {array_boolean, "[true, null]", Datum(DatumArray{Datum(true), Datum()})},
            {array_decimal, R"(["1.50", null])", Datum(DatumArray{Datum(int64_t{150}), Datum()})},
            {array_date, R"(["2024-01-02", null])", Datum(DatumArray{Datum(DateValue::create(2024, 1, 2)), Datum()})},
            {array_datetime, R"([null, "2024-01-02 03:04:05"])",
             Datum(DatumArray{Datum(), Datum(TimestampValue::create(2024, 1, 2, 3, 4, 5, 0))})},
            {array_array_int, "[[1, null], null]",
             Datum(DatumArray{Datum(DatumArray{Datum(int32_t{1}), Datum()}), Datum()})},
            {kMapVarcharInt, R"({"a": null, "b": 2})",
             Datum(DatumMap{{DatumKey(Slice("a")), Datum()}, {DatumKey(Slice("b")), Datum(int32_t{2})}})},
            {struct_int_varchar, R"([null, "x"])", Datum(DatumStruct{Datum(), Datum(Slice("x"))})},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.default_value);
        MutableColumnPtr expected = ColumnHelper::create_column(c.desc, true);
        expected->append_datum(c.expected);
        ASSERT_EQ(1, expected->size());

        DefaultValueColumnIterator iter(true, c.default_value, true, get_type_info(c.desc), 24, 10);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
        ASSERT_FALSE(iter.only_nulls());
        MutableColumnPtr column = ColumnHelper::create_column(c.desc, true);
        size_t n = 2;
        ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());
        ASSERT_TRUE(iter.next_batch(SparseRange<>(2, 3), column.get()).ok());

        ASSERT_EQ(3, column->size());
        for (size_t i = 0; i < column->size(); ++i) {
            ASSERT_FALSE(column->is_null(i));
            ASSERT_EQ(expected->debug_item(0), column->debug_item(i));
        }
    }
}

// A default value whose text the column type cannot parse makes the whole default NULL.
TEST_F(DefaultValueColumnIteratorTest, unparsable_complex_default_value_is_null) {
    const TypeDescriptor array_int = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    const TypeDescriptor array_decimal =
            TypeDescriptor::create_array_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2));
    const TypeDescriptor map_decimal_int = TypeDescriptor::create_map_type(
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2), TYPE_INT_DESC);
    for (const auto& [desc, default_value] :
         std::vector<std::pair<TypeDescriptor, std::string>>{{array_decimal, R"(["1.50", "x"])"},
                                                             {map_decimal_int, R"({"x": 1})"},
                                                             {array_int, "[[1]]"},
                                                             {array_int, R"([{"a": 1}])"}}) {
        SCOPED_TRACE(default_value);
        DefaultValueColumnIterator iter(true, default_value, true, get_type_info(desc), 24, 10);
        ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
        ASSERT_TRUE(iter.only_nulls());
        MutableColumnPtr column = ColumnHelper::create_column(desc, true);
        size_t n = 2;
        ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());
        ASSERT_EQ(2, column->size());
        ASSERT_TRUE(column->is_null(0));
        ASSERT_TRUE(column->is_null(1));
    }
}

namespace {

// Encodes |value| as the default value of a column of type |desc| is stored, with cast_type_to_json_str on a
// one-row column, then reads it back from a segment that lacks the column. The value read must be |value|.
void expect_default_round_trip(const TypeDescriptor& desc, const Datum& value) {
    MutableColumnPtr mutable_original = ColumnHelper::create_column(desc, true);
    mutable_original->append_datum(value);
    ColumnPtr original = std::move(mutable_original);
    auto json_or = cast_type_to_json_str(original, 0, true);
    ASSERT_TRUE(json_or.ok()) << json_or.status();
    SCOPED_TRACE(json_or.value());

    DefaultValueColumnIterator iter(true, json_or.value(), true, get_type_info(desc), 24, 10);
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());
    ASSERT_FALSE(iter.only_nulls());
    MutableColumnPtr column = ColumnHelper::create_column(desc, true);
    size_t n = 2;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());
    ASSERT_EQ(2, column->size());
    for (size_t i = 0; i < column->size(); ++i) {
        ASSERT_EQ(original->debug_item(0), column->debug_item(i));
    }
}

} // namespace

// Every scalar type a complex default value can hold reads back as the value cast_type_to_json_str wrote.
TEST_F(DefaultValueColumnIteratorTest, complex_default_value_round_trip) {
    auto array_of_type = [](const TypeDescriptor& element) { return TypeDescriptor::create_array_type(element); };
    auto array_datum = [](std::vector<Datum> elements) { return Datum(DatumArray(std::move(elements))); };
    const TypeDescriptor largeint(TYPE_LARGEINT);
    const TypeDescriptor json(TYPE_JSON);
    const TypeDescriptor decimal32 = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 9);
    const TypeDescriptor decimal64 = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 4);
    const TypeDescriptor decimal128 = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 0);
    const TypeDescriptor decimal256 = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL256, 76, 20);
    const DateValue date = DateValue::create(2024, 1, 2);
    const int128_t int128_max = std::numeric_limits<int128_t>::max();
    const int128_t int128_min = std::numeric_limits<int128_t>::min();
    const int128_t decimal128_max = get_scale_factor<int128_t>(38) - 1;
    const int256_t decimal256_max = get_scale_factor<int256_t>(76) - int256_t(1);
    JsonValue json_value = JsonValue::parse(R"({"a": [1, "x"]})").value();

    struct Case {
        TypeDescriptor desc;
        Datum value;
    };
    std::vector<Case> cases = {
            {array_of_type(TYPE_BOOLEAN_DESC), array_datum({Datum(true), Datum(false), Datum()})},
            {array_of_type(TYPE_TINYINT_DESC), array_datum({Datum(int8_t{-128}), Datum(int8_t{127})})},
            {array_of_type(TYPE_SMALLINT_DESC), array_datum({Datum(int16_t{-32768}), Datum(int16_t{32767})})},
            {array_of_type(TYPE_INT_DESC),
             array_datum({Datum(std::numeric_limits<int32_t>::min()), Datum(std::numeric_limits<int32_t>::max())})},
            {array_of_type(TYPE_BIGINT_DESC),
             array_datum({Datum(std::numeric_limits<int64_t>::min()), Datum(std::numeric_limits<int64_t>::max())})},
            {array_of_type(largeint), array_datum({Datum(int128_min), Datum(int128_max), Datum(int128_t{0})})},
            {array_of_type(TYPE_FLOAT_DESC),
             array_datum({Datum(1.5f), Datum(-3.25e-20f), Datum(std::numeric_limits<float>::max())})},
            {array_of_type(TYPE_DOUBLE_DESC),
             array_datum({Datum(1e300), Datum(-2.5e-300), Datum(0.1), Datum(std::numeric_limits<double>::max())})},
            {array_of_type(decimal32), array_datum({Datum(int32_t{999999999}), Datum(int32_t{-999999999})})},
            {array_of_type(decimal64),
             array_datum({Datum(int64_t{999999999999999999}), Datum(int64_t{-999999999999999999})})},
            {array_of_type(decimal128), array_datum({Datum(decimal128_max), Datum(int128_t{-decimal128_max})})},
            {array_of_type(decimal256), array_datum({Datum(decimal256_max), Datum(int256_t{-decimal256_max})})},
            {array_of_type(TYPE_DATE_DESC),
             array_datum({Datum(DateValue::create(1, 1, 1)), Datum(DateValue::create(9999, 12, 31))})},
            {array_of_type(TYPE_DATETIME_DESC), array_datum({Datum(TimestampValue::create(2024, 1, 2, 3, 4, 5, 123456)),
                                                             Datum(TimestampValue::create(2024, 1, 2, 3, 4, 5, 0))})},
            {array_of_type(TypeDescriptor::create_char_type(10)), array_datum({Datum(Slice("ab")), Datum()})},
            {array_of_type(TypeDescriptor::create_varchar_type(64)),
             array_datum({Datum(Slice("")), Datum(Slice("a\"b\\c")), Datum(Slice("\xe4\xb8\xad"))})},
            {array_of_type(json), array_datum({Datum(&json_value)})},
            {array_of_type(array_of_type(TYPE_DATE_DESC)),
             array_datum({array_datum({Datum(date), Datum()}), Datum(), array_datum({})})},
            {TypeDescriptor::create_map_type(TYPE_INT_DESC, TypeDescriptor::create_varchar_type(64)),
             Datum(DatumMap{{DatumKey(int32_t{-2}), Datum()}, {DatumKey(int32_t{1}), Datum(Slice("a"))}})},
            {TypeDescriptor::create_map_type(TYPE_DATE_DESC, TYPE_INT_DESC),
             Datum(DatumMap{{DatumKey(date.julian()), Datum(int32_t{1})}})},
            {TypeDescriptor::create_map_type(largeint, TYPE_INT_DESC),
             Datum(DatumMap{{DatumKey(int128_min), Datum(int32_t{1})}})},
            {TypeDescriptor::create_map_type(decimal64, TYPE_INT_DESC),
             Datum(DatumMap{{DatumKey(int64_t{-12345}), Datum(int32_t{1})}})},
            {TypeDescriptor::create_map_type(TypeDescriptor::create_varchar_type(64), array_of_type(TYPE_INT_DESC)),
             Datum(DatumMap{{DatumKey(Slice("a")), Datum()}, {DatumKey(Slice("b")), array_datum({Datum()})}})},
            {TypeDescriptor::create_struct_type(
                     {"a", "b", "c"}, {TYPE_INT_DESC, TYPE_DATE_DESC, TypeDescriptor::create_varchar_type(64)}),
             Datum(DatumStruct{Datum(int32_t{1}), Datum(), Datum(Slice("x"))})},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.desc.debug_string());
        expect_default_round_trip(c.desc, c.value);
    }
}

// Reading only the offsets of an ARRAY default value with a NULL element counts the NULL element.
TEST_F(DefaultValueColumnIteratorTest, offsets_only_array_default_with_null_element) {
    auto path = make_path(TAccessPathType::type::OFFSET);
    DefaultValueColumnIterator iter(true, R"(["a", null])", true, array_varchar_type_info(), 24, 10, path.get());
    ASSERT_TRUE(iter.init(ColumnIteratorOptions()).ok());

    MutableColumnPtr column = ColumnHelper::create_column(kArrayVarchar, true);
    size_t n = 3;
    ASSERT_TRUE(iter.next_batch(&n, column.get()).ok());

    ASSERT_EQ(3, column->size());
    ASSERT_FALSE(column->has_null());
    ASSERT_EQ(6, array_of(column.get())->offsets().get_data().back());
}

} // namespace starrocks
