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

#include "formats/parquet/complex_column_reader.h"

#include <gtest/gtest.h>

#include <limits>
#include <optional>
#include <set>

#include "base/testutil/assert.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/variant_encoder.h"
#include "column/variant_path_parser.h"
#include "common/object_pool.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "formats/parquet/column_reader_factory.h"
#include "formats/parquet/metadata.h"
#include "formats/parquet/scalar_column_reader.h"
#include "formats/parquet/schema.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "storage_primitive/column_expr_predicate.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/predicate_tree/predicate_tree_fwd.h"
#include "testutil/exprs_test_helper.h"
#include "types/type_descriptor.h"
#include "types/type_info.h"
#include "types/variant.h"

namespace starrocks::parquet {

namespace {

VariantRowValue parse_variant_json(std::string_view json_text) {
    auto row = VariantEncoder::encode_json_text_to_variant(json_text);
    EXPECT_TRUE(row.ok()) << row.status().to_string();
    return std::move(row).value();
}

std::string nullable_variant_json_at(const Column* column, size_t row) {
    auto* nullable = down_cast<const NullableColumn*>(column);
    EXPECT_NE(nullable, nullptr);
    EXPECT_FALSE(nullable->is_null(row));

    auto* variant = down_cast<const VariantColumn*>(nullable->data_column().get());
    VariantRowValue out;
    EXPECT_TRUE(variant->try_materialize_row(row, &out));

    auto json = out.to_json();
    EXPECT_TRUE(json.ok()) << json.status().to_string();
    return std::move(json).value();
}

// Build a ShreddedFieldNode for the given path.
ShreddedFieldNode make_node(const std::string& full_path,
                            ShreddedFieldNode::Kind kind = ShreddedFieldNode::Kind::NONE) {
    ShreddedFieldNode node;
    node.name = full_path;
    node.full_path = full_path;
    auto parsed = VariantPathParser::parse_shredded_path(std::string_view(full_path));
    EXPECT_TRUE(parsed.ok()) << parsed.status().to_string();
    node.parsed_full_path = std::move(parsed).value();
    node.kind = kind;
    return node;
}

// Create a NullableColumn<BinaryColumn> with one row whose bytes are the variant value
// portion of the encoded JSON row.
ColumnPtr make_variant_value_column(std::string_view json_text) {
    auto row = parse_variant_json(json_text);
    auto value_raw = row.get_value().raw();
    auto col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    Slice slice(value_raw.data(), value_raw.size());
    col->as_mutable_ptr()->append_datum(Datum(slice));
    return col;
}

// Create a one-row NullableColumn<BinaryColumn> that is null.
ColumnPtr make_null_binary_column() {
    auto col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    col->as_mutable_ptr()->append_nulls(1);
    return col;
}

// Create a NullableColumn for TYPE_BIGINT with one null row.
ColumnPtr make_null_bigint_column() {
    auto col = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    col->as_mutable_ptr()->append_nulls(1);
    return col;
}

class FailingConvertPredicate final : public ColumnPredicate {
public:
    explicit FailingConvertPredicate(const TypeInfoPtr& type_info) : ColumnPredicate(type_info, 0) {}

    Status evaluate(const Column*, uint8_t*, uint16_t, uint16_t) const override {
        return Status::NotSupported("test only");
    }
    Status evaluate_and(const Column*, uint8_t*, uint16_t, uint16_t) const override {
        return Status::NotSupported("test only");
    }
    Status evaluate_or(const Column*, uint8_t*, uint16_t, uint16_t) const override {
        return Status::NotSupported("test only");
    }
    bool can_vectorized() const override { return true; }
    PredicateType type() const override { return PredicateType::kGT; }
    Status convert_to(const ColumnPredicate**, const TypeInfoPtr&, ObjectPool*) const override {
        return Status::NotSupported("failing test predicate");
    }
};

} // namespace

// ─── existing test ──────────────────────────────────────────────────────────

TEST(ParquetComplexColumnReaderTest, AppendVariantBindingFromStructNode) {
    ShreddedFieldNode salary_node;
    salary_node.name = "salary";
    salary_node.full_path = "profile.salary";
    auto salary_path = VariantPathParser::parse_shredded_path(std::string_view("profile.salary"));
    ASSERT_TRUE(salary_path.ok()) << salary_path.status().to_string();
    salary_node.parsed_full_path = std::move(salary_path).value();
    salary_node.kind = ShreddedFieldNode::Kind::SCALAR;
    salary_node.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    salary_node.typed_value_column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    salary_node.typed_value_column->as_mutable_ptr()->append_datum(Datum(int64_t{100}));

    ShreddedFieldNode profile_node;
    profile_node.name = "profile";
    profile_node.full_path = "profile";
    auto profile_path = VariantPathParser::parse_shredded_path(std::string_view("profile"));
    ASSERT_TRUE(profile_path.ok()) << profile_path.status().to_string();
    profile_node.parsed_full_path = std::move(profile_path).value();
    profile_node.children.emplace_back(std::move(salary_node));

    auto full_row = parse_variant_json(R"({"ignored":1})");
    auto dst = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    TopBinding binding{.kind = TopBinding::Kind::VARIANT,
                       .path = "profile",
                       .type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT),
                       .node = &profile_node};

    auto st = VariantColumnReader::append_variant_binding_row(
            0, binding, full_row.get_metadata().raw(),
            VariantRowRef(full_row.get_metadata().raw(), full_row.get_value().raw()), dst.get());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(1, dst->size());
    ASSERT_EQ(R"({"salary":100})", nullable_variant_json_at(dst.get(), 0));
}

// ─── build_variant_binding_from_node ────────────────────────────────────────

// SCALAR node: typed column is null for this row, no value_column → nullopt  (line 1078)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingScalarNullTypedNoBase) {
    ShreddedFieldNode node = make_node("age", ShreddedFieldNode::Kind::SCALAR);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    node.typed_value_column = make_null_bigint_column();
    // no value_column

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, "");
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    EXPECT_FALSE(result->has_value());
}

// NONE node, no children, has value_column → returns base  (lines 1095-1098)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingNoneNoChildHasBase) {
    auto base_row = parse_variant_json(R"({"x":42})");
    std::string metadata_raw(base_row.get_metadata().raw());

    ShreddedFieldNode node = make_node("obj");
    node.value_column = make_variant_value_column(R"({"x":42})");

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, metadata_raw);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    ASSERT_TRUE(result->has_value());
    auto json = (*result)->to_json();
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    EXPECT_EQ(R"({"x":42})", json.value());
}

// NONE node, no children, no value_column → nullopt  (line 1099)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingNoneNoChildNoBase) {
    ShreddedFieldNode node = make_node("obj");
    // no value_column, no children

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, "");
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    EXPECT_FALSE(result->has_value());
}

// NONE node with children that all return nullopt, parent has value_column → base  (lines 1117-1121)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingNoneWithChildrenAllNullHasBase) {
    auto base_row = parse_variant_json(R"({"a":1})");
    std::string metadata_raw(base_row.get_metadata().raw());

    ShreddedFieldNode child = make_node("obj.k", ShreddedFieldNode::Kind::SCALAR);
    child.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    child.typed_value_column = make_null_bigint_column(); // null → no overlay

    ShreddedFieldNode node = make_node("obj");
    node.value_column = make_variant_value_column(R"({"a":1})");
    node.children.emplace_back(std::move(child));

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, metadata_raw);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    ASSERT_TRUE(result->has_value());
    auto json = (*result)->to_json();
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    EXPECT_EQ(R"({"a":1})", json.value());
}

// NONE node with children that all return nullopt, no value_column → nullopt  (line 1122)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingNoneWithChildrenAllNullNoBase) {
    ShreddedFieldNode child = make_node("obj.k", ShreddedFieldNode::Kind::SCALAR);
    child.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    child.typed_value_column = make_null_bigint_column();

    ShreddedFieldNode node = make_node("obj");
    // no value_column
    node.children.emplace_back(std::move(child));

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, "");
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    EXPECT_FALSE(result->has_value());
}

// ARRAY node: typed column row is null, value_column has data → _rebuild_array_overlay
// returns the base binary  (lines 1083-1084, 823-824)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingArrayNullTypedHasBase) {
    // Encode an array variant as the base fallback.
    auto base_row = parse_variant_json(R"([1,2,3])");
    std::string metadata_raw(base_row.get_metadata().raw());

    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    // typed_value_column exists but this row is null → _rebuild_array_overlay takes the fallback path
    node.typed_value_read_type =
            std::make_unique<TypeDescriptor>(TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY));
    node.typed_value_column = make_null_binary_column();
    // value_column holds the base array binary
    node.value_column = make_variant_value_column(R"([1,2,3])");

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, metadata_raw);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    ASSERT_TRUE(result->has_value());
}

// ARRAY node: typed column row is null and value_column holds a variant null (a JSON null at the array path).
// The null is a value of the field and must be kept: its bytes equal VariantValue::kEmptyValue, which used to be
// mistaken for "no value" and dropped the field from the rebuilt row.
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingArrayNullTypedVariantNullBase) {
    auto base_row = parse_variant_json("null");
    std::string metadata_raw(base_row.get_metadata().raw());

    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    node.typed_value_read_type =
            std::make_unique<TypeDescriptor>(TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY));
    node.typed_value_column = make_null_binary_column();
    node.value_column = make_variant_value_column("null");

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, metadata_raw);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    ASSERT_TRUE(result->has_value());
    EXPECT_EQ("null", (*result)->to_json().value());
}

// ARRAY node: typed column row is null, no value_column → nullopt  (line 826)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingArrayNullTypedNoBase) {
    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    node.typed_value_read_type =
            std::make_unique<TypeDescriptor>(TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY));
    node.typed_value_column = make_null_binary_column();
    // no value_column

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, "");
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    EXPECT_FALSE(result->has_value());
}

// Child path shorter than parent prefix → make_relative_variant_path error  (line 1267)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingChildPathShorterThanPrefix) {
    // Parent has path "a.b" (2 segments); child has path "a" (1 segment) which is shorter.
    ShreddedFieldNode child = make_node("a", ShreddedFieldNode::Kind::SCALAR);
    child.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    child.typed_value_column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    child.typed_value_column->as_mutable_ptr()->append_datum(Datum(int64_t{1}));

    ShreddedFieldNode node = make_node("a.b");
    node.children.emplace_back(std::move(child));

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, "");
    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_internal_error());
}

// ─── append_variant_binding_row ─────────────────────────────────────────────

// node != nullptr, build returns nullopt → null is appended  (lines 1308-1310)
TEST(ParquetComplexColumnReaderTest, AppendVariantBindingRowNulloptResult) {
    ShreddedFieldNode node = make_node("age", ShreddedFieldNode::Kind::SCALAR);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    node.typed_value_column = make_null_bigint_column();

    auto full_row = parse_variant_json(R"({"age":null})");
    auto dst = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    TopBinding binding{.kind = TopBinding::Kind::VARIANT,
                       .path = "age",
                       .type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT),
                       .node = &node};

    auto st = VariantColumnReader::append_variant_binding_row(
            0, binding, full_row.get_metadata().raw(),
            VariantRowRef(full_row.get_metadata().raw(), full_row.get_value().raw()), dst.get());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(1, dst->size());
    EXPECT_TRUE(down_cast<NullableColumn*>(dst.get())->is_null(0));
}

// node == nullptr, valid path, seek succeeds → value is appended  (line 1328)
TEST(ParquetComplexColumnReaderTest, AppendVariantBindingRowNoNodeValidPath) {
    auto full_row = parse_variant_json(R"({"city":"Beijing","code":100})");
    auto dst = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    TopBinding binding{.kind = TopBinding::Kind::VARIANT,
                       .path = "city",
                       .type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT),
                       .node = nullptr,
                       .parsed_path = VariantPath({VariantSegment::make_object("city")})};

    auto st = VariantColumnReader::append_variant_binding_row(
            0, binding, full_row.get_metadata().raw(),
            VariantRowRef(full_row.get_metadata().raw(), full_row.get_value().raw()), dst.get());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(1, dst->size());
    EXPECT_FALSE(down_cast<NullableColumn*>(dst.get())->is_null(0));
}

// ─── encode_datum error paths ───────────────────────────────────────────────

// Helper: TYPE_DECIMAL32 with scale=-1, which encode_datum rejects.
static TypeDescriptor invalid_decimal32_type() {
    TypeDescriptor t;
    t.type = TYPE_DECIMAL32;
    t.scale = -1;
    return t;
}

// Helper: NullableColumn<ArrayColumn> wrapping one row of a given DatumArray.
static ColumnPtr make_typed_array_column(const DatumArray& elems) {
    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto offsets = UInt32Column::create();
    auto array_col = ArrayColumn::create(std::move(elements), std::move(offsets));
    array_col->append_datum(elems);
    auto nullable = NullableColumn::create(std::move(array_col), NullColumn::create());
    nullable->null_column_data().push_back(0);
    return nullable;
}

// SCALAR node: encode_datum fails (invalid decimal type) → error returned  (lines 1069-1070)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingScalarEncodeFail) {
    ShreddedFieldNode node = make_node("x", ShreddedFieldNode::Kind::SCALAR);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(invalid_decimal32_type());
    node.typed_value_column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    node.typed_value_column->as_mutable_ptr()->append_datum(Datum(int64_t{1}));

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, "");
    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_invalid_argument());
}

// append_variant_binding_row: node causes encode error → error propagated  (lines 1305-1306)
TEST(ParquetComplexColumnReaderTest, AppendVariantBindingRowNodeEncodeFail) {
    ShreddedFieldNode node = make_node("x", ShreddedFieldNode::Kind::SCALAR);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(invalid_decimal32_type());
    node.typed_value_column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    node.typed_value_column->as_mutable_ptr()->append_datum(Datum(int64_t{1}));

    auto full_row = parse_variant_json(R"({"x":1})");
    auto dst = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    TopBinding binding{.kind = TopBinding::Kind::VARIANT,
                       .path = "x",
                       .type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT),
                       .node = &node};

    auto st = VariantColumnReader::append_variant_binding_row(
            0, binding, full_row.get_metadata().raw(),
            VariantRowRef(full_row.get_metadata().raw(), full_row.get_value().raw()), dst.get());
    EXPECT_FALSE(st.ok());
}

// ARRAY node Path 2 (scalar array): element type is invalid → encode fails  (lines 951-952, 1087-1089)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingArrayPathTwoEncodeFail) {
    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    TypeDescriptor arr_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY);
    arr_type.children.push_back(invalid_decimal32_type());
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(arr_type);
    node.typed_value_column = make_typed_array_column(DatumArray{Datum(int32_t(1))});
    // no children → Path 2

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, VariantMetadata::kEmptyMetadata);
    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_invalid_argument());
}

// ARRAY node Path 1: SCALAR child has encode error  (lines 1005-1006, 1087-1089)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingArrayScalarChildEncodeFail) {
    ShreddedFieldNode scalar_child = make_node("arr.item.x", ShreddedFieldNode::Kind::SCALAR);
    scalar_child.typed_value_read_type = std::make_unique<TypeDescriptor>(invalid_decimal32_type());
    scalar_child.typed_value_column = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    scalar_child.typed_value_column->as_mutable_ptr()->append_datum(Datum(int64_t{42}));

    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    TypeDescriptor arr_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY);
    arr_type.children.push_back(TYPE_INT_DESC);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(arr_type);
    node.typed_value_column = make_typed_array_column(DatumArray{Datum(int32_t(1))});
    node.children.emplace_back(std::move(scalar_child));

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, VariantMetadata::kEmptyMetadata);
    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_invalid_argument());
}

// ARRAY node Path 1: NONE child has its own children → grandchild recursion  (line 1043)
TEST(ParquetComplexColumnReaderTest, BuildVariantBindingArrayNoneChildWithGrandchildren) {
    // Grandchild: SCALAR, typed_value_column is null → produces no overlay
    ShreddedFieldNode grandchild = make_node("arr.item.sub.leaf", ShreddedFieldNode::Kind::SCALAR);
    grandchild.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    // no typed_value_column → get_non_null_data returns false

    // Child: NONE with grandchild
    ShreddedFieldNode child = make_node("arr.item.sub");
    child.children.emplace_back(std::move(grandchild));

    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    TypeDescriptor arr_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY);
    arr_type.children.push_back(TYPE_INT_DESC);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(arr_type);
    node.typed_value_column = make_typed_array_column(DatumArray{Datum(int32_t(1))});
    node.children.emplace_back(std::move(child));

    auto result = VariantColumnReader::build_variant_binding_from_node(0, node, VariantMetadata::kEmptyMetadata);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    // One null element in the array (no overlays produced)
    ASSERT_TRUE(result->has_value());
}

// node == nullptr, seek on primitive variant (non-object) with key path → seek fails  (lines 1324-1325)
TEST(ParquetComplexColumnReaderTest, AppendVariantBindingRowSeekFail) {
    // A primitive integer row, not an object; seeking key "name" on a non-object value
    // is treated as "path not found" (null result) rather than a hard error.
    // This matches the behaviour of variant_path_reader.cpp which silently returns kMissing.
    auto full_row = parse_variant_json("42");
    auto dst = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    TopBinding binding{.kind = TopBinding::Kind::VARIANT,
                       .path = "name",
                       .type = TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT),
                       .node = nullptr,
                       .parsed_path = VariantPath({VariantSegment::make_object("name")})};

    auto st = VariantColumnReader::append_variant_binding_row(
            0, binding, full_row.get_metadata().raw(),
            VariantRowRef(full_row.get_metadata().raw(), full_row.get_value().raw()), dst.get());
    EXPECT_TRUE(st.ok());
    ASSERT_EQ(1, dst->size());
    EXPECT_TRUE(dst->is_null(0));
}

// ─── VariantVirtualZoneMapReader tests ───────────────────────────────────────
//
// Builds a VariantColumnReader with a single shredded INT32 "age" leaf:
//
//   data (STRUCT)
//     metadata (BYTE_ARRAY, col 0)
//     value    (BYTE_ARRAY, col 1)
//     typed_value (STRUCT)
//       age (STRUCT)
//         value       (BYTE_ARRAY, col 2)
//         typed_value (INT32,      col 3)  <-- zone-map leaf
//
// When stats_on_age_chunk=true, col 3 gets INT32 statistics [20, 24].
// When age_value_all_null=true, the fallback `value` payload for this shredded path is
// marked all-null in the row-group metadata so typed_value statistics are safe to use.
// Caller owns `root_field`: ColumnReaderFactory stores raw pointers into the field tree,
// so it must outlive the returned reader.
static StatusOr<std::unique_ptr<ColumnReader>> make_shredded_variant_reader(
        tparquet::RowGroup& rg, ColumnReaderOptions& opts, ParquetField& root_field, bool stats_on_age_chunk = false,
        bool age_value_all_null = false, bool include_age_value = true) {
    ParquetField meta_f;
    meta_f.name = "metadata";
    meta_f.type = ColumnType::SCALAR;
    meta_f.physical_type = tparquet::Type::BYTE_ARRAY;
    meta_f.physical_column_index = 0;

    ParquetField val_f;
    val_f.name = "value";
    val_f.type = ColumnType::SCALAR;
    val_f.physical_type = tparquet::Type::BYTE_ARRAY;
    val_f.physical_column_index = 1;

    ParquetField age_val_f;
    age_val_f.name = "value";
    age_val_f.type = ColumnType::SCALAR;
    age_val_f.physical_type = tparquet::Type::BYTE_ARRAY;
    age_val_f.physical_column_index = 2;

    ParquetField age_typed_f;
    age_typed_f.name = "typed_value";
    age_typed_f.type = ColumnType::SCALAR;
    age_typed_f.physical_type = tparquet::Type::INT32;
    age_typed_f.physical_column_index = 3;
    {
        tparquet::IntType int_type;
        int_type.__set_bitWidth(32);
        int_type.__set_isSigned(true);
        tparquet::LogicalType logical_type;
        logical_type.__set_INTEGER(int_type);
        age_typed_f.schema_element.__set_logicalType(logical_type);
    }

    ParquetField age_node;
    age_node.name = "age";
    age_node.type = ColumnType::STRUCT;
    age_node.children = include_age_value ? std::vector<ParquetField>{age_val_f, age_typed_f}
                                          : std::vector<ParquetField>{age_typed_f};

    ParquetField tv_struct;
    tv_struct.name = "typed_value";
    tv_struct.type = ColumnType::STRUCT;
    tv_struct.children = {age_node};

    root_field = ParquetField();
    root_field.name = "data";
    root_field.type = ColumnType::VARIANT;
    root_field.children = {meta_f, val_f, tv_struct};

    for (int i = 0; i <= 3; ++i) {
        tparquet::ColumnChunk chunk;
        chunk.__set_file_path("col" + std::to_string(i));
        chunk.file_offset = 0;
        chunk.meta_data.data_page_offset = 4;
        chunk.meta_data.__set_type(i == 3 ? tparquet::Type::INT32 : tparquet::Type::BYTE_ARRAY);
        if ((i == 1 || i == 2) && age_value_all_null) {
            tparquet::Statistics stats;
            stats.__set_null_count(5);
            chunk.meta_data.__set_statistics(stats);
        }
        if (i == 3 && stats_on_age_chunk) {
            int32_t min_val = 20, max_val = 24;
            tparquet::Statistics stats;
            stats.__set_null_count(0);
            stats.__set_min_value(std::string(reinterpret_cast<const char*>(&min_val), sizeof(min_val)));
            stats.__set_max_value(std::string(reinterpret_cast<const char*>(&max_val), sizeof(max_val)));
            chunk.meta_data.__set_statistics(stats);
        }
        rg.columns.emplace_back(std::move(chunk));
    }
    rg.__set_num_rows(5);
    opts.row_group_meta = &rg;

    return ColumnReaderFactory::create(opts, &root_field, TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT));
}

static StatusOr<std::unique_ptr<ColumnReader>> make_shredded_variant_reader_with_commit_operation_hint(
        tparquet::RowGroup& rg, ColumnReaderOptions& opts, ParquetField& root_field, bool null_only = false,
        std::optional<int64_t> metadata_null_count = std::nullopt) {
    auto scalar_field = [](std::string name, tparquet::Type::type physical_type, int column_index) {
        ParquetField field;
        field.name = std::move(name);
        field.type = ColumnType::SCALAR;
        field.physical_type = physical_type;
        field.physical_column_index = column_index;
        return field;
    };

    ParquetField meta_f = scalar_field("metadata", tparquet::Type::BYTE_ARRAY, 0);
    ParquetField val_f = scalar_field("value", tparquet::Type::BYTE_ARRAY, 1);

    ParquetField time_value_f = scalar_field("value", tparquet::Type::BYTE_ARRAY, 2);
    ParquetField time_typed_f = scalar_field("typed_value", tparquet::Type::INT64, 3);
    ParquetField time_node;
    time_node.name = "time_us";
    time_node.type = ColumnType::STRUCT;
    time_node.children = {time_value_f, time_typed_f};

    ParquetField commit_value_f = scalar_field("value", tparquet::Type::BYTE_ARRAY, 4);
    ParquetField operation_value_f = scalar_field("value", tparquet::Type::BYTE_ARRAY, 5);
    ParquetField operation_typed_f = scalar_field("typed_value", tparquet::Type::INT32, 6);
    ParquetField operation_node;
    operation_node.name = "operation";
    operation_node.type = ColumnType::STRUCT;
    operation_node.children = {operation_value_f, operation_typed_f};

    ParquetField collection_value_f = scalar_field("value", tparquet::Type::BYTE_ARRAY, 7);
    ParquetField collection_typed_f = scalar_field("typed_value", tparquet::Type::INT32, 8);
    ParquetField collection_node;
    collection_node.name = "collection";
    collection_node.type = ColumnType::STRUCT;
    collection_node.children = {collection_value_f, collection_typed_f};

    ParquetField commit_typed_struct;
    commit_typed_struct.name = "typed_value";
    commit_typed_struct.type = ColumnType::STRUCT;
    commit_typed_struct.children = {operation_node, collection_node};

    ParquetField commit_node;
    commit_node.name = "commit";
    commit_node.type = ColumnType::STRUCT;
    commit_node.children = {commit_value_f, commit_typed_struct};

    ParquetField tv_struct;
    tv_struct.name = "typed_value";
    tv_struct.type = ColumnType::STRUCT;
    tv_struct.children = {time_node, commit_node};

    root_field = ParquetField();
    root_field.name = "data";
    root_field.type = ColumnType::VARIANT;
    root_field.children = {meta_f, val_f, tv_struct};

    for (int i = 0; i <= 8; ++i) {
        tparquet::ColumnChunk chunk;
        chunk.__set_file_path("col" + std::to_string(i));
        chunk.file_offset = 0;
        chunk.meta_data.__set_type((i == 3) ? tparquet::Type::INT64
                                            : (i == 6 || i == 8) ? tparquet::Type::INT32 : tparquet::Type::BYTE_ARRAY);
        chunk.meta_data.data_page_offset = i * 10;
        chunk.meta_data.total_compressed_size = 1;
        if (i == 0 && metadata_null_count.has_value()) {
            tparquet::Statistics stats;
            stats.__set_null_count(*metadata_null_count);
            chunk.meta_data.__set_statistics(stats);
        }
        rg.columns.emplace_back(std::move(chunk));
    }
    rg.__set_num_rows(5);
    opts.row_group_meta = &rg;

    VariantShreddedReadHints hints;
    if (null_only) {
        hints.null_only = true;
    } else {
        RETURN_IF_ERROR(hints.add_path("commit.operation"));
    }
    return ColumnReaderFactory::create_variant_column_reader(opts, &root_field, hints);
}

static std::vector<int64_t> collect_io_range_offsets(ColumnReader* reader) {
    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    reader->collect_column_io_range(&ranges, &end_offset, ColumnIOType::PAGES, true);
    std::vector<int64_t> offsets;
    offsets.reserve(ranges.size());
    for (const auto& range : ranges) {
        offsets.push_back(range.offset);
    }
    return offsets;
}

// `v IS [NOT] NULL`: only the metadata column (it carries the outer null mask) is read.
TEST(VariantShreddedPruningTest, NullOnlyCollectIORangeReadsMetadataOnly) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader_with_commit_operation_hint(rg, opts, root_field, true, 2));
    EXPECT_EQ(std::vector<int64_t>{0}, collect_io_range_offsets(reader.get()));
}

// Without null_count statistics the null mask still has to be read.
TEST(VariantShreddedPruningTest, NullOnlyCollectIORangeWithoutStatsReadsMetadata) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader_with_commit_operation_hint(rg, opts, root_field, true));
    EXPECT_EQ(std::vector<int64_t>{0}, collect_io_range_offsets(reader.get()));
}

// null_count == 0 on the metadata column: no row is null, nothing is read, and read_range fills an all
// non-null mask over placeholder rows.
TEST(VariantShreddedPruningTest, NullOnlyNoNullReadsNothing) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader_with_commit_operation_hint(rg, opts, root_field, true, 0));
    EXPECT_TRUE(collect_io_range_offsets(reader.get()).empty());

    ColumnPtr dst = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    ASSERT_OK(reader->read_range(Range<uint64_t>(0, 5), nullptr, dst));
    ASSERT_EQ(5u, dst->size());
    EXPECT_FALSE(dst->has_null());
}

TEST(VariantShreddedPruningTest, CollectIORangeSkipsUnrequestedSiblings) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader_with_commit_operation_hint(rg, opts, root_field));

    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 0;
    reader->collect_column_io_range(&ranges, &end_offset, ColumnIOType::PAGES, true);

    std::vector<int64_t> offsets;
    offsets.reserve(ranges.size());
    for (const auto& range : ranges) {
        offsets.push_back(range.offset);
    }
    const std::vector<int64_t> expected_offsets = {0, 10, 50, 60};
    EXPECT_EQ(expected_offsets, offsets);
}

static StatusOr<std::unique_ptr<ColumnReader>> make_shredded_decimal_variant_reader(
        tparquet::RowGroup& rg, ColumnReaderOptions& opts, ParquetField& root_field, bool stats_on_leaf_chunk = false,
        bool leaf_value_all_null = false, bool include_leaf_value = true) {
    ParquetField meta_f;
    meta_f.name = "metadata";
    meta_f.type = ColumnType::SCALAR;
    meta_f.physical_type = tparquet::Type::BYTE_ARRAY;
    meta_f.physical_column_index = 0;

    ParquetField val_f;
    val_f.name = "value";
    val_f.type = ColumnType::SCALAR;
    val_f.physical_type = tparquet::Type::BYTE_ARRAY;
    val_f.physical_column_index = 1;

    ParquetField price_val_f;
    price_val_f.name = "value";
    price_val_f.type = ColumnType::SCALAR;
    price_val_f.physical_type = tparquet::Type::BYTE_ARRAY;
    price_val_f.physical_column_index = 2;

    ParquetField price_typed_f;
    price_typed_f.name = "typed_value";
    price_typed_f.type = ColumnType::SCALAR;
    price_typed_f.physical_type = tparquet::Type::INT32;
    price_typed_f.physical_column_index = 3;
    {
        tparquet::DecimalType decimal_type;
        decimal_type.__set_precision(5);
        decimal_type.__set_scale(2);
        tparquet::LogicalType logical_type;
        logical_type.__set_DECIMAL(decimal_type);
        price_typed_f.schema_element.__set_logicalType(logical_type);
        price_typed_f.precision = 5;
        price_typed_f.scale = 2;
    }

    ParquetField tv_struct;
    tv_struct.name = "typed_value";
    tv_struct.type = ColumnType::STRUCT;
    ParquetField price_node;
    price_node.name = "price";
    price_node.type = ColumnType::STRUCT;
    price_node.children = include_leaf_value ? std::vector<ParquetField>{price_val_f, price_typed_f}
                                             : std::vector<ParquetField>{price_typed_f};
    tv_struct.children = {price_node};

    root_field = ParquetField();
    root_field.name = "data";
    root_field.type = ColumnType::VARIANT;
    root_field.children = {meta_f, val_f, tv_struct};

    for (int i = 0; i <= 3; ++i) {
        tparquet::ColumnChunk chunk;
        chunk.__set_file_path("col" + std::to_string(i));
        chunk.file_offset = 0;
        chunk.meta_data.data_page_offset = 4;
        chunk.meta_data.__set_type(i == 3 ? tparquet::Type::INT32 : tparquet::Type::BYTE_ARRAY);
        if ((i == 1 || i == 2) && leaf_value_all_null) {
            tparquet::Statistics stats;
            stats.__set_null_count(5);
            chunk.meta_data.__set_statistics(stats);
        }
        if (i == 3 && stats_on_leaf_chunk) {
            int32_t min_val = 1050;
            int32_t max_val = 1250;
            tparquet::Statistics stats;
            stats.__set_null_count(0);
            stats.__set_min_value(std::string(reinterpret_cast<const char*>(&min_val), sizeof(min_val)));
            stats.__set_max_value(std::string(reinterpret_cast<const char*>(&max_val), sizeof(max_val)));
            chunk.meta_data.__set_statistics(stats);
        }
        rg.columns.emplace_back(std::move(chunk));
    }
    rg.__set_num_rows(5);
    opts.row_group_meta = &rg;

    return ColumnReaderFactory::create(opts, &root_field, TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT));
}

// Build a minimal FileMetaData (writer version "unknown") so that
// has_correct_min_max_stats does not dereference a null pointer.
// For INT32 with SIGNED sort order HasCorrectStatistics returns true regardless of version.
static std::unique_ptr<FileMetaData> make_minimal_file_meta() {
    tparquet::FileMetaData t_meta;
    t_meta.__set_version(2);
    t_meta.__set_num_rows(5);
    // Root must have num_children > 0 so that SchemaDescriptor::from_thrift
    // considers it a group (is_group() checks num_children > 0).
    tparquet::SchemaElement root_sch;
    root_sch.__set_name("hive_schema");
    root_sch.__set_num_children(1);
    // Minimal INT32 leaf child so the schema parses correctly.
    tparquet::SchemaElement leaf_sch;
    leaf_sch.__set_name("dummy");
    leaf_sch.__set_type(tparquet::Type::INT32);
    t_meta.__set_schema({root_sch, leaf_sch});
    auto meta = std::make_unique<FileMetaData>();
    if (!meta->init(t_meta, false).ok()) return nullptr;
    return meta;
}

// filterable_typed_value_reader_for_path: empty path → nullptr
TEST(VariantZoneMapTest, TypedValueReaderForPathEmptyPath) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    EXPECT_EQ(nullptr, vr->filterable_typed_value_reader_for_path(VariantPath{}));
}

// filterable_typed_value_reader_for_path: key not in shredded fields → nullptr
TEST(VariantZoneMapTest, TypedValueReaderForPathNonExistentKey) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("nonexistent"));
    ASSERT_OK(path);
    EXPECT_EQ(nullptr, vr->filterable_typed_value_reader_for_path(*path));
}

// filterable_typed_value_reader_for_path: "age" is a SCALAR INT32 leaf → returns non-null reader
TEST(VariantZoneMapTest, TypedValueReaderForPathValidScalarLeaf) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    EXPECT_NE(nullptr, vr->filterable_typed_value_reader_for_path(*path));
}

TEST(VariantZoneMapTest, VariantVirtualZoneMapReaderNoOpApis) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path);

    ASSERT_OK(zm_reader.prepare());

    ColumnPtr dst = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    auto st = zm_reader.read_range(Range<uint64_t>(0, 1), nullptr, dst);
    ASSERT_TRUE(st.is_not_supported());

    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;
    zm_reader.get_levels(&def_levels, &rep_levels, &num_levels);
    zm_reader.set_need_parse_levels(true);

    std::vector<SharedBufferedInputStream::IORange> ranges;
    int64_t end_offset = 77;
    zm_reader.collect_column_io_range(&ranges, &end_offset, ColumnIOType::PAGES, true);
    EXPECT_TRUE(ranges.empty());
    EXPECT_EQ(77, end_offset);

    SparseRange<uint64_t> sparse_range;
    sparse_range.add(Range<uint64_t>(0, 3));
    zm_reader.select_offset_index(sparse_range, 0);
}

// VariantVirtualZoneMapReader: non-existent path → row_group_zone_map_filter returns false
TEST(VariantZoneMapTest, ZoneMapReaderNonExistentPathReturnsFalse) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("nonexistent")));

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_INT);
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(10))));

    auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(result);
    EXPECT_FALSE(result.value()); // no shredded leaf found → no filtering
}

// VariantVirtualZoneMapReader: valid path but no statistics → returns false (can't filter)
TEST(VariantZoneMapTest, ZoneMapReaderValidPathNoStatsReturnsFalse) {
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("age")));

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_INT);
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(100))));

    auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(result);
    EXPECT_FALSE(result.value()); // stats absent → can't filter
}

// VariantVirtualZoneMapReader: statistics [20,24]; predicate "age > 100" → row group filtered
TEST(VariantZoneMapTest, ZoneMapReaderFiltersWhenPredicateOutOfStatRange) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("age")));

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_INT);
    // age > 100; but all ages are in [20,24] → entire row group can be skipped
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(100))));

    auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(result);
    EXPECT_TRUE(result.value()); // row group should be filtered (skipped)
}

// VariantVirtualZoneMapReader: statistics [20,24]; predicate "age > 10" → row group kept
TEST(VariantZoneMapTest, ZoneMapReaderDoesNotFilterWhenPredicateInStatRange) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("age")));

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_INT);
    // age > 10; max is 24 > 10, so some rows may satisfy → do not skip
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(10))));

    auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(result);
    EXPECT_FALSE(result.value()); // row group should NOT be filtered
}

// A shredded string leaf "name" (BYTE_ARRAY, STRING) whose statistics are [min_value, max_value], with no nulls.
static StatusOr<std::unique_ptr<ColumnReader>> make_shredded_string_reader(tparquet::RowGroup& rg,
                                                                           ColumnReaderOptions& opts,
                                                                           ParquetField& root_field,
                                                                           const std::string& min_value,
                                                                           const std::string& max_value) {
    auto binary_field = [](const char* name, int index) {
        ParquetField field;
        field.name = name;
        field.type = ColumnType::SCALAR;
        field.physical_type = tparquet::Type::BYTE_ARRAY;
        field.physical_column_index = index;
        return field;
    };
    ParquetField typed_f = binary_field("typed_value", 3);
    {
        tparquet::LogicalType logical_type;
        logical_type.__set_STRING(tparquet::StringType());
        typed_f.schema_element.__set_logicalType(logical_type);
    }
    ParquetField name_node;
    name_node.name = "name";
    name_node.type = ColumnType::STRUCT;
    name_node.children = {binary_field("value", 2), typed_f};
    ParquetField tv_struct;
    tv_struct.name = "typed_value";
    tv_struct.type = ColumnType::STRUCT;
    tv_struct.children = {name_node};
    root_field = ParquetField();
    root_field.name = "data";
    root_field.type = ColumnType::VARIANT;
    root_field.children = {binary_field("metadata", 0), binary_field("value", 1), tv_struct};

    for (int i = 0; i <= 3; ++i) {
        tparquet::ColumnChunk chunk;
        chunk.__set_file_path("col" + std::to_string(i));
        chunk.file_offset = 0;
        chunk.meta_data.data_page_offset = 4;
        chunk.meta_data.__set_type(tparquet::Type::BYTE_ARRAY);
        tparquet::Statistics stats;
        stats.__set_null_count(i == 3 ? 0 : 5); // the fallback value of the leaf is null in every row
        if (i == 3) {
            stats.__set_min_value(min_value);
            stats.__set_max_value(max_value);
        }
        chunk.meta_data.__set_statistics(stats);
        rg.columns.emplace_back(std::move(chunk));
    }
    rg.__set_num_rows(5);
    opts.row_group_meta = &rg;
    return ColumnReaderFactory::create(opts, &root_field, TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT));
}

// `name LIKE pattern` as the expression predicate the planner passes, on a string leaf with statistics
// ["banana", "cherry"]: a pattern with a literal prefix skips the row group when no string with that prefix is in the
// range; a pattern without one reads it.
TEST(VariantZoneMapTest, ZoneMapReaderSkipsByLikePrefix) {
    struct Case {
        std::string pattern;
        bool expect_skip;
        std::string min_value = "banana";
        std::string max_value = "cherry";
    };
    const std::vector<Case> cases = {
            {"almond%", true},  // before the minimum
            {"d%", true},       // after the maximum
            {"cz%", true},      // just after the maximum
            {"b%", false},      // overlaps
            {"banana%", false}, // the minimum
            {"c_", false},      // the prefix "c" overlaps
            {"cherry", false},  // no wildcard: the maximum itself
            {"cherryx", true},  // no wildcard: after the maximum
            {"ban\\%%", true},  // an escaped percent sign: the prefix is "ban%", which sorts before "banana"
            {"%ana", false},    // no literal prefix
            {"_anana", false},  // no literal prefix
            // the LIKE evaluation drops a dangling escape, so "cherry\\" matches "cherry": no range is derived
            {"cherry\\", false},
            // a NUL ends the compiled pattern, so "ban\0_%" matches "banana": no range is derived
            {std::string("ban\0_%", 6), false},
            // `$` of the compiled pattern also matches before a trailing newline, so "a" matches "a\n": a pattern without a
            // wildcard is restated as the prefix range, not as an equality
            {"a", false, "a\n", "a\n"},
            {"a", false, "a\n", "b"},
            {"a", true, "b", "c"},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.pattern);
        RuntimeState state{TQueryGlobals()};
        ObjectPool pool;
        const SlotDescriptor* slot = pool.add(new SlotDescriptor(1, "name", TYPE_VARCHAR_DESC));

        TFunction function;
        TFunctionName function_name;
        function_name.__set_function_name("like");
        function.__set_name(function_name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_fid(60010);
        function.__set_has_var_args(false);
        function.__set_arg_types({gen_type_desc(TPrimitiveType::VARCHAR), gen_type_desc(TPrimitiveType::VARCHAR)});
        function.__set_ret_type(gen_type_desc(TPrimitiveType::BOOLEAN));
        TExprNode like_node;
        like_node.node_type = TExprNodeType::FUNCTION_CALL;
        like_node.num_children = 2;
        like_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        like_node.__set_fn(function);
        TExprNode slot_ref = ExprsTestHelper::create_slot_expr_node_t<TYPE_VARCHAR>(0, slot->id(), true);
        TExprNode literal = ExprsTestHelper::create_literal<TYPE_VARCHAR, std::string>(c.pattern, false);
        TExpr expr;
        expr.nodes = {like_node, slot_ref, literal};
        std::vector<ExprContext*> conjunct_ctxs;
        ASSERT_OK(ExprFactory::create_expr_trees(&pool, {expr}, &conjunct_ctxs, nullptr));
        ASSERT_OK(ExprExecutor::prepare(conjunct_ctxs, &state));
        ASSERT_OK(ExprExecutor::open(conjunct_ctxs, &state));
        TypeInfoPtr type = get_type_info(TYPE_VARCHAR_DESC);
        ASSIGN_OR_ABORT(auto* predicate,
                        ColumnExprPredicate::make_column_expr_predicate(type, 0, &state, conjunct_ctxs[0], slot));
        pool.add(predicate);

        auto file_meta = make_minimal_file_meta();
        ASSERT_NE(file_meta, nullptr);
        tparquet::RowGroup rg;
        ColumnReaderOptions opts;
        opts.file_meta_data = file_meta.get();
        ParquetField root_field;
        ASSIGN_OR_ABORT(auto reader, make_shredded_string_reader(rg, opts, root_field, c.min_value, c.max_value));
        auto* vr = down_cast<VariantColumnReader*>(reader.get());
        VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("name")),
                                              TYPE_VARCHAR_DESC);
        auto result = zm_reader.row_group_zone_map_filter({predicate}, CompoundNodeType::AND, 0, 5);
        ASSERT_OK(result);
        EXPECT_EQ(c.expect_skip, result.value());
    }
}

// A LIKE without a literal prefix cannot be restated as a range: it is converted to the leaf type and handed to the
// leaf reader, and the converted expression predicate must die with the filter's pool (the ASAN leak check covers it).
TEST(VariantZoneMapTest, ZoneMapReaderDelegatesLikeWithoutPrefix) {
    RuntimeState state{TQueryGlobals()};
    ObjectPool pool;
    const SlotDescriptor* slot = pool.add(new SlotDescriptor(1, "name", TYPE_VARCHAR_DESC));

    TFunction function;
    TFunctionName function_name;
    function_name.__set_function_name("like");
    function.__set_name(function_name);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);
    function.__set_fid(60010);
    function.__set_has_var_args(false);
    function.__set_arg_types({gen_type_desc(TPrimitiveType::VARCHAR), gen_type_desc(TPrimitiveType::VARCHAR)});
    function.__set_ret_type(gen_type_desc(TPrimitiveType::BOOLEAN));
    TExprNode like_node;
    like_node.node_type = TExprNodeType::FUNCTION_CALL;
    like_node.num_children = 2;
    like_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    like_node.__set_fn(function);
    TExprNode slot_ref = ExprsTestHelper::create_slot_expr_node_t<TYPE_VARCHAR>(0, slot->id(), true);
    TExprNode literal = ExprsTestHelper::create_literal<TYPE_VARCHAR, std::string>("%ana", false);
    TExpr expr;
    expr.nodes = {like_node, slot_ref, literal};
    std::vector<ExprContext*> conjunct_ctxs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, {expr}, &conjunct_ctxs, nullptr));
    ASSERT_OK(ExprExecutor::prepare(conjunct_ctxs, &state));
    ASSERT_OK(ExprExecutor::open(conjunct_ctxs, &state));
    ASSIGN_OR_ABORT(auto* predicate, ColumnExprPredicate::make_column_expr_predicate(
                                             get_type_info(TYPE_VARCHAR_DESC), 0, &state, conjunct_ctxs[0], slot));
    pool.add(predicate);

    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_string_reader(rg, opts, root_field, "banana", "cherry"));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());
    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("name")),
                                          TYPE_VARCHAR_DESC);
    auto result = zm_reader.row_group_zone_map_filter({predicate}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(result);
    EXPECT_FALSE(result.value());
}

TEST(VariantZoneMapTest, ZoneMapReaderDelegatesPredicatesWhenTypesMatch) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_INT_DESC);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_INT);
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(100))));

    auto row_group_result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(row_group_result);
    EXPECT_TRUE(row_group_result.value());

    SparseRange<uint64_t> row_ranges;
    auto page_result = zm_reader.page_index_zone_map_filter({pred}, &row_ranges, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(page_result);
    EXPECT_FALSE(page_result.value());
    EXPECT_TRUE(row_ranges.empty());

    auto bloom_result = zm_reader.row_group_bloom_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(bloom_result);
    EXPECT_FALSE(bloom_result.value());
}

TEST(VariantZoneMapTest, ZoneMapReaderDelegatesDecimalPredicatesWhenLayoutsMatch) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_decimal_variant_reader(rg, opts, root_field, /*stats_on_leaf_chunk=*/true,
                                                         /*leaf_value_all_null=*/true, /*include_leaf_value=*/true));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("price"));
    ASSERT_OK(path);
    auto virtual_slot_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 5, 2);
    VariantVirtualZoneMapReader zm_reader(vr, *path, virtual_slot_type);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(virtual_slot_type);
    ASSERT_NE(ti, nullptr);
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(2000))));

    auto row_group_result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(row_group_result);
    EXPECT_TRUE(row_group_result.value());

    SparseRange<uint64_t> row_ranges;
    auto page_result = zm_reader.page_index_zone_map_filter({pred}, &row_ranges, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(page_result);
    EXPECT_FALSE(page_result.value());
    EXPECT_TRUE(row_ranges.empty());
}

TEST(VariantZoneMapTest, ZoneMapReaderSkipsDecimalToBigintPredicateDelegation) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_decimal_variant_reader(rg, opts, root_field, /*stats_on_leaf_chunk=*/true,
                                                         /*leaf_value_all_null=*/true, /*include_leaf_value=*/true));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("price"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_BIGINT_DESC);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_BIGINT);
    auto* pred = pool.add(new_column_eq_predicate_from_datum(ti, 0, Datum(int64_t(10))));

    const ColumnReader* leaf_reader = nullptr;
    std::vector<const ColumnPredicate*> rewritten_predicates;
    EXPECT_FALSE(zm_reader._prepare_delegate_predicates({pred}, &pool, 5, &leaf_reader, &rewritten_predicates));
    EXPECT_NE(leaf_reader, nullptr);
    EXPECT_TRUE(rewritten_predicates.empty());

    auto row_group_result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(row_group_result);
    EXPECT_FALSE(row_group_result.value());
}

// Writers shred small integers in a narrow type; a BIGINT virtual slot (get_variant_int) still uses the INT32 leaf
// statistics [20,24] when every literal fits INT32.
TEST(VariantZoneMapTest, ZoneMapReaderDelegatesBigintPredicateToNarrowerIntegerLeaf) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_BIGINT_DESC);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_BIGINT);
    const auto filtered = [&](const ColumnPredicate* pred) {
        auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
        EXPECT_TRUE(result.ok()) << result.status();
        return result.value_or(false);
    };
    EXPECT_TRUE(filtered(pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int64_t(100))))));
    EXPECT_FALSE(filtered(pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int64_t(10))))));
    EXPECT_TRUE(filtered(pool.add(new_column_eq_predicate_from_datum(ti, 0, Datum(int64_t(25))))));
    EXPECT_FALSE(filtered(pool.add(new_column_eq_predicate_from_datum(ti, 0, Datum(int64_t(22))))));
    EXPECT_TRUE(
            filtered(pool.add(new_column_in_predicate_from_datum(ti, 0, {Datum(int64_t(100)), Datum(int64_t(200))}))));
    EXPECT_FALSE(
            filtered(pool.add(new_column_in_predicate_from_datum(ti, 0, {Datum(int64_t(100)), Datum(int64_t(21))}))));
}

// A literal outside the INT32 leaf range would wrap when converted to the leaf type: 2^32 + 20 becomes 20, and
// "age < 20" would wrongly skip a row group whose every row satisfies "age < 2^32 + 20". Such predicates must not be
// delegated.
TEST(VariantZoneMapTest, ZoneMapReaderSkipsBigintPredicateWhoseLiteralDoesNotFitLeaf) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_BIGINT_DESC);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_BIGINT);
    const int64_t wraps_to_20 = (int64_t(1) << 32) + 20;
    for (const ColumnPredicate* pred :
         {static_cast<const ColumnPredicate*>(pool.add(new_column_lt_predicate_from_datum(ti, 0, Datum(wraps_to_20)))),
          static_cast<const ColumnPredicate*>(
                  pool.add(new_column_in_predicate_from_datum(ti, 0, {Datum(int64_t(100)), Datum(wraps_to_20)})))}) {
        const ColumnReader* leaf_reader = nullptr;
        std::vector<const ColumnPredicate*> rewritten_predicates;
        EXPECT_FALSE(zm_reader._prepare_delegate_predicates({pred}, &pool, 5, &leaf_reader, &rewritten_predicates));
        auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
        ASSERT_OK(result);
        EXPECT_FALSE(result.value());
    }
}

// A runtime bitset filter on the BIGINT virtual slot is an index-only IN: its convert_to() supports only BIGINT and
// its values() walks every integer between its min and max. It must stay off the integer widening path, both for a
// value inside the INT32 leaf statistics [20,24] and for a bitset ending at INT64_MAX, where enumerating would
// overflow.
TEST(VariantZoneMapTest, ZoneMapReaderSkipsRuntimeBitsetPredicateAcrossIntegerWidening) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_BIGINT_DESC);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_BIGINT);
    const auto make_bitset_pred = [&](int64_t min_value, int64_t max_value, const std::vector<int64_t>& values) {
        Bitset<TYPE_BIGINT> bitset;
        bitset.set_min_max(min_value, max_value);
        bitset.init();
        for (int64_t value : values) {
            bitset.insert(value);
        }
        ColumnPredicate* pred = pool.add(new_bitset_in_predicate(ti, 0, bitset));
        pred->set_index_filter_only(true);
        return static_cast<const ColumnPredicate*>(pred);
    };
    const int64_t max = std::numeric_limits<int64_t>::max();
    for (const ColumnPredicate* pred : {make_bitset_pred(21, 21, {21}), make_bitset_pred(max, max, {max})}) {
        ASSERT_EQ(PredicateType::kInList, pred->type());
        const ColumnReader* leaf_reader = nullptr;
        std::vector<const ColumnPredicate*> rewritten_predicates;
        EXPECT_FALSE(zm_reader._prepare_delegate_predicates({pred}, &pool, 5, &leaf_reader, &rewritten_predicates));
        auto result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
        ASSERT_OK(result);
        EXPECT_FALSE(result.value());
    }
}

// Same layout as make_shredded_variant_reader, but the shredded leaf `age` is a DECIMAL(precision, scale) stored in an INT32
// (precision <= 9) or an INT64, with statistics [stats_min, stats_max] on the unscaled values.
static StatusOr<std::unique_ptr<ColumnReader>> make_shredded_decimal_variant_reader(
        tparquet::RowGroup& rg, ColumnReaderOptions& opts, ParquetField& root_field, int precision, int scale,
        int64_t stats_min, int64_t stats_max) {
    const bool wide = precision > 9;
    const tparquet::Type::type physical = wide ? tparquet::Type::INT64 : tparquet::Type::INT32;
    auto scalar = [](const char* name, tparquet::Type::type type, int column_index) {
        ParquetField field;
        field.name = name;
        field.type = ColumnType::SCALAR;
        field.physical_type = type;
        field.physical_column_index = column_index;
        return field;
    };
    ParquetField meta_f = scalar("metadata", tparquet::Type::BYTE_ARRAY, 0);
    ParquetField val_f = scalar("value", tparquet::Type::BYTE_ARRAY, 1);
    ParquetField age_typed_f = scalar("typed_value", physical, 3);
    {
        tparquet::DecimalType decimal_type;
        decimal_type.__set_scale(scale);
        decimal_type.__set_precision(precision);
        tparquet::LogicalType logical_type;
        logical_type.__set_DECIMAL(decimal_type);
        age_typed_f.schema_element.__set_logicalType(logical_type);
        age_typed_f.schema_element.__set_scale(scale);
        age_typed_f.schema_element.__set_precision(precision);
        age_typed_f.precision = precision;
        age_typed_f.scale = scale;
    }
    ParquetField age_node;
    age_node.name = "age";
    age_node.type = ColumnType::STRUCT;
    age_node.children = {age_typed_f};
    ParquetField tv_struct;
    tv_struct.name = "typed_value";
    tv_struct.type = ColumnType::STRUCT;
    tv_struct.children = {age_node};
    root_field = ParquetField();
    root_field.name = "data";
    root_field.type = ColumnType::VARIANT;
    root_field.children = {meta_f, val_f, tv_struct};

    for (int i = 0; i <= 3; ++i) {
        tparquet::ColumnChunk chunk;
        chunk.__set_file_path("col" + std::to_string(i));
        chunk.file_offset = 0;
        chunk.meta_data.data_page_offset = 4;
        chunk.meta_data.__set_type(i == 3 ? physical : tparquet::Type::BYTE_ARRAY);
        if (i == 3) {
            tparquet::Statistics stats;
            stats.__set_null_count(0);
            auto bytes = [&](int64_t value) {
                return wide ? std::string(reinterpret_cast<const char*>(&value), sizeof(int64_t))
                            : std::string(reinterpret_cast<const char*>(&(const int32_t&)(int32_t)value),
                                          sizeof(int32_t));
            };
            stats.__set_min_value(bytes(stats_min));
            stats.__set_max_value(bytes(stats_max));
            chunk.meta_data.__set_statistics(stats);
        }
        rg.columns.emplace_back(std::move(chunk));
    }
    rg.__set_num_rows(5);
    opts.row_group_meta = &rg;
    return ColumnReaderFactory::create(opts, &root_field, TypeDescriptor::from_logical_type(LogicalType::TYPE_VARIANT));
}

// Whether the zone-map filter skips a row group whose DECIMAL(leaf_precision, leaf_scale) leaf has unscaled statistics
// [stats_min, stats_max], for the predicates built by `build` on the virtual type.
static bool variant_zone_map_skips_over(
        int leaf_precision, int leaf_scale, int64_t stats_min, int64_t stats_max, const TypeDescriptor& virtual_type,
        const std::function<std::vector<const ColumnPredicate*>(ObjectPool*, const TypeInfoPtr&)>& build) {
    auto file_meta = make_minimal_file_meta();
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    auto reader_or = make_shredded_decimal_variant_reader(rg, opts, root_field, leaf_precision, leaf_scale, stats_min,
                                                          stats_max);
    EXPECT_TRUE(reader_or.ok()) << reader_or.status().to_string();
    if (!reader_or.ok()) return false;
    auto* vr = down_cast<VariantColumnReader*>(reader_or.value().get());
    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("age")),
                                          virtual_type);
    ObjectPool pool;
    auto result =
            zm_reader.row_group_zone_map_filter(build(&pool, get_type_info(virtual_type)), CompoundNodeType::AND, 0, 5);
    EXPECT_TRUE(result.ok());
    return result.ok() && result.value();
}

// A DECIMAL(p2, s2) virtual column (CAST(variant_query(...) AS DECIMAL(p2, s2))) over a DECIMAL(p1, s1) shredded leaf. When s1 <= s2
// the cast is exact; when s1 > s2 it rounds, and the engine's rounding mode is not assumed. For every comparison and a set
// of operands (unscaled at s2, including ones outside the leaf's range), the row group is skipped exactly when no unscaled
// leaf value of the statistics range satisfies the predicate under some rounding of the cast to the lower or the higher
// neighbor. <> is never restated. A row group is therefore never wrongly skipped, and a clearly empty one is skipped.
TEST(VariantZoneMapTest, ZoneMapReaderRestatesDecimalPredicatesOnTheDecimalLeaf) {
    struct Case {
        int leaf_precision;
        int leaf_scale;
        int64_t stats_min;
        int64_t stats_max;
        int virtual_precision;
        int virtual_scale;
    };
    const std::vector<Case> cases = {
            {9, 2, 2000, 2400, 12, 4},        // exact: 20.00 .. 24.00 as DECIMAL(12, 4)
            {9, 2, 2000, 2400, 9, 2},         // not used: same type is the existing path, kept out below
            {9, 3, 20000, 24999, 9, 2},       // rounds: 20.000 .. 24.999 as DECIMAL(9, 2)
            {9, 3, 19995, 20004, 9, 2},       // rounds across a boundary
            {9, 3, -5005, 5005, 12, 1},       // rounds to one digit, negative values
            {9, 2, 725, 725, 18, 0},          // a constant 7.25 as DECIMAL(18, 0)
            {18, 4, 1199250, 1199260, 12, 3}, // INT64 leaf
            {9, 0, 20, 24, 12, 2},            // an integer-valued decimal as DECIMAL(12, 2)
    };
    using Factory = ColumnPredicate* (*)(const TypeInfoPtr&, ColumnId, const Datum&);
    struct Op {
        std::string name;
        Factory make;
    };
    const std::vector<Op> ops = {
            {"eq", new_column_eq_predicate_from_datum}, {"ne", new_column_ne_predicate_from_datum},
            {"lt", new_column_lt_predicate_from_datum}, {"le", new_column_le_predicate_from_datum},
            {"gt", new_column_gt_predicate_from_datum}, {"ge", new_column_ge_predicate_from_datum}};
    auto power_of_ten = [](int exponent) {
        int128_t value = 1;
        for (int i = 0; i < exponent; ++i) value *= 10;
        return value;
    };
    // The values the cast can give for the leaf value u1: the exact value, or its two neighbors when it rounds.
    auto cast_values = [&](int64_t u1, const Case& c) {
        std::vector<int128_t> values;
        if (c.leaf_scale <= c.virtual_scale) {
            values.push_back(static_cast<int128_t>(u1) * power_of_ten(c.virtual_scale - c.leaf_scale));
        } else {
            const int128_t d = power_of_ten(c.leaf_scale - c.virtual_scale);
            int128_t low = static_cast<int128_t>(u1) / d;
            if (static_cast<int128_t>(u1) % d != 0 && u1 < 0) --low;
            values.push_back(low);
            if (static_cast<int128_t>(u1) % d != 0) values.push_back(low + 1);
        }
        return values;
    };
    auto make_datum = [](const Case& c, int128_t unscaled) -> Datum {
        if (c.virtual_precision <= 9) return Datum(static_cast<int32_t>(unscaled));
        if (c.virtual_precision <= 18) return Datum(static_cast<int64_t>(unscaled));
        return Datum(unscaled);
    };
    auto virtual_type_of = [](const Case& c) {
        const LogicalType type = c.virtual_precision <= 9
                                         ? TYPE_DECIMAL32
                                         : c.virtual_precision <= 18 ? TYPE_DECIMAL64 : TYPE_DECIMAL128;
        return TypeDescriptor::create_decimalv3_type(type, c.virtual_precision, c.virtual_scale);
    };

    for (const Case& c : cases) {
        if (c.leaf_precision == c.virtual_precision && c.leaf_scale == c.virtual_scale) continue; // same type
        const TypeDescriptor virtual_type = virtual_type_of(c);
        // Operands at the scale of the virtual type: around the cast values of the range, and far outside the leaf.
        std::set<int128_t> operands = {
                0, 1, -1, power_of_ten(15), -power_of_ten(15), power_of_ten(25), -power_of_ten(25)};
        for (int64_t u1 : {c.stats_min, c.stats_max, (c.stats_min + c.stats_max) / 2}) {
            for (int128_t v : cast_values(u1, c)) {
                for (int delta = -2; delta <= 2; ++delta) operands.insert(v + delta);
            }
        }
        for (const auto& op : ops) {
            for (int128_t operand : operands) {
                if (c.virtual_precision <= 18 &&
                    (operand > power_of_ten(c.virtual_precision) || operand < -power_of_ten(c.virtual_precision))) {
                    continue; // does not fit the virtual type
                }
                SCOPED_TRACE("leaf(" + std::to_string(c.leaf_precision) + "," + std::to_string(c.leaf_scale) + ") [" +
                             std::to_string(c.stats_min) + ", " + std::to_string(c.stats_max) + "] as (" +
                             std::to_string(c.virtual_precision) + "," + std::to_string(c.virtual_scale) + ") " +
                             op.name + " " + std::to_string(static_cast<int64_t>(operand)));
                auto satisfies = [&](int128_t value) {
                    if (op.name == "eq") return value == operand;
                    if (op.name == "ne") return value != operand;
                    if (op.name == "lt") return value < operand;
                    if (op.name == "le") return value <= operand;
                    if (op.name == "gt") return value > operand;
                    return value >= operand;
                };
                bool some_value_satisfies = false;
                const int64_t first = c.stats_min;
                const int64_t last = c.stats_max;
                // The cast is monotone, so the ends and a few values near them cover every operator but equality in the
                // middle of a long range; the ranges here are short, so every value is checked.
                for (int64_t u1 = first; u1 <= last; ++u1) {
                    for (int128_t value : cast_values(u1, c)) some_value_satisfies |= satisfies(value);
                }
                const bool skipped =
                        variant_zone_map_skips_over(c.leaf_precision, c.leaf_scale, c.stats_min, c.stats_max,
                                                    virtual_type, [&](ObjectPool* pool, const TypeInfoPtr& type) {
                                                        return std::vector<const ColumnPredicate*>{
                                                                pool->add(op.make(type, 0, make_datum(c, operand)))};
                                                    });
                if (op.name == "ne") {
                    EXPECT_FALSE(skipped);
                } else {
                    EXPECT_EQ(!some_value_satisfies, skipped);
                }
            }
        }
    }
}

// A runtime bitset filter reaches the scan as an index-only IN whose values() walks every integer between its min and max.
// It is not restated on a DECIMAL leaf of another scale: the row group is read, even when the value of the bitset is
// outside the statistics of the leaf, where an ordinary IN with the same value skips the row group.
TEST(VariantZoneMapTest, ZoneMapReaderSkipsRuntimeBitsetPredicateOverDecimalLeaf) {
    // the leaf DECIMAL(9, 2) has statistics 20.00 .. 24.00; the virtual column is DECIMAL(9, 4)
    const auto virtual_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 4);
    constexpr int32_t kOutsideStatistics = 1500000; // 150.0000
    const auto skips = [&](bool index_only_bitset) {
        return variant_zone_map_skips_over(
                9, 2, 2000, 2400, virtual_type, [&](ObjectPool* pool, const TypeInfoPtr& type) {
                    ColumnPredicate* pred = nullptr;
                    if (index_only_bitset) {
                        Bitset<TYPE_DECIMAL32> bitset;
                        bitset.set_min_max(1000000, 2000000);
                        bitset.init();
                        bitset.insert(kOutsideStatistics);
                        pred = pool->add(new_bitset_in_predicate(type, 0, bitset));
                        pred->set_index_filter_only(true);
                    } else {
                        pred = pool->add(new_column_in_predicate_from_datum(type, 0, {Datum(kOutsideStatistics)}));
                    }
                    EXPECT_EQ(PredicateType::kInList, pred->type());
                    return std::vector<const ColumnPredicate*>{pred};
                });
    };
    EXPECT_TRUE(skips(/*index_only_bitset=*/false));
    EXPECT_FALSE(skips(/*index_only_bitset=*/true));
}

// The Parquet bloom filter cannot use the range that a DECIMAL predicate of another scale is restated as, so the bloom
// filter pass does not rewrite it (no walk over the constants of an IN list, no allocation) unless the batch holds an
// IS [NOT] NULL, which is kept. <> and NOT IN are not restated at all: their always-true bound would only make the page
// index check every page.
TEST(VariantZoneMapTest, ZoneMapReaderDoesNotRestateDecimalForBloomFilterNorNotEqual) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);
    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    // the leaf DECIMAL(9, 2) has statistics 20.00 .. 24.00; the virtual column is DECIMAL(9, 4)
    ASSIGN_OR_ABORT(auto reader, make_shredded_decimal_variant_reader(rg, opts, root_field, 9, 2, 2000, 2400));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());
    const auto virtual_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 4);
    VariantVirtualZoneMapReader zm_reader(vr, *VariantPathParser::parse_shredded_path(std::string_view("age")),
                                          virtual_type);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(virtual_type);
    const ColumnPredicate* in_pred = pool.add(
            new_column_in_predicate_from_datum(ti, 0, {Datum(static_cast<int32_t>(210000)), Datum(int32_t(220000))}));
    const ColumnPredicate* not_null = pool.add(new_column_null_predicate(ti, 0, false));
    const ColumnPredicate* ne_pred = pool.add(new_column_ne_predicate_from_datum(ti, 0, Datum(int32_t(210000))));
    const ColumnPredicate* not_in_pred =
            pool.add(new_column_not_in_predicate_from_datum(ti, 0, {Datum(int32_t(210000)), Datum(int32_t(220000))}));

    const auto prepare = [&](const std::vector<const ColumnPredicate*>& predicates, bool for_bloom_filter,
                             size_t* rewritten_count) {
        const ColumnReader* leaf = nullptr;
        std::vector<const ColumnPredicate*> rewritten;
        const bool ok =
                zm_reader._prepare_delegate_predicates(predicates, &pool, 5, &leaf, &rewritten, for_bloom_filter);
        *rewritten_count = rewritten.size();
        return ok;
    };
    size_t rewritten = 0;
    // the row group and page passes restate the IN list
    EXPECT_TRUE(prepare({in_pred}, /*for_bloom_filter=*/false, &rewritten));
    EXPECT_EQ(1, rewritten);
    // the bloom filter pass does not, unless there is an IS NOT NULL in the batch
    EXPECT_FALSE(prepare({in_pred}, /*for_bloom_filter=*/true, &rewritten));
    EXPECT_EQ(0, rewritten);
    EXPECT_TRUE(prepare({in_pred, not_null}, /*for_bloom_filter=*/true, &rewritten));
    EXPECT_EQ(2, rewritten);
    // <> and NOT IN keep the conservative behavior of reading the row group, in every pass
    for (bool for_bloom_filter : {false, true}) {
        EXPECT_FALSE(prepare({ne_pred}, for_bloom_filter, &rewritten));
        EXPECT_FALSE(prepare({not_in_pred}, for_bloom_filter, &rewritten));
    }
    // the row group statistics still skip: no value of the leaf is 150.0000
    auto result = zm_reader.row_group_zone_map_filter(
            {pool.add(new_column_in_predicate_from_datum(ti, 0, {Datum(int32_t(1500000))}))}, CompoundNodeType::AND, 0,
            5);
    ASSERT_OK(result);
    EXPECT_TRUE(result.value());
}

TEST(VariantZoneMapTest, ZoneMapReaderSkipsPushdownWhenPredicateRewriteFails) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader,
                    make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                 /*age_value_all_null=*/false, /*include_age_value=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_INT_DESC);

    FailingConvertPredicate pred(get_type_info(LogicalType::TYPE_INT));

    auto row_group_result = zm_reader.row_group_zone_map_filter({&pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(row_group_result);
    EXPECT_FALSE(row_group_result.value());

    SparseRange<uint64_t> row_ranges;
    auto page_result = zm_reader.page_index_zone_map_filter({&pred}, &row_ranges, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(page_result);
    EXPECT_FALSE(page_result.value());
    EXPECT_TRUE(row_ranges.empty());

    auto bloom_result = zm_reader.row_group_bloom_filter({&pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(bloom_result);
    EXPECT_FALSE(bloom_result.value());
}

TEST(VariantZoneMapTest, ZoneMapReaderSkipsWhenFallbackValueMayContainNonNullRows) {
    auto file_meta = make_minimal_file_meta();
    ASSERT_NE(file_meta, nullptr);

    tparquet::RowGroup rg;
    ColumnReaderOptions opts;
    opts.file_meta_data = file_meta.get();
    ParquetField root_field;
    ASSIGN_OR_ABORT(auto reader, make_shredded_variant_reader(rg, opts, root_field, /*stats_on_age_chunk=*/true,
                                                              /*age_value_all_null=*/false));
    auto* vr = down_cast<VariantColumnReader*>(reader.get());

    auto path = VariantPathParser::parse_shredded_path(std::string_view("age"));
    ASSERT_OK(path);
    VariantVirtualZoneMapReader zm_reader(vr, *path, TYPE_INT_DESC);

    ObjectPool pool;
    TypeInfoPtr ti = get_type_info(LogicalType::TYPE_INT);
    auto* pred = pool.add(new_column_gt_predicate_from_datum(ti, 0, Datum(int32_t(100))));

    auto row_group_result = zm_reader.row_group_zone_map_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(row_group_result);
    EXPECT_FALSE(row_group_result.value());

    SparseRange<uint64_t> row_ranges;
    auto page_result = zm_reader.page_index_zone_map_filter({pred}, &row_ranges, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(page_result);
    EXPECT_FALSE(page_result.value());
    EXPECT_TRUE(row_ranges.empty());

    auto bloom_result = zm_reader.row_group_bloom_filter({pred}, CompoundNodeType::AND, 0, 5);
    ASSERT_OK(bloom_result);
    EXPECT_FALSE(bloom_result.value());
}

TEST(ParquetComplexColumnReaderTest, VariantVirtualZoneMapReaderSkipsWhenSourceIsNull) {
    ASSIGN_OR_ABORT(auto leaf_path, VariantPathParser::parse_shredded_path(std::string_view("age")));
    VariantVirtualZoneMapReader zm_reader(nullptr, std::move(leaf_path), TYPE_BIGINT_DESC);

    ObjectPool pool;
    const ColumnReader* leaf_reader = nullptr;
    std::vector<const ColumnPredicate*> rewritten_predicates;
    bool prepared = zm_reader._prepare_delegate_predicates({}, &pool, 10, &leaf_reader, &rewritten_predicates);
    EXPECT_FALSE(prepared);
    EXPECT_EQ(nullptr, leaf_reader);
    EXPECT_TRUE(rewritten_predicates.empty());
}

// White-box coverage for the fail-fast invariant introduced by the dict-code-leak fix.
//
// In normal flow _restore_physical_column() is only reached right after read_range()
// has swapped in the reader's PHYSICAL column, so the "lost logical destination" guard
// is unreachable end to end. The test target is built with -fno-access-control, so
// construct the reader directly and reach into its internals.
TEST(ParquetScalarColumnReaderGuardTest, RestoreRejectsLostLogicalDestination) {
    ColumnReaderOptions opts;
    ParquetField field;
    tparquet::ColumnChunk chunk_meta;
    auto make_int_col = [] { return ColumnHelper::create_column(TYPE_INT_DESC, true); };

    // RawColumnReader::_restore_physical_column errors when a PHYSICAL column
    // is still the caller-visible column but _logical_dst was lost.
    ScalarColumnReader reader(&field, &chunk_meta, &TYPE_VARCHAR_DESC, opts);
    ColumnPtr code = make_int_col();
    reader._code_column = code;
    reader._logical_dst = nullptr;
    ColumnPtr col = code;
    EXPECT_FALSE(reader._restore_physical_column(col).ok());
}

// Reports a single def level `tag` so a test can see which child a StructColumnReader takes its levels from.
class LevelTagColumnReader final : public ColumnReader {
public:
    LevelTagColumnReader(const ParquetField* field, level_t tag) : ColumnReader(field), _tag(tag) {}

    Status prepare() override { return Status::OK(); }
    Status read_range(const Range<uint64_t>&, const Filter*, ColumnPtr&) override { return Status::OK(); }
    void get_levels(level_t** def_levels, level_t** rep_levels, size_t* num_levels) override {
        *def_levels = &_tag;
        *rep_levels = nullptr;
        *num_levels = 1;
    }
    void set_need_parse_levels(bool) override {}
    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>*, int64_t*, ColumnIOTypeFlags,
                                 bool) override {}
    void select_offset_index(const SparseRange<uint64_t>&, const uint64_t) override {}

private:
    level_t _tag;
};

TEST(ParquetComplexColumnReaderTest, StructLevelSourcePrefersChildWithoutExtraRepetition) {
    // struct { a: list<int>, b: int, c: int, d: <no parquet field> }: `a` is first in map order but carries an extra
    // repetition level; `b` is the first child with one level per struct slot.
    ParquetField list_field;
    list_field.name = "a";
    list_field.type = ColumnType::ARRAY;
    list_field.level_info.max_rep_level = 1;
    ParquetField b_field;
    b_field.name = "b";
    b_field.type = ColumnType::SCALAR;
    ParquetField c_field = b_field;
    c_field.name = "c";
    ParquetField struct_field;
    struct_field.name = "s";
    struct_field.type = ColumnType::STRUCT;

    std::map<std::string, ColumnReaderPtr> children;
    children.emplace("a", std::make_unique<LevelTagColumnReader>(&list_field, 1));
    children.emplace("b", std::make_unique<LevelTagColumnReader>(&b_field, 2));
    children.emplace("c", std::make_unique<LevelTagColumnReader>(&c_field, 3));
    children.emplace("d", std::make_unique<LevelTagColumnReader>(nullptr, 4));
    children.emplace("e", nullptr);
    StructColumnReader reader(&struct_field, std::move(children));
    ASSERT_OK(reader.prepare());

    level_t* def_levels = nullptr;
    level_t* rep_levels = nullptr;
    size_t num_levels = 0;
    reader.get_levels(&def_levels, &rep_levels, &num_levels);
    ASSERT_EQ(1, num_levels);
    EXPECT_EQ(2, def_levels[0]);

    // Only repeated / field-less children: the repeated one with a parquet field wins over the field-less one.
    std::map<std::string, ColumnReaderPtr> children2;
    children2.emplace("a", std::make_unique<LevelTagColumnReader>(nullptr, 4));
    children2.emplace("b", std::make_unique<LevelTagColumnReader>(&list_field, 1));
    StructColumnReader reader2(&struct_field, std::move(children2));
    ASSERT_OK(reader2.prepare());
    reader2.get_levels(&def_levels, &rep_levels, &num_levels);
    EXPECT_EQ(1, def_levels[0]);
}

// ─── ARRAY nodes as ARRAY<VARIANT> batch columns ───────────────────────────

namespace {

using OptInt = std::optional<int64_t>;
using OptBytes = std::optional<std::string>;

// Variant value bytes of a JSON scalar; scalars do not reference the metadata dictionary.
std::string scalar_variant_bytes(std::string_view json_text) {
    auto row = parse_variant_json(json_text);
    return std::string(row.get_value().raw());
}

ColumnPtr make_bigint_column(const std::vector<OptInt>& values) {
    auto col = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    for (const auto& v : values) {
        if (v.has_value()) {
            col->append_datum(Datum(*v));
        } else {
            col->append_nulls(1);
        }
    }
    return col;
}

ColumnPtr make_binary_column(const std::vector<OptBytes>& values) {
    auto col = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    for (const auto& v : values) {
        if (v.has_value()) {
            col->append_datum(Datum(Slice(v->data(), v->size())));
        } else {
            col->append_nulls(1);
        }
    }
    return col;
}

// Nullable ARRAY<BIGINT>: one array (or null) per row.
ColumnPtr make_bigint_array_column(const std::vector<std::optional<std::vector<int64_t>>>& rows) {
    auto elements = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    auto offsets = UInt32Column::create();
    auto nulls = NullColumn::create();
    offsets->append(0);
    for (const auto& row : rows) {
        if (row.has_value()) {
            for (int64_t v : *row) {
                elements->append_datum(Datum(v));
            }
        }
        offsets->append(static_cast<uint32_t>(elements->size()));
        nulls->append(row.has_value() ? 0 : 1);
    }
    return NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)), std::move(nulls));
}

// The rewritten typed column of an object array: ARRAY<VARBINARY> over element.value, here with null element values
// (elements made only of shredded fields). A row is null when its count is nullopt.
ColumnPtr make_element_value_array_column(const std::vector<std::optional<size_t>>& counts) {
    auto elements = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto offsets = UInt32Column::create();
    auto nulls = NullColumn::create();
    offsets->append(0);
    for (const auto& count : counts) {
        if (count.has_value()) {
            elements->append_nulls(*count);
        }
        offsets->append(static_cast<uint32_t>(elements->size()));
        nulls->append(count.has_value() ? 0 : 1);
    }
    return NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)), std::move(nulls));
}

ShreddedFieldNode make_bigint_child(const std::string& path, const std::vector<OptInt>& typed,
                                    const std::vector<OptBytes>& value) {
    ShreddedFieldNode node = make_node(path, ShreddedFieldNode::Kind::SCALAR);
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(TYPE_BIGINT_DESC);
    node.typed_value_column = make_bigint_column(typed);
    node.value_column = make_binary_column(value);
    return node;
}

ShreddedFieldNode make_bigint_array_child(const std::string& path, bool scalar_array_layout,
                                          const std::vector<std::optional<std::vector<int64_t>>>& rows) {
    ShreddedFieldNode node = make_node(path, ShreddedFieldNode::Kind::ARRAY);
    node.scalar_array_layout = scalar_array_layout;
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(TypeDescriptor::create_array_type(TYPE_BIGINT_DESC));
    node.typed_value_column = make_bigint_array_column(rows);
    return node;
}

ShreddedFieldNode make_object_array_node(const std::string& path, const std::vector<std::optional<size_t>>& counts) {
    ShreddedFieldNode node = make_node(path, ShreddedFieldNode::Kind::ARRAY);
    node.typed_value_read_type =
            std::make_unique<TypeDescriptor>(TypeDescriptor::create_array_type(TYPE_VARBINARY_DESC));
    node.typed_value_column = make_element_value_array_column(counts);
    return node;
}

// The element VariantColumn (as a nullable column) of an ARRAY<VARIANT> batch column.
const Column* array_elements_of(const Column* batch_column) {
    const auto* nullable = down_cast<const NullableColumn*>(batch_column);
    return down_cast<const ArrayColumn*>(nullable->data_column().get())->elements_column().get();
}

} // namespace

// Object elements: scalar child with fallback values, field without typed_value, partially shredded object without
// residual (flattened into its leaves), nested scalar array in scalar-array layout (structured), and a nested array
// in a layout that is not structured (kept as a VARIANT path rebuilt per element).
TEST(ParquetComplexColumnReaderTest, BuildArrayBindingColumnObjectElements) {
    auto row = parse_variant_json(R"({"a":0,"k":0,"l":0,"n":0,"o":0,"s":0})");
    const std::string metadata_raw(row.get_metadata().raw());
    const std::vector<Slice> row_metadata(2, Slice(metadata_raw));

    // row 0: [elem0, elem1]; row 1: not an array (string in the array node's value column).
    ShreddedFieldNode node = make_object_array_node("arr", {2, std::nullopt});
    node.value_column = make_binary_column({std::nullopt, scalar_variant_bytes(R"("notarray")")});
    node.children.emplace_back(
            make_bigint_child("a", {1, std::nullopt}, {std::nullopt, scalar_variant_bytes(R"("s")")}));
    ShreddedFieldNode n = make_node("n");
    n.value_column = make_binary_column({scalar_variant_bytes(R"("x")"), std::nullopt});
    node.children.emplace_back(std::move(n));
    ShreddedFieldNode o = make_node("o");
    o.value_column = make_binary_column({std::nullopt, std::nullopt});
    o.children.emplace_back(make_bigint_child("o.k", {2, std::nullopt}, {std::nullopt, std::nullopt}));
    node.children.emplace_back(std::move(o));
    node.children.emplace_back(
            make_bigint_array_child("s", true, {std::vector<int64_t>{7}, std::vector<int64_t>{8, 9}}));
    node.children.emplace_back(make_bigint_array_child("l", false, {std::vector<int64_t>{1, 2}, std::nullopt}));

    auto batch = VariantColumnReader::build_array_binding_column(node, row_metadata);
    ASSERT_TRUE(batch.ok()) << batch.status().to_string();
    const Column* batch_column = batch.value().get();
    ASSERT_EQ(2, batch_column->size());
    EXPECT_FALSE(batch_column->is_null(0));
    EXPECT_TRUE(batch_column->is_null(1));

    const Column* elements = array_elements_of(batch_column);
    ASSERT_EQ(2, elements->size());
    EXPECT_EQ(R"({"a":1,"l":[1,2],"n":"x","o":{"k":2},"s":[7]})", nullable_variant_json_at(elements, 0));
    EXPECT_EQ(R"({"a":"s","s":[8,9]})", nullable_variant_json_at(elements, 1));

    // Row 0 is an array; row 1 keeps its non-array value in the fallback column.
    TopBinding binding;
    binding.kind = TopBinding::Kind::ARRAY;
    binding.node = &node;
    auto dst = batch_column->clone_empty();
    auto fallback = VariantColumn::create_fallback_column();
    VariantColumnReader::append_array_binding_row(0, binding, *batch_column, dst.get(), fallback.get());
    VariantColumnReader::append_array_binding_row(1, binding, *batch_column, dst.get(), fallback.get());
    ASSERT_EQ(2, dst->size());
    EXPECT_FALSE(dst->is_null(0));
    EXPECT_TRUE(dst->is_null(1));
    ASSERT_EQ(2, fallback->size());
    EXPECT_TRUE(fallback->is_null(0));
    ASSERT_FALSE(fallback->is_null(1));
    EXPECT_EQ(scalar_variant_bytes(R"("notarray")"), fallback->get(1).get_slice().to_string());

    // Without a fallback destination only the array column is appended.
    auto dst2 = batch_column->clone_empty();
    VariantColumnReader::append_array_binding_row(1, binding, *batch_column, dst2.get(), nullptr);
    ASSERT_EQ(1, dst2->size());
    EXPECT_TRUE(dst2->is_null(0));
}

// A partially shredded object inside the elements has residual fields: every element is rebuilt in full into the
// element remain, including a nested array child.
TEST(ParquetComplexColumnReaderTest, BuildArrayBindingColumnNestedObjectResidual) {
    auto row = parse_variant_json(R"({"k":0,"l":0,"o":{"r":3}})");
    const std::string metadata_raw(row.get_metadata().raw());
    auto residual = VariantPath::seek_view(row.as_ref(), VariantPathParser::parse(std::string("$.o")).value());
    ASSERT_TRUE(residual.ok()) << residual.status().to_string();
    const std::string residual_bytes(residual->get_value().raw());
    const std::vector<Slice> row_metadata(1, Slice(metadata_raw));

    // One row with three elements; the third has no value at all.
    ShreddedFieldNode node = make_object_array_node("arr", {3});
    ShreddedFieldNode o = make_node("o");
    o.value_column = make_binary_column({residual_bytes, std::nullopt, std::nullopt});
    o.children.emplace_back(
            make_bigint_child("o.k", {2, std::nullopt, std::nullopt}, {std::nullopt, std::nullopt, std::nullopt}));
    node.children.emplace_back(std::move(o));
    node.children.emplace_back(
            make_bigint_array_child("l", false, {std::vector<int64_t>{1, 2}, std::vector<int64_t>{3}, std::nullopt}));

    auto batch = VariantColumnReader::build_array_binding_column(node, row_metadata);
    ASSERT_TRUE(batch.ok()) << batch.status().to_string();
    const Column* elements = array_elements_of(batch.value().get());
    ASSERT_EQ(3, elements->size());
    const auto* element_variant =
            down_cast<const VariantColumn*>(down_cast<const NullableColumn*>(elements)->data_column().get());
    // Remain only: no typed paths in this batch.
    EXPECT_TRUE(element_variant->shredded_paths().empty());
    EXPECT_EQ(R"({"l":[1,2],"o":{"k":2,"r":3}})", nullable_variant_json_at(elements, 0));
    EXPECT_EQ(R"({"l":[3]})", nullable_variant_json_at(elements, 1));
    EXPECT_EQ("null", nullable_variant_json_at(elements, 2));
}

// Scalar-array layout: a null typed element is read from element.value, which must share the typed array offsets.
TEST(ParquetComplexColumnReaderTest, BuildArrayBindingColumnScalarArrayElementValue) {
    auto row = parse_variant_json(R"({"s":0})");
    const std::string metadata_raw(row.get_metadata().raw());
    const std::vector<Slice> row_metadata(2, Slice(metadata_raw));

    // Element value bytes as ARRAY<VARBINARY>: row 0 = [null, "x"], row 1 = [null].
    auto make_value_array = [](const std::vector<uint32_t>& offsets_data) {
        auto elements = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        elements->append_nulls(1);
        const std::string x = scalar_variant_bytes(R"("x")");
        elements->append_datum(Datum(Slice(x)));
        elements->append_nulls(1);
        auto offsets = UInt32Column::create();
        for (uint32_t o : offsets_data) {
            offsets->append(o);
        }
        return NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)),
                                      NullColumn::create(offsets_data.size() - 1, 0));
    };

    // Typed: row 0 = [1, null], row 1 = [3].
    ShreddedFieldNode node = make_node("arr", ShreddedFieldNode::Kind::ARRAY);
    node.scalar_array_layout = true;
    node.typed_value_read_type = std::make_unique<TypeDescriptor>(TypeDescriptor::create_array_type(TYPE_BIGINT_DESC));
    {
        auto elements = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
        elements->append_datum(Datum(int64_t{1}));
        elements->append_nulls(1);
        elements->append_datum(Datum(int64_t{3}));
        auto offsets = UInt32Column::create();
        offsets->append(0);
        offsets->append(2);
        offsets->append(3);
        node.typed_value_column = NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)),
                                                         NullColumn::create(2, 0));
    }
    node.array_element_value_column = make_value_array({0, 2, 3});

    auto batch = VariantColumnReader::build_array_binding_column(node, row_metadata);
    ASSERT_TRUE(batch.ok()) << batch.status().to_string();
    const Column* elements = array_elements_of(batch.value().get());
    ASSERT_EQ(3, elements->size());
    EXPECT_EQ("1", nullable_variant_json_at(elements, 0));
    EXPECT_EQ(R"("x")", nullable_variant_json_at(elements, 1));
    EXPECT_EQ("3", nullable_variant_json_at(elements, 2));

    // Same number of elements but different offsets: element.value would land on other elements.
    node.array_element_value_column = make_value_array({0, 1, 3});
    auto misaligned = VariantColumnReader::build_array_binding_column(node, row_metadata);
    ASSERT_FALSE(misaligned.ok());
    EXPECT_TRUE(misaligned.status().is_internal_error()) << misaligned.status().to_string();
}

} // namespace starrocks::parquet
