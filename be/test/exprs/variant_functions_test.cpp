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

#include "exprs/variant_functions.h"

#include <glog/logging.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "column/array_column.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/variant_encoder.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/mock_vectorized_expr.h"
#include "exprs/variant_path_reader.h"
#include "fs/fs.h"
#include "gutil/casts.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "types/datum.h"
#include "types/logical_type.h"
#include "types/variant.h"

namespace starrocks {

class VariantFunctionsTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::INT;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    }

    TExprNode expr_node;
};

// Helper function to read variant test data from parquet test files
static std::pair<std::string, std::string> load_variant_test_data(const std::string& metadata_file,
                                                                  const std::string& value_file) {
    FileSystem* fs = FileSystem::Default();

    std::string starrocks_home = getenv("STARROCKS_HOME");
    static std::string test_exec_dir = starrocks_home + "/be/test/exec";
    static std::string variant_test_data_dir = starrocks_home + "/be/test/formats/parquet/test_data/variant/";

    auto metadata_path = variant_test_data_dir + metadata_file;
    auto value_path = variant_test_data_dir + value_file;

    auto metadata_file_obj = *fs->new_random_access_file(metadata_path);
    auto value_file_obj = *fs->new_random_access_file(value_path);

    std::string metadata_content = *metadata_file_obj->read_all();
    std::string value_content = *value_file_obj->read_all();

    return {std::move(metadata_content), std::move(value_content)};
}

// Helper function to create VariantRowValue from test data files
static void create_variant_from_test_data(const std::string& metadata_file, const std::string& value_file,
                                          VariantRowValue& variant) {
    auto [metadata, value] = load_variant_test_data(metadata_file, value_file);
    variant = VariantRowValue(metadata, value);
}

static VariantRowValue create_variant_from_json_text(const std::string& json_text) {
    auto json = JsonValue::parse(json_text);
    CHECK(json.ok()) << json.status().to_string();
    auto encoded = VariantEncoder::encode_json_to_variant(json.value());
    CHECK(encoded.ok()) << encoded.status().to_string();
    return encoded.value();
}

static MutableColumnPtr build_nullable_int64_column(const std::vector<int64_t>& values,
                                                    const std::vector<uint8_t>& is_null) {
    auto data = Int64Column::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_bool_column(const std::vector<uint8_t>& values,
                                                   const std::vector<uint8_t>& is_null) {
    auto data = BooleanColumn::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i] != 0);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_double_column(const std::vector<double>& values,
                                                     const std::vector<uint8_t>& is_null) {
    auto data = DoubleColumn::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_varchar_column(const std::vector<std::string>& values,
                                                      const std::vector<uint8_t>& is_null) {
    auto data = BinaryColumn::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_variant_column(const std::vector<VariantRowValue>& values,
                                                      const std::vector<uint8_t>& is_null) {
    auto data = VariantColumn::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_int_array_column(const std::vector<DatumArray>& values,
                                                        const std::vector<uint8_t>& is_null) {
    auto col = ColumnHelper::create_column(TYPE_ARRAY_BIGINT_DESC, true);
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i] != 0) {
            col->append_nulls(1);
        } else {
            col->append_datum(Datum(values[i]));
        }
    }
    return col;
}

static MutableColumnPtr build_nullable_map_si_column(const std::vector<DatumMap>& values,
                                                     const std::vector<uint8_t>& is_null) {
    TypeDescriptor map_type = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC);
    auto col = ColumnHelper::create_column(map_type, true);
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i] != 0) {
            col->append_nulls(1);
        } else {
            col->append_datum(Datum(values[i]));
        }
    }
    return col;
}

static MutableColumnPtr build_nullable_struct_is_column(const std::vector<DatumStruct>& values,
                                                        const std::vector<uint8_t>& is_null) {
    TypeDescriptor struct_type = TypeDescriptor::create_struct_type({"x", "y"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});
    auto col = ColumnHelper::create_column(struct_type, true);
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i] != 0) {
            col->append_nulls(1);
        } else {
            col->append_datum(Datum(values[i]));
        }
    }
    return col;
}

// Decode VARIANT function result via VariantColumn::get_row_value so shredded/plain internals are both supported.
static StatusOr<std::string> variant_result_to_json(const ColumnPtr& result, size_t row_num) {
    ColumnPtr data_col = ColumnHelper::get_data_column(result.get());
    auto* variant_data_col = down_cast<const VariantColumn*>(data_col.get());
    if (variant_data_col == nullptr) {
        return Status::InvalidArgument("result data column is not VariantColumn");
    }
    VariantRowValue cell;
    const VariantRowValue* row = variant_data_col->get_row_value(row_num, &cell);
    if (row == nullptr) {
        return Status::InvalidArgument("failed to get variant row value");
    }
    return row->to_json();
}

static StatusOr<std::string> variant_result_to_json(const ColumnPtr& result, size_t row_num,
                                                    const cctz::time_zone& ctz) {
    ColumnPtr data_col = ColumnHelper::get_data_column(result.get());
    auto* variant_data_col = down_cast<const VariantColumn*>(data_col.get());
    if (variant_data_col == nullptr) {
        return Status::InvalidArgument("result data column is not VariantColumn");
    }
    VariantRowValue cell;
    const VariantRowValue* row = variant_data_col->get_row_value(row_num, &cell);
    if (row == nullptr) {
        return Status::InvalidArgument("failed to get variant row value");
    }
    return row->to_json(ctz);
}

// Test cases using real variant test data
class VariantFunctionsTestQuery
        : public ::testing::TestWithParam<std::tuple<std::string, std::string, std::string, std::string>> {};

TEST_P(VariantFunctionsTestQuery, variant_query_with_test_data) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();
    ColumnBuilder<TYPE_VARCHAR> path_builder(1);

    std::string metadata_file = std::get<0>(GetParam());
    std::string value_file = std::get<1>(GetParam());
    std::string param_path = std::get<2>(GetParam());
    std::string param_result = std::get<3>(GetParam());

    VariantRowValue variant;

    create_variant_from_test_data(metadata_file, value_file, variant);
    VLOG(10) << "Loaded variant value from test data: " << variant.to_string();
    variant_column->append(variant);

    if (param_path == "NULL") {
        path_builder.append_null();
    } else {
        path_builder.append(param_path);
    }

    Columns columns{variant_column, path_builder.build(true)};
    ctx->set_constant_columns(columns);
    std::ignore =
            VariantFunctions::variant_segments_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

    ColumnPtr result = VariantFunctions::variant_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    cctz::time_zone ctz;
    TimezoneUtils::find_cctz_time_zone("-04:00", ctz);

    // Ask the column whether the row is SQL NULL. A variant row is not expressible as a Datum -
    // VariantColumn::get() refuses rather than hand out a pointer into the pool it never fills -
    // and Datum::is_null() could never have answered this for a non-null row anyway: it only ever
    // saw the empty Datum that NullableColumn::get() returns for a null row.
    if (param_result == "NULL") {
        ASSERT_TRUE(result->is_null(0));
    } else {
        ASSERT_FALSE(result->is_null(0));
        auto json_result = variant_result_to_json(result, 0, ctz);
        ASSERT_TRUE(json_result.ok());
        std::string variant_str = json_result.value();
        ASSERT_EQ(param_result, variant_str);
    }

    ASSERT_TRUE(VariantFunctions::variant_segments_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// Test cases using real variant test data from parquet test files
INSTANTIATE_TEST_SUITE_P(
        VariantQueryTestWithRealData, VariantFunctionsTestQuery,
        ::testing::Values(
                // clang-format off
                // Basic primitive tests using real test data
                std::make_tuple("primitive_boolean_true.metadata", "primitive_boolean_true.value", "$", "true"),
                std::make_tuple("primitive_boolean_false.metadata", "primitive_boolean_false.value", "$", "false"),
                std::make_tuple("primitive_int8.metadata", "primitive_int8.value", "$", "42"),
                std::make_tuple("primitive_int16.metadata", "primitive_int16.value", "$", "1234"),
                std::make_tuple("primitive_int32.metadata", "primitive_int32.value", "$", "123456"),
                std::make_tuple("primitive_int64.metadata", "primitive_int64.value", "$", "1234567890123456789"),
                std::make_tuple("primitive_float.metadata", "primitive_float.value", "$", "1.234568e+09"),
                std::make_tuple("primitive_double.metadata", "primitive_double.value", "$", "1234567890.1234"),
                std::make_tuple("primitive_decimal4.metadata", "primitive_decimal4.value", "$", "12.34"),
                std::make_tuple("primitive_decimal8.metadata", "primitive_decimal8.value", "$", "12345678.9"),
                std::make_tuple("primitive_decimal16.metadata", "primitive_decimal16.value", "$", "12345678912345678.9"),
                std::make_tuple("short_string.metadata", "short_string.value", "$", "\"Less than 64 bytes (❤️ with utf8)\""),
                std::make_tuple("primitive_string.metadata", "primitive_string.value", "$", "\"This string is longer than 64 bytes and therefore does not fit in a short_string and it also includes several non ascii characters such as 🐢, 💖, ♥️, 🎣 and 🤦!!\""),
                std::make_tuple("primitive_timestamp.metadata", "primitive_timestamp.value", "$", "\"2025-04-16 12:34:56.78-04:00\""),
                std::make_tuple("primitive_timestampntz.metadata", "primitive_timestampntz.value", "$", "\"2025-04-16 12:34:56.780000\""),
                std::make_tuple("primitive_date.metadata", "primitive_date.value", "$", "\"2025-04-16\""),

                // Object and array tests
                std::make_tuple("object_primitive.metadata", "object_primitive.value", "$.int_field", "1"),
                std::make_tuple("object_nested.metadata", "object_nested.value", "$.observation.location", "\"In the Volcano\""),
                std::make_tuple("array_primitive.metadata", "array_primitive.value", "$[0]", "2"),
                std::make_tuple("array_nested.metadata", "array_nested.value", "$[0].thing.names[0]", "\"Contrarian\""),

                // Non-existent path tests
                std::make_tuple("primitive_int8.metadata", "primitive_int8.value", "$.nonexistent", "NULL"),
                std::make_tuple("primitive_string.metadata", "primitive_string.value", "$.missing", "NULL"),

                // Null path tests
                std::make_tuple("primitive_int8.metadata", "primitive_int8.value", "NULL", "NULL")
                // clang-format on
                ));

TEST_F(VariantFunctionsTest, variant_query_invalid_arguments) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // Test with no arguments
    {
        Columns columns;
        auto result = VariantFunctions::variant_query(ctx.get(), columns);
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().is_invalid_argument());
    }

    // Test with one argument
    {
        auto variant_column = VariantColumn::create();
        Columns columns{variant_column};
        auto result = VariantFunctions::variant_query(ctx.get(), columns);
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().is_invalid_argument());
    }

    // Test with three arguments
    {
        auto variant_column = VariantColumn::create();
        auto path_column = BinaryColumn::create();
        auto extra_column = BinaryColumn::create();
        Columns columns{variant_column, path_column, extra_column};
        auto result = VariantFunctions::variant_query(ctx.get(), columns);
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().is_invalid_argument());
    }
}

// Validates null-propagation when both variant input and path input are nullable-null.
TEST_F(VariantFunctionsTest, variant_query_null_columns) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // Test with all null columns
    auto variant_column = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    auto path_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());

    variant_column->append_nulls(2);
    path_column->append_nulls(2);

    Columns columns{variant_column, path_column};

    ColumnPtr result = VariantFunctions::variant_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    ASSERT_EQ("[NULL, NULL]", result->debug_string());
}

// Validates invalid json-path handling returns NULL instead of failing evaluation.
TEST_F(VariantFunctionsTest, variant_query_invalid_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();
    auto path_column = BinaryColumn::create();

    VariantRowValue variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", variant);
    variant_column->append(variant);

    // Invalid path syntax
    path_column->append("$.invalid..path");

    Columns columns{variant_column, path_column};

    ColumnPtr result = VariantFunctions::variant_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    ASSERT_EQ(1, result->size());
    ASSERT_TRUE(result->is_null(0));
}

// Validates basic object path extraction through variant_query on non-shredded rows.
TEST_F(VariantFunctionsTest, variant_query_complex_types) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();
    ColumnBuilder<TYPE_VARCHAR> path_builder(1);

    VariantRowValue variant;
    create_variant_from_test_data("object_primitive.metadata", "object_primitive.value", variant);
    variant_column->append(variant);
    path_builder.append("$.int_field");

    Columns columns{variant_column, path_builder.build(true)};
    ctx->set_constant_columns(columns);

    ColumnPtr result = VariantFunctions::variant_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    ASSERT_EQ(1, result->size());

    // Handle potential ConstColumn wrapping. Read the null flag from the column: a variant row is
    // not expressible as a Datum, and the value itself comes from get_row_value() below.
    ASSERT_FALSE(result->is_null(0));
    auto json_result = variant_result_to_json(result, 0);
    ASSERT_TRUE(json_result.ok());
    const std::string& variant_str = json_result.value();
    ASSERT_EQ("1", variant_str);
}

// Validates per-row dynamic path evaluation across multiple variant rows.
TEST_F(VariantFunctionsTest, variant_query_multiple_rows) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();
    ColumnBuilder<TYPE_VARCHAR> path_builder(1);

    // Create multiple variant values using test data
    std::vector<std::pair<std::string, std::string>> test_files = {
            {"primitive_int8.metadata", "primitive_int8.value"},
            {"primitive_boolean_true.metadata", "primitive_boolean_true.value"},
            {"short_string.metadata", "short_string.value"}};

    std::vector<VariantRowValue> variants;
    variants.reserve(test_files.size());

    for (size_t i = 0; i < test_files.size(); ++i) {
        const auto& [metadata_file, value_file] = test_files[i];
        VariantRowValue variant;
        create_variant_from_test_data(metadata_file, value_file, variant);
        variants.push_back(variant);
        variant_column->append(variant);
        path_builder.append("$");
    }

    Columns columns{variant_column, path_builder.build(true)};
    ctx->set_constant_columns(columns);

    ColumnPtr result = VariantFunctions::variant_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    ASSERT_EQ(3, result->size());

    std::vector<std::string> expected_results = {"42", "true", "\"Less than 64 bytes (❤️ with utf8)\""};
    for (size_t i = 0; i < 3; ++i) {
        auto json_result = variant_result_to_json(result, i);
        ASSERT_TRUE(json_result.ok());
        const std::string& variant_str = json_result.value();
        ASSERT_EQ(expected_results[i], variant_str);
    }
}

// Validates const variant + const path handling in variant_query (const folding path).
TEST_F(VariantFunctionsTest, variant_query_const_columns) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();
    ColumnBuilder<TYPE_VARCHAR> path_builder(1);

    // Create variant value using test data
    VariantRowValue variant;
    create_variant_from_test_data("short_string.metadata", "short_string.value", variant);
    variant_column->append(variant);
    path_builder.append("$");

    // Create const columns
    auto const_variant = ConstColumn::create(variant_column, 3);
    auto const_path = path_builder.build(true);

    Columns columns{const_variant, const_path};
    ctx->set_constant_columns(columns);

    ColumnPtr result = VariantFunctions::variant_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    ASSERT_EQ(3, result->size());

    for (size_t i = 0; i < 3; ++i) {
        auto json_result = variant_result_to_json(result, i);
        ASSERT_TRUE(json_result.ok());
        const std::string& variant_str = json_result.value();
        ASSERT_EQ("\"Less than 64 bytes (❤️ with utf8)\"", variant_str);
    }
}

// Verifies typed-column direct hit path in _do_variant_query -> try_append_typed_match_result for BIGINT.
TEST_F(VariantFunctionsTest, get_variant_int_shredded_typed_only_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ(777, result.value()->get(0).get_int64());
}

// Verifies const-path fast path with shredded typed BIGINT across multiple rows.
TEST_F(VariantFunctionsTest, get_variant_int_shredded_const_path_multi_rows) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777, 888}, {0, 0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_data = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    auto const_path = ConstColumn::create(std::move(path_data), 2);

    Columns columns{variant_column, const_path};
    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(2, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_FALSE(result.value()->is_null(1));
    ASSERT_EQ(777, result.value()->get(0).get_int64());
    ASSERT_EQ(888, result.value()->get(1).get_int64());
}

// Verifies typed object-prefix match ("a.b") followed by suffix seek (".int_field").
TEST_F(VariantFunctionsTest, get_variant_int_shredded_object_suffix_path_from_typed_variant) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    VariantRowValue typed_obj_variant;
    create_variant_from_test_data("object_primitive.metadata", "object_primitive.value", typed_obj_variant);

    MutableColumns typed;
    typed.emplace_back(build_nullable_variant_column({typed_obj_variant}, {0}));
    variant_column->set_shredded_columns({"a.b"}, {TypeDescriptor(TYPE_VARIANT)}, std::move(typed),
                                         std::move(metadata_col), std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.a.b.int_field"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ(1, result.value()->get(0).get_int64());
}

// Verifies fallback to remain row when typed path does not exist.
TEST_F(VariantFunctionsTest, get_variant_int_shredded_fallback_to_remain_when_typed_path_missing) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant = create_variant_from_json_text(R"({"int_field":1,"name":"fallback"})");
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.int_field"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ(1, result.value()->get(0).get_int64());
}

// Verifies typed-null matched path returns SQL NULL and does not fallback to remain on same path.
TEST_F(VariantFunctionsTest, get_variant_int_shredded_typed_null_no_fallback_to_remain) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("object_primitive.metadata", "object_primitive.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({0}, {1}));
    variant_column->set_shredded_columns({"int_field"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.int_field"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// One row of a shredded file: `paths` in typed_value, `rest_json` in value.
static VariantColumn::MutablePtr build_one_row_shredded_column(std::vector<std::string> paths,
                                                               std::vector<TypeDescriptor> types,
                                                               MutableColumns typed_cols,
                                                               const std::string& rest_json) {
    auto column = VariantColumn::create();
    VariantRowValue rest = create_variant_from_json_text(rest_json);
    auto rest_metadata = rest.get_metadata().raw();
    auto rest_value = rest.get_value().raw();
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    metadata_col->append(Slice(rest_metadata.data(), rest_metadata.size()));
    remain_col->append(Slice(rest_value.data(), rest_value.size()));
    column->set_shredded_columns(std::move(paths), std::move(types), std::move(typed_cols), std::move(metadata_col),
                                 std::move(remain_col));
    return column;
}

static VariantColumn::MutablePtr build_one_row_shredded_column(const std::vector<std::string>& paths,
                                                               const std::vector<int64_t>& typed,
                                                               const std::string& rest_json) {
    std::vector<TypeDescriptor> types;
    MutableColumns typed_cols;
    for (int64_t value : typed) {
        types.emplace_back(TYPE_BIGINT_DESC);
        typed_cols.emplace_back(build_nullable_int64_column({value}, {0}));
    }
    return build_one_row_shredded_column(paths, std::move(types), std::move(typed_cols), rest_json);
}

static void assert_path_ints(const ColumnPtr& column, const std::string& path,
                             const std::vector<std::optional<int64_t>>& expected) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns{column, ConstColumn::create(ColumnTestHelper::build_column<Slice>({Slice(path)}), column->size())};
    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(expected.size(), result.value()->size());
    for (size_t i = 0; i < expected.size(); ++i) {
        ASSERT_EQ(!expected[i].has_value(), result.value()->is_null(i)) << path << " at row " << i;
        if (expected[i].has_value()) {
            ASSERT_EQ(*expected[i], result.value()->get(i).get_int64()) << path << " at row " << i;
        }
    }
}

// Path reads see every row after merging columns shredded on different paths.
TEST_F(VariantFunctionsTest, get_variant_int_after_merging_differently_shredded_columns) {
    // Shredded and unshredded rows, merged in both orders.
    {
        auto shredded = build_one_row_shredded_column({"id"}, {1}, R"({"age":21})");
        auto unshredded = VariantColumn::create();
        unshredded->append(create_variant_from_json_text(R"({"id":7,"age":27})"));

        MutableColumnPtr merged = shredded->clone();
        merged->append(*unshredded, 0, 1);
        assert_path_ints(std::move(merged), "$.id", {1, 7});

        unshredded->append(*shredded, 0, 1);
        assert_path_ints(std::move(unshredded), "$.id", {7, 1});
    }
    // A path both sides hold typed stays typed; the path one side keeps in remain is folded.
    {
        auto merged = build_one_row_shredded_column({"id", "age"}, {1, 21}, R"({"zip":100})");
        merged->append(*build_one_row_shredded_column({"id"}, {7}, R"({"age":27})"), 0, 1);
        EXPECT_EQ(std::vector<std::string>{"id"}, merged->shredded_paths());
        assert_path_ints(std::move(merged), "$.age", {21, 27});
    }
    // One side shreds a.b, the other its ancestor a.
    {
        auto merged = build_one_row_shredded_column({"a.b"}, {1}, R"({"a":{"c":3}})");
        MutableColumns typed_a;
        typed_a.emplace_back(build_nullable_variant_column({create_variant_from_json_text(R"({"b":7,"c":8})")}, {0}));
        merged->append(*build_one_row_shredded_column({"a"}, {TypeDescriptor(TYPE_VARIANT)}, std::move(typed_a),
                                                      R"({"zip":200})"),
                       0, 1);
        assert_path_ints(std::move(merged), "$.a.b", {1, 7});
    }
    // Folding id rebuilds the row metadata; the fallback value {"k":5} of the kept path a must still read right.
    {
        VariantRowValue row = create_variant_from_json_text(R"({"id":1,"a":{"k":5}})");
        auto path_a = VariantPathParser::parse(std::string("$.a"));
        ASSERT_TRUE(path_a.ok());
        auto field = VariantPath::seek_view(row.as_ref(), path_a.value());
        ASSERT_TRUE(field.ok());
        std::string_view field_raw = field->get_value().raw();
        std::string_view metadata_raw = row.get_metadata().raw();
        std::string empty_object;
        VariantEncoder::append_object_container(&empty_object, {}, {}, {});

        MutableColumns typed_cols;
        typed_cols.emplace_back(build_nullable_int64_column({1}, {0}));
        typed_cols.emplace_back(build_nullable_int64_column({0}, {1}));
        MutableColumns fallback_cols;
        fallback_cols.emplace_back(nullptr);
        fallback_cols.emplace_back(VariantColumn::create_fallback_column());
        fallback_cols[1]->append_datum(Datum(Slice(field_raw.data(), field_raw.size())));
        auto metadata_col = BinaryColumn::create();
        metadata_col->append(Slice(metadata_raw.data(), metadata_raw.size()));
        auto remain_col = BinaryColumn::create();
        remain_col->append(Slice(empty_object));
        auto merged = VariantColumn::create();
        merged->set_shredded_columns({"id", "a"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(typed_cols),
                                     std::move(fallback_cols), std::move(metadata_col), std::move(remain_col));

        auto unshredded = VariantColumn::create();
        unshredded->append(create_variant_from_json_text(R"({"id":7})"));
        merged->append(*unshredded, 0, 1);
        assert_path_ints(std::move(merged), "$.a.k", {5, std::nullopt});
    }
    // Rows appended one at a time (as IF/CASE, unnest and nested-loop join do) come from the right source rows.
    {
        auto shredded = build_one_row_shredded_column({"id"}, {1}, R"({"age":21})");
        shredded->append(*build_one_row_shredded_column({"id"}, {2}, R"({"age":22})"), 0, 1);
        auto unshredded = VariantColumn::create();
        unshredded->append(create_variant_from_json_text(R"({"id":7})"));
        unshredded->append(create_variant_from_json_text(R"({"id":8})"));

        auto merged = VariantColumn::create();
        merged->append(*shredded, 0, 1);
        merged->append(*unshredded, 1, 1);
        const uint32_t second_row = 1;
        merged->append_selective(*shredded, &second_row, 0, 1);
        merged->append_value_multiple_times(*unshredded, 0, 2);
        assert_path_ints(std::move(merged), "$.id", {1, 8, 2, 7, 7});
    }
}

// Verifies array-index suffix seek from typed variant payload (e.g. "$.a.c[0]").
TEST_F(VariantFunctionsTest, get_variant_int_shredded_array_index_path_from_typed_variant) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    VariantRowValue typed_array_variant;
    create_variant_from_test_data("array_primitive.metadata", "array_primitive.value", typed_array_variant);

    MutableColumns typed;
    typed.emplace_back(build_nullable_variant_column({typed_array_variant}, {0}));
    variant_column->set_shredded_columns({"a.c"}, {TypeDescriptor(TYPE_VARIANT)}, std::move(typed),
                                         std::move(metadata_col), std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.a.c[0]"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ(2, result.value()->get(0).get_int64());
}

TEST_F(VariantFunctionsTest, numeric_strings_in_variant_fields) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variants = VariantColumn::create();
    variants->append(create_variant_from_json_text(R"({"x":"35"})"));
    variants->append(create_variant_from_json_text(R"({"x":"bad"})"));
    variants->append(create_variant_from_json_text(R"({"x":null})"));
    ColumnBuilder<TYPE_VARCHAR> paths(1);
    paths.append("$.x");
    Columns columns{variants, paths.build(true)};
    ctx->set_constant_columns(columns);

    auto integers = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(integers.ok()) << integers.status();
    ASSERT_EQ(3, integers.value()->size());
    EXPECT_EQ(35, integers.value()->get(0).get_int64());
    EXPECT_TRUE(integers.value()->is_null(1));
    EXPECT_TRUE(integers.value()->is_null(2));

    auto doubles = VariantFunctions::get_variant_double(ctx.get(), columns);
    ASSERT_TRUE(doubles.ok()) << doubles.status();
    ASSERT_EQ(3, doubles.value()->size());
    EXPECT_DOUBLE_EQ(35.0, doubles.value()->get(0).get_double());
    EXPECT_TRUE(doubles.value()->is_null(1));
    EXPECT_TRUE(doubles.value()->is_null(2));
}

TEST_F(VariantFunctionsTest, numeric_strings_in_shredded_variant_fields) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variants = VariantColumn::create();
    MutableColumns typed;
    typed.emplace_back(build_nullable_varchar_column({"35", "3.5", "bad", "NaN", ""}, {0, 0, 0, 0, 1}));
    variants->set_shredded_columns({"x"}, {TYPE_VARCHAR_DESC}, std::move(typed), nullptr, nullptr);
    ColumnBuilder<TYPE_VARCHAR> paths(1);
    paths.append("$.x");
    Columns columns{variants, paths.build(true)};
    ctx->set_constant_columns(columns);

    auto integers = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(integers.ok()) << integers.status();
    ASSERT_EQ(5, integers.value()->size());
    EXPECT_EQ(35, integers.value()->get(0).get_int64());
    for (size_t row : {2, 3, 4}) {
        EXPECT_TRUE(integers.value()->is_null(row));
    }

    auto doubles = VariantFunctions::get_variant_double(ctx.get(), columns);
    ASSERT_TRUE(doubles.ok()) << doubles.status();
    ASSERT_EQ(5, doubles.value()->size());
    EXPECT_DOUBLE_EQ(35.0, doubles.value()->get(0).get_double());
    EXPECT_DOUBLE_EQ(3.5, doubles.value()->get(1).get_double());
    for (size_t row : {2, 3, 4}) {
        EXPECT_TRUE(doubles.value()->is_null(row));
    }
}

// Verifies typed-column direct hit path for VARCHAR without remain fallback.
TEST_F(VariantFunctionsTest, get_variant_string_shredded_typed_only_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_varchar_column({"typed_string"}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_VARCHAR_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_string(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ("typed_string", result.value()->get(0).get_slice().to_string());
}

// Verifies typed-column direct hit path for BOOLEAN without remain fallback.
TEST_F(VariantFunctionsTest, get_variant_bool_shredded_typed_only_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_bool_column({1}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BOOLEAN_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_bool(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_TRUE(result.value()->get(0).get_uint8());
}

// Verifies typed-column direct hit path for DOUBLE without remain fallback.
TEST_F(VariantFunctionsTest, get_variant_double_shredded_typed_only_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_double_column({3.5}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_DOUBLE_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_double(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_DOUBLE_EQ(3.5, result.value()->get(0).get_double());
}

// Verifies numeric typed BIGINT exact-hit can be bulk-cast to DOUBLE.
TEST_F(VariantFunctionsTest, get_variant_double_shredded_numeric_cast_from_bigint) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_double(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_DOUBLE_EQ(777.0, result.value()->get(0).get_double());
}

// Verifies VARCHAR read returns SQL NULL when typed value is null on matched path.
TEST_F(VariantFunctionsTest, get_variant_string_shredded_typed_null_no_fallback_to_remain) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("object_primitive.metadata", "object_primitive.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({0}, {1}));
    variant_column->set_shredded_columns({"int_field"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.int_field"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_string(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies BOOLEAN read falls back to remain when typed path is missing.
TEST_F(VariantFunctionsTest, get_variant_bool_shredded_fallback_to_remain_when_typed_path_missing) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_boolean_true.metadata", "primitive_boolean_true.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({0}, {1}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_bool(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_TRUE(result.value()->get(0).get_uint8());
}

// Verifies DOUBLE read returns SQL NULL when typed value is null on matched path.
TEST_F(VariantFunctionsTest, get_variant_double_shredded_typed_null_no_fallback_to_remain) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("object_primitive.metadata", "object_primitive.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({0}, {1}));
    variant_column->set_shredded_columns({"int_field"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.int_field"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_double(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies variant_query returns typed BIGINT value as VARIANT when typed path is directly hit.
TEST_F(VariantFunctionsTest, variant_query_shredded_typed_only_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    auto json_result = variant_result_to_json(result.value(), 0);
    ASSERT_TRUE(json_result.ok());
    ASSERT_EQ("777", json_result.value());
}

// Verifies exact typed TYPE_VARIANT path uses the same query semantics as the row path.
TEST_F(VariantFunctionsTest, variant_query_shredded_exact_typed_variant_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant = create_variant_from_json_text(R"({"base":0})");
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    VariantRowValue typed0 = create_variant_from_json_text(R"({"x":1})");
    VariantRowValue typed1 = create_variant_from_json_text(R"([2,3])");
    MutableColumns typed;
    typed.emplace_back(build_nullable_variant_column({typed0, typed1}, {0, 0}));
    variant_column->set_shredded_columns({"typed_only"}, {TypeDescriptor(TYPE_VARIANT)}, std::move(typed),
                                         std::move(metadata_col), std::move(remain_col));

    auto path_data = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    auto const_path = ConstColumn::create(std::move(path_data), 2);
    Columns columns{variant_column, const_path};

    auto result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(2, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_FALSE(result.value()->is_null(1));

    auto row0 = variant_result_to_json(result.value(), 0);
    ASSERT_TRUE(row0.ok());
    ASSERT_EQ(R"({"x":1})", row0.value());

    auto row1 = variant_result_to_json(result.value(), 1);
    ASSERT_TRUE(row1.ok());
    ASSERT_EQ(R"([2,3])", row1.value());
}

// Verifies const variant + const path combination uses row=0 correctly in shredded mode for all output rows.
TEST_F(VariantFunctionsTest, variant_query_shredded_const_variant_and_const_path_multi_rows) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto const_variant = ConstColumn::create(std::move(variant_column), 3);
    auto path_data = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    auto const_path = ConstColumn::create(std::move(path_data), 3);

    Columns columns{const_variant, const_path};
    auto result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(3, result.value()->size());
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_FALSE(result.value()->is_null(i));
        auto json_result = variant_result_to_json(result.value(), i);
        ASSERT_TRUE(json_result.ok());
        ASSERT_EQ("777", json_result.value());
    }
}

// Verifies typed-only object (single non-root key) reports OBJECT for variant_typeof.
TEST_F(VariantFunctionsTest, variant_typeof_typed_only_single_key_object) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"root"}, {TYPE_BIGINT_DESC}, std::move(typed), nullptr, nullptr);

    Columns columns{variant_column};
    auto result = VariantFunctions::variant_typeof(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ("Object", result.value()->get(0).get_slice().to_string());
}

// Verifies typed-only ARRAY under non-root key still reports OBJECT at variant root.
TEST_F(VariantFunctionsTest, variant_typeof_typed_only_array_under_key_object) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int_array_column({DatumArray{Datum(int64_t(1)), Datum(int64_t(2))}}, {0}));
    variant_column->set_shredded_columns({"arr_root"}, {TYPE_ARRAY_BIGINT_DESC}, std::move(typed), nullptr, nullptr);

    Columns columns{variant_column};
    auto result = VariantFunctions::variant_typeof(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ("Object", result.value()->get(0).get_slice().to_string());
}

// Verifies multi-key typed-only typeof is OBJECT at root.
TEST_F(VariantFunctionsTest, variant_typeof_multi_key_typed_only_object) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({1}, {0}));
    typed.emplace_back(build_nullable_varchar_column({"x"}, {0}));
    variant_column->set_shredded_columns({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC}, std::move(typed), nullptr,
                                         nullptr);

    Columns columns{variant_column};
    auto result = VariantFunctions::variant_typeof(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ("Object", result.value()->get(0).get_slice().to_string());
}

// Verifies variant_query can hit a non-root typed-only scalar path directly.
TEST_F(VariantFunctionsTest, variant_query_typed_only_scalar_non_root_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"root"}, {TYPE_BIGINT_DESC}, std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.root"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    auto json_result = variant_result_to_json(result.value(), 0);
    ASSERT_TRUE(json_result.ok());
    ASSERT_EQ("777", json_result.value());
}

// Verifies get_variant_bool("$.root") uses typed-only boolean directly.
TEST_F(VariantFunctionsTest, get_variant_bool_typed_only_non_root_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_bool_column({1}, {0}));
    variant_column->set_shredded_columns({"root"}, {TYPE_BOOLEAN_DESC}, std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.root"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_bool(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_TRUE(result.value()->get(0).get_uint8());
}

// Verifies typed null at non-root path does not fallback to remain payload.
TEST_F(VariantFunctionsTest, get_variant_int_typed_null_no_fallback_to_remain_non_root_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto remain_variant = create_variant_from_json_text("123");
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({0}, {1}));
    variant_column->set_shredded_columns({"root"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.root"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies typed-only ARRAY under non-root key supports suffix seek.
TEST_F(VariantFunctionsTest, get_variant_int_typed_only_array_non_root_index) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int_array_column({DatumArray{Datum(int64_t(1)), Datum(int64_t(2))}}, {0}));
    variant_column->set_shredded_columns({"root"}, {TYPE_ARRAY_BIGINT_DESC}, std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.root[1]"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ(2, result.value()->get(0).get_int64());
}

// Verifies typed-only ARRAY under non-root key out-of-range index returns NULL.
TEST_F(VariantFunctionsTest, get_variant_int_typed_only_array_non_root_index_out_of_range_returns_null) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int_array_column({DatumArray{Datum(int64_t(1)), Datum(int64_t(2))}}, {0}));
    variant_column->set_shredded_columns({"root"}, {TYPE_ARRAY_BIGINT_DESC}, std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.root[9]"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies scalar path type mismatch (indexing scalar at non-root path) returns NULL.
TEST_F(VariantFunctionsTest, get_variant_int_typed_only_scalar_non_root_index_type_mismatch_returns_null) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({777}, {0}));
    variant_column->set_shredded_columns({"root"}, {TYPE_BIGINT_DESC}, std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.root[0]"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies typed hit with incompatible result type returns NULL when remain cannot satisfy path.
TEST_F(VariantFunctionsTest, get_variant_int_typed_path_string_type_mismatch_returns_null) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_varchar_column({"typed_string"}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_VARCHAR_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies typed-hit cast failure does not fallback to remain on same path (current locked behavior).
TEST_F(VariantFunctionsTest, get_variant_int_typed_cast_fail_does_not_fallback_to_remain_same_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto remain_variant = create_variant_from_json_text(R"({"typed_only":123})");
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_varchar_column({"typed_string"}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_VARCHAR_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0));
}

// Verifies numeric typed DOUBLE exact-hit can be bulk-cast to BIGINT.
TEST_F(VariantFunctionsTest, get_variant_int_shredded_numeric_cast_from_double) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_double_column({7.0}, {0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_DOUBLE_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.typed_only"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
    ASSERT_EQ(7, result.value()->get(0).get_int64());
}

// Verifies missing path and explicit JSON null are both surfaced as SQL NULL.
TEST_F(VariantFunctionsTest, get_variant_int_missing_and_json_null_both_return_null) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();
    variant_column->append(create_variant_from_json_text(R"({"a":null})"));
    variant_column->append(create_variant_from_json_text(R"({"b":1})"));

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.a", "$.a"});
    Columns columns{variant_column, path_column};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(2, result.value()->size());
    ASSERT_TRUE(result.value()->is_null(0)); // explicit json null
    ASSERT_TRUE(result.value()->is_null(1)); // missing path
}

// Verifies base_shredded + const typed column reads use typed row 0 across rows.
TEST_F(VariantFunctionsTest, get_variant_int_base_shredded_const_typed_column) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant = create_variant_from_json_text(R"({"a":0})");
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));
    remain_col->append(Slice(remain_value.data(), remain_value.size()));

    auto typed_data = ColumnTestHelper::build_column<int64_t>({42});
    MutableColumns typed;
    typed.emplace_back(ConstColumn::create(std::move(typed_data), 2));
    variant_column->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    auto path_data = ColumnTestHelper::build_column<Slice>({"$.a"});
    auto const_path = ConstColumn::create(std::move(path_data), 2);
    Columns columns{variant_column, const_path};

    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(2, result.value()->size());
    ASSERT_EQ(42, result.value()->get(0).get_int64());
    ASSERT_EQ(42, result.value()->get(1).get_int64());
}

// Verifies that querying a path (e.g. "$.a.b") that is a strict prefix of a
// typed column path ("a.b.c") returns the COMPLETE sub-object (merging the
// typed child "c" and the remain field "d"), not just the incomplete remain.
//
// Schema: typed column a.b.c = 42, remain = {"a":{"b":{"d":"hello"}}}
// Query "$.a.b" must produce a variant where $.c == 42 AND $.d == "hello".
TEST_F(VariantFunctionsTest, variant_query_parent_path_of_typed_column_returns_complete_object) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    // Typed column: a.b.c = 42
    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({42}, {0}));

    // Remain payload: {"a":{"b":{"d":"hello"}}}  (c was shredded out, so absent here)
    VariantRowValue remain_variant = create_variant_from_json_text(R"({"a":{"b":{"d":"hello"}}})");
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value_raw = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
    remain_col->append(Slice(remain_value_raw.data(), remain_value_raw.size()));

    variant_column->set_shredded_columns({"a.b.c"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));

    // Step 1: query "$.a.b" — parent of typed column "a.b.c"
    auto path_data = ColumnTestHelper::build_column<Slice>({"$.a.b"});
    auto const_path = ConstColumn::create(std::move(path_data), 1);
    Columns columns{variant_column, const_path};

    auto ab_result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(ab_result.ok());
    ASSERT_EQ(1, ab_result.value()->size());
    ASSERT_FALSE(ab_result.value()->is_null(0));

    // Step 2: query "$.c" from the sub-object — must be 42 (from typed column)
    {
        auto sub_path = ColumnTestHelper::build_column<Slice>({"$.c"});
        Columns sub_cols{ab_result.value(), ConstColumn::create(std::move(sub_path), 1)};
        auto c_result = VariantFunctions::get_variant_int(ctx.get(), sub_cols);
        ASSERT_TRUE(c_result.ok());
        ASSERT_EQ(1, c_result.value()->size());
        ASSERT_FALSE(c_result.value()->is_null(0)) << "$.c must exist (from typed column)";
        ASSERT_EQ(42, c_result.value()->get(0).get_int64());
    }

    // Step 3: query "$.d" from the sub-object — must be non-null (from remain payload)
    {
        auto sub_path = ColumnTestHelper::build_column<Slice>({"$.d"});
        Columns sub_cols{ab_result.value(), ConstColumn::create(std::move(sub_path), 1)};
        auto d_result = VariantFunctions::get_variant_string(ctx.get(), sub_cols);
        ASSERT_TRUE(d_result.ok());
        ASSERT_EQ(1, d_result.value()->size());
        ASSERT_FALSE(d_result.value()->is_null(0)) << "$.d must exist (from remain payload)";
    }
}

// Verifies typed-only MAP under non-root key can be queried as VARIANT.
TEST_F(VariantFunctionsTest, variant_query_typed_only_map_non_root_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    DatumMap m;
    m[(Slice) "k1"] = (int32_t)1;
    m[(Slice) "k2"] = (int32_t)2;
    MutableColumns typed;
    typed.emplace_back(build_nullable_map_si_column({m}, {0}));
    variant_column->set_shredded_columns({"map_root"},
                                         {TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC)},
                                         std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.map_root"});
    Columns columns{variant_column, path_column};
    auto result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
}

// Verifies typed-only STRUCT under non-root key can be queried as VARIANT.
TEST_F(VariantFunctionsTest, variant_query_typed_only_struct_non_root_path) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto variant_column = VariantColumn::create();

    DatumStruct s{Datum(int32_t(7)), Datum("x")};
    MutableColumns typed;
    typed.emplace_back(build_nullable_struct_is_column({s}, {0}));
    variant_column->set_shredded_columns(
            {"struct_root"}, {TypeDescriptor::create_struct_type({"x", "y"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC})},
            std::move(typed), nullptr, nullptr);

    auto path_column = ColumnTestHelper::build_column<Slice>({"$.struct_root"});
    Columns columns{variant_column, path_column};
    auto result = VariantFunctions::variant_query(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    ASSERT_EQ(1, result.value()->size());
    ASSERT_FALSE(result.value()->is_null(0));
}

// Verifies kFullMaterialize partial materialisation: when the query path is a strict prefix
// of shredded typed column paths, _read_full_partial merges only the relevant typed columns
// with the remain subtree — avoiding a full row rebuild.
//
// Setup:
//   remain  : {"a": {"b": {"other": "world"}}}   (a.b.c and a.b.d were shredded away)
//   typed   : a.b.c = 42 (INT64), a.b.d = "hello" (VARCHAR)
// Query: $.a.b  →  kFullMaterialize (a.b is strict prefix of a.b.c and a.b.d)
// Expected: result contains all three fields: c=42, d="hello", other="world"
TEST_F(VariantFunctionsTest, variant_path_reader_full_materialize_partial_merge) {
    // Remain: a.b.other only (a.b.c / a.b.d were shredded into typed columns).
    VariantRowValue remain_variant = create_variant_from_json_text(R"({"a": {"b": {"other": "world"}}})");
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    auto remain_meta_raw = remain_variant.get_metadata().raw();
    auto remain_val_raw = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_meta_raw.data(), remain_meta_raw.size()));
    remain_col->append(Slice(remain_val_raw.data(), remain_val_raw.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({42}, {0}));
    typed.emplace_back(build_nullable_varchar_column({"hello"}, {0}));

    auto variant_column = VariantColumn::create();
    variant_column->set_shredded_columns({"a.b.c", "a.b.d"}, {TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC}, std::move(typed),
                                         std::move(metadata_col), std::move(remain_col));

    // Prepare reader for $.a.b — a strict prefix of typed paths a.b.c and a.b.d.
    auto path_result = VariantPathParser::parse(std::string("$.a.b"));
    ASSERT_TRUE(path_result.ok());
    VariantPath path = std::move(path_result).value();
    VariantPathReader reader;
    reader.prepare(variant_column.get(), &path);

    auto result = reader.read_row(0);
    ASSERT_EQ(VariantReadState::kValue, result.state);

    // Result must contain all three fields merged from typed columns and remain subtree.
    auto json = result.value.to_json();
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    const std::string& json_str = json.value();
    EXPECT_NE(std::string::npos, json_str.find("\"other\"")) << "missing 'other' from remain in: " << json_str;
    EXPECT_NE(std::string::npos, json_str.find("42")) << "missing typed int value 42 in: " << json_str;
    EXPECT_NE(std::string::npos, json_str.find("\"hello\"")) << "missing typed string 'hello' in: " << json_str;
}

// Verifies that unrelated typed columns (outside the query prefix) are excluded from
// _read_full_partial — i.e. x.y.z is not merged into the $.a.b result.
TEST_F(VariantFunctionsTest, variant_path_reader_full_materialize_excludes_unrelated_typed_columns) {
    VariantRowValue remain_variant = create_variant_from_json_text(R"({"a": {"b": {"other": "world"}}})");
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    auto remain_meta_raw = remain_variant.get_metadata().raw();
    auto remain_val_raw = remain_variant.get_value().raw();
    metadata_col->append(Slice(remain_meta_raw.data(), remain_meta_raw.size()));
    remain_col->append(Slice(remain_val_raw.data(), remain_val_raw.size()));

    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({42}, {0}));  // a.b.c — relevant
    typed.emplace_back(build_nullable_int64_column({999}, {0})); // x.y.z — unrelated

    auto variant_column = VariantColumn::create();
    variant_column->set_shredded_columns({"a.b.c", "x.y.z"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(typed),
                                         std::move(metadata_col), std::move(remain_col));

    auto path_result = VariantPathParser::parse(std::string("$.a.b"));
    ASSERT_TRUE(path_result.ok());
    VariantPath path = std::move(path_result).value();
    VariantPathReader reader;
    reader.prepare(variant_column.get(), &path);

    auto result = reader.read_row(0);
    ASSERT_EQ(VariantReadState::kValue, result.state);

    auto json = result.value.to_json();
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    const std::string& json_str = json.value();
    // a.b.c value 42 should be present
    EXPECT_NE(std::string::npos, json_str.find("42")) << "missing a.b.c=42 in: " << json_str;
    // x.y.z value 999 must NOT appear in the a.b subtree result
    EXPECT_EQ(std::string::npos, json_str.find("999")) << "unrelated x.y.z=999 leaked into: " << json_str;
}

// ---------------------------------------------------------------------------
// Typed path with fallback values (value does not fit the typed column type)
// ---------------------------------------------------------------------------

// Typed BIGINT path "a" plus its fallback column. Rows: {"a":1} (typed), {"a":"x"} and {"a":{"k":1}} (fallback,
// decoded with the row metadata), {"b":2} (no "a").
static MutableColumnPtr build_bigint_path_with_fallback_rows() {
    const std::vector<std::string> rows_json = {R"({"a":1})", R"({"a":"x"})", R"({"a":{"k":1}})", R"({"b":2})"};
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    auto typed = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
    auto fallback = VariantColumn::create_fallback_column();
    auto path_a = VariantPathParser::parse(std::string("$.a"));
    CHECK(path_a.ok());
    std::string empty_object;
    VariantEncoder::append_object_container(&empty_object, {}, {}, {});
    for (const auto& json : rows_json) {
        VariantRowValue row = create_variant_from_json_text(json);
        std::string_view metadata_raw = row.get_metadata().raw();
        metadata->append(Slice(metadata_raw.data(), metadata_raw.size()));
        auto field = VariantPath::seek_view(row.as_ref(), path_a.value());
        if (!field.ok() || field->is_null()) {
            std::string_view value_raw = row.get_value().raw();
            remain->append(Slice(value_raw.data(), value_raw.size()));
            typed->append_nulls(1);
            fallback->append_nulls(1);
            continue;
        }
        remain->append(Slice(empty_object));
        auto as_int = field->get_value().get_int8();
        if (as_int.ok()) {
            typed->append_datum(Datum(static_cast<int64_t>(as_int.value())));
            fallback->append_nulls(1);
        } else {
            typed->append_nulls(1);
            std::string_view field_raw = field->get_value().raw();
            fallback->append_datum(Datum(Slice(field_raw.data(), field_raw.size())));
        }
    }
    MutableColumns typed_columns;
    typed_columns.emplace_back(std::move(typed));
    MutableColumns fallback_columns;
    fallback_columns.emplace_back(std::move(fallback));
    auto col = VariantColumn::create();
    col->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(typed_columns), std::move(fallback_columns),
                              std::move(metadata), std::move(remain));
    return col;
}

static Columns const_path_columns(const ColumnPtr& variant_column, const std::string& path, FunctionContext* ctx) {
    ColumnBuilder<TYPE_VARCHAR> path_builder(1);
    path_builder.append(path);
    Columns columns{variant_column, path_builder.build(true)};
    ctx->set_constant_columns(columns);
    auto st = VariantFunctions::variant_segments_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    CHECK(st.ok()) << st.to_string();
    return columns;
}

TEST_F(VariantFunctionsTest, typed_path_with_fallback_is_not_typed_exact) {
    ColumnPtr col = build_bigint_path_with_fallback_rows();
    auto path = VariantPathParser::parse(std::string("$.a"));
    ASSERT_TRUE(path.ok());
    VariantPathReader reader;
    reader.prepare(down_cast<const VariantColumn*>(col.get()), &path.value());
    EXPECT_FALSE(reader.is_typed_exact());
    auto read = reader.read_row(1);
    ASSERT_EQ(VariantReadState::kValue, read.state);
    EXPECT_EQ(R"("x")", read.value.to_json().value());
    EXPECT_EQ(VariantReadState::kNull, reader.read_row(3).state);
}

TEST_F(VariantFunctionsTest, get_variant_with_fallback_values) {
    ColumnPtr col = build_bigint_path_with_fallback_rows();
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto columns = const_path_columns(col, "$.a", ctx.get());
        auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        ASSERT_EQ(4, result.value()->size());
        EXPECT_EQ(1, result.value()->get(0).get_int64());
        EXPECT_TRUE(result.value()->is_null(1)); // "x" does not cast to BIGINT
        EXPECT_TRUE(result.value()->is_null(2)); // object does not cast to BIGINT
        EXPECT_TRUE(result.value()->is_null(3)); // missing
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    }
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto columns = const_path_columns(col, "$.a", ctx.get());
        auto result = VariantFunctions::get_variant_string(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        EXPECT_EQ("1", result.value()->get(0).get_slice().to_string());
        EXPECT_EQ("x", result.value()->get(1).get_slice().to_string());
        EXPECT_TRUE(result.value()->is_null(3));
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    }
}

TEST_F(VariantFunctionsTest, variant_query_with_fallback_values) {
    ColumnPtr col = build_bigint_path_with_fallback_rows();
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto columns = const_path_columns(col, "$.a", ctx.get());
        auto result = VariantFunctions::variant_query(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        EXPECT_EQ("1", variant_result_to_json(result.value(), 0).value());
        EXPECT_EQ(R"("x")", variant_result_to_json(result.value(), 1).value());
        EXPECT_EQ(R"({"k":1})", variant_result_to_json(result.value(), 2).value());
        EXPECT_TRUE(result.value()->is_null(3));
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    }
    {
        // A path below the typed path is read from the fallback value.
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto columns = const_path_columns(col, "$.a.k", ctx.get());
        auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        EXPECT_TRUE(result.value()->is_null(0));
        EXPECT_TRUE(result.value()->is_null(1));
        EXPECT_EQ(1, result.value()->get(2).get_int64());
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    }
}

TEST_F(VariantFunctionsTest, variant_typeof_with_fallback_values) {
    ColumnPtr col = build_bigint_path_with_fallback_rows();
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns{col};
    auto result = VariantFunctions::variant_typeof(ctx.get(), columns);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ("Object", result.value()->get(i).get_slice().to_string()) << "row " << i;
    }
}

// is_variant_null is TRUE only for a VARIANT null: a JSON null at a path is told apart from a missing path, and a
// SQL NULL input is FALSE.
TEST_F(VariantFunctionsTest, is_variant_null) {
    auto variant_column = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    for (const char* json : {R"({"a":null})", R"({"a":1})", R"({"b":2})", "null"}) {
        auto row = VariantEncoder::encode_json_text_to_variant(json);
        ASSERT_TRUE(row.ok()) << row.status().to_string();
        variant_column->append_datum(Datum(&row.value()));
    }
    variant_column->append_nulls(1);
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // The rows themselves: only the top-level JSON null is a VARIANT null; SQL NULL is FALSE, not NULL.
    {
        Columns columns{variant_column};
        auto result = VariantFunctions::is_variant_null(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        ASSERT_FALSE(result.value()->is_nullable());
        const std::vector<uint8_t> expected = {0, 0, 0, 1, 0};
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(expected[i], result.value()->get(i).get_uint8()) << "row " << i;
        }
    }

    // On '$.a': JSON null -> TRUE, value -> FALSE, missing path / null input -> FALSE.
    {
        auto path = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("$.a"), variant_column->size());
        Columns query_columns{variant_column, path};
        ctx->set_constant_columns(query_columns);
        auto prepared = VariantFunctions::variant_segments_prepare(ctx.get(),
                                                                   FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepared.ok()) << prepared.to_string();
        auto queried = VariantFunctions::variant_query(ctx.get(), query_columns);
        ASSERT_TRUE(queried.ok()) << queried.status().to_string();
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        Columns columns{queried.value()};
        auto result = VariantFunctions::is_variant_null(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        const std::vector<uint8_t> expected = {1, 0, 0, 0, 0};
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(expected[i], result.value()->get(i).get_uint8()) << "row " << i;
        }
    }

    // Only-null and constant inputs.
    {
        Columns columns{ColumnHelper::create_const_null_column(3)};
        auto result = VariantFunctions::is_variant_null(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        ASSERT_EQ(3, result.value()->size());
        EXPECT_EQ(0, result.value()->get(2).get_uint8());
    }
    {
        auto null_row = VariantEncoder::encode_json_text_to_variant("null");
        ASSERT_TRUE(null_row.ok());
        auto data = VariantColumn::create();
        data->append_datum(Datum(&null_row.value()));
        Columns columns{ConstColumn::create(std::move(data), 4)};
        auto result = VariantFunctions::is_variant_null(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        ASSERT_TRUE(result.value()->is_constant());
        ASSERT_EQ(4, result.value()->size());
        EXPECT_EQ(1, result.value()->get(3).get_uint8());
    }

    // Shredded rows with typed or fallback values are objects.
    {
        Columns columns{build_bigint_path_with_fallback_rows()};
        auto result = VariantFunctions::is_variant_null(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        for (size_t i = 0; i < 4; ++i) {
            EXPECT_EQ(0, result.value()->get(i).get_uint8()) << "row " << i;
        }
    }
}

// An ARRAY<VARIANT> typed path (a shredded array) whose elements are a shredded VariantColumn, with a fallback
// value in another row: the path is not typed-exact, so rows are read one by one and the array cell must be
// encoded from the columns (a Datum cannot read the element VariantColumn).
TEST_F(VariantFunctionsTest, variant_query_array_of_variant_path_with_fallback) {
    // Elements: [{"k":1},{"k":2}] for row 0, as a typed-only element VariantColumn with typed path "k".
    MutableColumns element_typed;
    element_typed.emplace_back(build_nullable_int64_column({1, 2}, {0, 0}));
    auto element_column = VariantColumn::create();
    element_column->set_shredded_columns({"k"}, {TYPE_BIGINT_DESC}, std::move(element_typed), nullptr, nullptr);
    auto elements = NullableColumn::create(std::move(element_column), NullColumn::create(2, 0));
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(2);
    offsets->append(2);
    auto nulls = NullColumn::create(2, 0);
    nulls->get_data()[1] = 1;
    MutableColumns typed;
    typed.emplace_back(
            NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)), std::move(nulls)));

    // Row 1: "items" is the string "x", kept in the fallback column.
    VariantRowValue string_value = create_variant_from_json_text(R"("x")");
    auto string_raw = string_value.get_value().raw();
    MutableColumns fallback;
    auto fallback_column = VariantColumn::create_fallback_column();
    fallback_column->append_nulls(1);
    fallback_column->append_datum(Datum(Slice(string_raw.data(), string_raw.size())));
    fallback.emplace_back(std::move(fallback_column));

    std::string empty_object;
    VariantEncoder::append_object_container(&empty_object, {}, {}, {});
    auto metadata_raw = string_value.get_metadata().raw();
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    for (int i = 0; i < 2; ++i) {
        metadata->append(Slice(metadata_raw.data(), metadata_raw.size()));
        remain->append(Slice(empty_object));
    }
    auto col = VariantColumn::create();
    col->set_shredded_columns({"items"}, {TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT))},
                              std::move(typed), std::move(fallback), std::move(metadata), std::move(remain));
    ColumnPtr variant_column = std::move(col);

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto columns = const_path_columns(variant_column, "$.items", ctx.get());
        auto result = VariantFunctions::variant_query(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        EXPECT_EQ(R"([{"k":1},{"k":2}])", variant_result_to_json(result.value(), 0).value());
        EXPECT_EQ(R"("x")", variant_result_to_json(result.value(), 1).value());
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    }
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto columns = const_path_columns(variant_column, "$.items[1].k", ctx.get());
        auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status().to_string();
        EXPECT_EQ(2, result.value()->get(0).get_int64());
        EXPECT_TRUE(result.value()->is_null(1));
        std::ignore = VariantFunctions::variant_segments_close(ctx.get(),
                                                               FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    }
}

// The typed fast path (const path, exact typed hit, typed DOUBLE != BIGINT) must range-check like the row path:
// a double BIGINT cannot hold reads as NULL instead of a wrapped or undefined value.
TEST_F(VariantFunctionsTest, get_variant_int_shredded_double_out_of_range_returns_null) {
    auto variant_column = VariantColumn::create();
    auto metadata_col = BinaryColumn::create();
    auto remain_col = BinaryColumn::create();
    VariantRowValue remain_variant;
    create_variant_from_test_data("primitive_int8.metadata", "primitive_int8.value", remain_variant);
    auto remain_metadata = remain_variant.get_metadata().raw();
    auto remain_value = remain_variant.get_value().raw();
    for (int i = 0; i < 4; ++i) {
        metadata_col->append(Slice(remain_metadata.data(), remain_metadata.size()));
        remain_col->append(Slice(remain_value.data(), remain_value.size()));
    }

    MutableColumns typed;
    typed.emplace_back(
            build_nullable_double_column({7.0, 1e20, std::numeric_limits<double>::quiet_NaN(), -3.5}, {0, 0, 0, 0}));
    variant_column->set_shredded_columns({"typed_only"}, {TYPE_DOUBLE_DESC}, std::move(typed), std::move(metadata_col),
                                         std::move(remain_col));
    ColumnPtr col = std::move(variant_column);

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto columns = const_path_columns(col, "$.typed_only", ctx.get());
    auto result = VariantFunctions::get_variant_int(ctx.get(), columns);
    std::ignore =
            VariantFunctions::variant_segments_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    ASSERT_TRUE(result.ok()) << result.status().to_string();
    ASSERT_EQ(4, result.value()->size());
    EXPECT_EQ(7, result.value()->get(0).get_int64());
    EXPECT_TRUE(result.value()->is_null(1));
    EXPECT_TRUE(result.value()->is_null(2));
    EXPECT_EQ(-3, result.value()->get(3).get_int64());
}

} // namespace starrocks
