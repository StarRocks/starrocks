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

#include "exprs/json_functions.h"

#include <glog/logging.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>
#include <velocypack/vpack.h>

#include <limits>
#include <random>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "butil/time.h"
#include "column/array_column.h"
#include "column/column.h"
#include "column/const_column.h"
#include "column/flat_json/json_flattener.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/mock_vectorized_expr.h"
#include "gtest/gtest-param-test.h"
#include "gutil/casts.h"
#include "gutil/strings/strip.h"
#include "runtime/runtime_state.h"
#include "types/json_value.h"
#include "types/logical_type.h"

namespace starrocks {

class JsonFunctionsTest : public ::testing::Test {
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

public:
    TExprNode expr_node;
};

TEST_F(JsonFunctionsTest, get_json_string_casting) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto strings = BinaryColumn::create();
    auto strings2 = BinaryColumn::create();

    std::string values[] = {
            R"({"k1":    1})",          //int, 1 key
            R"({"k1":    1, "k2": 2})", // 2 keys, get the former
            R"({"k0":    0, "k1": 1})", // 2 keys, get  the latter

            R"({"k1":    3.14159})",                 //double, 1 key
            R"({"k0":    2.71828, "k1":  3.14159})", // 2 keys, get  the former
            R"({"k1":    3.14159, "k2":  2.71828})", // 2 keys, get  the latter

            R"({"k1":    "{\"k11\":       \"v11\"}"})",                                        //string, 1 key
            R"({"k0":    "{\"k01\":       \"v01\"}",  "k1":     "{\"k11\":       \"v11\"}"})", // 2 keys, get  the former
            R"({"k1":    "{\"k11\":       \"v11\"}",  "k2":     "{\"k21\": \"v21\"}"})", // 2 keys, get  the latter

            R"({"k1":    {"k11":       "v11"}})",                             //object, 1 key
            R"({"k0":    {"k01":       "v01"},  "k1":     {"k11": "v11"}})",  // 2 keys, get  the former
            R"({"k1":    {"k11":       "v11"},  "k2":     {"k21": "v21"}})"}; // 2 keys, get  the latter

    std::string strs[] = {"$.k1", "$.k1", "$.k1", "$.k1", "$.k1", "$.k1",
                          "$.k1", "$.k1", "$.k1", "$.k1", "$.k1", "$.k1"};
    std::string length_strings[] = {"1",
                                    "1",
                                    "1",
                                    "3.14159",
                                    "3.14159",
                                    "3.14159",
                                    R"({"k11":       "v11"})",
                                    R"({"k11":       "v11"})",
                                    R"({"k11":       "v11"})",
                                    R"({"k11": "v11"})",
                                    R"({"k11": "v11"})",
                                    R"({"k11": "v11"})"};

    for (int j = 0; j < std::size(values); ++j) {
        strings->append(values[j]);
        strings2->append(strs[j]);
    }

    columns.emplace_back(strings);
    columns.emplace_back(strings2);

    ctx.get()->set_constant_columns(columns);
    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ColumnPtr result = JsonFunctions::get_json_string(ctx.get(), columns).value();

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < std::size(values); ++j) {
        ASSERT_EQ(length_strings[j], v->get_slice(j).to_string());
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// Random JSON text for get_json_* with a constant key path: valid documents with duplicate keys, every kind of
// value, escapes and invalid UTF-8, plus truncated and corrupted ones.
class RandomJsonText {
public:
    explicit RandomJsonText(uint64_t seed) : _rng(seed) {}

    std::string next() {
        std::string out;
        if (_rng() % 8 == 0) {
            out.push_back(" \t\n\v"[_rng() % 4]);
        }
        if (_rng() % 10 == 0) {
            value(&out, 0);
        } else {
            object(&out, 0);
        }
        switch (_rng() % 12) {
        case 0:
            out.resize(_rng() % (out.size() + 1));
            break;
        case 1:
            out.insert(out.begin() + _rng() % (out.size() + 1), static_cast<char>(_rng() % 256));
            break;
        case 2:
            out += " x";
            break;
        case 3:
            out += "  ";
            break;
        default:
            break;
        }
        return out;
    }

private:
    void key(std::string* out) {
        static const char* keys[] = {"a", "b", "k1", "a.b", "", "A", "\\u0061", "é"};
        out->push_back('"');
        out->append(keys[_rng() % std::size(keys)]);
        out->push_back('"');
    }

    void object(std::string* out, int depth) {
        out->push_back('{');
        int n = _rng() % 5;
        for (int i = 0; i < n; ++i) {
            if (i > 0) out->append(_rng() % 2 ? "," : ", ");
            key(out);
            out->append(_rng() % 2 ? ":" : ": ");
            value(out, depth + 1);
        }
        out->push_back('}');
    }

    void value(std::string* out, int depth) {
        static const char* scalars[] = {"0",
                                        "-0",
                                        "1",
                                        "-1",
                                        "42",
                                        "2147483647",
                                        "2147483648",
                                        "-2147483648",
                                        "-2147483649",
                                        "9223372036854775807",
                                        "9223372036854775808",
                                        "-9223372036854775808",
                                        "-9223372036854775809",
                                        "18446744073709551615",
                                        "18446744073709551616",
                                        "1.5",
                                        "-0.0",
                                        "0.3",
                                        "1e2",
                                        "1E400",
                                        "-1e-400",
                                        "123456789012345678901234567890",
                                        "true",
                                        "false",
                                        "null",
                                        "01",
                                        "+1",
                                        "nan",
                                        "\"x\"",
                                        "\"\"",
                                        "\"12\"",
                                        "\"\\u00e9\"",
                                        "\"\\ud83d\\ude00\"",
                                        "\"\\ud800\"",
                                        "\"a\\u0000b\"",
                                        "\"\\n\\t\\\"\\\\/\"",
                                        "\"\xff\xfe\"",
                                        "\"\xe4\xb8\xad\"",
                                        "\"\x01\"",
                                        "\"tr\\x\""};
        int pick = depth >= 3 ? 0 : _rng() % 5;
        if (pick == 1 || pick == 3) {
            object(out, depth);
        } else if (pick == 2) {
            out->push_back('[');
            int n = _rng() % 3;
            for (int i = 0; i < n; ++i) {
                if (i > 0) out->push_back(',');
                value(out, depth + 1);
            }
            out->push_back(']');
        } else {
            out->append(scalars[_rng() % std::size(scalars)]);
        }
    }

    std::mt19937_64 _rng;
};

// A constant key path takes the simdjson lookup; the same path as a column takes the general velocypack path.
// Both must give the same result for every row.
TEST_F(JsonFunctionsTest, get_json_value_key_path_matches_general_path) {
    RandomJsonText gen(20261224);
    auto docs = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    std::vector<std::string> texts;
    for (int i = 0; i < 20000; ++i) {
        texts.push_back(gen.next());
    }
    for (const auto& t : texts) {
        docs->append_datum(Datum(Slice(t)));
    }
    docs->append_nulls(1);

    for (const std::string path : {"$.a", "$.k1", "$.a.b", "$.\"a.b\"", "$.b.a.k1", "$.A", "$.é"}) {
        auto run = [&](auto fn, bool constant_path) {
            std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
            ColumnPtr path_column;
            if (constant_path) {
                path_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(path), docs->size());
            } else {
                auto c = BinaryColumn::create();
                for (size_t i = 0; i < docs->size(); ++i) c->append(Slice(path));
                path_column = std::move(c);
            }
            Columns columns{docs, path_column};
            ctx->set_constant_columns(columns);
            EXPECT_OK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
            auto res = fn(ctx.get(), columns);
            EXPECT_OK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
            return res.value();
        };
        auto compare = [&](auto fn, const char* name) {
            ColumnPtr fast = run(fn, true);
            ColumnPtr general = run(fn, false);
            ASSERT_EQ(general->size(), fast->size());
            size_t found = 0;
            for (size_t i = 0; i < fast->size(); ++i) {
                ASSERT_EQ(general->debug_item(i), fast->debug_item(i))
                        << name << " " << path << " row " << i << ": " << (i < texts.size() ? texts[i] : "NULL");
                found += !fast->is_null(i);
            }
            // The documents reach every path, so the lookup's results are compared, not only rejections.
            ASSERT_GT(found, 0) << name << " " << path;
        };
        compare(JsonFunctions::get_json_string, "get_json_string");
        compare(JsonFunctions::get_json_int, "get_json_int");
        compare(JsonFunctions::get_json_bigint, "get_json_bigint");
    }
}

// Documents nested around velocypack's depth limit: what velocypack rejects must not be found by the lookup.
TEST_F(JsonFunctionsTest, get_json_value_key_path_nesting_limit) {
    const int old_depth = config::json_max_parse_nesting_depth;
    config::json_max_parse_nesting_depth = 8;
    DeferOp restore([&] { config::json_max_parse_nesting_depth = old_depth; });
    auto docs = BinaryColumn::create();
    std::vector<std::string> texts;
    for (int depth = 1; depth <= 12; ++depth) {
        std::string t = R"({"a": 1, "b": )";
        for (int i = 1; i < depth; ++i) t += "[";
        t += "0";
        for (int i = 1; i < depth; ++i) t += "]";
        t += "}";
        texts.push_back(t);
        docs->append(Slice(texts.back()));
    }
    ColumnPtr results[2];
    for (bool constant_path : {true, false}) {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr path_column;
        if (constant_path) {
            path_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("$.a"), docs->size());
        } else {
            auto c = BinaryColumn::create();
            for (size_t i = 0; i < docs->size(); ++i) c->append(Slice("$.a"));
            path_column = std::move(c);
        }
        Columns columns{docs, path_column};
        ctx->set_constant_columns(columns);
        ASSERT_OK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
        results[constant_path] = JsonFunctions::get_json_string(ctx.get(), columns).value();
        ASSERT_OK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }
    for (size_t i = 0; i < texts.size(); ++i) {
        ASSERT_EQ(results[false]->debug_item(i), results[true]->debug_item(i)) << texts[i];
    }
    // The documents cross the limit: the shallow ones are found, the deep ones are rejected.
    ASSERT_EQ("'1'", results[true]->debug_item(0));
    ASSERT_EQ("NULL", results[true]->debug_item(texts.size() - 1));
}

TEST_F(JsonFunctionsTest, get_json_string_large_negative_double) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json = BinaryColumn::create();
    json->append(R"({"value": -1.1126569627700335e23})");
    auto path = BinaryColumn::create();
    path->append("$.value");
    Columns columns{json, path};

    ctx->set_constant_columns(columns);
    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto result = JsonFunctions::get_json_string(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto output = ColumnHelper::cast_to<TYPE_VARCHAR>(result.value());
    EXPECT_EQ("-111265696277003350000000", output->get_slice(0).to_string());
    ASSERT_TRUE(
            JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

TEST_F(JsonFunctionsTest, get_json_string_scalar) {
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        auto strings = BinaryColumn::create();
        auto strings2 = BinaryColumn::create();

        std::string values[] = {
                R"({"k1":    1})",          // int, 1 key
                R"({"k1":    1, "k2": 2})", // 2 keys, get the former
                R"({"k0":    0, "k1": 1})", // 2 keys, get  the latter

                R"({"k1":    3.14159})",                    // double, 1 key
                R"({"k0":    2.71828, "k1":  3.14159})",    // 2 keys, get  the former
                R"({"k1":    3.14159, "k2":  2.71828})",    // 2 keys, get  the latter
                R"({"k1":    "{\"k11\":       \"v11\"}"})", // string, 1 key
                R"({"k0":    "{\"k01\":       \"v01\"}",  "k1":     "{\"k11\":       \"v11\"}"})", // 2 keys, get  the former
                R"({"k1":    "{\"k11\":       \"v11\"}",  "k2":     "{\"k21\": \"v21\"}"})"}; // 2 keys, get  the latter

        std::string strs[] = {"$.k1", "$.k1", "$.k1", "$.k1", "$.k1", "$.k1", "$.k1", "$.k1", "$.k1"};
        std::string length_strings[] = {"1",
                                        "1",
                                        "1",
                                        "3.14159",
                                        "3.14159",
                                        "3.14159",
                                        R"({"k11":       "v11"})",
                                        R"({"k11":       "v11"})",
                                        R"({"k11":       "v11"})"};

        for (int j = 0; j < std::size(values); ++j) {
            strings->append(values[j]);
            strings2->append(strs[j]);
        }

        columns.emplace_back(strings);
        columns.emplace_back(strings2);

        ctx.get()->set_constant_columns(columns);
        ASSERT_TRUE(
                JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        ColumnPtr result = JsonFunctions::get_json_scalar_string(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

        for (int j = 0; j < std::size(values); ++j) {
            ASSERT_EQ(length_strings[j], v->get_slice(j).to_string());
        }

        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }
}

TEST_F(JsonFunctionsTest, get_json_string_array) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto strings = BinaryColumn::create();
    auto strings2 = BinaryColumn::create();

    std::string values[] = {R"([{"key":    1}, {"key": 2 }])", R"([{"key":    1}, {"key": 2 }])"};

    std::string strs[] = {"$[*].key", "$.[*].key"};
    std::string length_strings[] = {"[1, 2]", "[1, 2]"};

    for (int j = 0; j < std::size(values); ++j) {
        strings->append(values[j]);
        strings2->append(strs[j]);
    }

    columns.emplace_back(strings);
    columns.emplace_back(strings2);

    ctx.get()->set_constant_columns(columns);
    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ColumnPtr result = JsonFunctions::get_json_string(ctx.get(), columns).value();

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < std::size(values); ++j) {
        ASSERT_EQ(length_strings[j], v->get_slice(j).to_string());
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(JsonFunctionsTest, get_json_string_array_index_out_of_bounds) {
    // Mirrors the production shape GET_JSON_STRING(col, '[0].value.url') over rows whose array is empty
    // or too short: every such row must come back NULL, and rows that do have the element still resolve.
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto jsons = BinaryColumn::create();
    auto paths = BinaryColumn::create();

    std::string values[] = {R"([])",
                            R"([{"value": {"url": "http://x"}}])",
                            R"([{"value": {}}])",
                            R"({"value": {"url": "http://y"}})",
                            R"([[], [1]])",
                            R"([])"};
    std::string strs[] = {"[0].value.url", "[0].value.url", "[0].value.url", "[0].value.url", "[1][0]", "$[3]"};
    bool expect_null[] = {true, false, true, true, false, true};
    std::string expected[] = {"", "http://x", "", "", "1", ""};

    for (int j = 0; j < std::size(values); ++j) {
        jsons->append(values[j]);
        paths->append(strs[j]);
    }
    columns.emplace_back(jsons);
    columns.emplace_back(paths);

    ctx.get()->set_constant_columns(columns);
    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ColumnPtr result = JsonFunctions::get_json_string(ctx.get(), columns).value();
    auto v = ColumnHelper::as_column<NullableColumn>(result);
    ASSERT_EQ(std::size(values), v->size());
    for (int j = 0; j < std::size(values); ++j) {
        ASSERT_EQ(expect_null[j], v->is_null(j)) << "row " << j;
        if (!expect_null[j]) {
            ASSERT_EQ(expected[j], v->get(j).get_slice().to_string()) << "row " << j;
        }
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(JsonFunctionsTest, get_json_string_invalid_json_respects_allow_throw_exception) {
    Columns columns;
    auto strings = BinaryColumn::create();
    auto paths = BinaryColumn::create();
    strings->append(std::string(kJSONLengthLimit + 1, '{'));
    paths->append("$.a");
    columns.emplace_back(strings);
    columns.emplace_back(paths);

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto result = JsonFunctions::get_json_string(ctx.get(), columns);
        ASSERT_TRUE(result.ok()) << result.status();
        ASSERT_EQ(1, ColumnHelper::count_nulls(result.value()));
    }

    {
        TQueryOptions query_options;
        query_options.__set_allow_throw_exception(true);
        TQueryGlobals query_globals;
        RuntimeState state(TUniqueId(), query_options, query_globals, nullptr);
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_runtime_state(&state);

        auto result = JsonFunctions::get_json_string(ctx.get(), columns);
        ASSERT_FALSE(result.ok());
        ASSERT_EQ("JSON string exceed maximum length 16MB", result.status().message());
    }
}

TEST_F(JsonFunctionsTest, get_json_emptyTest) {
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        auto doubles = BinaryColumn::create();
        auto doubles2 = BinaryColumn::create();

        std::string values[] = {R"({"k1":1.3, "k2":"2"})", R"({"k1":"v1", "my.key":[1.1, 2.2, 3.3]})"};
        std::string strs[] = {"", ""};

        for (int j = 0; j < std::size(values); ++j) {
            doubles->append(values[j]);
            doubles2->append(strs[j]);
        }

        columns.emplace_back(doubles);
        columns.emplace_back(doubles2);

        ctx.get()->set_constant_columns(columns);
        ASSERT_TRUE(
                JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        ColumnPtr result = JsonFunctions::get_json_double(ctx.get(), columns).value();

        auto v = ColumnHelper::as_column<NullableColumn>(result);

        for (int j = 0; j < std::size(values); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }

        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        auto str_values = BinaryColumn::create();
        auto str_values2 = BinaryColumn::create();

        std::string values[] = {R"({"k1":1.3, "k2":"2"})", R"({"k1":"v1", "my.key":[1.1, 2.2, 3.3]})"};
        std::string strs[] = {"", ""};

        for (int j = 0; j < std::size(values); ++j) {
            str_values->append(values[j]);
            str_values2->append(strs[j]);
        }

        columns.emplace_back(str_values);
        columns.emplace_back(str_values2);

        ctx.get()->set_constant_columns(columns);
        ASSERT_TRUE(
                JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        ColumnPtr result = JsonFunctions::get_json_string(ctx.get(), columns).value();

        auto v = ColumnHelper::as_column<NullableColumn>(result);

        for (int j = 0; j < std::size(values); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }

        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        auto ints = BinaryColumn::create();
        auto ints2 = BinaryColumn::create();

        std::string values[] = {R"({"k1":1.3, "k2":"2"})", R"({"k1":"v1", "my.key":[1.1, 2.2, 3.3]})"};
        std::string strs[] = {"", ""};

        for (int j = 0; j < std::size(values); ++j) {
            ints->append(values[j]);
            ints2->append(strs[j]);
        }

        columns.emplace_back(ints);
        columns.emplace_back(ints2);

        ctx.get()->set_constant_columns(columns);
        ASSERT_TRUE(
                JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        ColumnPtr result = JsonFunctions::get_json_int(ctx.get(), columns).value();

        auto v = ColumnHelper::as_column<NullableColumn>(result);

        for (int j = 0; j < std::size(values); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }

        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        auto ints = BinaryColumn::create();
        auto ints2 = BinaryColumn::create();

        std::string values[] = {R"({"k1":1.3, "k2":"2"})", R"({"k1":"v1", "my.key":[1.1, 2.2, 3.3]})"};
        std::string strs[] = {"$.k3", "$.k4"};

        for (int j = 0; j < std::size(values); ++j) {
            ints->append(values[j]);
            ints2->append(strs[j]);
        }

        columns.emplace_back(ints);
        columns.emplace_back(ints2);

        ctx.get()->set_constant_columns(columns);
        ASSERT_TRUE(
                JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        ColumnPtr result = JsonFunctions::get_json_int(ctx.get(), columns).value();

        auto v = ColumnHelper::as_column<NullableColumn>(result);

        for (int j = 0; j < std::size(values); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }

        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        auto strings = BinaryColumn::create();
        auto strings2 = BinaryColumn::create();

        std::string values[] = {
                R"({"k1":    {"k11":       "v11"}})",                             //object, 1 key
                R"({"k0":    {"k01":       "v01"},  "k1":     {"k11": "v11"}})",  // 2 keys, get  the former
                R"({"k1":    {"k11":       "v11"},  "k2":     {"k21": "v21"}})"}; // 2 keys, get  the latter

        std::string strs[] = {"$.k1", "$.k1", "$.k1"};

        for (int j = 0; j < std::size(values); ++j) {
            strings->append(values[j]);
            strings2->append(strs[j]);
        }

        columns.emplace_back(strings);
        columns.emplace_back(strings2);

        ctx.get()->set_constant_columns(columns);
        ASSERT_TRUE(
                JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        ColumnPtr result = JsonFunctions::get_json_scalar_string(ctx.get(), columns).value();

        auto v = ColumnHelper::as_column<NullableColumn>(result);

        for (int j = 0; j < std::size(values); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }

        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }
}

// Test compatibility of float and double
TEST_F(JsonFunctionsTest, json_float_double) {
    namespace vpack = arangodb::velocypack;
    double x = 1.2;
    JsonValue json = JsonValue::from_double(static_cast<double>(x));
    vpack::Slice vslice = json.to_vslice();
    ASSERT_DOUBLE_EQ(1.2, vslice.getDouble());

    // check to_string
    auto json_str = json.to_string();
    ASSERT_TRUE(json_str.ok());
    ASSERT_EQ("1.2", json_str.value());
}

class JsonQueryTestFixture : public ::testing::TestWithParam<std::tuple<std::string, std::string, std::string>> {};

TEST_P(JsonQueryTestFixture, json_query) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto ints = JsonColumn::create();
    ColumnBuilder<TYPE_VARCHAR> builder(1);

    std::string param_json = std::get<0>(GetParam());
    std::string param_path = std::get<1>(GetParam());
    std::string param_result = std::get<2>(GetParam());

    JsonValue json;
    ASSERT_TRUE(JsonValue::parse(param_json, &json).ok());
    ints->append(&json);
    if (param_path == "NULL") {
        builder.append_null();
    } else {
        builder.append(param_path);
    }

    Columns columns{ints, builder.build(true)};

    ctx.get()->set_constant_columns(columns);
    std::ignore =
            JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

    ColumnPtr result = JsonFunctions::json_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    StripWhiteSpace(&param_result);
    Datum datum = result->get(0);
    if (param_result == "NULL") {
        ASSERT_TRUE(datum.is_null());
    } else {
        ASSERT_TRUE(!datum.is_null());
        auto st = datum.get_json()->to_string();
        ASSERT_TRUE(st.ok()) << st->c_str();
        std::string json_result = datum.get_json()->to_string().value();
        StripWhiteSpace(&json_result);
        ASSERT_EQ(param_result, json_result);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

INSTANTIATE_TEST_SUITE_P(
        JsonQueryTest, JsonQueryTestFixture,
        ::testing::Values(
                // clang-format off
                // empty
                std::make_tuple(R"( {"k1":1} )", "NULL", R"(NULL)"),
                std::make_tuple(R"( {"k1":1} )", "$", R"( {"k1": 1} )"),
                std::make_tuple(R"( {"k1":1} )", "", R"(NULL)"),

                // various types
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", "$.k2", R"( "hehe" )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", "$.k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", "$.k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", "$.k4", R"( {} )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", "$.k5", R"( NULL )"),

                // simple syntax
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", "k2", R"( "hehe" )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", "k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", "k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", "k4", R"( {} )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", "k5", R"( NULL )"),

                // nested array
                std::make_tuple(R"( {"k1": [1,2,3]} )", "$.k1[0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [1,2,3]} )", "$.k1[3]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [1,2,3]} )", "$.k1[-1]", R"( NULL )"),
                // index beyond a short or empty array must yield NULL without throwing per row
                std::make_tuple(R"( [] )", "$[0]", R"( NULL )"),
                std::make_tuple(R"( {"k1": []} )", "$.k1[0]", R"( NULL )"),
                std::make_tuple(R"( {"k1": []} )", "$.k1[7]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[]]} )", "$.k1[0][0]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [{"value": {"url": "u"}}]} )", "$.k1[0].value.url", R"( "u" )"),
                std::make_tuple(R"( {"k1": [{"value": {"url": "u"}}]} )", "$.k1[1].value.url", R"( NULL )"),
                std::make_tuple(R"( {"k1": [{"value": {}}]} )", "$.k1[0].value.url", R"( NULL )"),
                std::make_tuple(R"( {"k1": [1,2,3,4,5,6,7,8,9,10]} )", "$.k1[9]", R"( 10 )"),
                std::make_tuple(R"( {"k1": [1,2,3,4,5,6,7,8,9,10]} )", "$.k1[10]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [1,"a",[2],{"b":3},null,4.5,6,7,8,9]} )", "$.k1[9]", R"( 9 )"),
                std::make_tuple(R"( {"k1": [1,"a",[2],{"b":3},null,4.5,6,7,8,9]} )", "$.k1[10]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[0][0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[0][1]", R"( 2 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[0][2]", R"( 3 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[0][3]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[1][0]", R"( 4 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[1][2]", R"( 6 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[2][0]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[2]]]]]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", "$.k1[[[[[2]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[[1,2,3]]]} )", "$.k1[0][0][0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [{"k2": [[1, 2], [3, 4]] }] } )", "$.k1[0].k2[0][0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [{"k2": [[1, 2], [3, 4]] }] } )", "$.k1[0].k2[1][0]", R"( 3 )"),

                // nested object
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "$.k1", R"( {"k2": {"k3": 1}} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "$.k1.k2", R"( {"k3": 1} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "$.k1.k2.k3", R"( 1 )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "$.k1.k2.k3.k4", R"( NULL )"),

                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "k1", R"( {"k2": {"k3": 1}} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "k1.k2", R"( {"k3": 1} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "k1.k2.k3", R"( 1 )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", "k1.k2.k3.k4", R"( NULL )"),

                // nested object in array
                std::make_tuple(R"( {"k1": [{"k2": 1}]} )", "$.k1[0]", R"( {"k2": 1} )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}]} )", "$.k1[0].k2", R"( 1 )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}]} )", "$.k1[0].k3", R"( NULL )"),

                // Top Level Array
                std::make_tuple(R"( [1,2,3] )", "$[1]", R"( 2 )"), 
                std::make_tuple(R"( [1,2,3] )", "$[5]", R"( NULL )"),
                std::make_tuple(R"( [1,2,3] )", "[1]",  R"( 2 )"), 
                std::make_tuple(R"( [1,2,3] )", "[5]",  R"( NULL )"),
                std::make_tuple(R"( [1,2,3] )", "[*]",  R"( [1, 2, 3] )"),
                std::make_tuple(R"( [1,2,3] )", "[*].k1",  R"( [] )"),
                std::make_tuple(R"( [{"k1": 1}, {"k1": 2}] )", "$[0]",      R"( {"k1": 1} )"),
                std::make_tuple(R"( [{"k1": 1}, {"k1": 2}] )", "$[0].k1",   R"( 1 )"),
                std::make_tuple(R"( [{"k1": 1}, {"k1": 2}] )", "$[*].k1",   R"( [1, 2] )"),
                std::make_tuple(R"( [{"k1": 1}, {"k2": 2}] )", "$[*].k1",   R"( [1] )"),
                std::make_tuple(R"( [{"k1": 1}, {"k2": 2}] )", "$[*].k2",   R"( [2] )"),
                std::make_tuple(R"( [{"k1": 1}, {"k2": 2}] )", "$[*]",      R"( [{"k1": 1}, {"k2": 2}] )"),
                std::make_tuple(R"( [[[0, 1, 2]]] )", "$[0][0][0]",      R"( 0 )"),
                std::make_tuple(R"( [[[0, 1, 2]]] )", "$[0][0][1]",      R"( 1 )"),

                // array result
                std::make_tuple(R"( {"k1": [{"k2": 1}, {"k2": 2}]} )", "$.k1[*].k2", R"( [1, 2] )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}, {"k2": 2}]} )", "$.k1[*]", R"( [{"k2": 1}, {"k2": 2}] )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}, {"k2": 2}, {"k2": 3}]} )", "$.k1[0:2]",
                                R"( [{"k2": 1}, {"k2": 2}] )"),
                std::make_tuple(R"( {"k1": [1,2,3,4]} )", "$.k1[*]", R"( [1, 2, 3, 4] )"),
                std::make_tuple(R"( {"k1": [1,2,3,4]} )", "$.k1[1:3]", R"( [2, 3] )")
                // clang-format on
                ));

class FlatJsonQueryTestFixture
        : public ::testing::TestWithParam<std::tuple<std::string, std::vector<std::string>, std::string, std::string>> {
};

TEST_P(FlatJsonQueryTestFixture, json_query) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();
    ColumnBuilder<TYPE_VARCHAR> builder(1);

    std::string param_json = std::get<0>(GetParam());
    std::vector<std::string> param_flat_path = std::get<1>(GetParam());

    std::string param_path = std::get<2>(GetParam());
    std::string param_result = std::get<3>(GetParam());

    JsonValue json;
    ASSERT_TRUE(JsonValue::parse(param_json, &json).ok());
    json_col->append(&json);
    if (param_path == "NULL") {
        builder.append_null();
    } else {
        builder.append(param_path);
    }

    auto flat_json = JsonColumn::create();
    auto flat_json_ptr = flat_json.get();
    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns{flat_json, builder.build(true)};

    ctx.get()->set_constant_columns(columns);
    std::ignore =
            JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

    ColumnPtr result = JsonFunctions::json_query(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    StripWhiteSpace(&param_result);
    Datum datum = result->get(0);
    if (param_result == "NULL") {
        ASSERT_TRUE(datum.is_null());
    } else {
        ASSERT_TRUE(!datum.is_null());
        auto st = datum.get_json()->to_string();
        ASSERT_TRUE(st.ok()) << st->c_str();
        std::string json_result = datum.get_json()->to_string().value();
        StripWhiteSpace(&json_result);
        ASSERT_EQ(param_result, json_result);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

INSTANTIATE_TEST_SUITE_P(
        FlatJsonQueryTest, FlatJsonQueryTestFixture,
        ::testing::Values(
                // clang-format off
                // empty
                std::make_tuple(R"( {"k1":1} )", std::vector<std::string>{"k1"},  "NULL", R"(NULL)"),

                // various types
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", std::vector<std::string>{"k1", "k2", "k3"}, "$.k2", R"( "hehe" )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", std::vector<std::string>{"k1", "k2", "k3"}, "$.k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", std::vector<std::string>{"k1", "k2", "k3"}, "$.k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", std::vector<std::string>{"k1", "k2", "k4"}, "$.k4", R"( {} )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", std::vector<std::string>{"k1", "k2", "k5"}, "$.k5", R"( NULL )"),

                // simple syntax
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", std::vector<std::string>{"k1", "k2", "k3"}, "k2", R"( "hehe" )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", std::vector<std::string>{"k1", "k2", "k3"}, "k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1]} )", std::vector<std::string>{"k1", "k2", "k3"}, "k3", R"( [1] )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", std::vector<std::string>{"k1", "k4", "k3"}, "k4", R"( {} )"),
                std::make_tuple(R"( {"k1":1, "k2":"hehe", "k3":[1], "k4": {}} )", std::vector<std::string>{"k1", "k5", "k3"}, "k5", R"( NULL )"),

                // nested array
                std::make_tuple(R"( {"k1": [1,2,3]} )", std::vector<std::string>{"k1"}, "$.k1[0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [1,2,3]} )", std::vector<std::string>{"k1"}, "$.k1[3]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[0][0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[0][1]", R"( 2 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[0][2]", R"( 3 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[0][3]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[1][0]", R"( 4 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[1][2]", R"( 6 )"),
                std::make_tuple(R"( {"k1": [[1,2,3], [4,5,6]]} )", std::vector<std::string>{"k1"}, "$.k1[2][0]", R"( NULL )"),
                std::make_tuple(R"( {"k1": [[[1,2,3]]]} )", std::vector<std::string>{"k1"}, "$.k1[0][0][0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [{"k2": [[1, 2], [3, 4]] }] } )", std::vector<std::string>{"k1"}, "$.k1[0].k2[0][0]", R"( 1 )"),
                std::make_tuple(R"( {"k1": [{"k2": [[1, 2], [3, 4]] }] } )", std::vector<std::string>{"k1"}, "$.k1[0].k2[1][0]", R"( 3 )"),

                // nested object
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "$.k1", R"( {"k2": {"k3": 1}} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "$.k1.k2", R"( {"k3": 1} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "$.k1.k2.k3", R"( 1 )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "$.k1.k2.k3.k4", R"( NULL )"),

                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "k1", R"( {"k2": {"k3": 1}} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "k1.k2", R"( {"k3": 1} )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "k1.k2.k3", R"( 1 )"),
                std::make_tuple(R"( {"k1": {"k2": {"k3": 1}}} )", std::vector<std::string>{"k1"}, "k1.k2.k3.k4", R"( NULL )"),

                // nested object in array
                std::make_tuple(R"( {"k1": [{"k2": 1}]} )", std::vector<std::string>{"k1"}, "$.k1[0]", R"( {"k2": 1} )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}]} )", std::vector<std::string>{"k1"}, "$.k1[0].k2", R"( 1 )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}]} )", std::vector<std::string>{"k1"}, "$.k1[0].k3", R"( NULL )"),

                // array result
                std::make_tuple(R"( {"k1": [{"k2": 1}, {"k2": 2}]} )", std::vector<std::string>{"k1"}, "$.k1[*].k2", R"( [1, 2] )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}, {"k2": 2}]} )", std::vector<std::string>{"k1"}, "$.k1[*]", R"( [{"k2": 1}, {"k2": 2}] )"),
                std::make_tuple(R"( {"k1": [{"k2": 1}, {"k2": 2}, {"k2": 3}]} )", std::vector<std::string>{"k1"}, "$.k1[0:2]",
                                R"( [{"k2": 1}, {"k2": 2}] )"),
                std::make_tuple(R"( {"k1": [1,2,3,4]} )", std::vector<std::string>{"k1"}, "$.k1[*]", R"( [1, 2, 3, 4] )"),
                std::make_tuple(R"( {"k1": [1,2,3,4]} )", std::vector<std::string>{"k1"}, "$.k1[1:3]", R"( [2, 3] )")
                // clang-format on
                ));

class JsonExistTestFixture : public ::testing::TestWithParam<std::tuple<std::string, std::string, bool>> {};

TEST_P(JsonExistTestFixture, json_exists) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto ints = JsonColumn::create();
    ColumnBuilder<TYPE_VARCHAR> builder(1);

    std::string param_json = std::get<0>(GetParam());
    std::string param_result = std::get<1>(GetParam());
    bool param_exist = std::get<2>(GetParam());

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    ints->append(&*json);
    if (param_result == "NULL") {
        builder.append_null();
    } else {
        builder.append(param_result);
    }

    Columns columns{ints, builder.build(true)};

    ctx.get()->set_constant_columns(columns);
    Status st = JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    if (!st.ok()) {
        ASSERT_FALSE(param_exist);
        return;
    }

    ColumnPtr result = JsonFunctions::json_exists(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    if (param_exist) {
        ASSERT_TRUE((bool)result->get(0).get_uint8());
    } else {
        ASSERT_TRUE(result->get(0).is_null() || !(bool)result->get(0).get_uint8());
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

INSTANTIATE_TEST_SUITE_P(JsonExistTest, JsonExistTestFixture,
                         ::testing::Values(std::make_tuple(R"({ "k1":1, "k2":"2"})", "$.k1", true),
                                           std::make_tuple(R"({ "k1": [1,2,3]})", "$.k1", true),
                                           std::make_tuple(R"({ "k1": {}})", "$.k1", true),
                                           std::make_tuple(R"({ "k1": {}})", "$.k1", true),
                                           // nested object
                                           std::make_tuple(R"({"k1": {"k2": {"k3": 1}}})", "$.k1.k2.k3", true),
                                           std::make_tuple(R"({"k1": [1]})", "$.k1[0]", true),

                                           // object in array
                                           std::make_tuple(R"({"k1": [{"k2": 1}]})", "$.k1[0].k2", true),

                                           // not exists
                                           std::make_tuple(R"({ })", "$.k1", false),
                                           std::make_tuple(R"({"k1": 1})", "$.k2", false),
                                           std::make_tuple(R"({"k1": {"k2": {"k3": 1}}})", "$.k1.k2.k3.k4", false),
                                           std::make_tuple(R"({"k1": {"k2": {"k3": 1}}})", "$.k1.k2.k4", false),
                                           std::make_tuple(R"({"k1": [{"k2": 1}]})", "$.k1[0].k3", false),

                                           //  nested array
                                           std::make_tuple(R"({"k1": [[1]]})", "$.k1[0][1]", false),
                                           std::make_tuple(R"({"k1": [[1]]})", "$.k1[0][0]", true),

                                           // special case
                                           std::make_tuple(R"({ "k1": {}})", "$", true),
                                           std::make_tuple(R"({ "k1": {}})", "", false),
                                           std::make_tuple(R"( { "k1": 1} )", "NULL", false),

                                           // error case
                                           std::make_tuple(R"( {"k1": null} )", std::string(10, 0x1), false)));

class FlatJsonExistsTestFixture
        : public ::testing::TestWithParam<std::tuple<std::string, std::vector<std::string>, std::string, bool>> {};

TEST_P(FlatJsonExistsTestFixture, flat_json_exists_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = std::get<0>(GetParam());
    std::vector<std::string> param_flat_path = std::get<1>(GetParam());
    std::string param_path = std::get<2>(GetParam());
    bool param_exist = std::get<3>(GetParam());

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);
    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(path_column);
    }

    ctx.get()->set_constant_columns(columns);
    Status st = JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    if (!st.ok()) {
        ASSERT_FALSE(param_exist);
        return;
    }

    ASSIGN_OR_ABORT(ColumnPtr result, JsonFunctions::json_exists(ctx.get(), columns))
    ASSERT_TRUE(!!result);

    if (param_exist) {
        ASSERT_TRUE((bool)result->get(0).get_uint8());
    } else {
        ASSERT_TRUE(result->get(0).is_null() || !(bool)result->get(0).get_uint8());
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(FlatJsonExistsTest, FlatJsonExistsTestFixture,
                          ::testing::Values(std::make_tuple(R"({ "k1":1, "k2":"2"})", std::vector<std::string>{"k1", "k2"}, "$.k1", true),
                                            std::make_tuple(R"({ "k1": [1,2,3]})", std::vector<std::string>({"k1", "k2"}),"$.k1", true),
                                            std::make_tuple(R"({"k1": {"k2": {"k3": 1}}})", std::vector<std::string>({"k1"}), "$.k1.k2.k3", true),
                                            std::make_tuple(R"({"k1": [{"k2": 1}]})", std::vector<std::string>({"k1"}), "$.k1[0].k2", true),
                                            std::make_tuple(R"({"k1": [{"k2": 1}]})", std::vector<std::string>({"k1"}), "$.k1[*].k2", true),
                                            std::make_tuple(R"({"k1": [{"k2": 1}]})", std::vector<std::string>({"k1"}), "$.k1[0:2].k2", true),
                                            std::make_tuple(R"({ })", std::vector<std::string>({"k1"}), "$.k1", false),
                                            std::make_tuple(R"({"k1": 1})", std::vector<std::string>({"k2"}), "$.k2", false),
                                            std::make_tuple(R"({"k1": {"k2": {"k3": 1}}})", std::vector<std::string>({"k1"}), "$.k1.k2.k3.k4", false),
                                            std::make_tuple(R"({"k1": [{"k2": 1}]})", std::vector<std::string>({"k1"}), "$.k1[0].k3", false),
                                            //  nested array
                                            std::make_tuple(R"({"k1": [[1]]})",std::vector<std::string>({"k1"}), "$.k1[0][1]", false),
                                            std::make_tuple(R"({"k1": [[1]]})",std::vector<std::string>({"k1"}), "$.k1[0][0]", true),
                                            // special case
                                            std::make_tuple(R"([{"k1": 1}, {"k2": 2}])",std::vector<std::string>({"k1"}), "$.k1[1]", false),
                                            std::make_tuple(R"("k1")",std::vector<std::string>({"k1"}), "$.k1", false)
                        ));
// clang-format on

// json_query over a flat column must return the JSON value the path holds, whatever its sub-column type, with
// both the lazy (hyper) and the cast extraction: a VARCHAR sub-column holds JSON strings, so a JSON-looking
// string stays a string instead of being parsed; BIGINT, LARGEINT (above INT64_MAX) and DOUBLE keep their exact
// numbers; a row without the path reads NULL.
TEST_F(JsonFunctionsTest, flat_json_query_string_subcolumn_stays_string) {
    const std::string text = R"({"a":true,"b":"p01"})";
    const uint64_t big = static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 5;
    auto json_col = JsonColumn::create();
    {
        vpack::Builder doc;
        doc.openObject();
        doc.add("k1", vpack::Value(text));
        doc.add("k2", vpack::Value(1));
        doc.add("k3", vpack::Value(big));
        doc.add("k4", vpack::Value(0.25));
        doc.close();
        JsonValue json(doc.slice());
        json_col->append(&json);
    }
    {
        vpack::Builder doc;
        doc.openObject();
        doc.add("k2", vpack::Value(-2));
        doc.add("k3", vpack::Value(big));
        doc.add("k4", vpack::Value(0.5));
        doc.close();
        JsonValue json(doc.slice());
        json_col->append(&json);
    }

    std::vector<std::string> flat_paths{"k1", "k2", "k3", "k4"};
    std::vector<LogicalType> flat_types{TYPE_VARCHAR, TYPE_BIGINT, TYPE_LARGEINT, TYPE_DOUBLE};

    for (bool lazy : {true, false}) {
        SCOPED_TRACE(lazy ? "lazy_dynamic_flat_json" : "cast_extraction");
        config::enable_lazy_dynamic_flat_json = lazy;
        DeferOp reset([] { config::enable_lazy_dynamic_flat_json = true; });

        JsonFlattener jf(flat_paths, flat_types, false);
        jf.flatten(json_col.get());
        auto flat_json = JsonColumn::create();
        flat_json->set_flat_columns(flat_paths, flat_types, jf.mutable_result());

        auto query = [&](const std::string& path) -> ColumnPtr {
            std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
            auto path_column = BinaryColumn::create();
            path_column->append(path);
            Columns columns{flat_json, ConstColumn::create(std::move(path_column), 2)};
            ctx->set_constant_columns(columns);
            CHECK_OK(JsonFunctions::native_json_path_prepare(ctx.get(),
                                                             FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            auto result = JsonFunctions::json_query(ctx.get(), columns);
            CHECK_OK(JsonFunctions::native_json_path_close(ctx.get(),
                                                           FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            CHECK_OK(result.status());
            return std::move(result).value();
        };
        auto slice_at = [](const ColumnPtr& column, size_t row) { return column->get(row).get_json()->to_vslice(); };

        auto k1 = query("$.k1");
        ASSERT_FALSE(k1->is_null(0));
        ASSERT_TRUE(slice_at(k1, 0).isString()) << k1->get(0).get_json()->to_string_uncheck();
        ASSERT_EQ(text, slice_at(k1, 0).copyString());
        ASSERT_TRUE(k1->is_null(1));

        auto k2 = query("$.k2");
        ASSERT_EQ(1, slice_at(k2, 0).getInt());
        ASSERT_EQ(-2, slice_at(k2, 1).getInt());

        auto k3 = query("$.k3");
        ASSERT_TRUE(slice_at(k3, 0).isUInt()) << k3->get(0).get_json()->to_string_uncheck();
        ASSERT_EQ(big, slice_at(k3, 0).getUInt());

        auto k4 = query("$.k4");
        ASSERT_TRUE(slice_at(k4, 0).isDouble());
        ASSERT_EQ(0.25, slice_at(k4, 0).getDouble());
        ASSERT_EQ(0.5, slice_at(k4, 1).getDouble());
    }
}

TEST_F(JsonFunctionsTest, flat_json_invalid_path_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = R"({"k1":1, "k2":"2"})";
    std::vector<std::string> param_flat_path = std::vector<std::string>{"k1", "k2"};
    std::string param_path = "$.k3";

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);
    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(ConstColumn::create(path_column));
    }

    ctx.get()->set_constant_columns(columns);
    Status st = JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    if (!st.ok()) {
        return;
    }

    config::enable_lazy_dynamic_flat_json = false;
    auto ret = JsonFunctions::json_exists(ctx.get(), columns);
    config::enable_lazy_dynamic_flat_json = true;
    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ASSERT_FALSE(ret.ok());
}

TEST_F(JsonFunctionsTest, flat_json_invalid_constant_json_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = R"({"k1":1, "k2":"2"})";
    std::vector<std::string> param_flat_path = std::vector<std::string>{"k1", "k2"};
    std::string param_path = "$.k3";

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(ConstColumn::create(flat_json, 2));
    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(ConstColumn::create(path_column, 2));
    }

    ctx.get()->set_constant_columns(columns);
    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto ret = JsonFunctions::json_exists(ctx.get(), columns);
    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ASSERT_FALSE(ret.ok());
}

TEST_F(JsonFunctionsTest, flat_json_variable_path_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = R"({"k1":1, "k2":"2"})";
    std::vector<std::string> param_flat_path = std::vector<std::string>{"k1", "k2"};
    std::string param_path = "$.k2";

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);
    flat_json->assign(10, 0);

    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        path_column->assign(10, 0);
        columns.emplace_back(path_column);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    ASSIGN_OR_ABORT(ColumnPtr result, JsonFunctions::json_exists(ctx.get(), columns))
    ASSERT_TRUE((bool)result->get(0).get_uint8());

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(JsonFunctionsTest, flat_json_invalid_variable_path_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = R"({"k1":1, "k2":"2"})";
    std::vector<std::string> param_flat_path = std::vector<std::string>{"k1", "k2"};
    std::string param_path = "$.k2";

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);
    flat_json->assign(2, 0);

    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        path_column->append("$.k3");
        columns.emplace_back(path_column);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto ret = JsonFunctions::json_exists(ctx.get(), columns);

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ASSERT_FALSE(ret.ok());
}

TEST_F(JsonFunctionsTest, flat_json_invalid_null_path_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = R"({"k1":1, "k2":"2"})";
    std::vector<std::string> param_flat_path = std::vector<std::string>{"k1", "k2"};
    std::string param_path = "$.k2";

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);
    flat_json->assign(2, 0);

    if (!param_path.empty()) {
        auto path_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        path_column->append_nulls(2);
        columns.emplace_back(path_column);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto ret = JsonFunctions::json_exists(ctx.get(), columns);

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ASSERT_FALSE(ret.ok());
}

TEST_F(JsonFunctionsTest, flat_json_constant_path_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = R"({"k1":1, "k2":"2"})";
    std::vector<std::string> param_flat_path = std::vector<std::string>{"k1", "k2"};
    std::string param_path = "$.k2";

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);

    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(ConstColumn::create(path_column, 1));
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ASSIGN_OR_ABORT(ColumnPtr result, JsonFunctions::json_exists(ctx.get(), columns))
    ASSERT_TRUE((bool)result->get(0).get_uint8());

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

class JsonParseTestFixture : public ::testing::TestWithParam<std::tuple<std::string, bool, std::string>> {};

TEST_P(JsonParseTestFixture, json_parse) {
    auto [param_json, param_ok, expected] = GetParam();
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto ints = BinaryColumn::create();
    ints->append(param_json);
    Columns columns{ints};
    ctx.get()->set_constant_columns(columns);

    ColumnPtr result = JsonFunctions::parse_json(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    Datum datum = result->get(0);
    if (param_ok) {
        ASSERT_FALSE(datum.is_null());
        const JsonValue* json_value = datum.get_json();
        ASSERT_TRUE(!!json_value);
        std::string json_str = json_value->to_string().value();
        StripWhiteSpace(&json_str);
        StripWhiteSpace(&param_json);
        if (!expected.empty()) {
            ASSERT_EQ(expected, param_json);
        } else {
            ASSERT_EQ(param_json, json_str);
        }
    } else {
        ASSERT_TRUE(datum.is_null());
    }
}

INSTANTIATE_TEST_SUITE_P(JsonParseTest, JsonParseTestFixture,
                         ::testing::Values(
                                 // clang-format off
                                 
                                 // Parse as json object/array
                                 std::make_tuple(R"( {"k1": 1} )", true, ""), 
                                 std::make_tuple(R"( [1, 2, 3] )", true, ""), 
                                 std::make_tuple(R"( [] )", true, ""),
                                 std::make_tuple(R"( "a" )", true, ""),
                                 std::make_tuple(R"( "1" )", true, ""),

                                 // Parse as string
                                 std::make_tuple(R"( 2.1 )", true, R"(2.1)"), 
                                 std::make_tuple(R"( 1 )", true, R"(1)"), 
                                 std::make_tuple(R"( 1e5 )", true, R"(1e5)"), 
                                 std::make_tuple(R"( a1 )", true, R"(a1)"), 
                                 std::make_tuple(R"( 1a )", true, R"(1a)"), 
                                 std::make_tuple(R"( 1+1 )", true, "1+1"),
                                 std::make_tuple(R"( 2.x )", true, "2.x"),
                                 std::make_tuple(R"( nul )", true, "nul"),

                                 // failure
                                 std::make_tuple(R"( {"k1": 1 )", false, ""),
                                 std::make_tuple(R"( [,,,,,,] )", false, ""),
                                 std::make_tuple(R"( [1, )", false, ""),
                                 std::make_tuple(R"( "1 )", false, "")

                                 // clang-format on
                                 ));

class JsonArrayTestFixture : public ::testing::TestWithParam<std::tuple<std::vector<std::string>, std::string>> {};

TEST_P(JsonArrayTestFixture, json_array) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    Columns columns;
    std::vector<std::string> param_json = std::get<0>(GetParam());
    std::string param_result = std::get<1>(GetParam());
    for (const auto& json_str : param_json) {
        auto column = JsonColumn::create();
        auto json = JsonValue::parse(json_str);
        ASSERT_TRUE(json.ok());
        column->append(&json.value());
        columns.emplace_back(std::move(column));
    }

    ctx.get()->set_constant_columns(columns);

    ColumnPtr result;
    if (param_json.empty()) {
        result = JsonFunctions::json_array_empty(ctx.get(), columns).value();
    } else {
        result = JsonFunctions::json_array(ctx.get(), columns).value();
    }
    ASSERT_TRUE(!!result);

    Datum datum = result->get(0);
    ASSERT_FALSE(datum.is_null());
    std::string json_str = datum.get_json()->to_string().value();
    StripWhiteSpace(&json_str);
    StripWhiteSpace(&param_result);
    ASSERT_EQ(param_result, json_str);
}

INSTANTIATE_TEST_SUITE_P(
        JsonArrayTest, JsonArrayTestFixture,
        ::testing::Values(std::make_tuple(std::vector<std::string>{}, "[]"),
                          std::make_tuple(std::vector<std::string>{"1", "2"}, R"(["1", "2"])"),
                          std::make_tuple(std::vector<std::string>{"1", "\"1\""}, R"(["1", "1"])"),
                          std::make_tuple(std::vector<std::string>{"1", R"({"a":1})"}, R"(["1", {"a": 1}])"),
                          std::make_tuple(std::vector<std::string>{"null", R"(1)"}, R"(["null", "1"])"),
                          std::make_tuple(std::vector<std::string>{"null", R"(null)"}, R"(["null", "null"])"),
                          std::make_tuple(std::vector<std::string>{"1", "1", "1"}, R"(["1", "1", "1"])"),
                          std::make_tuple(std::vector<std::string>{"1.1", "1.2"}, R"(["1.1", "1.2"])")));

using JsonObjectTestParam = std::tuple<std::vector<std::string>, std::string>;

class JsonObjectTestFixture : public ::testing::TestWithParam<JsonObjectTestParam> {
public:
    ~JsonObjectTestFixture() override = default;
};

TEST_P(JsonObjectTestFixture, json_object) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    Columns columns;
    std::vector<std::string> param_json = std::get<0>(GetParam());
    std::string param_result = std::get<1>(GetParam());
    for (const auto& json_str : param_json) {
        auto column = JsonColumn::create();
        auto json = JsonValue::parse(json_str);
        ASSERT_TRUE(json.ok()) << "parse json failed: " << json_str;
        column->append(&json.value());
        columns.emplace_back(std::move(column));
    }

    ctx.get()->set_constant_columns(columns);

    ColumnPtr result;
    if (param_json.empty()) {
        result = JsonFunctions::json_object_empty(ctx.get(), columns).value();
    } else {
        result = JsonFunctions::json_object(ctx.get(), columns).value();
    }
    ASSERT_TRUE(!!result);

    Datum datum = result->get(0);
    if (param_result == "NULL") {
        ASSERT_TRUE(datum.is_null());
        return;
    }
    ASSERT_FALSE(datum.is_null());
    std::string json_str = datum.get_json()->to_string().value();
    StripWhiteSpace(&json_str);
    StripWhiteSpace(&param_result);
    ASSERT_EQ(param_result, json_str);
}

INSTANTIATE_TEST_SUITE_P(JsonObjectTest, JsonObjectTestFixture,
                         ::testing::Values(
                                 // clang-format off
                          JsonObjectTestParam(std::vector<std::string>{}, "{}"),
                          JsonObjectTestParam({R"("a")", "1", R"("b")", ""}, R"( {"a": "1", "b": ""} )"),
                          JsonObjectTestParam({R"("a")"}, R"({"a": null})"),
                          JsonObjectTestParam({R"("a")", R"("a")", R"("a")"}, R"({"a": "a", "a": null})"),
                          JsonObjectTestParam({R"("a")", R"("a")"}, R"({"a": "a"})"),
                          JsonObjectTestParam({R"("a")", "1"}, R"({"a": "1"})"),
                          JsonObjectTestParam({R"("a")", "1.234"}, R"({"a": "1.234"})"),
                          JsonObjectTestParam({R"("a")", "null"}, R"({"a": "null"})"),
                          JsonObjectTestParam({R"("a")", "true"}, R"({"a": "true"})"),
                          JsonObjectTestParam({R"("a")", "1", R"("b")", "2"}, R"({"a": "1", "b": "2"})"),
                          JsonObjectTestParam({R"("a")", "[1,2]"}, R"({"a": [1, 2]})"),
                          JsonObjectTestParam({R"("a")", R"({"b": 2})"}, R"({"a": {"b": 2}})"),

                          // illegal object
                          JsonObjectTestParam({"1", "1"}, R"({"1": "1"})"), 
                          JsonObjectTestParam({"1"}, R"({"1": null})"),
                          JsonObjectTestParam({R"("a")", "1", "1"}, R"({"1": null, "a": "1"})"),
                          JsonObjectTestParam({R"("")"}, R"(NULL)")

                                 // clang-format on
                                 ));

class JsonLengthTestFixture : public ::testing::TestWithParam<std::tuple<std::string, std::string, int>> {};

TEST_P(JsonLengthTestFixture, json_length_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = JsonColumn::create();

    std::string param_json = std::get<0>(GetParam());
    std::string param_path = std::get<1>(GetParam());
    int expect_length = std::get<2>(GetParam());

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_column->append(&*json);

    Columns columns;
    columns.emplace_back(json_column);
    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(path_column);
    }

    // ctx.get()->set_constant_columns(columns);
    Status st = JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    ASSERT_OK(st);

    ColumnPtr result = JsonFunctions::json_length(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    EXPECT_EQ(expect_length, result->get(0).get_int32());

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(JsonLengthTest, JsonLengthTestFixture,
                         ::testing::Values(
                            std::make_tuple(R"({ "k1":1, "k2": 2 })", "", 2), 
                            std::make_tuple(R"({ "k1":1, "k2": {} })", "$.k2", 0), 
                            std::make_tuple(R"({ "k1":1, "k2": [1,2] })", "$.k2", 2), 
                            std::make_tuple(R"({ "k1":1, "k2": [1,2] })", "$.k3", 0), 
                            std::make_tuple(R"({ })", "", 0),
                            std::make_tuple(R"( [] )", "", 0), 
                            std::make_tuple(R"( [1] )", "", 1),
                            std::make_tuple(R"( null )", "", 1), 
                            std::make_tuple(R"( 1 )", "", 1)
                        ));
// clang-format on

class FlatJsonLengthTestFixture
        : public ::testing::TestWithParam<std::tuple<std::string, std::vector<std::string>, std::string, int>> {};

TEST_P(FlatJsonLengthTestFixture, flat_json_length_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_col = JsonColumn::create();

    std::string param_json = std::get<0>(GetParam());
    std::vector<std::string> param_flat_path = std::get<1>(GetParam());
    std::string param_path = std::get<2>(GetParam());
    int expect_length = std::get<3>(GetParam());

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_col->append(&*json);

    Columns flat_columns;

    auto flat_json = JsonColumn::create();
    auto* flat_json_ptr = down_cast<JsonColumn*>(flat_json.get());

    std::vector<LogicalType> param_flat_type;
    for (auto _ : param_flat_path) {
        param_flat_type.emplace_back(LogicalType::TYPE_JSON);
    }
    JsonFlattener jf(param_flat_path, param_flat_type, false);
    jf.flatten(json_col.get());
    flat_json_ptr->set_flat_columns(param_flat_path, param_flat_type, jf.mutable_result());

    Columns columns;
    columns.emplace_back(flat_json);
    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(path_column);
    }

    // ctx.get()->set_constant_columns(columns);
    Status st = JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    ASSERT_OK(st);

    ASSIGN_OR_ABORT(ColumnPtr result, JsonFunctions::json_length(ctx.get(), columns));
    ASSERT_TRUE(!!result);
    EXPECT_EQ(expect_length, result->get(0).get_int32());

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(FlatJsonLengthTest, FlatJsonLengthTestFixture,
                         ::testing::Values(
                            std::make_tuple(R"({ "k1":1, "k2": {} })", std::vector<std::string>({"k1", "k2"}), "$.k2", 0), 
                            std::make_tuple(R"({ "k1":1, "k2": [1,2] })", std::vector<std::string>({"k1", "k2"}), "$.k2", 2), 
                            std::make_tuple(R"({ "k1":1, "k2": [1,2] })", std::vector<std::string>({"k1", "k2", "k3"}), "$.k3", 0),
                            std::make_tuple(R"({ "k1":1, "k2": {"xx": 1} })", std::vector<std::string>{"k1", "k2"}, "$.k1", 1)
                        ));
// clang-format on

class FlatJsonLengthMissingPrefixTest : public ::testing::TestWithParam<std::tuple<bool, bool>> {};

TEST_P(FlatJsonLengthMissingPrefixTest, PreserveInputNullsAcrossChunks) {
    const auto [lazy, nullable] = GetParam();
    const bool saved_lazy = config::enable_lazy_dynamic_flat_json;
    config::enable_lazy_dynamic_flat_json = lazy;
    DeferOp restore_config([&] { config::enable_lazy_dynamic_flat_json = saved_lazy; });

    const std::vector<std::string> documents = {R"({"k":1})",    R"({"a":[{"x":1,"y":2},7]})",
                                                R"({"a":[]})",   R"({"a":[null]})",
                                                R"({"a":null})", R"({"a":3})",
                                                R"({"a":[[]]})", R"({})"};
    const std::vector<std::string> paths = {"$.a[0]", "$.a[1]", "$.a[0].missing", "$.missing"};
    const std::vector<std::vector<int>> expected = {
            {0, 2, 0, 1, 0, 0, 0, 0}, {0, 1, 0, 0, 0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 0, 0}};

    for (size_t path_index = 0; path_index < paths.size(); ++path_index) {
        SCOPED_TRACE(paths[path_index]);
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto path_data = BinaryColumn::create();
        path_data->append(paths[path_index]);
        auto path_column = ConstColumn::create(path_data, documents.size() + nullable);
        ctx->set_constant_columns({nullptr, path_column});
        ASSERT_OK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
        DeferOp close_context(
                [&] { EXPECT_OK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL)); });

        // Reuse the function state with a second chunk whose NULL/missing rows have moved.
        for (size_t chunk = 0; chunk < 2; ++chunk) {
            auto data = JsonColumn::create();
            auto plain_nulls = NullColumn::create();
            auto flat_nulls = NullColumn::create();
            const size_t rows = documents.size() + nullable;
            for (size_t row = 0; row < rows; ++row) {
                const size_t index = (row + chunk) % rows;
                if (index == documents.size()) {
                    // Nullable columns may carry an arbitrary non-NULL payload under the null bit.
                    ASSIGN_OR_ABORT(auto placeholder, JsonValue::parse(R"({"a":[{"hidden":1}]})"));
                    data->append(&placeholder);
                    plain_nulls->append(1);
                    flat_nulls->append(1);
                } else {
                    ASSIGN_OR_ABORT(auto json, JsonValue::parse(documents[index]));
                    data->append(&json);
                    plain_nulls->append(0);
                    flat_nulls->append(0);
                }
            }
            JsonFlattener flattener({"a", "missing"}, {TYPE_JSON, TYPE_JSON}, false);
            flattener.flatten(data.get());
            auto flat_data = JsonColumn::create();
            flat_data->set_flat_columns({"a", "missing"}, {TYPE_JSON, TYPE_JSON}, flattener.mutable_result());

            ColumnPtr input;
            ColumnPtr flat_input;
            if (nullable) {
                input = NullableColumn::create(std::move(data), std::move(plain_nulls));
                flat_input = NullableColumn::create(std::move(flat_data), std::move(flat_nulls));
            } else {
                input = std::move(data);
                flat_input = std::move(flat_data);
            }

            ASSIGN_OR_ABORT(auto plain_result, JsonFunctions::json_length(ctx.get(), {input, path_column}));
            ASSIGN_OR_ABORT(auto result, JsonFunctions::json_length(ctx.get(), {flat_input, path_column}));
            ASSERT_EQ(input->size(), result->size());
            for (size_t row = 0; row < rows; ++row) {
                SCOPED_TRACE(row);
                const size_t index = (row + chunk) % rows;
                if (index == documents.size()) {
                    EXPECT_TRUE(plain_result->is_null(row));
                    EXPECT_TRUE(result->is_null(row));
                } else {
                    ASSERT_FALSE(plain_result->is_null(row));
                    EXPECT_EQ(expected[path_index][index], plain_result->get(row).get_int32());
                    ASSERT_FALSE(result->is_null(row));
                    EXPECT_EQ(expected[path_index][index], result->get(row).get_int32());
                }
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(FlatJsonLength, FlatJsonLengthMissingPrefixTest,
                         ::testing::Combine(::testing::Bool(), ::testing::Bool()));

class JsonKeysTestFixture : public ::testing::TestWithParam<std::tuple<std::string, std::string, std::string>> {};

TEST_P(JsonKeysTestFixture, json_keys) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = JsonColumn::create();

    std::string param_json = std::get<0>(GetParam());
    std::string param_path = std::get<1>(GetParam());
    std::string param_result = std::get<2>(GetParam());

    auto json = JsonValue::parse(param_json);
    ASSERT_TRUE(json.ok());
    json_column->append(&*json);

    Columns columns;
    columns.emplace_back(json_column);
    if (!param_path.empty()) {
        auto path_column = BinaryColumn::create();
        path_column->append(param_path);
        columns.emplace_back(path_column);
    }

    Status st = JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    ASSERT_OK(st);

    ColumnPtr result = JsonFunctions::json_keys(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    if (param_result == "NULL") {
        EXPECT_TRUE(result->is_null(0));
    } else {
        const JsonValue* keys = result->get(0).get_json();
        std::string keys_str = keys->to_string_uncheck();
        EXPECT_EQ(param_result, keys_str);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(JsonKeysTest, JsonKeysTestFixture,
                         ::testing::Values(std::make_tuple(R"({ "k1": 1, "k2": 2 })", "", R"(["k1", "k2"])"),
                                           std::make_tuple(R"({ "k1": "v1" })",  "", R"(["k1"])"),
                                           std::make_tuple(R"({ "k1": {"k2": 1} })",  "", R"(["k1"])"),
                                           std::make_tuple(R"({ })",  "", R"([])"),
                                           std::make_tuple(R"( [] )",  "", "NULL"),
                                           std::make_tuple(R"( 1 )",  "", "NULL"),
                                           std::make_tuple(R"( "hehe")", "", "NULL"),
                                           std::make_tuple(R"({ "k1": "v1" })",  "$.k1", R"(NULL)"),
                                           std::make_tuple(R"({ "k1": "v1" })",  "$.k3", R"(NULL)"),
                                           std::make_tuple(R"({ "k1": {"k2": 1} })",  "$.k1", R"(["k2"])")
                         ));

// clang-format on

// A JSON argument that is NULL for the whole chunk arrives as an only-null const column, whose data column is no
// JsonColumn, e.g. a CASE that folds to NULL on one fragment.
TEST(JsonKeysOnlyNullTest, only_null_json_argument) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ASSERT_OK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    DeferOp close([&] {
        ASSERT_OK(
                JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    });

    Columns with_path{ColumnHelper::create_const_null_column(3),
                      ColumnHelper::create_const_column<TYPE_VARCHAR>("$.k1", 3)};
    ASSIGN_OR_ABORT(auto result, JsonFunctions::json_keys(ctx.get(), with_path));
    ASSERT_EQ(3, result->size());
    for (size_t i = 0; i < result->size(); i++) {
        EXPECT_TRUE(result->is_null(i));
    }

    Columns without_path{ColumnHelper::create_const_null_column(2)};
    ASSIGN_OR_ABORT(result, JsonFunctions::json_keys(ctx.get(), without_path));
    ASSERT_EQ(2, result->size());
    for (size_t i = 0; i < result->size(); i++) {
        EXPECT_TRUE(result->is_null(i));
    }
}

// 1: JSON Input
// 2. Path
// 3. get_json_int execpted result
// 4. get_json_string expected result
// 5. get_json_double expected result
using GetJsonXXXParam = std::tuple<std::string, std::string, int, std::string, double>;

class GetJsonXXXTestFixture : public ::testing::TestWithParam<GetJsonXXXParam> {
public:
    StatusOr<Columns> setup() {
        _ctx = std::unique_ptr<FunctionContext>(FunctionContext::create_test_context());
        auto ints = JsonColumn::create();
        ColumnBuilder<TYPE_VARCHAR> builder(1);

        std::string param_json = std::get<0>(GetParam());
        std::string param_path = std::get<1>(GetParam());

        JsonValue json;
        Status st = JsonValue::parse(param_json, &json);
        if (!st.ok()) {
            return st;
        }
        ints->append(&json);
        if (param_path == "NULL") {
            builder.append_null();
        } else {
            builder.append(param_path);
        }
        Columns columns{ints, builder.build(true)};

        _ctx->set_constant_columns(columns);
        std::ignore = JsonFunctions::native_json_path_prepare(_ctx.get(),
                                                              FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        return columns;
    }

    void tear_down() {
        ASSERT_TRUE(JsonFunctions::native_json_path_close(
                            _ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

public:
    std::unique_ptr<FunctionContext> _ctx;
};

TEST_P(GetJsonXXXTestFixture, get_json_int) {
    auto maybe_columns = setup();
    ASSERT_TRUE(maybe_columns.ok());
    DeferOp defer([&]() { tear_down(); });
    Columns columns = std::move(maybe_columns.value());

    int expected = std::get<2>(GetParam());

    ColumnPtr result = JsonFunctions::get_native_json_int(_ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    ASSERT_EQ(1, result->size());
    Datum datum = result->get(0);
    if (expected == 0) {
        ASSERT_TRUE(datum.is_null());
    } else {
        ASSERT_TRUE(!datum.is_null());
        int64_t value = datum.get_int32();
        ASSERT_EQ(expected, value);
    }
}

TEST_P(GetJsonXXXTestFixture, get_json_string) {
    auto maybe_columns = setup();
    ASSERT_TRUE(maybe_columns.ok());
    DeferOp defer([&]() { tear_down(); });
    Columns columns = std::move(maybe_columns.value());

    std::string param_result = std::get<3>(GetParam());
    StripWhiteSpace(&param_result);

    ColumnPtr result = JsonFunctions::get_native_json_string(_ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    ASSERT_EQ(1, result->size());
    Datum datum = result->get(0);
    if (param_result == "NULL") {
        ASSERT_TRUE(datum.is_null());
    } else {
        ASSERT_TRUE(!datum.is_null());
        auto value = datum.get_slice();
        std::string value_str(value);
        ASSERT_EQ(param_result, value_str);
    }
}

TEST_P(GetJsonXXXTestFixture, get_json_double) {
    auto maybe_columns = setup();
    ASSERT_TRUE(maybe_columns.ok());
    DeferOp defer([&]() { tear_down(); });
    Columns columns = std::move(maybe_columns.value());

    double expected = std::get<4>(GetParam());

    ColumnPtr result = JsonFunctions::get_native_json_double(_ctx.get(), columns).value();
    ASSERT_TRUE(!!result);
    ASSERT_EQ(1, result->size());

    Datum datum = result->get(0);
    if (expected == 0) {
        ASSERT_TRUE(datum.is_null());
    } else {
        ASSERT_TRUE(!datum.is_null());
        double value = datum.get_double();
        ASSERT_EQ(expected, value);
    }
}

INSTANTIATE_TEST_SUITE_P(GetJsonXXXTest, GetJsonXXXTestFixture,
                         ::testing::Values(
                                 // clang-format: off

                                 std::make_tuple(R"( {"k1":1} )", "NULL", 0, "NULL", 0.0),
                                 std::make_tuple(R"( {"k1":1} )", "$", 0, R"( {"k1": 1} )", 0.0),
                                 std::make_tuple(R"( {"k1":1} )", "", 0, R"( NULL )", 0.0),
                                 std::make_tuple(R"( {"k0": null} )", "$.k1", 0, "NULL", 0.0),
                                 std::make_tuple(R"( {"k1": 1} )", "$.k1", 1, "1", 1.0),
                                 std::make_tuple(R"( {"k1": -1} )", "$.k1", -1, R"( -1 )", -1),
                                 std::make_tuple(R"( {"k1": 1.1} )", "$.k1", 1, R"( 1.1 )", 1.1),
                                 std::make_tuple(R"( {"k1": 3.14} )", "$.k1", 3, R"( 3.14 )", 3.14),
                                 std::make_tuple(R"( {"k1": null} )", "$.k1", 0, R"( NULL )", 0.0),
                                 std::make_tuple(R"( {"k1": "value" } )", "$.k1", 0, R"( value )", 0.0),
                                 std::make_tuple(R"( {"k1": {"k2": 1}} )", "$.k1", 0, R"( {"k2": 1} )", 0.0),
                                 std::make_tuple(R"( {"k1": [1,2,3] } )", "$.k1", 0, R"( [1, 2, 3] )", 0.0),

                                 // nested path
                                 std::make_tuple(R"( {"k1.k2": [1,2,3] } )", "$.\"k1.k2\"", 0, R"( [1, 2, 3] )", 0.0)

                                 // clang-format: on
                                 ));

TEST_F(JsonFunctionsTest, struct_to_json) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    // Struct{id: xxx, name: yyy}
    std::vector<std::string> names{"id", "name"};
    std::vector<LogicalType> types{TYPE_INT, TYPE_VARCHAR};

    // Build struct column
    Columns fields{NullableColumn::create(Int64Column::create(), NullColumn::create()),
                   NullableColumn::create(BinaryColumn::create(), NullColumn::create())};
    auto struct_column = StructColumn::create(fields, names);
    struct_column->as_mutable_ptr()->append_datum(DatumStruct{int64_t(1), Slice("park")});
    struct_column->as_mutable_ptr()->append_datum(DatumStruct{int64_t(2), Slice("menlo")});

    // Cast to JSON
    Columns input_columns{struct_column};
    auto maybe_res = JsonFunctions::to_json(ctx.get(), input_columns);
    ASSERT_TRUE(maybe_res.ok());
    ColumnPtr ptr = maybe_res.value();

    ASSERT_EQ(2, ptr->size());
    Datum json1 = ptr->get(0);
    ASSERT_FALSE(json1.is_null());
    ASSERT_EQ(R"({"id": 1, "name": "park"})", json1.get_json()->to_string_uncheck());

    Datum json2 = ptr->get(1);
    ASSERT_FALSE(json2.is_null());
    ASSERT_EQ(R"({"id": 2, "name": "menlo"})", json2.get_json()->to_string_uncheck());
}

TEST_F(JsonFunctionsTest, array_to_json) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto array_column = ArrayColumn::create(std::move(elements), UInt32Column::create());
    array_column->append_datum(DatumArray{Datum(int32_t(1)), Datum(), Datum(int32_t(3))});
    array_column->append_datum(DatumArray{});

    Columns input_columns{array_column};
    auto maybe_res = JsonFunctions::to_json(ctx.get(), input_columns);
    ASSERT_TRUE(maybe_res.ok());
    ColumnPtr result = maybe_res.value();

    ASSERT_EQ(2, result->size());
    ASSERT_EQ(R"([1, null, 3])", result->get(0).get_json()->to_string_uncheck());
    ASSERT_EQ(R"([])", result->get(1).get_json()->to_string_uncheck());
}

TEST_F(JsonFunctionsTest, const_nested_array_to_json) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto inner_elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto outer_elements = NullableColumn::create(ArrayColumn::create(std::move(inner_elements), UInt32Column::create()),
                                                 NullColumn::create());
    auto outer_arrays = ArrayColumn::create(std::move(outer_elements), UInt32Column::create());
    outer_arrays->append_datum(DatumArray{Datum(DatumArray{Datum(int32_t(1)), Datum(), Datum(int32_t(3))}), Datum(),
                                          Datum(DatumArray{Datum(int32_t(4)), Datum(int32_t(5))})});

    Columns input_columns{ConstColumn::create(std::move(outer_arrays), 3)};
    auto maybe_res = JsonFunctions::to_json(ctx.get(), input_columns);
    ASSERT_TRUE(maybe_res.ok());
    ColumnPtr result = maybe_res.value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_EQ(3, result->size());
    ASSERT_EQ(R"([[1, null, 3], null, [4, 5]])", result->get(0).get_json()->to_string_uncheck());
    ASSERT_EQ(R"([[1, null, 3], null, [4, 5]])", result->get(1).get_json()->to_string_uncheck());
    ASSERT_EQ(R"([[1, null, 3], null, [4, 5]])", result->get(2).get_json()->to_string_uncheck());
}

TEST_F(JsonFunctionsTest, const_array_to_json_respects_allow_throw_exception) {
    auto map_keys = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto map_values = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto map_elements = MapColumn::create(std::move(map_keys), std::move(map_values), UInt32Column::create());
    auto arrays = ArrayColumn::create(NullableColumn::create(std::move(map_elements), NullColumn::create()),
                                      UInt32Column::create());

    DatumMap invalid_map;
    invalid_map[std::monostate{}] = int32_t(1);
    arrays->append_datum(DatumArray{Datum(invalid_map)});
    Columns input_columns{ConstColumn::create(std::move(arrays), 2)};

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto result = JsonFunctions::to_json(ctx.get(), input_columns);
        ASSERT_TRUE(result.ok()) << result.status();
        ASSERT_TRUE(result.value()->is_constant());
        ASSERT_EQ(2, result.value()->size());
        ASSERT_EQ(2, ColumnHelper::count_nulls(result.value()));
    }

    {
        TQueryOptions query_options;
        query_options.__set_allow_throw_exception(true);
        TQueryGlobals query_globals;
        RuntimeState state(TUniqueId(), query_options, query_globals, nullptr);
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_runtime_state(&state);

        auto result = JsonFunctions::to_json(ctx.get(), input_columns);
        ASSERT_FALSE(result.ok());
        ASSERT_EQ("key of Map should not be null", result.status().message());
    }
}

TEST_F(JsonFunctionsTest, map_to_json) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // Build MAP<int, string> column
    {
        auto key_column = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto val_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto struct_column = MapColumn::create(std::move(key_column), std::move(val_column), UInt32Column::create());

        DatumMap map1;
        map1[int64_t(1)] = Slice("menlo");
        map1[int64_t(2)] = Slice("park");
        struct_column->append_datum(map1);
        DatumMap map2;
        map2[int64_t(3)] = Slice("palo");
        map2[int64_t(4)] = Slice("alto");
        struct_column->append_datum(map2);

        // Call to_json
        Columns input_columns{struct_column};
        auto maybe_res = JsonFunctions::to_json(ctx.get(), input_columns);
        ASSERT_TRUE(maybe_res.ok());
        ColumnPtr ptr = maybe_res.value();

        ASSERT_EQ(2, ptr->size());
        Datum json1 = ptr->get(0);
        ASSERT_FALSE(json1.is_null());
        ASSERT_EQ(R"({"1": "menlo", "2": "park"})", json1.get_json()->to_string_uncheck());

        Datum json2 = ptr->get(1);
        ASSERT_FALSE(json2.is_null());
        ASSERT_EQ(R"({"3": "palo", "4": "alto"})", json2.get_json()->to_string_uncheck());
    }

    // Build MAP<string, int> column
    {
        auto key_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto val_column = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto struct_column = MapColumn::create(std::move(key_column), std::move(val_column), UInt32Column::create());

        DatumMap map1;
        map1[Slice("menlo")] = int64_t(1);
        map1[Slice("park")] = int64_t(2);
        struct_column->append_datum(map1);
        DatumMap map2;
        map2[Slice("palo")] = int64_t(3);
        map2[Slice("")] = int64_t(4);
        struct_column->append_datum(map2);

        // Call to_json
        Columns input_columns{struct_column};
        auto maybe_res = JsonFunctions::to_json(ctx.get(), input_columns);
        ASSERT_TRUE(maybe_res.ok());
        ColumnPtr ptr = maybe_res.value();

        ASSERT_EQ(2, ptr->size());
        Datum json1 = ptr->get(0);
        ASSERT_FALSE(json1.is_null());
        ASSERT_EQ(R"({"menlo": 1, "park": 2})", json1.get_json()->to_string_uncheck());

        Datum json2 = ptr->get(1);
        ASSERT_FALSE(json2.is_null());
        ASSERT_EQ(R"({"palo": 3})", json2.get_json()->to_string_uncheck());
    }
}

TEST_F(JsonFunctionsTest, query_json_obj) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnBuilder<TYPE_VARCHAR> builder(1);
    builder.append("has_active_email");

    std::vector<std::string> param_flat_path{"other"};
    std::vector<LogicalType> param_flat_type{LogicalType::TYPE_JSON};

    auto flat_json1 = JsonColumn::create();
    ASSIGN_OR_ABORT(auto jj1, JsonValue::parse(R"({"a1": 1, "b1": 2})"));
    down_cast<JsonColumn*>(flat_json1.get())->append(jj1);

    auto remain = JsonColumn::create();
    ASSIGN_OR_ABORT(auto jj2, JsonValue::parse(R"({"has_active_email": false, "c1": 3})"));
    down_cast<JsonColumn*>(remain.get())->append(jj2);

    MutableColumns flat_js;
    flat_js.emplace_back(flat_json1->as_mutable_ptr());
    flat_js.emplace_back(remain->as_mutable_ptr());

    auto json_col = JsonColumn::create();
    json_col->set_flat_columns(param_flat_path, param_flat_type, std::move(flat_js));

    Columns columns{std::move(json_col), builder.build(true)};

    ctx.get()->set_constant_columns(columns);
    std::ignore =
            JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

    ASSIGN_OR_ABORT(ColumnPtr result, JsonFunctions::get_native_json_bool(ctx.get(), columns));
    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    ASSERT_EQ(result->debug_string(), "[0]");
}

// Test parameters for json_remove function
// Note: Implementation supports:
// - Top-level object key removal (e.g., $.key)
// - Nested path removal (e.g., $.outer.inner1)
// - Array element removal (e.g., $.arr[2])
// - Mixed path removal from nested structures
struct JsonRemoveTestParam {
    std::string json_input;
    std::vector<std::string> paths_to_remove;
    std::string expected_result;
    std::string description;
};

class JsonRemoveTestFixture : public ::testing::TestWithParam<JsonRemoveTestParam> {};

static void test_json_remove(const JsonRemoveTestParam& param, bool constant_paths) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // Create JSON column
    auto json_column = ColumnHelper::cast_to_nullable_column(JsonColumn::create());
    if (param.json_input == "null") {
        json_column->append_nulls(1);
    } else {
        auto json = JsonValue::parse(param.json_input);
        ASSERT_TRUE(json.ok()) << "Failed to parse JSON: " << param.json_input;
        json_column->append_datum(Datum(&json.value()));
    }

    // Create columns with JSON and all paths
    Columns columns{json_column};
    for (const auto& path : param.paths_to_remove) {
        auto path_column = ColumnHelper::cast_to_nullable_column(BinaryColumn::create());
        if (path == "null") {
            path_column->append_nulls(1);
        } else {
            path_column->append_datum(Datum(Slice(path)));
        }
        if (constant_paths && path != "null") {
            columns.emplace_back(ConstColumn::create(path_column, 1));
        } else {
            columns.emplace_back(path_column);
        }
    }

    // Prepare JSON path context
    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    // Execute json_remove function
    ColumnPtr result = JsonFunctions::json_remove(ctx.get(), columns).value();
    ASSERT_TRUE(!!result) << "json_remove returned null result for: " << param.description;

    // Verify result
    Datum datum = result->get(0);
    if (param.expected_result == "null") {
        ASSERT_TRUE(datum.is_null()) << "Expected null result for: " << param.description;
    } else {
        ASSERT_FALSE(datum.is_null()) << "Result should not be null for: " << param.description;
        std::string json_str = datum.get_json()->to_string().value();

        // Parse and re-serialize both JSON strings to normalize key ordering
        auto expected_json = JsonValue::parse(param.expected_result);
        auto actual_json = JsonValue::parse(json_str);

        ASSERT_TRUE(expected_json.ok()) << "Failed to parse expected JSON: " << param.expected_result;
        ASSERT_TRUE(actual_json.ok()) << "Failed to parse actual JSON: " << json_str;

        std::string normalized_expected = expected_json->to_string().value();
        std::string normalized_actual = actual_json->to_string().value();

        ASSERT_EQ(normalized_expected, normalized_actual)
                << "Test: " << param.description << "\nExpected: " << normalized_expected
                << "\nActual: " << normalized_actual;
    }

    // Clean up JSON path context
    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_P(JsonRemoveTestFixture, json_remove) {
    for (bool constant_paths : {false, true}) {
        SCOPED_TRACE(constant_paths ? "constant paths" : "column paths");
        test_json_remove(GetParam(), constant_paths);
    }
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(
        JsonRemoveTests, JsonRemoveTestFixture,
        ::testing::Values(
                JsonRemoveTestParam{
                        "null", // JSON input is null
                        {"$.a"}, // Any path (should not matter)
                        "null", // Expected result
                        "Null input JSON should result in null output"},
                JsonRemoveTestParam{
                        R"({"foo": 123, "bar": 456})", // JSON input
                        {"null"}, // paths_to_remove is null
                        "null", // Expected result: a NULL path gives NULL, like MySQL
                        "NULL path should result in null output"
                },
                JsonRemoveTestParam{
                        R"({"a": 1, "b": [10, 20, 30]})", 
                        {"$.a"}, 
                        R"({"b": [10, 20, 30]})", // Expected result
                        "Remove single key from object"},
                JsonRemoveTestParam{
                        R"({"a": 1, "b": [10, 20, 30], "c": "test"})",
                        {"$.a", "$.c"},
                        R"({"b": [10, 20, 30]})", // Expected result
                        "Remove multiple keys from object"},
                JsonRemoveTestParam{
                        R"({"a": 1, "b": 2})", 
                        {"invalid_path"}, 
                        R"({"a": 1, "b": 2})", // Expected result (invalid path ignored)
                        "Invalid path should be ignored"},
                JsonRemoveTestParam{
                        R"({"x": 100, "y": 200, "z": 300})",
                        {"$.y"},
                        R"({"x": 100, "z": 300})", // Expected result
                        "Remove middle key from object"},
                JsonRemoveTestParam{
                        R"({"single": "value"})",
                        {"$.single"},
                        R"({})", // Expected result (empty object)
                        "Remove single key from single-key object"},
                        // TODO
                JsonRemoveTestParam{
                        R"([1, 2, 3, {"a": 10, "b": 20}])", // JSON input is an array
                        {"$[0]", "$[1]"}, // Try to remove array elements
                        R"([3, {"a": 10, "b": 20}])", // Expected result
                        "Remove array elements from array"},
                JsonRemoveTestParam{
                        R"({"outer": {"inner1": 1, "inner2": 2}, "keep": 42})",
                        {"$.outer.inner1"},
                        R"({"keep": 42, "outer": {"inner2": 2}})", // Expected result
                        "Remove nested key from nested object"},
                JsonRemoveTestParam{
                        R"({"deep": {"level1": {"level2": {"level3": "value"}}}})",
                        {"$.deep.level1.level2"},
                        R"({"deep": {"level1": {}}})", // Expected result
                        "Remove deeply nested object"},
                JsonRemoveTestParam{
                        R"({"arr": [0, 1, 2, 3, 4]})",
                        {"$.arr[2]"},
                        R"({"arr": [0, 1, 3, 4]})", // Expected result
                        "Remove middle element from array"},
                JsonRemoveTestParam{
                        R"({"mixed": {"obj": {"key": "value"}, "arr": [1, 2, 3]}})",
                        {"$.mixed.obj.key", "$.mixed.arr[1]"},
                        R"({"mixed": {"obj": {}, "arr": [1, 3]}})", // Expected result
                        "Remove mixed paths from nested structure"},
                JsonRemoveTestParam{
                        R"({"top_level": "value", "nested": {"inner": "data"}})",
                        {"$.top_level"},
                        R"({"nested": {"inner": "data"}})", // Expected result
                        "Remove top-level key from object"},
                JsonRemoveTestParam{
                        R"({"key1": "value1", "key2": "value2", "key3": "value3"})",
                        {"$.key1", "$.key3"},
                        R"({"key2": "value2"})", // Expected result
                        "Remove multiple top-level keys from object"},
                JsonRemoveTestParam{
                        R"({"nested": {"a": 1, "b": 2, "c": 3}, "other": "value"})",
                        {"$.nested.b", "$.nested.c"},
                        R"({"nested": {"a": 1}, "other": "value"})", // Expected result
                        "Remove multiple nested keys from object"},
                JsonRemoveTestParam{
                        R"({"array": [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}, {"id": 3, "name": "Charlie"}]})",
                        {"$.array[1]"},
                        R"({"array": [{"id": 1, "name": "Alice"}, {"id": 3, "name": "Charlie"}]})", // Expected result
                        "Remove object from array"},
                JsonRemoveTestParam{
                        R"({"complex": {"users": [{"id": 1}, {"id": 2}], "settings": {"theme": "dark", "lang": "en"}}})",
                        {"$.complex.users[0]", "$.complex.settings.theme"},
                        R"({"complex": {"users": [{"id": 2}], "settings": {"lang": "en"}}})", // Expected result
                        "Remove mixed paths from complex nested structure"},
                JsonRemoveTestParam{
                        R"({"a.b": {"c": 1}, "d": 2})",
                        {"$.\"a.b\""},
                        R"({"d": 2})", // Expected result
                        "Remove key from object where path contains a dot character"},
                JsonRemoveTestParam{
                        R"({"a.b": {"c": 1}, "d": 2})",
                        {"$.\"a.b\".c"},
                        R"({"a.b": {}, "d": 2})", // Expected result
                        "Remove key from object where path contains a dot character"},
                JsonRemoveTestParam{
                        R"({"outer": {"a.b": {"x": 10, "y": 20}}, "other": 5})",
                        {"$.outer.\"a.b\".y"},
                        R"({"outer": {"a.b": {"x": 10}}, "other": 5})", // Expected result
                        "Remove nested key where intermediate path contains a dot character"},
                JsonRemoveTestParam{
                        R"({"a.b": 1, "keep": 2})",
                        {"$.a.b"},
                        R"({"a.b": 1, "keep": 2})",
                        "A missing nested path must not remove a literal dotted key"},
                JsonRemoveTestParam{
                        R"({"a.b": {"x": 1}, "a": {"b": {"y": 2}}, "keep": 9})",
                        {"$.a.b"},
                        R"({"a.b": {"x": 1}, "a": {}, "keep": 9})",
                        "Remove only the nested path when a literal dotted key also exists"},
                JsonRemoveTestParam{
                        R"({"a.b": {"x": 1}, "a": {"b": {"y": 2}}, "keep": 9})",
                        {R"($."a.b")"},
                        R"({"a": {"b": {"y": 2}}, "keep": 9})",
                        "Remove only the literal dotted key when a nested path also exists"},
                JsonRemoveTestParam{
                        R"({"a.b": {"x": 1, "keep": 2}, "a": {"b": {"x": 3}}})",
                        {R"($."a.b".x)"},
                        R"({"a.b": {"keep": 2}, "a": {"b": {"x": 3}}})",
                        "Recursion prefixes must distinguish literal dotted keys from nested paths"},
                JsonRemoveTestParam{
                        R"({"a.b": [1, 2], "a": {"b": [3, 4]}})",
                        {R"($."a.b"[0])"},
                        R"({"a.b": [2], "a": {"b": [3, 4]}})",
                        "An array below a literal dotted key has its own path identity"},
                JsonRemoveTestParam{
                        R"({"a[0]": 1, "a": [2, 3]})",
                        {"$.a[0]"},
                        R"({"a[0]": 1, "a": [3]})",
                        "An array selector must not remove a literal bracketed key"},
                JsonRemoveTestParam{
                        R"({"a[0]": {"x": 1}, "a": [{"x": 2, "keep": 3}]})",
                        {"$.a[0].x"},
                        R"({"a[0]": {"x": 1}, "a": [{"keep": 3}]})",
                        "Array recursion prefixes must not descend into a bracketed key"},
                JsonRemoveTestParam{
                        R"([{"a.b": 1, "a": {"b": 2}}, {"a.b": 3}])",
                        {"$[0].a.b", "$[1].a.b"},
                        R"([{"a.b": 1, "a": {}}, {"a.b": 3}])",
                        "Nested paths below array elements must preserve dotted keys"},
                JsonRemoveTestParam{
                        R"({"a.b": 1, "a": {"b": 2}, "arr": [0, 1, 2, 3]})",
                        {R"($."a.b")", "$.a.b", "$.arr[0]", "$.arr[1]", "$.a.b"},
                        R"({"a": {}, "arr": [2, 3]})",
                        "Multiple and duplicate paths keep original simultaneous array indices"},
                JsonRemoveTestParam{
                        R"({"a/1:b": 1, "a": {"b": 2}, "3:x.y": 3, "中文.键": 4})",
                        {"$.a.b", R"($."3:x.y")", R"($."中文.键")"},
                        R"({"a/1:b": 1, "a": {}})",
                        "Lookup encoding must handle delimiters and multi-byte keys"},
                JsonRemoveTestParam{
                        R"({"a": 1, "": 2, "$": 3})",
                        {"$", "$.", R"($."")", R"($."$")", "$.missing"},
                        R"({"a": 1, "": 2, "$": 3})",
                        "Do not change existing root and empty-key path handling"},
                JsonRemoveTestParam{
                        R"({"a": [1, 2], "a[*]": 3, "a[0:1]": 4})",
                        {"$.a[*]", "$.a[0:1]"},
                        R"({"a": [1, 2], "a[*]": 3, "a[0:1]": 4})",
                        "Unsupported selectors must not accidentally remove bracketed keys"}
        ));
// clang-format on

// A NULL in a nullable path column was skipped (the document came back unchanged), while a path column
// that is only NULL made the result NULL. Each row with a NULL path is NULL now, like MySQL.
TEST_F(JsonFunctionsTest, json_remove_null_path_per_row) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = ColumnHelper::cast_to_nullable_column(JsonColumn::create());
    for (int i = 0; i < 3; i++) {
        auto json = JsonValue::parse(R"({"a": 1, "b": 2})");
        ASSERT_TRUE(json.ok());
        json_column->append_datum(Datum(&json.value()));
    }
    auto path_column = ColumnHelper::cast_to_nullable_column(BinaryColumn::create());
    path_column->append_datum(Datum(Slice("$.a")));
    path_column->append_nulls(1);
    path_column->append_datum(Datum(Slice("$.b")));
    auto const_path_data = BinaryColumn::create();
    const_path_data->append(Slice("$.a"));
    auto const_path = ConstColumn::create(std::move(const_path_data), 3);

    auto check = [&](const Columns& columns, const std::vector<std::string>& expected) {
        ColumnPtr result = JsonFunctions::json_remove(ctx.get(), columns).value();
        ASSERT_EQ(expected.size(), result->size());
        for (size_t row = 0; row < expected.size(); row++) {
            Datum datum = result->get(row);
            if (expected[row] == "null") {
                ASSERT_TRUE(datum.is_null()) << "row " << row;
            } else {
                ASSERT_FALSE(datum.is_null()) << "row " << row;
                ASSERT_EQ(JsonValue::parse(expected[row])->to_string().value(), datum.get_json()->to_string().value())
                        << "row " << row;
            }
        }
    };
    check({json_column, path_column}, {R"({"b": 2})", "null", R"({"a": 1})"});
    check({json_column, const_path, path_column}, {R"({"b": 2})", "null", "{}"});
    check({json_column, path_column, ColumnHelper::create_const_null_column(3)}, {"null", "null", "null"});
}

// Test cases for json_contains function
class JsonContainsTestFixture : public ::testing::TestWithParam<std::tuple<std::string, std::string, bool>> {};

TEST_P(JsonContainsTestFixture, json_contains) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto target_json = JsonColumn::create();
    auto candidate_json = JsonColumn::create();

    std::string param_target = std::get<0>(GetParam());
    std::string param_candidate = std::get<1>(GetParam());
    bool param_contains = std::get<2>(GetParam());

    auto target = JsonValue::parse(param_target);
    auto candidate = JsonValue::parse(param_candidate);
    ASSERT_TRUE(target.ok());
    ASSERT_TRUE(candidate.ok());

    target_json->append(&*target);
    candidate_json->append(&*candidate);

    Columns columns{target_json, candidate_json};

    ColumnPtr result = JsonFunctions::json_contains(ctx.get(), columns).value();
    ASSERT_TRUE(!!result);

    if (param_contains) {
        ASSERT_TRUE((bool)result->get(0).get_uint8());
    } else {
        ASSERT_FALSE((bool)result->get(0).get_uint8());
    }
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(
        JsonContainsTest, JsonContainsTestFixture,
        ::testing::Values(
                // Basic scalar contains
                std::make_tuple(R"("hello")", R"("hello")", true), 
                std::make_tuple(R"("hello")", R"("world")", false),
                std::make_tuple("123", "123", true), 
                std::make_tuple("123", "456", false),
                std::make_tuple("true", "true", true), 
                std::make_tuple("true", "false", false),
                std::make_tuple("null", "null", true),

                // Object contains
                std::make_tuple(R"({"a": 1, "b": 2})", R"({"a": 1})", true),
                std::make_tuple(R"({"a": 1, "b": 2})", R"({"b": 2})", true),
                std::make_tuple(R"({"a": 1, "b": 2})", R"({"a": 1, "b": 2})", true),
                std::make_tuple(R"({"a": 1, "b": 2})", R"({"c": 3})", false),
                std::make_tuple(R"({"a": 1, "b": 2})", R"({"a": 2})", false),

                // Test cases for objects with multiple keys
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "b": 2})", true),
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"b": 2, "c": 3})", true),
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "c": 3})", true),
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "b": 2, "c": 3})", true),
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "b": 2, "d": 4})", false),
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 2, "b": 2})", false),
                std::make_tuple(R"({"a": 1, "b": 2, "c": 3})", R"({"a": 1, "b": 3})", false),

                // Array contains
                std::make_tuple(R"([1, 2, 3])", R"([1, 2])", true), 
                std::make_tuple(R"([1, 2, 3])", R"([2, 3])", true),
                std::make_tuple(R"([1, 2, 3])", R"([1, 2, 3])", true),
                std::make_tuple(R"([1, 2, 3])", R"([4, 5])", false), 
                std::make_tuple(R"([1, "2", 3])", "2", true),
                std::make_tuple(R"([1, 2, 3])", "4", false),

                // Nested structures
                std::make_tuple(R"({"a": [1, 2], "b": {"c": 3}})", R"({"a": [1]})", false), // partial array match
                std::make_tuple(R"({"a": [1, 2], "b": {"c": 3}})", R"({"b": {"c": 3}})", true),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"([{"a": 1}])", true),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"({"a": 1})", true),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"({"a": 2})", false),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"({"a": 1, "b": 2})", true),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"({"a": 1, "b": 3})", false),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"({"a": 1, "b": 2, "c": 3})", false),
                std::make_tuple(R"([{"a": 1}, {"b": 2}])", R"({"a": 1, "b": 2, "c": 3})", false),

                // Nested structures: these cases do not perform recursive containment checks
                // (i.e., the function does not search for sub-objects deeply nested within the target)
                std::make_tuple(R"({"x": {"a": 1}})", R"({"a": 1})", false),
                std::make_tuple(R"({"x": {"a": 1}})", R"({"b": 2})", false),
                std::make_tuple(R"([{"x": {"a": 1}}])", R"({"a": 1})", false),
                std::make_tuple(R"([{"x": {"a": 1}}])", R"({"b": 2})", false))
);
// clang-format on

struct JsonSetTestParam {
    std::string json_input;
    std::vector<std::pair<std::string, std::string>> path_value_pairs;
    std::string expected_result;
    std::string description;
};

class JsonSetTestFixture : public ::testing::TestWithParam<JsonSetTestParam> {};

TEST_P(JsonSetTestFixture, json_set) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto param = GetParam();

    auto json_column = ColumnHelper::cast_to_nullable_column(JsonColumn::create());
    bool input_is_sql_null = (param.json_input == "SQL_NULL");

    if (input_is_sql_null) {
        json_column->append_nulls(1);
    } else {
        auto json = JsonValue::parse(param.json_input);
        ASSERT_TRUE(json.ok()) << "Failed to parse input JSON: " << param.json_input;
        json_column->append_datum(Datum(&json.value()));
    }

    Columns columns{json_column};

    for (const auto& pair : param.path_value_pairs) {
        auto path_column = ColumnHelper::cast_to_nullable_column(JsonColumn::create());
        if (pair.first == "SQL_NULL") {
            path_column->append_nulls(1);
        } else {
            std::string json_path_str = "\"" + pair.first + "\"";
            auto path_json = JsonValue::parse(json_path_str);
            ASSERT_TRUE(path_json.ok()) << "Failed to parse path JSON: " << json_path_str;
            path_column->append_datum(Datum(&path_json.value()));
        }
        columns.emplace_back(path_column);

        auto val_column = ColumnHelper::cast_to_nullable_column(JsonColumn::create());
        if (pair.second == "SQL_NULL") {
            val_column->append_nulls(1);
        } else {
            auto val_json = JsonValue::parse(pair.second);
            ASSERT_TRUE(val_json.ok()) << "Failed to parse value JSON: " << pair.second;
            val_column->append_datum(Datum(&val_json.value()));
        }
        columns.emplace_back(val_column);
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_prepare(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto result_status = JsonFunctions::json_set(ctx.get(), columns);

    if (param.expected_result == "SQL_ERROR") {
        ASSERT_FALSE(result_status.ok());
    } else {
        ASSERT_TRUE(result_status.ok()) << result_status.status().to_string();
        ColumnPtr result = result_status.value();
        ASSERT_TRUE(!!result);

        Datum datum = result->get(0);
        if (param.expected_result == "SQL_NULL") {
            ASSERT_TRUE(datum.is_null()) << "Expected NULL result but got: " << datum.get_json()->to_string().value();
        } else {
            ASSERT_FALSE(datum.is_null()) << "Expected " << param.expected_result << " but got NULL";
            std::string actual_str = datum.get_json()->to_string().value();

            auto expected_json = JsonValue::parse(param.expected_result);
            auto actual_json = JsonValue::parse(actual_str);
            ASSERT_TRUE(expected_json.ok());
            ASSERT_TRUE(actual_json.ok());

            ASSERT_EQ(expected_json->to_string().value(), actual_json->to_string().value())
                    << "Description: " << param.description;
        }
    }

    ASSERT_TRUE(JsonFunctions::native_json_path_close(
                        ctx.get(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

INSTANTIATE_TEST_SUITE_P(
        JsonSetTests, JsonSetTestFixture,
        ::testing::Values(
                JsonSetTestParam{R"({"a": 1})", {{"$.a", "2"}}, R"({"a": "2"})", "Update existing key"},
                JsonSetTestParam{R"({"a": 1})", {{"$.b", "2"}}, R"({"a": 1, "b": "2"})", "Insert new key"},

                JsonSetTestParam{
                        R"({"arr": [10, 20]})", {{"$.arr[1]", "99"}}, R"({"arr": [10, "99"]})", "Update array index"},
                JsonSetTestParam{R"({"arr": [10, 20]})",
                                 {{"$.arr[5]", "30"}},
                                 R"({"arr": [10, 20, "30"]})",
                                 "Append to array (index > size)"},
                JsonSetTestParam{R"({"arr": []})", {{"$.arr[0]", "1"}}, R"({"arr": ["1"]})", "Append to empty array"},

                JsonSetTestParam{
                        R"({"a": {"b": 1}})", {{"$.a.b", "2"}}, R"({"a": {"b": "2"}})", "Update nested object"},
                JsonSetTestParam{R"({"a": [{"b": 1}, {"b": 2}]})",
                                 {{"$.a[1].b", "3"}},
                                 R"({"a": [{"b": 1}, {"b": "3"}]})",
                                 "Update object inside array (Recursion test)"},
                JsonSetTestParam{R"({"a": [1, [2, 3]]})",
                                 {{"$.a[1][0]", "4"}},
                                 R"({"a": [1, ["4", 3]]})",
                                 "Update nested array"},

                JsonSetTestParam{
                        R"({"a": 1})", {{"$.a[0]", "2"}}, R"({"a": 1})", "Array selector on scalar (should ignore)"},
                JsonSetTestParam{R"([1, 2])", {{"$.a", "2"}}, R"([1, 2])", "Key selector on array (should ignore)"},

                JsonSetTestParam{
                        R"({"a": 1})", {{"$.b.c", "2"}}, R"({"a": 1})", "Insert nested missing path (should ignore)"},

                JsonSetTestParam{R"({"a": 1, "b": {}})",
                                 {{"$.b.c", "2"}},
                                 R"({"a": 1, "b": {"c": "2"}})",
                                 "Insert nested key into existing parent"},

                JsonSetTestParam{
                        R"({"a": 1})", {{"$.a", "2"}, {"$.b", "3"}}, R"({"a": "2", "b": "3"})", "Chained updates"},

                JsonSetTestParam{"SQL_NULL", {{"$.a", "1"}}, "SQL_NULL", "Input is SQL NULL"},
                JsonSetTestParam{R"({"a": 1})", {{"SQL_NULL", "1"}}, "SQL_NULL", "Path is SQL NULL"},
                JsonSetTestParam{R"({"a": 1})", {{"$.a", "SQL_NULL"}}, "SQL_NULL", "Value is SQL NULL"},
                JsonSetTestParam{"null", {{"$.a", "1"}}, "null", "Input is JSON null"},

                JsonSetTestParam{R"({"a": 1})", {{"$", R"({"b": 2})"}}, R"({"b": 2})", "Replace root"},
                JsonSetTestParam{R"([1, 2])", {{"$[0]", "3"}}, R"(["3", 2])", "Update root array index"},
                JsonSetTestParam{R"([1, 2])", {{"$[5]", "3"}}, R"([1, 2, "3"])", "Append to root array"},

                JsonSetTestParam{
                        R"({"a": [1]})", {{"$.a[0]", "2"}}, R"({"a": ["2"]})", "Exact index match in object array"},
                JsonSetTestParam{R"({"a": 1})",
                                 {{"$[0]", "1"}},
                                 R"({"a": 1})",
                                 "Root array selector on object (should ignore)"}));

TEST_F(JsonFunctionsTest, json_set_array_path_keys) {
    struct TestCase {
        std::string input;
        std::vector<std::string> paths;
        std::string expected;
    };
    const std::vector<TestCase> cases = {
            {"[1,2,3]", {"$.arr[0]"}, "[1,2,3]"},
            {"[1,2,3]", {"$.other[0]"}, "[1,2,3]"},
            {"[1,2,3]", {"$.arr[9]"}, "[1,2,3]"},
            {"[]", {"$.arr[0]"}, "[]"},
            {R"({"outer":[1,2,3],"keep":9})", {"$.outer.arr[0]"}, R"({"outer":[1,2,3],"keep":9})"},
            {"[[1,2],[3,4]]", {"$[0].arr[0]"}, "[[1,2],[3,4]]"},
            {R"({"outer":[[1,2],[3,4]]})", {"$.outer[0].arr[0]"}, R"({"outer":[[1,2],[3,4]]})"},
            {"[1,2,3]", {"$[0]"}, "[777,2,3]"},
            {"[1,2,3]", {"$[9]"}, "[1,2,3,777]"},
            {"[]", {"$[0]"}, "[777]"},
            {R"({"arr":[1,2,3]})", {"$.arr[0]"}, R"({"arr":[777,2,3]})"},
            {"[[1,2],[3,4]]", {"$[0][1]"}, "[[1,777],[3,4]]"},
            {R"({"arr":[[1,2],[3,4]]})", {"$.arr[0][1]"}, R"({"arr":[[1,777],[3,4]]})"},
            {"[1,2,3]", {"$.arr[0]", "$[1]"}, "[1,777,3]"},
            {"[1,2,3]", {"$[1]", "$.arr[0]"}, "[1,777,3]"},
    };
    for (const auto& test : cases) {
        for (bool constant : {false, true}) {
            SCOPED_TRACE(test.input + " " + test.paths.front() + (constant ? " constant" : " column"));
            std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
            auto input = JsonValue::parse(test.input);
            ASSERT_TRUE(input.ok());
            auto input_column = JsonColumn::create();
            input_column->append(&input.value());
            Columns columns{input_column};
            for (const auto& path : test.paths) {
                auto path_value = JsonValue::from_string(path);
                auto path_column = JsonColumn::create();
                path_column->append(&path_value);
                columns.emplace_back(path_column);
                auto new_value = JsonValue::from_int(777);
                auto value_column = JsonColumn::create();
                value_column->append(&new_value);
                columns.emplace_back(value_column);
            }
            if (constant) {
                for (auto& column : columns) {
                    column = ConstColumn::create(column, 3);
                }
            }
            auto result = JsonFunctions::json_set(ctx.get(), columns);
            ASSERT_TRUE(result.ok()) << result.status();
            ASSERT_EQ(constant ? 3 : 1, result.value()->size());
            auto expected = JsonValue::parse(test.expected);
            ASSERT_TRUE(expected.ok());
            for (size_t row = 0; row < result.value()->size(); ++row) {
                auto actual = result.value()->get(row);
                ASSERT_FALSE(actual.is_null());
                EXPECT_EQ(0, JsonValue::compare(expected->to_vslice(), actual.get_json()->to_vslice()));
            }
        }
    }
}

struct JsonPrettyTestParam {
    std::string input_json;
    std::string expected_output;
    bool is_null;
    std::string description;
};

class JsonPrettyTestFixture : public ::testing::TestWithParam<JsonPrettyTestParam> {};

TEST_P(JsonPrettyTestFixture, json_pretty) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto param = GetParam();

    Columns columns;
    auto json_col = JsonColumn::create();

    if (param.is_null) {
        auto nullable_json = ColumnHelper::cast_to_nullable_column(json_col);
        nullable_json->append_nulls(1);
        columns.emplace_back(nullable_json);
    } else {
        auto json_val = JsonValue::parse(param.input_json);
        ASSERT_TRUE(json_val.ok()) << "Failed to parse input JSON: " << param.input_json;
        json_col->append(&*json_val);
        columns.emplace_back(json_col);
    }

    auto result = JsonFunctions::json_pretty(ctx.get(), columns);
    ASSERT_TRUE(result.ok());

    auto res_col = result.value();

    if (param.is_null) {
        ASSERT_TRUE(res_col->is_null(0)) << "Expected NULL result for: " << param.description;
    } else {
        ASSERT_FALSE(res_col->is_null(0));
        auto v_col = ColumnHelper::cast_to<TYPE_VARCHAR>(res_col);
        std::string actual = v_col->get_slice(0).to_string();

        ASSERT_EQ(param.expected_output, actual) << "Test Description: " << param.description << "\nExpected:\n"
                                                 << param.expected_output << "\nActual:\n"
                                                 << actual;
    }
}

INSTANTIATE_TEST_SUITE_P(JsonPrettyTest, JsonPrettyTestFixture,
                         ::testing::Values(JsonPrettyTestParam{R"({"a":1})",
                                                               R"({
  "a" : 1
})",
                                                               false, "Simple object formatting (Space before colon)"},
                                           JsonPrettyTestParam{R"([1,2])",
                                                               R"([
  1,
  2
])",
                                                               false, "Simple array formatting"},
                                           JsonPrettyTestParam{R"({"b":3, "a":[1,2]})",
                                                               R"({
  "a" : [
    1,
    2
  ],
  "b" : 3
})",
                                                               false,
                                                               "Nested structure formatting & Alphabetical sorting"},
                                           JsonPrettyTestParam{R"({"key": "value with { braces }"})",
                                                               R"({
  "key" : "value with { braces }"
})",
                                                               false, "Braces inside string value should be preserved"},
                                           JsonPrettyTestParam{R"({})",
                                                               R"({
})",
                                                               false, "Empty object (Occupies lines)"},
                                           JsonPrettyTestParam{R"([])",
                                                               R"([
])",
                                                               false, "Empty array (Occupies lines)"},
                                           JsonPrettyTestParam{"", "", true, "Null input should return null"}));

} // namespace starrocks
