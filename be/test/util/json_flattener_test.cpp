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

#include "util/json_flattener.h"

#include <glog/logging.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>
#include <velocypack/vpack.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <ostream>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "common/statusor.h"
#include "exprs/mock_vectorized_expr.h"
#include "fmt/format.h"
#include "gtest/gtest-param-test.h"
#include "gutil/casts.h"
#include "gutil/integral_types.h"
#include "gutil/strings/strip.h"
#include "testutil/assert.h"
#include "types/logical_type.h"
#include "util/compression/block_compression.h"
#include "util/defer_op.h"
#include "util/json.h"
#include "util/json_flattener.h"
#include "util/slice.h"

namespace starrocks {

class JsonPathDeriverTest
        : public ::testing::TestWithParam<
                  std::tuple<std::string, std::string, bool, std::vector<std::string>, std::vector<LogicalType>>> {
public:
    void SetUp() override {
        config::enable_json_flat_complex_type = true;
        config::json_flat_sparsity_factor = 0.9; // Set to 0.9 to extract only paths that exist in all rows
    }
    void TearDown() override {
        config::enable_json_flat_complex_type = false;
        config::json_flat_sparsity_factor = 0.3; // Reset to default
    }
};

TEST_P(JsonPathDeriverTest, json_path_deriver_test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = JsonColumn::create();
    ColumnBuilder<TYPE_VARCHAR> builder(1);

    std::string param_json1 = std::get<0>(GetParam());
    std::string param_json2 = std::get<1>(GetParam());
    bool param_has_remain = std::get<2>(GetParam());
    std::vector<std::string> param_flat_path = std::get<3>(GetParam());
    std::vector<LogicalType> param_flat_type = std::get<4>(GetParam());

    auto json = JsonValue::parse(param_json1);
    ASSERT_TRUE(json.ok());
    json_column->append(&*json);

    auto json2 = JsonValue::parse(param_json2);
    ASSERT_TRUE(json2.ok());
    json_column->append(&*json2);

    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.derived(columns);
    std::vector<std::string> path = jf.flat_paths();
    std::vector<LogicalType> type = jf.flat_types();

    EXPECT_EQ(param_has_remain, jf.has_remain_json());
    EXPECT_EQ(param_flat_path, path);
    EXPECT_EQ(param_flat_type, type);
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(JsonPathDeriverCases, JsonPathDeriverTest,
    ::testing::Values(
        // NORMAL
        std::make_tuple(R"( {"k1": 1, "k2": 2} )", R"( {"k1": 3, "k2": 4} )", false, std::vector<std::string> {"k1", "k2"}, std::vector<LogicalType> {TYPE_BIGINT, TYPE_BIGINT}),
        std::make_tuple(R"( {"k1": 1, "k2": 2} )", R"( {"k1": 3} )", true, std::vector<std::string> {"k1"}, std::vector<LogicalType> {TYPE_BIGINT}),
        std::make_tuple(R"( {"k1": 1, "k2": 2} )", R"( {"k1": 3, "k3": 4} )", true, std::vector<std::string> {"k1"}, std::vector<LogicalType> {TYPE_BIGINT}),

        // EMPTY
        std::make_tuple(R"( {"k1": 1, "k2": {}} )", R"( {"k1": 3, "k2": {}} )", false, std::vector<std::string> {"k1", "k2"}, std::vector<LogicalType> {TYPE_BIGINT, TYPE_JSON}),
        std::make_tuple(R"( {"k1": 1, "k2": {}} )", R"( {"k1": 3, "k2": {"k3": 123}} )", true, std::vector<std::string> {"k1", "k2"}, std::vector<LogicalType> {TYPE_BIGINT, TYPE_JSON}),
        std::make_tuple(R"( {} )", R"( {"k1": 3} )", true, std::vector<std::string> {}, std::vector<LogicalType> {}),
        std::make_tuple(R"( {"": 123} )", R"( {"": 234} )", true, std::vector<std::string> {}, std::vector<LogicalType> {}),

        // DEEP
        std::make_tuple(R"( {"k2": {"j1": 1, "j2": 2}} )", R"( {"k2": {"j1": 3, "j2": 4}} )", false, std::vector<std::string> {"k2.j1", "k2.j2"}, std::vector<LogicalType> {TYPE_BIGINT, TYPE_BIGINT}),
        std::make_tuple(R"( {"k2": {"j1": 1, "j2": 2}} )", R"( {"k2": {"j1": 3, "j3": 4}} )", true, std::vector<std::string> {"k2.j1"}, std::vector<LogicalType> {TYPE_BIGINT}),
        std::make_tuple(R"( {"k2": {"j1": 1, "j2": 2}} )", R"( {"k2": {"j1": 3, "j2": {"p1": "abc"}}} )", true, std::vector<std::string> {"k2.j1", "k2.j2"}, std::vector<LogicalType> {TYPE_BIGINT, TYPE_JSON}),
        std::make_tuple(R"( {"k2": {"j1": 1, "j2": {"p1": [1,2,3,4]}}} )", R"( {"k2": {"j1": 3, "j2": {"p1": "abc"}}} )", false, std::vector<std::string> {"k2.j1", "k2.j2.p1"}, std::vector<LogicalType> {TYPE_BIGINT, TYPE_JSON})
));
// clang-format on

class JsonFlattenerTest : public testing::Test {
public:
    JsonFlattenerTest() = default;

    ~JsonFlattenerTest() override = default;

protected:
    void SetUp() override {
        config::enable_json_flat_complex_type = true;
        config::json_flat_sparsity_factor = 0.9; // Set to 0.9 to extract only paths that exist in all rows
    }

    void TearDown() override {
        config::enable_json_flat_complex_type = false;
        config::json_flat_sparsity_factor = 0.3;
        config::json_flat_null_factor = 0.3;
        config::json_flat_complex_type_factor = 0.3;
    }

    Columns test_json(const std::vector<std::string>& inputs, const std::vector<std::string>& paths,
                      const std::vector<LogicalType>& types, bool has_remain) {
        MutableColumnPtr input_mut = JsonColumn::create();
        JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
        for (const auto& json : inputs) {
            ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(json));
            json_input->append(&json_value);
        }

        ColumnPtr input = ColumnPtr(std::move(input_mut));

        JsonFlattener flattener(paths, types, has_remain);
        flattener.flatten(input.get());

        auto result = flattener.mutable_result();
        if (has_remain) {
            for (size_t i = 0; i < result.size() - 1; i++) {
                auto& c = result[i];
                EXPECT_TRUE(c->is_nullable());
                auto* nullable = down_cast<NullableColumn*>(c.get());
                EXPECT_EQ(input->size(), nullable->size());
            }
            EXPECT_FALSE(result.back()->is_nullable());
            EXPECT_EQ(input->size(), result.back()->size());
            EXPECT_EQ(paths.size() + 1, result.size());
        } else {
            for (auto& c : result) {
                EXPECT_TRUE(c->is_nullable());
                auto* nullable = down_cast<NullableColumn*>(c.get());
                EXPECT_EQ(input->size(), nullable->size());
            }
            EXPECT_EQ(paths.size(), result.size());
        }

        return ColumnHelper::to_columns(std::move(result));
    }

    Columns test_null_json(const std::vector<std::string>& inputs, const std::vector<std::string>& paths,
                           const std::vector<LogicalType>& types, bool has_remain) {
        MutableColumnPtr input_mut = JsonColumn::create();
        JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());

        ColumnPtr input = ColumnPtr(std::move(input_mut));

        auto nulls_mut = NullColumn::create();
        auto* nulls = down_cast<NullColumn*>(nulls_mut.get());
        for (const auto& json : inputs) {
            if (json == "NULL") {
                json_input->append_default();
                nulls->append(1);
            } else {
                ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(json));
                json_input->append(&json_value);
                nulls->append(0);
            }
        }

        auto nullable_input = NullableColumn::create(input, std::move(nulls_mut));
        JsonFlattener flattener(paths, types, has_remain);
        flattener.flatten(nullable_input.get());

        auto result = flattener.mutable_result();
        if (has_remain) {
            for (size_t i = 0; i < result.size() - 1; i++) {
                auto& c = result[i];
                EXPECT_TRUE(c->is_nullable());
                auto* nullable = down_cast<NullableColumn*>(c.get());
                EXPECT_EQ(input->size(), nullable->size());
            }
            EXPECT_FALSE(result.back()->is_nullable());
            EXPECT_EQ(input->size(), result.back()->size());
            EXPECT_EQ(paths.size() + 1, result.size());
        } else {
            for (auto& c : result) {
                EXPECT_TRUE(c->is_nullable());
                auto* nullable = down_cast<NullableColumn*>(c.get());
                EXPECT_EQ(input->size(), nullable->size());
            }
            EXPECT_EQ(paths.size(), result.size());
        }
        return ColumnHelper::to_columns(std::move(result));
    }
};

TEST_F(JsonFlattenerTest, testNormalJson) {
    std::vector<std::string> json = {R"( {"k1": 1, "k2": 2} )", R"( {"k1": 3, "k2": 4} )"};

    std::vector<std::string> paths = {"k1", "k2"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_BIGINT};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ("1", result[0]->debug_item(0));
    EXPECT_EQ("4", result[1]->debug_item(1));
}

TEST_F(JsonFlattenerTest, mergerDoesNotRetainReturnedColumn) {
    std::vector<std::string> paths = {"k1", "k2"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_BIGINT};
    auto flat_columns = test_json({R"({"k1": 1, "k2": 2})", R"({"k1": 3, "k2": 4})"}, paths, types, false);

    for (bool output_nullable : {false, true}) {
        JsonMerger merger(paths, types);
        merger.set_output_nullable(output_nullable);

        auto result = merger.merge(flat_columns);

        ASSERT_EQ(output_nullable, result->is_nullable());
        ASSERT_EQ(2, result->size());
        EXPECT_EQ(JsonValue::parse(R"({"k1": 1, "k2": 2})").value(), *result->get(0).get_json());
        EXPECT_EQ(JsonValue::parse(R"({"k1": 3, "k2": 4})").value(), *result->get(1).get_json());
        EXPECT_EQ(1, result->use_count());
    }
}

TEST_F(JsonFlattenerTest, testCastNormalJson) {
    std::vector<std::string> json = {R"( {"k1": 1, "k2": 2} )", R"( {"k1": 3, "k2": [1,2,3,4]} )"};

    std::vector<std::string> paths = {"k1", "k2"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_JSON};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ("1", result[0]->debug_item(0));
    EXPECT_EQ("[1, 2, 3, 4]", result[1]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testCastJson) {
    std::vector<std::string> json = {R"( {"k1": 1, "k2": 2} )", R"( {"k1": 3, "k2": [1,2,3,4]} )"};

    std::vector<std::string> paths = {"k1", "k2"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_BIGINT};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ("1", result[0]->debug_item(0));
    EXPECT_EQ("NULL", result[1]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testDeepJson) {
    std::vector<std::string> json = {R"( {"k1": 1, "k2": 2} )",
                                     R"( {"k1": {"c1": 123}, "k2": {"j1": "abc", "j2": 123}} )"};

    std::vector<std::string> paths = {"k1", "k2.j1"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_VARCHAR};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ("1", result[0]->debug_item(0));
    EXPECT_EQ("NULL", result[1]->debug_item(0));
    EXPECT_EQ("NULL", result[0]->debug_item(1));
    EXPECT_EQ("'abc'", result[1]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testDeepJson2) {
    std::vector<std::string> json = {R"( {"k1": 1, "k2": 2} )",
                                     R"( {"k1": {"c1": 123}, "k2": {"j1": "abc", "j2": 123}} )"};

    std::vector<std::string> paths = {"k1", "k2.j1", "k2.j2"};
    std::vector<LogicalType> types = {TYPE_JSON, TYPE_JSON, TYPE_BIGINT};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ("1", result[0]->debug_item(0));
    EXPECT_EQ(R"({"c1": 123})", result[0]->debug_item(1));
    EXPECT_EQ("NULL", result[1]->debug_item(0));
    EXPECT_EQ("\"abc\"", result[1]->debug_item(1));
    EXPECT_EQ("NULL", result[2]->debug_item(0));
    EXPECT_EQ("123", result[2]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testDeepJson3) {
    std::vector<std::string> json = {R"( {"k1": 1, "k2": 2} )",
                                     R"( {"k1": {"c1": 123}, "k2": {"j1": "abc", "j2": 123}} )"};

    std::vector<std::string> paths = {"k1", "k2.j1", "k2"};
    std::vector<LogicalType> types = {TYPE_JSON, TYPE_JSON, TYPE_JSON};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ("1", result[0]->debug_item(0));
    EXPECT_EQ(R"({"c1": 123})", result[0]->debug_item(1));
    EXPECT_EQ("NULL", result[1]->debug_item(0));
    EXPECT_EQ("\"abc\"", result[1]->debug_item(1));
    EXPECT_EQ("NULL", result[2]->debug_item(0));
    EXPECT_EQ("NULL", result[2]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testMiddleJson) {
    std::vector<std::string> json = {R"( {"k1": {"c1": {"d1":  123 }}, "k2": {"j1": "def", "j2": {"g1": [1,2,3]}}} )",
                                     R"( {"k1": {"c1": {"d1": "abc"}}, "k2": {"j1": "abc", "j2": {"g1": 123}}} )"};

    std::vector<std::string> paths = {"k1.c1", "k2.j2"};
    std::vector<LogicalType> types = {TYPE_JSON, TYPE_JSON};
    auto result = test_json(json, paths, types, false);
    EXPECT_EQ(R"({"d1": 123})", result[0]->debug_item(0));
    EXPECT_EQ(R"({"d1": "abc"})", result[0]->debug_item(1));
    EXPECT_EQ(R"({"g1": [1, 2, 3]})", result[1]->debug_item(0));
    EXPECT_EQ(R"({"g1": 123})", result[1]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testSortHitNums) {
    // clang-format off
    std::vector<std::string> jsons = {
    R"({"k1": 10, "k2": 20, "k3": 30, "k4": 40, "k5": 50, "k6": 60, "k7": 70, "k8": 80,  "k9": 90,  "a10": 100, "k11": 110, "h12": 120, "k13": 130, "g14": 140, "k15": 150, "z16": 160, "e17": 170, "c18": 180, "a19": 190, "b20": 200})",
    R"({"k2": 25, "k3": 35, "k4": 45, "k5": 55, "k6": 65, "k7": 75, "k8": 85,  "k9": 95,  "a10": 105, "k11": 115, "h12": 125, "k13": 135, "g14": 145, "k15": 155, "z16": 165, "e17": 175, "c18": 185, "a19": 195, "b20": 205})",
    R"({"k3": 32, "k4": 42, "k5": 52, "k6": 62, "k7": 72, "k8": 82,  "k9": 92,  "a10": 102, "k11": 112, "h12": 122, "k13": 132, "g14": 142, "k15": 152, "z16": 162, "e17": 172, "c18": 182, "a19": 192, "b20": 202})",
    R"({"k4": 48, "k5": 58, "k6": 68, "k7": 78, "k8": 88,  "k9": 98,  "a10": 108, "k11": 118, "h12": 128, "k13": 138, "g14": 148, "k15": 158, "z16": 168, "e17": 178, "c18": 188, "a19": 198, "b20": 208})",
    R"({"k5": 54, "k6": 64, "k7": 74, "k8": 84,  "k9": 94,  "a10": 104, "k11": 114, "h12": 124, "k13": 134, "g14": 144, "k15": 154, "z16": 164, "e17": 174, "c18": 184, "a19": 194, "b20": 204})",
    R"({"k6": 66, "k7": 76, "k8": 86,  "k9": 96,  "a10": 106, "k11": 116, "h12": 126, "k13": 136, "g14": 146, "k15": 156, "z16": 166, "e17": 176, "c18": 186, "a19": 196, "b20": 206})",
    R"({"k7": 79, "k8": 89,  "k9": 99,  "a10": 109, "k11": 119, "h12": 129, "k13": 139, "g14": 149, "k15": 159, "z16": 169, "e17": 179, "c18": 189, "a19": 199, "b20": 209})",
    R"({"k8": 81,  "k9": 91,  "a10": 101, "k11": 111, "h12": 121, "k13": 131, "g14": 141, "k15": 151, "z16": 161, "e17": 171, "c18": 181, "a19": 191, "b20": 201})",
    R"({"k9": 93,  "a10": 103, "k11": 113, "h12": 123, "k13": 133, "g14": 143, "k15": 153, "z16": 163, "e17": 173, "c18": 183, "a19": 193, "b20": 203})",
    R"({"a10": 107, "k11": 117, "h12": 127, "k13": 137, "g14": 147, "k15": 157, "z16": 167, "e17": 177, "c18": 187, "a19": 197, "b20": 207})",
   R"({"k11": 130, "h12": 140, "k13": 150, "g14": 160, "k15": 170, "z16": 180, "e17": 190, "c18": 200, "a19": 210, "b20": 220})",
   R"({"h12": 145, "k13": 155, "g14": 165, "k15": 175, "z16": 185, "e17": 195, "c18": 205, "a19": 215, "b20": 225})",
   R"({"k13": 152, "g14": 162, "k15": 172, "z16": 182, "e17": 192, "c18": 202, "a19": 212, "b20": 222})",
   R"({"g14": 168, "k15": 178, "z16": 188, "e17": 198, "c18": 208, "a19": 218, "b20": 228})",
   R"({"k15": 174, "z16": 184, "e17": 194, "c18": 204, "a19": 214, "b20": 224})",
   R"({"z16": 186, "e17": 196, "c18": 206, "a19": 216, "b20": 226})",
   R"({"e17": 199, "c18": 209, "a19": 219, "b20": 229})",
   R"({"c18": 201, "a19": 211, "b20": 221})",
   R"({"a19": 213, "b20": 223})",
   R"({"b20": 227})"
    };
    // clang-format on

    MutableColumnPtr input_mut = JsonColumn::create();
    JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
    for (const auto& json : jsons) {
        ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(json));
        json_input->append(&json_value);
    }

    ColumnPtr input = ColumnPtr(std::move(input_mut));

    {
        config::json_flat_sparsity_factor = 0.3;
        JsonPathDeriver jf;
        jf.set_generate_filter(true);
        jf.derived({json_input});

        auto& result = jf.flat_paths();
        std::vector<std::string> paths = {"a10", "a19", "b20", "c18", "e17", "g14", "h12", "k11",
                                          "k13", "k15", "k6",  "k7",  "k8",  "k9",  "z16"};
        EXPECT_EQ(true, jf.has_remain_json());
        EXPECT_EQ(paths, result);
        ASSERT_TRUE(nullptr != jf.remain_fitler());
        EXPECT_FALSE(jf.remain_fitler()->test_bytes("b20", 3));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("k5", 2));
    }

    {
        config::json_flat_sparsity_factor = 0.4;
        JsonPathDeriver jf;
        jf.set_generate_filter(true);
        jf.derived({json_input});

        auto& result = jf.flat_paths();
        std::vector<std::string> paths = {"a10", "a19", "b20", "c18", "e17", "g14", "h12",
                                          "k11", "k13", "k15", "k8",  "k9",  "z16"};
        EXPECT_EQ(true, jf.has_remain_json());
        EXPECT_EQ(paths, result);
        ASSERT_TRUE(nullptr != jf.remain_fitler());
        EXPECT_FALSE(jf.remain_fitler()->test_bytes("b20", 3));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("k5", 2));
    }

    {
        config::json_flat_sparsity_factor = 0.8;
        JsonPathDeriver jf;
        jf.set_generate_filter(true);
        jf.derived({json_input});

        auto& result = jf.flat_paths();
        std::vector<std::string> paths = {"a19", "b20", "c18", "e17", "z16"};
        EXPECT_EQ(true, jf.has_remain_json());
        EXPECT_EQ(paths, result);
        ASSERT_TRUE(nullptr != jf.remain_fitler());
        EXPECT_FALSE(jf.remain_fitler()->test_bytes("b20", 3));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("k9", 2));
    }

    {
        config::json_flat_sparsity_factor = 0;
        JsonPathDeriver jf;
        jf.set_generate_filter(true);
        jf.derived({json_input});

        auto& result = jf.flat_paths();
        std::vector<std::string> paths = {"a10", "a19", "b20", "c18", "e17", "g14", "h12", "k1", "k11", "k13",
                                          "k15", "k2",  "k3",  "k4",  "k5",  "k6",  "k7",  "k8", "k9",  "z16"};
        EXPECT_EQ(false, jf.has_remain_json());
        EXPECT_EQ(paths, result);
        ASSERT_FALSE(nullptr != jf.remain_fitler());
    }
}

TEST_F(JsonFlattenerTest, testRemainFilter) {
    // clang-format off
    std::vector<std::string> jsons = {
    R"({"K1": 123, "K2": "some", "K3": {"f1": "valu1", "n2": 456},              "K4": [true, "abc", 789],     "K5": {"nf": {"s1": "text", "subfield2": 123, "subfield3": ["a", "b", "c"]}}})",
    R"({"K1": 456, "K2": "anor", "K3": {"f1": "valu3", "n4": 789},              "K4": [false, "def", 101112], "K6": {"nf": {"s1": 789, "subfield2": "text", "subfield3": [1, 2, 3]}}})",
    R"({"K1": 789, "K2": "yete", "K3": {"f1": 1011122, "n6": "nested_value6"},  "K4": [true, "xyz", 131415],  "K7": {"nf": {"s1": "text", "subfield2": ["x", "y", "z"], "subfield3": 456}}})",
    R"({"K1": 101, "K2": "onee", "K3": {"f1": "valu7", "n8": ["a", "b", "c"]},  "K4": [false, "uvw", 789],    "K8": {"nf": {"s1": 101112, "subfield2": "text", "subfield3": 123}}})",
    R"({"K1": 131, "K2": "fine", "K3": {"f1": 7892342, "n1": "nested_value10"}, "K4": [true, "pqr", 456],     "K9": {"nf": {"s1": ["p", "q", "r"], "subfield2": 789, "subfield3": "text"}}})",
    };
    // clang-format on

    MutableColumnPtr input_mut = JsonColumn::create();
    JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
    for (const auto& json : jsons) {
        ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(json));
        json_input->append(&json_value);
    }

    ColumnPtr input = ColumnPtr(std::move(input_mut));

    {
        config::json_flat_sparsity_factor = 0.3;
        JsonPathDeriver jf;
        jf.set_generate_filter(true);
        jf.derived({json_input});

        auto& result = jf.flat_paths();
        std::vector<std::string> paths = {"K1", "K2", "K3.f1", "K4"};
        EXPECT_EQ(true, jf.has_remain_json());
        EXPECT_EQ(paths, result);
        ASSERT_TRUE(nullptr != jf.remain_fitler());
        for (const auto& pp : paths) {
            EXPECT_FALSE(jf.remain_fitler()->test_bytes(pp.data(), pp.size()));
        }
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("K5", 2));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("n2", 2));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("K3", 2));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("K9", 2));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("K6", 2));
        EXPECT_TRUE(jf.remain_fitler()->test_bytes("subfield2", 9));
    }
}

TEST_F(JsonFlattenerTest, testPointJson) {
    // clang-format off
    std::vector<std::string> jsons = {
    R"( {"k1.k2.k3.k4": 1, "k2": 2} )",
    R"( {"k1.k2.k3.k4": 3, "k2": 4} )"
    };
    // clang-format on

    MutableColumnPtr input_mut = JsonColumn::create();
    JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
    for (const auto& json : jsons) {
        ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(json));
        json_input->append(&json_value);
    }
    ColumnPtr input = ColumnPtr(std::move(input_mut));
    JsonPathDeriver jf;
    jf.derived({json_input});

    auto& result = jf.flat_paths();
    std::vector<std::string> paths = {"k2"};
    EXPECT_EQ(true, jf.has_remain_json());
    EXPECT_EQ(paths, result);

    std::vector<LogicalType> types = {TYPE_BIGINT};
    auto result_col = test_json(jsons, paths, types, false);
    EXPECT_EQ("2", result_col[0]->debug_item(0));
    EXPECT_EQ("4", result_col[0]->debug_item(1));
}

TEST_F(JsonFlattenerTest, testClean) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = JsonColumn::create();
    for (int k = 0; k < 5; k++) {
        vpack::Builder builder;
        builder.openObject(true);
        builder.add("fixkey", vpack::Value("fixvalue" + std::to_string(k)));
        for (int j = 0; j < 500; j++) {
            builder.add("key" + std::to_string(k * j), vpack::Value("value" + std::to_string(k * j)));
        }
        builder.close();

        JsonValue jv;
        jv.assign(builder);
        json_column->append(&jv);
    }

    std::vector<const Column*> columns{json_column.get()};
    {
        config::vector_chunk_size = 1;
        JsonPathDeriver jf;
        jf.derived(columns);
        jf.set_generate_filter(true);
        config::vector_chunk_size = 4096;
        EXPECT_EQ(true, jf.has_remain_json());
        EXPECT_EQ(std::vector<std::string>{"fixkey"}, jf.flat_paths());
        EXPECT_EQ(std::vector<LogicalType>{TYPE_VARCHAR}, jf.flat_types());
        EXPECT_EQ(nullptr, jf.remain_fitler());
    }
}

// Key names that are data (ids, timestamps) give every row new paths, none of which can ever reach
// the sparsity threshold. The derivation trie must stay bounded regardless, the common key must still
// be extracted, and everything else must survive flattening in the remain column.
TEST_F(JsonFlattenerTest, testPathTreeBoundedForDataNamedKeys) {
    config::json_flat_sparsity_factor = 0.3;
    constexpr int kRows = 20000;
    constexpr int kUniqueKeysPerRow = 8;
    auto json_column = JsonColumn::create();
    for (int r = 0; r < kRows; r++) {
        vpack::Builder builder;
        builder.openObject(true);
        builder.add("fix", vpack::Value(r));
        for (int j = 0; j < kUniqueKeysPerRow; j++) {
            builder.add("u" + std::to_string(r) + "_" + std::to_string(j), vpack::Value(j));
        }
        builder.close();
        JsonValue jv;
        jv.assign(builder);
        json_column->append(&jv);
    }

    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.set_generate_filter(true);
    jf.derived(columns);

    EXPECT_LE(jf._num_nodes, jf._max_nodes);
    EXPECT_LT(jf._max_nodes, static_cast<size_t>(kRows) * kUniqueKeysPerRow);
    EXPECT_TRUE(jf.has_remain_json());
    EXPECT_EQ(std::vector<std::string>{"fix"}, jf.flat_paths());
    EXPECT_EQ(std::vector<LogicalType>{TYPE_BIGINT}, jf.flat_types());
    // Far more remain keys than a filter may hold: no filter, so readers always read the remain.
    EXPECT_EQ(nullptr, jf.remain_fitler());

    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(json_column.get());
    auto flat = flattener.mutable_result();
    ASSERT_EQ(2, flat.size());
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    Columns flat_columns;
    for (auto& c : flat) {
        flat_columns.emplace_back(std::move(c));
    }
    auto merged = merger.merge(flat_columns);
    ASSERT_EQ(kRows, merged->size());
    for (int r : {0, 1, kRows / 2, kRows - 1}) {
        EXPECT_EQ(json_column->debug_item(r), merged->debug_item(r)) << "row " << r;
    }
}

// The bound holds within a row too: a single document can carry more paths than the whole trie may
// hold, and with only that row there is no later row at which a between-rows check would kick in.
TEST_F(JsonFlattenerTest, testPathTreeBoundedWithinASingleWideRow) {
    config::json_flat_sparsity_factor = 0.3;
    constexpr int kKeys = 10000;
    auto json_column = JsonColumn::create();
    {
        vpack::Builder builder;
        builder.openObject(true);
        builder.add("fix", vpack::Value(1));
        for (int j = 0; j < kKeys; j++) {
            builder.add("k" + std::to_string(j), vpack::Value(j));
        }
        builder.close();
        JsonValue jv;
        jv.assign(builder);
        json_column->append(&jv);
    }

    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.set_generate_filter(true);
    jf.derived(columns);

    ASSERT_LT(jf._max_nodes, static_cast<size_t>(kKeys));
    EXPECT_LE(jf._num_nodes, jf._max_nodes);
    EXPECT_TRUE(jf.has_remain_json());
    EXPECT_EQ(nullptr, jf.remain_fitler());

    // Whatever was left out of the trie survives flattening in the remain column.
    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(json_column.get());
    Columns flat_columns;
    for (auto& c : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(c));
    }
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    auto merged = merger.merge(flat_columns);
    ASSERT_EQ(1, merged->size());
    ASSIGN_OR_ABORT(auto original, json_column->get_object(0)->to_string());
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSIGN_OR_ABORT(auto roundtrip, down_cast<const JsonColumn*>(merged_json)->get_object(0)->to_string());
    // Key order may differ after the merge; compare as parsed documents.
    ASSIGN_OR_ABORT(auto a, JsonValue::parse(original));
    ASSIGN_OR_ABORT(auto b, JsonValue::parse(roundtrip));
    EXPECT_EQ(0, a.compare(b));
}

// The keys below an object the deriver prunes from the path tree go to the remain, so the remain filter must report
// them too: a reader probes it with the last component of the path it extracts and skips the remain on a miss. Both
// prunes are covered: a path too sparse to be flattened (checked every vector_chunk_size rows) and a singleton dropped
// when the tree reaches its node budget.
TEST_F(JsonFlattenerTest, testRemainFilterReportsKeysBelowAPrunedObject) {
    config::json_flat_sparsity_factor = 0.3;
    const int32_t saved_chunk_size = config::vector_chunk_size;
    DeferOp restore([&]() { config::vector_chunk_size = saved_chunk_size; });

    auto derive = [](const std::vector<std::string>& docs) {
        auto json_column = JsonColumn::create();
        for (const auto& doc : docs) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(doc));
            json_column->append(&jv);
        }
        auto jf = std::make_unique<JsonPathDeriver>();
        jf->set_generate_filter(true);
        std::vector<const Column*> columns{json_column.get()};
        jf->derived(columns);
        return jf;
    };

    {
        // Sparse: "s" is in 1 of 200 rows, and is pruned at the first check past the rows that could still reach 30%;
        // it never comes back, so only the prune can have reported its keys.
        config::vector_chunk_size = 16;
        std::vector<std::string> docs;
        for (int row = 0; row < 200; row++) {
            docs.emplace_back(row == 0 ? fmt::format(R"({{"id": {}, "s": {{"leaf1": 1, "leaf2": 2}}}})", row)
                                       : fmt::format(R"({{"id": {}}})", row));
        }
        auto jf = derive(docs);
        ASSERT_TRUE(jf->has_remain_json());
        ASSERT_NE(nullptr, jf->remain_fitler());
        for (const char* key : {"s", "leaf1", "leaf2"}) {
            EXPECT_TRUE(jf->remain_fitler()->test_bytes(key, strlen(key))) << key;
        }
    }
    {
        // Singleton: "single" is seen once, then two rows fill the node budget and the shrink drops it.
        config::vector_chunk_size = saved_chunk_size;
        std::string wide = R"({"0id": 0)";
        for (int i = 0; i < 80; i++) {
            wide += ", \"a" + std::to_string(i) + "\": {";
            for (int j = 0; j < 80; j++) {
                wide += (j ? ", " : "") + std::string("\"b") + std::to_string(j) + "\": " + std::to_string(j);
            }
            wide += "}";
        }
        wide += "}";
        auto jf = derive({R"({"0id": 0, "single": {"leafA": 1, "leafB": 2}})", wide, wide});
        ASSERT_TRUE(jf->has_remain_json());
        ASSERT_NE(nullptr, jf->remain_fitler());
        for (const char* key : {"single", "leafA", "leafB"}) {
            EXPECT_TRUE(jf->remain_fitler()->test_bytes(key, strlen(key))) << key;
        }
    }
}

// Flattens json_column with the layout jf derived for it and expects every row back exactly.
static void expect_flatten_round_trip(const JsonColumn& json_column, const JsonPathDeriver& jf) {
    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(&json_column);
    Columns flat_columns;
    for (auto& col : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(col));
    }
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    auto merged = merger.merge(flat_columns);
    const auto* merged_json = down_cast<const JsonColumn*>(ColumnHelper::get_data_column(merged.get()));
    ASSERT_EQ(json_column.size(), merged_json->size());
    for (size_t row = 0; row < json_column.size(); row++) {
        const auto* expected = json_column.get_object(row);
        const auto* got = merged_json->get_object(row);
        EXPECT_EQ(0, expected->compare(*got)) << "row " << row << ": expected " << expected->to_string_uncheck()
                                              << ", got " << got->to_string_uncheck();
    }
}

// A path dropped to keep the trie within its budget can show up again and reach the sparsity threshold. Its
// stats then start afresh: typed from the later values alone, the column cannot hold the earlier ones, and
// JsonFlattener writes those as NULL without keeping them in the remain.
TEST_F(JsonFlattenerTest, testDroppedPathComingBackKeepsEarlierValues) {
    config::json_flat_sparsity_factor = 0.3;
    // Half of the default 6400-node budget per wide row: the trie fills up at the end of the second row, and
    // shrinking it drops every path the first row alone had.
    constexpr int kNodesPerWideRow = 3200;
    auto wide_row = [](const std::string& head, int head_nodes, const std::string& prefix) {
        std::string json = "{" + head;
        for (int j = 0; j < kNodesPerWideRow - head_nodes; j++) {
            json += fmt::format(R"({}"{}{}": {})", head.empty() && j == 0 ? "" : ", ", prefix, j, j);
        }
        return json + "}";
    };
    struct Case {
        std::string first_row;
        std::string second_row;
        std::string later_rows;
        std::string path;
    };
    // clang-format off
    std::vector<Case> cases = {
        {wide_row(R"("t": "abc")", 1, "a"), wide_row("", 0, "b"), R"({"t": 1})", "t"},
        // The whole object is dropped: the path under it comes back with its parent.
        {wide_row(R"("o": {"t": "abc"})", 2, "a"), wide_row("", 0, "b"), R"({"o": {"t": 1}})", "o.t"},
        // Only the path under the object is dropped; the object itself stays.
        {wide_row(R"("o": {"t": "abc"})", 2, "a"), wide_row(R"("o": {})", 0, "b"), R"({"o": {"t": 1}})", "o.t"},
    };
    // clang-format on
    for (const auto& c : cases) {
        SCOPED_TRACE(c.path + " " + c.later_rows);
        auto json_column = JsonColumn::create();
        for (const auto& json : {c.first_row, c.second_row}) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
            json_column->append(&jv);
        }
        for (int r = 2; r < 10; r++) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(c.later_rows));
            json_column->append(&jv);
        }

        std::vector<const Column*> columns{json_column.get()};
        JsonPathDeriver jf;
        jf.derived(columns);
        ASSERT_EQ(std::vector<std::string>{c.path}, jf.flat_paths());
        // Any value fits JSON.
        EXPECT_EQ(std::vector<LogicalType>{TYPE_JSON}, jf.flat_types());
        EXPECT_TRUE(jf.has_remain_json());
        expect_flatten_round_trip(*json_column, jf);
    }
}

// Whatever the trie budget drops and brings back, every value must survive flattening. Rows carry enough keys
// named by data to fill the trie every few dozen rows; each shared key shows up once, stays away across at least
// one shrink, then keeps coming back with values of one type, while its first value may be of any type.
TEST_F(JsonFlattenerTest, testFlattenKeepsEveryValueUnderTheTrieBound) {
    config::json_flat_sparsity_factor = 0.3;
    constexpr int kRows = 400;
    constexpr int kDataKeysPerRow = 200;
    constexpr int kSharedKeys = 8;
    auto add_value = [](vpack::Builder* b, const std::string& key, int kind, std::mt19937* rng) {
        switch (kind) {
        case 0:
            b->add(key, vpack::Value(static_cast<int64_t>((*rng)() % 1000)));
            break;
        case 1:
            b->add(key, vpack::Value(static_cast<int64_t>((*rng)() % 1000000) << 40));
            break;
        case 2:
            b->add(key, vpack::Value(static_cast<double>((*rng)() % 1000) / 8));
            break;
        case 3:
            b->add(key, vpack::Value("s" + std::to_string((*rng)() % 100)));
            break;
        case 4:
            b->add(key, vpack::Value((*rng)() % 2 == 0));
            break;
        case 5:
            b->add(key, vpack::Value(vpack::ValueType::Null));
            break;
        case 6:
            b->add(key, vpack::Value(vpack::ValueType::Array));
            b->add(vpack::Value(static_cast<int64_t>((*rng)() % 10)));
            b->close();
            break;
        default:
            b->add(key, vpack::Value(vpack::ValueType::Object));
            b->add("x", vpack::Value(static_cast<int64_t>((*rng)() % 10)));
            b->close();
            break;
        }
    };
    constexpr int kKinds = 8;
    for (uint32_t seed = 1; seed <= 10; seed++) {
        SCOPED_TRACE("seed " + std::to_string(seed));
        std::mt19937 rng(seed);
        std::vector<int> first_row(kSharedKeys);
        std::vector<int> back_from(kSharedKeys);
        std::vector<int> first_kind(kSharedKeys);
        std::vector<int> later_kind(kSharedKeys);
        for (int k = 0; k < kSharedKeys; k++) {
            first_row[k] = static_cast<int>(rng() % 100);
            back_from[k] = first_row[k] + 40 + static_cast<int>(rng() % 60);
            first_kind[k] = static_cast<int>(rng() % kKinds);
            later_kind[k] = static_cast<int>(rng() % 5); // a scalar type the path may be flattened as
        }
        auto json_column = JsonColumn::create();
        for (int r = 0; r < kRows; r++) {
            vpack::Builder builder;
            builder.openObject(true);
            for (int k = 0; k < kSharedKeys; k++) {
                const std::string key = "k" + std::to_string(k);
                if (r == first_row[k]) {
                    add_value(&builder, key, first_kind[k], &rng);
                } else if (r >= back_from[k] && rng() % 10 != 0) {
                    add_value(&builder, key, later_kind[k], &rng);
                }
            }
            for (int j = 0; j < kDataKeysPerRow; j++) {
                builder.add("u" + std::to_string(r) + "_" + std::to_string(j), vpack::Value(j));
            }
            builder.close();
            JsonValue jv;
            jv.assign(builder);
            json_column->append(&jv);
        }

        std::vector<const Column*> columns{json_column.get()};
        JsonPathDeriver jf;
        jf.derived(columns);
        EXPECT_LE(jf._num_nodes, jf._max_nodes);
        EXPECT_FALSE(jf.flat_paths().empty());
        expect_flatten_round_trip(*json_column, jf);
    }
}

<<<<<<< HEAD
=======
// The keys below an object the deriver prunes from the path tree go to the remain, so the remain filter must report
// them too: a reader probes it with the last component of the path it extracts and skips the remain on a miss. Both
// prunes are covered: a path too sparse to be flattened (checked every vector_chunk_size rows) and a singleton dropped
// when the tree reaches its node budget.
TEST_F(JsonFlattenerTest, testRemainFilterReportsKeysBelowAPrunedObject) {
    config::json_flat_sparsity_factor = 0.3;
    const int32_t saved_chunk_size = config::vector_chunk_size;
    DeferOp restore([&]() { config::vector_chunk_size = saved_chunk_size; });

    auto derive = [](const std::vector<std::string>& docs) {
        auto json_column = JsonColumn::create();
        for (const auto& doc : docs) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(doc));
            json_column->append(&jv);
        }
        auto jf = std::make_unique<JsonPathDeriver>();
        jf->set_generate_filter(true);
        std::vector<const Column*> columns{json_column.get()};
        jf->derived(columns);
        return jf;
    };

    {
        // Sparse: "s" is in 1 of 200 rows, and is pruned at the first check past the rows that could still reach 30%;
        // it never comes back, so only the prune can have reported its keys.
        config::vector_chunk_size = 16;
        std::vector<std::string> docs;
        for (int row = 0; row < 200; row++) {
            docs.emplace_back(row == 0 ? fmt::format(R"({{"id": {}, "s": {{"leaf1": 1, "leaf2": 2}}}})", row)
                                       : fmt::format(R"({{"id": {}}})", row));
        }
        auto jf = derive(docs);
        ASSERT_TRUE(jf->has_remain_json());
        ASSERT_NE(nullptr, jf->remain_fitler());
        for (const char* key : {"s", "leaf1", "leaf2"}) {
            EXPECT_TRUE(jf->remain_fitler()->test_bytes(key, strlen(key))) << key;
        }
    }
    {
        // Singleton: "single" is seen once, then two rows fill the node budget and the shrink drops it.
        config::vector_chunk_size = saved_chunk_size;
        std::string wide = R"({"0id": 0)";
        for (int i = 0; i < 80; i++) {
            wide += ", \"a" + std::to_string(i) + "\": {";
            for (int j = 0; j < 80; j++) {
                wide += (j ? ", " : "") + std::string("\"b") + std::to_string(j) + "\": " + std::to_string(j);
            }
            wide += "}";
        }
        wide += "}";
        auto jf = derive({R"({"0id": 0, "single": {"leafA": 1, "leafB": 2}})", wide, wide});
        ASSERT_TRUE(jf->has_remain_json());
        ASSERT_NE(nullptr, jf->remain_fitler());
        for (const char* key : {"single", "leafA", "leafB"}) {
            EXPECT_TRUE(jf->remain_fitler()->test_bytes(key, strlen(key))) << key;
        }
    }
}

TEST_F(JsonFlattenerTest, testRemainFilterReportsKeysNestedUnderASkippedKey) {
    config::json_flat_sparsity_factor = 0.3;
    // Two rows fill the trie with paths seen twice (so shrinking cannot free them) using few distinct names,
    // which keeps the remain filter under its key cap. Every later row then carries "x", which no longer
    // fits in the trie and goes to the remain column whole.
    std::string wide = R"({"0id": 0)";
    for (int i = 0; i < 80; i++) {
        wide += ", \"a" + std::to_string(i) + "\": {";
        for (int j = 0; j < 80; j++) {
            wide += (j ? ", " : "") + std::string("\"b") + std::to_string(j) + "\": " + std::to_string(j);
        }
        wide += "}";
    }
    wide += "}";
    auto json_column = JsonColumn::create();
    for (int row = 0; row < 200; row++) {
        std::string json;
        if (row < 2) {
            json = wide;
        } else {
            json = R"({"0id": )" + std::to_string(row) + R"(, "x": {)";
            for (int k = 0; k < 20; k++) {
                json += (k ? ", " : "") + std::string("\"leaf") + std::to_string(k) + "\": " + std::to_string(row);
            }
            json += "}}";
        }
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
        json_column->append(&jv);
    }

    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.set_generate_filter(true);
    jf.derived(columns);

    ASSERT_TRUE(jf._path_tree_full);
    ASSERT_TRUE(jf.has_remain_json());
    ASSERT_NE(jf.flat_paths().end(), std::find(jf.flat_paths().begin(), jf.flat_paths().end(), "0id"));
    ASSERT_TRUE(nullptr != jf.remain_fitler());
    // A reader probes the filter with the last component of the path it extracts (x.leafN -> "leafN") and
    // returns NULL without reading the remain column on a miss. A bloom filter has no false negatives, so
    // every key under "x" must test positive.
    EXPECT_TRUE(jf.remain_fitler()->test_bytes("x", 1));
    for (int k = 0; k < 20; k++) {
        std::string leaf = "leaf" + std::to_string(k);
        EXPECT_TRUE(jf.remain_fitler()->test_bytes(leaf.data(), leaf.size())) << leaf;
    }

    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(json_column.get());
    Columns flat_columns;
    for (auto& c : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(c));
    }
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    auto merged = merger.merge(flat_columns);
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSERT_EQ(json_column->size(), merged_json->size());
    for (size_t row = 0; row < json_column->size(); row++) {
        EXPECT_EQ(0, json_column->get_object(row)->compare(*down_cast<const JsonColumn*>(merged_json)->get_object(row)))
                << row;
    }
}

// A path is flattened to a numeric type only if that type holds every value exactly; otherwise it is flattened
// as JSON. Integers past 2^53 next to doubles, and negative integers next to integers past INT64_MAX, would
// otherwise read back as different numbers.
TEST_F(JsonFlattenerTest, testNumericPathTypeKeepsValuesExact) {
    config::json_flat_sparsity_factor = 0.3;
    struct Case {
        std::vector<std::string> jsons;
        LogicalType expected_type;
    };
    // clang-format off
    std::vector<Case> cases = {
        {{R"({"a": 1234567890123456789})", R"({"a": 1.5})"}, TYPE_JSON},
        {{R"({"a": -1234567890123456789})", R"({"a": 1.5})"}, TYPE_JSON},
        {{R"({"a": -3})", R"({"a": 18446744073709551615})"}, TYPE_JSON},
        {{R"({"a": -1234567890123})", R"({"a": 18446744073709551615})"}, TYPE_JSON},
        // Exact as before.
        {{R"({"a": 9007199254740992})", R"({"a": 1.5})"}, TYPE_DOUBLE},
        {{R"({"a": 1})", R"({"a": 1.5})"}, TYPE_DOUBLE},
        {{R"({"a": -3})", R"({"a": 9223372036854775807})"}, TYPE_BIGINT},
        {{R"({"a": 5})", R"({"a": 18446744073709551615})"}, TYPE_LARGEINT},
        {{R"({"a": 1.5})", R"({"a": 1e300})"}, TYPE_DOUBLE},
    };
    // clang-format on
    for (const auto& c : cases) {
        SCOPED_TRACE(c.jsons[0] + " " + c.jsons[1]);
        auto json_column = JsonColumn::create();
        for (const auto& json : c.jsons) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
            json_column->append(&jv);
        }
        std::vector<const Column*> columns{json_column.get()};
        JsonPathDeriver jf;
        jf.derived(columns);
        ASSERT_EQ(std::vector<std::string>{"a"}, jf.flat_paths());
        EXPECT_EQ(c.expected_type, jf.flat_types()[0]);

        JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
        flattener.flatten(json_column.get());
        Columns flat_columns;
        for (auto& col : flattener.mutable_result()) {
            flat_columns.emplace_back(std::move(col));
        }
        JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
        auto merged = merger.merge(flat_columns);
        const auto* merged_json = merged->is_nullable()
                                          ? down_cast<const NullableColumn*>(merged.get())->data_column().get()
                                          : merged.get();
        ASSERT_EQ(json_column->size(), merged_json->size());
        for (size_t row = 0; row < json_column->size(); row++) {
            const auto* got = down_cast<const JsonColumn*>(merged_json)->get_object(row);
            EXPECT_EQ(0, json_column->get_object(row)->compare(*got))
                    << "row " << row << ": " << got->to_string_uncheck();
        }
    }
}

// Stored JSON keeps repeated keys. Each row must still add one value to every column: the value a read of the
// whole JSON finds, with or without a remain, and with a remain the rebuilt JSON is the stored one.
TEST_F(JsonFlattenerTest, testRepeatedKeysFlattenOneValuePerRow) {
    std::vector<std::string> inputs = {
            R"({"a": 1, "b": 10, "c": 100, "x": {"y": 1, "z": 2}})",
            R"({"a": 2, "a": 22, "b": 20, "c": 200})",
            R"({"a": 3, "a": 33})",
            R"({"x": {"y": 5}, "x": {"z": 6}, "a": 4})",
            R"({"x": {"y": 7, "y": 8, "z": 9}})",
            R"({"a": 5, "b": 50, "c": 500})",
    };
    std::vector<std::string> paths = {"a", "b", "c", "x.y", "x.z"};
    std::vector<LogicalType> types(paths.size(), TYPE_BIGINT);

    for (bool has_remain : {false, true}) {
        auto result = test_json(inputs, paths, types, has_remain);
        for (size_t row = 0; row < inputs.size(); row++) {
            ASSIGN_OR_ABORT(auto json, JsonValue::parse(inputs[row]));
            auto doc = json.to_vslice();
            for (size_t k = 0; k < paths.size(); k++) {
                auto v = doc;
                for (auto key : {paths[k].substr(0, 1), paths[k].size() > 2 ? paths[k].substr(2) : std::string()}) {
                    if (key.empty()) {
                        break;
                    }
                    v = v.isObject() ? v.get(key) : vpack::Slice::noneSlice();
                }
                std::string expected = v.isNone() ? "NULL" : std::to_string(v.getNumber<int64_t>());
                EXPECT_EQ(expected, result[k]->debug_item(row))
                        << "remain=" << has_remain << " row=" << row << " path=" << paths[k];
            }
        }
        if (has_remain) {
            JsonMerger merger(paths, types, true);
            auto merged = merger.merge(result);
            ASSERT_EQ(inputs.size(), merged->size());
            // Row 3 repeats an object whose copies hold different keys: rebuilding it may add a looked-up value
            // to the other copy, so it is not compared here.
            for (size_t row : {1, 2, 4}) {
                ASSIGN_OR_ABORT(auto json, JsonValue::parse(inputs[row]));
                EXPECT_EQ(json.to_string_uncheck(), merged->debug_item(row)) << "row " << row;
            }
        }
    }
}

// Before numeric paths were kept exact, the deriver met negative integers with integers past INT64_MAX at
// LARGEINT, so existing segments may hold negative LARGEINT values. Rebuilding them as JSON -- whole-JSON reads
// (JsonMerger) and the conversion to a JSON sub-column (HyperJsonTransformer) -- must keep them negative.
TEST_F(JsonFlattenerTest, testLegacyNegativeLargeintSubColumnKeepsSign) {
    const std::vector<int128_t> values = {-2, std::numeric_limits<int64_t>::min(), 5,
                                          static_cast<int128_t>(std::numeric_limits<uint64_t>::max())};
    const std::vector<std::string> expected = {"-2", "-9223372036854775808", "5", "18446744073709551615"};
    auto data = Int128Column::create();
    for (auto v : values) {
        data->append(v);
    }
    ColumnPtr largeint = NullableColumn::create(std::move(data), NullColumn::create(values.size(), 0));

    JsonMerger merger({"a"}, {TYPE_LARGEINT}, false);
    auto merged = merger.merge({largeint});
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSERT_EQ(values.size(), merged_json->size());
    for (size_t row = 0; row < values.size(); row++) {
        EXPECT_EQ(R"({"a": )" + expected[row] + "}",
                  down_cast<const JsonColumn*>(merged_json)->get_object(row)->to_string_uncheck())
                << "row " << row;
    }

    HyperJsonTransformer transformer({"a"}, {TYPE_JSON}, false);
    transformer.init_compaction_task({"a"}, {TYPE_LARGEINT}, false);
    ASSERT_OK(transformer.trans({largeint}));
    auto result = transformer.mutable_result();
    ASSERT_EQ(1, result.size());
    const auto* json_values =
            down_cast<const JsonColumn*>(down_cast<NullableColumn*>(result[0].get())->data_column().get());
    ASSERT_EQ(values.size(), json_values->size());
    for (size_t row = 0; row < values.size(); row++) {
        // Compare the text: JsonValue::compare also tells apart the integer encodings (SmallInt, Int, UInt).
        EXPECT_EQ(expected[row], json_values->get_object(row)->to_string_uncheck()) << "row " << row;
    }
}

// A key repeated within one row cannot be flattened, an object no more than a leaf: its copies would share one set
// of sub-columns, and without a remain the copy a row did not pick was lost. The deriver keeps the subtree in the
// remain, which stores the document as it is.
TEST_F(JsonFlattenerTest, testDeriverKeepsRepeatedObjectInRemain) {
    config::json_flat_sparsity_factor = 0.3;
    std::vector<std::string> inputs;
    for (int i = 0; i < 20; i++) {
        inputs.emplace_back(fmt::format(R"({{"id": {}, "x": {{"y": {}, "z": {}}}}})", i, i, i * 2));
    }
    inputs.emplace_back(R"({"id": 20, "x": {"y": 5}, "x": {"z": 6}})");
    auto json_column = JsonColumn::create();
    for (const auto& json : inputs) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
        json_column->append(&jv);
    }
    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.derived(columns);
    EXPECT_EQ(std::vector<std::string>{"id"}, jf.flat_paths());
    EXPECT_TRUE(jf.has_remain_json());

    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(json_column.get());
    Columns flat_columns;
    for (auto& c : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(c));
    }
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    auto merged = merger.merge(flat_columns);
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSERT_EQ(inputs.size(), merged_json->size());
    for (size_t row = 0; row + 1 < inputs.size(); row++) {
        ASSIGN_OR_ABORT(auto want, JsonValue::parse(inputs[row]));
        const auto* got = down_cast<const JsonColumn*>(merged_json)->get_object(row);
        EXPECT_EQ(0, want.compare(*got)) << "row " << row << ": " << got->to_string_uncheck();
    }
    // The repeated object keeps both copies. JsonValue::compare does not handle repeated keys, so compare the text and
    // count the copies.
    const auto* repeated = down_cast<const JsonColumn*>(merged_json)->get_object(inputs.size() - 1);
    ASSIGN_OR_ABORT(auto want_repeated, JsonValue::parse(inputs.back()));
    EXPECT_EQ(want_repeated.to_string_uncheck(), repeated->to_string_uncheck());
    size_t copies = 0;
    for (vpack::ObjectIterator it(repeated->to_vslice(), true); it.valid(); it.next()) {
        copies += it.key().stringView() == "x";
    }
    EXPECT_EQ(2, copies) << repeated->to_string_uncheck();
}

// A compaction that moves a path out of the remain into a sub-column keeps every copy of a repeated key in the
// remain: the sub-column holds one value, and the rebuilt JSON must still be the stored one.
TEST_F(JsonFlattenerTest, testCompactionMovingRepeatedKeyOutOfRemainKeepsEveryCopy) {
    std::vector<std::string> inputs = {
            R"({"a": 1, "x": {"y": 5}, "x": {"z": "r"}})",
            R"({"a": 2, "x": {"y": 6}})",
            R"({"a": 3, "x": 7, "x": 8})",
            R"({"a": 4})",
            R"({"a": 5, "x": 9, "y": 1, "y": 2, "z": 3})",
            R"({"a": 6, "o": {"p": 1, "q": 3}, "o": {"p": 2}})",
            R"({"a": 7, "o": {"p": 4}})",
    };
    // Segment layout: "a" flattened, the other keys in the remain.
    auto src = test_json(inputs, {"a"}, {TYPE_BIGINT}, true);

    // Output layout: "x", "y", "z" and "o.p" flattened too.
    std::vector<std::string> paths = {"a", "o.p", "x", "y", "z"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_JSON, TYPE_JSON, TYPE_JSON, TYPE_JSON};
    HyperJsonTransformer transformer(paths, types, true);
    transformer.init_compaction_task({"a"}, {TYPE_BIGINT}, true);
    ASSERT_OK(transformer.trans(src));
    auto dst = ColumnHelper::to_columns(transformer.mutable_result());
    ASSERT_EQ(6, dst.size());

    for (size_t row = 0; row < inputs.size(); row++) {
        ASSIGN_OR_ABORT(auto json, JsonValue::parse(inputs[row]));
        for (size_t k = 1; k < paths.size(); k++) {
            auto v = json.to_vslice();
            for (std::string_view rest = paths[k]; !rest.empty();) {
                auto [key, next] = JsonFlatPath::split_path(rest);
                v = v.isObject() ? v.get(vpack::StringRef(key.data(), key.size())) : vpack::Slice::noneSlice();
                rest = next;
            }
            EXPECT_EQ(v.isNone() ? "NULL" : JsonValue(v).to_string_uncheck(), dst[k]->debug_item(row))
                    << "row " << row << " path " << paths[k];
        }
    }

    JsonMerger merger(paths, types, true);
    auto merged = merger.merge(dst);
    ASSERT_EQ(inputs.size(), merged->size());
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    for (size_t row = 0; row < inputs.size(); row++) {
        ASSIGN_OR_ABORT(auto want, JsonValue::parse(inputs[row]));
        const auto* got = down_cast<const JsonColumn*>(merged_json)->get_object(row);
        // Key order may differ after the merge, and JsonValue::compare does not tell repeated keys apart: compare
        // the keys and values in order of key.
        auto keys = [](const vpack::Slice& obj) {
            std::vector<std::string> kv;
            for (vpack::ObjectIterator it(obj, true); it.valid(); it.next()) {
                kv.emplace_back(it.key().copyString() + "=" + JsonValue(it.value()).to_string_uncheck());
            }
            std::stable_sort(kv.begin(), kv.end(), [](const auto& l, const auto& r) {
                return l.substr(0, l.find('=')) < r.substr(0, r.find('='));
            });
            return kv;
        };
        EXPECT_EQ(keys(want.to_vslice()), keys(got->to_vslice()))
                << "row " << row << ": want " << inputs[row] << ", got " << got->to_string_uncheck();
    }
}

// The deriver can stop before it reads a single document, on a rule of its own with a config knob
// behind it. What it hands back then is an empty path list -- the very same thing it hands back for
// a column of unstructured documents, which the writer is deliberately silent about. So the reason
// has to survive the call, or a column the user asked to flatten stays plain with nothing to see.
TEST_F(JsonFlattenerTest, testDeclinedReasonNullFactor) {
    ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(R"({"a": 1, "b": "x"})"));
    config::json_flat_null_factor = 0.3;

    // 4 NULL rows out of 10 is above the factor: nothing is extracted, and the reason must say so.
    {
        MutableColumnPtr input_mut = JsonColumn::create();
        JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
        ColumnPtr input = ColumnPtr(std::move(input_mut));
        auto nulls_mut = NullColumn::create();
        auto* nulls = down_cast<NullColumn*>(nulls_mut.get());
        for (int i = 0; i < 10; i++) {
            if (i < 4) {
                json_input->append_default();
                nulls->append(1);
            } else {
                json_input->append(&json_value);
                nulls->append(0);
            }
        }
        auto column = NullableColumn::create(input, std::move(nulls_mut));

        JsonPathDeriver jf;
        std::vector<const Column*> columns{column.get()};
        jf.derived(columns);

        EXPECT_TRUE(jf.flat_paths().empty());
        ASSERT_FALSE(jf.declined_reason().ok());
        std::string reason(jf.declined_reason().message());
        EXPECT_NE(std::string::npos, reason.find("json_flat_null_factor")) << reason;
        EXPECT_NE(std::string::npos, reason.find("4 of 10")) << reason;
    }

    // 2 NULL rows out of 10 is below the factor. Same documents, same shape: this is the control
    // that shows the NULL rows are what the assertion above is about.
    {
        MutableColumnPtr input_mut = JsonColumn::create();
        JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
        ColumnPtr input = ColumnPtr(std::move(input_mut));
        auto nulls_mut = NullColumn::create();
        auto* nulls = down_cast<NullColumn*>(nulls_mut.get());
        for (int i = 0; i < 10; i++) {
            if (i < 2) {
                json_input->append_default();
                nulls->append(1);
            } else {
                json_input->append(&json_value);
                nulls->append(0);
            }
        }
        auto column = NullableColumn::create(input, std::move(nulls_mut));

        JsonPathDeriver jf;
        std::vector<const Column*> columns{column.get()};
        jf.derived(columns);

        EXPECT_EQ((std::vector<std::string>{"a", "b"}), jf.flat_paths());
        EXPECT_TRUE(jf.declined_reason().ok()) << jf.declined_reason();
    }

    // Every row NULL is also above the factor, but there is genuinely nothing to flatten, so it
    // stays silent: an unpopulated JSON column must not report a reason on every flush.
    {
        MutableColumnPtr input_mut = JsonColumn::create();
        JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
        ColumnPtr input = ColumnPtr(std::move(input_mut));
        auto nulls_mut = NullColumn::create();
        auto* nulls = down_cast<NullColumn*>(nulls_mut.get());
        for (int i = 0; i < 10; i++) {
            json_input->append_default();
            nulls->append(1);
        }
        auto column = NullableColumn::create(input, std::move(nulls_mut));

        JsonPathDeriver jf;
        std::vector<const Column*> columns{column.get()};
        jf.derived(columns);

        EXPECT_TRUE(jf.flat_paths().empty());
        EXPECT_TRUE(jf.declined_reason().ok()) << jf.declined_reason();
    }
}

>>>>>>> a872ff8 ([BugFix] Report why a JSON column was not flattened instead of staying silent (#85363))
TEST_F(JsonFlattenerTest, testComplexJsonExtract) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = JsonColumn::create();

    // clang-format off
    std::vector<std::string> jsons = {
        R"({"K1": 123, "K2": "some", "K5": {"nf": {"s1": "text",            "subfield2": 123,               "subfield3": ["a", "b", "c"]}}})",
        R"({"K1": 456, "K2": "anor", "K5": {"nf": {"s1": 789,               "subfield2": ["x", "y", "z"],   "subfield3": 123}}})",
        R"({"K1": 789, "K2": "yete", "K5": {"nf": {"s1": "text",            "subfield2": ["x", "y", "z"],   "subfield3": 456}}})",
        R"({"K1": 101, "K2": "onee", "K5": {"nf": {"s1": 101112,            "subfield2": ["x", "y", "z"],   "subfield3": 123}}})",
        R"({"K1": 131, "K2": "fine", "K5": {"nf": {"s1": ["p", "q", "r"],   "subfield2": ["x", "y", "z"],   "subfield3": "text"}}})",
    };
    // clang-format on

    for (auto& str : jsons) {
        ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(str));
        json_column->append(&json_value);
    }
    std::vector<const Column*> columns{json_column.get()};

    {
        config::enable_json_flat_complex_type = true;
        JsonPathDeriver jf;
        jf.derived(columns);
        EXPECT_EQ(false, jf.has_remain_json());
        std::vector<std::string> ep_paths{"K1", "K2", "K5.nf.s1", "K5.nf.subfield2", "K5.nf.subfield3"};
        std::vector<LogicalType> ep_types{TYPE_BIGINT, TYPE_VARCHAR, TYPE_JSON, TYPE_JSON, TYPE_JSON};
        EXPECT_EQ(ep_paths, jf.flat_paths());
        EXPECT_EQ(ep_types, jf.flat_types());
    }
    {
        config::enable_json_flat_complex_type = false;
        config::json_flat_complex_type_factor = 0.7;
        JsonPathDeriver jf;
        jf.derived(columns);
        EXPECT_EQ(true, jf.has_remain_json());

        std::vector<std::string> ep_paths{"K1", "K2", "K5.nf.s1", "K5.nf.subfield3"};
        std::vector<LogicalType> ep_types{TYPE_BIGINT, TYPE_VARCHAR, TYPE_JSON, TYPE_JSON};
        EXPECT_EQ(ep_paths, jf.flat_paths());
        EXPECT_EQ(ep_types, jf.flat_types());
    }
    {
        config::enable_json_flat_complex_type = false;
        config::json_flat_complex_type_factor = 0;
        JsonPathDeriver jf;
        jf.derived(columns);
        EXPECT_EQ(true, jf.has_remain_json());

        std::vector<std::string> ep_paths{"K1", "K2"};
        std::vector<LogicalType> ep_types{TYPE_BIGINT, TYPE_VARCHAR};
        EXPECT_EQ(ep_paths, jf.flat_paths());
        EXPECT_EQ(ep_types, jf.flat_types());
    }
}

TEST_F(JsonFlattenerTest, testComplexJsonExtract2) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto json_column = JsonColumn::create();

    // clang-format off
    std::vector<std::string> jsons = {
        R"({"Bool": false, "arr": [10, 20, 30]})",
    };
    // clang-format on

    for (auto& str : jsons) {
        ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(str));
        json_column->append(&json_value);
    }
    std::vector<const Column*> columns{json_column.get()};

    {
        config::enable_json_flat_complex_type = false;
        JsonPathDeriver jf;
        jf.derived(columns);
        EXPECT_EQ(true, jf.has_remain_json());
        std::vector<std::string> ep_paths{"Bool"};
        std::vector<LogicalType> ep_types{TYPE_JSON};
        EXPECT_EQ(ep_paths, jf.flat_paths());
        EXPECT_EQ(ep_types, jf.flat_types());
    }
}

class JsonBoolExtractionTest : public ::testing::TestWithParam<std::tuple<std::string, bool>> {
public:
    void SetUp() override { config::enable_json_flat_complex_type = true; }
    void TearDown() override { config::enable_json_flat_complex_type = false; }

    Columns test_json(const std::vector<std::string>& inputs, const std::vector<std::string>& paths,
                      const std::vector<LogicalType>& types, bool has_remain) {
        MutableColumnPtr input_mut = JsonColumn::create();
        JsonColumn* json_input = down_cast<JsonColumn*>(input_mut.get());
        for (const auto& json : inputs) {
            ASSIGN_OR_ABORT(auto json_value, JsonValue::parse(json));
            json_input->append(&json_value);
        }

        ColumnPtr input = ColumnPtr(std::move(input_mut));

        JsonFlattener flattener(paths, types, has_remain);
        flattener.flatten(input.get());
        return ColumnHelper::to_columns(flattener.mutable_result());
    }
};

TEST_P(JsonBoolExtractionTest, testExtractBoolNullColumnConsistency) {
    std::string json_input = std::get<0>(GetParam());
    bool expected_value = std::get<1>(GetParam());

    std::vector<std::string> inputs = {json_input};
    std::vector<std::string> paths = {"bool_field"};
    std::vector<LogicalType> types = {TYPE_BOOLEAN};

    auto result_columns = test_json(inputs, paths, types, false);
    ASSERT_EQ(1, result_columns.size());

    auto* result = down_cast<const NullableColumn*>(result_columns[0].get());
    result->check_or_die();
    ASSERT_EQ(1, result->size());

    auto* bool_column = down_cast<const BooleanColumn*>(result->data_column().get());
    EXPECT_EQ(expected_value, bool_column->get_data()[0]);

    auto* null_column = down_cast<const NullColumn*>(result->null_column().get());
    EXPECT_EQ(0, null_column->get_data()[0]) << "Null column should contain 0 for non-null values";
}

INSTANTIATE_TEST_SUITE_P(JsonBoolExtractionCases, JsonBoolExtractionTest,
                         ::testing::Values(std::make_tuple(R"({"bool_field": true})", true),
                                           std::make_tuple(R"({"bool_field": false})", false),
                                           std::make_tuple(R"({"bool_field": 42})", true),
                                           std::make_tuple(R"({"bool_field": 0})", false),
                                           std::make_tuple(R"({"bool_field": 1.5})", true),
                                           std::make_tuple(R"({"bool_field": 0.0})", false),
                                           std::make_tuple(R"({"bool_field": "true"})", true),
                                           std::make_tuple(R"({"bool_field": "false"})", false),
                                           std::make_tuple(R"({"bool_field": "1"})", true),
                                           std::make_tuple(R"({"bool_field": "0"})", false)));

TEST(JsonMergerTest, NonObjectRootDoesNotMatchParentPath) {
    const std::vector<std::string> values = {"null", "[]", "[1,2]", "1", "1.5", R"("text")", "true", "false"};
    for (const auto& path : {"o", "o.n", "\"o.x\""}) {
        auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto remain = JsonColumn::create();
        for (const auto& value : values) {
            leaf->append_nulls(1);
            auto wrapped = JsonValue::parse(R"({"value":)" + value + "}").value();
            remain->append(JsonValue(wrapped.to_vslice().get("value")));
        }
        JsonMerger merger({std::string(path) + ".v"}, {TYPE_BIGINT}, true);
        merger.set_root_path(path);
        merger.set_output_nullable(true);
        auto result = merger.merge({leaf, remain});
        ASSERT_EQ(values.size(), result->size());
        for (size_t i = 0; i < values.size(); ++i) {
            EXPECT_TRUE(result->is_null(i)) << path << ": " << values[i];
        }
    }
}

TEST(JsonMergerTest, WholeDocumentPreservesNonObjectRoots) {
    const std::vector<std::string> values = {"null", "[]", "[1,2]", "1", "1.5", R"("text")", "true", "false"};
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    for (const auto& value : values) {
        leaf->append_nulls(1);
        auto wrapped = JsonValue::parse(R"({"value":)" + value + "}").value();
        remain->append(JsonValue(wrapped.to_vslice().get("value")));
    }
    for (bool nullable : {false, true}) {
        JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
        merger.set_output_nullable(nullable);
        auto result = merger.merge({leaf, remain});
        ASSERT_EQ(values.size(), result->size());
        for (size_t i = 0; i < values.size(); ++i) {
            ASSERT_FALSE(result->is_null(i));
            EXPECT_EQ(*remain->get_object(i), *result->get(i).get_json());
        }
    }
}

TEST(JsonMergerTest, ParentObjectMergesFlatAndRemainingFields) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    leaf->append_datum(Datum(int64_t{10}));
    remain->append(JsonValue::parse(R"({"o":{"s":"x"},"other":1})").value());
    leaf->append_nulls(1);
    remain->append(JsonValue::parse(R"({"other":2})").value());
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_EQ(2, result->size());
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue::parse(R"({"v":10,"s":"x"})").value(), *result->get(0).get_json());
    EXPECT_TRUE(result->is_null(1));
}

TEST(JsonMergerTest, ParentPathPreservesRemainingValue) {
    const std::vector<std::string> values = {"{}",        "[]",   "[1,2]", R"([{"v":1},null])", "null", "123", "1.5",
                                             R"("text")", "true", "false", R"({"s":"x"})"};
    for (const auto& path : {"o", "o.n", "\"o.x\""}) {
        auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto other = NullableColumn::create(Int64Column::create(), NullColumn::create());
        auto remain = JsonColumn::create();
        for (const auto& value : values) {
            leaf->append_nulls(1);
            other->append_datum(Datum(int64_t{99}));
            std::string json;
            if (std::string_view(path) == "o.n") {
                json = R"({"o":{"n":)" + value + "}}";
            } else if (std::string_view(path) == "\"o.x\"") {
                json = R"({"o.x":)" + value + "}";
            } else {
                json = R"({"o":)" + value + "}";
            }
            remain->append(JsonValue::parse(json).value());
        }
        JsonMerger merger({std::string(path) + ".v", "other"}, {TYPE_BIGINT, TYPE_BIGINT}, true);
        merger.set_root_path(path);
        merger.set_output_nullable(true);
        auto result = merger.merge({leaf, other, remain});
        ASSERT_EQ(values.size(), result->size());
        for (size_t i = 0; i < values.size(); ++i) {
            SCOPED_TRACE(std::string(path) + ": " + values[i]);
            EXPECT_FALSE(result->is_null(i));
            if (!result->is_null(i)) {
                auto expected = JsonValue::parse(R"({"value":)" + values[i] + "}").value();
                EXPECT_EQ(JsonValue(expected.to_vslice().get("value")), *result->get(i).get_json());
            }
        }
    }
}

TEST(JsonMergerTest, ParentPathMergesValuesWithoutRemainingParent) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    leaf->append_datum(Datum(int64_t{10}));
    remain->append(JsonValue::parse(R"({"other":1})").value());
    leaf->append_nulls(1);
    remain->append(JsonValue::parse(R"({"other":2})").value());
    leaf->append_datum(Datum(int64_t{20}));
    remain->append(JsonValue::parse(R"({"o":{}})").value());
    leaf->append_datum(Datum(int64_t{30}));
    remain->append_default();
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_EQ(4, result->size());
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue::parse(R"({"v":10})").value(), *result->get(0).get_json());
    EXPECT_TRUE(result->is_null(1));
    ASSERT_FALSE(result->is_null(2));
    EXPECT_EQ(JsonValue::parse(R"({"v":20})").value(), *result->get(2).get_json());
    ASSERT_FALSE(result->is_null(3));
    EXPECT_EQ(JsonValue::parse(R"({"v":30})").value(), *result->get(3).get_json());
}

TEST(JsonMergerTest, ParentPathDoesNotCrossNonObjectPrefix) {
    const std::vector<std::string> values = {"[]", "[1,2]", "null", "123", R"("text")", "true", "{}"};
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    auto remain = JsonColumn::create();
    for (const auto& value : values) {
        leaf->append_nulls(1);
        remain->append(JsonValue::parse(R"({"o":)" + value + "}").value());
    }
    JsonMerger merger({"o.n.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o.n");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_EQ(values.size(), result->size());
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_TRUE(result->is_null(i)) << values[i];
    }
}

TEST(JsonMergerTest, ParentPathWithoutRemainPreservesMissingValues) {
    for (const auto& path : {"o", "o.n", "\"o.x\""}) {
        auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
        leaf->append_datum(Datum(int64_t{10}));
        leaf->append_nulls(1);
        JsonMerger merger({std::string(path) + ".v"}, {TYPE_BIGINT}, false);
        merger.set_root_path(path);
        merger.set_output_nullable(true);
        auto result = merger.merge({leaf});
        ASSERT_EQ(2, result->size());
        ASSERT_FALSE(result->is_null(0));
        EXPECT_EQ(JsonValue::parse(R"({"v":10})").value(), *result->get(0).get_json());
        EXPECT_TRUE(result->is_null(1));
    }
}

TEST(JsonMergerTest, ParentPathUsesSameRepeatedKeyAsWholeJson) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    leaf->append_nulls(1);
    auto remain = JsonColumn::create();
    auto json = JsonValue::parse(R"({"o":{"s":"x"},"o":{"s":"y"}})").value();
    remain->append(json);
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("o");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue(json.to_vslice().get("o")), *result->get(0).get_json());
}

TEST(JsonMergerTest, WholeDocumentPreservesNoneMarker) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    leaf->append_nulls(1);
    auto remain = JsonColumn::create();
    remain->append(JsonValue::from_none());
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_FALSE(result->is_null(0));
    EXPECT_TRUE(result->get(0).get_json()->is_none());
}

TEST(JsonMergerTest, EmptyRootPathPreservesWholeDocument) {
    auto leaf = NullableColumn::create(Int64Column::create(), NullColumn::create());
    leaf->append_datum(Datum(int64_t{10}));
    auto remain = JsonColumn::create();
    remain->append(JsonValue::parse(R"({"o":{"s":"x"},"other":[1,2]})").value());
    JsonMerger merger({"o.v"}, {TYPE_BIGINT}, true);
    merger.set_root_path("");
    merger.set_output_nullable(true);
    auto result = merger.merge({leaf, remain});
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(JsonValue::parse(R"({"o":{"v":10,"s":"x"},"other":[1,2]})").value(), *result->get(0).get_json());
}

// Stored JSON keeps repeated keys. Each row must still add one value to every column: the value a read of the
// whole JSON finds, with or without a remain, and with a remain the rebuilt JSON is the stored one.
TEST_F(JsonFlattenerTest, testRepeatedKeysFlattenOneValuePerRow) {
    std::vector<std::string> inputs = {
            R"({"a": 1, "b": 10, "c": 100, "x": {"y": 1, "z": 2}})",
            R"({"a": 2, "a": 22, "b": 20, "c": 200})",
            R"({"a": 3, "a": 33})",
            R"({"x": {"y": 5}, "x": {"z": 6}, "a": 4})",
            R"({"x": {"y": 7, "y": 8, "z": 9}})",
            R"({"a": 5, "b": 50, "c": 500})",
    };
    std::vector<std::string> paths = {"a", "b", "c", "x.y", "x.z"};
    std::vector<LogicalType> types(paths.size(), TYPE_BIGINT);

    for (bool has_remain : {false, true}) {
        auto result = test_json(inputs, paths, types, has_remain);
        for (size_t row = 0; row < inputs.size(); row++) {
            ASSIGN_OR_ABORT(auto json, JsonValue::parse(inputs[row]));
            auto doc = json.to_vslice();
            for (size_t k = 0; k < paths.size(); k++) {
                auto v = doc;
                for (auto key : {paths[k].substr(0, 1), paths[k].size() > 2 ? paths[k].substr(2) : std::string()}) {
                    if (key.empty()) {
                        break;
                    }
                    v = v.isObject() ? v.get(key) : vpack::Slice::noneSlice();
                }
                std::string expected = v.isNone() ? "NULL" : std::to_string(v.getNumber<int64_t>());
                EXPECT_EQ(expected, result[k]->debug_item(row))
                        << "remain=" << has_remain << " row=" << row << " path=" << paths[k];
            }
        }
        if (has_remain) {
            JsonMerger merger(paths, types, true);
            auto merged = merger.merge(result);
            ASSERT_EQ(inputs.size(), merged->size());
            // Row 3 repeats an object whose copies hold different keys: rebuilding it may add a looked-up value
            // to the other copy, so it is not compared here.
            for (size_t row : {1, 2, 4}) {
                ASSIGN_OR_ABORT(auto json, JsonValue::parse(inputs[row]));
                EXPECT_EQ(json.to_string_uncheck(), merged->debug_item(row)) << "row " << row;
            }
        }
    }
}

// A key repeated within one row cannot be flattened, an object no more than a leaf: its copies would share one set
// of sub-columns, and without a remain the copy a row did not pick was lost. The deriver keeps the subtree in the
// remain, which stores the document as it is.
TEST_F(JsonFlattenerTest, testDeriverKeepsRepeatedObjectInRemain) {
    config::json_flat_sparsity_factor = 0.3;
    std::vector<std::string> inputs;
    for (int i = 0; i < 20; i++) {
        inputs.emplace_back(fmt::format(R"({{"id": {}, "x": {{"y": {}, "z": {}}}}})", i, i, i * 2));
    }
    inputs.emplace_back(R"({"id": 20, "x": {"y": 5}, "x": {"z": 6}})");
    auto json_column = JsonColumn::create();
    for (const auto& json : inputs) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
        json_column->append(&jv);
    }
    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.derived(columns);
    EXPECT_EQ(std::vector<std::string>{"id"}, jf.flat_paths());
    EXPECT_TRUE(jf.has_remain_json());

    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(json_column.get());
    Columns flat_columns;
    for (auto& c : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(c));
    }
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    auto merged = merger.merge(flat_columns);
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSERT_EQ(inputs.size(), merged_json->size());
    for (size_t row = 0; row + 1 < inputs.size(); row++) {
        ASSIGN_OR_ABORT(auto want, JsonValue::parse(inputs[row]));
        const auto* got = down_cast<const JsonColumn*>(merged_json)->get_object(row);
        EXPECT_EQ(0, want.compare(*got)) << "row " << row << ": " << got->to_string_uncheck();
    }
    // The repeated object keeps both copies. JsonValue::compare does not handle repeated keys, so compare the text and
    // count the copies.
    const auto* repeated = down_cast<const JsonColumn*>(merged_json)->get_object(inputs.size() - 1);
    ASSIGN_OR_ABORT(auto want_repeated, JsonValue::parse(inputs.back()));
    EXPECT_EQ(want_repeated.to_string_uncheck(), repeated->to_string_uncheck());
    size_t copies = 0;
    for (vpack::ObjectIterator it(repeated->to_vslice(), true); it.valid(); it.next()) {
        copies += it.key().stringView() == "x";
    }
    EXPECT_EQ(2, copies) << repeated->to_string_uncheck();
}

// A compaction that moves a path out of the remain into a sub-column keeps every copy of a repeated key in the
// remain: the sub-column holds one value, and the rebuilt JSON must still be the stored one.
TEST_F(JsonFlattenerTest, testCompactionMovingRepeatedKeyOutOfRemainKeepsEveryCopy) {
    std::vector<std::string> inputs = {
            R"({"a": 1, "x": {"y": 5}, "x": {"z": "r"}})",
            R"({"a": 2, "x": {"y": 6}})",
            R"({"a": 3, "x": 7, "x": 8})",
            R"({"a": 4})",
            R"({"a": 5, "x": 9, "y": 1, "y": 2, "z": 3})",
            R"({"a": 6, "o": {"p": 1, "q": 3}, "o": {"p": 2}})",
            R"({"a": 7, "o": {"p": 4}})",
    };
    // Segment layout: "a" flattened, the other keys in the remain.
    auto src = test_json(inputs, {"a"}, {TYPE_BIGINT}, true);

    // Output layout: "x", "y", "z" and "o.p" flattened too.
    std::vector<std::string> paths = {"a", "o.p", "x", "y", "z"};
    std::vector<LogicalType> types = {TYPE_BIGINT, TYPE_JSON, TYPE_JSON, TYPE_JSON, TYPE_JSON};
    HyperJsonTransformer transformer(paths, types, true);
    transformer.init_compaction_task({"a"}, {TYPE_BIGINT}, true);
    ASSERT_OK(transformer.trans(src));
    auto dst = ColumnHelper::to_columns(transformer.mutable_result());
    ASSERT_EQ(6, dst.size());

    for (size_t row = 0; row < inputs.size(); row++) {
        ASSIGN_OR_ABORT(auto json, JsonValue::parse(inputs[row]));
        for (size_t k = 1; k < paths.size(); k++) {
            auto v = json.to_vslice();
            for (std::string_view rest = paths[k]; !rest.empty();) {
                auto [key, next] = JsonFlatPath::split_path(rest);
                v = v.isObject() ? v.get(vpack::StringRef(key.data(), key.size())) : vpack::Slice::noneSlice();
                rest = next;
            }
            EXPECT_EQ(v.isNone() ? "NULL" : JsonValue(v).to_string_uncheck(), dst[k]->debug_item(row))
                    << "row " << row << " path " << paths[k];
        }
    }

    JsonMerger merger(paths, types, true);
    auto merged = merger.merge(dst);
    ASSERT_EQ(inputs.size(), merged->size());
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    for (size_t row = 0; row < inputs.size(); row++) {
        ASSIGN_OR_ABORT(auto want, JsonValue::parse(inputs[row]));
        const auto* got = down_cast<const JsonColumn*>(merged_json)->get_object(row);
        // Key order may differ after the merge, and JsonValue::compare does not tell repeated keys apart: compare
        // the keys and values in order of key.
        auto keys = [](const vpack::Slice& obj) {
            std::vector<std::string> kv;
            for (vpack::ObjectIterator it(obj, true); it.valid(); it.next()) {
                kv.emplace_back(it.key().copyString() + "=" + JsonValue(it.value()).to_string_uncheck());
            }
            std::stable_sort(kv.begin(), kv.end(), [](const auto& l, const auto& r) {
                return l.substr(0, l.find('=')) < r.substr(0, r.find('='));
            });
            return kv;
        };
        EXPECT_EQ(keys(want.to_vslice()), keys(got->to_vslice()))
                << "row " << row << ": want " << inputs[row] << ", got " << got->to_string_uncheck();
    }
}

TEST_F(JsonFlattenerTest, testRemainFilterReportsKeysNestedUnderASkippedKey) {
    config::json_flat_sparsity_factor = 0.3;
    // Two rows fill the trie with paths seen twice (so shrinking cannot free them) using few distinct names,
    // which keeps the remain filter under its key cap. Every later row then carries "x", which no longer
    // fits in the trie and goes to the remain column whole.
    std::string wide = R"({"0id": 0)";
    for (int i = 0; i < 80; i++) {
        wide += ", \"a" + std::to_string(i) + "\": {";
        for (int j = 0; j < 80; j++) {
            wide += (j ? ", " : "") + std::string("\"b") + std::to_string(j) + "\": " + std::to_string(j);
        }
        wide += "}";
    }
    wide += "}";
    auto json_column = JsonColumn::create();
    for (int row = 0; row < 200; row++) {
        std::string json;
        if (row < 2) {
            json = wide;
        } else {
            json = R"({"0id": )" + std::to_string(row) + R"(, "x": {)";
            for (int k = 0; k < 20; k++) {
                json += (k ? ", " : "") + std::string("\"leaf") + std::to_string(k) + "\": " + std::to_string(row);
            }
            json += "}}";
        }
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
        json_column->append(&jv);
    }

    std::vector<const Column*> columns{json_column.get()};
    JsonPathDeriver jf;
    jf.set_generate_filter(true);
    jf.derived(columns);

    ASSERT_TRUE(jf._path_tree_full);
    ASSERT_TRUE(jf.has_remain_json());
    ASSERT_NE(jf.flat_paths().end(), std::find(jf.flat_paths().begin(), jf.flat_paths().end(), "0id"));
    ASSERT_TRUE(nullptr != jf.remain_fitler());
    // A reader probes the filter with the last component of the path it extracts (x.leafN -> "leafN") and
    // returns NULL without reading the remain column on a miss. A bloom filter has no false negatives, so
    // every key under "x" must test positive.
    EXPECT_TRUE(jf.remain_fitler()->test_bytes("x", 1));
    for (int k = 0; k < 20; k++) {
        std::string leaf = "leaf" + std::to_string(k);
        EXPECT_TRUE(jf.remain_fitler()->test_bytes(leaf.data(), leaf.size())) << leaf;
    }

    JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    flattener.flatten(json_column.get());
    Columns flat_columns;
    for (auto& c : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(c));
    }
    JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
    auto merged = merger.merge(flat_columns);
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSERT_EQ(json_column->size(), merged_json->size());
    for (size_t row = 0; row < json_column->size(); row++) {
        EXPECT_EQ(0, json_column->get_object(row)->compare(*down_cast<const JsonColumn*>(merged_json)->get_object(row)))
                << row;
    }
}

// A path is flattened to a numeric type only if that type holds every value exactly; otherwise it is flattened
// as JSON. Integers past 2^53 next to doubles, and negative integers next to integers past INT64_MAX, would
// otherwise read back as different numbers.
TEST_F(JsonFlattenerTest, testNumericPathTypeKeepsValuesExact) {
    config::json_flat_sparsity_factor = 0.3;
    struct Case {
        std::vector<std::string> jsons;
        LogicalType expected_type;
    };
    // clang-format off
    std::vector<Case> cases = {
        {{R"({"a": 1234567890123456789})", R"({"a": 1.5})"}, TYPE_JSON},
        {{R"({"a": -1234567890123456789})", R"({"a": 1.5})"}, TYPE_JSON},
        {{R"({"a": -3})", R"({"a": 18446744073709551615})"}, TYPE_JSON},
        {{R"({"a": -1234567890123})", R"({"a": 18446744073709551615})"}, TYPE_JSON},
        // Exact as before.
        {{R"({"a": 9007199254740992})", R"({"a": 1.5})"}, TYPE_DOUBLE},
        {{R"({"a": 1})", R"({"a": 1.5})"}, TYPE_DOUBLE},
        {{R"({"a": -3})", R"({"a": 9223372036854775807})"}, TYPE_BIGINT},
        {{R"({"a": 5})", R"({"a": 18446744073709551615})"}, TYPE_LARGEINT},
        {{R"({"a": 1.5})", R"({"a": 1e300})"}, TYPE_DOUBLE},
    };
    // clang-format on
    for (const auto& c : cases) {
        SCOPED_TRACE(c.jsons[0] + " " + c.jsons[1]);
        auto json_column = JsonColumn::create();
        for (const auto& json : c.jsons) {
            ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
            json_column->append(&jv);
        }
        std::vector<const Column*> columns{json_column.get()};
        JsonPathDeriver jf;
        jf.derived(columns);
        ASSERT_EQ(std::vector<std::string>{"a"}, jf.flat_paths());
        EXPECT_EQ(c.expected_type, jf.flat_types()[0]);

        JsonFlattener flattener(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
        flattener.flatten(json_column.get());
        Columns flat_columns;
        for (auto& col : flattener.mutable_result()) {
            flat_columns.emplace_back(std::move(col));
        }
        JsonMerger merger(jf.flat_paths(), jf.flat_types(), jf.has_remain_json());
        auto merged = merger.merge(flat_columns);
        const auto* merged_json = merged->is_nullable()
                                          ? down_cast<const NullableColumn*>(merged.get())->data_column().get()
                                          : merged.get();
        ASSERT_EQ(json_column->size(), merged_json->size());
        for (size_t row = 0; row < json_column->size(); row++) {
            const auto* got = down_cast<const JsonColumn*>(merged_json)->get_object(row);
            EXPECT_EQ(0, json_column->get_object(row)->compare(*got))
                    << "row " << row << ": " << got->to_string_uncheck();
        }
    }
}

// Before numeric paths were kept exact, the deriver met negative integers with integers past INT64_MAX at
// LARGEINT, so existing segments may hold negative LARGEINT values. Rebuilding them as JSON -- whole-JSON reads
// (JsonMerger) and the conversion to a JSON sub-column (HyperJsonTransformer) -- must keep them negative.
TEST_F(JsonFlattenerTest, testLegacyNegativeLargeintSubColumnKeepsSign) {
    const std::vector<int128_t> values = {-2, std::numeric_limits<int64_t>::min(), 5,
                                          static_cast<int128_t>(std::numeric_limits<uint64_t>::max())};
    const std::vector<std::string> expected = {"-2", "-9223372036854775808", "5", "18446744073709551615"};
    auto data = Int128Column::create();
    for (auto v : values) {
        data->append(v);
    }
    ColumnPtr largeint = NullableColumn::create(std::move(data), NullColumn::create(values.size(), 0));

    JsonMerger merger({"a"}, {TYPE_LARGEINT}, false);
    auto merged = merger.merge({largeint});
    const auto* merged_json =
            merged->is_nullable() ? down_cast<const NullableColumn*>(merged.get())->data_column().get() : merged.get();
    ASSERT_EQ(values.size(), merged_json->size());
    for (size_t row = 0; row < values.size(); row++) {
        EXPECT_EQ(R"({"a": )" + expected[row] + "}",
                  down_cast<const JsonColumn*>(merged_json)->get_object(row)->to_string_uncheck())
                << "row " << row;
    }

    HyperJsonTransformer transformer({"a"}, {TYPE_JSON}, false);
    transformer.init_compaction_task({"a"}, {TYPE_LARGEINT}, false);
    ASSERT_OK(transformer.trans({largeint}));
    auto result = transformer.mutable_result();
    ASSERT_EQ(1, result.size());
    const auto* json_values =
            down_cast<const JsonColumn*>(down_cast<NullableColumn*>(result[0].get())->data_column().get());
    ASSERT_EQ(values.size(), json_values->size());
    for (size_t row = 0; row < values.size(); row++) {
        // Compare the text: JsonValue::compare also tells apart the integer encodings (SmallInt, Int, UInt).
        EXPECT_EQ(expected[row], json_values->get_object(row)->to_string_uncheck()) << "row " << row;
    }
}

// A key can hold objects in some rows and other values in others while the paths below it are sub-columns: a
// compaction flattens the paths of one input's objects and keeps another input's values of the key in the remain.
// A read of the key itself must give each row's value, from the remain when it is not an object.
TEST_F(JsonFlattenerTest, testReadKeyHoldingObjectsAndOtherValues) {
    const std::vector<std::string> inputs = {
            R"({"id": 1, "q": 0})",         R"({"id": 2, "q": {"6": 15893, "7": 22485}})",
            R"({"id": 3, "q": {"6": 50}})", R"({"id": 4, "q": 0})",
            R"({"id": 5, "q": [1, 2]})",    R"({"id": 6})",
            R"({"id": 7, "q": null})",      R"({"id": 8, "q": {}})"};
    auto json_column = JsonColumn::create();
    for (const auto& json : inputs) {
        ASSIGN_OR_ABORT(auto jv, JsonValue::parse(json));
        json_column->append(&jv);
    }
    JsonFlattener flattener({"id", "q.6"}, {TYPE_BIGINT, TYPE_BIGINT}, true);
    flattener.flatten(json_column.get());
    Columns flat_columns;
    for (auto& c : flattener.mutable_result()) {
        flat_columns.emplace_back(std::move(c));
    }

    // q as JSON, the way a JSON-typed access path or json_query reads it ("NULL": no value)
    const std::vector<std::string> want_json = {
            "0", R"({"6": 15893, "7": 22485})", R"({"6": 50})", "0", "[1, 2]", "NULL", "null", "{}"};
    {
        HyperJsonTransformer transformer({"q"}, {TYPE_JSON}, false);
        transformer.init_read_task({"id", "q.6"}, {TYPE_BIGINT, TYPE_BIGINT}, true);
        ASSERT_OK(transformer.trans(flat_columns));
        auto result = transformer.mutable_result();
        ASSERT_EQ(1, result.size());
        ASSERT_EQ(inputs.size(), result[0]->size());
        const auto* json =
                down_cast<const JsonColumn*>(down_cast<const NullableColumn*>(result[0].get())->data_column().get());
        for (size_t row = 0; row < inputs.size(); row++) {
            if (want_json[row] == "NULL") {
                EXPECT_TRUE(result[0]->is_null(row)) << "row " << row << ": " << result[0]->debug_item(row);
                continue;
            }
            ASSERT_FALSE(result[0]->is_null(row)) << "row " << row;
            // JsonValue::parse() reads a text that does not start with {, [ or " as a JSON string, so the
            // number 0 and the JSON null are built directly.
            JsonValue want = want_json[row] == "0"
                                     ? JsonValue::from_int(0)
                                     : want_json[row] == "null" ? JsonValue::from_null()
                                                                : JsonValue::parse(want_json[row]).value();
            EXPECT_EQ(0, want.compare(*json->get_object(row)))
                    << "row " << row << ": " << json->get_object(row)->to_string_uncheck();
        }
    }
    // q as a number, the way get_json_int(c, '$.q') reads it: the objects read as NULL, the numbers from the remain
    {
        HyperJsonTransformer transformer({"q"}, {TYPE_BIGINT}, false);
        transformer.init_read_task({"id", "q.6"}, {TYPE_BIGINT, TYPE_BIGINT}, true);
        ASSERT_OK(transformer.trans(flat_columns));
        auto result = transformer.mutable_result();
        ASSERT_EQ(1, result.size());
        EXPECT_EQ("[0, NULL, NULL, 0, NULL, NULL, NULL, NULL]", result[0]->debug_string());
    }
}

} // namespace starrocks
