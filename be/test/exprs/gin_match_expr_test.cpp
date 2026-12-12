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

#include <map>
#include <optional>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/nullable_column.h"
#include "common/object_pool.h"
#include "exprs/expr.h"
#include "exprs/expr_factory.h"
#include "exprs/match_expr.h"
#include "gen_cpp/Exprs_types.h"
#include "runtime/runtime_state.h"
#include "types/type_descriptor.h"

namespace starrocks {

namespace {

constexpr SlotId kSlot = 1;

TExprNode match_node(TExprOpcode::type op, const std::optional<std::map<std::string, std::string>>& gin_properties) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_EXPR);
    node.__set_type(TypeDescriptor(TYPE_BOOLEAN).to_thrift());
    node.__set_opcode(op);
    node.__set_num_children(2);
    node.__set_is_nullable(true);
    if (gin_properties.has_value()) {
        node.__set_match_gin_properties(*gin_properties);
    }
    return node;
}

TExprNode slot_node() {
    TExprNode node;
    node.__set_node_type(TExprNodeType::SLOT_REF);
    node.__set_type(TypeDescriptor::create_varchar_type(100).to_thrift());
    node.__set_num_children(0);
    node.__set_is_nullable(true);
    TSlotRef slot_ref;
    slot_ref.__set_slot_id(kSlot);
    slot_ref.__set_tuple_id(0);
    node.__set_slot_ref(slot_ref);
    return node;
}

TExprNode string_node(const std::string& value) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::STRING_LITERAL);
    node.__set_type(TypeDescriptor::create_varchar_type(100).to_thrift());
    node.__set_num_children(0);
    TStringLiteral literal;
    literal.__set_value(value);
    node.__set_string_literal(literal);
    return node;
}

Expr* build(ObjectPool* pool, RuntimeState* state, TExprOpcode::type op, const std::string& query,
            const std::optional<std::map<std::string, std::string>>& gin_properties) {
    TExpr texpr;
    texpr.nodes = {match_node(op, gin_properties), slot_node(), string_node(query)};
    Expr* root = nullptr;
    EXPECT_OK(ExprFactory::create_expr_tree(pool, texpr, &root, state));
    return root;
}

ColumnPtr text_column() {
    auto data = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (const char* v : {"the Quick brown fox", "a slow green turtle", "", "quick FOX"}) {
        data->append(Slice(v));
        nulls->append(0);
    }
    data->append_default();
    nulls->append(1);
    return NullableColumn::create(std::move(data), std::move(nulls));
}

// Evaluates the MATCH over text_column() and renders each row as 1, 0 or N(ULL).
std::string evaluate(Expr* expr) {
    Chunk chunk;
    chunk.append_column(text_column(), kSlot);
    auto result = expr->evaluate_checked(nullptr, &chunk);
    EXPECT_TRUE(result.ok()) << result.status();
    if (!result.ok()) {
        return "error";
    }
    std::string rendered;
    ColumnViewer<TYPE_BOOLEAN> viewer(result.value());
    for (size_t i = 0; i < result.value()->size(); ++i) {
        rendered += viewer.is_null(i) ? "N" : (viewer.value(i) ? "1" : "0");
    }
    return rendered;
}

const std::map<std::string, std::string> kBuiltinEnglish = {{"imp_lib", "builtin"}, {"parser", "english"}};
const std::map<std::string, std::string> kCLuceneEnglish = {{"imp_lib", "clucene"}, {"parser", "english"}};

} // namespace

TEST(GinMatchExprTest, evaluates_row_by_row_with_index_properties) {
    ObjectPool pool;
    RuntimeState state;
    for (const auto& props : {kBuiltinEnglish, kCLuceneEnglish}) {
        Expr* match = build(&pool, &state, TExprOpcode::MATCH, "fox", props);
        ASSERT_NE(nullptr, match);
        EXPECT_EQ("1001N", evaluate(match));
        EXPECT_EQ("1001N", evaluate(Expr::copy(&pool, match)));

        EXPECT_EQ("1001N", evaluate(build(&pool, &state, TExprOpcode::MATCH_ALL, "quick fox", props)));
        EXPECT_EQ("1101N", evaluate(build(&pool, &state, TExprOpcode::MATCH_ANY, "Fox turtle!", props)));
        EXPECT_EQ("1000N", evaluate(build(&pool, &state, TExprOpcode::MATCH, "br%", props)));
        EXPECT_EQ("0000N", evaluate(build(&pool, &state, TExprOpcode::MATCH, "", props)));
    }
}

TEST(GinMatchExprTest, without_index_properties_only_the_index_can_answer) {
    ObjectPool pool;
    RuntimeState state;
    Expr* match = build(&pool, &state, TExprOpcode::MATCH, "fox", std::nullopt);
    ASSERT_NE(nullptr, match);
    Chunk chunk;
    chunk.append_column(text_column(), kSlot);
    auto result = match->evaluate_checked(nullptr, &chunk);
    ASSERT_FALSE(result.ok());
    EXPECT_NE(std::string::npos, result.status().message().find("pushdown predicate"));
}

TEST(GinMatchExprTest, unknown_index_reports_why) {
    ObjectPool pool;
    RuntimeState state;
    Expr* match = build(&pool, &state, TExprOpcode::MATCH, "fox", std::map<std::string, std::string>{{"parser", "x"}});
    ASSERT_NE(nullptr, match);
    Chunk chunk;
    chunk.append_column(text_column(), kSlot);
    auto result = match->evaluate_checked(nullptr, &chunk);
    ASSERT_FALSE(result.ok());
    EXPECT_NE(std::string::npos, result.status().message().find("outside the GIN index"));
}

} // namespace starrocks
