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

#include "exprs/column_access_path_resolver.h"

#include <gtest/gtest.h>

#include <string>

#include "base/testutil/assert.h"
#include "common/object_pool.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/runtime_state.h"
#include "types/logical_type.h"

namespace starrocks {

static TColumnAccessPath make_path(const TExprNode& node) {
    TExpr expr;
    expr.nodes.push_back(node);
    TColumnAccessPath path;
    path.__set_type(TAccessPathType::ROOT);
    path.__set_path(expr);
    return path;
}

// A path in the form the FE sends it: a VARCHAR string literal without children.
static TExprNode make_string_literal(const std::string& value) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::STRING_LITERAL);
    node.__set_type(gen_type_desc(TPrimitiveType::VARCHAR));
    node.__set_num_children(0);
    node.__set_is_nullable(false);
    TStringLiteral literal;
    literal.__set_value(value);
    node.__set_string_literal(literal);
    return node;
}

// The FE sends a path as a string literal, which is read without building an expression: no runtime state or object
// pool is touched.
TEST(ColumnAccessPathResolverTest, string_literal_is_read_directly) {
    ASSIGN_OR_ABORT(auto resolved,
                    resolve_column_access_path(make_path(make_string_literal("pmActiveUeDlSum")), nullptr, nullptr));
    EXPECT_EQ("pmActiveUeDlSum", resolved);
}

// Any other constant expression is still evaluated, and a NULL path is still an error.
TEST(ColumnAccessPathResolverTest, other_expression_is_evaluated) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::NULL_LITERAL);
    node.__set_type(gen_type_desc(TPrimitiveType::VARCHAR));
    node.__set_num_children(0);
    node.__set_is_nullable(true);

    RuntimeState state;
    ObjectPool pool;
    auto resolved = resolve_column_access_path(make_path(node), &state, &pool);
    ASSERT_FALSE(resolved.ok());
    EXPECT_NE(std::string::npos, resolved.status().message().find("null path"));
}

// A string literal that declares a child it does not carry is not a path the FE sends: it is still built as an
// expression tree, which rejects it.
TEST(ColumnAccessPathResolverTest, literal_with_missing_child_is_rejected) {
    TExprNode node = make_string_literal("pmActiveUeDlSum");
    node.__set_num_children(1);

    RuntimeState state;
    ObjectPool pool;
    auto resolved = resolve_column_access_path(make_path(node), &state, &pool);
    ASSERT_FALSE(resolved.ok());
    EXPECT_NE(std::string::npos, resolved.status().message().find("reconstruct"));
}

// A string literal declared as another type is not a path the FE sends: it is built as a literal of that type, which
// is not a string path.
TEST(ColumnAccessPathResolverTest, literal_of_another_type_is_rejected) {
    TExprNode node = make_string_literal("pmActiveUeDlSum");
    node.__set_type(gen_type_desc(TPrimitiveType::DATE));
    TDateLiteral date;
    date.__set_value("2026-11-30");
    node.__set_date_literal(date);

    RuntimeState state;
    ObjectPool pool;
    auto resolved = resolve_column_access_path(make_path(node), &state, &pool);
    ASSERT_FALSE(resolved.ok());
    EXPECT_NE(std::string::npos, resolved.status().message().find("string path"));
}

// A string literal that carries an AI function is not a path the FE sends: building it as an expression rejects it.
TEST(ColumnAccessPathResolverTest, literal_with_ai_function_is_rejected) {
    TExprNode node = make_string_literal("pmActiveUeDlSum");
    TFunction fn;
    fn.__set_binary_type(TFunctionBinaryType::AI);
    node.__set_fn(fn);

    RuntimeState state;
    ObjectPool pool;
    auto resolved = resolve_column_access_path(make_path(node), &state, &pool);
    ASSERT_FALSE(resolved.ok());
    EXPECT_NE(std::string::npos, resolved.status().message().find("Invalid AI function expression"));
}

} // namespace starrocks
