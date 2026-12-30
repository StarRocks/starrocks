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

#include <string>
#include <utility>

#include "column/column_helper.h"
#include "common/object_pool.h"
#include "exprs/arrow_function_call.h"
#include "exprs/expr.h"
#include "exprs/expr_context.h"
#include "exprs/expr_factory.h"
#include "exprs/java_function_call_expr.h"
#include "gen_cpp/Exprs_types.h"
#include "runtime/runtime_state.h"
#include "types/logical_type.h"

namespace starrocks {

namespace {

class MarkerExpr final : public Expr {
public:
    MarkerExpr(const TExprNode& node, int marker) : Expr(node), _marker(marker) {}

    Expr* clone(ObjectPool* pool) const override { return pool->add(new MarkerExpr(*this)); }

    StatusOr<ColumnPtr> evaluate_checked(ExprContext*, Chunk*) override {
        return ColumnHelper::create_const_column<TYPE_INT>(_marker, 1);
    }

    int marker() const { return _marker; }

private:
    int _marker;
};

int g_post_hook_calls = 0;

void reset_hook_counters() {
    g_post_hook_calls = 0;
}

Status post_hook_handle_all(ObjectPool* pool, const TExprNode& node, Expr** expr, RuntimeState*) {
    ++g_post_hook_calls;
    *expr = pool->add(new MarkerExpr(node, 202));
    return Status::OK();
}

Status post_hook_handle_dict_only(ObjectPool* pool, const TExprNode& node, Expr** expr, RuntimeState*) {
    ++g_post_hook_calls;
    if (node.node_type == TExprNodeType::DICT_EXPR || node.node_type == TExprNodeType::DICT_QUERY_EXPR ||
        node.node_type == TExprNodeType::DICTIONARY_GET_EXPR) {
        *expr = pool->add(new MarkerExpr(node, 303));
    }
    return Status::OK();
}

// Types a downstream build would add to TExprEnumExt.
constexpr int kExtTypeA = 1001;
constexpr int kExtTypeB = 1002;

void set_ext_creator(int type, ExprFactory::ExprCreateHook creator) {
    ExprFactory::set_ext_expr_creator(static_cast<TExprEnumExt::type>(type), creator);
}

template <int marker>
Status create_ext_marker(ObjectPool* pool, const TExprNode& node, Expr** expr, RuntimeState*) {
    *expr = pool->add(new MarkerExpr(node, marker));
    return Status::OK();
}

Status create_ext_nothing(ObjectPool*, const TExprNode&, Expr**, RuntimeState*) {
    return Status::OK();
}

TExpr make_ext_expr(int type) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::EXT_EXPR);
    node.__set_num_children(0);
    node.__set_type(gen_type_desc(TPrimitiveType::BOOLEAN));
    node.__set_ext_type(static_cast<TExprEnumExt::type>(type));
    TExpr texpr;
    texpr.nodes.emplace_back(node);
    return texpr;
}

TExprNode make_function_call_node(const std::string& function_name,
                                  TFunctionBinaryType::type binary_type = TFunctionBinaryType::BUILTIN) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    node.__set_num_children(0);
    node.__set_type(gen_type_desc(TPrimitiveType::BOOLEAN));
    node.__set_is_nullable(true);

    TFunction fn;
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    fn.__set_name(fn_name);
    fn.__set_binary_type(binary_type);
    node.__set_fn(fn);
    return node;
}

class ExprFactoryCoreTest : public ::testing::Test {
protected:
    void TearDown() override {
        ExprFactory::set_non_core_create_post_hook(nullptr);
        set_ext_creator(kExtTypeA, nullptr);
        set_ext_creator(kExtTypeB, nullptr);
    }
};

TEST_F(ExprFactoryCoreTest, UnsupportedCastReturnsError) {
    TExprNode cast_expr;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.__set_opcode(TExprOpcode::CAST);
    cast_expr.num_children = 1;
    cast_expr.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    cast_expr.__isset.child_type = false;

    TExpr texpr;
    texpr.nodes.emplace_back(cast_expr);

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    Status st = ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state);
    ASSERT_FALSE(st.ok());
}

TEST_F(ExprFactoryCoreTest, OrdinaryFailurePreservesPresetOutputPointers) {
    TExprNode cast_expr;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.__set_opcode(TExprOpcode::CAST);
    cast_expr.num_children = 1;
    cast_expr.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    cast_expr.__isset.child_type = false;

    TExpr texpr;
    texpr.nodes.emplace_back(cast_expr);

    TExprNode preset_node = make_function_call_node("preset");
    MarkerExpr preset_expr(preset_node, 404);
    ExprContext preset_context(&preset_expr);
    ObjectPool pool;
    RuntimeState state;

    Expr* root_expr = &preset_expr;
    Status status = ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(&preset_expr, root_expr);

    ExprContext* context = &preset_context;
    status = ExprFactory::create_expr_tree(&pool, texpr, &context, &state);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(&preset_context, context);
}

TEST_F(ExprFactoryCoreTest, SrjarFunctionCallHasPriorityOverCoreCondition) {
    reset_hook_counters();
    ExprFactory::set_non_core_create_post_hook(post_hook_handle_all);

    TExpr texpr;
    texpr.nodes.emplace_back(make_function_call_node("if", TFunctionBinaryType::SRJAR));

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
    ASSERT_EQ(0, g_post_hook_calls);

    ASSERT_NE(nullptr, dynamic_cast<JavaFunctionCallExpr*>(root_expr));
}

TEST_F(ExprFactoryCoreTest, SrjarArrowInputUsesArrowFunctionCallExpr) {
    reset_hook_counters();
    ExprFactory::set_non_core_create_post_hook(post_hook_handle_all);

    auto node = make_function_call_node("if", TFunctionBinaryType::SRJAR);
    node.fn.__set_input_type("arrow");
    TExpr texpr;
    texpr.nodes.emplace_back(node);

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
    ASSERT_EQ(0, g_post_hook_calls);

    // SRJAR + input=arrow routes to the Arrow call path, not the boxed JavaFunctionCallExpr.
    ASSERT_NE(nullptr, dynamic_cast<ArrowFunctionCallExpr*>(root_expr));
    ASSERT_EQ(nullptr, dynamic_cast<JavaFunctionCallExpr*>(root_expr));
}

TEST_F(ExprFactoryCoreTest, PythonFunctionCallHasPriorityOverCoreCondition) {
    reset_hook_counters();
    ExprFactory::set_non_core_create_post_hook(post_hook_handle_all);

    TExpr texpr;
    texpr.nodes.emplace_back(make_function_call_node("if", TFunctionBinaryType::PYTHON));

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
    ASSERT_EQ(0, g_post_hook_calls);

    ASSERT_NE(nullptr, dynamic_cast<ArrowFunctionCallExpr*>(root_expr));
}

TEST_F(ExprFactoryCoreTest, OrdinaryUdfNamedAICompleteUsesDeclaredBinaryType) {
    for (TFunctionBinaryType::type binary_type : {TFunctionBinaryType::SRJAR, TFunctionBinaryType::PYTHON}) {
        SCOPED_TRACE(binary_type);
        TExpr texpr;
        texpr.nodes.emplace_back(make_function_call_node("ai_complete", binary_type));

        ObjectPool pool;
        RuntimeState state;
        Expr* root_expr = nullptr;
        ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
        if (binary_type == TFunctionBinaryType::SRJAR) {
            ASSERT_NE(nullptr, dynamic_cast<JavaFunctionCallExpr*>(root_expr));
        } else {
            ASSERT_NE(nullptr, dynamic_cast<ArrowFunctionCallExpr*>(root_expr));
        }
    }
}

TEST_F(ExprFactoryCoreTest, FunctionCallCoreConditionHasPriorityOverPostHook) {
    reset_hook_counters();
    ExprFactory::set_non_core_create_post_hook(post_hook_handle_all);

    TExpr texpr;
    texpr.nodes.emplace_back(make_function_call_node("ifnull"));

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
    ASSERT_EQ(0, g_post_hook_calls);
    ASSERT_NE(nullptr, root_expr);
    ASSERT_EQ(nullptr, dynamic_cast<MarkerExpr*>(root_expr));
}

TEST_F(ExprFactoryCoreTest, FunctionCallPostHookHandlesFallback) {
    reset_hook_counters();
    ExprFactory::set_non_core_create_post_hook(post_hook_handle_all);

    TExpr texpr;
    texpr.nodes.emplace_back(make_function_call_node("non_core_fallback"));

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
    ASSERT_EQ(1, g_post_hook_calls);

    auto* marker_expr = dynamic_cast<MarkerExpr*>(root_expr);
    ASSERT_NE(nullptr, marker_expr);
    EXPECT_EQ(202, marker_expr->marker());
}

TEST_F(ExprFactoryCoreTest, ExtExprDispatchesByExtType) {
    set_ext_creator(kExtTypeA, create_ext_marker<1>);
    set_ext_creator(kExtTypeB, create_ext_marker<2>);

    ObjectPool pool;
    RuntimeState state;
    for (auto [type, marker] : {std::pair{kExtTypeA, 1}, std::pair{kExtTypeB, 2}}) {
        Expr* root_expr = nullptr;
        ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, make_ext_expr(type), &root_expr, &state).ok());
        auto* marker_expr = dynamic_cast<MarkerExpr*>(root_expr);
        ASSERT_NE(nullptr, marker_expr);
        EXPECT_EQ(marker, marker_expr->marker());
        EXPECT_EQ(TExprNodeType::EXT_EXPR, root_expr->node_type());
    }
}

TEST_F(ExprFactoryCoreTest, ExtExprWithoutUsableCreatorReturnsError) {
    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;

    Status st = ExprFactory::create_expr_tree(&pool, make_ext_expr(kExtTypeA), &root_expr, &state);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("not supported, type: 1001"));

    TExpr without_type = make_ext_expr(kExtTypeA);
    without_type.nodes[0].__isset.ext_type = false;
    st = ExprFactory::create_expr_tree(&pool, without_type, &root_expr, &state);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("type not set"));

    set_ext_creator(kExtTypeA, create_ext_nothing);
    ASSERT_FALSE(ExprFactory::create_expr_tree(&pool, make_ext_expr(kExtTypeA), &root_expr, &state).ok());
}

TEST_F(ExprFactoryCoreTest, DictNodeDelegatesToPostHook) {
    reset_hook_counters();
    ExprFactory::set_non_core_create_post_hook(post_hook_handle_dict_only);

    TExprNode node;
    node.__set_node_type(TExprNodeType::DICT_EXPR);
    node.__set_num_children(0);
    node.__set_type(gen_type_desc(TPrimitiveType::BOOLEAN));

    TExpr texpr;
    texpr.nodes.emplace_back(node);

    ObjectPool pool;
    RuntimeState state;
    Expr* root_expr = nullptr;
    ASSERT_TRUE(ExprFactory::create_expr_tree(&pool, texpr, &root_expr, &state).ok());
    ASSERT_EQ(1, g_post_hook_calls);

    auto* marker_expr = dynamic_cast<MarkerExpr*>(root_expr);
    ASSERT_NE(nullptr, marker_expr);
    EXPECT_EQ(303, marker_expr->marker());
}

} // namespace

} // namespace starrocks
