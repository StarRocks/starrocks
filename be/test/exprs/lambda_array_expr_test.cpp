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

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cmath>
#include <memory>

#include "base/testutil/assert.h"
#include "butil/time.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "exprs/arithmetic_expr.h"
#include "exprs/array_expr.h"
#include "exprs/array_map_expr.h"
#include "exprs/cast_expr.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/function_call_expr.h"
#include "exprs/function_helper.h"
#include "exprs/is_null_predicate.h"
#include "exprs/lambda_function.h"
#include "exprs/literal.h"
#include "exprs/mock_vectorized_expr.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

ColumnPtr build_int_column(const std::vector<int>& values) {
    auto data = Int32Column::create();
    data->append_numbers(values.data(), values.size() * sizeof(int32_t));
    return data;
}

class VectorizedLambdaFunctionExprTest : public ::testing::Test {
public:
    void SetUp() override { create_array_expr(); }

    static TExprNode create_expr_node();

    static std::vector<Expr*> create_lambda_expr(ObjectPool* pool);

    void create_array_expr() {
        // [1,4]
        // [null,null]
        // [null,12]
        auto array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        array->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
        array->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
        array->append_datum(DatumArray{Datum(), Datum((int32_t)12)});          // [NULL, 12]
        auto* array_values = new_fake_const_expr(std::move(array), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(array_values);

        // null
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        array->append_datum(Datum{}); // null
        auto* const_null = new_fake_const_expr(std::move(array), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(const_null);

        // [null]
        array = ColumnTestHelper::build_array_column<int32_t>(TYPE_ARRAY_INT_DESC, true, {{std::nullopt}});
        auto* null_array = new_fake_const_expr(std::move(array), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(null_array);

        // []
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        array->append_datum(DatumArray{}); // []
        auto empty_array = new_fake_const_expr(std::move(array), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(empty_array);

        // [null]
        // []
        // NULL
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        array->append_datum(DatumArray{Datum()}); // [null]
        array->append_datum(DatumArray{});        // []
        array->append_datum(Datum{});             // NULL
        auto* array_special = new_fake_const_expr(std::move(array), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(array_special);

        // const([1,4]...)
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
        array->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
        auto const_col = ConstColumn::create(std::move(array), 3);
        auto* const_array = new_fake_const_expr(std::move(const_col), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(const_array);

        // const(null...)
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        array->append_datum(Datum{}); // null...
        const_col = ConstColumn::create(std::move(array), 3);
        const_array = new_fake_const_expr(std::move(const_col), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(const_array);

        // const([null]...)
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
        array->append_datum(DatumArray{Datum()}); // [null]...
        const_col = ConstColumn::create(std::move(array), 3);
        const_array = new_fake_const_expr(std::move(const_col), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(const_array);

        // const([]...)
        array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
        array->append_datum(DatumArray{}); // []...
        const_col = ConstColumn::create(std::move(array), 3);
        const_array = new_fake_const_expr(std::move(const_col), TYPE_ARRAY_INT_DESC);
        _array_expr.push_back(const_array);
    }

    FakeConstExpr* new_fake_const_expr(MutableColumnPtr&& value, const TypeDescriptor& type) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_num_children(0);
        node.__set_type(type.to_thrift());
        FakeConstExpr* e = _objpool.add(new FakeConstExpr(node));
        e->_column = std::move(value);
        return e;
    }

    static TExprNode create_int_literal_node(int64_t value_literal) {
        TExprNode lit_node;
        lit_node.__set_node_type(TExprNodeType::INT_LITERAL);
        lit_node.__set_num_children(0);
        lit_node.__set_type(gen_type_desc(TPrimitiveType::INT));
        TIntLiteral lit_value;
        lit_value.__set_value(value_literal);
        lit_node.__set_int_literal(lit_value);
        return lit_node;
    }

    std::vector<Expr*> _array_expr;
    std::vector<Chunk*> _chunks;

protected:
    RuntimeState _runtime_state;
    ObjectPool _objpool;
};

TExprNode VectorizedLambdaFunctionExprTest::create_expr_node() {
    TExprNode expr_node;
    expr_node.opcode = TExprOpcode::ADD;
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.node_type = TExprNodeType::BINARY_PRED;
    expr_node.num_children = 2;
    expr_node.__isset.opcode = true;
    expr_node.__isset.child_type = true;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    return expr_node;
}

std::vector<Expr*> VectorizedLambdaFunctionExprTest::create_lambda_expr(ObjectPool* pool) {
    std::vector<Expr*> lambda_funcs;

    // create lambda functions
    TExprNode tlambda_func;
    tlambda_func.opcode = TExprOpcode::ADD;
    tlambda_func.child_type = TPrimitiveType::INT;
    tlambda_func.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    tlambda_func.num_children = 2;
    tlambda_func.__isset.opcode = true;
    tlambda_func.__isset.child_type = true;
    tlambda_func.type = gen_type_desc(TPrimitiveType::INT);
    LambdaFunction* lambda_func = pool->add(new LambdaFunction(tlambda_func));

    // x -> x
    TExprNode slot_ref;
    slot_ref.node_type = TExprNodeType::SLOT_REF;
    slot_ref.type = gen_type_desc(TPrimitiveType::INT);
    slot_ref.num_children = 0;
    slot_ref.__isset.slot_ref = true;
    slot_ref.slot_ref.slot_id = 100000;
    slot_ref.slot_ref.tuple_id = 0;
    slot_ref.__set_is_nullable(true);

    ColumnRef* col1 = pool->add(new ColumnRef(slot_ref));
    ColumnRef* col2 = pool->add(new ColumnRef(slot_ref));
    lambda_func->add_child(col1);
    lambda_func->add_child(col2);
    lambda_funcs.push_back(lambda_func);

    // x -> x is null
    lambda_func = pool->add(new LambdaFunction(tlambda_func));
    ColumnRef* col3 = pool->add(new ColumnRef(slot_ref));
    ColumnRef* col4 = pool->add(new ColumnRef(slot_ref));
    TExprNode node = create_expr_node();
    node.fn.name.function_name = "is_null_pred";
    auto* is_null = pool->add(VectorizedIsNullPredicateFactory::from_thrift(node));
    is_null->add_child(col4);
    lambda_func->add_child(is_null);
    lambda_func->add_child(col3);
    lambda_funcs.push_back(lambda_func);

    // x -> x + a (captured columns)
    lambda_func = pool->add(new LambdaFunction(tlambda_func));
    ColumnRef* col5 = pool->add(new ColumnRef(slot_ref));
    node = create_expr_node();
    node.opcode = TExprOpcode::ADD;
    node.type = gen_type_desc(TPrimitiveType::INT);
    auto* add_expr = pool->add(VectorizedArithmeticExprFactory::from_thrift(node));
    ColumnRef* col6 = pool->add(new ColumnRef(slot_ref));
    slot_ref.slot_ref.slot_id = 1;
    ColumnRef* col7 = pool->add(new ColumnRef(slot_ref));
    add_expr->add_child(col6);
    add_expr->add_child(col7);
    lambda_func->add_child(add_expr);
    lambda_func->add_child(col5);
    lambda_funcs.push_back(lambda_func);

    // x -> -110
    lambda_func = pool->add(new LambdaFunction(tlambda_func));
    auto tint_literal = create_int_literal_node(-110);
    auto int_literal = pool->add(new VectorizedLiteral(tint_literal));
    slot_ref.slot_ref.slot_id = 100000;
    ColumnRef* col8 = pool->add(new ColumnRef(slot_ref));
    lambda_func->add_child(int_literal);
    lambda_func->add_child(col8);
    lambda_funcs.push_back(lambda_func);
    return lambda_funcs;
}

// just consider one level, not nested
// array_map(lambdaFunction(x<type>, lambdaExpr),array<type>)
TEST_F(VectorizedLambdaFunctionExprTest, array_map_lambda_test_normal_array) {
    auto cur_chunk = std::make_shared<Chunk>();
    std::vector<int> vec_a = {1, 1, 1};
    cur_chunk->append_column(build_int_column(vec_a), 1);
    for (int i = 0; i < 1; ++i) {
        auto lambda_funcs = create_lambda_expr(&_objpool);
        for (int j = 0; j < lambda_funcs.size(); ++j) {
            ArrayMapExpr array_map_expr(TYPE_ARRAY_INT_DESC);
            array_map_expr.clear_children();
            array_map_expr.add_child(lambda_funcs[j]);
            array_map_expr.add_child(_array_expr[i]);
            ExprContext exprContext(&array_map_expr);
            std::vector<ExprContext*> expr_ctxs = {&exprContext};
            ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
            ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));
            auto lambda = dynamic_cast<LambdaFunction*>(lambda_funcs[j]);

            // check LambdaFunction::prepare()
            std::vector<SlotId> ids, arguments;
            lambda->get_captured_slot_ids(&ids);
            lambda->get_lambda_arguments_ids(&arguments);

            ASSERT_TRUE(arguments.size() == 1 && arguments[0] == 100000); // the x's slot_id = 100000
            if (j == 2) {
                ASSERT_TRUE(ids.size() == 1 && ids[0] == 1); // the slot_id of the captured column is 1
            } else {
                ASSERT_TRUE(ids.empty());
            }

            ColumnPtr result = array_map_expr.evaluate(&exprContext, cur_chunk.get());

            if (i == 0 && j == 0) { // array_map(x -> x, array<int>)
                                    // [1,4]
                                    // [null,null]
                                    // [null,12]
                ASSERT_FALSE(result->is_constant());
                ASSERT_FALSE(result->is_numeric());

                ASSERT_EQ(3, result->size());
                ASSERT_EQ(1, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(4, result->get(0).get_array()[1].get_int32());
                ASSERT_TRUE(result->get(1).get_array()[0].is_null());
                ASSERT_TRUE(result->get(1).get_array()[1].is_null());
                ASSERT_TRUE(result->get(2).get_array()[0].is_null());
                ASSERT_EQ(12, result->get(2).get_array()[1].get_int32());
            } else if (i == 0 && j == 1) { // array_map(x -> x is null, array<int>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(0, result->get(0).get_array()[0].get_int8());
                ASSERT_EQ(0, result->get(0).get_array()[1].get_int8());
                ASSERT_EQ(1, result->get(1).get_array()[0].get_int8());
                ASSERT_EQ(1, result->get(1).get_array()[1].get_int8());
                ASSERT_EQ(1, result->get(2).get_array()[0].get_int8());
                ASSERT_EQ(0, result->get(2).get_array()[1].get_int8());
            } else if (i == 0 && j == 2) { // // array_map(x -> x+a, array<int>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(2, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(5, result->get(0).get_array()[1].get_int32());
                ASSERT_TRUE(result->get(1).get_array()[0].is_null());
                ASSERT_TRUE(result->get(1).get_array()[1].is_null());
                ASSERT_TRUE(result->get(2).get_array()[0].is_null());
                ASSERT_EQ(13, result->get(2).get_array()[1].get_int32());
            } else if (i == 0 && j == 3) {
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(-110, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(0).get_array()[1].get_int32());
                ASSERT_EQ(-110, result->get(1).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(1).get_array()[1].get_int32());
                ASSERT_EQ(-110, result->get(2).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(2).get_array()[1].get_int32());
            }

            ExprExecutor::close(expr_ctxs, &_runtime_state);
        }
    }
}

TEST_F(VectorizedLambdaFunctionExprTest, array_map_lambda_test_special_array) {
    auto cur_chunk = std::make_shared<Chunk>();
    std::vector<int> vec_a = {1, 1, 1};
    cur_chunk->append_column(build_int_column(vec_a), 1);
    for (int i = 1; i < 5; ++i) {
        auto lambda_funcs = create_lambda_expr(&_objpool);
        for (int j = 0; j < lambda_funcs.size(); ++j) {
            ArrayMapExpr array_map_expr(TYPE_ARRAY_INT_DESC);
            array_map_expr.clear_children();
            array_map_expr.add_child(lambda_funcs[j]);
            array_map_expr.add_child(_array_expr[i]);
            ExprContext exprContext(&array_map_expr);
            std::vector<ExprContext*> expr_ctxs = {&exprContext};
            ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
            ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));
            auto lambda = dynamic_cast<LambdaFunction*>(lambda_funcs[j]);

            // check LambdaFunction::prepare()
            std::vector<SlotId> ids, arguments;
            lambda->get_captured_slot_ids(&ids);
            lambda->get_lambda_arguments_ids(&arguments);

            ASSERT_TRUE(arguments.size() == 1 && arguments[0] == 100000); // the x's slot_id = 100000
            if (j == 2) {
                ASSERT_TRUE(ids.size() == 1 && ids[0] == 1); // the slot_id of the captured column is 1
            } else {
                ASSERT_TRUE(ids.empty());
            }
            ColumnPtr result = array_map_expr.evaluate(&exprContext, cur_chunk.get());

            if (i == 1) { // array_map(x->xxx,null)
                ASSERT_EQ(3, result->size());
                ASSERT_TRUE(result->is_null(0));
            } else if (i == 2 && (j == 0 || j == 2)) { // array_map( x->x || x->x+a, [null])
                ASSERT_EQ(1, result->size());
                ASSERT_TRUE(result->get(0).get_array()[0].is_null());
            } else if (i == 2 && j == 1) { // array_map(x -> x is null,[null])
                ASSERT_EQ(1, result->size());
                ASSERT_EQ(1, result->get(0).get_array()[0].get_int8());
            } else if (i == 2 && j == 3) { // array_map(x -> -110,[null])
                ASSERT_EQ(1, result->size());
                ASSERT_EQ(-110, result->get(0).get_array()[0].get_int32());
            } else if (i == 3) { // array_map(x->xxx,[])
                ASSERT_EQ(3, result->size());
                ASSERT_TRUE(result->get(0).get_array().empty());
            } else if (i == 4 && (j == 0 || j == 2)) { // array_map(x->x || x->x+a, array<special>)
                                                       // [null]
                                                       // []
                                                       // NULL
                ASSERT_EQ(3, result->size());
                ASSERT_TRUE(result->get(0).get_array()[0].is_null());
                ASSERT_TRUE(result->get(1).get_array().empty());
                ASSERT_TRUE(result->is_null(2));
            } else if (i == 4 && j == 1) { // array_map(x->x is null, array<special>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(1, result->get(0).get_array()[0].get_int8());
                ASSERT_TRUE(result->get(1).get_array().empty());
                ASSERT_TRUE(result->is_null(2));
            } else if (i == 4 && j == 3) { // array_map(x-> -110, array<special>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(-110, result->get(0).get_array()[0].get_int32());
                ASSERT_TRUE(result->get(1).get_array().empty());
                ASSERT_TRUE(result->is_null(2));
            }

            ExprExecutor::close(expr_ctxs, &_runtime_state);
        }
    }
}

TEST_F(VectorizedLambdaFunctionExprTest, array_map_lambda_test_const_array) {
    auto cur_chunk = std::make_shared<Chunk>();
    std::vector<int> vec_a = {1, 1, 1};
    cur_chunk->append_column(build_int_column(vec_a), 1);
    for (int i = 5; i < _array_expr.size(); ++i) {
        auto lambda_funcs = create_lambda_expr(&_objpool);
        for (int j = 0; j < lambda_funcs.size(); ++j) {
            ArrayMapExpr array_map_expr(array_type(j == 1 ? TYPE_BOOLEAN : TYPE_INT));
            array_map_expr.clear_children();
            array_map_expr.add_child(lambda_funcs[j]);
            array_map_expr.add_child(_array_expr[i]);
            ExprContext exprContext(&array_map_expr);
            std::vector<ExprContext*> expr_ctxs = {&exprContext};
            ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
            ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));
            auto lambda = dynamic_cast<LambdaFunction*>(lambda_funcs[j]);

            // check LambdaFunction::prepare()
            std::vector<SlotId> ids, arguments;
            lambda->get_captured_slot_ids(&ids);
            lambda->get_lambda_arguments_ids(&arguments);

            ASSERT_TRUE(arguments.size() == 1 && arguments[0] == 100000); // the x's slot_id = 100000
            if (j == 2) {
                ASSERT_TRUE(ids.size() == 1 && ids[0] == 1); // the slot_id of the captured column is 1
            } else {
                ASSERT_TRUE(ids.empty());
            }
            ColumnPtr result = array_map_expr.evaluate(&exprContext, cur_chunk.get());
            if (i == 5 && j == 0) { // array_map( x->x, array<const[1,4]...>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(1, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(4, result->get(0).get_array()[1].get_int32());
                ASSERT_EQ(1, result->get(1).get_array()[0].get_int32());
                ASSERT_EQ(4, result->get(1).get_array()[1].get_int32());
                ASSERT_EQ(1, result->get(2).get_array()[0].get_int32());
                ASSERT_EQ(4, result->get(2).get_array()[1].get_int32());
            } else if (i == 5 && j == 1) { // array_map(x->x is null, array<const[1,4]...>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(0, result->get(0).get_array()[0].get_int8());
                ASSERT_EQ(0, result->get(0).get_array()[1].get_int8());
                ASSERT_EQ(0, result->get(1).get_array()[0].get_int8());
                ASSERT_EQ(0, result->get(1).get_array()[1].get_int8());
                ASSERT_EQ(0, result->get(2).get_array()[0].get_int8());
                ASSERT_EQ(0, result->get(2).get_array()[1].get_int8());
                LOG(INFO) << "pass";
            } else if (i == 5 && j == 2) { // // array_map( x->x + a, array<const[1,4]...>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(2, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(5, result->get(0).get_array()[1].get_int32());
                ASSERT_EQ(2, result->get(1).get_array()[0].get_int32());
                ASSERT_EQ(5, result->get(1).get_array()[1].get_int32());
                ASSERT_EQ(2, result->get(2).get_array()[0].get_int32());
                ASSERT_EQ(5, result->get(2).get_array()[1].get_int32());
            } else if (i == 5 && j == 3) { // // array_map( x-> -110, array<const[1,4]...>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(-110, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(0).get_array()[1].get_int32());
                ASSERT_EQ(-110, result->get(1).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(1).get_array()[1].get_int32());
                ASSERT_EQ(-110, result->get(2).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(2).get_array()[1].get_int32());
            } else if (i == 6) { // array_map(x -> x || x->x is null || x -> x+a, array<const(null...)>)
                ASSERT_EQ("[NULL, NULL, NULL]", result->debug_string());
            } else if (i == 7 && (j == 0 || j == 2)) { // array_map(x -> x || x-> x+a,array<const([null]...)>)
                ASSERT_EQ(3, result->size());
                ASSERT_TRUE(result->get(0).get_array()[0].is_null());
                ASSERT_TRUE(result->get(1).get_array()[0].is_null());
                ASSERT_TRUE(result->get(2).get_array()[0].is_null());

            } else if (i == 7 && j == 1) { // array_map(x -> x is null, array<const([null]...)>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(1, result->get(0).get_array()[0].get_int8());
                ASSERT_EQ(1, result->get(1).get_array()[0].get_int8());
                ASSERT_EQ(1, result->get(2).get_array()[0].get_int8());
            } else if (i == 7 && j == 3) { // array_map(x -> -110, array<const([null]...)>)
                ASSERT_EQ(3, result->size());
                ASSERT_EQ(-110, result->get(0).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(1).get_array()[0].get_int32());
                ASSERT_EQ(-110, result->get(2).get_array()[0].get_int32());
            } else if (i == 8) { // array_map(x -> x || x -> x is null || x -> x+a || x -> -110, array<const([]...)>)
                ASSERT_EQ(3, result->size());
                ASSERT_TRUE(result->get(0).get_array().empty());
                ASSERT_TRUE(result->get(1).get_array().empty());
                ASSERT_TRUE(result->get(2).get_array().empty());
            }

            if (j == 1) { // array<int> -> array<bool>
                auto data_column = result;
                if (data_column->is_constant()) {
                    data_column = FunctionHelper::get_data_column_of_const(data_column);
                }
                if (data_column->is_nullable()) {
                    data_column = down_cast<const NullableColumn*>(data_column.get())->data_column();
                }
                auto array_col = ArrayColumn::dynamic_pointer_cast(data_column);
                ASSERT_EQ(2, array_col->elements_column()->type_size());
            }
            ExprExecutor::close(expr_ctxs, &_runtime_state);
        }
    }
}

TEST_F(VectorizedLambdaFunctionExprTest, test_lambda_common_expr_slot_conflict) {
    auto cur_chunk = std::make_shared<Chunk>();
    std::vector<int> vec_a = {1, 1, 1};
    cur_chunk->append_column(build_int_column(vec_a), 1);

    // Create a string column for length function
    auto string_col = ColumnTestHelper::build_column<Slice>({"abc", "def", "ghi"});
    cur_chunk->append_column(string_col, 2); // slot_id = 2 for captured column z

    auto fake_col = ColumnTestHelper::build_column<Slice>({"abc", "def", "ghi"});
    // fake column, which will conflict with the slot id of the common expr extracted by the lambda function
    cur_chunk->append_column(fake_col, 100002);

    // Create two array columns for testing

    // col1: [1,2], [3,4], [5,6]
    auto array1 = ColumnTestHelper::build_array_column<int32_t>(TYPE_ARRAY_INT_DESC, false, {{1, 2}, {3, 4}, {5, 6}});
    auto* col1_expr = new_fake_const_expr(std::move(array1), TYPE_ARRAY_INT_DESC);

    // col2: [10,20], [30,40], [50,60]
    auto array2 =
            ColumnTestHelper::build_array_column<int32_t>(TYPE_ARRAY_INT_DESC, false, {{10, 20}, {30, 40}, {50, 60}});
    auto* col2_expr = new_fake_const_expr(std::move(array2), TYPE_ARRAY_INT_DESC);

    // Create lambda function: (x,y) -> x + y + length(z)
    TExprNode tlambda_func;
    tlambda_func.opcode = TExprOpcode::ADD;
    tlambda_func.child_type = TPrimitiveType::INT;
    tlambda_func.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    tlambda_func.num_children = 3; // lambda_expr + 2 arguments
    tlambda_func.__isset.opcode = true;
    tlambda_func.__isset.child_type = true;
    tlambda_func.type = gen_type_desc(TPrimitiveType::INT);
    LambdaFunction* lambda_func = _objpool.add(new LambdaFunction(tlambda_func));

    // Create lambda arguments: x and y
    TExprNode slot_ref_x, slot_ref_y;
    slot_ref_x.node_type = TExprNodeType::SLOT_REF;
    slot_ref_x.type = gen_type_desc(TPrimitiveType::INT);
    slot_ref_x.num_children = 0;
    slot_ref_x.__isset.slot_ref = true;
    slot_ref_x.slot_ref.slot_id = 100000; // x's slot_id
    slot_ref_x.slot_ref.tuple_id = 0;
    slot_ref_x.__set_is_nullable(true);

    slot_ref_y.node_type = TExprNodeType::SLOT_REF;
    slot_ref_y.type = gen_type_desc(TPrimitiveType::INT);
    slot_ref_y.num_children = 0;
    slot_ref_y.__isset.slot_ref = true;
    slot_ref_y.slot_ref.slot_id = 100001; // y's slot_id
    slot_ref_y.slot_ref.tuple_id = 0;
    slot_ref_y.__set_is_nullable(true);

    ColumnRef* col_x = _objpool.add(new ColumnRef(slot_ref_x));
    ColumnRef* col_y = _objpool.add(new ColumnRef(slot_ref_y));

    // Create captured column reference: z (slot_id = 2)
    TExprNode slot_ref_z;
    slot_ref_z.node_type = TExprNodeType::SLOT_REF;
    slot_ref_z.type = gen_type_desc(TPrimitiveType::VARCHAR);
    slot_ref_z.num_children = 0;
    slot_ref_z.__isset.slot_ref = true;
    slot_ref_z.slot_ref.slot_id = 2; // z's slot_id (captured column)
    slot_ref_z.slot_ref.tuple_id = 0;
    slot_ref_z.__set_is_nullable(true);
    ColumnRef* col_z = _objpool.add(new ColumnRef(slot_ref_z));

    // Create length function call: length(z)
    TExprNode length_node;
    length_node.node_type = TExprNodeType::FUNCTION_CALL;
    length_node.type = gen_type_desc(TPrimitiveType::INT);
    length_node.num_children = 1;
    length_node.__isset.fn = true;
    length_node.fn.name.function_name = "length";
    length_node.fn.fid = 30120;
    length_node.fn.__isset.fid = true;
    length_node.fn.binary_type = TFunctionBinaryType::BUILTIN;
    auto* length_expr = _objpool.add(new VectorizedFunctionCallExpr(length_node));
    length_expr->add_child(col_z);

    // Create arithmetic expression: x + y + length(z)
    TExprNode add_node1;
    add_node1.opcode = TExprOpcode::ADD;
    add_node1.child_type = TPrimitiveType::INT;
    add_node1.node_type = TExprNodeType::BINARY_PRED;
    add_node1.num_children = 2;
    add_node1.__isset.opcode = true;
    add_node1.__isset.child_type = true;
    add_node1.type = gen_type_desc(TPrimitiveType::INT);
    auto* add_expr1 = _objpool.add(VectorizedArithmeticExprFactory::from_thrift(add_node1));
    add_expr1->add_child(col_x);
    add_expr1->add_child(col_y);

    TExprNode add_node2;
    add_node2.opcode = TExprOpcode::ADD;
    add_node2.child_type = TPrimitiveType::INT;
    add_node2.node_type = TExprNodeType::BINARY_PRED;
    add_node2.num_children = 2;
    add_node2.__isset.opcode = true;
    add_node2.__isset.child_type = true;
    add_node2.type = gen_type_desc(TPrimitiveType::INT);
    auto* add_expr2 = _objpool.add(VectorizedArithmeticExprFactory::from_thrift(add_node2));
    add_expr2->add_child(add_expr1);
    add_expr2->add_child(length_expr);

    // Build lambda function: lambda_expr, arg_x, arg_y
    lambda_func->add_child(add_expr2); // lambda expression
    lambda_func->add_child(col_x);     // argument x
    lambda_func->add_child(col_y);     // argument y

    // Create ArrayMapExpr: array_map((x,y)->x + y + length(z), col1, col2)
    ArrayMapExpr array_map_expr(TYPE_ARRAY_INT_DESC);
    array_map_expr.clear_children();
    array_map_expr.add_child(lambda_func);
    array_map_expr.add_child(col1_expr);
    array_map_expr.add_child(col2_expr);

    ExprContext exprContext(&array_map_expr);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    // Check LambdaFunction::prepare()
    std::vector<SlotId> ids, arguments;
    lambda_func->get_captured_slot_ids(&ids);
    lambda_func->get_lambda_arguments_ids(&arguments);

    ASSERT_TRUE(arguments.size() == 2 && arguments[0] == 100000 && arguments[1] == 100001);

    ColumnPtr result = array_map_expr.evaluate(&exprContext, cur_chunk.get());

    // Verify results
    // For each row, the lambda function (x,y)->x + y + length(z) is applied to each element
    // Row 0: x=1, y=10, length("abc")=3, result should be 1+10+3=14
    // Row 0: x=2, y=20, length("abc")=3, result should be 2+20+3=25
    // Row 1: x=3, y=30, length("def")=3, result should be 3+30+3=36
    // Row 1: x=4, y=40, length("def")=3, result should be 4+40+3=47
    // Row 2: x=5, y=50, length("ghi")=3, result should be 5+50+3=58
    // Row 2: x=6, y=60, length("ghi")=3, result should be 6+60+3=69

    ASSERT_EQ(3, result->size());
    ASSERT_EQ(14, result->get(0).get_array()[0].get_int32());
    ASSERT_EQ(25, result->get(0).get_array()[1].get_int32());
    ASSERT_EQ(36, result->get(1).get_array()[0].get_int32());
    ASSERT_EQ(47, result->get(1).get_array()[1].get_int32());
    ASSERT_EQ(58, result->get(2).get_array()[0].get_int32());
    ASSERT_EQ(69, result->get(2).get_array()[1].get_int32());

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

// Reproduces fuzz finding a0903_mut_111: a nested array_map over a CONSTANT nested array literal,
// where the inner lambda captures the outer lambda argument. Historically this crashed the BE with
// a SIGSEGV in ArrayMapExpr::evaluate_lambda_expr's get_column_by_slot_id, because the outer
// lambda's captured_slot_ids leaked the inner lambda's argument slot, which is never present in
// the input chunk.
//   array_map(a -> array_map(b -> array_length(a) + b, a), ARRAY<ARRAY<INT>>[[1, 2]])
TEST_F(VectorizedLambdaFunctionExprTest, nested_array_map_captures_outer_arg_const_input) {
    const SlotId kOuterArg = 100000;                                   // a : array<int>
    const SlotId kInnerArg = 100001;                                   // b : int
    TypeDescriptor type_arr_arr_int = array_type(TYPE_ARRAY_INT_DESC); // array<array<int>>

    // Outer input: const ARRAY<ARRAY<INT>>[[1, 2]] (one row).
    auto arr2 = ColumnHelper::create_column(type_arr_arr_int, true);
    arr2->append_datum(DatumArray{Datum(DatumArray{Datum((int32_t)1), Datum((int32_t)2)})});
    auto const_input = ConstColumn::create(std::move(arr2), 1);
    auto* outer_input = new_fake_const_expr(std::move(const_input), type_arr_arr_int);

    // Slot ref helpers (same slot id may be referenced from multiple sites).
    auto make_slot_ref = [&](SlotId slot_id, const TypeDescriptor& type) {
        TExprNode n;
        n.node_type = TExprNodeType::SLOT_REF;
        n.type = type.to_thrift();
        n.num_children = 0;
        n.__isset.slot_ref = true;
        n.slot_ref.slot_id = slot_id;
        n.slot_ref.tuple_id = 0;
        n.__set_is_nullable(true);
        return _objpool.add(new ColumnRef(n));
    };

    // inner lambda body: array_length(a) + b
    TExprNode len_node;
    len_node.node_type = TExprNodeType::FUNCTION_CALL;
    len_node.type = gen_type_desc(TPrimitiveType::INT);
    len_node.num_children = 1;
    len_node.__isset.fn = true;
    len_node.fn.name.function_name = "array_length";
    len_node.fn.fid = 150000;
    len_node.fn.__isset.fid = true;
    len_node.fn.binary_type = TFunctionBinaryType::BUILTIN;
    auto* array_length_expr = _objpool.add(new VectorizedFunctionCallExpr(len_node));
    array_length_expr->add_child(make_slot_ref(kOuterArg, TYPE_ARRAY_INT_DESC));

    TExprNode add_node;
    add_node.opcode = TExprOpcode::ADD;
    add_node.child_type = TPrimitiveType::INT;
    add_node.node_type = TExprNodeType::BINARY_PRED;
    add_node.num_children = 2;
    add_node.__isset.opcode = true;
    add_node.__isset.child_type = true;
    add_node.type = gen_type_desc(TPrimitiveType::INT);
    auto* add_expr = _objpool.add(VectorizedArithmeticExprFactory::from_thrift(add_node));
    add_expr->add_child(array_length_expr);
    add_expr->add_child(make_slot_ref(kInnerArg, TYPE_INT_DESC));

    // inner lambda: b -> array_length(a) + b
    TExprNode tlambda_inner;
    tlambda_inner.opcode = TExprOpcode::ADD;
    tlambda_inner.child_type = TPrimitiveType::INT;
    tlambda_inner.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    tlambda_inner.num_children = 2;
    tlambda_inner.__isset.opcode = true;
    tlambda_inner.__isset.child_type = true;
    tlambda_inner.type = gen_type_desc(TPrimitiveType::INT);
    auto* inner_lambda = _objpool.add(new LambdaFunction(tlambda_inner));
    inner_lambda->add_child(add_expr);
    inner_lambda->add_child(make_slot_ref(kInnerArg, TYPE_INT_DESC));

    // inner array_map: array_map(b -> array_length(a) + b, a)
    auto* inner_map = _objpool.add(new ArrayMapExpr(TYPE_ARRAY_INT_DESC));
    inner_map->clear_children();
    inner_map->add_child(inner_lambda);
    inner_map->add_child(make_slot_ref(kOuterArg, TYPE_ARRAY_INT_DESC));

    // outer lambda: a -> inner_map
    TExprNode tlambda_outer;
    tlambda_outer.opcode = TExprOpcode::ADD;
    tlambda_outer.child_type = TPrimitiveType::INT;
    tlambda_outer.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    tlambda_outer.num_children = 2;
    tlambda_outer.__isset.opcode = true;
    tlambda_outer.__isset.child_type = true;
    tlambda_outer.type = TYPE_ARRAY_INT_DESC.to_thrift();
    auto* outer_lambda = _objpool.add(new LambdaFunction(tlambda_outer));
    outer_lambda->add_child(inner_map);
    outer_lambda->add_child(make_slot_ref(kOuterArg, TYPE_ARRAY_INT_DESC));

    // outer array_map: array_map(a -> ..., [[1,2]])
    ArrayMapExpr outer_map(type_arr_arr_int);
    outer_map.clear_children();
    outer_map.add_child(outer_lambda);
    outer_map.add_child(outer_input);

    ExprContext exprContext(&outer_map);
    std::vector<ExprContext*> expr_ctxs = {&exprContext};
    ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(expr_ctxs, &_runtime_state));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(build_int_column({0}), 999); // dummy single row

    // Must not crash. Expected result: [[array_length([1,2]) + 1, array_length([1,2]) + 2]] = [[3, 4]].
    ColumnPtr result = outer_map.evaluate(&exprContext, chunk.get());
    ASSERT_EQ(1, result->size());
    auto outer_arr = result->get(0).get_array();
    ASSERT_EQ(1, outer_arr.size());
    auto inner_arr = outer_arr[0].get_array();
    ASSERT_EQ(2, inner_arr.size());
    ASSERT_EQ(3, inner_arr[0].get_int32());
    ASSERT_EQ(4, inner_arr[1].get_int32());

    ExprExecutor::close(expr_ctxs, &_runtime_state);
}

// array_map(x -> array_map(y -> 7, [10, 20]), arr): the inner array_map does not depend on x, so ArrayMapExpr extracts
// it as an outer common expression. It reads no column of the chunk, and it was evaluated on the empty chunk of the
// slots the lambda needs, whose result has no rows: "The size of the captured column ... is less than array's size".
// The inner input is a constant, a one-row column (a call over constants need not return a constant) or a one-row NULL;
// an inner lambda that reads the column k keeps the extracted expression on the chunk of the slots the lambda needs.
TEST_F(VectorizedLambdaFunctionExprTest, array_map_extracted_expr_reads_no_column) {
    const SlotId kArr = 1;
    const SlotId kK = 2;
    const SlotId kOuterArg = 100000;
    const SlotId kInnerArg = 100001;
    TypeDescriptor type_arr_arr_int = array_type(TYPE_ARRAY_INT_DESC);

    auto make_slot_ref = [&](SlotId slot_id, const TypeDescriptor& type) {
        TExprNode n;
        n.node_type = TExprNodeType::SLOT_REF;
        n.type = type.to_thrift();
        n.num_children = 0;
        n.__isset.slot_ref = true;
        n.slot_ref.slot_id = slot_id;
        n.slot_ref.tuple_id = 0;
        n.__set_is_nullable(true);
        return _objpool.add(new ColumnRef(n));
    };
    auto make_lambda = [&](Expr* body, SlotId argument, const TypeDescriptor& type) {
        TExprNode t;
        t.opcode = TExprOpcode::ADD;
        t.child_type = TPrimitiveType::INT;
        t.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
        t.num_children = 2;
        t.__isset.opcode = true;
        t.__isset.child_type = true;
        t.type = type.to_thrift();
        auto* lambda = _objpool.add(new LambdaFunction(t));
        lambda->add_child(body);
        lambda->add_child(make_slot_ref(argument, TYPE_INT_DESC));
        return lambda;
    };

    enum class Inner { CONST_ARRAY, ONE_ROW_ARRAY, NULL_ARRAY, READS_K };
    for (Inner inner_kind : {Inner::CONST_ARRAY, Inner::ONE_ROW_ARRAY, Inner::NULL_ARRAY, Inner::READS_K}) {
        for (bool const_input : {true, false}) {
            // inner: array_map(y -> 7, [10, 20]), array_map(y -> 7, NULL) or array_map(y -> k, [10, 20])
            Expr* inner_input = nullptr;
            if (inner_kind == Inner::NULL_ARRAY) {
                auto null_array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
                null_array->append_nulls(1);
                inner_input = new_fake_const_expr(std::move(null_array), TYPE_ARRAY_INT_DESC);
            } else {
                auto inner_array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
                inner_array->append_datum(DatumArray{Datum((int32_t)10), Datum((int32_t)20)});
                if (inner_kind == Inner::ONE_ROW_ARRAY) {
                    inner_input = new_fake_const_expr(std::move(inner_array), TYPE_ARRAY_INT_DESC);
                } else {
                    inner_input =
                            new_fake_const_expr(ConstColumn::create(std::move(inner_array), 1), TYPE_ARRAY_INT_DESC);
                }
            }
            Expr* inner_body = inner_kind == Inner::READS_K
                                       ? static_cast<Expr*>(make_slot_ref(kK, TYPE_INT_DESC))
                                       : _objpool.add(new VectorizedLiteral(create_int_literal_node(7)));
            auto* inner_map = _objpool.add(new ArrayMapExpr(TYPE_ARRAY_INT_DESC));
            inner_map->clear_children();
            inner_map->add_child(make_lambda(inner_body, kInnerArg, TYPE_INT_DESC));
            inner_map->add_child(inner_input);

            ArrayMapExpr outer_map(type_arr_arr_int);
            outer_map.clear_children();
            outer_map.add_child(make_lambda(inner_map, kOuterArg, TYPE_ARRAY_INT_DESC));

            auto chunk = std::make_shared<Chunk>();
            std::vector<size_t> lengths;
            std::vector<int> k_values;
            if (const_input) {
                // SELECT array_map(x -> ..., [1, 2, 3]): one row of a constant array
                auto array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
                array->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)2), Datum((int32_t)3)});
                outer_map.add_child(new_fake_const_expr(ConstColumn::create(std::move(array), 1), TYPE_ARRAY_INT_DESC));
                lengths = {3};
                k_values = {5};
            } else {
                // a column of three rows: [1], [2, 3], []
                chunk->append_column(
                        ColumnTestHelper::build_array_column<int32_t>(TYPE_ARRAY_INT_DESC, false, {{1}, {2, 3}, {}}),
                        kArr);
                outer_map.add_child(make_slot_ref(kArr, TYPE_ARRAY_INT_DESC));
                lengths = {1, 2, 0};
                k_values = {5, 6, 7};
            }
            chunk->append_column(build_int_column(k_values), kK);

            ExprContext context(&outer_map);
            std::vector<ExprContext*> contexts = {&context};
            ASSERT_OK(ExprExecutor::prepare(contexts, &_runtime_state));
            ASSERT_OK(ExprExecutor::open(contexts, &_runtime_state));

            auto result = outer_map.evaluate_checked(&context, chunk.get());
            std::string name = "inner " + std::to_string(static_cast<int>(inner_kind)) +
                               (const_input ? ", constant input" : ", column input");
            ASSERT_TRUE(result.ok()) << name << ": " << result.status();
            ColumnPtr column = result.value();
            ASSERT_EQ(lengths.size(), column->size()) << name;
            for (size_t row = 0; row < lengths.size(); ++row) {
                auto outer = column->get(row).get_array();
                ASSERT_EQ(lengths[row], outer.size()) << name << " row " << row;
                int expected = inner_kind == Inner::READS_K ? k_values[row] : 7;
                for (const auto& element : outer) {
                    if (inner_kind == Inner::NULL_ARRAY) {
                        ASSERT_TRUE(element.is_null()) << name << " row " << row;
                        continue;
                    }
                    auto inner = element.get_array();
                    ASSERT_EQ(2, inner.size()) << name << " row " << row;
                    ASSERT_EQ(expected, inner[0].get_int32()) << name << " row " << row;
                    ASSERT_EQ(expected, inner[1].get_int32()) << name << " row " << row;
                }
            }
            ExprExecutor::close(contexts, &_runtime_state);
        }
    }
}

// Gives each row of the chunk its index: the result tells how many rows an expression was evaluated over. It stands for
// rand() in array_map_nondeterministic_lambda_runs_per_element.
class RowIndexExpr final : public Expr {
public:
    explicit RowIndexExpr(const TExprNode& node) : Expr(node) {}

    StatusOr<ColumnPtr> evaluate_checked(ExprContext*, Chunk* chunk) override {
        auto column = Int32Column::create();
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            column->append(static_cast<int32_t>(i));
        }
        return column;
    }

    Expr* clone(ObjectPool*) const override { return nullptr; }
};

// A lambda that calls a nondeterministic function (rand()) is evaluated for every element of every row. A deterministic
// lambda that reads no argument is evaluated once: array_map(x -> <row index>, [10, 20, 30]) gives [0, 0, 0]; nested,
// the inner array_map is extracted and evaluated once for all rows. Marked nondeterministic, as the FE marks a lambda
// that calls rand(), nothing is extracted and the row index counts the elements.
TEST_F(VectorizedLambdaFunctionExprTest, array_map_nondeterministic_lambda_runs_per_element) {
    const SlotId kArr = 1;
    const SlotId kOuterArg = 100000;
    const SlotId kInnerArg = 100001;
    TypeDescriptor type_arr_arr_int = array_type(TYPE_ARRAY_INT_DESC);

    auto make_slot_ref = [&](SlotId slot_id, const TypeDescriptor& type) {
        TExprNode n;
        n.node_type = TExprNodeType::SLOT_REF;
        n.type = type.to_thrift();
        n.num_children = 0;
        n.__isset.slot_ref = true;
        n.slot_ref.slot_id = slot_id;
        n.slot_ref.tuple_id = 0;
        n.__set_is_nullable(true);
        return _objpool.add(new ColumnRef(n));
    };
    auto make_lambda = [&](Expr* body, SlotId argument, const TypeDescriptor& type, bool nondeterministic) {
        TExprNode t;
        t.opcode = TExprOpcode::ADD;
        t.child_type = TPrimitiveType::INT;
        t.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
        t.num_children = 2;
        t.__isset.opcode = true;
        t.__isset.child_type = true;
        t.type = type.to_thrift();
        t.__set_is_nondeterministic(nondeterministic);
        auto* lambda = _objpool.add(new LambdaFunction(t));
        lambda->add_child(body);
        lambda->add_child(make_slot_ref(argument, TYPE_INT_DESC));
        return lambda;
    };
    auto row_index = [&]() {
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_num_children(0);
        node.__set_type(TYPE_INT_DESC.to_thrift());
        return _objpool.add(new RowIndexExpr(node));
    };
    auto const_array = [&](const std::vector<int32_t>& values) {
        auto array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
        DatumArray datums;
        for (int32_t v : values) {
            datums.emplace_back(v);
        }
        array->append_datum(datums);
        return new_fake_const_expr(ConstColumn::create(std::move(array), 1), TYPE_ARRAY_INT_DESC);
    };
    auto evaluate = [&](ArrayMapExpr* map, Chunk* chunk) -> StatusOr<ColumnPtr> {
        ExprContext context(map);
        std::vector<ExprContext*> contexts = {&context};
        RETURN_IF_ERROR(ExprExecutor::prepare(contexts, &_runtime_state));
        RETURN_IF_ERROR(ExprExecutor::open(contexts, &_runtime_state));
        auto result = map->evaluate_checked(&context, chunk);
        ExprExecutor::close(contexts, &_runtime_state);
        return result;
    };

    for (bool nondeterministic : {false, true}) {
        std::string name = nondeterministic ? "nondeterministic" : "deterministic";

        // array_map(x -> <row index>, [10, 20, 30])
        ArrayMapExpr map(TYPE_ARRAY_INT_DESC);
        map.clear_children();
        map.add_child(make_lambda(row_index(), kOuterArg, TYPE_INT_DESC, nondeterministic));
        map.add_child(const_array({10, 20, 30}));
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(build_int_column({0}), 999);
        auto result = evaluate(&map, chunk.get());
        ASSERT_TRUE(result.ok()) << name << ": " << result.status();
        auto values = result.value()->get(0).get_array();
        ASSERT_EQ(3, values.size()) << name;
        for (int i = 0; i < 3; ++i) {
            ASSERT_EQ(nondeterministic ? i : 0, values[i].get_int32()) << name << " element " << i;
        }

        // array_map(x -> array_map(y -> <row index>, [10, 20]), arr) over [1], [2, 3]
        auto* inner_map = _objpool.add(new ArrayMapExpr(TYPE_ARRAY_INT_DESC));
        inner_map->clear_children();
        inner_map->add_child(make_lambda(row_index(), kInnerArg, TYPE_INT_DESC, nondeterministic));
        inner_map->add_child(const_array({10, 20}));
        auto* outer_lambda = make_lambda(inner_map, kOuterArg, TYPE_ARRAY_INT_DESC, nondeterministic);
        ArrayMapExpr outer_map(type_arr_arr_int);
        outer_map.clear_children();
        outer_map.add_child(outer_lambda);
        outer_map.add_child(make_slot_ref(kArr, TYPE_ARRAY_INT_DESC));
        auto array_chunk = std::make_shared<Chunk>();
        array_chunk->append_column(
                ColumnTestHelper::build_array_column<int32_t>(TYPE_ARRAY_INT_DESC, false, {{1}, {2, 3}}), kArr);
        result = evaluate(&outer_map, array_chunk.get());
        ASSERT_TRUE(result.ok()) << name << ": " << result.status();
        // the inner array_map stays in the nondeterministic lambda, and is extracted from the other
        ASSERT_EQ(nondeterministic, outer_lambda->get_child(0) == inner_map) << name;
        std::vector<std::vector<std::vector<int32_t>>> expected =
                nondeterministic ? std::vector<std::vector<std::vector<int32_t>>>{{{0, 1}}, {{2, 3}, {4, 5}}}
                                 : std::vector<std::vector<std::vector<int32_t>>>{{{0, 0}}, {{0, 0}, {0, 0}}};
        ColumnPtr column = result.value();
        ASSERT_EQ(expected.size(), column->size()) << name;
        for (size_t row = 0; row < expected.size(); ++row) {
            auto outer = column->get(row).get_array();
            ASSERT_EQ(expected[row].size(), outer.size()) << name << " row " << row;
            for (size_t i = 0; i < outer.size(); ++i) {
                auto inner = outer[i].get_array();
                ASSERT_EQ(expected[row][i].size(), inner.size()) << name << " row " << row;
                for (size_t j = 0; j < inner.size(); ++j) {
                    ASSERT_EQ(expected[row][i][j], inner[j].get_int32()) << name << " row " << row << " element " << i;
                }
            }
        }
    }
}

// array_map(x -> x + length(z), arr): length(z) does not depend on x, so ArrayMapExpr normally extracts it and
// evaluates it for every row of the chunk, also for rows whose array is empty. With ALLOW_THROW_EXCEPTION such a row
// could fail the query although it never runs the lambda, so the expression must stay inside the lambda.
TEST_F(VectorizedLambdaFunctionExprTest, array_map_keeps_outer_expr_in_lambda_in_throw_mode) {
    for (bool allow_throw : {false, true}) {
        TQueryOptions query_options;
        query_options.__set_allow_throw_exception(allow_throw);
        RuntimeState state(TUniqueId(), query_options, TQueryGlobals(), nullptr);

        auto make_slot_ref = [&](SlotId slot_id, TPrimitiveType::type type) {
            TExprNode n;
            n.node_type = TExprNodeType::SLOT_REF;
            n.type = gen_type_desc(type);
            n.num_children = 0;
            n.__isset.slot_ref = true;
            n.slot_ref.slot_id = slot_id;
            n.slot_ref.tuple_id = 0;
            n.__set_is_nullable(true);
            return _objpool.add(new ColumnRef(n));
        };

        TExprNode length_node;
        length_node.node_type = TExprNodeType::FUNCTION_CALL;
        length_node.type = gen_type_desc(TPrimitiveType::INT);
        length_node.num_children = 1;
        length_node.__isset.fn = true;
        length_node.fn.name.function_name = "length";
        length_node.fn.fid = 30120;
        length_node.fn.__isset.fid = true;
        length_node.fn.binary_type = TFunctionBinaryType::BUILTIN;
        auto* length_expr = _objpool.add(new VectorizedFunctionCallExpr(length_node));
        length_expr->add_child(make_slot_ref(2, TPrimitiveType::VARCHAR));

        TExprNode add_node;
        add_node.opcode = TExprOpcode::ADD;
        add_node.child_type = TPrimitiveType::INT;
        add_node.node_type = TExprNodeType::BINARY_PRED;
        add_node.num_children = 2;
        add_node.__isset.opcode = true;
        add_node.__isset.child_type = true;
        add_node.type = gen_type_desc(TPrimitiveType::INT);
        auto* add_expr = _objpool.add(VectorizedArithmeticExprFactory::from_thrift(add_node));
        add_expr->add_child(make_slot_ref(100000, TPrimitiveType::INT));
        add_expr->add_child(length_expr);

        TExprNode tlambda_func;
        tlambda_func.opcode = TExprOpcode::ADD;
        tlambda_func.child_type = TPrimitiveType::INT;
        tlambda_func.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
        tlambda_func.num_children = 2;
        tlambda_func.__isset.opcode = true;
        tlambda_func.__isset.child_type = true;
        tlambda_func.type = gen_type_desc(TPrimitiveType::INT);
        auto* lambda_func = _objpool.add(new LambdaFunction(tlambda_func));
        lambda_func->add_child(add_expr);
        lambda_func->add_child(make_slot_ref(100000, TPrimitiveType::INT));

        // [1, 2], [], [5]
        auto array = ColumnTestHelper::build_array_column<int32_t>(TYPE_ARRAY_INT_DESC, false, {{1, 2}, {}, {5}});
        ArrayMapExpr array_map_expr(TYPE_ARRAY_INT_DESC);
        array_map_expr.clear_children();
        array_map_expr.add_child(lambda_func);
        array_map_expr.add_child(new_fake_const_expr(std::move(array), TYPE_ARRAY_INT_DESC));

        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnTestHelper::build_column<Slice>({"abc", "de", "f"}), 2);

        ExprContext expr_ctx(&array_map_expr);
        std::vector<ExprContext*> expr_ctxs = {&expr_ctx};
        ASSERT_OK(ExprExecutor::prepare(expr_ctxs, &state));
        ASSERT_OK(ExprExecutor::open(expr_ctxs, &state));

        // the extracted expression is replaced by a reference to its precomputed column
        ASSERT_EQ(allow_throw, add_expr->get_child(1) == length_expr) << "allow_throw=" << allow_throw;

        ColumnPtr result = array_map_expr.evaluate(&expr_ctx, chunk.get());
        ASSERT_EQ(3, result->size());
        ASSERT_EQ(4, result->get(0).get_array()[0].get_int32());
        ASSERT_EQ(5, result->get(0).get_array()[1].get_int32());
        ASSERT_EQ(0, result->get(1).get_array().size());
        ASSERT_EQ(6, result->get(2).get_array()[0].get_int32());

        ExprExecutor::close(expr_ctxs, &state);
    }
}

// Regression test for the destruction-order use-after-free in ArrayMapExpr::close.
//
// LambdaFunction::extract_outer_common_exprs replaces lambda-independent subtrees (here length(z)) with
// ColumnRefs created at prepare time. They used to be added to RuntimeState::obj_pool() AFTER the
// ExprContext (created at plan-init time), and ObjectPool::clear() destroys in reverse order, so they were
// freed before the ExprContext. An ExprContext that nobody closed explicitly (e.g. the common-expr contexts
// of SelectOperatorFactory) then closed itself in ~ExprContext through freed children.
// Before the fix this test is a heap-use-after-free under ASAN; after the fix it is clean.
TEST_F(VectorizedLambdaFunctionExprTest, unclosed_ctx_destroyed_with_runtime_state_pool) {
    auto state = std::make_unique<RuntimeState>();
    ObjectPool* state_pool = state->obj_pool();

    TypeDescriptor type_arr_int = array_type(TYPE_INT);

    auto make_slot_ref = [](SlotId id, TPrimitiveType::type t) {
        TExprNode n;
        n.node_type = TExprNodeType::SLOT_REF;
        n.type = gen_type_desc(t);
        n.num_children = 0;
        n.__isset.slot_ref = true;
        n.slot_ref.slot_id = id;
        n.slot_ref.tuple_id = 0;
        n.__set_is_nullable(true);
        return n;
    };

    // Build the tree exactly like Expr::create_tree_from_thrift: nodes first, ExprContext last, all in the
    // RuntimeState pool.
    auto array_col = ColumnHelper::create_column(type_arr_int, false);
    array_col->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)2)});
    auto* input = new_fake_const_expr(std::move(array_col), type_arr_int); // lives in the fixture pool

    auto* col_x = state_pool->add(new ColumnRef(make_slot_ref(100000, TPrimitiveType::INT)));
    auto* col_x_arg = state_pool->add(new ColumnRef(make_slot_ref(100000, TPrimitiveType::INT)));
    auto* col_z = state_pool->add(new ColumnRef(make_slot_ref(2, TPrimitiveType::VARCHAR)));

    TExprNode length_node;
    length_node.node_type = TExprNodeType::FUNCTION_CALL;
    length_node.type = gen_type_desc(TPrimitiveType::INT);
    length_node.num_children = 1;
    length_node.__isset.fn = true;
    length_node.fn.name.function_name = "length";
    length_node.fn.fid = 30120;
    length_node.fn.__isset.fid = true;
    length_node.fn.binary_type = TFunctionBinaryType::BUILTIN;
    auto* length_expr = state_pool->add(new VectorizedFunctionCallExpr(length_node)); // independent of x
    length_expr->add_child(col_z);

    TExprNode add_node;
    add_node.opcode = TExprOpcode::ADD;
    add_node.child_type = TPrimitiveType::INT;
    add_node.node_type = TExprNodeType::BINARY_PRED;
    add_node.num_children = 2;
    add_node.__isset.opcode = true;
    add_node.__isset.child_type = true;
    add_node.type = gen_type_desc(TPrimitiveType::INT);
    auto* add_expr = state_pool->add(VectorizedArithmeticExprFactory::from_thrift(add_node));
    add_expr->add_child(col_x);
    add_expr->add_child(length_expr); // gets replaced by a prepare-time ColumnRef

    TExprNode tlambda;
    tlambda.opcode = TExprOpcode::ADD;
    tlambda.child_type = TPrimitiveType::INT;
    tlambda.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    tlambda.num_children = 2; // lambda body + 1 argument
    tlambda.__isset.opcode = true;
    tlambda.__isset.child_type = true;
    tlambda.type = gen_type_desc(TPrimitiveType::INT);
    auto* lambda = state_pool->add(new LambdaFunction(tlambda));
    lambda->add_child(add_expr);
    lambda->add_child(col_x_arg);

    auto* array_map = state_pool->add(new ArrayMapExpr(type_arr_int));
    array_map->clear_children();
    array_map->add_child(lambda);
    array_map->add_child(input);

    ExprContext* ctx = state_pool->add(new ExprContext(array_map)); // last, as in create_tree_from_thrift

    ASSERT_OK(ctx->prepare(state.get()));
    ASSERT_OK(ctx->open(state.get()));
    // The extraction really happened: length(z) was replaced in the lambda body.
    ASSERT_NE(length_expr, add_expr->get_child(1));

    // Deliberately DO NOT close ctx. Destroying the RuntimeState clears its pool in reverse order and
    // runs ~ExprContext -> close() -> Expr::close over the (possibly dangling) children.
    state.reset();
}

// A constant array and a nullable array as the arguments of one lambda, in both orders.
TEST_F(VectorizedLambdaFunctionExprTest, array_map_const_and_nullable_arguments) {
    auto slot = [&](SlotId id) {
        TExprNode node;
        node.node_type = TExprNodeType::SLOT_REF;
        node.type = gen_type_desc(TPrimitiveType::INT);
        node.num_children = 0;
        node.__isset.slot_ref = true;
        node.slot_ref.slot_id = id;
        node.slot_ref.tuple_id = 0;
        node.__set_is_nullable(true);
        return _objpool.add(new ColumnRef(node));
    };
    // (x, y) -> body, where body is x + y, or a literal when `independent`
    auto make_lambda = [&](bool independent) {
        TExprNode node;
        node.opcode = TExprOpcode::ADD;
        node.child_type = TPrimitiveType::INT;
        node.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
        node.num_children = 3;
        node.__isset.opcode = true;
        node.__isset.child_type = true;
        node.type = gen_type_desc(TPrimitiveType::INT);
        auto* lambda = _objpool.add(new LambdaFunction(node));
        if (independent) {
            lambda->add_child(_objpool.add(new VectorizedLiteral(create_int_literal_node(7))));
        } else {
            TExprNode add_node = create_expr_node();
            add_node.type = gen_type_desc(TPrimitiveType::INT);
            auto* add = _objpool.add(VectorizedArithmeticExprFactory::from_thrift(add_node));
            add->add_child(slot(100000));
            add->add_child(slot(100001));
            lambda->add_child(add);
        }
        lambda->add_child(slot(100000));
        lambda->add_child(slot(100001));
        return lambda;
    };

    // Every other row is null, starting with the first or the second one.
    auto make_nullable = [&](int first_null) {
        auto nullable = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        for (int32_t row = 0; row < 4; row++) {
            if (row % 2 == first_null) {
                nullable->append_datum(Datum{});
            } else {
                nullable->append_datum(DatumArray{Datum(row), Datum(row + 1)});
            }
        }
        return new_fake_const_expr(std::move(nullable), TYPE_ARRAY_INT_DESC);
    };
    FakeConstExpr* nullable_exprs[] = {make_nullable(0), make_nullable(1)};
    const std::string expected[2][2] = {{"[NULL, [11,22], NULL, [13,24]]", "[NULL, [7,7], NULL, [7,7]]"},
                                        {"[[10,21], NULL, [12,23], NULL]", "[[7,7], NULL, [7,7], NULL]"}};
    auto data = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
    data->append_datum(DatumArray{Datum((int32_t)10), Datum((int32_t)20)});
    auto* const_expr = new_fake_const_expr(ConstColumn::create(std::move(data), 4), TYPE_ARRAY_INT_DESC);

    auto chunk = std::make_shared<Chunk>();
    std::vector<int> values = {1, 1, 1, 1};
    chunk->append_column(build_int_column(values), 1);
    for (int i = 0; i < 8; i++) {
        const int first_null = i & 1;
        const bool const_first = i & 2;
        const bool independent = i & 4;
        auto* nullable_expr = nullable_exprs[first_null];
        ArrayMapExpr array_map_expr(TYPE_ARRAY_INT_DESC);
        array_map_expr.clear_children();
        array_map_expr.add_child(make_lambda(independent));
        array_map_expr.add_child(const_first ? const_expr : nullable_expr);
        array_map_expr.add_child(const_first ? nullable_expr : const_expr);
        ExprContext context(&array_map_expr);
        std::vector<ExprContext*> contexts = {&context};
        ASSERT_OK(ExprExecutor::prepare(contexts, &_runtime_state));
        ASSERT_OK(ExprExecutor::open(contexts, &_runtime_state));
        ASSIGN_OR_ABORT(auto result, array_map_expr.evaluate_checked(&context, chunk.get()));
        result->check_or_die();
        EXPECT_EQ(expected[first_null][independent], result->debug_string()) << "const_first=" << const_first;
        ExprExecutor::close(contexts, &_runtime_state);
    }
}

// One argument is null in a row where the other one has a value. The value belongs to the input chunk, and other
// expressions read it.
TEST_F(VectorizedLambdaFunctionExprTest, array_map_does_not_change_its_arguments) {
    auto slot = [&](SlotId id) {
        TExprNode node;
        node.node_type = TExprNodeType::SLOT_REF;
        node.type = gen_type_desc(TPrimitiveType::INT);
        node.num_children = 0;
        node.__isset.slot_ref = true;
        node.slot_ref.slot_id = id;
        node.slot_ref.tuple_id = 0;
        node.__set_is_nullable(true);
        return _objpool.add(new ColumnRef(node));
    };
    TExprNode node;
    node.opcode = TExprOpcode::ADD;
    node.child_type = TPrimitiveType::INT;
    node.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    node.num_children = 3;
    node.__isset.opcode = true;
    node.__isset.child_type = true;
    node.type = gen_type_desc(TPrimitiveType::INT);
    auto* lambda = _objpool.add(new LambdaFunction(node));
    lambda->add_child(slot(100000));
    lambda->add_child(slot(100000));
    lambda->add_child(slot(100001));

    auto left = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    left->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)2)});
    left->append_datum(DatumArray{Datum((int32_t)3)});
    auto right = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    right->append_datum(Datum{});
    right->append_datum(DatumArray{Datum((int32_t)4)});
    auto* left_expr = new_fake_const_expr(std::move(left), TYPE_ARRAY_INT_DESC);
    auto* right_expr = new_fake_const_expr(std::move(right), TYPE_ARRAY_INT_DESC);

    ArrayMapExpr array_map_expr(TYPE_ARRAY_INT_DESC);
    array_map_expr.clear_children();
    array_map_expr.add_child(lambda);
    array_map_expr.add_child(left_expr);
    array_map_expr.add_child(right_expr);
    ExprContext context(&array_map_expr);
    std::vector<ExprContext*> contexts = {&context};
    ASSERT_OK(ExprExecutor::prepare(contexts, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(contexts, &_runtime_state));
    auto chunk = std::make_shared<Chunk>();
    std::vector<int> values = {1, 1};
    chunk->append_column(build_int_column(values), 1);
    ASSIGN_OR_ABORT(auto result, array_map_expr.evaluate_checked(&context, chunk.get()));
    EXPECT_EQ("[NULL, [3]]", result->debug_string());
    EXPECT_EQ("[[1,2], [3]]", left_expr->_column->debug_string());
    ExprExecutor::close(contexts, &_runtime_state);
}

} // namespace starrocks
