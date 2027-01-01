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

#include "exprs/array_sort_lambda_expr.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "common/object_pool.h"
#include "exprs/arithmetic_expr.h"
#include "exprs/array_map_expr.h"
#include "exprs/binary_predicate.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/function_call_expr.h"
#include "exprs/lambda_function.h"
#include "exprs/mock_vectorized_expr.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "types/datum.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

namespace starrocks {

class ArraySortLambdaExprTest : public ::testing::Test {
protected:
    static constexpr SlotId kArgX = 100000;
    static constexpr SlotId kArgY = 100001;
    static constexpr size_t kNumRows = 3;

    // An array<int> column with kNumRows rows of [4, 1, 3]. Non-nullable, so evaluation never
    // has to touch the shared column in place.
    Expr* make_array_expr() {
        auto array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
        for (size_t i = 0; i < kNumRows; ++i) {
            array->append_datum(DatumArray{Datum((int32_t)4), Datum((int32_t)1), Datum((int32_t)3)});
        }
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_num_children(0);
        node.__set_type(TYPE_ARRAY_INT_DESC.to_thrift());
        auto* expr = _pool.add(new FakeConstExpr(node));
        expr->_column = std::move(array);
        return expr;
    }

    ColumnRef* make_arg_ref(SlotId slot_id) {
        TExprNode slot_ref;
        slot_ref.node_type = TExprNodeType::SLOT_REF;
        slot_ref.type = gen_type_desc(TPrimitiveType::INT);
        slot_ref.num_children = 0;
        slot_ref.__isset.slot_ref = true;
        slot_ref.slot_ref.slot_id = slot_id;
        slot_ref.slot_ref.tuple_id = 0;
        slot_ref.__set_is_nullable(true);
        return _pool.add(new ColumnRef(slot_ref));
    }

    // (x, y) -> x <op> y
    LambdaFunction* make_comparator(TExprOpcode::type op) {
        TExprNode pred_node;
        pred_node.node_type = TExprNodeType::BINARY_PRED;
        pred_node.opcode = op;
        pred_node.child_type = TPrimitiveType::INT;
        pred_node.num_children = 2;
        pred_node.__isset.opcode = true;
        pred_node.__isset.child_type = true;
        pred_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        Expr* pred = _pool.add(VectorizedBinaryPredicateFactory::from_thrift(pred_node));
        pred->add_child(make_arg_ref(kArgX));
        pred->add_child(make_arg_ref(kArgY));

        TExprNode lambda_node;
        lambda_node.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
        lambda_node.num_children = 3;
        lambda_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        auto* lambda = _pool.add(new LambdaFunction(lambda_node));
        lambda->add_child(pred);
        lambda->add_child(make_arg_ref(kArgX));
        lambda->add_child(make_arg_ref(kArgY));
        return lambda;
    }

    // array_sort(array, (x, y) -> x <op> y)
    ArraySortLambdaExpr* make_array_sort(TExprOpcode::type op) {
        auto* expr = _pool.add(new ArraySortLambdaExpr(TYPE_ARRAY_INT_DESC));
        expr->add_child(make_array_expr());
        expr->add_child(make_comparator(op));
        return expr;
    }

    // A chunk whose row count matches the array column (the array itself is produced by the
    // fake const expr, so the chunk only needs a column for the row count).
    static std::shared_ptr<Chunk> make_chunk() {
        auto chunk = std::make_shared<Chunk>();
        auto rows = Int32Column::create();
        for (size_t i = 0; i < kNumRows; ++i) {
            rows->append(static_cast<int32_t>(i));
        }
        chunk->append_column(std::move(rows), 1);
        return chunk;
    }

    // Evaluate `expr` from `num_threads` threads at once, each through its own cloned
    // ExprContext, the way the pipeline drivers of one fragment share a single Expr tree.
    template <typename Check>
    void evaluate_concurrently(ArraySortLambdaExpr* expr, int num_threads, int iterations, Check check) {
        ExprContext root_ctx(expr);
        std::vector<ExprContext*> ctxs = {&root_ctx};
        ASSERT_OK(ExprExecutor::prepare(ctxs, &_runtime_state));
        ASSERT_OK(ExprExecutor::open(ctxs, &_runtime_state));

        std::vector<ExprContext*> clones(num_threads, nullptr);
        for (auto& clone : clones) {
            ASSERT_OK(root_ctx.clone(&_runtime_state, &_pool, &clone));
        }

        std::atomic<int> failures{0};
        std::vector<std::thread> threads;
        threads.reserve(num_threads);
        for (int t = 0; t < num_threads; ++t) {
            threads.emplace_back([&, t]() {
                auto chunk = make_chunk();
                for (int i = 0; i < iterations; ++i) {
                    // Drop the "already validated" mark so that every iteration re-runs the
                    // validation and re-publishes its verdict while the other threads read it;
                    // otherwise only the first pass of each thread would exercise that window.
                    expr->_comparator_validated = false;
                    if (!check(clones[t]->evaluate(expr, chunk.get()))) {
                        failures.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        ASSERT_EQ(0, failures.load());

        for (auto* clone : clones) {
            ExprExecutor::close(clone, &_runtime_state);
        }
        ExprExecutor::close(ctxs, &_runtime_state);
    }

    RuntimeState _runtime_state;
    ObjectPool _pool;
};

// The comparator validation used to cache its verdict, including an error Status, in members
// of the Expr. The Expr tree is shared by every driver of a fragment, so with an invalid
// comparator one driver assigned the cached Status (freeing its previous state) while another
// copied it out to return it: a heap use-after-free. Every driver must now get the error back
// without the Expr publishing shared mutable state.
TEST_F(ArraySortLambdaExprTest, invalid_comparator_rejected_concurrently) {
    // x <= y is reflexive, which strict weak ordering forbids.
    auto* expr = make_array_sort(TExprOpcode::LE);
    evaluate_concurrently(expr, 8, 200, [](const StatusOr<ColumnPtr>& result) {
        return !result.ok() && result.status().is_invalid_argument() &&
               result.status().message().find("irreflexivity") != std::string::npos;
    });
}

// A valid comparator is validated once and every driver keeps producing sorted arrays.
TEST_F(ArraySortLambdaExprTest, valid_comparator_sorts_concurrently) {
    auto* expr = make_array_sort(TExprOpcode::LT);
    evaluate_concurrently(expr, 8, 200, [](const StatusOr<ColumnPtr>& result) {
        if (!result.ok() || result.value()->size() != kNumRows) {
            return false;
        }
        for (size_t row = 0; row < kNumRows; ++row) {
            auto sorted = result.value()->get(row).get_array();
            if (sorted.size() != 3 || sorted[0].get_int32() != 1 || sorted[1].get_int32() != 3 ||
                sorted[2].get_int32() != 4) {
                return false;
            }
        }
        return true;
    });
}

// A failed validation must not poison the Expr: the same tree still rejects the comparator on
// the next chunk with the same error instead of returning a stale or an OK verdict.
TEST_F(ArraySortLambdaExprTest, invalid_comparator_error_is_not_cached) {
    auto* expr = make_array_sort(TExprOpcode::LE);
    ExprContext ctx(expr);
    std::vector<ExprContext*> ctxs = {&ctx};
    ASSERT_OK(ExprExecutor::prepare(ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(ctxs, &_runtime_state));
    auto chunk = make_chunk();
    for (int i = 0; i < 3; ++i) {
        auto result = ctx.evaluate(expr, chunk.get());
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().is_invalid_argument()) << result.status();
        ASSERT_NE(std::string::npos, result.status().message().find("irreflexivity")) << result.status();
    }
    ExprExecutor::close(ctxs, &_runtime_state);
}

// A NULL array stays NULL, it is not an empty array.
TEST_F(ArraySortLambdaExprTest, null_array_stays_null) {
    // A chunk of a single row takes the path that sorts into a ConstColumn.
    for (const size_t num_rows : {size_t(3), size_t(1)}) {
        auto array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
        auto rows = Int32Column::create();
        for (size_t i = 0; i < num_rows; ++i) {
            if (i == 0) {
                array->append_nulls(1);
            } else {
                array->append_datum(DatumArray{Datum((int32_t)4), Datum((int32_t)1), Datum((int32_t)3)});
            }
            rows->append(static_cast<int32_t>(i));
        }
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(std::move(rows), 1);

        auto* expr = make_array_sort(TExprOpcode::LT);
        down_cast<FakeConstExpr*>(expr->get_child(0))->_column = std::move(array);
        ExprContext ctx(expr);
        std::vector<ExprContext*> ctxs = {&ctx};
        ASSERT_OK(ExprExecutor::prepare(ctxs, &_runtime_state));
        ASSERT_OK(ExprExecutor::open(ctxs, &_runtime_state));
        auto result = ctx.evaluate(expr, chunk.get());
        ASSERT_OK(result.status());
        ASSERT_EQ(num_rows, result.value()->size());
        EXPECT_EQ("NULL", result.value()->debug_item(0));
        for (size_t i = 1; i < num_rows; ++i) {
            EXPECT_EQ("[1,3,4]", result.value()->debug_item(i));
        }
        ExprExecutor::close(ctxs, &_runtime_state);
    }
}

// Same defect as ArrayMapExpr::get_slot_ids, in ArraySortLambdaExpr: a comparator lambda whose
// body contains a nested array_map that captures the comparator argument. The nested array_map
// extracts array_length(x) as a common expression under a synthetic slot id, which used to leak
// through the comparator lambda's captured slots and be looked up via Chunk::get_column_by_slot_id
// on the input chunk, crashing the BE. Reachable from SQL as
//   array_sort(arr_of_arrays, (x, y) -> array_length(array_map(z -> array_length(x) + z, x)) < array_length(y))
// Must not crash.
TEST_F(ArraySortLambdaExprTest, nested_array_map_in_comparator_captures_arg) {
    const SlotId kZ = 100002;                                     // inner array_map argument
    TypeDescriptor int_arr_arr = array_type(TYPE_ARRAY_INT_DESC); // array<array<int>> (sorted array)

    // Sorted array column: 2 rows, each an array<array<int>> = [[4,4],[1],[3,3,3]].
    auto array = ColumnHelper::create_column(int_arr_arr, false);
    for (size_t i = 0; i < 2; ++i) {
        array->append_datum(DatumArray{Datum(DatumArray{Datum((int32_t)4), Datum((int32_t)4)}),
                                       Datum(DatumArray{Datum((int32_t)1)}),
                                       Datum(DatumArray{Datum((int32_t)3), Datum((int32_t)3), Datum((int32_t)3)})});
    }
    TExprNode arr_node;
    arr_node.__set_node_type(TExprNodeType::INT_LITERAL);
    arr_node.__set_num_children(0);
    arr_node.__set_type(int_arr_arr.to_thrift());
    auto* array_expr = _pool.add(new FakeConstExpr(arr_node));
    array_expr->_column = std::move(array);

    auto slot_ref = [&](SlotId id, const TypeDescriptor& type) {
        TExprNode n;
        n.node_type = TExprNodeType::SLOT_REF;
        n.type = type.to_thrift();
        n.num_children = 0;
        n.__isset.slot_ref = true;
        n.slot_ref.slot_id = id;
        n.slot_ref.tuple_id = 0;
        n.__set_is_nullable(true);
        return _pool.add(new ColumnRef(n));
    };
    auto array_length = [&](Expr* child) {
        TExprNode n;
        n.node_type = TExprNodeType::FUNCTION_CALL;
        n.type = gen_type_desc(TPrimitiveType::INT);
        n.num_children = 1;
        n.__isset.fn = true;
        n.fn.name.function_name = "array_length";
        n.fn.fid = 150000;
        n.fn.__isset.fid = true;
        n.fn.binary_type = TFunctionBinaryType::BUILTIN;
        auto* e = _pool.add(new VectorizedFunctionCallExpr(n));
        e->add_child(child);
        return e;
    };

    // nested array_map(z -> array_length(x) + z, x) capturing the comparator arg x (kArgX).
    TExprNode add_node;
    add_node.opcode = TExprOpcode::ADD;
    add_node.child_type = TPrimitiveType::INT;
    add_node.node_type = TExprNodeType::BINARY_PRED;
    add_node.num_children = 2;
    add_node.__isset.opcode = true;
    add_node.__isset.child_type = true;
    add_node.type = gen_type_desc(TPrimitiveType::INT);
    auto* add_expr = _pool.add(VectorizedArithmeticExprFactory::from_thrift(add_node));
    add_expr->add_child(array_length(slot_ref(kArgX, TYPE_ARRAY_INT_DESC)));
    add_expr->add_child(slot_ref(kZ, TYPE_INT_DESC));

    TExprNode tlambda_inner;
    tlambda_inner.opcode = TExprOpcode::ADD;
    tlambda_inner.child_type = TPrimitiveType::INT;
    tlambda_inner.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    tlambda_inner.num_children = 2;
    tlambda_inner.__isset.opcode = true;
    tlambda_inner.__isset.child_type = true;
    tlambda_inner.type = gen_type_desc(TPrimitiveType::INT);
    auto* inner_lambda = _pool.add(new LambdaFunction(tlambda_inner));
    inner_lambda->add_child(add_expr);
    inner_lambda->add_child(slot_ref(kZ, TYPE_INT_DESC));

    auto* inner_map = _pool.add(new ArrayMapExpr(TYPE_ARRAY_INT_DESC));
    inner_map->clear_children();
    inner_map->add_child(inner_lambda);
    inner_map->add_child(slot_ref(kArgX, TYPE_ARRAY_INT_DESC));

    // comparator body: array_length(inner_map) < array_length(y)
    TExprNode lt_node;
    lt_node.node_type = TExprNodeType::BINARY_PRED;
    lt_node.opcode = TExprOpcode::LT;
    lt_node.child_type = TPrimitiveType::INT;
    lt_node.num_children = 2;
    lt_node.__isset.opcode = true;
    lt_node.__isset.child_type = true;
    lt_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    auto* lt = _pool.add(VectorizedBinaryPredicateFactory::from_thrift(lt_node));
    lt->add_child(array_length(inner_map));
    lt->add_child(array_length(slot_ref(kArgY, TYPE_ARRAY_INT_DESC)));

    TExprNode lambda_node;
    lambda_node.node_type = TExprNodeType::LAMBDA_FUNCTION_EXPR;
    lambda_node.num_children = 3; // body + 2 args
    lambda_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    auto* comparator = _pool.add(new LambdaFunction(lambda_node));
    comparator->add_child(lt);
    comparator->add_child(slot_ref(kArgX, TYPE_ARRAY_INT_DESC));
    comparator->add_child(slot_ref(kArgY, TYPE_ARRAY_INT_DESC));

    auto* expr = _pool.add(new ArraySortLambdaExpr(int_arr_arr));
    expr->add_child(array_expr);
    expr->add_child(comparator);

    ExprContext ctx(expr);
    std::vector<ExprContext*> ctxs = {&ctx};
    ASSERT_OK(ExprExecutor::prepare(ctxs, &_runtime_state));
    ASSERT_OK(ExprExecutor::open(ctxs, &_runtime_state));

    auto chunk = std::make_shared<Chunk>();
    auto rows = ColumnTestHelper::build_column<int32_t>({0, 1});
    chunk->append_column(std::move(rows), 1);
    ColumnPtr result = expr->evaluate(&ctx, chunk.get()); // must not crash
    ASSERT_EQ(2, result->size());

    ExprExecutor::close(ctxs, &_runtime_state);
}

// Same destruction-order hazard as VectorizedLambdaFunctionExprTest.unclosed_ctx_destroyed_with_runtime_state_pool,
// for ArraySortLambdaExpr: the ColumnRef that replaces the hoisted length(z) in the comparator must outlive an
// ExprContext that nobody closed and that closes itself while the RuntimeState pool is being cleared.
TEST_F(ArraySortLambdaExprTest, unclosed_ctx_destroyed_with_runtime_state_pool) {
    auto state = std::make_unique<RuntimeState>();
    ObjectPool* state_pool = state->obj_pool();

    // (x, y) -> x < length(z). Only the lifecycle is exercised, so the comparator does not have to be a valid order.
    LambdaFunction* comparator = make_comparator(TExprOpcode::LT);
    Expr* pred = comparator->get_child(0);

    TExprNode slot_node;
    slot_node.node_type = TExprNodeType::SLOT_REF;
    slot_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    slot_node.num_children = 0;
    slot_node.__isset.slot_ref = true;
    slot_node.slot_ref.slot_id = 2;
    slot_node.slot_ref.tuple_id = 0;
    slot_node.__set_is_nullable(true);

    TExprNode length_node;
    length_node.node_type = TExprNodeType::FUNCTION_CALL;
    length_node.type = gen_type_desc(TPrimitiveType::INT);
    length_node.num_children = 1;
    length_node.__isset.fn = true;
    length_node.fn.name.function_name = "length";
    length_node.fn.fid = 30120;
    length_node.fn.__isset.fid = true;
    length_node.fn.binary_type = TFunctionBinaryType::BUILTIN;
    auto* length_expr = _pool.add(new VectorizedFunctionCallExpr(length_node));
    length_expr->add_child(_pool.add(new ColumnRef(slot_node)));
    pred->_children[1] = length_expr;

    auto* expr = _pool.add(new ArraySortLambdaExpr(TYPE_ARRAY_INT_DESC));
    expr->add_child(make_array_expr());
    expr->add_child(comparator);

    // The context enters the RuntimeState pool before prepare() runs, as in create_tree_from_thrift.
    ExprContext* ctx = state_pool->add(new ExprContext(expr));
    ASSERT_OK(ctx->prepare(state.get()));
    ASSERT_OK(ctx->open(state.get()));
    // length(z) was hoisted out of the comparator.
    ASSERT_NE(length_expr, pred->get_child(1));

    // Deliberately do not close ctx: ~ExprContext closes it while the pool is being cleared.
    state.reset();
}

} // namespace starrocks
