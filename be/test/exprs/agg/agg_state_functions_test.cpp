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

#include <algorithm>
#include <cmath>
#include <functional>
#include <memory>

#include "column/array_column.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "exprs/agg/combinator/agg_state_combine.h"
#include "exprs/agg/combinator/agg_state_if.h"
#include "exprs/agg/combinator/agg_state_merge.h"
#include "exprs/agg/combinator/agg_state_union.h"
#include "exprs/agg/combinator/agg_state_utils.h"
#include "exprs/agg/combinator/state_function.h"
#include "exprs/agg/combinator/state_merge_function.h"
#include "exprs/agg/combinator/state_union_function.h"
#include "exprs/agg/minmax_n.h"
#include "exprs/agg/nullable_aggregate.h"
#include "testutil/column_test_helper.h"
#include "types/logical_type.h"
#include "types/tdigest.h"
#include "types/type_descriptor.h"

namespace starrocks {

class AggStateFunctionsTest : public testing::Test {
public:
    AggStateFunctionsTest() = default;

    void SetUp() override {
        _allocator = std::make_unique<CountingAllocatorWithHook>();
        tls_agg_state_allocator = _allocator.get();
    }
    void TearDown() override {
        tls_agg_state_allocator = nullptr;
        _allocator.reset();
    }

private:
    std::unique_ptr<CountingAllocatorWithHook> _allocator;
};

// Test helper functions for StateUnionFunction
template <typename T>
ColumnPtr create_agg_state_column(const AggregateFunction* func, FunctionContext* ctx, const ColumnPtr& input_column,
                                  bool is_nullable, const TypeDescriptor& intermediate_type) {
    VLOG_ROW << "create_agg_state_column: " << func->get_name() << " is_nullable: " << is_nullable;
    auto result_column = ColumnHelper::create_column(intermediate_type, is_nullable);
    auto state = ManagedAggrState::create(ctx, func);

    const Column* row_column = input_column.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, state->state());
    func->serialize_to_column(ctx, state->state(), result_column.get());

    return result_column;
}

std::string get_func_name(const std::string& func_name) {
    if (func_name.rfind("nullable ", 0) == 0) {
        return func_name.substr(9);
    }
    return func_name;
}

template <typename T>
void test_agg_state_union_basic(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                                const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                                const TypeDescriptor& intermediate_type, bool is_result_nullable = false) {
    VLOG_ROW << "test_agg_state_union_basic: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create AggStateUnion
    AggStateUnion union_func(agg_state_desc, func);

    // Create test data - create aggregate state columns that contain serialized intermediate states
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Convert input data to aggregate state columns (intermediate format)
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, input_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, input_column2, is_result_nullable, intermediate_type);

    // Test union operation by creating a state and merging the aggregate state columns
    auto state = ManagedAggrState::create(ctx, &union_func);

    // Update state with first aggregate state column
    for (size_t i = 0; i < agg_state_column1->size(); ++i) {
        union_func.merge(ctx, agg_state_column1.get(), state->state(), i);
    }

    // Update state with second aggregate state column
    for (size_t i = 0; i < agg_state_column2->size(); ++i) {
        union_func.merge(ctx, agg_state_column2.get(), state->state(), i);
    }

    // Serialize result
    ColumnPtr result_column = ColumnHelper::create_column(intermediate_type, is_result_nullable);
    union_func.finalize_to_column(ctx, state->state(), const_cast<Column*>(result_column.get()));

    // Verify result
    ASSERT_NE(result_column, nullptr);
    ASSERT_EQ(result_column->is_nullable(), is_result_nullable);
}

template <typename T>
void test_agg_state_union_nullable(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                                   const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                                   const TypeDescriptor& intermediate_type, bool is_result_nullable = true) {
    VLOG_ROW << "test_agg_state_union_nullable: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create AggStateUnion
    AggStateUnion union_func(agg_state_desc, func);

    // Create test data with nullable columns
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Make columns nullable
    auto nullable_column1 = ColumnHelper::cast_to_nullable_column(std::move(input_column1));
    auto nullable_column2 = ColumnHelper::cast_to_nullable_column(std::move(input_column2));

    // Convert input data to aggregate state columns (intermediate format)
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, nullable_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, nullable_column2, is_result_nullable, intermediate_type);

    // Test union operation by creating a state and merging the aggregate state columns
    auto state = ManagedAggrState::create(ctx, &union_func);

    // Update state with first aggregate state column
    for (size_t i = 0; i < agg_state_column1->size(); ++i) {
        union_func.merge(ctx, agg_state_column1.get(), state->state(), i);
    }

    // Update state with second aggregate state column
    for (size_t i = 0; i < agg_state_column2->size(); ++i) {
        union_func.merge(ctx, agg_state_column2.get(), state->state(), i);
    }

    // Serialize result
    ColumnPtr result_column = ColumnHelper::create_column(intermediate_type, is_result_nullable);
    union_func.finalize_to_column(ctx, state->state(), const_cast<Column*>(result_column.get()));

    // Verify result
    ASSERT_NE(result_column, nullptr);
    ASSERT_EQ(result_column->is_nullable(), is_result_nullable);
}

template <typename T>
void test_agg_state_union_empty_column(FunctionContext* ctx, const AggregateFunction* func,
                                       const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                       const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                       bool is_result_nullable = false) {
    VLOG_ROW << "test_agg_state_union_empty_column: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create AggStateUnion
    AggStateUnion union_func(agg_state_desc, func);

    // Create empty columns
    auto empty_column1 =
            ColumnHelper::create_column(TypeDescriptor(std::is_same_v<T, int32_t> ? TYPE_INT : TYPE_BIGINT), false);
    auto empty_column2 =
            ColumnHelper::create_column(TypeDescriptor(std::is_same_v<T, int32_t> ? TYPE_INT : TYPE_BIGINT), false);

    // Test union operation by creating a state and merging the aggregate state columns
    auto state = ManagedAggrState::create(ctx, &union_func);

    // Update state with first aggregate state column
    for (size_t i = 0; i < empty_column1->size(); ++i) {
        union_func.merge(ctx, empty_column1.get(), state->state(), i);
    }

    // Update state with second aggregate state column
    for (size_t i = 0; i < empty_column2->size(); ++i) {
        union_func.merge(ctx, empty_column2.get(), state->state(), i);
    }

    // Serialize result
    ColumnPtr result_column = ColumnHelper::create_column(intermediate_type, is_result_nullable);
    union_func.finalize_to_column(ctx, state->state(), const_cast<Column*>(result_column.get()));

    ASSERT_NE(result_column, nullptr);
}

template <typename T>
void test_agg_state_union_invalid_cases(FunctionContext* ctx, const std::string& func_name,
                                        const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type) {
    VLOG_ROW << "test_agg_state_union_invalid_cases: " << func_name;

    // Test with invalid function name
    AggStateDesc invalid_desc("invalid_func", ret_type, arg_types, false, 1);
    auto invalid_func = get_aggregate_function(invalid_desc);
    ASSERT_EQ(invalid_func, nullptr);
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_sum) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc, true);
        test_agg_state_union_nullable<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                               true);
        test_agg_state_union_empty_column<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                                   true);
        test_agg_state_union_invalid_cases<int32_t>(ctx, "sum", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_count) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
        test_agg_state_union_nullable<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                               false);
        test_agg_state_union_empty_column<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc,
                                                   return_type_desc, false);
        test_agg_state_union_invalid_cases<int32_t>(ctx, "count", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_max) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc, true);
        test_agg_state_union_nullable<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                               true);
        test_agg_state_union_empty_column<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                                   true);
        test_agg_state_union_invalid_cases<int32_t>(ctx, "max", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_min) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc, true);
        test_agg_state_union_nullable<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                               true);
        test_agg_state_union_empty_column<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                                   true);
        test_agg_state_union_invalid_cases<int32_t>(ctx, "min", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_avg) {
    auto return_type = TYPE_DOUBLE;
    auto arg_type = TYPE_INT;
    auto intermediate_type = TYPE_VARBINARY;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    TypeDescriptor intermediate_type_desc = TypeDescriptor(intermediate_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("avg", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc, intermediate_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc, intermediate_type_desc,
                                            true);
        test_agg_state_union_nullable<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                               intermediate_type_desc, true);
        test_agg_state_union_empty_column<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                   intermediate_type_desc, true);
        test_agg_state_union_invalid_cases<int32_t>(ctx, "avg", arg_type_descs, return_type_desc);
    }
}

template <typename T>
void test_agg_state_merge_basic(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                                const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                                const TypeDescriptor& intermediate_type, bool is_result_nullable = false) {
    VLOG_ROW << "test_agg_state_merge_basic: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create AggStateMerge
    AggStateMerge merge_func(agg_state_desc, func);

    // Create test data
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Convert input data to aggregate state columns (intermediate format)
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, input_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, input_column2, is_result_nullable, intermediate_type);

    // Test merge operation by creating a state and merging the aggregate state columns
    auto state = ManagedAggrState::create(ctx, &merge_func);

    // Update state with first aggregate state column
    for (size_t i = 0; i < agg_state_column1->size(); ++i) {
        const Column* columns[] = {agg_state_column1.get()};
        merge_func.update(ctx, columns, state->state(), i);
    }

    // Update state with second aggregate state column
    for (size_t i = 0; i < agg_state_column2->size(); ++i) {
        const Column* columns[] = {agg_state_column2.get()};
        merge_func.update(ctx, columns, state->state(), i);
    }

    // Serialize result
    ColumnPtr result_column = ColumnHelper::create_column(ret_type, is_result_nullable);
    merge_func.finalize_to_column(ctx, state->state(), const_cast<Column*>(result_column.get()));

    // Verify result
    ASSERT_NE(result_column, nullptr);
    ASSERT_EQ(result_column->is_nullable(), is_result_nullable);
}

template <typename T>
void test_agg_state_merge_nullable(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                                   const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                                   const TypeDescriptor& intermediate_type, bool is_result_nullable = true) {
    VLOG_ROW << "test_agg_state_merge_nullable: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create AggStateMerge
    AggStateMerge merge_func(agg_state_desc, func);

    // Create test data with nullable columns
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Make columns nullable
    auto nullable_column1 = ColumnHelper::cast_to_nullable_column(std::move(input_column1));
    auto nullable_column2 = ColumnHelper::cast_to_nullable_column(std::move(input_column2));

    // Convert input data to aggregate state columns (intermediate format)
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, nullable_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, nullable_column2, is_result_nullable, intermediate_type);

    // Test merge operation by creating a state and merging the aggregate state columns
    auto state = ManagedAggrState::create(ctx, &merge_func);

    // Update state with first aggregate state column
    for (size_t i = 0; i < agg_state_column1->size(); ++i) {
        merge_func.merge(ctx, agg_state_column1.get(), state->state(), i);
    }

    // Update state with second aggregate state column
    for (size_t i = 0; i < agg_state_column2->size(); ++i) {
        merge_func.merge(ctx, agg_state_column2.get(), state->state(), i);
    }

    // Serialize result
    ColumnPtr result_column = ColumnHelper::create_column(ret_type, is_result_nullable);
    merge_func.finalize_to_column(ctx, state->state(), const_cast<Column*>(result_column.get()));

    // Verify result
    ASSERT_NE(result_column, nullptr);
    ASSERT_EQ(result_column->is_nullable(), is_result_nullable);
}

template <typename T>
void test_agg_state_merge_empty_column(FunctionContext* ctx, const AggregateFunction* func,
                                       const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                       const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                       bool is_result_nullable = false) {
    VLOG_ROW << "test_agg_state_merge_empty_column: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create AggStateMerge
    AggStateMerge merge_func(agg_state_desc, func);

    // Create empty columns
    auto empty_column1 =
            ColumnHelper::create_column(TypeDescriptor(std::is_same_v<T, int32_t> ? TYPE_INT : TYPE_BIGINT), false);
    auto empty_column2 =
            ColumnHelper::create_column(TypeDescriptor(std::is_same_v<T, int32_t> ? TYPE_INT : TYPE_BIGINT), false);

    // Convert input data to aggregate state columns (intermediate format)
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, empty_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, empty_column2, is_result_nullable, intermediate_type);

    // Test merge operation by creating a state and merging the aggregate state columns
    auto state = ManagedAggrState::create(ctx, &merge_func);

    // Update state with first aggregate state column
    for (size_t i = 0; i < agg_state_column1->size(); ++i) {
        merge_func.merge(ctx, agg_state_column1.get(), state->state(), i);
    }

    // Update state with second aggregate state column
    for (size_t i = 0; i < agg_state_column2->size(); ++i) {
        merge_func.merge(ctx, agg_state_column2.get(), state->state(), i);
    }

    // Serialize result
    ColumnPtr result_column = ColumnHelper::create_column(ret_type, is_result_nullable);
    merge_func.finalize_to_column(ctx, state->state(), const_cast<Column*>(result_column.get()));

    // Verify result
    ASSERT_NE(result_column, nullptr);
}

template <typename T>
void test_agg_state_merge_invalid_cases(FunctionContext* ctx, const std::string& func_name,
                                        const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type) {
    VLOG_ROW << "test_agg_state_merge_invalid_cases: " << func_name;

    // Test with invalid function name
    AggStateDesc invalid_desc("invalid_func", ret_type, arg_types, false, 1);
    auto invalid_func = get_aggregate_function(invalid_desc);
    ASSERT_EQ(invalid_func, nullptr);
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_min) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc, true);
        test_agg_state_merge_nullable<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                               true);
        test_agg_state_merge_empty_column<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                                   true);
        test_agg_state_merge_invalid_cases<int32_t>(ctx, "min", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_max) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc, true);
        test_agg_state_merge_nullable<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                               true);
        test_agg_state_merge_empty_column<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                                   true);
        test_agg_state_merge_invalid_cases<int32_t>(ctx, "max", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_avg) {
    auto return_type = TYPE_DOUBLE;
    auto arg_type = TYPE_INT;
    auto intermediate_type = TYPE_VARBINARY;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    TypeDescriptor intermediate_type_desc = TypeDescriptor(intermediate_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("avg", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc, intermediate_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc, intermediate_type_desc,
                                            true);
        test_agg_state_merge_nullable<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                               intermediate_type_desc, true);
        test_agg_state_merge_empty_column<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                   intermediate_type_desc, true);
        test_agg_state_merge_invalid_cases<int32_t>(ctx, "avg", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_sum) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc, true);
        test_agg_state_merge_nullable<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                               true);
        test_agg_state_merge_empty_column<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                                   true);
        test_agg_state_merge_invalid_cases<int64_t>(ctx, "sum", arg_type_descs, return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_count) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int64_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
    }
    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_basic<int64_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                            false);
        test_agg_state_merge_nullable<int64_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                               false);
        test_agg_state_merge_empty_column<int64_t>(ctx, func, "count", arg_type_descs, return_type_desc,
                                                   return_type_desc, false);
        test_agg_state_merge_invalid_cases<int64_t>(ctx, "count", arg_type_descs, return_type_desc);
    }
}

template <typename T>
void test_state_function_basic(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                               const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                               const TypeDescriptor& intermediate_type, bool is_result_nullable = false) {
    VLOG_ROW << "test_state_function_basic: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create arg nullables
    std::vector<bool> arg_nullables(arg_types.size(), is_result_nullable);

    // Create StateFunction
    StateFunction state_func(agg_state_desc, intermediate_type, arg_nullables);

    // Create test data
    ColumnPtr input_column = gen_input_column1<T>();

    // Test execute
    Columns input_columns = {input_column};
    auto result = state_func.execute(ctx, input_columns);
    ASSERT_TRUE(result.ok());

    // Verify result
    ColumnPtr result_column = result.value();
    ASSERT_NE(result_column, nullptr);
    ASSERT_EQ(result_column->is_nullable(), is_result_nullable);
}

template <typename T>
void test_state_function_nullable(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                                  const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                                  const TypeDescriptor& intermediate_type, bool is_result_nullable = true) {
    VLOG_ROW << "test_state_function_nullable: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create arg nullables
    std::vector<bool> arg_nullables(arg_types.size(), is_result_nullable);

    // Create StateFunction
    StateFunction state_func(agg_state_desc, intermediate_type, arg_nullables);

    // Create test data with nullable columns
    ColumnPtr input_column = gen_input_column1<T>();

    // Make column nullable
    auto nullable_column = ColumnHelper::cast_to_nullable_column(std::move(input_column));

    // Test execute with nullable column
    Columns input_columns = {nullable_column};
    auto result = state_func.execute(ctx, input_columns);
    ASSERT_TRUE(result.ok());

    // Verify result
    ColumnPtr result_column = result.value();
    ASSERT_NE(result_column, nullptr);
    ASSERT_EQ(result_column->is_nullable(), is_result_nullable);
}

template <typename T>
void test_state_function_empty_column(FunctionContext* ctx, const AggregateFunction* func, const std::string& func_name,
                                      const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type,
                                      const TypeDescriptor& intermediate_type, bool is_result_nullable = false) {
    VLOG_ROW << "test_state_function_empty_column: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create arg nullables
    std::vector<bool> arg_nullables(arg_types.size(), is_result_nullable);

    // Create StateFunction
    StateFunction state_func(agg_state_desc, intermediate_type, arg_nullables);

    // Create empty column
    auto empty_column =
            ColumnHelper::create_column(TypeDescriptor(std::is_same_v<T, int32_t> ? TYPE_INT : TYPE_BIGINT), false);

    // Test execute with empty column
    Columns input_columns = {empty_column};
    auto result = state_func.execute(ctx, input_columns);
    ASSERT_TRUE(result.ok());

    // Verify result
    ColumnPtr result_column = result.value();
    ASSERT_NE(result_column, nullptr);
    //ASSERT_EQ(result_column->size(), 0);
}

TEST_F(AggStateFunctionsTest, test_state_function_sum) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc, true);
        test_state_function_nullable<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_state_function_empty_column<int64_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                                  true);
    }
}

TEST_F(AggStateFunctionsTest, test_state_function_count) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int64_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                           false);
    }
}

TEST_F(AggStateFunctionsTest, test_state_function_min) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc, true);
        test_state_function_nullable<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_state_function_empty_column<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                                  true);
    }
}

TEST_F(AggStateFunctionsTest, test_state_function_avg) {
    auto return_type = TYPE_DOUBLE;
    auto arg_type = TYPE_INT;
    auto intermediate_type = TYPE_VARBINARY;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    TypeDescriptor intermediate_type_desc = TypeDescriptor(intermediate_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("avg", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc, intermediate_type_desc,
                                           false);
    }
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_state_function_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc, intermediate_type_desc,
                                           true);
        test_state_function_nullable<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                              intermediate_type_desc, true);
        test_state_function_empty_column<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                  intermediate_type_desc, true);
    }
}

// StateFunction::execute must expand a const data argument before handing it to the
// aggregate's convert_to_serialize_format: aggregate implementations down_cast the
// input to a concrete data column, so a ConstColumn there silently yields corrupted
// states, e.g. INSERT ... VALUES (..., avg_state(38)) that avg_merge later reads
// back as garbage (or crashes the BE).
TEST_F(AggStateFunctionsTest, test_state_function_const_column) {
    TypeDescriptor return_type_desc = TYPE_DOUBLE_DESC;
    TypeDescriptor arg_type_desc = TYPE_BIGINT_DESC;
    TypeDescriptor intermediate_type_desc = TypeDescriptor(TYPE_VARBINARY);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    auto func = get_aggregate_function("avg", TYPE_BIGINT, TYPE_DOUBLE, false);
    ASSERT_NE(func, nullptr);

    AggStateDesc agg_state_desc("avg", return_type_desc, arg_type_descs, false, 1);
    StateFunction state_func(agg_state_desc, intermediate_type_desc, {false});

    // avg_state(38) evaluated over a 5-row chunk: the argument is a ConstColumn.
    const size_t chunk_size = 5;
    auto data_column = ColumnTestHelper::build_column<int64_t>({38});
    ColumnPtr const_column = ConstColumn::create(std::move(data_column), chunk_size);

    Columns input_columns = {const_column};
    auto result = state_func.execute(ctx, input_columns);
    ASSERT_TRUE(result.ok());
    ColumnPtr state_column = result.value();
    ASSERT_EQ(chunk_size, state_column->size());

    // Merging the per-row states back must reproduce avg(38, ..., 38) == 38.
    auto merged = ManagedAggrState::create(ctx, func);
    for (size_t i = 0; i < state_column->size(); ++i) {
        func->merge(ctx, state_column.get(), merged->state(), i);
    }
    auto final_column = ColumnHelper::create_column(return_type_desc, false);
    func->finalize_to_column(ctx, merged->state(), final_column.get());
    ASSERT_EQ(1, final_column->size());
    ASSERT_DOUBLE_EQ(38.0, final_column->get(0).get_double());
}

// Same for a const-NULL data argument (e.g. avg_state(NULL)): it must be expanded
// into a nullable column instead of reaching the aggregate as a ConstColumn.
TEST_F(AggStateFunctionsTest, test_state_function_const_null_column) {
    TypeDescriptor return_type_desc = TYPE_DOUBLE_DESC;
    TypeDescriptor arg_type_desc = TYPE_BIGINT_DESC;
    TypeDescriptor intermediate_type_desc = TypeDescriptor(TYPE_VARBINARY);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    auto func = get_aggregate_function("avg", TYPE_BIGINT, TYPE_DOUBLE, true);
    ASSERT_NE(func, nullptr);

    AggStateDesc agg_state_desc("avg", return_type_desc, arg_type_descs, true, 1);
    StateFunction state_func(agg_state_desc, intermediate_type_desc, {true});

    const size_t chunk_size = 5;
    Columns input_columns = {ColumnHelper::create_const_null_column(chunk_size)};
    auto result = state_func.execute(ctx, input_columns);
    ASSERT_TRUE(result.ok());
    ColumnPtr state_column = result.value();
    ASSERT_EQ(chunk_size, state_column->size());

    // All-NULL input carries no state: merging it back must finalize to NULL.
    auto merged = ManagedAggrState::create(ctx, func);
    for (size_t i = 0; i < state_column->size(); ++i) {
        func->merge(ctx, state_column.get(), merged->state(), i);
    }
    auto final_column = ColumnHelper::create_column(return_type_desc, true);
    func->finalize_to_column(ctx, merged->state(), final_column.get());
    ASSERT_EQ(1, final_column->size());
    ASSERT_TRUE(final_column->is_null(0));
}

template <typename T>
void test_agg_state_union_function_basic(FunctionContext* ctx, const AggregateFunction* func,
                                         const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                         const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                         bool is_result_nullable = false) {
    VLOG_ROW << "test_agg_state_union_function_basic: " << func_name << " is_result_nullable: " << is_result_nullable;

    // Create test data
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Create agg state columns
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, input_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, input_column2, is_result_nullable, intermediate_type);

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create StateUnionFunction
    std::vector<bool> arg_nullables = {false, false};
    StateUnionFunction union_func(agg_state_desc, intermediate_type, arg_nullables);

    // Test prepare
    Status status = union_func.prepare(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Prepare failed: " << status.message();

    // Test execute
    Columns columns = {agg_state_column1, agg_state_column2};
    auto result = union_func.execute(ctx, columns);
    ASSERT_TRUE(result.ok()) << "Execute failed: " << result.status().message();

    // Verify result
    ASSERT_EQ(result.value()->size(), agg_state_column1->size());

    // Test close
    status = union_func.close(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Close failed: " << status.message();
}

template <typename T>
void test_agg_state_union_function_nullable(FunctionContext* ctx, const AggregateFunction* func,
                                            const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                            const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                            bool is_result_nullable = true) {
    VLOG_ROW << "test_agg_state_union_function_nullable: " << func_name
             << " is_result_nullable: " << is_result_nullable;

    // Create test data with nullable columns
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Make columns nullable
    auto nullable_column1 = ColumnHelper::cast_to_nullable_column(std::move(input_column1));
    auto nullable_column2 = ColumnHelper::cast_to_nullable_column(std::move(input_column2));

    // Create agg state columns
    ColumnPtr agg_state_column1 =
            create_agg_state_column<T>(func, ctx, nullable_column1, is_result_nullable, intermediate_type);
    ColumnPtr agg_state_column2 =
            create_agg_state_column<T>(func, ctx, nullable_column2, is_result_nullable, intermediate_type);

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_result_nullable, 1);

    // Create StateUnionFunction with nullable arguments
    std::vector<bool> arg_nullables = {true, true};
    StateUnionFunction union_func(agg_state_desc, intermediate_type, arg_nullables);

    // Test prepare
    Status status = union_func.prepare(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Prepare failed: " << status.message();

    // Test execute
    Columns columns = {agg_state_column1, agg_state_column2};
    auto result = union_func.execute(ctx, columns);
    ASSERT_TRUE(result.ok()) << "Execute failed: " << result.status().message();

    // Verify result
    ASSERT_EQ(result.value()->size(), agg_state_column1->size());

    // Test close
    status = union_func.close(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Close failed: " << status.message();
}

// Test cases for StateUnionFunction
TEST_F(AggStateFunctionsTest, test_agg_state_union_function_sum) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_basic<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                     return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                        return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_count) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_basic<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc,
                                                     return_type_desc, false);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_max) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                     return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                        return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_min) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                     return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                        return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_avg) {
    auto return_type = TYPE_DOUBLE;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    TypeDescriptor intermediate_type_desc = TypeDescriptor(TYPE_VARBINARY);
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                     intermediate_type_desc, false);
    }
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                        intermediate_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_string) {
    auto return_type = TYPE_VARCHAR;
    auto arg_type = TYPE_VARCHAR;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("any_value", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_basic<Slice>(ctx, func, "any_value", arg_type_descs, return_type_desc,
                                                   return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("any_value", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<Slice>(ctx, func, "any_value", arg_type_descs, return_type_desc,
                                                      return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_decimal) {
    auto return_type = TYPE_DECIMALV2;
    auto arg_type = TYPE_DECIMALV2;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_union_function_basic<DecimalV2Value>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                            return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<DecimalV2Value>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                               return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_timestamp) {
    auto return_type = TYPE_DATETIME;
    auto arg_type = TYPE_DATETIME;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_union_function_basic<TimestampValue>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                            return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<TimestampValue>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                               return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_union_function_date) {
    auto return_type = TYPE_DATE;
    auto arg_type = TYPE_DATE;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_union_function_basic<DateValue>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                       return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_union_function_nullable<DateValue>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                          return_type_desc, true);
    }
}

// Test helper functions for StateMergeFunction
template <typename T>
void test_agg_state_merge_function_basic(FunctionContext* ctx, const AggregateFunction* func,
                                         const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                         const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                         bool is_nullable = false) {
    VLOG_ROW << "test_agg_state_merge_function_basic: " << func_name << " is_nullable: " << is_nullable;

    // Create test data
    ColumnPtr input_column = gen_input_column1<T>();

    // Create agg state column
    ColumnPtr agg_state_column = create_agg_state_column<T>(func, ctx, input_column, is_nullable, intermediate_type);

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_nullable, 1);

    // Create StateMergeFunction
    std::vector<bool> arg_nullables = {is_nullable};
    StateMergeFunction merge_func(agg_state_desc, intermediate_type, arg_nullables);

    // Test prepare
    Status status = merge_func.prepare(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Prepare failed: " << status.message();

    // Test execute
    Columns columns = {agg_state_column};
    auto result = merge_func.execute(ctx, columns);
    ASSERT_TRUE(result.ok()) << "Execute failed: " << result.status().message();

    // Verify result
    ASSERT_EQ(result.value()->size(), agg_state_column->size());

    // Test close
    status = merge_func.close(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Close failed: " << status.message();
}

template <typename T>
void test_agg_state_merge_function_nullable(FunctionContext* ctx, const AggregateFunction* func,
                                            const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                            const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                            bool is_nullable = true) {
    VLOG_ROW << "test_agg_state_merge_function_nullable: " << func_name << " is_nullable: " << is_nullable;

    // Create test data with nullable columns
    ColumnPtr input_column = gen_input_column1<T>();

    // Make column nullable
    auto nullable_column = ColumnHelper::cast_to_nullable_column(std::move(input_column));

    // Create agg state column
    ColumnPtr agg_state_column = create_agg_state_column<T>(func, ctx, nullable_column, is_nullable, intermediate_type);

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_nullable, 1);

    // Create StateMergeFunction with nullable arguments
    std::vector<bool> arg_nullables = {is_nullable};
    StateMergeFunction merge_func(agg_state_desc, intermediate_type, arg_nullables);

    // Test prepare
    Status status = merge_func.prepare(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Prepare failed: " << status.message();

    // Test execute
    Columns columns = {agg_state_column};
    auto result = merge_func.execute(ctx, columns);
    ASSERT_TRUE(result.ok()) << "Execute failed: " << result.status().message();

    // Verify result
    ASSERT_EQ(result.value()->size(), agg_state_column->size());

    // Test close
    status = merge_func.close(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok()) << "Close failed: " << status.message();
}

// Test cases for StateMergeFunction
TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_sum) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                     return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                        return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_count) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc,
                                                     return_type_desc, false);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_max) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                     return_type_desc);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                        return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_min) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                     return_type_desc);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                        return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_avg) {
    auto return_type = TYPE_DOUBLE;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    TypeDescriptor intermediate_type_desc = TypeDescriptor(TYPE_VARBINARY);
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                     intermediate_type_desc);
    }
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                        intermediate_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_string) {
    auto return_type = TYPE_VARCHAR;
    auto arg_type = TYPE_VARCHAR;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("any_value", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<Slice>(ctx, func, "any_value", arg_type_descs, return_type_desc,
                                                   return_type_desc);
    }
    {
        auto func = get_aggregate_function("any_value", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<Slice>(ctx, func, "any_value", arg_type_descs, return_type_desc,
                                                      return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_decimal) {
    auto return_type = TYPE_DECIMALV2;
    auto arg_type = TYPE_DECIMALV2;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<DecimalV2Value>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                            return_type_desc);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<DecimalV2Value>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                               return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_timestamp) {
    auto return_type = TYPE_DATETIME;
    auto arg_type = TYPE_DATETIME;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_basic<TimestampValue>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                            return_type_desc);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<TimestampValue>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                               return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_date) {
    auto return_type = TYPE_DATE;
    auto arg_type = TYPE_DATE;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);

        test_agg_state_merge_function_basic<DateValue>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                       return_type_desc);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_merge_function_nullable<DateValue>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                          return_type_desc);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_merge_function_memory_allocation) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    std::vector<TypeDescriptor> arg_type_descs = {TypeDescriptor(arg_type)};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();
    auto func = get_aggregate_function("sum", arg_type, return_type, false);
    ASSERT_NE(func, nullptr);

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func->get_name(), return_type_desc, arg_type_descs, true, 1);

    // Create StateMergeFunction
    TypeDescriptor intermediate_type = return_type_desc;
    std::vector<bool> arg_nullables = {false};
    StateMergeFunction merge_func(agg_state_desc, intermediate_type, arg_nullables);

    // Test with large dataset
    auto large_input_column = gen_input_column1<int32_t>();
    ColumnPtr agg_state_column =
            create_agg_state_column<int32_t>(func, ctx, large_input_column, false, intermediate_type);

    // Test prepare
    Status status = merge_func.prepare(ctx, FunctionContext::FRAGMENT_LOCAL);
    ASSERT_TRUE(status.ok());

    // Test execute with large dataset
    Columns columns = {agg_state_column};
    auto result = merge_func.execute(ctx, columns);
    ASSERT_TRUE(result.ok());
}

// Test helper functions for AggStateCombine
template <typename T>
void test_agg_state_combine_basic(FunctionContext* ctx, const AggregateFunction* base_func,
                                  const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                  const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                  bool is_nullable = false) {
    VLOG_ROW << "test_agg_state_combine_basic: " << func_name << " is_nullable: " << is_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_nullable, 1);

    // Create AggStateCombine
    AggStateCombine combine_func(agg_state_desc, base_func);

    // Test basic properties
    ASSERT_EQ(combine_func.get_name(), "agg_state_combine");
    ASSERT_EQ(combine_func.size(), base_func->size());
    ASSERT_EQ(combine_func.alignof_size(), base_func->alignof_size());
    ASSERT_EQ(combine_func.is_pod_state(), base_func->is_pod_state());
    ASSERT_EQ(combine_func.get_agg_state_desc()->get_func_name(), func_name);

    // Create test data
    ColumnPtr input_column = gen_input_column1<T>();
    if (is_nullable) {
        input_column = ColumnHelper::cast_to_nullable_column(std::move(input_column));
    }

    // Test with AggStateCombine
    auto combine_state = ManagedAggrState::create(ctx, &combine_func);
    const Column* row_column = input_column.get();
    combine_func.update_batch_single_state(ctx, row_column->size(), &row_column, combine_state->state());

    // Get result from combine function (should be serialized state)
    auto combine_result_column = ColumnHelper::create_column(intermediate_type, is_nullable);
    combine_func.finalize_to_column(ctx, combine_state->state(), combine_result_column.get());

    // Test with base function for comparison
    auto base_state = ManagedAggrState::create(ctx, base_func);
    base_func->update_batch_single_state(ctx, row_column->size(), &row_column, base_state->state());

    // Get serialized state from base function
    auto base_serialized_column = ColumnHelper::create_column(intermediate_type, is_nullable);
    base_func->serialize_to_column(ctx, base_state->state(), base_serialized_column.get());

    // Get final result from base function
    auto base_final_column = ColumnHelper::create_column(ret_type, is_nullable);
    base_func->finalize_to_column(ctx, base_state->state(), base_final_column.get());

    // Verify that AggStateCombine's finalize_to_column returns the same as base function's serialize_to_column
    ASSERT_EQ(combine_result_column->size(), base_serialized_column->size());

    // The key difference: AggStateCombine should return serialized state, not final result
    if (!is_nullable && combine_result_column->size() > 0 && base_serialized_column->size() > 0) {
        ASSERT_TRUE(combine_result_column->equals(0, *base_serialized_column, 0));
    }
}

template <typename T>
void test_agg_state_combine_merge(FunctionContext* ctx, const AggregateFunction* base_func,
                                  const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                  const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                  bool is_nullable = false) {
    VLOG_ROW << "test_agg_state_combine_merge: " << func_name << " is_nullable: " << is_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_nullable, 1);

    // Create AggStateCombine
    AggStateCombine combine_func(agg_state_desc, base_func);

    // Create test data
    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();
    if (is_nullable) {
        input_column1 = ColumnHelper::cast_to_nullable_column(std::move(input_column1));
        input_column2 = ColumnHelper::cast_to_nullable_column(std::move(input_column2));
    }

    // Create two separate states
    auto state1 = ManagedAggrState::create(ctx, &combine_func);
    auto state2 = ManagedAggrState::create(ctx, &combine_func);

    // Update first state
    const Column* row_column1 = input_column1.get();
    combine_func.update_batch_single_state(ctx, row_column1->size(), &row_column1, state1->state());

    // Update second state
    const Column* row_column2 = input_column2.get();
    combine_func.update_batch_single_state(ctx, row_column2->size(), &row_column2, state2->state());

    // Serialize first state for merging
    auto serialize_column = ColumnHelper::create_column(intermediate_type, is_nullable);
    combine_func.serialize_to_column(ctx, state1->state(), serialize_column.get());

    // Merge first state into second state
    combine_func.merge(ctx, serialize_column.get(), state2->state(), 0);

    // Get final result
    auto result_column = ColumnHelper::create_column(intermediate_type, is_nullable);
    combine_func.finalize_to_column(ctx, state2->state(), result_column.get());

    // Verify merge worked (result should contain combined data)
    ASSERT_EQ(result_column->size(), 1);
}

template <typename T>
void test_agg_state_combine_convert_format(FunctionContext* ctx, const AggregateFunction* base_func,
                                           const std::string& func_name, const std::vector<TypeDescriptor>& arg_types,
                                           const TypeDescriptor& ret_type, const TypeDescriptor& intermediate_type,
                                           bool is_nullable = false) {
    VLOG_ROW << "test_agg_state_combine_convert_format: " << func_name << " is_nullable: " << is_nullable;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, is_nullable, 1);

    // Create AggStateCombine
    AggStateCombine combine_func(agg_state_desc, base_func);

    // Create test input column
    ColumnPtr input_column = gen_input_column1<T>();
    size_t column_size = input_column->size();
    if (is_nullable) {
        input_column = ColumnHelper::cast_to_nullable_column(std::move(input_column));
    }

    // Test convert_to_serialize_format
    Columns input_columns = {input_column};
    MutableColumnPtr output_column = ColumnHelper::create_column(intermediate_type, is_nullable);
    combine_func.convert_to_serialize_format(ctx, input_columns, column_size, output_column);

    // The output column should be populated with converted data
    ASSERT_EQ(output_column->size(), column_size);
}

template <typename T>
void test_agg_state_combine_error_cases(FunctionContext* ctx, const std::string& func_name,
                                        const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& ret_type) {
    VLOG_ROW << "test_agg_state_combine_error_cases: " << func_name;

    // Create AggStateDesc
    AggStateDesc agg_state_desc(func_name, ret_type, arg_types, false, 1);

    // Test with null function (should trigger DCHECK in debug builds)
    // In release builds, this will likely crash, so we don't test it
    // AggStateCombine null_combine_func(agg_state_desc, nullptr);

    // Test convert_to_serialize_format with wrong number of columns
    auto base_func = get_aggregate_function(func_name, TYPE_INT, TYPE_BIGINT, false);
    ASSERT_NE(base_func, nullptr);

    AggStateCombine combine_func(agg_state_desc, base_func);

    ColumnPtr input_column1 = gen_input_column1<T>();
    ColumnPtr input_column2 = gen_input_column2<T>();

    // Test with wrong number of columns (should DCHECK fail)
    Columns wrong_columns = {input_column1, input_column2}; // Should be 1 column
    ColumnPtr output_column;

    // This should trigger DCHECK_EQ(1, srcs.size()) in debug builds
    // In release builds it might process incorrectly
    // combine_func.convert_to_serialize_format(ctx, wrong_columns, input_column1->size(), &output_column);
}

// Test cases for AggStateCombine
TEST_F(AggStateFunctionsTest, test_agg_state_combine_sum) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("sum", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_merge<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                       return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("sum", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_agg_state_combine_merge<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "sum", arg_type_descs, return_type_desc,
                                                       return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_combine_count) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_BIGINT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("count", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_merge<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc,
                                                       return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("count", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_merge<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "count", arg_type_descs, return_type_desc,
                                                       return_type_desc, false);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_combine_avg) {
    auto return_type = TYPE_DOUBLE;
    auto arg_type = TYPE_INT;
    auto intermediate_type = TYPE_VARBINARY;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    TypeDescriptor intermediate_type_desc = TypeDescriptor(intermediate_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("avg", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        // For avg, the immediate type might be different from return type (contains count and sum)
        // Use the function's return type as immediate type for simplicity
        test_agg_state_combine_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                              intermediate_type_desc, false);
        test_agg_state_combine_merge<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                              intermediate_type_desc, false);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                       intermediate_type_desc, false);
    }
    {
        auto func = get_aggregate_function("avg", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                              intermediate_type_desc, true);
        test_agg_state_combine_merge<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                              intermediate_type_desc, true);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "avg", arg_type_descs, return_type_desc,
                                                       intermediate_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_combine_max) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("max", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_merge<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                       return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("max", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_agg_state_combine_merge<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "max", arg_type_descs, return_type_desc,
                                                       return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_combine_min) {
    auto return_type = TYPE_INT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    {
        auto func = get_aggregate_function("min", arg_type, return_type, false);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_merge<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                              false);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                       return_type_desc, false);
    }
    {
        auto func = get_aggregate_function("min", arg_type, return_type, true);
        ASSERT_NE(func, nullptr);
        test_agg_state_combine_basic<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_agg_state_combine_merge<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc, return_type_desc,
                                              true);
        test_agg_state_combine_convert_format<int32_t>(ctx, func, "min", arg_type_descs, return_type_desc,
                                                       return_type_desc, true);
    }
}

TEST_F(AggStateFunctionsTest, test_agg_state_combine_error_cases) {
    auto return_type = TYPE_BIGINT;
    auto arg_type = TYPE_INT;
    TypeDescriptor return_type_desc = TypeDescriptor(return_type);
    TypeDescriptor arg_type_desc = TypeDescriptor(arg_type);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    auto utils = std::make_unique<FunctionUtils>(nullptr, return_type_desc, arg_type_descs);
    auto ctx = utils->get_fn_ctx();

    test_agg_state_combine_error_cases<int32_t>(ctx, "sum", arg_type_descs, return_type_desc);
}

ColumnPtr combine_into_state(const AggregateFunction* func, FunctionContext* ctx, const Columns& args) {
    auto state = ManagedAggrState::create(ctx, func);
    std::vector<const Column*> raw_args;
    for (const auto& arg : args) {
        raw_args.push_back(arg.get());
    }
    func->update_batch_single_state(ctx, args[0]->size(), raw_args.data(), state->state());
    auto result = ColumnHelper::create_column(TYPE_VARBINARY_DESC, true);
    func->serialize_to_column(ctx, state->state(), result.get());
    return result;
}

// The merge phase of the plain aggregate, whose context carries the call's constant arguments.
ColumnPtr merge_and_finalize(const AggregateFunction* func, FunctionContext* ctx, const ColumnPtr& states,
                             const TypeDescriptor& ret_type) {
    auto state = ManagedAggrState::create(ctx, func);
    for (size_t i = 0; i < states->size(); ++i) {
        func->merge(ctx, states.get(), state->state(), i);
    }
    auto result = ColumnHelper::create_column(ret_type, true);
    func->finalize_to_column(ctx, state->state(), result.get());
    return result;
}

ColumnPtr concat_rows(const ColumnPtr& first, const ColumnPtr& second) {
    auto result = first->clone();
    result->append(*second);
    return result;
}

Slice serialized_state(const ColumnPtr& states, size_t row) {
    return down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(states.get()))->get_slice(row);
}

// <fn>_state_merge / <fn>_state_union and the <fn>_merge / <fn>_union aggregates run merge() without the call's
// constant arguments; `check_state` asserts the constants a serialized state still carries.
void test_state_combinators_keep_constant_args(const AggStateDesc& desc, FunctionContext* ctx,
                                               const Columns& first_part, const Columns& second_part,
                                               const std::function<void(const ColumnPtr&)>& check_state) {
    const AggregateFunction* func = get_aggregate_function(desc);
    ASSERT_NE(func, nullptr);
    const TypeDescriptor& ret_type = desc.get_return_type();
    auto first_state = combine_into_state(func, ctx, first_part);
    auto second_state = combine_into_state(func, ctx, second_part);
    auto both_states = concat_rows(first_state, second_state);
    auto expected = merge_and_finalize(func, ctx, both_states, ret_type);
    check_state(first_state);

    // The aggregator gives a <fn>_union / <fn>_merge call the wrapped function's argument types, but its only
    // constant column is the one of the state argument.
    auto no_constants_utils = std::make_unique<FunctionUtils>(nullptr, ret_type, desc.get_arg_types());
    FunctionContext* no_constants_ctx = no_constants_utils->get_fn_ctx();
    no_constants_ctx->set_constant_columns({nullptr});

    StateMergeFunction state_merge(desc, TYPE_VARBINARY_DESC, {true});
    auto merged = state_merge.execute(no_constants_ctx, {first_state});
    ASSERT_TRUE(merged.ok()) << merged.status();
    ASSERT_EQ(merge_and_finalize(func, ctx, first_state, ret_type)->debug_item(0), merged.value()->debug_item(0));

    StateUnionFunction state_union(desc, TYPE_VARBINARY_DESC, {true, true});
    auto unioned = state_union.execute(no_constants_ctx, {first_state, second_state});
    ASSERT_TRUE(unioned.ok()) << unioned.status();
    check_state(unioned.value());
    merged = state_merge.execute(no_constants_ctx, {unioned.value()});
    ASSERT_TRUE(merged.ok()) << merged.status();
    ASSERT_EQ(expected->debug_item(0), merged.value()->debug_item(0));

    AggStateUnion union_agg(desc, func);
    auto union_agg_state = ManagedAggrState::create(no_constants_ctx, &union_agg);
    AggStateMerge merge_agg(desc, func);
    auto merge_agg_state = ManagedAggrState::create(no_constants_ctx, &merge_agg);
    for (size_t i = 0; i < both_states->size(); ++i) {
        const Column* state_column = both_states.get();
        union_agg.update(no_constants_ctx, &state_column, union_agg_state->state(), i);
        merge_agg.update(no_constants_ctx, &state_column, merge_agg_state->state(), i);
    }
    auto union_agg_output = ColumnHelper::create_column(TYPE_VARBINARY_DESC, true);
    union_agg.finalize_to_column(no_constants_ctx, union_agg_state->state(), union_agg_output.get());
    ColumnPtr union_agg_result = std::move(union_agg_output);
    check_state(union_agg_result);
    merged = state_merge.execute(no_constants_ctx, {union_agg_result});
    ASSERT_TRUE(merged.ok()) << merged.status();
    ASSERT_EQ(expected->debug_item(0), merged.value()->debug_item(0));

    auto merge_agg_result = ColumnHelper::create_column(ret_type, true);
    merge_agg.finalize_to_column(no_constants_ctx, merge_agg_state->state(), merge_agg_result.get());
    ASSERT_EQ(expected->debug_item(0), merge_agg_result->debug_item(0));
}

TEST_F(AggStateFunctionsTest, test_state_combinators_keep_min_max_n) {
    std::vector<TypeDescriptor> arg_types = {TYPE_INT_DESC, TYPE_INT_DESC};
    TypeDescriptor ret_type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    auto utils = std::make_unique<FunctionUtils>(nullptr, ret_type, arg_types);
    FunctionContext* ctx = utils->get_fn_ctx();
    ColumnPtr n = ColumnHelper::create_const_column<TYPE_INT>(3, 1);
    ctx->set_constant_columns({nullptr, n});
    Columns first_part = {ColumnTestHelper::build_column<int32_t>({5, 1, 9, 3, 12}), n};
    Columns second_part = {ColumnTestHelper::build_column<int32_t>({7, 2, 8, 10, 4, 11}), n};
    auto check_n = [](const ColumnPtr& states) {
        int32_t serialized_n;
        memcpy(&serialized_n, serialized_state(states, 0).data, sizeof(int32_t));
        ASSERT_EQ(3, serialized_n);
    };

    for (const std::string fn : {"max_n", "min_n"}) {
        AggStateDesc desc(fn, ret_type, arg_types, true, 1);
        test_state_combinators_keep_constant_args(desc, ctx, first_part, second_part, check_n);

        // A state that never saw a row serializes n = 0 and must not decide the n of the union.
        AggStateDesc not_null_desc(fn, ret_type, arg_types, false, 1);
        const AggregateFunction* not_null_func = get_aggregate_function(not_null_desc);
        ASSERT_NE(not_null_func, nullptr);
        auto empty = ManagedAggrState::create(ctx, not_null_func);
        auto empty_state = BinaryColumn::create();
        not_null_func->serialize_to_column(ctx, empty->state(), empty_state.get());
        ColumnPtr nullable_empty_state = ColumnHelper::cast_to_nullable_column(std::move(empty_state));

        const AggregateFunction* func = get_aggregate_function(desc);
        auto first_state = combine_into_state(func, ctx, first_part);
        StateUnionFunction state_union(desc, TYPE_VARBINARY_DESC, {true, true});
        auto unioned = state_union.execute(ctx, {nullable_empty_state, first_state});
        ASSERT_TRUE(unioned.ok()) << unioned.status();
        check_n(unioned.value());
        ASSERT_EQ(merge_and_finalize(func, ctx, first_state, ret_type)->debug_item(0),
                  merge_and_finalize(func, ctx, unioned.value(), ret_type)->debug_item(0));
    }
}

// AggStateCombine updates row by row with both arguments, which the unary nullable wrapper rejects.
TEST_F(AggStateFunctionsTest, test_min_max_n_use_variadic_nullable_wrapper) {
    using MaxNWrapper = NullableAggregateFunctionVariadic<
            NullableAggregateFunctionState<MinMaxNAggregateState<TYPE_INT, false>, false>>;
    using MinNWrapper = NullableAggregateFunctionVariadic<
            NullableAggregateFunctionState<MinMaxNAggregateState<TYPE_INT, true>, false>>;
    ASSERT_NE(nullptr, dynamic_cast<const MaxNWrapper*>(get_aggregate_function("max_n", TYPE_INT, TYPE_ARRAY, true)));
    ASSERT_NE(nullptr, dynamic_cast<const MinNWrapper*>(get_aggregate_function("min_n", TYPE_INT, TYPE_ARRAY, true)));
}

double serialized_compression(const ColumnPtr& states, size_t row, size_t digest_offset) {
    // Skip the PercentileValue type tag.
    Slice digest = serialized_state(states, row);
    digest.remove_prefix(digest_offset + 1);
    return TDigest(digest).compression();
}

// Values spread wide enough for a compression of 2048 to merge centroids.
MutableColumnPtr percentile_values(int begin, int end) {
    auto values = DoubleColumn::create();
    for (int i = begin; i < end; ++i) {
        values->append(static_cast<double>((i * 7919) % 10007));
    }
    return values;
}

TEST_F(AggStateFunctionsTest, test_state_combinators_keep_percentile_approx_compression) {
    constexpr double compression = 2048;
    ColumnPtr quantile = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.9, 1);
    ColumnPtr compression_column = ColumnHelper::create_const_column<TYPE_DOUBLE>(compression, 1);
    constexpr size_t scalar_digest_offset = sizeof(double);
    auto check_scalar_compression = [&](const ColumnPtr& states) {
        ASSERT_EQ(compression, serialized_compression(states, 0, scalar_digest_offset));
    };

    {
        std::vector<TypeDescriptor> arg_types = {TYPE_DOUBLE_DESC, TYPE_DOUBLE_DESC, TYPE_DOUBLE_DESC};
        auto utils = std::make_unique<FunctionUtils>(nullptr, TYPE_DOUBLE_DESC, arg_types);
        FunctionContext* ctx = utils->get_fn_ctx();
        ctx->set_constant_columns({nullptr, quantile, compression_column});
        AggStateDesc desc("percentile_approx", TYPE_DOUBLE_DESC, arg_types, true, 1);
        test_state_combinators_keep_constant_args(desc, ctx, {percentile_values(0, 6000), quantile, compression_column},
                                                  {percentile_values(6000, 10000), quantile, compression_column},
                                                  check_scalar_compression);

        // percentile_approx_state(x, 0.9, 2048) builds one digest per row with the call's compression.
        StateFunction state_func(desc, TYPE_VARBINARY_DESC, {false, false, false});
        auto states = state_func.execute(ctx, {percentile_values(0, 3), quantile, compression_column});
        ASSERT_TRUE(states.ok()) << states.status();
        ASSERT_EQ(compression, serialized_compression(states.value(), 2, scalar_digest_offset));
    }
    {
        std::vector<TypeDescriptor> arg_types = {TYPE_DOUBLE_DESC, TYPE_BIGINT_DESC, TYPE_DOUBLE_DESC,
                                                 TYPE_DOUBLE_DESC};
        auto utils = std::make_unique<FunctionUtils>(nullptr, TYPE_DOUBLE_DESC, arg_types);
        FunctionContext* ctx = utils->get_fn_ctx();
        ctx->set_constant_columns({nullptr, nullptr, quantile, compression_column});
        auto weights = [](int begin, int end) {
            auto column = Int64Column::create();
            for (int i = begin; i < end; ++i) {
                column->append(i % 3 + 1);
            }
            return column;
        };
        AggStateDesc desc("percentile_approx_weighted", TYPE_DOUBLE_DESC, arg_types, true, 1);
        test_state_combinators_keep_constant_args(
                desc, ctx, {percentile_values(0, 6000), weights(0, 6000), quantile, compression_column},
                {percentile_values(6000, 10000), weights(6000, 10000), quantile, compression_column},
                check_scalar_compression);
    }
    {
        TypeDescriptor array_type = TypeDescriptor::create_array_type(TYPE_DOUBLE_DESC);
        std::vector<TypeDescriptor> arg_types = {TYPE_DOUBLE_DESC, array_type, TYPE_DOUBLE_DESC};
        auto utils = std::make_unique<FunctionUtils>(nullptr, array_type, arg_types);
        FunctionContext* ctx = utils->get_fn_ctx();
        auto offsets = UInt32Column::create();
        offsets->append(0);
        offsets->append(2);
        ColumnPtr quantiles = ConstColumn::create(
                ArrayColumn::create(
                        ColumnHelper::cast_to_nullable_column(ColumnTestHelper::build_column<double>({0.5, 0.9})),
                        std::move(offsets)),
                1);
        ctx->set_constant_columns({nullptr, quantiles, compression_column});
        AggStateDesc desc("percentile_approx", array_type, arg_types, true, 1);
        constexpr size_t array_digest_offset = sizeof(uint32_t) + 2 * sizeof(double);
        test_state_combinators_keep_constant_args(
                desc, ctx, {percentile_values(0, 6000), quantiles, compression_column},
                {percentile_values(6000, 10000), quantiles, compression_column}, [&](const ColumnPtr& states) {
                    ASSERT_EQ(compression, serialized_compression(states, 0, array_digest_offset));
                });
    }
}

// A state that is not trivially destructible and counts how many of it are alive.
struct LiveCountedState {
    static inline int64_t live = 0;
    LiveCountedState() { ++live; }
    ~LiveCountedState() { --live; }
};

class LiveCountedFunction final : public AggregateFunctionBatchHelper<LiveCountedState, LiveCountedFunction> {
public:
    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {}
    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
    }
    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {}
    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {}
    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {}
    std::string get_name() const override { return "live_counted"; }
};

// Sorted streaming aggregation creates and destroys states in batches. The combinators must hand the batch destroy
// to the wrapped function, whose state is the one that owns memory.
template <typename Combinator>
void test_combinator_batch_destroy_with_selection() {
    LiveCountedFunction inner;
    AggStateDesc agg_state_desc("live_counted", TYPE_BIGINT_DESC, {TYPE_BIGINT_DESC}, false, 1);
    Combinator combinator(agg_state_desc, &inner);
    ASSERT_FALSE(combinator.is_pod_state());

    constexpr size_t chunk_size = 4;
    std::vector<uint8_t> buffer(chunk_size * combinator.size());
    Buffer<AggDataPtr> states(chunk_size);
    for (size_t i = 0; i < chunk_size; ++i) {
        states[i] = buffer.data() + i * combinator.size();
    }
    // selection == 0 means the row starts a new group and owns a state
    Filter selection = {0, 1, 0, 0};

    LiveCountedState::live = 0;
    combinator.batch_create_with_selection(nullptr, chunk_size, states, 0, selection);
    ASSERT_EQ(3, LiveCountedState::live);
    combinator.batch_destroy_with_selection(nullptr, chunk_size, states, 0, selection);
    ASSERT_EQ(0, LiveCountedState::live);
}

TEST_F(AggStateFunctionsTest, test_combinator_batch_destroy_with_selection) {
    test_combinator_batch_destroy_with_selection<AggStateMerge>();
    test_combinator_batch_destroy_with_selection<AggStateUnion>();
    test_combinator_batch_destroy_with_selection<AggStateCombine>();
    test_combinator_batch_destroy_with_selection<AggStateIf>();
}

// |input| holds a non-NULL row followed by two NULL rows. The nullable wrapper of |func_name| keeps NULL rows
// (IgnoreNull=false), and AggStateCombine reaches it through its single-row update rather than its batch paths.
void test_nullable_wrapper_keeps_null_rows(const std::string& func_name, const TypeDescriptor& arg_type,
                                           const ColumnPtr& input) {
    const TypeDescriptor array_int_type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    auto utils = std::make_unique<FunctionUtils>(nullptr, array_int_type, std::vector<TypeDescriptor>{arg_type});
    auto ctx = utils->get_fn_ctx();
    auto func = get_aggregate_function(func_name, TYPE_INT, TYPE_ARRAY, true);
    ASSERT_NE(func, nullptr);
    AggStateDesc agg_state_desc(func_name, array_int_type, {arg_type}, true, 1);
    AggStateCombine combine_func(agg_state_desc, func);

    auto aggregate = [&](auto&& update) {
        auto group1 = ManagedAggrState::create(ctx, func);
        auto group2 = ManagedAggrState::create(ctx, func);
        AggDataPtr states[] = {group1->state(), group1->state(), group2->state()};
        const Column* row_column = input.get();
        update(&row_column, states);
        auto result = ColumnHelper::create_column(array_int_type, true);
        func->serialize_to_column(ctx, group1->state(), result.get());
        func->serialize_to_column(ctx, group2->state(), result.get());
        return std::vector<std::string>{result->debug_item(0), result->debug_item(1)};
    };

    const std::vector<std::string> expected = {"[1,NULL]", "[NULL]"};
    ASSERT_EQ(expected, aggregate([&](const Column** columns, AggDataPtr* states) {
                  func->update_batch(ctx, input->size(), 0, columns, states);
              }));
    ASSERT_EQ(expected, aggregate([&](const Column** columns, AggDataPtr* states) {
                  for (size_t i = 0; i < input->size(); ++i) {
                      func->update(ctx, columns, states[i], i);
                  }
              }));
    ASSERT_EQ(expected, aggregate([&](const Column** columns, AggDataPtr* states) {
                  combine_func.update_batch(ctx, input->size(), 0, columns, states);
              }));
}

TEST_F(AggStateFunctionsTest, test_nullable_wrapper_single_row_update_keeps_null_rows) {
    const TypeDescriptor array_int_type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    test_nullable_wrapper_keeps_null_rows(
            "array_unique_agg", array_int_type,
            ColumnTestHelper::build_array_column<int32_t>(array_int_type, true, {{1}, NullArrayRow{}, NullArrayRow{}}));
    test_nullable_wrapper_keeps_null_rows("array_agg_distinct", TYPE_INT_DESC,
                                          ColumnTestHelper::build_nullable_column<int32_t>({1, 0, 0}, {0, 1, 1}));
}

// AggStateIf must skip the rows its predicate rejects. array_agg keeps NULL elements, so a rejected row must not reach
// it as a NULL argument, which is how a NULL value of a selected row reaches it.
TEST_F(AggStateFunctionsTest, test_agg_state_if_skips_rejected_rows) {
    const TypeDescriptor array_int_type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    auto utils = std::make_unique<FunctionUtils>(nullptr, array_int_type, std::vector<TypeDescriptor>{TYPE_INT_DESC});
    auto ctx = utils->get_fn_ctx();
    auto func = get_aggregate_function("array_agg", TYPE_INT, TYPE_ARRAY, true);
    ASSERT_NE(func, nullptr);
    AggStateDesc agg_state_desc("array_agg", array_int_type, {TYPE_INT_DESC}, true, 1);
    AggStateIf if_func(agg_state_desc, func);

    // Rows 0 and 2 pass the predicate: the value 1 and a NULL value.
    ColumnPtr values = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 0, 4}, {0, 0, 1, 0});
    auto predicate_data = BooleanColumn::create();
    for (uint8_t passes : {1, 0, 1, 0}) {
        predicate_data->append(passes);
    }
    ColumnPtr predicate = std::move(predicate_data);
    const Column* columns[] = {values.get(), predicate.get()};

    auto aggregate = [&](auto&& update) {
        auto state = ManagedAggrState::create(ctx, func);
        update(state->state());
        auto result = ColumnHelper::create_column(array_int_type, true);
        func->finalize_to_column(ctx, state->state(), result.get());
        return result->debug_item(0);
    };

    ASSERT_EQ("[1,NULL]", aggregate([&](AggDataPtr state) {
                  if_func.update_batch_single_state(ctx, values->size(), columns, state);
              }));
    ASSERT_EQ("[1,NULL]", aggregate([&](AggDataPtr state) {
                  AggDataPtr states[] = {state, state, state, state};
                  if_func.update_batch(ctx, values->size(), 0, columns, states);
              }));
    // The selection also skips row 2.
    ASSERT_EQ("[1]", aggregate([&](AggDataPtr state) {
                  AggDataPtr states[] = {state, state, state, state};
                  Filter selection = {0, 0, 1, 0};
                  if_func.update_batch_selectively(ctx, values->size(), 0, columns, states, selection);
              }));
}

// Runs AggStateIf over one chunk through every update interface and through streaming pre-aggregation + merge, and
// checks that each gives the expected finalized result.
static void check_agg_state_if_paths(const std::string& name, const TypeDescriptor& ret_type,
                                     const std::vector<TypeDescriptor>& arg_types, const TypeDescriptor& inter_type,
                                     const Columns& args, const ColumnPtr& predicate, const std::string& expected) {
    SCOPED_TRACE(name);
    auto utils = std::make_unique<FunctionUtils>(nullptr, ret_type, arg_types);
    auto* ctx = utils->get_fn_ctx();
    AggStateDesc desc(name, ret_type, arg_types, true, 7);
    const AggregateFunction* func = get_aggregate_function(desc);
    ASSERT_NE(func, nullptr);
    AggStateIf if_func(desc, func);

    const size_t num_rows = args[0]->size();
    std::vector<const Column*> columns;
    for (const auto& arg : args) {
        columns.push_back(arg.get());
    }
    columns.push_back(predicate.get());

    auto aggregate = [&](auto&& update) {
        auto state = ManagedAggrState::create(ctx, func);
        update(state->state());
        auto result = ColumnHelper::create_column(ret_type, true);
        if_func.finalize_to_column(ctx, state->state(), result.get());
        return result->debug_item(0);
    };
    std::vector<AggDataPtr> states(num_rows);
    auto same_state = [&](AggDataPtr state) {
        std::fill(states.begin(), states.end(), state);
        return states.data();
    };

    EXPECT_EQ(expected, aggregate([&](AggDataPtr state) {
                  if_func.update_batch_single_state(ctx, num_rows, columns.data(), state);
              }));
    EXPECT_EQ(expected, aggregate([&](AggDataPtr state) {
                  if_func.update_batch(ctx, num_rows, 0, columns.data(), same_state(state));
              }));
    Filter selection(num_rows, 0);
    EXPECT_EQ(expected, aggregate([&](AggDataPtr state) {
                  if_func.update_batch_selectively(ctx, num_rows, 0, columns.data(), same_state(state), selection);
              }));
    // Pre-aggregation into a hash table, then the merge of the serialized state.
    EXPECT_EQ(expected, aggregate([&](AggDataPtr state) {
                  auto partial = ManagedAggrState::create(ctx, func);
                  if_func.update_batch_single_state(ctx, num_rows, columns.data(), partial->state());
                  MutableColumnPtr serialized = ColumnHelper::create_column(inter_type, true);
                  if_func.serialize_to_column(ctx, partial->state(), serialized.get());
                  if_func.merge_batch_single_state(ctx, state, serialized.get(), 0, 1);
              }));
    // Streaming pre-aggregation, then the merge of its intermediate states.
    EXPECT_EQ(expected, aggregate([&](AggDataPtr state) {
                  MutableColumnPtr serialized = ColumnHelper::create_column(inter_type, true);
                  Columns srcs(args.begin(), args.end());
                  srcs.push_back(predicate);
                  if_func.convert_to_serialize_format(ctx, srcs, num_rows, serialized);
                  ASSERT_EQ(num_rows, serialized->size());
                  if_func.merge_batch_single_state(ctx, state, serialized.get(), 0, num_rows);
              }));
}

static ColumnPtr build_predicate(const std::vector<uint8_t>& values, const std::vector<uint8_t>& nulls) {
    auto data = BooleanColumn::create();
    for (uint8_t value : values) {
        data->append(value);
    }
    if (nulls.empty()) {
        return data;
    }
    auto null_column = NullColumn::create();
    for (uint8_t null : nulls) {
        null_column->append(null);
    }
    return NullableColumn::create(std::move(data), std::move(null_column));
}

// count merges its intermediate counts whatever their NULL flags, so streaming pre-aggregation must give a rejected
// row a count of 0.
TEST_F(AggStateFunctionsTest, test_agg_state_if_count_streaming) {
    const std::vector<TypeDescriptor> arg_types{TYPE_TINYINT_DESC};
    auto utils = std::make_unique<FunctionUtils>(nullptr, TYPE_BIGINT_DESC, arg_types);
    auto* ctx = utils->get_fn_ctx();
    for (bool nullable : {false, true}) {
        AggStateDesc desc("count", TYPE_BIGINT_DESC, arg_types, nullable, 7);
        const AggregateFunction* func = get_aggregate_function(desc);
        ASSERT_NE(func, nullptr);
        AggStateIf if_func(desc, func);
        const size_t num_rows = 6;
        Columns srcs{ColumnHelper::create_const_column<TYPE_TINYINT>(1, num_rows),
                     build_predicate({1, 0, 1, 1, 0, 1}, {0, 0, 0, 1, 0, 0})};
        MutableColumnPtr serialized = Int64Column::create();
        if_func.convert_to_serialize_format(ctx, srcs, num_rows, serialized);
        ASSERT_EQ(num_rows, serialized->size());
        auto state = ManagedAggrState::create(ctx, func);
        if_func.merge_batch_single_state(ctx, state->state(), serialized.get(), 0, num_rows);
        auto result = Int64Column::create();
        if_func.finalize_to_column(ctx, state->state(), result.get());
        EXPECT_EQ("3", result->debug_item(0));
    }
}

// sum skips NULL rows, so AggStateIf keeps its batch interfaces by making the argument NULL in the rejected rows.
TEST_F(AggStateFunctionsTest, test_agg_state_if_null_skipping_aggregate) {
    const std::vector<TypeDescriptor> args{TYPE_BIGINT_DESC};
    ColumnPtr values = ColumnTestHelper::build_nullable_column<int64_t>({1, 2, 0, 4, 8, 16}, {0, 0, 1, 0, 0, 0});
    // Row 1 is false, row 2 passes with a NULL value, row 3's predicate is NULL.
    ColumnPtr predicate = build_predicate({1, 0, 1, 1, 1, 1}, {0, 0, 0, 1, 0, 0});
    check_agg_state_if_paths("sum", TYPE_BIGINT_DESC, args, TYPE_BIGINT_DESC, {values}, predicate, "25");

    ColumnPtr not_null_values = ColumnTestHelper::build_column<int64_t>({1, 2, 3, 4, 8, 16});
    check_agg_state_if_paths("sum", TYPE_BIGINT_DESC, args, TYPE_BIGINT_DESC, {not_null_values}, predicate, "28");
    // Every row passes, then none does.
    check_agg_state_if_paths("sum", TYPE_BIGINT_DESC, args, TYPE_BIGINT_DESC, {values},
                             build_predicate({1, 1, 1, 1, 1, 1}, {}), "31");
    check_agg_state_if_paths("sum", TYPE_BIGINT_DESC, args, TYPE_BIGINT_DESC, {values},
                             build_predicate({0, 0, 0, 0, 0, 0}, {}), "NULL");
    // A literal NULL predicate is a const column whose data column isn't BOOLEAN.
    check_agg_state_if_paths("sum", TYPE_BIGINT_DESC, args, TYPE_BIGINT_DESC, {values},
                             ColumnHelper::create_const_null_column(values->size()), "NULL");
    check_agg_state_if_paths("sum", TYPE_BIGINT_DESC, args, TYPE_BIGINT_DESC, {values},
                             ColumnHelper::create_const_column<TYPE_BOOLEAN>(1, values->size()), "31");

    // bool_or has no nullable wrapper, and its streaming intermediate is the input column itself.
    ColumnPtr flags = ColumnTestHelper::build_column<uint8_t>({0, 1, 0, 0, 0, 0});
    check_agg_state_if_paths("bool_or", TYPE_BOOLEAN_DESC, {TYPE_BOOLEAN_DESC}, TYPE_BOOLEAN_DESC, {flags}, predicate,
                             "0");
    check_agg_state_if_paths("bool_or", TYPE_BOOLEAN_DESC, {TYPE_BOOLEAN_DESC}, TYPE_BOOLEAN_DESC, {flags},
                             build_predicate({1, 1, 1, 1, 1, 1}, {}), "1");
}

// array_agg_distinct keeps NULL rows, and its merge takes a NULL intermediate as a NULL value: a group no row reaches
// must give an empty array, however it is aggregated, and not one with a NULL.
TEST_F(AggStateFunctionsTest, test_agg_state_if_null_value_aggregate) {
    const std::vector<TypeDescriptor> args{TYPE_BIGINT_DESC};
    const TypeDescriptor array_type = TypeDescriptor::create_array_type(TYPE_BIGINT_DESC);
    ColumnPtr values = ColumnTestHelper::build_nullable_column<int64_t>({5, 5, 0, 7}, {0, 0, 1, 0});
    check_agg_state_if_paths("array_agg_distinct", array_type, args, array_type, {values},
                             build_predicate({1, 1, 0, 0}, {}), "[5]");
    check_agg_state_if_paths("array_agg_distinct", array_type, args, array_type, {values},
                             build_predicate({0, 0, 1, 0}, {}), "[NULL]");
    check_agg_state_if_paths("array_agg_distinct", array_type, args, array_type, {values},
                             build_predicate({0, 0, 0, 0}, {}), "[]");
    check_agg_state_if_paths("array_agg_distinct", array_type, args, array_type, {values},
                             ColumnHelper::create_const_null_column(values->size()), "[]");
}

// max_by ranks a row whose value is NULL, and array_agg keeps NULL elements: AggStateIf must skip the rejected rows
// instead of making the first argument NULL. In streaming pre-aggregation, max_by gives a rejected row a NULL key and
// array_agg gives it empty arrays.
TEST_F(AggStateFunctionsTest, test_agg_state_if_null_keeping_aggregate) {
    const TypeDescriptor varchar_type = TypeDescriptor::create_varchar_type(10);
    const std::vector<TypeDescriptor> max_by_args{varchar_type, TYPE_BIGINT_DESC};
    const TypeDescriptor varbinary_type = TypeDescriptor::create_varbinary_type(64);
    ColumnPtr names = ColumnTestHelper::build_nullable_column<Slice>({"a", "", "c", "d", "e"}, {0, 1, 0, 0, 0});
    ColumnPtr keys = ColumnTestHelper::build_column<int64_t>({1, 9, 3, 2, 7});
    // Rows 1 (the largest key, NULL value) and 4 are rejected.
    ColumnPtr predicate = build_predicate({1, 0, 1, 1, 1}, {0, 0, 0, 0, 1});
    check_agg_state_if_paths("max_by_v2", varchar_type, max_by_args, varbinary_type, {names, keys}, predicate, "'c'");
    check_agg_state_if_paths("max_by_v2", varchar_type, max_by_args, varbinary_type, {names, keys},
                             build_predicate({0, 1, 0, 0, 0}, {}), "NULL");
    check_agg_state_if_paths("max_by_v2", varchar_type, max_by_args, varbinary_type, {names, keys},
                             build_predicate({0, 0, 0, 0, 0}, {}), "NULL");
    check_agg_state_if_paths("max_by_v2", varchar_type, max_by_args, varbinary_type, {names, keys},
                             ColumnHelper::create_const_null_column(names->size()), "NULL");
    // A string key, NULL in a passing row.
    ColumnPtr numbers = ColumnTestHelper::build_column<int64_t>({10, 20, 30, 40, 50});
    ColumnPtr names_as_keys = ColumnTestHelper::build_nullable_column<Slice>({"b", "z", "c", "", "y"}, {0, 0, 0, 1, 0});
    check_agg_state_if_paths("max_by_v2", TYPE_BIGINT_DESC, {TYPE_BIGINT_DESC, varchar_type}, varbinary_type,
                             {numbers, names_as_keys}, predicate, "30");

    const TypeDescriptor array_int_type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    const TypeDescriptor array_agg_inter = TypeDescriptor::create_struct_type({"f0"}, {array_int_type});
    ColumnPtr values = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 0, 4, 5}, {0, 0, 1, 0, 0});
    check_agg_state_if_paths("array_agg", array_int_type, {TYPE_INT_DESC}, array_agg_inter, {values}, predicate,
                             "[1,NULL,4]");
    check_agg_state_if_paths("array_agg", array_int_type, {TYPE_INT_DESC}, array_agg_inter,
                             {ColumnHelper::create_const_column<TYPE_INT>(7, values->size())}, predicate, "[7,7,7]");
    check_agg_state_if_paths("array_agg", array_int_type, {TYPE_INT_DESC}, array_agg_inter,
                             {ColumnHelper::create_const_null_column(values->size())}, predicate, "[NULL,NULL,NULL]");
}

// Only the first argument is materialized by the aggregator, the others may be a constant NULL.
TEST_F(AggStateFunctionsTest, test_agg_state_if_constant_null_argument) {
    const TypeDescriptor varbinary_type = TypeDescriptor::create_varbinary_type(64);
    ColumnPtr doubles = ColumnTestHelper::build_column<double>({10, 20, 30, 40});
    ColumnPtr nulls = ColumnHelper::create_const_null_column(4);
    ColumnPtr predicate = build_predicate({1, 1, 0, 0}, {});
    check_agg_state_if_paths("covar_pop", TYPE_DOUBLE_DESC, {TYPE_DOUBLE_DESC, TYPE_DOUBLE_DESC}, varbinary_type,
                             {doubles, nulls}, predicate, "NULL");
}

// The caller turns off throwing on a failed allocation for a function that is not exception safe. It only sees the
// combinator, which must answer for the function it wraps.
TEST_F(AggStateFunctionsTest, test_combinators_forward_exception_safety) {
    auto check = [](const std::string& name, const TypeDescriptor& ret_type, const TypeDescriptor& arg_type,
                    bool expected) {
        SCOPED_TRACE(name);
        AggStateDesc desc(name, ret_type, {arg_type}, true, 7);
        const AggregateFunction* func = get_aggregate_function(desc);
        ASSERT_NE(func, nullptr);
        ASSERT_EQ(expected, func->is_exception_safe());
        EXPECT_EQ(expected, AggStateIf(desc, func).is_exception_safe());
        EXPECT_EQ(expected, AggStateUnion(desc, func).is_exception_safe());
        EXPECT_EQ(expected, AggStateMerge(desc, func).is_exception_safe());
        EXPECT_EQ(expected, AggStateCombine(desc, func).is_exception_safe());
    };
    check("sum", TYPE_BIGINT_DESC, TYPE_BIGINT_DESC, true);
    check("bitmap_agg", TypeDescriptor(TYPE_OBJECT), TYPE_BIGINT_DESC, false);
}

} // namespace starrocks
