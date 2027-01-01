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
#include <cstring>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

<<<<<<< HEAD
#include "column/array_column.h"
#include "column/column_builder.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/aggregate_state_allocator.h"
#include "exprs/agg/any_value.h"
#include "exprs/agg/array_agg.h"
#include "exprs/agg/group_concat.h"
#include "exprs/agg/maxmin.h"
#include "exprs/agg/nullable_aggregate.h"
#include "exprs/agg/sum.h"
#include "exprs/agg_state_function.h"
#include "exprs/arithmetic_operation.h"
#include "exprs/function_context.h"
#include "gen_cpp/Data_types.h"
#include "gen_cpp/Types_types.h"
#include "gutil/casts.h"
#include "runtime/agg_state_desc.h"
#include "runtime/mem_pool.h"
#include "runtime/time_types.h"
#include "testutil/function_utils.h"
#include "types/bitmap_value.h"
#include "util/slice.h"
#include "util/thrift_util.h"
#include "util/unaligned_access.h"

// These headers use AggStateDesc without including it, so they come after runtime/agg_state_desc.h.
#include "exprs/agg/agg_state_if.h"
#include "exprs/agg/agg_state_merge.h"
#include "exprs/agg/agg_state_union.h"
=======
#include "column/column_helper.h"
#include "column/variant_column.h"
#include "column/variant_encoder.h"
#include "common/config_exec_fwd.h"
#include "exprs/agg/base_aggregate_test.h"
#include "testutil/column_test_helper.h"
#include "testutil/type_test_helper.h"
>>>>>>> 29f73bf ([BugFix] Fix constant arguments in streaming pre-aggregation, OR bloom filter pruning, array_sum folding and other wrong results (#89259))

namespace starrocks {
// adaptor to TypeDescriptor
struct UTRawType {
    LogicalType type;
    int precision;
    int scale;
    operator TypeDescriptor() {
        TypeDescriptor type_desc;
        type_desc.type = type;
        type_desc.precision = precision;
        type_desc.scale = scale;
        return type_desc;
    }
};

class AggregateTest : public testing::Test {
public:
    AggregateTest() = default;

    void SetUp() override {
        utils = new FunctionUtils();
        ctx = utils->get_fn_ctx();
        _allocator = std::make_unique<CountingAllocatorWithHook>();
        tls_agg_state_allocator = _allocator.get();
    }
    void TearDown() override {
        delete utils;
        tls_agg_state_allocator = nullptr;
        _allocator.reset();
    }

private:
    FunctionUtils* utils{};
    FunctionContext* ctx{};
    std::unique_ptr<CountingAllocatorWithHook> _allocator;
};

class ManagedAggrState {
public:
    ~ManagedAggrState() { _func->destroy(_ctx, _state); }
    static std::unique_ptr<ManagedAggrState> create(FunctionContext* ctx, const AggregateFunction* func) {
        return std::make_unique<ManagedAggrState>(ctx, func);
    }
    AggDataPtr state() { return _state; }

private:
    ManagedAggrState(FunctionContext* ctx, const AggregateFunction* func) : _ctx(ctx), _func(func) {
        _state = _mem_pool.allocate_aligned(func->size(), func->alignof_size());
        _func->create(_ctx, _state);
    }
    FunctionContext* _ctx;
    const AggregateFunction* _func;
    MemPool _mem_pool;
    AggDataPtr _state;
};

template <typename T>
ColumnPtr gen_input_column1() {
    using DataColumn = typename ColumnTraits<T>::ColumnType;
    auto column = DataColumn::create();
    for (int i = 0; i < 1024; i++) {
        column->append(i);
    }
    column->append(100);
    column->append(200);
    return column;
}

template <LogicalType LT>
ColumnPtr gen_input_decimal_column1(const FunctionContext::TypeDesc* type_desc) {
    auto column = RunTimeColumnType<LT>::create(type_desc->precision, type_desc->scale);
    for (int i = 0; i < 1024; i++) {
        column->append(i);
    }
    column->append(100);
    column->append(200);
    return column;
}

template <typename T>
ColumnPtr gen_input_column2() {
    using DataColumn = typename ColumnTraits<T>::ColumnType;
    auto column = DataColumn::create();
    for (int i = 2000; i < 3000; i++) {
        column->append(i);
    }
    return column;
}

template <>
ColumnPtr gen_input_column1<Slice>() {
    auto column = BinaryColumn::create();
    std::vector<Slice> strings{{"ddd"}, {"ddd"}, {"eeeee"}, {"ff"}, {"ff"}, {"ddd"}};
    column->append_strings(strings.data(), strings.size());
    return column;
}

template <>
ColumnPtr gen_input_column2<Slice>() {
    auto column2 = BinaryColumn::create();
    std::vector<Slice> strings2{{"kkk"}, {"k"}, {"kk"}, {"kkk"}};
    column2->append_strings(strings2.data(), strings2.size());
    return column2;
}

template <>
ColumnPtr gen_input_column1<DecimalV2Value>() {
    auto column = DecimalColumn::create();
    column->append(DecimalV2Value(1));
    column->append(DecimalV2Value(2));
    column->append(DecimalV2Value(3));
    return column;
}

template <>
ColumnPtr gen_input_column2<DecimalV2Value>() {
    auto column2 = DecimalColumn::create();
    column2->append(DecimalV2Value(7));
    column2->append(DecimalV2Value(8));
    column2->append(DecimalV2Value(3));
    return column2;
}

template <>
ColumnPtr gen_input_column1<TimestampValue>() {
    auto column = TimestampColumn::create();
    for (int j = 0; j < 20; ++j) {
        column->append(TimestampValue::create(2000 + j, 1, 1, 0, 30, 30));
    }
    column->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
    column->append(TimestampValue::create(2001, 1, 1, 0, 30, 30));
    return column;
}

template <>
ColumnPtr gen_input_column2<TimestampValue>() {
    auto column = TimestampColumn::create();
    for (int j = 0; j < 20; ++j) {
        column->append(TimestampValue::create(1000 + j, 1, 1, 0, 30, 30));
    }
    column->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
    column->append(TimestampValue::create(1000, 1, 1, 0, 30, 30));
    return column;
}

template <>
ColumnPtr gen_input_column1<DateValue>() {
    auto column = DateColumn::create();
    for (int j = 0; j < 20; ++j) {
        column->append(DateValue::create(2000 + j, 1, 1));
    }
    column->append(DateValue::create(2000, 1, 1));
    column->append(DateValue::create(2001, 1, 1));
    return column;
}

template <>
ColumnPtr gen_input_column2<DateValue>() {
    auto column = DateColumn::create();
    for (int j = 0; j < 20; ++j) {
        column->append(DateValue::create(1000 + j, 1, 1));
    }
    column->append(DateValue::create(2000, 1, 1));
    column->append(DateValue::create(1000, 1, 1));
    return column;
}

template <LogicalType LT>
ColumnPtr gen_input_decimal_column2(const FunctionContext::TypeDesc* type_desc) {
    auto column = RunTimeColumnType<LT>::create(type_desc->precision, type_desc->scale);
    for (int i = 2000; i < 3000; i++) {
        column->append(i);
    }
    return column;
}

template <typename T, typename TResult>
void test_agg_function(FunctionContext* ctx, const AggregateFunction* func, TResult update_result1,
                       TResult update_result2, TResult merge_result) {
    int64_t mem_usage = 0;
    ctx->set_mem_usage_counter(&mem_usage);
    using ResultColumn = typename ColumnTraits<TResult>::ColumnType;
    using ResultColumnPtr = typename ColumnTraits<TResult>::ColumnType::Ptr;
    ResultColumnPtr result_column = ResultColumn::create();

    // update input column 1
    auto aggr_state = ManagedAggrState::create(ctx, func);
    ColumnPtr column;
    column = gen_input_column1<T>();
    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, aggr_state->state());
    func->finalize_to_column(ctx, aggr_state->state(), result_column.get());
    ASSERT_EQ(update_result1, result_column->get_data()[0]);

    // update input column 2
    auto aggr_state2 = ManagedAggrState::create(ctx, func);
    ColumnPtr column2;
    column2 = gen_input_column2<T>();
    row_column = column2.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, aggr_state2->state());
    func->finalize_to_column(ctx, aggr_state2->state(), result_column.get());
    ASSERT_EQ(update_result2, result_column->get_data()[1]);

    // merge column 1 and column 2
    ColumnPtr serde_column = BinaryColumn::create();
    std::string func_name = func->get_name();
    if (func_name == "count" || func_name == "sum" || func_name == "maxmin") {
        serde_column = ResultColumn::create();
    }

    func->serialize_to_column(ctx, aggr_state->state(), serde_column.get());
    func->merge(ctx, serde_column.get(), aggr_state2->state(), 0);
    func->finalize_to_column(ctx, aggr_state2->state(), result_column.get());
    ASSERT_EQ(merge_result, result_column->get_data()[2]);
}

template <LogicalType LT, typename TResult = RunTimeCppType<TYPE_DECIMAL128>, typename = DecimalLTGuard<LT>>
void test_decimal_agg_function(FunctionContext* ctx, const AggregateFunction* func, TResult update_result1,
                               TResult update_result2, TResult merge_result) {
    using ResultColumn = RunTimeColumnType<TYPE_DECIMAL128>;
    using ResultColumnPtr = typename RunTimeColumnType<TYPE_DECIMAL128>::Ptr;
    const auto& result_type = ctx->get_return_type();
    ResultColumnPtr result_column = ResultColumn::create(result_type.precision, result_type.scale);

    // update input column 1
    auto aggr_state = ManagedAggrState::create(ctx, func);
    ColumnPtr column = gen_input_decimal_column1<LT>(ctx->get_arg_type(0));
    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, aggr_state->state());
    func->finalize_to_column(ctx, aggr_state->state(), result_column.get());
    ASSERT_EQ(update_result1, result_column->get_data()[0]);

    // update input column 2
    auto aggr_state2 = ManagedAggrState::create(ctx, func);
    ColumnPtr column2 = gen_input_decimal_column2<LT>(ctx->get_arg_type(0));
    row_column = column2.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, aggr_state2->state());
    func->finalize_to_column(ctx, aggr_state2->state(), result_column.get());
    ASSERT_EQ(update_result2, result_column->get_data()[1]);

    // merge column 1 and column 2
    ColumnPtr serde_column = BinaryColumn::create();
    std::string func_name = func->get_name();
    if (func_name == "count" || func_name == "sum" || func_name == "decimal_sum" || func_name == "maxmin") {
        serde_column = ResultColumn::create(result_type.precision, result_type.scale);
    }

    func->serialize_to_column(ctx, aggr_state->state(), serde_column.get());
    func->merge(ctx, serde_column.get(), aggr_state2->state(), 0);
    func->finalize_to_column(ctx, aggr_state2->state(), result_column.get());
    ASSERT_EQ(merge_result, result_column->get_data()[2]);
}

template <typename T, typename TResult>
void test_agg_variance_function(FunctionContext* ctx, const AggregateFunction* func, TResult update_result1,
                                TResult update_result2, TResult merge_result) {
    using ResultColumn = typename ColumnTraits<TResult>::ColumnType;
    using ResultColumnPtr = typename ColumnTraits<TResult>::ColumnType::Ptr;
    ResultColumnPtr result_column = ResultColumn::create();

    auto state = ManagedAggrState::create(ctx, func);
    // update input column 1
    ColumnPtr column = gen_input_column1<T>();
    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, state->state());
    func->finalize_to_column(ctx, state->state(), result_column.get());
    ASSERT_EQ(update_result1, result_column->get_data()[0]);

    // update input column 2
    auto state2 = ManagedAggrState::create(ctx, func);
    ColumnPtr column2 = gen_input_column2<T>();
    row_column = column2.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, state2->state());
    func->finalize_to_column(ctx, state2->state(), result_column.get());
    ASSERT_EQ(update_result2, result_column->get_data()[1]);

    // merge column 1 and column 2
    ColumnPtr serde_column = BinaryColumn::create();
    func->serialize_to_column(ctx, state->state(), serde_column.get());
    func->merge(ctx, serde_column.get(), state2->state(), 0);
    func->finalize_to_column(ctx, state2->state(), result_column.get());
    ASSERT_TRUE(std::abs(merge_result - result_column->get_data()[2]) < 1e-8);
}

TEST_F(AggregateTest, test_count) {
    const AggregateFunction* func = get_aggregate_function("count", TYPE_BIGINT, TYPE_BIGINT, false);
    test_agg_function<int16_t, int64_t>(ctx, func, 1026, 1000, 2026);
    test_agg_function<int32_t, int64_t>(ctx, func, 1026, 1000, 2026);
    test_agg_function<int64_t, int64_t>(ctx, func, 1026, 1000, 2026);
    test_agg_function<int128_t, int64_t>(ctx, func, 1026, 1000, 2026);
    test_agg_function<float, int64_t>(ctx, func, 1026, 1000, 2026);
    test_agg_function<double, int64_t>(ctx, func, 1026, 1000, 2026);
    test_agg_function<DecimalV2Value, int64_t>(ctx, func, 3, 3, 6);
    test_agg_function<Slice, int64_t>(ctx, func, 6, 4, 10);
    test_agg_function<TimestampValue, int64_t>(ctx, func, 22, 22, 44);
    test_agg_function<DateValue, int64_t>(ctx, func, 22, 22, 44);
}

TEST_F(AggregateTest, test_sum) {
    const AggregateFunction* func = get_aggregate_function("sum", TYPE_SMALLINT, TYPE_BIGINT, false);
    test_agg_function<int16_t, int64_t>(ctx, func, 524076, 2499500, 3023576);

    func = get_aggregate_function("sum", TYPE_INT, TYPE_BIGINT, false);
    test_agg_function<int32_t, int64_t>(ctx, func, 524076, 2499500, 3023576);

    func = get_aggregate_function("sum", TYPE_BIGINT, TYPE_BIGINT, false);
    test_agg_function<int64_t, int64_t>(ctx, func, 524076, 2499500, 3023576);

    func = get_aggregate_function("sum", TYPE_LARGEINT, TYPE_LARGEINT, false);
    test_agg_function<int128_t, int128_t>(ctx, func, 524076, 2499500, 3023576);

    func = get_aggregate_function("sum", TYPE_FLOAT, TYPE_DOUBLE, false);
    test_agg_function<float, double>(ctx, func, 524076, 2499500, 3023576);

    func = get_aggregate_function("sum", TYPE_DOUBLE, TYPE_DOUBLE, false);
    test_agg_function<double, double>(ctx, func, 524076, 2499500, 3023576);

    func = get_aggregate_function("sum", TYPE_DECIMALV2, TYPE_DECIMALV2, false);
    test_agg_function<DecimalV2Value, DecimalV2Value>(ctx, func, DecimalV2Value{6}, DecimalV2Value{18},
                                                      DecimalV2Value{24});
}

TEST_F(AggregateTest, test_decimal_sum) {
    {
        const auto* func = get_aggregate_function("decimal_sum", TYPE_DECIMAL32, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL32, .precision = 9, .scale = 9}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 9});
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        test_decimal_agg_function<TYPE_DECIMAL32>(ctx, func, 524076, 2499500, 3023576);
    }
    {
        const auto* func = get_aggregate_function("decimal_sum", TYPE_DECIMAL64, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL64, .precision = 9, .scale = 3}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 3});
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        test_decimal_agg_function<TYPE_DECIMAL64>(ctx, func, 524076, 2499500, 3023576);
    }
    {
        const auto* func = get_aggregate_function("decimal_sum", TYPE_DECIMAL128, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 15}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 15});
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        test_decimal_agg_function<TYPE_DECIMAL128>(ctx, func, 524076, 2499500, 3023576);
    }
}

TEST_F(AggregateTest, test_avg) {
    const AggregateFunction* func = get_aggregate_function("avg", TYPE_SMALLINT, TYPE_DOUBLE, false);
    test_agg_function<int16_t, double>(ctx, func, 524076 / 1026.0, 2499500 / 1000.0, 3023576 / 2026.0);

    func = get_aggregate_function("avg", TYPE_INT, TYPE_DOUBLE, false);
    test_agg_function<int32_t, double>(ctx, func, 524076 / 1026.0, 2499500 / 1000.0, 3023576 / 2026.0);

    func = get_aggregate_function("avg", TYPE_BIGINT, TYPE_DOUBLE, false);
    test_agg_function<int64_t, double>(ctx, func, 524076 / 1026.0, 2499500 / 1000.0, 3023576 / 2026.0);

    func = get_aggregate_function("avg", TYPE_LARGEINT, TYPE_DOUBLE, false);
    test_agg_function<int128_t, double>(ctx, func, 524076 / 1026.0, 2499500 / 1000.0, 3023576 / 2026.0);

    func = get_aggregate_function("avg", TYPE_FLOAT, TYPE_DOUBLE, false);
    test_agg_function<float, double>(ctx, func, 524076 / 1026.0, 2499500 / 1000.0, 3023576 / 2026.0);

    func = get_aggregate_function("avg", TYPE_DOUBLE, TYPE_DOUBLE, false);
    test_agg_function<double, double>(ctx, func, 524076 / 1026.0, 2499500 / 1000.0, 3023576 / 2026.0);

    func = get_aggregate_function("avg", TYPE_DECIMALV2, TYPE_DECIMALV2, false);
    test_agg_function<DecimalV2Value, DecimalV2Value>(ctx, func, DecimalV2Value{2}, DecimalV2Value{6},
                                                      DecimalV2Value{4});

    func = get_aggregate_function("avg", TYPE_DATETIME, TYPE_DATETIME, false);
    test_agg_function<TimestampValue, TimestampValue>(ctx, func, TimestampValue::create(2008, 9, 6, 10, 19, 35),
                                                      TimestampValue::create(1054, 2, 2, 20, 8, 41),
                                                      TimestampValue::create(1531, 5, 22, 15, 14, 9));

    func = get_aggregate_function("avg", TYPE_DATE, TYPE_DATE, false);
    test_agg_function<DateValue, DateValue>(ctx, func, DateValue{2454716}, DateValue{2106058}, DateValue{2280387});
}

TEST_F(AggregateTest, test_decimal_avg) {
    {
        const auto* func = get_aggregate_function("decimal_avg", TYPE_DECIMAL32, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL32, .precision = 9, .scale = 9}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 12});
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        auto update_result1 = decimal_div_integer<int128_t>(524076, 1026, 9);
        auto update_result2 = decimal_div_integer<int128_t>(2499500, 1000, 9);
        auto merge_result = decimal_div_integer<int128_t>(3023576, 2026, 9);
        test_decimal_agg_function<TYPE_DECIMAL32>(ctx, func, update_result1, update_result2, merge_result);
    }
    {
        const auto* func = get_aggregate_function("decimal_avg", TYPE_DECIMAL64, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL64, .precision = 9, .scale = 3}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 9});
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        auto update_result1 = decimal_div_integer<int128_t>(524076, 1026, 3);
        auto update_result2 = decimal_div_integer<int128_t>(2499500, 1000, 3);
        auto merge_result = decimal_div_integer<int128_t>(3023576, 2026, 3);
        test_decimal_agg_function<TYPE_DECIMAL64>(ctx, func, update_result1, update_result2, merge_result);
    }
    {
        const auto* func = get_aggregate_function("decimal_avg", TYPE_DECIMAL128, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 15}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 15});
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        auto update_result1 = decimal_div_integer<int128_t>(524076, 1026, 15);
        auto update_result2 = decimal_div_integer<int128_t>(2499500, 1000, 15);
        auto merge_result = decimal_div_integer<int128_t>(3023576, 2026, 15);
        test_decimal_agg_function<TYPE_DECIMAL128>(ctx, func, update_result1, update_result2, merge_result);
    }
}

TEST_F(AggregateTest, test_variance) {
    double variance_result0;
    {
        double count = 1026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        variance_result0 = variance_sum / count;
    }

    double variance_result1;
    {
        double count = 1000;
        double avg_value = (4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result1 = variance_sum / count;
    }

    double variance_result2;
    {
        double count = 2026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200 + 4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result2 = variance_sum / count;
    }

    {
        const AggregateFunction* func = get_aggregate_function("variance", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }

    {
        const AggregateFunction* func = get_aggregate_function("variance_pop", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }

    {
        const AggregateFunction* func = get_aggregate_function("var_pop", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }
}

TEST_F(AggregateTest, test_variance_samp) {
    double variance_result0;
    {
        double count = 1026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        variance_result0 = variance_sum / (count - 1);
    }

    double variance_result1;
    {
        double count = 1000;
        double avg_value = (4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result1 = variance_sum / (count - 1);
    }

    double variance_result2;
    {
        double count = 2026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200 + 4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result2 = variance_sum / (count - 1);
    }

    {
        const AggregateFunction* func = get_aggregate_function("variance_samp", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }

    {
        const AggregateFunction* func = get_aggregate_function("var_samp", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }
}

TEST_F(AggregateTest, test_stddev) {
    double variance_result0;
    {
        double count = 1026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        variance_result0 = sqrt(variance_sum / count);
    }

    double variance_result1;
    {
        double count = 1000;
        double avg_value = (4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result1 = sqrt(variance_sum / count);
    }

    double variance_result2;
    {
        double count = 2026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200 + 4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result2 = sqrt(variance_sum / count);
    }

    {
        const AggregateFunction* func = get_aggregate_function("stddev", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }

    {
        const AggregateFunction* func = get_aggregate_function("stddev_pop", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }

    {
        const auto* func = get_aggregate_function("std", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }
}

TEST_F(AggregateTest, test_stddev_samp) {
    double variance_result0;
    {
        double count = 1026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        variance_result0 = sqrt(variance_sum / (count - 1));
    }

    double variance_result1;
    {
        double count = 1000;
        double avg_value = (4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result1 = sqrt(variance_sum / (count - 1));
    }

    double variance_result2;
    {
        double count = 2026;
        double avg_value = (1023 * 1024 / 2 + 100 + 200 + 4999 * 1000 / 2) / count;
        double variance_sum = 0;
        for (int i = 0; i < 1024; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_sum += (100 - avg_value) * (100 - avg_value);
        variance_sum += (200 - avg_value) * (200 - avg_value);
        for (int i = 2000; i < 3000; ++i) {
            variance_sum += (i - avg_value) * (i - avg_value);
        }
        variance_result2 = sqrt(variance_sum / (count - 1));
    }

    {
        const AggregateFunction* func = get_aggregate_function("stddev_samp", TYPE_SMALLINT, TYPE_DOUBLE, false);
        test_agg_variance_function<int16_t, double>(ctx, func, variance_result0, variance_result1, variance_result2);
    }
}

void test_max_by_helper(FunctionContext* ctx, const char* max_by_name) {
    const AggregateFunction* func = get_aggregate_function(max_by_name, TYPE_VARCHAR, TYPE_INT, false);
    Int32Column::Ptr result_column = Int32Column::create();
    auto aggr_state = ManagedAggrState::create(ctx, func);
    Int32Column::Ptr int_column = Int32Column::create();
    for (int i = 0; i < 10; i++) {
        int_column->append(i);
    }
    BinaryColumn::Ptr varchar_column = BinaryColumn::create();
    std::vector<Slice> strings{{"aaa"}, {"ddd"}, {"zzzz"}, {"ff"}, {"ff"}, {"ddd"}, {"ddd"}, {"ddd"}, {"ddd"}, {""}};
    varchar_column->append_strings(strings.data(), strings.size());
    Columns columns;
    columns.emplace_back(int_column);
    columns.emplace_back(varchar_column);
    std::vector<const Column*> raw_columns;
    raw_columns.resize(columns.size());
    for (int i = 0; i < columns.size(); ++i) {
        raw_columns[i] = columns[i].get();
    }
    func->update_batch_single_state(ctx, int_column->size(), raw_columns.data(), aggr_state->state());
    func->finalize_to_column(ctx, aggr_state->state(), result_column.get());
    ASSERT_EQ(2, result_column->get_data()[0]);

    //test nullable column
    func = get_aggregate_function(max_by_name, TYPE_DECIMALV2, TYPE_DOUBLE, false);
    aggr_state = ManagedAggrState::create(ctx, func);
    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    NullColumn::Ptr null_column1 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column1->append(i + 0.11);
        null_column1->append(i % 13 ? false : true);
    }
    NullableColumn::Ptr doubleColumn = NullableColumn::create(std::move(data_column1), std::move(null_column1));
    DecimalColumn::Ptr data_column2 = DecimalColumn::create();
    NullColumn::Ptr null_column2 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column2->append(DecimalV2Value(i));
        null_column2->append(i % 11 ? false : true);
    }
    NullableColumn::Ptr decimalColumn = NullableColumn::create(std::move(data_column2), std::move(null_column2));
    DoubleColumn::Ptr data_column3 = DoubleColumn::create();
    NullColumn::Ptr null_column3 = NullColumn::create();
    NullableColumn::Ptr nullable_result_column =
            NullableColumn::create(std::move(data_column3), std::move(null_column3));
    Columns nullColumns;
    nullColumns.emplace_back(doubleColumn);
    nullColumns.emplace_back(decimalColumn);
    std::vector<const Column*> raw_nullColumns;
    raw_nullColumns.resize(nullColumns.size());
    for (int i = 0; i < nullColumns.size(); ++i) {
        raw_nullColumns[i] = nullColumns[i].get();
    }
    func->update_batch_single_state(ctx, doubleColumn->size(), raw_nullColumns.data(), aggr_state->state());
    func->finalize_to_column(ctx, aggr_state->state(), nullable_result_column.get());
    ASSERT_EQ(98.11, nullable_result_column->data_column()->get(0).get<double>());
}

TEST_F(AggregateTest, test_max_by) {
    test_max_by_helper(ctx, "max_by");
}

TEST_F(AggregateTest, test_max_by_v2) {
    test_max_by_helper(ctx, "max_by_v2");
}

// The winning row is not row 0, so reading a constant value column at the winning row number is out of bounds.
TEST_F(AggregateTest, test_maxmin_by_constant_value_result) {
    constexpr size_t kRows = 2000;
    const TypeDescriptor value_type(TYPE_BIGINT);
    ColumnPtr value = ColumnHelper::create_const_column<TYPE_BIGINT>(42, kRows);
    auto int_keys = Int64Column::create();
    auto string_keys = BinaryColumn::create();
    for (size_t i = 0; i < kRows; ++i) {
        // The middle row is the largest key, the last row the smallest one.
        const int64_t key = i == kRows / 2 ? 9 : (i + 1 == kRows ? 1 : 5);
        int_keys->append(key);
        string_keys->append(std::to_string(key));
    }
    const std::vector<std::pair<TypeDescriptor, ColumnPtr>> keys = {
            {TypeDescriptor(TYPE_BIGINT), std::move(int_keys)},
            {TypeDescriptor::create_varchar_type(10), std::move(string_keys)}};

    for (const auto& [key_type, key] : keys) {
        for (const char* name : {"max_by", "min_by", "max_by_v2", "min_by_v2"}) {
            SCOPED_TRACE(std::string(name) + " " + key_type.debug_string());
            const AggregateFunction* func = get_aggregate_function(name, key_type.type, value_type.type, false);
            ASSERT_NE(nullptr, func);
            std::unique_ptr<FunctionContext> local_ctx(
                    FunctionContext::create_test_context({value_type, key_type}, value_type));
            std::vector<const Column*> columns{value.get(), key.get()};

            auto by_row = ManagedAggrState::create(local_ctx.get(), func);
            for (size_t i = 0; i < kRows; ++i) {
                func->update(local_ctx.get(), columns.data(), by_row->state(), i);
            }
            auto batch = ManagedAggrState::create(local_ctx.get(), func);
            func->update_batch_single_state(local_ctx.get(), kRows, columns.data(), batch->state());

            for (AggDataPtr state : {by_row->state(), batch->state()}) {
                auto result = ColumnHelper::create_column(value_type, true);
                func->finalize_to_column(local_ctx.get(), state, result.get());
                ASSERT_EQ(1, result->size());
                ASSERT_FALSE(result->is_null(0));
                ASSERT_EQ(42, result->get(0).get_int64());
            }
        }
    }
}

void test_min_by_helper(FunctionContext* ctx, const char* min_by_name) {
    const AggregateFunction* func = get_aggregate_function(min_by_name, TYPE_VARCHAR, TYPE_INT, false);
    Int32Column::Ptr result_column = Int32Column::create();
    auto aggr_state = ManagedAggrState::create(ctx, func);
    Int32Column::Ptr int_column = Int32Column::create();
    for (int i = 0; i < 10; i++) {
        int_column->append(i);
    }
    BinaryColumn::Ptr varchar_column = BinaryColumn::create();
    std::vector<Slice> strings{{"ccc"}, {"aaa"}, {"ddd"}, {"zzzz"}, {"ff"}, {"ff"}, {"ddd"}, {"ddd"}, {"ddd"}, {"ddd"}};
    varchar_column->append_strings(strings.data(), strings.size());
    Columns columns;
    columns.emplace_back(int_column);
    columns.emplace_back(varchar_column);
    std::vector<const Column*> raw_columns;
    raw_columns.resize(columns.size());
    for (int i = 0; i < columns.size(); ++i) {
        raw_columns[i] = columns[i].get();
    }
    func->update_batch_single_state(ctx, int_column->size(), raw_columns.data(), aggr_state->state());
    func->finalize_to_column(ctx, aggr_state->state(), result_column.get());
    ASSERT_EQ(1, result_column->get_data()[0]);

    //test nullable column
    func = get_aggregate_function(min_by_name, TYPE_DECIMALV2, TYPE_DOUBLE, false);
    aggr_state = ManagedAggrState::create(ctx, func);
    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    NullColumn::Ptr null_column1 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column1->append(i + 0.11);
        null_column1->append(i % 13 ? false : true);
    }
    NullableColumn::Ptr doubleColumn = NullableColumn::create(std::move(data_column1), std::move(null_column1));
    DecimalColumn::Ptr data_column2 = DecimalColumn::create();
    NullColumn::Ptr null_column2 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column2->append(DecimalV2Value(i));
        null_column2->append(i % 11 ? false : true);
    }
    NullableColumn::Ptr decimalColumn = NullableColumn::create(std::move(data_column2), std::move(null_column2));
    DoubleColumn::Ptr data_column3 = DoubleColumn::create();
    NullColumn::Ptr null_column3 = NullColumn::create();
    NullableColumn::Ptr nullable_result_column =
            NullableColumn::create(std::move(data_column3), std::move(null_column3));
    Columns nullColumns;
    nullColumns.emplace_back(doubleColumn);
    nullColumns.emplace_back(decimalColumn);
    std::vector<const Column*> raw_nullColumns;
    raw_nullColumns.resize(nullColumns.size());
    for (int i = 0; i < nullColumns.size(); ++i) {
        raw_nullColumns[i] = nullColumns[i].get();
    }
    func->update_batch_single_state(ctx, doubleColumn->size(), raw_nullColumns.data(), aggr_state->state());
    func->finalize_to_column(ctx, aggr_state->state(), nullable_result_column.get());
    ASSERT_EQ(1.11, nullable_result_column->data_column()->get(0).get<double>());
}

TEST_F(AggregateTest, test_min_by) {
    test_min_by_helper(ctx, "min_by");
}

TEST_F(AggregateTest, test_min_by_v2) {
    test_min_by_helper(ctx, "min_by_v2");
}

void test_max_by_with_nullable_aggregator_helper(FunctionContext* ctx, const char* max_by_name) {
    const AggregateFunction* func = get_aggregate_function(max_by_name, TYPE_VARCHAR, TYPE_INT, true);
    auto* ctx_with_args0 = FunctionContext::create_test_context(
            {UTRawType{.type = TYPE_INT}, UTRawType{.type = TYPE_VARCHAR}}, UTRawType{.type = TYPE_INT});
    std::unique_ptr<FunctionContext> gc_ctx0(ctx_with_args0);

    Int32Column::Ptr result_column = Int32Column::create();
    auto aggr_state = ManagedAggrState::create(ctx_with_args0, func);
    Int32Column::Ptr int_column = Int32Column::create();
    for (int i = 0; i < 10; i++) {
        int_column->append(i);
    }
    BinaryColumn::Ptr varchar_column = BinaryColumn::create();
    std::vector<Slice> strings{{"aaa"}, {"ddd"}, {"zzzz"}, {"ff"}, {"ff"}, {"ddd"}, {"ddd"}, {"ddd"}, {"ddd"}, {""}};
    varchar_column->append_strings(strings.data(), strings.size());
    Columns columns;
    columns.emplace_back(int_column);
    columns.emplace_back(varchar_column);
    std::vector<const Column*> raw_columns;
    raw_columns.resize(columns.size());
    for (int i = 0; i < columns.size(); ++i) {
        raw_columns[i] = columns[i].get();
    }
    func->update_batch_single_state(ctx_with_args0, int_column->size(), raw_columns.data(), aggr_state->state());
    func->finalize_to_column(ctx_with_args0, aggr_state->state(), result_column.get());
    ASSERT_EQ(2, result_column->get_data()[0]);

    //test nullable column
    func = get_aggregate_function(max_by_name, TYPE_DECIMALV2, TYPE_DOUBLE, true);
    auto* ctx_with_args1 = FunctionContext::create_test_context(
            {UTRawType{.type = TYPE_DOUBLE}, UTRawType{.type = TYPE_DECIMALV2, .precision = 38, .scale = 9}},
            UTRawType{.type = TYPE_DOUBLE});
    std::unique_ptr<FunctionContext> gc_ctx1(ctx_with_args1);

    aggr_state = ManagedAggrState::create(ctx_with_args1, func);
    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    NullColumn::Ptr null_column1 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column1->append(i + 0.11);
        null_column1->append(i % 13 ? false : true);
    }
    NullableColumn::Ptr doubleColumn = NullableColumn::create(std::move(data_column1), std::move(null_column1));
    DecimalColumn::Ptr data_column2 = DecimalColumn::create();
    NullColumn::Ptr null_column2 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column2->append(DecimalV2Value(i));
        null_column2->append(i % 11 ? false : true);
    }
    NullableColumn::Ptr decimalColumn = NullableColumn::create(std::move(data_column2), std::move(null_column2));
    DoubleColumn::Ptr data_column3 = DoubleColumn::create();
    NullColumn::Ptr null_column3 = NullColumn::create();
    NullableColumn::Ptr nullable_result_column =
            NullableColumn::create(std::move(data_column3), std::move(null_column3));
    Columns nullColumns;
    nullColumns.emplace_back(doubleColumn);
    nullColumns.emplace_back(decimalColumn);
    std::vector<const Column*> raw_nullColumns;
    raw_nullColumns.resize(nullColumns.size());
    for (int i = 0; i < nullColumns.size(); ++i) {
        raw_nullColumns[i] = nullColumns[i].get();
    }
    func->update_batch_single_state(ctx_with_args1, doubleColumn->size(), raw_nullColumns.data(), aggr_state->state());
    func->finalize_to_column(ctx_with_args1, aggr_state->state(), nullable_result_column.get());
    ASSERT_EQ(98.11, nullable_result_column->data_column()->get(0).get<double>());
}
TEST_F(AggregateTest, test_max_by_with_nullable_aggregator) {
    test_max_by_with_nullable_aggregator_helper(ctx, "max_by");
}
TEST_F(AggregateTest, test_max_by_v2_with_nullable_aggregator) {
    test_max_by_with_nullable_aggregator_helper(ctx, "max_by_v2");
}

void test_min_by_with_nullable_aggregator_helper(FunctionContext* ctx, const char* min_by_name) {
    const AggregateFunction* func = get_aggregate_function(min_by_name, TYPE_VARCHAR, TYPE_INT, true);
    auto* ctx_with_args0 = FunctionContext::create_test_context(
            {UTRawType{.type = TYPE_INT}, UTRawType{.type = TYPE_VARCHAR}}, UTRawType{.type = TYPE_INT});
    std::unique_ptr<FunctionContext> gc_ctx0(ctx_with_args0);

    Int32Column::Ptr result_column = Int32Column::create();
    auto aggr_state = ManagedAggrState::create(ctx_with_args0, func);
    Int32Column::Ptr int_column = Int32Column::create();
    for (int i = 0; i < 10; i++) {
        int_column->append(i);
    }
    BinaryColumn::Ptr varchar_column = BinaryColumn::create();
    std::vector<Slice> strings{{"xxx"}, {"aaa"}, {"ddd"}, {"zzzz"}, {"ff"}, {"ff"}, {"ddd"}, {"ddd"}, {"ddd"}, {"ddd"}};
    varchar_column->append_strings(strings.data(), strings.size());
    Columns columns;
    columns.emplace_back(int_column);
    columns.emplace_back(varchar_column);
    std::vector<const Column*> raw_columns;
    raw_columns.resize(columns.size());
    for (int i = 0; i < columns.size(); ++i) {
        raw_columns[i] = columns[i].get();
    }
    func->update_batch_single_state(ctx_with_args0, int_column->size(), raw_columns.data(), aggr_state->state());
    func->finalize_to_column(ctx_with_args0, aggr_state->state(), result_column.get());
    ASSERT_EQ(1, result_column->get_data()[0]);

    //test nullable column
    func = get_aggregate_function(min_by_name, TYPE_DECIMALV2, TYPE_DOUBLE, true);
    auto* ctx_with_args1 = FunctionContext::create_test_context(
            {UTRawType{.type = TYPE_DOUBLE}, UTRawType{.type = TYPE_DECIMALV2, .precision = 38, .scale = 9}},
            UTRawType{.type = TYPE_DOUBLE});
    std::unique_ptr<FunctionContext> gc_ctx1(ctx_with_args1);

    aggr_state = ManagedAggrState::create(ctx_with_args1, func);
    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    NullColumn::Ptr null_column1 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column1->append(i + 0.11);
        null_column1->append(i % 13 ? false : true);
    }
    NullableColumn::Ptr doubleColumn = NullableColumn::create(std::move(data_column1), std::move(null_column1));
    DecimalColumn::Ptr data_column2 = DecimalColumn::create();
    NullColumn::Ptr null_column2 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column2->append(DecimalV2Value(i));
        null_column2->append(i % 11 ? false : true);
    }
    NullableColumn::Ptr decimalColumn = NullableColumn::create(std::move(data_column2), std::move(null_column2));
    DoubleColumn::Ptr data_column3 = DoubleColumn::create();
    NullColumn::Ptr null_column3 = NullColumn::create();
    NullableColumn::Ptr nullable_result_column =
            NullableColumn::create(std::move(data_column3), std::move(null_column3));
    Columns nullColumns;
    nullColumns.emplace_back(doubleColumn);
    nullColumns.emplace_back(decimalColumn);
    std::vector<const Column*> raw_nullColumns;
    raw_nullColumns.resize(nullColumns.size());
    for (int i = 0; i < nullColumns.size(); ++i) {
        raw_nullColumns[i] = nullColumns[i].get();
    }
    func->update_batch_single_state(ctx_with_args1, doubleColumn->size(), raw_nullColumns.data(), aggr_state->state());
    func->finalize_to_column(ctx_with_args1, aggr_state->state(), nullable_result_column.get());
    ASSERT_EQ(1.11, nullable_result_column->data_column()->get(0).get<double>());
}

TEST_F(AggregateTest, test_min_by_with_nullable_aggregator) {
    test_min_by_with_nullable_aggregator_helper(ctx, "min_by");
}
TEST_F(AggregateTest, test_min_by_v2_with_nullable_aggregator) {
    test_min_by_with_nullable_aggregator_helper(ctx, "min_by_v2");
}
TEST_F(AggregateTest, test_max) {
    const AggregateFunction* func = get_aggregate_function("max", TYPE_SMALLINT, TYPE_SMALLINT, false);
    test_agg_function<int16_t, int16_t>(ctx, func, 1023, 2999, 2999);

    func = get_aggregate_function("max", TYPE_INT, TYPE_INT, false);
    test_agg_function<int32_t, int32_t>(ctx, func, 1023, 2999, 2999);

    func = get_aggregate_function("max", TYPE_BIGINT, TYPE_BIGINT, false);
    test_agg_function<int64_t, int64_t>(ctx, func, 1023, 2999, 2999);

    func = get_aggregate_function("max", TYPE_LARGEINT, TYPE_LARGEINT, false);
    test_agg_function<int128_t, int128_t>(ctx, func, 1023, 2999, 2999);

    func = get_aggregate_function("max", TYPE_FLOAT, TYPE_FLOAT, false);
    test_agg_function<float, float>(ctx, func, 1023, 2999, 2999);

    func = get_aggregate_function("max", TYPE_DOUBLE, TYPE_DOUBLE, false);
    test_agg_function<double, double>(ctx, func, 1023, 2999, 2999);

    func = get_aggregate_function("max", TYPE_VARCHAR, TYPE_VARCHAR, false);
    test_agg_function<Slice, Slice>(ctx, func, {"ff"}, {"kkk"}, {"kkk"});

    func = get_aggregate_function("max", TYPE_DECIMALV2, TYPE_DECIMALV2, false);
    test_agg_function<DecimalV2Value, DecimalV2Value>(ctx, func, DecimalV2Value{3}, DecimalV2Value{8},
                                                      DecimalV2Value{8});

    func = get_aggregate_function("max", TYPE_DATETIME, TYPE_DATETIME, false);
    test_agg_function<TimestampValue, TimestampValue>(ctx, func, TimestampValue::create(2019, 1, 1, 0, 30, 30),
                                                      TimestampValue::create(2000, 1, 1, 0, 30, 30),
                                                      TimestampValue::create(2019, 1, 1, 0, 30, 30));

    func = get_aggregate_function("max", TYPE_DATE, TYPE_DATE, false);
    test_agg_function<DateValue, DateValue>(ctx, func, DateValue::create(2019, 1, 1), DateValue::create(2000, 1, 1),
                                            DateValue::create(2019, 1, 1));
} // namespace starrocks

TEST_F(AggregateTest, test_min) {
    const AggregateFunction* func = get_aggregate_function("min", TYPE_SMALLINT, TYPE_SMALLINT, false);
    test_agg_function<int16_t, int16_t>(ctx, func, 0, 2000, 0);

    func = get_aggregate_function("min", TYPE_INT, TYPE_INT, false);
    test_agg_function<int32_t, int32_t>(ctx, func, 0, 2000, 0);

    func = get_aggregate_function("min", TYPE_BIGINT, TYPE_BIGINT, false);
    test_agg_function<int64_t, int64_t>(ctx, func, 0, 2000, 0);

    func = get_aggregate_function("min", TYPE_LARGEINT, TYPE_LARGEINT, false);
    test_agg_function<int128_t, int128_t>(ctx, func, 0, 2000, 0);

    func = get_aggregate_function("min", TYPE_FLOAT, TYPE_FLOAT, false);
    test_agg_function<float, float>(ctx, func, 0, 2000, 0);

    func = get_aggregate_function("min", TYPE_DOUBLE, TYPE_DOUBLE, false);
    test_agg_function<double, double>(ctx, func, 0, 2000, 0);

    func = get_aggregate_function("min", TYPE_VARCHAR, TYPE_VARCHAR, false);
    test_agg_function<Slice, Slice>(ctx, func, {"ddd"}, {"k"}, {"ddd"});

    func = get_aggregate_function("min", TYPE_DECIMALV2, TYPE_DECIMALV2, false);
    test_agg_function<DecimalV2Value, DecimalV2Value>(ctx, func, DecimalV2Value{1}, DecimalV2Value{3},
                                                      DecimalV2Value{1});

    func = get_aggregate_function("min", TYPE_DATETIME, TYPE_DATETIME, false);
    test_agg_function<TimestampValue, TimestampValue>(ctx, func, TimestampValue::create(2000, 1, 1, 0, 30, 30),
                                                      TimestampValue::create(1000, 1, 1, 0, 30, 30),
                                                      TimestampValue::create(1000, 1, 1, 0, 30, 30));

    func = get_aggregate_function("min", TYPE_DATE, TYPE_DATE, false);
    test_agg_function<DateValue, DateValue>(ctx, func, DateValue::create(2000, 1, 1), DateValue::create(1000, 1, 1),
                                            DateValue::create(1000, 1, 1));
}

//TEST_F(AggregateTest, test_bitmap_count) {
//    const AggregateFunction* func = get_aggregate_function("bitmap_union_int", TYPE_SMALLINT, TYPE_BIGINT, false);
//    test_agg_function<int16_t, int64_t>(ctx, func, 1024, 1000, 2024);
//
//    func = get_aggregate_function("bitmap_union_int", TYPE_INT, TYPE_BIGINT, false);
//    test_agg_function<int32_t, int64_t>(ctx, func, 1024, 1000, 2024);
//
//    func = get_aggregate_function("bitmap_union_int", TYPE_BIGINT, TYPE_BIGINT, false);
//    test_agg_function<int64_t, int64_t>(ctx, func, 1024, 1000, 2024);
//}

TEST_F(AggregateTest, test_count_distinct) {
    const AggregateFunction* func = get_aggregate_function("multi_distinct_count", TYPE_SMALLINT, TYPE_BIGINT, false);
    test_agg_function<int16_t, int64_t>(ctx, func, 1024, 1000, 2024);

    func = get_aggregate_function("multi_distinct_count", TYPE_INT, TYPE_BIGINT, false);
    test_agg_function<int32_t, int64_t>(ctx, func, 1024, 1000, 2024);

    func = get_aggregate_function("multi_distinct_count", TYPE_BIGINT, TYPE_BIGINT, false);
    test_agg_function<int64_t, int64_t>(ctx, func, 1024, 1000, 2024);

    func = get_aggregate_function("multi_distinct_count", TYPE_LARGEINT, TYPE_BIGINT, false);
    test_agg_function<int128_t, int64_t>(ctx, func, 1024, 1000, 2024);

    func = get_aggregate_function("multi_distinct_count", TYPE_FLOAT, TYPE_BIGINT, false);
    test_agg_function<float, int64_t>(ctx, func, 1024, 1000, 2024);

    func = get_aggregate_function("multi_distinct_count", TYPE_DOUBLE, TYPE_BIGINT, false);
    test_agg_function<double, int64_t>(ctx, func, 1024, 1000, 2024);

    func = get_aggregate_function("multi_distinct_count", TYPE_VARCHAR, TYPE_BIGINT, false);
    test_agg_function<Slice, int64_t>(ctx, func, 3, 3, 6);

    func = get_aggregate_function("multi_distinct_count", TYPE_DECIMALV2, TYPE_BIGINT, false);
    test_agg_function<DecimalV2Value, int64_t>(ctx, func, 3, 3, 5);

    func = get_aggregate_function("multi_distinct_count", TYPE_DATETIME, TYPE_BIGINT, false);
    test_agg_function<TimestampValue, int64_t>(ctx, func, 20, 21, 40);

    func = get_aggregate_function("multi_distinct_count", TYPE_DATE, TYPE_BIGINT, false);
    test_agg_function<DateValue, int64_t>(ctx, func, 20, 21, 40);
}

TEST_F(AggregateTest, test_sum_distinct) {
    const AggregateFunction* func = get_aggregate_function("multi_distinct_sum", TYPE_SMALLINT, TYPE_BIGINT, false);
    test_agg_function<int16_t, int64_t>(ctx, func, 523776, 2499500, 3023276);

    func = get_aggregate_function("multi_distinct_sum", TYPE_INT, TYPE_BIGINT, false);
    test_agg_function<int32_t, int64_t>(ctx, func, 523776, 2499500, 3023276);

    func = get_aggregate_function("multi_distinct_sum", TYPE_BIGINT, TYPE_BIGINT, false);
    test_agg_function<int64_t, int64_t>(ctx, func, 523776, 2499500, 3023276);

    func = get_aggregate_function("multi_distinct_sum", TYPE_LARGEINT, TYPE_LARGEINT, false);
    test_agg_function<int128_t, int128_t>(ctx, func, 523776, 2499500, 3023276);

    func = get_aggregate_function("multi_distinct_sum", TYPE_FLOAT, TYPE_DOUBLE, false);
    test_agg_function<float, double>(ctx, func, 523776, 2499500, 3023276);

    func = get_aggregate_function("multi_distinct_sum", TYPE_DOUBLE, TYPE_DOUBLE, false);
    test_agg_function<double, double>(ctx, func, 523776, 2499500, 3023276);

    func = get_aggregate_function("multi_distinct_sum", TYPE_DECIMALV2, TYPE_DECIMALV2, false);
    test_agg_function<DecimalV2Value, DecimalV2Value>(ctx, func, DecimalV2Value(6), DecimalV2Value(18),
                                                      DecimalV2Value(21));
}

TEST_F(AggregateTest, test_decimal_multi_distinct_sum) {
    int64_t mem_usage;
    {
        const auto* func = get_aggregate_function("decimal_multi_distinct_sum", TYPE_DECIMAL32, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL32, .precision = 9, .scale = 9}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 9});
        mem_usage = 0;
        ctx->set_mem_usage_counter(&mem_usage);
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        test_decimal_agg_function<TYPE_DECIMAL32>(ctx, func, 523776, 2499500, 3023276);
    }
    {
        const auto* func = get_aggregate_function("decimal_multi_distinct_sum", TYPE_DECIMAL64, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL64, .precision = 9, .scale = 3}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 3});
        mem_usage = 0;
        ctx->set_mem_usage_counter(&mem_usage);
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        test_decimal_agg_function<TYPE_DECIMAL64>(ctx, func, 523776, 2499500, 3023276);
    }
    {
        const auto* func = get_aggregate_function("decimal_multi_distinct_sum", TYPE_DECIMAL128, TYPE_DECIMAL128, false,
                                                  TFunctionBinaryType::BUILTIN, 3);
        auto* ctx =
                FunctionContext::create_test_context({UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 15}},
                                                     UTRawType{.type = TYPE_DECIMAL128, .precision = 38, .scale = 15});
        mem_usage = 0;
        ctx->set_mem_usage_counter(&mem_usage);
        std::unique_ptr<FunctionContext> gc_ctx(ctx);
        test_decimal_agg_function<TYPE_DECIMAL128>(ctx, func, 523776, 2499500, 3023276);
    }
}

// merge() of multi_distinct_* receives two formats: the raw bytes of one value (convert_to_serialize_format, used by
// streaming pre-aggregation and the _state functions) and a serialized hash set (serialize_to_column). It has to tell
// them apart for every key width, including DECIMAL256, whose raw value is longer than the smallest hash set.
template <LogicalType LT, LogicalType SumLT>
static void check_multi_distinct_merge_formats(FunctionContext* ctx, const char* sum_name,
                                               const std::function<MutableColumnPtr()>& create_column,
                                               const std::vector<RunTimeCppType<LT>>& values) {
    using ColumnType = RunTimeColumnType<LT>;
    using SumType = RunTimeCppType<SumLT>;

    auto make_column = [&](const std::vector<RunTimeCppType<LT>>& input) {
        auto column = create_column();
        for (const auto& value : input) {
            down_cast<ColumnType*>(column.get())->append(value);
        }
        return ColumnPtr(std::move(column));
    };

    // Version 3 selects V2 distinct states and the decimal sum implementation.
    const AggregateFunction* count =
            get_aggregate_function("multi_distinct_count", LT, TYPE_BIGINT, false, TFunctionBinaryType::BUILTIN, 3);
    const AggregateFunction* sum = get_aggregate_function(sum_name, LT, SumLT, false, TFunctionBinaryType::BUILTIN, 3);
    ASSERT_NE(nullptr, count);
    ASSERT_NE(nullptr, sum);

    auto check = [&](const Column* serde, int64_t expected_count, const SumType& expected_sum) {
        auto count_state = ManagedAggrState::create(ctx, count);
        auto sum_state = ManagedAggrState::create(ctx, sum);
        for (size_t i = 0; i < serde->size(); ++i) {
            count->merge(ctx, serde, count_state->state(), i);
            sum->merge(ctx, serde, sum_state->state(), i);
        }
        auto count_result = Int64Column::create();
        count->finalize_to_column(ctx, count_state->state(), count_result.get());
        ASSERT_EQ(expected_count, count_result->get_data()[0]);

        MutableColumnPtr sum_result;
        if constexpr (lt_is_decimal<SumLT>) {
            sum_result = RunTimeColumnType<SumLT>::create(decimal_precision_limit<SumType>, 0);
        } else {
            sum_result = RunTimeColumnType<SumLT>::create();
        }
        sum->finalize_to_column(ctx, sum_state->state(), sum_result.get());
        ASSERT_TRUE(expected_sum == down_cast<RunTimeColumnType<SumLT>*>(sum_result.get())->get_data()[0]);
    };

    // one raw value
    for (size_t i = 0; i < values.size(); ++i) {
        SCOPED_TRACE("raw value #" + std::to_string(i));
        ColumnPtr serde = BinaryColumn::create();
        count->convert_to_serialize_format(ctx, {make_column({values[i]})}, 1, &serde);
        ASSERT_NO_FATAL_FAILURE(check(serde.get(), 1, SumType(values[i])));
    }

    // an empty hash set, a one-element hash set, the hash set of all values, then every raw value again
    SCOPED_TRACE("hash sets and raw values");
    MutableColumnPtr serde = BinaryColumn::create();
    for (const auto& input : {std::vector<RunTimeCppType<LT>>{}, {values[0]}, values}) {
        auto state = ManagedAggrState::create(ctx, count);
        auto column = make_column(input);
        const Column* raw_column = column.get();
        for (size_t i = 0; i < input.size(); ++i) {
            count->update(ctx, &raw_column, state->state(), i);
        }
        count->serialize_to_column(ctx, state->state(), serde.get());
    }
    ColumnPtr raw = BinaryColumn::create();
    count->convert_to_serialize_format(ctx, {make_column(values)}, values.size(), &raw);
    serde->append(*raw, 0, raw->size());

    SumType expected_sum{};
    for (const auto& value : values) {
        expected_sum += value;
    }
    ASSERT_NO_FATAL_FAILURE(check(serde.get(), values.size(), expected_sum));
}

TEST_F(AggregateTest, test_multi_distinct_merge_decimal256_raw_value) {
    // The low 64 bits of a raw value must never be read as an element count: they are zero for the first two values,
    // small for the next two, and huge for the others.
    const std::vector<int256_t> values = {int256_t(1) << 64,  int256_t(0),          int256_t(1),
                                          int256_t(5),        int256_t(-3),         int256_t(20000000000002L),
                                          int256_t(1) << 200, -(int256_t(1) << 200)};
    check_multi_distinct_merge_formats<TYPE_DECIMAL256, TYPE_DECIMAL256>(
            ctx, "decimal_multi_distinct_sum", [] { return Decimal256Column::create(76, 0); }, values);
}

TEST_F(AggregateTest, test_multi_distinct_merge_narrow_raw_value) {
    check_multi_distinct_merge_formats<TYPE_INT, TYPE_BIGINT>(ctx, "multi_distinct_sum",
                                                              [] { return Int32Column::create(); }, {0, 1, 5, -3});
    check_multi_distinct_merge_formats<TYPE_LARGEINT, TYPE_LARGEINT>(
            ctx, "multi_distinct_sum", [] { return Int128Column::create(); },
            {int128_t(1) << 64, int128_t(0), int128_t(5), int128_t(-3)});
}

TEST_F(AggregateTest, test_window_funnel) {
    std::vector<TypeDescriptor> arg_types = {
            TypeDescriptor::from_logical_type(TYPE_BIGINT), TypeDescriptor::from_logical_type(TYPE_DATETIME),
            TypeDescriptor::from_logical_type(TYPE_INT), TypeDescriptor::from_logical_type(TYPE_ARRAY)};

    auto return_type = TypeDescriptor::from_logical_type(TYPE_INT);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* func = get_aggregate_function("window_funnel", TYPE_DATETIME, TYPE_INT, false);
    ColumnBuilder<TYPE_BOOLEAN> builder(config::vector_chunk_size);
    // Type.BIGINT, Type.DATETIME, Type.INT, Type.ARRAY_BOOLEAN
    builder.append(true);
    builder.append(true);
    builder.append(true);
    builder.append(true);
    builder.append(true);
    builder.append(true);
    NullableColumn::Ptr data_col = NullableColumn::create(builder.build(false), NullColumn::create(6, 0));

    UInt32Column::Ptr offsets = UInt32Column::create();
    offsets->append(2);                                                // [true, true]
    offsets->append(4);                                                // [true, true]
    offsets->append(6);                                                // [true, true]
    ArrayColumn::Ptr column4 = ArrayColumn::create(data_col, offsets); // array_column, 4th column

    Int64Column::Ptr column1 = Int64Column::create(); // first column, but there use const.
    column1->append(1800);
    // column1->append(1800);

    TimestampColumn::Ptr column2 = TimestampColumn::create();
    column2->append(TimestampValue::create(2022, 6, 10, 12, 30, 30)); // 2nd column.

    auto const_column1 = ColumnHelper::create_const_column<TYPE_BIGINT>(1800, 1);
    auto column3 = ColumnHelper::create_const_column<TYPE_INT>(2, 1);
    Columns const_columns;
    const_columns.emplace_back(const_column1); // first column
    const_columns.emplace_back(column3);
    const_columns.emplace_back(column3); // 3rd const column
    local_ctx->set_constant_columns(const_columns);

    std::vector<const Column*> raw_column; // to column list.
    raw_column.resize(4);
    raw_column[0] = column1.get();
    raw_column[1] = column2.get();
    raw_column[2] = column3.get();
    raw_column[3] = column4.get();

    using ResultColumn = typename ColumnTraits<int32_t>::ColumnType;
    using ResultColumnPtr = typename ResultColumn::Ptr;
    ResultColumnPtr result_column = ResultColumn::create();
    auto state = ManagedAggrState::create(ctx, func);
    func->update(local_ctx.get(), raw_column.data(), state->state(), 0);
    func->finalize_to_column(local_ctx.get(), state->state(), result_column.get());
    // args: (1800, timestamp, 0, [true, true])
    // only have one row, but condition is all true, so result is 2.
    ASSERT_EQ(2, result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_dict_merge) {
    const AggregateFunction* func = get_aggregate_function("dict_merge", TYPE_ARRAY, TYPE_VARCHAR, false);
    ColumnBuilder<TYPE_VARCHAR> builder(config::vector_chunk_size);
    builder.append(Slice("key1"));
    builder.append(Slice("key2"));
    builder.append(Slice("starrocks-1"));
    builder.append(Slice("starrocks-starrocks"));
    builder.append(Slice("starrocks-starrocks"));
    NullableColumn::Ptr data_col = NullableColumn::create(builder.build(false), NullColumn::create(5, 0));

    UInt32Column::Ptr offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(0);
    offsets->append(2);
    offsets->append(5);
    // []
    // [key1, key2]
    // [sr-1, sr-2, sr-3]
    ArrayColumn::Ptr col = ArrayColumn::create(data_col, offsets);
    const Column* column = col.get();
    auto state = ManagedAggrState::create(ctx, func);
    func->update_batch_single_state(ctx, col->size(), &column, state->state());

    BinaryColumn::Ptr res = BinaryColumn::create();
    func->finalize_to_column(ctx, state->state(), res.get());

    ASSERT_EQ(res->size(), 1);
    auto slice = res->get_slice(0);
    std::map<int, std::string> datas;
    TGlobalDict dict;
    thrift_from_json_string(&dict, std::string(slice.data, slice.size));
    {
        std::string back = thrift_to_json_string(&dict);
        TGlobalDict dict2;
        thrift_from_json_string(&dict2, back);
        ASSERT_EQ(dict, dict2);
    }
    int sz = dict.ids.size();
    for (int i = 0; i < sz; ++i) {
        datas.emplace(dict.ids[i], dict.strings[i]);
    }
    ASSERT_EQ(dict.ids.size(), dict.strings.size());

    std::set<std::string> origin_data;
    std::set<int> ids;
    auto binary_column = down_cast<BinaryColumn*>(data_col->data_column().get());
    for (int i = 0; i < binary_column->size(); ++i) {
        auto slice = binary_column->get_slice(i);
        origin_data.emplace(slice.data, slice.size);
    }

    for (const auto& [k, v] : datas) {
        ASSERT_TRUE(origin_data.count(v) != 0);
        origin_data.erase(v);
    }

    ASSERT_TRUE(origin_data.empty());
}

TEST_F(AggregateTest, test_sum_nullable) {
    using NullableSumInt64 = NullableAggregateFunctionState<SumAggregateState<int64_t>, false>;
    const AggregateFunction* sum_null = get_aggregate_function("sum", TYPE_INT, TYPE_BIGINT, true);
    auto state = ManagedAggrState::create(ctx, sum_null);

    Int32Column::Ptr data_column = Int32Column::create();
    NullColumn::Ptr null_column = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column->append(i);
        null_column->append(i % 2 ? 1 : 0);
    }

    NullableColumn::Ptr column = NullableColumn::create(std::move(data_column), std::move(null_column));
    const Column* row_column = column.get();

    // test update
    sum_null->update_batch_single_state(ctx, column->size(), &row_column, state->state());
    auto* null_state = (NullableSumInt64*)state->state();
    int64_t result = *reinterpret_cast<const int64_t*>(null_state->nested_state());
    ASSERT_EQ(2450, result);

    // test serialize
    NullableColumn::Ptr serde_column2 = NullableColumn::create(Int64Column::create(), NullColumn::create());
    sum_null->serialize_to_column(ctx, state->state(), serde_column2.get());

    // test merge
    auto state2 = ManagedAggrState::create(ctx, sum_null);

    Int32Column::Ptr data_column2 = Int32Column::create();
    NullColumn::Ptr null_column2 = NullColumn::create();
    for (int i = 0; i < 100; i++) {
        data_column2->append(i);
        null_column2->append(i % 2 ? 0 : 1);
    }
    NullableColumn::Ptr column2 = NullableColumn::create(std::move(data_column2), std::move(null_column2));
    const Column* row_column2 = column2.get();

    sum_null->update_batch_single_state(ctx, column2->size(), &row_column2, state2->state());

    sum_null->merge(ctx, serde_column2.get(), state2->state(), 0);

    NullableColumn::Ptr result_column = NullableColumn::create(Int64Column::create(), NullColumn::create());
    sum_null->finalize_to_column(ctx, state2->state(), result_column.get());

    const Column& result_data_column = result_column->data_column_ref();
    const auto& result_data = static_cast<const Int64Column&>(result_data_column);
    ASSERT_EQ(4950, result_data.get_data()[0]);
}

TEST_F(AggregateTest, test_count_nullable) {
    const AggregateFunction* func = get_aggregate_function("count", TYPE_BIGINT, TYPE_BIGINT, true);
    auto state = ManagedAggrState::create(ctx, func);

    Int32Column::Ptr data_column = Int32Column::create();
    NullColumn::Ptr null_column = NullColumn::create();

    for (int i = 0; i < 1024; i++) {
        data_column->append(i);
        null_column->append(i % 2 ? 1 : 0);
    }

    NullableColumn::Ptr column = NullableColumn::create(std::move(data_column), std::move(null_column));

    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, column->size(), &row_column, state->state());

    int64_t result = *reinterpret_cast<int64_t*>(state->state());
    ASSERT_EQ(512, result);
}

TEST_F(AggregateTest, test_bitmap_nullable) {
    const AggregateFunction* bitmap_null = get_aggregate_function("bitmap_union_int", TYPE_INT, TYPE_BIGINT, true);
    auto state = ManagedAggrState::create(ctx, bitmap_null);

    Int32Column::Ptr data_column = Int32Column::create();
    NullColumn::Ptr null_column = NullColumn::create();

    for (int i = 0; i < 100; i++) {
        data_column->append(i);
        null_column->append(i % 2 ? 1 : 0);
    }

    NullableColumn::Ptr column = NullableColumn::create(std::move(data_column), std::move(null_column));
    const Column* row_column = column.get();

    // test update
    bitmap_null->update_batch_single_state(ctx, column->size(), &row_column, state->state());

    NullableColumn::Ptr result_column = NullableColumn::create(Int64Column::create(), NullColumn::create());
    bitmap_null->finalize_to_column(ctx, state->state(), result_column.get());

    const Column& result_data_column = result_column->data_column_ref();
    const auto& result_data = static_cast<const Int64Column&>(result_data_column);
    ASSERT_EQ(false, result_column->is_null(0));
    ASSERT_EQ(50, result_data.get_data()[0]);
}

TEST_F(AggregateTest, test_group_concat) {
    const AggregateFunction* group_concat_function =
            get_aggregate_function("group_concat", TYPE_VARCHAR, TYPE_VARCHAR, false);
    auto state = ManagedAggrState::create(ctx, group_concat_function);

    BinaryColumn::Ptr data_column = BinaryColumn::create();

    for (int i = 0; i < 6; i++) {
        std::string val("starrocks");
        val.append(std::to_string(i));
        data_column->append(val);
    }

    const Column* row_column = data_column.get();

    // test update
    group_concat_function->update_batch_single_state(ctx, data_column->size(), &row_column, state->state());

    BinaryColumn::Ptr result_column = BinaryColumn::create();
    group_concat_function->finalize_to_column(ctx, state->state(), result_column.get());

    ASSERT_EQ("starrocks0, starrocks1, starrocks2, starrocks3, starrocks4, starrocks5", result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_group_concat_const_seperator) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                             TypeDescriptor::from_logical_type(TYPE_VARCHAR)};

    auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* group_concat_function =
            get_aggregate_function("group_concat", TYPE_VARCHAR, TYPE_VARCHAR, false);
    auto state = ManagedAggrState::create(ctx, group_concat_function);

    BinaryColumn::Ptr data_column = BinaryColumn::create();

    data_column->append("abc");
    data_column->append("bcd");
    data_column->append("cde");
    data_column->append("def");
    data_column->append("efg");
    data_column->append("fgh");
    data_column->append("ghi");
    data_column->append("hij");
    data_column->append("ijk");

    auto separator_column = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 1);

    std::vector<const Column*> raw_columns;
    raw_columns.resize(2);
    raw_columns[0] = data_column.get();
    raw_columns[1] = separator_column.get();

    Columns const_columns;
    const_columns.emplace_back(data_column);
    const_columns.emplace_back(separator_column);
    local_ctx->set_constant_columns(const_columns);

    // test update
    group_concat_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                     state->state());

    BinaryColumn::Ptr result_column = BinaryColumn::create();
    group_concat_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());

    ASSERT_EQ("abcbcdcdedefefgfghghihijijk", result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_percentile_cont) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DOUBLE),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_DOUBLE);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* func = get_aggregate_function("percentile_cont", TYPE_DOUBLE, TYPE_DOUBLE, false);

    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    data_column1->append(2.0);
    data_column1->append(3.0);
    data_column1->append(4.0);

    DoubleColumn::Ptr data_column2 = DoubleColumn::create();
    data_column2->append(5.0);
    data_column2->append(6.0);

    // update input column 1
    auto state1 = ManagedAggrState::create(ctx, func);
    auto const_colunm1 = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.25, 1);
    std::vector<const Column*> raw_columns1;
    raw_columns1.resize(2);
    raw_columns1[0] = data_column1.get();
    raw_columns1[1] = const_colunm1.get();
    func->update_batch_single_state(local_ctx.get(), data_column1->size(), raw_columns1.data(), state1->state());

    // update input column 2
    auto state2 = ManagedAggrState::create(ctx, func);
    auto const_colunm2 = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.25, 1);
    std::vector<const Column*> raw_columns2;
    raw_columns2.resize(2);
    raw_columns2[0] = data_column2.get();
    raw_columns2[1] = const_colunm2.get();
    func->update_batch_single_state(local_ctx.get(), data_column2->size(), raw_columns2.data(), state2->state());

    // state3
    auto state3 = ManagedAggrState::create(ctx, func);

    // merge column 1 and column 2
    DoubleColumn::Ptr result_column = DoubleColumn::create();
    ColumnPtr serde_column1 = BinaryColumn::create();
    func->serialize_to_column(local_ctx.get(), state1->state(), serde_column1.get());
    ColumnPtr serde_column2 = BinaryColumn::create();
    func->serialize_to_column(local_ctx.get(), state2->state(), serde_column2.get());

    func->merge(local_ctx.get(), serde_column1.get(), state3->state(), 0);
    func->merge(local_ctx.get(), serde_column2.get(), state3->state(), 0);

    func->finalize_to_column(local_ctx.get(), state3->state(), result_column.get());

    // [2,3,4,5,6], rate = 0.25 -> 3
    ASSERT_EQ(3, result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_percentile_cont_1) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DOUBLE),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_DOUBLE);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* func = get_aggregate_function("percentile_cont", TYPE_DOUBLE, TYPE_DOUBLE, false);

    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    data_column1->append(2.0);
    data_column1->append(3.0);
    data_column1->append(4.0);

    DoubleColumn::Ptr data_column2 = DoubleColumn::create();
    data_column2->append(5.0);
    data_column2->append(6.0);

    // update input column 1
    auto state1 = ManagedAggrState::create(ctx, func);
    auto const_colunm1 = ColumnHelper::create_const_column<TYPE_DOUBLE>(1, 1);
    std::vector<const Column*> raw_columns1;
    raw_columns1.resize(2);
    raw_columns1[0] = data_column1.get();
    raw_columns1[1] = const_colunm1.get();
    func->update_batch_single_state(local_ctx.get(), data_column1->size(), raw_columns1.data(), state1->state());

    // update input column 2
    auto state2 = ManagedAggrState::create(ctx, func);
    auto const_colunm2 = ColumnHelper::create_const_column<TYPE_DOUBLE>(1, 1);
    std::vector<const Column*> raw_columns2;
    raw_columns2.resize(2);
    raw_columns2[0] = data_column2.get();
    raw_columns2[1] = const_colunm2.get();
    func->update_batch_single_state(local_ctx.get(), data_column2->size(), raw_columns2.data(), state2->state());

    // state3
    auto state3 = ManagedAggrState::create(ctx, func);

    // merge column 1 and column 2
    DoubleColumn::Ptr result_column = DoubleColumn::create();
    ColumnPtr serde_column1 = BinaryColumn::create();
    func->serialize_to_column(local_ctx.get(), state1->state(), serde_column1.get());
    ColumnPtr serde_column2 = BinaryColumn::create();
    func->serialize_to_column(local_ctx.get(), state2->state(), serde_column2.get());

    func->merge(local_ctx.get(), serde_column1.get(), state3->state(), 0);
    func->merge(local_ctx.get(), serde_column2.get(), state3->state(), 0);

    func->finalize_to_column(local_ctx.get(), state3->state(), result_column.get());

    // [2,3,4,5,6], rate = 1 -> 6
    ASSERT_EQ(6, result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_percentile_cont_2) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DOUBLE),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_DOUBLE);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* func = get_aggregate_function("percentile_cont", TYPE_DOUBLE, TYPE_DOUBLE, false);

    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    data_column1->append(2.0);
    data_column1->append(3.0);
    data_column1->append(4.0);
    data_column1->append(5.0);
    data_column1->append(6.0);

    // update input column 1
    auto state1 = ManagedAggrState::create(ctx, func);
    auto const_colunm1 = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.25, 1);
    std::vector<const Column*> raw_columns1;
    raw_columns1.resize(2);
    raw_columns1[0] = data_column1.get();
    raw_columns1[1] = const_colunm1.get();
    func->update_batch_single_state(local_ctx.get(), data_column1->size(), raw_columns1.data(), state1->state());

    // merge column 1 and column 2
    DoubleColumn::Ptr result_column = DoubleColumn::create();
    func->finalize_to_column(local_ctx.get(), state1->state(), result_column.get());

    // [2,3,4,5,6], rate = 0.25 -> 3
    ASSERT_EQ(3, result_column->get_data()[0]);
}

// Builds one merge-phase (grid) row out of `values` and merges it into `state`, exactly like a
// partial aggregate arriving from a local aggregation. `values` may be empty, which is what a
// local aggregation instance that saw no input row produces.
static void merge_date_percentile_partial(const AggregateFunction* func, FunctionContext* fn_ctx,
                                          ManagedAggrState* into, const std::vector<DateValue>& values, double rate) {
    auto partial = ManagedAggrState::create(fn_ctx, func);
    auto data_column = DateColumn::create();
    for (auto v : values) {
        data_column->append(v);
    }
    auto rate_column = ColumnHelper::create_const_column<TYPE_DOUBLE>(rate, 1);
    std::vector<const Column*> raw_columns = {data_column.get(), rate_column.get()};
    if (!values.empty()) {
        func->update_batch_single_state(fn_ctx, data_column->size(), raw_columns.data(), partial->state());
    }
    MutableColumnPtr serde_column = BinaryColumn::create();
    func->serialize_to_column(fn_ctx, partial->state(), serde_column.get());
    func->merge(fn_ctx, serde_column.get(), into->state(), 0);
}

// The merge phase of percentile_cont builds a loser tree over the partial states. Neither the end
// of a partial nor the tree's virtual leaf may be detected by value: for DATE, min_value() and
// max_value() are the ordinary dates '0000-01-01' and '9999-12-31', and an empty partial consists
// of nothing but those two sentinels. Before the fix each of the cases below made ls[0] hold the
// virtual leaf k, and the merge loop then read grid[k]/mp[k], one past the end of both vectors.
TEST_F(AggregateTest, test_percentile_cont_date_merge_sentinel_values) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DATE),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_DATE);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));
    const AggregateFunction* func = get_aggregate_function("percentile_cont", TYPE_DATE, TYPE_DATE, false);
    const DateValue kMax = DateValue::MAX_DATE_VALUE; // '9999-12-31', == RunTimeTypeLimits<TYPE_DATE>::max_value()
    const DateValue kMin = DateValue::MIN_DATE_VALUE; // '0000-01-01', == RunTimeTypeLimits<TYPE_DATE>::min_value()

    // reverse == true (rate > 0.5): every partial's largest element equals the max sentinel.
    {
        auto state = ManagedAggrState::create(ctx, func);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(),
                                      {DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 11), kMax}, 0.6);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(),
                                      {DateValue::create(2020, 1, 2), DateValue::create(2020, 1, 12), kMax}, 0.6);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(),
                                      {DateValue::create(2020, 1, 3), DateValue::create(2020, 1, 13), kMax}, 0.6);
        auto result = DateColumn::create();
        func->finalize_to_column(local_ctx.get(), state->state(), result.get());
        // sorted: 01-01 01-02 01-03 01-11 01-12 01-13 max max max, u = 8 * 0.6 = 4.8
        ASSERT_EQ(DateValue::create(2020, 1, 12), result->get_data()[0]);
    }
    // reverse == false (rate <= 0.5): every partial's smallest element equals the min sentinel.
    {
        auto state = ManagedAggrState::create(ctx, func);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(),
                                      {kMin, DateValue::create(2020, 1, 2), DateValue::create(2020, 1, 11)}, 0.4);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(),
                                      {kMin, DateValue::create(2020, 1, 3), DateValue::create(2020, 1, 12)}, 0.4);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(),
                                      {kMin, DateValue::create(2020, 1, 4), DateValue::create(2020, 1, 13)}, 0.4);
        auto result = DateColumn::create();
        func->finalize_to_column(local_ctx.get(), state->state(), result.get());
        // sorted: min min min 01-02 01-03 01-04 01-11 01-12 01-13, u = 8 * 0.4 = 3.2
        ASSERT_EQ(DateValue::create(2020, 1, 2), result->get_data()[0]);
    }
}

// A local aggregation instance that received no input row still emits one partial state, so the
// merge phase can see a grid row with an empty payload next to non-empty ones.
TEST_F(AggregateTest, test_percentile_cont_date_merge_empty_partial) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DATE),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_DATE);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));
    const AggregateFunction* func = get_aggregate_function("percentile_cont", TYPE_DATE, TYPE_DATE, false);

    // The empty partial is merged first: an empty state carries rate 0, and merge() adopts the rate
    // of whichever partial it saw last.
    for (double rate : {0.4, 0.9}) {
        auto state = ManagedAggrState::create(ctx, func);
        merge_date_percentile_partial(func, local_ctx.get(), state.get(), {}, rate);
        merge_date_percentile_partial(
                func, local_ctx.get(), state.get(),
                {DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 2), DateValue::create(2020, 1, 3)}, rate);
        merge_date_percentile_partial(
                func, local_ctx.get(), state.get(),
                {DateValue::create(2020, 1, 4), DateValue::create(2020, 1, 5), DateValue::create(2020, 1, 6)}, rate);
        auto result = DateColumn::create();
        func->finalize_to_column(local_ctx.get(), state->state(), result.get());
        // sorted: 01-01 .. 01-06; rate 0.4 -> u = 2.0, rate 0.9 -> u = 4.5
        ASSERT_EQ(rate == 0.4 ? DateValue::create(2020, 1, 3) : DateValue::create(2020, 1, 5), result->get_data()[0]);
    }
}

TEST_F(AggregateTest, test_percentile_disc) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DOUBLE),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_DOUBLE);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* func = get_aggregate_function("percentile_disc", TYPE_DOUBLE, TYPE_DOUBLE, false);

    // update input column 1
    auto state1 = ManagedAggrState::create(ctx, func);

    DoubleColumn::Ptr data_column1 = DoubleColumn::create();
    auto const_colunm1 = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.1, 1);
    data_column1->append(3.0);
    data_column1->append(4.0);

    std::vector<const Column*> raw_columns1;
    raw_columns1.resize(2);
    raw_columns1[0] = data_column1.get();
    raw_columns1[1] = const_colunm1.get();

    func->update_batch_single_state(local_ctx.get(), data_column1->size(), raw_columns1.data(), state1->state());

    // update input column 2
    auto state2 = ManagedAggrState::create(ctx, func);

    DoubleColumn::Ptr data_column2 = DoubleColumn::create();
    auto const_colunm2 = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.1, 1);
    data_column2->append(6.0);

    std::vector<const Column*> raw_columns2;
    raw_columns2.resize(2);
    raw_columns2[0] = data_column2.get();
    raw_columns2[1] = const_colunm2.get();

    func->update_batch_single_state(local_ctx.get(), data_column2->size(), raw_columns2.data(), state2->state());

    // merge column 1 and column 2
    ColumnPtr serde_column = BinaryColumn::create();
    DoubleColumn::Ptr result_column = DoubleColumn::create();
    func->serialize_to_column(local_ctx.get(), state1->state(), serde_column.get());
    func->merge(local_ctx.get(), serde_column.get(), state2->state(), 0);
    func->finalize_to_column(local_ctx.get(), state2->state(), result_column.get());

    // [3,4,6], rate = 0.1 -> 4
    ASSERT_EQ(4, result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_percentile_disc_datetime_keeps_microseconds) {
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(
            {TypeDescriptor(TYPE_DATETIME), TYPE_DOUBLE_DESC}, TypeDescriptor(TYPE_DATETIME)));
    const AggregateFunction* func = get_aggregate_function("percentile_disc", TYPE_DATETIME, TYPE_DATETIME, false);
    auto state = ManagedAggrState::create(ctx, func);

    const auto expected = TimestampValue::create(2024, 1, 1, 0, 0, 1, 654321);
    auto data = TimestampColumn::create();
    data->append(TimestampValue::create(2024, 1, 1, 0, 0, 0, 123456));
    data->append(expected);
    data->append(TimestampValue::create(2024, 1, 1, 0, 0, 2, 999999));
    auto rate = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.5, 1);
    std::vector<const Column*> columns = {data.get(), rate.get()};
    func->update_batch_single_state(local_ctx.get(), data->size(), columns.data(), state->state());

    auto result = TimestampColumn::create();
    func->finalize_to_column(local_ctx.get(), state->state(), result.get());
    ASSERT_EQ(expected.to_string(), result->get_data()[0].to_string());
}

TEST_F(AggregateTest, test_intersect_count) {
    const AggregateFunction* group_concat_function =
            get_aggregate_function("intersect_count", TYPE_INT, TYPE_BIGINT, false);
    auto state = ManagedAggrState::create(ctx, group_concat_function);

    BitmapColumn::Ptr data_column = BitmapColumn::create();
    Int32Column::Ptr int_column = Int32Column::create();
    auto int_const1 = ColumnHelper::create_const_column<TYPE_INT>(1, 1);
    auto int_const2 = ColumnHelper::create_const_column<TYPE_INT>(2, 1);

    BitmapValue b1;
    b1.add(1);
    data_column->append(&b1);
    int_column->append(1);

    BitmapValue b2;
    b2.add(2);
    b2.add(1);
    data_column->append(&b2);
    int_column->append(2);

    BitmapValue b3;
    b3.add(1);
    b3.add(3);
    data_column->append(&b3);
    int_column->append(3);

    Columns columns;
    columns.emplace_back(data_column);
    columns.emplace_back(int_column);
    columns.emplace_back(int_const1);
    columns.emplace_back(int_const2);

    std::vector<const Column*> raw_columns;
    raw_columns.resize(columns.size());
    for (int i = 0; i < columns.size(); ++i) {
        raw_columns[i] = columns[i].get();
    }

    Columns const_columns;
    const_columns.emplace_back(nullptr);
    const_columns.emplace_back(nullptr);
    const_columns.emplace_back(int_const1);
    const_columns.emplace_back(int_const2);
    ctx->set_constant_columns(const_columns);

    // test update
    group_concat_function->update_batch_single_state(ctx, data_column->size(), raw_columns.data(), state->state());

    Int64Column::Ptr result_column = Int64Column::create();
    group_concat_function->finalize_to_column(ctx, state->state(), result_column.get());

    ASSERT_EQ(1, result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_bitmap_intersect) {
    const AggregateFunction* group_concat_function =
            get_aggregate_function("bitmap_intersect", TYPE_OBJECT, TYPE_OBJECT, false);
    auto state = ManagedAggrState::create(ctx, group_concat_function);

    BitmapColumn::Ptr data_column = BitmapColumn::create();

    BitmapValue b1;
    b1.add(1);
    data_column->append(&b1);

    BitmapValue b2;
    b2.add(2);
    b2.add(1);
    data_column->append(&b2);

    BitmapValue b3;
    b3.add(1);
    b3.add(3);
    data_column->append(&b3);

    const Column* row_column = data_column.get();

    // test update
    group_concat_function->update_batch_single_state(ctx, data_column->size(), &row_column, state->state());

    BitmapColumn::Ptr result_column = BitmapColumn::create();
    group_concat_function->finalize_to_column(ctx, state->state(), result_column.get());

    ASSERT_EQ("1", result_column->get_pool()[0].to_string());
}

template <typename T>
ColumnPtr gen_histogram_column() {
    using DataColumn = typename ColumnTraits<T>::ColumnType;
    auto column = DataColumn::create();
    for (int i = 0; i < 1024; i++) {
        if (i == 100) {
            column->append(100);
        }
        if (i == 200) {
            column->append(200);
        }
        column->append(i);
    }
    return column;
}

TEST_F(AggregateTest, test_histogram_none) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_BIGINT),
                                             TypeDescriptor::from_logical_type(TYPE_INT),
                                             TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* histogram_function = get_aggregate_function("histogram", TYPE_BIGINT, TYPE_VARCHAR, true);
    auto state = ManagedAggrState::create(ctx, histogram_function);

    auto data_column = gen_histogram_column<int64_t>();
    auto const1 = ColumnHelper::create_const_column<TYPE_INT>(10, data_column->size());
    auto const2 = ColumnHelper::create_const_column<TYPE_DOUBLE>(1, data_column->size());

    Columns const_columns;
    const_columns.emplace_back(data_column);
    const_columns.emplace_back(const1);
    const_columns.emplace_back(const2);
    local_ctx->set_constant_columns(const_columns);

    std::vector<const Column*> raw_columns;
    raw_columns.resize(3);
    raw_columns[0] = data_column.get();
    raw_columns[1] = const1.get();
    raw_columns[2] = const2.get();
    histogram_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                  state->state());

    NullableColumn::Ptr result_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    histogram_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());
    ASSERT_EQ(
            "['[[\"0\",\"100\",\"102\",\"2\"],[\"101\",\"201\",\"204\",\"1\"],[\"202\",\"303\",\"306\",\"1\"],[\"304\","
            "\"405\",\"408\",\"1\"],[\"406\",\"507\",\"510\",\"1\"],[\"508\",\"609\",\"612\",\"1\"],[\"610\",\"711\","
            "\"714\",\"1\"],[\"712\",\"813\",\"816\",\"1\"],[\"814\",\"915\",\"918\",\"1\"],[\"916\",\"1017\",\"1020\","
            "\"1\"],[\"1018\",\"1023\",\"1026\",\"1\"]]']",
            result_column->debug_string());
}

TEST_F(AggregateTest, test_histogram_sample) {
    std::vector<std::string> estimators = {"DUJ1", "LINEAR", "POLYNOMIAL", "GEE"};
    for (const std::string& estimator : estimators) {
        std::vector<TypeDescriptor> arg_types = {
                TypeDescriptor::from_logical_type(TYPE_BIGINT), TypeDescriptor::from_logical_type(TYPE_INT),
                TypeDescriptor::from_logical_type(TYPE_DOUBLE), TypeDescriptor::from_logical_type(TYPE_VARCHAR)};
        auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
        std::unique_ptr<FunctionContext> local_ctx(
                FunctionContext::create_test_context(std::move(arg_types), return_type));

        const AggregateFunction* histogram_function =
                get_aggregate_function("histogram", TYPE_BIGINT, TYPE_VARCHAR, true);
        auto state = ManagedAggrState::create(ctx, histogram_function);

        auto data_column = gen_histogram_column<int64_t>();
        auto const1 = ColumnHelper::create_const_column<TYPE_INT>(10, data_column->size());
        auto const2 = ColumnHelper::create_const_column<TYPE_DOUBLE>(1, data_column->size());
        auto const3 = ColumnHelper::create_const_column<TYPE_VARCHAR>(estimator, data_column->size());

        Columns const_columns;
        const_columns.emplace_back(data_column);
        const_columns.emplace_back(const1);
        const_columns.emplace_back(const2);
        const_columns.emplace_back(const3);
        local_ctx->set_constant_columns(const_columns);

        std::vector<const Column*> raw_columns;
        raw_columns.resize(4);
        raw_columns[0] = data_column.get();
        raw_columns[1] = const1.get();
        raw_columns[2] = const2.get();
        raw_columns[3] = const3.get();
        histogram_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                      state->state());

        NullableColumn::Ptr result_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        histogram_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());
        ASSERT_EQ(
                "['[[\"0\",\"100\",\"102\",\"2\",\"101\"],[\"101\",\"201\",\"204\",\"1\",\"101\"],[\"202\",\"303\""
                ",\"306\",\"1\",\"102\"],[\"304\",\"405\",\"408\",\"1\",\"102\"],[\"406\",\"507\",\"510\",\"1\""
                ",\"102\"],[\"508\",\"609\",\"612\",\"1\",\"102\"],[\"610\",\"711\",\"714\",\"1\",\"102\"],[\"712\""
                ",\"813\",\"816\",\"1\",\"102\"],[\"814\",\"915\",\"918\",\"1\",\"102\"],[\"916\",\"1017\",\"1020\""
                ",\"1\",\"102\"],[\"1018\",\"1023\",\"1026\",\"1\",\"6\"]]']",
                result_column->debug_string());
    }
}

TEST_F(AggregateTest, test_histogram_hll_ndv) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_BIGINT),
                                             TypeDescriptor::from_logical_type(TYPE_VARCHAR)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* histogram_hll_ndv_function =
            get_aggregate_function("histogram_hll_ndv", TYPE_BIGINT, TYPE_VARCHAR, true);
    auto state = ManagedAggrState::create(ctx, histogram_hll_ndv_function);

    auto data_column = gen_histogram_column<int64_t>();
    auto const1 = ColumnHelper::create_const_column<TYPE_VARCHAR>(
            "[[\"0\",\"100\",\"102\",\"2\"],[\"101\",\"201\",\"204\",\"1\"],[\"202\",\"303\",\"306\",\"1\"],[\"304\","
            "\"405\",\"408\",\"1\"],[\"406\",\"507\",\"510\",\"1\"],[\"508\",\"609\",\"612\",\"1\"],[\"610\",\"711\","
            "\"714\",\"1\"],[\"712\",\"813\",\"816\",\"1\"],[\"814\",\"915\",\"918\",\"1\"],[\"916\",\"1017\",\"1020\","
            "\"1\"],[\"1018\",\"1023\",\"1026\",\"1\"]]",
            data_column->size());

    Columns const_columns;
    const_columns.emplace_back(data_column);
    const_columns.emplace_back(const1);
    local_ctx->set_constant_columns(const_columns);

    std::vector<const Column*> raw_columns;
    raw_columns.resize(2);
    raw_columns[0] = data_column.get();
    raw_columns[1] = const1.get();
    histogram_hll_ndv_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                          state->state());

    NullableColumn::Ptr result_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    histogram_hll_ndv_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());

    ASSERT_EQ(
            "['[[\"0\",\"100\",\"102\",\"2\",\"101\"],[\"101\",\"201\",\"204\",\"1\",\"101\"],[\"202\",\"303\",\"306\","
            "\"1\",\"102\"],[\"304\",\"405\",\"408\",\"1\",\"102\"],[\"406\",\"507\",\"510\",\"1\",\"102\"],[\"508\","
            "\"609\",\"612\",\"1\",\"102\"],[\"610\",\"711\",\"714\",\"1\",\"102\"],[\"712\",\"813\",\"816\",\"1\","
            "\"102\"],[\"814\",\"915\",\"918\",\"1\",\"102\"],[\"916\",\"1017\",\"1020\",\"1\",\"102\"],[\"1018\","
            "\"1023\",\"1026\",\"1\",\"6\"]]']",
            result_column->debug_string());

    // reset and try different buckets.
    histogram_hll_ndv_function->reset(local_ctx.get(), const_columns, state->state());

    auto const2 =
            ColumnHelper::create_const_column<TYPE_VARCHAR>("[[\"0\",\"1023\",\"1026\",\"1\"]]", data_column->size());

    const_columns.clear();
    const_columns.emplace_back(data_column);
    const_columns.emplace_back(const2);
    local_ctx->set_constant_columns(const_columns);

    raw_columns[1] = const2.get();
    histogram_hll_ndv_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                          state->state());

    result_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    histogram_hll_ndv_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());

    ASSERT_EQ("['[[\"0\",\"1023\",\"1026\",\"1\",\"1011\"]]']", result_column->debug_string());
}

ColumnPtr gen_histogram_string_column() {
    auto column = BinaryColumn::create();
    for (int i = 0; i < 1024; i++) {
        if (i == 100) {
            column->append("100");
        }
        if (i == 200) {
            column->append("200");
        }
        column->append(std::to_string(i));
    }
    return column;
}

TEST_F(AggregateTest, test_histogram_hll_ndv_with_strings) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                             TypeDescriptor::from_logical_type(TYPE_VARCHAR)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* histogram_hll_ndv_function =
            get_aggregate_function("histogram_hll_ndv", TYPE_VARCHAR, TYPE_VARCHAR, true);
    auto state = ManagedAggrState::create(ctx, histogram_hll_ndv_function);

    auto data_column = gen_histogram_string_column();
    auto const1 = ColumnHelper::create_const_column<TYPE_VARCHAR>(
            "[[\"0\",\"100\",\"102\",\"2\"],[\"101\",\"201\",\"204\",\"1\"],[\"202\",\"303\",\"306\",\"1\"],[\"304\","
            "\"405\",\"408\",\"1\"],[\"406\",\"507\",\"510\",\"1\"],[\"508\",\"609\",\"612\",\"1\"],[\"610\",\"711\","
            "\"714\",\"1\"],[\"712\",\"813\",\"816\",\"1\"],[\"814\",\"915\",\"918\",\"1\"],[\"916\",\"1017\",\"1020\","
            "\"1\"],[\"1018\",\"1023\",\"1026\",\"1\"]]",
            data_column->size());

    Columns const_columns;
    const_columns.emplace_back(data_column);
    const_columns.emplace_back(const1);
    local_ctx->set_constant_columns(const_columns);

    std::vector<const Column*> raw_columns;
    raw_columns.resize(2);
    raw_columns[0] = data_column.get();
    raw_columns[1] = const1.get();
    histogram_hll_ndv_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                          state->state());

    NullableColumn::Ptr result_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    histogram_hll_ndv_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());

    ASSERT_EQ(
            "['[[\"0\",\"100\",\"102\",\"2\",\"4\"],[\"101\",\"201\",\"204\",\"1\",\"126\"],[\"202\",\"303\",\"306\","
            "\"1\",\"113\"],[\"304\",\"405\",\"408\",\"1\",\"113\"],[\"406\",\"507\",\"510\",\"1\",\"113\"],[\"508\","
            "\"609\",\"612\",\"1\",\"113\"],[\"610\",\"711\",\"714\",\"1\",\"113\"],[\"712\",\"813\",\"816\",\"1\","
            "\"113\"],[\"814\",\"915\",\"918\",\"1\",\"113\"],[\"916\",\"1017\",\"1020\",\"1\",\"1\"],[\"1018\","
            "\"1023\",\"1026\",\"1\",\"1\"]]']",
            result_column->debug_string());
}

TEST_F(AggregateTest, test_bitmap_intersect_nullable) {
    const AggregateFunction* group_concat_function =
            get_aggregate_function("bitmap_intersect", TYPE_OBJECT, TYPE_OBJECT, true);
    auto state = ManagedAggrState::create(ctx, group_concat_function);

    BitmapColumn::Ptr data_column = BitmapColumn::create();
    NullColumn::Ptr null_column = NullColumn::create();

    BitmapValue b1;
    b1.add(1);
    data_column->append(&b1);
    null_column->append(false);

    BitmapValue b2;
    b2.add(2);
    b2.add(1);
    data_column->append(&b2);
    null_column->append(false);

    BitmapValue b3;
    b3.add(1);
    b3.add(3);
    data_column->append(&b3);
    null_column->append(false);

    NullableColumn::Ptr column = NullableColumn::create(std::move(data_column), std::move(null_column));
    const Column* row_column = column.get();

    // test update
    group_concat_function->update_batch_single_state(ctx, column->size(), &row_column, state->state());

    NullableColumn::Ptr result_column = NullableColumn::create(BitmapColumn::create(), NullColumn::create());
    group_concat_function->finalize_to_column(ctx, state->state(), result_column.get());

    const Column& result_data_column = result_column->data_column_ref();
    const auto& result_data = static_cast<const BitmapColumn&>(result_data_column);

    ASSERT_EQ("1", result_data.get_pool()[0].to_string());
}

template <typename T, typename TResult>
void test_non_deterministic_agg_function(FunctionContext* ctx, const AggregateFunction* func) {
    using ResultColumn = typename ColumnTraits<TResult>::ColumnType;
    using ResultColumnPtr = typename ResultColumn::Ptr;
    using ExpeactedResultColumnType = typename ColumnTraits<T>::ColumnType;
    auto state = ManagedAggrState::create(ctx, func);
    // update input column 1
    ResultColumnPtr result_column1 = ResultColumn::create();
    ColumnPtr column = gen_input_column1<T>();
    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, state->state());
    func->finalize_to_column(ctx, state->state(), result_column1.get());

    auto expected_column1 = down_cast<const ExpeactedResultColumnType&>(row_column[0]);
    ASSERT_EQ(expected_column1.get_data()[0], result_column1->get_data()[0]);

    // update input column 2
    ResultColumnPtr result_column2 = ResultColumn::create();
    auto state2 = ManagedAggrState::create(ctx, func);
    ColumnPtr column2 = gen_input_column2<T>();
    row_column = column2.get();
    func->update_batch_single_state(ctx, row_column->size(), &row_column, state2->state());
    func->finalize_to_column(ctx, state2->state(), result_column2.get());

    auto expected_column2 = down_cast<const ExpeactedResultColumnType&>(row_column[0]);
    ASSERT_EQ(expected_column2.get_data()[0], result_column2->get_data()[0]);

    // merge column 1 and column 2
    ResultColumnPtr final_result_column = ResultColumn::create();
    func->serialize_to_column(ctx, state->state(), final_result_column.get());
    func->merge(ctx, final_result_column.get(), state2->state(), 0);
    func->finalize_to_column(ctx, state2->state(), final_result_column.get());

    ASSERT_EQ(final_result_column->get_data()[0], result_column1->get_data()[0]);
}

TEST_F(AggregateTest, test_any_value) {
    const AggregateFunction* func = get_aggregate_function("any_value", TYPE_SMALLINT, TYPE_SMALLINT, false);
    test_non_deterministic_agg_function<int16_t, int16_t>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_INT, TYPE_INT, false);
    test_non_deterministic_agg_function<int32_t, int32_t>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_BIGINT, TYPE_BIGINT, false);
    test_non_deterministic_agg_function<int64_t, int64_t>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_LARGEINT, TYPE_LARGEINT, false);
    test_non_deterministic_agg_function<int128_t, int128_t>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_FLOAT, TYPE_FLOAT, false);
    test_non_deterministic_agg_function<float, float>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_DOUBLE, TYPE_DOUBLE, false);
    test_non_deterministic_agg_function<double, double>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_VARCHAR, TYPE_VARCHAR, false);
    test_non_deterministic_agg_function<Slice, Slice>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_DECIMALV2, TYPE_DECIMALV2, false);
    test_non_deterministic_agg_function<DecimalV2Value, DecimalV2Value>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_DATETIME, TYPE_DATETIME, false);
    test_non_deterministic_agg_function<TimestampValue, TimestampValue>(ctx, func);

    func = get_aggregate_function("any_value", TYPE_DATE, TYPE_DATE, false);
    test_non_deterministic_agg_function<DateValue, DateValue>(ctx, func);
}

// Streaming pre-aggregation passes rows through convert_to_serialize_format(). The aggregator keeps a constant argument
// other than the first one as a ConstColumn, which holds a single row whatever its size is.
template <LogicalType LT>
static void check_map_agg_convert_const_value(const ColumnPtr& const_value, const std::string& expected_value) {
    constexpr int kRows = 3;
    TypeDescriptor map_type = TypeDescriptor::create_map_type(TYPE_INT_DESC, TypeDescriptor::from_logical_type(LT));
    std::unique_ptr<FunctionContext> local_ctx(
            FunctionContext::create_test_context({TYPE_INT_DESC, TypeDescriptor::from_logical_type(LT)}, map_type));
    const AggregateFunction* func = get_aggregate_function("map_agg", TYPE_INT, TYPE_MAP, false);
    ASSERT_NE(nullptr, func);

    auto key_data = Int32Column::create();
    auto key_null = NullColumn::create();
    for (int i = 0; i < kRows; ++i) {
        key_data->append(i);
        key_null->append(i == 1);
    }
    Columns src = {NullableColumn::create(std::move(key_data), std::move(key_null)), const_value};
    MutableColumnPtr serde_column = ColumnHelper::create_column(map_type, false);
    func->convert_to_serialize_format(local_ctx.get(), src, kRows, serde_column);

    ASSERT_EQ(kRows, serde_column->size());
    // A NULL key gives an empty map.
    EXPECT_EQ("{0:" + expected_value + "}", serde_column->debug_item(0));
    EXPECT_EQ("{}", serde_column->debug_item(1));
    EXPECT_EQ("{2:" + expected_value + "}", serde_column->debug_item(2));
}

TEST_F(AggregateTest, test_map_agg_convert_const_int_value) {
    check_map_agg_convert_const_value<TYPE_INT>(ColumnHelper::create_const_column<TYPE_INT>(7, 3), "7");
}

TEST_F(AggregateTest, test_map_agg_convert_const_string_value) {
    check_map_agg_convert_const_value<TYPE_VARCHAR>(ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("x"), 3),
                                                    "'x'");
}

TEST_F(AggregateTest, test_map_agg_convert_const_null_value) {
    check_map_agg_convert_const_value<TYPE_VARCHAR>(ColumnHelper::create_const_null_column(3), "NULL");
}

template <LogicalType LT>
static void check_max_min_by_convert_const_key(const std::string& func_name, const ColumnPtr& const_key) {
    constexpr int kRows = 3;
    SCOPED_TRACE(func_name);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(
            {TYPE_INT_DESC, TypeDescriptor::from_logical_type(LT)}, TYPE_INT_DESC));
    const AggregateFunction* func = get_aggregate_function(func_name, LT, TYPE_INT, false);
    ASSERT_NE(nullptr, func);

    auto values = Int32Column::create();
    for (int i = 0; i < kRows; ++i) {
        values->append(i + 10);
    }
    Columns src = {std::move(values), const_key};
    MutableColumnPtr serde_column = BinaryColumn::create();
    func->convert_to_serialize_format(local_ctx.get(), src, kRows, serde_column);
    ASSERT_EQ(kRows, serde_column->size());
    for (int i = 0; i < kRows; ++i) {
        // Each row must be the same as the state of an aggregation over that row.
        std::vector<const Column*> raw_columns = {src[0].get(), src[1].get()};
        auto state = ManagedAggrState::create(local_ctx.get(), func);
        func->update(local_ctx.get(), raw_columns.data(), state->state(), i);
        auto expected = BinaryColumn::create();
        func->serialize_to_column(local_ctx.get(), state->state(), expected.get());
        EXPECT_EQ(expected->get_slice(0), down_cast<BinaryColumn*>(serde_column.get())->get_slice(i));
    }
}

TEST_F(AggregateTest, test_max_min_by_convert_const_key) {
    for (const std::string name : {"max_by", "max_by_v2", "min_by", "min_by_v2"}) {
        check_max_min_by_convert_const_key<TYPE_INT>(name, ColumnHelper::create_const_column<TYPE_INT>(5, 3));
        check_max_min_by_convert_const_key<TYPE_VARCHAR>(
                name, ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("abc"), 3));
    }
}

TEST_F(AggregateTest, test_window_funnel_convert_const_arguments) {
    constexpr int kRows = 3;
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(
            {TYPE_BIGINT_DESC, TYPE_INT_DESC, TYPE_INT_DESC, TYPE_ARRAY_BOOLEAN_DESC}, TYPE_INT_DESC));
    const AggregateFunction* func = get_aggregate_function("window_funnel", TYPE_INT, TYPE_INT, false);
    ASSERT_NE(nullptr, func);

    MutableColumnPtr events = ColumnHelper::create_column(TYPE_ARRAY_BOOLEAN_DESC, false);
    events->append_datum(DatumArray{Datum((uint8_t)0), Datum((uint8_t)1)});
    ColumnPtr window = ColumnHelper::create_const_column<TYPE_BIGINT>(1800, kRows);
    ColumnPtr mode = ColumnHelper::create_const_column<TYPE_INT>(0, kRows);
    Columns src = {window, ColumnHelper::create_const_column<TYPE_INT>(100, kRows), mode,
                   ConstColumn::create(std::move(events), kRows)};
    MutableColumnPtr serde_column = ColumnHelper::create_column(TYPE_ARRAY_BIGINT_DESC, false);
    func->convert_to_serialize_format(local_ctx.get(), src, kRows, serde_column);
    ASSERT_EQ(kRows, serde_column->size());
    for (int i = 0; i < kRows; ++i) {
        // number of events, sorted, timestamp, level of the event that holds
        EXPECT_EQ("[2,1,100,2]", serde_column->debug_item(i));
    }
}

// A row that holds several events passes all of them through, as update() records them.
TEST_F(AggregateTest, test_window_funnel_convert_several_events) {
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(
            {TYPE_BIGINT_DESC, TYPE_INT_DESC, TYPE_INT_DESC, TYPE_ARRAY_BOOLEAN_DESC}, TYPE_INT_DESC));
    const AggregateFunction* func = get_aggregate_function("window_funnel", TYPE_INT, TYPE_INT, false);
    ASSERT_NE(nullptr, func);

    auto timestamps = Int32Column::create();
    timestamps->append(100);
    timestamps->append(200);
    MutableColumnPtr events = ColumnHelper::create_column(TYPE_ARRAY_BOOLEAN_DESC, false);
    events->append_datum(DatumArray{Datum((uint8_t)1), Datum((uint8_t)0), Datum((uint8_t)1)});
    events->append_datum(DatumArray{Datum((uint8_t)0), Datum((uint8_t)0), Datum((uint8_t)0)});
    Columns src = {ColumnHelper::create_const_column<TYPE_BIGINT>(1800, 2), std::move(timestamps),
                   ColumnHelper::create_const_column<TYPE_INT>(0, 2), std::move(events)};
    MutableColumnPtr serde_column = ColumnHelper::create_column(TYPE_ARRAY_BIGINT_DESC, false);
    func->convert_to_serialize_format(local_ctx.get(), src, 2, serde_column);
    ASSERT_EQ(2, serde_column->size());
    EXPECT_EQ("[3,1,100,1,100,3]", serde_column->debug_item(0));
    EXPECT_EQ("[3,1,200,0]", serde_column->debug_item(1));
}

TEST_F(AggregateTest, test_exchange_bytes) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                             TypeDescriptor::from_logical_type(TYPE_BIGINT)};

    auto return_type = TypeDescriptor::from_logical_type(TYPE_BIGINT);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* exchange_bytes_function =
            get_aggregate_function("exchange_bytes", TYPE_BIGINT, TYPE_BIGINT, false);
    auto state = ManagedAggrState::create(ctx, exchange_bytes_function);

    BinaryColumn::Ptr data_column = BinaryColumn::create();

    data_column->append("abc");
    data_column->append("bcd");
    data_column->append("cde");

    Int64Column::Ptr data_column_bigint = Int64Column::create();
    data_column_bigint->append(21023);
    data_column_bigint->append(410223);
    data_column_bigint->append(710233);

    std::vector<const Column*> raw_columns;
    raw_columns.resize(2);
    raw_columns[0] = data_column.get();
    raw_columns[1] = data_column_bigint.get();

    // test update
    exchange_bytes_function->update_batch_single_state(local_ctx.get(), data_column->size(), raw_columns.data(),
                                                       state->state());

    Int64Column::Ptr result_column = Int64Column::create();
    exchange_bytes_function->finalize_to_column(local_ctx.get(), state->state(), result_column.get());

    ASSERT_EQ(data_column_bigint->byte_size() + data_column->byte_size(), result_column->get_data()[0]);
}

TEST_F(AggregateTest, test_array_aggV2) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                             TypeDescriptor::from_logical_type(TYPE_INT)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_ARRAY);
    std::unique_ptr<RuntimeState> runtime_state = std::make_unique<RuntimeState>();
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));
    std::vector<bool> is_asc_order{0};
    std::vector<bool> nulls_first{1};
    local_ctx->set_is_asc_order(is_asc_order);
    local_ctx->set_nulls_first(nulls_first);
    local_ctx->set_runtime_state(runtime_state.get());

    const AggregateFunction* array_agg_func = get_aggregate_function("array_agg2", TYPE_BIGINT, TYPE_ARRAY, false);
    auto state = ManagedAggrState::create(local_ctx.get(), array_agg_func);

    // nullable columns input
    {
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, true);
        char_column->append_datum(Datum());
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum(Datum());
        char_column->append_datum("esfg");

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, true);
        int_column->append_datum(Datum());
        int_column->append_datum(9);
        int_column->append_datum(Datum());
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(int_column);
        raw_columns.resize(2);
        raw_columns[0] = char_column.get();
        raw_columns[1] = int_column.get();

        // test update
        array_agg_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(),
                                                  state->state());
        auto agg_state = (ArrayAggAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns.size(), 2);
        // data_columns in state are nullable
        ASSERT_EQ((agg_state->data_columns)[0]->debug_string(), char_column->debug_string());
        ASSERT_EQ((agg_state->data_columns)[1]->debug_string(), int_column->debug_string());

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        array_agg_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[NULL,'bcd','cdrdfe',NULL,'esfg'],int:[NULL,9,NULL,7,6]}]"),
                  0);

        state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        array_agg_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                                 res_struct_col->size());

        res_struct_col->resize(0);
        array_agg_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[NULL],int:[NULL]}, {vchar:['bcd'],int:[9]}, {vchar:['cdrdfe'],int:[NULL]}, "
                         "{vchar:[NULL],int:[7]}, {vchar:['esfg'],int:[6]}]"),
                  0);

        ColumnPtr res_array_col = ColumnHelper::create_column(type_array_char, false);
        array_agg_func->finalize_to_column(local_ctx.get(), state->state(), res_array_col.get());
        ASSERT_EQ(strcmp(res_array_col->debug_string().c_str(), "[[NULL,'cdrdfe','bcd',NULL,'esfg']]"), 0);
    }
    // not nullable columns input
    state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
    {
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, false);
        char_column->append_datum("");
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum("Datum()");
        char_column->append_datum("esfg");

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, false);
        int_column->append_datum(2);
        int_column->append_datum(9);
        int_column->append_datum(5);
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(int_column);
        raw_columns.resize(2);
        raw_columns[0] = char_column.get();
        raw_columns[1] = int_column.get();

        // test update
        array_agg_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(),
                                                  state->state());
        auto agg_state = (ArrayAggAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns.size(), 2);
        // data_columns in state are nullable
        ASSERT_EQ((agg_state->data_columns)[0]->debug_string(), char_column->debug_string());
        ASSERT_EQ((agg_state->data_columns)[1]->debug_string(), int_column->debug_string());

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        array_agg_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:['','bcd','cdrdfe','Datum()','esfg'],int:[2,9,5,7,6]}]"),
                  0);

        state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        array_agg_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                                 res_struct_col->size());

        res_struct_col->resize(0);
        array_agg_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[''],int:[2]}, {vchar:['bcd'],int:[9]}, {vchar:['cdrdfe'],int:[5]}, "
                         "{vchar:['Datum()'],int:[7]}, {vchar:['esfg'],int:[6]}]"),
                  0);
        // should not finalize due to following appends
    }

    // append only column + const column
    {
        ColumnPtr char_column = ColumnHelper::create_const_null_column(2);
        auto int_column = ColumnHelper::create_const_column<TYPE_INT>(3, 2);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(int_column);
        raw_columns.resize(2);
        raw_columns[0] = char_column.get();
        raw_columns[1] = int_column.get();

        // test update
        array_agg_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(),
                                                  state->state());
        auto agg_state = (ArrayAggAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns.size(), 2);
        // data_columns in state are nullable
        ASSERT_EQ(strcmp((agg_state->data_columns)[0]->debug_string().c_str(),
                         "['', 'bcd', 'cdrdfe', 'Datum()', 'esfg', NULL, NULL]"),
                  0);
        ASSERT_EQ(strcmp((agg_state->data_columns)[1]->debug_string().c_str(), "[2, 9, 5, 7, 6, 3, 3]"), 0);

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        array_agg_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:['','bcd','cdrdfe','Datum()','esfg',NULL,NULL],int:[2,9,5,7,6,3,3]}]"),
                  0);

        state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        array_agg_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                                 res_struct_col->size());

        res_struct_col->resize(0);
        array_agg_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(), "[{vchar:[NULL],int:[3]}, {vchar:[NULL],int:[3]}]"),
                  0);

        ColumnPtr res_array_col = ColumnHelper::create_column(type_array_char, false);
        array_agg_func->finalize_to_column(local_ctx.get(), state->state(), res_array_col.get());
        ASSERT_EQ(strcmp(res_array_col->debug_string().c_str(), "[['bcd','Datum()','esfg','cdrdfe',NULL,NULL,'']]"), 0);
    }

    // only column + const column
    state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
    {
        ColumnPtr char_column = ColumnHelper::create_const_null_column(2);
        auto int_column = ColumnHelper::create_const_column<TYPE_INT>(3, 2);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(int_column);
        raw_columns.resize(2);
        raw_columns[0] = char_column.get();
        raw_columns[1] = int_column.get();

        // test update
        array_agg_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(),
                                                  state->state());
        auto agg_state = (ArrayAggAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns.size(), 2);
        // data_columns in state are nullable
        ASSERT_EQ(strcmp((agg_state->data_columns)[0]->debug_string().c_str(), "[NULL, NULL]"), 0);
        ASSERT_EQ(strcmp((agg_state->data_columns)[1]->debug_string().c_str(), "[3, 3]"), 0);

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        array_agg_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(), "[{vchar:[NULL,NULL],int:[3,3]}]"), 0);

        state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        array_agg_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                                 res_struct_col->size());

        res_struct_col->resize(0);
        array_agg_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(), "[{vchar:[NULL],int:[3]}, {vchar:[NULL],int:[3]}]"),
                  0);
    }

    // append nullable columns input
    {
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, true);
        char_column->append_datum(Datum());
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum(Datum());
        char_column->append_datum("esfg");

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, true);
        int_column->append_datum(Datum());
        int_column->append_datum(9);
        int_column->append_datum(Datum());
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(int_column);
        raw_columns.resize(2);
        raw_columns[0] = char_column.get();
        raw_columns[1] = int_column.get();

        // test update
        array_agg_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(),
                                                  state->state());
        auto agg_state = (ArrayAggAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns.size(), 2);
        // data_columns in state are nullable
        ASSERT_EQ(strcmp((agg_state->data_columns)[0]->debug_string().c_str(),
                         "[NULL, NULL, NULL, 'bcd', 'cdrdfe', NULL, 'esfg']"),
                  0);
        ASSERT_EQ(strcmp((agg_state->data_columns)[1]->debug_string().c_str(), "[3, 3, NULL, 9, NULL, 7, 6]"), 0);

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        array_agg_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[NULL,NULL,NULL,'bcd','cdrdfe',NULL,'esfg'],int:[3,3,NULL,9,NULL,7,6]}]"),
                  0);

        state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        array_agg_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                                 res_struct_col->size());

        res_struct_col->resize(0);
        array_agg_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[NULL],int:[NULL]}, {vchar:['bcd'],int:[9]}, {vchar:['cdrdfe'],int:[NULL]}, "
                         "{vchar:[NULL],int:[7]}, {vchar:['esfg'],int:[6]}]"),
                  0);

        ColumnPtr res_array_col = ColumnHelper::create_column(type_array_char, false);
        array_agg_func->finalize_to_column(local_ctx.get(), state->state(), res_array_col.get());
        ASSERT_EQ(strcmp(res_array_col->debug_string().c_str(), "[['cdrdfe',NULL,'bcd',NULL,'esfg',NULL,NULL]]"), 0);
    }
    // nullable columns input with cancelled
    {
        auto state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, true);
        char_column->append_datum(Datum());
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum(Datum());
        char_column->append_datum("esfg");

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, true);
        int_column->append_datum(Datum());
        int_column->append_datum(9);
        int_column->append_datum(Datum());
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(int_column);
        raw_columns.resize(2);
        raw_columns[0] = char_column.get();
        raw_columns[1] = int_column.get();

        // test update
        array_agg_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(),
                                                  state->state());
        auto agg_state = (ArrayAggAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns.size(), 2);
        // data_columns in state are nullable
        ASSERT_EQ((agg_state->data_columns)[0]->debug_string(), char_column->debug_string());
        ASSERT_EQ((agg_state->data_columns)[1]->debug_string(), int_column->debug_string());

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        array_agg_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[NULL,'bcd','cdrdfe',NULL,'esfg'],int:[NULL,9,NULL,7,6]}]"),
                  0);

        state = ManagedAggrState::create(local_ctx.get(), array_agg_func);
        array_agg_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                                 res_struct_col->size());
        res_struct_col->resize(0);
        array_agg_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(strcmp(res_struct_col->debug_string().c_str(),
                         "[{vchar:[NULL],int:[NULL]}, {vchar:['bcd'],int:[9]}, {vchar:['cdrdfe'],int:[NULL]}, "
                         "{vchar:[NULL],int:[7]}, {vchar:['esfg'],int:[6]}]"),
                  0);

        ColumnPtr res_array_col = ColumnHelper::create_column(type_array_char, false);
        local_ctx->state()->set_is_cancelled(true);
        array_agg_func->finalize_to_column(local_ctx.get(), state->state(), res_array_col.get());
        ASSERT_TRUE(local_ctx->has_error());
    }
}

TEST_F(AggregateTest, test_group_concatV2) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                             TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                             TypeDescriptor::from_logical_type(TYPE_INT)};

    auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
    std::unique_ptr<RuntimeState> runtime_state = std::make_unique<RuntimeState>();
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));
    std::vector<bool> is_asc_order{0};
    std::vector<bool> nulls_first{1};
    local_ctx->set_is_asc_order(is_asc_order);
    local_ctx->set_nulls_first(nulls_first);
    local_ctx->set_runtime_state(runtime_state.get());

    const AggregateFunction* gc_func = get_aggregate_function("group_concat2", TYPE_BIGINT, TYPE_VARCHAR, true);
    auto state = ManagedAggrState::create(local_ctx.get(), gc_func);

    // nullable columns input
    {
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, true);
        char_column->append_datum(Datum());
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum(Datum());
        char_column->append_datum("esfg");

        auto sep_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(",", 5);

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, true);
        int_column->append_datum(Datum());
        int_column->append_datum(9);
        int_column->append_datum(Datum());
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(sep_column);
        columns.push_back(int_column);
        raw_columns.resize(3);
        raw_columns[0] = char_column.get();
        raw_columns[1] = sep_column.get();
        raw_columns[2] = int_column.get();

        // test update
        gc_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(), state->state());
        auto agg_state = (GroupConcatAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns->size(), 3);
        // data_columns in state are nullable
        ASSERT_EQ((*agg_state->data_columns)[0]->debug_string(), "['bcd', 'cdrdfe', 'esfg']");
        ASSERT_EQ((*agg_state->data_columns)[1]->debug_string(), "[',', ',', ',']");
        ASSERT_EQ((*agg_state->data_columns)[2]->debug_string(), "[9, NULL, 6]");

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("sep");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        gc_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(res_struct_col->debug_string(), "[{vchar:['bcd','cdrdfe','esfg'],sep:[',',',',','],int:[9,NULL,6]}]");

        state = ManagedAggrState::create(local_ctx.get(), gc_func);
        gc_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                          res_struct_col->size());

        res_struct_col->resize(0);
        gc_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(res_struct_col->debug_string(),
                  "[NULL, {vchar:['bcd'],sep:[','],int:[9]}, {vchar:['cdrdfe'],sep:[','],int:[NULL]}, "
                  "NULL, {vchar:['esfg'],sep:[','],int:[6]}]");

        ColumnPtr res_col = ColumnHelper::create_column(char_type, false);
        gc_func->finalize_to_column(local_ctx.get(), state->state(), res_col.get());
        ASSERT_EQ(res_col->debug_string(), "['cdrdfe,bcd,esfg']");
    }
    // not nullable columns input
    gc_func = get_aggregate_function("group_concat2", TYPE_BIGINT, TYPE_VARCHAR, false);
    state = ManagedAggrState::create(local_ctx.get(), gc_func);
    {
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, false);
        char_column->append_datum("");
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum("Datum()");
        char_column->append_datum("esfg");

        auto sep_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(",", 5);

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, false);
        int_column->append_datum(2);
        int_column->append_datum(9);
        int_column->append_datum(5);
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(sep_column);
        columns.push_back(int_column);
        raw_columns.resize(3);
        raw_columns[0] = char_column.get();
        raw_columns[1] = sep_column.get();
        raw_columns[2] = int_column.get();

        // test update
        gc_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(), state->state());
        auto agg_state = (GroupConcatAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns->size(), 3);
        // data_columns in state are nullable
        ASSERT_EQ((*agg_state->data_columns)[0]->debug_string(), char_column->debug_string());
        ASSERT_EQ((*agg_state->data_columns)[2]->debug_string(), int_column->debug_string());

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("sep");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        gc_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(res_struct_col->debug_string(),
                  "[{vchar:['','bcd','cdrdfe','Datum()','esfg'],sep:[',',',',',',',',','],int:[2,9,5,7,6]}]");

        state = ManagedAggrState::create(local_ctx.get(), gc_func);
        gc_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                          res_struct_col->size());

        res_struct_col->resize(0);
        gc_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(res_struct_col->debug_string(),
                  "[{vchar:[''],sep:[','],int:[2]}, {vchar:['bcd'],sep:[','],int:[9]}, "
                  "{vchar:['cdrdfe'],sep:[','],int:[5]}, {vchar:['Datum()'],sep:[','],int:[7]}, "
                  "{vchar:['esfg'],sep:[','],int:[6]}]");
        ColumnPtr res_col = ColumnHelper::create_column(char_type, false);
        gc_func->finalize_to_column(local_ctx.get(), state->state(), res_col.get());
        ASSERT_EQ(res_col->debug_string(), "['bcd,Datum(),esfg,cdrdfe,']");
    }

    gc_func = get_aggregate_function("group_concat2", TYPE_BIGINT, TYPE_VARCHAR, true);
    state = ManagedAggrState::create(local_ctx.get(), gc_func);
    // append only column + const column
    {
        ColumnPtr char_column = ColumnHelper::create_const_null_column(2);
        auto int_column = ColumnHelper::create_const_column<TYPE_INT>(3, 2);
        auto sep_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(",", 2);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(sep_column);
        columns.push_back(int_column);
        raw_columns.resize(3);
        raw_columns[0] = char_column.get();
        raw_columns[1] = sep_column.get();
        raw_columns[2] = int_column.get();

        // test update
        gc_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(), state->state());
        auto agg_state = (GroupConcatAggregateStateV2*)(state->state());

        ASSERT_EQ(agg_state->data_columns->size(), 3);

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("sep");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        gc_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(res_struct_col->size(), 1); // empty also need output

        state = ManagedAggrState::create(local_ctx.get(), gc_func);
        gc_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                          res_struct_col->size());

        res_struct_col->resize(0);
        gc_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(res_struct_col->debug_string(), "[NULL, NULL]");

        ColumnPtr res_col = ColumnHelper::create_column(TypeDescriptor(LogicalType::TYPE_VARCHAR), true);
        gc_func->finalize_to_column(local_ctx.get(), state->state(), res_col.get());
        ASSERT_EQ(res_col->debug_string(), "[NULL]");
    }

    gc_func = get_aggregate_function("group_concat2", TYPE_BIGINT, TYPE_VARCHAR, true);
    state = ManagedAggrState::create(local_ctx.get(), gc_func);

    // nullable columns input with cancelled
    {
        auto char_type = TypeDescriptor::create_varchar_type(30);
        ColumnPtr char_column = ColumnHelper::create_column(char_type, true);
        char_column->append_datum(Datum());
        char_column->append_datum("bcd");
        char_column->append_datum("cdrdfe");
        char_column->append_datum(Datum());
        char_column->append_datum("esfg");

        auto sep_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(",", 5);

        auto int_type = TypeDescriptor::from_logical_type(LogicalType::TYPE_INT);
        ColumnPtr int_column = ColumnHelper::create_column(int_type, true);
        int_column->append_datum(Datum());
        int_column->append_datum(9);
        int_column->append_datum(Datum());
        int_column->append_datum(7);
        int_column->append_datum(6);

        std::vector<const Column*> raw_columns;
        std::vector<ColumnPtr> columns;
        columns.push_back(char_column);
        columns.push_back(sep_column);
        columns.push_back(int_column);
        raw_columns.resize(3);
        raw_columns[0] = char_column.get();
        raw_columns[1] = sep_column.get();
        raw_columns[2] = int_column.get();

        // test update
        gc_func->update_batch_single_state(local_ctx.get(), int_column->size(), raw_columns.data(), state->state());
        auto agg_state = (GroupConcatAggregateStateV2*)(state->state());
        ASSERT_EQ(agg_state->data_columns->size(), 3);
        // data_columns in state are nullable
        ASSERT_EQ((*agg_state->data_columns)[0]->debug_string(), "['bcd', 'cdrdfe', 'esfg']");
        ASSERT_EQ((*agg_state->data_columns)[1]->debug_string(), "[',', ',', ',']");
        ASSERT_EQ((*agg_state->data_columns)[2]->debug_string(), "[9, NULL, 6]");

        TypeDescriptor type_array_char;
        type_array_char.type = LogicalType::TYPE_ARRAY;
        type_array_char.children.emplace_back(TypeDescriptor(LogicalType::TYPE_VARCHAR));

        TypeDescriptor type_array_int;
        type_array_int.type = LogicalType::TYPE_ARRAY;
        type_array_int.children.emplace_back(TypeDescriptor(LogicalType::TYPE_INT));

        TypeDescriptor type_struct_char_int;
        type_struct_char_int.type = LogicalType::TYPE_STRUCT;
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_char);
        type_struct_char_int.children.emplace_back(type_array_int);
        type_struct_char_int.field_names.emplace_back("vchar");
        type_struct_char_int.field_names.emplace_back("sep");
        type_struct_char_int.field_names.emplace_back("int");
        ColumnPtr res_struct_col = ColumnHelper::create_column(type_struct_char_int, true);
        gc_func->serialize_to_column(local_ctx.get(), state->state(), res_struct_col.get());
        ASSERT_EQ(res_struct_col->debug_string(), "[{vchar:['bcd','cdrdfe','esfg'],sep:[',',',',','],int:[9,NULL,6]}]");

        state = ManagedAggrState::create(local_ctx.get(), gc_func);
        gc_func->merge_batch_single_state(local_ctx.get(), state->state(), res_struct_col.get(), 0,
                                          res_struct_col->size());

        res_struct_col->resize(0);
        gc_func->convert_to_serialize_format(local_ctx.get(), columns, int_column->size(), &res_struct_col);
        ASSERT_EQ(res_struct_col->debug_string(),
                  "[NULL, {vchar:['bcd'],sep:[','],int:[9]}, {vchar:['cdrdfe'],sep:[','],int:[NULL]}, "
                  "NULL, {vchar:['esfg'],sep:[','],int:[6]}]");

        ColumnPtr res_col = ColumnHelper::create_column(char_type, false);
        local_ctx->state()->set_is_cancelled(true);
        gc_func->finalize_to_column(local_ctx.get(), state->state(), res_col.get());
        ASSERT_TRUE(local_ctx->has_error());
    }
}

TEST_F(AggregateTest, test_array_agg) {
    const AggregateFunction* agg_function = get_aggregate_function("array_agg", TYPE_VARCHAR, TYPE_ARRAY, false);
    auto state = ManagedAggrState::create(ctx, agg_function);

    BinaryColumn::Ptr data_column = BinaryColumn::create();

    for (int i = 0; i < 6; i++) {
        std::string val("starrocks");
        val.append(std::to_string(i));
        data_column->append(val);
    }
    const Column* row_column = data_column.get();

    // test update
    agg_function->update_batch_single_state(ctx, data_column->size(), &row_column, state->state());

    BinaryColumn::Ptr elem = BinaryColumn::create();
    UInt32Column::Ptr offsets = UInt32Column::create(0);
    ArrayColumn::Ptr result_column = ArrayColumn::create(ColumnHelper::cast_to_nullable_column(elem), offsets);
    agg_function->finalize_to_column(ctx, state->state(), result_column.get());

    for (int i = 0; i < 6; i++) {
        std::string val("starrocks");
        val.append(std::to_string(i));
        ASSERT_EQ(val, elem->get_slice(i).to_string());
    }
}

TEST_F(AggregateTest, test_array_agg_distinct) {
    const AggregateFunction* agg_function =
            get_aggregate_function("array_agg_distinct", TYPE_VARCHAR, TYPE_ARRAY, false);
    auto state = ManagedAggrState::create(ctx, agg_function);

    BinaryColumn::Ptr data_column = BinaryColumn::create();

    for (int i = 0; i < 6; i++) {
        std::string val("starrocks");
        val.append(std::to_string(i));
        data_column->append(val);
        data_column->append(val);
    }

    const Column* row_column = data_column.get();

    // test update
    agg_function->update_batch_single_state(ctx, data_column->size(), &row_column, state->state());

    BinaryColumn::Ptr elem = BinaryColumn::create();
    UInt32Column::Ptr offsets = UInt32Column::create(0);
    ArrayColumn::Ptr result_column = ArrayColumn::create(ColumnHelper::cast_to_nullable_column(elem), offsets);
    agg_function->finalize_to_column(ctx, state->state(), result_column.get());

    ASSERT_EQ(6, elem->size());
}

TEST_F(AggregateTest, test_array_agg_nullable) {
    const AggregateFunction* func = get_aggregate_function("array_agg", TYPE_INT, TYPE_ARRAY, true);
    auto state = ManagedAggrState::create(ctx, func);

    Int32Column::Ptr data_column = Int32Column::create();
    NullColumn::Ptr null_column = NullColumn::create();

    for (int i = 0; i < 1024; i++) {
        data_column->append(i % 2 ? 0 : i);
        null_column->append(i % 2 ? 1 : 0);
    }

    NullableColumn::Ptr column = NullableColumn::create(std::move(data_column), std::move(null_column));

    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, column->size(), &row_column, state->state());
    Int32Column::Ptr elem = Int32Column::create();
    UInt32Column::Ptr offsets = UInt32Column::create(0);
    ArrayColumn::Ptr result_column = ArrayColumn::create(ColumnHelper::cast_to_nullable_column(elem), offsets);
    func->finalize_to_column(ctx, state->state(), result_column.get());

    ASSERT_EQ(1024, offsets->get_data().back());
}

TEST_F(AggregateTest, test_bool_or_merge_nullable_intermediate) {
    const AggregateFunction* func = get_aggregate_function("bool_or", TYPE_BOOLEAN, TYPE_BOOLEAN, false);
    ASSERT_NE(nullptr, func);

    // A NULL input whose data slot holds true: streaming pre-aggregation passes it through as the intermediate.
    auto data_column = BooleanColumn::create();
    auto null_column = NullColumn::create();
    data_column->append(1);
    null_column->append(1);
    data_column->append(0);
    null_column->append(0);
    Columns src{NullableColumn::create(std::move(data_column), std::move(null_column))};
    ColumnPtr intermediate;
    func->convert_to_serialize_format(ctx, src, 2, &intermediate);
    ASSERT_TRUE(intermediate->has_null());

    auto state0 = ManagedAggrState::create(ctx, func);
    auto state1 = ManagedAggrState::create(ctx, func);
    AggDataPtr states[2] = {state0->state(), state0->state()};
    func->merge_batch(ctx, 2, 0, intermediate.get(), states);

    Filter filter{0, 0};
    AggDataPtr selective_states[2] = {state1->state(), state1->state()};
    func->merge_batch_selectively(ctx, 2, 0, intermediate.get(), selective_states, filter);
    func->merge_batch_single_state(ctx, state1->state(), intermediate.get(), 0, 2);

    for (auto* state : {state0->state(), state1->state()}) {
        auto result = BooleanColumn::create();
        func->finalize_to_column(ctx, state, result.get());
        ASSERT_EQ(1, result->size());
        ASSERT_EQ(0, result->get_data()[0]);
    }
}

TEST_F(AggregateTest, test_array_agg_nullable_distinct) {
    const AggregateFunction* func = get_aggregate_function("array_agg_distinct", TYPE_INT, TYPE_ARRAY, true);
    auto state = ManagedAggrState::create(ctx, func);

    Int32Column::Ptr data_column = Int32Column::create();
    NullColumn::Ptr null_column = NullColumn::create();

    for (int i = 0; i < 1024; i++) {
        data_column->append(i % 100);
        null_column->append(i % 4 ? 1 : 0);
    }

    NullableColumn::Ptr column = NullableColumn::create(std::move(data_column), std::move(null_column));
    const Column* row_column = column.get();
    func->update_batch_single_state(ctx, column->size(), &row_column, state->state());

    Int32Column::Ptr elem = Int32Column::create();
    UInt32Column::Ptr offsets = UInt32Column::create(0);
    ArrayColumn::Ptr result_column = ArrayColumn::create(ColumnHelper::cast_to_nullable_column(elem), offsets);

    func->finalize_to_column(ctx, state->state(), result_column.get());

    ASSERT_EQ(26, offsets->get_data().back());
}

TEST_F(AggregateTest, test_get_aggregate_function_by_type) {
    {
        std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR),
                                                 TypeDescriptor::from_logical_type(TYPE_INT)};
        auto return_type = TypeDescriptor::from_logical_type(TYPE_ARRAY);
        auto* array_agg_func =
                get_aggregate_function("array_agg2", return_type, arg_types, true, TFunctionBinaryType::BUILTIN);
        ASSERT_TRUE(array_agg_func != nullptr);
    }
    {
        std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR)};
        auto return_type = TypeDescriptor::from_logical_type(TYPE_VARCHAR);
        auto* agg_func =
                get_aggregate_function("group_concat", return_type, arg_types, true, TFunctionBinaryType::BUILTIN);
        ASSERT_TRUE(agg_func != nullptr);
    }
    {
        std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_SMALLINT)};
        auto return_type = TypeDescriptor::from_logical_type(TYPE_DOUBLE);
        auto* agg_func = get_aggregate_function("avg", return_type, arg_types, true, TFunctionBinaryType::BUILTIN);
        ASSERT_TRUE(agg_func != nullptr);
    }
}

TEST_F(AggregateTest, test_ds_theta_count_distinct) {
    std::vector<TypeDescriptor> arg_types = {TypeDescriptor::from_logical_type(TYPE_DOUBLE)};
    auto return_type = TypeDescriptor::from_logical_type(TYPE_BIGINT);
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(std::move(arg_types), return_type));

    const AggregateFunction* func = get_aggregate_function("ds_theta_count_distinct", TYPE_DOUBLE, TYPE_BIGINT, false);
    ASSERT_EQ("ds_theta_count_distinct", func->get_name());
    auto reset_state = ManagedAggrState::create(ctx, func);
    func->reset(local_ctx.get(), Columns{}, reset_state->state());
    auto convert_data_column = DoubleColumn::create();
    convert_data_column->append(1.0);
    convert_data_column->append(2.0);
    ColumnPtr convert_result_column = BinaryColumn::create();
    func->convert_to_serialize_format(local_ctx.get(), Columns{convert_data_column}, 2, &convert_result_column);
    const AggregateFunction* str_arg_func =
            get_aggregate_function("ds_theta_count_distinct", TYPE_VARCHAR, TYPE_BIGINT, false);
    auto ubswf_state = ManagedAggrState::create(ctx, str_arg_func);
    std::vector<TypeDescriptor> str_arg_types = {TypeDescriptor::from_logical_type(TYPE_VARCHAR)};
    std::unique_ptr<FunctionContext> str_local_ctx(
            FunctionContext::create_test_context(std::move(str_arg_types), return_type));
    auto ubswf_data_column = BinaryColumn::create();
    ubswf_data_column->append("abc");
    ubswf_data_column->append("bcd");
    std::vector<const Column*> ubswf_raw_columns;
    ubswf_raw_columns.resize(1);
    ubswf_raw_columns[0] = ubswf_data_column.get();
    str_arg_func->update_batch_single_state_with_frame(str_local_ctx.get(), ubswf_state->state(),
                                                       ubswf_raw_columns.data(), 0, 0, 0, 2);
    auto data_column1 = DoubleColumn::create();
    data_column1->append(2.0);
    data_column1->append(3.0);
    data_column1->append(4.0);

    auto data_column2 = DoubleColumn::create();
    data_column2->append(5.0);
    data_column2->append(6.0);

    auto state1 = ManagedAggrState::create(ctx, func);
    std::vector<const Column*> raw_columns1;
    raw_columns1.resize(1);
    raw_columns1[0] = data_column1.get();
    func->update_batch_single_state(local_ctx.get(), data_column1->size(), raw_columns1.data(), state1->state());

    auto state2 = ManagedAggrState::create(ctx, func);
    std::vector<const Column*> raw_columns2;
    raw_columns2.resize(1);
    raw_columns2[0] = data_column2.get();
    func->update_batch_single_state(local_ctx.get(), data_column2->size(), raw_columns2.data(), state2->state());

    auto state3 = ManagedAggrState::create(ctx, func);
    auto result_column = Int64Column::create();
    ColumnPtr serde_column1 = BinaryColumn::create();
    func->serialize_to_column(local_ctx.get(), state1->state(), serde_column1.get());
    ColumnPtr serde_column2 = BinaryColumn::create();
    func->serialize_to_column(local_ctx.get(), state2->state(), serde_column2.get());

    func->merge(local_ctx.get(), serde_column1.get(), state3->state(), 0);
    func->merge(local_ctx.get(), serde_column2.get(), state3->state(), 0);

    func->finalize_to_column(local_ctx.get(), state3->state(), result_column.get());
    ASSERT_EQ(5, result_column->get_data()[0]);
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
                                     ColumnPtr* dst) const override {}
    std::string get_name() const override { return "live_counted"; }
};

// Sorted streaming aggregation creates and destroys states in batches. The combinators must hand the batch destroy
// to the wrapped function, whose state is the one that owns memory.
template <typename Combinator>
void test_combinator_batch_destroy_with_selection() {
    LiveCountedFunction inner;
    AggStateDesc agg_state_desc("live_counted", TypeDescriptor(TYPE_BIGINT), {TypeDescriptor(TYPE_BIGINT)}, false, 1);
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

TEST_F(AggregateTest, test_combinator_batch_destroy_with_selection) {
    test_combinator_batch_destroy_with_selection<AggStateMerge>();
    test_combinator_batch_destroy_with_selection<AggStateUnion>();
    test_combinator_batch_destroy_with_selection<AggStateIf>();
}

// AggStateFunction::execute must expand a const data argument before handing it to the
// aggregate's convert_to_serialize_format: aggregate implementations down_cast the
// input to a concrete data column, so a ConstColumn there silently yields corrupted
// states, e.g. INSERT ... VALUES (..., avg_state(38)) that avg_merge later reads
// back as garbage (or crashes the BE).
TEST_F(AggregateTest, test_state_function_const_column) {
    TypeDescriptor return_type_desc = TypeDescriptor(TYPE_DOUBLE);
    TypeDescriptor arg_type_desc = TypeDescriptor(TYPE_BIGINT);
    TypeDescriptor intermediate_type_desc = TypeDescriptor(TYPE_VARBINARY);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    std::unique_ptr<FunctionContext> context(FunctionContext::create_test_context({arg_type_desc}, return_type_desc));
    auto ctx = context.get();

    auto func = get_aggregate_function("avg", TYPE_BIGINT, TYPE_DOUBLE, false);
    ASSERT_NE(func, nullptr);

    AggStateDesc agg_state_desc("avg", return_type_desc, arg_type_descs, false, 1);
    AggStateFunction state_func(agg_state_desc, intermediate_type_desc, {false});

    // avg_state(38) evaluated over a 5-row chunk: the argument is a ConstColumn.
    const size_t chunk_size = 5;
    auto data_column = Int64Column::create();
    data_column->append(38);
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
TEST_F(AggregateTest, test_state_function_const_null_column) {
    TypeDescriptor return_type_desc = TypeDescriptor(TYPE_DOUBLE);
    TypeDescriptor arg_type_desc = TypeDescriptor(TYPE_BIGINT);
    TypeDescriptor intermediate_type_desc = TypeDescriptor(TYPE_VARBINARY);
    std::vector<TypeDescriptor> arg_type_descs = {arg_type_desc};
    std::unique_ptr<FunctionContext> context(FunctionContext::create_test_context({arg_type_desc}, return_type_desc));
    auto ctx = context.get();

    auto func = get_aggregate_function("avg", TYPE_BIGINT, TYPE_DOUBLE, true);
    ASSERT_NE(func, nullptr);

    AggStateDesc agg_state_desc("avg", return_type_desc, arg_type_descs, true, 1);
    AggStateFunction state_func(agg_state_desc, intermediate_type_desc, {true});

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

namespace {

// One serialized approx_top_k(BIGINT) state, as ApproxTopKAggregateFunction::serialize_state lays it out:
// null count (int64), effective counter number (int32), then (value, count) for each non-empty counter.
struct ApproxTopKBigintState {
    int64_t null_count = 0;
    std::vector<std::pair<int64_t, int64_t>> counters;
};

ApproxTopKBigintState decode_approx_top_k_bigint_state(const Slice& bytes) {
    ApproxTopKBigintState state;
    size_t pos = 0;
    std::memcpy(&state.null_count, bytes.data + pos, sizeof(int64_t));
    pos += sizeof(int64_t);
    int32_t effective_counter_num = 0;
    std::memcpy(&effective_counter_num, bytes.data + pos, sizeof(int32_t));
    pos += sizeof(int32_t);
    for (int32_t i = 0; i < effective_counter_num; ++i) {
        int64_t value = 0;
        int64_t count = 0;
        std::memcpy(&value, bytes.data + pos, sizeof(int64_t));
        pos += sizeof(int64_t);
        std::memcpy(&count, bytes.data + pos, sizeof(int64_t));
        pos += sizeof(int64_t);
        state.counters.emplace_back(value, count);
    }
    EXPECT_EQ(bytes.size, pos);
    return state;
}

// Reads the single row of an approx_top_k(BIGINT) result as "item:count" strings, "NULL" standing for a NULL item.
std::vector<std::string> approx_top_k_bigint_result(const Column& result) {
    const auto& array = down_cast<const ArrayColumn&>(result);
    EXPECT_EQ(1, array.size());
    const auto [offset, size] = array.get_element_offset_size(0);
    const auto* fields = down_cast<const StructColumn*>(ColumnHelper::get_data_column(&array.elements()));
    std::vector<std::string> items;
    for (size_t i = offset; i < offset + size; ++i) {
        const Datum item = fields->fields()[0]->get(i);
        const Datum count = fields->fields()[1]->get(i);
        items.emplace_back((item.is_null() ? std::string("NULL") : std::to_string(item.get_int64())) + ":" +
                           std::to_string(count.get_int64()));
    }
    return items;
}

MutableColumnPtr create_approx_top_k_bigint_result_column() {
    const auto result_type = TypeDescriptor::create_array_type(TypeDescriptor::create_struct_type(
            {"item", "count"}, {TypeDescriptor(TYPE_BIGINT), TypeDescriptor(TYPE_BIGINT)}));
    return ColumnHelper::create_column(result_type, false);
}

// Value v (0..36) appears (v + 1) * 5 times, 3515 rows in all, shuffled. The 37 distinct values fit in the default
// 100 counters, so the sketch is exact and the top 5 are 36..32 with distinct counts.
std::vector<int64_t> gen_approx_top_k_input() {
    std::vector<int64_t> values;
    for (int64_t v = 0; v < 37; ++v) {
        values.insert(values.end(), (v + 1) * 5, v);
    }
    std::mt19937 rng(20261020);
    std::shuffle(values.begin(), values.end(), rng);
    return values;
}

} // namespace

// ApproxTopKState::reset() must leave exactly counter_num empty counters. It used to append counter_num more on every
// call and keep the old ones with their values and counts.
TEST_F(AggregateTest, test_approx_top_k_reset_drops_previous_counters) {
    {
        ApproxTopKState<TYPE_BIGINT> state;
        for (int round = 0; round < 8; ++round) {
            state.reset(5, 100);
            ASSERT_EQ(100, state.counters.size());
            ASSERT_EQ(0, state.unused_idx);
            ASSERT_EQ(0, state.null_counter.count);
            ASSERT_TRUE(state.table.empty());
            for (size_t i = 0; i < state.counters.size(); ++i) {
                ASSERT_EQ(i, state.counters[i]._index);
                ASSERT_EQ(0, state.counters[i].count);
            }
            // Fill every counter (and evict some) so that the next reset has something to drop.
            for (int64_t v = 0; v < 150; ++v) {
                state.process<false>(nullptr, v, v + 1, false);
            }
            state.process_null(3);
        }
    }

    // A state reset through the aggregate function must serialize as empty instead of carrying the counters it had
    // before the reset.
    const AggregateFunction* func = get_aggregate_function("approx_top_k", TYPE_BIGINT, TYPE_ARRAY, false);
    ASSERT_NE(nullptr, func);
    auto input = Int64Column::create();
    for (int64_t v : gen_approx_top_k_input()) {
        input->append(v);
    }
    auto state = ManagedAggrState::create(ctx, func);
    const Column* row_column = input.get();
    func->update_batch_single_state(ctx, input->size(), &row_column, state->state());
    func->reset(ctx, Columns{}, state->state());

    auto serialized = BinaryColumn::create();
    func->serialize_to_column(ctx, state->state(), serialized.get());
    const auto decoded = decode_approx_top_k_bigint_state(serialized->get_slice(0));
    ASSERT_EQ(0, decoded.null_count);
    ASSERT_TRUE(decoded.counters.empty());
}

// The streaming (pass-through) path turns every input row into its own one-row state. Each must hold exactly that row,
// and merging them all must give what aggregating the rows directly gives.
TEST_F(AggregateTest, test_approx_top_k_convert_to_serialize_format) {
    const AggregateFunction* func = get_aggregate_function("approx_top_k", TYPE_BIGINT, TYPE_ARRAY, false);
    ASSERT_NE(nullptr, func);

    const std::vector<int64_t> values = gen_approx_top_k_input();
    auto input = Int64Column::create();
    for (int64_t v : values) {
        input->append(v);
    }

    Columns src = {input};
    ColumnPtr serialized = BinaryColumn::create();
    func->convert_to_serialize_format(ctx, src, input->size(), &serialized);
    const auto* binary = down_cast<const BinaryColumn*>(serialized.get());
    ASSERT_EQ(values.size(), binary->size());
    for (size_t i = 0; i < values.size(); ++i) {
        const auto row = decode_approx_top_k_bigint_state(binary->get_slice(i));
        ASSERT_EQ(0, row.null_count) << "row " << i;
        ASSERT_EQ(1, row.counters.size()) << "row " << i;
        ASSERT_EQ(values[i], row.counters[0].first) << "row " << i;
        ASSERT_EQ(1, row.counters[0].second) << "row " << i;
    }

    auto merged = ManagedAggrState::create(ctx, func);
    for (size_t i = 0; i < binary->size(); ++i) {
        func->merge(ctx, binary, merged->state(), i);
    }
    auto updated = ManagedAggrState::create(ctx, func);
    const Column* row_column = input.get();
    func->update_batch_single_state(ctx, input->size(), &row_column, updated->state());

    auto merged_result = create_approx_top_k_bigint_result_column();
    func->finalize_to_column(ctx, merged->state(), merged_result.get());
    auto updated_result = create_approx_top_k_bigint_result_column();
    func->finalize_to_column(ctx, updated->state(), updated_result.get());

    const std::vector<std::string> expected = {"36:185", "35:180", "34:175", "33:170", "32:165"};
    ASSERT_EQ(expected, approx_top_k_bigint_result(*updated_result));
    ASSERT_EQ(expected, approx_top_k_bigint_result(*merged_result));
}

// Same as above with NULLs in the input.
TEST_F(AggregateTest, test_approx_top_k_convert_to_serialize_format_nullable) {
    auto data_column = Int64Column::create();
    auto null_column = NullColumn::create();
    std::vector<std::optional<int64_t>> rows;
    for (int64_t v : gen_approx_top_k_input()) {
        if (rows.size() % 7 == 6) {
            rows.emplace_back(std::nullopt);
            data_column->append_default();
            null_column->append(1);
        }
        rows.emplace_back(v);
        data_column->append(v);
        null_column->append(0);
    }
    auto input = NullableColumn::create(std::move(data_column), std::move(null_column));
    ASSERT_EQ(585, input->null_count());
    Columns src = {input};

    // The nullable wrapper passes the nullable column on to the nested function and masks the NULL rows of the
    // output with the null flags, but each row's state must still hold only that row. A NULL row's state used to
    // also carry the previous row's value, left in counters[0] by reset().
    {
        const AggregateFunction* nested = get_aggregate_function("approx_top_k", TYPE_BIGINT, TYPE_ARRAY, false);
        ASSERT_NE(nullptr, nested);
        ColumnPtr serialized = BinaryColumn::create();
        nested->convert_to_serialize_format(ctx, src, input->size(), &serialized);
        const auto* binary = down_cast<const BinaryColumn*>(serialized.get());
        ASSERT_EQ(rows.size(), binary->size());
        for (size_t i = 0; i < rows.size(); ++i) {
            const auto row = decode_approx_top_k_bigint_state(binary->get_slice(i));
            if (rows[i].has_value()) {
                ASSERT_EQ(0, row.null_count) << "row " << i;
                ASSERT_EQ(1, row.counters.size()) << "row " << i;
                ASSERT_EQ(*rows[i], row.counters[0].first) << "row " << i;
                ASSERT_EQ(1, row.counters[0].second) << "row " << i;
            } else {
                ASSERT_EQ(1, row.null_count) << "row " << i;
                ASSERT_TRUE(row.counters.empty()) << "row " << i;
            }
        }
    }

    // Through the nullable wrapper: merging the per-row states must give what aggregating the rows directly gives.
    const AggregateFunction* func = get_aggregate_function("approx_top_k", TYPE_BIGINT, TYPE_ARRAY, true);
    ASSERT_NE(nullptr, func);
    ColumnPtr serialized = ColumnHelper::create_column(TypeDescriptor(TYPE_VARBINARY), true);
    func->convert_to_serialize_format(ctx, src, input->size(), &serialized);
    ASSERT_EQ(rows.size(), serialized->size());
    for (size_t i = 0; i < rows.size(); ++i) {
        ASSERT_EQ(!rows[i].has_value(), serialized->is_null(i)) << "row " << i;
    }

    auto merged = ManagedAggrState::create(ctx, func);
    for (size_t i = 0; i < serialized->size(); ++i) {
        func->merge(ctx, serialized.get(), merged->state(), i);
    }
    auto updated = ManagedAggrState::create(ctx, func);
    const Column* row_column = input.get();
    func->update_batch_single_state(ctx, input->size(), &row_column, updated->state());

    auto merged_result = create_approx_top_k_bigint_result_column();
    func->finalize_to_column(ctx, merged->state(), merged_result.get());
    auto updated_result = create_approx_top_k_bigint_result_column();
    func->finalize_to_column(ctx, updated->state(), updated_result.get());

    const std::vector<std::string> expected = {"NULL:585", "36:185", "35:180", "34:175", "33:170"};
    ASSERT_EQ(expected, approx_top_k_bigint_result(*updated_result));
    ASSERT_EQ(expected, approx_top_k_bigint_result(*merged_result));
}

} // namespace starrocks
