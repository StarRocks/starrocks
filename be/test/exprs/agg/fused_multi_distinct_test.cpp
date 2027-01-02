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

#include <memory>
#include <new>
#include <optional>
#include <string>
#include <vector>

#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/aggregate_state_allocator.h"
#include "exprs/function_context.h"
#include "runtime/decimalv2_value.h"
#include "runtime/mem_pool.h"
#include "runtime/memory/counting_allocator.h"

namespace starrocks {
namespace {

// Evaluates fused_multi_distinct_count_sum_avg over four frames of |values|, which are [NULL, a, a, b, NULL], the way
// the analytor does it: reset, feed the frame, write the result to some rows of a column that is already resized.
template <typename T>
void check_frames(const TypeDescriptor& arg_type, const TypeDescriptor& sum_type, const TypeDescriptor& avg_type,
                  const std::vector<std::optional<T>>& values, const std::string& expected_sum,
                  const std::string& expected_avg) {
    ASSERT_EQ(5, values.size());
    TypeDescriptor result_type(TYPE_STRUCT);
    result_type.field_names = {"count", "sum", "avg"};
    result_type.children = {TypeDescriptor(TYPE_BIGINT), sum_type, avg_type};

    const auto* func = get_window_function("fused_multi_distinct_count_sum_avg", arg_type.type, TYPE_STRUCT, true);
    ASSERT_NE(nullptr, func);
    ASSERT_TRUE(func->is_result_non_nullable());

    CountingAllocatorWithHook allocator;
    SCOPED_THREAD_LOCAL_AGG_STATE_ALLOCATOR_SETTER(&allocator);
    MemPool pool;
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_context(nullptr, &pool, result_type, {arg_type}));
    auto* state = reinterpret_cast<AggDataPtr>(::operator new(func->size(), std::align_val_t(func->alignof_size())));
    func->create(ctx.get(), state);

    ColumnPtr input;
    {
        auto column = ColumnHelper::create_column(arg_type, true);
        for (const auto& value : values) {
            if (value.has_value()) {
                column->append_datum(Datum(*value));
            } else {
                column->append_nulls(1);
            }
        }
        input = std::move(column);
    }
    const Column* columns[] = {input.get()};
    auto result = ColumnHelper::create_column(result_type, !func->is_result_non_nullable());
    result->resize(5);

    auto evaluate = [&](int64_t frame_start, int64_t frame_end, size_t row_start, size_t row_end) {
        func->reset(ctx.get(), {input}, state);
        func->update_batch_single_state_with_frame(ctx.get(), state, columns, 0, 5, frame_start, frame_end);
        func->get_values(ctx.get(), state, result.get(), row_start, row_end);
    };
    evaluate(0, 1, 0, 1); // only NULLs
    evaluate(0, 4, 1, 3); // a, a, b
    evaluate(5, 5, 3, 4); // empty, after a frame with values
    evaluate(1, 3, 4, 5); // a, a

    func->destroy(ctx.get(), state);
    ::operator delete(state, std::align_val_t(func->alignof_size()));

    result->check_or_die();
    const auto* fields = down_cast<const StructColumn*>(result.get());
    const auto count = fields->field_column("count").value();
    const auto sum = fields->field_column("sum").value();
    const auto avg = fields->field_column("avg").value();
    EXPECT_EQ("[0, 2, 2, 0, 1]", count->debug_string());
    EXPECT_EQ(expected_sum, sum->debug_string());
    EXPECT_EQ(expected_avg, avg->debug_string());
    EXPECT_FALSE(count->has_null());
    EXPECT_TRUE(sum->has_null());
    EXPECT_TRUE(avg->has_null());
}

} // namespace

TEST(FusedMultiDistinctTest, FrameWithoutNonNullInput) {
    check_frames<int32_t>(TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_BIGINT), TypeDescriptor(TYPE_DOUBLE),
                          {std::nullopt, 5, 5, 7, std::nullopt}, "[NULL, 12, 12, NULL, 5]", "[NULL, 6, 6, NULL, 5]");
}

TEST(FusedMultiDistinctTest, DecimalV2) {
    const TypeDescriptor type = TypeDescriptor::create_decimalv2_type(10, 2);
    const DecimalV2Value a(std::string("1.5"));
    const DecimalV2Value b(std::string("2.5"));
    check_frames<DecimalV2Value>(type, type, type, {std::nullopt, a, a, b, std::nullopt}, "[NULL, 4, 4, NULL, 1.5]",
                                 "[NULL, 2, 2, NULL, 1.5]");
}

} // namespace starrocks
