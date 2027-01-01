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
#include <vector>

#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/aggregate_state_allocator.h"
#include "exprs/function_context.h"
#include "runtime/mem_pool.h"

namespace starrocks {
namespace {

ColumnPtr int_column(const std::vector<std::optional<int32_t>>& values) {
    auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_INT), true);
    for (const auto& value : values) {
        if (value.has_value()) {
            column->append_datum(Datum(*value));
        } else {
            column->append_nulls(1);
        }
    }
    return column;
}

} // namespace

// The frames are evaluated the way the analytor does it: reset, feed the frame, write the result to some rows of a
// column that is already resized.
TEST(FusedMultiDistinctTest, FrameWithoutNonNullInput) {
    TypeDescriptor result_type(TYPE_STRUCT);
    result_type.field_names = {"count", "sum", "avg"};
    result_type.children = {TypeDescriptor(TYPE_BIGINT), TypeDescriptor(TYPE_BIGINT), TypeDescriptor(TYPE_DOUBLE)};

    const auto* func = get_window_function("fused_multi_distinct_count_sum_avg", TYPE_INT, TYPE_STRUCT, true);
    ASSERT_NE(nullptr, func);
    ASSERT_TRUE(func->is_result_non_nullable());

    CountingAllocatorWithHook allocator;
    SCOPED_THREAD_LOCAL_AGG_STATE_ALLOCATOR_SETTER(&allocator);
    MemPool pool;
    std::unique_ptr<FunctionContext> ctx(
            FunctionContext::create_context(nullptr, &pool, result_type, {TypeDescriptor(TYPE_INT)}));
    auto* state = reinterpret_cast<AggDataPtr>(::operator new(func->size(), std::align_val_t(func->alignof_size())));
    func->create(ctx.get(), state);

    auto input = int_column({std::nullopt, 5, 5, 7, std::nullopt});
    const Column* columns[] = {input.get()};
    auto result = ColumnHelper::create_column(result_type, !func->is_result_non_nullable());
    result->resize(5);

    auto evaluate = [&](int64_t frame_start, int64_t frame_end, size_t row_start, size_t row_end) {
        func->reset(ctx.get(), {input}, state);
        func->update_batch_single_state_with_frame(ctx.get(), state, columns, 0, 5, frame_start, frame_end);
        func->get_values(ctx.get(), state, result.get(), row_start, row_end);
    };
    evaluate(0, 1, 0, 1); // only NULLs
    evaluate(0, 4, 1, 3); // 5, 5, 7
    evaluate(5, 5, 3, 4); // empty, after a frame with values
    evaluate(1, 3, 4, 5); // 5, 5

    func->destroy(ctx.get(), state);
    ::operator delete(state, std::align_val_t(func->alignof_size()));

    result->check_or_die();
    const auto* fields = down_cast<const StructColumn*>(result.get());
    const auto count = fields->field_column("count").value();
    const auto sum = fields->field_column("sum").value();
    const auto avg = fields->field_column("avg").value();
    EXPECT_EQ("[0, 2, 2, 0, 1]", count->debug_string());
    EXPECT_EQ("[NULL, 12, 12, NULL, 5]", sum->debug_string());
    EXPECT_EQ("[NULL, 6, 6, NULL, 5]", avg->debug_string());
    EXPECT_FALSE(count->has_null());
    EXPECT_TRUE(sum->has_null());
    EXPECT_TRUE(avg->has_null());
}

} // namespace starrocks
