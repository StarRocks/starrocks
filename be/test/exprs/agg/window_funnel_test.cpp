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
#include <utility>
#include <vector>

#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "exprs/function_context.h"
#include "testutil/type_test_helper.h"

namespace starrocks {

// Returns window_funnel(window, time, mode, events) over `rows` of (time, events that hold). The result must not depend on
// the aggregation path: update only, or convert_to_serialize_format (streaming pre-aggregation) plus merge.
static int32_t run_window_funnel(int64_t window, int32_t mode,
                                 const std::vector<std::pair<int64_t, std::vector<uint8_t>>>& rows) {
    std::unique_ptr<FunctionContext> local_ctx(FunctionContext::create_test_context(
            {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC, TYPE_INT_DESC, TYPE_ARRAY_BOOLEAN_DESC}, TYPE_INT_DESC));
    const AggregateFunction* func = get_aggregate_function("window_funnel", TYPE_BIGINT, TYPE_INT, false);

    const size_t num_rows = rows.size();
    auto timestamps = Int64Column::create();
    MutableColumnPtr events = ColumnHelper::create_column(TYPE_ARRAY_BOOLEAN_DESC, false);
    for (const auto& [timestamp, conds] : rows) {
        timestamps->append(timestamp);
        DatumArray row;
        for (uint8_t cond : conds) {
            row.emplace_back(cond);
        }
        events->append_datum(row);
    }
    ColumnPtr window_column = ColumnHelper::create_const_column<TYPE_BIGINT>(window, num_rows);
    ColumnPtr mode_column = ColumnHelper::create_const_column<TYPE_INT>(mode, num_rows);
    Columns src = {window_column, std::move(timestamps), mode_column, std::move(events)};
    local_ctx->set_constant_columns({window_column, nullptr, mode_column, nullptr});

    auto result = Int32Column::create();
    std::vector<const Column*> raw_columns = {src[0].get(), src[1].get(), src[2].get(), src[3].get()};
    auto update_state = ManagedAggrState::create(local_ctx.get(), func);
    for (size_t i = 0; i < num_rows; ++i) {
        func->update(local_ctx.get(), raw_columns.data(), update_state->state(), i);
    }
    func->finalize_to_column(local_ctx.get(), update_state->state(), result.get());

    MutableColumnPtr serde_column = ColumnHelper::create_column(TYPE_ARRAY_BIGINT_DESC, false);
    func->convert_to_serialize_format(local_ctx.get(), src, num_rows, serde_column);
    auto merge_state = ManagedAggrState::create(local_ctx.get(), func);
    for (size_t i = 0; i < num_rows; ++i) {
        func->merge(local_ctx.get(), serde_column.get(), merge_state->state(), i);
    }
    func->finalize_to_column(local_ctx.get(), merge_state->state(), result.get());

    EXPECT_EQ(result->get_data()[0], result->get_data()[1]);
    return result->get_data()[0];
}

// INCREASE mode (4) needs strictly increasing timestamps along the chain. An event of a row must not hide an earlier
// one from the next event of the same timestamp.
TEST(WindowFunnelTest, increase_same_timestamp) {
    // [A, A]: every row holds both events.
    EXPECT_EQ(1, run_window_funnel(1000, 4, {{0, {1, 1}}}));
    EXPECT_EQ(2, run_window_funnel(1000, 4, {{0, {1, 1}}, {100, {1, 1}}}));
    EXPECT_EQ(2, run_window_funnel(1000, 4, {{100, {1, 1}}, {0, {1, 1}}}));
    EXPECT_EQ(1, run_window_funnel(50, 4, {{0, {1, 1}}, {100, {1, 1}}}));
    // [A, B, B]
    EXPECT_EQ(2, run_window_funnel(1000, 4, {{0, {1, 0, 0}}, {100, {0, 1, 1}}}));
    EXPECT_EQ(3, run_window_funnel(1000, 4, {{0, {1, 0, 0}}, {100, {0, 1, 1}}, {200, {0, 1, 1}}}));
    // [A, B, A]
    EXPECT_EQ(3, run_window_funnel(1000, 4, {{0, {1, 0, 1}}, {100, {0, 1, 0}}, {200, {1, 0, 1}}}));
    // [A, B] with different rows at one timestamp: A@0 -> B@100 is a chain although there is A@100 too.
    EXPECT_EQ(1, run_window_funnel(1000, 4, {{100, {1, 0}}, {100, {0, 1}}}));
    EXPECT_EQ(2, run_window_funnel(1000, 4, {{0, {1, 0}}, {100, {1, 0}}, {100, {0, 1}}}));
    // The default mode lets one timestamp advance several events.
    EXPECT_EQ(2, run_window_funnel(1000, 0, {{0, {1, 1}}}));
    EXPECT_EQ(3, run_window_funnel(1000, 0, {{0, {1, 0, 0}}, {100, {0, 1, 1}}}));
}

} // namespace starrocks
