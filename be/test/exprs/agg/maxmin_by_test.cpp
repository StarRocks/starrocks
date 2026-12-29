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
#include <string>
#include <utility>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "exprs/function_context.h"

namespace starrocks {

class MaxMinByTest : public testing::Test {
protected:
    static constexpr size_t kRows = 2000;
};

// The winning row is not row 0, so reading a constant value column at the winning row number is out of bounds.
TEST_F(MaxMinByTest, constant_value_result) {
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
            std::unique_ptr<FunctionContext> ctx(
                    FunctionContext::create_test_context({value_type, key_type}, value_type));
            std::vector<const Column*> columns{value.get(), key.get()};

            auto by_row = ManagedAggrState::create(ctx.get(), func);
            for (size_t i = 0; i < kRows; ++i) {
                func->update(ctx.get(), columns.data(), by_row->state(), i);
            }
            auto batch = ManagedAggrState::create(ctx.get(), func);
            func->update_batch_single_state(ctx.get(), kRows, columns.data(), batch->state());

            for (AggDataPtr state : {by_row->state(), batch->state()}) {
                auto result = ColumnHelper::create_column(value_type, true);
                func->finalize_to_column(ctx.get(), state, result.get());
                ASSERT_EQ(1, result->size());
                ASSERT_FALSE(result->is_null(0));
                ASSERT_EQ(42, result->get(0).get_int64());
            }
        }
    }
}

} // namespace starrocks
