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

#pragma once

#include <fmt/format.h>

#include <memory>
#include <string>
#include <utility>

#include "base/bit/bit_util.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "common/status.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/aggregate_state_allocator.h"
#include "exprs/function_context.h"
#include "types/agg_state_desc.h"

namespace starrocks {

static MemHookAllocator kDefaultAggStateMergeFunctionAllocator = MemHookAllocator{};

// A base class for all state combinators which is a scalar function.
class StateCombinator {
public:
    StateCombinator(AggStateDesc agg_state_desc, TypeDescriptor intermediate_type, std::vector<bool> arg_nullables)
            : _agg_state_desc(std::move(agg_state_desc)),
              _intermediate_type(std::move(intermediate_type)),
              _arg_nullables(std::move(arg_nullables)) {
        _function = get_aggregate_function(_agg_state_desc);
        VLOG_ROW << "StateCombinator constructor:" << _agg_state_desc.debug_string();
    }

    virtual ~StateCombinator() = default;

    // prepare the state combinator
    virtual Status prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
        if (_function == nullptr) {
            return Status::InternalError(fmt::format("State combinator fails to get the nested agg func: {}",
                                                     _agg_state_desc.debug_string()));
        }
        return Status::OK();
    }

    // close the state combinator
    virtual Status close(FunctionContext* context, FunctionContext::FunctionStateScope scope) { return Status::OK(); }

    // execute the state combinator
    virtual StatusOr<ColumnPtr> execute(FunctionContext* context, const Columns& columns) {
        return Status::InternalError("StateCombinator execute is not implemented");
    }

protected:
    // AlignedMemoryGuard is a helper class to allocate aligned memory.
    // It is used to allocate memory for aggregate state.
    class AlignedMemoryGuard {
    public:
        AlignedMemoryGuard(size_t alignment, size_t size) : _alignment(alignment), _size(size) {}

        ~AlignedMemoryGuard() noexcept {
            if (_ptr) {
                std::free(_ptr);
            }
        }
        Status allocate() {
            _ptr = reinterpret_cast<AggDataPtr>(BitUtil::safe_aligned_alloc(_alignment, _size));
            if (_ptr == nullptr) {
                return Status::MemoryAllocFailed("Failed to allocate aligned memory");
            }
            return Status::OK();
        }

        AggDataPtr get() const noexcept { return _ptr; }

        // Non-copyable, movable
        AlignedMemoryGuard(const AlignedMemoryGuard&) = delete;
        AlignedMemoryGuard& operator=(const AlignedMemoryGuard&) = delete;
        AlignedMemoryGuard(AlignedMemoryGuard&&) = default;
        AlignedMemoryGuard& operator=(AlignedMemoryGuard&&) = default;

    private:
        AggDataPtr _ptr{nullptr};
        size_t _alignment;
        size_t _size;
    };

protected:
    // convert the column to the nullable column if the arg is nullable and the column is not nullable
    StatusOr<ColumnPtr> _convert_to_nullable_column(const ColumnPtr& column, bool arg_nullable,
                                                    bool is_unpack_column) const {
        // For constant columns, if we don't need to unpack, return directly to keep efficiency
        // e.g.: StateFunction with constant parameters like [0.2,0.5,0.75]
        if (!is_unpack_column && column->is_constant()) {
            return column;
        }

        auto unpack_column =
                is_unpack_column ? ColumnHelper::unpack_and_duplicate_const_column(column->size(), column) : column;
        if (!arg_nullable && unpack_column->is_nullable()) {
            return Status::InternalError(
                    "AggStateBaseFunction input column is nullable but agg function is not nullable");
        }
        if (arg_nullable && !unpack_column->is_nullable()) {
            return ColumnHelper::cast_to_nullable_column(std::move(unpack_column));
        }
        return unpack_column;
    }

protected:
    const AggStateDesc _agg_state_desc;
    const TypeDescriptor _intermediate_type;
    const std::vector<bool> _arg_nullables;
    const AggregateFunction* _function;
};
using StateCombinatorPtr = std::shared_ptr<starrocks::StateCombinator>;

} // namespace starrocks
