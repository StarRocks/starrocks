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

#include <cstdlib>
#include <new>
#include <utility>
#include <vector>

#include "base/bit/bit_util.h"
#include "base/simd/simd.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/combinator/agg_state_combinator.h"
#ifdef __x86_64__
#include <immintrin.h>
#endif
#if defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_acle.h>
#include <arm_neon.h>
#endif

namespace starrocks {
struct AggStateIfState {};

class AggStateIf final : public AggStateCombinator<AggStateIfState, AggStateIf> {
public:
    AggStateIf(AggStateDesc agg_state_desc, const AggregateFunction* function)
            : AggStateCombinator(std::move(agg_state_desc), function) {
        DCHECK(_function != nullptr);
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        throw std::runtime_error("agg if doesn't implement update");
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        _function->merge(ctx, column, state, row_num);
    }

    void serialize_to_column([[maybe_unused]] FunctionContext* ctx, ConstAggDataPtr __restrict state,
                             Column* to) const override {
        _function->serialize_to_column(ctx, state, to);
    }

    // Streaming pre-aggregation turns each row into one intermediate state. A row the predicate rejects becomes the
    // state of an empty group, so that it adds nothing when the states are merged.
    void convert_to_serialize_format(FunctionContext* ctx, const Columns& srcs, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        std::vector<const Column*> column_ptrs(srcs.size());
        for (size_t i = 0; i < srcs.size(); ++i) {
            column_ptrs[i] = srcs[i].get();
        }
        Filter filter;
        build_predicate_filter(ctx, chunk_size, column_ptrs.data(), &filter);
        Columns args(srcs.begin(), srcs.begin() + ctx->get_num_args());
        if (SIMD::count_nonzero(filter) == 0) {
            _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
            return;
        }

        size_t align_size = _function->alignof_size();
        size_t state_size = BitUtil::round_up(_function->size(), align_size);
        auto empty_state = reinterpret_cast<AggDataPtr>(BitUtil::safe_aligned_alloc(align_size, state_size));
        if (empty_state == nullptr) {
            throw std::bad_alloc();
        }
        DeferOp free_state([&]() { std::free(empty_state); });
        _function->create(ctx, empty_state);
        DeferOp destroy_state([&]() { _function->destroy(ctx, empty_state); });
        MutableColumnPtr empty_column = dst->clone_empty();
        _function->serialize_to_column(ctx, empty_state, empty_column.get());

        MutableColumnPtr row_states = dst->clone_empty();
        _function->convert_to_serialize_format(ctx, args, chunk_size, row_states);
        for (size_t i = 0; i < chunk_size; ++i) {
            if (filter[i]) {
                dst->append(*empty_column, 0, 1);
            } else {
                dst->append(*row_states, i, 1);
            }
        }
    }

    void finalize_to_column(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                            Column* to) const override {
        _function->finalize_to_column(ctx, state, to);
    }

    // Rows the predicate rejects are skipped through update_batch_selectively, rather than by making an argument
    // NULL: max_by/min_by skip a row only when its ordering key is NULL, and array_agg keeps NULL elements.
    void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        Filter filter;
        build_predicate_filter(ctx, chunk_size, columns, &filter);
        _function->update_batch_selectively(ctx, chunk_size, state_offset, columns, states, filter);
    }

    void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        Filter predicate_filter;
        build_predicate_filter(ctx, chunk_size, columns, &predicate_filter);
        for (size_t i = 0; i < chunk_size; ++i) {
            predicate_filter[i] |= filter[i];
        }
        _function->update_batch_selectively(ctx, chunk_size, state_offset, columns, states, predicate_filter);
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        Filter filter;
        build_predicate_filter(ctx, chunk_size, columns, &filter);
        // Every row updates the one state. The copy drops __restrict, which a Buffer element can't bind to.
        AggDataPtr single_state = state;
        Buffer<AggDataPtr> states(chunk_size, single_state);
        _function->update_batch_selectively(ctx, chunk_size, 0, columns, states.data(), filter);
    }

    // filter[i] = 1 when row i's predicate (the last argument) is false or NULL, the convention of
    // update_batch_selectively, where filter[i] = 0 means the row is aggregated.
    void build_predicate_filter(FunctionContext* ctx, size_t chunk_size, const Column** columns, Filter* filter) const {
        size_t predicate_col_index = ctx->get_num_args();
        ColumnPtr predicate_column = ColumnHelper::unpack_and_duplicate_const_column(
                chunk_size, columns[predicate_col_index]->as_mutable_ptr());
        filter->resize(chunk_size);
        uint8_t* __restrict filter_data = filter->data();
        if (predicate_column->is_nullable()) {
            const auto* nullable_predicate_column = down_cast<const NullableColumn*>(predicate_column.get());
            const auto& predicate_nulls = nullable_predicate_column->immutable_null_column_data();
            const auto& predicate_data =
                    down_cast<const UInt8Column*>(nullable_predicate_column->data_column_raw_ptr())->immutable_data();
            for (size_t i = 0; i < chunk_size; ++i) {
                filter_data[i] = static_cast<uint8_t>(!predicate_data[i] || predicate_nulls[i]);
            }
        } else {
            const auto& predicate_data = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(predicate_column)->immutable_data();
            for (size_t i = 0; i < chunk_size; ++i) {
                filter_data[i] = static_cast<uint8_t>(!predicate_data[i]);
            }
        }
    }

    // merge‘s logic is same with _function
    void merge_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column* column,
                     AggDataPtr* states) const override {
        _function->merge_batch(ctx, chunk_size, state_offset, column, states);
    }

    void merge_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column* column,
                                 AggDataPtr* states, const Filter& filter) const override {
        _function->merge_batch_selectively(ctx, chunk_size, state_offset, column, states, filter);
    }

    void merge_batch_single_state(FunctionContext* ctx, AggDataPtr __restrict state, const Column* input, size_t start,
                                  size_t size) const override {
        _function->merge_batch_single_state(ctx, state, input, start, size);
    }

    std::string get_name() const override { return "agg_state_if"; }
};
} // namespace starrocks