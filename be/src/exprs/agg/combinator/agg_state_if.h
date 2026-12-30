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
#include <cstring>
#include <new>
#include <utility>
#include <vector>

#include "base/bit/bit_util.h"
#include "base/simd/simd.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/combinator/agg_state_combinator.h"
#include "exprs/agg/helpers/null_mask.h"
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
        const size_t num_args = ctx->get_num_args();
        Columns args(srcs.begin(), srcs.begin() + num_args);
        auto rejected_rows = build_rejected_rows(chunk_size, srcs[num_args].get());
        // A row skipped for a NULL argument turns into a NULL intermediate, the state of an empty group.
        if (_skips_null_rows && dst->is_nullable()) {
            args[0] = agg_helpers::add_nulls(chunk_size, args[0].get(), std::move(rejected_rows));
            _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
            return;
        }
        const Filter& filter = rejected_rows->get_data();
        if (SIMD::count_nonzero(filter) == 0) {
            _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
            return;
        }
        if (_function->convert_to_serialize_format_skipping(ctx, args, chunk_size, filter, dst)) {
            return;
        }

        // Serialize every row, then pick each row's own state or the empty one (appended after the rows).
        MutableColumnPtr row_states = dst->clone_empty();
        _function->convert_to_serialize_format(ctx, args, chunk_size, row_states);
        DCHECK_EQ(chunk_size, row_states->size());
        row_states->append(*serialize_empty_state(ctx, *dst), 0, 1);
        std::vector<uint32_t> indexes(chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            indexes[i] = filter[i] ? static_cast<uint32_t>(chunk_size) : static_cast<uint32_t>(i);
        }
        dst->append_selective(*row_states, indexes.data(), 0, static_cast<uint32_t>(chunk_size));
    }

    void finalize_to_column(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                            Column* to) const override {
        _function->finalize_to_column(ctx, state, to);
    }

    // A nested aggregate that skips every row with a NULL first argument (sum, max, avg, ...) drops a rejected row
    // when that argument is NULL there, which keeps its batch interfaces. Any other one (max_by keeps a row whose
    // value is NULL, array_agg keeps NULL elements) gets the rejected rows as an update_batch_selectively filter.
    void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        auto rejected_rows = build_rejected_rows(chunk_size, columns[ctx->get_num_args()]);
        if (_skips_null_rows) {
            MaskedArguments masked(ctx, chunk_size, columns, std::move(rejected_rows));
            _function->update_batch(ctx, chunk_size, state_offset, masked.columns(), states);
            return;
        }
        const Filter& filter = rejected_rows->get_data();
        const size_t rejected = SIMD::count_nonzero(filter);
        if (rejected == chunk_size) {
            return;
        }
        if (rejected == 0) {
            _function->update_batch(ctx, chunk_size, state_offset, columns, states);
        } else {
            _function->update_batch_selectively(ctx, chunk_size, state_offset, columns, states, filter);
        }
    }

    void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        auto rejected_rows = build_rejected_rows(chunk_size, columns[ctx->get_num_args()]);
        if (_skips_null_rows) {
            MaskedArguments masked(ctx, chunk_size, columns, std::move(rejected_rows));
            _function->update_batch_selectively(ctx, chunk_size, state_offset, masked.columns(), states, filter);
            return;
        }
        Filter& skipped = rejected_rows->get_data();
        ColumnHelper::or_two_filters(chunk_size, skipped.data(), filter.data());
        if (SIMD::count_zero(skipped) != 0) {
            _function->update_batch_selectively(ctx, chunk_size, state_offset, columns, states, skipped);
        }
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        auto rejected_rows = build_rejected_rows(chunk_size, columns[ctx->get_num_args()]);
        if (_skips_null_rows) {
            MaskedArguments masked(ctx, chunk_size, columns, std::move(rejected_rows));
            _function->update_batch_single_state(ctx, chunk_size, masked.columns(), state);
            return;
        }
        const Filter& filter = rejected_rows->get_data();
        const size_t rejected = SIMD::count_nonzero(filter);
        if (rejected == chunk_size) {
            return;
        }
        if (rejected == 0) {
            _function->update_batch_single_state(ctx, chunk_size, columns, state);
        } else {
            // Every row updates the one state. The copy drops __restrict, which a Buffer element can't bind to.
            AggDataPtr single_state = state;
            Buffer<AggDataPtr> states(chunk_size, single_state);
            _function->update_batch_selectively(ctx, chunk_size, 0, columns, states.data(), filter);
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

private:
    // Flags the rows whose predicate is false or NULL with 1 (the update_batch_selectively convention, where 0 means
    // the row is aggregated), in a null column, ready to become an argument's.
    static NullColumn::MutablePtr build_rejected_rows(size_t chunk_size, const Column* predicate) {
        NullColumn::MutablePtr rejected_rows = NullColumn::create(chunk_size);
        uint8_t* __restrict flags = rejected_rows->get_data().data();
        if (predicate->only_null()) {
            // A literal NULL predicate may carry a data column of another type: don't read it.
            memset(flags, 1, chunk_size);
            return rejected_rows;
        }
        ColumnPtr predicate_column = agg_helpers::unpack_const(chunk_size, predicate);
        if (predicate_column->is_nullable()) {
            const auto* nullable_predicate_column = down_cast<const NullableColumn*>(predicate_column.get());
            const uint8_t* predicate_nulls = nullable_predicate_column->immutable_null_column_data().data();
            const uint8_t* predicate_data =
                    ColumnHelper::get_cpp_data<TYPE_BOOLEAN>(nullable_predicate_column->data_column());
            for (size_t i = 0; i < chunk_size; ++i) {
                flags[i] = static_cast<uint8_t>(!predicate_data[i] | predicate_nulls[i]);
            }
        } else {
            const uint8_t* predicate_data = ColumnHelper::get_cpp_data<TYPE_BOOLEAN>(predicate_column);
            for (size_t i = 0; i < chunk_size; ++i) {
                flags[i] = static_cast<uint8_t>(!predicate_data[i]);
            }
        }
        return rejected_rows;
    }

    // The arguments with the first one NULL in the rejected rows as well.
    class MaskedArguments {
    public:
        MaskedArguments(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                        NullColumn::MutablePtr rejected_rows)
                : _columns(columns, columns + ctx->get_num_args()) {
            _masked_first = agg_helpers::add_nulls(chunk_size, columns[0], std::move(rejected_rows));
            _columns[0] = _masked_first.get();
        }

        const Column** columns() { return _columns.data(); }

    private:
        std::vector<const Column*> _columns;
        ColumnPtr _masked_first;
    };

    MutableColumnPtr serialize_empty_state(FunctionContext* ctx, const Column& like) const {
        const size_t align_size = _function->alignof_size();
        const size_t state_size = BitUtil::round_up(_function->size(), align_size);
        auto empty_state = reinterpret_cast<AggDataPtr>(BitUtil::safe_aligned_alloc(align_size, state_size));
        if (empty_state == nullptr) {
            throw std::bad_alloc();
        }
        DeferOp free_state([&]() { std::free(empty_state); });
        _function->create(ctx, empty_state);
        DeferOp destroy_state([&]() { _function->destroy(ctx, empty_state); });
        MutableColumnPtr empty_column = like.clone_empty();
        _function->serialize_to_column(ctx, empty_state, empty_column.get());
        return empty_column;
    }

    const bool _skips_null_rows = _function->skips_rows_with_null_first_argument();
};
} // namespace starrocks
