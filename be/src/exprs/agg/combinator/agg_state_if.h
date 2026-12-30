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

#include <cstring>
#include <utility>
#include <vector>

#include "base/simd/simd.h"
#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/struct_column.h"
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

class AggStateIf : public AggStateCombinator<AggStateIfState, AggStateIf> {
public:
    AggStateIf(AggStateDesc agg_state_desc, const AggregateFunction* function)
            : AggStateCombinator(std::move(agg_state_desc), function) {
        DCHECK(_function != nullptr);
    }

    // The _if combinator of `function`: the plain one, or the one that knows the empty-group intermediate of a
    // function whose merge doesn't skip NULL intermediates.
    static AggStateIf* make(AggStateDesc agg_state_desc, const AggregateFunction* function);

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
        convert_with_rejected_rows(ctx, args, chunk_size, build_rejected_rows(chunk_size, srcs[num_args].get()), dst);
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

protected:
    // A rejected row becomes a NULL intermediate, which the merge of most functions skips. If the nested function
    // turns a row whose argument at _masked_argument is NULL into one, that argument is made NULL in the rejected
    // rows, which saves serializing them. Else the rows are serialized, then the rejected ones made NULL.
    virtual void convert_with_rejected_rows(FunctionContext* ctx, Columns& args, size_t chunk_size,
                                            NullColumn::MutablePtr rejected_rows, MutableColumnPtr& dst) const {
        if (_masked_argument >= 0 && dst->is_nullable()) {
            args[_masked_argument] =
                    agg_helpers::add_nulls(chunk_size, args[_masked_argument].get(), std::move(rejected_rows));
            _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
            return;
        }
        _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
        if (!dst->is_nullable()) {
            const size_t num_rows = dst->size();
            dst = NullableColumn::create(std::move(dst), NullColumn::create(num_rows, 0));
        }
        auto* nullable_dst = down_cast<NullableColumn*>(dst.get());
        auto& nulls = nullable_dst->null_column_data();
        DCHECK_GE(nulls.size(), chunk_size);
        uint8_t* __restrict tail = nulls.data() + nulls.size() - chunk_size;
        const uint8_t* __restrict rejected = rejected_rows->get_data().data();
        for (size_t i = 0; i < chunk_size; ++i) {
            tail[i] |= rejected[i];
        }
        nullable_dst->update_has_null();
    }

private:
    // The nullable wrapper of a function that skips NULL rows makes such a row a NULL intermediate, and max_by/min_by
    // do so for a row whose key (the second argument) is NULL.
    int masked_argument() const {
        if (_skips_null_rows) {
            return 0;
        }
        return _function->get_name() == "maxmin_by" ? 1 : -1;
    }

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

    const bool _skips_null_rows = _function->skips_rows_with_null_first_argument();
    const int _masked_argument = masked_argument();
};

// count merges the intermediate counts whatever their NULL flags: a rejected row counts 0.
class AggStateIfCount final : public AggStateIf {
public:
    using AggStateIf::AggStateIf;

protected:
    void convert_with_rejected_rows(FunctionContext* ctx, Columns& args, size_t chunk_size,
                                    NullColumn::MutablePtr rejected_rows, MutableColumnPtr& dst) const override {
        _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
        auto& counts = down_cast<Int64Column*>(ColumnHelper::get_data_column(dst.get()))->get_data();
        int64_t* __restrict tail = counts.data() + counts.size() - chunk_size;
        const uint8_t* __restrict rejected = rejected_rows->get_data().data();
        for (size_t i = 0; i < chunk_size; ++i) {
            tail[i] = rejected[i] ? 0 : tail[i];
        }
    }
};

// array_agg (v2) merges the arrays of a row whatever its NULL flag: a rejected row gets empty arrays.
class AggStateIfArrayAgg final : public AggStateIf {
public:
    using AggStateIf::AggStateIf;

protected:
    void convert_with_rejected_rows(FunctionContext* ctx, Columns& args, size_t chunk_size,
                                    NullColumn::MutablePtr rejected_rows, MutableColumnPtr& dst) const override {
        const auto& rejected = rejected_rows->get_data();
        if (SIMD::count_nonzero(rejected) == 0) {
            _function->convert_to_serialize_format(ctx, args, chunk_size, dst);
            return;
        }
        std::vector<uint32_t> kept;
        kept.reserve(chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            if (!rejected[i]) {
                kept.push_back(static_cast<uint32_t>(i));
            }
        }
        const auto num_kept = static_cast<uint32_t>(kept.size());

        // One array per argument, as ArrayAggAggregateFunctionV2::convert_to_serialize_format() builds them.
        auto* struct_column = down_cast<StructColumn*>(ColumnHelper::get_data_column(dst.get()));
        DCHECK_EQ(args.size(), struct_column->fields_size());
        if (dst->is_nullable()) {
            auto& nulls = down_cast<NullableColumn*>(dst.get())->null_column_data();
            nulls.resize(nulls.size() + chunk_size, 0);
        }
        for (size_t j = 0; j < struct_column->fields_size(); ++j) {
            auto* field_column = struct_column->field_column_raw_ptr(j);
            auto* array_column = down_cast<ArrayColumn*>(ColumnHelper::get_data_column(field_column));
            if (field_column->is_nullable()) {
                auto& nulls = down_cast<NullableColumn*>(field_column)->null_column_data();
                nulls.resize(nulls.size() + chunk_size, 0);
            }
            auto* element_column = array_column->elements_column_raw_ptr();
            const Column* arg = args[j].get();
            if (arg->only_null()) {
                element_column->append_nulls(num_kept);
            } else if (arg->is_constant()) {
                element_column->append_value_multiple_times(*down_cast<const ConstColumn*>(arg)->data_column(), 0,
                                                            num_kept);
            } else {
                element_column->append_selective(*arg, kept.data(), 0, num_kept);
            }
            auto& offsets = array_column->offsets_column_raw_ptr()->get_data();
            const size_t base = offsets.size();
            offsets.resize(base + chunk_size);
            auto offset = offsets[base - 1];
            for (size_t i = 0; i < chunk_size; ++i) {
                offset += !rejected[i];
                offsets[base + i] = offset;
            }
        }
    }
};

inline AggStateIf* AggStateIf::make(AggStateDesc agg_state_desc, const AggregateFunction* function) {
    const std::string name = function->get_name();
    if (name == "count" || name == "count_nullable") {
        return new AggStateIfCount(std::move(agg_state_desc), function);
    }
    if (name == "array_agg2") {
        return new AggStateIfArrayAgg(std::move(agg_state_desc), function);
    }
    return new AggStateIf(std::move(agg_state_desc), function);
}
} // namespace starrocks
