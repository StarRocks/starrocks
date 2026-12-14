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

#include "base/hash/hash_util.hpp"
#include "column/binary_column.h"
#include "column/nullable_column.h"
#include "column/object_column.h"
#include "column/vectorized_fwd.h"
#include "common/compiler_util.h"
#include "exprs/agg/aggregate.h"
#include "exprs/function_context.h"
#include "gutil/casts.h"
#include "types/constexpr.h"
#include "types/hll.h"

namespace starrocks {

/**
 * hll_sketch_agg(VARCHAR) -> HLL
 *
 * Computes hll_union(hll_hash(x)) without building one HyperLogLog object per input row: each value is hashed
 * exactly as hll_hash() hashes it and added to the group's HyperLogLog in place, the way ndv() does. The state,
 * the intermediate (TYPE_HLL) and the result are the same HyperLogLog, byte for byte, as hll_union(hll_hash(x)):
 *  - hash: HashUtil::murmur_hash64A(data, size, MURMUR_SEED), no zero-hash skip (hll_hash has none);
 *  - promotion: hll_union merges one single-value HLL per row, so the explicit set turns into registers only when
 *    it would exceed HLL_EXPLICLIT_INT64_NUM distinct values. HyperLogLog::update() does the same (a value already
 *    in a full explicit set changes nothing), so update() leaves the state exactly as that merge would;
 *  - NULL: hll_hash(NULL) is an empty HLL and hll_hash never returns NULL, so a NULL row adds nothing, but its
 *    group still gets a non-NULL HLL. The function is registered with add_aggregate_mapping_notnull and handles
 *    nullable input, intermediate and output columns itself; it never emits NULL, like hll_union over the
 *    (non-nullable) hll_hash column. An empty input without GROUP BY still gives NULL through the aggregator's
 *    zero-row rule, as for hll_union.
 *
 * RETURN_TYPE: TYPE_HLL
 * ARGS_TYPE: TYPE_VARCHAR
 * SERIALIZED_TYPE: TYPE_HLL
 */
class HllSketchAggAggregateFunction final
        : public AggregateFunctionBatchHelper<HyperLogLog, HllSketchAggAggregateFunction> {
public:
    static ALWAYS_INLINE uint64_t hash_value(const Slice& s) {
        // must stay identical to HyperloglogFunctions::hll_hash
        return HashUtil::murmur_hash64A(s.data, s.size, HashUtil::MURMUR_SEED);
    }

    ALWAYS_INLINE void update_state(FunctionContext* ctx, AggDataPtr __restrict state, const Slice& s) const {
        HyperLogLog& hll = this->data(state);
        int64_t prev_memory = hll.mem_usage();
        hll.update(hash_value(s));
        ctx->add_mem_usage(hll.mem_usage() - prev_memory);
    }

    // Splits an input column into its binary data column and its null flags (nullptr when there is no NULL).
    static ALWAYS_INLINE const BinaryColumn* unpack_input(const Column* column, const uint8_t** nulls) {
        *nulls = nullptr;
        if (column->is_nullable()) {
            const auto* nullable = down_cast<const NullableColumn*>(column);
            if (nullable->has_null()) {
                *nulls = nullable->immutable_null_column_data().data();
            }
            column = &nullable->data_column_ref();
        }
        return down_cast<const BinaryColumn*>(column);
    }

    static void append_result(Column* to, HyperLogLog&& hll) {
        if (to->is_nullable()) {
            auto* nullable = down_cast<NullableColumn*>(to);
            down_cast<HyperLogLogColumn*>(nullable->data_column_raw_ptr())->append(std::move(hll));
            nullable->null_column_data().push_back(0);
        } else {
            DCHECK(to->is_object());
            down_cast<HyperLogLogColumn*>(to)->append(std::move(hll));
        }
    }

    bool support_nullable_immediate_input() const override { return true; }

    void reset(FunctionContext* ctx, const Columns& args, AggDataPtr state) const override {
        ctx->add_mem_usage(-this->data(state).mem_usage());
        this->data(state).clear();
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        const uint8_t* nulls;
        const BinaryColumn* column = unpack_input(columns[0], &nulls);
        if (nulls != nullptr && nulls[row_num]) {
            return;
        }
        update_state(ctx, state, column->get_slice(row_num));
    }

    void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        const uint8_t* nulls;
        const BinaryColumn* column = unpack_input(columns[0], &nulls);
        if (nulls == nullptr) {
            for (size_t i = 0; i < chunk_size; ++i) {
                update_state(ctx, states[i] + state_offset, column->get_slice(i));
            }
        } else {
            for (size_t i = 0; i < chunk_size; ++i) {
                if (!nulls[i]) {
                    update_state(ctx, states[i] + state_offset, column->get_slice(i));
                }
            }
        }
    }

    void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        const uint8_t* nulls;
        const BinaryColumn* column = unpack_input(columns[0], &nulls);
        for (size_t i = 0; i < chunk_size; ++i) {
            if (filter[i] == 0 && (nulls == nullptr || !nulls[i])) {
                update_state(ctx, states[i] + state_offset, column->get_slice(i));
            }
        }
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        const uint8_t* nulls;
        const BinaryColumn* column = unpack_input(columns[0], &nulls);
        for (size_t i = 0; i < chunk_size; ++i) {
            if (nulls == nullptr || !nulls[i]) {
                update_state(ctx, state, column->get_slice(i));
            }
        }
    }

    void update_batch_single_state_with_frame(FunctionContext* ctx, AggDataPtr __restrict state, const Column** columns,
                                              int64_t peer_group_start, int64_t peer_group_end, int64_t frame_start,
                                              int64_t frame_end) const override {
        const uint8_t* nulls;
        const BinaryColumn* column = unpack_input(columns[0], &nulls);
        for (int64_t i = frame_start; i < frame_end; ++i) {
            if (nulls == nullptr || !nulls[i]) {
                update_state(ctx, state, column->get_slice(i));
            }
        }
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        if (column->is_nullable()) {
            const auto* nullable = down_cast<const NullableColumn*>(column);
            if (nullable->is_null(row_num)) {
                return;
            }
            column = &nullable->data_column_ref();
        }
        DCHECK(column->is_object());
        const auto* hll_column = down_cast<const HyperLogLogColumn*>(column);
        HyperLogLog& hll = this->data(state);
        int64_t prev_memory = hll.mem_usage();
        hll.merge(*hll_column->get_object(row_num));
        ctx->add_mem_usage(hll.mem_usage() - prev_memory);
    }

    void get_values(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* dst, size_t start,
                    size_t end) const override {
        // not registered as a window function; kept like hll_union's
        DCHECK_GT(end, start);
        DCHECK(dst->is_object());
        auto* column = down_cast<HyperLogLogColumn*>(dst);
        for (size_t i = start; i < end; ++i) {
            column->append(&this->data(state));
        }
    }

    void serialize_to_column(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                             Column* to) const override {
        append_result(to, std::move(const_cast<HyperLogLog&>(this->data(state))));
    }

    // Streaming pre-aggregation pass-through: one HLL per row, as hll_hash builds it (hll_union passes the hll_hash
    // column through unchanged here).
    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        const uint8_t* nulls;
        const BinaryColumn* column = unpack_input(src[0].get(), &nulls);
        NullableColumn* nullable_dst = nullptr;
        HyperLogLogColumn* hll_dst;
        if (dst->is_nullable()) {
            nullable_dst = down_cast<NullableColumn*>(dst.get());
            hll_dst = down_cast<HyperLogLogColumn*>(nullable_dst->data_column_raw_ptr());
        } else {
            hll_dst = down_cast<HyperLogLogColumn*>(dst.get());
        }
        hll_dst->reserve(hll_dst->size() + chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            HyperLogLog hll;
            if (nulls == nullptr || !nulls[i]) {
                hll.update(hash_value(column->get_slice(i)));
            }
            hll_dst->append(std::move(hll));
        }
        if (nullable_dst != nullptr) {
            nullable_dst->null_column_data().resize(nullable_dst->null_column_data().size() + chunk_size, 0);
        }
    }

    void finalize_to_column(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                            Column* to) const override {
        append_result(to, std::move(const_cast<HyperLogLog&>(this->data(state))));
    }

    std::string get_name() const override { return "hll_sketch_agg"; }
};

} // namespace starrocks
