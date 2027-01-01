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

#include <type_traits>

#include "base/simd/simd.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "runtime/current_thread.h"

namespace starrocks {
class FunctionContext;
}

namespace starrocks {

#define EXCEPTION_SAFE_FUNC_CALL(func) \
    if (is_exception_safe()) {         \
        return func;                   \
    } else {                           \
        SCOPED_SET_CATCHED(false);     \
        return func;                   \
    }

/**
 * For each aggregate function, it may use different agg state kind for Incremental MV:
 *  - RESULT                : Use result table data as AggStateData, eg sum/count
 *  - INTERMEDIATE          : Use intermediate table data as AggStateData which is a common state
 *                              for Accumulate mode just as agg_data in OLAP mode.
 *  - DETAIL_RESULT         : Use detail table data as AggStateData to retract in retract mode and
 *                              use result table data as intermediate result.
 *  - DETAIL_INTERMEDIATE   : Use detail table data as AggStateData to retract in retract mode and
 *                              use intermediate table data as intermediate result.
 *
 *  Optimizer will decide which kind of agg state data is used for each agg function in different retract mode.
 */
enum AggStateTableKind { RESULT = 0, INTERMEDIATE = 1, DETAIL_RESULT = 2, DETAIL_INTERMEDIATE = 3, UNSUPPORTED = 4 };

using AggDataPtr = uint8_t*;
using ConstAggDataPtr = const uint8_t*;

// Dispatch helpers for the *_batch_selectively paths: pick between the plain
// scalar branch loop and the SIMD find_zero (memchr) skip loop based on a
// density probe of the filter. Filter semantics: 0 = selected, 1 = skipped.
namespace agg_selective {

// Sample four 64-byte windows spread across the filter instead of one
// contiguous prefix: filters produced over sorted/clustered keys come in
// runs, and a prefix-only probe misreads a chunk that opens with a skipped
// run (measured 31x slower than the scalar loop at 4096 rows when the rest
// of the chunk is densely selected; see bench/agg_simd_bench.cpp).
//
// `sparse_divisor` is the inverse kept-row ratio below which the skip loop
// beats the branch loop. The crossover is a property of the call-site loop
// shape, so callers pass their own: ~1/32 for the flat loops in this header,
// ~1/8 for the 32-byte-window walk in nullable_aggregate.h.
inline bool probe_filter_sparse(const uint8_t* filter, size_t n, size_t sparse_divisor) {
    constexpr size_t kProbeWindow = 64;
    constexpr size_t kProbeWindows = 4;
    if (n <= kProbeWindows * kProbeWindow) {
        return SIMD::count_zero(filter, n) <= n / sparse_divisor;
    }
    const size_t starts[kProbeWindows] = {0, n / 3, 2 * n / 3, n - kProbeWindow};
    size_t zeros = 0;
    for (size_t start : starts) {
        zeros += SIMD::count_zero(filter + start, kProbeWindow);
    }
    return zeros <= (kProbeWindows * kProbeWindow) / sparse_divisor;
}

// Invoke fn(i) for every i in [0, chunk_size) with filter[i] == 0.
// The skip loop counts the rows it keeps and falls back to the branch loop
// once it exceeds the sparse budget the probe promised, so a filter clustered
// enough to fool all four probe windows costs ~2x the branch loop instead of
// 31x. The bookkeeping is free: it only runs inside the sparse loop, whose
// kept-row count is bounded by the budget.
template <typename UpdateRow>
inline void for_each_selected(const Filter& filter, size_t chunk_size, UpdateRow&& fn) {
    constexpr size_t kSparseDivisor = 32;
    if (!probe_filter_sparse(filter.data(), chunk_size, kSparseDivisor)) {
        for (size_t i = 0; i < chunk_size; ++i) {
            if (filter[i] == 0) {
                fn(i);
            }
        }
        return;
    }
    // The +16 slack absorbs probe sampling noise on legitimately-sparse
    // filters sitting right at the threshold.
    const size_t budget = chunk_size / kSparseDivisor + 16;
    size_t kept = 0;
    size_t idx = 0;
    while (idx < chunk_size) {
        idx = SIMD::find_zero(filter, idx, chunk_size - idx);
        if (idx >= chunk_size) {
            return;
        }
        fn(idx);
        ++idx;
        if (++kept > budget) {
            break;
        }
    }
    for (size_t i = idx; i < chunk_size; ++i) {
        if (filter[i] == 0) {
            fn(i);
        }
    }
}

} // namespace agg_selective

// Aggregate function interface
// Aggregate function instances don't contain aggregation state, the aggregation state is stored in
// other objects
// Aggregate function instances contain aggregate function description and state management methods
// Keyword __restrict is added everywhere AggDataPtr appears, which used to solve the problem of
// pointer aliasing and improve the performance of auto-vectorization. For better understanding,
// some micro-benchmark results are listed as follows
//      1. https://quick-bench.com/q/ZQoR7xloXdKcqLC-rPFLhSuHEf0
//      2. https://quick-bench.com/q/E5SfW3gn2IjJl4q0YIVMBPW8Ja8
//      3. https://quick-bench.com/q/yniGOh4CIz6YRGj85HFwu4WoHME
class AggregateFunction {
public:
    virtual ~AggregateFunction() = default;

    virtual bool is_exception_safe() const { return true; }

    // Reset the aggregation state, for aggregate window functions
    virtual void reset(FunctionContext* ctx, const Columns& args, AggDataPtr __restrict state) const {}

    // Update the aggregation state
    // columns points to columns containing arguments of aggregation function.
    // row_num is number of row which should be updated.
    virtual void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                        size_t row_num) const = 0;

    // Update/Merge the aggregation state with null
    virtual void process_null(FunctionContext* ctx, AggDataPtr __restrict state) const {}

    // Merge the aggregation state
    // columns points to columns containing merge input,
    // We maybe need deserialize input data firstly.
    // row_num is number of row which should be merged.
    virtual void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state,
                       size_t row_num) const = 0;

    // When transmit data over network, we need to serialize agg data.
    // We serialize the agg data to |to| column
    // @param[out] to: maybe nullable
    virtual void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const = 0;

    // batch serialize aggregate state to reduce virtual function call
    virtual void batch_serialize(FunctionContext* ctx, size_t chunk_size, const Buffer<AggDataPtr>& agg_states,
                                 size_t state_offsets, Column* to) const = 0;

    // Change the aggregation state to final result if necessary
    virtual void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const = 0;

    // batch finalize aggregate state to reduce virtual function call
    virtual void batch_finalize(FunctionContext* ctx, size_t chunk_size, const Buffer<AggDataPtr>& agg_states,
                                size_t state_offsets, Column* to) const = 0;

    // For streaming aggregation, we directly convert column data to serialize format
    virtual void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                             MutableColumnPtr& dst) const = 0;

    // Insert current aggregation state into dst column from start to end
    // For aggregation window functions
    virtual void get_values(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* dst, size_t start,
                            size_t end) const {}

    // For aggregation window functions
    // For certain window functions, such as "rank," the process will be executed in streaming mode,
    // and the columns that were previously buffered but are no longer needed will be contracted.
    // And if the implementation of the window function record some certain information, such as partition boundary,
    // this information should be updated as well.
    virtual void reset_state_for_contraction(FunctionContext* ctx, AggDataPtr __restrict state, size_t count) const {}

    // For window functions evaluated in streaming mode whose look-back is bounded but data-dependent.
    // Returns the earliest input row position, in the analytor's local column coordinates, that this function may still
    // read for subsequent rows. The analytor may evict any buffered row strictly before the minimum such position across
    // all its functions.
    // Returns std::nullopt when the function imposes no retention requirement beyond the operator's frame-based bound.
    virtual std::optional<int64_t> get_min_retained_position(FunctionContext* ctx,
                                                             ConstAggDataPtr __restrict state) const {
        return std::nullopt;
    }

    // Whether `is_window_result_ready` below can ever return false for this function. The analytor
    // collects the functions that answer true once during prepare, so the per-row readiness check
    // costs nothing for the functions (and the queries) that never wait.
    // Must be overridden together with `is_window_result_ready`.
    virtual bool needs_window_result_ready_check() const { return false; }

    // For streaming window evaluation whose result can depend on data not yet in the physical frame
    // (e.g. `lead ... IGNORE NULLS`). Return false to keep `_current_row_position` unmoved until more
    // input arrives or the partition is known complete. Default true: the physical frame is enough.
    // The state is mutable so implementations can memoize scan progress across calls.
    // On success, ready_end may extend the caller's exclusive ready-row bound, in local column
    // coordinates. The caller initializes it to current_row + 1; it is meaningful only on success.
    virtual bool is_window_result_ready(FunctionContext* ctx, AggDataPtr __restrict state, const Columns& columns,
                                        int64_t partition_start, int64_t available_end, int64_t frame_start,
                                        int64_t frame_end, bool partition_is_complete,
                                        int64_t* ready_end = nullptr) const {
        return true;
    }

    virtual std::string get_name() const = 0;

    // State management methods:
    virtual size_t size() const = 0;
    virtual size_t alignof_size() const = 0;
    virtual bool is_pod_state() const { return false; }
    virtual void create(FunctionContext* ctx, AggDataPtr __restrict ptr) const = 0;
    virtual void destroy(FunctionContext* ctx, AggDataPtr __restrict ptr) const = 0;

    // Report only create calls that returned successfully. Preserve this count if a later create call throws.
    virtual void batch_create_with_selection(FunctionContext* ctx, size_t chunk_size, Buffer<AggDataPtr>& states,
                                             size_t state_offset, const Filter& selection,
                                             size_t* num_created_states = nullptr) const {
        if (num_created_states != nullptr) {
            *num_created_states = 0;
        }
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                create(ctx, states[i] + state_offset);
                if (num_created_states != nullptr) {
                    ++*num_created_states;
                }
            }
        }
    }

    virtual void batch_destroy_with_selection(FunctionContext* ctx, size_t chunk_size, Buffer<AggDataPtr>& states,
                                              size_t state_offset, const Filter& selection) const {
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                destroy(ctx, states[i] + state_offset);
            }
        }
    }

    virtual void batch_finalize_with_selection(FunctionContext* ctx, size_t chunk_size,
                                               const Buffer<AggDataPtr>& agg_states, size_t state_offset, Column* to,
                                               const Filter& selection) const {
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                this->finalize_to_column(ctx, agg_states[i] + state_offset, to);
            }
        }
    }

    virtual void batch_serialize_with_selection(FunctionContext* ctx, size_t chunk_size,
                                                const Buffer<AggDataPtr>& agg_states, size_t state_offset, Column* to,
                                                const Filter& selection) const {
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                this->serialize_to_column(ctx, agg_states[i] + state_offset, to);
            }
        }
    }

    // Contains a loop with calls to "update" function.
    // You can collect arguments into array "states"
    // and do a single call to "update_batch" for devirtualization and inlining.
    virtual void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                              AggDataPtr* states) const = 0;

    virtual void update_batch_exception_safe(FunctionContext* ctx, size_t chunk_size, size_t state_offset,
                                             const Column** columns, AggDataPtr* states) const final {
        EXCEPTION_SAFE_FUNC_CALL(update_batch(ctx, chunk_size, state_offset, columns, states));
    }

    // filter[i] = 0, will be update
    virtual void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset,
                                          const Column** columns, AggDataPtr* states, const Filter& filter) const = 0;

    virtual void update_batch_selectively_exception_safe(FunctionContext* ctx, size_t chunk_size, size_t state_offset,
                                                         const Column** columns, AggDataPtr* states,
                                                         const Filter& filter) const final {
        EXCEPTION_SAFE_FUNC_CALL(update_batch_selectively(ctx, chunk_size, state_offset, columns, states, filter));
    }

    // update result to single state
    virtual void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                           AggDataPtr __restrict state) const = 0;

    virtual void update_batch_single_state_exception_safe(FunctionContext* ctx, size_t chunk_size,
                                                          const Column** columns,
                                                          AggDataPtr __restrict state) const final {
        EXCEPTION_SAFE_FUNC_CALL(update_batch_single_state(ctx, chunk_size, columns, state));
    }

    // For window functions
    // A peer group is all of the rows that are peers within the specified ordering.
    // Rows are peers if they compare equal to each other using the specified ordering expression.
    virtual void update_batch_single_state_with_frame(FunctionContext* ctx, AggDataPtr __restrict state,
                                                      const Column** columns, int64_t peer_group_start,
                                                      int64_t peer_group_end, int64_t frame_start,
                                                      int64_t frame_end) const {}

    // For window functions
    // A peer group is all of the rows that are peers within the specified ordering.
    // Rows are peers if they compare equal to each other using the specified ordering expression.
    // Update batch single state with null
    virtual void update_single_state_null(FunctionContext* ctx, AggDataPtr __restrict state, int64_t peer_group_start,
                                          int64_t peer_group_end) const {}

    // For window functions with slide frame
    // For example, given a slide frame, i.e. "sum() over (m preceding and n following)",
    // if we had already evaluated the state of (i-1)-th frame, then we can get the i-th frame through reusing
    // the sum of (i-1)-th frame, i.e. "sum(i) = sum(i-1) - v[i-1+rows_start_offset] +  v[i+rows_end_offset]"
    // Ignore subtraction if ignore_subtraction is true
    // Ignore addition if ignore_addition is true
    virtual void update_state_removable_cumulatively(FunctionContext* ctx, AggDataPtr __restrict state,
                                                     const Column** columns, int64_t current_row_position,
                                                     int64_t partition_start, int64_t partition_end,
                                                     int64_t rows_start_offset, int64_t rows_end_offset,
                                                     bool ignore_subtraction, bool ignore_addition,
                                                     [[maybe_unused]] bool has_null) const {
        // can't invoke this function
        DCHECK(0);
    }

    // There may be other operators which may change immediate state's nullable between multi stage aggregate,
    // so even for non-nullable aggregate function, we still need to support nullable immediate input.
    virtual bool support_nullable_immediate_input() const { return false; }

    // Whether this aggregate never emits a NULL result, even over a nullable input or an empty window frame
    // (e.g. count, bitmap_union_count). Declared per-function; the analytic executor uses it to materialize a
    // non-nullable result column. NOTE: this is NOT the same as the AggNonNullPred wrapper -- sum/avg/max/min
    // use that wrapper too yet still return NULL over an empty frame -- so each such function opts in itself.
    virtual bool is_result_non_nullable() const { return false; }

    // Whether a state, once it holds a value, ignores every later update/merge (e.g. any_value keeps the first
    // value it sees). The aggregator then feeds such a function only the rows that created a new group.
    virtual bool is_first_value_only() const { return false; }

    // Whether every update interface skips a row whose first argument is NULL, so that a caller can drop rows by
    // making that argument NULL in them (the _if combinator does).
    virtual bool skips_rows_with_null_first_argument() const { return false; }

    // Like convert_to_serialize_format(), still one intermediate state per row, but a row flagged in `skipped` (1
    // skips the row, as in update_batch_selectively()) gets the state of an empty group, which adds nothing on merge.
    // The flags may be taken over, e.g. as the null column of an argument. By default a skipped row becomes a NULL
    // intermediate: override this if merge() doesn't skip NULL rows.
    virtual void convert_to_serialize_format_selectively(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                                         NullColumn::MutablePtr skipped, MutableColumnPtr& dst) const {
        convert_to_serialize_format(ctx, src, chunk_size, dst);
        if (!dst->is_nullable()) {
            const size_t num_rows = dst->size();
            dst = NullableColumn::create(std::move(dst), NullColumn::create(num_rows, 0));
        }
        auto* nullable_dst = down_cast<NullableColumn*>(dst.get());
        auto& nulls = nullable_dst->null_column_data();
        DCHECK_GE(nulls.size(), chunk_size);
        uint8_t* __restrict tail = nulls.data() + nulls.size() - chunk_size;
        const uint8_t* __restrict skipped_data = skipped->get_data().data();
        for (size_t i = 0; i < chunk_size; ++i) {
            tail[i] |= skipped_data[i];
        }
        nullable_dst->update_has_null();
    }

    // Contains a loop with calls to "merge" function.
    // You can collect arguments into array "states"
    // and do a single call to "merge_batch" for devirtualization and inlining.
    virtual void merge_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column* column,
                             AggDataPtr* states) const = 0;

    virtual void merge_batch_exception_safe(FunctionContext* ctx, size_t chunk_size, size_t state_offset,
                                            const Column* column, AggDataPtr* states) const final {
        EXCEPTION_SAFE_FUNC_CALL(merge_batch(ctx, chunk_size, state_offset, column, states));
    }

    // filter[i] = 0, will be merged
    virtual void merge_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset,
                                         const Column* column, AggDataPtr* states, const Filter& filter) const = 0;

    virtual void merge_batch_selectively_exception_safe(FunctionContext* ctx, size_t chunk_size, size_t state_offset,
                                                        const Column* column, AggDataPtr* states,
                                                        const Filter& filter) const final {
        EXCEPTION_SAFE_FUNC_CALL(merge_batch_selectively(ctx, chunk_size, state_offset, column, states, filter));
    }

    // Merge some continuous portion of a chunk to a given state.
    // This will be useful for sorted streaming aggregation.
    // 'start': the start position of the continuous portion
    // 'size': the length of the continuous portion
    virtual void merge_batch_single_state(FunctionContext* ctx, AggDataPtr __restrict state, const Column* column,
                                          size_t start, size_t size) const = 0;

    virtual void merge_batch_single_state_exception_safe(FunctionContext* ctx, AggDataPtr __restrict state,
                                                         const Column* column, size_t start, size_t size) const final {
        EXCEPTION_SAFE_FUNC_CALL(merge_batch_single_state(ctx, state, column, start, size));
    }

    ///////////////// STREAM MV METHODS /////////////////

    // Return stream agg function's state table kind, see AggStateTableKind's description.
    // NOTE: `is_append_only` indicates whether the input only has append-only messages(eg, binlog of duplicated table)
    //       or has retract messages (eg, primary key tables). This rules should keep the same with FE/Optimizer.
    // NOTE: All stream mv agg function should implement this method to define where the state is stored and
    //       then can be used for incremental compute.
    // Example: min/max can use Result state table directly to save its intermediate state if the
    //          input is only append-only, however need use Detail state table to save detail inputs if
    //          the input is not append-only.
    virtual AggStateTableKind agg_state_table_kind(bool is_append_only) const { return AggStateTableKind::UNSUPPORTED; }

    // When the input is retract message(eg, DELETE/UPDATE_BEFORE ops), call this function to
    // generate the recording incremental retract messages for Agg.
    // NOTE: All state table kinds(result/intermediate/detail) need to implement this method to
    // support final consistency in Stream MV.
    virtual void retract(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                         size_t row_num) const {
        throw std::runtime_error("retract function in aggregate is not supported for now.");
    }

    // NOTE: Below Methods for agg functions of Detail_Result/Detail_Intermediate kind,
    // other kinds no need to implement.

    // Agg functions of detail kind(Detail_Result/Detail_Intermediate) will store detail message for each
    // group-by-keys which can be used to generate retract messages. The detail message is a k-v map,
    // the k-v map is the recording of the specific key which `k` is the agg value and `v` is the count.
    // Restore previous input from the detail state table for the specific input group_by_keys+agg_key,
    // `columns` have two columns:
    // columns[0] is the `k`, the agg function's column,
    // columns[1] is the `v`, the count column for the `k`
    // To avoid restoring all details for the specific group_by_keys:
    // 1. use `restore_detail` to only restore details for the specific input group_by_keys+agg_key.
    // 2. then `restore_all_details` to restore details for the speicif input group_by_keys for
    //  all need `detail_sync` group_by_keys;
    virtual void restore_detail(FunctionContext* ctx, const Column* agg_column, size_t agg_row_idx,
                                const Column* count_column, size_t count_row_idx, AggDataPtr __restrict state) const {
        throw std::runtime_error("restore_detail function in aggregate is not supported for now.");
    }

    // NOTE: Methods for agg functions of Detail_Result/Detail_Intermediate kind, other kinds no need to implement.
    // To avoid restoring all details for the specific group_by_keys:
    // 1. use `restore_detail` to only restore details for the specific input group_by_keys+agg_key.
    // 2. then `restore_all_details` to restore details for the speicif input group_by_keys for
    //  all need `detail_sync` group_by_keys;
    virtual void restore_all_details(FunctionContext* ctx, AggDataPtr __restrict state, size_t chunk_size,
                                     const Columns& columns) const {
        throw std::runtime_error("restore_all_details function in aggregate is not supported for now.");
    }

    // NOTE: Methods for agg functions of Detail_Result/Detail_Intermediate kind,
    // other kinds no need to implement.
    // For each detail agg function, not every group by keys need to use detail state to generate results because:
    //  - the specific group by keys have no retract messages (even the input may have retract messages);
    //  - the specific group by keys have retract messages but have no affects with the agg result.
    //    eg, min(y) group by x, the input is +(1, 3), +(1, 4), the new retract message is -(1, 4)
    //    now the intermediate result is not affected because 4 > 3, so no need use detail state to generate retracts.
    // `is_sync` indicates whether to sync detail state(iter the state map) to genreate the
    // final result. Output need sync to `to` column(uint8_t column) for the specific group by keys.
    virtual void output_is_sync(FunctionContext* ctx, size_t chunk_size, Column* to,
                                AggDataPtr __restrict state) const {
        throw std::runtime_error("output_is_sync function in aggregate is not supported for now.");
    }

    // NOTE: Methods for agg functions of Detail_Result/Detail_Intermediate kind, other kinds no need to implement.
    // Output the state map to state table to be reused for the next runs when the agg is over.
    // Output the detail map to `tos` columns, and save the map's size to `count` column. Columns `tos`
    // contain two columns:
    //  columns[0] is the aggregate function column(`k`);
    //  columns[1] is the count column(`v`);
    // Column `count` is output to indicate how many detail rows each key has.
    virtual void output_detail(FunctionContext* ctx, ConstAggDataPtr __restrict state, Columns& tos,
                               Column* count) const {
        throw std::runtime_error("output_detail function in aggregate is not supported for now.");
    }
};

template <typename State>
class AggregateFunctionStateHelper : public AggregateFunction {
protected:
    static State& data(AggDataPtr __restrict place) { return *reinterpret_cast<State*>(place); }
    static const State& data(ConstAggDataPtr __restrict place) { return *reinterpret_cast<const State*>(place); }

public:
    static constexpr bool pod_state() { return std::is_trivially_destructible_v<State>; }

    void create(FunctionContext* ctx, AggDataPtr __restrict ptr) const override { new (ptr) State; }

    void destroy(FunctionContext* ctx, AggDataPtr __restrict ptr) const override { data(ptr).~State(); }

    size_t size() const override { return sizeof(State); }

    size_t alignof_size() const override { return alignof(State); }

    bool is_pod_state() const override { return pod_state(); }
};

template <typename State, typename Derived>
class AggregateFunctionBatchHelper : public AggregateFunctionStateHelper<State> {
public:
    void batch_create_with_selection(FunctionContext* ctx, size_t chunk_size, Buffer<AggDataPtr>& states,
                                     size_t state_offset, const Filter& selection,
                                     size_t* num_created_states = nullptr) const override {
        if (num_created_states != nullptr) {
            *num_created_states = 0;
        }
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                static_cast<const Derived*>(this)->create(ctx, states[i] + state_offset);
                if (num_created_states != nullptr) {
                    ++*num_created_states;
                }
            }
        }
    }

    void batch_destroy_with_selection(FunctionContext* ctx, size_t chunk_size, Buffer<AggDataPtr>& states,
                                      size_t state_offset, const Filter& selection) const override {
        if constexpr (AggregateFunctionStateHelper<State>::pod_state()) {
            // nothing TODO
        } else {
            for (size_t i = 0; i < chunk_size; i++) {
                if (selection[i] == 0) {
                    static_cast<const Derived*>(this)->destroy(ctx, states[i] + state_offset);
                }
            }
        }
    }

    void batch_finalize_with_selection(FunctionContext* ctx, size_t chunk_size, const Buffer<AggDataPtr>& agg_states,
                                       size_t state_offset, Column* to, const Filter& selection) const override {
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                static_cast<const Derived*>(this)->finalize_to_column(ctx, agg_states[i] + state_offset, to);
            }
        }
    }

    void batch_serialize_with_selection(FunctionContext* ctx, size_t chunk_size, const Buffer<AggDataPtr>& agg_states,
                                        size_t state_offset, Column* to, const Filter& selection) const override {
        for (size_t i = 0; i < chunk_size; i++) {
            if (selection[i] == 0) {
                static_cast<const Derived*>(this)->serialize_to_column(ctx, agg_states[i] + state_offset, to);
            }
        }
    }

    void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        for (size_t i = 0; i < chunk_size; ++i) {
            static_cast<const Derived*>(this)->update(ctx, columns, states[i] + state_offset, i);
        }
    }

    void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        agg_selective::for_each_selected(filter, chunk_size, [&](size_t i) {
            static_cast<const Derived*>(this)->update(ctx, columns, states[i] + state_offset, i);
        });
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        for (size_t i = 0; i < chunk_size; ++i) {
            static_cast<const Derived*>(this)->update(ctx, columns, state, i);
        }
    }

    void merge_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column* column,
                     AggDataPtr* states) const override {
        if (!this->support_nullable_immediate_input() && column->is_nullable()) {
            NullableColumn* nullable_column = down_cast<NullableColumn*>(const_cast<Column*>(column));
            DCHECK_EQ(false, nullable_column->has_null());
            auto* data_column = nullable_column->data_column().get();
            for (size_t i = 0; i < chunk_size; ++i) {
                static_cast<const Derived*>(this)->merge(ctx, data_column, states[i] + state_offset, i);
            }
        } else {
            for (size_t i = 0; i < chunk_size; ++i) {
                static_cast<const Derived*>(this)->merge(ctx, column, states[i] + state_offset, i);
            }
        }
    }

    void merge_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column* column,
                                 AggDataPtr* states, const Filter& filter) const override {
        auto merge_selectively = [&](const Column* merge_column) {
            agg_selective::for_each_selected(filter, chunk_size, [&](size_t i) {
                static_cast<const Derived*>(this)->merge(ctx, merge_column, states[i] + state_offset, i);
            });
        };

        if (!this->support_nullable_immediate_input() && column->is_nullable()) {
            NullableColumn* nullable_column = down_cast<NullableColumn*>(const_cast<Column*>(column));
            DCHECK_EQ(false, nullable_column->has_null());
            auto* data_column = nullable_column->data_column().get();
            merge_selectively(data_column);
        } else {
            merge_selectively(column);
        }
    }

    void merge_batch_single_state(FunctionContext* ctx, AggDataPtr __restrict state, const Column* input, size_t start,
                                  size_t size) const override {
        if (!this->support_nullable_immediate_input() && input->is_nullable()) {
            NullableColumn* nullable_column = down_cast<NullableColumn*>(const_cast<Column*>(input));
            DCHECK_EQ(false, nullable_column->has_null());
            auto* data_column = nullable_column->data_column().get();
            for (size_t i = start; i < start + size; ++i) {
                static_cast<const Derived*>(this)->merge(ctx, data_column, state, i);
            }
        } else {
            for (size_t i = start; i < start + size; ++i) {
                static_cast<const Derived*>(this)->merge(ctx, input, state, i);
            }
        }
    }

    void batch_serialize(FunctionContext* ctx, size_t chunk_size, const Buffer<AggDataPtr>& agg_states,
                         size_t state_offset, Column* to) const override {
        for (size_t i = 0; i < chunk_size; i++) {
            static_cast<const Derived*>(this)->serialize_to_column(ctx, agg_states[i] + state_offset, to);
        }
    }

    void batch_finalize(FunctionContext* ctx, size_t chunk_size, const Buffer<AggDataPtr>& agg_states,
                        size_t state_offset, Column* to) const override {
        for (size_t i = 0; i < chunk_size; i++) {
            static_cast<const Derived*>(this)->finalize_to_column(ctx, agg_states[i] + state_offset, to);
        }
    }
};

// For an aggregate function whose update() folds one value of its first argument into the state. Derived implements
//     void update_value(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
//                       const Value& value) const;
// and gets update() and the batch updates from here; columns are there for the other arguments. update() reads the value through
// GetContainer::get_data(column, row), which unwraps the column with virtual calls for every row; the batch updates
// unwrap it once per batch. Their callers materialize a constant first argument, so it is never a ConstColumn there.
template <LogicalType LT, typename State, typename Derived>
class UnaryAggregateFunctionBatchHelper : public AggregateFunctionBatchHelper<State, Derived> {
public:
    // The type update_value() reads its first argument as, for a wrapper that unwraps the column itself.
    static constexpr LogicalType unary_input_type = LT;

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        _derived().update_value(ctx, columns, state, GetContainer<LT>::get_data(columns[0], row_num));
    }

    void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        DCHECK(!columns[0]->is_constant());
        const auto& datas = GetContainer<LT>::get_data(columns[0]);
        for (size_t i = 0; i < chunk_size; ++i) {
            _derived().update_value(ctx, columns, states[i] + state_offset, datas[i]);
        }
    }

    void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        DCHECK(!columns[0]->is_constant());
        const auto& datas = GetContainer<LT>::get_data(columns[0]);
        agg_selective::for_each_selected(filter, chunk_size, [&](size_t i) {
            _derived().update_value(ctx, columns, states[i] + state_offset, datas[i]);
        });
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        DCHECK(!columns[0]->is_constant());
        const auto& datas = GetContainer<LT>::get_data(columns[0]);
        for (size_t i = 0; i < chunk_size; ++i) {
            _derived().update_value(ctx, columns, state, datas[i]);
        }
    }

private:
    const Derived& _derived() const { return static_cast<const Derived&>(*this); }
};

// Opt-in for NullableAggregateFunctionVariadic to hand chunks to the nested batch updates. Single-state updates
// first copy out the rows without NULL arguments; grouped updates of chunks with NULL arguments stay per row.
template <typename State>
inline constexpr bool IsVariadicBatchUpdateState = false;

using AggregateFunctionPtr = const AggregateFunction*;

struct AggregateFunctionEmptyState {};

#undef EXCEPTION_SAFE_FUNC_CALL
} // namespace starrocks
