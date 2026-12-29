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

#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>

#include "base/hash/unaligned_access.h"
#include "base/orlp/pdqsort.h"
#include "base/phmap/phmap.h"
#include "base/phmap/phmap_fwd_decl.h"
#include "base/string/slice.h"
#include "column/column_hash.h"
#include "column/column_helper.h"
#include "column/object_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/aggregate_state_allocator.h"
#include "exprs/function_context.h"
#include "gutil/casts.h"
#include "runtime/mem_pool.h"

namespace starrocks {

// AvgResultLT for final result
template <LogicalType LT, bool isCont, typename = guard::Guard>
inline constexpr LogicalType PercentileResultLT = LT;

template <LogicalType LT>
inline constexpr LogicalType PercentileResultLT<LT, true, ArithmeticLTGuard<LT>> = TYPE_DOUBLE;

template <LogicalType LT>
struct PercentileStateTypes {
    using CppType = RunTimeCppType<LT>;
    using ItemType = VectorWithAggStateAllocator<CppType>;
    using GridType = VectorWithAggStateAllocator<ItemType>;
};

template <LogicalType LT, typename = guard::Guard>
struct PercentileState {
    using CppType = typename PercentileStateTypes<LT>::CppType;
    using ItemType = typename PercentileStateTypes<LT>::ItemType;
    using GridType = typename PercentileStateTypes<LT>::GridType;

    void update(CppType item) { items.emplace_back(item); }
    void update_batch(const ImmBuffer<CppType> vec) {
        size_t old_size = items.size();
        items.resize(old_size + vec.size());
        memcpy(items.data() + old_size, vec.data(), vec.size() * sizeof(CppType));
    }
    ItemType items;
    GridType grid;
    double rate = 0.0;
};

// Merges the k already-sorted rows of `grid` with a loser tree and picks out the two elements
// surrounding `goal`. Every row is laid out by merge() as
//     [min_sentinel, payload (ascending) ..., max_sentinel]
// so the payload occupies exactly the slots [1, size - 2].
//
// Neither the end of a row nor the tree's virtual leaf may be recognised by VALUE:
//   * real data can be equal to RunTimeTypeLimits<LT>::min_value()/max_value() - for DATE those are
//     the perfectly ordinary values '0000-01-01' and '9999-12-31' - so a payload element would be
//     mistaken for the row's terminator, and
//   * the virtual leaf k, which seeds the tree during the build, would then no longer be strictly
//     better than every real leaf. It could stay behind in ls[] and later become ls[0], and the loop
//     would index grid[k]/mp[k], i.e. one past the end of both vectors.
// A row whose payload is empty (size == 2) has the same effect, because its only readable slot in
// forward order is the max sentinel.
// Both are therefore tracked by POSITION, not by value: `done[i]` records whether row i still has
// payload left, and the virtual leaf is recognised by its index.
template <LogicalType LT, typename CppType, bool reverse>
void kWayMergeSort(const typename PercentileStateTypes<LT>::GridType& grid, std::vector<CppType>& b,
                   std::vector<int>& ls, std::vector<int>& mp, size_t goal, int k, CppType& junior_elm,
                   CppType& senior_elm) {
    CppType minV = RunTimeTypeLimits<LT>::min_value();
    CppType maxV = RunTimeTypeLimits<LT>::max_value();
    b.resize(k + 1);
    ls.resize(k);
    mp.resize(k);
    // done[i]: row i has no payload element left. done[k] belongs to the virtual leaf.
    std::vector<uint8_t> done(k + 1, 0);

    for (int i = 0; i < k; ++i) {
        DCHECK_GE(grid[i].size(), 2U);
        const int last = static_cast<int>(grid[i].size()) - 1;
        const int pos = reverse ? last - 1 : 1;
        b[i] = grid[i][pos];
        // pos lands on a sentinel exactly when the row carries no payload at all.
        done[i] = reverse ? (pos <= 0) : (pos >= last);
        mp[i] = reverse ? pos - 1 : pos + 1;
    }
    b[k] = reverse ? maxV : minV;
    done[k] = 1;

    // Whether leaf x must be stored as the loser of a node whose current loser is y.
    // The virtual leaf k always wins and is never stored, so that after the build no node refers to
    // it any more; exhausted rows always lose; only then are values compared.
    auto loses = [&](int x, int y) {
        if (y == k) return true;
        if (x == k) return false;
        if (done[x]) return true;
        if (done[y]) return false;
        if constexpr (reverse) {
            return b[x] < b[y];
        } else {
            return b[x] > b[y];
        }
    };

    for (int i = 0; i < k; ++i) {
        ls[i] = k;
    }

    for (int i = k - 1; i >= 0; --i) {
        int q = i;
        int t = (q + k) / 2;
        while (t > 0) {
            if (loses(q, ls[t])) {
                std::swap(q, ls[t]);
            }
            t = t / 2;
        }
        ls[0] = q;
    }

    size_t cnt = 0;

    // done[k] == 1, so even a degenerate tree can only stop the merge, never read out of range.
    while (!done[ls[0]]) {
        int q = ls[0];
        DCHECK_LT(q, k);
        if (UNLIKELY(cnt >= goal)) {
            if (cnt == goal) {
                if constexpr (reverse)
                    senior_elm = b[q];
                else
                    junior_elm = b[q];
            }
            if (cnt == goal + 1) {
                if constexpr (reverse)
                    junior_elm = b[q];
                else
                    senior_elm = b[q];
                break;
            }
        }
        cnt++;
        // !done[q] guarantees mp[q] is still a valid index into the row.
        const int pos = mp[q];
        const int last = static_cast<int>(grid[q].size()) - 1;
        DCHECK(pos >= 0 && pos <= last);
        b[q] = grid[q][pos];
        done[q] = reverse ? (pos <= 0) : (pos >= last);
        mp[q] = reverse ? pos - 1 : pos + 1;

        int t = (q + k) / 2;
        while (t > 0) {
            if (loses(q, ls[t])) {
                std::swap(q, ls[t]);
            }
            t = t / 2;
        }
        ls[0] = q;
    }
}

template <LogicalType LT, typename CppType, typename ResultType>
ResultType calculateResult(CppType junior_elm, CppType senior_elm, double u, size_t index) {
    [[maybe_unused]] ResultType result;
    if constexpr (lt_is_datetime<LT>) {
        result.from_unix_second(junior_elm.to_unix_second() +
                                (u - (float)index) * (senior_elm.to_unix_second() - junior_elm.to_unix_second()));
    } else if constexpr (lt_is_date<LT>) {
        result._julian = junior_elm._julian + (u - (double)index) * (senior_elm._julian - junior_elm._julian);
    } else if constexpr (lt_is_arithmetic<LT>) {
        result = junior_elm + (u - (double)index) * (senior_elm - junior_elm);
    } else {
        // won't go there if percentile_cont is registered correctly
        throw std::runtime_error("Invalid PrimitiveTypes: " + type_to_string(LT) + " for percentile_cont function");
    }
    return result;
}

template <LogicalType LT, typename = guard::Guard>
class PercentileContDiscAggregateFunction
        : public AggregateFunctionBatchHelper<PercentileState<LT>, PercentileContDiscAggregateFunction<LT>> {
public:
    using InputCppType = RunTimeCppType<LT>;
    using InputColumnType = RunTimeColumnType<LT>;

    void init_state_if_needed(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state) const {
        if (UNLIKELY(ctx->get_num_args() != 2)) {
            ctx->set_error("Percentile rate is required");
            return;
        }
        const auto* rate = down_cast<const ConstColumn*>(columns[1]);
        double rate_value = rate->get(0).get_double();
        if (UNLIKELY(rate_value < 0 || rate_value > 1)) {
            ctx->set_error("Percentile rate must be between 0 and 1");
            return;
        }
        this->data(state).rate = rate_value;
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        this->init_state_if_needed(ctx, columns, state);

        const auto& column = down_cast<const InputColumnType&>(*columns[0]);
        auto column_data = column.immutable_data();
        this->data(state).update(column_data[row_num]);
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        this->init_state_if_needed(ctx, columns, state);

        const auto& column = down_cast<const InputColumnType&>(*columns[0]);
        auto column_data = column.immutable_data();
        this->data(state).update_batch(column_data);
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        DCHECK(column->is_binary());

        const Slice slice = column->get(row_num).get_slice();
        constexpr size_t kHeaderSize = sizeof(double) + sizeof(size_t);
        if (UNLIKELY(slice.size < kHeaderSize)) {
            ctx->set_error("Invalid percentile_cont merge data: insufficient header");
            return;
        }
        double rate = *reinterpret_cast<const double*>(slice.data);
        size_t items_size = *reinterpret_cast<const size_t*>(slice.data + sizeof(double));
        if (UNLIKELY(items_size > (std::numeric_limits<size_t>::max() - kHeaderSize) / sizeof(InputCppType))) {
            ctx->set_error("Invalid percentile_cont merge data: items size overflow");
            return;
        }
        size_t payload_size = items_size * sizeof(InputCppType);
        if (UNLIKELY(slice.size < kHeaderSize + payload_size)) {
            ctx->set_error("Invalid percentile_cont merge data: payload size mismatch");
            return;
        }
        auto data_ptr = slice.data + kHeaderSize;
        auto& grid = this->data(state).grid;

        typename PercentileStateTypes<LT>::ItemType vec;
        vec.resize(items_size + 2);
        memcpy(vec.data() + 1, data_ptr, items_size * sizeof(InputCppType));
        vec[0] = RunTimeTypeLimits<LT>::min_value();
        vec[vec.size() - 1] = RunTimeTypeLimits<LT>::max_value();

        grid.emplace_back(std::move(vec));
        this->data(state).rate = rate;
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        auto* column = down_cast<BinaryColumn*>(to);
        Bytes& bytes = column->get_bytes();
        size_t old_size = bytes.size();
        size_t items_size = this->data(state).items.size();
        size_t grid_items_size = 0;
        for (const auto& vec : this->data(state).grid) {
            grid_items_size += vec.size() - 2;
        }
        size_t total_items_size = items_size + grid_items_size;

        // should serialize: rate_size, vector_size, all vector element.
        size_t new_size = old_size + sizeof(double) + sizeof(size_t) + total_items_size * sizeof(InputCppType);
        bytes.resize(new_size);

        memcpy(bytes.data() + old_size, &(this->data(state).rate), sizeof(double));
        memcpy(bytes.data() + old_size + sizeof(double), &total_items_size, sizeof(size_t));
        memcpy(bytes.data() + old_size + sizeof(double) + sizeof(size_t), this->data(state).items.data(),
               items_size * sizeof(InputCppType));
        size_t current_pos = old_size + sizeof(double) + sizeof(size_t) + items_size * sizeof(InputCppType);
        for (const auto& vec : this->data(state).grid) {
            memcpy(bytes.data() + current_pos, vec.data() + 1, (vec.size() - 2) * sizeof(InputCppType));
            current_pos += (vec.size() - 2) * sizeof(InputCppType);
        }

        pdqsort(reinterpret_cast<InputCppType*>(bytes.data() + old_size + sizeof(double) + sizeof(size_t)),
                reinterpret_cast<InputCppType*>(bytes.data() + old_size + sizeof(double) + sizeof(size_t) +
                                                total_items_size * sizeof(InputCppType)));

        auto& offsets = column->get_offset();
        if (LIKELY(!offsets.is_large() && new_size <= std::numeric_limits<uint32_t>::max())) {
            offsets.small_storage().emplace_back(static_cast<uint32_t>(new_size));
        } else {
            offsets.emplace_back(new_size);
        }
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        if (chunk_size <= 0) {
            return;
        }
        auto* dst_column = down_cast<BinaryColumn*>(dst.get());
        Bytes& bytes = dst_column->get_bytes();
        double rate = ColumnHelper::get_const_value<TYPE_DOUBLE>(src[1]);
        const auto& src_column = *down_cast<const InputColumnType*>(src[0].get());
        const InputCppType* src_data = src_column.immutable_data().data();
        for (auto i = 0; i < chunk_size; ++i) {
            size_t old_size = bytes.size();
            bytes.resize(old_size + sizeof(double) + sizeof(size_t) + sizeof(InputCppType));
            memcpy(bytes.data() + old_size, &rate, sizeof(double));
            *reinterpret_cast<size_t*>(bytes.data() + old_size + sizeof(double)) = 1UL;
            memcpy(bytes.data() + old_size + sizeof(double) + sizeof(size_t), &src_data[i], sizeof(InputCppType));
            dst_column->get_offset().push_back(bytes.size());
        }
    }
};

template <LogicalType LT>
class PercentileContDiscAggregateFunction<LT, StringLTGuard<LT>>
        : public AggregateFunctionBatchHelper<PercentileState<LT>, PercentileContDiscAggregateFunction<LT>> {
public:
    void init_state_if_needed(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state) const {
        if (UNLIKELY(ctx->get_num_args() != 2)) {
            ctx->set_error("Percentile rate is required");
            return;
        }
        const auto* rate = down_cast<const ConstColumn*>(columns[1]);
        double rate_value = rate->get(0).get_double();
        if (UNLIKELY(rate_value < 0 || rate_value > 1)) {
            ctx->set_error("Percentile rate must be between 0 and 1");
            return;
        }
        this->data(state).rate = rate_value;
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        this->init_state_if_needed(ctx, columns, state);

        const auto& column = down_cast<const BinaryColumn&>(*columns[0]);
        const auto column_data = column.immutable_data();
        // use mem_pool to hold the slice's data, otherwise after chunk is processed, the memory of slice used is gone
        size_t element_size = column_data[row_num].get_size();
        uint8_t* pos = ctx->mem_pool()->allocate(element_size);
        ctx->add_mem_usage(element_size);
        memcpy(pos, column_data[row_num].get_data(), element_size);

        this->data(state).update(Slice(pos, element_size));
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        DCHECK(column->is_binary());

        //  slice == rate, vector_size, [[element0_size, element0_data],[element1_size, element1_data], ...]
        const Slice slice = column->get(row_num).get_slice();
        double rate = *reinterpret_cast<double*>(slice.data);
        size_t second_size = *reinterpret_cast<size_t*>(slice.data + sizeof(double));
        auto src_ptr = slice.data + sizeof(double) + sizeof(size_t);
        size_t elements_total_size =
                slice.get_size() - sizeof(double) - sizeof(size_t) - (second_size * sizeof(size_t));

        // used to save slice'data
        uint8_t* dest_ptr = ctx->mem_pool()->allocate(elements_total_size);
        ctx->add_mem_usage(elements_total_size);

        // TODO(murphy) reduce the copy overhead of merge algorithm
        auto& output = this->data(state).items;
        size_t first_size = output.size();
        output.reserve(first_size + second_size);
        for (size_t i = 0; i < second_size; i++) {
            size_t cur_element_size = *reinterpret_cast<size_t*>(src_ptr);
            src_ptr += sizeof(size_t);

            memcpy(dest_ptr, src_ptr, cur_element_size);
            src_ptr += cur_element_size;

            output.emplace_back(dest_ptr, cur_element_size);
            dest_ptr += cur_element_size;
        }

        // sort in merge instead of serialize_to_column, got the same result but more easy to implement
        pdqsort(output.begin() + first_size, output.end());
        // TODO: optimize it with SIMD bitonic merge
        std::inplace_merge(output.begin(), output.begin() + first_size, output.end());

        this->data(state).rate = rate;
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        auto* column = down_cast<BinaryColumn*>(to);
        Bytes& bytes = column->get_bytes();
        size_t old_size = bytes.size();
        size_t items_size = this->data(state).items.size();

        // should serialize: rate, vector_size, [[element0_size, element0_data],[element1_size, element1_data]...]
        size_t elements_total_size = 0;
        for (size_t i = 0; i < items_size; i++) {
            elements_total_size += (sizeof(size_t) + this->data(state).items[i].get_size());
        }
        size_t new_size = old_size + sizeof(double) + sizeof(size_t) + elements_total_size;
        bytes.resize(new_size);

        memcpy(bytes.data() + old_size, &(this->data(state).rate), sizeof(double));
        memcpy(bytes.data() + old_size + sizeof(double), &items_size, sizeof(size_t));

        uint8_t* cur = bytes.data() + old_size + sizeof(double) + sizeof(size_t);
        for (size_t i = 0; i < items_size; i++) {
            size_t cur_element_size = this->data(state).items[i].get_size();
            memcpy(cur, &cur_element_size, sizeof(size_t));
            cur += sizeof(size_t);

            memcpy(cur, this->data(state).items[i].get_data(), cur_element_size);
            cur += cur_element_size;
        }

        column->get_offset().emplace_back(new_size);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        if (chunk_size <= 0) {
            return;
        }
        auto* dst_column = down_cast<BinaryColumn*>(dst.get());
        Bytes& bytes = dst_column->get_bytes();
        double rate = ColumnHelper::get_const_value<TYPE_DOUBLE>(src[1]);

        const auto& src_column = *down_cast<const BinaryColumn*>(src[0].get());
        const auto src_data = src_column.immutable_data();
        for (auto i = 0; i < chunk_size; ++i) {
            size_t old_size = bytes.size();
            // [rate, 1, element ith size, element ith data]
            bytes.resize(old_size + sizeof(double) + sizeof(size_t) + sizeof(size_t) + src_data[i].get_size());
            memcpy(bytes.data() + old_size, &rate, sizeof(double));
            *reinterpret_cast<size_t*>(bytes.data() + old_size + sizeof(double)) = 1UL;
            *reinterpret_cast<size_t*>(bytes.data() + old_size + sizeof(double) + sizeof(size_t)) =
                    src_data[i].get_size();
            memcpy(bytes.data() + old_size + sizeof(double) + sizeof(size_t) + sizeof(size_t), src_data[i].get_data(),
                   src_data[i].get_size());
            dst_column->get_offset().push_back(bytes.size());
        }
    }
};

template <LogicalType LT>
class PercentileContAggregateFunction final : public PercentileContDiscAggregateFunction<LT> {
    using InputCppType = RunTimeCppType<LT>;
    using InputColumnType = RunTimeColumnType<LT>;
    static constexpr auto ResultLT = PercentileResultLT<LT, true>;
    using ResultType = RunTimeCppType<ResultLT>;
    using ResultColumnType = RunTimeColumnType<ResultLT>;

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        const auto& grid = this->data(state).grid;
        const double& rate = this->data(state).rate;

        // for group by
        if (grid.size() == 0) {
            ResultColumnType* column = down_cast<ResultColumnType*>(to);
            auto& items = const_cast<typename PercentileStateTypes<LT>::ItemType&>(this->data(state).items);
            std::sort(items.begin(), items.end());

            if (items.size() == 0) {
                return;
            }
            if (items.size() == 1 || rate == 1) {
                column->append(items.back());
                return;
            }

            double u = (items.size() - 1) * rate;
            auto index = (size_t)u;

            ResultType result = calculateResult<LT, InputCppType, ResultType>(items[index], items[index + 1], u, index);
            column->append(result);
            return;
        }

        std::vector<InputCppType> b;
        std::vector<int> ls;
        std::vector<int> mp;

        size_t k = grid.size();
        size_t rowsNum = 0;
        for (int i = 0; i < k; i++) {
            rowsNum += grid[i].size() - 2;
        }
        if (rowsNum == 0) return;

        bool reverse = false;
        if (rate > 0.5 && rowsNum > 2) reverse = true;

        double u = ((double)rowsNum - 1) * rate;
        auto index = (size_t)u;
        size_t goal = reverse ? (size_t)ceil((double)rowsNum - 2 - u) : (size_t)u;
        if (rate == 1) {
            goal = 0;
        }

        InputCppType junior_elm{};
        InputCppType senior_elm{};

        if (reverse) {
            kWayMergeSort<LT, InputCppType, true>(grid, b, ls, mp, goal, k, junior_elm, senior_elm);
        } else {
            kWayMergeSort<LT, InputCppType, false>(grid, b, ls, mp, goal, k, junior_elm, senior_elm);
        }

        ResultColumnType* column = down_cast<ResultColumnType*>(to);

        // A single row only fills junior_elm.
        if (rowsNum == 1 || rate == 0) {
            column->append(junior_elm);
            return;
        } else if (rate == 1) {
            column->append(senior_elm);
            return;
        }

        ResultType result = calculateResult<LT, InputCppType, ResultType>(junior_elm, senior_elm, u, index);
        column->append(result);
    }

    std::string get_name() const override { return "percentile_cont"; }
};

template <LogicalType LT>
class PercentileDiscAggregateFunction final : public PercentileContDiscAggregateFunction<LT> {
    using InputCppType = RunTimeCppType<LT>;
    using InputColumnType = RunTimeColumnType<LT>;
    static constexpr auto ResultLT = PercentileResultLT<LT, false>;
    using ResultType = RunTimeCppType<ResultLT>;
    using ResultColumnType = RunTimeColumnType<ResultLT>;

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        typename PercentileStateTypes<LT>::ItemType new_vector = std::move(this->data(state).items);
        for (auto& innerData : this->data(state).grid) {
            std::move(innerData.begin() + 1, innerData.end() - 1, std::back_inserter(new_vector));
        }

        pdqsort(new_vector.begin(), new_vector.end());
        const double& rate = this->data(state).rate;

        ResultColumnType* column = down_cast<ResultColumnType*>(to);
        if (new_vector.empty()) {
            column->append_default();
            return;
        }
        if (new_vector.size() == 1 || rate == 1) {
            column->append(new_vector.back());
            return;
        }

        // choose the uppper one
        int index = ceil((new_vector.size() - 1) * rate);

        [[maybe_unused]] ResultType result;
        if constexpr (lt_is_datetime<LT>) {
            result.from_unix_second(new_vector[index].to_unix_second());
        } else if constexpr (lt_is_date<LT>) {
            result._julian = new_vector[index]._julian;
        } else if constexpr (lt_is_arithmetic<LT> || lt_is_string<LT> || lt_is_decimal_of_any_version<LT> ||
                             lt_is_decimal<LT>) {
            result = new_vector[index];
        } else {
            // won't go there if percentile_disc is registered correctly
            throw std::runtime_error("Invalid PrimitiveTypes for percentile_disc function");
        }

        column->append(result);
    }

    std::string get_name() const override { return "percentile_disc"; }
};

template <LogicalType LT, typename = guard::Guard>
struct LowCardPercentileState {
    using CppType = RunTimeCppType<LT>;
    constexpr int static ser_header = 0x3355 | LT << 16;
    void update(CppType item) { items[item]++; }

    void update_batch(const ImmBuffer<CppType> vec) {
        for (const auto& item : vec) {
            items[item]++;
        }
    }

    size_t serialize_size() const {
        size_t size = 0;
        // serialize header
        size += sizeof(ser_header);
        for (size_t i = 0; i < items.size(); ++i) {
            size += sizeof(CppType) + sizeof(size_t);
        }
        return size;
    }

    void serialize(Slice result) const {
        char* cur = result.data;
        // serialize header
        unaligned_store<int>(cur, ser_header);
        cur += sizeof(ser_header);
        // serialize
        for (const auto& [key, value] : items) {
            unaligned_store<CppType>(cur, key);
            cur += sizeof(CppType);
            unaligned_store<size_t>(cur, value);
            cur += sizeof(size_t);
        }
    }

    void merge(Slice slice) {
        char* cur = slice.data;
        char* ed = slice.data + slice.size;
        // skip header
        if (cur + sizeof(ser_header) >= ed || unaligned_load<int>(cur) != ser_header) {
            throw std::runtime_error("Invalid LowCardPercentileState data for " + type_to_string(LT));
        }
        cur += sizeof(ser_header);
        while (cur < ed) {
            CppType key = unaligned_load<CppType>(cur);
            cur += sizeof(CppType);
            size_t value = unaligned_load<size_t>(cur);
            cur += sizeof(size_t);
            items[key] += value;
        }
    }

    CppType build_result(double rate) const {
        std::vector<CppType> data;
        for (auto [key, _] : items) {
            data.push_back(key);
        }
        pdqsort(data.begin(), data.end());

        size_t accumulate = 0;
        for (auto key : data) {
            accumulate += items.at(key);
        }
        size_t target = accumulate * rate;

        accumulate = 0;
        auto res = data[data.size() - 1];
        for (auto key : data) {
            accumulate += items.at(key);
            if (accumulate > target) {
                res = key;
                break;
            }
        }
        return res;
    }

    using HashFunc = typename HashTypeTraits<CppType>::HashFunc;
    phmap::flat_hash_map<CppType, size_t, HashFunc> items;
};

template <LogicalType LT, class DetailFunction>
class LowCardPercentileBuildAggregateFunction
        : public AggregateFunctionBatchHelper<LowCardPercentileState<LT>, DetailFunction> {
public:
    using InputCppType = RunTimeCppType<LT>;
    using InputColumnType = RunTimeColumnType<LT>;

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        const auto& column = down_cast<const InputColumnType&>(*columns[0]);
        this->data(state).update(column.immutable_data()[row_num]);
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        const auto& column = down_cast<const InputColumnType&>(*columns[0]);
        this->data(state).update_batch(column.immutable_data());
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        const Slice slice = column->get(row_num).get_slice();
        this->data(state).merge(slice);
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        size_t serialize_size = this->data(state).serialize_size();

        auto* column = down_cast<BinaryColumn*>(to);
        Bytes& bytes = column->get_bytes();
        size_t old_size = bytes.size();
        size_t new_size = old_size + serialize_size;
        bytes.resize(new_size);

        this->data(state).serialize(Slice(bytes.data() + old_size, serialize_size));

        column->get_offset().emplace_back(new_size);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        size_t serialize_row = (sizeof(int) + sizeof(InputCppType) + sizeof(int64_t));
        size_t serialize_size = serialize_row * chunk_size;

        auto* column = down_cast<BinaryColumn*>(dst.get());
        Bytes& bytes = column->get_bytes();
        size_t old_size = bytes.size();
        size_t new_size = old_size + serialize_size;
        bytes.resize(new_size);
        unsigned char* cur = bytes.data() + old_size;

        const auto& src_column = *down_cast<const InputColumnType*>(src[0].get());
        const InputCppType* src_data = src_column.immutable_data().data();

        size_t cur_size = old_size;
        for (size_t i = 0; i < chunk_size; ++i) {
            unaligned_store<int>(cur, LowCardPercentileState<LT>::ser_header);
            cur += sizeof(int);
            unaligned_store<InputCppType>(cur, src_data[i]);
            cur += sizeof(InputCppType);
            unaligned_store<size_t>(cur, 1);
            cur += sizeof(size_t);
            cur_size += serialize_row;
            column->get_offset().emplace_back(cur_size);
        }
    }
};

template <LogicalType LT>
class LowCardPercentileBinAggregateFunction final
        : public LowCardPercentileBuildAggregateFunction<LT, LowCardPercentileBinAggregateFunction<LT>> {
    using Base = LowCardPercentileBuildAggregateFunction<LT, LowCardPercentileBinAggregateFunction<LT>>;

public:
    std::string get_name() const override { return "lc_percentile_bin"; }

    // return to binary
    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        Base::serialize_to_column(ctx, state, to);
    }
};

template <LogicalType LT>
class LowCardPercentileCntAggregateFunction final
        : public LowCardPercentileBuildAggregateFunction<LT, LowCardPercentileCntAggregateFunction<LT>> {
public:
    using InputCppType = RunTimeCppType<LT>;
    using InputColumnType = RunTimeColumnType<LT>;

    std::string get_name() const override { return "lc_percentile_cnt"; }

    // input/output will be the same type
    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        double rate = 0;
        DCHECK_EQ(ctx->get_num_args(), 2);
        if (ctx->get_num_args() == 2) {
            const auto* rate_column = down_cast<const ConstColumn*>(ctx->get_constant_column(1).get());
            rate = rate_column->get(0).get_double();
        }
        DCHECK(rate >= 0 && rate <= 1);
        auto& result = this->data(state);
        if (result.items.empty()) {
            to->append_default();
            return;
        }
        auto res = result.build_result(rate);
        down_cast<InputColumnType*>(to)->append(res);
    }
};

} // namespace starrocks
