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

#include <limits>
#include <type_traits>

#include "base/container/raw_container.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/column_visitor_adapter.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/aggregate_traits.h"
#include "exprs/agg/helpers/null_mask.h"
#include "gutil/casts.h"
#include "types/logical_type.h"

namespace starrocks {

template <LogicalType LT, bool not_filter_nulls, typename = guard::Guard>
struct MaxByAggregateData {};

template <LogicalType LT, bool not_filter_nulls>
struct MaxByAggregateData<LT, not_filter_nulls, AggregateComplexLTGuard<LT>> {
    static constexpr auto not_filter_nulls_flag = not_filter_nulls;
    using T = AggDataValueType<LT>;
    raw::RawVector<uint8_t> buffer_result;
    T value = RunTimeTypeLimits<LT>::min_value();
    bool null_result = true;
    void reset() {
        buffer_result.clear();
        value = RunTimeTypeLimits<LT>::min_value();
        null_result = true;
    }
};

template <LogicalType LT, bool not_filter_nulls, typename = guard::Guard>
struct MinByAggregateData {};

template <LogicalType LT, bool not_filter_nulls>
struct MinByAggregateData<LT, not_filter_nulls, AggregateComplexLTGuard<LT>> {
    static constexpr auto not_filter_nulls_flag = not_filter_nulls;
    using T = AggDataValueType<LT>;
    raw::RawVector<uint8_t> buffer_result;
    T value = RunTimeTypeLimits<LT>::max_value();
    bool null_result = true;
    void reset() {
        buffer_result.clear();
        value = RunTimeTypeLimits<LT>::max_value();
        null_result = true;
    }
};

// A value column whose rows serialize to N raw bytes each, as FixedLengthColumnBase::serialize writes them.
template <size_t N>
struct MaxMinByFixedWidthValues {
    const uint8_t* data;
    // nullptr when no row is NULL.
    const uint8_t* nulls;
};

// Finds the raw rows of a value column whose rows serialize to width raw bytes each; width stays 0 for other columns.
class MaxMinByFixedWidthVisitor final : public ColumnVisitorAdapter<MaxMinByFixedWidthVisitor> {
public:
    MaxMinByFixedWidthVisitor() : ColumnVisitorAdapter(this) {}

    template <typename T>
    Status do_visit(const FixedLengthColumn<T>& column) {
        return _found(column.raw_data(), sizeof(T));
    }

    template <typename T>
    Status do_visit(const DecimalV3Column<T>& column) {
        return _found(column.raw_data(), sizeof(T));
    }

    Status do_visit(const NullableColumn& column) {
        // NullableColumn::is_null() reads the null flags only when has_null() is set.
        if (column.has_null()) {
            nulls = column.null_column_raw_ptr()->raw_data();
        }
        return column.data_column_raw_ptr()->accept(this);
    }

    template <typename T>
    static Status do_visit(const T&) {
        return Status::OK();
    }

    const uint8_t* data = nullptr;
    const uint8_t* nulls = nullptr;
    size_t width = 0;

private:
    Status _found(const uint8_t* raw_data, size_t value_width) {
        data = raw_data;
        width = value_width;
        return Status::OK();
    }
};

template <typename State, typename T, size_t N>
inline void assign_fixed_width_result(State& state, const MaxMinByFixedWidthValues<N>& values, size_t row,
                                      const T& right) {
    if (values.nulls != nullptr && values.nulls[row]) {
        if constexpr (State::not_filter_nulls_flag) {
            state.value = right;
            state.buffer_result.clear();
            state.null_result = true;
        }
        return;
    }
    state.value = right;
    state.buffer_result.resize(N);
    memcpy(state.buffer_result.data(), values.data + row * N, N);
    state.null_result = false;
}

// The state starts at the minimum of the type, so without a result yet a key equal to that minimum also counts.
template <typename State, typename T>
inline bool is_new_max(const State& state, const T& right) {
    return right > state.value || (state.null_result && right == state.value);
}

template <LogicalType LT, typename State, typename = guard::Guard>
struct MaxByElement {
    using T = RunTimeCppType<LT>;
    template <size_t N>
    void operator()(State& state, const MaxMinByFixedWidthValues<N>& values, size_t row_num, const T& right) const {
        if (is_new_max(state, right)) {
            assign_fixed_width_result(state, values, row_num, right);
        }
    }
    void operator()(State& state, Column* col, size_t row_num, const T& right) const {
        if (is_new_max(state, right)) {
            bool is_null = col->only_null() || col->is_null(row_num);
            if (is_null) {
                if constexpr (State::not_filter_nulls_flag) {
                    state.value = right;
                    state.buffer_result.clear();
                    state.null_result = true;
                }
            } else {
                state.value = right;
                auto* data_col = ColumnHelper::get_data_column(col);
                state.buffer_result.resize(data_col->serialize_size(row_num));
                data_col->serialize(row_num, state.buffer_result.data());
                state.null_result = false;
            }
        }
    }
    void operator()(State& state, bool is_null, const char* buffer, size_t size, const T& right) const {
        if (right >= state.value) {
            if constexpr (State::not_filter_nulls_flag) {
                state.value = right;
                if (is_null) {
                    state.buffer_result.clear();
                    state.null_result = true;
                } else {
                    state.buffer_result.resize(size);
                    memcpy(state.buffer_result.data(), buffer, size);
                    state.null_result = false;
                }
            } else {
                state.value = right;
                state.buffer_result.resize(size);
                memcpy(state.buffer_result.data(), buffer, size);
                state.null_result = false;
            }
        }
    }
};

template <LogicalType LT, typename State>
struct MaxByElement<LT, State, JsonGuard<LT>> {
    using T = RunTimeCppType<LT>;

    void operator()(State& state, Column* col, size_t row_num, const T& right) const {
        if (*right >= state.value) {
            bool is_null = col->only_null() || col->is_null(row_num);
            if (is_null) {
                if constexpr (State::not_filter_nulls_flag) {
                    AggDataTypeTraits<LT>::assign_value(state.value, right);
                    state.buffer_result.clear();
                    state.null_result = true;
                }
            } else {
                auto* data_col = ColumnHelper::get_data_column(col);
                AggDataTypeTraits<LT>::assign_value(state.value, right);
                state.buffer_result.resize(data_col->serialize_size(row_num));
                data_col->serialize(row_num, state.buffer_result.data());
                state.null_result = false;
            }
        }
    }
    void operator()(State& state, bool is_null, const char* buffer, size_t size, const T& right) const {
        if (*right >= state.value) {
            if constexpr (State::not_filter_nulls_flag) {
                AggDataTypeTraits<LT>::assign_value(state.value, right);
                if (is_null) {
                    state.buffer_result.clear();
                    state.null_result = true;
                } else {
                    state.buffer_result.resize(size);
                    memcpy(state.buffer_result.data(), buffer, size);
                    state.null_result = false;
                }
            } else {
                AggDataTypeTraits<LT>::assign_value(state.value, right);
                state.buffer_result.resize(size);
                memcpy(state.buffer_result.data(), buffer, size);
                state.null_result = false;
            }
        }
    }
};

template <LogicalType LT, typename State, typename = guard::Guard>
struct MinByElement {
    using T = RunTimeCppType<LT>;
    template <size_t N>
    void operator()(State& state, const MaxMinByFixedWidthValues<N>& values, size_t row_num, const T& right) const {
        if (right <= state.value) {
            assign_fixed_width_result(state, values, row_num, right);
        }
    }
    void operator()(State& state, Column* col, size_t row_num, const T& right) const {
        if (right <= state.value) {
            auto is_null = col->only_null() || col->is_null(row_num);
            if (is_null) {
                if constexpr (State::not_filter_nulls_flag) {
                    state.value = right;
                    state.buffer_result.clear();
                    state.null_result = true;
                }
            } else {
                auto* data_col = ColumnHelper::get_data_column(col);
                state.value = right;
                state.buffer_result.resize(data_col->serialize_size(row_num));
                data_col->serialize(row_num, state.buffer_result.data());
                state.null_result = false;
            }
        }
    }
    void operator()(State& state, bool is_null, const char* buffer, size_t size, const T& right) const {
        if (right <= state.value) {
            if constexpr (State::not_filter_nulls_flag) {
                state.value = right;
                if (is_null) {
                    state.buffer_result.clear();
                    state.null_result = true;
                } else {
                    state.buffer_result.resize(size);
                    memcpy(state.buffer_result.data(), buffer, size);
                    state.null_result = false;
                }
            } else {
                state.value = right;
                state.buffer_result.resize(size);
                memcpy(state.buffer_result.data(), buffer, size);
                state.null_result = false;
            }
        }
    }
};

template <LogicalType LT, typename State>
struct MinByElement<LT, State, JsonGuard<LT>> {
    using T = RunTimeCppType<LT>;

    void operator()(State& state, Column* col, size_t row_num, const T& right) const {
        if (*right <= state.value) {
            auto is_null = col->only_null() || col->is_null(row_num);
            if (is_null) {
                if constexpr (State::not_filter_nulls_flag) {
                    AggDataTypeTraits<LT>::assign_value(state.value, right);
                    state.buffer_result.clear();
                    state.null_result = true;
                }
            } else {
                AggDataTypeTraits<LT>::assign_value(state.value, right);
                auto* data_col = ColumnHelper::get_data_column(col);
                state.buffer_result.resize(data_col->serialize_size(row_num));
                data_col->serialize(row_num, state.buffer_result.data());
                state.null_result = false;
            }
        }
    }
    void operator()(State& state, bool is_null, const char* buffer, size_t size, const T& right) const {
        if (*right <= state.value) {
            if constexpr (State::not_filter_nulls_flag) {
                AggDataTypeTraits<LT>::assign_value(state.value, right);
                if (is_null) {
                    state.buffer_result.clear();
                    state.null_result = true;
                } else {
                    state.buffer_result.resize(size);
                    memcpy(state.buffer_result.data(), buffer, size);
                    state.null_result = false;
                }
            } else {
                AggDataTypeTraits<LT>::assign_value(state.value, right);
                state.buffer_result.resize(size);
                memcpy(state.buffer_result.data(), buffer, size);
                state.null_result = false;
            }
        }
    }
};

template <LogicalType LT, bool not_filter_nulls>
struct MaxByAggregateData<LT, not_filter_nulls, StringLTGuard<LT>> {
    static constexpr auto not_filter_nulls_flag = not_filter_nulls;
    raw::RawVector<uint8_t> buffer_result;
    raw::RawVector<uint8_t> buffer;
    int32_t size = -1;
    bool null_result = true;
    bool has_value() const { return size > -1; }
    Slice slice_max() const { return {buffer.data(), buffer.size()}; }
    void reset() {
        buffer_result.clear();
        buffer.clear();
        size = -1;
        null_result = true;
    }
};

template <LogicalType LT, bool not_filter_nulls>
struct MinByAggregateData<LT, not_filter_nulls, StringLTGuard<LT>> {
    static constexpr auto not_filter_nulls_flag = not_filter_nulls;
    raw::RawVector<uint8_t> buffer_result;
    raw::RawVector<uint8_t> buffer;
    int32_t size = -1;
    bool null_result = true;
    bool has_value() const { return size > -1; }
    Slice slice_min() const { return {buffer.data(), buffer.size()}; }
    void reset() {
        buffer_result.clear();
        buffer.clear();
        size = -1;
        null_result = true;
    }
};

template <LogicalType LT, typename State>
struct MaxByElement<LT, State, StringLTGuard<LT>> {
    void operator()(State& state, Column* col, size_t row_num, const Slice& right) const {
        if (!state.has_value() || state.slice_max().compare(right) < 0) {
            bool is_null = col->only_null() || col->is_null(row_num);
            if (is_null) {
                if constexpr (State::not_filter_nulls_flag) {
                    state.buffer.resize(right.size);
                    memcpy(state.buffer.data(), right.data, right.size);
                    state.size = right.size;
                    state.buffer_result.clear();
                    state.null_result = true;
                }
            } else {
                auto* data_col = ColumnHelper::get_data_column(col);
                state.buffer_result.resize(data_col->serialize_size(row_num));
                data_col->serialize(row_num, state.buffer_result.data());
                state.null_result = false;
                state.buffer.resize(right.size);
                memcpy(state.buffer.data(), right.data, right.size);
                state.size = right.size;
            }
        }
    }

    void operator()(State& state, bool is_null, const char* buffer, size_t size, const Slice& right) const {
        if (!state.has_value() || state.slice_max().compare(right) < 0) {
            state.buffer.resize(right.size);
            memcpy(state.buffer.data(), right.data, right.size);
            state.size = right.size;
            if constexpr (State::not_filter_nulls_flag) {
                if (is_null) {
                    state.buffer_result.clear();
                    state.null_result = true;
                } else {
                    state.buffer_result.resize(size);
                    memcpy(state.buffer_result.data(), buffer, size);
                    state.null_result = false;
                }
            } else {
                state.buffer_result.resize(size);
                memcpy(state.buffer_result.data(), buffer, size);
                state.null_result = false;
            }
        }
    }
};

template <LogicalType LT, typename State>
struct MinByElement<LT, State, StringLTGuard<LT>> {
    void operator()(State& state, Column* col, size_t row_num, const Slice& right) const {
        if (!state.has_value() || state.slice_min().compare(right) > 0) {
            bool is_null = col->only_null() || col->is_null(row_num);
            if (is_null) {
                if constexpr (State::not_filter_nulls_flag) {
                    state.buffer_result.clear();
                    state.null_result = true;
                    state.buffer.resize(right.size);
                    memcpy(state.buffer.data(), right.data, right.size);
                    state.size = right.size;
                }
            } else {
                auto* data_col = ColumnHelper::get_data_column(col);
                state.buffer_result.resize(data_col->serialize_size(row_num));
                data_col->serialize(row_num, state.buffer_result.data());
                state.null_result = false;
                state.buffer.resize(right.size);
                memcpy(state.buffer.data(), right.data, right.size);
                state.size = right.size;
            }
        }
    }

    void operator()(State& state, bool is_null, const char* buffer, size_t size, const Slice& right) const {
        if (!state.has_value() || state.slice_min().compare(right) > 0) {
            state.buffer.resize(right.size);
            memcpy(state.buffer.data(), right.data, right.size);
            state.size = right.size;
            if constexpr (State::not_filter_nulls_flag) {
                if (is_null) {
                    state.buffer_result.clear();
                    state.null_result = true;
                } else {
                    state.buffer_result.resize(size);
                    memcpy(state.buffer_result.data(), buffer, size);
                    state.null_result = false;
                }
            } else {
                state.buffer_result.resize(size);
                memcpy(state.buffer_result.data(), buffer, size);
                state.null_result = false;
            }
        }
    }
};

template <LogicalType LT, typename State, class OP, typename T = RunTimeCppType<LT>, typename = guard::Guard>
class MaxMinByAggregateFunction final
        : public AggregateFunctionBatchHelper<State, MaxMinByAggregateFunction<LT, State, OP, T>> {
public:
    using InputColumnType = RunTimeColumnType<LT>;

    void reset(FunctionContext* ctx, const Columns& args, AggDataPtr state) const override {
        this->data(state).reset();
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        if (columns[1]->only_null() || columns[1]->is_null(row_num)) {
            return;
        }

        RunTimeCppType<LT> rhs;
        auto* data_col1 = down_cast<const InputColumnType*>(ColumnHelper::get_data_column(columns[1]));
        if (columns[1]->is_constant()) {
            rhs = data_col1->immutable_data()[0];
        } else {
            rhs = data_col1->immutable_data()[row_num];
        }
        // A constant value column holds a single row.
        OP()(this->data(state), (Column*)columns[0], columns[0]->is_constant() ? 0 : row_num, rhs);
    }

    // The batch updates look up the column compared on, and a fixed-width value column, once: update() unwraps them
    // with virtual calls for every row.
    void update_batch(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                      AggDataPtr* states) const override {
        _update_rows(
                columns, [states, state_offset](size_t i) { return states[i] + state_offset; },
                [chunk_size](auto&& row) {
                    for (size_t i = 0; i < chunk_size; ++i) {
                        row(i);
                    }
                });
    }

    void update_batch_selectively(FunctionContext* ctx, size_t chunk_size, size_t state_offset, const Column** columns,
                                  AggDataPtr* states, const Filter& filter) const override {
        _update_rows(
                columns, [states, state_offset](size_t i) { return states[i] + state_offset; },
                [&filter, chunk_size](auto&& row) { agg_selective::for_each_selected(filter, chunk_size, row); });
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        _update_rows(
                columns, [state](size_t) { return state; },
                [chunk_size](auto&& row) {
                    for (size_t i = 0; i < chunk_size; ++i) {
                        row(i);
                    }
                });
    }

    void update_batch_single_state_with_frame(FunctionContext* ctx, AggDataPtr __restrict state, const Column** columns,
                                              int64_t peer_group_start, int64_t peer_group_end, int64_t frame_start,
                                              int64_t frame_end) const override {
        for (size_t i = frame_start; i < frame_end; ++i) {
            update(ctx, columns, state, i);
        }
    }

    bool support_nullable_immediate_input() const override { return true; }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        Slice src;
        if (column->only_null() || column->is_null(row_num)) {
            return;
        }
        auto* data_column = ColumnHelper::get_data_column(column);
        const auto* binary_column = down_cast<const BinaryColumn*>(data_column);
        src = binary_column->get_slice(row_num);

        if constexpr (LT != TYPE_JSON) {
            T value;
            auto p = src.data;
            memcpy(&value, p, sizeof(T));
            p += sizeof(T);
            bool null_result = false;
            if constexpr (State::not_filter_nulls_flag) {
                null_result = (*p == 1);
                p += 1;
            }
            OP()(this->data(state), null_result, p, src.size - (p - src.data), value);
        } else {
            // it seems wrong, FE has forbidden max_by(t, JSON)
            JsonValue value(src);
            size_t value_size = value.serialize_size();
            auto* p = src.data;
            p += value_size;
            bool null_result = false;
            if constexpr (State::not_filter_nulls_flag) {
                null_result = (*p == 1);
                p += 1;
            }
            OP()(this->data(state), null_result, src.data + value_size, src.size - (p - src.data), &value);
        }
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        raw::RawVector<uint8_t> buffer;
        if constexpr (LT != TYPE_JSON) {
            size_t value_size = sizeof(T);
            size_t buffer_size = this->data(state).buffer_result.size() + value_size;
            if constexpr (State::not_filter_nulls_flag) {
                buffer_size += 1;
            }
            buffer.resize(buffer_size);
            auto* p = buffer.data();
            memcpy(p, &(this->data(state).value), value_size);
            p += value_size;
            if constexpr (State::not_filter_nulls_flag) {
                *p = (this->data(state).null_result ? 1 : 0);
                p += 1;
            }
            memcpy(p, this->data(state).buffer_result.data(), this->data(state).buffer_result.size());
        } else {
            size_t value_size = this->data(state).value.serialize_size();
            size_t buffer_size = this->data(state).buffer_result.size() + value_size;
            if constexpr (State::not_filter_nulls_flag) {
                buffer_size += 1;
            }
            buffer.resize(buffer_size);
            auto* p = buffer.data();
            this->data(state).value.serialize(p);
            p += value_size;
            if constexpr (State::not_filter_nulls_flag) {
                *p = (this->data(state).null_result ? 1 : 0);
                p += 1;
            }
            memcpy(p, this->data(state).buffer_result.data(), this->data(state).buffer_result.size());
        }
        if (to->is_nullable()) {
            auto* column = down_cast<NullableColumn*>(to);
            if (this->data(state).buffer_result.size() == 0 && !State::not_filter_nulls_flag) {
                column->append_default();
            } else {
                down_cast<BinaryColumn*>(column->data_column_raw_ptr())->append(Slice(buffer.data(), buffer.size()));
                column->null_column_data().push_back(0);
            }
        } else {
            auto* column = down_cast<BinaryColumn*>(to);
            column->append(Slice(buffer.data(), buffer.size()));
        }
    }

    // A skipped row gets a NULL key, which convert_to_serialize_format() turns into a NULL intermediate without
    // serializing the row.
    void convert_to_serialize_format_selectively(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                                 NullColumn::MutablePtr skipped, MutableColumnPtr& dst) const override {
        Columns args = src;
        args[1] = agg_helpers::add_nulls(chunk_size, src[1].get(), std::move(skipped));
        convert_to_serialize_format(ctx, args, chunk_size, dst);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        if (src[1]->only_null()) {
            DCHECK(dst->is_nullable());
            dst->append_default(chunk_size);
            return;
        }

        const auto* col_maxmin = down_cast<const InputColumnType*>(ColumnHelper::get_data_column(src[1].get()));
        const auto maxmin_datas = col_maxmin->immutable_data();
        BinaryColumn* result = nullptr;
        if (dst->is_nullable()) {
            auto* dst_nullable_column = down_cast<NullableColumn*>(dst.get());
            result = down_cast<BinaryColumn*>(dst_nullable_column->data_column_raw_ptr());

            if (src[1]->is_nullable()) {
                auto null_column_data = down_cast<const NullableColumn*>(src[1].get())->immutable_null_column_data();
                dst_nullable_column->null_column_data().assign(null_column_data.begin(), null_column_data.end());
            } else {
                dst_nullable_column->null_column_data().resize(chunk_size, 0);
            }
        } else {
            result = down_cast<BinaryColumn*>(dst.get());
        }

        Bytes& bytes = result->get_bytes();
        result->get_offset().resize(chunk_size + 1);

        // A constant sort key holds a single row.
        const bool is_const_key = src[1]->is_constant();
        size_t old_size = bytes.size();
        size_t new_size = old_size;
        for (size_t i = 0; i < chunk_size; ++i) {
            if (src[1]->is_null(i)) {
                result->get_offset().set(i + 1, old_size);
                DCHECK(dst->is_nullable());
                down_cast<NullableColumn*>(dst.get())->set_has_null(true);
            } else {
                auto is_null = src[0]->only_null() || src[0]->is_null(i);
                T value = maxmin_datas[is_const_key ? 0 : i];
                if (is_null) {
                    if constexpr (State::not_filter_nulls_flag) {
                        new_size = old_size + sizeof(T) + 1;
                        bytes.resize(new_size);
                        auto* p = bytes.data() + old_size;
                        memcpy(p, &value, sizeof(T));
                        p += sizeof(T);
                        *p = 1;
                    } else {
                        auto* dst_nullable_column = down_cast<NullableColumn*>(dst.get());
                        auto& dst_nulls = dst_nullable_column->null_column_data();
                        dst_nulls[i] = DATUM_NULL;
                        dst_nullable_column->set_has_null(true);
                    }
                } else {
                    auto* data_column = ColumnHelper::get_data_column(src[0].get());
                    size_t serde_size = data_column->serialize_size(i);
                    if constexpr (LT != TYPE_JSON) {
                        new_size = old_size + sizeof(T) + serde_size;
                        if constexpr (State::not_filter_nulls_flag) {
                            new_size += 1;
                        }
                        bytes.resize(new_size);
                        auto* p = bytes.data() + old_size;
                        memcpy(p, &value, sizeof(T));
                        p += sizeof(T);
                        if constexpr (State::not_filter_nulls_flag) {
                            *p = 0;
                            p += 1;
                        }
                        data_column->serialize(i, p);
                    } else {
                        size_t value_size = value->serialize_size();
                        new_size = old_size + value_size + serde_size;
                        if constexpr (State::not_filter_nulls_flag) {
                            new_size += 1;
                        }
                        bytes.resize(new_size);
                        auto* p = bytes.data() + old_size;
                        value->serialize(p);
                        p += value_size;
                        if constexpr (State::not_filter_nulls_flag) {
                            *p = 0;
                            p += 1;
                        }
                        data_column->serialize(i, p);
                    }
                }
                result->get_offset().set(i + 1, new_size);
                old_size = new_size;
            }
        }
    }

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        if constexpr (State::not_filter_nulls_flag) {
            if (this->data(state).null_result) {
                DCHECK(to->is_nullable());
                to->append_default();
            } else {
                if (to->is_nullable()) {
                    down_cast<NullableColumn*>(to)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                }
                ColumnHelper::get_data_column(to)->deserialize_and_append(this->data(state).buffer_result.data());
            }
        } else {
            if (this->data(state).buffer_result.empty()) {
                to->append_default();
            } else {
                if (to->is_nullable()) {
                    down_cast<NullableColumn*>(to)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                }
                ColumnHelper::get_data_column(to)->deserialize_and_append(this->data(state).buffer_result.data());
            }
        }
    }

    void get_values(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* dst, size_t start,
                    size_t end) const override {
        dst->resize(start);
        if constexpr (State::not_filter_nulls_flag) {
            if (this->data(state).null_result) {
                DCHECK(dst->is_nullable());
                for (size_t i = start; i < end; ++i) {
                    dst->append_default();
                }
            } else {
                if (dst->is_nullable()) {
                    for (size_t i = start; i < end; ++i) {
                        down_cast<NullableColumn*>(dst)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                    }
                }
                for (size_t i = start; i < end; ++i) {
                    ColumnHelper::get_data_column(dst)->deserialize_and_append(this->data(state).buffer_result.data());
                }
            }
        } else {
            if (this->data(state).buffer_result.empty()) {
                for (size_t i = start; i < end; ++i) {
                    dst->append_default();
                }
            } else {
                if (dst->is_nullable()) {
                    for (size_t i = start; i < end; ++i) {
                        down_cast<NullableColumn*>(dst)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                    }
                }
                for (size_t i = start; i < end; ++i) {
                    ColumnHelper::get_data_column(dst)->deserialize_and_append(this->data(state).buffer_result.data());
                }
            }
        }
    }

    std::string get_name() const override { return "maxmin_by"; }

private:
    // Calls OP for the rows for_each visits, skipping a NULL in the column compared on, as update() does.
    template <typename StateOf, typename ForEach>
    void _update_rows(const Column** columns, StateOf state_of, ForEach for_each) const {
        const Column* by = columns[1];
        // A constant NULL may wrap a column of another type, and no row of it updates the state.
        if (by->only_null()) {
            return;
        }
        const auto* by_column = down_cast<const InputColumnType*>(ColumnHelper::get_data_column(by));
        const auto& by_data = by_column->immutable_data();
        const uint8_t* nulls = ColumnHelper::get_null_data_ptr(by);
        const bool is_const = by->is_constant();
        if constexpr (LT != TYPE_JSON) {
            MaxMinByFixedWidthVisitor values;
            (void)columns[0]->accept(&values);
            switch (values.width) {
#define UPDATE_WITH_WIDTH(N)                                                                                    \
    case N:                                                                                                     \
        return _update_rows_with(MaxMinByFixedWidthValues<N>{values.data, values.nulls}, false, by_data, nulls, \
                                 is_const, state_of, for_each);
                UPDATE_WITH_WIDTH(1)
                UPDATE_WITH_WIDTH(2)
                UPDATE_WITH_WIDTH(4)
                UPDATE_WITH_WIDTH(8)
                UPDATE_WITH_WIDTH(16)
                UPDATE_WITH_WIDTH(32)
#undef UPDATE_WITH_WIDTH
            default:
                break;
            }
        }
        _update_rows_with((Column*)columns[0], columns[0]->is_constant(), by_data, nulls, is_const, state_of, for_each);
    }

    template <typename Values, typename KeyData, typename StateOf, typename ForEach>
    void _update_rows_with(Values values, bool is_const_value, const KeyData& by_data, const uint8_t* nulls,
                           bool is_const, StateOf state_of, ForEach for_each) const {
        for_each([&](size_t i) {
            const size_t idx = is_const ? 0 : i;
            if (nulls == nullptr || !nulls[idx]) {
                OP()(this->data(state_of(i)), values, is_const_value ? 0 : i, by_data[idx]);
            }
        });
    }
};

template <LogicalType LT, typename State, class OP>
class MaxMinByAggregateFunction<LT, State, OP, RunTimeCppType<LT>, StringLTGuard<LT>> final
        : public AggregateFunctionBatchHelper<State, MaxMinByAggregateFunction<LT, State, OP, RunTimeCppType<LT>>> {
public:
    void reset(FunctionContext* ctx, const Columns& args, AggDataPtr __restrict state) const override {
        this->data(state).reset();
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        if (columns[1]->only_null() || columns[1]->is_null(row_num)) {
            return;
        }
        Slice rhs = GetContainer<LT>::get_data(columns[1], row_num);
        // A constant value column holds a single row.
        OP()(this->data(state), (Column*)columns[0], columns[0]->is_constant() ? 0 : row_num, rhs);
    }

    void update_batch_single_state_with_frame(FunctionContext* ctx, AggDataPtr __restrict state, const Column** columns,
                                              int64_t peer_group_start, int64_t peer_group_end, int64_t frame_start,
                                              int64_t frame_end) const override {
        for (size_t i = frame_start; i < frame_end; ++i) {
            update(ctx, columns, state, i);
        }
    }

    bool support_nullable_immediate_input() const override { return true; }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        if (column->only_null() || column->is_null(row_num)) {
            return;
        }
        auto* data_column = ColumnHelper::get_data_column(column);
        const auto* binary_column = down_cast<const BinaryColumn*>(data_column);
        Slice src = binary_column->get_slice(row_num);

        size_t value_size;
        const char* p = src.get_data();
        memcpy(&value_size, p, sizeof(size_t));
        if (value_size == -1) return;
        p += sizeof(size_t);
        Slice value(p, value_size);
        p += value_size;
        bool null_result = false;
        if constexpr (State::not_filter_nulls_flag) {
            null_result = (*p == 1);
            p += 1;
        }
        size_t state_size;
        memcpy(&state_size, p, sizeof(size_t));
        p += sizeof(size_t);
        OP()(this->data(state), null_result, p, state_size, value);
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        raw::RawVector<uint8_t> buffer;
        size_t result_size = this->data(state).buffer_result.size();
        size_t value_size = this->data(state).buffer.size();

        if (!this->data(state).has_value()) {
            size_t temp = -1;
            buffer.resize(sizeof(size_t));
            memcpy(buffer.data(), &temp, sizeof(size_t));
        } else {
            auto buffer_size = result_size + value_size + 2 * sizeof(size_t);
            if constexpr (State::not_filter_nulls_flag) {
                buffer_size += 1;
            }
            buffer.resize(buffer_size);
            unsigned char* p = buffer.data();
            memcpy(p, &value_size, sizeof(size_t));
            p += sizeof(size_t);
            memcpy(p, this->data(state).buffer.data(), value_size);
            p += value_size;
            if constexpr (State::not_filter_nulls_flag) {
                *p = (this->data(state).null_result ? 1 : 0);
                p += 1;
            }
            memcpy(p, &result_size, sizeof(size_t));
            p += sizeof(size_t);
            memcpy(p, this->data(state).buffer_result.data(), result_size);
        }

        if (to->is_nullable()) {
            auto* column = down_cast<NullableColumn*>(to);
            if (!this->data(state).has_value()) {
                column->append_default();
            } else {
                down_cast<BinaryColumn*>(column->data_column_raw_ptr())->append(Slice(buffer.data(), buffer.size()));
                column->null_column_data().push_back(0);
            }
        } else {
            auto* column = down_cast<BinaryColumn*>(to);
            column->append(Slice(buffer.data(), buffer.size()));
        }
    }

    // A skipped row gets a NULL key, which convert_to_serialize_format() turns into a NULL intermediate without
    // serializing the row.
    void convert_to_serialize_format_selectively(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                                 NullColumn::MutablePtr skipped, MutableColumnPtr& dst) const override {
        Columns args = src;
        args[1] = agg_helpers::add_nulls(chunk_size, src[1].get(), std::move(skipped));
        convert_to_serialize_format(ctx, args, chunk_size, dst);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        if (src[1]->only_null()) {
            DCHECK(dst->is_nullable());
            dst->append_default(chunk_size);
            return;
        }
        const BinaryColumn* col_maxmin = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(src[1].get()));

        BinaryColumn* result = nullptr;
        if (dst->is_nullable()) {
            auto* dst_nullable_column = down_cast<NullableColumn*>(dst.get());
            result = down_cast<BinaryColumn*>(dst_nullable_column->data_column_raw_ptr());

            if (src[1]->is_nullable()) {
                auto null_datas = down_cast<const NullableColumn*>(src[1].get())->immutable_null_column_data();
                dst_nullable_column->null_column_data().assign(null_datas.begin(), null_datas.end());

            } else {
                dst_nullable_column->null_column_data().resize(chunk_size, 0);
            }
        } else {
            result = down_cast<BinaryColumn*>(dst.get());
        }

        Bytes& bytes = result->get_bytes();
        result->get_offset().resize(chunk_size + 1);

        // A constant sort key holds a single row.
        const bool is_const_key = src[1]->is_constant();
        size_t old_size = bytes.size();
        for (size_t i = 0; i < chunk_size; ++i) {
            if (src[1]->is_null(i)) {
                auto* dst_nullable_column = down_cast<NullableColumn*>(dst.get());
                dst_nullable_column->set_has_null(true);
                result->get_offset().set(i + 1, old_size);
            } else {
                size_t new_size = old_size;
                auto is_null = src[0]->only_null() || src[0]->is_null(i);
                if (is_null) {
                    if constexpr (State::not_filter_nulls_flag) {
                        Slice value = col_maxmin->get_slice(is_const_key ? 0 : i);
                        size_t value_size = value.size;
                        new_size = old_size + sizeof(size_t) + value_size + 1;
                        bytes.resize(new_size);
                        auto* p = bytes.data() + old_size;
                        memcpy(p, &value_size, sizeof(size_t));
                        p += sizeof(size_t);
                        memcpy(p, value.get_data(), value_size);
                        p += value_size;
                        *p = 1;
                    } else {
                        auto* dst_nullable_column = down_cast<NullableColumn*>(dst.get());
                        auto& dst_nulls = dst_nullable_column->null_column_data();
                        dst_nulls[i] = DATUM_NULL;
                        dst_nullable_column->set_has_null(true);
                    }
                } else {
                    Slice value = col_maxmin->get_slice(is_const_key ? 0 : i);
                    size_t value_size = value.size;
                    auto* data_column = ColumnHelper::get_data_column(src[0].get());
                    size_t serde_size = data_column->serialize_size(i);
                    new_size = old_size + 2 * sizeof(size_t) + value_size + serde_size;
                    if constexpr (State::not_filter_nulls_flag) {
                        new_size += 1;
                    }
                    bytes.resize(new_size);
                    unsigned char* p = bytes.data() + old_size;
                    memcpy(p, &value_size, sizeof(size_t));
                    p += sizeof(size_t);
                    memcpy(p, value.data, value_size);
                    p += value_size;
                    if constexpr (State::not_filter_nulls_flag) {
                        *p = 0;
                        p += 1;
                    }
                    memcpy(p, &serde_size, sizeof(size_t));
                    p += sizeof(size_t);
                    data_column->serialize(i, p);
                }
                result->get_offset().set(i + 1, new_size);
                old_size = new_size;
            }
        }
    }

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        if constexpr (State::not_filter_nulls_flag) {
            if (this->data(state).null_result) {
                DCHECK(to->is_nullable());
                to->append_default();
            } else {
                if (to->is_nullable()) {
                    down_cast<NullableColumn*>(to)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                }
                ColumnHelper::get_data_column(to)->deserialize_and_append(this->data(state).buffer_result.data());
            }
        } else {
            if (this->data(state).buffer_result.empty()) {
                to->append_default();
            } else {
                if (to->is_nullable()) {
                    down_cast<NullableColumn*>(to)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                }
                ColumnHelper::get_data_column(to)->deserialize_and_append(this->data(state).buffer_result.data());
            }
        }
    }

    void get_values(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* dst, size_t start,
                    size_t end) const override {
        dst->resize(start);
        if constexpr (State::not_filter_nulls_flag) {
            if (this->data(state).null_result) {
                DCHECK(dst->is_nullable());
                for (size_t i = start; i < end; ++i) {
                    dst->append_default();
                }
            } else {
                if (dst->is_nullable()) {
                    for (size_t i = start; i < end; ++i) {
                        down_cast<NullableColumn*>(dst)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                    }
                }
                for (size_t i = start; i < end; ++i) {
                    ColumnHelper::get_data_column(dst)->deserialize_and_append(this->data(state).buffer_result.data());
                }
            }
        } else {
            if (this->data(state).buffer_result.empty()) {
                for (size_t i = start; i < end; ++i) {
                    dst->append_default();
                }
            } else {
                if (dst->is_nullable()) {
                    for (size_t i = start; i < end; ++i) {
                        down_cast<NullableColumn*>(dst)->null_column_raw_ptr()->append(DATUM_NOT_NULL);
                    }
                }
                for (size_t i = start; i < end; ++i) {
                    ColumnHelper::get_data_column(dst)->deserialize_and_append(this->data(state).buffer_result.data());
                }
            }
        }
    }

    std::string get_name() const override { return "maxmin_by"; }
};

} // namespace starrocks
