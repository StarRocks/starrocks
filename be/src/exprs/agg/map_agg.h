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

#include "base/phmap/phmap.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/hash_set.h"
#include "column/map_column.h"
#include "column/runtime_type_traits.h"
#include "exprs/agg/aggregate.h"
#include "exprs/function_context.h"
#include "exprs/function_helper.h"
#include "gutil/casts.h"
#include "runtime/mem_pool.h"
#include "types/logical_type.h"

namespace starrocks {

template <LogicalType KT, typename MyHashMap = std::map<int, size_t>>
struct MapAggAggregateFunctionState : public AggregateFunctionEmptyState {
    using KeyColumnType = RunTimeColumnType<KT>;
    using KeyType = typename SliceHashSet::key_type;

    MyHashMap hash_map;
    // Use column to store the values in case that the reference of the Slices disappears.
    MutableColumnPtr value_column;
    bool use_datum = false;

    void append_value(const Column& column, const Column& source, size_t row, bool is_constant) {
        if (use_datum) {
            value_column->append_datum(column.get(row));
        } else {
            value_column->append(source, is_constant ? 0 : row, 1);
        }
    }

    void update(MemPool* mem_pool, const KeyColumnType& arg_key_column, const Column& arg_value_column, size_t offset,
                size_t count) {
        const bool is_constant = !use_datum && arg_value_column.is_constant();
        const auto* source = &arg_value_column;
        if (is_constant && !source->only_null()) {
            source = down_cast<const ConstColumn*>(source)->data_column().get();
        }
        if constexpr (!lt_is_string<KT>) {
            auto key_datas = arg_key_column.immutable_data();
            for (int i = offset; i < offset + count; i++) {
                auto key = key_datas[i];
                if (!hash_map.contains(key)) {
                    append_value(arg_value_column, *source, i, is_constant);
                    hash_map.emplace(key, value_column->size() - 1);
                }
            }
        } else {
            for (int i = offset; i < offset + count; i++) {
                auto raw_key = arg_key_column.get_slice(i);
                KeyType key(raw_key);
                if (!hash_map.contains(key)) {
                    uint8_t* pos = mem_pool->allocate_with_reserve(key.size, SLICE_MEMEQUAL_OVERFLOW_PADDING);
                    memcpy(pos, key.data, key.size);
                    append_value(arg_value_column, *source, i, is_constant);
                    hash_map.emplace(Slice(pos, key.size), value_column->size() - 1);
                }
            }
        }
    }
};

template <LogicalType KT, typename MyHashMap = std::map<int, size_t>>
class MapAggAggregateFunction final : public AggregateFunctionBatchHelper<MapAggAggregateFunctionState<KT, MyHashMap>,
                                                                          MapAggAggregateFunction<KT, MyHashMap>> {
public:
    using KeyColumnType = RunTimeColumnType<KT>;

    void create(FunctionContext* ctx, AggDataPtr __restrict ptr) const override {
        auto* state = new (ptr) MapAggAggregateFunctionState<KT, MyHashMap>;
        state->value_column = FunctionHelper::create_column(*ctx->get_arg_type(1), true);
        const LogicalType value_type = ctx->get_arg_type(1)->type;
        state->use_datum = get_size_of_fixed_length_type(value_type) != 0 || is_string_type(value_type) ||
                           is_binary_type(value_type);
    }

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        // Key could not be null.
        if ((columns[0]->is_nullable() && columns[0]->is_null(row_num)) || columns[0]->only_null()) {
            return;
        }
        const auto& key_column = down_cast<const KeyColumnType&>(*ColumnHelper::get_data_column(columns[0]));
        this->data(state).update(ctx->mem_pool(), key_column, *columns[1], row_num, 1);
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        auto map_column = down_cast<const MapColumn*>(ColumnHelper::get_data_column(column));
        auto& offsets = map_column->offsets().immutable_data();
        if (offsets[row_num + 1] > offsets[row_num]) {
            this->data(state).update(
                    ctx->mem_pool(),
                    *down_cast<const KeyColumnType*>(ColumnHelper::get_data_column(map_column->keys_column().get())),
                    map_column->values(), offsets[row_num], offsets[row_num + 1] - offsets[row_num]);
        }
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        auto& state_impl = this->data(state);
        auto* map_column = down_cast<MapColumn*>(ColumnHelper::get_data_column(to));

        auto elem_size = state_impl.hash_map.size();
        auto* key_column = down_cast<KeyColumnType*>(ColumnHelper::get_data_column(map_column->keys_column_raw_ptr()));
        Buffer<uint32_t> indexes;
        indexes.reserve(elem_size);
        for (const auto& entry : state_impl.hash_map) {
            if constexpr (lt_is_string<KT>) {
                key_column->append(Slice(entry.first.data, entry.first.size));
            } else {
                key_column->append(entry.first);
            }
            indexes.push_back(entry.second);
        }
        map_column->values_column_raw_ptr()->append_selective(*state_impl.value_column, indexes.data(), 0, elem_size);

        if (to->is_nullable()) {
            down_cast<NullableColumn*>(to)->null_column_data().emplace_back(0);
        }
        if (map_column->keys_column()->is_nullable()) {
            // Key could not be NULL.
            auto* nullable_column = down_cast<NullableColumn*>(map_column->keys_column_raw_ptr());
            nullable_column->null_column_data().resize(nullable_column->null_column_data().size() + elem_size);
        }

        auto* offsets_col = map_column->offsets_column_raw_ptr();
        offsets_col->append(offsets_col->immutable_data().back() + elem_size);
    }

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        serialize_to_column(ctx, state, to);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        auto* column = down_cast<MapColumn*>(ColumnHelper::get_data_column(dst.get()));
        auto* key_column = column->keys_column_raw_ptr();
        auto* value_column = column->values_column_raw_ptr();
        auto* offsets_col = column->offsets_column_raw_ptr();
        // A constant value column holds a single row. An only-null one is appended as is: its data column does not have
        // the type of the values.
        const bool is_const_value = src[1]->is_constant() && !src[1]->only_null();
        const Column* value_source =
                is_const_value ? down_cast<const ConstColumn*>(src[1].get())->data_column().get() : src[1].get();
        for (size_t i = 0; i < chunk_size; i++) {
            if ((src[0]->is_nullable() && src[0]->is_null(i)) || src[0]->only_null()) {
                offsets_col->append(offsets_col->immutable_data().back());
                continue;
            }
            key_column->append(*src[0], i, 1);
            value_column->append(*value_source, is_const_value ? 0 : i, 1);
            offsets_col->append(offsets_col->immutable_data().back() + 1);
        }
        if (dst->is_nullable()) {
            down_cast<NullableColumn*>(dst.get())->null_column_data().resize(column->size());
        }
    }

    std::string get_name() const override { return "map_agg"; }
};

} // namespace starrocks
