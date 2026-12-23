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

#include <cmath>
#include <string>
#include <vector>

#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/object_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/intersect_count_state.h"
#include "exprs/function_context.h"
#include "gutil/casts.h"
#include "types/bitmap_value.h"

namespace starrocks {
template <typename T>
struct BitmapIntersectAggregateState {
    mutable BitmapIntersect<T> intersect;
    bool initial = false;
};

template <LogicalType LT>
struct BitmapIntersectInternalKey {
    using InternalKeyType = RunTimeCppType<LT>;
};

template <>
struct BitmapIntersectInternalKey<TYPE_VARCHAR> {
    using InternalKeyType = std::string;
};

template <>
struct BitmapIntersectInternalKey<TYPE_CHAR> {
    using InternalKeyType = std::string;
};

template <LogicalType LT>
using BitmapRuntimeCppType = typename BitmapIntersectInternalKey<LT>::InternalKeyType;

// What a BitmapIntersect state finalizes to. All of these share the same input layout
// (bitmap_column, column_to_filter, filter_value...) and the same intermediate format; only the result differs.
enum class BitmapIntersectResult {
    // intersect_count: cardinality of the intersection of all filter values' bitmaps.
    COUNT,
    // orthogonal_bitmap_intersect: the intersection itself.
    INTERSECT,
    // orthogonal_bitmap_difference: bitmap of the first filter value minus the intersection.
    DIFFERENCE,
    // bitmap_intersect_count_each_column: [count(v1), count(v1 & v2), ..., count(v1 & vn)].
    INTERSECT_COUNT_EACH,
    // bitmap_difference_count_each_column: [count(v1), count(v1 - v2), ..., count(v1 - vn)].
    DIFFERENCE_COUNT_EACH,
};

template <LogicalType LT, BitmapIntersectResult Result>
class KeyedBitmapIntersectAggregateFunction final
        : public AggregateFunctionBatchHelper<BitmapIntersectAggregateState<BitmapRuntimeCppType<LT>>,
                                              KeyedBitmapIntersectAggregateFunction<LT, Result>> {
public:
    using T = BitmapRuntimeCppType<LT>;
    using InputColumnType = RunTimeColumnType<LT>;

    void reset(FunctionContext* ctx, const Columns& args, AggDataPtr state) const override {}

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        DCHECK(columns[0]->is_object());

        auto& intersect = this->data(state).intersect;
        if (!this->data(state).initial) {
            for (int i = 2; i < ctx->get_num_constant_columns(); ++i) {
                intersect.add_key(_to_key(ColumnHelper::get_const_value<LT>(ctx->get_constant_column(i))));
            }
            this->data(state).initial = true;
        }

        const auto* bitmap_column = down_cast<const BitmapColumn*>(columns[0]);

        // based on NullableAggregateFunctionVariadic.
        const auto* key_column = down_cast<const InputColumnType*>(columns[1]);

        auto bitmap_value = bitmap_column->get_pool()[row_num];
        auto key_value = GetContainer<LT>::get_data(key_column)[row_num];
        intersect.update(_to_key(key_value), bitmap_value);
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        auto& intersect = this->data(state).intersect;
        Slice slice = column->get(row_num).get_slice();
        intersect.merge(BitmapIntersect<T>((char*)slice.data));
    }

    void serialize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        DCHECK(to->is_binary());
        auto& intersect = this->data(state).intersect;

        auto* column = down_cast<BinaryColumn*>(to);
        Bytes& bytes = column->get_bytes();

        size_t old_size = bytes.size();
        size_t new_size = old_size + intersect.size();
        bytes.resize(new_size);

        intersect.serialize(reinterpret_cast<char*>(bytes.data() + old_size));

        column->get_offset().emplace_back(new_size);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        DCHECK(src[0]->is_object());

        // initial keys in BitmapIntersect.
        BitmapIntersect<T> intersect;
        for (int i = 2; i < src.size(); ++i) {
            intersect.add_key(_to_key(ColumnHelper::get_const_value<LT>(src[i])));
        }

        const auto* bitmap_column = down_cast<const BitmapColumn*>(src[0].get());
        const auto* key_column = down_cast<const InputColumnType*>(src[1].get());

        // compute bytes for serialization for this chunk.
        size_t new_size = 0;
        std::vector<BitmapIntersect<T>> intersect_chunks;
        intersect_chunks.reserve(chunk_size);
        for (int i = 0; i < chunk_size; ++i) {
            BitmapIntersect<T> intersect_per_row(intersect);

            auto bitmap_value = bitmap_column->get_pool()[i];
            auto key_value = GetContainer<LT>::get_data(key_column)[i];
            intersect_per_row.update(_to_key(key_value), bitmap_value);

            new_size += intersect_per_row.size();

            // intersect_per_row has one bitmapValue at most.
            // Or has one empty bitmap.
            intersect_chunks.emplace_back(intersect_per_row);
        }

        auto* dst_column = down_cast<BinaryColumn*>(dst.get());
        Bytes& bytes = dst_column->get_bytes();
        size_t old_size = bytes.size();
        const size_t final_size = old_size + new_size;
        bytes.resize(final_size);
        auto& offsets = dst_column->get_offset();
        offsets.resize(chunk_size + 1);

        // serialize for every row of this chunk.
        for (int i = 0; i < chunk_size; ++i) {
            auto& intersect = intersect_chunks[i];
            intersect.serialize(reinterpret_cast<char*>(bytes.data() + old_size));
            old_size += intersect.size();
            offsets.set(i + 1, old_size);
        }
    }

    void finalize_to_column(FunctionContext* ctx, ConstAggDataPtr __restrict state, Column* to) const override {
        const auto& intersect = this->data(state).intersect;
        if constexpr (Result == BitmapIntersectResult::COUNT) {
            down_cast<Int64Column*>(to)->append(intersect.intersect_count());
        } else if constexpr (Result == BitmapIntersectResult::INTERSECT) {
            down_cast<BitmapColumn*>(to)->append(intersect.intersect());
        } else {
            // These results depend on the order of the filter values, which the state (a map keyed by filter
            // value) does not keep, so read them back from the constant arguments.
            const int first = _first_filter_value_index(ctx);
            const int num_constants = ctx->get_num_constant_columns();
            if (first >= num_constants) {
                DCHECK(false) << get_name() << " finalized without its filter values";
                to->append_default();
                return;
            }
            BitmapValue head = _bitmap_of_constant(ctx, intersect, first);

            if constexpr (Result == BitmapIntersectResult::DIFFERENCE) {
                head -= intersect.intersect();
                down_cast<BitmapColumn*>(to)->append(std::move(head));
            } else {
                const int64_t head_count = head.cardinality();
                DatumArray result;
                result.reserve(num_constants - first);
                result.emplace_back(head_count);
                for (int i = first + 1; i < num_constants; ++i) {
                    BitmapValue common = head;
                    common &= _bitmap_of_constant(ctx, intersect, i);
                    const int64_t common_count = common.cardinality();
                    if constexpr (Result == BitmapIntersectResult::INTERSECT_COUNT_EACH) {
                        result.emplace_back(common_count);
                    } else {
                        result.emplace_back(head_count - common_count);
                    }
                }
                down_cast<ArrayColumn*>(to)->append_datum(result);
            }
        }
    }

    std::string get_name() const override {
        switch (Result) {
        case BitmapIntersectResult::COUNT:
            return "intersect count";
        case BitmapIntersectResult::INTERSECT:
            return "orthogonal bitmap intersect";
        case BitmapIntersectResult::DIFFERENCE:
            return "orthogonal bitmap difference";
        case BitmapIntersectResult::INTERSECT_COUNT_EACH:
            return "bitmap intersect count each column";
        case BitmapIntersectResult::DIFFERENCE_COUNT_EACH:
            return "bitmap difference count each column";
        }
        return "";
    }

private:
    static T _to_key(const RunTimeCppType<LT>& value) {
        if constexpr (lt_is_string_or_binary<LT>) {
            return std::string(value.data, value.size);
        } else {
            return value;
        }
    }

    // The constant columns follow the argument list of the phase that runs this function. The update phase sees
    // (bitmap_column, column_to_filter, v1, ..., vn); the merge phase sees (intermediate, v1, ..., vn) because the
    // planner re-appends only the constant arguments after the intermediate column. column_to_filter is never a
    // constant (the analyzer rejects it), so a constant at index 1 means this is the merge phase.
    static int _first_filter_value_index(FunctionContext* ctx) { return ctx->is_constant_column(1) ? 1 : 2; }

    static BitmapValue _bitmap_of_constant(FunctionContext* ctx, const BitmapIntersect<T>& intersect, int index) {
        const BitmapValue* bitmap =
                intersect.find(_to_key(ColumnHelper::get_const_value<LT>(ctx->get_constant_column(index))));
        return bitmap == nullptr ? BitmapValue() : *bitmap;
    }
};

template <LogicalType LT>
using IntersectCountAggregateFunction = KeyedBitmapIntersectAggregateFunction<LT, BitmapIntersectResult::COUNT>;

} // namespace starrocks
