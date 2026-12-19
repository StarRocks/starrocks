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

#include <algorithm>
#include <vector>

#include "base/stats/ndv_estimator.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/datum_convert.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/aggregate_traits.h"
#include "gutil/casts.h"
#include "runtime/type_info_allocator_adapter.h"
#include "simdjson.h"
#include "types/type_info.h"

namespace starrocks {

template <LogicalType LT>
struct Bucket {
    using RefType = AggDataRefType<LT>;
    using ValueType = AggDataValueType<LT>;

    static Bucket from_json(simdjson::ondemand::array bucket_json, const FunctionContext::TypeDesc* type_desc,
                            MemPool* mem_pool) {
        TypeInfoPtr type_info = get_type_info(LT, type_desc->precision, type_desc->scale);
        const TypeInfoAllocator* allocator = nullptr;
        TypeInfoAllocator type_info_allocator;
        if (mem_pool != nullptr) {
            type_info_allocator = make_type_info_allocator(mem_pool);
            allocator = &type_info_allocator;
        }
        auto bucket_iter = bucket_json.begin();

        Datum lower_datum;
        std::ignore = datum_from_string(type_info.get(), &lower_datum, std::string{std::string_view{*bucket_iter}},
                                        allocator);
        ++bucket_iter;

        Datum upper_datum;
        std::ignore = datum_from_string(type_info.get(), &upper_datum, std::string{std::string_view{*bucket_iter}},
                                        allocator);
        ++bucket_iter;

        int64_t count = std::stoll(std::string{std::string_view{*bucket_iter}});
        ++bucket_iter;
        int64_t upper_repeats = std::stoll(std::string{std::string_view{*bucket_iter}});

        return Bucket(lower_datum.get<RefType>(), upper_datum.get<RefType>(), count, upper_repeats);
    }

    Bucket() = default;

    Bucket(RefType input_lower, RefType input_upper, size_t count, size_t upper_repeats)
            : count(count), upper_repeats(upper_repeats), count_in_bucket(1), distinct_count(0) {
        AggDataTypeTraits<LT>::assign_value(lower, input_lower);
        AggDataTypeTraits<LT>::assign_value(upper, input_upper);
    }

    bool is_equals_to_upper(RefType value) {
        return AggDataTypeTraits<LT>::is_equal(value, AggDataTypeTraits<LT>::get_ref(upper));
    }

    bool is_greater_equal_to_lower(RefType value) {
        return AggDataTypeTraits<LT>::is_greater_equal(value, AggDataTypeTraits<LT>::get_ref(lower));
    }

    bool is_less_equal_to_upper(RefType value) {
        return AggDataTypeTraits<LT>::is_less_equal(value, AggDataTypeTraits<LT>::get_ref(upper));
    }

    void update_upper(RefType value) { AggDataTypeTraits<LT>::assign_value(upper, value); }

    Datum get_lower_datum() const { return Datum(AggDataTypeTraits<LT>::get_ref(lower)); }
    Datum get_upper_datum() const { return Datum(AggDataTypeTraits<LT>::get_ref(upper)); }

    ValueType lower;
    ValueType upper;
    // Up to this bucket, the total value
    int64_t count;
    // the number of values that on the upper boundary
    int64_t upper_repeats;
    // total value count in this bucket
    int64_t count_in_bucket;
    // distinct value count estimation in this bucket
    int64_t distinct_count;
};

template <LogicalType LT>
struct HistogramState {
    HistogramState() {
        auto data = RunTimeColumnType<LT>::create();
        column = NullableColumn::create(std::move(data), NullColumn::create());
    }

    ColumnPtr column;
};

template <LogicalType LT, typename T = RunTimeCppType<LT>>
class HistogramAggregationFunction final
        : public AggregateFunctionBatchHelper<HistogramState<LT>, HistogramAggregationFunction<LT, T>> {
public:
    using ColumnType = RunTimeColumnType<LT>;

    void update(FunctionContext* ctx, const Column** columns, AggDataPtr __restrict state,
                size_t row_num) const override {
        // GROUP BY aggregation feeds one row of a single group at a time.
        this->data(state).column->as_mutable_raw_ptr()->append(*columns[0], row_num, 1);
    }

    void update_batch_single_state(FunctionContext* ctx, size_t chunk_size, const Column** columns,
                                   AggDataPtr __restrict state) const override {
        this->data(state).column->as_mutable_raw_ptr()->append(*columns[0], 0, chunk_size);
    }

    void update_batch_single_state_with_frame(FunctionContext* ctx, AggDataPtr __restrict state, const Column** columns,
                                              int64_t peer_group_start, int64_t peer_group_end, int64_t frame_start,
                                              int64_t frame_end) const override {
        report_unsupported_plan(ctx);
    }

    void merge(FunctionContext* ctx, const Column* column, AggDataPtr __restrict state, size_t row_num) const override {
        report_unsupported_plan(ctx);
    }

    void serialize_to_column(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                             Column* to) const override {
        report_unsupported_plan(ctx);
    }

    void convert_to_serialize_format(FunctionContext* ctx, const Columns& src, size_t chunk_size,
                                     MutableColumnPtr& dst) const override {
        report_unsupported_plan(ctx);
    }

    std::string toBucketJson(const std::string& lower, const std::string& upper, size_t count, size_t upper_repeats,
                             double sample_ratio) const {
        return fmt::format(R"(["{}","{}","{}","{}"])", lower, upper, (int64_t)(count * sample_ratio),
                           (int64_t)(upper_repeats * sample_ratio));
    }

    std::string toBucketJson(const std::string& lower, const std::string& upper, size_t count, size_t upper_repeats,
                             int64_t distinct_count, double sample_ratio) const {
        return fmt::format(R"(["{}","{}","{}","{}","{}"])", lower, upper, (int64_t)(count * sample_ratio),
                           (int64_t)(upper_repeats * sample_ratio), distinct_count);
    }

    void finalize_to_column(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                            Column* to) const override {
        if (ctx->get_num_args() == 4) {
            finalize_to_column_with_ndv(ctx, state, to);
        } else {
            finalize_to_column_without_ndv(ctx, state, to);
        }
    }

    std::string get_name() const override { return "histogram"; }

private:
    // histogram() keeps the raw input column as its intermediate state, so it can only be finalized by the
    // stage that consumed those rows: the state cannot be merged or serialized, and the bucket layout depends
    // on the input order. Report an ordinary query error instead of aborting the whole backend when a plan
    // requires one of those paths.
    static void report_unsupported_plan(FunctionContext* ctx) {
        ctx->set_error(
                "histogram() supports only single-stage aggregation and cannot be merged, serialized, or evaluated "
                "over a window frame. Set new_planner_agg_stage = 1 to run it in a single stage",
                false);
    }

    // The trailing arguments are read from the constant columns bound to the function context. The FE only
    // validates bucket_num, so the sample_ratio / ndv estimator can be a non-constant expression (no column
    // bound) or a NULL constant. get_const_value() would then dereference a null column or read a NULL datum
    // as the wrong type, so report a query error instead of corrupting or aborting the backend.
    static bool check_notnull_const_arg(FunctionContext* ctx, int arg_idx, const char* arg_name) {
        if (ctx->is_notnull_constant_column(arg_idx)) {
            return true;
        }
        const std::string message =
                fmt::format("histogram(): the {} argument must be a non-null constant.", arg_name);
        ctx->set_error(message.c_str(), false);
        return false;
    }

    // The bucket bounds are derived by walking the retained rows in arrival order, so the state has to be
    // ascending. The documented usage orders the rows before the aggregation, but a single-stage GROUP BY
    // aggregation hands the rows of one group over in whatever order they arrive, so the values of a group
    // are sorted before the buckets are built. Checking the order first keeps the sorted case sort-free.
    ColumnPtr get_ascending_values(ConstAggDataPtr __restrict state) const {
        const ColumnPtr& column = this->data(state).column;
        if (is_ascending(*column)) {
            return column;
        }
        std::vector<uint32_t> rows(column->size());
        for (size_t i = 0; i < rows.size(); i++) {
            rows[i] = static_cast<uint32_t>(i);
        }
        std::stable_sort(rows.begin(), rows.end(), [&column](uint32_t lhs, uint32_t rhs) {
            return column->compare_at(lhs, rhs, *column, -1) < 0;
        });
        auto sorted = column->clone_empty();
        sorted->append_selective(*column, rows);
        return std::move(sorted);
    }

    static bool is_ascending(const Column& column) {
        for (size_t i = 1; i < column.size(); i++) {
            if (column.compare_at(i - 1, i, column, -1) > 0) {
                return false;
            }
        }
        return true;
    }

    void finalize_to_column_without_ndv(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                                        Column* to) const {
        if (!check_notnull_const_arg(ctx, 2, "sample_ratio")) {
            to->append_default();
            return;
        }
        auto bucket_num = ColumnHelper::get_const_value<TYPE_INT>(ctx->get_constant_column(1));
        double ratio = ColumnHelper::get_const_value<TYPE_DOUBLE>(ctx->get_constant_column(2));
        if (!(ratio > 0)) {
            ctx->set_error("histogram(): the sample_ratio argument must be a positive number.", false);
            to->append_default();
            return;
        }
        [[maybe_unused]] double sample_ratio = 1 / ratio;
        // bucket_num is a user-supplied constant; FunctionAnalyzer rejects bucket_num <= 0 at FE
        // analysis, so by the time we get here it is always positive. Assert the invariant.
        DCHECK_GT(bucket_num, 0);
        ColumnPtr values = get_ascending_values(state);
        int bucket_size = values->size() / bucket_num;

        // Build bucket
        std::vector<Bucket<LT>> buckets;
        ColumnViewer<LT> viewer(values);
        for (size_t i = 0; i < viewer.size(); ++i) {
            auto v = viewer.value(i);
            if (viewer.is_null(i)) {
                continue;
            }
            if (buckets.empty()) {
                Bucket<LT> bucket(v, v, 1, 1);
                buckets.emplace_back(bucket);
            } else {
                Bucket<LT>* last_bucket = &buckets.back();

                if (last_bucket->is_equals_to_upper(v)) {
                    last_bucket->count++;
                    last_bucket->count_in_bucket++;
                    last_bucket->upper_repeats++;
                } else {
                    if (last_bucket->count_in_bucket >= bucket_size) {
                        Bucket<LT> bucket(v, v, last_bucket->count + 1, 1);
                        buckets.emplace_back(bucket);
                    } else {
                        last_bucket->update_upper(v);
                        last_bucket->count++;
                        last_bucket->count_in_bucket++;
                        last_bucket->upper_repeats = 1;
                    }
                }
            }
        }

        const auto& type_desc = ctx->get_arg_type(0);
        TypeInfoPtr type_info = get_type_info(LT, type_desc->precision, type_desc->scale);
        std::string bucket_json;
        if (buckets.empty()) {
            bucket_json = "[]";
        } else {
            bucket_json = "[";

            for (int i = 0; i < buckets.size(); ++i) {
                std::string lower_str = datum_to_string(type_info.get(), buckets[i].get_lower_datum());
                std::string upper_str = datum_to_string(type_info.get(), buckets[i].get_upper_datum());
                bucket_json +=
                        toBucketJson(lower_str, upper_str, buckets[i].count, buckets[i].upper_repeats, sample_ratio) +
                        ",";
            }

            bucket_json[bucket_json.size() - 1] = ']';
        }

        Slice slice(bucket_json);
        to->append_datum(slice);
    }

    void finalize_to_column_with_ndv(FunctionContext* ctx __attribute__((unused)), ConstAggDataPtr __restrict state,
                                     Column* to) const {
        if (!check_notnull_const_arg(ctx, 2, "sample_ratio") ||
            !check_notnull_const_arg(ctx, 3, "ndv_estimator")) {
            to->append_default();
            return;
        }
        auto bucket_num = ColumnHelper::get_const_value<TYPE_INT>(ctx->get_constant_column(1));
        double sample_ratio = ColumnHelper::get_const_value<TYPE_DOUBLE>(ctx->get_constant_column(2));
        if (!(sample_ratio > 0)) {
            ctx->set_error("histogram(): the sample_ratio argument must be a positive number.", false);
            to->append_default();
            return;
        }
        auto ndv_estimator_name = ColumnHelper::get_const_value<TYPE_VARCHAR>(ctx->get_constant_column(3)).to_string();
        [[maybe_unused]] double sample_factor = 1 / sample_ratio;
        // bucket_num is a user-supplied constant; FunctionAnalyzer rejects bucket_num <= 0 at FE
        // analysis, so by the time we get here it is always positive. Assert the invariant.
        DCHECK_GT(bucket_num, 0);
        ColumnPtr values = get_ascending_values(state);
        int bucket_size = values->size() / bucket_num;

        // prepare ndv estimation
        auto ndv_estimator = NDVEstimatorBuilder::build(ndv_estimator_name);
        int64_t sample_distinct = 0;
        int64_t count_once = 0;
        bool new_upper = false;

        // Build bucket
        std::vector<Bucket<LT>> buckets;
        ColumnViewer<LT> viewer(values);
        for (size_t i = 0; i < viewer.size(); ++i) {
            auto v = viewer.value(i);
            if (viewer.is_null(i)) {
                continue;
            }
            if (buckets.empty()) {
                Bucket<LT> bucket(v, v, 1, 1);
                buckets.emplace_back(bucket);
                sample_distinct = 1;
                count_once = 1;
                new_upper = true;
            } else {
                Bucket<LT>* last_bucket = &buckets.back();

                if (last_bucket->is_equals_to_upper(v)) {
                    last_bucket->count++;
                    last_bucket->count_in_bucket++;
                    last_bucket->upper_repeats++;
                    if (new_upper) {
                        count_once--;
                        new_upper = false;
                    }
                } else {
                    new_upper = true;
                    if (last_bucket->count_in_bucket >= bucket_size) {
                        int64_t last_ndv = ndv_estimator->estimate(last_bucket->count_in_bucket, sample_distinct,
                                                                   count_once, sample_ratio);
                        last_bucket->distinct_count = last_ndv;
                        Bucket<LT> bucket(v, v, last_bucket->count + 1, 1);
                        buckets.emplace_back(bucket);
                        sample_distinct = 1;
                        count_once = 1;
                    } else {
                        last_bucket->update_upper(v);
                        last_bucket->count++;
                        last_bucket->count_in_bucket++;
                        last_bucket->upper_repeats = 1;
                        sample_distinct++;
                        count_once++;
                    }
                }
            }
        }

        if (!buckets.empty()) {
            Bucket<LT>* last_bucket = &buckets.back();
            double last_ndv =
                    ndv_estimator->estimate(last_bucket->count_in_bucket, sample_distinct, count_once, sample_ratio);
            last_bucket->distinct_count = last_ndv;
        }

        const auto& type_desc = ctx->get_arg_type(0);
        TypeInfoPtr type_info = get_type_info(LT, type_desc->precision, type_desc->scale);
        std::string bucket_json;
        if (buckets.empty()) {
            bucket_json = "[]";
        } else {
            bucket_json = "[";

            for (int i = 0; i < buckets.size(); ++i) {
                std::string lower_str = datum_to_string(type_info.get(), buckets[i].get_lower_datum());
                std::string upper_str = datum_to_string(type_info.get(), buckets[i].get_upper_datum());
                bucket_json += toBucketJson(lower_str, upper_str, buckets[i].count, buckets[i].upper_repeats,
                                            buckets[i].distinct_count, sample_factor) +
                               ",";
            }

            bucket_json[bucket_json.size() - 1] = ']';
        }

        Slice slice(bucket_json);
        to->append_datum(slice);
    }
};

} // namespace starrocks
