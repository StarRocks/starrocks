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

#include "exprs/agg/aggregate.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/approx_top_k.h"
#include "exprs/agg/factory/aggregate_factory.hpp"
#include "exprs/agg/factory/aggregate_resolver.hpp"
#include "types/hll.h"
#include "types/logical_type.h"

namespace starrocks {

struct HLLUnionBuilder {
    template <LogicalType lt>
    void operator()(AggregateFuncResolver* resolver) {
        if constexpr (lt_is_fixedlength<lt> || lt_is_string_or_binary<lt>) {
            resolver->add_aggregate_mapping<lt, TYPE_HLL, HyperLogLog>(
                    "hll_raw", kWithoutWindow, AggregateFactory::MakeHllRawAggregateFunction<lt>());

            using IntersectCountState = BitmapIntersectAggregateState<BitmapRuntimeCppType<lt>>;
            resolver->add_aggregate_mapping_variadic<lt, TYPE_BIGINT, IntersectCountState>(
                    "intersect_count", false, AggregateFactory::MakeIntersectCountAggregateFunction<lt>());

            resolver->add_aggregate_mapping_variadic<lt, TYPE_OBJECT, IntersectCountState>(
                    "orthogonal_bitmap_intersect", false,
                    AggregateFactory::MakeKeyedBitmapIntersectAggregateFunction<lt,
                                                                                BitmapIntersectResult::INTERSECT>());

            resolver->add_aggregate_mapping_variadic<lt, TYPE_OBJECT, IntersectCountState>(
                    "orthogonal_bitmap_difference", false,
                    AggregateFactory::MakeKeyedBitmapIntersectAggregateFunction<lt,
                                                                                BitmapIntersectResult::DIFFERENCE>());

            resolver->add_aggregate_mapping_variadic<lt, TYPE_ARRAY, IntersectCountState>(
                    "bitmap_intersect_count_each_column", false,
                    AggregateFactory::MakeKeyedBitmapIntersectAggregateFunction<
                            lt, BitmapIntersectResult::INTERSECT_COUNT_EACH>());

            resolver->add_aggregate_mapping_variadic<lt, TYPE_ARRAY, IntersectCountState>(
                    "bitmap_difference_count_each_column", false,
                    AggregateFactory::MakeKeyedBitmapIntersectAggregateFunction<
                            lt, BitmapIntersectResult::DIFFERENCE_COUNT_EACH>());

            resolver->add_aggregate_mapping<lt, TYPE_BIGINT, HyperLogLog>(
                    "ndv", kWithoutWindow, AggregateFactory::MakeHllNdvAggregateFunction<lt>());

            resolver->add_aggregate_mapping<lt, TYPE_BIGINT, HyperLogLog>(
                    "approx_count_distinct", kWithoutWindow, AggregateFactory::MakeHllNdvAggregateFunction<lt>());

            resolver->add_aggregate_mapping_variadic<lt, TYPE_BIGINT, HLLSketchState>(
                    "ds_hll_count_distinct", false, AggregateFactory::MakeHllSketchAggregateFunction<lt>());

            resolver->add_aggregate_mapping_variadic<lt, TYPE_BIGINT, ThetaSketchState>(
                    "ds_theta_count_distinct", false, AggregateFactory::MakeThetaSketchAggregateFunction<lt>());

            resolver->add_aggregate_mapping<lt, TYPE_VARCHAR, HistogramHllNdvState<lt>>(
                    "histogram_hll_ndv", kWithoutWindow,
                    AggregateFactory::MakeHistogramHllNdvAggregationFunction<lt>());
        }
    }
};

struct DsKllBuilder {
    template <LogicalType lt>
    void operator()(AggregateFuncResolver* resolver) {
        if constexpr (ds_kll_supports<lt>) {
            resolver->add_aggregate_mapping<lt, TYPE_VARBINARY, DsKllSketchState<DsKllSketchImpl<lt>>>(
                    "ds_kll_accumulate", kWithoutWindow, AggregateFactory::MakeDsKllAccumulateAggregateFunction<lt>());
        }
    }
};

struct ApproxTopKBuilder {
    template <LogicalType lt>
    void operator()(AggregateFuncResolver* resolver) {
        if constexpr (lt_is_integer<lt> || lt_is_decimal<lt> || lt_is_float<lt> || lt_is_string<lt> ||
                      lt_is_date_or_datetime<lt> || lt_is_boolean<lt>) {
            using ApproxTopKState = ApproxTopKState<lt>;
            resolver->add_aggregate_mapping<lt, TYPE_ARRAY, ApproxTopKState, AggregateFunctionPtr, false>(
                    "approx_top_k", kWithWindow, AggregateFactory::MakeApproxTopKAggregateFunction<lt>());
        }
    }
};

void AggregateFuncResolver::register_approx() {
    auto hll_types = aggregate_types();
    hll_types.push_back(TYPE_VARBINARY);
    for (auto type : hll_types) {
        type_dispatch_all(type, HLLUnionBuilder(), this);
    }

    for (auto type : aggregate_types()) {
        type_dispatch_all(type, ApproxTopKBuilder(), this);
        type_dispatch_all(type, DsKllBuilder(), this);
    }
    add_aggregate_mapping<TYPE_HLL, TYPE_HLL, HyperLogLog>("hll_union", kWithoutWindow,
                                                           AggregateFactory::MakeHllUnionAggregateFunction());
    add_aggregate_mapping<TYPE_HLL, TYPE_HLL, HyperLogLog>("hll_raw_agg", kWithoutWindow,
                                                           AggregateFactory::MakeHllUnionAggregateFunction());
    add_aggregate_mapping<TYPE_HLL, TYPE_BIGINT, HyperLogLog>("hll_union_agg", kWithoutWindow,
                                                              AggregateFactory::MakeHllUnionCountAggregateFunction());

    add_aggregate_mapping<TYPE_VARBINARY, TYPE_VARBINARY, ThetaSketchState>(
            "ds_theta_combine", kWithoutWindow, AggregateFactory::MakeThetaSketchCombineAggregateFunction());

    add_aggregate_mapping_variadic<TYPE_VARBINARY, TYPE_DOUBLE, ThetaSketchIntersectCondState>(
            "ds_theta_intersect_cond_agg", false, AggregateFactory::MakeThetaSketchIntersectCondAggregateFunction());

    add_aggregate_mapping<TYPE_VARBINARY, TYPE_VARBINARY, DsKllSketchState<DsKllSketch>>(
            "ds_kll_combine", kWithoutWindow, AggregateFactory::MakeDsKllCombineAggregateFunction());
}

} // namespace starrocks
