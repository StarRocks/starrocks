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

#include "exec/agg_runtime_filter_builder.h"

#include <functional>
#include <type_traits>
#include <variant>

#include "column/column_helper.h"
#include "column/type_traits.h"
#include "column/vectorized_fwd.h"
#include "common/object_pool.h"
#include "exec/aggregator.h"
#include "exprs/agg_in_runtime_filter.h"
#include "exprs/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "types/logical_type.h"

namespace starrocks {

struct AggInRuntimeFilterBuilderImpl {
    template <LogicalType ltype>
    RuntimeFilter* operator()(ObjectPool* pool, Aggregator* aggregator, size_t build_expr_order) {
        auto runtime_filter = InRuntimeFilter<ltype>::create(pool);
        bool skip_constant_build_column = false;
        auto& hash_map_variant = aggregator->hash_map_variant();
        hash_map_variant.visit([&](auto& variant_value) {
            auto& hash_map_with_key = *variant_value;
            using HashMapWithKey = std::remove_reference_t<decltype(hash_map_with_key)>;
            using ResultVector = typename HashMapWithKey::ResultVector;
            auto& hash_map = hash_map_with_key.hash_map;
            const size_t hash_map_size = hash_map_variant.size();
            MutableColumns group_by_columns = aggregator->create_group_by_columns(hash_map_size);
            {
                ResultVector result_vector;
                result_vector.resize(hash_map_size);
                auto it = hash_map.begin();
                auto end = hash_map.end();
                size_t read_index = 0;
                while (it != end) {
                    result_vector[read_index++] = it->first;
                    ++it;
                }
                if (read_index > 0) {
                    hash_map_with_key.insert_keys_to_columns(result_vector, group_by_columns, read_index);
                }
                if constexpr (HashMapWithKey::has_single_null_key) {
                    if (hash_map_with_key.null_key_data != nullptr) {
                        DCHECK(group_by_columns.size() == 1);
                        group_by_columns[0]->append_default();
                    }
                }
                Column* build_column = group_by_columns[build_expr_order].get();
                // A constant build column carries a single value spread over column->size() logical rows
                // but is backed by one physical row. InRuntimeFilter::build() down_casts to the
                // typed/nullable column and iterates column->size() rows (its is_constant() check is only
                // a DCHECK, compiled out in release builds), so a ConstColumn would be misinterpreted and
                // overrun its backing storage. Skip it and leave the merged filter always-true
                // (conservative and correct), mirroring AggTopNRuntimeFilterBuilder::update().
                if (build_column->is_constant()) {
                    skip_constant_build_column = true;
                    return;
                }
                runtime_filter->build(build_column);
            }
        });

        if (skip_constant_build_column) {
            return nullptr;
        }

        return runtime_filter;
    }
};

RuntimeFilter* AggInRuntimeFilterBuilder::build(Aggregator* aggretator, ObjectPool* pool) {
    return type_dispatch_predicate<RuntimeFilter*>(_type, false, AggInRuntimeFilterBuilderImpl(), pool, aggretator,
                                                   _build_desc->build_expr_order());
}

bool AggInRuntimeFilterMerger::merge(size_t seq, RuntimeFilterBuildDescriptor* desc, RuntimeFilter* in_rf) {
    // A null builder result means this driver could not contribute its keys to the IN filter (e.g. a
    // constant build column, see AggInRuntimeFilterBuilder). An IN filter is only correct if it
    // contains every build-side key, so a single missing contribution forces the whole filter to
    // always-true (no pruning); return false so it is never published.
    if (in_rf == nullptr) {
        _always_true = true;
        return false;
    }
    if (_always_true) {
        return false;
    }

    _target_filters[seq] = in_rf;

    if (--_merged == 0) {
        size_t total_size = 0;
        scalar_type_dispatch(desc->build_expr_type(), [this, &total_size]<LogicalType Type>() {
            for (size_t i = 0; i < _target_filters.size(); ++i) {
                total_size += down_cast<InRuntimeFilter<Type>*>(_target_filters[i])->size();
            }
        });
        if (total_size > config::max_pushdown_conditions_per_column) {
            _always_true = true;
            return false;
        }
        for (size_t i = 1; i < _target_filters.size(); ++i) {
            _target_filters[0]->merge(_target_filters[i]);
        }

        return true;
    }

    return false;
}

// The heap holds the non-null group keys only, but the filter is built once the aggregation has `limit` groups, and
// that count includes a null group. While the heap holds fewer than `limit` keys, its top bounds the TopN only if the
// null group sorts first: under NULLS LAST a key larger than the top still beats the null group.
static bool can_bound_by_heap_top(size_t heap_size, size_t limit, bool is_nulls_first) {
    return heap_size >= limit || (is_nulls_first && heap_size > 0);
}

struct AggTopRuntimeFilterBuilderImpl {
    template <LogicalType ltype>
    std::pair<RuntimeFilter*, HeapBuilder*> operator()(ObjectPool* pool, Aggregator* aggregator,
                                                       size_t build_expr_order, size_t limit, bool asc,
                                                       bool is_nulls_first) {
        using CppType = RunTimeCppType<ltype>;
        if (asc) {
            // for ascending order, we use max heap to build the topn runtime filter
            return build<ltype, std::less<CppType>, true>(pool, aggregator, build_expr_order, limit, asc,
                                                          is_nulls_first);
        } else {
            return build<ltype, std::greater<CppType>, false>(pool, aggregator, build_expr_order, limit, asc,
                                                              is_nulls_first);
        }
    }

    template <LogicalType ltype, class Comp, bool isAsc>
    std::pair<RuntimeFilter*, HeapBuilder*> build(ObjectPool* pool, Aggregator* aggregator, size_t build_expr_order,
                                                  size_t limit, bool asc, bool is_nulls_first) {
        using CppType = RunTimeCppType<ltype>;
        // TODO: we can use is_nulls_first to determine whether to create the runtime filter with null or not later.
        RuntimeFilter* runtime_filter = MinMaxRuntimeFilter<ltype>::create_full_range_with_null(pool);
        auto* heap_builder = new THeapBuilder<ltype, Comp>(Comp());
        pool->add(heap_builder);
<<<<<<< HEAD
        auto& hash_map_variant = aggregator->hash_map_variant();
        hash_map_variant.visit([&](auto& variant_value) {
            auto& hash_map_with_key = *variant_value;
            using HashMapWithKey = std::remove_reference_t<decltype(hash_map_with_key)>;
            using ResultVector = typename HashMapWithKey::ResultVector;
            auto& hash_map = hash_map_with_key.hash_map;
            const size_t hash_map_size = hash_map_variant.size();
            MutableColumns group_by_columns = aggregator->create_group_by_columns(hash_map_size);
            {
                ResultVector result_vector;
                result_vector.resize(hash_map_size);
                auto it = hash_map.begin();
                auto end = hash_map.end();
                size_t read_index = 0;
                while (it != end) {
                    result_vector[read_index++] = it->first;
                    ++it;
                }
                if (read_index > 0) {
                    hash_map_with_key.insert_keys_to_columns(result_vector, group_by_columns, read_index);
                }
                if constexpr (HashMapWithKey::has_single_null_key) {
                    if (hash_map_with_key.null_key_data != nullptr) {
                        DCHECK(group_by_columns.size() == 1);
                        group_by_columns[build_expr_order]->append_default();
                    }
                }
                update_runtime_filter<ltype, Comp, isAsc>(heap_builder, runtime_filter, pool,
                                                          group_by_columns[build_expr_order].get(), limit);
            }
        });
=======

        auto group_by_columns = extract_group_by_columns(aggregator);

        update_runtime_filter<ltype, Comp, isAsc>(heap_builder, runtime_filter, pool,
                                                  group_by_columns[build_expr_order].get(), limit, is_nulls_first);
>>>>>>> c0358fb ([BugFix] Bound a NULLS LAST aggregation TopN runtime filter only by a full heap (#88166))
        return std::make_pair(runtime_filter, heap_builder);
    }

    template <LogicalType ltype, class Comp, bool isAsc>
    void update_runtime_filter(HeapBuilder* heap, RuntimeFilter* rf, ObjectPool* pool, const Column* column,
                               size_t limit, bool is_nulls_first) {
        auto heap_builder = down_cast<THeapBuilder<ltype, Comp>*>(heap);
        if (column->is_nullable()) {
            auto nullable = down_cast<const NullableColumn*>(column);
            const auto& null_data = nullable->null_column_data();
            const auto& column_data = GetContainer<ltype>::get_data(nullable->data_column());
            size_t num_rows = column->size();
            for (size_t i = 0; i < num_rows; ++i) {
                if (null_data[i]) {
                    continue;
                }
                auto val = column_data[i];
                if (heap_builder->size() < limit) {
                    heap_builder->push(std::move(val));
                } else if (Comp()(val, heap_builder->top())) {
                    heap_builder->replace_top(std::move(val));
                }
            }
        } else {
            const auto& column_data = GetContainer<ltype>::get_data(column);
            size_t num_rows = column->size();
            for (size_t i = 0; i < num_rows; ++i) {
                auto val = column_data[i];
                if (heap_builder->size() < limit) {
                    heap_builder->push(std::move(val));
                } else if (Comp()(val, heap_builder->top())) {
                    heap_builder->replace_top(std::move(val));
                }
            }
        }
        if (can_bound_by_heap_top(heap_builder->size(), limit, is_nulls_first)) {
            down_cast<MinMaxRuntimeFilter<ltype>*>(rf)->template update_min_max<!isAsc>(heap_builder->top());
        }
    }
};

// After build the topn runtime filter, we need to update the runtime filter with the new group keys.
struct AggTopNRuntimeFilterUpdaterImpl {
    template <LogicalType ltype>
    void operator()(HeapBuilder* heap, RuntimeFilter* rf, const Columns& group_by_columns, const Filter& selection,
                    size_t build_expr_order, size_t limit, bool asc, bool is_nulls_first) {
        using CppType = RunTimeCppType<ltype>;
        if (asc) {
            // for ascending order, we use max heap to build the topn runtime filter
            update_runtime_filter_with_selection<ltype, std::less<CppType>, true>(
                    heap, rf, group_by_columns[build_expr_order].get(), limit, is_nulls_first, selection);
        } else {
            update_runtime_filter_with_selection<ltype, std::greater<CppType>, false>(
                    heap, rf, group_by_columns[build_expr_order].get(), limit, is_nulls_first, selection);
        }
    }

    template <LogicalType ltype, class Comp, bool isAsc>
    void update_runtime_filter_with_selection(HeapBuilder* heap, RuntimeFilter* rf, const Column* column, size_t limit,
                                              bool is_nulls_first, const Filter& selection) {
        auto heap_builder = down_cast<THeapBuilder<ltype, Comp>*>(heap);
        if (column->is_nullable()) {
            auto* nullable = down_cast<const NullableColumn*>(column);
            const auto& null_data = nullable->null_column_data();
            const auto& column_data = GetContainer<ltype>::get_data(nullable->data_column());
            size_t num_rows = column->size();
            for (size_t i = 0; i < num_rows; ++i) {
                if (null_data[i] || selection[i] == 0) {
                    continue;
                }
                auto val = column_data[i];
                if (heap_builder->size() < limit) {
                    heap_builder->push(std::move(val));
                } else if (Comp()(val, heap_builder->top())) {
                    heap_builder->replace_top(std::move(val));
                }
            }
        } else {
            const auto& column_data = GetContainer<ltype>::get_data(column);
            size_t num_rows = column->size();
            for (size_t i = 0; i < num_rows; ++i) {
                if (selection[i] == 0) {
                    continue;
                }
                auto val = column_data[i];
                if (heap_builder->size() < limit) {
                    heap_builder->push(std::move(val));
                } else if (Comp()(val, heap_builder->top())) {
                    heap_builder->replace_top(std::move(val));
                }
            }
        }
        if (can_bound_by_heap_top(heap_builder->size(), limit, is_nulls_first)) {
            down_cast<MinMaxRuntimeFilter<ltype>*>(rf)->template update_min_max<!isAsc>(heap_builder->top());
        }
    }
};

RuntimeFilter* AggTopNRuntimeFilterBuilder::build(Aggregator* aggretator, ObjectPool* pool) {
    // build the runtime filter and heap builder for the topn runtime filter
    auto [runtime_filter, heap_builder] = type_dispatch_predicate<std::pair<RuntimeFilter*, HeapBuilder*>>(
            _type, false, AggTopRuntimeFilterBuilderImpl(), pool, aggretator, _build_desc->build_expr_order(),
            _build_desc->limit(), _build_desc->is_asc(), _build_desc->is_nulls_first());
    // store the runtime filter, heap builder, and pool
    _runtime_filter = runtime_filter;
    _heap_builder = heap_builder;
    return published_runtime_filter();
}

RuntimeFilter* AggTopNRuntimeFilterBuilder::published_runtime_filter() {
    // Types without a min/max filter (e.g. ARRAY, STRUCT) build neither the heap nor the filter.
    if (_heap_builder == nullptr || _runtime_filter == nullptr) {
        return nullptr;
    }
    // The heap only grows, so once its top bounds the filter it keeps doing so.
    bool bounded = can_bound_by_heap_top(_heap_builder->size(), _build_desc->limit(), _build_desc->is_nulls_first());
    return bounded ? _runtime_filter : nullptr;
}

void AggTopNRuntimeFilterBuilder::update(const Columns& group_by_columns, const Filter& selection) {
    if (_heap_builder == nullptr || _runtime_filter == nullptr) {
        return;
    }
    // A constant build column carries a single value and cannot meaningfully narrow the min/max topn
    // runtime filter; skipping it keeps the filter conservative (correct). It also avoids feeding a
    // ConstColumn to the updater, which reads the raw typed column via an unchecked down_cast (e.g.
    // to BinaryColumn) and would misinterpret a ConstColumn and crash.
    if (group_by_columns[_build_desc->build_expr_order()]->is_constant()) {
        return;
    }
    type_dispatch_predicate<void>(_type, false, AggTopNRuntimeFilterUpdaterImpl(), _heap_builder, _runtime_filter,
                                  group_by_columns, selection, _build_desc->build_expr_order(), _build_desc->limit(),
                                  _build_desc->is_asc(), _build_desc->is_nulls_first());
}

} // namespace starrocks
