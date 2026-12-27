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

#include "exec_primitive/runtime_filter/runtime_filter_helper.h"

#include "column/column.h"
#include "column/column_helper.h"
#include "exec_primitive/runtime_filter/runtime_filter_probe.h"
#include "exprs/expr_context.h"
#include "exprs/literal.h"
#include "exprs/min_max_predicate.h"
#include "gen_cpp/InternalService_types.h"
#include "runtime/runtime_filter.h"
#include "types/date_value.h"
#include "types/logical_type_infra.h"
#include "types/timestamp_value.h"

namespace starrocks {

StatusOr<ExprContext*> RuntimeFilterHelper::rewrite_runtime_filter_in_cross_join_node(ObjectPool* pool,
                                                                                      ExprContext* conjunct,
                                                                                      Chunk* chunk) {
    auto left_child = conjunct->root()->get_child(0);
    auto right_child = conjunct->root()->get_child(1);
    // all of the child(1) in expr is in build chunk
    ASSIGN_OR_RETURN(auto res, conjunct->evaluate(right_child, chunk));
    DCHECK_EQ(res->size(), 1);
    ColumnPtr col;
    if (res->is_constant()) {
        col = res;
    } else if (res->is_nullable()) {
        if (res->is_null(0)) {
            col = ColumnHelper::create_const_null_column(1);
        } else {
            auto data_col = down_cast<NullableColumn*>(res->as_mutable_raw_ptr())->data_column();
            col = ConstColumn::create(std::move(data_col), 1);
        }
    } else {
        col = ConstColumn::create(std::move(res), 1);
    }

    auto literal = pool->add(new VectorizedLiteral(std::move(col), right_child->type()));
    auto new_expr = conjunct->root()->clone(pool);
    auto new_left = left_child->clone(pool);
    new_expr->clear_children();
    new_expr->add_child(new_left);
    new_expr->add_child(literal);
    auto expr = pool->add(new ExprContext(new_expr));
    expr->set_build_from_only_in_filter(true);
    return expr;
}

void RuntimeFilterHelper::create_min_max_value_predicate(ObjectPool* pool, SlotId slot_id, LogicalType slot_type,
                                                         const RuntimeFilter* filter, Expr** min_max_predicate) {
    *min_max_predicate = nullptr;
    if (filter == nullptr) return;
    if (filter->get_min_max_filter() == nullptr) return;
    // TODO, if you want to enable it for string, pls adapt for low-cardinality string
    if (slot_type == TYPE_CHAR || slot_type == TYPE_VARCHAR) return;
    auto res = type_dispatch_filter(slot_type, (Expr*)nullptr, MinMaxPredicateBuilder(pool, slot_id, filter));
    *min_max_predicate = res;
}

namespace {

constexpr size_t kMaxReportedStringBytes = 256;

template <LogicalType LT>
bool fill_min_max_summary(const RuntimeFilter* rf, TScanRuntimeFilterSummary* summary) {
    const RuntimeFilter* min_max = rf->get_min_max_filter();
    if (min_max == nullptr) {
        return false;
    }
    const auto* filter = down_cast<const MinMaxRuntimeFilter<LT>*>(min_max);
    summary->__set_has_null(rf->has_null() || filter->has_null());
    if (filter->is_empty_range()) {
        summary->__set_empty(true);
        return true;
    }
    summary->__set_empty(false);
    ObjectPool pool;
    auto min = filter->min_value(&pool);
    auto max = filter->max_value(&pool);
    if constexpr (LT == TYPE_VARCHAR) {
        // A max cut short would be below the real one: a filter with a long bound is not reported. This also drops
        // the sentinel bounds of a filter over every value.
        if (min.size > kMaxReportedStringBytes || max.size > kMaxReportedStringBytes) {
            return false;
        }
        summary->__set_min_string_value(min.to_string());
        summary->__set_max_string_value(max.to_string());
    } else if constexpr (LT == TYPE_DATE) {
        summary->__set_min_value(min.to_days_since_unix_epoch());
        summary->__set_max_value(max.to_days_since_unix_epoch());
    } else if constexpr (LT == TYPE_DATETIME) {
        summary->__set_min_value(min.to_unix_microsecond());
        summary->__set_max_value(max.to_unix_microsecond());
    } else {
        summary->__set_min_value(static_cast<int64_t>(min));
        summary->__set_max_value(static_cast<int64_t>(max));
    }
    return true;
}

} // namespace

bool RuntimeFilterHelper::summarize_scan_runtime_filter(const RuntimeFilterProbeDescriptor& desc,
                                                        TScanRuntimeFilterSummary* summary) {
    if (desc.is_stream_build_filter() || desc.num_partition_by_exprs() > 0) {
        return false;
    }
    // The FE applies the filter to the files of every instance, so it must hold every build key. Each instance of a
    // broadcast or replicated join builds the whole build side, so its filter, local or global, does. The filter of
    // a partitioned, bucket or colocate join may be the local one of this instance (its buckets only) even on a
    // descriptor that also has remote targets, so it is never reported.
    if (desc.join_mode() != TRuntimeFilterBuildJoinMode::BROADCAST &&
        desc.join_mode() != TRuntimeFilterBuildJoinMode::REPLICATED) {
        return false;
    }
    SlotId slot_id;
    if (!desc.is_probe_slot_ref(&slot_id)) {
        return false;
    }
    const RuntimeFilter* rf = desc.runtime_filter(-1);
    if (rf == nullptr || rf->is_group_colocate_filter() || rf->num_hash_partitions() > 0 || rf->always_true() ||
        rf->is_pass_all()) {
        return false;
    }
    summary->__set_filter_id(desc.filter_id());
    summary->__set_slot_id(slot_id);
    switch (desc.probe_expr_type()) {
    case TYPE_TINYINT:
        return fill_min_max_summary<TYPE_TINYINT>(rf, summary);
    case TYPE_SMALLINT:
        return fill_min_max_summary<TYPE_SMALLINT>(rf, summary);
    case TYPE_INT:
        return fill_min_max_summary<TYPE_INT>(rf, summary);
    case TYPE_BIGINT:
        return fill_min_max_summary<TYPE_BIGINT>(rf, summary);
    case TYPE_DATE:
        return fill_min_max_summary<TYPE_DATE>(rf, summary);
    case TYPE_DATETIME:
        return fill_min_max_summary<TYPE_DATETIME>(rf, summary);
    case TYPE_VARCHAR:
        return fill_min_max_summary<TYPE_VARCHAR>(rf, summary);
    default:
        return false;
    }
}

} // namespace starrocks
