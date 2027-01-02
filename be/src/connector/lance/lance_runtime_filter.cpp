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

#include <algorithm>
#include <string_view>

#include "common/config_scan_io_fwd.h"
#include "connector/lance/lance_connector.h"
#include "exprs/column_ref.h"
#include "exprs/in_const_predicate.hpp"
#include "runtime/descriptors.h"
#include "runtime/runtime_filter.h"

namespace starrocks::connector {
namespace {

// Keep both the work done at open and the SQL supplied to the native parser bounded.
constexpr size_t kMaxFilterLength = 16 * 1024;
constexpr int kMaxValues = 256;

bool safe_name(std::string_view name) {
    auto letter = [](char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'); };
    return !name.empty() && name.size() <= kMaxFilterLength && letter(name.front()) &&
           std::all_of(name.begin(), name.end(),
                       [&](char c) { return letter(c) || (c >= '0' && c <= '9') || c == '_'; });
}

// Match the FE's scalar predicate gate. Widened unsigned Arrow columns share their
// StarRocks type with signed columns, so use only the common literal domain.
bool safe_literal(LogicalType type, int64_t value) {
    switch (type) {
    case TYPE_BOOLEAN:
        return value == 0 || value == 1;
    case TYPE_TINYINT:
        return value >= -128 && value <= 127;
    case TYPE_SMALLINT:
        return value >= 0 && value <= 0xff;
    case TYPE_INT:
        return value >= 0 && value <= 0xffff;
    case TYPE_BIGINT:
        return value >= 0 && value <= 0xffffffffLL;
    default:
        return false;
    }
}

std::string render_filter(std::string_view name, LogicalType type, std::vector<int64_t> values, bool range) {
    if (values.empty() || !safe_name(name) ||
        !std::all_of(values.begin(), values.end(), [&](int64_t value) { return safe_literal(type, value); })) {
        return {};
    }
    std::string column = "`" + std::string(name) + "`";
    if (range) {
        if (values.size() != 2 || values.front() > values.back() || type == TYPE_BOOLEAN) return {};
        return "(" + column + " >= " + std::to_string(values.front()) + " AND " + column +
               " <= " + std::to_string(values.back()) + ")";
    }
    std::sort(values.begin(), values.end());
    std::string sql = column + " IN (";
    for (size_t i = 0; i < values.size(); ++i) {
        if (i > 0) sql += ", ";
        sql += type == TYPE_BOOLEAN ? (values[i] ? "TRUE" : "FALSE") : std::to_string(values[i]);
    }
    return sql + ")";
}

template <LogicalType T>
std::string snapshot(std::string_view name, const Expr* expr, const RuntimeFilter* rf, size_t limit) {
    if (expr != nullptr) {
        const auto* in = dynamic_cast<const VectorizedInConstPredicate<T>*>(expr);
        // The array representation can contain dictionary codes and has no bounded iterator.
        if (!in || !in->is_join_runtime_filter() || in->is_not_in() || in->null_in_set() || in->is_eq_null() ||
            in->is_use_array() || in->hash_set().size() > limit) {
            return {};
        }
        const auto& set = in->hash_set();
        return render_filter(name, T, std::vector<int64_t>(set.begin(), set.end()), false);
    }

    // Enumerate complete, small bitsets only. Bloom filters can only supply a necessary range.
    const MinMaxRuntimeFilter<T>* bounds = nullptr;
    if (const auto* filter = dynamic_cast<const ComposedRuntimeBitsetFilter<T>*>(rf)) {
        const auto& bits = filter->membership_filter().bitset();
        if (bits.size() == 0 || bits.min_value() > bits.max_value()) return {};
        if (bits.value_interval() < limit) {
            const auto width = bits.value_interval() + 1;
            if (bits.size() != (width + 7) / 8) return {};
            std::vector<int64_t> values;
            for (size_t i = 0; i < width; ++i) {
                if (bits.data()[i / 8] & (1U << (i % 8))) {
                    values.push_back(static_cast<int64_t>(bits.min_value()) + static_cast<int64_t>(i));
                }
            }
            return render_filter(name, T, std::move(values), false);
        }
        bounds = &filter->min_max_filter();
    } else if (const auto* bloom = dynamic_cast<const ComposedRuntimeBloomFilter<T>*>(rf)) {
        bounds = &bloom->min_max_filter();
    }
    if (bounds == nullptr || bounds->has_null() || bounds->is_empty_range()) return {};
    return render_filter(name, T, {bounds->min(), bounds->max()}, true);
}

} // namespace

std::string LanceDataSource::_snapshot_runtime_filters() const {
    int limit = std::min<int>(config::max_pushdown_conditions_per_column, kMaxValues);
    if (limit <= 0) return {};
    std::string result;
    auto append = [&](SlotId id, LogicalType type, const Expr* expr, const RuntimeFilter* rf) {
        const auto* slot = _tuple_desc->get_slot_by_id(id);
        if (!slot || slot->type().type != type) return;
        // Reject dictionary codes: the decoded type for a global dictionary slot is VARCHAR.
        const auto& decoded = _tuple_desc->decoded_slots();
        if (std::none_of(decoded.begin(), decoded.end(),
                         [&](auto* s) { return s->id() == id && s->type().type == type; })) {
            return;
        }
        std::string sql;
        switch (type) {
        case TYPE_BOOLEAN:
            sql = snapshot<TYPE_BOOLEAN>(slot->col_name(), expr, rf, limit);
            break;
        case TYPE_TINYINT:
            sql = snapshot<TYPE_TINYINT>(slot->col_name(), expr, rf, limit);
            break;
        case TYPE_SMALLINT:
            sql = snapshot<TYPE_SMALLINT>(slot->col_name(), expr, rf, limit);
            break;
        case TYPE_INT:
            sql = snapshot<TYPE_INT>(slot->col_name(), expr, rf, limit);
            break;
        case TYPE_BIGINT:
            sql = snapshot<TYPE_BIGINT>(slot->col_name(), expr, rf, limit);
            break;
        default:
            return;
        }
        if (sql.empty() || result.size() + sql.size() + 5 > kMaxFilterLength) return;
        if (!result.empty()) result += " AND ";
        result += sql;
    };
    for (auto* ctx : _conjunct_ctxs) {
        const auto* expr = ctx->root();
        if (expr->node_type() != TExprNodeType::IN_PRED || expr->children().size() != 1) continue;
        if (const auto* slot = dynamic_cast<const ColumnRef*>(expr->get_child(0))) {
            append(slot->slot_id(), slot->type().type, expr, nullptr);
        }
    }
    if (_runtime_filters == nullptr) return result;
    for (const auto& [_, probe] : _runtime_filters->descriptors()) {
        // Partitioned and colocated joins can expose only a subset of the build keys.
        SlotId id;
        if (probe->is_stream_build_filter() || !probe->can_push_down_runtime_filter() ||
            (probe->join_mode() != TRuntimeFilterBuildJoinMode::BROADCAST &&
             probe->join_mode() != TRuntimeFilterBuildJoinMode::REPLICATED) ||
            !probe->is_probe_slot_ref(&id)) {
            continue;
        }
        const auto* rf = probe->runtime_filter(runtime_membership_filter_eval_context.driver_sequence);
        if (rf && !rf->always_true() && !rf->is_pass_all() && !rf->has_null() && rf->num_hash_partitions() == 0) {
            append(id, probe->probe_expr_type(), nullptr, rf);
        }
    }
    return result;
}

} // namespace starrocks::connector
