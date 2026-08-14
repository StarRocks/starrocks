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

#include "exec_primitive/runtime_filter/runtime_filter_probe.h"

#include <algorithm>
#include <sstream>

#include "base/simd/simd.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "exprs/expr_factory.h"
#include "gutil/strings/substitute.h"
#include "runtime/runtime_state.h"

namespace starrocks {
DEFINE_FAIL_POINT(global_runtime_filter_sync_B);

RuntimeFilterProbeDescriptor::RuntimeFilterProbeDescriptor() = default;

Status RuntimeFilterProbeDescriptor::init(ObjectPool* pool, const TRuntimeFilterDescription& desc, TPlanNodeId node_id,
                                          RuntimeState* state) {
    _filter_id = desc.filter_id;
    _is_local = !desc.has_remote_targets;
    _build_plan_node_id = desc.build_plan_node_id;
    _runtime_filter.store(nullptr);
    _join_mode = desc.build_join_mode;
    _is_stream_build_filter = desc.__isset.filter_type && (desc.filter_type == TRuntimeFilterBuildType::TOPN_FILTER ||
                                                           desc.filter_type == TRuntimeFilterBuildType::AGG_FILTER);
    _skip_wait = _is_stream_build_filter;
    _is_group_colocate_rf = desc.__isset.build_from_group_execution && desc.build_from_group_execution;

    bool not_found = true;
    if (desc.__isset.plan_node_id_to_target_expr) {
        const auto& it = const_cast<TRuntimeFilterDescription&>(desc).plan_node_id_to_target_expr.find(node_id);
        if (it != desc.plan_node_id_to_target_expr.end()) {
            not_found = false;
            RETURN_IF_ERROR(ExprFactory::create_expr_tree(pool, it->second, &_probe_expr_ctx, state));
        }
    }

    init_runtime_filter_layout(desc, &_layout);

    if (desc.__isset.plan_node_id_to_partition_by_exprs) {
        const auto& it = const_cast<TRuntimeFilterDescription&>(desc).plan_node_id_to_partition_by_exprs.find(node_id);
        // TODO(lishuming): maybe reuse probe exprs because partition_by_exprs and probe_expr
        // must be overlapped.
        if (it != desc.plan_node_id_to_partition_by_exprs.end()) {
            RETURN_IF_ERROR(ExprFactory::create_expr_trees(pool, it->second, &_partition_by_exprs_contexts, state));
        }
    }

    if (not_found) {
        return Status::NotFound("plan node id not found. node_id = " + std::to_string(node_id));
    }
    return Status::OK();
}

Status RuntimeFilterProbeDescriptor::init(int32_t filter_id, ExprContext* probe_expr_ctx) {
    _filter_id = filter_id;
    _probe_expr_ctx = probe_expr_ctx;
    return Status::OK();
}

Status RuntimeFilterProbeDescriptor::prepare(RuntimeState* state, RuntimeProfile* p) {
    _runtime_state = state;
    if (_probe_expr_ctx != nullptr) {
        RETURN_IF_ERROR(_probe_expr_ctx->prepare(state));
    }
    for (auto* partition_by_expr : _partition_by_exprs_contexts) {
        RETURN_IF_ERROR(partition_by_expr->prepare(state));
    }
    // Set exchange_hash_function_version from RuntimeState query_options
    // 0: FNV (default for backward compatibility), 1: XXH3
    if (state != nullptr && state->query_options().__isset.exchange_hash_function_version) {
        _exchange_hash_function_version = state->query_options().exchange_hash_function_version;
    } else {
        _exchange_hash_function_version = 0; // Default to FNV
    }
    _open_timestamp = UnixMillis();
    _latency_timer = ADD_COUNTER(p, strings::Substitute("JoinRuntimeFilter/$0/latency", _filter_id), TUnit::TIME_NS);
    // not set yet.
    COUNTER_SET(_latency_timer, (int64_t)(-1));
    return Status::OK();
}

Status RuntimeFilterProbeDescriptor::open(RuntimeState* state) {
    if (_probe_expr_ctx != nullptr) {
        RETURN_IF_ERROR(_probe_expr_ctx->open(state));
    }
    for (auto* partition_by_expr : _partition_by_exprs_contexts) {
        RETURN_IF_ERROR(partition_by_expr->open(state));
    }
    return Status::OK();
}

void RuntimeFilterProbeDescriptor::close(RuntimeState* state) {
    if (_probe_expr_ctx != nullptr) {
        _probe_expr_ctx->close(state);
    }
    for (auto* partition_by_expr : _partition_by_exprs_contexts) {
        partition_by_expr->close(state);
    }
}

std::string RuntimeFilterProbeDescriptor::debug_string() const {
    std::stringstream ss;
    ss << "RFDptr(filter_id=" << _filter_id << ", probe_expr=";
    if (_probe_expr_ctx != nullptr) {
        ss << "(addr = " << _probe_expr_ctx << ", expr = " << _probe_expr_ctx->root()->debug_string() << ")";
    } else {
        ss << "nullptr";
    }
    ss << ", is_local=" << _is_local;
    ss << ", is_topn=" << _is_stream_build_filter;
    ss << ", rf=";
    const RuntimeFilter* rf = _runtime_filter.load();
    if (rf != nullptr) {
        ss << rf->debug_string();
    } else {
        ss << "nullptr";
    }
    ss << ")";
    return ss.str();
}

RuntimeFilterProbeDescriptor::~RuntimeFilterProbeDescriptor() = default;

void RuntimeFilterProbeDescriptor::add_observer(RuntimeState* state, ReadyObserver observer) {
    if (state != nullptr && state->enable_event_scheduler() && observer) {
        _ready_observers.emplace_back(std::move(observer));
    }
}

static const int default_runtime_filter_wait_timeout_ms = 1000;

static bool only_reference_existent_slots(ExprContext* expr, const Chunk* chunk) {
    std::vector<SlotId> slot_ids;
    expr->root()->get_slot_ids(&slot_ids);
    return std::ranges::all_of(slot_ids, [chunk](SlotId id) { return chunk->is_slot_exist(id); });
}

// A runtime filter attached to an operator whose output does not carry every column it references
// (e.g. a partitioned global filter on a hash join whose partition_exprs span tables joined later)
// cannot be evaluated there.
static bool can_evaluate_on_chunk(RuntimeFilterProbeDescriptor* rf_desc, const Chunk* chunk) {
    if (!only_reference_existent_slots(rf_desc->probe_expr_ctx(), chunk)) {
        return false;
    }
    return std::ranges::all_of(*rf_desc->partition_by_expr_contexts(),
                               [chunk](ExprContext* expr) { return only_reference_existent_slots(expr, chunk); });
}

RuntimeFilterProbeCollector::RuntimeFilterProbeCollector() : _wait_timeout_ms(default_runtime_filter_wait_timeout_ms) {}

RuntimeFilterProbeCollector::RuntimeFilterProbeCollector(RuntimeFilterProbeCollector&& that) noexcept
        : _descriptors(std::move(that._descriptors)),
          _wait_timeout_ms(that._wait_timeout_ms),
          _scan_wait_timeout_ms(that._scan_wait_timeout_ms),
          _eval_context(that._eval_context),
          _plan_node_id(that._plan_node_id),
          _runtime_filter_cache(that._runtime_filter_cache) {}

Status RuntimeFilterProbeCollector::prepare(RuntimeState* state, RuntimeProfile* profile) {
    _runtime_profile = profile;
    _runtime_state = state;
    for (auto& it : _descriptors) {
        RuntimeFilterProbeDescriptor* rf_desc = it.second;
        RETURN_IF_ERROR(rf_desc->prepare(state, profile));
    }
    if (state != nullptr) {
        const TQueryOptions& options = state->query_options();
        if (options.__isset.runtime_filter_early_return_selectivity) {
            _early_return_selectivity = options.runtime_filter_early_return_selectivity;
        }
    }
    return Status::OK();
}
Status RuntimeFilterProbeCollector::open(RuntimeState* state) {
    for (auto& it : _descriptors) {
        RuntimeFilterProbeDescriptor* rf_desc = it.second;
        RETURN_IF_ERROR(rf_desc->open(state));
    }
    return Status::OK();
}
void RuntimeFilterProbeCollector::close(RuntimeState* state) {
    for (auto& it : _descriptors) {
        RuntimeFilterProbeDescriptor* rf_desc = it.second;
        rf_desc->close(state);
    }
}

// do_evaluate is reentrant, can be called concurrently by multiple operators that shared the same
// RuntimeFilterProbeCollector.
Status RuntimeFilterProbeCollector::do_evaluate(Chunk* chunk, RuntimeMembershipFilterEvalContext& eval_context) {
    if (eval_context.mode == RuntimeMembershipFilterEvalContext::Mode::M_ONLY_TOPN) {
        RETURN_IF_ERROR(update_selectivity(chunk, eval_context));
        return Status::OK();
    } else {
        if ((eval_context.input_chunk_nums++ & 31) == 0) {
            RETURN_IF_ERROR(update_selectivity(chunk, eval_context));
            return Status::OK();
        }
    }

    auto& seletivity_map = eval_context.selectivity;
    if (seletivity_map.empty()) {
        return Status::OK();
    }

    auto& selection = eval_context.running_context.selection;
    eval_context.running_context.use_merged_selection = false;
    eval_context.running_context.compatibility =
            _runtime_state->func_version() <= 3 || !_runtime_state->enable_pipeline_engine();

    for (auto& kv : seletivity_map) {
        RuntimeFilterProbeDescriptor* rf_desc = kv.second;
        const RuntimeFilter* filter = rf_desc->runtime_filter(eval_context.driver_sequence);
        bool skip_topn = eval_context.mode == RuntimeMembershipFilterEvalContext::Mode::M_WITHOUT_TOPN;
        if ((skip_topn && rf_desc->is_stream_build_filter()) || filter == nullptr || filter->always_true()) {
            continue;
        }
        // TopN (min/max) stream-build RFs push down ONLY as zonemap page-range pruning; they
        // are NOT applied as row-level ColumnPredicates in storage, so they must still be
        // evaluated per-chunk to trim within-page survivors (e.g. ORDER BY ... LIMIT over a wide
        // segment).
        if (rf_desc->has_push_down_to_storage() &&
            (!rf_desc->is_stream_build_filter() || rf_desc->probe_expr_ctx() == nullptr)) {
            continue;
        }
        // Aggregate (AGG_FILTER) stream-build RFs are IN filters (colocate GRFs) applied via
        // hash-partition / storage pushdown; the single-column InRuntimeFilter::evaluate() is an
        // unimplemented stub that throws "not supported". Never evaluate IN filters per-chunk
        // here (regardless of has_push_down_to_storage()).
        if (filter->type() == RuntimeFilterSerializeType::IN_FILTER) {
            continue;
        }

        auto* ctx = rf_desc->probe_expr_ctx();
        ASSIGN_OR_RETURN(ColumnPtr column, ctx->evaluate(chunk));

        // for colocate grf
        RETURN_IF_ERROR(compute_hash_values(chunk, column.get(), rf_desc, eval_context));

        filter->evaluate(column.get(), &eval_context.running_context);

        auto true_count = SIMD::count_nonzero(selection);
        eval_context.run_filter_nums += 1;

        if (true_count == 0) {
            chunk->set_num_rows(0);
            return Status::OK();
        } else {
            chunk->filter(selection);
        }
    }
    return Status::OK();
}

Status RuntimeFilterProbeCollector::do_evaluate_partial_chunk(Chunk* partial_chunk,
                                                              RuntimeMembershipFilterEvalContext& eval_context) {
    auto& selection = eval_context.running_context.selection;
    eval_context.running_context.use_merged_selection = false;
    eval_context.running_context.compatibility =
            _runtime_state->func_version() <= 3 || !_runtime_state->enable_pipeline_engine();

    // since partial chunk is currently very lightweight (a bunch of const columns), use every runtime filter if possible
    // without computing each rf's selectivity
    for (auto kv : _descriptors) {
        RuntimeFilterProbeDescriptor* rf_desc = kv.second;
        const RuntimeFilter* filter = rf_desc->runtime_filter(eval_context.driver_sequence);
        if (filter == nullptr || filter->always_true()) {
            continue;
        }

        auto* probe_expr = rf_desc->probe_expr_ctx();
        auto* partition_by_exprs = rf_desc->partition_by_expr_contexts();

        // do not allow struct subfield
        bool can_use_rf_on_partial_chunk = probe_expr->root()->get_subfields(nullptr) == 0;
        for (auto* part_by_expr : *partition_by_exprs) {
            can_use_rf_on_partial_chunk &= part_by_expr->root()->get_subfields(nullptr) == 0;
        }
        can_use_rf_on_partial_chunk &= can_evaluate_on_chunk(rf_desc, partial_chunk);

        // skip runtime filter that references a non-existent column for the partial chunk
        if (!can_use_rf_on_partial_chunk) {
            continue;
        }

        ASSIGN_OR_RETURN(ColumnPtr column, probe_expr->evaluate(partial_chunk));
        // for colocate grf
        RETURN_IF_ERROR(compute_hash_values(partial_chunk, column.get(), rf_desc, eval_context));
        filter->evaluate(column.get(), &eval_context.running_context);

        auto true_count = SIMD::count_nonzero(selection);
        eval_context.run_filter_nums += 1;

        if (true_count == 0) {
            partial_chunk->set_num_rows(0);
            return Status::OK();
        } else {
            partial_chunk->filter(selection);
        }
    }
    return Status::OK();
}

void RuntimeFilterProbeCollector::init_counter() {
    _eval_context.join_runtime_filter_timer = ADD_TIMER(_runtime_profile, "JoinRuntimeFilterTime");
    _eval_context.join_runtime_filter_hash_timer = ADD_TIMER(_runtime_profile, "JoinRuntimeFilterHashTime");
    _eval_context.join_runtime_filter_input_counter =
            ADD_COUNTER(_runtime_profile, "JoinRuntimeFilterInputRows", TUnit::UNIT);
    _eval_context.join_runtime_filter_output_counter =
            ADD_COUNTER(_runtime_profile, "JoinRuntimeFilterOutputRows", TUnit::UNIT);
    _eval_context.join_runtime_filter_eval_counter =
            ADD_COUNTER(_runtime_profile, "JoinRuntimeFilterEvaluate", TUnit::UNIT);
}

Status RuntimeFilterProbeCollector::evaluate(Chunk* chunk) {
    if (_descriptors.empty()) return Status::OK();
    if (_eval_context.join_runtime_filter_timer == nullptr) {
        init_counter();
    }
    return evaluate(chunk, _eval_context);
}

Status RuntimeFilterProbeCollector::evaluate(Chunk* chunk, RuntimeMembershipFilterEvalContext& eval_context) {
    if (_descriptors.empty()) return Status::OK();
    size_t before = chunk->num_rows();
    if (before == 0) return Status::OK();

    {
        SCOPED_TIMER(eval_context.join_runtime_filter_timer);
        COUNTER_UPDATE(eval_context.join_runtime_filter_input_counter, before);
        eval_context.run_filter_nums = 0;
        RETURN_IF_ERROR(do_evaluate(chunk, eval_context));
        size_t after = chunk->num_rows();
        COUNTER_UPDATE(eval_context.join_runtime_filter_output_counter, after);
        COUNTER_UPDATE(eval_context.join_runtime_filter_eval_counter, eval_context.run_filter_nums);
    }
    return Status::OK();
}

Status RuntimeFilterProbeCollector::evaluate_partial_chunk(Chunk* partial_chunk,
                                                           RuntimeMembershipFilterEvalContext& eval_context) {
    if (_descriptors.empty()) return Status::OK();
    size_t before = partial_chunk->num_rows();
    if (before == 0) return Status::OK();

    {
        SCOPED_TIMER(eval_context.join_runtime_filter_timer);
        COUNTER_UPDATE(eval_context.join_runtime_filter_input_counter, before);
        eval_context.run_filter_nums = 0;
        RETURN_IF_ERROR(do_evaluate_partial_chunk(partial_chunk, eval_context));
        size_t after = partial_chunk->num_rows();
        COUNTER_UPDATE(eval_context.join_runtime_filter_output_counter, after);
        COUNTER_UPDATE(eval_context.join_runtime_filter_eval_counter, eval_context.run_filter_nums);
    }
    return Status::OK();
}

Status RuntimeFilterProbeCollector::compute_hash_values(Chunk* chunk, const Column* column,
                                                        RuntimeFilterProbeDescriptor* rf_desc,
                                                        RuntimeMembershipFilterEvalContext& eval_context) {
    // TODO: Hash values will be computed multi times for runtime filters with the same partition_by_exprs.
    SCOPED_TIMER(eval_context.join_runtime_filter_hash_timer);
    const RuntimeFilter* filter = rf_desc->runtime_filter(eval_context.driver_sequence);
    DCHECK(filter);
    if (filter->num_hash_partitions() == 0) {
        return Status::OK();
    }

    // Set exchange_hash_function_version from RuntimeState query_options
    // 0: FNV (default for backward compatibility), 1: XXH3
    if (_runtime_state != nullptr && _runtime_state->query_options().__isset.exchange_hash_function_version) {
        eval_context.running_context.exchange_hash_function_version =
                _runtime_state->query_options().exchange_hash_function_version;
    } else {
        eval_context.running_context.exchange_hash_function_version = 0; // Default to FNV
    }

    if (rf_desc->partition_by_expr_contexts()->empty()) {
        filter->compute_partition_index(rf_desc->layout(), {column}, &eval_context.running_context);
    } else {
        // Used to hold generated columns
        Columns column_holders;
        std::vector<const Column*> partition_by_columns;
        for (auto& partition_ctx : *(rf_desc->partition_by_expr_contexts())) {
            ASSIGN_OR_RETURN(ColumnPtr partition_column, partition_ctx->evaluate(chunk));
            partition_by_columns.push_back(partition_column.get());
            column_holders.emplace_back(std::move(partition_column));
        }
        filter->compute_partition_index(rf_desc->layout(), partition_by_columns, &eval_context.running_context);
    }
    return Status::OK();
}

Status RuntimeFilterProbeCollector::update_selectivity(Chunk* chunk, RuntimeMembershipFilterEvalContext& eval_context) {
    size_t chunk_size = chunk->num_rows();
    auto& merged_selection = eval_context.running_context.merged_selection;
    auto& use_merged_selection = eval_context.running_context.use_merged_selection;
    eval_context.running_context.compatibility =
            _runtime_state->func_version() <= 3 || !_runtime_state->enable_pipeline_engine();
    auto& seletivity_map = eval_context.selectivity;
    use_merged_selection = true;

    seletivity_map.clear();
    for (auto& kv : _descriptors) {
        RuntimeFilterProbeDescriptor* rf_desc = kv.second;
        const RuntimeFilter* filter = rf_desc->runtime_filter(eval_context.driver_sequence);
        bool should_use = eval_context.mode == RuntimeMembershipFilterEvalContext::Mode::M_ONLY_TOPN &&
                          rf_desc->is_stream_build_filter();
        if (filter == nullptr || (!should_use && filter->always_true())) {
            continue;
        }
        if (eval_context.mode == RuntimeMembershipFilterEvalContext::Mode::M_WITHOUT_TOPN &&
            rf_desc->is_stream_build_filter()) {
            continue;
        } else if (eval_context.mode == RuntimeMembershipFilterEvalContext::Mode::M_ONLY_TOPN &&
                   !rf_desc->is_stream_build_filter()) {
            continue;
        }

        // TopN (min/max) stream-build RFs push down ONLY as zonemap page-range pruning; they
        // are NOT applied as row-level ColumnPredicates in storage, so they must still be
        // evaluated per-chunk to trim within-page survivors (e.g. ORDER BY ... LIMIT over a wide
        // segment).
        if (rf_desc->has_push_down_to_storage() &&
            (!rf_desc->is_stream_build_filter() || rf_desc->probe_expr_ctx() == nullptr)) {
            continue;
        }
        // Aggregate (AGG_FILTER) stream-build RFs are IN filters (colocate GRFs) applied via
        // hash-partition / storage pushdown; the single-column InRuntimeFilter::evaluate() is an
        // unimplemented stub that throws "not supported". Never evaluate IN filters per-chunk
        // here (regardless of has_push_down_to_storage()).
        if (filter->type() == RuntimeFilterSerializeType::IN_FILTER) {
            continue;
        }
        // do_evaluate only runs filters chosen here, so this check covers it as well.
        if (!can_evaluate_on_chunk(rf_desc, chunk)) {
            continue;
        }
        auto& selection = eval_context.running_context.use_merged_selection
                                  ? eval_context.running_context.merged_selection
                                  : eval_context.running_context.selection;
        auto ctx = rf_desc->probe_expr_ctx();
        ASSIGN_OR_RETURN(ColumnPtr column, ctx->evaluate(chunk));
        // for colocate grf
        RETURN_IF_ERROR(compute_hash_values(chunk, column.get(), rf_desc, eval_context));
        // true count is not accummulated, it is evaluated for each RF respectively
        filter->evaluate(column.get(), &eval_context.running_context);
        auto true_count = SIMD::count_nonzero(selection);
        eval_context.run_filter_nums += 1;
        double selectivity = true_count * 1.0 / chunk_size;
        if (selectivity <= 0.5) {                          // useful filter
            if (selectivity < _early_return_selectivity) { // very useful filter, could early return
                seletivity_map.clear();
                seletivity_map.emplace(selectivity, rf_desc);
                chunk->filter(selection);
                return Status::OK();
            }

            // Only choose three most selective runtime filters
            if (seletivity_map.size() < 3) {
                seletivity_map.emplace(selectivity, rf_desc);
            } else {
                auto it = seletivity_map.end();
                it--;
                if (selectivity < it->first) {
                    seletivity_map.erase(it);
                    seletivity_map.emplace(selectivity, rf_desc);
                }
            }

            if (use_merged_selection) {
                use_merged_selection = false;
            } else {
                uint8_t* dest = merged_selection.data();
                const uint8_t* src = selection.data();
                for (size_t j = 0; j < chunk_size; ++j) {
                    dest[j] = src[j] & dest[j];
                }
            }
        } else if (rf_desc->is_stream_build_filter() &&
                   eval_context.mode == RuntimeMembershipFilterEvalContext::Mode::M_ONLY_TOPN) {
            seletivity_map.emplace(selectivity, rf_desc);
        }
    }
    if (!seletivity_map.empty()) {
        chunk->filter(merged_selection);
    }
    return Status::OK();
}

std::string RuntimeFilterProbeCollector::debug_string() const {
    std::stringstream ss;
    ss << "RFColl(";
    for (auto& it : _descriptors) {
        RuntimeFilterProbeDescriptor* desc = it.second;
        if (desc != nullptr) {
            ss << "[" << desc->debug_string() << "]";
        }
    }
    ss << ")";
    return ss.str();
}

void RuntimeFilterProbeCollector::add_descriptor(RuntimeFilterProbeDescriptor* desc) {
    _descriptors[desc->filter_id()] = desc;
}

void RuntimeFilterProbeDescriptor::set_runtime_filter(const RuntimeFilter* rf) {
    auto notify = DeferOp([this]() {
        FAIL_POINT_TRIGGER_EXECUTE(global_runtime_filter_sync_B, { this->barrier.arrive_B(); });
        if (_runtime_state && _runtime_state->fragment_prepared()) {
            for (auto& observer : _ready_observers) {
                observer();
            }
        }
    });
    const RuntimeFilter* expected = nullptr;
    _runtime_filter.compare_exchange_strong(expected, rf, std::memory_order_seq_cst, std::memory_order_seq_cst);
    if (_ready_timestamp == 0 && rf != nullptr && _latency_timer != nullptr) {
        _ready_timestamp = UnixMillis();
        COUNTER_SET(_latency_timer, (_ready_timestamp - _open_timestamp) * 1000);
    }
}

void RuntimeFilterProbeDescriptor::set_shared_runtime_filter(const std::shared_ptr<const RuntimeFilter>& rf) {
    std::shared_ptr<const RuntimeFilter> old_value = nullptr;
    if (std::atomic_compare_exchange_strong(&_shared_runtime_filter, &old_value, rf)) {
        set_runtime_filter(_shared_runtime_filter.get());
    }
}

} // namespace starrocks
