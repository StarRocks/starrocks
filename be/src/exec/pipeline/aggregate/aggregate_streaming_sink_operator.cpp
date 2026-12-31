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

#include "aggregate_streaming_sink_operator.h"

#include <variant>

#include "base/simd/simd.h"
#include "column/vectorized_fwd.h"
#include "common/config_exec_flow_fwd.h"
#include "exec_primitive/pipeline/pipeline_fwd.h"
#include "runtime/current_thread.h"
namespace starrocks::pipeline {

Status AggregateStreamingSinkOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare(state));
    _aggregator->attach_sink_observer(state, this->_observer);
    return Status::OK();
}

Status AggregateStreamingSinkOperator::prepare_local_state(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare_local_state(state));
    RETURN_IF_ERROR(_aggregator->prepare(state, _unique_metrics.get()));
    if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::LIMITED_MEM) {
        _limited_mem_state.limited_memory_size = config::streaming_agg_limited_memory_size;
    }
    if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::AUTO ||
        _aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::LIMITED_MEM) {
        _auto_grow_chunk_counter = ADD_COUNTER(_unique_metrics, "AutoGrowChunkCount", TUnit::UNIT);
    }
    _init_bound_force_preaggregation();
    RETURN_IF_ERROR(_aggregator->open(state));
    return Status::OK();
}

void AggregateStreamingSinkOperator::_init_bound_force_preaggregation() {
    // Bound only the FORCE_PREAGGREGATION the FE allows. A local limit keeps the first groups it sees, so a group
    // sent twice could take the place of another one; keep the whole table then.
    _bound_force_preaggregation =
            _aggregator->limit() == -1 &&
            _aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::FORCE_PREAGGREGATION &&
            _aggregator->bound_force_preaggregation();
    if (_bound_force_preaggregation) {
        _hash_table_hand_off_counter = ADD_COUNTER(_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);
    }
}

void AggregateStreamingSinkOperator::close(RuntimeState* state) {
    _publish_hash_table_memory_usage();
    _aggregator->unref(state);
    Operator::close(state);
}

Status AggregateStreamingSinkOperator::set_finishing(RuntimeState* state) {
    auto notify = _aggregator->defer_notify_source();
    _is_finished = true;
    // skip processing if cancelled
    if (state->is_cancelled()) {
        return Status::OK();
    }

    // While the source owns the hash table it sets ht_eos itself once the table is drained.
    if (!_aggregator->is_streaming_all_states() && _aggregator->hash_map_variant().size() == 0) {
        _aggregator->set_ht_eos();
    }

    _aggregator->sink_complete();
    return Status::OK();
}

StatusOr<ChunkPtr> AggregateStreamingSinkOperator::pull_chunk(RuntimeState* state) {
    return Status::InternalError("Not support");
}

void AggregateStreamingSinkOperator::set_execute_mode(int performance_level) {
    if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::AUTO) {
        _aggregator->streaming_preaggregation_mode() = TStreamingPreaggregationMode::LIMITED_MEM;
    }
    // The driver may call this on the way to set_finishing, after the hash table was handed to the source.
    const int64_t hash_map_usage = _aggregator->is_streaming_all_states() ? config::streaming_agg_limited_memory_size
                                                                          : _aggregator->hash_map_memory_usage();
    _limited_mem_state.limited_memory_size = LimitedMemAggState::clamp_budget(
            hash_map_usage, config::streaming_agg_limited_memory_size, _aggregator->has_only_pod_states());
    // The budget of one driver, so average it over the drivers.
    auto* budget = _unique_metrics->add_counter("LimitedMemoryBudget", TUnit::BYTES,
                                                RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    COUNTER_SET(budget, static_cast<int64_t>(_limited_mem_state.limited_memory_size));
}

void AggregateStreamingSinkOperator::_update_revocable_mem_bytes() {
    // Once streaming_all_states is set, the source drains the hash table and may rebuild it in reset_state(), so
    // the sink must not read it. Only the sink sets the flag and the source clears it after the rebuild, so a
    // cleared flag means the table is the sink's again.
    if (_aggregator->is_streaming_all_states()) {
        return;
    }
    set_revocable_mem_bytes(_aggregator->hash_map_variant().allocated_memory_usage(_aggregator->mem_pool()));
}

Status AggregateStreamingSinkOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    DeferOp update_revocable_bytes{[this]() { _update_revocable_mem_bytes(); }};
    size_t chunk_size = chunk->num_rows();
    _aggregator->update_num_input_rows(chunk_size);
    COUNTER_UPDATE(_aggregator->input_row_count(), chunk_size);

    RETURN_IF_ERROR(_aggregator->evaluate_groupby_exprs(chunk.get()));
    if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::FORCE_STREAMING) {
        RETURN_IF_ERROR(_push_chunk_by_force_streaming(chunk));
    } else if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::FORCE_PREAGGREGATION) {
        if (_bound_force_preaggregation) {
            RETURN_IF_ERROR(_push_chunk_by_bounded_preaggregation(state, chunk, chunk_size));
        } else {
            RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(state, chunk, chunk_size));
        }
    } else if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::LIMITED_MEM) {
        RETURN_IF_ERROR(_push_chunk_by_limited_memory(state, chunk, chunk_size));
    } else {
        RETURN_IF_ERROR(_push_chunk_by_auto(state, chunk, chunk_size));
    }
    RETURN_IF_ERROR(_aggregator->check_has_error());

    return Status::OK();
}

Status AggregateStreamingSinkOperator::_build_topn_runtime_filter(RuntimeState* state) {
    const auto& rf_build_descs = factory()->build_runtime_filters();
    // all runtime filter should be topn_filter and limit > 0
    if (rf_build_descs.empty() || !std::all_of(rf_build_descs.begin(), rf_build_descs.end(), [](auto* desc) {
            return desc->type() == TRuntimeFilterBuildType::TOPN_FILTER && desc->limit() > 0;
        })) {
        return Status::OK();
    }
    auto& rf_build_desc = rf_build_descs[0];
    size_t hash_table_size = _aggregator->hash_map_variant().size();
    size_t limit = rf_build_desc->limit();
    // if the hash table size is less than limit or the hash table size is the same as the last time, skip building the topn runtime filter
    if (hash_table_size < limit || hash_table_size == _hash_table_size) {
        return Status::OK();
    }
    _hash_table_size = hash_table_size;

    std::list<RuntimeFilterBuildDescriptor*> build_descs(rf_build_descs.begin(), rf_build_descs.end());
    for (size_t i = 0; i < rf_build_descs.size(); ++i) {
        auto rf = _aggregator->build_topn_filters(state, rf_build_descs[i]);
        if (rf == nullptr) {
            continue;
        }
        rf_build_descs[i]->set_or_intersect_filter(rf);
    }

    if (std::all_of(build_descs.begin(), build_descs.end(),
                    [](auto* desc) { return desc->runtime_filter() != nullptr; })) {
        state->runtime_filter_port()->publish_runtime_filters(build_descs);
        for (auto* desc : build_descs) {
            VLOG(2) << "publish topn runtime filter: " << desc->runtime_filter()->rf_version() << ","
                    << desc->runtime_filter()->debug_string() << desc->runtime_filter();
        }
    }

    return Status::OK();
}

Status AggregateStreamingSinkOperator::_push_chunk_by_force_streaming(const ChunkPtr& chunk) {
    SCOPED_TIMER(_aggregator->streaming_timer());
    ChunkPtr res = std::make_shared<Chunk>();
    RETURN_IF_ERROR(_aggregator->output_chunk_by_streaming(chunk.get(), &res));
    _aggregator->offer_chunk_to_buffer(res);
    return Status::OK();
}

Status AggregateStreamingSinkOperator::_push_chunk_by_force_preaggregation(RuntimeState* state, const ChunkPtr& chunk,
                                                                           const size_t chunk_size) {
    SCOPED_TIMER(_aggregator->agg_compute_timer());
    TRY_CATCH_ALLOC_SCOPE_START();
    if (_aggregator->topn_runtime_filter_builder() == nullptr) {
        _aggregator->build_hash_map(chunk_size);
    } else {
        _aggregator->build_hash_map_with_topn_runtime_filter(chunk_size);
    }
    RETURN_IF_ERROR(_build_topn_runtime_filter(state));

    if (_aggregator->is_none_group_by_exprs()) {
        RETURN_IF_ERROR(_aggregator->compute_single_agg_state(chunk.get(), chunk_size));
    } else {
        RETURN_IF_ERROR(_aggregator->compute_batch_agg_states(chunk.get(), chunk_size));
    }

    _aggregator->try_convert_to_two_level_map();
    TRY_CATCH_ALLOC_SCOPE_END();

    COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_map_variant().size());
    return Status::OK();
}

// FORCE_PREAGGREGATION keeps every group it sees. When the groups are spread across instances, every instance builds a
// hash table of nearly all groups, which can run the BE out of memory. Bound it: up to the limited memory budget the
// table grows freely; beyond it, it grows only while AUTO's reduction test would grow it, and otherwise is handed to
// the source and started anew (where AUTO would pass the rows through). A table that reduces the input well grows as
// under AUTO. Under memory pressure (set_execute_mode) it is also handed off once it exceeds the latched budget. The
// downstream merge combines the partial results, so the result is unchanged. The FE turns this off when the parent
// needs each group once (a per-pipeline TopN without merge).
Status AggregateStreamingSinkOperator::_push_chunk_by_bounded_preaggregation(RuntimeState* state, const ChunkPtr& chunk,
                                                                             const size_t chunk_size) {
    RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(state, chunk, chunk_size));
    _hand_off_hash_table_if_needed();
    return Status::OK();
}

// Called after a chunk was aggregated: decides whether the next chunk may still go into the table.
bool AggregateStreamingSinkOperator::_should_hand_off_hash_table() const {
    if (_limited_mem_state.has_limited(*_aggregator)) {
        return true;
    }
    const auto& ht = _aggregator->hash_map_variant();
    // Below the limited memory budget the table grows freely: AUTO judges the reduction early and can stop a table that
    // would reduce the input well later, which is what forcing pre-aggregation is for.
    const auto ht_bytes = static_cast<int64_t>(ht.allocated_memory_usage(_aggregator->mem_pool()));
    if (ht_bytes < config::streaming_agg_limited_memory_size) {
        return false;
    }
    // Above it, the same reduction test as AUTO: keep growing a table that reduces the input well, hand off one that
    // does not. Unlike AUTO, do not wait for need_expand(): it compares the totals of a two-level table, whose
    // sub-tables rehash on their own, so it can stay false while the table keeps growing. The current chunk is already
    // aggregated, so all input rows count (reset_state() restarts the counts) and no pending chunk is excluded.
    return !_aggregator->should_expand_preagg_hash_tables(_aggregator->num_input_rows(), 0, ht_bytes, ht.size());
}

void AggregateStreamingSinkOperator::_hand_off_hash_table_if_needed() {
    if (!_should_hand_off_hash_table()) {
        return;
    }
    COUNTER_UPDATE(_hash_table_hand_off_counter, 1);
    // Measure the table while the sink still owns it; close() reports this if the source has not rebuilt it.
    _handed_off_hash_table_memory_usage = _aggregator->hash_map_memory_usage();
    auto notify = _aggregator->defer_notify_source();
    _aggregator->set_streaming_all_states(true);
}

Status AggregateStreamingSinkOperator::_push_chunk_by_selective_preaggregation(
        const ChunkPtr& chunk, const size_t chunk_size, bool need_build, std::optional<size_t> precomputed_zero_count) {
    TRY_CATCH_ALLOC_SCOPE_START();
    if (need_build) {
        SCOPED_TIMER(_aggregator->agg_compute_timer());
        _aggregator->build_hash_map_with_selection(chunk_size);
    }

    DCHECK(!need_build || !precomputed_zero_count.has_value());
    DCHECK(!precomputed_zero_count.has_value() ||
           *precomputed_zero_count == SIMD::count_zero(_aggregator->streaming_selection()));
    const size_t zero_count = precomputed_zero_count.has_value() ? *precomputed_zero_count
                                                                 : SIMD::count_zero(_aggregator->streaming_selection());

    // very poor aggregation: when all selection bytes are non-zero (contains no zeros)
    if (zero_count == 0) {
        SCOPED_TIMER(_aggregator->streaming_timer());
        ChunkPtr res = std::make_shared<Chunk>();
        RETURN_IF_ERROR(_aggregator->output_chunk_by_streaming(chunk.get(), &res));
        _aggregator->offer_chunk_to_buffer(res);
    }
    // very high aggregation: when all selection bytes are zero
    else if (zero_count == _aggregator->streaming_selection().size()) {
        SCOPED_TIMER(_aggregator->agg_compute_timer());
        RETURN_IF_ERROR(_aggregator->compute_batch_agg_states(chunk.get(), chunk_size));
    } else {
        // middle cases, first aggregate locally and output by stream
        {
            SCOPED_TIMER(_aggregator->agg_compute_timer());
            RETURN_IF_ERROR(_aggregator->compute_batch_agg_states_with_selection(chunk.get(), chunk_size));
        }
        {
            SCOPED_TIMER(_aggregator->streaming_timer());
            ChunkPtr res = std::make_shared<Chunk>();
            RETURN_IF_ERROR(_aggregator->output_chunk_by_streaming_with_selection(chunk.get(), &res));
            _aggregator->offer_chunk_to_buffer(res);
        }
    }
    TRY_CATCH_ALLOC_SCOPE_END();
    COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_map_variant().size());
    return Status::OK();
}

size_t AggregateStreamingSinkOperator::_auto_grow_max_bytes() const {
    const auto configured = static_cast<size_t>(std::max<int64_t>(config::streaming_agg_auto_grow_max_bytes, 0));
    const size_t max_bytes = std::min(AggrAutoContext::MaxHtSize, configured);
    // In LIMITED_MEM mode the table is handed to the source at the budget, so a larger one never gets complete.
    const size_t budget = _limited_mem_state.limited_memory_size;
    return budget > 0 ? std::min(max_bytes, budget) : max_bytes;
}

/* A state machine autoly chooses different preaggregation modes. If the initial preaggregation cannot insert
 * more data into hash table, the state shifts from INIT_PREAGG to ADJUST. The ADJUST state has 4 branches:
 * (1) If the chunk is not highly aggregated yet, but its hit rate says that a table with all the groups stays below
 *     _auto_grow_max_bytes(), aggregating the chunk to grow the table and staying in ADJUST state, to check the next
 *     chunk again;
 * (2) Else if continuous AggrAutoContext::StableLimit chunks are lowly aggregated, shifting to PASS_THROUGH state;
 * (3) Else if continuous AggrAutoContext::StableLimit chunks are highly aggregated, shifting to PREAGG state;
 * (4) otherwise or the ADJUST state sustains continuous_limit times, shifting to SELECTIVE_PREAGG state.
 *
 * PASS_THROUGH state sustains continuous_limit times, it will force doing preaggregation if the hash table's size <
 * MaxHtSize, otherwise it will go to ADJUST state. Doing FORCE_PREAGG aims freshening the hash table with new coming
 * rows, helping to aggregating new coming chunks with limiting the size of hash table.
 *
 * FORCE_PREAGG/PREAGG state aggregates AggrAutoContext::PreaggLimit chunks, then going to ADJUST state. PreaggLimit
 * should be small enough to limit the size of hash table.
 *
 * SELECTIVE_PREAGG state aggregates continuous_limit chunks, then shifting to ADJUST state.
 */
Status AggregateStreamingSinkOperator::_push_chunk_by_auto(RuntimeState* state, const ChunkPtr& chunk,
                                                           const size_t chunk_size) {
    size_t allocated_bytes = _aggregator->hash_map_variant().allocated_memory_usage(_aggregator->mem_pool());
    const size_t continuous_limit = _auto_context.get_continuous_limit();
    switch (_auto_state) {
    case AggrAutoState::INIT_PREAGG: {
        bool ht_needs_expansion = _aggregator->hash_map_variant().need_expand(chunk_size);
        _auto_context.init_preagg_count++;
        if (!ht_needs_expansion ||
            _aggregator->should_expand_preagg_hash_tables(_aggregator->num_input_rows(), chunk_size, allocated_bytes,
                                                          _aggregator->hash_map_variant().size())) {
            // hash table is not full or allow to expand the hash table according reduction rate
            SCOPED_TIMER(_aggregator->agg_compute_timer());
            TRY_CATCH_ALLOC_SCOPE_START()
            _aggregator->build_hash_map(chunk_size);
            if (_aggregator->is_none_group_by_exprs()) {
                RETURN_IF_ERROR(_aggregator->compute_single_agg_state(chunk.get(), chunk_size));
            } else {
                RETURN_IF_ERROR(_aggregator->compute_batch_agg_states(chunk.get(), chunk_size));
            }

            _aggregator->try_convert_to_two_level_map();
            TRY_CATCH_ALLOC_SCOPE_END()

            COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_map_variant().size());
            break;
        } else {
            _auto_state = AggrAutoState::ADJUST;
            _auto_context.adjust_count = 0;
            VLOG_ROW << "auto agg: " << _auto_context.get_auto_state_string(AggrAutoState::INIT_PREAGG) << " "
                     << _auto_context.init_preagg_count << " -> " << _auto_context.get_auto_state_string(_auto_state);
        }
    }
    case AggrAutoState::ADJUST: {
        _auto_context.adjust_count++;
        {
            SCOPED_TIMER(_aggregator->agg_compute_timer());
            TRY_CATCH_BAD_ALLOC(_aggregator->build_hash_map_with_selection(chunk_size));
        }

        size_t hit_count = SIMD::count_zero(_aggregator->streaming_selection());
        if (!_auto_context.is_high_reduction(hit_count, chunk_size) && _aggregator->has_only_pod_states() &&
            _auto_context.can_hold_all_groups(hit_count, chunk_size, _aggregator->memory_usage(),
                                              _auto_grow_max_bytes())) {
            VLOG_ROW << "auto agg: grow the table, all groups are expected to fit, hit rate "
                     << hit_count * 1.0 / chunk_size << ", memory usage " << _aggregator->memory_usage();
            COUNTER_UPDATE(_auto_grow_chunk_counter, 1);
            RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(state, chunk, chunk_size));
            _auto_context.adjust_count = 0;
            _auto_context.pass_through_count = 0;
            _auto_context.preagg_count = 0;
            _auto_context.selective_preagg_count = 0;
        } else if (_auto_context.adjust_count < continuous_limit &&
                   _auto_context.is_low_reduction(hit_count, chunk_size)) {
            RETURN_IF_ERROR(_push_chunk_by_force_streaming(chunk));
            _auto_context.pass_through_count++;
            _auto_context.preagg_count = 0;
            _auto_context.selective_preagg_count = 0;
            if (_auto_context.pass_through_count == AggrAutoContext::StableLimit) {
                _auto_state = AggrAutoState::PASS_THROUGH;
                VLOG_ROW << "auto agg: continuous " << AggrAutoContext::StableLimit << " low reduction "
                         << hit_count * 1.0 / chunk_size << " "
                         << _auto_context.get_auto_state_string(AggrAutoState::ADJUST) << " -> "
                         << _auto_context.get_auto_state_string(_auto_state);
            }

        } else if (_auto_context.adjust_count < continuous_limit &&
                   _auto_context.is_high_reduction(hit_count, chunk_size) &&
                   allocated_bytes < AggrAutoContext::MaxHtSize) {
            RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(state, chunk, chunk_size));

            _auto_context.preagg_count++;
            _auto_context.pass_through_count = 0;
            _auto_context.selective_preagg_count = 0;
            if (_auto_context.preagg_count == AggrAutoContext::StableLimit) {
                _auto_state = AggrAutoState::PREAGG;
                _auto_context.preagg_count = 0;
                VLOG_ROW << "auto agg: continuous " << AggrAutoContext::StableLimit << " high reduction "
                         << hit_count * 1.0 / chunk_size << " "
                         << _auto_context.get_auto_state_string(AggrAutoState::ADJUST) << " -> "
                         << _auto_context.get_auto_state_string(_auto_state);
            }
        } else {
            RETURN_IF_ERROR(_push_chunk_by_selective_preaggregation(chunk, chunk_size, false, hit_count));
            _auto_context.selective_preagg_count++;
            _auto_context.pass_through_count = 0;
            _auto_context.preagg_count = 0;
            if (_auto_context.selective_preagg_count == AggrAutoContext::StableLimit) {
                _auto_state = AggrAutoState::SELECTIVE_PREAGG;
                VLOG_ROW << "auto agg: continuous " << AggrAutoContext::StableLimit << " "
                         << _auto_context.get_auto_state_string(AggrAutoState::ADJUST)
                         << _auto_context.get_auto_state_string(_auto_state);
            }
        }
        break;
    }
    case AggrAutoState::PASS_THROUGH: {
        RETURN_IF_ERROR(_push_chunk_by_force_streaming(chunk));
        _auto_context.pass_through_count++;
        if (_auto_context.pass_through_count > continuous_limit) {
            _auto_state =
                    allocated_bytes < AggrAutoContext::MaxHtSize ? AggrAutoState::FORCE_PREAGG : AggrAutoState::ADJUST;
            _auto_context.pass_through_count = 0;
            _auto_context.preagg_count = 0;
            _auto_context.adjust_count = 0;

            VLOG_ROW << "auto agg: continuous " << continuous_limit << " "
                     << _auto_context.get_auto_state_string(AggrAutoState::PASS_THROUGH) << " -> "
                     << _auto_context.get_auto_state_string(_auto_state);
            _auto_context.update_continuous_limit();
        }
        break;
    }
    case AggrAutoState::FORCE_PREAGG:
    case AggrAutoState::PREAGG: {
        RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(state, chunk, chunk_size));
        _auto_context.preagg_count++;
        auto limit = _auto_state == AggrAutoState::FORCE_PREAGG ? AggrAutoContext::ForcePreaggLimit
                                                                : AggrAutoContext::PreaggLimit;
        if (_auto_context.preagg_count > limit) {
            auto current_state = _auto_context.get_auto_state_string(_auto_state);
            _auto_state = AggrAutoState::ADJUST;
            _auto_context.preagg_count = 0;
            _auto_context.adjust_count = 0;
            VLOG_ROW << "auto agg: continuous " << AggrAutoContext::PreaggLimit << " " << current_state << " -> "
                     << _auto_context.get_auto_state_string(_auto_state);
        }
        break;
    }
    case AggrAutoState::SELECTIVE_PREAGG: {
        RETURN_IF_ERROR(_push_chunk_by_selective_preaggregation(chunk, chunk_size, true));
        _auto_context.selective_preagg_count++;
        if (_auto_context.selective_preagg_count > continuous_limit) {
            _auto_state = AggrAutoState::ADJUST;
            _auto_context.selective_preagg_count = 0;
            _auto_context.adjust_count = 0;
            VLOG_ROW << "auto agg: continuous " << continuous_limit << " "
                     << _auto_context.get_auto_state_string(AggrAutoState::SELECTIVE_PREAGG) << " -> "
                     << _auto_context.get_auto_state_string(_auto_state);
            _auto_context.update_continuous_limit();
        }
        break;
    }
    }
    return Status::OK();
}

Status AggregateStreamingSinkOperator::_push_chunk_by_limited_memory(RuntimeState* state, const ChunkPtr& chunk,
                                                                     const size_t chunk_size) {
    if (_limited_mem_state.has_limited(*_aggregator)) {
        RETURN_IF_ERROR(_push_chunk_by_force_streaming(chunk));
        // Measure the table while the sink still owns it; close() reports this if the source has not rebuilt it.
        _handed_off_hash_table_memory_usage = _aggregator->hash_map_memory_usage();
        auto notify = _aggregator->defer_notify_source();
        _aggregator->set_streaming_all_states(true);
    } else {
        RETURN_IF_ERROR(_push_chunk_by_auto(state, chunk, chunk_size));
    }
    return Status::OK();
}

Status AggregateStreamingSinkOperator::reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks) {
    _is_finished = false;
    ONCE_RESET(_set_finishing_once);
    return _aggregator->reset_state(state, refill_chunks, this);
}

std::string AggregateStreamingSinkOperator::get_name() const {
    std::string finished = is_finished() ? "X" : "O";
    auto full = _aggregator->is_chunk_buffer_full();
    return fmt::format("{}_{}_{}({}) {{ full:{} has_output:{}}}", _name, _plan_node_id, (void*)this, finished, full,
                       has_output());
}

void AggregateStreamingSinkOperator::_publish_hash_table_memory_usage() {
    auto* counter = ADD_COUNTER(_unique_metrics, "HashTableMemoryUsage", TUnit::BYTES);
    // While the source owns the hash table, report its size as measured just before the hand-off.
    COUNTER_SET(counter, _aggregator->is_streaming_all_states() ? _handed_off_hash_table_memory_usage
                                                                : _aggregator->hash_map_memory_usage());
}

} // namespace starrocks::pipeline
