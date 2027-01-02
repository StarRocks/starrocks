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

#include "aggregate_distinct_streaming_sink_operator.h"

#include <variant>

#include "base/simd/simd.h"
#include "base/utility/defer_op.h"
#include "common/config_exec_flow_fwd.h"
#include "runtime/current_thread.h"

namespace starrocks::pipeline {

Status AggregateDistinctStreamingSinkOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare(state));
    _aggregator->attach_sink_observer(state, this->_observer);
    return Status::OK();
}

Status AggregateDistinctStreamingSinkOperator::prepare_local_state(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare_local_state(state));
    RETURN_IF_ERROR(_aggregator->prepare(state, _unique_metrics.get()));
    if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::LIMITED_MEM) {
        _limited_mem_state.limited_memory_size = config::streaming_agg_limited_memory_size;
    }
    // If limit is small, streaming distinct forces pre-aggregation. After the limit is reached the operator will
    // quickly finish. The limit in streaming agg is controlled by session variable: cbo_push_down_distinct_limit
    if (_aggregator->limit() != -1) {
        _aggregator->streaming_preaggregation_mode() = TStreamingPreaggregationMode::FORCE_PREAGGREGATION;
    }
    _init_bound_force_preaggregation();
    return _aggregator->open(state);
}

void AggregateDistinctStreamingSinkOperator::_init_bound_force_preaggregation() {
    // Bound only the FORCE_PREAGGREGATION the FE allows. With a limit the hash set stops growing at the limit, so
    // the limit-forced mode above is never bounded.
    _bound_force_preaggregation =
            _aggregator->limit() == -1 &&
            _aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::FORCE_PREAGGREGATION &&
            _aggregator->bound_force_preaggregation();
    if (_bound_force_preaggregation) {
        _hash_table_hand_off_counter = ADD_COUNTER(_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);
    }
}

void AggregateDistinctStreamingSinkOperator::close(RuntimeState* state) {
    _publish_hash_table_memory_usage();
    _aggregator->unref(state);
    Operator::close(state);
}

Status AggregateDistinctStreamingSinkOperator::set_finishing(RuntimeState* state) {
    if (_is_finished) return Status::OK();
    ONCE_DETECT(_set_finishing_once);
    auto notify = _aggregator->defer_notify_source();
    auto defer = DeferOp([this]() {
        _aggregator->sink_complete();
        _is_finished = true;
    });

    // skip processing if cancelled
    if (state->is_cancelled()) {
        return Status::OK();
    }

    // While the source owns the hash set it sets ht_eos itself once the set is drained.
    // With _output_new_keys() every key has been output already.
    if (!_aggregator->is_streaming_all_states() &&
        (_output_new_keys() || _aggregator->hash_set_variant().size() == 0)) {
        _aggregator->set_ht_eos();
    }

    return Status::OK();
}

StatusOr<ChunkPtr> AggregateDistinctStreamingSinkOperator::pull_chunk(RuntimeState* state) {
    return Status::InternalError("Not support");
}

void AggregateDistinctStreamingSinkOperator::set_execute_mode(int performance_level) {
    if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::AUTO) {
        _aggregator->streaming_preaggregation_mode() = TStreamingPreaggregationMode::LIMITED_MEM;
    }
    // Distinct aggregation stores keys in the hash SET and never initializes _hash_map_variant,
    // so hash_map_memory_usage() would std::visit a default variant and dereference a null
    // unique_ptr (latent UB, currently masked only because variant slot 0 is a SmallFixedSizeHashMap
    // whose dump_bound() folds to a compile-time constant). memory_usage() reports the hash-set-based
    // footprint safely; cap it by config like the aggregate-with-functions sink, and keep it > 0.
    // The driver may call this on the way to set_finishing, after the hash set was handed to the source.
    const int64_t usage = _aggregator->is_streaming_all_states() ? config::streaming_agg_limited_memory_size
                                                                 : _aggregator->memory_usage();
    _limited_mem_state.limited_memory_size = LimitedMemAggState::clamp_budget(
            usage, config::streaming_agg_limited_memory_size, _aggregator->has_only_pod_states());
    // The budget of one driver, so average it over the drivers.
    auto* budget = _unique_metrics->add_counter("LimitedMemoryBudget", TUnit::BYTES,
                                                RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    COUNTER_SET(budget, static_cast<int64_t>(_limited_mem_state.limited_memory_size));
}

Status AggregateDistinctStreamingSinkOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    size_t chunk_size = chunk->num_rows();

    _aggregator->update_num_input_rows(chunk_size);
    COUNTER_UPDATE(_aggregator->input_row_count(), chunk_size);
    // Without aggregate functions a key is final once it is in the hash set, so when the set holds as many keys
    // as the LIMIT needs, no later input can change the result.
    const bool limit_with_no_agg = _aggregator->limit() != -1;
    auto reached_limit = [&]() {
        return limit_with_no_agg && _aggregator->hash_set_variant().size() >= _aggregator->limit();
    };
    if (reached_limit()) {
        (void)set_finishing(state);
        return Status::OK();
    }
    RETURN_IF_ERROR(_aggregator->evaluate_groupby_exprs(chunk.get()));

    if (_output_new_keys()) {
        SCOPED_TIMER(_aggregator->agg_compute_timer());
        TRY_CATCH_BAD_ALLOC(_aggregator->build_hash_set_with_new_keys(chunk_size));
        ChunkPtr res;
        RETURN_IF_ERROR(_aggregator->output_new_distinct_keys(&res));
        if (!res->is_empty()) {
            _aggregator->offer_chunk_to_buffer(res);
        }
        TRY_CATCH_BAD_ALLOC(_aggregator->try_convert_to_two_level_set());
    } else if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::FORCE_STREAMING) {
        RETURN_IF_ERROR(_push_chunk_by_force_streaming(chunk));
    } else if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::FORCE_PREAGGREGATION) {
        if (_bound_force_preaggregation) {
            RETURN_IF_ERROR(_push_chunk_by_bounded_preaggregation(chunk->num_rows()));
        } else {
            RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(chunk->num_rows()));
        }
    } else if (_aggregator->streaming_preaggregation_mode() == TStreamingPreaggregationMode::LIMITED_MEM) {
        RETURN_IF_ERROR(_push_chunk_by_limited_memory(chunk, chunk_size));
    } else {
        RETURN_IF_ERROR(_push_chunk_by_auto(chunk, chunk->num_rows()));
    }

    // Finish as soon as this chunk fills the LIMIT, not when the next one arrives. With a selective filter the
    // next non-empty chunk may never come, and the operator would then wait for the scan to read every remaining
    // file before emitting keys it already has.
    if (reached_limit()) {
        return set_finishing(state);
    }
    return Status::OK();
}

Status AggregateDistinctStreamingSinkOperator::_push_chunk_by_force_streaming(const ChunkPtr& chunk) {
    SCOPED_TIMER(_aggregator->streaming_timer());
    ChunkPtr res = std::make_shared<Chunk>();
    RETURN_IF_ERROR(_aggregator->output_chunk_by_streaming(chunk.get(), &res));
    _aggregator->offer_chunk_to_buffer(res);
    return Status::OK();
}

Status AggregateDistinctStreamingSinkOperator::_push_chunk_by_force_preaggregation(const size_t chunk_size) {
    SCOPED_TIMER(_aggregator->agg_compute_timer());

    _aggregator->build_hash_set(chunk_size);

    COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_set_variant().size());

    TRY_CATCH_BAD_ALLOC(_aggregator->try_convert_to_two_level_set());

    return Status::OK();
}

// FORCE_PREAGGREGATION keeps every key it sees. When the keys are spread across instances, every instance builds a
// hash set of nearly all keys, which can run the BE out of memory. Bound it: up to the limited memory budget the
// set grows freely; beyond it, it grows only while AUTO's reduction test would grow it, and otherwise is handed to
// the source and started anew (where AUTO would pass the rows through). A set that reduces the input well grows as
// under AUTO. Under memory pressure (set_execute_mode) it is also handed off once it exceeds the latched budget. The
// downstream merge combines the partial results, so the result is unchanged. The FE turns this off when the parent
// needs each key once (a per-pipeline TopN without merge).
Status AggregateDistinctStreamingSinkOperator::_push_chunk_by_bounded_preaggregation(const size_t chunk_size) {
    RETURN_IF_ERROR(_push_chunk_by_force_preaggregation(chunk_size));
    _hand_off_hash_table_if_needed();
    return Status::OK();
}

// Called after a chunk was aggregated: decides whether the next chunk may still go into the set.
bool AggregateDistinctStreamingSinkOperator::_should_hand_off_hash_table() const {
    if (_limited_mem_state.has_limited(*_aggregator)) {
        return true;
    }
    const auto& ht = _aggregator->hash_set_variant();
    // Below the limited memory budget the set grows freely: AUTO judges the reduction early and can stop a set that
    // would reduce the input well later, which is what forcing pre-aggregation is for.
    const auto ht_bytes = static_cast<int64_t>(ht.allocated_memory_usage(_aggregator->mem_pool()));
    if (ht_bytes < config::streaming_agg_limited_memory_size) {
        return false;
    }
    // Above it, the same reduction test as AUTO: keep growing a set that reduces the input well, hand off one that
    // does not. Unlike AUTO, do not wait for need_expand(): it compares the totals of a two-level set, whose
    // sub-tables rehash on their own, so it can stay false while the set keeps growing. The current chunk is already
    // aggregated, so all input rows count (reset_state() restarts the counts) and no pending chunk is excluded.
    return !_aggregator->should_expand_preagg_hash_tables(_aggregator->num_input_rows(), 0, ht_bytes, ht.size());
}

void AggregateDistinctStreamingSinkOperator::_hand_off_hash_table_if_needed() {
    if (!_should_hand_off_hash_table()) {
        return;
    }
    COUNTER_UPDATE(_hash_table_hand_off_counter, 1);
    // Measure the set while the sink still owns it; close() reports this if the source has not rebuilt it.
    _handed_off_hash_table_memory_usage = _aggregator->hash_set_memory_usage();
    auto notify = _aggregator->defer_notify_source();
    _aggregator->set_streaming_all_states(true);
}

Status AggregateDistinctStreamingSinkOperator::_push_chunk_by_limited_memory(const ChunkPtr& chunk,
                                                                             const size_t chunk_size) {
    if (_limited_mem_state.has_limited(*_aggregator)) {
        RETURN_IF_ERROR(_push_chunk_by_force_streaming(chunk));
        // Measure the table while the sink still owns it; close() reports this if the source has not rebuilt it.
        _handed_off_hash_table_memory_usage = _aggregator->hash_set_memory_usage();
        auto notify = _aggregator->defer_notify_source();
        _aggregator->set_streaming_all_states(true);
    } else {
        RETURN_IF_ERROR(_push_chunk_by_auto(chunk, chunk_size));
    }
    return Status::OK();
}

Status AggregateDistinctStreamingSinkOperator::_push_chunk_by_auto(const ChunkPtr& chunk, const size_t chunk_size) {
    bool ht_needs_expansion = _aggregator->hash_set_variant().need_expand(chunk_size);
    size_t allocated_bytes = _aggregator->hash_set_variant().allocated_memory_usage(_aggregator->mem_pool());
    if (!ht_needs_expansion ||
        _aggregator->should_expand_preagg_hash_tables(_aggregator->num_input_rows(), chunk_size, allocated_bytes,
                                                      _aggregator->hash_set_variant().size())) {
        // hash table is not full or allow expand the hash table according reduction rate
        SCOPED_TIMER(_aggregator->agg_compute_timer());
        TRY_CATCH_BAD_ALLOC(_aggregator->build_hash_set(chunk_size));
        COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_set_variant().size());

        TRY_CATCH_BAD_ALLOC(_aggregator->try_convert_to_two_level_set());
    } else {
        {
            SCOPED_TIMER(_aggregator->agg_compute_timer());
            TRY_CATCH_BAD_ALLOC(_aggregator->build_hash_set_with_selection(chunk_size));
        }

        {
            SCOPED_TIMER(_aggregator->streaming_timer());
            size_t zero_count = SIMD::count_zero(_aggregator->streaming_selection());
            if (zero_count == 0) {
                ChunkPtr res = std::make_shared<Chunk>();
                RETURN_IF_ERROR(_aggregator->output_chunk_by_streaming(chunk.get(), &res));
                _aggregator->offer_chunk_to_buffer(res);
            } else if (zero_count != _aggregator->streaming_selection().size()) {
                ChunkPtr res = std::make_shared<Chunk>();
                RETURN_IF_ERROR(_aggregator->output_chunk_by_streaming_with_selection(chunk.get(), &res));
                _aggregator->offer_chunk_to_buffer(res);
            }
        }

        COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_set_variant().size());
    }

    return Status::OK();
}

Status AggregateDistinctStreamingSinkOperator::reset_state(RuntimeState* state,
                                                           const std::vector<ChunkPtr>& refill_chunks) {
    _is_finished = false;
    ONCE_RESET(_set_finishing_once);
    return _aggregator->reset_state(state, refill_chunks, this);
}

void AggregateDistinctStreamingSinkOperator::_publish_hash_table_memory_usage() {
    auto* counter = ADD_COUNTER(_unique_metrics, "HashTableMemoryUsage", TUnit::BYTES);
    // While the source owns the hash table, report its size as measured just before the hand-off.
    COUNTER_SET(counter, _aggregator->is_streaming_all_states() ? _handed_off_hash_table_memory_usage
                                                                : _aggregator->hash_set_memory_usage());
}

} // namespace starrocks::pipeline
