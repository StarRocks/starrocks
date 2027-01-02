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

#include "aggregate_distinct_blocking_sink_operator.h"

#include "base/concurrency/race_detect.h"
#include "common/config_exec_flow_fwd.h"
#include "runtime/current_thread.h"

namespace starrocks::pipeline {

Status AggregateDistinctBlockingSinkOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare(state));
    _aggregator->attach_sink_observer(state, this->_observer);
    _shared_limit_observable.add_observer(state, this->_observer);
    return Status::OK();
}

bool AggregateDistinctBlockingSinkOperator::_shared_limit_reached() const {
    return _aggregator->limit() != -1 && !_aggregator->is_pre_cache() &&
           _aggregator->params()->enable_pipeline_share_limit &&
           _shared_limit_countdown.load(std::memory_order_relaxed) <= 0;
}

bool AggregateDistinctBlockingSinkOperator::_spilled() const {
    const auto& spiller = _aggregator->spiller();
    return spiller != nullptr && spiller->spilled();
}

Status AggregateDistinctBlockingSinkOperator::prepare_local_state(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare_local_state(state));
    RETURN_IF_ERROR(_aggregator->prepare(state, _unique_metrics.get()));
    RETURN_IF_ERROR(_aggregator->open(state));
    // A HAVING predicate or a LIMIT is applied when the result is read, so those keep the drain at the end.
    _output_new_keys = _may_output_new_keys && config::enable_distinct_agg_output_new_keys &&
                       _aggregator->limit() == -1 && _aggregator->conjunct_ctxs().empty();
    if (_output_new_keys) {
        _unique_metrics->add_info_string("OutputNewKeys", "true");
    }
    return Status::OK();
}

void AggregateDistinctBlockingSinkOperator::close(RuntimeState* state) {
    auto* counter = ADD_COUNTER(_unique_metrics, "HashTableMemoryUsage", TUnit::BYTES);
    COUNTER_SET(counter, _aggregator->hash_set_memory_usage());
    _aggregator->unref(state);
    Operator::close(state);
}

Status AggregateDistinctBlockingSinkOperator::set_finishing(RuntimeState* state) {
    if (_is_finished) return Status::OK();
    ONCE_DETECT(_set_finishing_once);
    auto notify = _aggregator->defer_notify_source();
    auto defer = DeferOp([this]() {
        COUNTER_UPDATE(_aggregator->input_row_count(), _aggregator->num_input_rows());
        _aggregator->sink_complete();
        _is_finished = true;
    });

    // skip processing if cancelled
    if (state->is_cancelled()) {
        return Status::OK();
    }

    COUNTER_SET(_aggregator->hash_table_size(), (int64_t)_aggregator->hash_set_variant().size());

    // If hash set is empty, we don't need to return value. With _output_new_keys every key has been output already.
    if (_output_new_keys || _aggregator->hash_set_variant().size() == 0) {
        _aggregator->set_ht_eos();
    }

    _aggregator->hash_set_variant().visit(
            [&](auto& hash_set_with_key) { _aggregator->it_hash() = hash_set_with_key->hash_set.begin(); });

    return Status::OK();
}

StatusOr<ChunkPtr> AggregateDistinctBlockingSinkOperator::pull_chunk(RuntimeState* state) {
    return Status::InternalError("Not support");
}

Status AggregateDistinctBlockingSinkOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    DCHECK_LE(chunk->num_rows(), state->chunk_size());
    // Without aggregate functions a key is final once it is in the hash set, so when the set (or, with a shared
    // limit, all drivers together) holds as many keys as the LIMIT needs, no later input can change the result.
    // A HAVING predicate (the aggregator's conjuncts) is only evaluated when the result is read, so the keys
    // collected first may all be filtered out there: stopping after LIMIT keys is only right without one,
    // as AggregateBlockingSinkOperator already checks
    //
    // Nor may a pre-cache aggregator stop at the LIMIT. The query cache gives every tablet a lane with an aggregator
    // of its own, while the shared countdown belongs to the factory: the first lanes would use it up, and the keys
    // missing from the other tablets would be populated into the cache as if those tablets did not have them.
    const bool limit_with_no_agg =
            _aggregator->limit() != -1 && _aggregator->conjunct_ctxs().empty() && !_aggregator->is_pre_cache();
    auto reached_limit = [&]() {
        return limit_with_no_agg &&
               (_aggregator->hash_set_variant().size() >= _aggregator->limit() || _shared_limit_reached());
    };
    {
        SCOPED_TIMER(_aggregator->agg_compute_timer());
        auto size = _aggregator->hash_set_variant().size();
        if (reached_limit()) {
            (void)set_finishing(state);
            return Status::OK();
        }
        RETURN_IF_ERROR(_aggregator->evaluate_groupby_exprs(chunk.get()));
        if (_output_new_keys) {
            // Read before output_new_distinct_keys(): it may filter the input's own key column in place.
            const size_t num_rows = chunk->num_rows();
            TRY_CATCH_BAD_ALLOC(_aggregator->build_hash_set_with_new_keys(num_rows));
            ChunkPtr res;
            RETURN_IF_ERROR(_aggregator->output_new_distinct_keys(&res));
            if (!res->is_empty()) {
                _aggregator->offer_chunk_to_buffer(res);
            }
            TRY_CATCH_BAD_ALLOC(_aggregator->try_convert_to_two_level_set());
            _aggregator->update_num_input_rows(num_rows);
            return Status::OK();
        }
        TRY_CATCH_BAD_ALLOC(_aggregator->build_hash_set(chunk->num_rows()));
        if (limit_with_no_agg && _aggregator->params()->enable_pipeline_share_limit) {
            const auto inserted = static_cast<int64_t>(_aggregator->hash_set_variant().size() - size);
            const int64_t before = _shared_limit_countdown.fetch_sub(inserted, std::memory_order_relaxed);
            if (before > 0 && before <= inserted) {
                // This chunk used up the LIMIT that all sinks of this aggregation share. The input is partitioned by
                // key, so the other sinks may get no more input at all and never run push_chunk to see it: wake
                // them. They report finished (is_finished) and end, and once every sink has ended the local exchange
                // feeding them stops its producer, which otherwise reads to the end of its input.
                _shared_limit_observable.notify_sink_observers();
            } else if (inserted > 0 && before > inserted) {
                // Fewer keys are still needed now, so rows an upstream local exchange buffers may already be enough
                // to fill the LIMIT.
                _shared_limit_progress_observable.notify_reschedule_observers();
            }
        }
        TRY_CATCH_BAD_ALLOC(_aggregator->try_convert_to_two_level_set());

        _aggregator->update_num_input_rows(chunk->num_rows());
    }

    // Finish as soon as this chunk fills the LIMIT, not when the next one arrives: the upstream exchange may send
    // nothing more until every sender has read all of its input.
    //
    // Not once the aggregation has spilled: its source then restores keys from the spill only, and the keys of this
    // chunk are spilled by the caller after push_chunk returns (the push_chunk of
    // SpillableAggregateDistinctBlockingSinkOperator and SpillablePartitionWiseDistinctSinkOperator), and not at all
    // once the sink is finished. Finishing here would drop them, so a spilled sink keeps reading to the end of its
    // input, as before.
    if (reached_limit() && !_spilled()) {
        return set_finishing(state);
    }
    return Status::OK();
}
Status AggregateDistinctBlockingSinkOperator::reset_state(RuntimeState* state,
                                                          const std::vector<ChunkPtr>& refill_chunks) {
    _is_finished = false;
    ONCE_RESET(_set_finishing_once);
    return _aggregator->reset_state(state, refill_chunks, this);
}
} // namespace starrocks::pipeline
