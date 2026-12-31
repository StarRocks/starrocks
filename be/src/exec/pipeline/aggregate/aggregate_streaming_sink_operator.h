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

#include <optional>
#include <utility>

#include "exec/aggregator.h"
#include "exec_primitive/pipeline/operator_factory.h"
#include "runtime/runtime_state_fwd.h"

namespace starrocks::pipeline {

class AggregateStreamingSinkOperatorFactory;
class AggregateStreamingSinkOperator : public Operator {
public:
    AggregateStreamingSinkOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence,
                                   AggregatorPtr aggregator)
            : Operator(factory, id, "aggregate_streaming_sink", plan_node_id, false, driver_sequence),
              _aggregator(std::move(aggregator)),
              _auto_state(AggrAutoState::INIT_PREAGG) {
        _aggregator->set_aggr_phase(AggrPhase1);
        _aggregator->ref();
    }
    ~AggregateStreamingSinkOperator() override = default;

    bool has_output() const override { return false; }
    bool need_input() const override {
        return !is_finished() && !_aggregator->is_streaming_all_states() && !_aggregator->is_chunk_buffer_full();
    }
    bool is_finished() const override { return _is_finished || _aggregator->is_finished(); }
    Status set_finishing(RuntimeState* state) override;

    Status prepare(RuntimeState* state) override;
    Status prepare_local_state(RuntimeState* state) override;
    void close(RuntimeState* state) override;

    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override;
    Status push_chunk(RuntimeState* state, const ChunkPtr& chunk) override;
    Status reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks) override;
    bool releaseable() const override { return true; }
    void set_execute_mode(int performance_level) override;

    std::string get_name() const override;

private:
    AggregateStreamingSinkOperatorFactory* factory() {
        return down_cast<AggregateStreamingSinkOperatorFactory*>(_factory);
    }
    // Invoked by push_chunk if current mode is TStreamingPreaggregationMode::FORCE_STREAMING
    Status _push_chunk_by_force_streaming(const ChunkPtr& chunk);

    // Aggregates the whole chunk into the hash table, used by the FORCE_PREAGGREGATION and AUTO modes
    Status _push_chunk_by_force_preaggregation(RuntimeState* state, const ChunkPtr& chunk, const size_t chunk_size);

    // Invoked by push_chunk instead if the FE allows bounding FORCE_PREAGGREGATION: aggregate the whole chunk, then
    // hand the hash table to the source once AUTO would stop growing it.
    Status _push_chunk_by_bounded_preaggregation(RuntimeState* state, const ChunkPtr& chunk, const size_t chunk_size);
    bool _should_hand_off_hash_table() const;
    void _hand_off_hash_table_if_needed();
    // Decides once, in prepare_local_state, whether FORCE_PREAGGREGATION is bounded.
    void _init_bound_force_preaggregation();

    // Invoked by push_chunk  if current mode is TStreamingPreaggregationMode::AUTO
    Status _push_chunk_by_auto(RuntimeState* state, const ChunkPtr& chunk, const size_t chunk_size);

    Status _push_chunk_by_selective_preaggregation(const ChunkPtr& chunk, const size_t chunk_size, bool need_build,
                                                   std::optional<size_t> precomputed_zero_count = std::nullopt);

    // Invoked by push_chunk  if current mode is TStreamingPreaggregationMode::LIMITED
    Status _push_chunk_by_limited_memory(RuntimeState* state, const ChunkPtr& chunk, const size_t chunk_size);

    // Build the topn runtime filter for the current chunk
    Status _build_topn_runtime_filter(RuntimeState* state);

    // The largest estimated size of a table with all the groups that AUTO grows the table for.
    size_t _auto_grow_max_bytes() const;

    void _update_revocable_mem_bytes();
    void _publish_hash_table_memory_usage();

    // It is used to perform aggregation algorithms shared by
    // AggregateStreamingSourceOperator. It is
    // - prepared at SinkOperator::prepare(),
    // - reffed at constructor() of both sink and source operator,
    // - unreffed at close() of both sink and source operator.
    AggregatorPtr _aggregator = nullptr;
    // Whether prev operator has no output
    bool _is_finished = false;
    AggrAutoState _auto_state{};
    AggrAutoContext _auto_context;
    LimitedMemAggState _limited_mem_state;
    // Hash table memory usage measured right before the table was last handed to the source.
    int64_t _handed_off_hash_table_memory_usage = 0;
    // Whether FORCE_PREAGGREGATION hands an over-budget hash table to the source (set by the FE).
    bool _bound_force_preaggregation = false;
    // How many times FORCE_PREAGGREGATION handed an over-budget hash table to the source.
    RuntimeProfile::Counter* _hash_table_hand_off_counter = nullptr;
    // How many chunks AUTO aggregated to grow the table because all the groups were expected to fit.
    RuntimeProfile::Counter* _auto_grow_chunk_counter = nullptr;
    // the size of hash table when the last time the topn runtime filter is built
    size_t _hash_table_size = 0;

    DECLARE_ONCE_DETECTOR(_set_finishing_once);
};

class AggregateStreamingSinkOperatorFactory final : public OperatorFactory {
public:
    AggregateStreamingSinkOperatorFactory(int32_t id, int32_t plan_node_id, AggregatorFactoryPtr aggregator_factory,
                                          const std::vector<RuntimeFilterBuildDescriptor*>& build_runtime_filters)
            : OperatorFactory(id, "aggregate_streaming_sink", plan_node_id),
              _aggregator_factory(std::move(aggregator_factory)),
              _build_runtime_filters(build_runtime_filters) {}

    ~AggregateStreamingSinkOperatorFactory() override = default;

    const std::vector<RuntimeFilterBuildDescriptor*>& build_runtime_filters() { return _build_runtime_filters; }

    bool support_event_scheduler() const override { return true; }

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<AggregateStreamingSinkOperator>(this, _id, _plan_node_id, driver_sequence,
                                                                _aggregator_factory->get_or_create(driver_sequence));
    }

private:
    AggregatorFactoryPtr _aggregator_factory = nullptr;
    std::once_flag _set_collector_flag;
    const std::vector<RuntimeFilterBuildDescriptor*>& _build_runtime_filters;
};
} // namespace starrocks::pipeline
