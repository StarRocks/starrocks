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

#include <utility>

#include "column/vectorized_fwd.h"
#include "exec/aggregator.h"
#include "exec/pipeline/row_demand.h"
#include "exec_primitive/pipeline/operator_factory.h"

namespace starrocks::pipeline {
// TODO: think about refactor
class AggregateDistinctStreamingSinkOperator : public Operator {
public:
    AggregateDistinctStreamingSinkOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id,
                                           int32_t driver_sequence, AggregatorPtr aggregator)
            : Operator(factory, id, "aggregate_distinct_streaming_sink", plan_node_id, false, driver_sequence),
              _aggregator(std::move(aggregator)) {
        _aggregator->set_aggr_phase(AggrPhase1);
        _aggregator->ref();
    }
    ~AggregateDistinctStreamingSinkOperator() override = default;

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
    void set_row_demand(RowDemand* row_demand) { _row_demand = row_demand; }

    bool releaseable() const override { return true; }
    void set_execute_mode(int performance_level) override;

private:
    // Invoked by push_chunk if current mode is TStreamingPreaggregationMode::FORCE_STREAMING
    Status _push_chunk_by_force_streaming(const ChunkPtr& chunk);

    // Invoked by push_chunk  if current mode is TStreamingPreaggregationMode::FORCE_PREAGGREGATION
    Status _push_chunk_by_force_preaggregation(const size_t chunk_size);

    // Invoked by push_chunk instead if the FE allows bounding FORCE_PREAGGREGATION: build the hash set, then hand it
    // to the source once AUTO would stop growing it.
    Status _push_chunk_by_bounded_preaggregation(const size_t chunk_size);
    bool _should_hand_off_hash_table() const;
    void _hand_off_hash_table_if_needed();
    // Decides once, in prepare_local_state, whether FORCE_PREAGGREGATION is bounded.
    void _init_bound_force_preaggregation();

    // Invoked by push_chunk  if current mode is TStreamingPreaggregationMode::AUTO
    Status _push_chunk_by_auto(const ChunkPtr& chunk, const size_t chunk_size);

    // Invoked by push_chunk  if current mode is TStreamingPreaggregationMode::LIMITED
    Status _push_chunk_by_limited_memory(const ChunkPtr& chunk, const size_t chunk_size);

    void _publish_hash_table_memory_usage();

    // It is used to perform aggregation algorithms shared by
    // AggregateDistinctStreamingSourceOperator. It is
    // - prepared at SinkOperator::prepare(),
    // - reffed at constructor() of both sink and source operator,
    // - unreffed at close() of both sink and source operator.
    AggregatorPtr _aggregator = nullptr;
    // Whether prev operator has no output
    bool _is_finished = false;
    // An operator downstream finishes once it has seen a few more rows (see RowDemand). The sink then outputs every
    // key the moment it is new instead of holding the keys until the input ends: the keys it would hold may be
    // exactly the ones downstream waits for.
    RowDemand* _row_demand = nullptr;
    bool _output_new_keys() const { return _row_demand != nullptr && _row_demand->bound(); }
    LimitedMemAggState _limited_mem_state;
    // Hash table memory usage measured right before the table was last handed to the source.
    int64_t _handed_off_hash_table_memory_usage = 0;
    // Whether FORCE_PREAGGREGATION hands an over-budget hash set to the source: allowed by the FE and not limit-forced.
    bool _bound_force_preaggregation = false;
    // How many times FORCE_PREAGGREGATION handed an over-budget hash set to the source.
    RuntimeProfile::Counter* _hash_table_hand_off_counter = nullptr;
    DECLARE_ONCE_DETECTOR(_set_finishing_once);
};

class AggregateDistinctStreamingSinkOperatorFactory final : public OperatorFactory {
public:
    AggregateDistinctStreamingSinkOperatorFactory(int32_t id, int32_t plan_node_id,
                                                  AggregatorFactoryPtr aggregator_factory)
            : OperatorFactory(id, "aggregate_distinct_streaming_sink", plan_node_id),
              _aggregator_factory(std::move(aggregator_factory)) {}

    ~AggregateDistinctStreamingSinkOperatorFactory() override = default;

    bool support_event_scheduler() const override { return true; }

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        auto op = std::make_shared<AggregateDistinctStreamingSinkOperator>(
                this, _id, _plan_node_id, driver_sequence, _aggregator_factory->get_or_create(driver_sequence));
        op->set_row_demand(_row_demand.get());
        return op;
    }

    void set_row_demand(std::shared_ptr<RowDemand> row_demand) { _row_demand = std::move(row_demand); }

private:
    AggregatorFactoryPtr _aggregator_factory = nullptr;
    std::shared_ptr<RowDemand> _row_demand;
};
} // namespace starrocks::pipeline
