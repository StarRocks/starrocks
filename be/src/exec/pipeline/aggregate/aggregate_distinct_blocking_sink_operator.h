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

#include "exec/aggregator.h"
#include "exec_primitive/pipeline/operator_factory.h"

namespace starrocks::pipeline {
// TODO: use AggregateBlockSink instead of this class
class AggregateDistinctBlockingSinkOperator : public Operator {
public:
    AggregateDistinctBlockingSinkOperator(AggregatorPtr aggregator, OperatorFactory* factory, int32_t id,
                                          int32_t plan_node_id, int32_t driver_sequence,
                                          std::atomic<int64_t>& shared_limit_countdown,
                                          Observable& shared_limit_observable,
                                          Observable& shared_limit_progress_observable,
                                          const char* name = "aggregate_distinct_blocking_sink")
            : Operator(factory, id, name, plan_node_id, false, driver_sequence),
              _aggregator(std::move(aggregator)),
              _shared_limit_countdown(shared_limit_countdown),
              _shared_limit_observable(shared_limit_observable),
              _shared_limit_progress_observable(shared_limit_progress_observable) {
        _aggregator->set_aggr_phase(AggrPhase2);
        _aggregator->ref();
    }

    ~AggregateDistinctBlockingSinkOperator() override = default;

    bool has_output() const override { return false; }
    // Not !is_finished(): once the shared LIMIT is filled the sink reports finished but still takes a chunk, and
    // push_chunk then finishes it without adding keys. An operator that wraps this sink and finishes it only from
    // push_chunk or at the end of its input (BucketProcessSinkOperator, MultilaneOperator) would otherwise stop
    // pushing and wait forever.
    bool need_input() const override {
        return !_is_finished && !_aggregator->is_finished() &&
               !(_output_new_keys && _aggregator->is_chunk_buffer_full());
    }
    bool is_finished() const override { return _is_finished || _aggregator->is_finished() || _shared_limit_reached(); }
    Status set_finishing(RuntimeState* state) override;

    Status prepare(RuntimeState* state) override;
    Status prepare_local_state(RuntimeState* state) override;
    void close(RuntimeState* state) override;

    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override;
    Status push_chunk(RuntimeState* state, const ChunkPtr& chunk) override;
    Status reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks) override;
    AggregatorPtr& aggregator() { return _aggregator; }
    void set_may_output_new_keys(bool v) { _may_output_new_keys = v; }

protected:
    // It is used to perform aggregation algorithms shared by
    // AggregateDistinctBlockingSourceOperator. It is
    // - prepared at SinkOperator::prepare(),
    // - reffed at constructor() of both sink and source operator,
    // - unreffed at close() of both sink and source operator.
    AggregatorPtr _aggregator = nullptr;

private:
    // Whether the sinks of this aggregation together already hold as many keys as the LIMIT needs. The input of a
    // blocking distinct sink is partitioned by key, so a key is counted by one sink only.
    bool _shared_limit_reached() const;
    // Whether this aggregation has written keys to its spiller (only spillable sinks have one).
    bool _spilled() const;

    DECLARE_ONCE_DETECTOR(_set_finishing_once)
    // Whether prev operator has no output
    bool _is_finished = false;
    std::atomic<int64_t>& _shared_limit_countdown;
    // The other sinks sharing _shared_limit_countdown, woken when it runs out (see push_chunk).
    Observable& _shared_limit_observable;
    // Whoever waits for _shared_limit_countdown to go down without being used up (see push_chunk).
    Observable& _shared_limit_progress_observable;
    // Set by the factory when the plan allows outputting keys while consuming input (see may_output_new_keys).
    bool _may_output_new_keys = false;
    // Each new key goes to the aggregator's chunk buffer as soon as it is inserted; the source reads that buffer
    // and the hash set itself is never read back.
    bool _output_new_keys = false;
};

class AggregateDistinctBlockingSinkOperatorFactory final : public OperatorFactory {
public:
    AggregateDistinctBlockingSinkOperatorFactory(int32_t id, int32_t plan_node_id,
                                                 AggregatorFactoryPtr aggregator_factory,
                                                 const SpillProcessChannelFactoryPtr& _)
            : OperatorFactory(id, "aggregate_distinct_blocking_sink", plan_node_id),
              _aggregator_factory(std::move(aggregator_factory)) {}

    ~AggregateDistinctBlockingSinkOperatorFactory() override = default;

    bool support_event_scheduler() const override { return true; }

    Status prepare(RuntimeState* state) override {
        RETURN_IF_ERROR(OperatorFactory::prepare(state));
        return Status::OK();
    }
    void close(RuntimeState* state) override { OperatorFactory::close(state); }
    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        auto op = std::make_shared<AggregateDistinctBlockingSinkOperator>(
                _aggregator_factory->get_or_create(driver_sequence), this, _id, _plan_node_id, driver_sequence,
                _aggregator_factory->get_shared_limit_countdown(), _aggregator_factory->shared_limit_observable(),
                _aggregator_factory->shared_limit_progress_observable());
        op->set_may_output_new_keys(_may_output_new_keys);
        return op;
    }

    AggregatorFactoryPtr& aggregator_factory() { return _aggregator_factory; }
    // The pipeline shape allows emitting keys before the input ends: no query cache and no per-bucket processing.
    void set_may_output_new_keys(bool v) { _may_output_new_keys = v; }

private:
    AggregatorFactoryPtr _aggregator_factory = nullptr;
    bool _may_output_new_keys = false;
};
} // namespace starrocks::pipeline
