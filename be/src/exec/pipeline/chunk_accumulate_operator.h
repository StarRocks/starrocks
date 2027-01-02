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

#include "exec/pipeline/row_demand.h"
#include "exec_primitive/pipeline/operator_factory.h"
#include "storage/chunk_helper.h"

namespace starrocks {

class RuntimeState;

namespace pipeline {

// Accumulate chunks and output a chunk, until the number of rows of the input chunks is large enough.
class ChunkAccumulateOperator final : public Operator {
public:
    ChunkAccumulateOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence,
                            RowDemand* row_demand = nullptr)
            : Operator(factory, id, "chunk_accumulate", plan_node_id, true, driver_sequence), _row_demand(row_demand) {}

    ~ChunkAccumulateOperator() override = default;
    Status prepare(RuntimeState* state) override;

    Status push_chunk(RuntimeState* state, const ChunkPtr& chunk) override;
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override;

    bool has_output() const override { return _acc.has_output() || has_output_released_by_others(); }
    bool has_output_released_by_others() const override {
        return _row_demand != nullptr && _acc.pending_rows() > 0 && _row_demand->met();
    }
    bool need_input() const override { return _acc.need_input(); }
    bool is_finished() const override { return _acc.is_finished(); }

    bool ignore_empty_eos() const override { return false; }

    Status set_finishing(RuntimeState* state) override;
    Status set_finished(RuntimeState* state) override;

    Status reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks) override;
    OperatorExecStatsSnapshot exec_stats_snapshot() const override { return OperatorExecStatsSnapshot::ignored(); }

private:
    // Counts the rows pending in _acc in the demand, and wakes every holder if they come to meet it.
    void _update_held_rows();

    ChunkPipelineAccumulator _acc;
    // The rows downstream still needs, when that is only a few (see RowDemand).
    RowDemand* _row_demand = nullptr;
    int64_t _held_rows = 0;
};

class ChunkAccumulateOperatorFactory final : public OperatorFactory {
public:
    ChunkAccumulateOperatorFactory(int32_t id, int32_t plan_node_id)
            : OperatorFactory(id, "chunk_accumulate", plan_node_id) {}

    ~ChunkAccumulateOperatorFactory() override = default;

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<ChunkAccumulateOperator>(this, _id, _plan_node_id, driver_sequence, _row_demand.get());
    }

    void set_row_demand(std::shared_ptr<RowDemand> row_demand) { _row_demand = std::move(row_demand); }

private:
    std::shared_ptr<RowDemand> _row_demand;
};

} // namespace pipeline
} // namespace starrocks
