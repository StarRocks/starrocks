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

#include "exec/pipeline/hashjoin/hash_join_probe_operator.h"

#include "exec/hash_joiner.h"
#include "exec/pipeline/hashjoin/hash_joiner_factory.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

HashJoinProbeOperator::HashJoinProbeOperator(OperatorFactory* factory, int32_t id, const string& name,
                                             int32_t plan_node_id, int32_t driver_sequence, HashJoinerPtr join_prober,
                                             HashJoinerPtr join_builder)
        : OperatorWithDependency(factory, id, name, plan_node_id, false, driver_sequence),
          _join_prober(std::move(join_prober)),
          _join_builder(std::move(join_builder)) {}

void HashJoinProbeOperator::close(RuntimeState* state) {
    if (_join_prober != _join_builder) {
        _join_prober->unref(state);
    }

    _join_builder->decr_prober(state);

    OperatorWithDependency::close(state);
}

Status HashJoinProbeOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(OperatorWithDependency::prepare(state));

    _join_builder->incr_prober();

    if (_join_builder != _join_prober) {
        _join_prober->ref();
    }

    RETURN_IF_ERROR(_join_prober->prepare_prober(state, _unique_metrics.get()));
    _join_builder->attach_probe_observer(state, observer());

    return Status::OK();
}

bool HashJoinProbeOperator::has_output() const {
    return _join_prober->has_output();
}

bool HashJoinProbeOperator::need_input() const {
    if (_join_prober->need_input()) {
        return true;
    }

    if (is_ready()) {
        // If hasn't referenced hash table, return true to reference hash table in push_chunk.
        return !_join_prober->has_referenced_hash_table();
    }
    return false;
}

bool HashJoinProbeOperator::is_finished() const {
    return _join_prober->is_done() || _join_builder->is_done();
}

bool HashJoinProbeOperator::is_ready() const {
    return _join_builder->is_build_done();
}

Status HashJoinProbeOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    RETURN_IF_ERROR(_reference_builder_hash_table_once());
    RETURN_IF_ERROR(_join_prober->push_chunk(state, std::move(const_cast<ChunkPtr&>(chunk))));
    return Status::OK();
}

StatusOr<ChunkPtr> HashJoinProbeOperator::pull_chunk(RuntimeState* state) {
    RETURN_IF_ERROR(_reference_builder_hash_table_once());
    ASSIGN_OR_RETURN(auto chunk, _join_prober->pull_chunk(state));
    // The FE attaches a runtime filter to a join node when it cannot be pushed further down,
    // e.g. a partitioned global filter whose partition_exprs span tables on both sides of this join.
    // Nulls are kept: an outer join records the probe slot of every filter pushed through it in
    // filter_null_value_columns, which would also drop preserved-side NULLs for a TopN filter.
    RETURN_IF_ERROR(eval_runtime_bloom_filters_keep_nulls(chunk.get()));
    return chunk;
}

Status HashJoinProbeOperator::set_finishing(RuntimeState* state) {
    // TODO: notify one will be ok
    auto notify = _join_builder->defer_notify_build();
    RETURN_IF_ERROR(_join_prober->probe_input_finished(state));
    _join_prober->enter_post_probe_phase();
    return Status::OK();
}

Status HashJoinProbeOperator::set_finished(RuntimeState* state) {
    _join_prober->enter_eos_phase();
    _join_builder->set_prober_finished();
    return Status::OK();
}

Status HashJoinProbeOperator::_reference_builder_hash_table_once() {
    if (!is_ready()) {
        return Status::OK();
    }

    if (_join_prober->has_referenced_hash_table()) {
        return Status::OK();
    }

    TRY_CATCH_ALLOC_SCOPE_START()
    _join_prober->reference_hash_table(_join_builder.get());
    TRY_CATCH_ALLOC_SCOPE_END()
    return Status::OK();
}

Status HashJoinProbeOperator::reset_state(RuntimeState* state, const vector<ChunkPtr>& refill_chunks) {
    RETURN_IF_ERROR(_reference_builder_hash_table_once());
    // Reset probe state only when it has valid state after referencing the build hash table.
    if (_join_prober->has_referenced_hash_table()) {
        RETURN_IF_ERROR(_join_prober->reset_probe(state));
    }
    return Status::OK();
}

OperatorExecStatsSnapshot HashJoinProbeOperator::exec_stats_snapshot() const {
    OperatorExecStatsSnapshot snapshot;
    snapshot.plan_node_id = _plan_node_id;
    snapshot.update_pull_rows = true;
    snapshot.pull_rows = COUNTER_VALUE(_pull_row_num_counter);
    if (_conjuncts_input_counter != nullptr && _conjuncts_output_counter != nullptr) {
        snapshot.update_pred_filter_rows = true;
        snapshot.pred_filter_rows = COUNTER_VALUE(_conjuncts_input_counter) - COUNTER_VALUE(_conjuncts_output_counter);
    }
    if (_bloom_filter_eval_context.join_runtime_filter_input_counter != nullptr) {
        snapshot.update_rf_filter_rows = true;
        int64_t input_rows = COUNTER_VALUE(_bloom_filter_eval_context.join_runtime_filter_input_counter);
        int64_t output_rows = COUNTER_VALUE(_bloom_filter_eval_context.join_runtime_filter_output_counter);
        snapshot.rf_filter_rows = input_rows - output_rows;
    }
    return snapshot;
}

HashJoinProbeOperatorFactory::HashJoinProbeOperatorFactory(int32_t id, int32_t plan_node_id,
                                                           HashJoinerFactoryPtr hash_joiner_factory)
        : OperatorFactory(id, "hash_join_probe", plan_node_id), _hash_joiner_factory(std::move(hash_joiner_factory)) {}

Status HashJoinProbeOperatorFactory::prepare(RuntimeState* state) {
    return OperatorFactory::prepare(state);
}
void HashJoinProbeOperatorFactory::close(RuntimeState* state) {
    OperatorFactory::close(state);
}

OperatorPtr HashJoinProbeOperatorFactory::create(int32_t dop, int32_t driver_sequence) {
    return std::make_shared<HashJoinProbeOperator>(this, _id, _name, _plan_node_id, driver_sequence,
                                                   _hash_joiner_factory->create_prober(dop, driver_sequence),
                                                   _hash_joiner_factory->get_builder(dop, driver_sequence));
}

} // namespace starrocks::pipeline
