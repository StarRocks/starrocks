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

#include "exec/pipeline/chunk_accumulate_operator.h"

#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

Status ChunkAccumulateOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare(state));
    _acc.set_max_size(state->chunk_size());
    if (_row_demand != nullptr && _row_demand->changed() != nullptr) {
        _row_demand->changed()->add_observer(state, observer());
    }
    return Status::OK();
}

void ChunkAccumulateOperator::_update_held_rows() {
    if (_row_demand == nullptr) {
        return;
    }
    const auto pending = static_cast<int64_t>(_acc.pending_rows());
    if (_row_demand->add_held(pending - _held_rows)) {
        // The rows that meet the demand may be held by other drivers, blocked waiting for their input.
        _row_demand->notify_holders();
    }
    _held_rows = pending;
}

Status ChunkAccumulateOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    _acc.push(chunk);
    _update_held_rows();
    if (has_output_released_by_others()) {
        _acc.flush();
        _update_held_rows();
    }
    return Status::OK();
}

StatusOr<ChunkPtr> ChunkAccumulateOperator::pull_chunk(RuntimeState*) {
    if (has_output_released_by_others()) {
        _acc.flush();
    }
    ChunkPtr chunk = std::move(_acc.pull());
    _update_held_rows();
    return chunk;
}

Status ChunkAccumulateOperator::set_finishing(RuntimeState* state) {
    _acc.finalize();
    _update_held_rows();
    return Status::OK();
}

Status ChunkAccumulateOperator::set_finished(RuntimeState*) {
    _acc.reset();
    _acc.finalize();
    _update_held_rows();

    return Status::OK();
}

Status ChunkAccumulateOperator::reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks) {
    _acc.reset_state();
    _update_held_rows();

    return Status::OK();
}

} // namespace starrocks::pipeline
