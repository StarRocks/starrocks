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

#include "aggregate_distinct_blocking_source_operator.h"

#include "exec_primitive/exec_node.h"

namespace starrocks::pipeline {

// The chunk buffer is only filled when the sink outputs new keys while consuming input; otherwise it stays empty.
bool AggregateDistinctBlockingSourceOperator::has_output() const {
    return !_aggregator->is_chunk_buffer_empty() || (_aggregator->is_sink_complete() && !_aggregator->is_ht_eos());
}

bool AggregateDistinctBlockingSourceOperator::is_finished() const {
    return _aggregator->is_sink_complete() && _aggregator->is_ht_eos() && _aggregator->is_chunk_buffer_empty();
}

Status AggregateDistinctBlockingSourceOperator::set_finished(RuntimeState* state) {
    auto notify = _aggregator->defer_notify_sink();
    return _aggregator->set_finished();
}

void AggregateDistinctBlockingSourceOperator::close(RuntimeState* state) {
    _aggregator->unref(state);
    SourceOperator::close(state);
}

Status AggregateDistinctBlockingSourceOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(SourceOperator::prepare(state));
    _aggregator->attach_source_observer(state, this->_observer);
    return Status::OK();
}

StatusOr<ChunkPtr> AggregateDistinctBlockingSourceOperator::pull_chunk(RuntimeState* state) {
    RETURN_IF_CANCELLED(state);

    const auto chunk_size = state->chunk_size();
    ChunkPtr chunk;
    // Chunks from the buffer were output by the sink while it consumed input and are counted here once they pass the
    // filters; the hash set drain is counted by convert_hash_set_to_chunk() and corrected for filtered rows.
    const bool from_buffer = !_aggregator->is_chunk_buffer_empty();
    if (from_buffer) {
        chunk = _aggregator->poll_chunk_buffer();
    } else {
        chunk = std::make_shared<Chunk>();
        _aggregator->convert_hash_set_to_chunk(chunk_size, &chunk);
    }

    const int64_t old_size = chunk->num_rows();
    RETURN_IF_ERROR(eval_runtime_bloom_filters(chunk.get()));

    // For having
    RETURN_IF_ERROR(eval_conjuncts_and_in_filters(_aggregator->conjunct_ctxs(), chunk.get()));
    if (from_buffer) {
        _aggregator->update_num_rows_returned(static_cast<int64_t>(chunk->num_rows()));
    } else {
        _aggregator->update_num_rows_returned(-(old_size - static_cast<int64_t>(chunk->num_rows())));
    }

    DCHECK_CHUNK(chunk);
    return std::move(chunk);
}
} // namespace starrocks::pipeline
