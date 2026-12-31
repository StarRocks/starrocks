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
#include "exec/pipeline/exchange/row_delta_file_shuffle_exchanger.h"

#include "column/chunk.h"
#include "common/runtime_profile.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"

namespace starrocks::pipeline {

std::optional<uint32_t> RowDeltaKeyAssignment::driver_of(uint32_t key, int64_t* num_assigned) {
    std::unique_lock lock(_mutex, std::defer_lock);
    if (!_full.load(std::memory_order_acquire)) {
        lock.lock();
    }
    if (auto it = _drivers.find(key); it != _drivers.end()) {
        return it->second;
    }
    if (_drivers.size() >= MAX_KEYS) {
        return std::nullopt;
    }
    uint32_t driver = 0;
    size_t num_rows = _num_rows[0].load(std::memory_order_relaxed);
    for (uint32_t i = 1; i < _num_keys.size(); i++) {
        // The other sinks add rows meanwhile. The chunks at hand are not counted yet: few rows next to those of a key.
        const size_t rows = _num_rows[i].load(std::memory_order_relaxed);
        if (_num_keys[i] < _num_keys[driver] || (_num_keys[i] == _num_keys[driver] && rows < num_rows)) {
            driver = i;
            num_rows = rows;
        }
    }
    _drivers.emplace(key, driver);
    _num_keys[driver]++;
    (*num_assigned)++;
    if (_drivers.size() >= MAX_KEYS) {
        _full.store(true, std::memory_order_release);
    }
    return driver;
}

RowDeltaFileShufflePartitioner::RowDeltaFileShufflePartitioner(LocalExchangeSourceOperatorFactory* source,
                                                               ExprContext* file_ctx,
                                                               const std::vector<ExprContext*>& file_shuffle_ctxs,
                                                               RowDeltaKeyAssignment* assignment, size_t num_drivers)
        : Partitioner(source),
          _file_ctx(file_ctx),
          _file_shuffle_ctxs(file_shuffle_ctxs),
          _assignment(assignment),
          _shuffler(source->runtime_state()->func_version() <= 3, false, TPartitionType::HASH_PARTITIONED, num_drivers,
                    1),
          _use_xxh3(source->runtime_state()->query_options().__isset.exchange_hash_function_version &&
                    source->runtime_state()->query_options().exchange_hash_function_version == 1) {}

Status RowDeltaFileShufflePartitioner::shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) {
    const size_t num_rows = chunk->num_rows();
    // as the exchange between the nodes hashes them
    _hash_values.assign(num_rows, _use_xxh3 ? HashUtil::XXH3_SEED_32 : HashUtil::FNV_SEED);
    for (ExprContext* ctx : _file_shuffle_ctxs) {
        ASSIGN_OR_RETURN(ColumnPtr column, ctx->evaluate(chunk.get()));
        if (_use_xxh3) {
            column->xxh3_hash(_hash_values.data(), 0, num_rows);
        } else {
            column->fnv_hash(_hash_values.data(), 0, num_rows);
        }
    }
    _shuffle_channel_id.resize(num_rows);
    _shuffler.local_exchange_shuffle(_shuffle_channel_id, _hash_values, num_rows);

    ASSIGN_OR_RETURN(ColumnPtr file, _file_ctx->evaluate(chunk.get()));
    // the previous row with a _file, mostly of the same segment, and the driver of its key
    std::optional<size_t> previous;
    std::optional<uint32_t> driver;
    for (size_t i = 0; i < num_rows; i++) {
        if (file->is_null(i)) {
            continue;
        }
        if (!previous.has_value() || _hash_values[i] != _hash_values[*previous]) {
            driver = _driver_of(_hash_values[i]);
        }
        previous = i;
        if (driver.has_value()) {
            _shuffle_channel_id[i] = *driver;
        } else {
            _num_unassigned_rows++;
        }
    }
    return Status::OK();
}

std::optional<uint32_t> RowDeltaFileShufflePartitioner::_driver_of(uint32_t key) {
    if (auto it = _drivers.find(key); it != _drivers.end()) {
        return it->second;
    }
    const auto driver = _assignment->driver_of(key, &_num_assigned_keys);
    if (driver.has_value()) {
        _drivers.emplace(key, *driver);
    }
    return driver;
}

RowDeltaFileShuffleExchanger::RowDeltaFileShuffleExchanger(
        const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager, LocalExchangeSourceOperatorFactory* source,
        ExprContext* file_ctx, std::vector<ExprContext*> file_shuffle_ctxs, size_t num_drivers)
        : LocalExchanger("RowDeltaFileShuffle", memory_manager, source),
          _file_ctxs({file_ctx}),
          _file_shuffle_ctxs(std::move(file_shuffle_ctxs)),
          _num_drivers(num_drivers),
          _assignment(num_drivers) {}

Status RowDeltaFileShuffleExchanger::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(LocalExchanger::prepare(state));
    for (const auto* ctxs : {&_file_ctxs, &_file_shuffle_ctxs}) {
        RETURN_IF_ERROR(ExprExecutor::prepare(*ctxs, state));
        RETURN_IF_ERROR(ExprExecutor::open(*ctxs, state));
    }
    return Status::OK();
}

void RowDeltaFileShuffleExchanger::close(RuntimeState* state) {
    ExprExecutor::close(_file_ctxs, state);
    ExprExecutor::close(_file_shuffle_ctxs, state);
    LocalExchanger::close(state);
}

void RowDeltaFileShuffleExchanger::incr_sinker() {
    LocalExchanger::incr_sinker();
    _partitioners.emplace_back(std::make_unique<RowDeltaFileShufflePartitioner>(
            _source, _file_ctxs[0], _file_shuffle_ctxs, &_assignment, _num_drivers));
}

Status RowDeltaFileShuffleExchanger::accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) {
    if (chunk->num_rows() == 0) {
        return Status::OK();
    }
    auto& partitioner = _partitioners[sink_driver_sequence];
    // the sources keep it with the chunk
    auto row_indexes = std::make_shared<std::vector<uint32_t>>(chunk->num_rows());
    RETURN_IF_ERROR(partitioner->partition_chunk(chunk, _num_drivers, *row_indexes));
    for (size_t i = 0; i < _num_drivers; i++) {
        // mostly one driver gets the whole chunk
        if (const size_t rows = partitioner->partition_end_offset(i) - partitioner->partition_begin_offset(i);
            rows > 0) {
            _assignment.add_rows(i, rows);
        }
    }
    return partitioner->send_chunk(chunk, row_indexes);
}

void RowDeltaFileShuffleExchanger::update_metrics(int32_t sink_driver_sequence, RuntimeProfile* metrics) {
    const auto& partitioner = _partitioners[sink_driver_sequence];
    COUNTER_SET(ADD_COUNTER(metrics, "FileShuffleAssignedKeys", TUnit::UNIT), partitioner->num_assigned_keys());
    COUNTER_SET(ADD_COUNTER(metrics, "FileShuffleUnassignedRows", TUnit::UNIT), partitioner->num_unassigned_rows());
}

} // namespace starrocks::pipeline
