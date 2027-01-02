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

#include "exec/pipeline/exchange/local_exchange_source_operator.h"

#include "column/chunk.h"
#include "column/chunk_extra_data.h"
#include "common/constexpr.h"
#include "exec/pipeline/exchange/local_exchange.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

size_t LocalExchangeSourceOperator::_target_chunk_size() const {
    return (_factory != nullptr && _factory->runtime_state() != nullptr) ? _factory->runtime_state()->chunk_size()
                                                                         : DEFAULT_CHUNK_SIZE;
}

bool LocalExchangeSourceOperator::_is_memory_pressure_high() const {
    if (_factory != nullptr) {
        return down_cast<LocalExchangeSourceOperatorFactory*>(_factory)->is_memory_pressure_high();
    }
    return _memory_manager->is_half_full() || _memory_manager->is_full();
}

bool LocalExchangeSourceOperatorFactory::is_memory_pressure_high() const {
    if (_memory_manager->is_half_full() || _memory_manager->is_full()) {
        return true;
    }
    if (const RuntimeState* state = runtime_state(); state != nullptr) {
        const auto& query_tracker = state->query_mem_tracker_ptr();
        if (query_tracker != nullptr && query_tracker->limit_exceeded_by_ratio(50)) {
            return true;
        }
    }
    return false;
}

void LocalExchangeSourceOperator::_notify_chunk_buffered() {
    if (_first_chunk_buffered_callback != nullptr) {
        _first_chunk_buffered_callback();
        _first_chunk_buffered_callback = nullptr;
    }
}

Status LocalExchangeSourceOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(SourceOperator::prepare(state));
    auto* factory = down_cast<LocalExchangeSourceOperatorFactory*>(_factory);
    if (auto* demand = factory != nullptr ? factory->row_demand() : nullptr; demand != nullptr && demand->changed()) {
        demand->changed()->add_observer(state, observer());
    }
    return Status::OK();
}

// Used for PassthroughExchanger.
// The input chunk is most likely full, so we don't merge it to avoid copying chunk data.
void LocalExchangeSourceOperator::add_chunk(ChunkPtr chunk) {
    auto notify = defer_notify();
    std::lock_guard<std::mutex> l(_chunk_lock);
    if (_is_finished) {
        return;
    }
    _notify_chunk_buffered();
    auto memory_entry =
            std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), chunk->memory_usage(), chunk->num_rows());
    _full_chunk_queue.push(PassthroughChunk{std::move(chunk), std::move(memory_entry)});
}

// Used for PartitionExchanger.
// Only enqueue the partition chunk information here, and merge chunk in pull_chunk().
// The shared `memory_entry` accounts for the source chunk's memory once across all
// partition shards; it is only released back to the manager when the last shard is
// pulled (or cleared on set_finished). The caller (Partitioner::send_chunk) is
// responsible for unpacking const columns BEFORE constructing the entry, so the
// recorded memory matches the buffered post-unpack footprint.
Status LocalExchangeSourceOperator::add_chunk(ChunkPtr chunk, const std::shared_ptr<std::vector<uint32_t>>& indexes,
                                              uint32_t from, uint32_t size,
                                              std::shared_ptr<ChunkBufferMemoryEntry> memory_entry) {
    auto* factory = down_cast<LocalExchangeSourceOperatorFactory*>(_factory);
    auto* demand = factory != nullptr ? factory->row_demand() : nullptr;
    bool wake_holders = false;
    // Runs after _chunk_lock is released.
    DeferOp notify_holders([demand, &wake_holders]() {
        if (wake_holders) {
            demand->notify_holders();
        }
    });
    auto notify = defer_notify();
    std::lock_guard<std::mutex> l(_chunk_lock);
    if (_is_finished) {
        return Status::OK();
    }
    _notify_chunk_buffered();

    _partition_chunk_queue.emplace(std::move(chunk), indexes, from, size, std::move(memory_entry));
    _partition_rows_num += size;
    // The rows that meet the consumer's demand may be held by other sources and other holders: wake them all.
    wake_holders = demand != nullptr && demand->add_held(size);

    return Status::OK();
}

Status LocalExchangeSourceOperator::add_chunk(const std::vector<std::optional<std::string>>& partition_key,
                                              const std::vector<std::pair<TypeDescriptor, ColumnPtr>>& partition_datum,
                                              ChunkUniquePtr chunk) {
    if (chunk == nullptr || chunk->num_rows() == 0) {
        return Status::OK();
    }
    bool should_notify = false;
    auto notify = DeferOp([this, &should_notify]() {
        if (should_notify) {
            _observable.notify_source_observers();
        }
    });
    std::lock_guard<std::mutex> l(_chunk_lock);
    if (_is_finished) {
        return Status::OK();
    }
    _notify_chunk_buffered();

    // unpack chunk's const column, since Chunk#append_selective cannot be const column
    chunk->unpack_and_duplicate_const_columns();
    auto num_rows = chunk->num_rows();
    auto memory_entry =
            std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), chunk->memory_usage(), num_rows);

    auto [it, inserted] = _partition_key2partial_chunks.try_emplace(partition_key);
    auto& partial = it->second;
    if (inserted) {
        partial.partition_key_datum = partition_datum;
    }
    partial.queue.push(KeyPartitionChunk{std::move(chunk), std::move(memory_entry)});
    partial.num_rows += num_rows;
    bool newly_ready = false;
    if (!partial.in_ready_queue && partial.num_rows >= static_cast<int64_t>(_target_chunk_size())) {
        partial.in_ready_queue = true;
        _ready_key_partitions.push(&it->first);
        newly_ready = true;
    }
    should_notify = newly_ready || _is_memory_pressure_high();
    return Status::OK();
}

bool LocalExchangeSourceOperator::is_finished() const {
    std::lock_guard<std::mutex> l(_chunk_lock);
    return _is_finished && _full_chunk_queue.empty() && !_partition_rows_num && _key_partition_pending_chunk_empty();
}

bool LocalExchangeSourceOperator::has_output() const {
    std::lock_guard<std::mutex> l(_chunk_lock);
    if (!_full_chunk_queue.empty() || !_ready_key_partitions.empty()) {
        return true;
    }
    const size_t chunk_size = _target_chunk_size();
    if (_partition_rows_num >= chunk_size ||
        ((_is_finished || _memory_manager->is_full()) && _partition_rows_num > 0)) {
        return true;
    }
    if (auto* demand = _partition_rows_num > 0 && _factory != nullptr
                               ? down_cast<LocalExchangeSourceOperatorFactory*>(_factory)->row_demand()
                               : nullptr;
        demand != nullptr && demand->met()) {
        return true;
    }
    return !_partition_key2partial_chunks.empty() && (_is_finished || _is_memory_pressure_high());
}

Status LocalExchangeSourceOperator::set_finished(RuntimeState* state) {
    auto* exchanger = down_cast<LocalExchangeSourceOperatorFactory*>(_factory)->exchanger();
    exchanger->finish_source();
    // notify local-exchange sink
    // notify-condition 1. mem-buffer full 2. all finished
    auto notify = exchanger->defer_notify_sink();
    std::lock_guard<std::mutex> l(_chunk_lock);
    _is_finished = true;

    // Drop all buffered chunks. Every queue entry holds a ChunkBufferMemoryEntry whose
    // destructor refunds memory/rows back to the shared manager, so no manual accounting
    // is needed here.
    _full_chunk_queue = {};
    _partition_chunk_queue = {};
    _ready_key_partitions = {};
    _partition_key2partial_chunks.clear();
    if (auto* demand = down_cast<LocalExchangeSourceOperatorFactory*>(_factory)->row_demand()) {
        demand->add_held(-static_cast<int64_t>(_partition_rows_num));
    }
    _partition_rows_num = 0;
    return Status::OK();
}

StatusOr<ChunkPtr> LocalExchangeSourceOperator::pull_chunk(RuntimeState* state) {
    // notify sink
    auto* exchanger = down_cast<LocalExchangeSourceOperatorFactory*>(_factory)->exchanger();
    auto notify = exchanger->defer_notify_sink();
    ChunkPtr chunk = _pull_passthrough_chunk(state);
    if (chunk == nullptr) {
        bool has_key_partition = false;
        bool has_shuffle_partition = false;
        {
            std::lock_guard<std::mutex> l(_chunk_lock);
            has_key_partition = !_partition_key2partial_chunks.empty();
            has_shuffle_partition = !_partition_chunk_queue.empty();
        }
        if (has_key_partition) {
            chunk = _pull_key_partition_chunk(state);
        } else if (has_shuffle_partition) {
            chunk = _pull_shuffle_chunk(state);
        }
    }
    return std::move(chunk);
}

std::string LocalExchangeSourceOperator::get_name() const {
    std::string finished = is_finished() ? "X" : "O";
    return fmt::format("{}_{}_{}({}) {{ has_output:{}}}", _name, _plan_node_id, (void*)this, finished, has_output());
}

const size_t min_local_memory_limit = 1LL * 1024 * 1024;

void LocalExchangeSourceOperator::enter_release_memory_mode() {
    // Lowering the limit records a full event (see update_max_memory_usage()); consume it here instead of waiting
    // for the next pull, which may never come once the buffer is drained.
    auto* source_factory = down_cast<LocalExchangeSourceOperatorFactory*>(_factory);
    auto* exchanger = source_factory->exchanger();
    auto notify = exchanger->defer_notify_sink();
    // Lowering the shared memory limit can make any parked sibling source holding sub-batch
    // partitions flip has_output() from false -> true; wake all sibling source observers after updating.
    DeferOp notify_sources([source_factory]() { source_factory->notify_all_sources(); });
    // limit the memory limit to a very small value so that the upstream will not write new data until all the data has been pushed to the downstream operators
    size_t max_memory_usage = min_local_memory_limit * _memory_manager->get_max_input_dop();
    _memory_manager->update_max_memory_usage(max_memory_usage);
}

void LocalExchangeSourceOperator::set_execute_mode(int performance_level) {
    enter_release_memory_mode();
}

ChunkPtr LocalExchangeSourceOperator::_pull_passthrough_chunk(RuntimeState* state) {
    PassthroughChunk popped;
    {
        std::lock_guard<std::mutex> l(_chunk_lock);
        if (_full_chunk_queue.empty()) {
            return nullptr;
        }
        popped = std::move(_full_chunk_queue.front());
        _full_chunk_queue.pop();
    }
    // popped.memory_entry destructs at function exit and refunds memory/rows to the
    // manager outside the lock.
    return std::move(popped.chunk);
}

ChunkPtr LocalExchangeSourceOperator::_pull_shuffle_chunk(RuntimeState* state) {
    std::vector<PartitionChunk> selected_partition_chunks;
    size_t num_rows = 0;
    // Lock during pop partition chunks from queue.
    {
        std::lock_guard<std::mutex> l(_chunk_lock);

        DCHECK(!_partition_chunk_queue.empty());

        while (!_partition_chunk_queue.empty() &&
               num_rows + _partition_chunk_queue.front().size <= state->chunk_size()) {
            num_rows += _partition_chunk_queue.front().size;
            selected_partition_chunks.emplace_back(std::move(_partition_chunk_queue.front()));
            _partition_chunk_queue.pop();
        }
        _partition_rows_num -= num_rows;
        if (auto* demand = down_cast<LocalExchangeSourceOperatorFactory*>(_factory)->row_demand()) {
            demand->add_held(-static_cast<int64_t>(num_rows));
        }
    }
    if (selected_partition_chunks.empty()) {
        throw std::runtime_error("local exchange gets empty shuffled chunk.");
    }
    // Unlock during merging partition chunks into a full chunk.
    ChunkPtr chunk = selected_partition_chunks[0].chunk->clone_empty_with_slot();
    chunk->reserve(num_rows);
    for (const auto& partition_chunk : selected_partition_chunks) {
        // NOTE: unpack column if `partition_chunk.chunk` constains const column
        chunk->append_selective(*partition_chunk.chunk, partition_chunk.indexes->data(), partition_chunk.from,
                                partition_chunk.size);
    }
    // selected_partition_chunks goes out of scope here. Each PartitionChunk drops its
    // shared_ptr<ChunkBufferMemoryEntry>; once the last shard for a given source chunk is
    // released, the entry destructor refunds its memory/rows to the manager.
    return chunk;
}

ChunkPtr LocalExchangeSourceOperator::_pull_key_partition_chunk(RuntimeState* state) {
    std::vector<KeyPartitionChunk> selected_partition_chunks;
    size_t num_rows = 0;
    ChunkExtraColumnsDataPtr chunk_extra_data;
    std::vector<std::pair<TypeDescriptor, ColumnPtr>> partition_key_datum;
    {
        std::lock_guard<std::mutex> l(_chunk_lock);
        if (_partition_key2partial_chunks.empty()) {
            return nullptr;
        }
        PartitionKeyMap::iterator it;
        if (!_ready_key_partitions.empty()) {
            const PartitionKey* ready_key = _ready_key_partitions.front();
            _ready_key_partitions.pop();
            it = _partition_key2partial_chunks.find(*ready_key);
            DCHECK(it != _partition_key2partial_chunks.end());
            it->second.in_ready_queue = false;
        } else if (_is_finished) {
            it = _partition_key2partial_chunks.begin();
        } else {
            it = _max_row_partition_chunks();
        }
        PartialChunks& partial_chunks = it->second;
        partition_key_datum = partial_chunks.partition_key_datum;
        DCHECK(!partial_chunks.queue.empty());

        const size_t target_rows = state != nullptr ? state->chunk_size() : _target_chunk_size();
        while (!partial_chunks.queue.empty() &&
               (selected_partition_chunks.empty() ||
                num_rows + partial_chunks.queue.front().chunk->num_rows() <= target_rows)) {
            num_rows += partial_chunks.queue.front().chunk->num_rows();
            selected_partition_chunks.push_back(std::move(partial_chunks.queue.front()));
            partial_chunks.queue.pop();
        }

        partial_chunks.num_rows -= num_rows;
        if (partial_chunks.queue.empty()) {
            _partition_key2partial_chunks.erase(it);
        } else if (!partial_chunks.in_ready_queue &&
                   partial_chunks.num_rows >= static_cast<int64_t>(_target_chunk_size())) {
            partial_chunks.in_ready_queue = true;
            _ready_key_partitions.push(&it->first);
        }
    }
    Columns partition_key_columns;
    std::vector<ChunkExtraColumnsMeta> extra_metas;
    for (auto& datum : partition_key_datum) {
        auto res = ColumnHelper::create_column(datum.first, true);
        res->append_datum(datum.second->get(0));
        auto ptr = ConstColumn::create(std::move(res), 1);
        partition_key_columns.emplace_back(ptr);
        extra_metas.push_back(ChunkExtraColumnsMeta{datum.first, true /*useless*/, true /*useless*/});
    }
    chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(extra_metas, std::move(partition_key_columns));
    if (selected_partition_chunks.size() == 1) {
        ChunkPtr chunk(std::move(selected_partition_chunks[0].chunk));
        chunk->set_extra_data(std::move(chunk_extra_data));
        return chunk;
    }
    // Unlock during merging partition chunks into a full chunk.
    ChunkPtr chunk = selected_partition_chunks[0].chunk->clone_empty_with_slot();
    chunk->reserve(num_rows);
    chunk->set_extra_data(std::move(chunk_extra_data));
    for (const auto& partition_chunk : selected_partition_chunks) {
        // NOTE: unpack column if `partition_chunk.chunk` constains const column
        chunk->append(*partition_chunk.chunk);
    }
    // selected_partition_chunks goes out of scope here; each entry destructor refunds
    // its chunk's memory/rows to the manager outside the lock.
    return chunk;
}

LocalExchangeSourceOperator::PartitionKeyMap::iterator LocalExchangeSourceOperator::_max_row_partition_chunks() {
    return std::max_element(_partition_key2partial_chunks.begin(), _partition_key2partial_chunks.end(),
                            [](const auto& lhs, const auto& rhs) { return lhs.second.num_rows < rhs.second.num_rows; });
}

} // namespace starrocks::pipeline
