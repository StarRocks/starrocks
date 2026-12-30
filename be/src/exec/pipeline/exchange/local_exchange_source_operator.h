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

#include <functional>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "exec/chunk_buffer_memory_manager.h"
#include "exec/pipeline/row_demand.h"
#include "exec_primitive/pipeline/source_operator.h"

namespace starrocks::pipeline {
class LocalExchanger;
class LocalExchangeSourceOperator final : public SourceOperator {
    class PartitionChunk {
    public:
        PartitionChunk(ChunkPtr chunk, std::shared_ptr<std::vector<uint32_t>> indexes, const uint32_t from,
                       const uint32_t size, std::shared_ptr<ChunkBufferMemoryEntry> memory_entry)
                : chunk(std::move(chunk)),
                  indexes(std::move(indexes)),
                  from(from),
                  size(size),
                  memory_entry(std::move(memory_entry)) {}

        PartitionChunk(const PartitionChunk&) = delete;

        PartitionChunk(PartitionChunk&&) = default;

        ChunkPtr chunk;
        std::shared_ptr<std::vector<uint32_t>> indexes;
        const uint32_t from;
        const uint32_t size;
        std::shared_ptr<ChunkBufferMemoryEntry> memory_entry;
    };

    struct PassthroughChunk {
        ChunkPtr chunk;
        std::shared_ptr<ChunkBufferMemoryEntry> memory_entry;
    };

    struct KeyPartitionChunk {
        ChunkUniquePtr chunk;
        std::shared_ptr<ChunkBufferMemoryEntry> memory_entry;
    };

    using PartitionKey = std::vector<std::optional<std::string>>;

    struct PartitionKeyHash {
        size_t operator()(const PartitionKey& key) const noexcept {
            size_t seed = key.size();
            for (const auto& part : key) {
                size_t h = part.has_value() ? std::hash<std::string>{}(*part) : 0x9e3779b97f4a7c15ULL;
                seed ^= h + 0x9e3779b97f4a7c15ULL + (seed << 6) + (seed >> 2);
            }
            return seed;
        }
    };

    struct PartialChunks {
        std::queue<KeyPartitionChunk> queue;
        int64_t num_rows{0};
        bool in_ready_queue{false};
        std::vector<std::pair<TypeDescriptor, ColumnPtr>> partition_key_datum;
    };

    using PartitionKeyMap = std::unordered_map<PartitionKey, PartialChunks, PartitionKeyHash>;

public:
    LocalExchangeSourceOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence,
                                const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager)
            : SourceOperator(factory, id, "local_exchange_source", plan_node_id, true, driver_sequence),
              _memory_manager(memory_manager) {}

    void add_chunk(ChunkPtr chunk);

    Status add_chunk(ChunkPtr chunk, const std::shared_ptr<std::vector<uint32_t>>& indexes, uint32_t from,
                     uint32_t size, std::shared_ptr<ChunkBufferMemoryEntry> memory_entry);

    Status add_chunk(const std::vector<std::optional<std::string>>& partition_key,
                     const std::vector<std::pair<TypeDescriptor, ColumnPtr>>& partition_datum, ChunkUniquePtr chunk);

    Status prepare(RuntimeState* state) override;

    bool has_output() const override;

    bool is_finished() const override;

    Status set_finished(RuntimeState* state) override;
    Status set_finishing(RuntimeState* state) override {
        auto notify = defer_notify();
        std::lock_guard<std::mutex> l(_chunk_lock);
        _is_finished = true;
        return Status::OK();
    }

    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override;

    bool releaseable() const override { return true; }
    void set_first_chunk_buffered_callback(std::function<void()> callback) override {
        std::lock_guard<std::mutex> l(_chunk_lock);
        _first_chunk_buffered_callback = std::move(callback);
    }

    void enter_release_memory_mode() override;
    void set_execute_mode(int performance_level) override;
    OperatorExecStatsSnapshot exec_stats_snapshot() const override { return OperatorExecStatsSnapshot::ignored(); }

    std::string get_name() const override;

private:
    size_t _target_chunk_size() const;

    // Called under _chunk_lock before a chunk is buffered.
    void _notify_chunk_buffered();

    bool _is_memory_pressure_high() const;

    ChunkPtr _pull_passthrough_chunk(RuntimeState* state);

    ChunkPtr _pull_shuffle_chunk(RuntimeState* state);

    ChunkPtr _pull_key_partition_chunk(RuntimeState* state);

    PartitionKeyMap::iterator _max_row_partition_chunks();

    bool _key_partition_pending_chunk_empty() const { return _partition_key2partial_chunks.empty(); }

    bool _is_finished = false;
    std::queue<PassthroughChunk> _full_chunk_queue;
    std::queue<PartitionChunk> _partition_chunk_queue;
    size_t _partition_rows_num = 0;
    // Empty once the first chunk is buffered.
    std::function<void()> _first_chunk_buffered_callback;

    // TODO(KKS): make it lock free
    mutable std::mutex _chunk_lock;
    const std::shared_ptr<ChunkBufferMemoryManager>& _memory_manager;
    PartitionKeyMap _partition_key2partial_chunks;
    // Stores pointer-stable node keys (&it->first) from std::unordered_map so bucket rehashes
    // triggered by subsequent try_emplace() calls never invalidate queued ready entries.
    std::queue<const PartitionKey*> _ready_key_partitions;
};

class LocalExchangeSourceOperatorFactory final : public SourceOperatorFactory {
public:
    LocalExchangeSourceOperatorFactory(int32_t id, int32_t plan_node_id,
                                       std::shared_ptr<ChunkBufferMemoryManager> memory_manager)
            : SourceOperatorFactory(id, "local_exchange_source", plan_node_id),
              _memory_manager(std::move(memory_manager)) {}

    ~LocalExchangeSourceOperatorFactory() override = default;

    bool support_event_scheduler() const override { return true; }

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        std::shared_ptr<LocalExchangeSourceOperator> source = std::make_shared<LocalExchangeSourceOperator>(
                this, _id, _plan_node_id, driver_sequence, _memory_manager);
        _sources.emplace_back(source.get());
        return source;
    }

    void set_exchanger(LocalExchanger* exchanger) { _exchanger = exchanger; }

    // The rows the consumer of this exchange still needs, when that is only a few (see RowDemand): shuffled rows are
    // then released as soon as they could meet it instead of once a source buffers a full chunk.
    void set_row_demand(std::shared_ptr<RowDemand> row_demand) { _row_demand = std::move(row_demand); }
    RowDemand* row_demand() const { return _row_demand.get(); }

    LocalExchanger* exchanger() { return _exchanger; }

    ChunkBufferMemoryManager* memory_manager() { return _memory_manager.get(); }

    std::vector<LocalExchangeSourceOperator*>& get_sources() { return _sources; }

    void notify_all_sources() {
        for (auto* source : _sources) {
            auto notify = source->defer_notify();
        }
    }

    bool is_memory_pressure_high() const;

private:
    LocalExchanger* _exchanger = nullptr;
    std::shared_ptr<ChunkBufferMemoryManager> _memory_manager;
    std::vector<LocalExchangeSourceOperator*> _sources;
    std::shared_ptr<RowDemand> _row_demand;
};

} // namespace starrocks::pipeline
