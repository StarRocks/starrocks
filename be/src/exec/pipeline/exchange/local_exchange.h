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

#include <memory>
#include <utility>

#include "column/vectorized_fwd.h"
#include "exec/chunk_buffer_memory_manager.h"
#include "exec/pipeline/exchange/local_exchange_source_operator.h"
#include "exec/pipeline/exchange/shuffler.h"
#include "exprs/expr_context.h"
#include "testutil/sync_point.h"
#include "util/runtime_profile.h"

namespace starrocks {
class ExprContext;
class RuntimeState;

namespace pipeline {

class Partitioner {
public:
    Partitioner(LocalExchangeSourceOperatorFactory* source) : _source(source) {}

    virtual ~Partitioner() = default;

    virtual Status shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) = 0;

    // Divide chunk into shuffle partitions.
    // partition_row_indexes records the row indexes for the current shuffle index.
    // Sender will arrange the row indexes according to partitions.
    // For example, if there are 3 channels, it will put partition 0's row first,
    // then partition 1's row indexes, then put partition 2's row indexes in the last.
    Status partition_chunk(const ChunkPtr& chunk, int32_t num_partitions, std::vector<uint32_t>& partition_row_indexes);

    // Send chunk to each source by using `partition_row_indexes`.
    Status send_chunk(const ChunkPtr& chunk, const std::shared_ptr<std::vector<uint32_t>>& partition_row_indexes);

    size_t partition_begin_offset(size_t partition_id) const {
        return _partition_row_indexes_start_points[partition_id];
    }

<<<<<<< HEAD
    size_t partition_end_offset(size_t partition_id) const {
        return _partition_row_indexes_start_points[partition_id + 1];
    }
=======
    size_t partition_end_offset(size_t partition_id) { return _partition_row_indexes_start_points[partition_id + 1]; }
>>>>>>> 4cefb22 ([BugFix] Fix unexpected memory overuse in local exchange (#72262))

protected:
    LocalExchangeSourceOperatorFactory* _source;

    // This array records the channel start point in _row_indexes
    // And the last item is the number of rows of the current shuffle chunk.
    // It will be easy to get the number of rows belong to one channel by doing
    // _partition_row_indexes_start_points[i + 1] - _partition_row_indexes_start_points[i]
    std::vector<size_t> _partition_row_indexes_start_points;
    std::vector<uint32_t> _shuffle_channel_id;
};

// Shuffle by partition columns and partition type.
class ShufflePartitioner final : public Partitioner {
public:
    ShufflePartitioner(LocalExchangeSourceOperatorFactory* source, const TPartitionType::type part_type,
                       const std::vector<ExprContext*>& partition_expr_ctxs,
                       const std::vector<TBucketProperty>& bucket_properties)
            : Partitioner(source),
              _part_type(part_type),
              _partition_expr_ctxs(partition_expr_ctxs),
              _bucket_properties(bucket_properties) {
        _partitions_columns.resize(partition_expr_ctxs.size());
        _hash_values.reserve(source->runtime_state()->chunk_size());
    }
    ~ShufflePartitioner() override = default;

    Status shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) override;

    void set_exchange_hash_function_version(int32_t version) { _exchange_hash_function_version = version; }

private:
    const TPartitionType::type _part_type;
    // Compute per-row partition values.
    const std::vector<ExprContext*>& _partition_expr_ctxs;
    const std::vector<TBucketProperty>& _bucket_properties;
    Columns _partitions_columns;
    std::vector<uint32_t> _hash_values;
    std::vector<uint32_t> _round_hashes;
    std::unique_ptr<Shuffler> _shuffler;
    // Hash function version for exchange shuffle: 0=fnv_hash (default), 1=xxh3_hash
    int32_t _exchange_hash_function_version = 0;
};

// Random shuffle row-by-row for each chunk of source.
class RandomPartitioner final : public Partitioner {
public:
    RandomPartitioner(LocalExchangeSourceOperatorFactory* source) : Partitioner(source) {}

    ~RandomPartitioner() override = default;

    Status shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) override;
};

// Inspire from com.facebook.presto.operator.exchange.LocalExchanger
// Exchange the local data from local sink operator to local source operator
class LocalExchanger {
public:
    explicit LocalExchanger(std::string name, std::shared_ptr<ChunkBufferMemoryManager> memory_manager,
                            LocalExchangeSourceOperatorFactory* source)
            : _name(std::move(name)), _memory_manager(std::move(memory_manager)), _source(source) {
        source->set_exchanger(this);
    }

    virtual ~LocalExchanger() = default;

    enum class PassThroughType { CHUNK = 0, RANDOM = 1, ADPATIVE = 2, SCALE = 3, DIRECT = 4 };

    virtual Status prepare(RuntimeState* state) { return Status::OK(); }
    virtual void close(RuntimeState* state) {}

    virtual Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) = 0;

    virtual void finish(RuntimeState* state) {
        if (decr_sinker() == 1) {
            for (auto* source : _source->get_sources()) {
                static_cast<void>(source->set_finishing(state));
            }
        }
    }

    // All LocalExchangeSourceOperators have finished.
    bool is_all_sources_finished() const { return _finished_source_number == _source->get_sources().size(); }

    void finish_source() { _finished_source_number++; }

    void epoch_finish(RuntimeState* state) {
        if (incr_epoch_finished_sinker() == _sink_number) {
            for (auto* source : _source->get_sources()) {
                static_cast<void>(source->set_epoch_finishing(state));
            }
            // reset the number to be reused in the next epoch.
            _epoch_finished_sinker = 0;
        }
    }

    const std::string& name() const { return _name; }

    bool need_input() const;

    virtual void incr_sinker() { _sink_number++; }
    int32_t decr_sinker() { return _sink_number--; }

    int32_t source_dop() const { return _source->get_sources().size(); }

    int32_t incr_epoch_finished_sinker() { return ++_epoch_finished_sinker; }

    size_t get_memory_usage() const { return _memory_manager->get_memory_usage(); }
    size_t get_peak_memory_usage() const { return _memory_manager->get_peak_memory_usage(); }
    size_t get_peak_num_rows() const { return _memory_manager->get_peak_num_rows(); }

    void attach_sink_observer(RuntimeState* state, pipeline::PipelineObserver* observer) {
        _sink_observable.add_observer(state, observer);
    }

    void notify_sink() {
        if (_memory_manager->full_events_changed() || is_all_sources_finished()) {
            TEST_SYNC_POINT("LocalExchanger::notify_sink::notify_observers");
            _sink_observable.notify_sink_observers();
        }
    }

    auto defer_notify_sink() {
        return DeferOp([this]() { notify_sink(); });
    }

protected:
    const std::string _name;
    std::shared_ptr<ChunkBufferMemoryManager> _memory_manager;
    std::atomic<int32_t> _sink_number = 0;
    std::atomic<int32_t> _finished_source_number = 0;
    LocalExchangeSourceOperatorFactory* _source;

    // Stream MV
    std::atomic<int32_t> _epoch_finished_sinker = 0;

private:
    Observable _sink_observable;
};

// Exchange the local data for shuffle
class PartitionExchanger final : public LocalExchanger {
public:
    PartitionExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                       LocalExchangeSourceOperatorFactory* source, const TPartitionType::type part_type,
                       std::vector<ExprContext*> _partition_expr_ctxs, std::vector<TBucketProperty> bucket_properties);

    ~PartitionExchanger() override = default;

    Status prepare(RuntimeState* state) override;
    void close(RuntimeState* state) override;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

    void incr_sinker() override;

private:
    // Used for local shuffle exchanger.
    // The sink_driver_sequence-th local sink operator exclusively uses the sink_driver_sequence-th partitioner.
    // TODO(lzh): limit the size of _partitioners, because it will cost too much memory when dop is high.
    TPartitionType::type _part_type;
    std::vector<ExprContext*> _partition_exprs;
    std::vector<TBucketProperty> _bucket_properties;
    std::vector<std::unique_ptr<ShufflePartitioner>> _partitioners;
};

// The input stream is already ordered by partition columns.
// This partitioner is going to split these partitions into different channels, and try to balance the amount of
// data across channels.
// And for better performance, there's no row-level split during the entire process.
class OrderedPartitionExchanger final : public LocalExchanger {
public:
    OrderedPartitionExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                              LocalExchangeSourceOperatorFactory* source,
                              std::vector<ExprContext*> partition_expr_ctxs);
    ~OrderedPartitionExchanger() override = default;

    Status prepare(RuntimeState* state) override;
    void close(RuntimeState* state) override;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

private:
    size_t _find_min_channel_id();
    // Deep-copy the partition-key values of a single row (the previous chunk's last row) into freshly owned
    // columns, so the retained boundary key does not alias any chunk handed downstream.
    static Columns _clone_partition_key_row(const Columns& partition_columns, size_t row);

    std::vector<ExprContext*> _partition_exprs;
    std::vector<size_t> _channel_row_nums;
    // Owned single-row copy of the previous chunk's last-row partition key (stored at offset 0).
    // We must NOT retain a reference to the previous chunk (or columns aliasing it): once handed downstream
    // the chunk may be mutated concurrently (AnalyticSinkOperator appends window-function result columns and,
    // on the LIMIT path, set_num_rows() resizes columns in place), which would make reading it here a data
    // race / heap-use-after-free.
    Columns _previous_partition_columns;
    size_t _previous_channel_id = 0;
    bool _has_previous = false;
};

// key partition mainly means that the column value of each partition is the same.
// For external table sinks, the chunk received by operators after exchange need to ensure that
// the values of the partition columns are the same.
class KeyPartitionExchanger final : public LocalExchanger {
public:
    KeyPartitionExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                          LocalExchangeSourceOperatorFactory* source, std::vector<ExprContext*> _partition_expr_ctxs,
                          size_t num_sinks, std::vector<std::string> transform_exprs);

    Status prepare(RuntimeState* state) override;
    void close(RuntimeState* state) override;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

private:
    LocalExchangeSourceOperatorFactory* _source;
    const std::vector<ExprContext*> _partition_expr_ctxs;
    std::vector<std::string> _transform_exprs;
    // Hash function version for exchange shuffle: 0=fnv_hash (default), 1=xxh3_hash
    int32_t _exchange_hash_function_version = 0;
};

// Exchange the local data for broadcast
class BroadcastExchanger final : public LocalExchanger {
public:
    BroadcastExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                       LocalExchangeSourceOperatorFactory* source)
            : LocalExchanger("Broadcast", memory_manager, source) {}

    ~BroadcastExchanger() override = default;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;
};

// Exchange the local data for one local source operation
class PassthroughExchanger final : public LocalExchanger {
public:
    PassthroughExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                         LocalExchangeSourceOperatorFactory* source)
            : LocalExchanger("Passthrough", memory_manager, source) {}

    ~PassthroughExchanger() override = default;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

private:
    std::atomic<size_t> _next_accept_source = 0;
};

// Exchange the local data accroding to sink_driver_sequence
class DirectThroughExchanger final : public LocalExchanger {
public:
    DirectThroughExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                           LocalExchangeSourceOperatorFactory* source)
            : LocalExchanger("Passthrough", memory_manager, source) {}

    ~DirectThroughExchanger() override = default;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;
};

// Scale local source for connector sink
class ConnectorSinkPassthroughExchanger final : public LocalExchanger {
public:
    ConnectorSinkPassthroughExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                                      LocalExchangeSourceOperatorFactory* source)
            : LocalExchanger("ConnectorSinkPassthrough", memory_manager, source) {}

    ~ConnectorSinkPassthroughExchanger() override = default;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

private:
    std::atomic<size_t> _next_accept_source = 0;
    std::atomic<size_t> _writer_count = 1;
    std::atomic<size_t> _data_processed = 0;
};

// Random shuffle for each chunk of source.
class RandomPassthroughExchanger final : public LocalExchanger {
public:
    RandomPassthroughExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                               LocalExchangeSourceOperatorFactory* source)
            : LocalExchanger("RandomPassthrough", memory_manager, source) {}

    ~RandomPassthroughExchanger() override = default;

    void incr_sinker() override;
    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

private:
    std::vector<std::unique_ptr<RandomPartitioner>> _random_partitioners;
};

// When total chunk num is greater than num_partitions, passthrough chunk directyly, otherwise
// random shuffle each rows for the input chunk to seperate it evenly.
class AdaptivePassthroughExchanger final : public LocalExchanger {
public:
    AdaptivePassthroughExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                                 LocalExchangeSourceOperatorFactory* source)
            : LocalExchanger("AdaptivePassthrough", memory_manager, source) {}

    ~AdaptivePassthroughExchanger() override = default;

    void incr_sinker() override;
    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

private:
    std::vector<std::unique_ptr<RandomPartitioner>> _random_partitioners;

    std::atomic<size_t> _next_accept_source = 0;
    std::atomic<size_t> _source_total_chunk_num = 0;
    std::atomic<bool> _is_pass_through_by_chunk = false;
};

} // namespace pipeline
} // namespace starrocks
