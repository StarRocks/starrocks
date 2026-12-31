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

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

#include "base/phmap/phmap.h"
#include "exec/pipeline/exchange/local_exchange.h"
#include "exec/pipeline/exchange/shuffler.h"

namespace starrocks::pipeline {

// Which sink driver writes the rows of each key of a row delta. Used by all the sinks of one exchanger.
class RowDeltaKeyAssignment {
public:
    // Bounds the memory: a table without partition values has a key for every data file.
    static constexpr size_t MAX_KEYS = 65536;

    explicit RowDeltaKeyAssignment(size_t num_drivers) : _num_keys(num_drivers), _num_rows(num_drivers) {}

    // Assigns a new key, and counts it in num_assigned: to the driver with the fewest keys, of these to the one with
    // the fewest rows. None for a key that comes after MAX_KEYS others.
    std::optional<uint32_t> driver_of(uint32_t key, int64_t* num_assigned);

    void add_rows(size_t driver, size_t num_rows) { _num_rows[driver].fetch_add(num_rows, std::memory_order_relaxed); }

private:
    std::mutex _mutex;
    // set when _drivers has MAX_KEYS keys: it does not change any more, so is read without the lock
    std::atomic<bool> _full{false};
    phmap::flat_hash_map<uint32_t, uint32_t> _drivers;
    std::vector<size_t> _num_keys;
    std::vector<std::atomic<size_t>> _num_rows;
};

// One for each sink of the exchanger.
class RowDeltaFileShufflePartitioner final : public Partitioner {
public:
    RowDeltaFileShufflePartitioner(LocalExchangeSourceOperatorFactory* source, ExprContext* file_ctx,
                                   const std::vector<ExprContext*>& file_shuffle_ctxs,
                                   RowDeltaKeyAssignment* assignment, size_t num_drivers);

    Status shuffle_channel_ids(const ChunkPtr& chunk, int32_t num_partitions) override;

    int64_t num_assigned_keys() const { return _num_assigned_keys; }
    int64_t num_unassigned_rows() const { return _num_unassigned_rows; }

private:
    std::optional<uint32_t> _driver_of(uint32_t key);

    ExprContext* _file_ctx;
    const std::vector<ExprContext*>& _file_shuffle_ctxs;
    RowDeltaKeyAssignment* _assignment;
    Shuffler _shuffler;
    const bool _use_xxh3;
    std::vector<uint32_t> _hash_values;
    // those of _assignment that this sink has seen
    phmap::flat_hash_map<uint32_t, uint32_t> _drivers;
    int64_t _num_assigned_keys = 0;
    int64_t _num_unassigned_rows = 0;
};

// Shuffles the rows of an Iceberg V2 UPDATE or MERGE INTO to the drivers of its sink by the file shuffle columns of
// the FE, whose hash is the key here. The rows of a key go to one driver, or the sink would write more delete files.
// There are only a few keys for each driver, so hashing them gives some drivers several times the rows of others:
// they are assigned instead. The rows without a _file, which a MERGE inserts, have nothing to delete, and may have a
// key each: they are hashed.
class RowDeltaFileShuffleExchanger final : public LocalExchanger {
public:
    RowDeltaFileShuffleExchanger(const std::shared_ptr<ChunkBufferMemoryManager>& memory_manager,
                                 LocalExchangeSourceOperatorFactory* source, ExprContext* file_ctx,
                                 std::vector<ExprContext*> file_shuffle_ctxs, size_t num_drivers);

    Status prepare(RuntimeState* state) override;
    void close(RuntimeState* state) override;

    Status accept(const ChunkPtr& chunk, int32_t sink_driver_sequence) override;

    void incr_sinker() override;

    void update_metrics(int32_t sink_driver_sequence, RuntimeProfile* metrics) override;

private:
    // _file: the rows without one are only hashed
    std::vector<ExprContext*> _file_ctxs;
    std::vector<ExprContext*> _file_shuffle_ctxs;
    const size_t _num_drivers;
    RowDeltaKeyAssignment _assignment;
    std::vector<std::unique_ptr<RowDeltaFileShufflePartitioner>> _partitioners;
};

} // namespace starrocks::pipeline
