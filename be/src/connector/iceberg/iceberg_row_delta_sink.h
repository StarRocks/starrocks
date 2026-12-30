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
#include <memory>

#include "common/status.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector/iceberg/iceberg_chunk_sink.h"
#include "connector/iceberg/iceberg_delete_sink.h"

namespace starrocks::connector {

// Context for IcebergRowDeltaSink
// Composes delete-sink and data-sink contexts plus routing column indices.
struct IcebergRowDeltaSinkContext : public ConnectorSinkContext {
    ~IcebergRowDeltaSinkContext() override = default;

    // Sub-contexts for creating underlying sinks
    std::shared_ptr<IcebergDeleteSinkContext> delete_sink_ctx;
    std::shared_ptr<IcebergChunkSinkContext> data_sink_ctx;

    // Slot ID of the op_code column in the input chunk.
    // The default -1 means no extra op_code column (such as UPDATE operation),
    // every row goes to both delete and data sub-sinks.
<<<<<<< HEAD
    // This is a slot_id (not a positional index) to ensure correct column access
    // when operators like DictDecodeOperator reorder columns in the chunk.
    int32_t op_code_slot_id = -1;
=======
    SlotId op_code_slot_id = -1;

    // The rows are shuffled by data file, so a chunk can mix partitions: always for V3, optional for V2.
    bool shuffled_by_file = false;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
};

// IcebergRowDeltaSinkProvider creates IcebergRowDeltaSink for Iceberg row-delta operations.
// It composes an IcebergDeleteSinkProvider and an IcebergChunkSinkProvider.
class IcebergRowDeltaSinkProvider final : public ConnectorSinkProvider {
public:
    explicit IcebergRowDeltaSinkProvider(std::shared_ptr<IcebergRowDeltaSinkContext> ctx);
    ~IcebergRowDeltaSinkProvider() override = default;

    StatusOr<std::unique_ptr<ConnectorSink>> create_sink(int32_t driver_id) override;

private:
    std::shared_ptr<IcebergRowDeltaSinkContext> _ctx;
};

// IcebergRowDeltaSink routes rows from an input chunk to a delete sink and a data sink.
// Pure UPDATE has no op_code column and forwards every row to both sub-sinks.
// Mixed row-level operations use an op_code column for per-row routing.
//
// Op codes:
//   0 = no-op (skip)
//   1 = delete only (position delete)
//   2 = update (delete old row + insert new row)
//   3 = insert only (new data row)
class IcebergRowDeltaSink final : public PartitionedConnectorChunkSink {
public:
    // Op code constants
    static constexpr int8_t OP_NO_OP = 0;
    static constexpr int8_t OP_DELETE = 1;
    static constexpr int8_t OP_UPDATE = 2;
    static constexpr int8_t OP_INSERT = 3;

    IcebergRowDeltaSink(std::unique_ptr<ConnectorSink> delete_sink, std::unique_ptr<ConnectorSink> data_sink,
                        int32_t op_code_slot_id, RuntimeState* state);

    ~IcebergRowDeltaSink() override = default;

    Status init(formats::AsyncFlushStreamPoller* poller, RuntimeProfile* profile,
                SinkMemoryManager* sink_mem_mgr) override;

    void callback_on_commit(const CommitResult& result) override;

    Status add(const ChunkPtr& chunk) override;

    Status finish() override;

    void rollback() override;

    bool is_finished() override;

    // Sub-sinks record async write errors on themselves, so the outer status alone never sees them.
    Status status() override;

<<<<<<< HEAD
private:
    std::unique_ptr<ConnectorSink> _delete_sink;
    std::unique_ptr<ConnectorSink> _data_sink;

    // Slot ID of the op_code column in input chunks (for ROW_DELTA_MIXED mode).
    // Uses slot-based access instead of positional index to handle column reordering
    // by operators like DictDecodeOperator.
    int32_t _op_code_slot_id;
=======
    // Partitioned table whose rows are shuffled by data file: add() splits each chunk by current-spec partition, since
    // the data sub-sink writes a chunk under the partition of its first row. So does the V2 position-delete sub-sink
    // (split_deletes), but not the V3 deletion-vector one, which groups rows by data file only.
    void set_data_partitioning(std::vector<std::unique_ptr<ColumnEvaluator>> partition_evaluators,
                               std::vector<std::string> transform_exprs, bool split_deletes);

private:
    Status route_rows(const ChunkPtr& chunk);
    Status add_data(const ChunkPtr& chunk);
    // Calls add_partition with the rows of each partition of the chunk
    Status split_by_partition(const ChunkPtr& chunk, const std::function<Status(const ChunkPtr&)>& add_partition);

    std::unique_ptr<ConnectorSink> _delete_sink;
    std::unique_ptr<ConnectorSink> _data_sink;

    SlotId _op_code_slot_id;

    std::vector<std::unique_ptr<ColumnEvaluator>> _data_partition_evaluators;
    std::vector<std::string> _data_transform_exprs;
    bool _split_deletes = false;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))

    // Reused across add() calls to avoid per-chunk heap allocations
    std::vector<uint32_t> _delete_rows;
    std::vector<uint32_t> _data_rows;
};

// A no-op PartitionChunkWriterFactory used by IcebergRowDeltaSink's base class.
// The RowDeltaSink delegates all actual writing to its sub-sinks, so this factory
// is never used to create real writers.
class NopPartitionChunkWriterFactory final : public PartitionChunkWriterFactory {
public:
    ~NopPartitionChunkWriterFactory() override = default;

    Status init() override { return Status::OK(); }

    PartitionChunkWriterPtr create(std::string partition,
                                   std::vector<int8_t> partition_field_null_list) const override {
        return nullptr;
    }
};

} // namespace starrocks::connector
