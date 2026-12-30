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
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "column/chunk.h"
#include "common/status.h"
#include "common/statusor.h"
#include "common/thread/threadpool.h"
#include "connector/common/connector_sink_profile.h"
#include "connector/common/partition_chunk_writer.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "formats/file_writer.h"
#include "runtime/memory/counting_allocator.h"

namespace starrocks {
class PriorityThreadPool;
class RuntimeState;

namespace connector {

// Context for IcebergDeleteSink
// Contains configuration needed to write delete files
struct IcebergDeleteSinkContext : public ConnectorSinkContext {
    std::string path;
    std::vector<std::string> column_names;
    std::vector<std::string> partition_column_names;
    std::vector<std::string> transform_exprs;
    std::vector<std::unique_ptr<ColumnEvaluator>> column_evaluators;
    std::vector<std::unique_ptr<ColumnEvaluator>> partition_evaluators;

    // Compression type for Parquet files
    starrocks::TCompressionType::type compression_type;
    std::map<std::string, std::string> options;

    // Maximum size of delete files before rolling to new file
    int64_t max_file_size = 128L * 1024 * 1024; // 128MB default

    // Tuple descriptor id (contains 2 columns: file_path, pos)
    int tuple_desc_id = -1;

    // Cloud configuration (S3/HDFS credentials)
    starrocks::TCloudConfiguration cloud_configuration;

    // Runtime state supplied by the Exec-side sink composition.
    RuntimeState* runtime_state = nullptr;

    // Thread pool for async IO
    PriorityThreadPool* executor = nullptr;

    // Output expressions from FE (to find column slots)
    std::vector<TExpr> output_exprs;

    // Column name to slot reference mapping (stores slot_ref and type)
    std::unordered_map<std::string, TExprNode> column_slot_map;

    // Optional tag inserted into file name prefix to distinguish writers.
    // Empty by default (standalone DELETE). Set to "delete" for RowDelta composite sinks.
    std::string writer_tag;

    // Whether committed delete rows are added to the loaded-row count. RowDelta composite sinks set it
    // to false because the composite sink counts each statement row once.
    bool count_loaded_rows = true;
};

// IcebergDeleteSinkProvider creates IcebergDeleteSink for writing position delete files
class IcebergDeleteSinkProvider final : public ConnectorSinkProvider {
public:
    explicit IcebergDeleteSinkProvider(std::shared_ptr<IcebergDeleteSinkContext> ctx);
    ~IcebergDeleteSinkProvider() override = default;

    // Create a sink for writing delete files
    StatusOr<std::unique_ptr<ConnectorSink>> create_sink(int32_t driver_id) override;

private:
    std::shared_ptr<IcebergDeleteSinkContext> _ctx;
};

// IcebergDeleteSink writes position delete files for Iceberg Merge-On-Read operations.
//
// It keeps the deleted positions of each source data file in a bitmap and writes them at finish(), one or more delete
// files per source data file. A bitmap returns the positions in the ascending order the Iceberg spec asks for, and takes
// about one bit per row of the source data file at most, so nothing is sorted or spilled.
class IcebergDeleteSink final : public PartitionedConnectorChunkSink {
public:
    IcebergDeleteSink(std::vector<std::string> partition_columns, std::vector<std::string> transform_exprs,
                      std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                      std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory, RuntimeState* state,
                      std::unordered_map<std::string, TExprNode> column_slot_map, bool count_loaded_rows = true);
    ~IcebergDeleteSink() override;

    Status init(formats::AsyncFlushStreamPoller* poller, RuntimeProfile* profile,
                SinkMemoryManager* sink_mem_mgr) override;

    void callback_on_commit(const CommitResult& result) override;

    Status add(const ChunkPtr& chunk) override;

    Status finish() override;

    bool is_finished() override;

private:
    // The positions deleted from one source data file.
    struct SourceFileDeletes;
    using SourceFileDeletesPtr = std::unique_ptr<SourceFileDeletes>;

    StatusOr<SourceFileDeletes*> _get_or_create_deletes(std::string_view file_path, Chunk* chunk);

    // These run in the background after finish().
    Status _write_all_deletes();
    Status _write_deletes(const SourceFileDeletes& deletes);
    Status _write_positions(const SourceFileDeletes& deletes, PartitionChunkWriter* writer);
    void _report_write_failure(const Status& status);

    std::vector<std::string> _transform_exprs;

    // Column name to slot reference mapping (stores slot_ref and type)
    std::unordered_map<std::string, TExprNode> _column_slot_map;

    bool _count_loaded_rows;

    // Counts the bitmaps' allocations.
    CountingAllocatorWithHook _bitmap_allocator;

    // Keying strictly by file path ensures a single referenced data file is never split across partitions within a sink
    // driver even when recomputed row partitions differ. The keys point into the values.
    std::unordered_map<std::string_view, SourceFileDeletesPtr> _deletes_by_file;

    // The counters of the delete files, apart from those of the data files in _sink_profile.
    ConnectorSinkProfile _delete_profile;
    RuntimeProfile::Counter* _add_timer = nullptr;
    RuntimeProfile::Counter* _bitmap_peak_bytes = nullptr;

    bool _write_done_seen = false;
    // Declared last, so that it waits for the running write before anything the write uses is destroyed.
    std::unique_ptr<ThreadPoolToken> _write_token;
};

} // namespace connector
} // namespace starrocks
