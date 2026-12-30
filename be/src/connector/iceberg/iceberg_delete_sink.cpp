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

#include "connector/iceberg/iceberg_delete_sink.h"

#include <fmt/format.h>
#include <roaring/roaring64.h>

#include <unordered_map>

#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/column_viewer.h"
#include "column/fixed_length_column.h"
#include "common/config_exec_fwd.h"
#include "common/runtime_profile.h"
#include "connector/common/connector_sink_executor.h"
#include "connector/common/partition_chunk_writer.h"
#include "connector/common/utils.h"
#include "connector/iceberg/iceberg_utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "exprs/expr.h"
#include "formats/column_evaluator.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/parquet/parquet_file_writer.h"
#include "formats/utils.h"
#include "fs/fs_factory.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/memory/roaring_hook.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"

namespace starrocks::connector {

struct IcebergDeleteSink::SourceFileDeletes {
    explicit SourceFileDeletes(std::string_view path)
            : file_path(path), positions(roaring::api::roaring64_bitmap_create()) {}
    ~SourceFileDeletes() { roaring::api::roaring64_bitmap_free(positions); }
    SourceFileDeletes(const SourceFileDeletes&) = delete;
    SourceFileDeletes& operator=(const SourceFileDeletes&) = delete;

    const std::string file_path;
    std::string partition = DEFAULT_PARTITION;
    std::vector<int8_t> partition_field_null_list;
    roaring::api::roaring64_bitmap_t* const positions;
    roaring::api::roaring64_bulk_context_t bulk_context{};
};

// IcebergDeleteSink implementation
IcebergDeleteSink::IcebergDeleteSink(std::vector<std::string> partition_columns,
                                     std::vector<std::string> transform_exprs,
                                     std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                                     std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory,
                                     RuntimeState* state, std::unordered_map<std::string, TExprNode> column_slot_map,
                                     bool count_loaded_rows)
        : PartitionedConnectorChunkSink(std::move(partition_columns), std::move(partition_column_evaluators),
                                        std::move(partition_chunk_writer_factory), state, true),
          _transform_exprs(std::move(transform_exprs)),
          _column_slot_map(std::move(column_slot_map)),
          _count_loaded_rows(count_loaded_rows) {}

IcebergDeleteSink::~IcebergDeleteSink() = default;

Status IcebergDeleteSink::init(formats::AsyncFlushStreamPoller* poller, RuntimeProfile* profile,
                               SinkMemoryManager* sink_mem_mgr) {
    RETURN_IF_ERROR(PartitionedConnectorChunkSink::init(poller, profile, sink_mem_mgr));

    static const char* kSection = "IcebergPositionDelete";
    ADD_COUNTER(_profile, kSection, TUnit::NONE);
    _add_timer = ADD_CHILD_TIMER(_profile, "IcebergPosDeleteAddTime", kSection);
    _bitmap_peak_bytes = ADD_CHILD_COUNTER(_profile, "IcebergPosDeleteBitmapPeakBytes", TUnit::BYTES, kSection);
    _delete_profile.runtime_profile = _profile;
    _delete_profile.write_file_timer = ADD_CHILD_TIMER(_profile, "IcebergPosDeleteWriteTime", kSection);
    _delete_profile.commit_file_timer = ADD_CHILD_TIMER(_profile, "IcebergPosDeleteCommitTime", kSection);
    _delete_profile.write_file_counter =
            ADD_CHILD_COUNTER(_profile, "IcebergPosDeleteWriteFiles", TUnit::UNIT, kSection);
    _delete_profile.write_file_record_counter =
            ADD_CHILD_COUNTER(_profile, "IcebergPosDeleteWriteRows", TUnit::UNIT, kSection);
    _delete_profile.write_file_bytes =
            ADD_CHILD_COUNTER(_profile, "IcebergPosDeleteWriteBytes", TUnit::BYTES, kSection);
    return Status::OK();
}

IcebergDeleteSinkProvider::IcebergDeleteSinkProvider(std::shared_ptr<IcebergDeleteSinkContext> ctx)
        : _ctx(std::move(ctx)) {}

// Callback for handling commit results
void IcebergDeleteSink::callback_on_commit(const CommitResult& result) {
    push_rollback_action(result.file_result.rollback_action);
    if (result.file_result.io_status.ok()) {
        if (_count_loaded_rows) {
            _state->update_num_rows_load_sink(result.file_result.file_statistics.record_count);
        }
        if (_delete_profile.runtime_profile != nullptr) {
            COUNTER_UPDATE(_delete_profile.write_file_counter, 1);
            COUNTER_UPDATE(_delete_profile.write_file_record_counter, result.file_result.file_statistics.record_count);
            COUNTER_UPDATE(_delete_profile.write_file_bytes, result.file_result.file_statistics.file_size);
        }

        TIcebergColumnStats iceberg_column_stats;
        if (result.file_result.file_statistics.column_sizes.has_value()) {
            iceberg_column_stats.__set_column_sizes(result.file_result.file_statistics.column_sizes.value());
        }
        if (result.file_result.file_statistics.value_counts.has_value()) {
            iceberg_column_stats.__set_value_counts(result.file_result.file_statistics.value_counts.value());
        }
        if (result.file_result.file_statistics.null_value_counts.has_value()) {
            iceberg_column_stats.__set_null_value_counts(result.file_result.file_statistics.null_value_counts.value());
        }
        if (result.file_result.file_statistics.lower_bounds.has_value()) {
            iceberg_column_stats.__set_lower_bounds(result.file_result.file_statistics.lower_bounds.value());
        }
        if (result.file_result.file_statistics.upper_bounds.has_value()) {
            iceberg_column_stats.__set_upper_bounds(result.file_result.file_statistics.upper_bounds.value());
        }

        TIcebergDataFile iceberg_delete_file;
        iceberg_delete_file.__set_column_stats(iceberg_column_stats);
        iceberg_delete_file.__set_partition_path(PathUtils::get_parent_path(result.file_result.location));
        iceberg_delete_file.__set_path(result.file_result.location);
        iceberg_delete_file.__set_format(result.file_result.format);
        iceberg_delete_file.__set_record_count(result.file_result.file_statistics.record_count);
        iceberg_delete_file.__set_file_size_in_bytes(result.file_result.file_statistics.file_size);
        iceberg_delete_file.__set_partition_null_fingerprint(result.partition_null_fingerprint);
        iceberg_delete_file.__set_file_content(TIcebergFileContent::POSITION_DELETES);
        iceberg_delete_file.__set_referenced_data_file(result.referenced_data_file);

        TSinkCommitInfo commit_info;
        commit_info.__set_iceberg_data_file(iceberg_delete_file);
        _state->add_sink_commit_info(commit_info);
    }
}

// Adds a chunk of data to the delete sink.
// Records the positions of the rows in the bitmap of their source data file.
//
// Parameters:
//   chunk - Input chunk containing columns: _file (file_path) and _pos (row_position)
//
// Returns Status::OK() on success, or an error if processing fails.
Status IcebergDeleteSink::add(const ChunkPtr& chunk) {
    const size_t num_rows = chunk->num_rows();
    if (num_rows == 0) {
        return Status::OK();
    }
    SCOPED_TIMER(_add_timer);

    // Find file_path column slot_id from the mapping
    auto file_path_it = _column_slot_map.find("_file");
    if (file_path_it == _column_slot_map.end()) {
        return Status::InternalError("Could not find _file column in column_slot_map");
    }
    SlotId file_path_slot_id = file_path_it->second.slot_ref.slot_id;

    auto pos_it = _column_slot_map.find("_pos");
    if (pos_it == _column_slot_map.end()) {
        return Status::InternalError("Could not find _pos column in column_slot_map");
    }
    SlotId pos_slot_id = pos_it->second.slot_ref.slot_id;

    ColumnPtr file_path_column = chunk->get_column_by_slot_id(file_path_slot_id);
    ColumnPtr pos_column = chunk->get_column_by_slot_id(pos_slot_id);
    if (file_path_column == nullptr || pos_column == nullptr) {
        return Status::InternalError(fmt::format("Could not find file_path or pos column in chunk"));
    }

    ColumnViewer<TYPE_VARCHAR> file_paths(file_path_column);
    ColumnViewer<TYPE_BIGINT> positions(pos_column);
    ThreadLocalRoaringAllocatorSetter bitmap_allocator_setter(&_bitmap_allocator);
    // Rows of the same source data file usually come together, so try the one of the previous row first.
    SourceFileDeletes* deletes = nullptr;
    for (size_t i = 0; i < num_rows; ++i) {
        if (file_paths.is_null(i)) {
            return Status::InternalError("file_path is NULL value");
        }
        if (positions.is_null(i)) {
            return Status::InternalError("pos is NULL value");
        }
        const std::string_view file_path(file_paths.value(i));
        if (deletes == nullptr || deletes->file_path != file_path) {
            ASSIGN_OR_RETURN(deletes, _get_or_create_deletes(file_path, chunk.get()));
        }
        roaring::api::roaring64_bitmap_add_bulk(deletes->positions, &deletes->bulk_context, positions.value(i));
    }
    // The bitmaps only grow until finish() writes them out.
    COUNTER_SET(_bitmap_peak_bytes, _bitmap_allocator.memory_usage());
    return Status::OK();
}

StatusOr<IcebergDeleteSink::SourceFileDeletes*> IcebergDeleteSink::_get_or_create_deletes(std::string_view file_path,
                                                                                          Chunk* chunk) {
    auto it = _deletes_by_file.find(file_path);
    if (it == _deletes_by_file.end()) {
        auto deletes = std::make_unique<SourceFileDeletes>(file_path);
        if (!_partition_column_names.empty()) {
            ASSIGN_OR_RETURN(deletes->partition,
                             IcebergUtils::iceberg_make_partition_name(
                                     _partition_column_names, _partition_column_evaluators, _transform_exprs, chunk,
                                     _support_null_partition, deletes->partition_field_null_list));
        }
        const std::string_view key = deletes->file_path;
        it = _deletes_by_file.emplace(key, std::move(deletes)).first;
    }
    return it->second.get();
}

// Starts writing the delete files. They are written in the background, and is_finished() tells when they are done.
Status IcebergDeleteSink::finish() {
    if (_deletes_by_file.empty()) {
        return Status::OK();
    }
    auto* executor = _state->query_execution_services()->runtime->connector_sink_spill_executor;
    _write_token = executor->get_thread_pool()->new_token(ThreadPool::ExecutionMode::SERIAL);
    return _write_token->submit(std::make_shared<CancellableRunnable>(
            [this] {
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_state->instance_mem_tracker());
                if (auto status = _write_all_deletes(); !status.ok()) {
                    _report_write_failure(status);
                }
            },
            [this] { _report_write_failure(Status::Aborted("the write of position delete files was dropped")); }));
}

Status IcebergDeleteSink::_write_all_deletes() {
    // Free each bitmap as soon as it is written.
    for (auto it = _deletes_by_file.begin(); it != _deletes_by_file.end(); it = _deletes_by_file.erase(it)) {
        RETURN_IF_CANCELLED(_state);
        RETURN_IF_ERROR(_write_deletes(*it->second));
    }
    return Status::OK();
}

Status IcebergDeleteSink::_write_deletes(const SourceFileDeletes& deletes) {
    auto writer = _partition_chunk_writer_factory->create(deletes.partition, deletes.partition_field_null_list);
    writer->set_commit_callback([this, &deletes](const CommitResult& r) {
        CommitResult modified_result = r;
        modified_result.set_referenced_data_file(deletes.file_path);
        callback_on_commit(modified_result);
    });
    writer->set_io_poller(_io_poller);
    writer->set_sink_profile(&_delete_profile);
    RETURN_IF_ERROR(writer->init());

    Status status = _write_positions(deletes, writer.get());
    // Close the file even if the write failed. The operator would wait for the stream of an open file forever.
    status.update(writer->finish());
    return status;
}

Status IcebergDeleteSink::_write_positions(const SourceFileDeletes& deletes, PartitionChunkWriter* writer) {
    const SlotId file_path_slot_id = _column_slot_map.at("_file").slot_ref.slot_id;
    const SlotId pos_slot_id = _column_slot_map.at("_pos").slot_ref.slot_id;
    const Slice file_path(deletes.file_path);
    ColumnPtr file_path_column;

    auto* positions = roaring::api::roaring64_iterator_create(deletes.positions);
    DeferOp free_iterator([&] { roaring::api::roaring64_iterator_free(positions); });
    while (roaring::api::roaring64_iterator_has_value(positions)) {
        auto pos_column = Int64Column::create(config::vector_chunk_size);
        const uint64_t num_rows = roaring::api::roaring64_iterator_read(
                positions, reinterpret_cast<uint64_t*>(pos_column->get_data().data()), pos_column->size());
        pos_column->resize(num_rows);
        if (file_path_column == nullptr || file_path_column->size() != num_rows) {
            auto repeated_file_path = BinaryColumn::create();
            repeated_file_path->append_value_multiple_times(&file_path, num_rows);
            file_path_column = std::move(repeated_file_path);
        }

        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(file_path_column, file_path_slot_id);
        chunk->append_column(std::move(pos_column), pos_slot_id);
        RETURN_IF_ERROR(writer->write(chunk));
    }
    return Status::OK();
}

void IcebergDeleteSink::_report_write_failure(const Status& status) {
    LOG(WARNING) << "fail to write position delete files, query_id: " << print_id(_state->query_id())
                 << ", status: " << status;
    set_status(status);
}

// Checks if all delete files are written.
bool IcebergDeleteSink::is_finished() {
    if (_write_token == nullptr) {
        return true;
    }
    if (!_write_token->wait_for(MonoDelta::FromMilliseconds(0)).idle) {
        return false;
    }
    // The operator polls the streams and reads status() before it calls this, so it may have missed the last file or a
    // failure. Stay unfinished once more to let it see them.
    if (!_write_done_seen) {
        _write_done_seen = true;
        return false;
    }
    return true;
}

// Creates an IcebergDeleteSink instance for writing position delete files.
// Validates the context and creates necessary writers for delete file generation.
//
// Parameters:
//   context - The sink context containing configuration (must be IcebergDeleteSinkContext)
//   driver_id - The driver ID for this sink instance
//
// Returns the created sink on success, or an error if creation fails.
StatusOr<std::unique_ptr<ConnectorSink>> IcebergDeleteSinkProvider::create_sink(int32_t driver_id) {
    auto ctx = _ctx;
    if (ctx == nullptr) {
        return Status::InternalError("IcebergDeleteSinkProvider: context is not IcebergDeleteSinkContext");
    }

    auto* runtime_state = ctx->runtime_state;
    DCHECK(runtime_state != nullptr);

    TupleDescriptor* tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(ctx->tuple_desc_id);
    if (tuple_desc == nullptr) {
        return Status::InternalError(fmt::format("Failed to find tuple descriptor with id {}", ctx->tuple_desc_id));
    }
    DCHECK(tuple_desc->slots().size() == ctx->output_exprs.size());

    // Verify we found the required columns
    if (ctx->column_slot_map.find("_file") == ctx->column_slot_map.end()) {
        return Status::InternalError("Could not find _file column in column_slot_map");
    }
    if (ctx->column_slot_map.find("_pos") == ctx->column_slot_map.end()) {
        return Status::InternalError("Could not find _pos column in column_slot_map");
    }

    // Create filesystem
    ASSIGN_OR_RETURN(std::shared_ptr<FileSystem> fs,
                     FileSystemFactory::CreateUniqueFromString(ctx->path, FSOptions(&ctx->cloud_configuration)));

    // For delete files, we only need file_path and row_position columns
    std::vector<std::string> column_names = {"file_path", "pos"};
    // We only need evaluators for the two columns: file_path and pos
    std::vector<std::unique_ptr<ColumnEvaluator>> column_evaluators_vec;
    if (ctx->column_evaluators.size() < 2) {
        return Status::InternalError("Not enough column evaluators, expected at least 2");
    }
    column_evaluators_vec.push_back(ctx->column_evaluators[0]->clone());
    column_evaluators_vec.push_back(ctx->column_evaluators[1]->clone());
    auto column_evaluators =
            std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(std::move(column_evaluators_vec));

    // Create location provider for delete files
    auto location_provider = std::make_shared<connector::LocationProvider>(
            ctx->path, print_id(runtime_state->query_id()), runtime_state->be_number(), driver_id, "parquet",
            ctx->writer_tag);

    std::vector<formats::FileColumnId> file_column_ids(column_names.size());
    // file_path column (index 0)
    file_column_ids[0].field_id = INT32_MAX - 101;
    // pos column (index 1)
    file_column_ids[1].field_id = INT32_MAX - 102;

    // Create Parquet writer factory for delete files
    auto file_writer_factory = std::make_shared<formats::ParquetFileWriterFactory>(
            fs, ctx->compression_type, ctx->options, column_names, column_evaluators, file_column_ids, ctx->executor,
            runtime_state, /*nullable=*/std::vector<bool>{false, false});

    // Configure column-level dictionary encoding for position delete files
    // Disable dictionary encoding for 'pos' column (monotonically increasing, poor dict compression)
    // Keep dictionary encoding for 'file_path' column (high repetition, good dict compression)
    std::unordered_map<std::string, bool> column_dict_config;
    column_dict_config["pos"] = false;
    file_writer_factory->set_column_dictionary_enabled(std::move(column_dict_config));

    auto writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {file_writer_factory, location_provider, ctx->max_file_size, ctx->partition_column_names.empty()}});
    auto partition_chunk_writer_factory = std::make_unique<BufferPartitionChunkWriterFactory>(writer_ctx);

    auto sink = std::make_unique<IcebergDeleteSink>(
            ctx->partition_column_names, ctx->transform_exprs, ColumnEvaluator::clone(ctx->partition_evaluators),
            std::move(partition_chunk_writer_factory), runtime_state, ctx->column_slot_map, ctx->count_loaded_rows);
    return sink;
}

} // namespace starrocks::connector
