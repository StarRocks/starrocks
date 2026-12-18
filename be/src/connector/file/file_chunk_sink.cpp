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

#include "connector/file/file_chunk_sink.h"

#include <future>

#include "base/uid_util.h"
#include "base/url_coding.h"
#include "common/logging.h"
#include "connector/common/utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "exprs/expr.h"
#include "formats/csv/csv_file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/orc/orc_file_writer.h"
#include "formats/parquet/parquet_file_writer.h"
#include "formats/utils.h"
#include "fs/fs_factory.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"

namespace starrocks::connector {

FileChunkSink::FileChunkSink(std::vector<std::string> partition_columns,
                             std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                             std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory,
                             RuntimeState* state)
        : PartitionedConnectorChunkSink(std::move(partition_columns), std::move(partition_column_evaluators),
                                        std::move(partition_chunk_writer_factory), state, true) {}

FileChunkSinkProvider::FileChunkSinkProvider(std::shared_ptr<FileChunkSinkContext> ctx) : _ctx(std::move(ctx)) {}

void FileChunkSink::callback_on_commit(const CommitResult& result) {
    _rollback_actions.push_back(result.file_result.rollback_action);
    if (result.file_result.io_status.ok()) {
        _state->update_num_rows_load_sink(result.file_result.file_statistics.record_count);
        COUNTER_UPDATE(_sink_profile->write_file_counter, 1);
        COUNTER_UPDATE(_sink_profile->write_file_record_counter, result.file_result.file_statistics.record_count);
        COUNTER_UPDATE(_sink_profile->write_file_bytes, result.file_result.file_statistics.file_size);
    }
}

StatusOr<std::unique_ptr<ConnectorSink>> FileChunkSinkProvider::create_sink(int32_t driver_id) {
    auto ctx = _ctx;
    auto* runtime_state = ctx->runtime_state;
    if (runtime_state == nullptr) {
        return Status::InternalError("FileChunkSinkContext requires runtime_state");
    }
    ASSIGN_OR_RETURN(std::shared_ptr<FileSystem> fs,
                     FileSystemFactory::CreateUniqueFromString(ctx->path, FSOptions(&ctx->cloud_conf)));
    auto column_evaluators = ColumnEvaluator::clone(ctx->column_evaluators);

    auto normalized_format = normalize_format_name(ctx->format);
    ASSIGN_OR_RETURN(std::string file_suffix, build_canonical_file_suffix(normalized_format, ctx->compression_type));

    std::shared_ptr<connector::LocationProvider> location_provider;
    if (ctx->file_name_prefix.empty()) {
        location_provider = std::make_shared<connector::LocationProvider>(
                ctx->path, print_id(runtime_state->query_id()), runtime_state->be_number(), driver_id, file_suffix);
    } else {
        location_provider = std::make_shared<connector::LocationProvider>(
                connector::LocationProvider::with_user_prefix(ctx->path, ctx->file_name_prefix, ctx->write_single_file,
                                                              runtime_state->be_number(), driver_id, file_suffix));
    }

    std::shared_ptr<formats::FileWriterFactory> file_writer_factory;
    if (normalized_format == formats::PARQUET) {
        file_writer_factory = std::make_shared<formats::ParquetFileWriterFactory>(
                fs, ctx->compression_type, ctx->options, ctx->column_names,
                std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(std::move(column_evaluators)),
                std::nullopt, ctx->executor, runtime_state);
    } else if (normalized_format == formats::ORC) {
        file_writer_factory = std::make_shared<formats::ORCFileWriterFactory>(
                fs, ctx->compression_type, ctx->options, ctx->column_names, std::move(column_evaluators), ctx->executor,
                runtime_state);
    } else if (normalized_format == formats::CSV) {
        file_writer_factory = std::make_shared<formats::CSVFileWriterFactory>(
                fs, ctx->compression_type, ctx->options, ctx->column_names, std::move(column_evaluators), ctx->executor,
                runtime_state);
    } else {
        file_writer_factory = std::make_shared<formats::UnknownFileWriterFactory>(ctx->format);
    }
    file_writer_factory->set_overwrite_existing(ctx->allow_overwrite);

    std::vector<std::string> partition_columns;
    std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators;
    for (auto idx : ctx->partition_column_indices) {
        partition_columns.push_back(ctx->column_names[idx]);
        partition_column_evaluators.push_back(ctx->column_evaluators[idx]->clone());
    }

    std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory;
    // Disable the load spill for file sink temperarily
    if (/* config::enable_connector_sink_spill */ false) {
        auto* query_execution_services = runtime_state->query_execution_services();
        auto partition_chunk_writer_ctx =
                std::make_shared<SpillPartitionChunkWriterContext>(SpillPartitionChunkWriterContext{
                        {file_writer_factory, location_provider, ctx->max_file_size, partition_columns.empty()},
                        fs,
                        runtime_state,
                        query_execution_services->runtime->connector_sink_spill_executor,
                        nullptr,
                        nullptr});
        partition_chunk_writer_factory = std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    } else {
        auto partition_chunk_writer_ctx =
                std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
                        {file_writer_factory, location_provider, ctx->max_file_size, partition_columns.empty()}});
        partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    }

    auto sink = std::make_unique<connector::FileChunkSink>(partition_columns, std::move(partition_column_evaluators),
                                                           std::move(partition_chunk_writer_factory), runtime_state);
    return sink;
}

} // namespace starrocks::connector
