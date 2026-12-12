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

#include "connector/iceberg/iceberg_chunk_sink.h"

#include <future>

#include "base/url_coding.h"
#include "common/config_connector_sink_fwd.h"
#include "common/logging.h"
#include "connector/common/utils.h"
#include "connector/iceberg/iceberg_utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "exprs/expr.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/parquet/parquet_file_writer.h"
#include "formats/utils.h"
#include "fs/fs_factory.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"
#include "types/datum.h"

namespace starrocks::connector {

IcebergChunkSink::IcebergChunkSink(std::vector<std::string> partition_columns, std::vector<std::string> transform_exprs,
                                   std::vector<std::unique_ptr<ColumnEvaluator>>&& partition_column_evaluators,
                                   std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory,
                                   RuntimeState* state, bool count_loaded_rows)
        : PartitionedConnectorChunkSink(std::move(partition_columns), std::move(partition_column_evaluators),
                                        std::move(partition_chunk_writer_factory), state, true),
          _transform_exprs(std::move(transform_exprs)),
          _count_loaded_rows(count_loaded_rows) {}

IcebergChunkSinkProvider::IcebergChunkSinkProvider(std::shared_ptr<IcebergChunkSinkContext> ctx)
        : _ctx(std::move(ctx)) {}

void IcebergChunkSink::callback_on_commit(const CommitResult& result) {
    push_rollback_action(result.file_result.rollback_action);
    if (result.file_result.io_status.ok()) {
        if (_count_loaded_rows) {
            _state->update_num_rows_load_sink(result.file_result.file_statistics.record_count);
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

        TIcebergDataFile iceberg_data_file;
        iceberg_data_file.__set_column_stats(iceberg_column_stats);
        iceberg_data_file.__set_partition_path(PathUtils::get_parent_path(result.file_result.location));
        iceberg_data_file.__set_path(result.file_result.location);
        iceberg_data_file.__set_format(result.file_result.format);
        iceberg_data_file.__set_record_count(result.file_result.file_statistics.record_count);
        iceberg_data_file.__set_file_size_in_bytes(result.file_result.file_statistics.file_size);
        iceberg_data_file.__set_partition_null_fingerprint(result.partition_null_fingerprint);

        if (result.file_result.file_statistics.split_offsets.has_value()) {
            iceberg_data_file.__set_split_offsets(result.file_result.file_statistics.split_offsets.value());
        }

        // Per-file encryption material: BE generated the DEK at write time; pass the
        // raw DEK + AAD prefix back so FE can build the Iceberg key_metadata.
        if (!result.file_result.encryption_dek.empty()) {
            iceberg_data_file.__set_file_dek(result.file_result.encryption_dek);
            iceberg_data_file.__set_aad_prefix(result.file_result.encryption_aad_prefix);
        }

        TSinkCommitInfo commit_info;
        commit_info.__set_iceberg_data_file(iceberg_data_file);
        _state->add_sink_commit_info(commit_info);

        COUNTER_UPDATE(_sink_profile->write_file_counter, 1);
        COUNTER_UPDATE(_sink_profile->write_file_record_counter, result.file_result.file_statistics.record_count);
        COUNTER_UPDATE(_sink_profile->write_file_bytes, result.file_result.file_statistics.file_size);
    }
}

StatusOr<std::unique_ptr<ConnectorSink>> IcebergChunkSinkProvider::create_sink(int32_t driver_id) {
    auto ctx = _ctx;
    auto* runtime_state = ctx->runtime_state;
    if (runtime_state == nullptr) {
        return Status::InternalError("IcebergChunkSinkContext requires runtime_state");
    }
    ASSIGN_OR_RETURN(std::shared_ptr<FileSystem> fs,
                     FileSystemFactory::CreateUniqueFromString(ctx->path, FSOptions(&ctx->cloud_conf)));
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnEvaluator::clone(ctx->column_evaluators));
    auto location_provider = std::make_shared<connector::LocationProvider>(
            ctx->path, print_id(runtime_state->query_id()), runtime_state->be_number(), driver_id,
            boost::to_lower_copy(ctx->format), ctx->writer_tag);

    std::vector<std::string>& partition_columns = ctx->partition_column_names;
    std::vector<std::string>& transform_exprs = ctx->transform_exprs;
    auto partition_evaluators = ColumnEvaluator::clone(ctx->partition_evaluators);
    std::shared_ptr<formats::FileWriterFactory> file_writer_factory;
    if (boost::iequals(ctx->format, formats::PARQUET)) {
        auto options = ctx->options;
        // Signal Parquet Modular Encryption to the writer; BE generates the per-file
        // DEK itself (FE supplies only the algorithm and key length).
        if (ctx->encryption_enabled) {
            options["encryption_enabled"] = "true";
            options["encryption_algorithm"] = ctx->encryption_algorithm;
            options["encryption_dek_length"] = std::to_string(ctx->encryption_dek_length);
        }
        auto parquet_factory = std::make_shared<formats::ParquetFileWriterFactory>(
                fs, ctx->compression_type, options, ctx->column_names, column_evaluators, ctx->parquet_field_ids,
                ctx->executor, runtime_state, ctx->nullable);
        if (!ctx->column_dictionary_enabled.empty()) {
            parquet_factory->set_column_dictionary_enabled(ctx->column_dictionary_enabled);
        }
        if (!ctx->column_encoding.empty()) {
            parquet_factory->set_column_encoding(ctx->column_encoding);
        }
        file_writer_factory = std::move(parquet_factory);
    } else {
        file_writer_factory = std::make_shared<formats::UnknownFileWriterFactory>(ctx->format);
    }

    std::unique_ptr<PartitionChunkWriterFactory> partition_chunk_writer_factory;
    if (config::enable_connector_sink_spill) {
        auto* query_execution_services = runtime_state->query_execution_services();
        auto partition_chunk_writer_ctx =
                std::make_shared<SpillPartitionChunkWriterContext>(SpillPartitionChunkWriterContext{
                        {file_writer_factory, location_provider, ctx->max_file_size, partition_columns.empty()},
                        fs,
                        runtime_state,
                        query_execution_services->runtime->connector_sink_spill_executor,
                        ctx->override_tuple_desc != nullptr
                                ? ctx->override_tuple_desc
                                : runtime_state->desc_tbl().get_tuple_descriptor(ctx->tuple_desc_id),
                        column_evaluators,
                        ctx->sort_ordering});
        partition_chunk_writer_factory = std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    } else {
        auto partition_chunk_writer_ctx =
                std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
                        {file_writer_factory, location_provider, ctx->max_file_size, partition_columns.empty()}});
        partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    }

    auto sink = std::make_unique<connector::IcebergChunkSink>(
            partition_columns, transform_exprs, std::move(partition_evaluators),
            std::move(partition_chunk_writer_factory), runtime_state, ctx->count_loaded_rows);
    return sink;
}

Status IcebergChunkSink::add(const ChunkPtr& chunk) {
    std::string partition = DEFAULT_PARTITION;
    bool partitioned = !_partition_column_names.empty();
    std::vector<int8_t> partition_field_null_list;
    if (partitioned) {
        ASSIGN_OR_RETURN(partition, IcebergUtils::iceberg_make_partition_name(
                                            _partition_column_names, _partition_column_evaluators,
                                            dynamic_cast<IcebergChunkSink*>(this)->transform_expr(), chunk.get(),
                                            _support_null_partition, partition_field_null_list));
    }

    RETURN_IF_ERROR(PartitionedConnectorChunkSink::write_partition_chunk(partition, partition_field_null_list, chunk));
    return Status::OK();
}

} // namespace starrocks::connector
