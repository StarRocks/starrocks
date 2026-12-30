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

#include "exec/data_sinks/iceberg_table_sink_pipeline_builder.h"

#include <map>
#include <unordered_map>

#include "common/config_exec_fwd.h"
#include "connector/iceberg/iceberg_chunk_sink.h"
#include "connector/iceberg/iceberg_connector.h"
#include "connector/iceberg/iceberg_row_delta_sink.h"
#include "connector/iceberg/iceberg_utils.h"
#include "data_sink/external/iceberg_table_sink.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/pipeline_builder_operators.h"
#include "exec/pipeline/sink/connector_sink_operator.h"
#include "exprs/expr.h"
#include "exprs/expr_factory.h"
#include "formats/column_evaluator.h"
#include "formats/parquet/parquet_file_writer.h"
#include "formats/reserved_columns.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"
#include "types/logical_type.h"

namespace starrocks {

namespace {

void set_parquet_data_file_size_options(const TIcebergTableSink& sink, std::map<std::string, std::string>* options) {
    if (sink.__isset.parquet_page_size_bytes) {
        (*options)[formats::ParquetWriterOptions::PAGE_SIZE_BYTES] = std::to_string(sink.parquet_page_size_bytes);
    }
    if (sink.__isset.parquet_dict_size_bytes) {
        (*options)[formats::ParquetWriterOptions::DICT_SIZE_BYTES] = std::to_string(sink.parquet_dict_size_bytes);
    }
    if (sink.__isset.parquet_row_group_size_bytes) {
        (*options)[formats::ParquetWriterOptions::ROW_GROUP_SIZE_BYTES] =
                std::to_string(sink.parquet_row_group_size_bytes);
    }
}

void set_parquet_data_file_compression_level(const TIcebergTableSink& sink,
                                             std::map<std::string, std::string>* options) {
    if (sink.__isset.parquet_compression_level) {
        (*options)[formats::ParquetWriterOptions::COMPRESSION_LEVEL] = std::to_string(sink.parquet_compression_level);
    }
}

void set_parquet_data_page_version(const TIcebergTableSink& sink, std::map<std::string, std::string>* options) {
    if (sink.__isset.parquet_data_page_version) {
        (*options)[formats::ParquetWriterOptions::DATA_PAGE_VERSION] = sink.parquet_data_page_version;
    }
}

void set_parquet_page_row_limit(const TIcebergTableSink& sink, std::map<std::string, std::string>* options) {
    if (sink.__isset.parquet_page_row_limit) {
        (*options)[formats::ParquetWriterOptions::PAGE_ROW_LIMIT] = std::to_string(sink.parquet_page_row_limit);
    }
}

std::string parquet_codec_name(TCompressionType::type codec) {
    switch (codec) {
    case TCompressionType::SNAPPY:
        return "snappy";
    case TCompressionType::GZIP:
        return "gzip";
    case TCompressionType::BROTLI:
        return "brotli";
    case TCompressionType::ZSTD:
        return "zstd";
    case TCompressionType::LZ4:
        return "lz4";
    case TCompressionType::NO_COMPRESSION:
        return "uncompressed";
    case TCompressionType::ZLIB:
        return "zlib";
    default:
        return std::to_string(static_cast<int>(codec));
    }
}

void set_parquet_column_compression(const TIcebergTableSink& sink, std::map<std::string, std::string>* options) {
    if (sink.__isset.parquet_column_compression_codec) {
        for (const auto& [column, codec] : sink.parquet_column_compression_codec) {
            (*options)[formats::ParquetWriterOptions::COLUMN_COMPRESSION_CODEC_PREFIX + column] =
                    parquet_codec_name(codec);
        }
    }
    if (sink.__isset.parquet_column_compression_level) {
        for (const auto& [column, level] : sink.parquet_column_compression_level) {
            (*options)[formats::ParquetWriterOptions::COLUMN_COMPRESSION_LEVEL_PREFIX + column] = std::to_string(level);
        }
    }
}

void set_parquet_column_encodings(const TIcebergTableSink& sink, connector::IcebergChunkSinkContext* ctx) {
    if (sink.__isset.parquet_column_dict_encoding_enabled) {
        ctx->column_dictionary_enabled.insert(sink.parquet_column_dict_encoding_enabled.begin(),
                                              sink.parquet_column_dict_encoding_enabled.end());
    }
    if (sink.__isset.parquet_column_encoding) {
        ctx->column_encoding.insert(sink.parquet_column_encoding.begin(), sink.parquet_column_encoding.end());
    }
}

std::unordered_map<std::string, formats::FileColumnId> build_top_level_field_id_map(
        const std::vector<TIcebergSchemaField>& fields) {
    std::unordered_map<std::string, formats::FileColumnId> field_ids_by_name;
    auto field_ids = connector::IcebergUtils::generate_parquet_field_ids(fields);
    field_ids_by_name.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
        field_ids_by_name.emplace(fields[i].name, field_ids[i]);
    }
    return field_ids_by_name;
}

// The Iceberg schema is the only valid source of a written column's requiredness. Slot
// nullability is not: it describes what the feeding expression can produce, and on the
// row-delta path UpdatePlanner derives it from that expression, so the two can disagree
// in either direction. Unset is_optional (older FE) means nullable, so we fail towards
// not enforcing.
std::unordered_map<std::string, bool> build_top_level_nullable_map(const std::vector<TIcebergSchemaField>& fields) {
    std::unordered_map<std::string, bool> nullable_by_name;
    nullable_by_name.reserve(fields.size());
    for (const auto& field : fields) {
        bool nullable = !field.__isset.is_optional || field.is_optional;
        nullable_by_name.emplace(field.name, nullable);
    }
    return nullable_by_name;
}

bool resolve_iceberg_sink_column_nullable(const SlotDescriptor* slot,
                                          const std::unordered_map<std::string, bool>& nullable_by_name) {
    auto it = nullable_by_name.find(std::string(slot->col_name()));
    if (it != nullable_by_name.end()) {
        return it->second;
    }
    // Reserved columns (_row_id, ...) are not Iceberg schema fields.
    return slot->is_nullable();
}

Status append_iceberg_sink_column(const SlotDescriptor* slot,
                                  const std::unordered_map<std::string, formats::FileColumnId>& field_ids_by_name,
                                  std::vector<std::string>* column_names,
                                  std::vector<formats::FileColumnId>* parquet_field_ids) {
    if (slot == nullptr) {
        return Status::InternalError("Iceberg sink columns do not match output expressions");
    }

    const std::string col_name(slot->col_name());
    column_names->emplace_back(col_name);

    auto it = field_ids_by_name.find(col_name);
    if (it != field_ids_by_name.end()) {
        parquet_field_ids->push_back(it->second);
        return Status::OK();
    }

    formats::FileColumnId field_id;
    if (col_name == formats::kIcebergRowIdColumnName) {
        field_id.field_id = formats::kIcebergRowIdColumnId;
    } else if (col_name == formats::kIcebergLastUpdatedSequenceNumberColumnName) {
        field_id.field_id = formats::kIcebergLastUpdatedSequenceNumberColumnId;
    } else {
        return Status::InternalError(
                fmt::format("Iceberg sink field ids do not match output expressions, col_name={}", col_name));
    }

    parquet_field_ids->push_back(field_id);
    return Status::OK();
}

} // namespace

namespace {

class IcebergTableSinkPipelineBuilder {
public:
    explicit IcebergTableSinkPipelineBuilder(const IcebergTableSink& sink) : _sink(sink) {}

    Status decompose_to_pipeline(pipeline::OpFactories prev_operators, const TDataSink& thrift_sink,
                                 pipeline::PipelineBuilderContext* context);

private:
    Status create_delete_sink_context(const TDataSink& thrift_sink, RuntimeState* runtime_state,
                                      pipeline::PipelineBuilderContext* context,
                                      IcebergTableDescriptor* iceberg_table_desc,
                                      std::unique_ptr<connector::ConnectorSinkProvider>& sink_provider,
                                      std::vector<TExpr>& partition_expr);

    Status create_data_sink_context(const TDataSink& thrift_sink, RuntimeState* runtime_state,
                                    pipeline::PipelineBuilderContext* context,
                                    IcebergTableDescriptor* iceberg_table_desc,
                                    std::unique_ptr<connector::ConnectorSinkProvider>& sink_provider,
                                    std::vector<TExpr>& partition_expr);

    Status create_row_delta_sink_context(const TDataSink& thrift_sink, RuntimeState* runtime_state,
                                         pipeline::PipelineBuilderContext* context,
                                         IcebergTableDescriptor* iceberg_table_desc,
                                         std::unique_ptr<connector::ConnectorSinkProvider>& sink_provider,
                                         std::vector<TExpr>& partition_expr);

    const IcebergTableSink& _sink;
};

} // namespace

Status IcebergTableSinkPipelineBuilder::decompose_to_pipeline(pipeline::OpFactories prev_operators,
                                                              const TDataSink& thrift_sink,
                                                              pipeline::PipelineBuilderContext* context) {
    auto* runtime_state = context->runtime_state();
    auto* fragment_ctx = context->fragment_context();
    TableDescriptor* table_desc =
            runtime_state->desc_tbl().get_table_descriptor(thrift_sink.iceberg_table_sink.target_table_id);
    auto* iceberg_table_desc = down_cast<IcebergTableDescriptor*>(table_desc);
    auto& t_iceberg_sink = thrift_sink.iceberg_table_sink;

    std::unique_ptr<connector::ConnectorSinkProvider> sink_provider;
    std::vector<TExpr> partition_expr;
<<<<<<< HEAD
=======
    // Row delta: the FE's file shuffle columns (file key and salt), which key the local exchange. Always set for
    // Iceberg V3; set for V2 only when the FE spreads a partition over several drivers.
    std::vector<TExpr> file_shuffle_exprs;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
    std::vector<std::string> transform_exprs = iceberg_table_desc->get_transform_exprs();

    if (thrift_sink.type == TDataSinkType::ICEBERG_ROW_DELTA_SINK) {
        RETURN_IF_ERROR(create_row_delta_sink_context(thrift_sink, runtime_state, context, iceberg_table_desc,
                                                      sink_provider, partition_expr));
    } else if (thrift_sink.type == TDataSinkType::ICEBERG_DELETE_SINK) {
        RETURN_IF_ERROR(create_delete_sink_context(thrift_sink, runtime_state, context, iceberg_table_desc,
                                                   sink_provider, partition_expr));
    } else {
        RETURN_IF_ERROR(create_data_sink_context(thrift_sink, runtime_state, context, iceberg_table_desc, sink_provider,
                                                 partition_expr));
    }

    auto op = std::make_shared<pipeline::ConnectorSinkOperatorFactory>(context->next_operator_id(),
                                                                       std::move(sink_provider), fragment_ctx);
    size_t sink_dop = context->data_sink_dop();

<<<<<<< HEAD
    if (iceberg_table_desc->is_unpartitioned_table() || t_iceberg_sink.is_static_partition_sink) {
=======
    if (!file_shuffle_exprs.empty()) {
        // All rows of a data file must reach one driver: V3 allows one deletion vector per file, and V2 would write
        // more position-delete files. Shuffle by the FE's file shuffle columns: a partition key would split a file
        // across evolved partitions, a passthrough any file.
        std::vector<ExprContext*> file_shuffle_ctxs;
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(runtime_state->obj_pool(), file_shuffle_exprs,
                                                       &file_shuffle_ctxs, runtime_state));
        for (int i = 0; i < file_shuffle_ctxs.size(); i++) {
            if (file_shuffle_ctxs[i] == nullptr || file_shuffle_ctxs[i]->root() == nullptr) {
                return Status::InternalError(
                        fmt::format("Row delta file shuffle expression at index {} is nullptr", i));
            }
        }
        pipeline::OpFactories ops;
        if (t_iceberg_sink.format_version >= 3) {
            // the rows a MERGE inserts into a partition go with the others of the partition, which keeps one new file
            ops = ::starrocks::pipeline::builder::interpolate_local_forced_shuffle_exchange(
                    context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                    file_shuffle_ctxs, TPartitionType::HASH_PARTITIONED, /*bucket_properties=*/{}, sink_dop);
        } else {
            // the first output column of a row delta is _file
            ExprContext* file_ctx = nullptr;
            RETURN_IF_ERROR(ExprFactory::create_expr_tree(runtime_state->obj_pool(), _sink.get_output_expr()[0],
                                                          &file_ctx, runtime_state));
            ops = ::starrocks::pipeline::builder::interpolate_local_row_delta_file_shuffle_exchange(
                    context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                    file_ctx, file_shuffle_ctxs, sink_dop);
        }
        ops.emplace_back(std::move(op));
        context->add_pipeline(ops);
    } else if (is_dv_delete) {
        // DV keys its local exchange by _file (output_exprs[0]) so a data file is never split
        // across sink drivers (single DV per file), matching the FE _file global shuffle. This
        // holds for both partitioned and unpartitioned tables.
        const auto& output_exprs = _sink.get_output_expr();
        if (output_exprs.empty()) {
            return Status::InternalError("DV delete sink expects at least the _file output expression");
        }
        std::vector<TExpr> file_key_exprs = {output_exprs[0]};
        std::vector<ExprContext*> file_key_ctxs;
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(runtime_state->obj_pool(), file_key_exprs, &file_key_ctxs,
                                                       runtime_state));
        for (int i = 0; i < file_key_ctxs.size(); i++) {
            if (file_key_ctxs[i] == nullptr || file_key_ctxs[i]->root() == nullptr) {
                return Status::InternalError(fmt::format("DV _file exchange expression at index {} is nullptr", i));
            }
        }
        auto ops = ::starrocks::pipeline::builder::interpolate_local_key_partition_exchange(
                context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                file_key_ctxs, sink_dop, /*transform_exprs=*/{});
        ops.emplace_back(std::move(op));
        context->add_pipeline(ops);
    } else if (iceberg_table_desc->is_unpartitioned_table() || t_iceberg_sink.is_static_partition_sink) {
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
        // A V2 delete sink writes one delete file per data file it gets rows of. SCALE feeds the writers in turn, so an
        // UPDATE, DELETE or MERGE would get up to one delete file per data file and writer.
        const auto pass_through_type = thrift_sink.type == TDataSinkType::ICEBERG_TABLE_SINK
                                               ? pipeline::LocalExchanger::PassThroughType::SCALE
                                               : pipeline::LocalExchanger::PassThroughType::SCALE_ONCE;
        auto ops = ::starrocks::pipeline::builder::maybe_interpolate_local_passthrough_exchange(
                context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                sink_dop, pass_through_type);
        ops.emplace_back(std::move(op));
        context->add_pipeline(ops);
    } else {
        std::vector<ExprContext*> partition_expr_ctxs;

        RETURN_IF_ERROR(ExprFactory::create_expr_trees(runtime_state->obj_pool(), partition_expr, &partition_expr_ctxs,
                                                       runtime_state));

        // Validate partition expressions were created successfully
        for (int i = 0; i < partition_expr_ctxs.size(); i++) {
            if (partition_expr_ctxs[i] == nullptr) {
                return Status::InternalError(fmt::format("Partition expression at index {} is nullptr", i));
            }
            if (partition_expr_ctxs[i]->root() == nullptr) {
                return Status::InternalError(fmt::format("Partition expression root at index {} is nullptr", i));
            }
        }

        auto ops = ::starrocks::pipeline::builder::interpolate_local_key_partition_exchange(
                context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                partition_expr_ctxs, sink_dop, transform_exprs);
        ops.emplace_back(std::move(op));
        context->add_pipeline(ops);
    }

    return Status::OK();
}

// Carry the FE's Parquet Modular Encryption signal onto the data sink context. FE sends only the
// algorithm and key length -- BE generates a fresh per-file DEK at write time and returns it at
// commit. A miss here means silently writing plaintext into an encrypted table.
//
// Returns an error when encryption is on but no key length came with it. The length is NOT defaulted:
// choosing one here would write a key weaker than the table's encryption.data-key-length policy and
// commit it with nothing surfaced. Failing at plan build keeps that out of the table entirely, rather
// than surfacing later when the first file is opened.
Status apply_iceberg_encryption_signal(const TIcebergTableSink& t_iceberg_sink,
                                       connector::IcebergChunkSinkContext* ctx) {
    if (!t_iceberg_sink.__isset.parquet_encryption_info) {
        return Status::OK();
    }
    const auto& enc = t_iceberg_sink.parquet_encryption_info;
    ctx->encryption_enabled = true;
    if (enc.__isset.encryption_algorithm && !enc.encryption_algorithm.empty()) {
        ctx->encryption_algorithm = enc.encryption_algorithm;
    }
    if (enc.__isset.dek_length) {
        ctx->encryption_dek_length = enc.dek_length;
    } else {
        return Status::InvalidArgument(
                "Iceberg table encryption is enabled but the FE sent no DEK length. Refusing to choose one: "
                "it could be weaker than the table's encryption.data-key-length policy. This indicates an "
                "FE/BE version mismatch.");
    }
    return Status::OK();
}

// DELETE and UPDATE / MERGE write Parquet position-delete files, which an encrypted table (always format
// version 3) cannot accept: Iceberg requires deletion vectors there. FE refuses those statements at
// planning, so it never sends them an encryption signal. Refuse one if it arrives anyway, rather than
// write plaintext delete files into an encrypted table.
Status refuse_iceberg_encryption_signal_for_position_deletes(const TIcebergTableSink& t_iceberg_sink) {
    if (!t_iceberg_sink.__isset.parquet_encryption_info) {
        return Status::OK();
    }
    return Status::NotSupported(
            "Writing position delete files into an encrypted Iceberg table is not supported. This indicates an "
            "FE/BE version mismatch.");
}

Status IcebergTableSinkPipelineBuilder::create_delete_sink_context(
        const TDataSink& thrift_sink, RuntimeState* runtime_state, pipeline::PipelineBuilderContext* /*context*/,
        IcebergTableDescriptor* iceberg_table_desc, std::unique_ptr<connector::ConnectorSinkProvider>& sink_provider,
        std::vector<TExpr>& partition_expr) {
    auto& t_iceberg_sink = thrift_sink.iceberg_table_sink;

    // Create merge sink context for delete files
    RETURN_IF_ERROR(refuse_iceberg_encryption_signal_for_position_deletes(t_iceberg_sink));
    auto delete_sink_ctx = std::make_shared<connector::IcebergDeleteSinkContext>();
    delete_sink_ctx->path = t_iceberg_sink.data_location;
    delete_sink_ctx->cloud_configuration = t_iceberg_sink.cloud_configuration;
    // Position-delete codec lives in delete_compression_type; fall back to
    // compression_type so old FE planners (rolling upgrade with BE upgraded
    // first) continue to pick up the right codec.
    delete_sink_ctx->compression_type = t_iceberg_sink.__isset.delete_compression_type
                                                ? t_iceberg_sink.delete_compression_type
                                                : t_iceberg_sink.compression_type;
    if (t_iceberg_sink.__isset.target_max_file_size) {
        delete_sink_ctx->max_file_size = t_iceberg_sink.target_max_file_size;
    }
    delete_sink_ctx->tuple_desc_id = t_iceberg_sink.tuple_id;
    auto* query_execution_services = runtime_state->query_execution_services();
    delete_sink_ctx->executor = query_execution_services->execution->pipeline_sink_io_pool;
    delete_sink_ctx->runtime_state = runtime_state;

    // Delete files have columns: file_path and pos (row_position)
    const auto& output_exprs = _sink.get_output_expr();
    delete_sink_ctx->column_evaluators = ColumnExprEvaluator::from_exprs(output_exprs, runtime_state);
    delete_sink_ctx->transform_exprs = iceberg_table_desc->get_transform_exprs();
    delete_sink_ctx->output_exprs = output_exprs;

    // Configure partition columns if table is partitioned
    delete_sink_ctx->partition_column_names = iceberg_table_desc->partition_column_names();

    // Build column name → slot reference map.
    // Used by IcebergDeleteSink::add() to locate _file/_pos columns by slot_id,
    // and by update_partition_expr_slot_refs_by_map() to bind partition expressions.
    TupleDescriptor* tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(t_iceberg_sink.tuple_id);
    if (tuple_desc == nullptr) {
        return Status::InternalError(
                fmt::format("Failed to find tuple descriptor with id {}", t_iceberg_sink.tuple_id));
    }

    const auto& slots = tuple_desc->slots();
    if (slots.size() != output_exprs.size()) {
        return Status::InternalError(fmt::format("Mismatched slot and output expression counts: {} vs {}", slots.size(),
                                                 output_exprs.size()));
    }

    for (size_t i = 0; i < slots.size(); ++i) {
        const auto* slot = slots[i];
        const auto& expr = output_exprs[i];
        for (const auto& node : expr.nodes) {
            if (node.node_type == TExprNodeType::SLOT_REF && node.__isset.slot_ref) {
                delete_sink_ctx->column_slot_map[std::string(slot->col_name())] = node;
                break;
            }
        }
    }

    if (!iceberg_table_desc->is_unpartitioned_table()) {
        partition_expr = iceberg_table_desc->get_partition_exprs();
        const auto& partition_source_column_names = iceberg_table_desc->partition_source_column_names();

        RETURN_IF_ERROR(update_iceberg_partition_expr_slot_refs_by_map(partition_expr, delete_sink_ctx->column_slot_map,
                                                                       partition_source_column_names));
        delete_sink_ctx->partition_evaluators = ColumnExprEvaluator::from_exprs(partition_expr, runtime_state);
    }

    connector::IcebergConnector iceberg_connector;
    ASSIGN_OR_RETURN(auto provider, iceberg_connector.create_sink_provider(
                                            starrocks::connector::ConnectorSinkProviderType::DELETE, delete_sink_ctx));
    sink_provider = std::move(provider);

    return Status::OK();
}

Status IcebergTableSinkPipelineBuilder::create_data_sink_context(
        const TDataSink& thrift_sink, RuntimeState* runtime_state, pipeline::PipelineBuilderContext* /*context*/,
        IcebergTableDescriptor* iceberg_table_desc, std::unique_ptr<connector::ConnectorSinkProvider>& sink_provider,
        std::vector<TExpr>& partition_expr) {
    auto& t_iceberg_sink = thrift_sink.iceberg_table_sink;

    auto data_sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    data_sink_ctx->path = t_iceberg_sink.__isset.data_location && !t_iceberg_sink.data_location.empty()
                                  ? t_iceberg_sink.data_location
                                  : t_iceberg_sink.location + connector::IcebergUtils::DATA_DIRECTORY;
    data_sink_ctx->cloud_conf = t_iceberg_sink.cloud_configuration;
    data_sink_ctx->partition_column_names = iceberg_table_desc->partition_column_names();
    auto* query_execution_services = runtime_state->query_execution_services();
    data_sink_ctx->executor = query_execution_services->execution->pipeline_sink_io_pool;
    data_sink_ctx->format = t_iceberg_sink.file_format; // iceberg sink only supports parquet
    data_sink_ctx->compression_type = t_iceberg_sink.compression_type;
    set_parquet_data_file_size_options(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_data_file_compression_level(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_data_page_version(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_page_row_limit(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_column_compression(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_column_encodings(t_iceberg_sink, data_sink_ctx.get());
    if (t_iceberg_sink.__isset.target_max_file_size) {
        data_sink_ctx->max_file_size = t_iceberg_sink.target_max_file_size;
    }
    RETURN_IF_ERROR(apply_iceberg_encryption_signal(t_iceberg_sink, data_sink_ctx.get()));
    data_sink_ctx->column_evaluators = ColumnExprEvaluator::from_exprs(_sink.get_output_expr(), runtime_state);
    data_sink_ctx->decimal_column_types = t_iceberg_sink.decimal_column_types;

    size_t num_evaluators = data_sink_ctx->column_evaluators.size();
    TupleDescriptor* tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(t_iceberg_sink.tuple_id);
    const auto* slots = tuple_desc != nullptr ? &tuple_desc->slots() : nullptr;
    if (slots == nullptr || slots->size() < num_evaluators) {
        return Status::InternalError("Iceberg sink columns do not match output expressions");
    }

    // Build sink schema from the actual output tuple. TIcebergTable.columns may still contain
    // hidden metadata columns such as _file/_pos that are not written by compaction.
    auto field_ids_by_name = build_top_level_field_id_map(iceberg_table_desc->get_iceberg_schema()->fields);
    auto nullable_by_name = build_top_level_nullable_map(iceberg_table_desc->get_iceberg_schema()->fields);
    data_sink_ctx->column_names.clear();
    data_sink_ctx->parquet_field_ids.clear();
    data_sink_ctx->nullable.clear();
    data_sink_ctx->column_names.reserve(num_evaluators);
    data_sink_ctx->parquet_field_ids.reserve(num_evaluators);
    data_sink_ctx->nullable.reserve(num_evaluators);
    for (size_t i = 0; i < num_evaluators; ++i) {
        RETURN_IF_ERROR(append_iceberg_sink_column((*slots)[i], field_ids_by_name, &data_sink_ctx->column_names,
                                                   &data_sink_ctx->parquet_field_ids));
        data_sink_ctx->nullable.push_back(resolve_iceberg_sink_column_nullable((*slots)[i], nullable_by_name));
    }

    if (data_sink_ctx->column_names.size() != num_evaluators ||
        data_sink_ctx->parquet_field_ids.size() != num_evaluators || data_sink_ctx->nullable.size() != num_evaluators) {
        return Status::InternalError("Iceberg sink schema metadata does not match output expressions");
    }

    data_sink_ctx->transform_exprs = iceberg_table_desc->get_transform_exprs();
    data_sink_ctx->runtime_state = runtime_state;
    data_sink_ctx->tuple_desc_id = t_iceberg_sink.tuple_id;
    auto& sort_order = iceberg_table_desc->sort_order();
    if (!sort_order.sort_key_idxes.empty()) {
        data_sink_ctx->sort_ordering = std::make_shared<connector::SortOrdering>();
        data_sink_ctx->sort_ordering->sort_key_idxes.assign(sort_order.sort_key_idxes.begin(),
                                                            sort_order.sort_key_idxes.end());
        data_sink_ctx->sort_ordering->sort_descs.descs.reserve(sort_order.sort_key_idxes.size());
        for (size_t idx = 0; idx < sort_order.sort_key_idxes.size(); ++idx) {
            bool is_asc = idx < sort_order.is_ascs.size() ? sort_order.is_ascs[idx] : true;
            bool is_null_first = false;
            if (idx < sort_order.is_null_firsts.size()) {
                is_null_first = sort_order.is_null_firsts[idx];
            } else if (is_asc) {
                // If ascending, nulls are first by default
                // If descending, nulls are last by default
                is_null_first = true;
            }
            data_sink_ctx->sort_ordering->sort_descs.descs.emplace_back(is_asc, is_null_first);
        }
    }

    connector::IcebergConnector iceberg_connector;
    ASSIGN_OR_RETURN(auto provider, iceberg_connector.create_sink_provider(
                                            starrocks::connector::ConnectorSinkProviderType::DATA, data_sink_ctx));
    sink_provider = std::move(provider);

    if (iceberg_table_desc->is_unpartitioned_table()) {
        //do nothing
    } else if (t_iceberg_sink.is_static_partition_sink) {
        const auto& source_column_index = iceberg_table_desc->partition_source_index_in_schema();
        const auto& fe_partition_exprs = iceberg_table_desc->get_partition_exprs();
        const auto& output_exprs = _sink.get_output_expr();
        if (!fe_partition_exprs.empty() && fe_partition_exprs.size() != source_column_index.size()) {
            return Status::InternalError(
                    fmt::format("Mismatched partition expression and source index counts: {} vs {}",
                                fe_partition_exprs.size(), source_column_index.size()));
        }
        for (size_t idx = 0; idx < source_column_index.size(); ++idx) {
            int index = source_column_index[idx];
            if (index < 0 || index >= output_exprs.size()) {
                return Status::InternalError(fmt::format("Invalid partition index: {}", index));
            }
            const auto& output_expr = output_exprs[index];
            // Plain identity partitions arrive as empty (older FE) or a bare SLOT_REF, so use output_expr
            // directly (preserving casts on constants). Only splice when FE provides a partition transform.
            bool has_transform = idx < fe_partition_exprs.size() &&
                                 (fe_partition_exprs[idx].nodes.size() > 1 ||
                                  (!fe_partition_exprs[idx].nodes.empty() &&
                                   fe_partition_exprs[idx].nodes[0].node_type != TExprNodeType::SLOT_REF));
            if (has_transform) {
                if (output_expr.nodes.empty()) {
                    return Status::InternalError(fmt::format("Empty output expression at partition index: {}", index));
                }
                TExpr part_expr = fe_partition_exprs[idx];
                auto& nodes = part_expr.nodes;
                for (auto it = nodes.begin(); it != nodes.end(); ++it) {
                    if (it->node_type == TExprNodeType::SLOT_REF) {
                        it = nodes.erase(it);
                        nodes.insert(it, output_expr.nodes.begin(), output_expr.nodes.end());
                        break;
                    }
                }
                partition_expr.push_back(std::move(part_expr));
            } else {
                partition_expr.push_back(output_expr);
            }
        }
        data_sink_ctx->partition_evaluators = ColumnExprEvaluator::from_exprs(partition_expr, runtime_state);
    } else {
        auto source_column_index = iceberg_table_desc->partition_source_index_in_schema();
        partition_expr = iceberg_table_desc->get_partition_exprs();

        //for 3.5 fe -> 4.0 be compact, try to set this.
        if (partition_expr.empty()) {
            auto output_expr = _sink.get_output_expr();
            for (const auto& index : source_column_index) {
                if (index < 0 || index >= _sink.get_output_expr().size()) {
                    return Status::InternalError(fmt::format("Invalid partition index: {}", index));
                }
                partition_expr.push_back(output_expr[index]);
            }
        }

        int idx = 0;
        for (auto& part_expr : partition_expr) {
            int index = source_column_index[idx];
            //check index is valid for output_expr
            if (index < 0 || index >= _sink.get_output_expr().size()) {
                return Status::InternalError(fmt::format("Invalid partition index: {}", index));
            }
            auto slot_ref = _sink.get_output_expr()[index];
            for (auto& node : part_expr.nodes) {
                if (node.node_type == TExprNodeType::SLOT_REF) {
                    node = slot_ref.nodes[0];
                    break;
                }
            }
            idx++;
        }
        data_sink_ctx->partition_evaluators = ColumnExprEvaluator::from_exprs(partition_expr, runtime_state);
    }

    return Status::OK();
}

Status IcebergTableSinkPipelineBuilder::create_row_delta_sink_context(
        const TDataSink& thrift_sink, RuntimeState* runtime_state, pipeline::PipelineBuilderContext* /*context*/,
        IcebergTableDescriptor* iceberg_table_desc, std::unique_ptr<connector::ConnectorSinkProvider>& sink_provider,
        std::vector<TExpr>& partition_expr) {
    auto& t_iceberg_sink = thrift_sink.iceberg_table_sink;

    // Resolve tuple descriptor
    TupleDescriptor* tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(t_iceberg_sink.tuple_id);
    if (tuple_desc == nullptr) {
        return Status::InternalError(
                fmt::format("Failed to find tuple descriptor with id {}", t_iceberg_sink.tuple_id));
    }

    const auto& slots = tuple_desc->slots();
    const auto& output_exprs = _sink.get_output_expr();
    if (slots.size() != output_exprs.size()) {
        return Status::InternalError(fmt::format("Mismatched slot and output expression counts: {} vs {}", slots.size(),
                                                 output_exprs.size()));
    }

    // Determine column layout indices:
<<<<<<< HEAD
    //   ROW_DELTA_UPDATE: [_file, _pos, data_col1, ..., data_colN]
    //   ROW_DELTA_MIXED:  [_file, _pos, data_col1, ..., data_colN, op_code]
    // No partition prefix — partition columns are part of data_cols (full table schema).
=======
    //   ROW_DELTA_UPDATE: [_file, _pos, data_col1, ..., data_colN, shuffle_col1, ..., shuffle_colM]
    //   ROW_DELTA_MIXED:  [_file, _pos, data_col1, ..., data_colN, shuffle_col1, ..., shuffle_colM, op_code]
    // No partition prefix — partition columns are part of data_cols (full table schema). The file shuffle columns
    // (M = row_delta_file_shuffle_column_count) are not written.
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
    const size_t total_slots = slots.size();
    const int32_t data_column_start = 2; // after _file and _pos
    if (!t_iceberg_sink.__isset.write_mode) {
        return Status::InternalError("Iceberg row delta sink requires write_mode");
    }
    const auto write_mode = t_iceberg_sink.write_mode;
    if (write_mode != TIcebergWriteMode::ROW_DELTA_UPDATE && write_mode != TIcebergWriteMode::ROW_DELTA_MIXED) {
        return Status::InternalError(
                fmt::format("Invalid Iceberg row delta write_mode: {}", static_cast<int>(write_mode)));
    }
    const bool has_routing_column = write_mode == TIcebergWriteMode::ROW_DELTA_MIXED;
<<<<<<< HEAD
=======
    // V3 needs a file's rows on one driver, so the FE always sends file shuffle columns. V2 may do without: then the
    // partition-keyed exchange gives the sink one partition per chunk.
    const bool write_dv = t_iceberg_sink.__isset.format_version && t_iceberg_sink.format_version >= 3;
    const int32_t num_file_shuffle_columns = t_iceberg_sink.__isset.row_delta_file_shuffle_column_count
                                                     ? t_iceberg_sink.row_delta_file_shuffle_column_count
                                                     : 0;
    if (num_file_shuffle_columns < 0 || (write_dv && num_file_shuffle_columns == 0)) {
        return Status::InternalError(
                fmt::format("Invalid Iceberg row delta file shuffle column count {}, deletion vectors: {}",
                            num_file_shuffle_columns, write_dv));
    }
    const int32_t data_column_end =
            (has_routing_column ? static_cast<int32_t>(total_slots) - 1 : static_cast<int32_t>(total_slots)) -
            num_file_shuffle_columns;
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))

    const int32_t data_column_end =
            has_routing_column ? static_cast<int32_t>(total_slots) - 1 : static_cast<int32_t>(total_slots);
    if (data_column_end <= data_column_start) {
        return Status::InternalError(
                fmt::format("Iceberg row delta layout has no data columns: total_slots={}, data_column_start={}, "
                            "write_mode={}",
                            total_slots, data_column_start, static_cast<int>(write_mode)));
    }

    // The planner appends op_code to both the sink tuple and the output expressions.
    // The expression's slot ID identifies the column in the input chunk, even
    // when its physical position changes or the sink tuple uses different IDs.
    int32_t op_code_slot_id = -1;
    if (has_routing_column) {
        const auto& op_code_expr = output_exprs.back();
        if (op_code_expr.nodes.empty() || op_code_expr.nodes.front().node_type != TExprNodeType::SLOT_REF) {
            return Status::InternalError("Iceberg row delta op column expression is not a SLOT_REF");
        }
        if (!op_code_expr.nodes.front().__isset.slot_ref) {
            return Status::InternalError("Iceberg row delta op column expression slot_ref is not set");
        }
        const auto* op_code_slot = slots.back();
        if (op_code_slot->type().type != TYPE_TINYINT) {
            return Status::InternalError(fmt::format("Iceberg row delta op column must be TINYINT, actual={}",
                                                     type_to_string(op_code_slot->type().type)));
        }
        const auto& op_code_type = op_code_expr.nodes.front().type.types;
        if (op_code_type.size() != 1 || op_code_type.front().type != TTypeNodeType::SCALAR ||
            !op_code_type.front().__isset.scalar_type ||
            op_code_type.front().scalar_type.type != TPrimitiveType::TINYINT) {
            return Status::InternalError("Iceberg row delta op column expression must be TINYINT");
        }
        op_code_slot_id = op_code_expr.nodes.front().slot_ref.slot_id;
    }

    // --- Create delete sub-context ---
    RETURN_IF_ERROR(refuse_iceberg_encryption_signal_for_position_deletes(t_iceberg_sink));
    auto delete_sink_ctx = std::make_shared<connector::IcebergDeleteSinkContext>();
    delete_sink_ctx->writer_tag = "delete";
    delete_sink_ctx->count_loaded_rows = false;
    delete_sink_ctx->path = t_iceberg_sink.data_location;
    delete_sink_ctx->cloud_configuration = t_iceberg_sink.cloud_configuration;
    // Row-delta sinks carry distinct codecs for data vs delete files; fall back to
    // the data codec when the planner did not populate delete_compression_type.
    delete_sink_ctx->compression_type = t_iceberg_sink.__isset.delete_compression_type
                                                ? t_iceberg_sink.delete_compression_type
                                                : t_iceberg_sink.compression_type;
    if (t_iceberg_sink.__isset.target_max_file_size) {
        delete_sink_ctx->max_file_size = t_iceberg_sink.target_max_file_size;
    }
    delete_sink_ctx->tuple_desc_id = t_iceberg_sink.tuple_id;
    auto* query_execution_services = runtime_state->query_execution_services();
    delete_sink_ctx->executor = query_execution_services->execution->pipeline_sink_io_pool;
    delete_sink_ctx->runtime_state = runtime_state;

    // Pass the full output_exprs list (one per tuple slot) so
    // IcebergDeleteSinkProvider::create_sink()'s strict
    // `tuple_desc->slots().size() == ctx->output_exprs.size()` DCHECK holds in
    // debug builds. The delete sub-sink only consumes evaluators [0]=_file and
    // [1]=_pos at runtime; trailing data-column / op_code evaluators are held
    // but not used.
    delete_sink_ctx->column_evaluators = ColumnExprEvaluator::from_exprs(output_exprs, runtime_state);
    delete_sink_ctx->transform_exprs = iceberg_table_desc->get_transform_exprs();
    delete_sink_ctx->output_exprs = output_exprs;

    // Configure partition columns for delete context
    delete_sink_ctx->partition_column_names = iceberg_table_desc->partition_column_names();

    // Build column name → slot reference map from all columns (except mixed-mode op_code).
    // IcebergDeleteSink::add() uses this to locate _file/_pos by slot_id,
    // and update_partition_expr_slot_refs_by_map() uses it to bind partition exprs.
    // Since we pass the full original chunk to sub-sinks (not sub-chunks),
    // all slot_ids are available at runtime.
    for (int32_t i = 0; i < data_column_end; ++i) {
        const auto* slot = slots[i];
        const auto& expr = output_exprs[i];
        for (const auto& node : expr.nodes) {
            if (node.node_type == TExprNodeType::SLOT_REF && node.__isset.slot_ref) {
                delete_sink_ctx->column_slot_map[std::string(slot->col_name())] = node;
                break;
            }
        }
    }

    // --- Create data sub-context ---
    auto data_sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    data_sink_ctx->writer_tag = "data";
    data_sink_ctx->count_loaded_rows = false;
    data_sink_ctx->path = t_iceberg_sink.__isset.data_location && !t_iceberg_sink.data_location.empty()
                                  ? t_iceberg_sink.data_location
                                  : t_iceberg_sink.location + connector::IcebergUtils::DATA_DIRECTORY;
    data_sink_ctx->cloud_conf = t_iceberg_sink.cloud_configuration;
    data_sink_ctx->partition_column_names = iceberg_table_desc->partition_column_names();
    data_sink_ctx->executor = query_execution_services->execution->pipeline_sink_io_pool;
    data_sink_ctx->format = t_iceberg_sink.file_format;
    data_sink_ctx->compression_type = t_iceberg_sink.compression_type;
    set_parquet_data_file_size_options(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_data_file_compression_level(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_data_page_version(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_page_row_limit(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_column_compression(t_iceberg_sink, &data_sink_ctx->options);
    set_parquet_column_encodings(t_iceberg_sink, data_sink_ctx.get());
    if (t_iceberg_sink.__isset.target_max_file_size) {
        data_sink_ctx->max_file_size = t_iceberg_sink.target_max_file_size;
    }

    // Data output_exprs: data columns only; mixed-mode op_code is private to the
    // composite row-delta sink and must not be written into data files.
    std::vector<TExpr> data_output_exprs(output_exprs.begin() + data_column_start,
                                         output_exprs.begin() + data_column_end);
    data_sink_ctx->column_evaluators = ColumnExprEvaluator::from_exprs(data_output_exprs, runtime_state);
    data_sink_ctx->decimal_column_types = t_iceberg_sink.decimal_column_types;

    size_t num_data_evaluators = data_sink_ctx->column_evaluators.size();

    // Build sink schema from data columns
    auto field_ids_by_name = build_top_level_field_id_map(iceberg_table_desc->get_iceberg_schema()->fields);
    auto nullable_by_name = build_top_level_nullable_map(iceberg_table_desc->get_iceberg_schema()->fields);
    data_sink_ctx->column_names.clear();
    data_sink_ctx->parquet_field_ids.clear();
    data_sink_ctx->nullable.clear();
    data_sink_ctx->column_names.reserve(num_data_evaluators);
    data_sink_ctx->parquet_field_ids.reserve(num_data_evaluators);
    data_sink_ctx->nullable.reserve(num_data_evaluators);
    for (size_t i = 0; i < num_data_evaluators; ++i) {
        RETURN_IF_ERROR(append_iceberg_sink_column(slots[data_column_start + i], field_ids_by_name,
                                                   &data_sink_ctx->column_names, &data_sink_ctx->parquet_field_ids));
        data_sink_ctx->nullable.push_back(
                resolve_iceberg_sink_column_nullable(slots[data_column_start + i], nullable_by_name));
    }

    if (data_sink_ctx->column_names.size() != num_data_evaluators ||
        data_sink_ctx->parquet_field_ids.size() != num_data_evaluators ||
        data_sink_ctx->nullable.size() != num_data_evaluators) {
        return Status::InternalError("Iceberg row delta sink schema metadata does not match output expressions");
    }

    data_sink_ctx->transform_exprs = iceberg_table_desc->get_transform_exprs();
    data_sink_ctx->runtime_state = runtime_state;

    // Create a data-only tuple descriptor for the data sub-sink.
    // The full row-delta tuple includes _file, _pos, data_cols and optionally op_code,
    // but the data writer only has evaluators for data_cols. SpillPartitionChunkWriter
    // sizes merged chunks from tuple_desc->slots().size(), so the full tuple causes
    // out-of-bounds.
    {
        TSlotDescriptorBuilder slot_builder;
        TTupleDescriptorBuilder tuple_builder;
        for (size_t i = 0; i < num_data_evaluators; ++i) {
            const auto* slot = slots[data_column_start + i];
            // Pass the full TypeDescriptor (not just slot->type().type) so complex types
            // (ARRAY/MAP/STRUCT) keep their children and scalar types keep len/precision/scale.
            // A childless ARRAY/MAP descriptor crashes TypeDescriptor::to_thrift() on children[0].
            tuple_builder.add_slot(slot_builder.type(slot->type())
                                           .nullable(slot->is_nullable())
                                           .is_materialized(true)
                                           .column_name(std::string(slot->col_name()))
                                           .build());
        }
        TDescriptorTableBuilder desc_tbl_builder;
        tuple_builder.build(&desc_tbl_builder);
        TDescriptorTable t_desc_tbl = desc_tbl_builder.desc_tbl();
        DescriptorTbl* data_desc_tbl = nullptr;
        RETURN_IF_ERROR(DescriptorTbl::create(runtime_state, runtime_state->obj_pool(), t_desc_tbl, &data_desc_tbl,
                                              config::vector_chunk_size));
        data_sink_ctx->override_tuple_desc = data_desc_tbl->get_tuple_descriptor(0);
        DCHECK(data_sink_ctx->override_tuple_desc != nullptr);
    }
    data_sink_ctx->tuple_desc_id = t_iceberg_sink.tuple_id;

    // Sort ordering for data files
    auto& sort_order = iceberg_table_desc->sort_order();
    if (!sort_order.sort_key_idxes.empty()) {
        data_sink_ctx->sort_ordering = std::make_shared<connector::SortOrdering>();
        data_sink_ctx->sort_ordering->sort_key_idxes.assign(sort_order.sort_key_idxes.begin(),
                                                            sort_order.sort_key_idxes.end());
        data_sink_ctx->sort_ordering->sort_descs.descs.reserve(sort_order.sort_key_idxes.size());
        for (size_t idx = 0; idx < sort_order.sort_key_idxes.size(); ++idx) {
            bool is_asc = idx < sort_order.is_ascs.size() ? sort_order.is_ascs[idx] : true;
            bool is_null_first = false;
            if (idx < sort_order.is_null_firsts.size()) {
                is_null_first = sort_order.is_null_firsts[idx];
            } else if (is_asc) {
                is_null_first = true;
            }
            data_sink_ctx->sort_ordering->sort_descs.descs.emplace_back(is_asc, is_null_first);
        }
    }

    // --- Set up partition expressions for both contexts ---
    if (!iceberg_table_desc->is_unpartitioned_table()) {
        partition_expr = iceberg_table_desc->get_partition_exprs();
        const auto& partition_source_column_names = iceberg_table_desc->partition_source_column_names();

        // Update partition expressions using column slot map (same approach as delete sink)
        RETURN_IF_ERROR(update_iceberg_partition_expr_slot_refs_by_map(partition_expr, delete_sink_ctx->column_slot_map,
                                                                       partition_source_column_names));
        delete_sink_ctx->partition_evaluators = ColumnExprEvaluator::from_exprs(partition_expr, runtime_state);
        data_sink_ctx->partition_evaluators = ColumnExprEvaluator::from_exprs(partition_expr, runtime_state);
    }

    // --- Assemble IcebergRowDeltaSinkContext ---
    auto row_delta_ctx = std::make_shared<connector::IcebergRowDeltaSinkContext>();
    row_delta_ctx->delete_sink_ctx = delete_sink_ctx;
    row_delta_ctx->data_sink_ctx = data_sink_ctx;
    row_delta_ctx->op_code_slot_id = op_code_slot_id;
    row_delta_ctx->shuffled_by_file = num_file_shuffle_columns > 0;

    connector::IcebergConnector iceberg_connector;
    ASSIGN_OR_RETURN(auto provider, iceberg_connector.create_sink_provider(
                                            starrocks::connector::ConnectorSinkProviderType::ROW_DELTA, row_delta_ctx));
    sink_provider = std::move(provider);

    return Status::OK();
}

// Updates partition expression slot references using the column slot map.
// For each partition expression, replaces the slot reference node with the correct
// slot reference from the column_slot_map based on the partition source column name.
//
// Parameters:
//   partition_expr - The partition expressions to update (modified in-place)
//   column_slot_map - Mapping from column name to slot reference node
//   partition_source_column_names - Names of source columns for partitioning
//
// Returns Status::OK() on success, or an error if a required slot reference is missing.
Status update_iceberg_partition_expr_slot_refs_by_map(std::vector<TExpr>& partition_expr,
                                                      const std::unordered_map<std::string, TExprNode>& column_slot_map,
                                                      const std::vector<std::string>& partition_source_column_names) {
    // Validate input sizes match
    if (partition_expr.size() != partition_source_column_names.size()) {
        return Status::InternalError(fmt::format("Mismatched partition expression and column name counts: {} vs {}",
                                                 partition_expr.size(), partition_source_column_names.size()));
    }

    // Update each partition expression's slot reference
    for (size_t i = 0; i < partition_expr.size(); ++i) {
        const std::string& source_col_name = partition_source_column_names[i];

        // Find the slot reference for this source column
        auto it = column_slot_map.find(source_col_name);
        if (it == column_slot_map.end()) {
            return Status::InternalError(
                    fmt::format("Could not find slot reference for partition column: {}", source_col_name));
        }

        const TExprNode& slot_info = it->second;
        bool slot_ref_updated = false;

        // Update the slot reference in the partition expression
        for (auto& node : partition_expr[i].nodes) {
            if (node.node_type == TExprNodeType::SLOT_REF && node.__isset.slot_ref) {
                node = slot_info;
                slot_ref_updated = true;
                break;
            }
        }

        if (!slot_ref_updated) {
            return Status::InternalError(
                    fmt::format("No slot reference found in partition expression for column: {}", source_col_name));
        }
    }

    return Status::OK();
}

Status decompose_iceberg_table_sink_to_pipeline(const IcebergTableSink& sink, pipeline::OpFactories prev_operators,
                                                const TDataSink& thrift_sink,
                                                pipeline::PipelineBuilderContext* context) {
    return IcebergTableSinkPipelineBuilder(sink).decompose_to_pipeline(std::move(prev_operators), thrift_sink, context);
}

} // namespace starrocks
