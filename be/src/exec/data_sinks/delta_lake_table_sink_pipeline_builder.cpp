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

#include "exec/data_sinks/delta_lake_table_sink_pipeline_builder.h"

#include <algorithm>

#include "connector/delta_lake/delta_lake_chunk_sink.h"
#include "data_sink/external/delta_lake_table_sink.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/pipeline_builder_operators.h"
#include "exec/pipeline/sink/connector_sink_operator.h"
#include "exprs/expr.h"
#include "exprs/expr_factory.h"
#include "formats/column_evaluator.h"
#include "formats/parquet/parquet_file_writer.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"

namespace starrocks {

Status decompose_delta_lake_table_sink_to_pipeline(const DeltaLakeTableSink& sink, pipeline::OpFactories prev_operators,
                                                   const TDataSink& thrift_sink,
                                                   pipeline::PipelineBuilderContext* context) {
    if (!thrift_sink.__isset.delta_lake_table_sink) {
        return Status::InvalidArgument("Missing Delta Lake table sink");
    }
    auto* runtime_state = context->runtime_state();
    auto* fragment_ctx = context->fragment_context();
    auto output_exprs = sink.get_output_expr();
    const auto& t_sink = thrift_sink.delta_lake_table_sink;
    const auto num_data_columns = t_sink.data_column_names.size();
    if (output_exprs.size() != num_data_columns + t_sink.partition_column_names.size()) {
        return Status::InvalidArgument("Delta Lake sink output expressions do not match its columns");
    }
    // Checked here so that a bad plan fails the fragment; the operator factory cannot return an error.
    if (t_sink.location.empty()) {
        return Status::InvalidArgument("Delta Lake sink has no table location");
    }
    // The types come from the plan, so that create_sink() has no evaluator to initialize and no error to return.
    std::map<std::string, TypeDescriptor> stats_column_types;
    for (const auto& name : t_sink.stats_column_names) {
        auto it = std::find(t_sink.data_column_names.begin(), t_sink.data_column_names.end(), name);
        const auto* expr =
                it == t_sink.data_column_names.end() ? nullptr : &output_exprs[it - t_sink.data_column_names.begin()];
        if (expr == nullptr || expr->nodes.empty()) {
            return Status::InvalidArgument("Delta Lake statistics column " + name + " is not a data column");
        }
        stats_column_types.emplace(name, TypeDescriptor::from_thrift(expr->nodes[0].type));
    }
    std::vector<TExpr> data_exprs(output_exprs.begin(), output_exprs.begin() + num_data_columns);
    std::vector<TExpr> partition_exprs(output_exprs.begin() + num_data_columns, output_exprs.end());

    auto sink_ctx = std::make_shared<connector::DeltaLakeChunkSinkContext>();
    sink_ctx->path = t_sink.location;
    sink_ctx->cloud_conf = t_sink.cloud_configuration;
    sink_ctx->data_column_names = t_sink.data_column_names;
    sink_ctx->partition_column_names = t_sink.partition_column_names;
    sink_ctx->stats_column_types = std::move(stats_column_types);
    sink_ctx->data_column_evaluators = ColumnExprEvaluator::from_exprs(data_exprs, runtime_state);
    sink_ctx->partition_column_evaluators = ColumnExprEvaluator::from_exprs(partition_exprs, runtime_state);
    sink_ctx->executor = runtime_state->query_execution_services()->execution->pipeline_sink_io_pool;
    sink_ctx->compression_type = t_sink.compression_type;
    if (t_sink.__isset.target_max_file_size) {
        sink_ctx->max_file_size = t_sink.target_max_file_size;
    }
    if (t_sink.__isset.parquet_page_size_bytes) {
        sink_ctx->options[formats::ParquetWriterOptions::PAGE_SIZE_BYTES] =
                std::to_string(t_sink.parquet_page_size_bytes);
    }
    if (t_sink.__isset.parquet_dict_size_bytes) {
        sink_ctx->options[formats::ParquetWriterOptions::DICT_SIZE_BYTES] =
                std::to_string(t_sink.parquet_dict_size_bytes);
    }
    sink_ctx->runtime_state = runtime_state;

    auto provider = std::make_unique<connector::DeltaLakeChunkSinkProvider>(sink_ctx);
    auto op = std::make_shared<pipeline::ConnectorSinkOperatorFactory>(context->next_operator_id(), std::move(provider),
                                                                       fragment_ctx);
    size_t sink_dop = context->data_sink_dop();
    if (t_sink.partition_column_names.empty()) {
        auto ops = pipeline::builder::maybe_interpolate_local_passthrough_exchange(
                context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                sink_dop, pipeline::LocalExchanger::PassThroughType::SCALE);
        ops.emplace_back(std::move(op));
        context->add_pipeline(ops);
    } else {
        // The local key partition exchange groups rows by partition; DeltaLakeChunkSink::add still checks
        // each chunk, since a mixed one would be recorded under the wrong partition values.
        std::vector<ExprContext*> partition_expr_ctxs;
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(runtime_state->obj_pool(), partition_exprs, &partition_expr_ctxs,
                                                       runtime_state));
        auto ops = pipeline::builder::interpolate_local_key_partition_exchange(
                context, runtime_state, pipeline::Operator::s_pseudo_plan_node_id_for_final_sink, prev_operators,
                partition_expr_ctxs, sink_dop);
        ops.emplace_back(std::move(op));
        context->add_pipeline(ops);
    }
    return Status::OK();
}

} // namespace starrocks
