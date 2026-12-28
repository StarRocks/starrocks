// Copyright 2021-present StarRocks, Inc. All rights reserved.  //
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

#include "data_sink/external/delta_lake_table_sink.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "connector/delta_lake/delta_lake_chunk_sink.h"
#include "exec/data_sinks/delta_lake_table_sink_pipeline_builder.h"
#include "exec/exec_env.h"
#include "exec/pipeline/empty_set_operator.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/sink/connector_sink_operator.h"
#include "exec/runtime/pipeline.h"
#include "formats/parquet/parquet_file_writer.h"
#include "gen_cpp/DataSinks_types.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/runtime_state.h"

namespace starrocks {

namespace {

connector::DeltaLakeChunkSinkContext* delta_lake_sink_context(pipeline::Pipeline* pipeline) {
    auto* factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pipeline->sink_operator_factory());
    if (factory == nullptr) {
        return nullptr;
    }
    auto* provider = dynamic_cast<connector::DeltaLakeChunkSinkProvider*>(factory->_data_sink_provider.get());
    return provider == nullptr ? nullptr : provider->_ctx.get();
}

TExpr int_literal_expr(int64_t value) {
    TTypeNode type_node;
    type_node.__set_type(TTypeNodeType::SCALAR);
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BIGINT);
    type_node.__set_scalar_type(scalar_type);
    TTypeDesc type_desc;
    type_desc.__set_types({type_node});

    TIntLiteral literal;
    literal.__set_value(value);
    TExprNode node;
    node.__set_node_type(TExprNodeType::INT_LITERAL);
    node.__set_type(type_desc);
    node.__set_num_children(0);
    node.__set_int_literal(literal);
    node.__set_is_nullable(false);

    TExpr expr;
    expr.__set_nodes({node});
    return expr;
}

} // namespace

class DeltaLakeTableSinkTest : public ::testing::Test {
protected:
    void SetUp() override {
        _fragment_context = std::make_shared<pipeline::FragmentContext>();
        _fragment_context->set_runtime_state(std::make_shared<RuntimeState>());
        _runtime_state = _fragment_context->runtime_state();
        auto* exec_env = ExecEnv::GetInstance();
        _runtime_state->set_exec_env(exec_env);
        _runtime_state->set_query_execution_services(&exec_env->query_execution_services());
        _context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);
    }

    Status decompose(const TDeltaLakeTableSink& t_sink, const std::vector<TExpr>& exprs) {
        TDataSink data_sink;
        data_sink.__set_type(TDataSinkType::DELTA_LAKE_TABLE_SINK);
        data_sink.__set_delta_lake_table_sink(t_sink);
        DeltaLakeTableSink sink(&_pool, exprs);
        pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};
        return decompose_delta_lake_table_sink_to_pipeline(sink, prev_operators, data_sink, _context.get());
    }

    ObjectPool _pool;
    std::shared_ptr<pipeline::FragmentContext> _fragment_context;
    std::shared_ptr<pipeline::PipelineBuilderContext> _context;
    RuntimeState* _runtime_state = nullptr;
};

TEST_F(DeltaLakeTableSinkTest, DecomposeRequiresTheThriftSink) {
    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::DELTA_LAKE_TABLE_SINK);
    std::vector<TExpr> exprs;
    DeltaLakeTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};
    auto st = decompose_delta_lake_table_sink_to_pipeline(sink, prev_operators, data_sink, _context.get());
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();
}

TEST_F(DeltaLakeTableSinkTest, DecomposeRejectsExpressionsThatDoNotMatchTheColumns) {
    TDeltaLakeTableSink t_sink;
    t_sink.__set_location("s3://bucket/table");
    t_sink.__set_data_column_names({"c1", "c2"});
    std::vector<TExpr> exprs{int_literal_expr(1)};
    auto st = decompose(t_sink, exprs);
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();
}

TEST_F(DeltaLakeTableSinkTest, DecomposeUnpartitionedFillsTheSinkContext) {
    TDeltaLakeTableSink t_sink;
    t_sink.__set_location("s3://bucket/table");
    t_sink.__set_data_column_names({"c1"});
    t_sink.__set_stats_column_names({"c1"});
    t_sink.__set_compression_type(TCompressionType::ZSTD);
    t_sink.__set_target_max_file_size(1048576);
    t_sink.__set_parquet_page_size_bytes(65536);
    t_sink.__set_parquet_dict_size_bytes(131072);
    std::vector<TExpr> exprs{int_literal_expr(1)};

    ASSERT_OK(decompose(t_sink, exprs));

    auto* pipeline = const_cast<pipeline::Pipeline*>(_context->last_pipeline());
    auto* sink_ctx = delta_lake_sink_context(pipeline);
    ASSERT_NE(sink_ctx, nullptr);
    EXPECT_EQ("s3://bucket/table", sink_ctx->path);
    ASSERT_EQ(1, sink_ctx->data_column_names.size());
    EXPECT_EQ("c1", sink_ctx->data_column_names[0]);
    EXPECT_TRUE(sink_ctx->partition_column_names.empty());
    EXPECT_EQ(1, sink_ctx->data_column_evaluators.size());
    EXPECT_TRUE(sink_ctx->partition_column_evaluators.empty());
    ASSERT_EQ(1, sink_ctx->stats_column_types.size());
    EXPECT_EQ(TYPE_BIGINT, sink_ctx->stats_column_types.at("c1").type);
    EXPECT_EQ(TCompressionType::ZSTD, sink_ctx->compression_type);
    EXPECT_EQ(1048576, sink_ctx->max_file_size);
    EXPECT_EQ("65536", sink_ctx->options.at(formats::ParquetWriterOptions::PAGE_SIZE_BYTES));
    EXPECT_EQ("131072", sink_ctx->options.at(formats::ParquetWriterOptions::DICT_SIZE_BYTES));
}

TEST_F(DeltaLakeTableSinkTest, DecomposeLeavesUnsetParquetOptionsOut) {
    TDeltaLakeTableSink t_sink;
    t_sink.__set_location("s3://bucket/table");
    t_sink.__set_data_column_names({"c1"});
    std::vector<TExpr> exprs{int_literal_expr(1)};

    ASSERT_OK(decompose(t_sink, exprs));

    auto* sink_ctx = delta_lake_sink_context(const_cast<pipeline::Pipeline*>(_context->last_pipeline()));
    ASSERT_NE(sink_ctx, nullptr);
    EXPECT_TRUE(sink_ctx->options.empty());
}

TEST_F(DeltaLakeTableSinkTest, DecomposePartitionedSplitsDataAndPartitionExpressions) {
    TDeltaLakeTableSink t_sink;
    t_sink.__set_location("s3://bucket/table");
    t_sink.__set_data_column_names({"c1"});
    t_sink.__set_partition_column_names({"p1"});
    std::vector<TExpr> exprs{int_literal_expr(1), int_literal_expr(2)};

    ASSERT_OK(decompose(t_sink, exprs));

    auto* sink_ctx = delta_lake_sink_context(const_cast<pipeline::Pipeline*>(_context->last_pipeline()));
    ASSERT_NE(sink_ctx, nullptr);
    EXPECT_EQ(1, sink_ctx->data_column_evaluators.size());
    EXPECT_EQ(1, sink_ctx->partition_column_evaluators.size());
    ASSERT_EQ(1, sink_ctx->partition_column_names.size());
    EXPECT_EQ("p1", sink_ctx->partition_column_names[0]);
}

TEST_F(DeltaLakeTableSinkTest, DecomposeRejectsBadSinkFields) {
    std::vector<TExpr> exprs{int_literal_expr(1)};
    TDeltaLakeTableSink no_location;
    no_location.__set_data_column_names({"c1"});
    auto st = decompose(no_location, exprs);
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();

    TDeltaLakeTableSink unknown_stats_column;
    unknown_stats_column.__set_location("s3://bucket/table");
    unknown_stats_column.__set_data_column_names({"c1"});
    unknown_stats_column.__set_stats_column_names({"c1", "c2"});
    st = decompose(unknown_stats_column, exprs);
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();
}

TEST_F(DeltaLakeTableSinkTest, TheSinkContextCanCreateASink) {
    TDeltaLakeTableSink t_sink;
    t_sink.__set_location("/tmp/delta_lake_table_sink_test");
    t_sink.__set_data_column_names({"c1"});
    t_sink.__set_stats_column_names({"c1"});
    t_sink.__set_compression_type(TCompressionType::NO_COMPRESSION);
    std::vector<TExpr> exprs{int_literal_expr(1)};
    ASSERT_OK(decompose(t_sink, exprs));

    auto* sink_ctx = delta_lake_sink_context(const_cast<pipeline::Pipeline*>(_context->last_pipeline()));
    ASSERT_NE(sink_ctx, nullptr);
    std::shared_ptr<connector::DeltaLakeChunkSinkContext> ctx(sink_ctx, [](auto*) {});
    ASSERT_OK(connector::DeltaLakeChunkSinkProvider(ctx).create_sink(0).status());
}

TEST_F(DeltaLakeTableSinkTest, SinkLifecycle) {
    std::vector<TExpr> exprs;
    DeltaLakeTableSink sink(&_pool, exprs);
    EXPECT_TRUE(sink.get_output_expr().empty());
    ASSERT_OK(sink.prepare(_runtime_state));
    ASSERT_OK(sink.open(_runtime_state));
    EXPECT_NE(nullptr, sink.profile());
    // Rows are written by the pipeline sink operator, not by this legacy entry point.
    EXPECT_OK(sink.send_chunk(_runtime_state, nullptr));
    EXPECT_OK(sink.close(_runtime_state, Status::OK()));
}

TEST_F(DeltaLakeTableSinkTest, FactoryCreatesTheSinkOnlyWhenTheThriftSinkIsSet) {
    TPlanFragmentExecParams params;
    RecordDescriptor record_desc;
    std::vector<TExpr> exprs;
    std::unique_ptr<DataSink> sink;

    TDataSink missing;
    missing.__set_type(TDataSinkType::DELTA_LAKE_TABLE_SINK);
    EXPECT_FALSE(DataSink::create_data_sink(_runtime_state, missing, exprs, params, 0, record_desc, &sink).ok());

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::DELTA_LAKE_TABLE_SINK);
    data_sink.__set_delta_lake_table_sink(TDeltaLakeTableSink());
    ASSERT_OK(DataSink::create_data_sink(_runtime_state, data_sink, exprs, params, 0, record_desc, &sink));
    EXPECT_NE(nullptr, dynamic_cast<DeltaLakeTableSink*>(sink.get()));
}

} // namespace starrocks
