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

#include "data_sink/external/iceberg_table_sink.h"

#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <future>
#include <map>
#include <optional>
#include <thread>

#include "base/testutil/assert.h"
#include "column/column_viewer.h"
#include "common/config_exec_fwd.h"
#include "connector/iceberg/iceberg_chunk_sink.h"
<<<<<<< HEAD
=======
#include "connector/iceberg/iceberg_delete_sink.h"
#include "connector/iceberg/iceberg_dv_sink.h"
>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
#include "connector/iceberg/iceberg_row_delta_sink.h"
#include "connector_primitive/sink_memory_manager.h"
#include "exec/data_sinks/iceberg_table_sink_pipeline_builder.h"
#include "exec/exec_env.h"
#include "exec/pipeline/empty_set_operator.h"
#include "exec/pipeline/exchange/local_exchange.h"
#include "exec/pipeline/exchange/local_exchange_sink_operator.h"
#include "exec/pipeline/exchange/row_delta_file_shuffle_exchanger.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/sink/connector_sink_operator.h"
#include "exec/runtime/pipeline.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/utils.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors_ext.h"
#include "types/type_descriptor.h"

namespace starrocks {

class IcebergTableSinkTest : public ::testing::Test {
protected:
    void SetUp() override {
        _fragment_context = std::make_shared<pipeline::FragmentContext>();
        _fragment_context->set_runtime_state(std::make_shared<RuntimeState>());
        _runtime_state = _fragment_context->runtime_state();
        auto* exec_env = ExecEnv::GetInstance();
        _runtime_state->set_exec_env(exec_env);
        _runtime_state->set_query_execution_services(&exec_env->query_execution_services());
    }

    void TearDown() override {}

    ObjectPool _pool;
    std::shared_ptr<pipeline::FragmentContext> _fragment_context;
    RuntimeState* _runtime_state;
};

namespace {

connector::IcebergChunkSinkContext* get_iceberg_chunk_sink_context(
        pipeline::ConnectorSinkOperatorFactory* connector_sink_factory) {
    auto* provider =
            dynamic_cast<connector::IcebergChunkSinkProvider*>(connector_sink_factory->_data_sink_provider.get());
    return provider == nullptr ? nullptr : provider->_ctx.get();
}

connector::IcebergRowDeltaSinkProvider* get_iceberg_row_delta_sink_provider(
        pipeline::ConnectorSinkOperatorFactory* connector_sink_factory) {
    return dynamic_cast<connector::IcebergRowDeltaSinkProvider*>(connector_sink_factory->_data_sink_provider.get());
}

} // namespace

TEST_F(IcebergTableSinkTest, decompose_to_pipeline) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;

    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});

    TSortOrder sort_order;
    sort_order.__set_sort_key_idxes({0});
    sort_order.__set_is_ascs({true});
    sort_order.__set_is_null_firsts({true});
    t_iceberg_table.__set_sort_order(sort_order);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_parquet_page_size_bytes(65536);
    iceberg_table_sink.__set_parquet_dict_size_bytes(131072);
    iceberg_table_sink.__set_parquet_row_group_size_bytes(1048576);
    iceberg_table_sink.__set_parquet_compression_level(9);
    iceberg_table_sink.__set_parquet_data_page_version("v2");
    iceberg_table_sink.__set_parquet_page_row_limit(1000);
    iceberg_table_sink.__set_parquet_column_compression_codec({{"c1", TCompressionType::SNAPPY},
                                                               {"c2", TCompressionType::ZSTD},
                                                               {"c3", TCompressionType::GZIP},
                                                               {"c4", TCompressionType::NO_COMPRESSION},
                                                               {"c5", TCompressionType::BROTLI},
                                                               {"c6", TCompressionType::LZ4},
                                                               {"c7", TCompressionType::ZLIB}});
    iceberg_table_sink.__set_parquet_column_compression_level({{"c1", 1}});
    iceberg_table_sink.__set_parquet_column_dict_encoding_enabled({{"c1", false}});
    iceberg_table_sink.__set_parquet_column_encoding({{"c1", "DELTA_BINARY_PACKED"}});
    data_sink.iceberg_table_sink = iceberg_table_sink;

    std::vector<starrocks::TExpr> exprs = {};
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);
    EXPECT_EQ(sink_ctx->options.at("write.parquet.page-size-bytes"), "65536");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.dict-size-bytes"), "131072");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.row-group-size-bytes"), "1048576");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-level"), "9");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.page-version"), "v2");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.page-row-limit"), "1000");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c1"), "snappy");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c2"), "zstd");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c3"), "gzip");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c4"), "uncompressed");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c5"), "brotli");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c6"), "lz4");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-codec.column.c7"), "zlib");
    EXPECT_EQ(sink_ctx->options.at("write.parquet.compression-level.column.c1"), "1");
    ASSERT_EQ(sink_ctx->column_dictionary_enabled.size(), 1);
    EXPECT_FALSE(sink_ctx->column_dictionary_enabled.at("c1"));
    ASSERT_EQ(sink_ctx->column_encoding.size(), 1);
    EXPECT_EQ(sink_ctx->column_encoding.at("c1"), "DELTA_BINARY_PACKED");
    EXPECT_EQ(sink_ctx->sort_ordering->sort_key_idxes.size(), 1);
    EXPECT_EQ(sink_ctx->sort_ordering->sort_descs.descs.size(), 1);
}

// Test case for verifying the path construction logic in IcebergTableSink
TEST_F(IcebergTableSinkTest, path_construction_logic) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    // Test case 1: data_location is set and not empty, should use data_location
    {
        TDataSink data_sink;
        TIcebergTableSink iceberg_table_sink;
        iceberg_table_sink.__set_location("s3://bucket/table-location");
        iceberg_table_sink.__set_data_location("s3://bucket/data-location");
        data_sink.__set_iceberg_table_sink(iceberg_table_sink);

        std::vector<starrocks::TExpr> exprs = {};
        IcebergTableSink sink(&_pool, exprs);
        pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

        EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

        pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
        pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
        auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
        auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
        ASSERT_NE(sink_ctx, nullptr);

        // Should use data_location when it's set and not empty
        EXPECT_EQ(sink_ctx->path, "s3://bucket/data-location");
    }

    // Test case 2: data_location is not set, should use location + "/data"
    {
        TDataSink data_sink;
        TIcebergTableSink iceberg_table_sink;
        iceberg_table_sink.__set_location("s3://bucket/table-location");
        // data_location is not set
        data_sink.__set_iceberg_table_sink(iceberg_table_sink);

        std::vector<starrocks::TExpr> exprs = {};
        IcebergTableSink sink(&_pool, exprs);
        pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(2, 2)};

        EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

        pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
        pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
        auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
        auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
        ASSERT_NE(sink_ctx, nullptr);

        // Should use location + "/data" when data_location is not set
        EXPECT_EQ(sink_ctx->path, "s3://bucket/table-location/data");
    }

    // Test case 3: data_location is set but empty, should use location + "/data"
    {
        TDataSink data_sink;
        TIcebergTableSink iceberg_table_sink;
        iceberg_table_sink.__set_location("s3://bucket/table-location");
        iceberg_table_sink.__set_data_location(""); // Empty data_location
        data_sink.__set_iceberg_table_sink(iceberg_table_sink);

        std::vector<starrocks::TExpr> exprs = {};
        IcebergTableSink sink(&_pool, exprs);
        pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(3, 3)};

        EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

        pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
        pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
        auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
        auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
        ASSERT_NE(sink_ctx, nullptr);

        // Should use location + "/data" when data_location is empty
        EXPECT_EQ(sink_ctx->path, "s3://bucket/table-location/data");
    }
}

// Test update_partition_expr_slot_refs_by_map function
TEST_F(IcebergTableSinkTest, update_partition_expr_slot_refs_by_map) {
    std::vector<TExpr> partition_expr;
    std::vector<std::string> partition_source_column_names;
    std::unordered_map<std::string, TExprNode> column_slot_map;

    // Setup: Create a partition expression for column "dt"
    TExpr partition_dt_expr;
    TExprNode slot_ref_node;
    slot_ref_node.node_type = TExprNodeType::SLOT_REF;
    slot_ref_node.__isset.slot_ref = true;
    slot_ref_node.slot_ref.slot_id = 999; // Wrong slot id initially
    partition_dt_expr.nodes.push_back(slot_ref_node);
    partition_expr.push_back(partition_dt_expr);
    partition_source_column_names.push_back("dt");

    // Setup column slot map with correct slot reference for "dt"
    TExprNode correct_dt_node;
    correct_dt_node.node_type = TExprNodeType::SLOT_REF;
    correct_dt_node.__isset.slot_ref = true;
    correct_dt_node.slot_ref.slot_id = 5;
    correct_dt_node.slot_ref.tuple_id = 0;
    column_slot_map["dt"] = correct_dt_node;

    // Create sink instance (need a valid TExpr vector for constructor)
    std::vector<TExpr> output_exprs;
    IcebergTableSink sink(&_pool, output_exprs);

    // Execute the function
    ASSERT_OK(update_iceberg_partition_expr_slot_refs_by_map(partition_expr, column_slot_map,
                                                             partition_source_column_names));

    // Verify the partition expression was updated with correct slot reference
    ASSERT_EQ(partition_expr.size(), 1);
    ASSERT_EQ(partition_expr[0].nodes.size(), 1);
    EXPECT_EQ(partition_expr[0].nodes[0].slot_ref.slot_id, 5);
    EXPECT_EQ(partition_expr[0].nodes[0].slot_ref.tuple_id, 0);
}

// Test update_partition_expr_slot_refs_by_map with mismatched sizes
TEST_F(IcebergTableSinkTest, update_partition_expr_slot_refs_by_map_mismatched_sizes) {
    std::vector<TExpr> partition_expr;
    std::vector<std::string> partition_source_column_names;
    std::unordered_map<std::string, TExprNode> column_slot_map;

    // Create 2 partition expressions
    TExpr expr1, expr2;
    partition_expr.push_back(expr1);
    partition_expr.push_back(expr2);

    // But only 1 column name
    partition_source_column_names.push_back("dt");

    // Create sink instance
    std::vector<TExpr> output_exprs;
    IcebergTableSink sink(&_pool, output_exprs);

    // Should return error for mismatched sizes
    auto st = update_iceberg_partition_expr_slot_refs_by_map(partition_expr, column_slot_map,
                                                             partition_source_column_names);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.message().find("Mismatched partition expression and column name counts") != std::string::npos);
}

// Test update_partition_expr_slot_refs_by_map with missing column slot
TEST_F(IcebergTableSinkTest, update_partition_expr_slot_refs_by_map_missing_slot) {
    std::vector<TExpr> partition_expr;
    std::vector<std::string> partition_source_column_names;
    std::unordered_map<std::string, TExprNode> column_slot_map;

    // Setup: Create partition expression for column "dt"
    TExpr partition_dt_expr;
    partition_expr.push_back(partition_dt_expr);
    partition_source_column_names.push_back("dt");

    // Don't add "dt" to column_slot_map (missing slot reference)

    // Create sink instance
    std::vector<TExpr> output_exprs;
    IcebergTableSink sink(&_pool, output_exprs);

    // Should return error for missing slot reference
    auto st = update_iceberg_partition_expr_slot_refs_by_map(partition_expr, column_slot_map,
                                                             partition_source_column_names);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.message().find("Could not find slot reference for partition column: dt") != std::string::npos);
}

// Test decompose_to_pipeline with ICEBERG_DELETE_SINK type
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_delete_sink) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                         .column_name("file_path")
                         .column_pos(0)
                         .nullable(true)
                         .build();
    auto slot2 =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("pos").column_pos(1).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.add_slot(slot2);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn t_column1, t_column2;
    t_column1.__set_column_name("file_path");
    t_column2.__set_column_name("pos");
    t_iceberg_table.__set_columns({t_column1, t_column2});

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_DELETE_SINK); // Set to delete sink type
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_target_table_id(0);
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_data_location("s3://bucket/table/data/");
    data_sink.iceberg_table_sink = iceberg_table_sink;

    std::vector<TExpr> exprs;
    // Add 2 expressions to match the slots
    TExpr expr1, expr2;
    exprs.push_back(expr1);
    exprs.push_back(expr2);
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));
}

// Test that row lineage columns are appended to column_names and parquet_field_ids
// when output expressions have more columns than the table descriptor (compaction mode)
TEST_F(IcebergTableSinkTest, row_lineage_columns_extended_during_compaction) {
    // Create tuple descriptor with 3 slots: c1 (user col) + _row_id + _last_updated_sequence_number
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    auto slot2 = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                         .column_name("_row_id")
                         .column_pos(1)
                         .nullable(true)
                         .build();
    auto slot3 = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                         .column_name("_last_updated_sequence_number")
                         .column_pos(2)
                         .nullable(true)
                         .build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.add_slot(slot2);
    tuple_desc_builder.add_slot(slot3);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    // Table descriptor only has 1 column (c1) - simulates that toThrift() only sends user columns
    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});

    // Iceberg schema also only has 1 field (c1)
    TIcebergSchemaField schema_field;
    schema_field.__set_field_id(1);
    schema_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({schema_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("s3://bucket/table-location");
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    // 3 output expressions (c1 + _row_id + _last_updated_sequence_number)
    std::vector<TExpr> exprs;
    TExpr expr1, expr2, expr3;
    exprs.push_back(expr1);
    exprs.push_back(expr2);
    exprs.push_back(expr3);
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);

    // Verify column_names was extended with row lineage columns
    ASSERT_EQ(sink_ctx->column_names.size(), 3);
    EXPECT_EQ(sink_ctx->column_names[0], "c1");
    EXPECT_EQ(sink_ctx->column_names[1], "_row_id");
    EXPECT_EQ(sink_ctx->column_names[2], "_last_updated_sequence_number");

    // Verify parquet_field_ids was extended with correct Iceberg reserved field IDs
    ASSERT_EQ(sink_ctx->parquet_field_ids.size(), 3);
    EXPECT_EQ(sink_ctx->parquet_field_ids[0].field_id, 1);          // c1's field_id
    EXPECT_EQ(sink_ctx->parquet_field_ids[1].field_id, 2147483540); // _row_id reserved field ID
    EXPECT_EQ(sink_ctx->parquet_field_ids[2].field_id, 2147483539); // _last_updated_sequence_number reserved field ID
}

// Without this the target column's nullability never reaches the file writer, and a NOT NULL
// Iceberg field gets written as an OPTIONAL parquet column.
TEST_F(IcebergTableSinkTest, nullable_flags_follow_schema) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    auto slot2 =
            slot_desc_builder.type(LogicalType::TYPE_VARCHAR).column_name("c2").column_pos(1).nullable(false).build();
    auto slot3 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c3").column_pos(2).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.add_slot(slot2);
    tuple_desc_builder.add_slot(slot3);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn c1, c2, c3;
    c1.__set_column_name("c1");
    c2.__set_column_name("c2");
    c3.__set_column_name("c3");
    t_iceberg_table.__set_columns({c1, c2, c3});

    TIcebergSchema iceberg_schema;
    TIcebergSchemaField f1, f2, f3;
    f1.__set_field_id(1);
    f1.__set_name("c1");
    f1.__set_is_optional(true);
    f2.__set_field_id(2);
    f2.__set_name("c2");
    f2.__set_is_optional(false);
    f3.__set_field_id(3);
    f3.__set_name("c3");
    f3.__set_is_optional(true);
    iceberg_schema.__set_fields({f1, f2, f3});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("s3://bucket/table-location");
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs;
    exprs.resize(3);
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pl->sink_operator_factory());
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);

    ASSERT_EQ(sink_ctx->nullable.size(), 3);
    EXPECT_TRUE(sink_ctx->nullable[0]);
    EXPECT_FALSE(sink_ctx->nullable[1]) << "c2 is declared NOT NULL and must be written as REQUIRED";
    EXPECT_TRUE(sink_ctx->nullable[2]);
}

// The output tuple may carry more slots than there are output expressions; the nullable vector
// must stay aligned with the evaluators (and with column_names) rather than with the whole tuple.
TEST_F(IcebergTableSinkTest, nullable_flags_aligned_with_evaluators_not_tuple) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    auto slot2 =
            slot_desc_builder.type(LogicalType::TYPE_VARCHAR).column_name("c2").column_pos(1).nullable(false).build();
    // Third slot exists in the tuple but has no matching output expression.
    auto slot3 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c3").column_pos(2).nullable(false).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.add_slot(slot2);
    tuple_desc_builder.add_slot(slot3);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn c1, c2;
    c1.__set_column_name("c1");
    c2.__set_column_name("c2");
    t_iceberg_table.__set_columns({c1, c2});

    TIcebergSchema iceberg_schema;
    TIcebergSchemaField f1, f2;
    f1.__set_field_id(1);
    f1.__set_name("c1");
    f1.__set_is_optional(true);
    f2.__set_field_id(2);
    f2.__set_name("c2");
    f2.__set_is_optional(false);
    iceberg_schema.__set_fields({f1, f2});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("s3://bucket/table-location");
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs;
    exprs.resize(2); // fewer expressions than slots
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pl->sink_operator_factory());
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);

    EXPECT_EQ(sink_ctx->nullable.size(), sink_ctx->column_names.size());
    ASSERT_EQ(sink_ctx->nullable.size(), 2);
    EXPECT_TRUE(sink_ctx->nullable[0]);
    EXPECT_FALSE(sink_ctx->nullable[1]);
}

// Test that parquet_field_ids is extended even when column_names already includes
// row lineage columns but iceberg_schema still only contains user columns.
TEST_F(IcebergTableSinkTest, row_lineage_field_ids_extended_when_column_names_already_present) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    auto slot2 = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                         .column_name("_row_id")
                         .column_pos(1)
                         .nullable(true)
                         .build();
    auto slot3 = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                         .column_name("_last_updated_sequence_number")
                         .column_pos(2)
                         .nullable(true)
                         .build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.add_slot(slot2);
    tuple_desc_builder.add_slot(slot3);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    // Simulate FE already including row lineage columns in TIcebergTable.columns,
    // while Iceberg schema still only describes user columns.
    TIcebergTable t_iceberg_table;
    TColumn col1;
    col1.__set_column_name("c1");
    TColumn col2;
    col2.__set_column_name("_row_id");
    TColumn col3;
    col3.__set_column_name("_last_updated_sequence_number");
    t_iceberg_table.__set_columns({col1, col2, col3});

    TIcebergSchemaField schema_field;
    schema_field.__set_field_id(1);
    schema_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({schema_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("s3://bucket/table-location");
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs;
    TExpr expr1, expr2, expr3;
    exprs.push_back(expr1);
    exprs.push_back(expr2);
    exprs.push_back(expr3);
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);

    ASSERT_EQ(sink_ctx->column_names.size(), 3);
    ASSERT_EQ(sink_ctx->parquet_field_ids.size(), 3);
    EXPECT_EQ(sink_ctx->parquet_field_ids[0].field_id, 1);
    EXPECT_EQ(sink_ctx->parquet_field_ids[1].field_id, 2147483540);
    EXPECT_EQ(sink_ctx->parquet_field_ids[2].field_id, 2147483539);
}

// Test that sink schema is rebuilt from tuple/output columns when TIcebergTable.columns
// still contains hidden metadata columns that are not written by compaction.
TEST_F(IcebergTableSinkTest, row_lineage_field_ids_ignore_non_written_hidden_columns) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto slot1 = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(0).nullable(true).build();
    auto slot2 = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                         .column_name("_row_id")
                         .column_pos(1)
                         .nullable(true)
                         .build();
    auto slot3 = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                         .column_name("_last_updated_sequence_number")
                         .column_pos(2)
                         .nullable(true)
                         .build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot1);
    tuple_desc_builder.add_slot(slot2);
    tuple_desc_builder.add_slot(slot3);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    // Simulate current FE thrift table schema ordering:
    // user columns first, then hidden metadata columns such as _file/_pos, then row lineage columns.
    TIcebergTable t_iceberg_table;
    TColumn col1;
    col1.__set_column_name("c1");
    TColumn col2;
    col2.__set_column_name("_file");
    TColumn col3;
    col3.__set_column_name("_pos");
    TColumn col4;
    col4.__set_column_name("_row_id");
    TColumn col5;
    col5.__set_column_name("_last_updated_sequence_number");
    t_iceberg_table.__set_columns({col1, col2, col3, col4, col5});

    TIcebergSchemaField schema_field;
    schema_field.__set_field_id(1);
    schema_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({schema_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("s3://bucket/table-location");
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs;
    TExpr expr1, expr2, expr3;
    exprs.push_back(expr1);
    exprs.push_back(expr2);
    exprs.push_back(expr3);
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(1, 1)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);

    ASSERT_EQ(sink_ctx->column_names.size(), 3);
    EXPECT_EQ(sink_ctx->column_names[0], "c1");
    EXPECT_EQ(sink_ctx->column_names[1], "_row_id");
    EXPECT_EQ(sink_ctx->column_names[2], "_last_updated_sequence_number");

    ASSERT_EQ(sink_ctx->parquet_field_ids.size(), 3);
    EXPECT_EQ(sink_ctx->parquet_field_ids[0].field_id, 1);
    EXPECT_EQ(sink_ctx->parquet_field_ids[1].field_id, 2147483540);
    EXPECT_EQ(sink_ctx->parquet_field_ids[2].field_id, 2147483539);
}

namespace {
// Build a SLOT_REF TExpr referring to slot_id in tuple 0. Most row-delta context
// tests only inspect node_type and slot_ref, but tests that initialize the
// produced sinks also need a valid thrift type for ColumnExprEvaluator::init().
TExpr make_slot_ref_expr(int slot_id, std::optional<TypeDescriptor> type = std::nullopt) {
    TExpr expr;
    TExprNode node;
    node.node_type = TExprNodeType::SLOT_REF;
    node.__set_slot_ref(TSlotRef());
    node.slot_ref.slot_id = slot_id;
    node.slot_ref.tuple_id = 0;
    if (type.has_value()) {
        node.__set_type(type->to_thrift());
    }
    expr.nodes.push_back(node);
    return expr;
}
} // namespace

TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta_update) {
    // Tuple layout for a pure UPDATE row-delta write: [_file, _pos, c1].
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    auto c1_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.add_slot(c1_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});

    TIcebergSchemaField c1_field;
    c1_field.__set_field_id(1);
    c1_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({c1_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_UPDATE);
    iceberg_table_sink.__set_parquet_page_size_bytes(65536);
    iceberg_table_sink.__set_parquet_dict_size_bytes(131072);
    iceberg_table_sink.__set_parquet_row_group_size_bytes(1048576);
    iceberg_table_sink.__set_parquet_compression_level(9);
    iceberg_table_sink.__set_parquet_data_page_version("v2");
    iceberg_table_sink.__set_parquet_page_row_limit(1000);
    iceberg_table_sink.__set_parquet_column_compression_codec({{"c1", TCompressionType::SNAPPY},
                                                               {"c2", TCompressionType::ZSTD},
                                                               {"c3", TCompressionType::GZIP},
                                                               {"c4", TCompressionType::NO_COMPRESSION},
                                                               {"c5", TCompressionType::BROTLI},
                                                               {"c6", TCompressionType::LZ4},
                                                               {"c7", TCompressionType::ZLIB}});
    iceberg_table_sink.__set_parquet_column_compression_level({{"c1", 1}});
    iceberg_table_sink.__set_parquet_column_dict_encoding_enabled({{"c1", false}});
    iceberg_table_sink.__set_parquet_column_encoding({{"c1", "DELTA_BINARY_PACKED"}});
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1), make_slot_ref_expr(2)};

    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(10, 10)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    ASSERT_NE(connector_sink_factory, nullptr);

    auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
    ASSERT_NE(row_delta_provider, nullptr);
    auto* row_delta_ctx = row_delta_provider->_ctx.get();
    ASSERT_NE(row_delta_ctx, nullptr);
    EXPECT_EQ(row_delta_ctx->op_code_slot_id, -1);

    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->output_exprs.size(), 3);
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->column_slot_map.size(), 3);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_evaluators.size(), 1);
    ASSERT_NE(row_delta_ctx->data_sink_ctx->override_tuple_desc, nullptr);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->override_tuple_desc->slots().size(), 1);
    ASSERT_EQ(row_delta_ctx->data_sink_ctx->column_names.size(), 1);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_names[0], "c1");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->parquet_field_ids[0].field_id, 1);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.page-size-bytes"), "65536");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.dict-size-bytes"), "131072");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.row-group-size-bytes"), "1048576");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-level"), "9");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.page-version"), "v2");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.page-row-limit"), "1000");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c1"), "snappy");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c2"), "zstd");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c3"), "gzip");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c4"), "uncompressed");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c5"), "brotli");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c6"), "lz4");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-codec.column.c7"), "zlib");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->options.at("write.parquet.compression-level.column.c1"), "1");
    ASSERT_EQ(row_delta_ctx->data_sink_ctx->column_dictionary_enabled.size(), 1);
    EXPECT_FALSE(row_delta_ctx->data_sink_ctx->column_dictionary_enabled.at("c1"));
    ASSERT_EQ(row_delta_ctx->data_sink_ctx->column_encoding.size(), 1);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_encoding.at("c1"), "DELTA_BINARY_PACKED");
}

// The FE runs an unpartitioned UPDATE / MERGE / DELETE with the same DOP on both sides of the sink. Writer scaling
// must still get its exchange, or every sink driver writes its own files however few the rows are.
TEST_F(IcebergTableSinkTest, row_delta_scales_writers_when_source_and_sink_dop_are_equal) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                                        .column_name("_file")
                                        .column_pos(0)
                                        .nullable(false)
                                        .build());
    tuple_desc_builder.add_slot(
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build());
    tuple_desc_builder.add_slot(
            slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build());
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TColumn t_column;
    t_column.__set_column_name("c1");
    TIcebergSchema iceberg_schema;
    // the INSERT below writes all three slots
    for (const char* name : {"c1", "_file", "_pos"}) {
        TIcebergSchemaField field;
        field.__set_field_id(static_cast<int32_t>(iceberg_schema.fields.size()) + 1);
        field.__set_name(name);
        iceberg_schema.fields.push_back(field);
        iceberg_schema.__isset.fields = true;
    }
    TIcebergTable t_iceberg_table;
    t_iceberg_table.__set_columns({t_column});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    auto* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_UPDATE);
    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1), make_slot_ref_expr(2)};
    IcebergTableSink sink(&_pool, exprs);

    // Builds the pipelines at the given DOPs, and returns the exchanger before the sink, if any.
    auto build = [&](size_t source_dop, size_t dop, bool enable_scaling,
                     bool skewed = false) -> std::shared_ptr<pipeline::LocalExchanger> {
        _runtime_state->_query_options.__set_enable_connector_sink_writer_scaling(enable_scaling);
        auto source = std::make_shared<pipeline::EmptySetOperatorFactory>(10, 10);
        source->set_degree_of_parallelism(source_dop);
        source->set_skewed(skewed);
        pipeline::PipelineBuilderContext context(_fragment_context.get(), dop, dop);
        EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, {source}, data_sink, &context));
        EXPECT_EQ(context.last_pipeline()->source_operator_factory()->degree_of_parallelism(), dop);
        for (const auto& pl : context._pipelines) {
            auto* local_sink = dynamic_cast<pipeline::LocalExchangeSinkOperatorFactory*>(pl->sink_operator_factory());
            if (local_sink != nullptr) {
                return local_sink->_exchanger;
            }
        }
        return nullptr;
    };

    auto scales_once = [](const std::shared_ptr<pipeline::LocalExchanger>& exchanger) {
        auto* scaling = dynamic_cast<pipeline::ConnectorSinkPassthroughExchanger*>(exchanger.get());
        EXPECT_NE(scaling, nullptr);
        return scaling != nullptr && scaling->_scale_once;
    };
    EXPECT_TRUE(scales_once(build(/*source_dop=*/4, /*dop=*/4, /*enable_scaling=*/true)));

    // one writer per source driver would leave writers idle here
    EXPECT_FALSE(scales_once(build(/*source_dop=*/2, /*dop=*/4, /*enable_scaling=*/true)));
    EXPECT_FALSE(scales_once(build(/*source_dop=*/4, /*dop=*/4, /*enable_scaling=*/true, /*skewed=*/true)));

    // an INSERT writes no delete files
    data_sink.__set_type(TDataSinkType::ICEBERG_TABLE_SINK);
    EXPECT_FALSE(scales_once(build(/*source_dop=*/4, /*dop=*/4, /*enable_scaling=*/true)));
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);

    // nothing to scale: the source drivers feed the sink drivers directly
    EXPECT_EQ(build(/*source_dop=*/4, /*dop=*/4, /*enable_scaling=*/false), nullptr);
    EXPECT_EQ(build(/*source_dop=*/1, /*dop=*/1, /*enable_scaling=*/true), nullptr);
}

// UpdatePlanner derives row-delta data slot nullability from the feeding output expression,
// so it can be the exact opposite of the target column's Iceberg nullability. Slots are set
// to that inverted state here to pin that the sink follows the schema, not the slot.
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta_update_nullable_follows_schema_not_slot) {
    // Tuple layout for a pure UPDATE row-delta write: [_file, _pos, a, b].
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    // Inverted on purpose: schema says a is nullable and b is NOT NULL, the opposite of these.
    auto a_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("a").column_pos(2).nullable(false).build();
    auto b_slot =
            slot_desc_builder.type(LogicalType::TYPE_VARCHAR).column_name("b").column_pos(3).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.add_slot(a_slot);
    tuple_desc_builder.add_slot(b_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn col_a, col_b;
    col_a.__set_column_name("a");
    col_b.__set_column_name("b");
    t_iceberg_table.__set_columns({col_a, col_b});

    TIcebergSchemaField a_field, b_field;
    a_field.__set_field_id(1);
    a_field.__set_name("a");
    a_field.__set_is_optional(true); // schema: a is nullable
    b_field.__set_field_id(2);
    b_field.__set_name("b");
    b_field.__set_is_optional(false); // schema: b is NOT NULL
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({a_field, b_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_UPDATE);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1), make_slot_ref_expr(2),
                                make_slot_ref_expr(3)};
    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(10, 10)};

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pl->sink_operator_factory());
    ASSERT_NE(connector_sink_factory, nullptr);
    auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
    ASSERT_NE(row_delta_provider, nullptr);
    auto* row_delta_ctx = row_delta_provider->_ctx.get();
    ASSERT_NE(row_delta_ctx, nullptr);

    ASSERT_EQ(row_delta_ctx->data_sink_ctx->nullable.size(), 2);
    EXPECT_TRUE(row_delta_ctx->data_sink_ctx->nullable[0]) << "a is nullable per schema despite its non-nullable slot";
    EXPECT_FALSE(row_delta_ctx->data_sink_ctx->nullable[1]) << "b is NOT NULL per schema despite its nullable slot";
}

// Regression for BE crash on UPDATE of an Iceberg table with complex-typed columns
// (StarRocksTest #11370). The data sub-sink builds an override_tuple_desc from the
// data-column slots. Previously it copied only slot->type().type (the LogicalType
// enum), producing a childless ARRAY/MAP TypeDescriptor whose to_thrift() dereferenced
// children[0] on an empty vector -> SIGSEGV in TypeDescriptor::to_thrift(). The fix
// passes the full slot->type(), so children are preserved here.
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta_update_complex_type) {
    // Tuple layout for a pure UPDATE row-delta write: [_file, _pos, c1 ARRAY<INT>].
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    auto array_type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    auto c1_slot = slot_desc_builder.type(array_type).column_name("c1").column_pos(2).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.add_slot(c1_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});

    TIcebergSchemaField c1_field;
    c1_field.__set_field_id(1);
    c1_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({c1_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_UPDATE);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1), make_slot_ref_expr(2)};

    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(10, 10)};

    // Without the fix this call crashes (SIGSEGV) while building override_tuple_desc.
    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    ASSERT_NE(connector_sink_factory, nullptr);

    auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
    ASSERT_NE(row_delta_provider, nullptr);
    auto* row_delta_ctx = row_delta_provider->_ctx.get();
    ASSERT_NE(row_delta_ctx, nullptr);

    // The data-only tuple descriptor must preserve the full ARRAY<INT> type, children included.
    ASSERT_NE(row_delta_ctx->data_sink_ctx->override_tuple_desc, nullptr);
    ASSERT_EQ(row_delta_ctx->data_sink_ctx->override_tuple_desc->slots().size(), 1);
    const auto& data_type = row_delta_ctx->data_sink_ctx->override_tuple_desc->slots()[0]->type();
    EXPECT_EQ(data_type.type, TYPE_ARRAY);
    ASSERT_EQ(data_type.children.size(), 1);
    EXPECT_EQ(data_type.children[0].type, TYPE_INT);
}

// Drives mixed row-delta create_row_delta_sink_context() end-to-end via decompose_to_pipeline,
// then exercises IcebergRowDeltaSinkProvider::create_sink() on the
// resulting context. Covers:
//   - the row-delta dispatch branch in decompose_to_pipeline
//   - IcebergConnector::create_sink_provider()
//   - the bulk of create_row_delta_sink_context() (delete sub-context, data
//     sub-context, override_tuple_desc, op_code_slot_id, and the unpartitioned
//     branch)
//   - IcebergRowDeltaSinkProvider::create_sink() success path, which in
//     turn drives IcebergDeleteSinkProvider and IcebergChunkSinkProvider
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta) {
    // Tuple layout for a MERGE-style row-delta write: [_file, _pos, c1, op_code]
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    auto c1_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build();
    auto op_slot = slot_desc_builder.type(LogicalType::TYPE_TINYINT)
                           .column_name("op_code")
                           .column_pos(3)
                           .nullable(false)
                           .build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.add_slot(c1_slot);
    tuple_desc_builder.add_slot(op_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    // Iceberg schema must include the data column ("c1") so
    // build_top_level_field_id_map() can resolve its parquet_field_id.
    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});

    TIcebergSchemaField c1_field;
    c1_field.__set_field_id(1);
    c1_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({c1_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_file_format(formats::PARQUET);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_MIXED);
    iceberg_table_sink.__set_target_max_file_size(128LL * 1024 * 1024);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    // The FE can assign an input slot ID distinct from the sink tuple's slot ID.
    constexpr int32_t input_op_code_slot_id = 19;
    std::vector<TExpr> exprs = {make_slot_ref_expr(0, TYPE_VARCHAR_DESC), make_slot_ref_expr(1, TYPE_BIGINT_DESC),
                                make_slot_ref_expr(2, TYPE_INT_DESC),
                                make_slot_ref_expr(input_op_code_slot_id, TYPE_TINYINT_DESC)};

    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(11, 11)};
    auto invalid_exprs = exprs;
    invalid_exprs.back() = make_slot_ref_expr(input_op_code_slot_id);
    IcebergTableSink invalid_sink(&_pool, invalid_exprs);
    const auto status =
            decompose_iceberg_table_sink_to_pipeline(invalid_sink, prev_operators, data_sink, context.get());
    ASSERT_FALSE(status.ok());
    EXPECT_THAT(std::string(status.message()), testing::HasSubstr("row delta op column expression must be TINYINT"));

    IcebergTableSink sink(&_pool, exprs);

    EXPECT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    pipeline::OperatorFactory* op_factory = pl->sink_operator_factory();
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(op_factory);
    ASSERT_NE(connector_sink_factory, nullptr);

    auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
    ASSERT_NE(row_delta_provider, nullptr);
    auto* row_delta_ctx = row_delta_provider->_ctx.get();
    ASSERT_NE(row_delta_ctx, nullptr);
    ASSERT_NE(row_delta_ctx->delete_sink_ctx, nullptr);
    ASSERT_NE(row_delta_ctx->data_sink_ctx, nullptr);
    EXPECT_EQ(row_delta_ctx->op_code_slot_id, input_op_code_slot_id);

    // delete sub-context: tagged "delete", carries the full output_exprs (one
    // per slot) so IcebergDeleteSinkProvider's strict 1:1 DCHECK holds, and
    // its column_slot_map covers every non-op_code slot (here _file, _pos, c1).
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->writer_tag, "delete");
    // The composite sink counts loaded rows, so neither sub-sink does.
    EXPECT_FALSE(row_delta_ctx->delete_sink_ctx->count_loaded_rows);
    EXPECT_FALSE(row_delta_ctx->data_sink_ctx->count_loaded_rows);
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->output_exprs.size(), 4);
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->column_slot_map.size(), 3);
    EXPECT_TRUE(row_delta_ctx->delete_sink_ctx->column_slot_map.count("_file") == 1);
    EXPECT_TRUE(row_delta_ctx->delete_sink_ctx->column_slot_map.count("_pos") == 1);
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->column_slot_map.count("c1"), 1);
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx->column_slot_map.count("op_code"), 0);

    // data sub-context: tagged "data", path resolves to data_location when set,
    // and override_tuple_desc has only data columns (op_code excluded).
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->writer_tag, "data");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->path, "/path/to/table/data");
    ASSERT_NE(row_delta_ctx->data_sink_ctx->override_tuple_desc, nullptr);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->override_tuple_desc->slots().size(), 1);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_names.size(), 1);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_names[0], "c1");
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->parquet_field_ids[0].field_id, 1);

    // Now drive IcebergRowDeltaSinkProvider::create_sink() success path.
    formats::AsyncFlushStreamPoller poller;
    connector::SinkMemoryManager mgr(nullptr, nullptr);
    auto sink_or = row_delta_provider->create_sink(/*driver_id=*/0);
    ASSERT_OK(sink_or.status());
    auto created_sink = std::move(sink_or).value();
    ASSERT_NE(created_sink, nullptr);
    EXPECT_NE(dynamic_cast<connector::IcebergRowDeltaSink*>(created_sink.get()), nullptr);
    EXPECT_EQ(created_sink->op_mem_mgr(), nullptr);
    ASSERT_OK(created_sink->init(&poller, nullptr, &mgr));
    EXPECT_NE(created_sink->op_mem_mgr(), nullptr);
}

<<<<<<< HEAD
=======
// An Iceberg V3 MERGE: [_file, _pos, c1, $file_shuffle_0, $file_shuffle_1, op_code], with two file shuffle columns.
// The delete part becomes a deletion-vector sink that merges the previous deletes and does not count rows,
// and the data part writes c1 only, not the file shuffle columns. Without file shuffle columns a V3 row delta is
// rejected, since nothing would keep a data file's rows on one sink driver.
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta_v3_writes_deletion_vectors) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                                        .column_name("_file")
                                        .column_pos(0)
                                        .nullable(true)
                                        .build());
    tuple_desc_builder.add_slot(
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(true).build());
    tuple_desc_builder.add_slot(
            slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build());
    tuple_desc_builder.add_slot(slot_desc_builder.type(LogicalType::TYPE_INT)
                                        .column_name("$file_shuffle_0")
                                        .column_pos(3)
                                        .nullable(true)
                                        .build());
    tuple_desc_builder.add_slot(slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                                        .column_name("$file_shuffle_1")
                                        .column_pos(4)
                                        .nullable(true)
                                        .build());
    tuple_desc_builder.add_slot(slot_desc_builder.type(LogicalType::TYPE_TINYINT)
                                        .column_name("op_code")
                                        .column_pos(5)
                                        .nullable(false)
                                        .build());
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});
    TIcebergSchemaField c1_field;
    c1_field.__set_field_id(1);
    c1_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({c1_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    TIcebergPreviousDeleteFile previous;
    previous.__set_path("/path/to/table/data/old-dv.puffin");
    previous.__set_format("puffin");
    previous.__set_file_scoped(true);
    previous.__set_referenced_data_files({"/path/to/table/data/f1.parquet"});

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_file_format(formats::PARQUET);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_MIXED);
    iceberg_table_sink.__set_target_max_file_size(128LL * 1024 * 1024);
    iceberg_table_sink.__set_format_version(3);
    iceberg_table_sink.__set_previous_delete_files({previous});
    iceberg_table_sink.__set_row_delta_file_shuffle_column_count(2);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0, TYPE_VARCHAR_DESC), make_slot_ref_expr(1, TYPE_BIGINT_DESC),
                                make_slot_ref_expr(2, TYPE_INT_DESC),     make_slot_ref_expr(3, TYPE_INT_DESC),
                                make_slot_ref_expr(4, TYPE_BIGINT_DESC),  make_slot_ref_expr(5, TYPE_TINYINT_DESC)};
    IcebergTableSink sink(&_pool, exprs);

    // sink DOP 1: the rows of a file still have to leave the 4 upstream drivers for one
    std::shared_ptr<pipeline::PipelineBuilderContext> context;
    for (size_t sink_dop : {1, 6}) {
        SCOPED_TRACE(testing::Message() << "sink DOP " << sink_dop);
        context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 4, sink_dop);
        auto source = std::make_shared<pipeline::EmptySetOperatorFactory>(11, 11);
        source->set_degree_of_parallelism(4);
        pipeline::OpFactories prev_operators{source};
        ASSERT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));
        EXPECT_EQ(const_cast<pipeline::Pipeline*>(context->last_pipeline())
                          ->source_operator_factory()
                          ->degree_of_parallelism(),
                  sink_dop);

        // the local exchange before the sink hashes the two file shuffle columns, so a data file stays on one driver
        pipeline::PartitionExchanger* shuffle_exchanger = nullptr;
        for (const auto& pl : context->_pipelines) {
            auto* local_sink = dynamic_cast<pipeline::LocalExchangeSinkOperatorFactory*>(pl->sink_operator_factory());
            if (local_sink != nullptr) {
                shuffle_exchanger = dynamic_cast<pipeline::PartitionExchanger*>(local_sink->_exchanger.get());
            }
        }
        ASSERT_NE(shuffle_exchanger, nullptr);
        EXPECT_EQ(shuffle_exchanger->_part_type, TPartitionType::HASH_PARTITIONED);
        ASSERT_EQ(shuffle_exchanger->_partition_exprs.size(), 2);
        EXPECT_EQ(shuffle_exchanger->_partition_exprs[0]->root()->type().type, TYPE_INT);
        EXPECT_EQ(shuffle_exchanger->_partition_exprs[1]->root()->type().type, TYPE_BIGINT);
        // the buffer grows with the drivers that fill it, not with those of the sink
        EXPECT_EQ(shuffle_exchanger->_memory_manager->get_max_input_dop(), 4);
    }

    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(
            const_cast<pipeline::Pipeline*>(context->last_pipeline())->sink_operator_factory());
    ASSERT_NE(connector_sink_factory, nullptr);
    auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
    ASSERT_NE(row_delta_provider, nullptr);
    auto* row_delta_ctx = row_delta_provider->_ctx.get();
    EXPECT_EQ(row_delta_ctx->op_code_slot_id, 5);

    // the delete part is a deletion-vector sink only
    EXPECT_EQ(row_delta_ctx->delete_sink_ctx, nullptr);
    ASSERT_NE(row_delta_ctx->dv_delete_sink_ctx, nullptr);
    EXPECT_FALSE(row_delta_ctx->dv_delete_sink_ctx->count_loaded_rows);
    EXPECT_EQ(row_delta_ctx->dv_delete_sink_ctx->path, "/path/to/table/data");
    ASSERT_NE(row_delta_ctx->dv_delete_sink_ctx->previous_delete_files, nullptr);
    EXPECT_EQ(row_delta_ctx->dv_delete_sink_ctx->previous_delete_files->size(), 1);
    EXPECT_EQ(row_delta_ctx->dv_delete_sink_ctx->column_slot_map.count("_file"), 1);
    EXPECT_EQ(row_delta_ctx->dv_delete_sink_ctx->column_slot_map.count("_pos"), 1);
    // the file shuffle columns are not table columns, so a data column of the same name cannot be shadowed
    EXPECT_EQ(row_delta_ctx->dv_delete_sink_ctx->column_slot_map.count("$file_shuffle_0"), 0);

    // the data part writes c1 only
    ASSERT_NE(row_delta_ctx->data_sink_ctx, nullptr);
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_names, std::vector<std::string>{"c1"});
    EXPECT_EQ(row_delta_ctx->data_sink_ctx->override_tuple_desc->slots().size(), 1);

    auto sink_or = row_delta_provider->create_sink(/*driver_id=*/0);
    ASSERT_OK(sink_or.status());
    auto* row_delta_sink = dynamic_cast<connector::IcebergRowDeltaSink*>(sink_or.value().get());
    ASSERT_NE(row_delta_sink, nullptr);
    EXPECT_NE(dynamic_cast<connector::IcebergDvSink*>(row_delta_sink->_delete_sink.get()), nullptr);

    // without file shuffle columns a V3 row delta is rejected
    data_sink.iceberg_table_sink.__isset.row_delta_file_shuffle_column_count = false;
    auto rejected_context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);
    pipeline::OpFactories rejected_prev{std::make_shared<pipeline::EmptySetOperatorFactory>(12, 12)};
    auto status = decompose_iceberg_table_sink_to_pipeline(sink, rejected_prev, data_sink, rejected_context.get());
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.message().find("file shuffle column count"), std::string::npos) << status.message();
}

// An Iceberg V2 MERGE into a table partitioned by c1. Without file shuffle columns the local exchange hands the sink one
// partition per chunk; with them it shuffles by the file shuffle columns, so several drivers write one partition and the
// sink splits the chunks itself.
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta_v2_shuffles_by_file) {
    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("c1");
    t_iceberg_table.__set_columns({t_column});
    TIcebergSchemaField c1_field;
    c1_field.__set_field_id(1);
    c1_field.__set_name("c1");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({c1_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    TIcebergPartitionInfo part_info;
    part_info.__set_source_column_name("c1");
    part_info.__set_partition_column_name("c1");
    part_info.__set_transform_expr("identity");
    part_info.__set_partition_expr(make_slot_ref_expr(0, TYPE_INT_DESC));
    t_iceberg_table.__set_partition_info({part_info});
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);

    // sink DOP 1: the rows of a file still have to leave the 4 upstream drivers for one
    for (const auto& [file_shuffle, sink_dop] :
         std::vector<std::pair<bool, size_t>>{{false, 6}, {true, 6}, {true, 1}}) {
        SCOPED_TRACE(testing::Message() << "file shuffle " << file_shuffle << ", sink DOP " << sink_dop);
        std::vector<std::pair<std::string, TypeDescriptor>> columns = {
                {"_file", TYPE_VARCHAR_DESC}, {"_pos", TYPE_BIGINT_DESC}, {"c1", TYPE_INT_DESC}};
        if (file_shuffle) {
            columns.emplace_back("$file_shuffle_0", TYPE_INT_DESC);
            columns.emplace_back("$file_shuffle_1", TYPE_BIGINT_DESC);
        }
        columns.emplace_back("op_code", TYPE_TINYINT_DESC);

        TDescriptorTableBuilder table_desc_builder;
        TTupleDescriptorBuilder tuple_desc_builder;
        std::vector<TExpr> exprs;
        for (int i = 0; i < columns.size(); ++i) {
            TSlotDescriptorBuilder slot_desc_builder;
            tuple_desc_builder.add_slot(slot_desc_builder.type(columns[i].second)
                                                .column_name(columns[i].first)
                                                .column_pos(i)
                                                .nullable(true)
                                                .build());
            exprs.push_back(make_slot_ref_expr(i, columns[i].second));
        }
        tuple_desc_builder.build(&table_desc_builder);
        DescriptorTbl* tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                        config::vector_chunk_size));
        _runtime_state->set_desc_tbl(tbl);
        IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
        tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
        tbl->_tbl_desc_map[0] = ice_table_desc;

        TDataSink data_sink;
        data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
        TIcebergTableSink iceberg_table_sink;
        iceberg_table_sink.__set_location("/path/to/table");
        iceberg_table_sink.__set_data_location("/path/to/table/data");
        iceberg_table_sink.__set_tuple_id(0);
        iceberg_table_sink.__set_file_format(formats::PARQUET);
        iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_MIXED);
        iceberg_table_sink.__set_target_max_file_size(128LL * 1024 * 1024);
        iceberg_table_sink.__set_format_version(2);
        if (file_shuffle) {
            iceberg_table_sink.__set_row_delta_file_shuffle_column_count(2);
        }
        data_sink.__set_iceberg_table_sink(iceberg_table_sink);

        IcebergTableSink sink(&_pool, exprs);
        auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 4, sink_dop);
        auto source = std::make_shared<pipeline::EmptySetOperatorFactory>(11, 11);
        source->set_degree_of_parallelism(4);
        pipeline::OpFactories prev_operators{source};
        ASSERT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

        pipeline::LocalExchanger* exchanger = nullptr;
        for (const auto& pl : context->_pipelines) {
            auto* local_sink = dynamic_cast<pipeline::LocalExchangeSinkOperatorFactory*>(pl->sink_operator_factory());
            if (local_sink != nullptr) {
                exchanger = local_sink->_exchanger.get();
            }
        }
        ASSERT_NE(exchanger, nullptr);
        auto* last_pipeline = const_cast<pipeline::Pipeline*>(context->last_pipeline());
        EXPECT_EQ(last_pipeline->source_operator_factory()->degree_of_parallelism(), sink_dop);
        // the buffer grows with the drivers that fill it, not with those of the sink
        EXPECT_EQ(exchanger->_memory_manager->get_max_input_dop(), 4);
        if (file_shuffle) {
            auto* shuffle_exchanger = dynamic_cast<pipeline::RowDeltaFileShuffleExchanger*>(exchanger);
            ASSERT_NE(shuffle_exchanger, nullptr);
            EXPECT_EQ(shuffle_exchanger->_num_drivers, sink_dop);
            ASSERT_EQ(shuffle_exchanger->_file_ctxs.size(), 1);
            std::vector<SlotId> file_slots;
            shuffle_exchanger->_file_ctxs[0]->root()->get_slot_ids(&file_slots);
            EXPECT_EQ(file_slots, std::vector<SlotId>{0});
            ASSERT_EQ(shuffle_exchanger->_file_shuffle_ctxs.size(), 2);
            EXPECT_EQ(shuffle_exchanger->_file_shuffle_ctxs[0]->root()->type().type, TYPE_INT);
            EXPECT_EQ(shuffle_exchanger->_file_shuffle_ctxs[1]->root()->type().type, TYPE_BIGINT);
        } else {
            EXPECT_NE(dynamic_cast<pipeline::KeyPartitionExchanger*>(exchanger), nullptr);
        }

        auto connector_sink_factory =
                dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(last_pipeline->sink_operator_factory());
        ASSERT_NE(connector_sink_factory, nullptr);
        auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
        ASSERT_NE(row_delta_provider, nullptr);
        auto* row_delta_ctx = row_delta_provider->_ctx.get();
        EXPECT_EQ(row_delta_ctx->dv_delete_sink_ctx, nullptr);
        ASSERT_NE(row_delta_ctx->delete_sink_ctx, nullptr);
        EXPECT_EQ(row_delta_ctx->delete_sink_ctx->column_slot_map.count("$file_shuffle_0"), 0);
        EXPECT_EQ(row_delta_ctx->op_code_slot_id, columns.size() - 1);
        // the data part writes c1 only
        EXPECT_EQ(row_delta_ctx->data_sink_ctx->column_names, std::vector<std::string>{"c1"});

        auto sink_or = row_delta_provider->create_sink(/*driver_id=*/0);
        ASSERT_OK(sink_or.status());
        auto* row_delta_sink = dynamic_cast<connector::IcebergRowDeltaSink*>(sink_or.value().get());
        ASSERT_NE(row_delta_sink, nullptr);
        EXPECT_NE(dynamic_cast<connector::IcebergDeleteSink*>(row_delta_sink->_delete_sink.get()), nullptr);
        EXPECT_EQ(row_delta_sink->_data_partition_evaluators.size(), file_shuffle ? 1 : 0);
        EXPECT_EQ(row_delta_sink->_split_deletes, file_shuffle);
    }
}

// The deletion-vector sink's IcebergDVBitmapPeakBytes counts the bitmaps' memory. It lives here, not in
// iceberg_dv_sink_test.cpp, because the counting needs the jemalloc mem hook, which starrocks_test links and
// connector_iceberg_test does not.
TEST_F(IcebergTableSinkTest, dv_sink_counts_bitmap_peak_bytes) {
    // BE startup installs the roaring memory hook (starrocks_main.cpp); a test binary has to install it itself
    init_roaring_hook();

    auto ctx = std::make_shared<connector::IcebergDvSinkContext>();
    ctx->path = "/path/to/table/data";
    ctx->runtime_state = _runtime_state;
    ctx->writer_tag = "delete";
    ctx->column_slot_map["_file"] = make_slot_ref_expr(0, TYPE_VARCHAR_DESC).nodes[0];
    ctx->column_slot_map["_pos"] = make_slot_ref_expr(1, TYPE_BIGINT_DESC).nodes[0];
    connector::IcebergDvSinkProvider provider(ctx);
    auto sink_or = provider.create_sink(/*driver_id=*/0);
    ASSERT_OK(sink_or.status());
    auto* dv_sink = down_cast<connector::IcebergDvSink*>(sink_or.value().get());
    formats::AsyncFlushStreamPoller poller;
    connector::SinkMemoryManager mgr(nullptr, nullptr);
    RuntimeProfile profile("dv_sink");
    ASSERT_OK(dv_sink->init(&poller, &profile, &mgr));

    auto delete_chunk = [](const std::vector<int64_t>& positions) {
        auto file_col = BinaryColumn::create();
        auto pos_col = Int64Column::create();
        for (int64_t pos : positions) {
            file_col->append(Slice("fileA"));
            pos_col->append(pos);
        }
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(std::move(file_col), 0);
        chunk->append_column(std::move(pos_col), 1);
        return chunk;
    };
    ASSERT_OK(dv_sink->add(delete_chunk({0})));
    const int64_t one_position = dv_sink->bitmap_peak_bytes_for_test();
    EXPECT_GT(one_position, 0);
    // 1000 more positions of the same file, each in its own 64K container: no new file entry is added, so all
    // the growth is the bitmap's, and each container costs at least its 16-byte header
    std::vector<int64_t> positions;
    for (int64_t i = 1; i <= 1000; ++i) {
        positions.push_back(i * 100000);
    }
    ASSERT_OK(dv_sink->add(delete_chunk(positions)));
    EXPECT_GT(dv_sink->bitmap_peak_bytes_for_test(), one_position + 1000 * 16);
}

// An Iceberg V3 UPDATE / MERGE carries the row lineage after the data columns:
// [_file, _pos, c1, c2, _row_id, _last_updated_sequence_number, op_code]. The data
// sub-sink writes both lineage columns under their reserved field ids, which are not
// in the table schema, and the sort key, an index into the data columns, still points
// at c2.
TEST_F(IcebergTableSinkTest, decompose_to_pipeline_row_delta_with_row_lineage) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    auto c1_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build();
    auto c2_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c2").column_pos(3).nullable(true).build();
    auto row_id_slot = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                               .column_name("_row_id")
                               .column_pos(4)
                               .nullable(true)
                               .build();
    auto sequence_number_slot = slot_desc_builder.type(LogicalType::TYPE_BIGINT)
                                        .column_name("_last_updated_sequence_number")
                                        .column_pos(5)
                                        .nullable(true)
                                        .build();
    auto op_slot = slot_desc_builder.type(LogicalType::TYPE_TINYINT)
                           .column_name("op_code")
                           .column_pos(6)
                           .nullable(false)
                           .build();
    TTupleDescriptorBuilder tuple_desc_builder;
    for (const auto& slot : {file_slot, pos_slot, c1_slot, c2_slot, row_id_slot, sequence_number_slot, op_slot}) {
        tuple_desc_builder.add_slot(slot);
    }
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TColumn c1_column;
    c1_column.__set_column_name("c1");
    TColumn c2_column;
    c2_column.__set_column_name("c2");
    t_iceberg_table.__set_columns({c1_column, c2_column});

    TIcebergSchemaField c1_field;
    c1_field.__set_field_id(1);
    c1_field.__set_name("c1");
    TIcebergSchemaField c2_field;
    c2_field.__set_field_id(2);
    c2_field.__set_name("c2");
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({c1_field, c2_field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);

    TSortOrder sort_order;
    sort_order.__set_sort_key_idxes({1});
    sort_order.__set_is_ascs({true});
    sort_order.__set_is_null_firsts({true});
    t_iceberg_table.__set_sort_order(sort_order);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_data_location("/path/to/table/data");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_file_format(formats::PARQUET);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_MIXED);
    iceberg_table_sink.__set_target_max_file_size(128LL * 1024 * 1024);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0, TYPE_VARCHAR_DESC), make_slot_ref_expr(1, TYPE_BIGINT_DESC),
                                make_slot_ref_expr(2, TYPE_INT_DESC),     make_slot_ref_expr(3, TYPE_INT_DESC),
                                make_slot_ref_expr(4, TYPE_BIGINT_DESC),  make_slot_ref_expr(5, TYPE_BIGINT_DESC),
                                make_slot_ref_expr(16, TYPE_TINYINT_DESC)};

    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(11, 11)};

    ASSERT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    auto connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pl->sink_operator_factory());
    ASSERT_NE(connector_sink_factory, nullptr);
    auto* row_delta_provider = get_iceberg_row_delta_sink_provider(connector_sink_factory);
    ASSERT_NE(row_delta_provider, nullptr);
    auto* row_delta_ctx = row_delta_provider->_ctx.get();
    ASSERT_NE(row_delta_ctx, nullptr);
    // The input slot the op_code expr references (16), not the sink tuple slot (6)
    EXPECT_EQ(row_delta_ctx->op_code_slot_id, 16);

    auto& data_ctx = row_delta_ctx->data_sink_ctx;
    ASSERT_NE(data_ctx, nullptr);
    EXPECT_EQ(data_ctx->column_names,
              (std::vector<std::string>{"c1", "c2", "_row_id", "_last_updated_sequence_number"}));
    ASSERT_EQ(data_ctx->parquet_field_ids.size(), 4);
    EXPECT_EQ(data_ctx->parquet_field_ids[0].field_id, 1);
    EXPECT_EQ(data_ctx->parquet_field_ids[1].field_id, 2);
    EXPECT_EQ(data_ctx->parquet_field_ids[2].field_id, 2147483540); // _row_id
    EXPECT_EQ(data_ctx->parquet_field_ids[3].field_id, 2147483539); // _last_updated_sequence_number
    ASSERT_NE(data_ctx->override_tuple_desc, nullptr);
    EXPECT_EQ(data_ctx->override_tuple_desc->slots().size(), 4);

    ASSERT_NE(data_ctx->sort_ordering, nullptr);
    ASSERT_EQ(data_ctx->sort_ordering->sort_key_idxes.size(), 1);
    EXPECT_EQ(data_ctx->column_names[data_ctx->sort_ordering->sort_key_idxes[0]], "c2");

    // the data writer is built with the lineage columns
    formats::AsyncFlushStreamPoller poller;
    connector::SinkMemoryManager mgr(nullptr, nullptr);
    auto sink_or = row_delta_provider->create_sink(/*driver_id=*/0);
    ASSERT_OK(sink_or.status());
    auto created_sink = std::move(sink_or).value();
    ASSERT_NE(created_sink, nullptr);
    ASSERT_OK(created_sink->init(&poller, nullptr, &mgr));
}

>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
// Tuple too short to be a row-delta layout. With only [_file, _pos]
// the layout invariant `data_column_count >= 0` fails and the function
// returns InternalError without touching downstream sub-context setup.
TEST_F(IcebergTableSinkTest, row_delta_invalid_column_layout) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TIcebergSchema iceberg_schema;
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_UPDATE);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1)};

    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(12, 12)};

    auto status = decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get());
    EXPECT_FALSE(status.ok());
    EXPECT_THAT(std::string(status.message()), testing::HasSubstr("row delta layout has no data columns"));
}

TEST_F(IcebergTableSinkTest, row_delta_mixed_requires_data_column_before_op_column) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    auto c1_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.add_slot(c1_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TIcebergSchema iceberg_schema;
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_MIXED);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1), make_slot_ref_expr(2)};

    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(13, 13)};

    auto status = decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get());
    EXPECT_FALSE(status.ok());
    EXPECT_THAT(std::string(status.message()), testing::HasSubstr("row delta layout has no data columns"));
}

TEST_F(IcebergTableSinkTest, row_delta_routing_column_must_be_tinyint) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto file_slot = slot_desc_builder.type(LogicalType::TYPE_VARCHAR)
                             .column_name("_file")
                             .column_pos(0)
                             .nullable(false)
                             .build();
    auto pos_slot =
            slot_desc_builder.type(LogicalType::TYPE_BIGINT).column_name("_pos").column_pos(1).nullable(false).build();
    auto c1_slot = slot_desc_builder.type(LogicalType::TYPE_INT).column_name("c1").column_pos(2).nullable(true).build();
    auto op_slot =
            slot_desc_builder.type(LogicalType::TYPE_INT).column_name("op_code").column_pos(3).nullable(false).build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(file_slot);
    tuple_desc_builder.add_slot(pos_slot);
    tuple_desc_builder.add_slot(c1_slot);
    tuple_desc_builder.add_slot(op_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    TIcebergSchema iceberg_schema;
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_ROW_DELTA_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_write_mode(TIcebergWriteMode::ROW_DELTA_MIXED);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> exprs = {make_slot_ref_expr(0), make_slot_ref_expr(1), make_slot_ref_expr(2),
                                make_slot_ref_expr(3)};

    IcebergTableSink sink(&_pool, exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(14, 14)};

    auto status = decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get());
    EXPECT_FALSE(status.ok());
    EXPECT_THAT(std::string(status.message()), testing::HasSubstr("row delta op column must be TINYINT"));
}

TEST_F(IcebergTableSinkTest, static_partition_sink_uses_partition_exprs) {
    TDescriptorTableBuilder table_desc_builder;
    TSlotDescriptorBuilder slot_desc_builder;
    auto ts_slot = slot_desc_builder.type(LogicalType::TYPE_DATETIME)
                           .column_name("ts_tz")
                           .column_pos(0)
                           .nullable(true)
                           .build();
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(ts_slot);
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);
    ASSERT_TRUE(_runtime_state->set_timezone("Asia/Shanghai"));

    TIcebergTable t_iceberg_table;
    TColumn t_column;
    t_column.__set_column_name("ts_tz");
    t_iceberg_table.__set_columns({t_column});

    TIcebergSchemaField field;
    field.__set_field_id(1);
    field.__set_name("ts_tz");
    field.__set_is_adjusted_to_utc(true);
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields({field});
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    t_iceberg_table.__set_partition_column_names({"ts_tz"});

    // Partition expression: __iceberg_transform_timestamptz_identity(slot_ref(0))
    TExpr part_expr;
    TExprNode fn_node;
    fn_node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    fn_node.__set_type(TypeDescriptor::from_logical_type(TYPE_DATETIME).to_thrift());
    fn_node.__set_num_children(1);
    fn_node.__set_is_nullable(true);
    fn_node.__set_output_scale(0);
    TFunction fn;
    fn.__set_fid(50652);
    TFunctionName fn_name;
    fn_name.__set_function_name("__iceberg_transform_timestamptz_identity");
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({TypeDescriptor::from_logical_type(TYPE_DATETIME).to_thrift()});
    fn.__set_ret_type(TypeDescriptor::from_logical_type(TYPE_DATETIME).to_thrift());
    fn.__set_has_var_args(false);
    fn_node.__set_fn(fn);
    part_expr.nodes.push_back(fn_node);
    part_expr.nodes.push_back(make_slot_ref_expr(0, TypeDescriptor::from_logical_type(TYPE_DATETIME)).nodes[0]);

    TIcebergPartitionInfo part_info;
    part_info.__set_source_column_name("ts_tz");
    part_info.__set_partition_column_name("ts_tz");
    part_info.__set_transform_expr("identity");
    part_info.__set_partition_expr(part_expr);
    t_iceberg_table.__set_partition_info({part_info});

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_TABLE_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_file_format("parquet");
    iceberg_table_sink.__set_is_static_partition_sink(true);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    std::vector<TExpr> output_exprs = {make_slot_ref_expr(0, TypeDescriptor::from_logical_type(TYPE_DATETIME))};
    IcebergTableSink sink(&_pool, output_exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(15, 15)};

    ASSERT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    auto* connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pl->sink_operator_factory());
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);
    ASSERT_EQ(sink_ctx->partition_evaluators.size(), 1);
    ASSERT_OK(sink_ctx->partition_evaluators[0]->init());

    auto chunk = std::make_shared<Chunk>();
    auto ts_col = TimestampColumn::create();
    ts_col->append(TimestampValue::create(2026, 3, 1, 2, 0, 0, 0));
    chunk->append_column(std::move(ts_col), 0);

    ASSIGN_OR_ASSERT_FAIL(auto eval_col, sink_ctx->partition_evaluators[0]->evaluate(chunk.get()));
    ColumnViewer<TYPE_DATETIME> viewer(eval_col);
    ASSERT_FALSE(viewer.is_null(0));
    EXPECT_EQ(TimestampValue::create(2026, 2, 28, 18, 0, 0, 0), viewer.value(0));
}

TEST_F(IcebergTableSinkTest, static_partition_sink_plain_identity_and_cast_const) {
    auto int_type = TypeDescriptor::from_logical_type(TYPE_INT);
    auto varchar_type = TypeDescriptor::create_varchar_type(16);
    auto date_type = TypeDescriptor::from_logical_type(TYPE_DATE);

    TDescriptorTableBuilder table_desc_builder;
    TTupleDescriptorBuilder tuple_desc_builder;
    tuple_desc_builder.add_slot(
            TSlotDescriptorBuilder().type(int_type).column_name("p_int").column_pos(0).nullable(true).build());
    tuple_desc_builder.add_slot(
            TSlotDescriptorBuilder().type(varchar_type).column_name("p_str").column_pos(1).nullable(true).build());
    tuple_desc_builder.add_slot(
            TSlotDescriptorBuilder().type(date_type).column_name("p_date").column_pos(2).nullable(true).build());
    tuple_desc_builder.add_slot(
            TSlotDescriptorBuilder().type(int_type).column_name("p_cast_int").column_pos(3).nullable(true).build());
    tuple_desc_builder.build(&table_desc_builder);
    DescriptorTbl* tbl = nullptr;
    EXPECT_OK(DescriptorTbl::create(_runtime_state, &_pool, table_desc_builder.desc_tbl(), &tbl,
                                    config::vector_chunk_size));
    _runtime_state->set_desc_tbl(tbl);

    TIcebergTable t_iceberg_table;
    std::vector<std::string> col_names = {"p_int", "p_str", "p_date", "p_cast_int"};
    std::vector<TypeDescriptor> col_types = {int_type, varchar_type, date_type, int_type};
    std::vector<TColumn> t_columns;
    std::vector<TIcebergPartitionInfo> part_infos;
    std::vector<TIcebergSchemaField> schema_fields;
    for (int i = 0; i < 4; ++i) {
        TColumn col;
        col.__set_column_name(col_names[i]);
        t_columns.push_back(col);

        TIcebergSchemaField field;
        field.__set_field_id(i + 1);
        field.__set_name(col_names[i]);
        field.__set_is_adjusted_to_utc(false);
        schema_fields.push_back(field);

        TIcebergPartitionInfo info;
        info.__set_source_column_name(col_names[i]);
        info.__set_partition_column_name(col_names[i]);
        info.__set_transform_expr("identity");
        info.__set_partition_expr(make_slot_ref_expr(i, col_types[i]));
        part_infos.push_back(info);
    }
    TIcebergSchema iceberg_schema;
    iceberg_schema.__set_fields(schema_fields);
    t_iceberg_table.__set_columns(t_columns);
    t_iceberg_table.__set_iceberg_schema(iceberg_schema);
    t_iceberg_table.__set_partition_column_names(col_names);
    t_iceberg_table.__set_partition_info(part_infos);

    TTableDescriptor tdesc;
    tdesc.__set_icebergTable(t_iceberg_table);
    IcebergTableDescriptor* ice_table_desc = _pool.add(new IcebergTableDescriptor(tdesc, &_pool));
    tbl->get_tuple_descriptor(0)->set_table_desc(ice_table_desc);
    tbl->_tbl_desc_map[0] = ice_table_desc;

    auto context = std::make_shared<pipeline::PipelineBuilderContext>(_fragment_context.get(), 1, 1);

    TDataSink data_sink;
    data_sink.__set_type(TDataSinkType::ICEBERG_TABLE_SINK);
    TIcebergTableSink iceberg_table_sink;
    iceberg_table_sink.__set_location("/path/to/table");
    iceberg_table_sink.__set_tuple_id(0);
    iceberg_table_sink.__set_file_format("parquet");
    iceberg_table_sink.__set_is_static_partition_sink(true);
    data_sink.__set_iceberg_table_sink(iceberg_table_sink);

    TExpr cast_const_expr;
    TExprNode cast_node;
    cast_node.__set_node_type(TExprNodeType::CAST_EXPR);
    cast_node.__set_opcode(TExprOpcode::CAST);
    cast_node.__set_num_children(1);
    cast_node.__set_is_nullable(true);
    cast_node.__set_type(int_type.to_thrift());
    cast_node.__set_child_type(TPrimitiveType::VARCHAR);
    cast_node.__set_child_type_desc(varchar_type.to_thrift());
    cast_const_expr.nodes.push_back(cast_node);

    TExprNode lit_node;
    lit_node.__set_node_type(TExprNodeType::STRING_LITERAL);
    lit_node.__set_num_children(0);
    lit_node.__set_is_nullable(false);
    lit_node.__set_type(varchar_type.to_thrift());
    TStringLiteral str_lit;
    str_lit.__set_value("42");
    lit_node.__set_string_literal(str_lit);
    cast_const_expr.nodes.push_back(lit_node);

    std::vector<TExpr> output_exprs = {
            make_slot_ref_expr(0, int_type),
            make_slot_ref_expr(1, varchar_type),
            make_slot_ref_expr(2, date_type),
            cast_const_expr,
    };
    IcebergTableSink sink(&_pool, output_exprs);
    pipeline::OpFactories prev_operators{std::make_shared<pipeline::EmptySetOperatorFactory>(16, 16)};

    ASSERT_OK(decompose_iceberg_table_sink_to_pipeline(sink, prev_operators, data_sink, context.get()));

    pipeline::Pipeline* pl = const_cast<pipeline::Pipeline*>(context->last_pipeline());
    auto* connector_sink_factory = dynamic_cast<pipeline::ConnectorSinkOperatorFactory*>(pl->sink_operator_factory());
    auto* sink_ctx = get_iceberg_chunk_sink_context(connector_sink_factory);
    ASSERT_NE(sink_ctx, nullptr);
    ASSERT_EQ(sink_ctx->partition_evaluators.size(), 4);
    for (const auto& evaluator : sink_ctx->partition_evaluators) {
        ASSERT_OK(evaluator->init());
    }

    auto chunk = std::make_shared<Chunk>();
    auto int_col = Int32Column::create();
    int_col->append(123);
    chunk->append_column(std::move(int_col), 0);

    auto str_col = BinaryColumn::create();
    str_col->append(Slice("us-east"));
    chunk->append_column(std::move(str_col), 1);

    auto date_col = DateColumn::create();
    date_col->append(DateValue::create(2026, 3, 1));
    chunk->append_column(std::move(date_col), 2);

    auto placeholder_col = Int32Column::create();
    placeholder_col->append(0);
    chunk->append_column(std::move(placeholder_col), 3);

    ASSIGN_OR_ASSERT_FAIL(auto eval_int, sink_ctx->partition_evaluators[0]->evaluate(chunk.get()));
    ColumnViewer<TYPE_INT> int_viewer(eval_int);
    ASSERT_FALSE(int_viewer.is_null(0));
    EXPECT_EQ(123, int_viewer.value(0));

    ASSIGN_OR_ASSERT_FAIL(auto eval_str, sink_ctx->partition_evaluators[1]->evaluate(chunk.get()));
    ColumnViewer<TYPE_VARCHAR> str_viewer(eval_str);
    ASSERT_FALSE(str_viewer.is_null(0));
    EXPECT_EQ("us-east", str_viewer.value(0).to_string());

    ASSIGN_OR_ASSERT_FAIL(auto eval_date, sink_ctx->partition_evaluators[2]->evaluate(chunk.get()));
    ColumnViewer<TYPE_DATE> date_viewer(eval_date);
    ASSERT_FALSE(date_viewer.is_null(0));
    EXPECT_EQ(DateValue::create(2026, 3, 1), date_viewer.value(0));

    ASSIGN_OR_ASSERT_FAIL(auto eval_cast_int, sink_ctx->partition_evaluators[3]->evaluate(chunk.get()));
    ColumnViewer<TYPE_INT> cast_int_viewer(eval_cast_int);
    ASSERT_FALSE(cast_int_viewer.is_null(0));
    EXPECT_EQ(42, cast_int_viewer.value(0));
}

} // namespace starrocks
