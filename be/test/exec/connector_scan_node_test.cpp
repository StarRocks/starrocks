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

#include "exec/connector_scan_node.h"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <thread>

#include "base/testutil/assert.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "common/config_exec_fwd.h"
#include "common/config_metrics_fwd.h"
#include "common/metrics/process_metrics_registry.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/load/load_stream_mgr.h"
#include "compute_env/load/stream_load_pipe.h"
#include "compute_env/workgroup/priority_scan_task_queue.h"
#include "compute_env/workgroup/scan_executor.h"
#include "connector/connector_registry.h"
#include "connector/lake/lake_connector.h"
#include "exec/exec_env.h"
#include "exec/exec_factory.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/scan/connector_scan_io_tasks_mem_limiter.h"
#include "exec/pipeline/scan/connector_scan_operator.h"
#include "exec/pipeline/scan/morsel.h"
#include "exec/pipeline/scan/morsel_queue_factory.h"
#include "exec_primitive/pipeline/primitives/pipeline_metrics.h"
#include "exec_primitive/pipeline/runtime_filter_core_types.h"
#include "exec_primitive/pipeline/scan/dynamic_morsel_queue.h"
#include "exec_primitive/runtime_filter/runtime_filter_probe.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "storage/lake/rowset.h"
#include "storage/query/olap_morsel_queue.h"
#include "storage/query/split_scan_morsel.h"
#include "storage/rowset/rowid_range_option.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

class ConnectorScanNodeTest : public ::testing::Test {
public:
    void SetUp() override {
        config::enable_system_metrics = false;
        config::enable_metric_calculator = false;

        _mem_tracker = std::make_shared<MemTracker>(-1, "connector scan");
        _exec_env = ExecEnv::GetInstance();
        _exec_env->process_metrics_registry()->root_registry()->set_collect_hook_enabled(true);
    }
    void TearDown() override {}

protected:
    std::shared_ptr<RuntimeState> create_runtime_state();
    std::shared_ptr<RuntimeState> create_runtime_state(const TQueryOptions& query_options);

    DescriptorTbl* create_table_desc(RuntimeState* runtime_state, const std::vector<TypeDescriptor>& types);

    std::shared_ptr<TPlanNode> create_tplan_node_cloud();
    std::vector<TScanRangeParams> create_scan_ranges_cloud(size_t num);

    std::shared_ptr<TPlanNode> create_tplan_node_hive();
    std::vector<TScanRangeParams> create_scan_ranges_hive(size_t num);

    std::shared_ptr<TPlanNode> create_tplan_node_stream_load();
    std::vector<TScanRangeParams> create_scan_ranges_stream_load(RuntimeState* runtime_state,
                                                                 const std::vector<TypeDescriptor>& types,
                                                                 const UniqueId& load_id);

    std::shared_ptr<MemTracker> _mem_tracker = nullptr;
    ExecEnv* _exec_env = nullptr;
};

std::shared_ptr<RuntimeState> ConnectorScanNodeTest::create_runtime_state() {
    TQueryOptions query_options;
    return create_runtime_state(query_options);
}

std::shared_ptr<RuntimeState> ConnectorScanNodeTest::create_runtime_state(const TQueryOptions& query_options) {
    TUniqueId fragment_id;
    TQueryGlobals query_globals;
    std::shared_ptr<RuntimeState> runtime_state = std::make_shared<RuntimeState>(
            fragment_id, query_options, query_globals, &_exec_env->query_execution_services(), _exec_env);
    auto* fragment_dict_state = runtime_state->obj_pool()->add(new FragmentDictState());
    runtime_state->set_fragment_dict_state(fragment_dict_state);
    TUniqueId id;
    runtime_state->init_mem_trackers(id);
    return runtime_state;
}

DescriptorTbl* ConnectorScanNodeTest::create_table_desc(RuntimeState* runtime_state,
                                                        const std::vector<TypeDescriptor>& types) {
    /// Init DescriptorTable
    TDescriptorTableBuilder desc_tbl_builder;
    TTupleDescriptorBuilder tuple_desc_builder;
    for (auto& t : types) {
        TSlotDescriptorBuilder slot_desc_builder;
        slot_desc_builder.type(t).length(t.len).precision(t.precision).scale(t.scale).nullable(true);
        tuple_desc_builder.add_slot(slot_desc_builder.build());
    }
    tuple_desc_builder.build(&desc_tbl_builder);

    DescriptorTbl* tbl = nullptr;
    CHECK(DescriptorTbl::create(runtime_state, runtime_state->obj_pool(), desc_tbl_builder.desc_tbl(), &tbl,
                                config::vector_chunk_size)
                  .ok());

    runtime_state->set_desc_tbl(tbl);
    return tbl;
}

std::shared_ptr<TPlanNode> ConnectorScanNodeTest::create_tplan_node_cloud() {
    std::vector<::starrocks::TTupleId> tuple_ids{0};

    auto tnode = std::make_shared<TPlanNode>();
    tnode->__set_node_id(1);
    tnode->__set_node_type(TPlanNodeType::LAKE_SCAN_NODE);
    tnode->__set_row_tuples(tuple_ids);
    tnode->__set_limit(-1);

    TConnectorScanNode connector_scan_node;
    connector_scan_node.connector_name = connector::Connector::LAKE;
    tnode->__set_connector_scan_node(connector_scan_node);

    return tnode;
}

std::vector<TScanRangeParams> ConnectorScanNodeTest::create_scan_ranges_cloud(size_t num) {
    std::vector<TScanRangeParams> scan_ranges;

    for (int i = 0; i < num; i++) {
        TInternalScanRange internal_scan_range;
        internal_scan_range.__set_tablet_id(i);
        internal_scan_range.__set_version("1");

        TScanRange scan_range;
        scan_range.__set_internal_scan_range(internal_scan_range);

        TScanRangeParams param;
        param.__set_scan_range(scan_range);
        scan_ranges.emplace_back(param);
    }

    return scan_ranges;
}

TEST_F(ConnectorScanNodeTest, PublishesScanNodeHintsToDataSourceProvider) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types{TYPE_INT_DESC};
    auto* descs = create_table_desc(runtime_state.get(), types);
    auto tnode = create_tplan_node_cloud();
    auto scan_node = std::make_shared<ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);

    ASSERT_OK(scan_node->init(*tnode, runtime_state.get()));
    auto* provider = scan_node->data_source_provider();
    ASSERT_NE(nullptr, provider);
    ASSERT_GT(scan_node->estimated_scan_row_bytes(), 0);
    ASSERT_EQ(scan_node->estimated_scan_row_bytes(), provider->estimated_scan_row_bytes());
    ASSERT_FALSE(provider->is_filtered_above_iterator());

    ScanNode* base_scan_node = scan_node.get();
    base_scan_node->set_filtered_above_iterator(true);
    ASSERT_TRUE(provider->is_filtered_above_iterator());
}

TEST_F(ConnectorScanNodeTest, test_convert_scan_range_to_morsel_queue_factory_cloud) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);
    auto tnode = create_tplan_node_cloud();
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    ASSERT_OK(scan_node->init(*tnode, runtime_state.get()));

    bool enable_tablet_internal_parallel = false;
    auto tablet_internal_parallel_mode = TTabletInternalParallelMode::type::AUTO;
    std::map<int32_t, std::vector<TScanRangeParams>> no_scan_ranges_per_driver_seq;

    // dop is 1 and not so much morsels
    int pipeline_dop = 1;
    auto scan_ranges = create_scan_ranges_cloud(1);
    ASSIGN_OR_ABORT(auto morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode));
    ASSERT_TRUE(morsel_queue_factory->is_shared());

    // dop is 2 and not so much morsels
    pipeline_dop = 2;
    scan_ranges = create_scan_ranges_cloud(pipeline_dop * scan_node->io_tasks_per_scan_operator());
    ASSIGN_OR_ABORT(morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode, false));
    ASSERT_FALSE(morsel_queue_factory->is_shared());

    // dop is 2 and not so much morsels but enable shared scan
    ASSIGN_OR_ABORT(morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode, true));
    ASSERT_TRUE(morsel_queue_factory->is_shared());

    // dop is 2 and so much morsels
    pipeline_dop = 2;
    scan_ranges = create_scan_ranges_cloud(pipeline_dop * scan_node->io_tasks_per_scan_operator() + 1);
    ASSIGN_OR_ABORT(morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode));
    ASSERT_TRUE(morsel_queue_factory->is_shared());
}

TEST_F(ConnectorScanNodeTest, lake_morsel_queue_builder_preserves_olap_capability) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);
    auto tnode = create_tplan_node_cloud();
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    ASSERT_OK(scan_node->init(*tnode, runtime_state.get()));

    auto scan_ranges = create_scan_ranges_cloud(1);
    ASSIGN_OR_ABORT(auto builder, scan_node->convert_scan_range_to_morsel_queue_builder(
                                          scan_ranges, scan_node->id(), 1,
                                          /*enable_tablet_internal_parallel=*/false,
                                          TTabletInternalParallelMode::type::AUTO, scan_ranges.size()));
    ASSIGN_OR_ABORT(auto queue, builder->build());
    ASSERT_EQ(pipeline::MorselQueue::Type::DYNAMIC, queue->type());
    ASSERT_NE(nullptr, dynamic_cast<pipeline::OlapMorselQueue*>(queue.get()));
}

std::shared_ptr<TPlanNode> ConnectorScanNodeTest::create_tplan_node_hive() {
    std::vector<::starrocks::TTupleId> tuple_ids{0};

    auto tnode = std::make_shared<TPlanNode>();
    tnode->__set_node_id(1);
    tnode->__set_node_type(TPlanNodeType::HDFS_SCAN_NODE);
    tnode->__set_row_tuples(tuple_ids);
    tnode->__set_limit(-1);

    TConnectorScanNode connector_scan_node;
    connector_scan_node.connector_name = connector::Connector::HIVE;
    tnode->__set_connector_scan_node(connector_scan_node);

    return tnode;
}

std::vector<TScanRangeParams> ConnectorScanNodeTest::create_scan_ranges_hive(size_t num) {
    std::vector<TScanRangeParams> scan_ranges;

    for (int i = 0; i < num; i++) {
        THdfsScanRange hdfs_scan_range;
        hdfs_scan_range.__set_full_path("file");
        hdfs_scan_range.__set_offset(i);
        hdfs_scan_range.__set_length(1);

        TScanRange scan_range;
        scan_range.__set_hdfs_scan_range(hdfs_scan_range);

        TScanRangeParams param;
        param.__set_scan_range(scan_range);
        scan_ranges.emplace_back(param);
    }

    return scan_ranges;
}

TEST_F(ConnectorScanNodeTest, test_convert_scan_range_to_morsel_queue_factory_hive) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);
    auto tnode = create_tplan_node_hive();
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    ASSERT_OK(scan_node->init(*tnode, runtime_state.get()));

    bool enable_tablet_internal_parallel = false;
    auto tablet_internal_parallel_mode = TTabletInternalParallelMode::type::AUTO;
    std::map<int32_t, std::vector<TScanRangeParams>> no_scan_ranges_per_driver_seq;

    // dop is 1 and not so much morsels
    int pipeline_dop = 1;
    auto scan_ranges = create_scan_ranges_hive(1);
    ASSIGN_OR_ABORT(auto morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode));
    ASSERT_TRUE(morsel_queue_factory->is_shared());

    // dop is 2 and not so much morsels
    pipeline_dop = 2;
    scan_ranges = create_scan_ranges_hive(pipeline_dop * scan_node->io_tasks_per_scan_operator());
    ASSIGN_OR_ABORT(morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode));
    ASSERT_TRUE(morsel_queue_factory->is_shared());

    // dop is 2 and so much morsels
    pipeline_dop = 2;
    scan_ranges = create_scan_ranges_hive(pipeline_dop * scan_node->io_tasks_per_scan_operator() + 1);
    ASSIGN_OR_ABORT(morsel_queue_factory,
                    scan_node->convert_scan_range_to_morsel_queue_factory(
                            scan_ranges, no_scan_ranges_per_driver_seq, scan_node->id(), pipeline_dop, false,
                            enable_tablet_internal_parallel, tablet_internal_parallel_mode));
    ASSERT_TRUE(morsel_queue_factory->is_shared());
}

TEST_F(ConnectorScanNodeTest, hive_morsel_queue_builder_uses_generic_dynamic_queue) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);
    auto tnode = create_tplan_node_hive();
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    ASSERT_OK(scan_node->init(*tnode, runtime_state.get()));

    auto scan_ranges = create_scan_ranges_hive(1);
    ASSIGN_OR_ABORT(auto builder, scan_node->convert_scan_range_to_morsel_queue_builder(
                                          scan_ranges, scan_node->id(), 1,
                                          /*enable_tablet_internal_parallel=*/false,
                                          TTabletInternalParallelMode::type::AUTO, scan_ranges.size()));
    ASSIGN_OR_ABORT(auto queue, builder->build());
    ASSERT_EQ(pipeline::MorselQueue::Type::DYNAMIC, queue->type());
    ASSERT_EQ(nullptr, dynamic_cast<pipeline::OlapMorselQueue*>(queue.get()));
}

std::shared_ptr<TPlanNode> ConnectorScanNodeTest::create_tplan_node_stream_load() {
    std::vector<::starrocks::TTupleId> tuple_ids{0};

    auto tnode = std::make_shared<TPlanNode>();
    tnode->__set_node_id(1);
    tnode->__set_node_type(TPlanNodeType::FILE_SCAN_NODE);
    tnode->__set_row_tuples(tuple_ids);
    tnode->__set_limit(-1);

    TConnectorScanNode connector_scan_node;
    connector_scan_node.connector_name = connector::Connector::FILE;
    tnode->__set_connector_scan_node(connector_scan_node);

    return tnode;
}

std::vector<TScanRangeParams> ConnectorScanNodeTest::create_scan_ranges_stream_load(
        RuntimeState* runtime_state, const std::vector<TypeDescriptor>& types, const UniqueId& load_id) {
    ObjectPool* object_pool = runtime_state->obj_pool();
    TBrokerScanRangeParams* params = object_pool->add(new TBrokerScanRangeParams());
    params->strict_mode = true;
    params->dest_tuple_id = 0;
    params->src_tuple_id = 0;
    for (int i = 0; i < types.size(); i++) {
        params->expr_of_dest_slot[i] = TExpr();
        params->expr_of_dest_slot[i].nodes.emplace_back();
        params->expr_of_dest_slot[i].nodes[0].__set_type(types[i].to_thrift());
        params->expr_of_dest_slot[i].nodes[0].__set_node_type(TExprNodeType::SLOT_REF);
        params->expr_of_dest_slot[i].nodes[0].__set_is_nullable(true);
        params->expr_of_dest_slot[i].nodes[0].__set_slot_ref(TSlotRef());
        params->expr_of_dest_slot[i].nodes[0].slot_ref.__set_slot_id(i);
    }
    for (int i = 0; i < types.size(); i++) {
        params->src_slot_ids.emplace_back(i);
    }

    std::vector<TBrokerRangeDesc>* ranges = object_pool->add(new vector<TBrokerRangeDesc>());
    TBrokerRangeDesc* range = object_pool->add(new TBrokerRangeDesc());
    range->__set_load_id(load_id.to_thrift());
    range->__set_file_type(TFileType::FILE_STREAM);
    range->__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
    params->__set_multi_row_delimiter("\n");
    params->__set_multi_column_separator("\t");
    range->__set_path("Invalid Path");
    range->__set_start_offset(0);
    range->__set_size(-1);
    range->__set_num_of_columns_from_file(types.size());
    ranges->push_back(*range);

    TBrokerScanRange* broker_scan_range = object_pool->add(new TBrokerScanRange());
    broker_scan_range->params = *params;
    broker_scan_range->ranges = *ranges;

    TScanRange scan_range;
    scan_range.__set_broker_scan_range(*broker_scan_range);

    TScanRangeParams param;
    param.__set_scan_range(scan_range);

    return std::vector<TScanRangeParams>{param};
}

TEST_F(ConnectorScanNodeTest, test_stream_load_thread_pool) {
    // 1. create StreamLoadPipe
    auto load_id = UniqueId::gen_uid();
    auto pipe = std::make_shared<StreamLoadPipe>(1024 * 1024, 64 * 1024);
    DeferOp remove_pipe([&]() { _exec_env->load_stream_mgr()->remove(load_id); });
    ASSERT_OK(_exec_env->load_stream_mgr()->put(load_id, pipe));

    // 2. create ConnectorScanNode
    TQueryOptions query_options;
    query_options.query_type = TQueryType::LOAD;
    query_options.load_job_type = TLoadJobType::STREAM_LOAD;
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state(query_options);
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    types.emplace_back(TYPE_VARCHAR);
    auto* descs = create_table_desc(runtime_state.get(), types);
    auto tnode = create_tplan_node_stream_load();
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    DeferOp close_scan([&]() { scan_node->close(runtime_state.get()); });
    std::vector<TScanRangeParams> scan_ranges = create_scan_ranges_stream_load(runtime_state.get(), types, load_id);
    ASSERT_OK(scan_node->set_scan_ranges(scan_ranges));
    ASSERT_OK(scan_node->init(*tnode, runtime_state.get()));
    ASSERT_OK(scan_node->prepare(runtime_state.get()));
    ASSERT_OK(scan_node->open(runtime_state.get()));

    // 3. run the stream load
    std::string csv_data = "1\ttest";
    ASSERT_OK(pipe->append(csv_data.c_str(), csv_data.size()));
    ASSERT_OK(pipe->finish());

    bool done = false;
    auto chunk = std::make_shared<Chunk>();
    ASSERT_OK(scan_node->get_next(runtime_state.get(), &chunk, &done));
    ASSERT_EQ(1, chunk->num_rows());
    DatumTuple tuple = chunk->get(0);
    ASSERT_EQ(1, tuple.get(0).get_int32());
    ASSERT_EQ("test", tuple.get(1).get_slice());
    ASSERT_TRUE(scan_node->use_stream_load_thread_pool());
}

TEST_F(ConnectorScanNodeTest, missing_connector_returns_unknown_error) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    auto tnode = create_tplan_node_hive();
    tnode->connector_scan_node.connector_name = "__missing_connector__";
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);

    auto status = scan_node->init(*tnode, runtime_state.get());
    ASSERT_TRUE(status.is_unknown()) << status;
    ASSERT_NE(status.message().find("Unknown connector: __missing_connector__"), std::string::npos);
}

// When FE sets catalog_type explicitly, use it.
TEST_F(ConnectorScanNodeTest, test_catalog_type_with_explicit_value) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    auto tnode = std::make_shared<TPlanNode>();
    tnode->__set_node_id(1);
    tnode->__set_node_type(TPlanNodeType::HDFS_SCAN_NODE);
    std::vector<::starrocks::TTupleId> tuple_ids{0};
    tnode->__set_row_tuples(tuple_ids);
    tnode->__set_limit(-1);
    TConnectorScanNode connector_scan_node;
    connector_scan_node.connector_name = connector::Connector::HIVE;
    connector_scan_node.__set_catalog_type("iceberg");
    tnode->__set_connector_scan_node(connector_scan_node);

    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    ASSERT_EQ("iceberg", scan_node->catalog_type());
}

// When FE does not set catalog_type (rolling upgrade), catalog_type should be empty
// so that BE skips catalog metrics rather than reporting wrong values.
TEST_F(ConnectorScanNodeTest, test_catalog_type_empty_without_fe_value) {
    std::shared_ptr<RuntimeState> runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    auto tnode = create_tplan_node_hive();
    auto scan_node = std::make_shared<starrocks::ConnectorScanNode>(runtime_state->obj_pool(), *tnode, *descs);
    ASSERT_TRUE(scan_node->catalog_type().empty());
}

// ExecFactory tests: verify make_connector_scan_node correctly copies catalog_type
// and each scan node case routes to the right connector.

// HDFS_SCAN_NODE with pre-set catalog_type: covers make_connector_scan_node copy path
// (exec_factory.cpp lines 163, 167) and the HDFS case (line 275).
TEST_F(ConnectorScanNodeTest, test_exec_factory_hdfs_preserves_catalog_type) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::HDFS_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    TConnectorScanNode csn;
    csn.connector_name = connector::Connector::HIVE;
    csn.__set_catalog_type("hive");
    tnode.__set_connector_scan_node(csn);

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("hive", scan->catalog_type());
}

// LAKE_SCAN_NODE without catalog_type: BE should default to "default"
// (exec_factory.cpp lines 311-314).
TEST_F(ConnectorScanNodeTest, test_exec_factory_lake_defaults_to_default_catalog_type) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::LAKE_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    // No connector_scan_node set — BE must default catalog_type to "default".

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("default", scan->catalog_type());
}

// LAKE_SCAN_NODE with pre-set catalog_type from FE: BE must not overwrite it.
// (exec_factory.cpp line 311, 312 branch not taken since catalog_type already set).
TEST_F(ConnectorScanNodeTest, test_exec_factory_lake_preserves_catalog_type_when_fe_sets_it) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::LAKE_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    TConnectorScanNode csn;
    csn.connector_name = connector::Connector::LAKE;
    csn.__set_catalog_type("default");
    tnode.__set_connector_scan_node(csn);

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("default", scan->catalog_type());
}

// JDBC_SCAN_NODE: covers exec_factory.cpp line 305.
TEST_F(ConnectorScanNodeTest, test_exec_factory_jdbc_scan_node) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::JDBC_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    TConnectorScanNode csn;
    csn.connector_name = connector::Connector::JDBC;
    csn.__set_catalog_type("jdbc");
    tnode.__set_connector_scan_node(csn);

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("jdbc", scan->catalog_type());
}

// ES_HTTP_SCAN_NODE: covers exec_factory.cpp line 293.
TEST_F(ConnectorScanNodeTest, test_exec_factory_es_scan_node) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::ES_HTTP_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    TConnectorScanNode csn;
    csn.connector_name = connector::Connector::ES;
    csn.__set_catalog_type("elasticsearch");
    tnode.__set_connector_scan_node(csn);

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("elasticsearch", scan->catalog_type());
}

// MYSQL_SCAN_NODE: covers exec_factory.cpp line 281.
TEST_F(ConnectorScanNodeTest, test_exec_factory_mysql_scan_node) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::MYSQL_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    TConnectorScanNode csn;
    csn.connector_name = connector::Connector::MYSQL;
    csn.__set_catalog_type("mysql");
    tnode.__set_connector_scan_node(csn);

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("mysql", scan->catalog_type());
}

// BENCHMARK_SCAN_NODE: covers exec_factory.cpp line 287.
TEST_F(ConnectorScanNodeTest, test_exec_factory_benchmark_scan_node) {
    auto runtime_state = create_runtime_state();
    std::vector<TypeDescriptor> types;
    types.emplace_back(TYPE_INT);
    auto* descs = create_table_desc(runtime_state.get(), types);

    TPlanNode tnode;
    tnode.__set_node_id(1);
    tnode.__set_node_type(TPlanNodeType::BENCHMARK_SCAN_NODE);
    std::vector<TTupleId> tuple_ids{0};
    tnode.__set_row_tuples(tuple_ids);
    tnode.__set_limit(-1);
    TConnectorScanNode csn;
    csn.connector_name = connector::Connector::BENCHMARK;
    csn.__set_catalog_type("default");
    tnode.__set_connector_scan_node(csn);

    TPlan plan;
    plan.nodes.push_back(tnode);

    ExecNode* root = nullptr;
    ASSERT_OK(ExecFactory::create_tree(runtime_state.get(), runtime_state->obj_pool(), plan, *descs, &root));
    ASSERT_NE(nullptr, root);
    auto* scan = static_cast<ConnectorScanNode*>(root);
    ASSERT_EQ("default", scan->catalog_type());
}

// These controls exercise registration boundaries with prepared operators and empty real queues.
// The asynchronous grouped fixture below separately covers reader and split-publication lifetimes.
class ConnectorInputScopeTest : public ConnectorScanNodeTest {
protected:
    void init(bool shared_output = false, bool shared_queue = false, bool random_split = false) {
        TQueryOptions options;
        options.__set_connector_io_tasks_per_scan_operator(2);
        state = create_runtime_state(options);
        query = std::make_shared<pipeline::QueryContext>();
        _mem_tracker = std::make_shared<MemTracker>(2L << 30, "connector input scope parent");
        query->init_mem_tracker(1L << 30, _mem_tracker.get());
        query->query_runtime_state().extend_query_lifetime();
        query->attach_to_runtime_state(state.get());
        auto* desc = create_table_desc(state.get(), {TypeDescriptor(TYPE_BIGINT)});
        auto plan = create_tplan_node_cloud();
        node = std::make_shared<ConnectorScanNode>(state->obj_pool(), *plan, *desc);
        ASSERT_OK(node->init(*plan, state.get()));
        node->enable_shared_scan(shared_output); // Buffer routing is fixed by the factory constructor.
        if (shared_queue) {
            queues = std::make_unique<pipeline::SharedMorselQueueFactory>(
                    std::make_unique<pipeline::DynamicMorselQueue>(pipeline::Morsels{}, false), 2);
        } else {
            std::map<int, pipeline::MorselQueuePtr> individual_queues;
            for (int driver = 0; driver < 2; ++driver) {
                individual_queues[driver] = std::make_unique<pipeline::DynamicMorselQueue>(pipeline::Morsels{}, false);
            }
            queues = std::make_unique<pipeline::IndividualMorselQueueFactory>(std::move(individual_queues),
                                                                              random_split, random_split);
        }
        factory = std::make_shared<pipeline::ConnectorScanOperatorFactory>(
                1, node.get(), state.get(), 2,
                std::make_unique<pipeline::DynamicChunkBufferLimiter>(64, 64, 1L << 26, 1));
        factory->set_morsel_queue_factory(queues.get());
        factory->set_degree_of_parallelism(2);
        auto* arb = query->query_runtime_state().connector_scan_operator_mem_share_arbitrator();
        factory->set_mem_share_arb(arb);
        factory->set_scan_mem_limit(arb->scan_mem_limit);
        factory->set_data_source_mem_bytes(connector::DataSourceProvider::MIN_DATA_SOURCE_MEM_BYTES);
        factory->set_chunk_source_mem_bytes(connector::DataSourceProvider::MIN_DATA_SOURCE_MEM_BYTES);
        if (before_prepare) {
            before_prepare();
        }
        ASSERT_OK(factory->prepare(state.get()));
        std::unique_ptr<ThreadPool> pool;
        ASSERT_OK(ThreadPoolBuilder("connector_input_scope").set_min_threads(0).set_max_threads(1).build(&pool));
        executor = std::make_unique<workgroup::ScanExecutor>(
                std::move(pool), std::make_unique<workgroup::PriorityScanTaskQueue>(100), &metrics);
        executor->initialize(1);
        op = std::static_pointer_cast<pipeline::ConnectorScanOperator>(factory->create(2, 1));
        op->add_morsel_queue(queues->create(1));
        op->set_scan_executor(executor.get());
        op->set_query_ctx(query);
        if (op_observer != nullptr) {
            op->set_observer(op_observer);
        }
        ASSERT_OK(op->prepare(state.get()));
        ASSERT_TRUE(queues->create(1)->empty());
        ASSERT_FALSE(queues->create(1)->has_more());
        ASSERT_EQ(0, op->_num_running_io_tasks.load());
        ASSERT_TRUE(op->_get_scan_status().ok());
        ASSERT_TRUE(factory->get_chunk_buffer().empty(1));
        ASSERT_TRUE(op->is_finished());
    }
    void TearDown() override {
        if (executor != nullptr) executor->close();
        if (op != nullptr) {
            ASSERT_OK(op->set_finishing(state.get()));
            op->close(state.get());
        }
        op.reset();
        if (factory != nullptr) {
            EXPECT_TRUE(factory->get_active_inputs().empty());
            factory->close(state.get());
        }
        if (query != nullptr) {
            EXPECT_EQ(0, query->connector_scan_mem_tracker()->consumption());
            EXPECT_EQ(0, query->mem_tracker()->consumption());
        }
        factory.reset();
        queues.reset();
        ConnectorScanNodeTest::TearDown();
    }
    void check_foreign_source() {
        factory->attach_shared_input(0, 0);
        {
            DeferOp detach([&] { factory->detach_shared_input(0, 0); });
            EXPECT_FALSE(op->is_finished());
        }
        EXPECT_TRUE(op->is_finished());
    }

    std::shared_ptr<RuntimeState> state;
    pipeline::QueryContextPtr query;
    std::shared_ptr<ConnectorScanNode> node;
    pipeline::MorselQueueFactoryPtr queues;
    std::shared_ptr<pipeline::ConnectorScanOperatorFactory> factory;
    pipeline::ScanExecutorMetrics metrics;
    std::unique_ptr<workgroup::ScanExecutor> executor;
    std::shared_ptr<pipeline::ConnectorScanOperator> op;
    // Runs before the factory is prepared, and observes the operator from its prepare on.
    std::function<void()> before_prepare;
    pipeline::PipelineObserver* op_observer = nullptr;
};

TEST_F(ConnectorInputScopeTest, OwnRegisteredSourcePreventsEos) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    const int last_slot = node->io_tasks_per_scan_operator() - 1;
    factory->attach_shared_input(1, last_slot);
    {
        DeferOp detach([&] { factory->detach_shared_input(1, last_slot); });
        EXPECT_FALSE(op->is_finished());
    }
    EXPECT_TRUE(op->is_finished());
}

TEST_F(ConnectorInputScopeTest, DirectOutputSharedQueueWaitsForForeignSource) {
    init(false, true);
    ASSERT_FALSE(HasFatalFailure());
    check_foreign_source();
}

TEST_F(ConnectorInputScopeTest, SharedOutputWaitsForForeignSource) {
    init(true, true);
    ASSERT_FALSE(HasFatalFailure());
    check_foreign_source();
}

TEST_F(ConnectorInputScopeTest, RandomSplitRoutingWaitsForForeignSource) {
    init(false, false, true);
    ASSERT_FALSE(HasFatalFailure());
    check_foreign_source();
}

namespace {
class CountingSourceObserver final : public pipeline::PipelineObserver {
public:
    void source_trigger() override { ++source_triggers; }
    void sink_trigger() override {}
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    std::string debug_string() const override { return "counting"; }
    int source_triggers = 0;
};

// A split source that has not reached EOS: it reports itself to the morsel queues only when closed.
class ReportOnCloseSplitSource final : public pipeline::ChunkSource {
public:
    ReportOnCloseSplitSource(pipeline::ScanOperator* op, RuntimeProfile* profile, pipeline::BalancedChunkBuffer& buffer)
            : pipeline::ChunkSource(op, profile, nullptr, buffer) {}
    void close(RuntimeState* state) override {
        ASSERT_OK(down_cast<pipeline::ConnectorScanOperator*>(_scan_op)->mark_split_source_morsel_finished());
    }

protected:
    Status _read_chunk(RuntimeState* state, ChunkPtr* chunk) override { return Status::EndOfFile(""); }
};
} // namespace

// LIMIT finishes the sibling driver before its split source reaches EOS. Its set_finishing() closes the idle split
// source, which reports it and clears has_more_from_split. The parked driver's scan is finished from then on, so
// closing the last split source must wake it, or the query waits until it times out.
TEST_F(ConnectorInputScopeTest, ClosingLastSplitSourceWakesParkedSibling) {
    init(false, false, true);
    ASSERT_FALSE(HasFatalFailure());
    queues->add_split_source_morsels(1);
    ASSERT_FALSE(op->is_finished());

    auto sibling = std::static_pointer_cast<pipeline::ConnectorScanOperator>(factory->create(2, 0));
    sibling->add_morsel_queue(queues->create(0));
    sibling->set_scan_executor(executor.get());
    sibling->set_query_ctx(query);
    ASSERT_OK(sibling->prepare(state.get()));
    sibling->_chunk_sources[0] = std::make_shared<ReportOnCloseSplitSource>(
            sibling.get(), sibling->_unique_metrics.get(), factory->get_chunk_buffer());

    CountingSourceObserver parked;
    state->set_enable_event_scheduler(true);
    factory->observes().add_observer(state.get(), &parked);
    DeferOp detach([&] { factory->observes().detach_observers(); });
    ASSERT_OK(sibling->set_finishing(state.get()));

    EXPECT_TRUE(op->is_finished());
    EXPECT_EQ(1, parked.source_triggers);
    sibling->close(state.get());
}

// As above, but an IO task is still running on the split source when LIMIT finishes the sibling driver, so the split
// source reports only when it is closed. The report runs under _task_mutex; the wake-up follows it after the lock.
TEST_F(ConnectorInputScopeTest, ClosingLastSplitSourceOnCloseWakesParkedSibling) {
    init(false, false, true);
    ASSERT_FALSE(HasFatalFailure());
    queues->add_split_source_morsels(1);
    ASSERT_FALSE(op->is_finished());

    auto sibling = std::static_pointer_cast<pipeline::ConnectorScanOperator>(factory->create(2, 0));
    sibling->add_morsel_queue(queues->create(0));
    sibling->set_scan_executor(executor.get());
    sibling->set_query_ctx(query);
    ASSERT_OK(sibling->prepare(state.get()));
    sibling->_chunk_sources[0] = std::make_shared<ReportOnCloseSplitSource>(
            sibling.get(), sibling->_unique_metrics.get(), factory->get_chunk_buffer());
    sibling->_is_io_task_running[0] = true;
    ASSERT_OK(sibling->set_finishing(state.get()));
    ASSERT_FALSE(op->is_finished());

    CountingSourceObserver parked;
    state->set_enable_event_scheduler(true);
    factory->observes().add_observer(state.get(), &parked);
    DeferOp detach([&] { factory->observes().detach_observers(); });
    sibling->_is_io_task_running[0] = false;
    sibling->close(state.get());

    EXPECT_TRUE(op->is_finished());
    EXPECT_EQ(1, parked.source_triggers);
}

// A scan held at the TopN back-pressure IO limit parks while nothing is buffered. The TopN RF lifting that limit must
// wake it, since the RF descriptor skips precondition waiting, and only once, since the TopN sink republishes the RF
// on every chunk.
class TopnRfWakeupTest : public ConnectorInputScopeTest {
protected:
    void init_with_topn_rf() {
        before_prepare = [this] {
            TRuntimeFilterDescription desc;
            desc.__set_filter_id(1);
            desc.__set_has_remote_targets(false);
            desc.__set_build_plan_node_id(2);
            desc.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);
            desc.__isset.plan_node_id_to_target_expr = true;
            desc.plan_node_id_to_target_expr.emplace(1,
                                                     ExprsTestHelper::create_column_ref_t_expr<TYPE_BIGINT>(1, true));
            topn_rf_desc = state->obj_pool()->add(new RuntimeFilterProbeDescriptor());
            ASSERT_OK(topn_rf_desc->init(state->obj_pool(), desc, 1, state.get()));
            RuntimeFilterProbeCollector collector;
            collector.add_descriptor(topn_rf_desc);
            factory->init_runtime_filter(
                    nullptr, {}, {}, node->record_desc(),
                    std::make_shared<pipeline::RefCountedRuntimeFilterProbeCollector>(1, std::move(collector)), {}, {});
            state->set_enable_event_scheduler(true);
        };
        op_observer = &observer;
        init();
        ASSERT_FALSE(HasFatalFailure());
        ASSERT_NE(nullptr, op->_topn_filter_back_pressure);
        ASSERT_EQ(1, op->_topn_back_pressure_io_task_limit());
        state->set_fragment_prepared(true);
        topn_rf = state->obj_pool()->add(new ComposedRuntimeBloomFilter<TYPE_BIGINT>());
    }

    CountingSourceObserver observer;
    RuntimeFilterProbeDescriptor* topn_rf_desc = nullptr;
    RuntimeFilter* topn_rf = nullptr;
};

TEST_F(TopnRfWakeupTest, ParkedScanIsWokenOnceWhenTheFilterLiftsTheLimit) {
    init_with_topn_rf();
    ASSERT_FALSE(HasFatalFailure());
    // One IO task runs and nothing is buffered: under the limit the driver parks instead of pulling nothing.
    op->_num_running_io_tasks = 1;
    DeferOp reset([&] { op->_num_running_io_tasks = 0; });
    ASSERT_FALSE(op->is_running_all_io_tasks());
    EXPECT_FALSE(op->has_output());
    EXPECT_EQ(0, observer.source_triggers);

    topn_rf_desc->set_runtime_filter(topn_rf);
    EXPECT_EQ(1, observer.source_triggers);
    EXPECT_EQ(0, op->_topn_back_pressure_io_task_limit());
    topn_rf_desc->set_runtime_filter(topn_rf);
    EXPECT_EQ(1, observer.source_triggers);
}

TEST_F(TopnRfWakeupTest, UnparkedScanIsNotWokenByTheFilter) {
    init_with_topn_rf();
    ASSERT_FALSE(HasFatalFailure());
    topn_rf_desc->set_runtime_filter(topn_rf);
    EXPECT_EQ(0, observer.source_triggers);
    EXPECT_EQ(0, op->_topn_back_pressure_io_task_limit());
}

TEST_F(ConnectorInputScopeTest, UnknownQueueFactoryWaitsForForeignSource) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    factory->set_morsel_queue_factory(nullptr);
    DeferOp restore([&] { factory->set_morsel_queue_factory(queues.get()); });
    check_foreign_source();
}

TEST_F(ConnectorInputScopeTest, EmptyFinalChunkPreventsEos) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    auto final_chunk = std::make_shared<Chunk>();
    final_chunk->owner_info().set_owner_id(77, true);
    ASSERT_EQ(1, factory->get_chunk_buffer().put(1, final_chunk, nullptr));
    EXPECT_FALSE(op->is_finished());
    auto result = op->pull_chunk(state.get());
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_NE(nullptr, result.value());
    EXPECT_TRUE(result.value()->is_empty());
    EXPECT_TRUE(result.value()->owner_info().is_last_chunk());
    EXPECT_TRUE(op->is_finished());
}

namespace {
// Only leaf I/O is controlled here. Queue pickup, source retention, split publication,
// buffer routing, status propagation and EOS all use the production implementation.
struct GroupedLeafIO {
    std::mutex mutex;
    std::condition_variable cv;
    bool release_roots = false;
    bool release_children = false;
    int blocked_driver = -1;
    bool release_blocked_driver = false;
    Status root_status = Status::OK();
    Status child_status = Status::OK();
    int roots_entered = 0;
    int children_entered = 0;
    int opened = 0;
    int closed = 0;
    int child_sequence[2] = {};
    std::vector<std::pair<int, TScanRange>> inputs;
    std::vector<std::weak_ptr<RowidRangeOption>> child_ranges;

    void release_all() {
        std::lock_guard lock(mutex);
        release_roots = release_children = true;
        release_blocked_driver = true;
        cv.notify_all();
    }
};

class GroupedLeafDataSource final : public connector::DataSource {
public:
    GroupedLeafDataSource(std::shared_ptr<GroupedLeafIO> io, TScanRange range)
            : _io(std::move(io)), _range(std::move(range)) {}
    std::string name() const override { return "GroupedLifecycleLeaf"; }
    Status open(RuntimeState*) override {
        std::lock_guard lock(_io->mutex);
        ++_io->opened;
        int driver = runtime_membership_filter_eval_context.driver_sequence;
        _io->inputs.emplace_back(driver, _range);
        if (_split_context != nullptr) _marker = 100 * driver + ++_io->child_sequence[driver];
        return Status::OK();
    }
    Status get_next(RuntimeState* state, ChunkPtr* chunk) override {
        const bool child = _split_context != nullptr;
        if (_read) return Status::EndOfFile("");
        _read = true;
        std::unique_lock lock(_io->mutex);
        ++(child ? _io->children_entered : _io->roots_entered);
        _io->cv.notify_all();
        const int driver = runtime_membership_filter_eval_context.driver_sequence;
        if (!_io->cv.wait_for(lock, std::chrono::seconds(10), [&] {
                const bool released = child ? _io->release_children : _io->release_roots;
                return released && (driver != _io->blocked_driver || _io->release_blocked_driver);
            })) {
            return Status::InternalError("test leaf I/O latch timed out");
        }
        if (state->is_cancelled()) return Status::Cancelled("held grouped read cancelled");
        const auto& status = child ? _io->child_status : _io->root_status;
        if (status.is_mem_limit_exceeded()) {
            // Fail a real query memory check at the controlled leaf allocation boundary.
            auto* tracker = state->query_runtime_state()->query_mem_tracker();
            const auto bytes = tracker->limit() + 1;
            tracker->consume(bytes);
            DeferOp release([&] { tracker->release(bytes); });
            return tracker->check_mem_limit("grouped leaf allocation");
        }
        RETURN_IF_ERROR(status);
        if (!child) return Status::EndOfFile("");
        auto column = Int64Column::create();
        column->append(_marker);
        *chunk = std::make_shared<Chunk>();
        (*chunk)->append_column(std::move(column), 0);
        _rows = 1;
        return Status::OK();
    }
    void get_split_tasks(std::vector<pipeline::ScanSplitContextPtr>* tasks) override {
        if (_split_context != nullptr || _published) return;
        _published = true;
        std::lock_guard lock(_io->mutex);
        for (int i = 0; i < 2; ++i) {
            auto child = std::make_unique<pipeline::LakeSplitContext>();
            child->rowid_range = std::make_shared<RowidRangeOption>();
            _io->child_ranges.emplace_back(child->rowid_range);
            tasks->emplace_back(std::move(child));
        }
    }
    void close(RuntimeState*) override {
        std::lock_guard lock(_io->mutex);
        ++_io->closed;
        _io->cv.notify_all();
    }
    int64_t raw_rows_read() const override { return _rows; }
    int64_t num_rows_read() const override { return _rows; }
    int64_t num_bytes_read() const override { return _rows * sizeof(int64_t); }
    int64_t cpu_time_spent() const override { return 0; }

private:
    std::shared_ptr<GroupedLeafIO> _io;
    TScanRange _range;
    bool _read = false;
    bool _published = false;
    int64_t _marker = 0;
    int64_t _rows = 0;
};

class GroupedLeafProvider final : public connector::DataSourceProvider {
public:
    GroupedLeafProvider(std::shared_ptr<GroupedLeafIO> io, const TPlanNode& plan) : _io(std::move(io)), _lake(plan) {}
    connector::DataSourcePtr create_data_source(const TScanRange& range) override {
        return std::make_unique<GroupedLeafDataSource>(_io, range);
    }
    const TupleDescriptor* tuple_descriptor(RuntimeState* state) const override {
        return state->desc_tbl().get_tuple_descriptor(0);
    }
    bool always_shared_scan() const override { return false; }
    StatusOr<pipeline::MorselQueueBuilderPtr> convert_scan_range_to_morsel_queue_builder(
            const std::vector<TScanRangeParams>& ranges, int node, int32_t dop, bool parallel,
            TTabletInternalParallelMode::type mode, size_t total, size_t scan_parallelism) override {
        _lake.set_estimated_scan_row_bytes(estimated_scan_row_bytes());
        return _lake.convert_scan_range_to_morsel_queue_builder(ranges, node, dop, parallel, mode, total,
                                                                scan_parallelism);
    }

private:
    std::shared_ptr<GroupedLeafIO> _io;
    connector::LakeDataSourceProvider _lake;
};

class GroupedLeafConnector final : public connector::Connector {
public:
    explicit GroupedLeafConnector(std::shared_ptr<GroupedLeafIO> io) : _io(std::move(io)) {}
    connector::ConnectorType connector_type() const override { return connector::LAKE; }
    connector::DataSourceProviderPtr create_data_source_provider(ConnectorScanNode*,
                                                                 const TPlanNode& plan) const override {
        return std::make_unique<GroupedLeafProvider>(_io, plan);
    }

private:
    std::shared_ptr<GroupedLeafIO> _io;
};
} // namespace

class GroupedConnectorLifecycleTest : public ConnectorScanNodeTest {
protected:
    void init(int groups = 1) {
        TQueryOptions options;
        options.__set_connector_io_tasks_per_scan_operator(2);
        state = create_runtime_state(options);
        state->set_chunk_size(1);
        query = std::make_shared<pipeline::QueryContext>();
        // Production query initialization receives a finite process/warehouse parent limit.
        _mem_tracker = std::make_shared<MemTracker>(2L << 30, "grouped lifecycle parent");
        query->init_mem_tracker(1L << 30, _mem_tracker.get());
        ASSERT_EQ(1L << 30, query->query_runtime_state().static_query_mem_limit());
        query->query_runtime_state().extend_query_lifetime();
        query->attach_to_runtime_state(state.get());
        auto* desc = create_table_desc(state.get(), {TypeDescriptor(TYPE_BIGINT)});
        io = std::make_shared<GroupedLeafIO>();
        // Registry entries own the leaf state; use a distinct name for each fixture.
        static std::atomic<int> sequence = 0;
        auto connector_name = "grouped_lifecycle_" + std::to_string(sequence++);
        connector::ConnectorRegistry::default_instance()->put(connector_name,
                                                              std::make_unique<GroupedLeafConnector>(io));
        auto plan = create_tplan_node_cloud();
        plan->__set_node_type(TPlanNodeType::LAKE_GROUPED_SCAN_NODE);
        plan->connector_scan_node.__set_connector_name(connector_name);
        TLakeScanNode lake;
        lake.__set_tuple_id(0);
        plan->__set_lake_scan_node(lake);
        node = std::make_shared<ConnectorScanNode>(state->obj_pool(), *plan, *desc);
        ASSERT_OK(node->init(*plan, state.get()));
        std::map<int32_t, std::vector<TScanRangeParams>> ranges;
        for (int group = 0; group < groups; ++group) {
            auto range = create_scan_ranges_cloud(1)[0];
            range.scan_range.internal_scan_range.__set_tablet_id(77); // Same source, distinct group envelope.
            range.scan_range.internal_scan_range.__set_bucket_sequence(group);
            TGroupedRangeTask task;
            task.__set_group_id(group);
            TTuple bound;
            for (int i = 0; i < 3; ++i) {
                TScalarType scalar;
                scalar.__set_type(TPrimitiveType::BIGINT);
                TTypeNode type_node;
                type_node.__set_type(TTypeNodeType::SCALAR);
                type_node.__set_scalar_type(scalar);
                TTypeDesc type;
                type.__set_types({type_node});
                type.__isset.types = true;
                TVariant value;
                value.__set_type(type);
                value.__set_variant_type(TVariantType::NORMAL_VALUE);
                value.__set_value("0");
                bound.values.emplace_back(std::move(value));
            }
            TTabletRange clip;
            if (group == 0) {
                clip.__set_upper_bound(bound);
                clip.__set_upper_bound_included(false);
            } else {
                clip.__set_lower_bound(bound);
                clip.__set_lower_bound_included(true);
            }
            task.__set_key_range(clip);
            task.__set_sort_key_unique_ids({100, 101, 102});
            range.scan_range.__set_grouped_range_task(task);
            roots.emplace_back(range.scan_range);
            ranges[group] = {range};
        }
        TScanRangeParams padding;
        padding.__set_empty(true);
        ranges[groups] = {padding};
        ASSIGN_OR_ABORT(queues,
                        node->convert_scan_range_to_morsel_queue_factory({}, ranges, node->id(), groups + 1, true, true,
                                                                         TTabletInternalParallelMode::AUTO, false));
        ASSERT_FALSE(queues->is_shared());
        ASSERT_FALSE(queues->could_local_shuffle());
        ASSERT_FALSE(queues->enable_random_append_split_morsel());
        factory = std::make_shared<pipeline::ConnectorScanOperatorFactory>(
                1, node.get(), state.get(), groups + 1,
                std::make_unique<pipeline::DynamicChunkBufferLimiter>(64, 64, 1L << 26, 1));
        factory->set_morsel_queue_factory(queues.get());
        factory->set_degree_of_parallelism(groups + 1);
        auto* arb = query->query_runtime_state().connector_scan_operator_mem_share_arbitrator();
        factory->set_mem_share_arb(arb);
        factory->set_scan_mem_limit(arb->scan_mem_limit);
        factory->set_data_source_mem_bytes(connector::DataSourceProvider::MIN_DATA_SOURCE_MEM_BYTES);
        factory->set_chunk_source_mem_bytes(connector::DataSourceProvider::MIN_DATA_SOURCE_MEM_BYTES + sizeof(int64_t));
        ASSERT_OK(factory->prepare(state.get()));
        std::unique_ptr<ThreadPool> pool;
        ASSERT_OK(ThreadPoolBuilder("grouped_lifecycle").set_min_threads(0).set_max_threads(4).build(&pool));
        executor = std::make_unique<workgroup::ScanExecutor>(
                std::move(pool), std::make_unique<workgroup::PriorityScanTaskQueue>(100), &metrics);
        executor->initialize(4);
        for (int driver = 0; driver <= groups; ++driver) {
            auto op = std::static_pointer_cast<pipeline::ConnectorScanOperator>(factory->create(groups + 1, driver));
            op->add_morsel_queue(queues->create(driver));
            op->set_scan_executor(executor.get());
            op->set_query_ctx(query);
            ASSERT_OK(op->prepare(state.get()));
            ASSERT_TRUE(op->enable_adaptive_io_tasks());
            ops.emplace_back(std::move(op));
            EXPECT_FALSE(queues->create(driver)->has_more_scan_ranges());
            EXPECT_FALSE(queues->create(driver)->has_more_from_split());
        }
        EXPECT_TRUE(queues->create(groups)->empty());
        EXPECT_TRUE(ops.back()->is_finished()); // Padding has no synthetic root or producer.
    }
    void TearDown() override {
        if (io != nullptr) io->release_all();
        if (executor != nullptr) executor->close(); // Join every real I/O task before destroying its operator.
        for (auto& op : ops) {
            ASSERT_OK(op->set_finishing(state.get()));
            op->close(state.get());
        }
        ops.clear();
        if (factory != nullptr) factory->close(state.get());
        if (io != nullptr) EXPECT_EQ(io->opened, io->closed);
        if (factory != nullptr) EXPECT_TRUE(factory->get_active_inputs().empty());
        if (query != nullptr) {
            EXPECT_EQ(0, query->connector_scan_mem_tracker()->consumption());
            EXPECT_EQ(0, query->mem_tracker()->consumption());
        }
        factory.reset();
        queues.reset();
        if (io != nullptr) {
            for (const auto& child : io->child_ranges) EXPECT_TRUE(child.expired());
        }
        ConnectorScanNodeTest::TearDown();
    }
    bool wait_io(const std::function<bool()>& predicate) {
        std::unique_lock lock(io->mutex);
        return io->cv.wait_for(lock, std::chrono::seconds(5), predicate);
    }
    bool wait_idle() { return wait_running_tasks(0); }
    bool wait_running_tasks(int running_tasks) {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            if (metrics.running_tasks.value() == running_tasks && metrics.pending_tasks.value() == 0) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return false;
    }
    void release_roots() {
        std::lock_guard lock(io->mutex);
        io->release_roots = true;
        io->cv.notify_all();
    }
    bool drain(int driver, std::vector<int64_t>* rows) {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            auto& op = ops[driver];
            if (op->is_finished()) return true;
            if (op->has_output()) {
                auto result = op->pull_chunk(state.get());
                if (!result.ok()) return false;
                auto chunk = std::move(result).value();
                if (chunk != nullptr && !chunk->is_empty()) {
                    rows->emplace_back(chunk->get_column_by_index(0)->get(0).get_int64());
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return false;
    }
    void check_failure(const Status& failure, bool after_publication) {
        init();
        ASSERT_FALSE(HasFatalFailure());
        ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
        ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
        EXPECT_TRUE(queues->create(0)->empty());
        EXPECT_FALSE(ops[0]->is_finished());
        if (after_publication) {
            release_roots();
            ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
            ASSERT_TRUE(wait_idle());
            EXPECT_FALSE(queues->create(0)->empty());
            std::lock_guard lock(io->mutex);
            io->child_status = failure;
        } else {
            std::lock_guard lock(io->mutex);
            io->root_status = failure;
        }
        io->release_all();
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        Status observed;
        while (std::chrono::steady_clock::now() < deadline) {
            if (ops[0]->has_output()) {
                auto result = ops[0]->pull_chunk(state.get());
                if (!result.ok()) {
                    observed = result.status();
                    break;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(failure.code(), observed.code()) << observed;
        if (failure.is_mem_limit_exceeded()) {
            EXPECT_NE(std::string::npos, observed.to_string().find("grouped leaf allocation"));
            EXPECT_NE(std::string::npos, observed.to_string().find("query_mem_limit"));
        }
        ASSERT_OK(ops[0]->set_finishing(state.get()));
        EXPECT_TRUE(ops[0]->is_finished());
        ASSERT_TRUE(wait_io([&] { return io->opened == io->closed; }));
    }

    std::shared_ptr<RuntimeState> state;
    pipeline::QueryContextPtr query;
    std::shared_ptr<GroupedLeafIO> io;
    std::shared_ptr<ConnectorScanNode> node;
    std::unique_ptr<pipeline::MorselQueueFactory> queues;
    std::shared_ptr<pipeline::ConnectorScanOperatorFactory> factory;
    pipeline::ScanExecutorMetrics metrics;
    std::unique_ptr<workgroup::ScanExecutor> executor;
    std::vector<std::shared_ptr<pipeline::ConnectorScanOperator>> ops;
    std::vector<TScanRange> roots;
};

TEST_F(GroupedConnectorLifecycleTest, CompletedOwnerDoesNotWaitForAnotherOwnersReader) {
    init(2);
    ASSERT_FALSE(HasFatalFailure());
    {
        std::lock_guard lock(io->mutex);
        io->release_roots = io->release_children = true;
        io->blocked_driver = 0;
    }
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));

    std::vector<int64_t> rows;
    auto pull = [&]() {
        auto result = ops[1]->pull_chunk(state.get());
        EXPECT_TRUE(result.ok());
        if (!result.ok()) return;
        auto chunk = std::move(result).value();
        if (chunk != nullptr && !chunk->is_empty()) {
            rows.emplace_back(chunk->get_column_by_index(0)->get(0).get_int64());
        }
    };
    pull();
    ASSERT_TRUE(wait_io([&] { return io->closed >= 1; }));
    ASSERT_TRUE(wait_running_tasks(1)); // Only driver 0's blocked root remains running.
    pull();
    ASSERT_TRUE(wait_io([&] { return io->closed == 3; }));
    ASSERT_TRUE(wait_running_tasks(1));
    const auto buffered = factory->get_chunk_buffer().size(1);
    for (size_t i = 0; i < buffered; ++i) pull(); // Consume data and empty final/EOS chunks.
    std::sort(rows.begin(), rows.end());
    EXPECT_EQ((std::vector<int64_t>{101, 102}), rows);
    EXPECT_TRUE(queues->create(1)->empty());
    EXPECT_FALSE(queues->create(1)->has_more());
    EXPECT_TRUE(factory->get_chunk_buffer().empty(1));
    EXPECT_EQ(0, ops[1]->_num_running_io_tasks.load());
    EXPECT_TRUE(ops[1]->_get_scan_status().ok());
    for (int slot = 0; slot < node->io_tasks_per_scan_operator(); ++slot) {
        EXPECT_FALSE(factory->get_active_inputs().contains(std::make_pair(1, slot)));
    }
    EXPECT_EQ(1, factory->get_active_inputs().size());
    EXPECT_FALSE(ops[0]->is_finished());
    EXPECT_TRUE(ops[1]->is_finished())
            << "An exhausted direct owner must release its execution slot while another owner reads";
}

TEST_F(GroupedConnectorLifecycleTest, GroupedLastRootCanPublishChildrenBeforeEos) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
    EXPECT_TRUE(queues->create(0)->empty());
    EXPECT_FALSE(queues->create(0)->has_more());
    EXPECT_FALSE(ops[0]->is_finished());
    EXPECT_FALSE(factory->get_active_inputs().empty());
    release_roots();
    ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
    ASSERT_TRUE(wait_idle());
    EXPECT_FALSE(queues->create(0)->empty());
    EXPECT_FALSE(ops[0]->is_finished());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->children_entered == 2; }));
    EXPECT_TRUE(queues->create(0)->empty());
    EXPECT_FALSE(ops[0]->is_finished());
    io->release_all();
    ASSERT_TRUE(wait_io([&] { return io->closed == 3; }));
    ASSERT_TRUE(wait_idle());
    EXPECT_TRUE(factory->get_active_inputs().empty());
    EXPECT_FALSE(factory->get_chunk_buffer().empty(0));
    EXPECT_FALSE(ops[0]->is_finished()); // Buffered rows are part of the EOS contract.
    std::vector<int64_t> rows;
    ASSERT_TRUE(drain(0, &rows));
    std::sort(rows.begin(), rows.end());
    EXPECT_EQ((std::vector<int64_t>{1, 2}), rows);
    EXPECT_EQ(3, ops[0]->unique_metrics()->get_counter("MorselsCount")->value());
    EXPECT_EQ(2, ops[0]->unique_metrics()->get_counter("PeakIOTasks")->value());
}

TEST_F(GroupedConnectorLifecycleTest, GroupedChildrenRetainDriverAndEnvelope) {
    init(2);
    ASSERT_FALSE(HasFatalFailure());
    for (int driver = 0; driver < 2; ++driver) ASSERT_TRUE(ops[driver]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 2; }));
    release_roots();
    ASSERT_TRUE(wait_io([&] { return io->closed == 2; }));
    ASSERT_TRUE(wait_idle());
    for (int driver = 0; driver < 2; ++driver) ASSERT_TRUE(ops[driver]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->children_entered == 4; }));
    io->release_all();
    ASSERT_TRUE(wait_io([&] { return io->closed == 6; }));
    ASSERT_TRUE(wait_idle());
    for (int driver = 0; driver < 2; ++driver) {
        std::vector<int64_t> rows;
        ASSERT_TRUE(drain(driver, &rows));
        std::sort(rows.begin(), rows.end());
        EXPECT_EQ((std::vector<int64_t>{100 * driver + 1, 100 * driver + 2}), rows);
    }
    for (const auto& [driver, range] : io->inputs) EXPECT_EQ(roots[driver], range);
    EXPECT_TRUE(queues->create(2)->empty());
}

TEST_F(GroupedConnectorLifecycleTest, GroupedHeldRootErrorCleansUp) {
    check_failure(Status::InternalError("held grouped root failed"), false);
}
TEST_F(GroupedConnectorLifecycleTest, GroupedPublishedChildrenErrorCleansUp) {
    check_failure(Status::InternalError("grouped child failed"), true);
}
TEST_F(GroupedConnectorLifecycleTest, GroupedHeldRootMemoryLimitCleansUp) {
    check_failure(Status::MemoryLimitExceeded("held grouped root exceeded query memory"), false);
}
TEST_F(GroupedConnectorLifecycleTest, GroupedPublishedChildrenMemoryLimitCleansUp) {
    check_failure(Status::MemoryLimitExceeded("grouped child exceeded query memory"), true);
}
TEST_F(GroupedConnectorLifecycleTest, GroupedCancelHeldRoot) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
    state->set_is_cancelled(true);
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    io->release_all();
    ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
    ASSERT_TRUE(wait_idle());
    EXPECT_TRUE(ops[0]->is_finished());
    EXPECT_TRUE(factory->get_active_inputs().empty());
    EXPECT_TRUE(queues->create(0)->empty());
}

TEST_F(GroupedConnectorLifecycleTest, GroupedCancelQueuedChildren) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
    release_roots();
    ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
    ASSERT_TRUE(wait_idle());
    EXPECT_FALSE(queues->create(0)->empty());
    state->set_is_cancelled(true);
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_TRUE(ops[0]->is_finished());
    EXPECT_TRUE(factory->get_active_inputs().empty());
    EXPECT_EQ(1, io->opened); // Queued children never acquire readers.
}

TEST_F(GroupedConnectorLifecycleTest, GroupedCancelRunningChildren) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
    release_roots();
    ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
    ASSERT_TRUE(wait_idle());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->children_entered == 2; }));
    state->set_is_cancelled(true);
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    io->release_all();
    ASSERT_TRUE(wait_io([&] { return io->closed == 3; }));
    ASSERT_TRUE(wait_idle());
    EXPECT_TRUE(ops[0]->is_finished());
    EXPECT_TRUE(factory->get_active_inputs().empty());
    EXPECT_TRUE(factory->get_chunk_buffer().empty(0));
}

TEST_F(GroupedConnectorLifecycleTest, GroupedLimitFinishesWithHeldRoot) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_TRUE(ops[0]->is_finished());
    EXPECT_TRUE(factory->get_active_inputs().empty());
    io->release_all();
    ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
    ASSERT_TRUE(wait_idle());
    EXPECT_TRUE(factory->get_chunk_buffer().empty(0));
    EXPECT_EQ(1, io->opened);
}

TEST_F(GroupedConnectorLifecycleTest, GroupedLimitFinishesWithQueuedChildren) {
    init();
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[0]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_io([&] { return io->roots_entered == 1; }));
    release_roots();
    ASSERT_TRUE(wait_io([&] { return io->closed == 1; }));
    ASSERT_TRUE(wait_idle());
    // A downstream LIMIT uses set_finishing without consuming the queued children.
    EXPECT_FALSE(queues->create(0)->empty());
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_TRUE(ops[0]->is_finished());
    EXPECT_TRUE(factory->get_active_inputs().empty());
    EXPECT_TRUE(factory->get_chunk_buffer().empty(0));
    EXPECT_EQ(1, io->opened);
}

namespace {
// Endless rows of one BIGINT column; nothing here finishes a root morsel early.
struct EndlessLeafIO {
    std::mutex mutex;
    bool can_estimate_mem_usage = false;
    // reported after the first read, as the ORC reader does
    int64_t estimated_mem_usage = 0;
    int opened = 0;
    int closed = 0;
};

class EndlessLeafDataSource final : public connector::DataSource {
public:
    explicit EndlessLeafDataSource(std::shared_ptr<EndlessLeafIO> io) : _io(std::move(io)) {}
    std::string name() const override { return "EndlessLeaf"; }
    bool can_estimate_mem_usage() const override { return _io->can_estimate_mem_usage; }
    int64_t estimated_mem_usage() const override { return _rows == 0 ? 0 : _io->estimated_mem_usage; }
    Status open(RuntimeState*) override {
        std::lock_guard lock(_io->mutex);
        ++_io->opened;
        return Status::OK();
    }
    Status get_next(RuntimeState*, ChunkPtr* chunk) override {
        auto column = Int64Column::create();
        column->append(++_rows);
        *chunk = std::make_shared<Chunk>();
        (*chunk)->append_column(std::move(column), 0);
        return Status::OK();
    }
    void close(RuntimeState*) override {
        std::lock_guard lock(_io->mutex);
        ++_io->closed;
    }
    int64_t raw_rows_read() const override { return _rows; }
    int64_t num_rows_read() const override { return _rows; }
    int64_t num_bytes_read() const override { return _rows * sizeof(int64_t); }
    int64_t cpu_time_spent() const override { return 0; }

private:
    std::shared_ptr<EndlessLeafIO> _io;
    int64_t _rows = 0;
};

class EndlessLeafProvider final : public connector::DataSourceProvider {
public:
    explicit EndlessLeafProvider(std::shared_ptr<EndlessLeafIO> io) : _io(std::move(io)) {}
    connector::DataSourcePtr create_data_source(const TScanRange&) override {
        return std::make_unique<EndlessLeafDataSource>(_io);
    }
    const TupleDescriptor* tuple_descriptor(RuntimeState* state) const override {
        return state->desc_tbl().get_tuple_descriptor(0);
    }
    bool always_shared_scan() const override { return false; }

private:
    std::shared_ptr<EndlessLeafIO> _io;
};

class EndlessLeafConnector final : public connector::Connector {
public:
    explicit EndlessLeafConnector(std::shared_ptr<EndlessLeafIO> io) : _io(std::move(io)) {}
    connector::ConnectorType connector_type() const override { return connector::LAKE; }
    connector::DataSourceProviderPtr create_data_source_provider(ConnectorScanNode*, const TPlanNode&) const override {
        return std::make_unique<EndlessLeafProvider>(_io);
    }

private:
    std::shared_ptr<EndlessLeafIO> _io;
};
} // namespace

// Root morsels are tablets that may be split; the split morsels are appended to the queue of any driver, so a
// driver with an empty queue is not finished until every root morsel is reported as finished. A finishing
// operator (e.g. a shared LIMIT is reached) never reads its roots to EOF, so it must report them itself.
class RandomSplitFinishingTest : public ConnectorScanNodeTest {
protected:
    static constexpr int kDop = 3;

    // `roots[driver]` root morsels are put into the queue of each driver.
    void init(const std::vector<int>& roots, bool random_append = true) {
        ASSERT_EQ(kDop, roots.size());
        TQueryOptions options;
        options.__set_connector_io_tasks_per_scan_operator(1);
        state = create_runtime_state(options);
        state->set_chunk_size(1);
        query = std::make_shared<pipeline::QueryContext>();
        _mem_tracker = std::make_shared<MemTracker>(2L << 30, "random split finishing parent");
        query->init_mem_tracker(1L << 30, _mem_tracker.get());
        query->query_runtime_state().extend_query_lifetime();
        query->attach_to_runtime_state(state.get());
        auto* desc = create_table_desc(state.get(), {TypeDescriptor(TYPE_BIGINT)});
        io = std::make_shared<EndlessLeafIO>();
        static std::atomic<int> sequence = 0;
        auto connector_name = "random_split_finishing_" + std::to_string(sequence++);
        connector::ConnectorRegistry::default_instance()->put(connector_name,
                                                              std::make_unique<EndlessLeafConnector>(io));
        auto plan = create_tplan_node_cloud();
        plan->connector_scan_node.__set_connector_name(connector_name);
        node = std::make_shared<ConnectorScanNode>(state->obj_pool(), *plan, *desc);
        ASSERT_OK(node->init(*plan, state.get()));

        std::map<int, pipeline::MorselQueuePtr> queue_per_driver;
        int64_t tablet_id = 0;
        for (int driver = 0; driver < kDop; ++driver) {
            pipeline::Morsels morsels;
            for (const auto& range : create_scan_ranges_cloud(roots[driver])) {
                auto tablet_range = range;
                tablet_range.scan_range.internal_scan_range.__set_tablet_id(++tablet_id);
                morsels.emplace_back(std::make_unique<pipeline::ScanMorsel>(node->id(), tablet_range));
            }
            auto queue = std::make_unique<pipeline::DynamicMorselQueue>(std::move(morsels), false);
            queue->set_has_more_from_split(random_append);
            queue_per_driver.emplace(driver, std::move(queue));
        }
        queues = std::make_unique<pipeline::IndividualMorselQueueFactory>(std::move(queue_per_driver), true,
                                                                          random_append);
        ASSERT_EQ(random_append, queues->enable_random_append_split_morsel());

        // A single buffer token: an IO task stops after one chunk and leaves its chunk source idle, not at EOF.
        factory = std::make_shared<pipeline::ConnectorScanOperatorFactory>(
                1, node.get(), state.get(), kDop,
                std::make_unique<pipeline::DynamicChunkBufferLimiter>(1, 1, 1L << 26, 1));
        factory->set_morsel_queue_factory(queues.get());
        factory->set_degree_of_parallelism(kDop);
        auto* arb = query->query_runtime_state().connector_scan_operator_mem_share_arbitrator();
        factory->set_mem_share_arb(arb);
        factory->set_scan_mem_limit(arb->scan_mem_limit);
        factory->set_data_source_mem_bytes(connector::DataSourceProvider::MIN_DATA_SOURCE_MEM_BYTES);
        factory->set_chunk_source_mem_bytes(connector::DataSourceProvider::MIN_DATA_SOURCE_MEM_BYTES + sizeof(int64_t));
        ASSERT_OK(factory->prepare(state.get()));
        std::unique_ptr<ThreadPool> pool;
        ASSERT_OK(ThreadPoolBuilder("random_split_finishing").set_min_threads(0).set_max_threads(2).build(&pool));
        executor = std::make_unique<workgroup::ScanExecutor>(
                std::move(pool), std::make_unique<workgroup::PriorityScanTaskQueue>(100), &metrics);
        executor->initialize(2);
        for (int driver = 0; driver < kDop; ++driver) {
            auto op = std::static_pointer_cast<pipeline::ConnectorScanOperator>(factory->create(kDop, driver));
            op->add_morsel_queue(queues->create(driver));
            op->set_scan_executor(executor.get());
            op->set_query_ctx(query);
            ASSERT_OK(op->prepare(state.get()));
            ops.emplace_back(std::move(op));
        }
    }
    void TearDown() override {
        if (executor != nullptr) executor->close(); // Join every real I/O task before destroying its operator.
        for (auto& op : ops) {
            ASSERT_OK(op->set_finishing(state.get()));
            op->close(state.get());
        }
        ops.clear();
        if (factory != nullptr) factory->close(state.get());
        if (io != nullptr) {
            EXPECT_EQ(io->opened, io->closed);
        }
        factory.reset();
        queues.reset();
        ConnectorScanNodeTest::TearDown();
    }
    // The executor metrics drop before the operator finishes the IO task, so wait for the operator itself.
    bool wait_idle(int driver) {
        auto& op = ops[driver];
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            bool idle = op->_num_running_io_tasks.load() == 0;
            for (const auto& running : op->_is_io_task_running) {
                idle = idle && !running.load();
            }
            if (idle) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return false;
    }
    // Start the root morsel of `driver` and let its IO task stop after one chunk, keeping the chunk source idle.
    void read_one_chunk(int driver) {
        auto result = ops[driver]->pull_chunk(state.get());
        ASSERT_TRUE(result.ok()) << result.status();
        ASSERT_TRUE(wait_idle(driver));
        ASSERT_TRUE(ops[driver]->_get_scan_status().ok());
        // The call that starts the IO task already returns the chunk if the task is fast enough.
        if (result.value() == nullptr) {
            ASSERT_EQ(1, factory->get_chunk_buffer().size(driver));
            result = ops[driver]->pull_chunk(state.get());
            ASSERT_TRUE(result.ok()) << result.status();
        }
        ASSERT_NE(nullptr, result.value());
        ASSERT_EQ(1, result.value()->num_rows());
        ASSERT_TRUE(wait_idle(driver));
    }

    // A coarse range of a prepared physical split, which is split again when it is read, so a split source too.
    pipeline::MorselPtr initial_coarse_split() {
        auto range = create_scan_ranges_cloud(1)[0];
        range.scan_range.internal_scan_range.__set_tablet_id(1000);
        auto morsel = std::make_unique<pipeline::ScanMorsel>(node->id(), range);
        auto context = std::make_unique<pipeline::LakeSplitContext>();
        context->rowid_range = std::make_shared<RowidRangeOption>();
        context->rowid_range_source = pipeline::LakeSplitContext::RowidRangeSource::INITIAL_COARSE;
        context->prepared_tablet_read_state = std::make_shared<lake::PreparedTabletReadState>();
        context->prepared_segment_read_state = std::make_shared<lake::PreparedSegmentReadState>();
        morsel->set_split_context(std::move(context));
        return morsel;
    }

    std::shared_ptr<RuntimeState> state;
    pipeline::QueryContextPtr query;
    std::shared_ptr<EndlessLeafIO> io;
    std::shared_ptr<ConnectorScanNode> node;
    pipeline::MorselQueueFactoryPtr queues;
    std::shared_ptr<pipeline::ConnectorScanOperatorFactory> factory;
    pipeline::ScanExecutorMetrics metrics;
    std::unique_ptr<workgroup::ScanExecutor> executor;
    std::vector<std::shared_ptr<pipeline::ConnectorScanOperator>> ops;
};

TEST_F(RandomSplitFinishingTest, FinishingReportsIdleSplitSources) {
    init({1, 1, 0});
    ASSERT_FALSE(HasFatalFailure());
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    read_one_chunk(1);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_TRUE(queues->create(0)->empty());
    EXPECT_TRUE(queues->create(1)->empty());
    EXPECT_EQ(2, io->opened);
    EXPECT_EQ(0, io->closed);
    EXPECT_FALSE(ops[2]->is_finished());

    // Driver 0 stops reading its root, as when the LIMIT shared by the drivers is reached. Its idle chunk source
    // is closed now, not when the driver is finalized, which may wait for the EOS of the other drivers.
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_TRUE(ops[0]->is_finished());
    EXPECT_EQ(1, io->closed);
    // The root of driver 1 is still being read, so the split morsels it may produce must still be waited for.
    EXPECT_TRUE(queues->create(2)->has_more_from_split());
    EXPECT_FALSE(ops[2]->is_finished());

    ASSERT_OK(ops[1]->set_finishing(state.get()));
    EXPECT_EQ(2, io->closed);
    EXPECT_FALSE(queues->create(2)->has_more_from_split());
    EXPECT_TRUE(ops[2]->is_finished());
}

TEST_F(RandomSplitFinishingTest, FinishingReportsSplitSourcesNeverPickedUp) {
    init({2, 0, 0});
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_FALSE(ops[1]->is_finished());
    EXPECT_FALSE(ops[2]->is_finished());

    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_EQ(0, io->opened);
    EXPECT_TRUE(queues->create(0)->empty());
    EXPECT_FALSE(queues->create(1)->has_more_from_split());
    EXPECT_TRUE(ops[1]->is_finished());
    EXPECT_TRUE(ops[2]->is_finished());
}

TEST_F(RandomSplitFinishingTest, FinishingReportsBothIdleAndUnpickedSplitSources) {
    init({2, 0, 0});
    ASSERT_FALSE(HasFatalFailure());
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_FALSE(queues->create(0)->empty());
    EXPECT_FALSE(ops[2]->is_finished());

    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_EQ(1, io->opened);
    EXPECT_EQ(1, io->closed);
    EXPECT_FALSE(queues->create(2)->has_more_from_split());
    EXPECT_TRUE(ops[1]->is_finished());
    EXPECT_TRUE(ops[2]->is_finished());
}

// The query has no memory left: one chunk source runs nevertheless, and the others run no IO task until it is closed.
TEST_F(RandomSplitFinishingTest, ChunkSourceWaitsForScanMemory) {
    init({1, 1, 0});
    ASSERT_FALSE(HasFatalFailure());
    io->can_estimate_mem_usage = true;
    MemTracker* query_tracker = state->query_mem_tracker_ptr().get();
    const int64_t used = query_tracker->limit() - query_tracker->consumption();
    query_tracker->consume(used);
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(1, io->opened);

    ASSERT_TRUE(ops[1]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_idle(1));
    ASSERT_TRUE(ops[1]->_get_scan_status().ok());
    ASSERT_NE(nullptr, ops[1]->_chunk_sources[0]);
    EXPECT_TRUE(ops[1]->_chunk_sources[0]->is_waiting_for_memory());
    EXPECT_FALSE(ops[1]->has_output());
    EXPECT_FALSE(ops[1]->is_finished());
    EXPECT_EQ(1, io->opened);

    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_FALSE(ops[1]->_chunk_sources[0]->is_waiting_for_memory());
    EXPECT_TRUE(ops[1]->has_output());
    read_one_chunk(1);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(2, io->opened);

    ASSERT_OK(ops[1]->set_finishing(state.get()));
    EXPECT_EQ(0, query->connector_scan_mem_tracker()->consumption());
    query_tracker->release(used);
}

// A data source that cannot measure its memory only has a guess, which is not held against the memory that is used.
TEST_F(RandomSplitFinishingTest, UnmeasurableChunkSourceIgnoresUsedMemory) {
    init({1, 1, 0});
    ASSERT_FALSE(HasFatalFailure());
    MemTracker* query_tracker = state->query_mem_tracker_ptr().get();
    const int64_t used = query_tracker->limit() - query_tracker->consumption();
    query_tracker->consume(used);
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    read_one_chunk(1);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(2, io->opened);
    EXPECT_GT(query->connector_scan_mem_tracker()->consumption(), 0);
    query_tracker->release(used);
}

TEST_F(RandomSplitFinishingTest, UnmeasurableChunkSourceReservesNothingWithoutAdaptiveIOTasks) {
    init({1, 1, 0});
    ASSERT_FALSE(HasFatalFailure());
    for (auto& op : ops) op->_enable_adaptive_io_tasks = false;
    MemTracker* scan_tracker = query->connector_scan_mem_tracker();
    const int64_t used = scan_tracker->limit();
    scan_tracker->consume(used);
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    read_one_chunk(1);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(2, io->opened);
    EXPECT_EQ(used, scan_tracker->consumption());
    scan_tracker->release(used);
}

// With shared scan a driver may get no quota at all. It must not pick up a morsel then, but a chunk source it already
// started has to go on, since no other driver can finish it.
TEST_F(RandomSplitFinishingTest, StartedChunkSourceGoesOnWithoutQuota) {
    init({1, 1, 0});
    ASSERT_FALSE(HasFatalFailure());
    auto* limiter = factory->_io_tasks_mem_limiter;
    pipeline::ConnectorScanOperatorIOTasksMemLimiter no_quota(3, true);
    no_quota.update_scan_mem_limit(1);
    no_quota.update_chunk_source_mem_bytes(1, false);
    ASSERT_EQ(0, no_quota.available_chunk_source_count(1, 1));

    factory->_io_tasks_mem_limiter = &no_quota;
    ASSERT_TRUE(ops[1]->pull_chunk(state.get()).ok());
    EXPECT_EQ(nullptr, ops[1]->_chunk_sources[0]);

    factory->_io_tasks_mem_limiter = limiter;
    read_one_chunk(1);
    ASSERT_FALSE(HasFatalFailure());

    factory->_io_tasks_mem_limiter = &no_quota;
    read_one_chunk(1);
    factory->_io_tasks_mem_limiter = limiter;
    ASSERT_FALSE(HasFatalFailure());
}

// Driver 0 stops early, as when the LIMIT shared by the drivers is reached, but it is only finalized after the other
// drivers sent EOS. It must not keep the memory they wait for until then.
TEST_F(RandomSplitFinishingTest, FinishingGivesMemoryOfIdleSourceToWaitingSibling) {
    init({1, 1, 0}, false);
    ASSERT_FALSE(HasFatalFailure());
    io->can_estimate_mem_usage = true;
    MemTracker* query_tracker = state->query_mem_tracker_ptr().get();
    const int64_t used = query_tracker->limit() - query_tracker->consumption();
    query_tracker->consume(used);
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(ops[1]->pull_chunk(state.get()).ok());
    ASSERT_TRUE(wait_idle(1));
    ASSERT_NE(nullptr, ops[1]->_chunk_sources[0]);
    ASSERT_TRUE(ops[1]->_chunk_sources[0]->is_waiting_for_memory());
    EXPECT_FALSE(ops[1]->has_output());

    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_FALSE(ops[1]->_chunk_sources[0]->is_waiting_for_memory());
    EXPECT_TRUE(ops[1]->has_output());
    query_tracker->release(used);
    read_one_chunk(1);
}

// The ORC reader only knows what it reads after the first read, the reservation has to follow it then.
TEST_F(RandomSplitFinishingTest, ReservationFollowsEstimateOfFirstRead) {
    init({1, 0, 0}, false);
    ASSERT_FALSE(HasFatalFailure());
    io->can_estimate_mem_usage = true;
    io->estimated_mem_usage = 12345;
    ASSERT_NE(12345, factory->_io_tasks_mem_limiter->get_chunk_source_mem_bytes());
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    const int64_t expected = 12345 + factory->_io_tasks_mem_limiter->get_chunk_mem_bytes();
    EXPECT_EQ(expected, query->connector_scan_mem_tracker()->consumption());
    EXPECT_EQ(expected, factory->_io_tasks_mem_limiter->get_chunk_source_mem_bytes());

    // A later row group or stripe is larger, a smaller one does not matter. The buffer takes a chunk again after the
    // previous one is pulled.
    io->estimated_mem_usage = 54321;
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    const int64_t grown = query->connector_scan_mem_tracker()->consumption();
    EXPECT_GE(grown, 54321);
    EXPECT_GE(factory->_io_tasks_mem_limiter->get_chunk_source_mem_bytes(), 54321);
    io->estimated_mem_usage = 100;
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(grown, query->connector_scan_mem_tracker()->consumption());
}

TEST_F(RandomSplitFinishingTest, UnmeasurableChunkSourceKeepsItsGuess) {
    init({1, 0, 0}, false);
    ASSERT_FALSE(HasFatalFailure());
    io->estimated_mem_usage = 12345;
    const int64_t guess = factory->_io_tasks_mem_limiter->get_chunk_source_mem_bytes();
    // another reader of the same scan node can measure, and uses little
    factory->_io_tasks_mem_limiter->update_chunk_source_mem_bytes(1, true);
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(guess, query->connector_scan_mem_tracker()->consumption());
}

// A root being read may publish coarse splits that are split sources too, appended to the queue of any driver. One
// appended to a driver that has already finished would be read and reported by nobody.
TEST_F(RandomSplitFinishingTest, SplitSourcesPublishedAfterFinishingAreReported) {
    init({1, 0, 0});
    ASSERT_FALSE(HasFatalFailure());
    read_one_chunk(0);
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_OK(ops[2]->set_finishing(state.get()));
    EXPECT_TRUE(queues->create(1)->has_more_from_split());

    // The root of driver 0 publishes one coarse split for each driver.
    pipeline::Morsels splits;
    for (int i = 0; i < kDop; ++i) {
        splits.emplace_back(initial_coarse_split());
    }
    ASSERT_OK(ops[0]->append_morsels(std::move(splits)));
    EXPECT_TRUE(queues->create(2)->empty());

    // Each finishing driver reports the split sources it holds; none is left in the queue of driver 2.
    ASSERT_OK(ops[0]->set_finishing(state.get()));
    EXPECT_TRUE(queues->create(1)->has_more_from_split());
    ASSERT_OK(ops[1]->set_finishing(state.get()));
    EXPECT_FALSE(queues->create(1)->has_more_from_split());
}

TEST_F(RandomSplitFinishingTest, SplitMorselIsHandedBackWhenEveryQueueIsClosed) {
    init({0, 0, 0});
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_TRUE(queues->close_queue(0).empty());
    ASSERT_TRUE(queues->close_queue(2).empty());
    auto appended = queues->append_split_morsel(initial_coarse_split());
    ASSERT_OK(appended.status());
    EXPECT_EQ(nullptr, appended.value());
    EXPECT_FALSE(queues->create(1)->empty());

    // The morsel left in a queue is taken when it closes, and no queue takes a morsel after the last one closes.
    EXPECT_EQ(1, queues->close_queue(1).size());
    auto handed_back = queues->append_split_morsel(initial_coarse_split());
    ASSERT_OK(handed_back.status());
    EXPECT_NE(nullptr, handed_back.value());
    for (int driver = 0; driver < kDop; ++driver) {
        EXPECT_TRUE(queues->create(driver)->empty());
    }
}

} // namespace starrocks
