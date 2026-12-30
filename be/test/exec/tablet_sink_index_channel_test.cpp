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

#include "exec/tablet_sink_index_channel.h"

#include <gtest/gtest.h>

#include <atomic>
#include <thread>

#include "exec/pipeline/query_context.h"
#include "exec/tablet_info.h"
#include "exec/tablet_sink.h"
#include "runtime/descriptor_helper.h"
#include "runtime/mem_pool.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "testutil/assert.h"
#include "testutil/sync_point.h"
#include "util/defer_op.h"
#include "util/thrift_util.h"

namespace starrocks {

class TabletSinkIndexChannelTest : public testing::Test {
public:
    void SetUp() override {
        _db_id = 1;
        _table_id = 2;
        _txn_id = 3;
        _exec_env = ExecEnv::GetInstance();
        _object_pool = std::make_unique<ObjectPool>();
        _desc_tbl = _build_descriptor_table();
        _data_sink = _build_data_sink();
    }

    void test_load_channel_profile_base(RuntimeState* runtime_state, const PLoadChannelProfileConfig& expect_config);

    void test_load_diagnose_base(const std::string& error_text, int64_t rpc_timeout_sec, int expected_num_profile,
                                 int expected_num_stack_trace);

protected:
    std::unique_ptr<RuntimeState> _build_runtime_state(TQueryOptions& query_options) {
        TUniqueId fragment_id;
        TQueryGlobals query_globals;
        return std::make_unique<RuntimeState>(fragment_id, query_options, query_globals, _exec_env);
    }

    TDescriptorTable _build_descriptor_table() {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("c1").column_pos(1).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("c2").column_pos(2).build());
        tuple_builder.build(&dtb);
        return dtb.desc_tbl();
    }

    TDataSink _build_data_sink() {
        TOlapTableSink table_sink;
        table_sink.load_id.hi = 0;
        table_sink.load_id.lo = 0;
        table_sink.db_id = _db_id;
        table_sink.db_name = "test";
        table_sink.table_id = _table_id;
        table_sink.table_name = "test";
        table_sink.txn_id = _txn_id;
        table_sink.num_replicas = 1;
        table_sink.keys_type = TKeysType::DUP_KEYS;
        table_sink.tuple_id = _desc_tbl.tupleDescriptors[0].id;

        TOlapTableSchemaParam& schema = table_sink.schema;
        schema.db_id = _db_id;
        schema.table_id = _table_id;
        schema.version = 0;
        schema.tuple_desc = _desc_tbl.tupleDescriptors[0];
        schema.slot_descs = _desc_tbl.slotDescriptors;
        schema.indexes.resize(1);
        schema.indexes[0].id = 0;
        schema.indexes[0].columns = {"c1", "c2"};

        TOlapTablePartitionParam& partition = table_sink.partition;
        partition.db_id = _db_id;
        partition.table_id = _table_id;
        partition.version = 0;
        partition.distributed_columns.push_back("c1");
        partition.partitions.resize(1);
        partition.partitions[0].id = 0;
        partition.partitions[0].indexes.resize(1);
        partition.partitions[0].indexes[0].index_id = 0;
        partition.partitions[0].indexes[0].tablet_ids.push_back(0);

        TOlapTableLocationParam& location = table_sink.location;
        location.db_id = _db_id;
        location.table_id = _table_id;
        location.version = 0;
        location.tablets.resize(1);
        location.tablets[0].tablet_id = 0;
        location.tablets[0].node_ids.push_back(0);
        location.tablets[0].node_ids.push_back(1);
        location.tablets[0].node_ids.push_back(2);

        TNodesInfo& nodes_info = table_sink.nodes_info;
        nodes_info.version = 0;
        nodes_info.nodes.resize(3);
        for (int i = 0; i < 3; i++) {
            nodes_info.nodes[i].id = i;
            nodes_info.nodes[i].option = 0;
            nodes_info.nodes[i].host = fmt::format("10.128.8.{}", i);
            nodes_info.nodes[i].async_internal_port = 8060;
        }

        TDataSink data_sink;
        data_sink.__set_olap_table_sink(table_sink);
        return data_sink;
    }

    void _serialize_load_profile(int64_t node_id, std::string* result) {
        auto profile = std::make_shared<RuntimeProfile>("LoadChannel");
        profile->add_info_string("LoadId", print_id(_data_sink.olap_table_sink.load_id));
        profile->add_info_string("TxnId", std::to_string(_txn_id));
        auto sub_profile =
                profile->create_child(fmt::format("Channel (host={})", fmt::format("10.128.8.{}", node_id)), true);
        ADD_COUNTER(sub_profile, "IndexNum", TUnit::UNIT)->update(1);
        TRuntimeProfileTree thrift_profile;
        profile->to_thrift(&thrift_profile);
        uint8_t* buf = nullptr;
        uint32_t len = 0;
        ThriftSerializer ser(false, 4096);
        ASSERT_OK(ser.serialize(&thrift_profile, &len, &buf));
        result->append((char*)buf, len);
    }

    int64_t _db_id;
    int64_t _table_id;
    int64_t _txn_id;

    ExecEnv* _exec_env;
    std::unique_ptr<ObjectPool> _object_pool;
    TDescriptorTable _desc_tbl;
    TDataSink _data_sink;
};

void TabletSinkIndexChannelTest::test_load_channel_profile_base(RuntimeState* runtime_state,
                                                                const PLoadChannelProfileConfig& expect_config) {
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(
            DescriptorTbl::create(runtime_state, _object_pool.get(), _desc_tbl, &desc_tbl, config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state);
    ASSERT_OK(sink->init(_data_sink, runtime_state));
    ASSERT_OK(sink->prepare(runtime_state));
    auto actual_config = sink->load_channel_profile_config();
    ASSERT_EQ(expect_config.has_enable_profile(), actual_config.has_enable_profile());
    if (expect_config.has_enable_profile()) {
        ASSERT_EQ(expect_config.enable_profile(), actual_config.enable_profile());
    }
    ASSERT_EQ(expect_config.has_big_query_profile_threshold_ns(), actual_config.has_big_query_profile_threshold_ns());
    if (expect_config.has_big_query_profile_threshold_ns()) {
        ASSERT_EQ(expect_config.big_query_profile_threshold_ns(), actual_config.big_query_profile_threshold_ns());
    }
    ASSERT_EQ(expect_config.has_runtime_profile_report_interval_ns(),
              actual_config.has_runtime_profile_report_interval_ns());
    if (expect_config.has_runtime_profile_report_interval_ns()) {
        ASSERT_EQ(expect_config.runtime_profile_report_interval_ns(),
                  actual_config.runtime_profile_report_interval_ns());
    }
}

TEST_F(TabletSinkIndexChannelTest, non_pipeline_load_channel_profile) {
    {
        // not set enable_profile and load_profile_collect_second
        TQueryOptions query_options;
        auto runtime_state = _build_runtime_state(query_options);
        PLoadChannelProfileConfig expect_config;
        expect_config.set_enable_profile(false);
        expect_config.set_big_query_profile_threshold_ns(-1);
        expect_config.set_runtime_profile_report_interval_ns(std::numeric_limits<int64_t>::max());
        test_load_channel_profile_base(runtime_state.get(), expect_config);
    }

    {
        // only set load_profile_collect_second
        TQueryOptions query_options;
        query_options.__set_load_profile_collect_second(10);
        auto runtime_state = _build_runtime_state(query_options);
        PLoadChannelProfileConfig expect_config;
        expect_config.set_enable_profile(false);
        expect_config.set_big_query_profile_threshold_ns(-1);
        expect_config.set_runtime_profile_report_interval_ns(std::numeric_limits<int64_t>::max());
        test_load_channel_profile_base(runtime_state.get(), expect_config);
    }

    {
        // only set enable_profile
        TQueryOptions query_options;
        query_options.__set_enable_profile(true);
        auto runtime_state = _build_runtime_state(query_options);
        PLoadChannelProfileConfig expect_config;
        expect_config.set_enable_profile(true);
        expect_config.set_big_query_profile_threshold_ns(-1);
        expect_config.set_runtime_profile_report_interval_ns(std::numeric_limits<int64_t>::max());
        test_load_channel_profile_base(runtime_state.get(), expect_config);
    }

    {
        // set both enable_profile and load_profile_collect_second
        TQueryOptions query_options;
        query_options.__set_enable_profile(true);
        query_options.__set_load_profile_collect_second(10);
        auto runtime_state = _build_runtime_state(query_options);
        PLoadChannelProfileConfig expect_config;
        expect_config.set_enable_profile(false);
        expect_config.set_big_query_profile_threshold_ns(10 * 1e9);
        expect_config.set_runtime_profile_report_interval_ns(std::numeric_limits<int64_t>::max());
        test_load_channel_profile_base(runtime_state.get(), expect_config);
    }
}

TEST_F(TabletSinkIndexChannelTest, pipeline_load_channel_profile) {
    TQueryOptions query_options;
    pipeline::QueryContext query_ctx;
    query_ctx.set_enable_profile();
    query_ctx.set_big_query_profile_threshold(10, TTimeUnit::SECOND);
    query_ctx.set_runtime_profile_report_interval(5);
    auto runtime_state = _build_runtime_state(query_options);
    runtime_state->set_query_ctx(&query_ctx);
    PLoadChannelProfileConfig expect_config;
    expect_config.set_enable_profile(true);
    expect_config.set_big_query_profile_threshold_ns(10 * 1e9);
    expect_config.set_runtime_profile_report_interval_ns(5 * 1e9);
    test_load_channel_profile_base(runtime_state.get(), expect_config);
}

using RpcOpenPair = std::pair<PTabletWriterOpenRequest*, RefCountClosure<PTabletWriterOpenResult>*>;
using RpcAddChunkTuple =
        std::tuple<int64_t, PTabletWriterAddChunksRequest*, ReusableClosure<PTabletWriterAddBatchResult>*>;
using RpcLoadDisagnoseTuple = std::tuple<int64_t, PLoadDiagnoseRequest*, RefCountClosure<PLoadDiagnoseResult>*>;

void TabletSinkIndexChannelTest::test_load_diagnose_base(const std::string& error_text, int64_t rpc_timeout_sec,
                                                         int expected_num_profile, int expected_num_stack_trace) {
    TQueryOptions query_options;
    query_options.__set_query_timeout(2 * rpc_timeout_sec);
    auto runtime_state = _build_runtime_state(query_options);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::load_diagnose_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::load_diagnose_join");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        RpcOpenPair* rpc_pair = (RpcOpenPair*)arg;
        RefCountClosure<PTabletWriterOpenResult>* closure = rpc_pair->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [&](void* arg) {
        RefCountClosure<PTabletWriterOpenResult>* closure = (RefCountClosure<PTabletWriterOpenResult>*)arg;
        EXPECT_FALSE(closure->cntl.Failed());
        EXPECT_EQ(TStatusCode::OK, closure->result.status().status_code());
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_send", [&](void* arg) {
        RpcAddChunkTuple* rpc_tuple = (RpcAddChunkTuple*)arg;
        ReusableClosure<PTabletWriterAddBatchResult>* closure = std::get<2>(*rpc_tuple);
        closure->cntl.SetFailed(error_text);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [&](void* arg) {
        std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>* rpc_pair =
                (std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*)arg;
        ReusableClosure<PTabletWriterAddBatchResult>* closure = rpc_pair->first;
        EXPECT_TRUE(closure->cntl.Failed());
        EXPECT_TRUE(closure->cntl.ErrorText().find(error_text) != std::string::npos);
        *rpc_pair->second = true;
    });

    int32_t num_profile = 0;
    int32_t num_stack_trace = 0;
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::load_diagnose_send", [&](void* arg) {
        RpcLoadDisagnoseTuple* rpc_tuple = (RpcLoadDisagnoseTuple*)arg;
        PLoadDiagnoseRequest* request = std::get<1>(*rpc_tuple);
        RefCountClosure<PLoadDiagnoseResult>* closure = std::get<2>(*rpc_tuple);
        if (request->has_profile() && request->profile()) {
            closure->result.mutable_profile_status()->set_status_code(TStatusCode::OK);
            _serialize_load_profile(std::get<0>(*rpc_tuple), closure->result.mutable_profile_data());
            num_profile += 1;
        }
        if (request->has_stack_trace() && request->stack_trace()) {
            closure->result.mutable_stack_trace_status()->set_status_code(TStatusCode::OK);
            num_stack_trace += 1;
        }
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::load_diagnose_join", [&](void* arg) {
        RefCountClosure<PLoadDiagnoseResult>* closure = (RefCountClosure<PLoadDiagnoseResult>*)arg;
        EXPECT_EQ(TStatusCode::OK, closure->result.profile_status().status_code());
    });

    ASSERT_OK(sink->open(runtime_state.get()));
    auto tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(_desc_tbl.tupleDescriptors[0].id);
    ChunkUniquePtr chunk = ChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(1));
    chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(1L));
    ASSERT_OK(sink->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_FALSE(sink->close(runtime_state.get(), Status::OK()).ok());
    ASSERT_EQ(expected_num_stack_trace, num_stack_trace);
    ASSERT_EQ(expected_num_profile, num_profile);
    ASSERT_EQ(expected_num_profile, runtime_state->load_channel_profile()->num_children());
}

TEST_F(TabletSinkIndexChannelTest, load_diagnose) {
    // not diagnose because the error is no rpc timeout
    test_load_diagnose_base("artificial failure", 30, false, false);
    // only diagnose profile. it's a small rpc timeout which is less than
    // config::load_diagnose_rpc_timeout_profile_threshold_ms and
    // config::load_diagnose_rpc_timeout_stack_trace_threshold_ms
    test_load_diagnose_base("[E1008]Reached timeout 30000ms@10.128.8.78:8060", 30, 1, 0);
    // not diagnose profile. it's a small rpc timeout, and only trigger profile every 20 times
    test_load_diagnose_base("[E1008]Reached timeout 30000ms@10.128.8.78:8060", 30, 0, 0);
    // diagnose both profile and stack trace because the timeout is larger than
    // config::load_diagnose_rpc_timeout_stack_trace_threshold_ms
    test_load_diagnose_base("[E1008]Reached timeout 1200000ms@10.128.8.78:8060", 1200, 3, 3);
}

TEST_F(TabletSinkIndexChannelTest, primary_replica_node_not_connected) {
    TQueryOptions query_options;
    query_options.__set_batch_size(4096);
    query_options.__set_query_timeout(3600);
    auto runtime_state = _build_runtime_state(query_options);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_join");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        RpcOpenPair* rpc_pair = (RpcOpenPair*)arg;
        RefCountClosure<PTabletWriterOpenResult>* closure = rpc_pair->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [&](void* arg) {
        RefCountClosure<PTabletWriterOpenResult>* closure = (RefCountClosure<PTabletWriterOpenResult>*)arg;
        EXPECT_FALSE(closure->cntl.Failed());
        EXPECT_EQ(TStatusCode::OK, closure->result.status().status_code());
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_send", [&](void* arg) {
        RpcAddChunkTuple* rpc_tuple = (RpcAddChunkTuple*)arg;
        // simulate the case where secondary replicas are waiting for the primary replica,
        // so will not reponse to the cooridnator be
        if (std::get<0>(*rpc_tuple) != 0) {
            return;
        }
        ReusableClosure<PTabletWriterAddBatchResult>* closure = std::get<2>(*rpc_tuple);
        closure->cntl.SetFailed("[R1][E112]Not connected to [10.128.8.0:8060]");
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [&](void* arg) {
        std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>* rpc_pair =
                (std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*)arg;
        ReusableClosure<PTabletWriterAddBatchResult>* closure = rpc_pair->first;
        EXPECT_TRUE(closure->cntl.Failed());
        *rpc_pair->second = true;
    });

    ASSERT_OK(sink->open(runtime_state.get()));
    auto tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(_desc_tbl.tupleDescriptors[0].id);
    ChunkUniquePtr chunk = ChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(1));
    ASSERT_OK(sink->send_chunk(runtime_state.get(), chunk.get()));
    Status status = sink->close(runtime_state.get(), Status::OK());
    ASSERT_FALSE(status.ok());
    ASSERT_TRUE(status.message().find("[R1][E112]Not connected to [10.128.8.0:8060]") != std::string::npos);
}

<<<<<<< HEAD:be/test/exec/tablet_sink_index_channel_test.cpp
=======
TEST_F(TabletSinkIndexChannelTest, open_request_carries_adaptive_load_spill_merge) {
    using AdaptiveMerge = PTabletWriterOpenRequest::LakeTabletParams::AdaptiveLoadSpillMerge;
    std::vector<std::optional<AdaptiveMerge>> sent;
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        auto* rpc_pair = static_cast<RpcOpenPair*>(arg);
        const auto& params = rpc_pair->first->lake_tablet_params();
        sent.push_back(params.has_adaptive_load_spill_merge() ? std::make_optional(params.adaptive_load_spill_merge())
                                                              : std::nullopt);
        rpc_pair->second->result.mutable_status()->set_status_code(TStatusCode::OK);
        rpc_pair->second->Run();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    TQueryOptions query_options;
    query_options.__set_batch_size(4096);
    query_options.__set_query_timeout(3600);
    for (bool adaptive : {false, true}) {
        auto runtime_state = _build_runtime_state(query_options);
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                        config::vector_chunk_size));
        runtime_state->set_desc_tbl(desc_tbl);

        TDataSink data_sink = _data_sink;
        data_sink.olap_table_sink.__set_is_lake_table(true);
        if (adaptive) {
            TAdaptiveLoadSpillMerge adaptive_merge;
            adaptive_merge.__set_min_bytes(3L << 30);
            adaptive_merge.__set_tasks(5);
            data_sink.olap_table_sink.__set_adaptive_load_spill_merge(adaptive_merge);
        }
        auto sink =
                std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
        ASSERT_OK(sink->init(data_sink, runtime_state.get()));
        ASSERT_OK(sink->prepare(runtime_state.get()));

        sent.clear();
        ASSERT_OK(sink->open(runtime_state.get()));
        ASSERT_FALSE(sent.empty());
        for (const auto& adaptive_merge : sent) {
            ASSERT_EQ(adaptive, adaptive_merge.has_value());
            if (adaptive) {
                EXPECT_EQ(3L << 30, adaptive_merge->min_bytes());
                EXPECT_EQ(5, adaptive_merge->tasks());
            }
        }
        (void)sink->close(runtime_state.get(), Status::Cancelled("test"));
    }
}

TEST_F(TabletSinkIndexChannelTest, open_request_carries_common_node_version) {
    std::vector<std::optional<std::string>> sent;
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        auto* rpc_pair = static_cast<RpcOpenPair*>(arg);
        const auto& params = rpc_pair->first->lake_tablet_params();
        sent.push_back(params.has_common_node_version() ? std::make_optional(params.common_node_version())
                                                        : std::nullopt);
        rpc_pair->second->result.mutable_status()->set_status_code(TStatusCode::OK);
        rpc_pair->second->Run();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    TQueryOptions query_options;
    query_options.__set_batch_size(4096);
    query_options.__set_query_timeout(3600);
    for (const auto& version : {std::optional<std::string>(), std::optional<std::string>("main-1111111")}) {
        auto runtime_state = _build_runtime_state(query_options);
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                        config::vector_chunk_size));
        runtime_state->set_desc_tbl(desc_tbl);

        TDataSink data_sink = _data_sink;
        data_sink.olap_table_sink.__set_is_lake_table(true);
        if (version.has_value()) {
            data_sink.olap_table_sink.__set_common_node_version(*version);
        }
        auto sink =
                std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
        ASSERT_OK(sink->init(data_sink, runtime_state.get()));
        ASSERT_OK(sink->prepare(runtime_state.get()));

        sent.clear();
        ASSERT_OK(sink->open(runtime_state.get()));
        ASSERT_FALSE(sent.empty());
        for (const auto& sent_version : sent) {
            EXPECT_EQ(version, sent_version);
        }
        (void)sink->close(runtime_state.get(), Status::Cancelled("test"));
    }
}

>>>>>>> 845d6fd ([BugFix] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#88762)):be/test/data_sink/tablet/tablet_sink_index_channel_test.cpp
// Verify that _send_request() releases protobuf memory via Swap before returning.
// This prevents cross-tracker memory accounting mismatch where protobuf memory allocated
// under process_mem_tracker (via SCOPED(nullptr)) would be freed under instance_mem_tracker.
TEST_F(TabletSinkIndexChannelTest, send_request_releases_protobuf_memory) {
    TQueryOptions query_options;
    query_options.__set_batch_size(4096);
    query_options.__set_query_timeout(3600);
    auto runtime_state = _build_runtime_state(query_options);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));

    size_t request_size_before_swap = 0;
    size_t request_size_after_swap = 0;

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::_send_request::after_swap");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        RpcOpenPair* rpc_pair = (RpcOpenPair*)arg;
        RefCountClosure<PTabletWriterOpenResult>* closure = rpc_pair->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [&](void* arg) {
        RefCountClosure<PTabletWriterOpenResult>* closure = (RefCountClosure<PTabletWriterOpenResult>*)arg;
        EXPECT_FALSE(closure->cntl.Failed());
        EXPECT_EQ(TStatusCode::OK, closure->result.status().status_code());
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_send", [&](void* arg) {
        RpcAddChunkTuple* rpc_tuple = (RpcAddChunkTuple*)arg;
        PTabletWriterAddChunksRequest* request = std::get<1>(*rpc_tuple);
        // Capture request size before Swap — should contain serialized chunk data
        request_size_before_swap = request->ByteSizeLong();
        ReusableClosure<PTabletWriterAddBatchResult>* closure = std::get<2>(*rpc_tuple);
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [&](void* arg) {
        std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>* rpc_pair =
                (std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*)arg;
        *rpc_pair->second = true;
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::_send_request::after_swap", [&](void* arg) {
        PTabletWriterAddChunksRequest* request = (PTabletWriterAddChunksRequest*)arg;
        // After Swap, request should be empty — protobuf memory released
        request_size_after_swap = request->ByteSizeLong();
    });

    ASSERT_OK(sink->open(runtime_state.get()));
    auto tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(_desc_tbl.tupleDescriptors[0].id);
    ChunkUniquePtr chunk = ChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(1));
    chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(1L));
    ASSERT_OK(sink->send_chunk(runtime_state.get(), chunk.get()));
    // close() flushes the buffered chunk and triggers _send_request with eos=true,
    // which serializes the chunk data and dispatches the RPC.
    (void)sink->close(runtime_state.get(), Status::OK());

    // Verify: before Swap the request had serialized chunk data, after Swap it's cleared
    EXPECT_GT(request_size_before_swap, 0);
    EXPECT_EQ(request_size_after_swap, 0);
}

// Reproduces the race condition fixed in _send_chunk_by_node where it directly
// iterated IndexChannel::_node_channels without holding _node_channels_mutex,
// concurrent with IndexChannel::init (incremental open) modifying the map.
//
// Uses SyncPoint to force the following interleaving:
//   Thread A (_send_chunk_by_node): acquires shared lock, begins iterating _node_channels
//   Thread B (IndexChannel::init):  tries to acquire exclusive lock — must block until A finishes
//
// Under TSAN, this would detect a data race if the shared lock were missing.
TEST_F(TabletSinkIndexChannelTest, ConcurrentSendAndIncrementalInit) {
    TQueryOptions query_options;
    auto runtime_state = _build_runtime_state(query_options);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->ClearTrace();
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Mock RPC open: immediately succeed
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        RpcOpenPair* rpc_pair = (RpcOpenPair*)arg;
        RefCountClosure<PTabletWriterOpenResult>* closure = rpc_pair->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [&](void* arg) {});

    // Mock RPC add_chunk: immediately succeed
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_send", [&](void* arg) {
        RpcAddChunkTuple* rpc_tuple = (RpcAddChunkTuple*)arg;
        ReusableClosure<PTabletWriterAddBatchResult>* closure = std::get<2>(*rpc_tuple);
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [&](void* arg) {
        auto* rpc_pair = (std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*)arg;
        *rpc_pair->second = true;
    });

    ASSERT_OK(sink->open(runtime_state.get()));

    // Add a new tablet location so incremental init() can find it.
    // Tablet 100 on node 0 (an existing node, so init will reuse the NodeChannel).
    std::vector<TTabletLocation> new_locations;
    TTabletLocation new_loc;
    new_loc.tablet_id = 100;
    new_loc.node_ids.push_back(0);
    new_locations.push_back(new_loc);
    sink->_location->add_locations(new_locations);

    auto* index_channel = sink->_channels[0].get();

    // Force deterministic interleaving:
    //   _send_chunk_by_node acquires shared lock → init::before_lock can proceed
    //   But init blocks on exclusive lock until the send finishes.
    SyncPoint::GetInstance()->LoadDependency({
            {"TabletSinkSender::_send_chunk_by_node::after_lock", "IndexChannel::init::before_lock"},
    });

    std::atomic<bool> send_done{false};
    std::atomic<bool> init_acquired_lock{false};

    SyncPoint::GetInstance()->SetCallBack("IndexChannel::init::after_lock", [&](void*) {
        init_acquired_lock.store(true);
        // With the fix: shared lock is held during send, so exclusive lock
        // can only be acquired after send releases it.
        EXPECT_TRUE(send_done.load());
    });

    // Thread A: send a chunk (which calls _send_chunk_by_node, holding shared lock)
    auto tuple_desc = runtime_state->desc_tbl().get_tuple_descriptor(_desc_tbl.tupleDescriptors[0].id);
    ChunkUniquePtr chunk = ChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(1));
    chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(int64_t(1)));

    std::thread sender([&]() {
        auto st = sink->send_chunk(runtime_state.get(), chunk.get());
        send_done.store(true);
        // send_chunk may fail because the mock doesn't fully simulate the BE,
        // but that's OK — we only care that the shared lock was held during iteration.
    });

    // Thread B: incremental init (modifies _node_channels under exclusive lock)
    PTabletWithPartition new_tablet;
    new_tablet.set_tablet_id(100);
    new_tablet.set_partition_id(1);
    auto* replica = new_tablet.add_replicas();
    replica->set_host("10.128.8.0");
    replica->set_port(8060);
    replica->set_node_id(0);

    std::thread initializer([&]() {
        // This will try to acquire exclusive _node_channels_mutex.
        // With the fix, it blocks until sender releases the shared lock.
        auto st = index_channel->init(runtime_state.get(), {new_tablet}, true);
        // init may fail because NodeChannel::init requires more setup,
        // but we only care that the lock ordering is correct.
    });

    sender.join();
    initializer.join();

    // Verify the lock ordering was respected: init got the exclusive lock
    // only after send released the shared lock.
    EXPECT_TRUE(init_acquired_lock.load());

    (void)sink->close(runtime_state.get(), Status::OK());
}

TEST_F(TabletSinkIndexChannelTest, LoadDictIdentityIsOptionalAndDoesNotReplaceVersion) {
    auto make_global_dict = [](int32_t column_id, int64_t version, std::vector<int32_t> ids,
                               std::vector<std::string> strings) {
        TGlobalDict dict;
        dict.__set_columnId(column_id);
        dict.__set_version(version);
        dict.__set_ids(std::move(ids));
        dict.__set_strings(std::move(strings));
        return dict;
    };
    RuntimeState state;
    state._obj_pool = std::make_shared<ObjectPool>();
    state._instance_mem_pool = std::make_unique<MemPool>();
    auto legacy = make_global_dict(1, 100, {1}, {"A"});
    auto zero = make_global_dict(2, 200, {1}, {"B"});
    auto negative = make_global_dict(3, 300, {1}, {"C"});
    zero.__set_content_identity(0);
    negative.__set_content_identity(-7);
    ASSERT_OK(state.init_load_global_dict({legacy, zero, negative}));
    EXPECT_EQ(0, state.load_dict_content_identities().count(1));
    EXPECT_EQ(0, state.load_dict_content_identities().at(2));
    EXPECT_EQ(-7, state.load_dict_content_identities().at(3));
    EXPECT_EQ(100, state.load_dict_versions().at(1));
    EXPECT_EQ(200, state.load_dict_versions().at(2));
    EXPECT_EQ(300, state.load_dict_versions().at(3));
}

TEST_F(TabletSinkIndexChannelTest, DictionaryIdentityAggregationPreservesColumnOrder) {
    TQueryOptions options;
    auto state = _build_runtime_state(options);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(state.get(), _object_pool.get(), _desc_tbl, &desc_tbl, config::vector_chunk_size));
    state->set_desc_tbl(desc_tbl);
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, state.get());
    ASSERT_OK(sink->init(_data_sink, state.get()));
    ASSERT_OK(sink->prepare(state.get()));
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [](void* arg) {
        auto* rpc = static_cast<std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*>(arg);
        *rpc->second = true;
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_join");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto receive = [&](NodeChannel& channel, const PTabletInfo& tablet) {
        ASSERT_OK(channel.init(state.get()));
        ReusableClosure<PTabletWriterAddBatchResult> closure;
        closure.request_size = 0;
        closure.result.mutable_status()->set_status_code(TStatusCode::OK);
        closure.result.add_tablet_vec()->CopyFrom(tablet);
        closure.ref();
        closure.ref();
        closure.Run();
        ASSERT_OK(channel._wait_request(&closure));
        EXPECT_TRUE(closure.unref());
    };
    {
        NodeChannel channel(sink.get(), 0, false);
        PTabletInfo legacy;
        legacy.set_tablet_id(1);
        legacy.set_schema_hash(0);
        legacy.add_valid_dict_cache_columns("c");
        legacy.add_valid_dict_collected_version(100);
        receive(channel, legacy);
        receive(channel, legacy);
        EXPECT_TRUE(channel._valid_dict_cache_info.content_identities.empty());
        ASSERT_OK(channel.close_wait(state.get()));
        EXPECT_TRUE(channel._tablet_commit_infos[0].valid_dict_content_identities.empty());
        EXPECT_TRUE(channel._valid_dict_cache_info.invalid_dict_cache_column_set.empty());
        EXPECT_EQ(100, channel._valid_dict_cache_info.valid_dict_cache_column_set.at("c"));
    }

    NodeChannel channel(sink.get(), 0, false);
    PTabletInfo report;
    report.set_tablet_id(1);
    report.set_schema_hash(0);
    report.add_valid_dict_cache_columns("c");
    report.add_valid_dict_collected_version(100);
    report.add_valid_dict_content_identities(0);
    report.add_valid_dict_cache_columns("d");
    report.add_valid_dict_collected_version(101);
    report.add_valid_dict_content_identities(-7);
    receive(channel, report);
    PTabletInfo reordered = report;
    reordered.set_valid_dict_cache_columns(0, "d");
    reordered.set_valid_dict_cache_columns(1, "c");
    reordered.set_valid_dict_collected_version(0, 101);
    reordered.set_valid_dict_collected_version(1, 100);
    reordered.set_valid_dict_content_identities(0, -7);
    reordered.set_valid_dict_content_identities(1, 0);
    receive(channel, reordered);
    PTabletInfo secondary;
    secondary.set_tablet_id(2);
    secondary.set_schema_hash(0);
    receive(channel, secondary);
    EXPECT_EQ(0, channel._valid_dict_cache_info.content_identities.at("c"));
    EXPECT_EQ(-7, channel._valid_dict_cache_info.content_identities.at("d"));
    EXPECT_TRUE(channel._valid_dict_cache_info.invalid_dict_cache_column_set.empty());
    ASSERT_OK(channel.close_wait(state.get()));
    const auto& commit = channel._tablet_commit_infos[0];
    ASSERT_EQ(2, commit.valid_dict_cache_columns.size());
    ASSERT_EQ(2, commit.valid_dict_collected_versions.size());
    ASSERT_EQ(2, commit.valid_dict_content_identities.size());
    for (size_t i = 0; i < commit.valid_dict_cache_columns.size(); ++i) {
        const auto& column = commit.valid_dict_cache_columns[i];
        EXPECT_EQ(channel._valid_dict_cache_info.valid_dict_cache_column_set.at(column),
                  commit.valid_dict_collected_versions[i]);
        EXPECT_EQ(channel._valid_dict_cache_info.content_identities.at(column),
                  commit.valid_dict_content_identities[i]);
    }
}

} // namespace starrocks
