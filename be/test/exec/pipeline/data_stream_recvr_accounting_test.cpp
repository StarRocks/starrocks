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

// Observations for receiver queue memory accounting (research). See
// 20261225-内存统计与归属调研.md E3.

#include <gtest/gtest.h>

#include <memory>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/config_exec_flow_fwd.h"
#include "common/runtime_profile.h"
#include "compute_env/data_stream/data_stream_mgr.h"
#include "compute_env/data_stream/data_stream_recvr.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/current_thread.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "types/datum.h"

namespace starrocks {

class PipelineReceiverAccountingTest : public ::testing::Test {
protected:
    void SetUp() override {
        _query_id.hi = 0x01a23911;
        _query_id.lo = 0x4d;
        _finst_id.hi = _query_id.hi;
        _finst_id.lo = _query_id.lo + 1;
        _mgr->prepare_pass_through_chunk_buffer(_query_id, nullptr);

        TQueryOptions options;
        TQueryGlobals globals;
        _runtime_state = std::make_unique<RuntimeState>(_query_id, _finst_id, options, globals, nullptr);
        _runtime_state->init_instance_mem_tracker();

        TDescriptorTableBuilder desc_tbl_builder;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("c0").column_pos(0).build());
        tuple_builder.build(&desc_tbl_builder);
        ASSERT_OK(DescriptorTbl::create(_runtime_state.get(), &_desc_pool, desc_tbl_builder.desc_tbl(), &_desc_tbl,
                                        4096));
        _tuple_desc = _desc_tbl->get_tuple_descriptor(0);
        ASSERT_NE(nullptr, _tuple_desc);
        _slot0 = _tuple_desc->slots()[0]->id();
    }

    void TearDown() override {
        _mgr->destroy_pass_through_chunk_buffer(_query_id);
        _runtime_state.reset();
    }

    std::shared_ptr<DataStreamRecvr> make_recvr(RuntimeState* state, int32_t dop = 1) {
        auto recvr = _mgr->create_recvr(state, RecordDescriptor(_tuple_desc), _finst_id, _node_id,
                                        /*num_senders*/ 1, config::exchg_node_buffer_size_bytes,
                                        /*is_merging*/ false, std::make_shared<QueryStatisticsRecvr>(),
                                        /*is_pipeline*/ true, dop, /*keep_order*/ false);
        recvr->bind_profile(0, std::make_shared<RuntimeProfile>("exchange"));
        return recvr;
    }

    static PTransmitChunkParams make_request(const TUniqueId& finst_id, PlanNodeId node_id, SlotId slot0,
                                             int32_t driver_sequence = 0) {
        Chunk chunk;
        auto c0 = ColumnHelper::create_column(TypeDescriptor(TYPE_INT), false);
        c0->append_datum(Datum(int32_t(1)));
        chunk.append_column(std::move(c0), slot0);
        auto pchunk = serde::ProtobufChunkSerde::serialize(chunk);
        CHECK(pchunk.ok());

        PTransmitChunkParams request;
        request.mutable_finst_id()->set_hi(finst_id.hi);
        request.mutable_finst_id()->set_lo(finst_id.lo);
        request.set_node_id(node_id);
        request.set_sender_id(0);
        request.set_be_number(0);
        request.set_eos(false);
        request.set_sequence(0);
        request.set_is_pipeline_level_shuffle(true);
        request.add_driver_sequences(driver_sequence);
        *request.add_chunks() = std::move(pchunk.value());
        return request;
    }

    std::unique_ptr<DataStreamMgr> _mgr = std::make_unique<DataStreamMgr>();
    TUniqueId _query_id;
    TUniqueId _finst_id;
    PlanNodeId _node_id = 8;
    std::unique_ptr<RuntimeState> _runtime_state;
    ObjectPool _desc_pool;
    DescriptorTbl* _desc_tbl = nullptr;
    TupleDescriptor* _tuple_desc = nullptr;
    SlotId _slot0 = -1;
};

// REGRESSION (E3): PipelineSenderQueue::short_circuit() must subtract the drained chunk bytes from
// the PeakBufferMemoryBytes high-water counter. Its current value returns to zero and the recorded
// peak remains the pre-drain high-water mark.
TEST_F(PipelineReceiverAccountingTest, short_circuit_keeps_peak_buffer_memory_balanced) {
    auto recvr = make_recvr(_runtime_state.get());
    auto request = make_request(_finst_id, _node_id, _slot0);
    const size_t chunk_bytes = request.chunks(0).data().size();
    ASSERT_GT(chunk_bytes, 0);

    google::protobuf::Closure* done = nullptr;
    ASSERT_OK(_mgr->transmit_chunk(request, &done));
    EXPECT_EQ(chunk_bytes, recvr->num_buffered_bytes_for_test());
    auto* peak = recvr->peak_buffer_mem_counter_for_test(0);
    ASSERT_NE(nullptr, peak);
    EXPECT_EQ(static_cast<int64_t>(chunk_bytes), peak->current_value());
    EXPECT_EQ(static_cast<int64_t>(chunk_bytes), COUNTER_VALUE(peak));

    recvr->short_circuit_for_pipeline(0);
    EXPECT_EQ(0u, recvr->num_buffered_bytes_for_test());
    EXPECT_EQ(0, peak->current_value());
    EXPECT_EQ(static_cast<int64_t>(chunk_bytes), COUNTER_VALUE(peak));
    recvr->close();
}

// REGRESSION (E3): clean_buffer_queues() uses the process tracker while draining receiver queues,
// but must restore the caller's TLS tracker (a driver thread's instance tracker) on return.
TEST_F(PipelineReceiverAccountingTest, clean_buffer_queues_restores_caller_tls_tracker) {
    MemTracker* process = RuntimeEnv::GetInstance()->process_mem_tracker();
    auto query = std::make_shared<MemTracker>(MemTrackerType::QUERY, int64_t{1} << 40, "recvr_query", process);
    _runtime_state->init_mem_trackers(query);
    MemTracker* instance = _runtime_state->instance_mem_tracker();
    auto recvr = make_recvr(_runtime_state.get());

    {
        CurrentThreadMemTrackerSetter setter(instance);
        ASSERT_EQ(instance, CurrentThread::mem_tracker());
        recvr->close();
        EXPECT_EQ(instance, CurrentThread::mem_tracker());
    }
}

// REGRESSION (#3): RPC metrics are selected round-robin at add_chunks time, which may
// differ from the target driver_sequence. The charged peak counter must be stored on the
// item so short_circuit subtracts from the same counter instead of another driver's counter.
TEST_F(PipelineReceiverAccountingTest, short_circuit_deducts_from_enqueue_metrics_not_driver_metrics) {
    auto recvr = make_recvr(_runtime_state.get(), /*dop*/ 2);
    recvr->bind_profile(1, std::make_shared<RuntimeProfile>("exchange1"));
    auto request = make_request(_finst_id, _node_id, _slot0, /*driver_sequence*/ 1);
    const size_t chunk_bytes = request.chunks(0).data().size();
    ASSERT_GT(chunk_bytes, 0);

    google::protobuf::Closure* done = nullptr;
    ASSERT_OK(_mgr->transmit_chunk(request, &done));

    auto* metrics0 = recvr->peak_buffer_mem_counter_for_test(0);
    auto* metrics1 = recvr->peak_buffer_mem_counter_for_test(1);
    ASSERT_NE(nullptr, metrics0);
    ASSERT_NE(nullptr, metrics1);
    // The first RPC uses round-robin metrics[0] while the chunk goes to driver 1's queue.
    EXPECT_EQ(static_cast<int64_t>(chunk_bytes), metrics0->current_value());
    EXPECT_EQ(static_cast<int64_t>(chunk_bytes), COUNTER_VALUE(metrics0));
    EXPECT_EQ(0, metrics1->current_value());
    EXPECT_EQ(0, COUNTER_VALUE(metrics1));

    recvr->short_circuit_for_pipeline(1);
    EXPECT_EQ(0u, recvr->num_buffered_bytes_for_test());
    EXPECT_EQ(0, metrics0->current_value());
    EXPECT_EQ(static_cast<int64_t>(chunk_bytes), COUNTER_VALUE(metrics0));
    EXPECT_EQ(0, metrics1->current_value());
    EXPECT_EQ(0, COUNTER_VALUE(metrics1));
    recvr->close();
}

} // namespace starrocks
