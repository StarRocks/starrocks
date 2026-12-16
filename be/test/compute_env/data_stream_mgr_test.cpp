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

#include "compute_env/data_stream/data_stream_mgr.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/config_exec_flow_fwd.h"
#include "compute_env/data_stream/data_stream_recvr.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "types/datum.h"

namespace starrocks {

TEST(DataStreamMgr, pass_through_buffer_test) {
    auto mgr = std::make_unique<DataStreamMgr>();

    TUniqueId query_id;
    query_id.lo = 1121;
    query_id.hi = 2023;

    // register the same query_id twice
    mgr->prepare_pass_through_chunk_buffer(query_id, nullptr);
    mgr->prepare_pass_through_chunk_buffer(query_id, nullptr);

    // unregister one
    mgr->destroy_pass_through_chunk_buffer(query_id);
    // close with no issue
    mgr->close();
    // unregister for the second
    mgr->destroy_pass_through_chunk_buffer(query_id);
    // no issue, all resources released
    mgr.reset();
}

// A transmit_chunk RPC finds the receiver and passes add_chunks()'s _is_cancelled check, then the receiving
// fragment finishes and is torn down (ExchangeSourceOperator closes and cancels the receiver, then the fragment
// and its descriptor table are freed) before the RPC builds the chunk meta for its first chunk.
// Building the chunk meta must not read the freed descriptors: this crashed a CN with std::bad_array_new_length
// thrown from TypeDescriptor's copy constructor, and is a heap-use-after-free under ASAN.
TEST(DataStreamMgr, transmit_chunk_after_receiver_fragment_torn_down) {
    auto mgr = std::make_unique<DataStreamMgr>();

    TUniqueId query_id;
    query_id.hi = 0x01a23911;
    query_id.lo = 0x4d;
    TUniqueId finst_id;
    finst_id.hi = query_id.hi;
    finst_id.lo = query_id.lo + 1;
    const PlanNodeId node_id = 7;

    TQueryOptions query_options;
    TQueryGlobals query_globals;
    auto runtime_state = std::make_unique<RuntimeState>(query_id, finst_id, query_options, query_globals, nullptr);
    runtime_state->init_instance_mem_tracker();
    mgr->prepare_pass_through_chunk_buffer(query_id, nullptr);

    // The descriptor table lives as long as the fragment, like the one in the RuntimeState's object pool.
    auto desc_pool = std::make_unique<ObjectPool>();
    TDescriptorTableBuilder desc_tbl_builder;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("c0").column_pos(0).build());
    tuple_builder.add_slot(TSlotDescriptorBuilder().string_type(32).column_name("c1").column_pos(1).build());
    tuple_builder.build(&desc_tbl_builder);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(
            DescriptorTbl::create(runtime_state.get(), desc_pool.get(), desc_tbl_builder.desc_tbl(), &desc_tbl, 4096));
    TupleDescriptor* tuple_desc = desc_tbl->get_tuple_descriptor(0);
    ASSERT_NE(nullptr, tuple_desc);
    ASSERT_EQ(2, tuple_desc->slots().size());
    const SlotId slot0 = tuple_desc->slots()[0]->id();
    const SlotId slot1 = tuple_desc->slots()[1]->id();

    auto recvr = mgr->create_recvr(runtime_state.get(), RecordDescriptor(tuple_desc), finst_id, node_id,
                                   /*num_senders*/ 1, config::exchg_node_buffer_size_bytes, /*is_merging*/ false,
                                   std::make_shared<QueryStatisticsRecvr>(), /*is_pipeline*/ true,
                                   /*degree_of_parallelism*/ 1, /*keep_order*/ false);
    recvr->bind_profile(0, std::make_shared<RuntimeProfile>("exchange"));

    // The first (not pass-through) request of the sender, so the receiver has to build the chunk meta.
    Chunk chunk;
    auto c0 = ColumnHelper::create_column(TypeDescriptor(TYPE_INT), true);
    c0->append_datum(Datum(int32_t(1)));
    auto c1 = ColumnHelper::create_column(TypeDescriptor::create_varchar_type(32), true);
    c1->append_datum(Datum(Slice("a")));
    chunk.append_column(std::move(c0), slot0);
    chunk.append_column(std::move(c1), slot1);
    ASSIGN_OR_ABORT(auto pchunk, serde::ProtobufChunkSerde::serialize(chunk));

    PTransmitChunkParams request;
    request.mutable_finst_id()->set_hi(finst_id.hi);
    request.mutable_finst_id()->set_lo(finst_id.lo);
    request.set_node_id(node_id);
    request.set_sender_id(0);
    request.set_be_number(0);
    request.set_eos(false);
    request.set_sequence(0);
    *request.add_chunks() = std::move(pchunk);

    constexpr const char* kBeforeLock = "DataStreamRecvr::PipelineSenderQueue::try_to_build_chunk_meta:before_lock";
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([kBeforeLock] {
        SyncPoint::GetInstance()->ClearCallBack(kBeforeLock);
        SyncPoint::GetInstance()->DisableProcessing();
    });
    bool torn_down = false;
    SyncPoint::GetInstance()->SetCallBack(kBeforeLock, [&](void*) {
        // The receiving fragment finishes: ExchangeSourceOperator closes and deregisters the receiver,
        // then the fragment and its descriptor table are destroyed. The RPC still holds the receiver.
        recvr->close();
        recvr.reset();
        mgr->destroy_pass_through_chunk_buffer(query_id);
        runtime_state.reset();
        desc_pool.reset();
        torn_down = true;
    });

    google::protobuf::Closure* done = nullptr;
    // A chunk for a receiver that is gone is dropped, the same as for a receiver that is not found.
    ASSERT_OK(mgr->transmit_chunk(request, &done));
    ASSERT_TRUE(torn_down);
}

} // namespace starrocks
