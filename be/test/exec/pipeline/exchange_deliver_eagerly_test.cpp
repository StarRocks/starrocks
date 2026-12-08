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

#include <gtest/gtest.h>

#include <memory>
#include <unordered_set>
#include <vector>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/config_exec_flow_fwd.h"
#include "common/runtime_profile.h"
#include "compute_env/data_stream/data_stream_mgr.h"
#include "compute_env/data_stream/data_stream_recvr.h"
#include "compute_env/data_stream/local_pass_through_buffer.h"
#include "exec/exchange_node.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/descriptors.h"
#include "runtime/query_statistics.h"
#include "runtime/runtime_state.h"
#include "types/datum.h"

namespace starrocks {

namespace {

TPlanNode plan_node(TPlanNodeId id, TPlanNodeType::type type, int num_children, int64_t limit = -1) {
    TPlanNode node;
    node.__set_node_id(id);
    node.__set_node_type(type);
    node.__set_num_children(num_children);
    node.__set_limit(limit);
    return node;
}

TPlanNode agg_node(TPlanNodeId id, int64_t limit, bool with_agg_function) {
    TPlanNode node = plan_node(id, TPlanNodeType::AGGREGATION_NODE, 1, limit);
    TAggregationNode agg;
    if (with_agg_function) {
        agg.aggregate_functions.emplace_back();
    }
    node.__set_agg_node(agg);
    return node;
}

TPlanNode gather_exchange(TPlanNodeId id, int64_t limit, TPartitionType::type type = TPartitionType::UNPARTITIONED) {
    TPlanNode node = plan_node(id, TPlanNodeType::EXCHANGE_NODE, 0, limit);
    TExchangeNode exchange;
    exchange.__set_partition_type(type);
    node.__set_exchange_node(exchange);
    return node;
}

using Ids = std::unordered_set<TPlanNodeId>;

} // namespace

// Root fragment of a DISTINCT ... LIMIT 1: a gather exchange with LIMIT 1.
TEST(ExchangeFeedsLimitTest, exchange_with_own_limit) {
    EXPECT_EQ(Ids({5}), ExchangeNode::exchanges_feeding_limit({plan_node(5, TPlanNodeType::EXCHANGE_NODE, 0, 1)}));
}

// Merge fragment of a DISTINCT ... LIMIT 1: the DISTINCT merge (no aggregate functions) with LIMIT 1 over the
// shuffle exchange.
TEST(ExchangeFeedsLimitTest, distinct_with_limit_over_exchange) {
    EXPECT_EQ(Ids({3}), ExchangeNode::exchanges_feeding_limit(
                                {agg_node(4, 1, false), plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)}));
}

TEST(ExchangeFeedsLimitTest, streaming_nodes_pass_the_limit_down) {
    EXPECT_EQ(Ids({3}), ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::PROJECT_NODE, 1, 10),
                                                               plan_node(2, TPlanNodeType::DECODE_NODE, 1),
                                                               plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)}));
    EXPECT_EQ(Ids({2, 3}), ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::UNION_NODE, 2, 10),
                                                                  plan_node(2, TPlanNodeType::EXCHANGE_NODE, 0),
                                                                  plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)}));
}

TEST(ExchangeFeedsLimitTest, no_limit_marks_nothing) {
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit(
                        {agg_node(4, -1, false), plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)})
                        .empty());
}

// Nodes that must read all of their input anyway do not pass the LIMIT down.
TEST(ExchangeFeedsLimitTest, blocking_nodes_stop_the_limit) {
    // GROUP BY with an aggregate function and LIMIT 10.
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit(
                        {agg_node(4, 10, true), plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)})
                        .empty());
    // DISTINCT with HAVING.
    TPlanNode having = agg_node(4, 10, false);
    having.__set_conjuncts({TExpr()});
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit({having, plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)}).empty());
    // TopN.
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit(
                        {plan_node(2, TPlanNodeType::SORT_NODE, 1, 10), plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)})
                        .empty());
    // A filter holds small chunks back, so it does not pass the LIMIT down.
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::PROJECT_NODE, 1, 10),
                                                       plan_node(2, TPlanNodeType::SELECT_NODE, 1),
                                                       plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)})
                        .empty());
    // A DISTINCT without a LIMIT of its own reads all of its input even under a LIMIT further up.
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::PROJECT_NODE, 1, 10),
                                                       agg_node(4, -1, false),
                                                       plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)})
                        .empty());
    // A blocking node below a streaming one still stops it.
    EXPECT_TRUE(ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::PROJECT_NODE, 1, 10),
                                                       agg_node(4, -1, true),
                                                       plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)})
                        .empty());
}

// A join passes the LIMIT to its probe side only; children are visited in prefix order.
TEST(ExchangeFeedsLimitTest, join_probe_side_only) {
    EXPECT_EQ(Ids({2}), ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::HASH_JOIN_NODE, 2, 100),
                                                               plan_node(2, TPlanNodeType::EXCHANGE_NODE, 0),
                                                               plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0)}));
    // The build side's own LIMIT still marks it.
    EXPECT_EQ(Ids({3}), ExchangeNode::exchanges_feeding_limit({plan_node(1, TPlanNodeType::HASH_JOIN_NODE, 2),
                                                               plan_node(2, TPlanNodeType::EXCHANGE_NODE, 0),
                                                               plan_node(3, TPlanNodeType::EXCHANGE_NODE, 0, 5)}));
}

// The root fragment of a DISTINCT ... LIMIT 1: a gather exchange with LIMIT 1 feeding the result sink. It runs one
// driver; with several, the drivers that got no row would wait for every sender and keep the result sink open.
TEST(ExchangeSingleDriverTest, root_gather_exchange_with_small_limit) {
    EXPECT_EQ(5, ExchangeNode::single_driver_exchange({gather_exchange(5, 1)}, 4096));
    EXPECT_EQ(5, ExchangeNode::single_driver_exchange({gather_exchange(5, 4096)}, 4096));
}

TEST(ExchangeSingleDriverTest, other_exchanges_keep_their_drivers) {
    // No LIMIT, or more rows than one chunk.
    EXPECT_EQ(-1, ExchangeNode::single_driver_exchange({gather_exchange(5, -1)}, 4096));
    EXPECT_EQ(-1, ExchangeNode::single_driver_exchange({gather_exchange(5, 4097)}, 4096));
    // A shuffle: senders route rows by the receiver's DOP, so it must not change.
    EXPECT_EQ(-1,
              ExchangeNode::single_driver_exchange({gather_exchange(5, 1, TPartitionType::HASH_PARTITIONED)}, 4096));
    // Partition type unknown.
    EXPECT_EQ(-1, ExchangeNode::single_driver_exchange({plan_node(5, TPlanNodeType::EXCHANGE_NODE, 0, 1)}, 4096));
    // Not the fragment root: an operator above it may need the fragment's DOP.
    EXPECT_EQ(-1, ExchangeNode::single_driver_exchange(
                          {plan_node(1, TPlanNodeType::PROJECT_NODE, 1, 1), gather_exchange(5, 1)}, 4096));
    EXPECT_EQ(-1, ExchangeNode::single_driver_exchange({}, 4096));
}

// The receiver batches: one chunk from one sender, with another sender still running, is not offered to the
// consumer. Under a LIMIT that holds the answer row back until every sender has read all of its input. Delivering
// eagerly offers it at once.
TEST(ExchangeDeliverEagerlyTest, receiver_offers_a_single_chunk_only_when_eager) {
    auto mgr = std::make_unique<DataStreamMgr>();

    TUniqueId query_id;
    query_id.hi = 0x5eed;
    query_id.lo = 0x100;
    TUniqueId finst_id;
    finst_id.hi = query_id.hi;
    finst_id.lo = query_id.lo + 1;
    const PlanNodeId node_id = 1;

    TQueryOptions query_options;
    TQueryGlobals query_globals;
    auto runtime_state = std::make_unique<RuntimeState>(query_id, finst_id, query_options, query_globals, nullptr);
    runtime_state->init_instance_mem_tracker();
    mgr->prepare_pass_through_chunk_buffer(query_id, nullptr);

    auto recvr = mgr->create_recvr(runtime_state.get(), RecordDescriptor(), finst_id, node_id, /*num_senders*/ 2,
                                   config::exchg_node_buffer_size_bytes, /*is_merging*/ false,
                                   std::make_shared<QueryStatisticsRecvr>(), /*is_pipeline*/ true,
                                   /*degree_of_parallelism*/ 1, /*keep_order*/ false);
    recvr->bind_profile(0, std::make_shared<RuntimeProfile>("exchange"));

    // Sender 0 hands over one 1-row chunk through the local pass-through path and stays open; sender 1 is running.
    auto chunk = std::make_shared<Chunk>();
    auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_BIGINT), false);
    column->append_datum(Datum(int64_t(42)));
    chunk->append_column(std::move(column), 0);
    PassThroughContext pass_through(mgr->get_pass_through_chunk_buffer(query_id), finst_id, node_id);
    pass_through.init();
    pass_through.append_chunk(/*sender_id*/ 0, chunk.get(), /*chunk_size*/ 8, /*driver_sequence*/ -1);

    PTransmitChunkParams request;
    request.mutable_finst_id()->set_hi(finst_id.hi);
    request.mutable_finst_id()->set_lo(finst_id.lo);
    request.set_node_id(node_id);
    request.set_sender_id(0);
    request.set_be_number(0);
    request.set_sequence(0);
    request.set_eos(false);
    request.set_use_pass_through(true);
    ::google::protobuf::Closure* done = nullptr;
    ASSERT_OK(mgr->transmit_chunk(request, &done));

    EXPECT_FALSE(recvr->has_output_for_pipeline(0));

    recvr->set_deliver_eagerly(true);
    EXPECT_TRUE(recvr->has_output_for_pipeline(0));
    ChunkUniquePtr received;
    ASSERT_OK(recvr->get_chunk_for_pipeline(&received, 0));
    ASSERT_TRUE(received != nullptr);
    EXPECT_EQ(1, received->num_rows());

    // Drained: nothing to offer, even when delivering eagerly.
    EXPECT_FALSE(recvr->has_output_for_pipeline(0));

    recvr->close();
    recvr.reset();
    mgr->destroy_pass_through_chunk_buffer(query_id);
}

} // namespace starrocks
