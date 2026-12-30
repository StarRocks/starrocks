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
#include <vector>

#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/object_pool.h"
#include "exec/aggregator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_blocking_sink_operator.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/assert.h"
#include "testutil/desc_tbl_helper.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks::pipeline {

class AggregateDistinctLimitTest : public ::testing::Test {
protected:
    void SetUp() override {
        _state = _pool.add(new RuntimeState(TUniqueId(), TQueryOptions(), TQueryGlobals(), nullptr));
        _state->set_chunk_size(4096);
        // Tuple 0 is the input, 1 the intermediate and 2 the output tuple; each holds one BIGINT key, so the
        // descriptor table assigns slot ids 0, 1 and 2.
        const SlotTypeInfoArray key = {{"k", TYPE_BIGINT, false}};
        _desc_tbl = DescTblHelper::generate_desc_tbl(_state, _pool,
                                                     DescTblHelper::create_slot_type_desc_info_arrays({key, key, key}));
        _state->set_desc_tbl(_desc_tbl);
    }

    // The plan node the FE sends for a DISTINCT on k (grouping by k, no aggregate functions) with the given LIMIT.
    // share_limit is what enable_aggregation_pipeline_share_limit (on by default) sends: the sinks of one aggregation
    // count their keys against one LIMIT.
    static TPlanNode distinct_node(int64_t limit, bool share_limit) {
        TPlanNode tnode;
        tnode.__set_node_id(1);
        tnode.__set_node_type(TPlanNodeType::AGGREGATION_NODE);
        tnode.__set_num_children(1);
        tnode.__set_limit(limit);
        tnode.__set_row_tuples({2});
        tnode.__set_nullable_tuples({false});

        TAggregationNode agg;
        const TTypeDesc bigint = ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::BIGINT);
        agg.__set_grouping_exprs(
                {ExprsTestHelper::create_slot_expr(ExprsTestHelper::create_slot_expr_node(0, 0, bigint, false))});
        agg.__set_aggregate_functions({});
        agg.__set_intermediate_tuple_id(1);
        agg.__set_output_tuple_id(2);
        agg.__set_need_finalize(true);
        agg.__set_streaming_preaggregation_mode(TStreamingPreaggregationMode::AUTO);
        agg.__set_enable_pipeline_share_limit(share_limit);
        tnode.__set_agg_node(agg);
        return tnode;
    }

    // A chunk of `rows` rows, every one carrying the key `key`.
    static ChunkPtr chunk_of(int64_t key, size_t rows) {
        auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_BIGINT), false);
        for (size_t i = 0; i < rows; ++i) {
            column->append_datum(Datum(key));
        }
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(std::move(column), 0);
        return chunk;
    }

    // An AggregatorFactory keeps a reference to its plan node, so the node has to outlive it.
    const TPlanNode& node(int64_t limit, bool share_limit = false) {
        return *_pool.add(new TPlanNode(distinct_node(limit, share_limit)));
    }

    // The blocking-sink factory of one aggregation. Every sink it creates is one driver of that aggregation, and
    // with share_limit they all count against one LIMIT.
    OpFactoryPtr blocking_sink_factory(int64_t limit, bool share_limit) {
        auto aggregators = std::make_shared<AggregatorFactory>(node(limit, share_limit));
        _factories.emplace_back(
                std::make_shared<AggregateDistinctBlockingSinkOperatorFactory>(2, 1, aggregators, nullptr));
        return _factories.back();
    }

    OperatorPtr prepared(OperatorPtr op) {
        // The order a pipeline driver uses: operator-level prepare, then the per-driver local state.
        EXPECT_OK(op->prepare(_state));
        EXPECT_OK(op->prepare_local_state(_state));
        _ops.push_back(op);
        return op;
    }

    void TearDown() override {
        for (auto& op : _ops) {
            op->close(_state);
        }
    }

    ObjectPool _pool;
    RuntimeState* _state = nullptr;
    DescriptorTbl* _desc_tbl = nullptr;
    std::vector<OpFactoryPtr> _factories;
    std::vector<OperatorPtr> _ops;
};

// Each pre-cache lane must retain every key of its tablet without using the shared countdown.
// The post-cache aggregation still stops at the LIMIT, checked before processing the next chunk.
TEST_F(AggregateDistinctLimitTest, PreCacheSinksKeepEveryKeyOfTheirTablet) {
    for (bool share_limit : {false, true}) {
        SCOPED_TRACE(share_limit ? "shared limit" : "local limit");
        for (AggrMode mode : {AM_BLOCKING_PRE_CACHE, AM_BLOCKING_POST_CACHE}) {
            const bool pre_cache = mode == AM_BLOCKING_PRE_CACHE;
            SCOPED_TRACE(pre_cache ? "pre-cache" : "post-cache");
            auto factory = blocking_sink_factory(/*limit=*/2, share_limit);
            auto aggregators = std::static_pointer_cast<AggregateDistinctBlockingSinkOperatorFactory>(factory)
                                       ->aggregator_factory();
            aggregators->set_aggr_mode(mode);
            auto first = prepared(factory->create(/*dop=*/2, /*driver_sequence=*/0));
            auto second = prepared(factory->create(/*dop=*/2, /*driver_sequence=*/1));

            for (int64_t key : {1, 2, 3}) {
                ASSERT_OK(first->push_chunk(_state, chunk_of(key, 10)));
            }
            EXPECT_EQ(!pre_cache, first->is_finished());
            EXPECT_FALSE(second->is_finished());
            EXPECT_EQ(size_t(pre_cache ? 3 : 2), aggregators->get_or_create(0)->hash_set_variant().size());
            EXPECT_EQ(pre_cache || !share_limit ? 2 : 0, aggregators->get_shared_limit_countdown().load());

            ASSERT_OK(second->push_chunk(_state, chunk_of(1, 10)));
            EXPECT_EQ(!pre_cache && share_limit, second->is_finished());
            EXPECT_EQ(size_t(pre_cache || !share_limit ? 1 : 0),
                      aggregators->get_or_create(1)->hash_set_variant().size());
        }
    }
}

TEST_F(AggregateDistinctLimitTest, PreCacheSinkIgnoresExhaustedSharedLimit) {
    auto factory = blocking_sink_factory(/*limit=*/2, /*share_limit=*/true);
    auto aggregators =
            std::static_pointer_cast<AggregateDistinctBlockingSinkOperatorFactory>(factory)->aggregator_factory();
    aggregators->set_aggr_mode(AM_BLOCKING_PRE_CACHE);
    aggregators->get_shared_limit_countdown().store(0);
    auto sink = prepared(factory->create(/*dop=*/1, /*driver_sequence=*/0));

    for (int64_t key : {1, 2, 3}) {
        ASSERT_OK(sink->push_chunk(_state, chunk_of(key, 10)));
    }

    EXPECT_FALSE(sink->is_finished());
    EXPECT_TRUE(sink->need_input());
    EXPECT_EQ(size_t{3}, aggregators->get_or_create(0)->hash_set_variant().size());
    EXPECT_EQ(0, aggregators->get_shared_limit_countdown().load());
}

} // namespace starrocks::pipeline
