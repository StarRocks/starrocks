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

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/object_pool.h"
#include "compute_env/spill/options.h"
#include "compute_env/spill/spiller.h"
#include "compute_env/spill/spiller_factory.h"
#include "exec/aggregator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_blocking_sink_operator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_streaming_sink_operator.h"
#include "exec/pipeline/bucket_process_operator.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/desc_tbl_helper.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks::pipeline {

// SELECT DISTINCT k ... LIMIT n.
//
// Without aggregate functions a key is final as soon as it is in the hash set, so a distinct sink can finish the
// moment a chunk brings the set up to the LIMIT. It used to compare the set size with the LIMIT only *before*
// inserting a chunk, so after the chunk that filled the LIMIT it waited for one more non-empty chunk, or for the end
// of input. With a selective filter over many files that next chunk may never come, and the query read every
// remaining file: a SELECT DISTINCT k ... WHERE <selective predicate> LIMIT 1 over many thousands of data files
// found its value in the first files and still scanned all the others.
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

    OperatorPtr streaming_sink(int64_t limit) {
        auto aggregators = std::make_shared<AggregatorFactory>(node(limit));
        _factories.emplace_back(std::make_shared<AggregateDistinctStreamingSinkOperatorFactory>(2, 1, aggregators));
        return prepared(_factories.back()->create(1, 0));
    }

    // The blocking-sink factory of one aggregation. Every sink it creates is one driver of that aggregation, and
    // with share_limit they all count against one LIMIT.
    OpFactoryPtr blocking_sink_factory(int64_t limit, bool share_limit) {
        auto aggregators = std::make_shared<AggregatorFactory>(node(limit, share_limit));
        _factories.emplace_back(
                std::make_shared<AggregateDistinctBlockingSinkOperatorFactory>(2, 1, aggregators, nullptr));
        return _factories.back();
    }

    OperatorPtr blocking_sink(int64_t limit) { return prepared(blocking_sink_factory(limit, false)->create(1, 0)); }

    // Gives the aggregation of driver 0 the spiller a spillable sink has, reporting `spilled_rows` rows written out.
    // Nothing here reads or writes the spill.
    static void attach_spiller(const OpFactoryPtr& factory, size_t spilled_rows) {
        auto spiller = spill::make_spilled_factory()->create(spill::SpilledOptions());
        spiller->mutable_spilled_append_rows() = spilled_rows;
        auto blocking = std::static_pointer_cast<AggregateDistinctBlockingSinkOperatorFactory>(factory);
        blocking->aggregator_factory()->get_or_create(0)->set_spiller(std::move(spiller));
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

// The streaming (pre-aggregation) sink: the chunk that fills LIMIT 1 must finish it, with no further chunk and no
// end of input.
TEST_F(AggregateDistinctLimitTest, StreamingSinkFinishesOnTheChunkThatFillsTheLimit) {
    auto sink = streaming_sink(/*limit=*/1);
    ASSERT_FALSE(sink->is_finished());

    ASSERT_OK(sink->push_chunk(_state, chunk_of(42, 100)));

    EXPECT_TRUE(sink->is_finished()) << "the LIMIT is filled; waiting for more input can mean reading every file";
    EXPECT_FALSE(sink->need_input());
}

// The blocking (merge) sink behind the exchange: same rule.
TEST_F(AggregateDistinctLimitTest, BlockingSinkFinishesOnTheChunkThatFillsTheLimit) {
    auto sink = blocking_sink(/*limit=*/1);
    ASSERT_FALSE(sink->is_finished());

    ASSERT_OK(sink->push_chunk(_state, chunk_of(42, 100)));

    EXPECT_TRUE(sink->is_finished()) << "the LIMIT is filled; waiting for more input can mean reading every file";
    EXPECT_FALSE(sink->need_input());
}

// Below the LIMIT the sinks must keep consuming: a chunk that adds keys without reaching the LIMIT finishes nothing,
// and the chunk that brings the distinct count up to it does.
TEST_F(AggregateDistinctLimitTest, SinksKeepConsumingUntilTheLimitIsReached) {
    for (bool blocking : {false, true}) {
        SCOPED_TRACE(blocking ? "blocking sink" : "streaming sink");
        auto sink = blocking ? blocking_sink(/*limit=*/2) : streaming_sink(/*limit=*/2);

        // Repeats of one key: one distinct value, below LIMIT 2.
        ASSERT_OK(sink->push_chunk(_state, chunk_of(7, 100)));
        ASSERT_OK(sink->push_chunk(_state, chunk_of(7, 100)));
        EXPECT_FALSE(sink->is_finished());

        // A second distinct key reaches LIMIT 2.
        ASSERT_OK(sink->push_chunk(_state, chunk_of(8, 10)));
        EXPECT_TRUE(sink->is_finished());
    }
}

// Without a LIMIT nothing is final until the end of input: no chunk may finish the sink.
TEST_F(AggregateDistinctLimitTest, WithoutLimitNoChunkFinishesTheSink) {
    for (bool blocking : {false, true}) {
        SCOPED_TRACE(blocking ? "blocking sink" : "streaming sink");
        auto sink = blocking ? blocking_sink(/*limit=*/-1) : streaming_sink(/*limit=*/-1);
        for (int64_t key = 0; key < 5; ++key) {
            ASSERT_OK(sink->push_chunk(_state, chunk_of(key, 100)));
        }
        EXPECT_FALSE(sink->is_finished());
    }
}

// With spilling, the source of a spilled aggregation restores its keys from the spill only, and a spillable sink
// spills the keys of a chunk after push_chunk returns, which it skips once the sink is finished. So once the
// aggregation has spilled, the chunk that fills the LIMIT must not finish the sink: its keys would never be spilled,
// and with LIMIT 2, spilling {7} and then pushing {7, 8} would return {7} only. Before anything is spilled, the source
// reads the hash set, and the sink finishes on that chunk as usual.
TEST_F(AggregateDistinctLimitTest, BlockingSinkFinishesOnTheChunkThatFillsTheLimitOnlyBeforeItHasSpilled) {
    for (size_t spilled_rows : {size_t{0}, size_t{1}}) {
        SCOPED_TRACE(spilled_rows > 0 ? "spilled" : "not spilled yet");
        auto factory = blocking_sink_factory(/*limit=*/2, /*share_limit=*/false);
        attach_spiller(factory, spilled_rows);
        auto sink = prepared(factory->create(/*dop=*/1, /*driver_sequence=*/0));

        ASSERT_OK(sink->push_chunk(_state, chunk_of(7, 10)));
        ASSERT_OK(sink->push_chunk(_state, chunk_of(8, 10)));

        if (spilled_rows > 0) {
            EXPECT_FALSE(sink->is_finished()) << "finishing now would drop the keys of this chunk";
            EXPECT_TRUE(sink->need_input());
        } else {
            EXPECT_TRUE(sink->is_finished());
        }
    }
}

// A one-phase DISTINCT ... LIMIT with several drivers. The input is hash-partitioned by key, so a key reaches one
// driver only, and once that driver fills the LIMIT the others may get no input at all. A driver that looked at the
// LIMIT only in push_chunk would then wait for the end of the input, which behind a selective filter is the whole
// table: SELECT DISTINCT over generate_series(1, 10^10) WHERE g <= 4096 LIMIT 1 read all 10^10 rows in ~15 s. The
// drivers share the LIMIT, so a driver must report finished as soon as the others have used it up, with or without
// input of its own.
TEST_F(AggregateDistinctLimitTest, BlockingSinksWithNoInputFinishOnceTheSharedLimitIsFilled) {
    auto factory = blocking_sink_factory(/*limit=*/1, /*share_limit=*/true);
    auto filler = prepared(factory->create(/*dop=*/2, /*driver_sequence=*/0));
    auto idle = prepared(factory->create(/*dop=*/2, /*driver_sequence=*/1));
    ASSERT_FALSE(idle->is_finished());

    ASSERT_OK(filler->push_chunk(_state, chunk_of(42, 100)));

    EXPECT_TRUE(filler->is_finished());
    EXPECT_TRUE(idle->is_finished()) << "the shared LIMIT is filled; a driver with no input must not wait for more";
    // The driver then finishes the sink as usual; it holds no keys, so its source has nothing to emit.
    ASSERT_OK(idle->set_finishing(_state));
    EXPECT_TRUE(idle->is_finished());
    EXPECT_FALSE(idle->need_input());
}

// An operator that wraps the sink may finish it only from push_chunk or at the end of its input: the per-bucket
// BucketProcessSinkOperator finishes it when it reports finished after a chunk. So until set_finishing the sink keeps
// taking input even after the other drivers filled the shared LIMIT, and the next chunk finishes it without adding
// keys. If it refused input, the wrapper would refuse it too and its driver would wait forever.
TEST_F(AggregateDistinctLimitTest, BlockingSinkTakesTheNextChunkOnceTheSharedLimitIsFilled) {
    auto factory = blocking_sink_factory(/*limit=*/1, /*share_limit=*/true);
    auto filler = prepared(factory->create(2, 0));
    auto late = prepared(factory->create(2, 1));

    ASSERT_OK(filler->push_chunk(_state, chunk_of(42, 100)));
    ASSERT_TRUE(late->is_finished());
    EXPECT_TRUE(late->need_input()) << "a wrapper that waits for push_chunk to finish the sink must still push";

    ASSERT_OK(late->push_chunk(_state, chunk_of(7, 100)));
    EXPECT_TRUE(late->is_finished());
    EXPECT_FALSE(late->need_input());
    auto sink = std::static_pointer_cast<AggregateDistinctBlockingSinkOperator>(late);
    EXPECT_EQ(size_t{0}, sink->aggregator()->hash_set_variant().size()) << "keys past the filled LIMIT are not kept";
}

// The same through the wrapper a per-bucket plan uses. BucketProcessSinkOperator passes the sink's need_input() on
// and finishes only from push_chunk (once the sink reports finished), at the end of its input, or when its source is
// set finished. After another driver fills the shared LIMIT, the wrapper must therefore still ask for input: if it
// refused, the driver would stop pulling from the scan below and wait for an end of input that never comes.
TEST_F(AggregateDistinctLimitTest, BucketProcessSinkTakesTheNextChunkOnceTheSharedLimitIsFilled) {
    auto sinks = blocking_sink_factory(/*limit=*/1, /*share_limit=*/true);
    auto contexts = std::make_shared<BucketProcessContextFactory>();
    _factories.emplace_back(std::make_shared<BucketProcessSinkOperatorFactory>(3, 1, contexts, sinks));
    auto& per_bucket = _factories.back();
    auto filler = prepared(per_bucket->create(/*dop=*/2, /*driver_sequence=*/0));
    auto late = prepared(per_bucket->create(2, 1));

    ASSERT_OK(filler->push_chunk(_state, chunk_of(42, 100)));
    EXPECT_TRUE(filler->is_finished());

    ASSERT_FALSE(late->is_finished()) << "the wrapper has not seen the filled LIMIT yet";
    ASSERT_TRUE(late->need_input()) << "a wrapper that refuses input here waits forever";
    ASSERT_OK(late->push_chunk(_state, chunk_of(7, 100)));
    EXPECT_TRUE(late->is_finished());
    EXPECT_FALSE(late->need_input());
}

// Below the shared LIMIT a driver with no input keeps waiting, and the key that fills it finishes every driver.
TEST_F(AggregateDistinctLimitTest, IdleBlockingSinkWaitsUntilTheSharedLimitIsFilled) {
    auto factory = blocking_sink_factory(/*limit=*/2, /*share_limit=*/true);
    auto filler = prepared(factory->create(2, 0));
    auto idle = prepared(factory->create(2, 1));

    ASSERT_OK(filler->push_chunk(_state, chunk_of(7, 100)));
    EXPECT_FALSE(idle->is_finished()) << "one key of a LIMIT of two";
    EXPECT_TRUE(idle->need_input());

    ASSERT_OK(filler->push_chunk(_state, chunk_of(8, 10)));
    EXPECT_TRUE(idle->is_finished());
}

// Without the shared LIMIT each driver knows only its own keys, so a driver with no input cannot tell the LIMIT is
// filled and waits for its input to end, as before.
TEST_F(AggregateDistinctLimitTest, WithoutTheSharedLimitAnIdleBlockingSinkKeepsWaiting) {
    auto factory = blocking_sink_factory(/*limit=*/1, /*share_limit=*/false);
    auto filler = prepared(factory->create(2, 0));
    auto idle = prepared(factory->create(2, 1));

    ASSERT_OK(filler->push_chunk(_state, chunk_of(42, 100)));

    EXPECT_TRUE(filler->is_finished());
    EXPECT_FALSE(idle->is_finished());
}

} // namespace starrocks::pipeline
