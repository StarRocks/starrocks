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

#include <atomic>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "compute_env/spill/input_stream.h"
#include "compute_env/spill/options.h"
#include "compute_env/spill/partition.h"
#include "compute_env/spill/spill_components.h"
#include "compute_env/spill/spiller.h"
#include "compute_env/spill/spiller_factory.h"
#include "exec/aggregator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_blocking_sink_operator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_blocking_source_operator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_streaming_sink_operator.h"
#include "exec/pipeline/aggregate/spillable_aggregate_distinct_blocking_operator.h"
#include "exec/pipeline/aggregate/spillable_partitionwise_distinct_operator.h"
#include "exec/pipeline/bucket_process_operator.h"
#include "exec/pipeline/row_demand.h"
#include "exec/pipeline/spill_process_channel.h"
#include "exec/query_cache/conjugate_operator.h"
#include "exec/runtime/query_context.h"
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

    // A chunk with one row per key, in order.
    static ChunkPtr chunk_of_keys(const std::vector<int64_t>& keys) {
        auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_BIGINT), false);
        for (int64_t key : keys) {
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

    // A sink factory DistinctBlockingNode plans for an aggregation that may spill. Each sink it creates gets a spiller
    // of its own. Its prepare() reads the spill options from the spill manager and the workgroup of a running query;
    // nothing here spills, so give it the defaults instead.
    template <class SinkFactory>
    OpFactoryPtr make_spillable_sink_factory(const AggregatorFactoryPtr& aggregators) {
        auto channels = std::make_shared<SpillProcessChannelFactory>(1);
        auto factory = std::make_shared<SinkFactory>(2, 1, aggregators, channels);
        factory->_spill_options = std::make_shared<spill::SpilledOptions>();
        _factories.emplace_back(std::move(factory));
        return _factories.back();
    }

    OpFactoryPtr spillable_sink_factory(const AggregatorFactoryPtr& aggregators, bool partition_wise) {
        if (partition_wise) {
            return make_spillable_sink_factory<SpillablePartitionWiseDistinctSinkOperatorFactory>(aggregators);
        }
        return make_spillable_sink_factory<SpillableAggregateDistinctBlockingSinkOperatorFactory>(aggregators);
    }

    // The distinct sink behind a spillable sink: the sink itself, or the one a partition-wise sink wraps.
    static AggregateDistinctBlockingSinkOperator* distinct_sink_of(const OperatorPtr& sink) {
        if (auto* partition_wise = dynamic_cast<SpillablePartitionWiseDistinctSinkOperator*>(sink.get())) {
            return partition_wise->_distinct_op.get();
        }
        return dynamic_cast<AggregateDistinctBlockingSinkOperator*>(sink.get());
    }

    // The spillable sinks add the bytes they spill to the query's total, so they need a query to prepare.
    void attach_query_context() {
        _query_ctx = std::make_shared<QueryContext>();
        _state->set_query_ctx(_query_ctx.get(), &_query_ctx->query_runtime_state(), _query_ctx->object_pool());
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

    // Declared before _pool, which owns the RuntimeState that points to it.
    std::shared_ptr<QueryContext> _query_ctx;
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

// push_chunk does not rely on its caller to stop at the LIMIT: a chunk that still reaches the streaming sink once it
// holds the LIMIT finishes the sink and adds none of its keys.
TEST_F(AggregateDistinctLimitTest, StreamingSinkAddsNoKeysOnceTheLimitIsFilled) {
    auto aggregators = std::make_shared<AggregatorFactory>(node(/*limit=*/1));
    _factories.emplace_back(std::make_shared<AggregateDistinctStreamingSinkOperatorFactory>(2, 1, aggregators));
    auto sink = prepared(_factories.back()->create(1, 0));
    ASSERT_OK(sink->push_chunk(_state, chunk_of(42, 100)));
    ASSERT_TRUE(sink->is_finished());

    ASSERT_OK(sink->push_chunk(_state, chunk_of(7, 100)));

    EXPECT_TRUE(sink->is_finished());
    EXPECT_FALSE(sink->need_input());
    EXPECT_EQ(size_t{1}, aggregators->get_or_create(0)->hash_set_variant().size())
            << "keys past the filled LIMIT are not kept";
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

// The query cache gives every tablet a lane with its own aggregator, all created by one factory, and populates what a
// lane outputs as the complete result of its tablet. So a pre-cache sink ignores the LIMIT: neither its own keys nor
// those of the other lanes may stop it. The aggregator that merges the lanes stops as usual.
TEST_F(AggregateDistinctLimitTest, PreCacheSinksKeepEveryKeyOfTheirTablet) {
    for (AggrMode mode : {AM_BLOCKING_PRE_CACHE, AM_BLOCKING_POST_CACHE}) {
        const bool pre_cache = mode == AM_BLOCKING_PRE_CACHE;
        SCOPED_TRACE(pre_cache ? "pre-cache" : "post-cache");
        auto factory = blocking_sink_factory(/*limit=*/2, /*share_limit=*/true);
        auto aggregators =
                std::static_pointer_cast<AggregateDistinctBlockingSinkOperatorFactory>(factory)->aggregator_factory();
        aggregators->set_aggr_mode(mode);
        auto first = prepared(factory->create(/*dop=*/2, /*driver_sequence=*/0));
        auto second = prepared(factory->create(/*dop=*/2, /*driver_sequence=*/1));

        for (int64_t key : {1, 2, 3}) {
            ASSERT_OK(first->push_chunk(_state, chunk_of(key, 10)));
        }
        EXPECT_EQ(!pre_cache, first->is_finished());
        EXPECT_EQ(!pre_cache, second->is_finished());
        EXPECT_EQ(size_t(pre_cache ? 3 : 2), aggregators->get_or_create(0)->hash_set_variant().size());

        ASSERT_OK(second->push_chunk(_state, chunk_of(1, 10)));
        EXPECT_EQ(size_t(pre_cache ? 1 : 0), aggregators->get_or_create(1)->hash_set_variant().size());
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

// An aggregation that may spill gets its sinks from SpillableAggregateDistinctBlockingSinkOperatorFactory or, when
// partition-wise, from SpillablePartitionWiseDistinctSinkOperatorFactory, which wraps the plain factory. Like the
// plain factory, they hand each sink the LIMIT countdown and the wakeup its aggregation shares, and they add a
// spiller. The rule above holds for the sinks they create: before anything has spilled, the chunk that fills the
// LIMIT finishes the sink, and once something has, the sink reads on.
TEST_F(AggregateDistinctLimitTest, SpillableSinksFinishOnTheChunkThatFillsTheLimitOnlyBeforeTheyHaveSpilled) {
    attach_query_context();
    for (bool partition_wise : {false, true}) {
        for (size_t spilled_rows : {size_t{0}, size_t{1}}) {
            SCOPED_TRACE(std::string(partition_wise ? "partition-wise" : "not partition-wise") +
                         (spilled_rows > 0 ? ", spilled" : ", not spilled yet"));
            auto aggregators = std::make_shared<AggregatorFactory>(node(/*limit=*/2));
            auto factory = spillable_sink_factory(aggregators, partition_wise);
            auto sink = prepared(factory->create(/*dop=*/1, /*driver_sequence=*/0));
            AggregateDistinctBlockingSinkOperator* distinct = distinct_sink_of(sink);
            ASSERT_TRUE(distinct != nullptr);
            EXPECT_EQ(&aggregators->get_shared_limit_countdown(), &distinct->_shared_limit_countdown);
            EXPECT_EQ(&aggregators->shared_limit_observable(), &distinct->_shared_limit_observable);
            auto spiller = aggregators->get_or_create(0)->spiller();
            ASSERT_TRUE(spiller != nullptr);
            spiller->mutable_spilled_append_rows() = spilled_rows;

            ASSERT_OK(sink->push_chunk(_state, chunk_of(7, 10)));
            ASSERT_OK(sink->push_chunk(_state, chunk_of(8, 10)));

            if (spilled_rows > 0) {
                EXPECT_FALSE(sink->is_finished()) << "finishing now would drop the keys of this chunk";
            } else {
                EXPECT_TRUE(sink->is_finished());
            }
            EXPECT_EQ(size_t{2}, aggregators->get_or_create(0)->hash_set_variant().size());
        }
    }
}

// The restore side of a partition-wise spill. A spilled aggregation restores its keys one partition at a time and
// aggregates each partition again in a sink of its own. That sink has no spiller, so it finishes on the chunk that
// fills the LIMIT, and the keys it holds are final then (no aggregate functions). The source must drop the rest of
// the partition instead of pushing it into the finished sink, and return exactly the LIMIT keys.
TEST_F(AggregateDistinctLimitTest, PartitionWiseRestoreDropsTheRestOfAPartitionOnceTheLimitIsFilled) {
    // The aggregation that spilled, with the spiller its partition-wise sink gave it.
    auto spilled_aggregators = std::make_shared<AggregatorFactory>(node(/*limit=*/2));
    auto spiller = spill::make_spilled_factory()->create(spill::SpilledOptions());
    spiller->mutable_spilled_append_rows() = 30;
    // Restoring a chunk updates the spill counters in the profile of the spilling operator.
    auto* profile = _pool.add(new RuntimeProfile("spill"));
    spiller->set_metrics(spill::SpillProcessMetrics(profile, _pool.add(new std::atomic_int64_t(0))));
    spilled_aggregators->get_or_create(0)->set_spiller(spiller);

    // The sink and source that aggregate one restored partition, paired as DistinctBlockingNode pairs them.
    auto partition_aggregators = std::make_shared<AggregatorFactory>(node(/*limit=*/2));
    auto partition_sinks =
            std::make_shared<AggregateDistinctBlockingSinkOperatorFactory>(2, 1, partition_aggregators, nullptr);
    auto partition_sources =
            std::make_shared<AggregateDistinctBlockingSourceOperatorFactory>(3, 1, partition_aggregators);
    auto sources = std::make_shared<SpillablePartitionWiseDistinctSourceOperatorFactory>(4, 1, spilled_aggregators);
    sources->set_pw_distinct_factory(
            std::make_shared<query_cache::ConjugateOperatorFactory>(partition_sinks, partition_sources));
    _factories.emplace_back(sources);
    auto source = std::static_pointer_cast<SpillablePartitionWiseDistinctSourceOperator>(
            prepared(sources->create(/*dop=*/1, /*driver_sequence=*/0)));

    // One spilled partition with the keys 7, 8 and 9. It is already in memory, so restoring it takes no IO task.
    auto stream =
            spill::SpillInputStream::as_stream({chunk_of(7, 10), chunk_of(8, 10), chunk_of(9, 10)}, spiller.get());
    stream->mark_is_eof();
    auto reader = std::make_shared<spill::SpillerReader>(spiller.get());
    reader->set_stream(stream);
    source->_partitions.push_back(_pool.add(new SpillPartitionInfo(1)));
    source->_curr_partition_reader = reader;

    // Each pull restores the next chunk of the partition and passes it to the partition's sink.
    auto pull = [&]() -> ChunkPtr {
        auto chunk = source->pull_chunk(_state);
        EXPECT_OK(chunk.status());
        if (!chunk.ok()) {
            return nullptr;
        }
        return chunk.value();
    };
    auto partition_aggregator = partition_aggregators->get_or_create(0);
    EXPECT_EQ(nullptr, pull());
    EXPECT_EQ(size_t{1}, partition_aggregator->hash_set_variant().size());
    EXPECT_EQ(nullptr, pull());
    EXPECT_EQ(size_t{2}, partition_aggregator->hash_set_variant().size());
    EXPECT_FALSE(source->_pw_distinct->need_input()) << "the chunk that fills the LIMIT finishes the partition's sink";

    EXPECT_EQ(nullptr, pull());
    EXPECT_EQ(size_t{2}, partition_aggregator->hash_set_variant().size()) << "the chunk past the LIMIT is dropped";

    // The end of the partition, then its keys.
    EXPECT_EQ(nullptr, pull());
    ChunkPtr result = pull();
    ASSERT_TRUE(result != nullptr);
    std::set<int64_t> keys;
    for (size_t i = 0; i < result->num_rows(); ++i) {
        keys.insert(result->get_column_by_index(0)->get(i).get_int64());
    }
    EXPECT_EQ(size_t{2}, result->num_rows());
    EXPECT_EQ((std::set<int64_t>{7, 8}), keys);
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

namespace {
class RescheduleCountingObserver final : public PipelineObserver {
public:
    void source_trigger() override {}
    void sink_trigger() override {}
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    void reschedule_trigger() override { ++reschedules; }
    std::string debug_string() const override { return "distinct-limit-test-observer"; }

    size_t reschedules = 0;
};
} // namespace

// Under a LIMIT the streaming pre-aggregation holds its keys until it has LIMIT of them or its input ends, so with
// a selective filter the keys the merge waits for stay in a driver that sees no more input. When the merge needs only
// a few more keys (a bound RowDemand), the sink outputs every key the moment it is new instead. Each key still goes
// out once only.
TEST_F(AggregateDistinctLimitTest, StreamingSinkOutputsEachKeyOnceItIsNewUnderARowDemand) {
    std::atomic<int64_t> remaining{5};
    Observable changed;
    auto demand = std::make_shared<RowDemand>();
    demand->bind(&remaining, &changed);
    auto aggregators = std::make_shared<AggregatorFactory>(node(/*limit=*/5));
    auto factory = std::make_shared<AggregateDistinctStreamingSinkOperatorFactory>(2, 1, aggregators);
    factory->set_row_demand(demand);
    _factories.emplace_back(factory);
    auto sink = prepared(factory->create(1, 0));
    auto aggregator = aggregators->get_or_create(0);

    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({1, 1, 2})));
    ASSERT_FALSE(aggregator->is_chunk_buffer_empty());
    EXPECT_EQ(2, aggregator->poll_chunk_buffer()->num_rows());

    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({2, 3})));
    ASSERT_FALSE(aggregator->is_chunk_buffer_empty());
    auto keys = aggregator->poll_chunk_buffer();
    ASSERT_EQ(1, keys->num_rows());
    EXPECT_EQ(3, keys->get_column_by_index(0)->get(0).get_int64());

    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({3, 1})));
    EXPECT_TRUE(aggregator->is_chunk_buffer_empty()) << "no new key";

    // Every key is out already: at the end of input the source has nothing more to read from the hash set.
    ASSERT_OK(sink->set_finishing(_state));
    EXPECT_TRUE(aggregator->is_ht_eos());
}

// Without a bound demand the streaming sink holds its keys as before.
TEST_F(AggregateDistinctLimitTest, StreamingSinkHoldsItsKeysWithoutARowDemand) {
    auto aggregators = std::make_shared<AggregatorFactory>(node(/*limit=*/5));
    auto factory = std::make_shared<AggregateDistinctStreamingSinkOperatorFactory>(2, 1, aggregators);
    factory->set_row_demand(std::make_shared<RowDemand>());
    _factories.emplace_back(factory);
    auto sink = prepared(factory->create(1, 0));

    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({1, 1, 2})));
    EXPECT_TRUE(aggregators->get_or_create(0)->is_chunk_buffer_empty());
}

// Rows held below the merge are released once they could fill what the merge still needs, so each key the merge sinks
// count against the shared LIMIT may release rows held elsewhere: the sink wakes the holders whenever fewer keys are
// needed. Once the LIMIT is filled the sinks finish instead.
TEST_F(AggregateDistinctLimitTest, BlockingSinkWakesTheRowHoldersWhenItNeedsFewerKeys) {
    _state->set_enable_event_scheduler(true);
    auto factory = blocking_sink_factory(/*limit=*/3, /*share_limit=*/true);
    auto blocking = std::static_pointer_cast<AggregateDistinctBlockingSinkOperatorFactory>(factory);
    RescheduleCountingObserver holder;
    blocking->aggregator_factory()->shared_limit_progress_observable().add_observer(_state, &holder);
    RescheduleCountingObserver sink_observer;
    auto sink = factory->create(1, 0);
    sink->set_observer(&sink_observer);
    prepared(sink);

    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({1, 1})));
    EXPECT_EQ(1, holder.reschedules);
    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({1})));
    EXPECT_EQ(1, holder.reschedules) << "no new key, as many keys needed as before";
    ASSERT_OK(sink->push_chunk(_state, chunk_of_keys({2, 3})));
    EXPECT_EQ(1, holder.reschedules) << "the LIMIT is filled: the sinks finish, nothing more is needed";
    EXPECT_TRUE(sink->is_finished());
}

} // namespace starrocks::pipeline
