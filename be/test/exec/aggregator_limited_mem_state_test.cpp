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
//

#include <gtest/gtest.h>

#include <optional>
#include <random>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "common/config_exec_flow_fwd.h"
#include "exec/aggregator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_streaming_sink_operator.h"
#include "exec/pipeline/aggregate/aggregate_streaming_sink_operator.h"
#include "exec/sorted_streaming_aggregator.h"
#include "exprs/agg/aggregate_factory.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace starrocks {

// Unit tests for LimitedMemAggState::clamp_budget, the guard behind the streaming
// pre-aggregation OOM fix.
//
// AggregateStreamingSinkOperator / AggregateDistinctStreamingSinkOperator::set_execute_mode()
// latch the LIMITED_MEM budget into LimitedMemAggState::limited_memory_size exactly once (the
// driver's enter_low_memory_mode() is a one-shot latch). has_limited() then evaluates
// `limited_memory_size > 0 && memory_usage() >= limited_memory_size`. If the budget were
// latched to 0, has_limited() would be false forever, degrading LIMITED_MEM back to AUTO with
// no memory cap and letting a high-cardinality group-by OOM. If it were latched to the few bytes
// of a still empty table, every later chunk would bypass aggregation instead. clamp_budget()
// therefore raises the usage to a small minimum before it applies the cap.
class LimitedMemAggStateTest : public ::testing::Test {};

// Representative cap: config::streaming_agg_limited_memory_size default = 128 MiB.
static constexpr int64_t kCap = 128LL * 1024 * 1024;

// Minimum budget: a table that fits in it keeps aggregating in LIMITED_MEM mode.
static constexpr int64_t kMinBudget = 2LL * 1024 * 1024;

// The driver may switch the mode before the sink got any input, when the table is empty.
TEST_F(LimitedMemAggStateTest, small_usage_is_raised_to_min_budget) {
    // 24 = empty phmap flat_hash_map dump_bound (sizeof(size_t) * 3); 256 = default fixed hash map.
    for (int64_t usage : {int64_t{0}, int64_t{1}, int64_t{24}, int64_t{256}, kMinBudget - 1, kMinBudget}) {
        EXPECT_EQ(static_cast<size_t>(kMinBudget), LimitedMemAggState::clamp_budget(usage, kCap, true))
                << "usage=" << usage;
    }
}

// Usage between the minimum and the cap passes through unchanged.
TEST_F(LimitedMemAggStateTest, usage_below_cap_passthrough) {
    EXPECT_EQ(static_cast<size_t>(kMinBudget + 1), LimitedMemAggState::clamp_budget(kMinBudget + 1, kCap, true));
    EXPECT_EQ(static_cast<size_t>(kCap - 1), LimitedMemAggState::clamp_budget(kCap - 1, kCap, true));
}

// States that may own untracked memory keep the budget at the current usage, but never at 0.
TEST_F(LimitedMemAggStateTest, non_pod_states_get_no_min_budget) {
    EXPECT_EQ(1u, LimitedMemAggState::clamp_budget(0, kCap, false));
    EXPECT_EQ(24u, LimitedMemAggState::clamp_budget(24, kCap, false));
    EXPECT_EQ(static_cast<size_t>(kCap), LimitedMemAggState::clamp_budget(kCap + 1, kCap, false));
}

// A cap configured below the minimum wins.
TEST_F(LimitedMemAggStateTest, cap_below_min_budget_wins) {
    constexpr int64_t small_cap = 64 * 1024;
    EXPECT_EQ(static_cast<size_t>(small_cap), LimitedMemAggState::clamp_budget(0, small_cap, true));
    EXPECT_EQ(static_cast<size_t>(small_cap), LimitedMemAggState::clamp_budget(small_cap * 2, small_cap, true));
}

// Without the switch, the budget is the current usage as before, but never 0.
TEST_F(LimitedMemAggStateTest, no_min_budget_when_switched_off) {
    const bool old = config::enable_spill_delayed_low_memory_mode;
    DeferOp restore([&] { config::enable_spill_delayed_low_memory_mode = old; });
    config::enable_spill_delayed_low_memory_mode = false;
    EXPECT_EQ(1u, LimitedMemAggState::clamp_budget(0, kCap, true));
    EXPECT_EQ(24u, LimitedMemAggState::clamp_budget(24, kCap, true));
    EXPECT_EQ(static_cast<size_t>(kCap), LimitedMemAggState::clamp_budget(kCap + 1, kCap, true));
}

// Usage at or above the cap is clamped down to the cap.
TEST_F(LimitedMemAggStateTest, usage_at_or_above_cap_clamped) {
    EXPECT_EQ(static_cast<size_t>(kCap), LimitedMemAggState::clamp_budget(kCap, kCap, true));
    EXPECT_EQ(static_cast<size_t>(kCap), LimitedMemAggState::clamp_budget(kCap + 1, kCap, true));
    EXPECT_EQ(static_cast<size_t>(kCap), LimitedMemAggState::clamp_budget(kCap * 4, kCap, true));
}

// The invariant that actually prevents the OOM regression: the budget is always > 0, so
// has_limited() can never be permanently disabled, whatever memory usage is reported.
TEST_F(LimitedMemAggStateTest, budget_is_always_positive) {
    const int64_t usages[] = {0, 1, 24, 256, kCap - 1, kCap, kCap + 1, kCap * 10};
    for (int64_t usage : usages) {
        EXPECT_GT(LimitedMemAggState::clamp_budget(usage, kCap, true), 0u) << "usage=" << usage;
        EXPECT_GT(LimitedMemAggState::clamp_budget(usage, kCap, false), 0u) << "usage=" << usage;
    }
}

} // namespace starrocks

namespace starrocks::pipeline {

// Operator-level tests: drive the real AggregateStreamingSinkOperator /
// AggregateDistinctStreamingSinkOperator::set_execute_mode() implementations, i.e. the code
// the pipeline driver invokes when it downgrades a releaseable sink under memory pressure.
// The aggregator is not prepare()d (that needs a full plan-fragment context); instead the few
// fields set_execute_mode() reads are set directly — tests compile with -fno-access-control.
class StreamingAggSinkExecuteModeTest : public ::testing::Test {
protected:
    void SetUp() override {
        _state.set_chunk_size(4096);
        _tnode.__set_node_id(1);
        _tnode.__set_node_type(TPlanNodeType::AGGREGATION_NODE);
        _tnode.__set_num_children(1);
        _tnode.__set_limit(-1);
        TAggregationNode agg_node;
        agg_node.__set_use_streaming_preaggregation(true);
        _tnode.__set_agg_node(agg_node);
    }

    RuntimeState _state;
    RuntimeProfile _profile{"test"};
    AggStatistics _agg_stat{&_profile};
    TPlanNode _tnode;
    // AggregateStreamingSinkOperatorFactory keeps a reference to this vector.
    std::vector<RuntimeFilterBuildDescriptor*> _no_runtime_filters;
};

TEST_F(StreamingAggSinkExecuteModeTest, streaming_sink_latches_positive_capped_budget) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::AUTO;
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);

    op->set_execute_mode(1);

    // AUTO is downgraded to LIMITED_MEM and the latched budget is positive and config-capped.
    EXPECT_EQ(TStreamingPreaggregationMode::LIMITED_MEM, aggregator->streaming_preaggregation_mode());
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());
    EXPECT_GT(sink->_limited_mem_state.limited_memory_size, 0u);
    EXPECT_LE(sink->_limited_mem_state.limited_memory_size,
              static_cast<size_t>(config::streaming_agg_limited_memory_size));
    EXPECT_EQ(LimitedMemAggState::clamp_budget(aggregator->hash_map_memory_usage(),
                                               config::streaming_agg_limited_memory_size, true),
              sink->_limited_mem_state.limited_memory_size);
    auto* budget = sink->_unique_metrics->get_counter("LimitedMemoryBudget");
    ASSERT_NE(nullptr, budget);
    EXPECT_EQ(sink->_limited_mem_state.limited_memory_size, budget->value());
}

// memory_usage() misses the columns that array_agg collects, so a budget above the empty table would let one group
// grow without limit. Such an aggregation must keep passing its input through.
TEST_F(StreamingAggSinkExecuteModeTest, streaming_sink_raises_budget_only_for_states_without_own_memory) {
    auto latched_budget = [&](const AggregateFunction* function) {
        auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
        AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
        auto op = factory.create(1, 0);
        auto aggregator = aggregator_factory->get_or_create(0);
        aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::AUTO;
        aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
        aggregator->_agg_functions = {get_aggregate_function("count", TYPE_BIGINT, TYPE_BIGINT, false), function};
        op->set_execute_mode(1);
        EXPECT_EQ(TStreamingPreaggregationMode::LIMITED_MEM, aggregator->streaming_preaggregation_mode());
        return static_cast<AggregateStreamingSinkOperator*>(op.get())->_limited_mem_state.limited_memory_size;
    };

    const auto* nullable_sum = get_aggregate_function("sum", TYPE_INT, TYPE_BIGINT, true);
    ASSERT_NE(nullptr, nullable_sum);
    EXPECT_EQ(2u * 1024 * 1024, latched_budget(nullable_sum));

    const auto* array_agg = get_aggregate_function("array_agg2", TYPE_INT, TYPE_ARRAY, false);
    ASSERT_NE(nullptr, array_agg);
    EXPECT_LT(latched_budget(array_agg), 1024u);
}

TEST_F(StreamingAggSinkExecuteModeTest, streaming_sink_keeps_non_auto_mode) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::FORCE_STREAMING;
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);

    op->set_execute_mode(1);

    // Only AUTO is downgraded; an explicit mode is preserved but the budget is still latched.
    EXPECT_EQ(TStreamingPreaggregationMode::FORCE_STREAMING, aggregator->streaming_preaggregation_mode());
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());
    EXPECT_GT(sink->_limited_mem_state.limited_memory_size, 0u);
}

TEST_F(StreamingAggSinkExecuteModeTest, distinct_sink_uses_hash_set_metric_and_caps_budget) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);

    // Distinct aggregation: only the hash SET is initialized, _hash_map_variant never is.
    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::AUTO;
    aggregator->_is_only_group_by_columns = true;
    aggregator->_hash_set_variant.init(&_state, AggHashSetVariant::Type::phase1_int32, &_agg_stat);

    op->set_execute_mode(1);

    EXPECT_EQ(TStreamingPreaggregationMode::LIMITED_MEM, aggregator->streaming_preaggregation_mode());
    auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());
    // The budget comes from the hash-set-based memory_usage(), stays positive, and is
    // config-capped — the same scale has_limited() compares against.
    EXPECT_GT(sink->_limited_mem_state.limited_memory_size, 0u);
    EXPECT_LE(sink->_limited_mem_state.limited_memory_size,
              static_cast<size_t>(config::streaming_agg_limited_memory_size));
    EXPECT_EQ(LimitedMemAggState::clamp_budget(aggregator->memory_usage(), config::streaming_agg_limited_memory_size,
                                               true),
              sink->_limited_mem_state.limited_memory_size);
    auto* budget = sink->_unique_metrics->get_counter("LimitedMemoryBudget");
    ASSERT_NE(nullptr, budget);
    EXPECT_EQ(sink->_limited_mem_state.limited_memory_size, budget->value());
}

TEST_F(StreamingAggSinkExecuteModeTest, distinct_sink_raises_zero_usage_budget) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);

    // With no group-by state at all, memory_usage() reports 0. The latched budget must not
    // be 0: a 0 budget would make has_limited() permanently false (its predicate is
    // `limited_memory_size > 0 && ...`), silently degrading LIMITED_MEM back to AUTO.
    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::AUTO;
    ASSERT_EQ(0, aggregator->memory_usage());

    op->set_execute_mode(1);

    auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());
    EXPECT_EQ(2u * 1024 * 1024, sink->_limited_mem_state.limited_memory_size);
}

// The driver often reports memory pressure before a sink got its first chunk. The latched budget must then still let
// a small table aggregate, and still stop a large one.
class StreamingAggSinkLowMemoryTest : public StreamingAggSinkExecuteModeTest {
protected:
    static constexpr size_t kChunkSize = 4096;
    static constexpr int32_t kGroups = 10;

    void SetUp() override {
        StreamingAggSinkExecuteModeTest::SetUp();
        TTupleDescriptor ttuple;
        ttuple.__set_id(1);
        _tuple_desc = std::make_unique<TupleDescriptor>(ttuple);
        _tuple_desc->add_slot(&_slot_desc);
    }

    // What prepare() and evaluate_groupby_exprs() set up for `GROUP BY k` without aggregate functions.
    void init_aggregator(Aggregator* aggregator) {
        aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::AUTO;
        aggregator->_agg_stat = &_agg_stat;
        aggregator->_mem_pool = std::make_unique<MemPool>();
        aggregator->_state_allocator.aggregate_key_size = 16;
        aggregator->_state_allocator.pool = aggregator->_mem_pool.get();
        aggregator->_tmp_agg_states.resize(kChunkSize);
        aggregator->_limited_buffer = std::make_unique<LimitedPipelineChunkBuffer<AggStatistics>>(
                &_agg_stat, 1, 64 * 1024 * 1024, kChunkSize * 4);
        aggregator->_intermediate_tuple_desc = _tuple_desc.get();
        aggregator->_group_by_types = {{TypeDescriptor(TYPE_INT), false}};
    }

    ChunkPtr next_chunk(Aggregator* aggregator) {
        auto column = Int32Column::create();
        for (size_t i = 0; i < kChunkSize; ++i) {
            column->append(static_cast<int32_t>(i % kGroups));
        }
        aggregator->_group_by_columns = {column};
        aggregator->update_num_input_rows(kChunkSize);
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(column, 1);
        return chunk;
    }

    SlotDescriptor _slot_desc{1, "k", TypeDescriptor(TYPE_INT)};
    std::unique_ptr<TupleDescriptor> _tuple_desc;
};

TEST_F(StreamingAggSinkLowMemoryTest, streaming_sink_aggregates_small_groups_and_stops_large_table) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());
    init_aggregator(aggregator.get());
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
    // memory_usage() counts the hash map only when there are group-by exprs; see ForcePreaggHandoffTest.
    aggregator->_group_by_expr_ctxs.push_back(nullptr);
    DeferOp clear_group_by([&] { aggregator->_group_by_expr_ctxs.clear(); });

    op->set_execute_mode(1);
    ASSERT_EQ(TStreamingPreaggregationMode::LIMITED_MEM, aggregator->streaming_preaggregation_mode());

    for (int i = 0; i < 3; ++i) {
        ASSERT_OK(sink->_push_chunk_by_limited_memory(&_state, next_chunk(aggregator.get()), kChunkSize));
        ASSERT_TRUE(aggregator->is_chunk_buffer_empty()) << "chunk " << i << " bypassed aggregation";
        ASSERT_FALSE(aggregator->is_streaming_all_states());
    }
    EXPECT_EQ(kGroups, aggregator->hash_map_variant().size());

    // Once the table outgrows the budget, the next chunk passes through and the table goes to the source.
    auto& hash_map = std::get<std::unique_ptr<Int32AggHashMapWithOneNumberKey<PhmapSeed1>>>(
                             aggregator->_hash_map_variant.hash_map_with_key)
                             ->hash_map;
    for (int32_t key = kGroups; aggregator->memory_usage() < 2 * 1024 * 1024; ++key) {
        hash_map.emplace(key, nullptr);
    }
    ASSERT_OK(sink->_push_chunk_by_limited_memory(&_state, next_chunk(aggregator.get()), kChunkSize));
    EXPECT_FALSE(aggregator->is_chunk_buffer_empty());
    EXPECT_TRUE(aggregator->is_streaming_all_states());
}

TEST_F(StreamingAggSinkLowMemoryTest, distinct_sink_aggregates_small_groups_and_stops_large_set) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());
    init_aggregator(aggregator.get());
    aggregator->_is_only_group_by_columns = true;
    aggregator->_hash_set_variant.init(&_state, AggHashSetVariant::Type::phase1_int32, &_agg_stat);

    op->set_execute_mode(1);
    ASSERT_EQ(TStreamingPreaggregationMode::LIMITED_MEM, aggregator->streaming_preaggregation_mode());

    for (int i = 0; i < 3; ++i) {
        ASSERT_OK(sink->_push_chunk_by_limited_memory(next_chunk(aggregator.get()), kChunkSize));
        ASSERT_TRUE(aggregator->is_chunk_buffer_empty()) << "chunk " << i << " bypassed aggregation";
        ASSERT_FALSE(aggregator->is_streaming_all_states());
    }
    EXPECT_EQ(kGroups, aggregator->hash_set_variant().size());

    auto& hash_set = std::get<std::unique_ptr<Int32AggHashSetOfOneNumberKey<PhmapSeed1>>>(
                             aggregator->_hash_set_variant.hash_set_with_key)
                             ->hash_set;
    for (int32_t key = kGroups; aggregator->memory_usage() < 2 * 1024 * 1024; ++key) {
        hash_set.emplace(key);
    }
    ASSERT_OK(sink->_push_chunk_by_limited_memory(next_chunk(aggregator.get()), kChunkSize));
    EXPECT_FALSE(aggregator->is_chunk_buffer_empty());
    EXPECT_TRUE(aggregator->is_streaming_all_states());
}

// Once a LIMITED_MEM sink sets streaming_all_states, the hash table belongs to the source, which drains it and
// rebuilds it in reset_state() on its own thread. The sink must not read the table until the source clears the
// flag; reading it from push_chunk's revocable-bytes update was a heap-use-after-free under ASAN.
//
// A table the source has released is modelled by a null pointer of a hash-table type whose size and capacity
// are read through the pointer, so any read by the sink faults deterministically.
class StreamingAggSinkHandoffTest : public StreamingAggSinkExecuteModeTest {};

TEST_F(StreamingAggSinkHandoffTest, streaming_sink_reads_hash_map_it_owns) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());

    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
    ASSERT_FALSE(aggregator->is_streaming_all_states());

    sink->_update_revocable_mem_bytes();
    EXPECT_EQ(aggregator->hash_map_variant().allocated_memory_usage(aggregator->mem_pool()),
              sink->revocable_mem_bytes());

    sink->_handed_off_hash_table_memory_usage = 12345;
    sink->_publish_hash_table_memory_usage();
    EXPECT_EQ(aggregator->hash_map_memory_usage(), sink->_unique_metrics->get_counter("HashTableMemoryUsage")->value());

    // An empty table the sink owns is reported as drained.
    ASSERT_OK(sink->set_finishing(&_state));
    EXPECT_TRUE(aggregator->is_ht_eos());
    EXPECT_TRUE(aggregator->is_sink_complete());
}

TEST_F(StreamingAggSinkHandoffTest, streaming_sink_skips_hash_map_handed_to_source) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::LIMITED_MEM;
    aggregator->_hash_map_variant.hash_map_with_key = std::unique_ptr<Int32AggHashMapWithOneNumberKey<PhmapSeed1>>();
    aggregator->set_streaming_all_states(true);

    sink->set_revocable_mem_bytes(42);
    sink->_update_revocable_mem_bytes();
    EXPECT_EQ(42u, sink->revocable_mem_bytes());

    // The profile reports the size measured just before the hand-off, not zero.
    sink->_handed_off_hash_table_memory_usage = 12345;
    sink->_publish_hash_table_memory_usage();
    EXPECT_EQ(12345, sink->_unique_metrics->get_counter("HashTableMemoryUsage")->value());

    op->set_execute_mode(1);
    EXPECT_EQ(static_cast<size_t>(config::streaming_agg_limited_memory_size),
              sink->_limited_mem_state.limited_memory_size);

    // The source sets ht_eos when it drains the table; the sink only reports that its input is complete.
    ASSERT_OK(sink->set_finishing(&_state));
    EXPECT_FALSE(aggregator->is_ht_eos());
    EXPECT_TRUE(aggregator->is_sink_complete());
}

TEST_F(StreamingAggSinkHandoffTest, distinct_sink_skips_hash_set_handed_to_source) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::LIMITED_MEM;
    aggregator->_is_only_group_by_columns = true;
    aggregator->_hash_set_variant.hash_set_with_key = std::unique_ptr<Int32AggHashSetOfOneNumberKey<PhmapSeed1>>();
    aggregator->set_streaming_all_states(true);

    sink->_handed_off_hash_table_memory_usage = 12345;
    sink->_publish_hash_table_memory_usage();
    EXPECT_EQ(12345, sink->_unique_metrics->get_counter("HashTableMemoryUsage")->value());

    op->set_execute_mode(1);
    EXPECT_EQ(static_cast<size_t>(config::streaming_agg_limited_memory_size),
              sink->_limited_mem_state.limited_memory_size);

    ASSERT_OK(sink->set_finishing(&_state));
    EXPECT_FALSE(aggregator->is_ht_eos());
    EXPECT_TRUE(aggregator->is_sink_complete());
}

TEST_F(StreamingAggSinkExecuteModeTest,
       selective_preaggregation_reuses_precomputed_zero_count_and_dispatches_all_branches) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());
    auto aggregator = aggregator_factory->get_or_create(0);

    aggregator->_agg_stat = &_agg_stat;
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
    aggregator->_limited_buffer =
            std::make_unique<LimitedPipelineChunkBuffer<AggStatistics>>(&_agg_stat, 1, 64 * 1024 * 1024, 4096 * 4);

    SlotDescriptor slot_desc(1, "k", TypeDescriptor(TYPE_INT));
    TTupleDescriptor ttuple;
    ttuple.__set_id(1);
    TupleDescriptor tuple_desc(ttuple);
    tuple_desc.add_slot(&slot_desc);
    aggregator->_intermediate_tuple_desc = &tuple_desc;
    aggregator->_group_by_types = {{TypeDescriptor(TYPE_INT), false}};

    auto make_chunk = [&]() {
        auto col = Int32Column::create();
        col->append(10);
        col->append(20);
        col->append(30);
        col->append(40);
        aggregator->_group_by_columns = {col};
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(col, 1);
        return chunk;
    };

    // 1. All misses (_streaming_selection = {1, 1, 1, 1}, precomputed = 0u)
    aggregator->_streaming_selection.assign({1, 1, 1, 1});
    ASSERT_TRUE(sink->_push_chunk_by_selective_preaggregation(make_chunk(), 4, false, 0u).ok());
    ASSERT_FALSE(aggregator->is_chunk_buffer_empty());
    auto out_all_miss = aggregator->poll_chunk_buffer();
    ASSERT_NE(nullptr, out_all_miss);
    EXPECT_EQ(4u, out_all_miss->num_rows());
    EXPECT_TRUE(aggregator->is_chunk_buffer_empty());

    // 2. All hits (_streaming_selection = {0, 0, 0, 0}, precomputed = 4u)
    aggregator->_streaming_selection.assign({0, 0, 0, 0});
    ASSERT_TRUE(sink->_push_chunk_by_selective_preaggregation(make_chunk(), 4, false, 4u).ok());
    EXPECT_TRUE(aggregator->is_chunk_buffer_empty());

    // 3. Mixed hits/misses (_streaming_selection = {0, 1, 0, 1}, precomputed = 2u and default std::nullopt)
    for (std::optional<size_t> precomputed : {std::optional<size_t>(2u), std::optional<size_t>(std::nullopt)}) {
        aggregator->_streaming_selection.assign({0, 1, 0, 1});
        ASSERT_TRUE(sink->_push_chunk_by_selective_preaggregation(make_chunk(), 4, false, precomputed).ok());
        ASSERT_FALSE(aggregator->is_chunk_buffer_empty());
        auto out_mixed = aggregator->poll_chunk_buffer();
        ASSERT_NE(nullptr, out_mixed);
        ASSERT_EQ(2u, out_mixed->num_rows());
        const auto* out_col = down_cast<const Int32Column*>(out_mixed->get_column_by_slot_id(1).get());
        EXPECT_EQ(20, out_col->get_data()[0]);
        EXPECT_EQ(40, out_col->get_data()[1]);
    }
}

TEST_F(StreamingAggSinkExecuteModeTest,
       sorted_streaming_build_group_by_columns_precomputes_selected_and_short_circuits_empty) {
    SortedStreamingAggregator aggregator(convert_to_aggregator_params(_tnode));
    aggregator._agg_stat = &_agg_stat;
    aggregator._cmp_vector = {0, 0, 0, 0};

    auto col0 = Int32Column::create();
    col0->append(10);
    col0->append(20);
    col0->append(30);
    col0->append(40);

    auto col1_data = Int64Column::create();
    col1_data->append(100);
    col1_data->append(200);
    col1_data->append(300);
    col1_data->append(400);
    auto col1_null = NullColumn::create();
    col1_null->append(0);
    col1_null->append(1);
    col1_null->append(1);
    col1_null->append(0);
    auto col1 = NullableColumn::create(std::move(col1_data), std::move(col1_null));

    aggregator._group_by_columns = {col0, col1};

    // Mixed selection (selector[i] == 0 means selected under PositiveSelect = false)
    Filter mixed_selector = {0, 1, 0, 1};
    MutableColumns out_cols;
    out_cols.emplace_back(Int32Column::create());
    out_cols.emplace_back(NullableColumn::create(Int64Column::create(), NullColumn::create()));

    ASSERT_TRUE(aggregator._build_group_by_columns(4, mixed_selector, out_cols).ok());
    ASSERT_EQ(2u, out_cols[0]->size());
    ASSERT_EQ(2u, out_cols[1]->size());
    const auto* out_col0 = down_cast<const Int32Column*>(out_cols[0].get());
    EXPECT_EQ(10, out_col0->get_data()[0]);
    EXPECT_EQ(30, out_col0->get_data()[1]);
    const auto* out_col1 = down_cast<const NullableColumn*>(out_cols[1].get());
    const auto* out_col1_data = down_cast<const Int64Column*>(out_col1->data_column().get());
    EXPECT_EQ(100, out_col1_data->get_data()[0]);
    EXPECT_EQ(300, out_col1_data->get_data()[1]);
    EXPECT_FALSE(out_col1->is_null(0));
    EXPECT_TRUE(out_col1->is_null(1));

    // Empty selection (selector = {1, 1, 1, 1} -> selected_count == 0 under PositiveSelect = false).
    // Place a nullptr sentinel in _group_by_columns to verify that _build_group_by_columns short-circuits
    // before entering the per-column loop when selected_count == 0.
    Filter none_selector = {1, 1, 1, 1};
    aggregator._group_by_columns = {nullptr, nullptr};
    ASSERT_TRUE(aggregator._build_group_by_columns(4, none_selector, out_cols).ok());
    EXPECT_EQ(2u, out_cols[0]->size());
    EXPECT_EQ(2u, out_cols[1]->size());
}

// FORCE_PREAGGREGATION keeps every group, so the sink hands its table to the source (streaming_all_states), which
// drains and rebuilds it, instead of growing it until the BE runs out of memory. These cases cover the hand-off under
// memory pressure, when the driver has latched a budget.
class ForcePreaggHandoffTest : public StreamingAggSinkExecuteModeTest {};

TEST_F(ForcePreaggHandoffTest, streaming_sink_hands_off_over_budget_hash_map) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::FORCE_PREAGGREGATION;
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
    // memory_usage() counts the hash map only when there are group-by exprs; the aggregator is never prepared here,
    // so a placeholder stands in for them and is removed before the aggregator could close it.
    aggregator->_group_by_expr_ctxs.push_back(nullptr);
    DeferOp clear_group_by([&] { aggregator->_group_by_expr_ctxs.clear(); });
    sink->_hash_table_hand_off_counter = ADD_COUNTER(sink->_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);
    ASSERT_GT(aggregator->memory_usage(), 0);

    // Under budget: the sink keeps the table.
    sink->_limited_mem_state.limited_memory_size = aggregator->memory_usage() + 1;
    sink->_hand_off_hash_table_if_needed();
    EXPECT_FALSE(aggregator->is_streaming_all_states());
    EXPECT_EQ(0, sink->_hash_table_hand_off_counter->value());

    // Over budget: the table goes to the source and the sink stops taking input until it is rebuilt.
    sink->_limited_mem_state.limited_memory_size = aggregator->memory_usage();
    const int64_t usage = aggregator->hash_map_memory_usage();
    sink->_hand_off_hash_table_if_needed();
    EXPECT_TRUE(aggregator->is_streaming_all_states());
    EXPECT_FALSE(sink->need_input());
    EXPECT_EQ(1, sink->_hash_table_hand_off_counter->value());
    EXPECT_EQ(usage, sink->_handed_off_hash_table_memory_usage);
    EXPECT_EQ(TStreamingPreaggregationMode::FORCE_PREAGGREGATION, aggregator->streaming_preaggregation_mode());
}

// A budget latched while the table is still small must not hand the table off after every chunk.
TEST_F(ForcePreaggHandoffTest, streaming_sink_keeps_small_hash_map_after_low_memory) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::FORCE_PREAGGREGATION;
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
    aggregator->_group_by_expr_ctxs.push_back(nullptr);
    DeferOp clear_group_by([&] { aggregator->_group_by_expr_ctxs.clear(); });
    sink->_hash_table_hand_off_counter = ADD_COUNTER(sink->_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);

    op->set_execute_mode(1);
    sink->_hand_off_hash_table_if_needed();
    EXPECT_FALSE(aggregator->is_streaming_all_states());
    EXPECT_EQ(0, sink->_hash_table_hand_off_counter->value());
}

TEST_F(ForcePreaggHandoffTest, distinct_sink_hands_off_over_budget_hash_set) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::FORCE_PREAGGREGATION;
    aggregator->_is_only_group_by_columns = true;
    aggregator->_hash_set_variant.init(&_state, AggHashSetVariant::Type::phase1_int32, &_agg_stat);
    sink->_hash_table_hand_off_counter = ADD_COUNTER(sink->_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);
    ASSERT_GT(aggregator->memory_usage(), 0);

    // No budget latched (e.g. a mode that is not bounded before any memory pressure): the set is kept.
    sink->_limited_mem_state.limited_memory_size = 0;
    sink->_hand_off_hash_table_if_needed();
    EXPECT_FALSE(aggregator->is_streaming_all_states());

    sink->_limited_mem_state.limited_memory_size = aggregator->memory_usage();
    const int64_t usage = aggregator->hash_set_memory_usage();
    sink->_hand_off_hash_table_if_needed();
    EXPECT_TRUE(aggregator->is_streaming_all_states());
    EXPECT_FALSE(sink->need_input());
    EXPECT_EQ(1, sink->_hash_table_hand_off_counter->value());
    EXPECT_EQ(usage, sink->_handed_off_hash_table_memory_usage);
}

// After a hand-off reset_state() restarts num_input_rows(), which the reduction test needs per table. The InputRowCount
// counter in the profile must still cover the whole execution.
TEST_F(ForcePreaggHandoffTest, distinct_sink_input_row_count_survives_hand_off) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);

    aggregator->_agg_stat = &_agg_stat;
    aggregator->_hash_set_variant.init(&_state, AggHashSetVariant::Type::phase1_int32, &_agg_stat);
    // A reached limit makes push_chunk return right after it counted the rows.
    aggregator->_limit = 0;

    auto column = Int32Column::create();
    for (int32_t i = 0; i < 10; ++i) {
        column->append(i);
    }
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(column), 0);

    ASSERT_OK(op->push_chunk(&_state, chunk));
    EXPECT_EQ(10, aggregator->num_input_rows());
    aggregator->_num_input_rows = 0; // what reset_state() does for the next table
    ASSERT_OK(op->push_chunk(&_state, chunk));
    EXPECT_EQ(10, aggregator->num_input_rows());
    EXPECT_EQ(20, aggregator->input_row_count()->value());
}

// Only the FORCE_PREAGGREGATION the FE marks as bounded, without a local limit, may hand its table off. The TopN local agg
// (unmarked) and the limit-forced distinct mode keep the whole table, because their parents need each key once.
class ForcePreaggBoundGateTest : public StreamingAggSinkExecuteModeTest {
protected:
    TPlanNode node_with_bound(bool bound) {
        TPlanNode tnode = _tnode;
        tnode.agg_node.__set_bound_force_preaggregation(bound);
        return tnode;
    }
};

TEST_F(ForcePreaggBoundGateTest, streaming_sink) {
    struct Case {
        bool fe_bound;
        TStreamingPreaggregationMode::type mode;
        int64_t limit;
        bool expected;
    };
    const Case cases[] = {
            {true, TStreamingPreaggregationMode::FORCE_PREAGGREGATION, -1, true},
            {false, TStreamingPreaggregationMode::FORCE_PREAGGREGATION, -1, false},
            {true, TStreamingPreaggregationMode::FORCE_PREAGGREGATION, 10, false},
            {true, TStreamingPreaggregationMode::AUTO, -1, false},
    };
    for (const auto& c : cases) {
        auto aggregator_factory = std::make_shared<AggregatorFactory>(node_with_bound(c.fe_bound));
        AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
        auto op = factory.create(1, 0);
        auto aggregator = aggregator_factory->get_or_create(0);
        auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());
        aggregator->_streaming_preaggregation_mode = c.mode;
        aggregator->_limit = c.limit;

        sink->_init_bound_force_preaggregation();

        EXPECT_EQ(c.expected, sink->_bound_force_preaggregation) << c.fe_bound << " " << c.mode << " " << c.limit;
        // No budget is latched up front: the table is bounded by AUTO's growth test, and by a budget only once the
        // driver reports memory pressure.
        EXPECT_EQ(0u, sink->_limited_mem_state.limited_memory_size);
        EXPECT_EQ(c.expected, sink->_hash_table_hand_off_counter != nullptr);
    }
}

TEST_F(ForcePreaggBoundGateTest, distinct_sink) {
    struct Case {
        bool fe_bound;
        TStreamingPreaggregationMode::type mode;
        int64_t limit;
        bool expected;
    };
    const Case cases[] = {
            {true, TStreamingPreaggregationMode::FORCE_PREAGGREGATION, -1, true},
            {false, TStreamingPreaggregationMode::FORCE_PREAGGREGATION, -1, false},
            // prepare_local_state forces pre-aggregation for a limit; that mode is never bounded.
            {true, TStreamingPreaggregationMode::FORCE_PREAGGREGATION, 10, false},
            {true, TStreamingPreaggregationMode::AUTO, -1, false},
    };
    for (const auto& c : cases) {
        auto aggregator_factory = std::make_shared<AggregatorFactory>(node_with_bound(c.fe_bound));
        AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
        auto op = factory.create(1, 0);
        auto aggregator = aggregator_factory->get_or_create(0);
        auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());
        aggregator->_streaming_preaggregation_mode = c.mode;
        aggregator->_limit = c.limit;

        sink->_init_bound_force_preaggregation();

        EXPECT_EQ(c.expected, sink->_bound_force_preaggregation) << c.fe_bound << " " << c.mode << " " << c.limit;
        // No budget is latched up front: the table is bounded by AUTO's growth test, and by a budget only once the
        // driver reports memory pressure.
        EXPECT_EQ(0u, sink->_limited_mem_state.limited_memory_size);
        EXPECT_EQ(c.expected, sink->_hash_table_hand_off_counter != nullptr);
    }
}

// Without memory pressure a bounded FORCE_PREAGGREGATION grows its table freely up to the limited memory budget; beyond
// it, the table is handed off only if AUTO's reduction test refuses to grow it, whether or not need_expand() holds.
// The tables here are a few MB, so the budget is lowered to 1MB for the reduction cases.
class ForcePreaggReductionHandoffTest : public StreamingAggSinkExecuteModeTest {
protected:
    void SetUp() override {
        StreamingAggSinkExecuteModeTest::SetUp();
        _saved_budget = config::streaming_agg_limited_memory_size;
    }
    void TearDown() override { config::streaming_agg_limited_memory_size = _saved_budget; }
    int64_t _saved_budget = 0;
};

TEST_F(ForcePreaggReductionHandoffTest, streaming_sink_hands_off_only_on_poor_reduction) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());
    sink->_hash_table_hand_off_counter = ADD_COUNTER(sink->_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::FORCE_PREAGGREGATION;
    aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
    auto& hash_map = std::get<std::unique_ptr<Int32AggHashMapWithOneNumberKey<PhmapSeed1>>>(
                             aggregator->_hash_map_variant.hash_map_with_key)
                             ->hash_map;
    const size_t chunk_size = 4096;
    // Fill the table past 2MB (the strictest reduction level), leaving room for the next chunk.
    int32_t key = 0;
    while (key < 4000000 && (hash_map.size() < 600000 || aggregator->hash_map_variant().need_expand(chunk_size))) {
        hash_map.emplace(key++, nullptr);
    }
    ASSERT_FALSE(aggregator->hash_map_variant().need_expand(chunk_size));
    const auto rows = static_cast<int64_t>(hash_map.size());

    // Under the budget the table grows freely, even with poor reduction.
    aggregator->_num_input_rows = rows;
    config::streaming_agg_limited_memory_size = 1LL << 40;
    EXPECT_FALSE(sink->_should_hand_off_hash_table());
    config::streaming_agg_limited_memory_size = 1LL << 20;

    // Good reduction (3 input rows per group): AUTO would grow the table, so the sink keeps it.
    aggregator->_num_input_rows = rows * 3;
    sink->_hand_off_hash_table_if_needed();
    EXPECT_FALSE(aggregator->is_streaming_all_states());
    EXPECT_EQ(0, sink->_hash_table_hand_off_counter->value());

    // Poor reduction (1 input row per group): the bounded sink hands the table off without waiting for a rehash.
    aggregator->_num_input_rows = rows;
    sink->_hand_off_hash_table_if_needed();
    EXPECT_TRUE(aggregator->is_streaming_all_states());
    EXPECT_EQ(1, sink->_hash_table_hand_off_counter->value());
}

TEST_F(ForcePreaggReductionHandoffTest, distinct_sink_hands_off_only_on_poor_reduction) {
    auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
    AggregateDistinctStreamingSinkOperatorFactory factory(1, 1, aggregator_factory);
    auto op = factory.create(1, 0);
    auto aggregator = aggregator_factory->get_or_create(0);
    auto* sink = static_cast<AggregateDistinctStreamingSinkOperator*>(op.get());
    sink->_hash_table_hand_off_counter = ADD_COUNTER(sink->_unique_metrics, "HashTableHandOffCount", TUnit::UNIT);

    aggregator->_streaming_preaggregation_mode = TStreamingPreaggregationMode::FORCE_PREAGGREGATION;
    aggregator->_is_only_group_by_columns = true;
    aggregator->_hash_set_variant.init(&_state, AggHashSetVariant::Type::phase1_int32, &_agg_stat);
    auto& hash_set = std::get<std::unique_ptr<Int32AggHashSetOfOneNumberKey<PhmapSeed1>>>(
                             aggregator->_hash_set_variant.hash_set_with_key)
                             ->hash_set;
    const size_t chunk_size = 4096;
    int32_t key = 0;
    while (key < 4000000 && (hash_set.size() < 600000 || aggregator->hash_set_variant().need_expand(chunk_size))) {
        hash_set.emplace(key++);
    }
    ASSERT_FALSE(aggregator->hash_set_variant().need_expand(chunk_size));
    const auto rows = static_cast<int64_t>(hash_set.size());

    aggregator->_num_input_rows = rows;
    config::streaming_agg_limited_memory_size = 1LL << 40;
    EXPECT_FALSE(sink->_should_hand_off_hash_table());
    config::streaming_agg_limited_memory_size = 1LL << 20;

    aggregator->_num_input_rows = rows * 3;
    sink->_hand_off_hash_table_if_needed();
    EXPECT_FALSE(aggregator->is_streaming_all_states());

    aggregator->_num_input_rows = rows;
    sink->_hand_off_hash_table_if_needed();
    EXPECT_TRUE(aggregator->is_streaming_all_states());
    EXPECT_EQ(1, sink->_hash_table_hand_off_counter->value());
}

// Drives the AUTO mode with generated keys and checks how many rows it sends downstream unaggregated, and how large the
// hash table gets.
class AutoPreaggTest : public StreamingAggSinkExecuteModeTest {
protected:
    static constexpr size_t kChunkSize = 4096;
    static constexpr int64_t kMaxHtSize = AggrAutoContext::MaxHtSize;

    struct Result {
        double passed_ratio;
        size_t groups;
        int64_t ht_bytes;
        // Under a memory budget: how many tables were handed to the source, and the rows sent downstream in all.
        size_t hand_offs;
        double output_ratio;
        int64_t grow_chunks;
    };

    // `state_bytes`: the size of a group's key and states in the table. `func`: only its kind of state matters, it is not
    // computed. `budget`: if not 0, runs in LIMITED_MEM mode with this many bytes.
    template <typename NextKey>
    Result run(size_t num_chunks, NextKey&& next_key, size_t state_bytes = 64, const AggregateFunction* func = nullptr,
               size_t budget = 0) {
        auto aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
        AggregateStreamingSinkOperatorFactory factory(1, 1, aggregator_factory, _no_runtime_filters);
        auto op = factory.create(1, 0);
        auto aggregator = aggregator_factory->get_or_create(0);
        auto* sink = static_cast<AggregateStreamingSinkOperator*>(op.get());

        // The aggregator is not prepared (see the base class), so set what the hash map and the streaming output read.
        aggregator->_state = &_state;
        aggregator->_agg_stat = &_agg_stat;
        aggregator->_mem_pool = std::make_unique<MemPool>();
        aggregator->_tmp_agg_states.resize(kChunkSize);
        // The default is the key and a few decimal sums. The states are most of the table's memory, which the reduction
        // checks look at.
        aggregator->_agg_states_total_size = state_bytes;
        aggregator->_state_allocator.aggregate_key_size = aggregator->_agg_states_total_size;
        aggregator->_state_allocator.pool = aggregator->_mem_pool.get();
        aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
        aggregator->_limited_buffer =
                std::make_unique<LimitedPipelineChunkBuffer<AggStatistics>>(&_agg_stat, 1, 64 * 1024 * 1024, 4096 * 4);
        SlotDescriptor slot_desc(1, "k", TypeDescriptor(TYPE_INT));
        TTupleDescriptor ttuple;
        ttuple.__set_id(1);
        TupleDescriptor tuple_desc(ttuple);
        tuple_desc.add_slot(&slot_desc);
        aggregator->_intermediate_tuple_desc = &tuple_desc;
        aggregator->_group_by_types = {{TypeDescriptor(TYPE_INT), false}};
        aggregator->_group_by_expr_ctxs.push_back(nullptr);
        if (func != nullptr) {
            aggregator->_agg_functions.push_back(func);
        }
        DeferOp clear_exprs([&] {
            aggregator->_group_by_expr_ctxs.clear();
            aggregator->_agg_functions.clear();
        });

        sink->_auto_grow_chunk_counter = ADD_COUNTER(&_profile, "AutoGrowChunkCount", TUnit::UNIT);
        COUNTER_SET(sink->_auto_grow_chunk_counter, static_cast<int64_t>(0));
        if (budget > 0) {
            aggregator->streaming_preaggregation_mode() = TStreamingPreaggregationMode::LIMITED_MEM;
            sink->_limited_mem_state.limited_memory_size = budget;
        }

        size_t passed_rows = 0;
        size_t hand_offs = 0;
        size_t handed_off_groups = 0;
        for (size_t i = 0; i < num_chunks; ++i) {
            auto col = Int32Column::create();
            for (size_t j = 0; j < kChunkSize; ++j) {
                col->append(next_key());
            }
            aggregator->_group_by_columns = {col};
            auto chunk = std::make_shared<Chunk>();
            chunk->append_column(std::move(col), 1);
            aggregator->update_num_input_rows(kChunkSize);
            if (budget > 0) {
                CHECK_OK(sink->_push_chunk_by_limited_memory(&_state, chunk, kChunkSize));
            } else {
                CHECK_OK(sink->_push_chunk_by_auto(&_state, chunk, kChunkSize));
            }
            while (!aggregator->is_chunk_buffer_empty()) {
                passed_rows += aggregator->poll_chunk_buffer()->num_rows();
            }
            if (aggregator->is_streaming_all_states()) {
                // The source sends all the groups downstream and starts a new table, see Aggregator::reset_state().
                hand_offs++;
                handed_off_groups += aggregator->hash_map_variant().size();
                aggregator->_hash_map_variant.init(&_state, AggHashMapVariant::Type::phase1_int32, &_agg_stat);
                aggregator->_mem_pool->free_all();
                aggregator->_state_allocator.reset();
                aggregator->_num_input_rows = 0;
                aggregator->_num_rows_returned = 0;
                aggregator->set_streaming_all_states(false);
            }
        }
        // Without a hand-off the final size of the table is also its largest.
        const size_t groups = aggregator->hash_map_variant().size();
        const double input_rows = num_chunks * kChunkSize;
        return {passed_rows / input_rows,
                groups,
                aggregator->memory_usage(),
                hand_offs,
                (passed_rows + handed_off_groups + groups) / input_rows,
                COUNTER_VALUE(sink->_auto_grow_chunk_counter)};
    }

    std::mt19937 _rand{42};
};

// All the groups fit in the table, but its size reaches the first reduction checks while most rows are still new groups.
// AUTO must not give up on them.
TEST_F(AutoPreaggTest, keeps_growing_while_all_groups_fit) {
    constexpr int32_t kGroups = 400000;
    auto r = run(2000, [&] { return static_cast<int32_t>(_rand() % kGroups); });
    EXPECT_LT(r.passed_ratio, 0.1);
    EXPECT_EQ(kGroups, r.groups);
    EXPECT_LT(r.ht_bytes, kMaxHtSize);
    EXPECT_GT(r.grow_chunks, 0);
}

// The groups fit in the table, but a state that allocates outside of it can hold any amount of memory, and may not even
// reduce the data (array_agg), so the size of the table tells nothing.
TEST_F(AutoPreaggTest, does_not_grow_for_states_outside_the_table) {
    const auto* max_varchar = get_aggregate_function("max", TYPE_VARCHAR, TYPE_VARCHAR, false);
    ASSERT_FALSE(max_varchar->is_pod_state());
    auto r = run(
            400, [&] { return static_cast<int32_t>(_rand() % 400000); }, 64, max_varchar);
    EXPECT_GT(r.passed_ratio, 0.9);
    EXPECT_LT(r.ht_bytes, kMaxHtSize / 8);
}

// With wide states a few chunks of new groups fill the limit, so the estimate must be checked again for every chunk: the
// second chunk hits half of the groups, all the later ones bring only new groups.
TEST_F(AutoPreaggTest, checks_every_chunk_while_growing) {
    constexpr int32_t kRows = kChunkSize;
    int32_t next = 0;
    auto r = run(
            50,
            [&] {
                const int32_t row = next++;
                return row / kRows == 1 && row % 2 == 0 ? row - kRows : row;
            },
            4096);
    EXPECT_GT(r.passed_ratio, 0.9);
    EXPECT_LT(r.ht_bytes, kMaxHtSize / 2);
}

// Aggregation cannot reduce unique keys: pass them through and keep the table small.
TEST_F(AutoPreaggTest, passes_unique_keys_through) {
    int32_t next = 0;
    auto r = run(400, [&] { return next++; });
    EXPECT_GT(r.passed_ratio, 0.9);
    EXPECT_LT(r.ht_bytes, kMaxHtSize / 8);
}

// Too many groups for the table: growing it would cost memory and still miss most rows.
TEST_F(AutoPreaggTest, does_not_grow_for_groups_that_cannot_fit) {
    auto r = run(400, [&] { return static_cast<int32_t>(_rand() % 20000000); });
    EXPECT_GT(r.passed_ratio, 0.9);
    EXPECT_LT(r.ht_bytes, kMaxHtSize / 8);
}

// A few hot keys among unique ones: the hit rate does not rise as the table grows, so it must stop well below the limit,
// while the hot keys are still aggregated.
TEST_F(AutoPreaggTest, stops_growing_when_hit_rate_does_not_rise) {
    int32_t next = 1000;
    auto r = run(600, [&] { return _rand() % 10 < 3 ? static_cast<int32_t>(_rand() % 1000) : next++; });
    EXPECT_LT(r.passed_ratio, 0.75);
    EXPECT_LT(r.ht_bytes, kMaxHtSize / 2);
}

// In LIMITED_MEM mode the table is handed to the source at the budget. A table with all the groups is larger than that
// here, so it must not grow towards it: keep a small table that aggregates a part of the rows.
TEST_F(AutoPreaggTest, does_not_grow_for_groups_over_the_budget) {
    auto r = run(
            1000, [&] { return static_cast<int32_t>(_rand() % 100000); }, 64, nullptr, 4 * 1024 * 1024);
    EXPECT_EQ(0, r.hand_offs);
    EXPECT_LT(r.output_ratio, 0.8);
}

// With a budget that all the groups fit in, LIMITED_MEM grows the table like AUTO.
TEST_F(AutoPreaggTest, keeps_growing_while_all_groups_fit_in_the_budget) {
    auto r = run(
            1000, [&] { return static_cast<int32_t>(_rand() % 100000); }, 64, nullptr, 16 * 1024 * 1024);
    EXPECT_EQ(0, r.hand_offs);
    EXPECT_LT(r.output_ratio, 0.1);
}

// The groups fit in 64 MB but not in the configured size, or the growth is off: pass the rows through.
TEST_F(AutoPreaggTest, config_limits_the_growth) {
    const auto old = config::streaming_agg_auto_grow_max_bytes;
    DeferOp restore([&] { config::streaming_agg_auto_grow_max_bytes = old; });
    for (int64_t max_bytes : {int64_t{16 * 1024 * 1024}, int64_t{0}, int64_t{-1}}) {
        SCOPED_TRACE(max_bytes);
        config::streaming_agg_auto_grow_max_bytes = max_bytes;
        auto r = run(400, [&] { return static_cast<int32_t>(_rand() % 400000); });
        EXPECT_GT(r.passed_ratio, 0.9);
        EXPECT_LT(r.ht_bytes, kMaxHtSize / 8);
        if (max_bytes <= 0) {
            EXPECT_EQ(0, r.grow_chunks);
        }
    }
}

// The keys repeat after the table grew, which leads to PREAGG, and then turn unique. PREAGG checks neither the hit rate
// nor the size, so the table grows until PREAGG ends, but no longer.
TEST_F(AutoPreaggTest, stops_growing_after_preagg_when_keys_turn_unique) {
    constexpr size_t kChunks = 150;
    // Chunk 0 fills the table, half of the rows of chunk 1 are new groups, chunks 2 to 6 repeat chunk 1.
    auto make_keys = [] {
        return [row = int32_t{0}]() mutable {
            const int32_t chunk = row / kChunkSize;
            const int32_t pos = row % kChunkSize;
            row++;
            return chunk >= 1 && chunk <= 6 ? static_cast<int32_t>(kChunkSize / 2) + pos : chunk * 10000 + pos;
        };
    };
    constexpr size_t kGroupsBefore = kChunkSize + kChunkSize / 2;
    auto r = run(kChunks, make_keys(), 256);
    EXPECT_EQ(1, r.grow_chunks);
    EXPECT_EQ(kGroupsBefore + (AggrAutoContext::PreaggLimit + 1) * kChunkSize, r.groups);

    // Without the growth the hit rate stays at a half, and the unique keys do not get into the table.
    const auto old = config::streaming_agg_auto_grow_max_bytes;
    DeferOp restore([&] { config::streaming_agg_auto_grow_max_bytes = old; });
    config::streaming_agg_auto_grow_max_bytes = 0;
    r = run(kChunks, make_keys(), 256);
    EXPECT_EQ(0, r.grow_chunks);
    EXPECT_EQ(kChunkSize, r.groups);
}

} // namespace starrocks::pipeline
