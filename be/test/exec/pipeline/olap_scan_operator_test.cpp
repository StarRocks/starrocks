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

#include "exec/pipeline/scan/olap_scan_operator.h"

#include <atomic>
#include <thread>
#include <unordered_set>

#include "base/testutil/assert.h"
#include "common/util/table_metrics.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "exec/exec_env.h"
#include "exec/olap_scan_node.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/scan/chunk_source.h"
#include "exec/pipeline/scan/olap_chunk_source.h"
#include "exec/pipeline/scan/olap_scan_prepare_operator.h"
#include "exec_primitive/pipeline/runtime_filter_hub.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/in_const_predicate.hpp"
#include "gtest/gtest.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/query/olap_fixed_morsel_queue.h"
#include "storage/tablet_schema_helper.h"
#include "storage_primitive/vector_search_option.h"
#include "testutil/column_test_helper.h"

namespace starrocks::pipeline {

namespace {

void expect_vector_index_counter(RuntimeProfile* profile, const char* name, const char* parent) {
    auto it = profile->_counter_map.find(name);
    ASSERT_NE(it, profile->_counter_map.end()) << name;
    EXPECT_EQ(it->second.second, parent) << name;
    EXPECT_EQ(it->second.first->value(), 0) << name;
}

void expect_vector_index_counters(RuntimeProfile* profile) {
    ASSERT_NE(profile, nullptr);
    expect_vector_index_counter(profile, "VectorIndex", "SegmentInit");
    expect_vector_index_counter(profile, "VectorIndexLoad", "VectorIndex");
    expect_vector_index_counter(profile, "VectorIndexCacheLookup", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexFileOpenAndGetSize", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexFileRead", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexDeserialize", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexSearcherCreate", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexCacheHit", "VectorIndexCacheLookup");
    expect_vector_index_counter(profile, "VectorIndexCacheMiss", "VectorIndexCacheLookup");
    expect_vector_index_counter(profile, "VectorIndexSearch", "VectorIndex");
    expect_vector_index_counter(profile, "VectorANNSearch", "VectorIndexSearch");
    expect_vector_index_counter(profile, "VectorResultProcess", "VectorIndexSearch");
    expect_vector_index_counter(profile, "VectorIndexFilterRows", "VectorIndexSearch");
}

void expect_sample_counter(RuntimeProfile* profile, const char* name, TUnit::type unit, int64_t value) {
    auto it = profile->_counter_map.find(name);
    ASSERT_NE(it, profile->_counter_map.end()) << name;
    EXPECT_EQ(it->second.second, "SegmentRead") << name;
    EXPECT_EQ(it->second.first->type(), unit) << name;
    EXPECT_EQ(it->second.first->value(), value) << name;
}

class CountingObserver final : public PipelineObserver {
public:
    void source_trigger() override { ++source_triggers; }
    void sink_trigger() override {}
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    std::string debug_string() const override { return "CountingObserver"; }

    int source_triggers = 0;
};

} // namespace

class OlapScanOperatorTest : public ::testing::Test {
public:
    void SetUp() override;

protected:
    ObjectPool _object_pool;
    RuntimeState _runtime_state;
    TDescriptorTable _thrift_tbl;
    const int64_t _chunk_size = 4096;
    DescriptorTbl* _tbl = nullptr;
    TPlanNode _tnode;
    ChunkBufferLimiterPtr _chunk_buffer_limiter;
    QueryContext _query_ctx;
    std::unique_ptr<FragmentDictState> _fragment_dict_state;
};

void OlapScanOperatorTest::SetUp() {
    TTableDescriptor t_table_desc;
    t_table_desc.id = 1;
    t_table_desc.tableType = TTableType::OLAP_TABLE;
    _thrift_tbl.tableDescriptors.emplace_back(t_table_desc);

    TTupleDescriptor t_tuple_desc;
    t_tuple_desc.id = 1;
    t_tuple_desc.tableId = 1;
    _thrift_tbl.tupleDescriptors.emplace_back(t_tuple_desc);

    _tnode.row_tuples.emplace_back(1);

    Status st = DescriptorTbl::create(&_runtime_state, &_object_pool, _thrift_tbl, &_tbl, _chunk_size);
    ASSERT_TRUE(st.ok());

    _runtime_state.set_desc_tbl(_tbl);
    _fragment_dict_state = std::make_unique<FragmentDictState>();
    _runtime_state.set_fragment_dict_state(_fragment_dict_state.get());
    _chunk_buffer_limiter = std::make_unique<UnlimitedChunkBufferLimiter>();

    _query_ctx.init_mem_tracker(-1, RuntimeEnv::GetInstance()->process_mem_tracker());
    _runtime_state.set_query_ctx(&_query_ctx, &_query_ctx.query_runtime_state(), _query_ctx.object_pool());
}

TEST_F(OlapScanOperatorTest, test_finish_sequence) {
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("OlapScanPrepareOperator::prepare",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    SyncPoint::GetInstance()->SetCallBack("ScanOperatorFactory::prepare",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    SyncPoint::GetInstance()->SetCallBack("OlapScanContext::parse_conjuncts",
                                          [](void* arg) { *(Status*)arg = Status::EndOfFile(""); });

    Morsels morsels;
    OlapFixedMorselQueue morsel_queue(std::move(morsels));

    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));

    // create operator factory
    OlapScanPrepareOperatorFactory scan_prepare_operator_factory(1, 1, &scan_node, scan_ctx_factory);
    Status st = scan_prepare_operator_factory.prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());

    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    st = scan_operator_factory.prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());

    // create operator
    auto scan_prepare_operator = scan_prepare_operator_factory.create(1, 0);
    ASSERT_TRUE(scan_prepare_operator != nullptr);
    down_cast<OlapScanPrepareOperator*>(scan_prepare_operator.get())->add_morsel_queue(&morsel_queue);

    auto scan_operator = scan_operator_factory.create(1, 0);
    ASSERT_TRUE(scan_operator != nullptr);

    // operator prepare
    st = scan_prepare_operator->prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());

    // pull chunk
    SyncPoint::GetInstance()->SetCallBack("OlapScnPrepareOperator::pull_chunk::before_set_finished",
                                          [&scan_operator](void* arg) { ASSERT_FALSE(scan_operator->has_output()); });
    SyncPoint::GetInstance()->SetCallBack("OlapScnPrepareOperator::pull_chunk::after_set_finished",
                                          [&scan_operator](void* arg) { ASSERT_FALSE(scan_operator->has_output()); });
    SyncPoint::GetInstance()->SetCallBack("OlapScnPrepareOperator::pull_chunk::after_set_prepare_finished",
                                          [&scan_operator](void* arg) { ASSERT_FALSE(scan_operator->has_output()); });

    auto ret = scan_prepare_operator->pull_chunk(&_runtime_state);
    ASSERT_TRUE(ret.status().is_end_of_file());

    scan_node.close(&_runtime_state);

    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(OlapScanOperatorTest, legacy_scan_registers_vector_index_counters) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    // Legacy Gin counters still attach to the node profile instead of the scan profile.
    ADD_TIMER(scan_node._runtime_profile, "SegmentInit");

    scan_node._init_counter(&_runtime_state);

    expect_vector_index_counters(scan_node._scan_profile);
    scan_node.close(&_runtime_state);
}

TEST_F(OlapScanOperatorTest, pipeline_chunk_source_registers_vector_index_counters) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));
    TScanRange scan_range;
    auto chunk_source = scan_operator->create_chunk_source(std::make_unique<ScanMorsel>(1, scan_range), 0);
    auto* olap_chunk_source = down_cast<OlapChunkSource*>(chunk_source.get());

    ASSERT_TRUE(olap_chunk_source->ChunkSource::prepare(&_runtime_state).ok());
    olap_chunk_source->_init_counter(&_runtime_state);

    expect_vector_index_counters(olap_chunk_source->_runtime_profile);
    scan_node.close(&_runtime_state);
}

// Each sample counter must report its own statistic. SampleTime used to be fed sample_population_size,
// so a block/page count was rendered as a duration in the profile.
TEST_F(OlapScanOperatorTest, sample_counters_report_their_own_statistic) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));
    TScanRange scan_range;
    auto chunk_source = scan_operator->create_chunk_source(std::make_unique<ScanMorsel>(1, scan_range), 0);
    auto* olap_chunk_source = down_cast<OlapChunkSource*>(chunk_source.get());

    ASSERT_TRUE(olap_chunk_source->ChunkSource::prepare(&_runtime_state).ok());
    olap_chunk_source->_runtime_state = &_runtime_state;
    olap_chunk_source->_init_counter(&_runtime_state);

    FragmentRuntimeState fragment_runtime_state;
    _runtime_state.set_fragment_runtime_state(&fragment_runtime_state);

    // _update_counter() only reads the reader statistics and the table metrics, so a reader over an empty
    // schema is enough to check how the sample statistics are mapped onto the profile counters.
    olap_chunk_source->_table_metrics = std::make_shared<TableMetrics>(1, false);
    olap_chunk_source->_reader = std::make_shared<TabletReader>(nullptr, Version(0, 1), Schema(),
                                                                TabletSchemaHelper::create_tablet_schema());

    olap_chunk_source->_params.sample_options.__set_enable_sampling(true);
    olap_chunk_source->_params.sample_options.__set_sample_method(SampleMethod::BY_BLOCK);
    olap_chunk_source->_params.sample_options.__set_probability_percent(10);

    // Distinct values so that a counter fed from the wrong statistic is unambiguous.
    auto* stats = olap_chunk_source->_reader->mutable_stats();
    stats->sample_time_ns = 111;
    stats->sample_build_histogram_time_ns = 222;
    stats->sample_size = 333;
    stats->sample_population_size = 444;
    stats->sample_build_histogram_count = 555;

    olap_chunk_source->_update_counter();

    auto* profile = olap_chunk_source->_runtime_profile;
    expect_sample_counter(profile, "SampleTime", TUnit::TIME_NS, 111);
    expect_sample_counter(profile, "SampleBuildHistogramTime", TUnit::TIME_NS, 222);
    expect_sample_counter(profile, "SampleSize", TUnit::UNIT, 333);
    expect_sample_counter(profile, "SamplePopulationSize", TUnit::UNIT, 444);
    expect_sample_counter(profile, "SampleBuildHistogramCount", TUnit::UNIT, 555);

    scan_node.close(&_runtime_state);
}

namespace {

// Stands in for a storage reader: it returns the queued chunks, which carry only physical slots.
class FixedChunkSource final : public ChunkSource {
public:
    FixedChunkSource(ScanOperator* op, RuntimeProfile* profile, BalancedChunkBuffer& buffer,
                     std::vector<ChunkPtr> chunks)
            : ChunkSource(op, profile, std::make_unique<ScanMorsel>(0, TScanRange()), buffer),
              _chunks(std::move(chunks)) {}

    void close(RuntimeState* state) override {}

protected:
    Status _read_chunk(RuntimeState* state, ChunkPtr* chunk) override {
        *chunk = _chunks[_next++];
        return _next == _chunks.size() ? Status::EndOfFile("") : Status::OK();
    }

private:
    std::vector<ChunkPtr> _chunks;
    size_t _next = 0;
};

} // namespace

// The storage layer cannot see heavy-expression slots, so a runtime IN filter on one must be kept out of
// it and applied by ChunkSource right after the heavy expressions are materialized.
// A heavy expression as the planner sends one: a call (always holding a regexp function) that builds its own
// result column. It never hands back a column of the chunk, so this one copies the slot it reads.
class CopySlotExpr final : public Expr {
public:
    explicit CopySlotExpr(SlotId slot) : Expr(TYPE_INT_DESC), _slot(slot) {}

    Expr* clone(ObjectPool* pool) const override { return pool->add(new CopySlotExpr(*this)); }

    StatusOr<ColumnPtr> evaluate_checked(ExprContext*, Chunk* chunk) override {
        return chunk->get_column_by_slot_id(_slot)->clone();
    }

private:
    const SlotId _slot;
};

TEST_F(OlapScanOperatorTest, heavy_runtime_in_filter_is_applied_after_materialization) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    // Heavy slot 2 is materialized from physical slot 1.
    auto* heavy_expr = _object_pool.add(new ExprContext(_object_pool.add(new CopySlotExpr(1))));
    ASSERT_TRUE(heavy_expr->prepare(&_runtime_state).ok());
    ASSERT_TRUE(heavy_expr->open(&_runtime_state).ok());
    scan_node.set_heavy_expr_slot_ids({2});
    scan_node.get_heavy_expr_ctxs().push_back(heavy_expr);
    scan_node._io_tasks_per_scan_operator = 0;

    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory factory(1, &scan_node, scan_ctx_factory);
    RuntimeFilterHub hub;
    factory._runtime_filter_hub = &hub;

    auto make_filter = [&](SlotId slot, int32_t value) {
        auto* ref = _object_pool.add(new ColumnRef(TYPE_INT_DESC, slot));
        VectorizedInConstPredicateBuilder builder(&_runtime_state, &_object_pool, ref);
        builder.use_as_join_runtime_filter();
        EXPECT_TRUE(builder.create().ok());
        builder.add_values(ColumnTestHelper::build_column(std::vector<int32_t>{value}), 0);
        auto* filter = builder.get_in_const_predicate();
        EXPECT_TRUE(filter->prepare(&_runtime_state).ok());
        EXPECT_TRUE(filter->open(&_runtime_state).ok());
        return filter;
    };
    // The physical-slot filter belongs to the storage layer. It matches nothing, so the test fails if
    // ChunkSource applies it too.
    auto* physical_filter = make_filter(1, 99);
    auto* heavy_filter = make_filter(2, 20);
    factory.get_runtime_in_filters() = {physical_filter, heavy_filter};

    auto scan_ctx = scan_ctx_factory->get_or_create(0);
    auto op = std::make_shared<OlapScanOperator>(&factory, 1, 0, 1, &scan_node, scan_ctx);
    op->set_precondition_ready(&_runtime_state);
    ASSERT_EQ(op->runtime_in_filters(), (std::vector<ExprContext*>{physical_filter, heavy_filter}));

    // This check decides which filters the storage layer receives and which ChunkSource applies.
    EXPECT_FALSE(scan_node.uses_heavy_expr_slot(physical_filter));
    EXPECT_TRUE(scan_node.uses_heavy_expr_slot(heavy_filter));

    auto first = std::make_shared<Chunk>();
    first->append_column(ColumnTestHelper::build_column(std::vector<int32_t>{10, 20, 30}), 1);
    // The last chunk is filtered out completely but must still be delivered to carry the EOS flag.
    auto last = std::make_shared<Chunk>();
    last->append_column(ColumnTestHelper::build_column(std::vector<int32_t>{7}), 1);

    RuntimeProfile profile("chunk_source");
    auto& buffer = scan_ctx->get_chunk_buffer();
    FixedChunkSource source(op.get(), &profile, buffer, {first, last});
    ASSERT_TRUE(source.prepare(&_runtime_state).ok());
    auto st = source.buffer_next_batch_chunks_blocking(&_runtime_state, 2, nullptr);
    ASSERT_TRUE(st.is_end_of_file()) << st;

    ChunkPtr out;
    ASSERT_TRUE(buffer.try_get(0, &out));
    ASSERT_EQ(out->num_rows(), 1);
    EXPECT_EQ(out->get_column_by_slot_id(1)->get(0).get_int32(), 20);
    EXPECT_EQ(out->get_column_by_slot_id(2)->get(0).get_int32(), 20);
    EXPECT_FALSE(out->owner_info().is_last_chunk());

    ASSERT_TRUE(buffer.try_get(0, &out));
    EXPECT_TRUE(out->is_empty());
    EXPECT_TRUE(out->owner_info().is_last_chunk());

    EXPECT_EQ(profile.get_counter("HeavyExprRuntimeInFilterInputRows")->value(), 4);
    EXPECT_EQ(profile.get_counter("HeavyExprRuntimeInFilterOutputRows")->value(), 1);

    physical_filter->close(&_runtime_state);
    heavy_filter->close(&_runtime_state);
    heavy_expr->close(&_runtime_state);
    scan_node.close(&_runtime_state);
}

// The ANN distance slot is filled in after the storage read, so it cannot carry rows. An FE that marks every real
// column unused when a scan outputs only the distance must still leave one real column in the storage schema; a
// scan that already outputs a real column keeps its unused set.
TEST_F(OlapScanOperatorTest, distance_only_output_keeps_a_row_carrier) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));

    // Over (k1 int, k2 int, v1 int): the distance slot comes first and v1 before k2, so the carrier is picked by
    // column id rather than by slot order.
    constexpr SlotId kDistanceSlotId = 9;
    auto make_slot = [&](SlotId id, const std::string& name, LogicalType type) {
        return _object_pool.add(
                new SlotDescriptor(TSlotDescriptorBuilder().id(id).type(type).column_name(name).build()));
    };
    const std::vector<SlotDescriptor*> slots{make_slot(kDistanceSlotId, "__distance", TYPE_DOUBLE),
                                             make_slot(3, "v1", TYPE_INT), make_slot(2, "k2", TYPE_INT)};
    constexpr uint32_t k2 = 1;
    constexpr uint32_t v1 = 2;

    // Returns the unused columns _init_scanner_columns leaves.
    auto init_scanner_columns = [&](std::unordered_set<uint32_t> unused) {
        TScanRange scan_range;
        auto chunk_source = scan_operator->create_chunk_source(std::make_unique<ScanMorsel>(1, scan_range), 0);
        auto* source = down_cast<OlapChunkSource*>(chunk_source.get());
        source->_tablet_schema = TabletSchemaHelper::create_tablet_schema();
        source->_slots = &slots;
        source->_params.skip_aggregation = true;
        source->_unused_output_column_ids = std::move(unused);
        source->_use_vector_index = true;
        source->_vector_slot_id = kDistanceSlotId;
        source->_params.vector_search_option = std::make_shared<VectorSearchOption>();
        std::vector<uint32_t> scanner_columns;
        std::vector<uint32_t> reader_columns;
        EXPECT_OK(source->_init_scanner_columns(scanner_columns, reader_columns));
        return source->_unused_output_column_ids;
    };

    EXPECT_EQ(std::unordered_set<uint32_t>({v1}), init_scanner_columns({k2, v1}));
    EXPECT_EQ(std::unordered_set<uint32_t>({k2}), init_scanner_columns({k2}));

    scan_node.close(&_runtime_state);
}

// A chunk source whose input became readable wakes its operator through the callback, from the thread that made the
// input readable.
TEST_F(OlapScanOperatorTest, input_ready_callback_wakes_the_operator) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));
    auto query_ctx = std::make_shared<QueryContext>();
    scan_operator->set_query_ctx(query_ctx);
    _runtime_state.set_enable_event_scheduler(true);
    CountingObserver observer;
    scan_operator->_observable.add_observer(&_runtime_state, &observer);

    auto waiting = std::make_shared<std::atomic<bool>>(true);
    auto callback = scan_operator->input_ready_callback(waiting);
    std::thread([&callback] { callback(); }).join();

    EXPECT_FALSE(waiting->load());
    EXPECT_EQ(observer.source_triggers, 1);
    scan_node.close(&_runtime_state);
}

// The callback may run after the query, which owns the operator, is gone: it only clears the flag then, and does not
// touch the operator.
TEST_F(OlapScanOperatorTest, input_ready_callback_after_the_query_released_only_clears_the_flag) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));
    auto query_ctx = std::make_shared<QueryContext>();
    scan_operator->set_query_ctx(query_ctx);
    _runtime_state.set_enable_event_scheduler(true);
    CountingObserver observer;
    scan_operator->_observable.add_observer(&_runtime_state, &observer);

    auto waiting = std::make_shared<std::atomic<bool>>(true);
    auto callback = scan_operator->input_ready_callback(waiting);
    query_ctx.reset();
    scan_operator.reset();
    std::thread([&callback] { callback(); }).join();

    EXPECT_FALSE(waiting->load());
    EXPECT_EQ(observer.source_triggers, 0);
    scan_node.close(&_runtime_state);
}

} // namespace starrocks::pipeline
