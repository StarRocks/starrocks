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

#include <map>
#include <memory>
#include <string>

#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "common/config_exec_flow_fwd.h"
#include "compute_env/pipeline/driver_scan_operator.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "compute_env/query/query_runtime_state.h"
#include "compute_env/spill/dir_manager.h"
#include "compute_env/spill/global_spill_manager.h"
#include "compute_env/spill/query_spill_manager.h"
#include "exec/runtime/pipeline_driver.h"
#include "exec_primitive/pipeline/primitives/event.h"
#include "exec_primitive/pipeline/scan/morsel_queue.h"
#include "exec_primitive/pipeline/scan/ticketed_morsel_queue.h"
#include "exec_primitive/pipeline/source_operator.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

namespace {

class TestTicketedMorselQueue : public MorselQueue, public TicketedMorselQueue {
public:
    bool empty() const override { return true; }
    StatusOr<MorselPtr> try_get() override { return nullptr; }
    std::string name() const override { return "test_ticketed_morsel_queue"; }
    Type type() const override { return DYNAMIC; }

    void set_ticket_checker(const SplitMorselTicketCheckerPtr& ticket_checker) override {
        attached_ticket_checker = ticket_checker;
    }
    bool could_attch_ticket_checker() const override { return true; }

    SplitMorselTicketCheckerPtr attached_ticket_checker;
};

class PolicyTicketedMorselQueue final : public TestTicketedMorselQueue {
public:
    bool should_attach_ticket_checker([[maybe_unused]] bool cache_enabled) const override { return true; }
};

class TestDriverScanSourceOperator final : public SourceOperator, public DriverScanOperator {
public:
    TestDriverScanSourceOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence)
            : SourceOperator(factory, id, "test_driver_scan_source", plan_node_id, false, driver_sequence) {}

    bool has_output() const override { return false; }
    bool is_finished() const override { return false; }
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override { return nullptr; }

    workgroup::ScanSchedEntityType sched_entity_type() const override { return workgroup::ScanSchedEntityType::OLAP; }
    void set_scan_executor(workgroup::ScanExecutor* scan_executor) override { _scan_executor = scan_executor; }
    void set_workgroup(workgroup::WorkGroupPtr wg) override { _workgroup = std::move(wg); }
    void set_query_ctx(const QueryContextPtr& query_ctx) override { _query_ctx = query_ctx; }
    void set_cache_context(const query_cache::ScanCacheContextPtr& cache_context) override {
        _cache_context = cache_context;
    }
    void set_ticket_checker(const SplitMorselTicketCheckerPtr& ticket_checker) override {
        _ticket_checker = ticket_checker;
    }

    int64_t get_last_scan_rows_num() override { return 0; }
    int64_t get_last_scan_bytes() override { return 0; }
    int64_t get_scan_table_id() const override { return 0; }
    int32_t get_scan_plan_node_id() const override { return get_plan_node_id(); }
    ScanAuditCounters take_scan_audit_counters() override { return {}; }

    void begin_driver_process() override {}
    void end_driver_process(DriverState driver_state) override {}
    void end_pull_chunk(int64_t time_ns) override {}

    const SplitMorselTicketCheckerPtr& ticket_checker() const { return _ticket_checker; }

private:
    workgroup::ScanExecutor* _scan_executor = nullptr;
    workgroup::WorkGroupPtr _workgroup;
    QueryContextPtr _query_ctx;
    query_cache::ScanCacheContextPtr _cache_context;
    SplitMorselTicketCheckerPtr _ticket_checker;
};

class TestDriverScanSourceOperatorFactory final : public SourceOperatorFactory {
public:
    TestDriverScanSourceOperatorFactory() : SourceOperatorFactory(1, "test_driver_scan_source", 10) {}

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<TestDriverScanSourceOperator>(this, _id, _plan_node_id, driver_sequence);
    }
};

class TestSinkOperator final : public Operator {
public:
    TestSinkOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence)
            : Operator(factory, id, "test_sink", plan_node_id, false, driver_sequence) {}

    bool has_output() const override { return false; }
    bool need_input() const override { return true; }
    bool is_finished() const override { return false; }
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override { return nullptr; }
    Status push_chunk(RuntimeState* state, const ChunkPtr& chunk) override { return Status::OK(); }
};

class TestSinkOperatorFactory final : public OperatorFactory {
public:
    TestSinkOperatorFactory() : OperatorFactory(2, "test_sink", 20) {}

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<TestSinkOperator>(this, _id, _plan_node_id, driver_sequence);
    }
};

struct DriverPrepareHarness {
    TestDriverScanSourceOperatorFactory source_factory;
    TestSinkOperatorFactory sink_factory;
    QueryRuntimeState query_runtime_state;
    FragmentRuntimeState fragment_runtime_state;
    RuntimeState runtime_state{TQueryGlobals{}};
    EventPtr pipeline_event = Event::create_event();
    Operators operators;
    std::shared_ptr<TestDriverScanSourceOperator> source;
    std::unique_ptr<PipelineDriver> driver;

    explicit DriverPrepareHarness(bool enable_cache)
            : source(std::static_pointer_cast<TestDriverScanSourceOperator>(source_factory.create(1, 0))) {
        fragment_runtime_state.set_enable_cache(enable_cache);
        runtime_state.set_query_runtime_state(&query_runtime_state);
        runtime_state.set_fragment_runtime_state(&fragment_runtime_state);
        operators.emplace_back(source);
        operators.emplace_back(sink_factory.create(1, 0));
        driver = std::make_unique<PipelineDriver>(operators, &query_runtime_state, &fragment_runtime_state,
                                                  pipeline_event.get(), nullptr, nullptr, -1);
    }
};

class TestChunkSourceOperator final : public SourceOperator {
public:
    TestChunkSourceOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence)
            : SourceOperator(factory, id, "test_chunk_source", plan_node_id, false, driver_sequence) {}

    bool has_output() const override { return num_empty_pulls > 0 || num_chunks > 0; }
    bool is_finished() const override { return false; }
    bool releaseable() const override { return is_releaseable; }
    void set_first_chunk_buffered_callback(std::function<void()> callback) override {
        first_chunk_buffered_callback = std::move(callback);
    }
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override {
        if (num_empty_pulls > 0) {
            --num_empty_pulls;
            return nullptr;
        }
        --num_chunks;
        auto column = Int32Column::create();
        column->append(1);
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(std::move(column), 0);
        return chunk;
    }

    // Like a scan that has to submit its IO tasks first: it has output, but no chunk yet.
    int num_empty_pulls = 0;
    int num_chunks = 0;
    bool is_releaseable = false;
    std::function<void()> first_chunk_buffered_callback;
};

class TestChunkSourceOperatorFactory final : public SourceOperatorFactory {
public:
    TestChunkSourceOperatorFactory() : SourceOperatorFactory(1, "test_chunk_source", 10) {}

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<TestChunkSourceOperator>(this, _id, _plan_node_id, driver_sequence);
    }
};

class TestReleaseableSinkOperator final : public Operator {
public:
    TestReleaseableSinkOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence)
            : Operator(factory, id, "test_releaseable_sink", plan_node_id, false, driver_sequence) {}

    bool has_output() const override { return false; }
    bool need_input() const override { return true; }
    bool is_finished() const override { return false; }
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override { return nullptr; }
    Status push_chunk(RuntimeState* state, const ChunkPtr& chunk) override { return Status::OK(); }
    bool releaseable() const override { return true; }
    void set_execute_mode(int performance_level) override { ++execute_mode_calls; }

    int execute_mode_calls = 0;
};

class TestReleaseableSinkOperatorFactory final : public OperatorFactory {
public:
    TestReleaseableSinkOperatorFactory() : OperatorFactory(2, "test_releaseable_sink", 20) {}

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<TestReleaseableSinkOperator>(this, _id, _plan_node_id, driver_sequence);
    }
};

// A prepared driver whose sink can release memory, in a query pool with the given limit and consumption.
struct LowMemoryModeHarness {
    static constexpr int64_t MB = 1024 * 1024;
    static constexpr int64_t kReservedBytes = 128 * MB;

    TestChunkSourceOperatorFactory source_factory;
    TestReleaseableSinkOperatorFactory sink_factory;
    spill::GlobalSpillManager global_spill_manager;
    spill::DirManager spill_dir_manager;
    spill::QuerySpillManager query_spill_manager{TUniqueId(), &global_spill_manager, &spill_dir_manager};
    MemTracker pool_tracker;
    MemTracker query_tracker;
    int64_t consumption;
    const int64_t previous_reserved_bytes = config::local_exchange_buffer_mem_limit_per_driver;
    const bool previous_delayed_low_memory_mode = config::enable_spill_delayed_low_memory_mode;
    QueryRuntimeState query_runtime_state;
    FragmentRuntimeState fragment_runtime_state;
    RuntimeState runtime_state{TQueryGlobals{}};
    EventPtr pipeline_event = Event::create_event();
    std::shared_ptr<TestChunkSourceOperator> source;
    std::shared_ptr<TestReleaseableSinkOperator> sink;
    std::unique_ptr<PipelineDriver> driver;

    LowMemoryModeHarness(int64_t pool_limit, int64_t consumption_)
            : pool_tracker(MemTrackerType::QUERY_POOL, pool_limit, "pool"),
              query_tracker(MemTrackerType::QUERY, -1, "query", &pool_tracker),
              consumption(consumption_),
              source(std::static_pointer_cast<TestChunkSourceOperator>(source_factory.create(1, 0))),
              sink(std::static_pointer_cast<TestReleaseableSinkOperator>(sink_factory.create(1, 0))) {
        // This test binary does not load the config defaults.
        config::local_exchange_buffer_mem_limit_per_driver = kReservedBytes;
        config::enable_spill_delayed_low_memory_mode = true;
        query_tracker.consume(consumption);
        auto& options = runtime_state._query_options;
        options.__set_enable_spill(true);
        options.__set_spill_mode(TSpillMode::AUTO);
        options.__set_spill_mem_limit_threshold(0.8);
        options.__set_spill_operator_min_bytes(50 * MB);
        options.__set_spill_mem_table_size(100 * MB);
        options.__set_spill_mem_table_num(2);
        query_runtime_state.set_query_spill_manager(&query_spill_manager);
        query_runtime_state.set_query_mem_tracker(&query_tracker);
        runtime_state.init_mem_trackers(std::shared_ptr<MemTracker>(&query_tracker, [](MemTracker*) {}));
        runtime_state.set_query_runtime_state(&query_runtime_state);
        runtime_state.set_fragment_runtime_state(&fragment_runtime_state);
        Operators operators{source, sink};
        driver = std::make_unique<PipelineDriver>(operators, &query_runtime_state, &fragment_runtime_state,
                                                  pipeline_event.get(), nullptr, nullptr, -1);
    }
    ~LowMemoryModeHarness() {
        driver.reset();
        query_tracker.release(consumption);
        config::local_exchange_buffer_mem_limit_per_driver = previous_reserved_bytes;
        config::enable_spill_delayed_low_memory_mode = previous_delayed_low_memory_mode;
    }

    void prepare() {
        ASSERT_TRUE(driver->prepare(&runtime_state).ok());
        ASSERT_TRUE(driver->prepare_local_state(&runtime_state).ok());
    }

    // Runs the driver until it has moved the given number of chunks from the source to the sink.
    void process(int num_chunks) {
        // Without a RuntimeEnv, which this test binary does not have, the thread has no tracker.
        CurrentThread::IsEnvInitializedFn previous_initialized_fn = nullptr;
        CurrentThread::ProcessMemTrackerFn previous_tracker_fn = nullptr;
        CurrentThread::get_mem_tracker_source_for_test(previous_initialized_fn, previous_tracker_fn);
        CurrentThread::set_mem_tracker_source([] { return true; }, []() -> MemTracker* { return nullptr; });
        DeferOp restore([&] { CurrentThread::set_mem_tracker_source(previous_initialized_fn, previous_tracker_fn); });
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(&query_tracker);
        source->num_chunks = num_chunks;
        auto state = driver->process(&runtime_state, 0);
        ASSERT_TRUE(state.ok()) << state.status();
        ASSERT_EQ(DriverState::INPUT_EMPTY, state.value());
        ASSERT_EQ(0, source->num_chunks);
    }

    // The counters named LowMemoryModeBy*, i.e. why the sink entered low-memory mode.
    std::map<std::string, int64_t> triggers() {
        std::map<std::string, int64_t> result;
        for (const char* name :
             {"LowMemoryModeByMemoryUsage", "LowMemoryModeByReservation", "LowMemoryModeByRevocableLimit",
              "LowMemoryModeByReserveFailure", "LowMemoryModeByRandomSpill"}) {
            if (auto* counter = sink->common_metrics()->get_counter(name); counter != nullptr) {
                result[name] = counter->value();
            }
        }
        return result;
    }
};

using Triggers = std::map<std::string, int64_t>;

} // namespace

TEST(PipelineDriverExecRuntimeTest, OperatorReservesOnceItHasInput) {
    LowMemoryModeHarness harness(1024 * LowMemoryModeHarness::MB, LowMemoryModeHarness::MB);
    harness.source->is_releaseable = true;
    harness.prepare();

    harness.process(0);
    EXPECT_EQ(0, harness.query_spill_manager.spill_expected_reserved_bytes());

    harness.source->num_empty_pulls = 1;
    harness.process(0);
    EXPECT_EQ(0, harness.source->num_empty_pulls);
    EXPECT_EQ(0, harness.query_spill_manager.spill_expected_reserved_bytes());

    // The source and the sink.
    harness.process(1);
    EXPECT_EQ(2 * LowMemoryModeHarness::kReservedBytes, harness.query_spill_manager.spill_expected_reserved_bytes());

    harness.process(1);
    EXPECT_EQ(2 * LowMemoryModeHarness::kReservedBytes, harness.query_spill_manager.spill_expected_reserved_bytes());
}

// The drivers of the upstream pipeline fill the buffer of a local exchange source while its own driver is still blocked,
// e.g. on the build side of a join.
TEST(PipelineDriverExecRuntimeTest, SourceReservesOnceAnotherDriverBuffersItsData) {
    LowMemoryModeHarness harness(1024 * LowMemoryModeHarness::MB, LowMemoryModeHarness::MB);
    harness.source->is_releaseable = true;
    harness.prepare();
    ASSERT_TRUE(harness.source->first_chunk_buffered_callback != nullptr);
    EXPECT_EQ(0, harness.query_spill_manager.spill_expected_reserved_bytes());

    harness.source->first_chunk_buffered_callback();
    EXPECT_EQ(LowMemoryModeHarness::kReservedBytes, harness.query_spill_manager.spill_expected_reserved_bytes());

    // The source is not counted again.
    harness.process(1);
    EXPECT_EQ(2 * LowMemoryModeHarness::kReservedBytes, harness.query_spill_manager.spill_expected_reserved_bytes());
}

TEST(PipelineDriverExecRuntimeTest, LowMemoryModeReportsReservation) {
    // The sink reserves more than the pool has.
    LowMemoryModeHarness harness(64 * LowMemoryModeHarness::MB, LowMemoryModeHarness::MB);
    harness.prepare();
    harness.process(0);
    EXPECT_EQ(Triggers{}, harness.triggers());

    harness.process(1);
    EXPECT_EQ((Triggers{{"LowMemoryModeByReservation", 1}}), harness.triggers());
    EXPECT_EQ(1, harness.sink->execute_mode_calls);
    auto* reserved = harness.sink->common_metrics()->get_counter("LowMemoryModeReservedBytes");
    ASSERT_NE(nullptr, reserved);
    EXPECT_EQ(LowMemoryModeHarness::kReservedBytes, reserved->value());

    // The switch happens once per operator.
    harness.process(1);
    EXPECT_EQ((Triggers{{"LowMemoryModeByReservation", 1}}), harness.triggers());
    EXPECT_EQ(1, harness.sink->execute_mode_calls);
}

TEST(PipelineDriverExecRuntimeTest, LowMemoryModeReportsMemoryUsage) {
    LowMemoryModeHarness harness(1024 * LowMemoryModeHarness::MB, 500 * LowMemoryModeHarness::MB);
    harness.prepare();

    harness.process(1);
    EXPECT_EQ((Triggers{{"LowMemoryModeByMemoryUsage", 1}}), harness.triggers());
    EXPECT_EQ(1, harness.sink->execute_mode_calls);
}

TEST(PipelineDriverExecRuntimeTest, LowMemoryModeReportsRevocableLimit) {
    LowMemoryModeHarness harness(1024 * LowMemoryModeHarness::MB, LowMemoryModeHarness::MB);
    harness.runtime_state._query_options.__set_spill_revocable_max_bytes(1);
    harness.prepare();

    harness.process(1);
    EXPECT_EQ(Triggers{}, harness.triggers());

    harness.sink->set_revocable_mem_bytes(2);
    harness.process(1);
    EXPECT_EQ((Triggers{{"LowMemoryModeByRevocableLimit", 1}}), harness.triggers());
    EXPECT_EQ(1, harness.sink->execute_mode_calls);
}

TEST(PipelineDriverExecRuntimeTest, LowMemoryModeReportsReserveFailure) {
    // 190MB in use and 128MB reserved leave less of the 500MB than the two 100MB mem tables the sink asks for.
    LowMemoryModeHarness harness(500 * LowMemoryModeHarness::MB, 190 * LowMemoryModeHarness::MB);
    harness.prepare();

    harness.sink->set_revocable_mem_bytes(51 * LowMemoryModeHarness::MB);
    harness.process(1);
    EXPECT_EQ((Triggers{{"LowMemoryModeByReserveFailure", 1}}), harness.triggers());
    EXPECT_EQ(1, harness.sink->execute_mode_calls);
}

TEST(PipelineDriverExecRuntimeTest, LowMemoryModeReportsRandomSpill) {
    LowMemoryModeHarness harness(1024 * LowMemoryModeHarness::MB, LowMemoryModeHarness::MB);
    harness.runtime_state._query_options.__set_spill_mode(TSpillMode::RANDOM);
    harness.runtime_state._query_options.__set_spill_rand_ratio(1.0);
    harness.prepare();

    harness.process(1);
    EXPECT_EQ((Triggers{{"LowMemoryModeByRandomSpill", 1}}), harness.triggers());
    EXPECT_EQ(1, harness.sink->execute_mode_calls);
}

TEST(PipelineDriverExecRuntimeTest, DefaultTicketedQueueAttachesOnlyWhenCacheEnabled) {
    {
        DriverPrepareHarness harness(false);
        TestTicketedMorselQueue morsel_queue;
        harness.driver->set_morsel_queue(&morsel_queue);

        ASSERT_TRUE(harness.driver->prepare(&harness.runtime_state).ok());

        EXPECT_EQ(nullptr, harness.source->ticket_checker());
        EXPECT_EQ(nullptr, morsel_queue.attached_ticket_checker);
    }

    {
        DriverPrepareHarness harness(true);
        TestTicketedMorselQueue morsel_queue;
        harness.driver->set_morsel_queue(&morsel_queue);

        ASSERT_TRUE(harness.driver->prepare(&harness.runtime_state).ok());

        ASSERT_NE(nullptr, harness.source->ticket_checker());
        EXPECT_EQ(harness.source->ticket_checker(), morsel_queue.attached_ticket_checker);
    }
}

TEST(PipelineDriverExecRuntimeTest, TicketedQueuePolicyControlsAttachmentWithoutConcreteQueueType) {
    DriverPrepareHarness harness(false);
    PolicyTicketedMorselQueue morsel_queue;
    harness.driver->set_morsel_queue(&morsel_queue);

    ASSERT_TRUE(harness.driver->prepare(&harness.runtime_state).ok());

    ASSERT_NE(nullptr, harness.source->ticket_checker());
    EXPECT_EQ(harness.source->ticket_checker(), morsel_queue.attached_ticket_checker);
}

TEST(PipelineDriverExecRuntimeTest, RuntimeReportActionSkipsUnpreparedDriver) {
    DriverPrepareHarness harness(false);
    ASSERT_FALSE(harness.driver->local_prepare_is_done());

    // Must not dereference uninitialized timers or counters before prepare_local_state completes.
    harness.driver->runtime_report_action();

    ASSERT_TRUE(harness.driver->prepare(&harness.runtime_state).ok());
    ASSERT_FALSE(harness.driver->local_prepare_is_done());
    harness.driver->runtime_report_action();

    ASSERT_TRUE(harness.driver->prepare_local_state(&harness.runtime_state).ok());
    ASSERT_TRUE(harness.driver->local_prepare_is_done());
    harness.driver->runtime_report_action();
    EXPECT_NE(nullptr, harness.driver->runtime_profile()->get_counter("DriverTotalTime"));
}

} // namespace starrocks::pipeline
