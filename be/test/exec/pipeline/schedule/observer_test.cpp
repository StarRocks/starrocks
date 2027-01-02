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

#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>

#include "base/testutil/assert.h"
#include "butil/time.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "compute_env/pipeline/pipeline_timer.h"
#include "exec/exec_env.h"
#include "exec/pipeline/chunk_accumulate_operator.h"
#include "exec/pipeline/empty_set_operator.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/fragment_context_cancel.h"
#include "exec/pipeline/limit_operator.h"
#include "exec/pipeline/noop_sink_operator.h"
#include "exec/pipeline/pipeline_driver_queue.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/row_demand.h"
#include "exec/runtime/group_execution/execution_group.h"
#include "exec/runtime/pipeline.h"
#include "exec/runtime/pipeline_driver.h"
#include "exec/runtime/schedule/event_scheduler.h"
#include "exec/runtime/schedule/utils.h"
#include "exec_primitive/pipeline/primitives/driver_executor.h"
#include "exec_primitive/pipeline/primitives/pipeline_metrics.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "exec_primitive/pipeline/source_operator.h"
#include "gtest/gtest.h"
#include "runtime/runtime_state.h"

#pragma GCC push_options
#pragma GCC optimize("no-inline")

namespace starrocks::pipeline {
TEST(RequestCntlTest, test) {
    {
        std::atomic_int32_t val{};
        std::vector<int> data;
        for (size_t i = 0; i < 10; ++i) {
            data.emplace_back(i);
        }
        int loop = 0;
        AtomicRequestControler cntl(val, [&]() {
            loop++;
            while (!data.empty()) {
                data.pop_back();
            }
        });
        ASSERT_EQ(loop, 1);
    }
    {
        // test run with concurrency
        std::mutex mutex;
        std::condition_variable cv;
        std::atomic_int32_t val{};
        std::counting_semaphore<> s(0);
        std::atomic_int32_t sync{};

        std::vector<int> data;
        data.emplace_back(0);
        std::vector<std::jthread> threads;
        for (int i = 0; i < 10; ++i) {
            threads.emplace_back([&]() {
                {
                    std::unique_lock lock(mutex);
                    s.release();
                    cv.wait(lock, [&]() { return sync != 0; });
                }
                AtomicRequestControler cntl(val, [&]() {
                    while (!data.empty()) {
                        data.pop_back();
                    }
                });
            });
        }
        for (size_t i = 0; i < 10; ++i) {
            s.acquire();
        }
        {
            std::lock_guard guard(mutex);
            sync = 1;
            cv.notify_all();
        }

        for (auto& thread : threads) {
            thread.join();
        }
        ASSERT_EQ(data.size(), 0);
    }
}

TEST(TimerThreadTest, test) {
    PipelineTimer timer;
    ASSERT_OK(timer.start());
    {
        std::counting_semaphore<> s(0);
        int changed = false;
        struct Timer : public PipelineTimerTask {
            Timer(int32_t& changed_, std::counting_semaphore<>& s_) : changed(changed_), s(s_) {}
            void Run() override {
                changed = true;
                s.release();
            }
            int32_t& changed;
            std::counting_semaphore<>& s;
        };
        auto noop = std::make_shared<Timer>(changed, s);
        //
        timespec abstime = butil::microseconds_to_timespec(butil::gettimeofday_us());
        timespec s1 = abstime;
        s1.tv_sec -= 10;
        // schedule a expired task
        ASSERT_OK(timer.schedule(noop.get(), s1));
        s.acquire();
        noop->unschedule_and_join(&timer);
        ASSERT_TRUE(changed);

        timespec s2 = abstime;
        s2.tv_sec += 3600;
        // schedule a task
        changed = false;
        ASSERT_OK(timer.schedule(noop.get(), s2));
        sleep(1);
        noop->unschedule_and_join(&timer);
        ASSERT_FALSE(changed);
    }
    {
        std::counting_semaphore<> s(0);
        int changed = false;
        struct SleepTimer : public PipelineTimerTask {
            SleepTimer(int32_t& changed_, std::counting_semaphore<>& s_) : changed(changed_), s(s_) {}
            void Run() override {
                s.release();
                (void)sleep(5);
                changed = true;
            }
            int32_t& changed;
            std::counting_semaphore<>& s;
        };
        auto noop = std::make_shared<SleepTimer>(changed, s);
        //
        timespec abstime = butil::microseconds_to_timespec(butil::gettimeofday_us());
        timespec s1 = abstime;
        s1.tv_sec -= 10;
        // schedule a expired task
        ASSERT_OK(timer.schedule(noop.get(), s1));
        s.acquire();
        // will wait util timer finished
        noop->unschedule_and_join(&timer);
        ASSERT_TRUE(changed);
    }
}

class PipelineObserverTest : public ::testing::Test {
public:
    void SetUp() override {
        _dummy_query_ctx = std::make_shared<QueryContext>();
        _dummy_fragment_ctx = std::make_shared<FragmentContext>();
        _exec_group = std::make_shared<NormalExecutionGroup>();
        _runtime_state = std::make_shared<RuntimeState>();
        auto* exec_env = ExecEnv::GetInstance();
        _runtime_state->set_exec_env(exec_env);
        _runtime_state->set_query_execution_services(&exec_env->query_execution_services());
        _runtime_state->_obj_pool = std::make_shared<ObjectPool>();
        _dummy_query_ctx->attach_to_runtime_state(_runtime_state.get());
        _runtime_state->set_fragment_ctx(_dummy_fragment_ctx.get(), &_dummy_fragment_ctx->fragment_runtime_state());
        _runtime_state->set_fragment_dict_state(_dummy_fragment_ctx->dict_state());
        _runtime_state->_profile = std::make_shared<RuntimeProfile>("dummy");
        _dummy_fragment_ctx->set_runtime_state(std::move(_runtime_state));
        _runtime_state = _dummy_fragment_ctx->runtime_state_ptr();
    }

    std::shared_ptr<QueryContext> _dummy_query_ctx;
    std::shared_ptr<FragmentContext> _dummy_fragment_ctx;
    std::shared_ptr<NormalExecutionGroup> _exec_group;
    std::shared_ptr<RuntimeState> _runtime_state;
};

struct SimpleTestContext {
    SimpleTestContext(OpFactories factories, ExecutionGroup* exec_group, FragmentContext* fragment_ctx,
                      QueryContext* query_ctx)
            : pipeline(0, std::move(factories), exec_group) {
        auto operators = pipeline.create_operators(1, 0);
        auto* query_runtime_state = query_ctx == nullptr ? nullptr : &query_ctx->query_runtime_state();
        auto* fragment_runtime_state = fragment_ctx == nullptr ? nullptr : &fragment_ctx->fragment_runtime_state();
        driver = std::make_unique<PipelineDriver>(operators, query_runtime_state, fragment_runtime_state,
                                                  pipeline.pipeline_event(), &pipeline, nullptr, 1);
        driver_queue = std::make_unique<QuerySharedDriverQueue>(metrics.get_driver_queue_metrics());
        fragment_ctx->init_event_scheduler();
        fragment_ctx->event_scheduler()->attach_queue(driver_queue.get());
        driver->set_observer(fragment_ctx->event_scheduler()->create_driver_observer(driver.get()));
        driver->assign_observer();
    }

    Pipeline pipeline;
    PipelineExecutorMetrics metrics;
    std::unique_ptr<DriverQueue> driver_queue;
    std::unique_ptr<PipelineDriver> driver;
};

TEST_F(PipelineObserverTest, basic_test) {
    OpFactories factories;
    factories.emplace_back(std::make_shared<EmptySetOperatorFactory>(0, 1));
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    for (auto& factory : factories) {
        ASSERT_TRUE(factory->support_event_scheduler());
    }

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));

    const auto& driver = tx.driver;
    const auto& driver_queue = tx.driver_queue;

    driver->set_in_blocked(true);
    driver->set_driver_state(DriverState::INPUT_EMPTY);
    // test notify
    driver->observer()->all_trigger();
    ASSERT_OK(driver_queue->take(false));
    driver->observer()->cancel_trigger();
    ASSERT_OK(driver_queue->take(false));
    driver->observer()->sink_trigger();
    ASSERT_OK(driver_queue->take(false));
    driver->observer()->source_trigger();
    driver->observer()->source_trigger();
}

TEST_F(PipelineObserverTest, test_obs) {
    OpFactories factories;
    factories.emplace_back(std::make_shared<EmptySetOperatorFactory>(0, 1));
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));
    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));

    const auto& driver = tx.driver;

    driver->set_in_blocked(true);
    driver->set_driver_state(DriverState::PENDING_FINISH);
    Observable obs;
    _runtime_state->set_enable_event_scheduler(true);
    obs.add_observer(_runtime_state.get(), driver->observer());
    ASSERT_GT(obs.to_string().size(), 0);
    obs.notify_sink_observers();
    obs.notify_source_observers();
}

TEST_F(PipelineObserverTest, test_cancel) {
    OpFactories factories;
    factories.emplace_back(std::make_shared<EmptySetOperatorFactory>(0, 1));
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));

    const auto& driver = tx.driver;

    driver->set_driver_state(DriverState::INPUT_EMPTY);
    cancel_fragment_context(_dummy_fragment_ctx.get(), Status::InternalError("error"));
    driver->set_in_blocked(true);
    driver->observer()->all_trigger();
    for (size_t i = 0; i < driver->_operator_stages.size(); ++i) {
        driver->_operator_stages[i] = OperatorStage::CLOSED;
    }
}

TEST_F(PipelineObserverTest, test_add_blocked_driver) {
    OpFactories factories;
    factories.emplace_back(std::make_shared<EmptySetOperatorFactory>(0, 1));
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));

    const auto& driver = tx.driver;

    driver->set_driver_state(DriverState::INPUT_EMPTY);
    _dummy_fragment_ctx->event_scheduler()->add_blocked_driver(driver.get());
}

TEST_F(PipelineObserverTest, observer_uses_injected_scheduler_without_runtime_fragment_context) {
    OpFactories factories;
    factories.emplace_back(std::make_shared<EmptySetOperatorFactory>(0, 1));
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));

    _runtime_state->set_fragment_ctx(nullptr, nullptr);

    const auto& driver = tx.driver;
    driver->set_in_blocked(true);
    driver->set_driver_state(DriverState::INPUT_EMPTY);

    driver->observer()->source_trigger();
    ASSERT_OK(tx.driver_queue->take(false));

    _runtime_state->set_fragment_ctx(_dummy_fragment_ctx.get(), &_dummy_fragment_ctx->fragment_runtime_state());
}

TEST_F(PipelineObserverTest, race_scheduler_observer) {
    OpFactories factories;
    factories.emplace_back(std::make_shared<EmptySetOperatorFactory>(0, 1));
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));

    const auto& driver = tx.driver;

    driver->set_driver_state(DriverState::INPUT_EMPTY);
    Observable obs;
    obs.add_observer(_runtime_state.get(), driver->observer());

    std::vector<std::jthread> threads;

    threads.emplace_back([&]() { _dummy_fragment_ctx->event_scheduler()->add_blocked_driver(driver.get()); });
    threads.emplace_back([&]() { obs.notify_source_observers(); });

    for (auto& thread : threads) {
        thread.join();
    }
}

// A source with nothing to give that does not end: the driver behind it waits in INPUT_EMPTY.
class PendingSourceOperator final : public SourceOperator {
public:
    PendingSourceOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence)
            : SourceOperator(factory, id, "pending_source", plan_node_id, false, driver_sequence) {}

    bool has_output() const override { return false; }
    bool is_finished() const override { return _is_finished; }
    Status set_finished(RuntimeState* state) override {
        _is_finished = true;
        return Status::OK();
    }
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override { return nullptr; }

private:
    bool _is_finished = false;
};

class PendingSourceOperatorFactory final : public SourceOperatorFactory {
public:
    PendingSourceOperatorFactory(int32_t id, int32_t plan_node_id)
            : SourceOperatorFactory(id, "pending_source", plan_node_id) {}

    bool support_event_scheduler() const override { return true; }

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override {
        return std::make_shared<PendingSourceOperator>(this, _id, _plan_node_id, driver_sequence);
    }
};

class IgnoringObserver final : public PipelineObserver {
public:
    void source_trigger() override {}
    void sink_trigger() override {}
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    std::string debug_string() const override { return "ignoring-observer"; }
};

static ChunkPtr one_row_chunk() {
    auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_BIGINT), false);
    column->append_datum(Datum(int64_t{1}));
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(column), 0);
    return chunk;
}

// The drivers of a pipeline share its LIMIT. When another driver uses it up, a driver waiting on an empty source must
// run, so that it finishes: its source may give nothing more until every upstream sender has read all of its input.
// Neither its source nor its sink changed, only the LIMIT between them.
TEST_F(PipelineObserverTest, driver_waiting_for_input_runs_once_another_driver_uses_the_shared_limit_up) {
    _runtime_state->set_enable_event_scheduler(true);
    OpFactories factories;
    factories.emplace_back(std::make_shared<PendingSourceOperatorFactory>(0, 1));
    auto limit_factory = std::make_shared<LimitOperatorFactory>(1, 2, /*limit=*/1);
    factories.emplace_back(limit_factory);
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));
    const auto& driver = tx.driver;
    driver->set_driver_state(DriverState::INPUT_EMPTY);
    ASSERT_FALSE(driver->check_is_ready());
    ASSERT_FALSE(driver->is_not_blocked().value());
    driver->set_in_blocked(true);

    IgnoringObserver other_observer;
    auto other_limit = limit_factory->create(2, 1);
    other_limit->set_observer(&other_observer);
    ASSERT_OK(other_limit->prepare(_runtime_state.get()));
    ASSERT_OK(other_limit->push_chunk(_runtime_state.get(), one_row_chunk()));

    // The event scheduler queued the driver.
    auto taken = tx.driver_queue->take(false);
    ASSERT_OK(taken.status());
    EXPECT_EQ(driver.get(), taken.value());
    // The poller, which asks every blocked driver, finds it ready too.
    driver->set_driver_state(DriverState::INPUT_EMPTY);
    EXPECT_TRUE(driver->is_not_blocked().value());
}

// ChunkAccumulate holds rows between a driver's source and its sink. When the rows held by every driver together
// could fill what a DISTINCT ... LIMIT above still needs, another driver releases them: the driver waiting on an
// empty source must then run to pass its rows on, though neither its source nor its sink changed.
TEST_F(PipelineObserverTest, driver_waiting_for_input_runs_once_another_driver_releases_the_rows_it_holds) {
    _runtime_state->set_enable_event_scheduler(true);
    // ChunkAccumulate batches up to a chunk.
    _runtime_state->set_chunk_size(4096);
    std::atomic<int64_t> remaining{2};
    Observable demand_changed;
    auto demand = std::make_shared<RowDemand>();
    demand->bind(&remaining, &demand_changed);

    OpFactories factories;
    factories.emplace_back(std::make_shared<PendingSourceOperatorFactory>(0, 1));
    auto accumulate_factory = std::make_shared<ChunkAccumulateOperatorFactory>(1, 2);
    accumulate_factory->set_row_demand(demand);
    factories.emplace_back(accumulate_factory);
    factories.emplace_back(std::make_shared<NoopSinkOperatorFactory>(2, 3));

    SimpleTestContext tx(factories, _exec_group.get(), _dummy_fragment_ctx.get(), _dummy_query_ctx.get());
    ASSERT_OK(tx.driver->prepare(_runtime_state.get()));
    ASSERT_OK(tx.driver->prepare_local_state(_runtime_state.get()));
    const auto& driver = tx.driver;
    // The driver ran and left one row in its ChunkAccumulate.
    ASSERT_OK(driver->_operators[1]->push_chunk(_runtime_state.get(), one_row_chunk()));
    driver->set_driver_state(DriverState::INPUT_EMPTY);
    ASSERT_FALSE(driver->check_is_ready()) << "1 row of the 2 still needed";
    driver->set_in_blocked(true);

    IgnoringObserver other_observer;
    auto other_accumulate = accumulate_factory->create(2, 1);
    other_accumulate->set_observer(&other_observer);
    ASSERT_OK(other_accumulate->prepare(_runtime_state.get()));
    ASSERT_OK(other_accumulate->push_chunk(_runtime_state.get(), one_row_chunk()));

    auto taken = tx.driver_queue->take(false);
    ASSERT_OK(taken.status());
    EXPECT_EQ(driver.get(), taken.value());
    driver->set_driver_state(DriverState::INPUT_EMPTY);
    EXPECT_TRUE(driver->is_not_blocked().value());
}

} // namespace starrocks::pipeline
#pragma GCC pop_options
