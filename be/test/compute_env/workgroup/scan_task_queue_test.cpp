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
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>

#include "base/metrics.h"
#include "base/testutil/assert.h"
#include "base/testutil/parallel_test.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "compute_env/workgroup/lock_free_work_group_scan_task_queue.h"
#include "compute_env/workgroup/priority_scan_task_queue.h"
#include "compute_env/workgroup/scan_executor.h"
#include "compute_env/workgroup/work_group.h"
#include "compute_env/workgroup/work_group_scan_task_queue.h"
#include "compute_env/workgroup/work_group_schedule_policy.h"
#include "exec_primitive/pipeline/pipeline_fwd.h"
#include "exec_primitive/pipeline/primitives/pipeline_metrics.h"

namespace starrocks::workgroup {

namespace {

class FakeWorkGroupSchedulePolicy final : public WorkGroupSchedulePolicy {
public:
    std::function<bool(const WorkGroup*)> should_yield_func = [](const WorkGroup*) { return false; };
    size_t num_workgroups_value = 2;

    bool should_yield(const WorkGroup* wg) const override { return should_yield_func(wg); }
    size_t num_workgroups() const override { return num_workgroups_value; }
};

} // namespace

PARALLEL_TEST(ScanExecutorTest, test_yield) {
    auto queue = std::make_unique<PriorityScanTaskQueue>(100);
    std::unique_ptr<ThreadPool> thread_pool;
    ASSERT_OK(ThreadPoolBuilder("scan_yield")
                      .set_min_threads(0)
                      .set_max_threads(4)
                      .set_max_queue_size(100)
                      .build(&thread_pool));
    pipeline::ScanExecutorMetrics metrics;
    auto executor = std::make_unique<ScanExecutor>(std::move(thread_pool), std::move(queue), &metrics);
    DeferOp op([&]() { executor->close(); });
    executor->initialize(4);

    std::promise<int> a;
    std::string res;
    ScanTask scan_task([&](auto& ctx) {
        ctx.total_yield_point_cnt = 4;
        DCHECK_LT(ctx.yield_point, ctx.total_yield_point_cnt);
        switch (ctx.yield_point) {
        case 0:
            ctx.yield_point++;
            res += "0";
            return;
        case 1:
            ctx.yield_point++;
            res += "1";
            return;
        case 2:
            ctx.yield_point++;
            res += "2";
            return;
        case 3:
            ctx.yield_point++;
            res += "3";
            a.set_value(1);
            return;
        }
    });

    ASSERT_TRUE(executor->submit(std::move(scan_task)));
    a.get_future().get();
    ASSERT_EQ(res, "0123");

    // test overloaded
    std::atomic_int finished_tasks = 0;
    size_t submit_tasks = 0;
    std::mutex mutex;
    std::condition_variable cv;
    for (size_t i = 0; i < 100; ++i) {
        ScanTask overload_task([&](auto& ctx) {
            ctx.total_yield_point_cnt = 2;
            DCHECK_LT(ctx.yield_point, ctx.total_yield_point_cnt);
            if (ctx.yield_point == 1) {
                std::lock_guard guard(mutex);
                finished_tasks++;
                cv.notify_one();
            }
            ctx.yield_point++;
        });
        submit_tasks += executor->submit(std::move(overload_task));
    }
    std::unique_lock lock(mutex);
    cv.wait(lock, [&]() { return submit_tasks == finished_tasks.load(); });
    ASSERT_EQ(submit_tasks, finished_tasks.load());
}

TEST(ScanExecutorResizeTest, grow_past_startup_limit_and_regrow) {
    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("scan_resize").set_min_threads(0).set_max_threads(1).build(&pool));
    auto* workers = pool.get();
    pipeline::ScanExecutorMetrics metrics;
    ScanExecutor executor(std::move(pool), std::make_unique<PriorityScanTaskQueue>(100), &metrics);
    DeferOp close([&] { executor.close(); });

    // Count live worker loops, not just the configured target or submitted work.
    auto wait_for_workers = [&](int count) {
        for (int i = 0; i < 500; ++i) {
            if (workers->active_threads() == count && workers->num_queued_tasks() == 0) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return false;
    };
    executor.initialize(1);
    ASSERT_TRUE(wait_for_workers(1));
    executor.change_num_threads(3);
    ASSERT_TRUE(wait_for_workers(3));

    // Workers blocked in take() check for retirement after completing a task.
    executor.change_num_threads(1);
    for (int i = 0; i < 500 && workers->active_threads() > 1; ++i) {
        ASSERT_TRUE(executor.submit(ScanTask([](auto&) {})));
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(wait_for_workers(1));

    // A rejected submission must not consume a worker slot on the next resize.
    {
        auto* sync = SyncPoint::GetInstance();
        sync->SetCallBack("ThreadPool::do_submit:1", [](void* capacity) { *static_cast<int64_t*>(capacity) = 0; });
        sync->EnableProcessing();
        DeferOp reset([&] {
            sync->ClearCallBack("ThreadPool::do_submit:1");
            sync->DisableProcessing();
        });
        executor.change_num_threads(2);
        EXPECT_EQ(1, workers->active_threads());
    }
    executor.change_num_threads(3);
    ASSERT_TRUE(wait_for_workers(3));
}

PARALLEL_TEST(ScanExecutorTest, close_after_growth_signals_all_workers) {
    FakeWorkGroupSchedulePolicy policy;
    LockFreeWorkGroupScanTaskQueue queue(ScanSchedEntityType::CONNECTOR, 1, policy);
    queue.close_for_workers(3);
    EXPECT_EQ(3, queue.available_wakeup_permits_for_test());
}

PARALLEL_TEST(ScanExecutorTest, test_thread_pool_metrics) {
    constexpr int kNumThreads = 4;
    // Declared before the registry so that the registry is destroyed first.
    pipeline::ScanExecutorMetrics metrics;
    MetricRegistry registry("test");
    metrics.thread_pool.register_all_metrics(&registry, "pipe_scan_");

    auto& expected_threads = metrics.thread_pool.expected_worker_threads;
    auto& alive_threads = metrics.thread_pool.worker_threads;
    ASSERT_TRUE(registry.get_metric("pipe_scan_expected_worker_threads") != nullptr);
    ASSERT_TRUE(registry.get_metric("pipe_scan_worker_threads") != nullptr);

    auto make_executor = [&]() {
        std::unique_ptr<ThreadPool> thread_pool;
        CHECK(ThreadPoolBuilder("scan_metrics")
                      .set_min_threads(0)
                      .set_max_threads(kNumThreads)
                      .set_max_queue_size(100)
                      .build(&thread_pool)
                      .ok());
        return std::make_unique<ScanExecutor>(std::move(thread_pool), std::make_unique<PriorityScanTaskQueue>(100),
                                              &metrics);
    };
    // Workers are started asynchronously.
    auto collect_until_alive = [&](uint64_t target) {
        for (int i = 0; i < 500 && alive_threads.value() != target; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            registry.trigger_hook();
        }
    };

    registry.trigger_hook();
    ASSERT_EQ(0, expected_threads.value());
    ASSERT_EQ(0, alive_threads.value());

    {
        auto executor = make_executor();

        // No worker is expected before initialize(), even though the pool can already hold them.
        registry.trigger_hook();
        ASSERT_EQ(0, expected_threads.value());
        ASSERT_EQ(0, alive_threads.value());

        executor->initialize(kNumThreads);
        collect_until_alive(kNumThreads);
        ASSERT_EQ(kNumThreads, expected_threads.value());
        ASSERT_EQ(kNumThreads, alive_threads.value());

        // Shrinking the executor lowers the expectation immediately, so a resource group being
        // resized cannot be mistaken for workers that went missing. The workers themselves only
        // leave once they wake up for a task, so the count of alive ones may lag behind.
        executor->change_num_threads(kNumThreads / 2);
        registry.trigger_hook();
        ASSERT_EQ(kNumThreads / 2, expected_threads.value());
        ASSERT_GE(alive_threads.value(), expected_threads.value());

        executor->close();
        registry.trigger_hook();
        ASSERT_EQ(0, expected_threads.value());
        ASSERT_EQ(0, alive_threads.value());
    }

    // An executor destroyed without close() must stop being sampled as well: a sampler left behind
    // would reach into freed memory on the next collection.
    {
        auto executor = make_executor();
        registry.trigger_hook();
    }
    registry.trigger_hook();
    ASSERT_EQ(0, expected_threads.value());
    ASSERT_EQ(0, alive_threads.value());

    // Every executor contributes, as a resource group with exclusive executors has its own.
    auto first = make_executor();
    auto second = make_executor();
    first->initialize(kNumThreads);
    second->initialize(kNumThreads);
    collect_until_alive(2 * kNumThreads);
    ASSERT_EQ(2 * kNumThreads, expected_threads.value());
    ASSERT_EQ(2 * kNumThreads, alive_threads.value());
    first->close();
    second->close();
    registry.trigger_hook();
    ASSERT_EQ(0, expected_threads.value());
    ASSERT_EQ(0, alive_threads.value());
}

PARALLEL_TEST(WorkGroupScanTaskQueueTest, test_should_yield_uses_injected_policy) {
    auto wg = std::make_shared<WorkGroup>("scan_wg", 101, WorkGroup::DEFAULT_VERSION, 1, 0.5, 10, 1.0,
                                          WorkGroupType::WG_NORMAL, WorkGroup::DEFAULT_MEM_POOL);

    FakeWorkGroupSchedulePolicy policy;
    policy.should_yield_func = [expected = wg.get()](const WorkGroup* actual) { return actual == expected; };
    WorkGroupScanTaskQueue queue(ScanSchedEntityType::OLAP, policy);

    ASSERT_TRUE(queue.should_yield(wg->scan_sched_entity(), 0));
}

} // namespace starrocks::workgroup
