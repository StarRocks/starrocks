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

#include "storage/lake/parallel_task_runner.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <new>
#include <string>
#include <thread>

#include "base/debug/trace.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/thread/threadpool.h"
#include "fs/remote_read_context.h"

namespace starrocks::lake {

static std::unique_ptr<ThreadPool> make_pool(int max_threads) {
    std::unique_ptr<ThreadPool> pool;
    CHECK_OK(ThreadPoolBuilder("ptr_test").set_min_threads(1).set_max_threads(max_threads).build(&pool));
    return pool;
}

TEST(ParallelTaskRunnerTest, inline_mode_runs_every_task) {
    ParallelTaskRunner runner(nullptr);
    std::atomic<int> ran{0};
    for (int i = 0; i < 5; ++i) {
        runner.run([&ran]() {
            ran++;
            return Status::OK();
        });
    }
    ASSERT_OK(runner.join());
    ASSERT_EQ(5, ran.load());
}

TEST(ParallelTaskRunnerTest, inline_mode_keeps_first_error_and_still_runs_the_rest) {
    ParallelTaskRunner runner(nullptr);
    std::atomic<int> ran{0};
    runner.run([&ran]() {
        ran++;
        return Status::InternalError("first");
    });
    runner.run([&ran]() {
        ran++;
        return Status::InternalError("second");
    });
    runner.run([&ran]() {
        ran++;
        return Status::OK();
    });
    auto st = runner.join();
    ASSERT_FALSE(st.ok());
    // update() keeps the first non-OK status; the later tasks still ran, because callers depend on
    // their side effects even on a failing publish.
    ASSERT_NE(std::string::npos, st.to_string().find("first"));
    ASSERT_EQ(3, ran.load());
}

TEST(ParallelTaskRunnerTest, async_mode_runs_every_task) {
    auto pool = make_pool(4);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<int> ran{0};
    {
        ParallelTaskRunner runner(token.get());
        for (int i = 0; i < 32; ++i) {
            runner.run([&ran]() {
                ran++;
                return Status::OK();
            });
        }
        ASSERT_OK(runner.join());
    }
    ASSERT_EQ(32, ran.load());
}

TEST(ParallelTaskRunnerTest, async_mode_reports_error_after_join) {
    auto pool = make_pool(2);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    ParallelTaskRunner runner(token.get());
    std::atomic<int> ran{0};
    for (int i = 0; i < 8; ++i) {
        runner.run([&ran, i]() {
            ran++;
            return i == 3 ? Status::InternalError("boom") : Status::OK();
        });
    }
    auto st = runner.join();
    ASSERT_FALSE(st.ok());
    ASSERT_EQ(8, ran.load());
}

TEST(ParallelTaskRunnerTest, nested_producers_share_pool_without_waiting) {
    // One worker proves producers release the pool; four workers exercise concurrent run() calls.
    for (int threads : {1, 4}) {
        auto pool = make_pool(threads);
        auto load_token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
        auto get_token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
        std::atomic<int> ran{0};
        scoped_refptr<Trace> trace(new Trace);
        {
            ADOPT_TRACE(trace.get());
            ParallelTaskRunner get_runner(get_token.get());
            ParallelTaskRunner load_runner(load_token.get());
            for (int i = 0; i < 4; ++i) {
                load_runner.run([&get_runner, &ran, i]() {
                    for (int j = 0; j < 8; ++j) {
                        get_runner.run([&ran, i, j]() {
                            ++ran;
                            TRACE_COUNTER_INCREMENT("nested_get_cnt", 1);
                            return i == 0 && j == 0 ? Status::IOError("nested read error") : Status::OK();
                        });
                    }
                    return Status::OK();
                });
            }
            ASSERT_OK(load_runner.join());
            auto st = get_runner.join();
            EXPECT_TRUE(st.is_io_error()) << st;
            EXPECT_EQ(32, ran.load());
        }
        int64_t counted = 0;
        for (const auto& [name, value] : trace->metrics()->Get()) {
            if (std::string(name) == "nested_get_cnt") {
                counted = value;
            }
        }
        EXPECT_EQ(32, counted);
    }
}

TEST(ParallelTaskRunnerTest, join_with_no_tasks_is_ok) {
    ParallelTaskRunner inline_runner(nullptr);
    ASSERT_OK(inline_runner.join());

    auto pool = make_pool(2);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    ParallelTaskRunner async_runner(token.get());
    ASSERT_OK(async_runner.join());
}

TEST(ParallelTaskRunnerTest, join_is_repeatable_and_keeps_the_error) {
    auto pool = make_pool(2);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    ParallelTaskRunner runner(token.get());
    runner.run([]() { return Status::InternalError("boom"); });
    auto first = runner.join();
    ASSERT_FALSE(first.ok());
    // A second phase may share the same runner and token, so join() must stay usable.
    std::atomic<int> ran{0};
    runner.run([&ran]() {
        ran++;
        return Status::OK();
    });
    ASSERT_FALSE(runner.join().ok());
    ASSERT_EQ(1, ran.load());
}

// The whole point of the runner adopting the caller's trace: TRACE_COUNTER_* inside a task must land
// in the caller's trace instead of being silently dropped on a pool worker.
TEST(ParallelTaskRunnerTest, async_task_counters_reach_the_callers_trace) {
    auto pool = make_pool(4);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);

    scoped_refptr<Trace> trace(new Trace);
    {
        ADOPT_TRACE(trace.get());
        ParallelTaskRunner runner(token.get());
        for (int i = 0; i < 4; ++i) {
            runner.run([]() {
                TRACE_COUNTER_INCREMENT("runner_test_cnt", 1);
                return Status::OK();
            });
        }
        ASSERT_OK(runner.join());
    }
    // GetMetric() compares the interned name pointer-wise, so look the counter up by value instead.
    int64_t counted = 0;
    for (const auto& [name, value] : trace->metrics()->Get()) {
        if (std::string(name) == "runner_test_cnt") {
            counted = value;
        }
    }
    ASSERT_EQ(4, counted);
}

// Pool workers do not inherit the caller's remote read context either. Without it the files a task opens -- the
// source segments of a column-mode partial update publish, say -- were read with no attribution.
TEST(ParallelTaskRunnerTest, async_tasks_read_under_the_callers_remote_read_context) {
    auto pool = make_pool(4);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<int> attributed{0};
    {
        ScopedRemoteReadContext scope(RemoteReadContext::for_load(42));
        ParallelTaskRunner runner(token.get());
        for (int i = 0; i < 8; ++i) {
            runner.run([&attributed]() {
                const RemoteReadContext ctx = ScopedRemoteReadContext::or_current(RemoteReadContext{});
                if (ctx.is_set && ctx.workload == RemoteReadContext::Workload::LOAD && ctx.flow_id == 42) {
                    attributed++;
                }
                return Status::OK();
            });
        }
        ASSERT_OK(runner.join());
    }
    ASSERT_EQ(8, attributed.load());

    // A caller without a context gives its tasks none, and the pool threads that ran the tasks above are back
    // to having none either.
    std::atomic<int> unattributed{0};
    ParallelTaskRunner runner(token.get());
    for (int i = 0; i < 8; ++i) {
        runner.run([&unattributed]() {
            if (!ScopedRemoteReadContext::or_current(RemoteReadContext{}).is_set) {
                unattributed++;
            }
            return Status::OK();
        });
    }
    ASSERT_OK(runner.join());
    ASSERT_EQ(8, unattributed.load());
}

// ThreadPool::shutdown() discards the tasks still queued on a token without running them, and the
// token's wait() then returns as usual. This is what a CN does on graceful exit while publishes are
// still loading PK indexes (#84549). join() must fail instead of reporting OK for work that never ran.
TEST(ParallelTaskRunnerTest, join_fails_when_pool_shutdown_drops_queued_tasks) {
    auto pool = make_pool(1);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<bool> worker_busy{false};
    std::atomic<bool> release_worker{false};
    std::atomic<int> ran{0};
    ParallelTaskRunner runner(token.get());
    // Holds the only worker, so the tasks below stay queued.
    runner.run([&]() {
        worker_busy = true;
        while (!release_worker) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ran++;
        return Status::OK();
    });
    while (!worker_busy) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (int i = 0; i < 4; ++i) {
        runner.run([&ran]() {
            ran++;
            return Status::OK();
        });
    }

    // shutdown() waits for the running task, so it has to run on another thread.
    std::thread shutdown_thread([&pool]() { pool->shutdown(); });
    // The pool status changes in the same critical section that discards the queued tasks.
    while (pool->is_pool_status_ok()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    release_worker = true;
    shutdown_thread.join();

    // wait() only waits; the dropped tasks are still reported by the next join().
    runner.wait();
    auto st = runner.join();
    ASSERT_TRUE(st.is_aborted()) << st;
    ASSERT_NE(std::string::npos, st.to_string().find("4 parallel tasks were cancelled")) << st;
    ASSERT_EQ(1, ran.load());
    // Still failing on a second join.
    ASSERT_TRUE(runner.join().is_aborted());
}

// The race that rules out waiting on the token alone: ThreadPool::shutdown() quiesces a token whose tasks
// are only queued at once, waking its waiters, but cancels those tasks only after the pool's workers --
// here busy with another token's task -- have exited. join() must wait for the cancellations rather than
// return OK in between.
TEST(ParallelTaskRunnerTest, join_waits_for_cancellations_that_follow_the_token_going_idle) {
    auto pool = make_pool(1);
    auto busy_token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<bool> worker_busy{false};
    std::atomic<bool> release_worker{false};
    // Holds the only worker on another token, so this runner's tasks stay queued and its token has no
    // running task when the pool shuts down.
    ASSERT_OK(busy_token->submit_func([&]() {
        worker_busy = true;
        while (!release_worker) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }));
    while (!worker_busy) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::atomic<int> ran{0};
    ParallelTaskRunner runner(token.get());
    for (int i = 0; i < 3; ++i) {
        runner.run([&ran]() {
            ran++;
            return Status::OK();
        });
    }

    std::thread shutdown_thread([&pool]() { pool->shutdown(); });
    while (pool->is_pool_status_ok()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    // The token is quiesced now, but its tasks are cancelled only after the busy worker exits.
    std::atomic<bool> joined{false};
    Status st;
    std::thread join_thread([&]() {
        st = runner.join();
        joined = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    // EXPECT, not ASSERT: the threads below still have to be joined.
    EXPECT_FALSE(joined.load());
    release_worker = true;
    shutdown_thread.join();
    join_thread.join();

    ASSERT_TRUE(st.is_aborted()) << st;
    ASSERT_NE(std::string::npos, st.to_string().find("3 parallel tasks were cancelled")) << st;
    ASSERT_EQ(0, ran.load());
}

// After shutdown the token refuses new tasks, and run() executes them inline. They did run, so they
// must not count as dropped.
TEST(ParallelTaskRunnerTest, task_refused_after_pool_shutdown_runs_inline) {
    auto pool = make_pool(1);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    pool->shutdown();
    std::atomic<int> ran{0};
    ParallelTaskRunner runner(token.get());
    for (int i = 0; i < 3; ++i) {
        runner.run([&ran]() {
            ran++;
            return Status::OK();
        });
    }
    ASSERT_OK(runner.join());
    ASSERT_EQ(3, ran.load());
}

// submit_func() can throw before the token accepts the task, e.g. std::bad_alloc. That task was never
// queued, so it must not stay counted as pending: a caller that catches the exception and keeps using
// the runner would otherwise get a join() that reports a dropped task after everything it ran finished.
TEST(ParallelTaskRunnerTest, submit_exception_leaves_no_pending_task) {
    auto pool = make_pool(1);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<int> ran{0};
    auto count = [&ran]() {
        ran++;
        return Status::OK();
    };
    ParallelTaskRunner runner(token.get());
    {
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:before_push_entry",
                                              [](void*) { throw std::bad_alloc(); });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp clear_sync_point([]() {
            SyncPoint::GetInstance()->DisableProcessing();
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:before_push_entry");
        });
        ASSERT_THROW(runner.run(count), std::bad_alloc);
    }
    // The caller caught the exception and keeps using the runner.
    runner.run(count);
    ASSERT_OK(runner.join());
    ASSERT_EQ(1, ran.load());
}

TEST(ParallelTaskRunnerTest, destructor_joins_in_flight_tasks) {
    auto pool = make_pool(2);
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<int> ran{0};
    {
        ParallelTaskRunner runner(token.get());
        for (int i = 0; i < 16; ++i) {
            runner.run([&ran]() {
                ran++;
                return Status::OK();
            });
        }
        // No explicit join(); the destructor must wait, otherwise a task would write into a destroyed
        // mutex.
    }
    ASSERT_EQ(16, ran.load());
}

} // namespace starrocks::lake
