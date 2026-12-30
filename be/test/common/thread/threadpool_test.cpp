// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "common/thread/threadpool.h"

#include <bvar/bvar.h>
#include <gflags/gflags_declare.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <boost/asio/spawn.hpp>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <ostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "base/concurrency/await.h"
#include "base/concurrency/countdown_latch.h"
#include "base/concurrency/spinlock.h"
#include "base/metrics.h"
#include "base/random/random.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/time/monotime.h"
#include "base/utility/defer_op.h"
#include "base/utility/scoped_cleanup.h"
#include "common/config_thread_fwd.h"
#include "common/logging.h"
#include "common/status.h"
#include "common/system/cpu_info.h"
#include "gutil/atomicops.h"
#include "gutil/port.h"
#include "gutil/ref_counted.h"
#include "gutil/strings/substitute.h"
#include "gutil/sysinfo.h"
#include "gutil/walltime.h"

using std::atomic;
using std::shared_ptr;
using std::string;
using std::thread;

using std::vector;

using strings::Substitute;

DECLARE_int32(thread_inject_start_latency_ms);

namespace starrocks {

static const char* kDefaultPoolName = "test";

// Our bvar lacks Variable::find_exposed; describe_exposed returns the Adder value.
static int64_t threadpool_task_exception_total_value() {
    const std::string desc = bvar::Variable::describe_exposed("threadpool_task_exception_total");
    if (desc.empty()) {
        return -1;
    }
    return std::stoll(desc);
}

namespace {

// Collects what is logged while it is alive.
class CapturingLogSink final : public google::LogSink {
public:
    CapturingLogSink() { google::AddLogSink(this); }
    ~CapturingLogSink() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity, const char*, const char*, int, const google::LogMessageTime&, const char* message,
              size_t message_len) override {
        std::lock_guard lock(_mutex);
        _messages.append(message, message_len);
        _messages.push_back('\n');
    }

    std::string messages() {
        std::lock_guard lock(_mutex);
        return _messages;
    }

private:
    std::mutex _mutex;
    std::string _messages;
};

// Waits up to ten seconds for 'done' to hold, and says whether it does.
bool wait_until(const std::function<bool()>& done) {
    for (int i = 0; i < 10000; i++) {
        if (done()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return done();
}

} // namespace

class ThreadPoolTest : public ::testing::Test {
public:
    static constexpr int64_t kThreadIdleTimeoutMs = 500; // 500ms

    static void SetUpTestSuite() { CpuInfo::init(); }

    void SetUp() override { ASSERT_TRUE(ThreadPoolBuilder(kDefaultPoolName).build(&_pool).ok()); }

    Status rebuild_pool_with_builder(const ThreadPoolBuilder& builder) { return builder.build(&_pool); }

    Status rebuild_pool_with_min_max(int min_threads, int max_threads) {
        return ThreadPoolBuilder(kDefaultPoolName)
                .set_min_threads(min_threads)
                .set_max_threads(max_threads)
                .build(&_pool);
    }

protected:
    std::unique_ptr<ThreadPool> _pool;
};

TEST_F(ThreadPoolTest, TestNoTaskOpenClose) {
    ASSERT_TRUE(rebuild_pool_with_min_max(4, 4).ok());
    _pool->shutdown();
}

static void simple_task_method(int n, std::atomic<int32_t>* counter) {
    while (n--) {
        (*counter)++;
        boost::detail::yield(n);
    }
}

class SimpleTask : public Runnable {
public:
    SimpleTask(int n, std::atomic<int32_t>* counter) : _n(n), _counter(counter) {}

    void run() override { simple_task_method(_n, _counter); }

private:
    int _n;
    std::atomic<int32_t>* _counter;
};

TEST_F(ThreadPoolTest, TestSimpleTasks) {
    ASSERT_TRUE(rebuild_pool_with_min_max(4, 4).ok());

    std::atomic<int32_t> counter(0);
    std::shared_ptr<Runnable> task(new SimpleTask(15, &counter));

    ASSERT_TRUE(_pool->submit_func(std::bind(&simple_task_method, 10, &counter)).ok());
    ASSERT_TRUE(_pool->submit(task).ok());
    ASSERT_TRUE(_pool->submit_func(std::bind(&simple_task_method, 20, &counter)).ok());
    ASSERT_TRUE(_pool->submit(task).ok());
    _pool->wait();
    ASSERT_EQ(10 + 15 + 20 + 15, counter.load());
    _pool->shutdown();
}

class SlowTask : public Runnable {
public:
    explicit SlowTask(CountDownLatch* latch) : _latch(latch) {}

    void run() override { _latch->wait(); }

    static shared_ptr<Runnable> new_slow_task(CountDownLatch* latch) { return std::make_shared<SlowTask>(latch); }

private:
    CountDownLatch* _latch;
};

TEST_F(ThreadPoolTest, TestThreadPoolWithNoMinimum) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(3)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(kThreadIdleTimeoutMs)))
                        .ok());

    // There are no threads to start with.
    ASSERT_TRUE(_pool->num_threads() == 0);
    // We get up to 3 threads when submitting work.
    CountDownLatch latch(1);
    SCOPED_CLEANUP({ latch.count_down(); });
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(2, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(3, _pool->num_threads());
    // The 4th piece of work gets queued.
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(3, _pool->num_threads());
    // Finish all work
    latch.count_down();
    _pool->wait();
    ASSERT_EQ(0, _pool->_active_threads);
    _pool->shutdown();
    ASSERT_EQ(0, _pool->num_threads());
}

TEST_F(ThreadPoolTest, TestThreadPoolWithNoMaxThreads) {
    // By default a threadpool's max_threads is set to the number of CPUs, so
    // this test submits more tasks than that to ensure that the number of CPUs
    // isn't some kind of upper bound.
    const int kNumCPUs = CpuInfo::num_cores();

    // Build a threadpool with no limit on the maximum number of threads.
    ASSERT_TRUE(rebuild_pool_with_builder(
                        ThreadPoolBuilder(kDefaultPoolName).set_max_threads(std::numeric_limits<int>::max()))
                        .ok());
    CountDownLatch latch(1);
    auto cleanup_latch = MakeScopedCleanup([&]() { latch.count_down(); });

    // submit tokenless tasks. Each should create a new thread.
    for (int i = 0; i < kNumCPUs * 2; i++) {
        ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    }
    ASSERT_EQ((kNumCPUs * 2), _pool->num_threads());

    // submit tasks on two tokens. Only two threads should be created.
    std::unique_ptr<ThreadPoolToken> t1 = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    std::unique_ptr<ThreadPoolToken> t2 = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    for (int i = 0; i < kNumCPUs * 2; i++) {
        ThreadPoolToken* t = (i % 2 == 0) ? t1.get() : t2.get();
        ASSERT_TRUE(t->submit(SlowTask::new_slow_task(&latch)).ok());
    }
    ASSERT_EQ((kNumCPUs * 2) + 2, _pool->num_threads());

    // submit more tokenless tasks. Each should create a new thread.
    for (int i = 0; i < kNumCPUs; i++) {
        ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    }
    ASSERT_EQ((kNumCPUs * 3) + 2, _pool->num_threads());

    latch.count_down();
    _pool->wait();
    _pool->shutdown();
}

// Regression test for a bug where a task is submitted exactly
// as a thread is about to exit. Previously this could hang forever.
TEST_F(ThreadPoolTest, TestRace) {
    alarm(60);
    auto cleanup = MakeScopedCleanup([]() {
        alarm(0); // Disable alarm on test exit.
    });
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(1)
                                                  .set_idle_timeout(MonoDelta::FromMicroseconds(kThreadIdleTimeoutMs)))
                        .ok());

    for (int i = 0; i < 500; i++) {
        CountDownLatch l(1);
        // CountDownLatch::count_down has multiple overloaded version,
        // so an cast is needed to use std::bind
        ASSERT_TRUE(_pool->submit_func(std::bind((void (CountDownLatch::*)())(&CountDownLatch::count_down), &l)).ok());
        l.wait();
        // Sleeping a different amount in each iteration makes it more likely to hit
        // the bug.
        SleepFor(MonoDelta::FromMicroseconds(i));
    }
}

TEST_F(ThreadPoolTest, TestVariableSizeThreadPool) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(1)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(kThreadIdleTimeoutMs)))
                        .ok());

    // There is 1 thread to start with.
    ASSERT_EQ(1, _pool->num_threads());
    // We get up to 4 threads when submitting work.
    CountDownLatch latch(1);
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(1, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(2, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(3, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    // The 5th piece of work gets queued.
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    // Finish all work
    latch.count_down();
    _pool->wait();
    ASSERT_EQ(0, _pool->_active_threads);
    _pool->shutdown();
    ASSERT_EQ(0, _pool->num_threads());
}

TEST_F(ThreadPoolTest, TestIncMaxThreadPool) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(1)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(kThreadIdleTimeoutMs)))
                        .ok());

    // There is 1 thread to start with.
    ASSERT_EQ(1, _pool->num_threads());
    // We get up to 4 threads when submitting work.
    CountDownLatch latch(1);
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(1, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(2, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(3, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    // The 5th piece of work gets queued.
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    // Finish all work
    latch.count_down();
    _pool->wait();
    ASSERT_EQ(0, _pool->_active_threads);
    // inc max threads to 6
    _pool->update_max_threads(6);
    CountDownLatch latch2(1);
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(4, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(5, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(6, _pool->num_threads());
    // The 7th piece of work gets queued.
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(6, _pool->num_threads());
    // Finish all work
    latch2.count_down();
    _pool->wait();
    ASSERT_EQ(0, _pool->_active_threads);

    _pool->shutdown();
    ASSERT_EQ(0, _pool->num_threads());
}

TEST_F(ThreadPoolTest, TestIncMinThreadPool) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(kThreadIdleTimeoutMs)))
                        .ok());
    // There is 0 thread to start with.
    ASSERT_EQ(0, _pool->num_threads());

    CountDownLatch latch(1);
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(1, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(2, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(3, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_EQ(4, _pool->num_threads());

    // Finish all work
    latch.count_down();
    _pool->wait();
    ASSERT_EQ(0, _pool->_active_threads);
    // Allow one idle interval, then stop waiting once no running or starting workers remain.
    // On timeout the original assertion still checks the pool, even if this thread was descheduled.
    const auto idle = std::chrono::steady_clock::now() + std::chrono::milliseconds(kThreadIdleTimeoutMs);
    Awaitility().timeout(3 * 1000 * 1000).until([&] {
        if (std::chrono::steady_clock::now() < idle) {
            return false;
        }
        std::unique_lock lock(_pool->_lock, std::try_to_lock);
        return lock.owns_lock() && _pool->_num_threads == 0 && _pool->_num_threads_pending_start == 0;
    });
    ASSERT_EQ(0, _pool->num_threads());

    // inc min threads to 2
    Status s = _pool->update_min_threads(2);
    ASSERT_TRUE(s.ok());
    CountDownLatch latch2(1);
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(1, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(2, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(3, _pool->num_threads());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch2)).ok());
    ASSERT_EQ(4, _pool->num_threads());

    // Finish all work
    latch2.count_down();
    _pool->wait();
    ASSERT_EQ(0, _pool->_active_threads);
    // Keep the full observation window: the count could pass through two on its way to zero.
    sleep(3);
    ASSERT_EQ(2, _pool->num_threads());
}

TEST_F(ThreadPoolTest, TestMaxQueueSize) {
    ASSERT_TRUE(rebuild_pool_with_builder(
                        ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(1).set_max_queue_size(1))
                        .ok());

    CountDownLatch latch(1);
    // We will be able to submit two tasks: one for max_threads == 1 and one for
    // max_queue_size == 1.
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    Status s = _pool->submit(SlowTask::new_slow_task(&latch));
    CHECK(s.is_service_unavailable()) << "Expected failure due to queue blowout:" << s.to_string();
    latch.count_down();
    _pool->wait();
    _pool->shutdown();
}

// Test that when we specify a zero-sized queue, the maximum number of threads
// running is used for enforcement.
TEST_F(ThreadPoolTest, TestZeroQueueSize) {
    const int kMaxThreads = 4;
    ASSERT_TRUE(rebuild_pool_with_builder(
                        ThreadPoolBuilder(kDefaultPoolName).set_max_queue_size(0).set_max_threads(kMaxThreads))
                        .ok());

    CountDownLatch latch(1);
    for (int i = 0; i < kMaxThreads; i++) {
        ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&latch)).ok());
    }
    Status s = _pool->submit(SlowTask::new_slow_task(&latch));
    ASSERT_TRUE(s.is_service_unavailable()) << s.to_string();
    latch.count_down();
    _pool->wait();
    _pool->shutdown();
}

// Test that a thread pool will crash if asked to run its own blocking
// functions in a pool thread.
//
// In a multi-threaded application, TSAN is unsafe to use following a fork().
// After a fork(), TSAN will:
// 1. Disable verification, expecting an exec() soon anyway, and
// 2. Die on future thread creation.
// For some reason, this test triggers behavior #2. We could disable it with
// the TSAN option die_after_fork=0, but this can (supposedly) lead to
// deadlocks, so we'll disable the entire test instead.
#ifndef THREAD_SANITIZER
TEST_F(ThreadPoolTest, TestDeadlocks) {
    const char* death_msg = "called pool function that would result in deadlock";
    ASSERT_DEATH(
            {
                ASSERT_TRUE(rebuild_pool_with_min_max(1, 1).ok());
                ASSERT_TRUE(_pool->submit_func(std::bind((&ThreadPool::shutdown), _pool.get())).ok());
                _pool->wait();
            },
            death_msg);

    ASSERT_DEATH(
            {
                ASSERT_TRUE(rebuild_pool_with_min_max(1, 1).ok());
                ASSERT_TRUE(_pool->submit_func(std::bind(&ThreadPool::wait, _pool.get())).ok());
                _pool->wait();
            },
            death_msg);
}
#endif

class SlowDestructorRunnable : public Runnable {
public:
    void run() override {}

    ~SlowDestructorRunnable() override { SleepFor(MonoDelta::FromMilliseconds(100)); }
};

// Test that if a tasks's destructor is slow, it doesn't cause serialization of the tasks
// in the queue.
TEST_F(ThreadPoolTest, TestSlowDestructor) {
    ASSERT_TRUE(rebuild_pool_with_min_max(1, 20).ok());
    MonoTime start = MonoTime::Now();
    for (int i = 0; i < 100; i++) {
        shared_ptr<Runnable> task(new SlowDestructorRunnable());
        ASSERT_TRUE(_pool->submit(std::move(task)).ok());
    }
    _pool->wait();
    ASSERT_LT((MonoTime::Now() - start).ToSeconds(), 5);
}

// For test cases that should run with both kinds of tokens.
class ThreadPoolTestTokenTypes : public ThreadPoolTest,
                                 public testing::WithParamInterface<ThreadPool::ExecutionMode> {};

INSTANTIATE_TEST_CASE_P(Tokens, ThreadPoolTestTokenTypes,
                        ::testing::Values(ThreadPool::ExecutionMode::SERIAL, ThreadPool::ExecutionMode::CONCURRENT));

TEST_P(ThreadPoolTestTokenTypes, TestTokenSubmitAndWait) {
    std::unique_ptr<ThreadPoolToken> t = _pool->new_token(GetParam());
    int i = 0;
    Status status = t->submit_func([&]() {
        SleepFor(MonoDelta::FromMilliseconds(1));
        i++;
    });
    ASSERT_TRUE(status.ok());
    t->wait();
    ASSERT_EQ(1, i);
}

TEST_F(ThreadPoolTest, TestTokenSubmitsProcessedSerially) {
    std::unique_ptr<ThreadPoolToken> t = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    auto seed = static_cast<int32_t>(GetCurrentTimeMicros());
    srand(seed);
    Random r(seed);
    string result;
    for (char c = 'a'; c < 'f'; c++) {
        // Sleep a little first so that there's a higher chance of out-of-order
        // appends if the submissions did execute in parallel.
        int sleep_ms = r.Next() % 5;
        Status status = t->submit_func([&result, c, sleep_ms]() {
            SleepFor(MonoDelta::FromMilliseconds(sleep_ms));
            result += c;
        });
        ASSERT_TRUE(status.ok());
    }
    t->wait();
    ASSERT_EQ("abcde", result);
}

TEST_P(ThreadPoolTestTokenTypes, TestTokenSubmitsProcessedConcurrently) {
    const int kNumTokens = 5;
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_max_threads(kNumTokens)).ok());
    std::vector<std::unique_ptr<ThreadPoolToken>> tokens;

    // A violation to the tested invariant would yield a deadlock, so let's set
    // up an alarm to bail us out.
    alarm(60);
    SCOPED_CLEANUP({
        alarm(0); // Disable alarm on test exit.
    });
    std::shared_ptr<CountDownLatch> b = std::make_shared<CountDownLatch>(kNumTokens + 1);
    for (int i = 0; i < kNumTokens; i++) {
        tokens.emplace_back(_pool->new_token(GetParam()));
        ASSERT_TRUE(tokens.back()
                            ->submit_func([b]() {
                                b->count_down();
                                b->wait();
                            })
                            .ok());
    }

    // This will deadlock if the above tasks weren't all running concurrently.
    b->count_down();
    b->wait();
}

TEST_F(ThreadPoolTest, TestTokenSubmitsNonSequential) {
    const int kNumSubmissions = 5;
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_max_threads(kNumSubmissions)).ok());

    // A violation to the tested invariant would yield a deadlock, so let's set
    // up an alarm to bail us out.
    alarm(60);
    SCOPED_CLEANUP({
        alarm(0); // Disable alarm on test exit.
    });
    shared_ptr<CountDownLatch> b = std::make_shared<CountDownLatch>(kNumSubmissions + 1);
    std::unique_ptr<ThreadPoolToken> t = _pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    for (int i = 0; i < kNumSubmissions; i++) {
        ASSERT_TRUE(t->submit_func([b]() {
                         b->count_down();
                         b->wait();
                     }).ok());
    }

    // This will deadlock if the above tasks weren't all running concurrently.
    b->count_down();
    b->wait();
}

TEST_P(ThreadPoolTestTokenTypes, TestTokenShutdown) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_max_threads(4)).ok());

    std::unique_ptr<ThreadPoolToken> t1(_pool->new_token(GetParam()));
    std::unique_ptr<ThreadPoolToken> t2(_pool->new_token(GetParam()));
    CountDownLatch l1(1);
    CountDownLatch l2(1);

    // A violation to the tested invariant would yield a deadlock, so let's set
    // up an alarm to bail us out.
    alarm(60);
    SCOPED_CLEANUP({
        alarm(0); // Disable alarm on test exit.
    });

    for (int i = 0; i < 3; i++) {
        ASSERT_TRUE(t1->submit_func([&]() { l1.wait(); }).ok());
    }
    for (int i = 0; i < 3; i++) {
        ASSERT_TRUE(t2->submit_func([&]() { l2.wait(); }).ok());
    }

    // Unblock all of t1's tasks, but not t2's tasks.
    l1.count_down();

    // If this also waited for t2's tasks, it would deadlock.
    t1->shutdown();

    // We can no longer submit to t1 but we can still submit to t2.
    ASSERT_TRUE(t1->submit_func([]() {}).is_service_unavailable());
    ASSERT_TRUE(t2->submit_func([]() {}).ok());

    // Unblock t2's tasks.
    l2.count_down();
    t2->shutdown();
}

TEST_P(ThreadPoolTestTokenTypes, TestTokenWaitForAll) {
    const int kNumTokens = 3;
    const int kNumSubmissions = 20;
    auto seed = static_cast<int32_t>(GetCurrentTimeMicros());
    srand(seed);
    Random r(seed);
    std::vector<std::unique_ptr<ThreadPoolToken>> tokens;
    for (int i = 0; i < kNumTokens; i++) {
        tokens.emplace_back(_pool->new_token(GetParam()));
    }

    atomic<int32_t> v(0);
    for (int i = 0; i < kNumSubmissions; i++) {
        // Sleep a little first to raise the likelihood of the test thread
        // reaching wait() before the submissions finish.
        int sleep_ms = r.Next() % 5;

        auto task = [&v, sleep_ms]() {
            SleepFor(MonoDelta::FromMilliseconds(sleep_ms));
            v++;
        };

        // Half of the submissions will be token-less, and half will use a token.
        if (i % 2 == 0) {
            ASSERT_TRUE(_pool->submit_func(task).ok());
        } else {
            int token_idx = r.Next() % tokens.size();
            ASSERT_TRUE(tokens[token_idx]->submit_func(task).ok());
        }
    }
    _pool->wait();
    ASSERT_EQ(kNumSubmissions, v);
}

TEST_F(ThreadPoolTest, TestFuzz) {
    const int kNumOperations = 1000;
    auto seed = static_cast<int32_t>(GetCurrentTimeMicros());
    srand(seed);
    Random r(seed);
    std::vector<std::unique_ptr<ThreadPoolToken>> tokens;

    for (int i = 0; i < kNumOperations; i++) {
        // Operation distribution:
        //
        // - submit without a token: 40%
        // - submit with a randomly selected token: 35%
        // - Allocate a new token: 10%
        // - Wait on a randomly selected token: 7%
        // - shutdown a randomly selected token: 4%
        // - Deallocate a randomly selected token: 2%
        // - Wait for all submissions: 2%
        int op = r.Next() % 100;
        if (op < 40) {
            // submit without a token.
            int sleep_ms = r.Next() % 5;
            ASSERT_TRUE(_pool->submit_func([sleep_ms]() {
                                 // Sleep a little first to increase task overlap.
                                 SleepFor(MonoDelta::FromMilliseconds(sleep_ms));
                             }).ok());
        } else if (op < 75) {
            // submit with a randomly selected token.
            if (tokens.empty()) {
                continue;
            }
            int sleep_ms = r.Next() % 5;
            int token_idx = r.Next() % tokens.size();
            Status s = tokens[token_idx]->submit_func([sleep_ms]() {
                // Sleep a little first to increase task overlap.
                SleepFor(MonoDelta::FromMilliseconds(sleep_ms));
            });
            ASSERT_TRUE(s.ok() || s.is_service_unavailable());
        } else if (op < 85) {
            // Allocate a token with a randomly selected policy.
            ThreadPool::ExecutionMode mode =
                    r.Next() % 2 ? ThreadPool::ExecutionMode::SERIAL : ThreadPool::ExecutionMode::CONCURRENT;
            tokens.emplace_back(_pool->new_token(mode));
        } else if (op < 92) {
            // Wait on a randomly selected token.
            if (tokens.empty()) {
                continue;
            }
            int token_idx = r.Next() % tokens.size();
            tokens[token_idx]->wait();
        } else if (op < 96) {
            // shutdown a randomly selected token.
            if (tokens.empty()) {
                continue;
            }
            int token_idx = r.Next() % tokens.size();
            tokens[token_idx]->shutdown();
        } else if (op < 98) {
            // Deallocate a randomly selected token.
            if (tokens.empty()) {
                continue;
            }
            auto it = tokens.begin();
            int token_idx = r.Next() % tokens.size();
            std::advance(it, token_idx);
            tokens.erase(it);
        } else {
            // Wait on everything.
            ASSERT_LT(op, 100);
            ASSERT_GE(op, 98);
            _pool->wait();
        }
    }

    // Some test runs will shut down the pool before the tokens, and some won't.
    // Either way should be safe.
    if (r.Next() % 2 == 0) {
        _pool->shutdown();
    }
}

TEST_P(ThreadPoolTestTokenTypes, TestTokenSubmissionsAdhereToMaxQueueSize) {
    ASSERT_TRUE(rebuild_pool_with_builder(
                        ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(1).set_max_queue_size(1))
                        .ok());

    CountDownLatch latch(1);
    std::unique_ptr<ThreadPoolToken> t = _pool->new_token(GetParam());
    SCOPED_CLEANUP({ latch.count_down(); });
    // We will be able to submit two tasks: one for max_threads == 1 and one for
    // max_queue_size == 1.
    ASSERT_TRUE(t->submit(SlowTask::new_slow_task(&latch)).ok());
    ASSERT_TRUE(t->submit(SlowTask::new_slow_task(&latch)).ok());
    Status s = t->submit(SlowTask::new_slow_task(&latch));
    ASSERT_TRUE(s.is_service_unavailable());
}

TEST_F(ThreadPoolTest, TestTokenConcurrency) {
    const int kNumTokens = 20;
    const int kTestRuntimeSecs = 1;
    const int kCycleThreads = 2;
    const int kShutdownThreads = 2;
    const int kWaitThreads = 2;
    const int kSubmitThreads = 8;

    std::vector<shared_ptr<ThreadPoolToken>> tokens;
    auto seed = static_cast<int32_t>(GetCurrentTimeMicros());
    srand(seed);
    Random rng(seed);

    // Protects 'tokens' and 'rng'.
    SpinLock lock;

    // Fetch a token from 'tokens' at random.
    auto GetRandomToken = [&]() -> shared_ptr<ThreadPoolToken> {
        std::lock_guard<SpinLock> l(lock);
        int idx = rng.Uniform(kNumTokens);
        return tokens[idx];
    };

    // Preallocate all of the tokens.
    for (int i = 0; i < kNumTokens; i++) {
        ThreadPool::ExecutionMode mode;
        {
            std::lock_guard<SpinLock> l(lock);
            mode = rng.Next() % 2 ? ThreadPool::ExecutionMode::SERIAL : ThreadPool::ExecutionMode::CONCURRENT;
        }
        tokens.emplace_back(_pool->new_token(mode).release());
    }

    atomic<int64_t> total_num_tokens_cycled(0);
    atomic<int64_t> total_num_tokens_shutdown(0);
    atomic<int64_t> total_num_tokens_waited(0);
    atomic<int64_t> total_num_tokens_submitted(0);

    CountDownLatch latch(1);
    std::vector<thread> threads;

    for (int i = 0; i < kCycleThreads; i++) {
        // Pick a token at random and replace it.
        //
        // The replaced token is only destroyed when the last ref is dropped,
        // possibly by another thread.
        threads.emplace_back([&]() {
            int num_tokens_cycled = 0;
            while (latch.count()) {
                {
                    std::lock_guard<SpinLock> l(lock);
                    int idx = rng.Uniform(kNumTokens);
                    ThreadPool::ExecutionMode mode =
                            rng.Next() % 2 ? ThreadPool::ExecutionMode::SERIAL : ThreadPool::ExecutionMode::CONCURRENT;
                    tokens[idx] = shared_ptr<ThreadPoolToken>(_pool->new_token(mode).release());
                }
                num_tokens_cycled++;

                // Sleep a bit, otherwise this thread outpaces the other threads and
                // nothing interesting happens to most tokens.
                SleepFor(MonoDelta::FromMicroseconds(10));
            }
            total_num_tokens_cycled += num_tokens_cycled;
        });
    }

    for (int i = 0; i < kShutdownThreads; i++) {
        // Pick a token at random and shut it down. Submitting a task to a shut
        // down token will return a ServiceUnavailable error.
        threads.emplace_back([&]() {
            int num_tokens_shutdown = 0;
            while (latch.count()) {
                GetRandomToken()->shutdown();
                num_tokens_shutdown++;
            }
            total_num_tokens_shutdown += num_tokens_shutdown;
        });
    }

    for (int i = 0; i < kWaitThreads; i++) {
        // Pick a token at random and wait for any outstanding tasks.
        threads.emplace_back([&]() {
            int num_tokens_waited = 0;
            while (latch.count()) {
                GetRandomToken()->wait();
                num_tokens_waited++;
            }
            total_num_tokens_waited += num_tokens_waited;
        });
    }

    for (int i = 0; i < kSubmitThreads; i++) {
        // Pick a token at random and submit a task to it.
        threads.emplace_back([&]() {
            int num_tokens_submitted = 0;
            int32_t seed = static_cast<int32_t>(GetCurrentTimeMicros());
            srand(seed);
            Random rng(seed);
            while (latch.count()) {
                int sleep_ms = rng.Next() % 5;
                Status s = GetRandomToken()->submit_func([sleep_ms]() {
                    // Sleep a little first so that tasks are running during other events.
                    SleepFor(MonoDelta::FromMilliseconds(sleep_ms));
                });
                CHECK(s.ok() || s.is_service_unavailable());
                num_tokens_submitted++;
            }
            total_num_tokens_submitted += num_tokens_submitted;
        });
    }

    SleepFor(MonoDelta::FromSeconds(kTestRuntimeSecs));
    latch.count_down();
    for (auto& t : threads) {
        t.join();
    }

    LOG(INFO) << strings::Substitute("Tokens cycled ($0 threads): $1", kCycleThreads, total_num_tokens_cycled.load());
    LOG(INFO) << strings::Substitute("Tokens shutdown ($0 threads): $1", kShutdownThreads,
                                     total_num_tokens_shutdown.load());
    LOG(INFO) << strings::Substitute("Tokens waited ($0 threads): $1", kWaitThreads, total_num_tokens_waited.load());
    LOG(INFO) << strings::Substitute("Tokens submitted ($0 threads): $1", kSubmitThreads,
                                     total_num_tokens_submitted.load());
}

TEST_F(ThreadPoolTest, TestCancellableRunnable) {
    int run_count = 0;
    int cancel_count = 0;

    auto run1 = std::make_shared<CancellableRunnable>([&] { ++run_count; }, [&] { ++cancel_count; });
    run1->cancel();
    // run1 doesn't run it call cancel
    EXPECT_EQ(0, run_count);
    EXPECT_EQ(1, cancel_count);
}

TEST_F(ThreadPoolTest, ConcurrencyLimitedThreadPoolTokenTest) {
    // set init capacity to 0, so it will never succeed
    auto thread_token = std::make_unique<ConcurrencyLimitedThreadPoolToken>(_pool.get(), 0);

    int run_count = 0;
    int cancel_count = 0;
    auto task = std::make_shared<CancellableRunnable>([&] { ++run_count; }, [&] { ++cancel_count; });

    auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(400);
    auto st = thread_token->submit(std::move(task), deadline);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.is_time_out());
    // task destroyed without run
    EXPECT_EQ(0, run_count);
    // without cancelled because this task was rejected by submitting failure
    EXPECT_EQ(0, cancel_count);

    // submit_func, fails the same way
    deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(400);
    auto st2 = thread_token->submit_func([&] { ++run_count; }, deadline);
    EXPECT_FALSE(st2.ok());
    EXPECT_TRUE(st2.is_time_out());
    EXPECT_EQ(0, run_count);
}

TEST_F(ThreadPoolTest, ThreadPoolShutdownWithTaskAbandoned) {
    // Create tasks into two groups, one is associated with latchA,
    // the other is associated with latchB.
    // submit all of them into the pool with only single thread
    rebuild_pool_with_min_max(1, 1);
    CountDownLatch latchA(1), latchB(1);
    int run_count = 0;
    int run_count_A = 0;
    int run_count_B = 0;
    int cancel_count = 0;
    int cancel_count_A = 0;
    int cancel_count_B = 0;

    int task_num = 10;
    // group-A
    for (int i = 0; i < task_num; ++i) {
        auto st = _pool->submit(std::make_shared<CancellableRunnable>(
                [&] {
                    latchA.wait();
                    ++run_count;
                    ++run_count_A;
                },
                [&] {
                    ++cancel_count;
                    ++cancel_count_A;
                }));
        EXPECT_TRUE(st.ok());
    }

    // group-B
    for (int i = 0; i < task_num; ++i) {
        auto st = _pool->submit(std::make_shared<CancellableRunnable>(
                [&] {
                    latchB.wait();
                    ++run_count;
                    ++run_count_B;
                },
                [&] {
                    ++cancel_count;
                    ++cancel_count_B;
                }));
        EXPECT_TRUE(st.ok());
    }
    // suppose some of or all of the tasks in groupA can be executed
    latchA.count_down();
    EXPECT_TRUE(_pool->is_pool_status_ok());

    // start a thread to stop the pool asynchronously
    std::thread stop_async([&] { _pool->shutdown(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // wait until the pool enters shutdown status
    Awaitility().timeout(1000 * 1000).until([&] { return !_pool->is_pool_status_ok(); });
    ASSERT_FALSE(_pool->is_pool_status_ok());
    latchB.count_down();
    stop_async.join();

    auto done_tasks = _pool->total_executed_tasks();
    // 0 <= run_count_A <= task_num
    if (done_tasks <= task_num) {
        EXPECT_EQ(done_tasks, run_count_A);
    } else {
        EXPECT_EQ(task_num, run_count_A);
    }

    // 0 <= run_count_B <= 1, at most one task get chance to execute
    EXPECT_LE(0, run_count_B);
    EXPECT_GE(1, run_count_B);

    // done_tasks = run_count_A + run_count_B
    EXPECT_EQ(done_tasks, run_count_A + run_count_B);

    // done_tasks = run_count
    EXPECT_EQ(done_tasks, run_count);

    // cancel_count_A == task_num - run_count_A
    EXPECT_EQ(cancel_count_A, task_num - run_count_A);
    // cancel_count_B == task_num - run_count_B
    EXPECT_EQ(cancel_count_B, task_num - run_count_B);
    // cancel_count + run_count == task * 2
    EXPECT_EQ(cancel_count + run_count, task_num * 2);
}

// ThreadPool::shutdown() discards the tasks still queued on a token and quiesces the token at once, waking its
// waiters, but cancels those tasks only after the pool's workers have exited. wait() must already report them then:
// a waiter that saw OK in between would use results that were never computed (#84549).
TEST_F(ThreadPoolTest, TokenWaitReportsTasksDroppedByPoolShutdown) {
    ASSERT_TRUE(rebuild_pool_with_min_max(1, 1).ok());
    auto busy_token = _pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    auto token = _pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    CountDownLatch started(1), release(1);
    // Holds the only worker on another token: the tasks below stay queued, and the token under test has no running
    // task, so the shutdown quiesces it at once and then waits for this worker before it cancels anything.
    ASSERT_TRUE(busy_token
                        ->submit_func([&] {
                            started.count_down();
                            release.wait();
                        })
                        .ok());
    started.wait();
    std::atomic<int> ran{0};
    std::atomic<int> cancelled{0};
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(token->submit(std::make_shared<CancellableRunnable>([&] { ++ran; }, [&] { ++cancelled; })).ok());
    }

    std::thread stop_async([&] { _pool->shutdown(); });
    // The pool status changes in the same critical section that discards the queued tasks.
    Awaitility().timeout(10 * 1000 * 1000).until([&] { return !_pool->is_pool_status_ok(); });
    // The shutdown is still waiting for the busy worker, so nothing has been cancelled yet.
    auto st = token->wait();
    auto timed = token->wait_for(MonoDelta::FromSeconds(10));
    // EXPECT, not ASSERT: the shutdown thread still has to be released and joined.
    EXPECT_EQ(0, cancelled.load());
    release.count_down();
    stop_async.join();

    ASSERT_TRUE(st.is_aborted()) << st;
    ASSERT_NE(std::string::npos, st.to_string().find("4 queued tasks were dropped")) << st;
    ASSERT_TRUE(timed.idle);
    ASSERT_TRUE(timed.status.is_aborted()) << timed.status;
    ASSERT_EQ(0, ran.load());
    ASSERT_EQ(4, cancelled.load());
    // The token stays drained, and every later wait says so.
    ASSERT_TRUE(token->wait().is_aborted());
}

// ThreadPoolToken::shutdown() likewise quiesces the token before it cancels the tasks it discarded. The cancellation
// is held open here, and wait() must already fail while it is.
TEST_F(ThreadPoolTest, TokenWaitReportsTasksDroppedByTokenShutdown) {
    ASSERT_TRUE(rebuild_pool_with_min_max(1, 1).ok());
    auto busy_token = _pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    auto token = _pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    std::atomic<int> ran{0};
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(token->submit_func([&] { ++ran; }).ok());
    }
    // Nothing dropped.
    ASSERT_OK(token->wait());
    ASSERT_EQ(3, ran.load());

    CountDownLatch started(1), release(1);
    // Holds the only worker on another token, so the task below stays queued on the token under test.
    ASSERT_TRUE(busy_token
                        ->submit_func([&] {
                            started.count_down();
                            release.wait();
                        })
                        .ok());
    started.wait();
    CountDownLatch cancel_entered(1), cancel_release(1);
    ASSERT_TRUE(token->submit(std::make_shared<CancellableRunnable>([&] { ++ran; },
                                                                    [&] {
                                                                        cancel_entered.count_down();
                                                                        cancel_release.wait();
                                                                    }))
                        .ok());

    std::thread stop_async([&] { token->shutdown(); });
    // shutdown() has quiesced the token and released the pool lock, and is now inside the dropped task's cancel().
    cancel_entered.wait();
    auto st = token->wait();
    cancel_release.count_down();
    stop_async.join();
    release.count_down();

    ASSERT_TRUE(st.is_aborted()) << st;
    ASSERT_NE(std::string::npos, st.to_string().find("1 queued tasks were dropped")) << st;
    ASSERT_EQ(3, ran.load());
}

// wait_for() reports the token idle once every task finished, and reports dropped tasks only once it is idle: a
// running task may still use what the caller would release on an error.
TEST_F(ThreadPoolTest, TokenWaitForReportsDroppedTasksOnlyOnceIdle) {
    ASSERT_TRUE(rebuild_pool_with_min_max(1, 1).ok());
    auto token = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    CountDownLatch started(1), release(1);
    ASSERT_OK(token->submit_func([&] {
        started.count_down();
        release.wait();
    }));
    started.wait();
    auto timed = token->wait_for(MonoDelta::FromMilliseconds(10));
    ASSERT_FALSE(timed.idle);
    ASSERT_OK(timed.status);
    release.count_down();
    timed = token->wait_for(MonoDelta::FromSeconds(10));
    ASSERT_TRUE(timed.idle);
    ASSERT_OK(timed.status);

    // A task queued behind a running one on a SERIAL token is dropped by the token's shutdown while the running one
    // keeps the token QUIESCING; wait_for() must time out rather than report the drop until it finishes.
    CountDownLatch started2(1), release2(1);
    ASSERT_OK(token->submit_func([&] {
        started2.count_down();
        release2.wait();
    }));
    started2.wait();
    ASSERT_OK(token->submit_func([] {}));
    std::thread stop_async([&] { token->shutdown(); });
    // The queued task leaves the pool's count in the same critical section that drops it.
    Awaitility().timeout(10 * 1000 * 1000).until([&] { return _pool->num_queued_tasks() == 0; });
    timed = token->wait_for(MonoDelta::FromMilliseconds(10));
    // EXPECT, not ASSERT: the running task still has to be released and the shutdown thread joined.
    EXPECT_FALSE(timed.idle);
    EXPECT_TRUE(timed.status.ok()) << timed.status;
    release2.count_down();
    stop_async.join();
    timed = token->wait_for(MonoDelta::FromSeconds(10));
    ASSERT_TRUE(timed.idle);
    ASSERT_TRUE(timed.status.is_aborted()) << timed.status;
    ASSERT_NE(std::string::npos, timed.status.to_string().find("1 queued tasks were dropped")) << timed.status;
}

/*
TEST_F(ThreadPoolTest, TestLIFOThreadWakeUps) {
    const int kNumThreads = 10;

    // Test with a pool that allows for kNumThreads concurrent threads.
    ASSERT_OK(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                .set_max_threads(kNumThreads)).ok());

    // Submit kNumThreads slow tasks and unblock them, in order to produce
    // kNumThreads worker threads.
    CountDownLatch latch(1);
    SCOPED_CLEANUP({
            latch.CountDown();
    });
    for (int i = 0; i < kNumThreads; i++) {
        ASSERT_OK(pool_->submit(SlowTask::new_slow_task(&latch)).ok());
    }
    ASSERT_EQ(kNumThreads, _pool->num_threads());
    latch.count_down();
    pool_->wait();

    // The kNumThreads threads are idle and waiting for the idle timeout.

    // Submit a slow trickle of lightning fast tasks.
    //
    // If the threads are woken up in FIFO order, this trickle is enough to
    // prevent all of them from idling and the AssertEventually will time out.
    //
    // If LIFO order is used, the same thread will be reused for each task and
    // the other threads will eventually time out.
    AssertEventually([&]() {
            ASSERT_OK(_pool->submit_func([](){}).ok());
            SleepFor(MonoDelta::FromMilliseconds(10));
            ASSERT_EQ(1, _pool->num_threads());
            }, MonoDelta::FromSeconds(10), AssertBackoff::NONE);
    NO_PENDING_FATALS();
}
*/

// Regression test for a use-after-free bug in do_submit().
//
// When the pool has min_threads=0 and all threads have exited, a new submit
// must create a thread. The old code enqueued the task first, then attempted
// thread creation. If creation failed (e.g. EAGAIN), it returned an error
// WITHOUT removing the task from the queue. The caller, seeing the error,
// would perform its own cleanup (e.g. counting down a latch). A later
// successful submit could then create a thread that picks up the orphaned
// task, executing it against already-destroyed state (use-after-free).
//
// The fix creates the thread BEFORE enqueuing the task when the pool has
// zero threads. If thread creation fails, the task is never enqueued.
TEST_F(ThreadPoolTest, TestSubmitFailsCleanlyWhenNoThreadsExist) {
    // Pool with min_threads=0 so all threads can idle-exit.
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(1)))
                        .ok());

    // Wait for threads to exit (min_threads=0, short idle timeout).
    ASSERT_EQ(0, _pool->num_threads());

    // Inject create_thread failure to simulate EAGAIN (resource exhaustion).
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [](void* arg) {
        auto* status = static_cast<Status*>(arg);
        *status = Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
    });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    std::atomic<int> run_count{0};
    Status s = _pool->submit_func([&]() { run_count++; });
    // Submit should fail because thread creation failed.
    ASSERT_FALSE(s.ok());
    // The task must NOT have been enqueued.
    ASSERT_EQ(0, _pool->_total_queued_tasks);
    ASSERT_EQ(0, run_count);

    // Now disable the failure injection and verify normal operation resumes.
    SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
    SyncPoint::GetInstance()->DisableProcessing();

    CountDownLatch latch(1);
    s = _pool->submit_func([&]() {
        run_count++;
        latch.count_down();
    });
    ASSERT_TRUE(s.ok());
    latch.wait();
    ASSERT_EQ(1, run_count);
    _pool->wait();
    _pool->shutdown();
}

// Verify that when thread creation fails but other threads exist in the pool,
// the task is still enqueued and eventually processed (no error returned).
TEST_F(ThreadPoolTest, TestSubmitSucceedsWhenThreadCreationFailsButThreadsExist) {
    // Pool with min_threads=1 so at least one thread always exists.
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(1)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(kThreadIdleTimeoutMs)))
                        .ok());
    ASSERT_EQ(1, _pool->num_threads());

    // Block the existing thread so a new submit requires a new thread.
    CountDownLatch block_latch(1);
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&block_latch)).ok());

    // Now inject create_thread failure.
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [](void* arg) {
        auto* status = static_cast<Status*>(arg);
        *status = Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
    });
    SyncPoint::GetInstance()->EnableProcessing();

    // Submit should succeed because existing thread can process the task.
    std::atomic<int> run_count{0};
    Status s = _pool->submit_func([&]() { run_count++; });
    ASSERT_TRUE(s.ok());

    // Disable failure injection and unblock.
    SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
    SyncPoint::GetInstance()->DisableProcessing();
    block_latch.count_down();

    _pool->wait();
    ASSERT_EQ(1, run_count);
    _pool->shutdown();
}

// Verify the original crash scenario: a stack-allocated latch captured by
// reference in a task. If the task were orphaned in the queue after a failed
// submit, a later thread would execute it and count_down a destroyed latch.
// With the fix, the task is never enqueued, so the latch is safe.
TEST_F(ThreadPoolTest, TestSubmitFailureDoesNotCauseUseAfterFree) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(1)))
                        .ok());
    ASSERT_EQ(0, _pool->num_threads());

    // First call: fail. Subsequent calls: succeed.
    std::atomic<int> create_call_count{0};
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [&](void* arg) {
        if (create_call_count.fetch_add(1) == 0) {
            auto* status = static_cast<Status*>(arg);
            *status = Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Simulate the crash scenario: stack-allocated latch, task captured by ref.
    {
        const int kNumTasks = 5;
        CountDownLatch latch(kNumTasks);
        int submit_failures = 0;

        for (int i = 0; i < kNumTasks; i++) {
            Status s = _pool->submit_func([&latch]() { latch.count_down(); });
            if (!s.ok()) {
                // Caller counts down on failure (like the original bug scenario).
                latch.count_down();
                submit_failures++;
            }
        }
        // First submit should fail (injected), rest should succeed.
        ASSERT_EQ(1, submit_failures);
        // Wait for all count_downs (from both successful tasks and caller cleanup).
        latch.wait();
    }
    // If the orphaned task bug existed, this point would crash (use-after-free
    // on the destroyed latch). With the fix, we reach here safely.

    _pool->wait();
    _pool->shutdown();
}

// With enable_threadpool_catch_task_exception turned on, a task that throws must not take
// the worker thread down: the pool keeps draining its queue and later tasks still run.
//
// The default (false) path cannot be covered here: without an enclosing catch clause the
// exception finds no handler and terminates the whole test process at the throw point.
// Verifying it would need a death test, which is unreliable in a process that already owns
// pool threads, so the off path is left to the compile-time structure and to review.
TEST_F(ThreadPoolTest, TestTaskExceptionIsSwallowedWhenEnabled) {
    const bool saved = config::enable_threadpool_catch_task_exception;
    config::enable_threadpool_catch_task_exception = true;
    SCOPED_CLEANUP({ config::enable_threadpool_catch_task_exception = saved; });

    ASSERT_TRUE(
            rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(1)).ok());

    std::atomic<int> ran_after_throw{0};

    const int64_t before = threadpool_task_exception_total_value();
    ASSERT_GE(before, 0);

    // Serialized on a single worker thread, so the throwing task is guaranteed to run first.
    ASSERT_TRUE(_pool->submit_func([]() { throw std::runtime_error("injected in threadpool test"); }).ok());
    ASSERT_TRUE(_pool->submit_func([&]() { ran_after_throw.fetch_add(1); }).ok());
    ASSERT_TRUE(_pool->submit_func([&]() { ran_after_throw.fetch_add(1); }).ok());

    _pool->wait();

    // The worker survived the throw and kept executing the queue.
    ASSERT_EQ(2, ran_after_throw.load());
    ASSERT_EQ(1, _pool->num_threads());
    ASSERT_EQ(before + 1, threadpool_task_exception_total_value());

    _pool->shutdown();
}

TEST_F(ThreadPoolTest, TestTaskBadAllocIsSwallowedWhenEnabled) {
    const bool saved = config::enable_threadpool_catch_task_exception;
    config::enable_threadpool_catch_task_exception = true;
    SCOPED_CLEANUP({ config::enable_threadpool_catch_task_exception = saved; });

    ASSERT_TRUE(
            rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(1)).ok());

    std::atomic<int> ran_after_throw{0};
    const int64_t before = threadpool_task_exception_total_value();
    ASSERT_GE(before, 0);

    ASSERT_TRUE(_pool->submit_func([]() { throw std::bad_alloc(); }).ok());
    ASSERT_TRUE(_pool->submit_func([&]() { ran_after_throw.fetch_add(1); }).ok());

    _pool->wait();

    ASSERT_EQ(1, ran_after_throw.load());
    ASSERT_EQ(before + 1, threadpool_task_exception_total_value());

    _pool->shutdown();
}

TEST_F(ThreadPoolTest, TestTaskUnknownExceptionIsSwallowedWhenEnabled) {
    const bool saved = config::enable_threadpool_catch_task_exception;
    config::enable_threadpool_catch_task_exception = true;
    SCOPED_CLEANUP({ config::enable_threadpool_catch_task_exception = saved; });

    ASSERT_TRUE(
            rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(1)).ok());

    std::atomic<int> ran_after_throw{0};
    const int64_t before = threadpool_task_exception_total_value();
    ASSERT_GE(before, 0);

    // Non-std::exception types take the catch(...) branch.
    ASSERT_TRUE(_pool->submit_func([]() { throw 42; }).ok());
    ASSERT_TRUE(_pool->submit_func([&]() { ran_after_throw.fetch_add(1); }).ok());

    _pool->wait();

    ASSERT_EQ(1, ran_after_throw.load());
    ASSERT_EQ(before + 1, threadpool_task_exception_total_value());

    _pool->shutdown();
}

// A submit() that throws must leave nothing behind. The caller takes the exception as "the runnable was
// never accepted" and rolls back whatever the runnable was going to do -- e.g.
// TabletParallelCompactionManager::submit_subtasks_from_groups() unregisters the subtask and returns its
// limiter token -- so a runnable left in the token's entries would be dispatched by the next submission
// against state that no longer exists, and a token left on the dispatch queue without an entry would
// crash the worker that pops it. Covered for both the pool's own concurrent token and a serial token,
// whose IDLE -> RUNNING transition must not happen either.
TEST_F(ThreadPoolTest, TestThrowingSubmitLeavesNothingBehind) {
    ASSERT_TRUE(
            rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(2)).ok());

    // Throw from inside do_submit() once the token is on the dispatch queue but before its entry is pushed,
    // which is what a std::bad_alloc from the entry push looks like.
    std::atomic<bool> armed{true};
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:before_push_entry", [&](void*) {
        if (armed.load()) {
            throw std::bad_alloc();
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:before_push_entry");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    std::atomic<int> dropped_runs{0};
    std::unique_ptr<ThreadPoolToken> token = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    ASSERT_THROW((void)_pool->submit_func([&]() { dropped_runs++; }), std::bad_alloc);
    ASSERT_THROW((void)token->submit_func([&]() { dropped_runs++; }), std::bad_alloc);
    ASSERT_TRUE(_pool->_queue.empty());
    ASSERT_EQ(0, _pool->_total_queued_tasks);
    ASSERT_TRUE(token->_entries.empty());
    ASSERT_EQ(ThreadPoolToken::State::IDLE, token->state());

    // The pool is still usable, and the next submissions run only their own tasks.
    armed.store(false);
    CountDownLatch latch(2);
    ASSERT_TRUE(_pool->submit_func([&]() { latch.count_down(); }).ok());
    ASSERT_TRUE(token->submit_func([&]() { latch.count_down(); }).ok());
    latch.wait();
    _pool->wait();
    ASSERT_EQ(0, dropped_runs.load());
    token->shutdown();
    _pool->shutdown();
}

// Thread::create() allocates and can throw. do_submit() calls it after a task has been accepted (to add a
// worker for it) and, for the pool's very first thread, before: a throw escaping the former would make the
// caller roll back work the queued task is about to do (see TestThrowingSubmitLeavesNothingBehind for why
// that matters), and either would leave _num_threads_pending_start incremented, which shutdown() waits on
// forever. Both must come back as a Status with the pending count settled.
TEST_F(ThreadPoolTest, TestThreadCreationThrowIsContained) {
    // After acceptance: the one resident thread is busy, so the submit wants a second one. The pool is
    // built before thread creation is made to throw, or init() would fail to start that resident thread.
    ASSERT_TRUE(
            rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(4)).ok());
    ASSERT_EQ(1, _pool->num_threads());
    CountDownLatch block_latch(1);
    // Whatever happens below, never leave the resident thread parked on this latch: it lives on this
    // stack, and a worker still waiting on it would hang the pool's shutdown forever.
    DeferOp unblock([&]() {
        block_latch.count_down();
        _pool->wait();
    });
    ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&block_latch)).ok());
    // num_threads() also counts a thread that is still starting up. Wait until the resident thread has
    // really started and is the one blocked on the task, so the submit below sees a busy thread and not
    // a pending one, and so _num_threads_pending_start is back to zero before this test reads it.
    for (int i = 0; i < 10000 && _pool->active_threads() < 1; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(1, _pool->active_threads());
    ASSERT_EQ(0, _pool->_num_threads_pending_start);

    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    std::atomic<int> run_count{0};
    Status s;
    ASSERT_NO_THROW(s = _pool->submit_func([&]() { run_count++; }));
    // The task was accepted before the thread creation was attempted, so the pool owns it and runs it once
    // the resident thread is free.
    ASSERT_TRUE(s.ok()) << s;
    ASSERT_EQ(0, _pool->_num_threads_pending_start);
    block_latch.count_down();
    _pool->wait();
    ASSERT_EQ(1, run_count.load());
    ASSERT_EQ(0, _pool->_num_threads_pending_start);
    // Hangs here if the pending-thread count leaked.
    _pool->shutdown();

    // Before acceptance: no thread exists, so the submit has to create the sole thread first.
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(1)))
                        .ok());
    ASSERT_EQ(0, _pool->num_threads());
    ASSERT_NO_THROW(s = _pool->submit_func([&]() { run_count++; }));
    ASSERT_FALSE(s.ok());
    ASSERT_EQ(0, _pool->_total_queued_tasks);
    ASSERT_EQ(0, _pool->_num_threads_pending_start);

    // With thread creation working again the pool is usable, and shutdown() completes.
    SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
    CountDownLatch latch(1);
    ASSERT_TRUE(_pool->submit_func([&]() { latch.count_down(); }).ok());
    latch.wait();
    _pool->wait();
    ASSERT_EQ(1, run_count.load());
    _pool->shutdown();
}

// A pool whose minimum threads cannot all be started must fail to build without hanging. init() sets
// _num_threads_pending_start to the whole minimum up front and, on a failure, calls shutdown(), which
// waits for that count to drain -- but the thread that failed and the ones never attempted have nobody
// to take their slots. Covered for a creation failure reported as a Status and for one that throws,
// which create_thread() turns into a Status as well.
TEST_F(ThreadPoolTest, TestInitFailureDoesNotHangShutdown) {
    for (bool throwing : {false, true}) {
        std::atomic<int> attempts{0};
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [&](void* arg) {
            // The first thread starts; the second one fails.
            if (attempts.fetch_add(1) == 0) {
                return;
            }
            if (throwing) {
                throw std::bad_alloc();
            }
            *static_cast<Status*>(arg) =
                    Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
        });
        SyncPoint::GetInstance()->EnableProcessing();
        SCOPED_CLEANUP({
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        // Hangs inside init()'s shutdown() if the failed slots are not given up.
        Status s = rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(3).set_max_threads(3));
        ASSERT_FALSE(s.ok());
        ASSERT_EQ(2, attempts.load());
        // The one thread that did start has taken its slot and exited; nothing is left pending.
        ASSERT_EQ(0, _pool->_num_threads_pending_start);
        ASSERT_EQ(0, _pool->num_threads());
    }

    // The fixture's pool is usable again once thread creation works.
    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    _pool->shutdown();
}

// Once do_submit() has accepted a task, submit() has to return OK and must not throw: the caller would take an
// exception as "the task was never accepted" and roll back what the task is about to do (see
// TestThrowingSubmitLeavesNothingBehind), while the pool still runs it. That has to hold when the worker the submit
// then tries to add fails to start and reporting the failure runs out of memory too, which can happen in two places:
// create_thread() building the Status that describes the failure, and do_submit() logging it. Either way the slot
// reserved for the new worker is given back, the existing worker runs the task, and the failure is still logged with
// what is already in memory: the pool's name, and the message of the Status when there is one.
TEST_F(ThreadPoolTest, TestAcceptedSubmitDoesNotThrowWhenReportingThreadCreationFailureThrows) {
    ASSERT_TRUE(
            rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(1).set_max_threads(4)).ok());
    ASSERT_EQ(1, _pool->num_threads());

    struct Case {
        const char* failing_report;
        const char* logged_instead;
    };
    for (const Case& c : {Case{"ThreadPool::create_thread:describe_failure",
                               "Thread pool failed to create thread: out of memory, pool=test"},
                          Case{"ThreadPool::do_submit:log_create_thread_failure",
                               "Thread pool failed to create thread: Failed to create thread for pool test: "}}) {
        const char* failing_report = c.failing_report;
        SCOPED_TRACE(failing_report);
        std::atomic<int> run_count{0};
        CountDownLatch block_latch(1);
        // Whatever happens below, never leave the resident thread parked on this latch: it lives on this stack, and
        // a worker still waiting on it would hang the pool's shutdown forever.
        DeferOp unblock([&]() {
            block_latch.count_down();
            _pool->wait();
        });
        ASSERT_TRUE(_pool->submit(SlowTask::new_slow_task(&block_latch)).ok());
        // Wait until the resident thread runs the slow task, so the submit below sees a busy thread and wants
        // another one, and so _num_threads_pending_start is back to zero before this test reads it.
        for (int i = 0; i < 10000 && _pool->active_threads() < 1; i++) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(1, _pool->active_threads());
        ASSERT_EQ(0, _pool->_num_threads_pending_start);

        // The new worker fails to start because Thread::create() runs out of memory, and so does reporting that.
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [](void*) { throw std::bad_alloc(); });
        SyncPoint::GetInstance()->SetCallBack(failing_report, [](void*) { throw std::bad_alloc(); });
        SyncPoint::GetInstance()->EnableProcessing();
        SCOPED_CLEANUP({
            SyncPoint::GetInstance()->DisableProcessing();
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
            SyncPoint::GetInstance()->ClearCallBack(failing_report);
        });

        Status s;
        std::string logged;
        {
            CapturingLogSink sink;
            ASSERT_NO_THROW(s = _pool->submit_func([&]() { run_count++; }));
            logged = sink.messages();
        }
        ASSERT_TRUE(s.ok()) << s;
        ASSERT_EQ(0, _pool->_num_threads_pending_start);
        ASSERT_EQ(1, _pool->num_threads());
        ASSERT_NE(std::string::npos, logged.find(c.logged_instead)) << logged;
        ASSERT_NE(std::string::npos, logged.find(", pool=test")) << logged;

        // The pool owns the task: the resident thread runs it once it is free.
        block_latch.count_down();
        _pool->wait();
        ASSERT_EQ(1, run_count.load());
    }
    // Hangs here if the pending-thread count leaked.
    _pool->shutdown();
}

// Before a task is accepted, submit() may throw, but it must leave nothing behind. A submit that has to start the
// pool's first thread does so before accepting its task; when that fails and describing the failure runs out of
// memory, the exception leaves submit(), and the slot reserved for the thread must not stay behind. It would read
// as a thread about to start, so the next submit would queue its task without starting one and nothing would ever
// run it, and shutdown() would wait for that thread forever.
TEST_F(ThreadPoolTest, TestFirstThreadCreationThrowLeavesNothingBehind) {
    ASSERT_TRUE(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                  .set_min_threads(0)
                                                  .set_max_threads(4)
                                                  .set_idle_timeout(MonoDelta::FromMilliseconds(1)))
                        .ok());
    ASSERT_EQ(0, _pool->num_threads());

    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread:describe_failure",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread:describe_failure");
    });

    std::atomic<int> dropped_runs{0};
    ASSERT_THROW((void)_pool->submit_func([&]() { dropped_runs++; }), std::bad_alloc);
    ASSERT_EQ(0, _pool->_total_queued_tasks);
    ASSERT_EQ(0, _pool->_num_threads_pending_start);
    ASSERT_EQ(0, _pool->num_threads());

    // With thread creation working again, the next submit starts a thread for its task, and only that task runs.
    SyncPoint::GetInstance()->DisableProcessing();
    CountDownLatch latch(1);
    ASSERT_TRUE(_pool->submit_func([&]() { latch.count_down(); }).ok());
    latch.wait();
    _pool->wait();
    ASSERT_EQ(0, dropped_runs.load());
    _pool->shutdown();
}

// TestInitFailureDoesNotHangShutdown, with a failure that create_thread() cannot turn into a Status because describing
// it runs out of memory too: init() gives up the slots all the same, and lets the exception through.
TEST_F(ThreadPoolTest, TestInitFailureThatThrowsDoesNotHangShutdown) {
    std::atomic<int> attempts{0};
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [&](void*) {
        // The first thread starts; the second one fails.
        if (attempts.fetch_add(1) == 0) {
            return;
        }
        throw std::bad_alloc();
    });
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread:describe_failure",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread:describe_failure");
    });

    ASSERT_THROW(
            (void)rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName).set_min_threads(3).set_max_threads(3)),
            std::bad_alloc);
    ASSERT_EQ(2, attempts.load());
    // The one thread that did start has taken its slot and exited; nothing is left pending.
    ASSERT_EQ(0, _pool->_num_threads_pending_start);
    ASSERT_EQ(0, _pool->num_threads());
    // init() shut the pool down, with the error it keeps for that, and a second shutdown() leaves it as it is.
    ASSERT_TRUE(_pool->submit_func([]() {}).is_service_unavailable());
    _pool->shutdown();
    ASSERT_TRUE(_pool->submit_func([]() {}).is_service_unavailable());

    // Replacing the pool destroys the one whose init() threw, which hangs if its slots leaked.
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    _pool->shutdown();
}

// Thread::start_thread() reports success once pthread_create() has started the thread, whatever happens next. Here
// logging it throws std::bad_alloc, and describing a failure would run out of memory as well. A caller told
// otherwise gives back the pending slot that the running thread takes too, so the count goes down twice. Covered for
// each place that creates a thread: init(), a thread added for an accepted task, and the pool's first thread.
TEST_F(ThreadPoolTest, TestStartedThreadIsReportedAsStarted) {
    SyncPoint::GetInstance()->SetCallBack("Thread::start_thread:started", [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread:describe_failure",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("Thread::start_thread:started");
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread:describe_failure");
    });

    // init(): both resident threads start.
    ASSERT_OK(rebuild_pool_with_min_max(2, 3));
    ASSERT_EQ(2, _pool->num_threads());

    // A thread added for an accepted task: with both resident threads busy, the third task gets its own thread.
    {
        CountDownLatch block_latch(1);
        DeferOp unblock([&]() {
            block_latch.count_down();
            _pool->wait();
        });
        ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
        ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
        ASSERT_TRUE(wait_until([&]() { return _pool->active_threads() == 2; }));
        ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
        ASSERT_EQ(3, _pool->num_threads());
    }
    // Hangs here if the count went wrong.
    _pool->shutdown();

    // The pool's first thread.
    ASSERT_OK(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                .set_min_threads(0)
                                                .set_max_threads(1)
                                                .set_idle_timeout(MonoDelta::FromSeconds(60))));
    CountDownLatch latch(1);
    ASSERT_OK(_pool->submit_func([&]() { latch.count_down(); }));
    latch.wait();
    _pool->wait();
    ASSERT_EQ(1, _pool->num_threads());
    _pool->shutdown();
}

// A thread that fails to start gives its pending slot back. When that leaves the pool with no threads at all while
// shutdown() waits for exactly that, giving the slot back has to wake it: the threads that would otherwise do so have
// already exited. Covered for a failure create_thread() returns and for one it lets through.
TEST_F(ThreadPoolTest, TestShutdownIsWokenWhenTheLastPendingThreadFailsToStart) {
    for (bool throwing : {false, true}) {
        SCOPED_TRACE(throwing);
        ASSERT_OK(rebuild_pool_with_min_max(1, 2));
        ASSERT_EQ(1, _pool->num_threads());
        // The resident thread is kept busy, so the next submit has to create a second thread.
        CountDownLatch block_latch(1);
        SCOPED_CLEANUP({ block_latch.count_down(); });
        ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
        ASSERT_TRUE(wait_until([&]() { return _pool->active_threads() == 1; }));

        // That creation is held until shutdown() waits and the resident thread has exited, and then fails.
        CountDownLatch creation_started(1);
        CountDownLatch creation_resumed(1);
        std::atomic<bool> first_creation{true};
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [&](void* arg) {
            if (!first_creation.exchange(false)) {
                return;
            }
            creation_started.count_down();
            creation_resumed.wait();
            if (throwing) {
                throw std::bad_alloc();
            }
            *static_cast<Status*>(arg) =
                    Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
        });
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread:describe_failure",
                                              [](void*) { throw std::bad_alloc(); });
        SyncPoint::GetInstance()->EnableProcessing();
        SCOPED_CLEANUP({
            SyncPoint::GetInstance()->DisableProcessing();
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread:describe_failure");
        });

        // No ASSERT until both threads are joined: returning with a joinable std::thread terminates the process.
        std::thread submitter([&]() { EXPECT_TRUE(_pool->submit_func([]() {}).ok()); });
        creation_started.wait();
        std::atomic<bool> stopped{false};
        std::thread stopper([&]() {
            _pool->shutdown();
            stopped = true;
        });
        // shutdown() has started once the pool turns new work away. The resident thread then finishes its task, sees
        // the pool shutting down and exits, which leaves only the slot of the thread being created.
        EXPECT_TRUE(wait_until([&]() { return !_pool->is_pool_status_ok(); }));
        block_latch.count_down();
        EXPECT_TRUE(wait_until([&]() { return _pool->num_threads() == 1; }));
        // The creation fails now, and giving its slot back leaves the pool with no threads.
        creation_resumed.count_down();
        submitter.join();
        const bool woken = wait_until([&]() { return stopped.load(); });
        if (!woken) {
            // Wake shutdown() here, so that the test fails instead of hanging.
            { std::lock_guard l(_pool->_lock); }
            _pool->_no_threads_cond.notify_all();
        }
        stopper.join();
        ASSERT_TRUE(woken);
    }
}

// A submit counts a thread that is being created as one that will run its task (do_submit()). So while a creation
// is in flight, the last running thread must not idle out: if the creation then fails, a task queued in the meantime
// would have no thread to run it until another submit came along.
TEST_F(ThreadPoolTest, TestLastThreadStaysWhileAnotherIsBeingCreated) {
    ASSERT_OK(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                .set_min_threads(0)
                                                .set_max_threads(2)
                                                .set_idle_timeout(MonoDelta::FromMilliseconds(10))));
    // The pool's only thread starts on a task that keeps it busy, so the next submit has to create a second thread.
    CountDownLatch block_latch(1);
    SCOPED_CLEANUP({ block_latch.count_down(); });
    ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
    ASSERT_TRUE(wait_until([&]() { return _pool->active_threads() == 1; }));

    // That creation is held, and fails once the first thread has had many idle timeouts to exit in.
    CountDownLatch creation_started(1);
    CountDownLatch creation_resumed(1);
    std::atomic<bool> first_creation{true};
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [&](void* arg) {
        if (!first_creation.exchange(false)) {
            return;
        }
        creation_started.count_down();
        creation_resumed.wait();
        *static_cast<Status*>(arg) = Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
    });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
    });

    // No ASSERT until the submitter is joined: returning with a joinable std::thread terminates the process.
    std::atomic<int> runs{0};
    std::thread submitter([&]() { EXPECT_TRUE(_pool->submit_func([&]() { runs++; }).ok()); });
    creation_started.wait();
    // The first thread runs both tasks and then idles, well past its idle timeout.
    block_latch.count_down();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    // This submit counts the thread being created and queues its task without creating another one.
    CountDownLatch queued_meanwhile(1);
    const Status s = _pool->submit_func([&]() { queued_meanwhile.count_down(); });
    creation_resumed.count_down();
    submitter.join();
    ASSERT_OK(s);
    // The first thread is still there to run it.
    ASSERT_TRUE(queued_meanwhile.wait_for(MonoDelta::FromSeconds(10)));
    _pool->wait();
    ASSERT_EQ(1, runs.load());
    _pool->shutdown();
}

// A submission the pool does not take gives the token's permit back, also when it throws before the pool accepts the
// task: otherwise the token loses that permit for good.
TEST_F(ThreadPoolTest, TestConcurrencyLimitedTokenGetsPermitBackWhenSubmitThrows) {
    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    ConcurrencyLimitedThreadPoolToken token(_pool.get(), 1);
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:before_push_entry",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:before_push_entry");
    });
    ASSERT_THROW((void)token.submit_func([]() {}, std::chrono::system_clock::now() + std::chrono::seconds(10)),
                 std::bad_alloc);

    // The only permit is back, so the next submission does not wait for it.
    SyncPoint::GetInstance()->DisableProcessing();
    CountDownLatch latch(1);
    ASSERT_OK(token.submit_func([&]() { latch.count_down(); },
                                std::chrono::system_clock::now() + std::chrono::milliseconds(100)));
    latch.wait();
    _pool->wait();
}

// Once the pool has taken a task of the token, the task gives the permit back however it ends: also when it throws
// and the pool is set to carry on after a task exception.
TEST_F(ThreadPoolTest, TestConcurrencyLimitedTokenGetsPermitBackWhenTaskThrows) {
    const bool saved = config::enable_threadpool_catch_task_exception;
    config::enable_threadpool_catch_task_exception = true;
    SCOPED_CLEANUP({ config::enable_threadpool_catch_task_exception = saved; });

    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    ConcurrencyLimitedThreadPoolToken token(_pool.get(), 1);
    ASSERT_OK(token.submit_func([]() { throw std::runtime_error("injected in threadpool test"); },
                                std::chrono::system_clock::now() + std::chrono::seconds(10)));
    _pool->wait();

    // The only permit is back, so the next submission does not wait for it.
    CountDownLatch latch(1);
    ASSERT_OK(token.submit_func([&]() { latch.count_down(); },
                                std::chrono::system_clock::now() + std::chrono::milliseconds(100)));
    latch.wait();
    _pool->wait();
}

// Shutting down a token, and then the pool, cancels each task still queued exactly once and leaves nothing counted,
// for tasks of both priorities and for every kind of token. Both move the queued tasks into queues built before
// anything changes, so that running out of memory cannot leave the tasks half moved.
TEST_F(ThreadPoolTest, TestShutdownCancelsEachQueuedTaskOnce) {
    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    CountDownLatch block_latch(1);
    SCOPED_CLEANUP({ block_latch.count_down(); });
    ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
    ASSERT_TRUE(wait_until([&]() { return _pool->active_threads() == 1; }));

    std::atomic<int> runs{0};
    std::atomic<int> cancels{0};
    auto new_task = [&]() { return std::make_shared<CancellableRunnable>([&]() { runs++; }, [&]() { cancels++; }); };
    std::unique_ptr<ThreadPoolToken> serial = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    std::unique_ptr<ThreadPoolToken> concurrent = _pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    for (ThreadPool::Priority pri : {ThreadPool::LOW_PRIORITY, ThreadPool::HIGH_PRIORITY}) {
        ASSERT_OK(_pool->submit(new_task(), pri));
        ASSERT_OK(serial->submit(new_task(), pri));
        ASSERT_OK(concurrent->submit(new_task(), pri));
    }
    ASSERT_EQ(6, _pool->num_queued_tasks());

    serial->shutdown();
    ASSERT_EQ(2, cancels.load());
    ASSERT_EQ(4, _pool->num_queued_tasks());

    // No ASSERT until the stopper is joined: returning with a joinable std::thread terminates the process.
    // shutdown() waits for the resident thread, which is still running the slow task.
    std::thread stopper([&]() { _pool->shutdown(); });
    EXPECT_TRUE(wait_until([&]() { return !_pool->is_pool_status_ok(); }));
    block_latch.count_down();
    stopper.join();
    ASSERT_EQ(6, cancels.load());
    ASSERT_EQ(0, runs.load());
    ASSERT_EQ(0, _pool->num_queued_tasks());
}

// A failure to log while a thread leaves the pool must not end the thread before it has left: that would take the
// process down, and the pool's thread count would never come down. Covered for both ways out: an idle timeout, and
// the pool shutting down.
TEST_F(ThreadPoolTest, TestThreadLeavesThePoolWhenLoggingItsExitThrows) {
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::dispatch_thread:log_exit",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::dispatch_thread:log_exit");
    });

    // An idle timeout.
    ASSERT_OK(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                .set_min_threads(0)
                                                .set_max_threads(1)
                                                .set_idle_timeout(MonoDelta::FromMilliseconds(1))));
    CountDownLatch latch(1);
    ASSERT_OK(_pool->submit_func([&]() { latch.count_down(); }));
    latch.wait();
    ASSERT_TRUE(wait_until([&]() { return _pool->num_threads() == 0; }));

    // The pool shutting down.
    ASSERT_OK(rebuild_pool_with_min_max(2, 2));
    _pool->shutdown();
    ASSERT_EQ(0, _pool->num_threads());
}

// With an idle timeout of zero, the last running thread that stays for a thread being created (see
// TestLastThreadStaysWhileAnotherIsBeingCreated) still has to sleep between its checks, rather than spin on the
// pool's lock until the creation is done.
TEST_F(ThreadPoolTest, TestLastThreadDoesNotSpinWhileAnotherIsBeingCreated) {
    ASSERT_OK(rebuild_pool_with_builder(ThreadPoolBuilder(kDefaultPoolName)
                                                .set_min_threads(0)
                                                .set_max_threads(2)
                                                .set_idle_timeout(MonoDelta::FromMilliseconds(0))));
    // The pool's only thread starts on a task that keeps it busy, so the next submit has to create a second thread.
    CountDownLatch block_latch(1);
    SCOPED_CLEANUP({ block_latch.count_down(); });
    ASSERT_OK(_pool->submit(SlowTask::new_slow_task(&block_latch)));
    ASSERT_TRUE(wait_until([&]() { return _pool->active_threads() == 1; }));

    // That creation is held while the first thread idles, and then fails.
    CountDownLatch creation_started(1);
    CountDownLatch creation_resumed(1);
    std::atomic<bool> first_creation{true};
    std::atomic<int> idle_timeouts{0};
    ThreadPool* pool = _pool.get();
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::create_thread", [&](void* arg) {
        if (!first_creation.exchange(false)) {
            return;
        }
        creation_started.count_down();
        creation_resumed.wait();
        *static_cast<Status*>(arg) = Status::RuntimeError("Could not create thread: Resource temporarily unavailable");
    });
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::dispatch_thread:idle_timeout", [&](void* arg) {
        if (arg == pool) {
            idle_timeouts++;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::create_thread");
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::dispatch_thread:idle_timeout");
    });

    // No ASSERT until the submitter is joined: returning with a joinable std::thread terminates the process.
    std::thread submitter([&]() { EXPECT_TRUE(_pool->submit_func([]() {}).ok()); });
    creation_started.wait();
    // The first thread runs both tasks, and then waits for the creation to finish.
    block_latch.count_down();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    const int timeouts = idle_timeouts.load();
    creation_resumed.count_down();
    submitter.join();
    // About one wake-up a millisecond, not one per pass of a busy loop.
    ASSERT_LT(timeouts, 600);
    _pool->wait();
    _pool->shutdown();
}

// With enable_threadpool_catch_task_exception on, a failure to log the task's exception must not end the worker:
// the exception is still counted, and the worker carries on with the next task.
TEST_F(ThreadPoolTest, TestTaskExceptionIsCountedWhenLoggingItThrows) {
    const bool saved = config::enable_threadpool_catch_task_exception;
    config::enable_threadpool_catch_task_exception = true;
    SCOPED_CLEANUP({ config::enable_threadpool_catch_task_exception = saved; });
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::dispatch_thread:log_task_exception",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::dispatch_thread:log_task_exception");
    });

    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    const int64_t before = threadpool_task_exception_total_value();
    ASSERT_GE(before, 0);
    std::atomic<int> ran_after_throw{0};
    ASSERT_OK(_pool->submit_func([]() { throw std::bad_alloc(); }));
    ASSERT_OK(_pool->submit_func([&]() { ran_after_throw.fetch_add(1); }));
    _pool->wait();

    ASSERT_EQ(1, ran_after_throw.load());
    ASSERT_EQ(1, _pool->num_threads());
    ASSERT_EQ(before + 1, threadpool_task_exception_total_value());
    _pool->shutdown();
}

// Registering a new token can throw (the pool's set of tokens allocates), and the token made for it is then destroyed
// on the way out. Its destructor takes the pool lock, so new_token() must not hold the lock by then, or the pool stays
// locked for good; and the token must not try to leave a set it was never added to. The pool goes on as before.
TEST_F(ThreadPoolTest, TestNewTokenThatFailsToRegisterLeavesThePoolUsable) {
    ASSERT_OK(rebuild_pool_with_min_max(1, 1));
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::new_token:register", [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    SCOPED_CLEANUP({
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::new_token:register");
    });

    ASSERT_THROW((void)_pool->new_token(ThreadPool::ExecutionMode::SERIAL), std::bad_alloc);
    // Only the pool's own token, used for tokenless submission, is registered.
    ASSERT_EQ(1u, _pool->_tokens.size());

    SyncPoint::GetInstance()->DisableProcessing();
    std::unique_ptr<ThreadPoolToken> token = _pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    std::atomic<int> runs{0};
    ASSERT_OK(token->submit_func([&]() { runs++; }));
    token->wait();
    ASSERT_EQ(1, runs.load());
    token.reset();
    ASSERT_EQ(1u, _pool->_tokens.size());
    _pool->shutdown();
}

} // namespace starrocks
