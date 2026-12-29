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

#include "exec/pipeline/scan/connector_scan_io_tasks_mem_limiter.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>

namespace starrocks::pipeline {

namespace {
constexpr int64_t MB = 1024 * 1024;

std::unique_ptr<ConnectorScanOperatorIOTasksMemLimiter> make_limiter() {
    auto limiter = std::make_unique<ConnectorScanOperatorIOTasksMemLimiter>(4, true);
    limiter->set_query_scan_mem_limit(4096 * MB);
    limiter->update_scan_mem_limit(4096 * MB);
    return limiter;
}
} // namespace

TEST(ConnectorScanIOTasksMemLimiterTest, FirstMeasuredValueDropsPriors) {
    auto limiter = make_limiter();
    limiter->update_chunk_source_mem_bytes(64 * MB, false);
    limiter->update_chunk_source_mem_bytes(1024 * MB, false);
    ASSERT_EQ(1024 * MB, limiter->get_chunk_source_mem_bytes());

    limiter->update_chunk_source_mem_bytes(40 * MB, true);
    ASSERT_EQ(40 * MB, limiter->get_chunk_source_mem_bytes());
    // Files keep being split while the query runs.
    limiter->update_chunk_source_mem_bytes(1024 * MB, false);
    ASSERT_EQ(40 * MB, limiter->get_chunk_source_mem_bytes());
    // A reader that measures nothing does not go by what the others measured.
    ASSERT_EQ(1024 * MB, limiter->get_prior_chunk_source_mem_bytes());
    // A measured outlier still counts, and an unknown value never does.
    limiter->update_chunk_source_mem_bytes(400 * MB, true);
    ASSERT_EQ(400 * MB, limiter->get_chunk_source_mem_bytes());
    limiter->update_chunk_source_mem_bytes(0, true);
    ASSERT_EQ(400 * MB, limiter->get_chunk_source_mem_bytes());
}

TEST(ConnectorScanIOTasksMemLimiterTest, WaitersAreWokenByReleases) {
    auto limiter = make_limiter();
    int woken = 0;
    auto wake = [&]() { ++woken; };

    // Nobody runs, so nobody would wake the waiter.
    ASSERT_FALSE(limiter->add_waiter(wake, limiter->get_wakeup_epoch()));
    ASSERT_TRUE(limiter->add_running_chunk_source_if_none());
    ASSERT_FALSE(limiter->add_running_chunk_source_if_none());
    limiter->add_running_chunk_source();

    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(limiter->add_waiter(wake, limiter->get_wakeup_epoch()));
    }
    limiter->wake_waiters();
    ASSERT_EQ(0, woken);
    // A release only marks the waiters, as its caller may hold a lock.
    limiter->remove_running_chunk_source();
    ASSERT_EQ(0, woken);
    limiter->wake_waiters();
    ASSERT_EQ(2, woken);
    limiter->mark_one_waiter();
    limiter->wake_waiters();
    ASSERT_EQ(3, woken);
    // The last one wakes all the others.
    limiter->remove_running_chunk_source();
    limiter->wake_waiters();
    ASSERT_EQ(10, woken);
    ASSERT_EQ(0, limiter->get_running_chunk_source_count());
}

// Memory given back between a failed reservation and add_waiter() wakes nobody, so the source must not wait for it.
TEST(ConnectorScanIOTasksMemLimiterTest, ReleaseBeforeWaitingIsNotMissed) {
    auto limiter = make_limiter();
    limiter->add_running_chunk_source();
    limiter->add_running_chunk_source();
    const int64_t epoch = limiter->get_wakeup_epoch();
    limiter->remove_running_chunk_source();
    limiter->wake_waiters();
    ASSERT_EQ(1, limiter->get_running_chunk_source_count());
    ASSERT_FALSE(limiter->add_waiter([]() {}, epoch));
    ASSERT_TRUE(limiter->add_waiter([]() {}, limiter->get_wakeup_epoch()));
}

// Every source gets its turn although only one fits at a time, i.e. no wakeup is lost.
TEST(ConnectorScanIOTasksMemLimiterTest, NoLostWakeup) {
    auto limiter = make_limiter();
    std::atomic<int> done{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&]() {
            for (int i = 0; i < 2000; ++i) {
                while (true) {
                    const int64_t epoch = limiter->get_wakeup_epoch();
                    if (limiter->add_running_chunk_source_if_none()) break;
                    auto waiting = std::make_shared<std::atomic<bool>>(true);
                    if (!limiter->add_waiter([waiting]() { waiting->store(false); }, epoch)) continue;
                    while (waiting->load()) std::this_thread::yield();
                }
                limiter->remove_running_chunk_source();
                limiter->wake_waiters();
                ++done;
            }
        });
    }
    for (auto& thread : threads) thread.join();
    ASSERT_EQ(16000, done);
}

TEST(ConnectorScanIOTasksMemLimiterTest, ReserveScanMem) {
    MemTracker process(MemTrackerType::PROCESS, 1000, "process");
    MemTracker pool(MemTrackerType::QUERY_POOL, 1000, "query_pool", &process);
    MemTracker query(MemTrackerType::QUERY, 500, "query", &pool);
    MemTracker scan_pool(MemTrackerType::QUERY_POOL, 1000, "connector_scan_pool");
    MemTracker scan1(MemTrackerType::QUERY, 200, "scan1", &scan_pool);
    MemTracker scan2(MemTrackerType::QUERY, 200, "scan2", &scan_pool);

    // limit of the query
    ASSERT_TRUE(try_reserve_scan_mem(&scan1, &query, 0.3, 200));
    ASSERT_FALSE(try_reserve_scan_mem(&scan1, &query, 0.3, 1));
    // limit of all queries, 300
    ASSERT_FALSE(try_reserve_scan_mem(&scan2, &query, 0.3, 150));
    ASSERT_TRUE(try_reserve_scan_mem(&scan2, &query, 0.5, 150));
    ASSERT_EQ(350, scan_pool.consumption());
    scan2.release(150);

    // memory that is really used
    query.consume(450);
    ASSERT_FALSE(try_reserve_scan_mem(&scan2, &query, 0.3, 60));
    ASSERT_TRUE(try_reserve_scan_mem(&scan2, &query, 0.3, 50));
    scan2.release(50);
    query.release(450);
    pool.consume(980);
    ASSERT_FALSE(try_reserve_scan_mem(&scan2, &query, 0.3, 50));
    pool.release(980);
    // caches fill the process tracker, and shrink on demand
    process.consume(990);
    ASSERT_TRUE(try_reserve_scan_mem(&scan2, &query, 0.3, 50));
    process.release(990);
    scan1.release(200);
    scan2.release(50);
}

TEST(ConnectorScanIOTasksMemLimiterTest, ZeroRatioTurnsAdmissionOff) {
    MemTracker query(MemTrackerType::QUERY, 1000, "query");
    MemTracker scan_pool(MemTrackerType::QUERY_POOL, 1000, "connector_scan_pool");
    // QueryContext creates the tracker with a limit of query limit * ratio
    MemTracker scan(MemTrackerType::QUERY, 0, "scan", &scan_pool);
    query.consume(900);
    ASSERT_FALSE(try_reserve_scan_mem(&scan, &query, 0.3, 2000));
    ASSERT_EQ(0, scan_pool.consumption());
    ASSERT_TRUE(try_reserve_scan_mem(&scan, &query, 0, 2000));
    ASSERT_TRUE(try_reserve_scan_mem(&scan, &query, 0, 2000));
    ASSERT_EQ(4000, scan_pool.consumption());
    scan.release(4000);
    query.release(900);
}

// The scan nodes of different queries do not share a lock, but together they must not pass the cap of all queries.
TEST(ConnectorScanIOTasksMemLimiterTest, ConcurrentReservationsKeepSharedCap) {
    constexpr int kThreads = 8;
    MemTracker query(MemTrackerType::QUERY, 1000, "query");
    MemTracker scan_pool(MemTrackerType::QUERY_POOL, 1000, "connector_scan_pool");
    std::atomic<int64_t> reserved{0};
    std::atomic<int> exceeded{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&]() {
            MemTracker scan(MemTrackerType::QUERY, 1000, "scan", &scan_pool);
            for (int i = 0; i < 20000; ++i) {
                if (!try_reserve_scan_mem(&scan, &query, 0.3, 100)) continue;
                if (reserved.fetch_add(100) + 100 > 300) ++exceeded;
                reserved.fetch_sub(100);
                scan.release(100);
            }
        });
    }
    for (auto& thread : threads) thread.join();
    ASSERT_EQ(0, exceeded);
    ASSERT_EQ(0, scan_pool.consumption());
}

} // namespace starrocks::pipeline
