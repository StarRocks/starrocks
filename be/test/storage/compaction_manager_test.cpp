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

#include "storage/compaction_manager.h"

#include <butil/file_util.h>
#include <butil/files/file_path.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <new>
#include <random>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_compaction_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/config_thread_fwd.h"
#include "fs/fs_util.h"
#include "runtime/current_thread.h"
#include "runtime/mem_pool.h"
#include "storage/compaction.h"
#include "storage/compaction_context.h"
#include "storage/compaction_task.h"
#include "storage/compaction_test_guard.h"
#include "storage/compaction_utils.h"
#include "storage/default_compaction_policy.h"
#include "storage/storage_engine.h"
#include "storage/storage_metrics.h"
#include "storage/tablet.h"
#include "storage/tablet_updates.h"

namespace starrocks {

TEST(CompactionManagerStatusTest, releases_task_lock_before_counting_candidates) {
    using namespace std::chrono_literals;
    CompactionManager manager;
    std::string status;
    std::promise<void> started;

    // Release the candidate lock before either future is destroyed, even on early exit.
    std::future<void> request;
    std::future<uint16_t> count;
    {
        // Simulate pick_candidate() holding the candidate lock while the HTTP request reads the status.
        std::lock_guard candidates_lock(manager._candidates_mutex);
        request = std::async(std::launch::async, [&] {
            started.set_value();
            manager.get_running_status(&status);
        });
        started.get_future().wait();
        EXPECT_EQ(std::future_status::timeout, request.wait_for(100ms));

        // A task count lookup must still make progress.
        count = std::async(std::launch::async, [&] { return manager.running_tasks_num(); });
        EXPECT_EQ(std::future_status::ready, count.wait_for(5s));
    }
    EXPECT_EQ(0, count.get());
    request.get();
    EXPECT_NE(std::string::npos, status.find("\"candidate_num\": 0"));
}

class CompactionManagerTest : public testing::Test {
    CompactionTestGuard<config::min_cumulative_compaction_num_singleton_deltas, config::max_compaction_concurrency,
                        config::enable_event_based_compaction_framework,
                        config::vertical_compaction_max_columns_per_group, config::storage_root_path,
                        config::max_compaction_candidate_num, config::cumulative_compaction_num_threads_per_disk,
                        config::base_compaction_num_threads_per_disk>
            _config_guard;

public:
    void SetUp() override {
        config::min_cumulative_compaction_num_singleton_deltas = 2;
        config::max_compaction_concurrency = 10;
        config::enable_event_based_compaction_framework = false;
        config::vertical_compaction_max_columns_per_group = 5;

        // The config regression runs this fixture from another suite, possibly in a parallel process.
        butil::FilePath dir;
        ASSERT_TRUE(butil::CreateNewTempDirectory("compaction_manager_test_", &dir));
        _test_dir = dir.value();
        config::storage_root_path = _test_dir;
        std::vector<StorePath> paths;
        paths.emplace_back(config::storage_root_path);

        starrocks::EngineOptions options;
        options.store_paths = paths;
        options.compaction_mem_tracker = _compaction_mem_tracker.get();
        if (_engine == nullptr) {
            Status s = starrocks::StorageEngine::open(options, &_engine);
            ASSERT_TRUE(s.ok()) << s.to_string();
        }

        _schema_hash_path = fmt::format("{}/data/0/12345/1111", config::storage_root_path);
        ASSERT_OK(fs::create_directories(_schema_hash_path));

        _metadata_mem_tracker = std::make_unique<MemTracker>(-1);
        _mem_pool = std::make_unique<MemPool>();

        _compaction_mem_tracker = std::make_unique<MemTracker>(-1);
    }

    void TearDown() override {
        if (_engine) {
            _engine->stop();
            delete _engine;
            _engine = nullptr;
        }
        if (!_test_dir.empty()) {
            ASSERT_TRUE(fs::remove_all(_test_dir).ok());
        }
    }

protected:
    std::string _test_dir;
    StorageEngine* _engine = nullptr;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::string _schema_hash_path;
    std::unique_ptr<MemTracker> _metadata_mem_tracker;
    std::unique_ptr<MemTracker> _compaction_mem_tracker;
    std::unique_ptr<MemPool> _mem_pool;
};

TEST(CompactionManagerConfigTest, restores_settings_between_cases) {
    struct Probe final : CompactionManagerTest {
        void TestBody() override {}
    };
    CompactionTestGuard<config::enable_event_based_compaction_framework,
                        config::min_cumulative_compaction_num_singleton_deltas, config::max_compaction_candidate_num>
            guard;
    config::enable_event_based_compaction_framework = false;
    config::min_cumulative_compaction_num_singleton_deltas = 7;
    config::max_compaction_candidate_num = 37;
    const auto root = config::storage_root_path;
    {
        Probe fixture;
        fixture.SetUp();
        EXPECT_EQ(2, config::min_cumulative_compaction_num_singleton_deltas);
        config::max_compaction_candidate_num = 10;
        fixture.TearDown();
    }
    EXPECT_FALSE(config::enable_event_based_compaction_framework);
    EXPECT_EQ(7, config::min_cumulative_compaction_num_singleton_deltas);
    EXPECT_EQ(37, config::max_compaction_candidate_num);
    EXPECT_EQ(root, config::storage_root_path);

    // Model a fatal assertion returning before explicit cleanup.
    [] {
        Probe fixture;
        config::enable_event_based_compaction_framework = true;
        return;
    }();
    EXPECT_FALSE(config::enable_event_based_compaction_framework);
}

TEST_F(CompactionManagerTest, test_candidates) {
    std::vector<CompactionCandidate> candidates;
    DataDir data_dir("./data_dir");
    for (int i = 0; i <= 10; i++) {
        TabletSharedPtr tablet = std::make_shared<Tablet>(DUP_KEYS);
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        tablet->set_tablet_state(TABLET_RUNNING);

        // for i == 9 and i == 10, compaction scores are equal
        CompactionCandidate candidate;
        candidate.tablet = tablet;
        if (i == 10) {
            candidate.score = 10;
        } else {
            candidate.score = 1 + i;
        }
        candidates.push_back(candidate);
    }

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(candidates.begin(), candidates.end(), g);

    _engine->compaction_manager()->update_candidates(candidates);

    {
        ASSERT_EQ(11, _engine->compaction_manager()->candidates_size());
        CompactionCandidate candidate_1;
        _engine->compaction_manager()->pick_candidate(&candidate_1);
        ASSERT_EQ(9, candidate_1.tablet->tablet_id());
        CompactionCandidate candidate_2;
        _engine->compaction_manager()->pick_candidate(&candidate_2);
        ASSERT_EQ(10, candidate_2.tablet->tablet_id());
        ASSERT_EQ(candidate_1.score, candidate_2.score);
        double last_score = candidate_2.score;
        while (true) {
            CompactionCandidate candidate;
            auto valid = _engine->compaction_manager()->pick_candidate(&candidate);
            if (!valid) {
                break;
            }
            ASSERT_LE(candidate.score, last_score);
            last_score = candidate.score;
        }
    }
}

TEST_F(CompactionManagerTest, test_candidates_exceede) {
    const auto saved_limit = config::max_compaction_candidate_num;
    config::max_compaction_candidate_num = 10;
    std::vector<CompactionCandidate> candidates;
    DataDir data_dir("./data_dir");
    for (int i = 0; i < 20; i++) {
        TabletSharedPtr tablet = std::make_shared<Tablet>(DUP_KEYS);
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        tablet->set_tablet_state(TABLET_RUNNING);

        CompactionCandidate candidate;
        candidate.tablet = tablet;
        candidate.score = i;
        candidates.push_back(candidate);
    }

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(candidates.begin(), candidates.end(), g);

    _engine->compaction_manager()->update_candidates(candidates);

    config::max_compaction_candidate_num = saved_limit;
    {
        ASSERT_EQ(10, _engine->compaction_manager()->candidates_size());
        CompactionCandidate candidate_1;
        _engine->compaction_manager()->pick_candidate(&candidate_1);
        ASSERT_EQ(19, candidate_1.tablet->tablet_id());
    }
}

TEST_F(CompactionManagerTest, test_disable_compaction) {
    std::vector<CompactionCandidate> candidates;
    DataDir data_dir("./data_dir");
    for (int i = 0; i < 10; i++) {
        TabletSharedPtr tablet = std::make_shared<Tablet>(DUP_KEYS);
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet_meta->TEST_set_table_id(1);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        tablet->set_tablet_state(TABLET_RUNNING);

        CompactionCandidate candidate;
        candidate.tablet = tablet;
        candidate.score = i;
        candidate.type = BASE_COMPACTION;
        candidates.push_back(candidate);
    }

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(candidates.begin(), candidates.end(), g);

    _engine->compaction_manager()->update_candidates(candidates);

    _engine->compaction_manager()->disable_table_compaction(1, UnixSeconds() + 5);

    {
        int64_t valid_condidates = 0;
        while (true) {
            CompactionCandidate candidate;
            auto valid = _engine->compaction_manager()->pick_candidate(&candidate);
            if (!valid) {
                break;
            }
            ++valid_condidates;
        }
        ASSERT_EQ(0, valid_condidates);
    }
}

class MockCompactionTask : public CompactionTask {
public:
    MockCompactionTask() : CompactionTask(HORIZONTAL_COMPACTION) {}

    ~MockCompactionTask() override = default;

    void run() override { return; }

    Status run_impl() override { return Status::OK(); }
};

class MockWaitCompactionTask : public CompactionTask {
public:
    MockWaitCompactionTask(std::mutex& mutex, std::condition_variable& cv, bool& notified)
            : CompactionTask(HORIZONTAL_COMPACTION), _mutex(mutex), _cv(cv), _notified(notified) {}

    ~MockWaitCompactionTask() override = default;

    void run() override {
        // wait for condition variable
        std::unique_lock<std::mutex> lock(_mutex);
        _cv.wait(lock, [this] { return _notified; });
        return;
    }

    Status run_impl() override { return Status::OK(); }

private:
    std::mutex& _mutex;
    std::condition_variable& _cv;
    bool& _notified;
};

class MockTablet : public Tablet {
public:
    MockTablet() : Tablet(DUP_KEYS) {}
    MOCK_METHOD(std::shared_ptr<CompactionTask>, create_compaction_task, (), (override));
};

TEST_F(CompactionManagerTest, allocation_failure_runs_failure_callback_and_unregisters_task) {
    class FailedTask final : public CompactionTask {
    public:
        FailedTask() : CompactionTask(HORIZONTAL_COMPACTION) {}
        Status run_impl() override { return Status::MemoryAllocFailed("page compression"); }
    };
    auto tablet = std::make_shared<Tablet>(DUP_KEYS);
    auto meta = std::make_shared<TabletMeta>();
    meta->set_tablet_id(12345);
    tablet->set_tablet_meta(meta);
    tablet->set_data_dir(_engine->get_stores()[0]);
    FailedTask task;
    task.set_tablet(tablet);
    task.set_compaction_type(CUMULATIVE_COMPACTION);
    auto& failures = StorageMetrics::instance()->cumulative_compaction_request_failed;
    const auto before = failures.value();

    task.start();

    EXPECT_EQ(COMPACTION_FAILED, task.compaction_task_state());
    EXPECT_EQ(TStatusCode::MEM_ALLOC_FAILED, tablet->last_cumu_compaction_failure_status());
    EXPECT_GT(tablet->last_cumu_compaction_failure_time(), 0);
    EXPECT_EQ(before + 1, failures.value());
    EXPECT_FALSE(_engine->compaction_manager()->has_running_task(tablet));
}

TEST_F(CompactionManagerTest, releases_disk_slot_on_exception_cancellation_and_rejection) {
    ScopedUpdater catch_exceptions(config::enable_threadpool_catch_task_exception, true);
    auto tablet = std::make_shared<MockTablet>();
    auto meta = std::make_shared<TabletMeta>();
    meta->set_tablet_id(12345);
    tablet->set_tablet_meta(meta);
    auto* dir = _engine->get_stores()[0];
    tablet->set_data_dir(dir);
    EXPECT_CALL(*tablet, create_compaction_task()).WillOnce(testing::Throw(std::bad_alloc()));

    auto* manager = _engine->compaction_manager();
    manager->init_max_task_num(1);
    manager->schedule();
    manager->submit_compaction_task({tablet, BASE_COMPACTION});
    manager->TEST_get_compaction_thread_pool()->wait();
    EXPECT_EQ(0, manager->running_base_tasks_num_for_dir(dir));

    // Cancel before the worker runs, as in a pool shutdown with queued tasks.
    {
        auto* sync = SyncPoint::GetInstance();
        sync->SetCallBack("ThreadPool::do_submit:replace_task", [caller = std::this_thread::get_id()](void* arg) {
            if (std::this_thread::get_id() == caller) {
                auto& task = *static_cast<std::shared_ptr<Runnable>*>(arg);
                task->cancel();
                task = std::make_shared<CancellableRunnable>([] {}, [] {});
            }
        });
        sync->EnableProcessing();
        DeferOp clear([&] {
            sync->DisableProcessing();
            sync->ClearCallBack("ThreadPool::do_submit:replace_task");
        });
        manager->submit_compaction_task({tablet, CUMULATIVE_COMPACTION});
        manager->TEST_get_compaction_thread_pool()->wait();
        EXPECT_EQ(0, manager->running_cumulative_tasks_num_for_dir(dir));
    }

    // A rejected submission has no worker to release its slot.
    manager->stop();
    manager->submit_compaction_task({tablet, CUMULATIVE_COMPACTION});
    EXPECT_EQ(0, manager->running_cumulative_tasks_num_for_dir(dir));
}

TEST_F(CompactionManagerTest, allocation_exception_in_run_impl_and_logging_fails_task_without_abort) {
    class ThrowingTask final : public CompactionTask {
    public:
        ThrowingTask() : CompactionTask(HORIZONTAL_COMPACTION) {}
        Status run_impl() override { throw std::bad_alloc(); }
    };
    class StubTablet final : public Tablet {
    public:
        explicit StubTablet(std::shared_ptr<CompactionTask> task) : Tablet(DUP_KEYS), _task(std::move(task)) {}
        std::shared_ptr<CompactionTask> create_compaction_task() override {
            ++create_calls;
            return std::move(_task);
        }
        int create_calls = 0;

    private:
        std::shared_ptr<CompactionTask> _task;
    };

    // Exercise the production default where an unhandled exception terminates the worker.
    ScopedUpdater catch_exceptions(config::enable_threadpool_catch_task_exception, false);
    auto* manager = _engine->compaction_manager();
    manager->init_max_task_num(1);
    manager->schedule();

    auto* dir = _engine->get_stores()[0];
    auto& failures = StorageMetrics::instance()->cumulative_compaction_request_failed;

    for (bool fail_finish_log : {false, true}) {
        auto task = std::make_shared<ThrowingTask>();
        auto tablet = std::make_shared<StubTablet>(task);
        auto meta = std::make_shared<TabletMeta>();
        meta->set_tablet_id(fail_finish_log ? 12347 : 12346);
        tablet->set_tablet_meta(meta);
        tablet->set_data_dir(dir);

        task->set_tablet(tablet);
        task->set_compaction_type(CUMULATIVE_COMPACTION);

        auto* sync = SyncPoint::GetInstance();
        DeferOp clear_sync([&] {
            if (fail_finish_log) {
                sync->DisableProcessing();
                sync->ClearCallBack("CompactionTask::run:before_finish_log");
            }
        });
        if (fail_finish_log) {
            sync->SetCallBack("CompactionTask::run:before_finish_log", [](void*) { throw std::bad_alloc(); });
            sync->EnableProcessing();
        }

        const auto before = failures.value();
        manager->submit_compaction_task({tablet, CUMULATIVE_COMPACTION});
        manager->TEST_get_compaction_thread_pool()->wait();

        EXPECT_EQ(1, tablet->create_calls);
        EXPECT_EQ(COMPACTION_FAILED, task->compaction_task_state());
        EXPECT_EQ(TStatusCode::MEM_ALLOC_FAILED, tablet->last_cumu_compaction_failure_status());
        EXPECT_GT(tablet->last_cumu_compaction_failure_time(), 0);
        EXPECT_EQ(before + 1, failures.value());
        EXPECT_FALSE(manager->has_running_task(tablet));
        EXPECT_EQ(0, manager->running_cumulative_tasks_num_for_dir(dir));
    }

    // Preserve an enclosing TRY_CATCH_BAD_ALLOC handler.
    {
        auto tablet = std::make_shared<Tablet>(DUP_KEYS);
        auto meta = std::make_shared<TabletMeta>();
        meta->set_tablet_id(12348);
        tablet->set_tablet_meta(meta);
        tablet->set_data_dir(dir);
        ThrowingTask task;
        task.set_tablet(tablet);
        task.set_compaction_type(CUMULATIVE_COMPACTION);
        SCOPED_SET_CATCHED(true);
        EXPECT_THROW(task.start(), std::bad_alloc);
        EXPECT_EQ(COMPACTION_FAILED, task.compaction_task_state());
        EXPECT_FALSE(manager->has_running_task(tablet));
    }
}

TEST_F(CompactionManagerTest, test_update_task_num) {
    std::vector<CompactionCandidate> candidates;
    DataDir data_dir("./data_dir");
    std::mutex shared_mutex;
    std::condition_variable shared_cv;
    bool shared_notified = false;

    for (int i = 0; i < 10; i++) {
        std::shared_ptr<MockTablet> tablet = std::make_shared<MockTablet>();
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet_meta->TEST_set_table_id(4);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        tablet->set_tablet_state(TABLET_RUNNING);
        auto mock_task = std::make_shared<MockWaitCompactionTask>(shared_mutex, shared_cv, shared_notified);
        mock_task->set_compaction_type(i % 2 == 0 || i == 1 ? BASE_COMPACTION : CUMULATIVE_COMPACTION);
        EXPECT_CALL(*tablet, create_compaction_task())
                .Times(testing::AtLeast(1))
                .WillRepeatedly(testing::Return(mock_task));

        CompactionCandidate candidate;
        candidate.tablet = tablet;
        candidate.score = i;
        candidate.type = i % 2 == 0 ? BASE_COMPACTION : CUMULATIVE_COMPACTION;
        candidates.push_back(candidate);
    }

    _engine->compaction_manager()->init_max_task_num(10);
    _engine->compaction_manager()->schedule();

    for (auto& candidate : candidates) {
        _engine->compaction_manager()->submit_compaction_task(candidate);
    }

    ASSERT_EQ(5, _engine->compaction_manager()->running_base_tasks_num_for_dir(&data_dir));
    ASSERT_EQ(5, _engine->compaction_manager()->running_cumulative_tasks_num_for_dir(&data_dir));

    {
        std::unique_lock<std::mutex> lock(shared_mutex);
        shared_notified = true;
    }
    shared_cv.notify_all();

    _engine->compaction_manager()->TEST_get_compaction_thread_pool()->wait();

    ASSERT_EQ(0, _engine->compaction_manager()->running_base_tasks_num_for_dir(&data_dir));
    ASSERT_EQ(0, _engine->compaction_manager()->running_cumulative_tasks_num_for_dir(&data_dir));
}

TEST_F(CompactionManagerTest, test_disable_compaction_execute) {
    std::vector<CompactionCandidate> candidates;
    DataDir data_dir("./data_dir");
    for (int i = 0; i < 10; i++) {
        std::shared_ptr<MockTablet> tablet = std::make_shared<MockTablet>();
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet_meta->TEST_set_table_id(4);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        tablet->set_tablet_state(TABLET_RUNNING);
        auto mock_task = std::make_shared<MockCompactionTask>();
        mock_task->set_compaction_type(i % 2 == 0 || i == 1 ? BASE_COMPACTION : CUMULATIVE_COMPACTION);
        EXPECT_CALL(*tablet, create_compaction_task())
                .Times(testing::AtLeast(1))
                .WillRepeatedly(testing::Return(mock_task));

        CompactionCandidate candidate;
        candidate.tablet = tablet;
        candidate.score = i;
        candidate.type = i % 2 == 0 ? BASE_COMPACTION : CUMULATIVE_COMPACTION;
        candidates.push_back(candidate);
    }

    _engine->compaction_manager()->disable_table_compaction(4, UnixSeconds() + 5);

    _engine->compaction_manager()->init_max_task_num(10);
    _engine->compaction_manager()->schedule();

    for (auto& candidate : candidates) {
        _engine->compaction_manager()->submit_compaction_task(candidate);
    }

    _engine->compaction_manager()->TEST_get_compaction_thread_pool()->wait();
}

TEST_F(CompactionManagerTest, test_remove_disable_compaction) {
    std::vector<CompactionCandidate> candidates;
    DataDir data_dir("./data_dir");
    for (int i = 0; i < 10; i++) {
        TabletSharedPtr tablet = std::make_shared<Tablet>(DUP_KEYS);
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet_meta->TEST_set_table_id(2);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        tablet->set_tablet_state(TABLET_RUNNING);

        CompactionCandidate candidate;
        candidate.tablet = tablet;
        candidate.score = i;
        candidate.type = BASE_COMPACTION;
        candidates.push_back(candidate);
    }

    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(candidates.begin(), candidates.end(), g);

    _engine->compaction_manager()->update_candidates(candidates);

    _engine->compaction_manager()->disable_table_compaction(2, UnixSeconds());

    sleep(1);

    {
        int64_t valid_condidates = 0;
        while (true) {
            CompactionCandidate candidate;
            auto valid = _engine->compaction_manager()->pick_candidate(&candidate);
            if (!valid) {
                break;
            }
            ++valid_condidates;
        }
        ASSERT_EQ(10, valid_condidates);
    }
}

TEST_F(CompactionManagerTest, test_compaction_tasks) {
    std::vector<TabletSharedPtr> tablets;
    std::vector<std::shared_ptr<MockCompactionTask>> tasks;
    DataDir data_dir("./data_dir");
    // generate compaction task
    config::max_compaction_concurrency = 2;
    config::cumulative_compaction_num_threads_per_disk = config::max_compaction_concurrency;
    for (int i = 0; i < config::max_compaction_concurrency + 1; i++) {
        TabletSharedPtr tablet = std::make_shared<Tablet>(DUP_KEYS);
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        std::unique_ptr<CompactionContext> compaction_context = std::make_unique<CompactionContext>();
        compaction_context->policy = std::make_unique<DefaultCumulativeBaseCompactionPolicy>(tablet.get());
        tablet->set_compaction_context(compaction_context);
        tablets.push_back(tablet);
        std::shared_ptr<MockCompactionTask> task = std::make_shared<MockCompactionTask>();
        task->set_tablet(tablet);
        task->set_task_id(i);
        task->set_compaction_type(CUMULATIVE_COMPACTION);
        tasks.emplace_back(std::move(task));
    }

    _engine->compaction_manager()->init_max_task_num(config::max_compaction_concurrency);

    for (int i = 0; i < config::max_compaction_concurrency; i++) {
        bool ret = _engine->compaction_manager()->register_task(tasks[i].get());
        ASSERT_TRUE(ret);
    }

    ASSERT_EQ(config::max_compaction_concurrency, _engine->compaction_manager()->running_tasks_num());

    _engine->compaction_manager()->clear_tasks();
    ASSERT_EQ(0, _engine->compaction_manager()->running_tasks_num());

    config::cumulative_compaction_num_threads_per_disk = 1;
    for (int i = 0; i < config::max_compaction_concurrency; i++) {
        bool ret = _engine->compaction_manager()->register_task(tasks[i].get());
        ASSERT_TRUE(ret);
    }
    ASSERT_EQ(config::max_compaction_concurrency, _engine->compaction_manager()->running_tasks_num());
    _engine->compaction_manager()->clear_tasks();
    ASSERT_EQ(0, _engine->compaction_manager()->running_tasks_num());

    config::cumulative_compaction_num_threads_per_disk = 4;
    for (int i = 0; i < 1; i++) {
        bool ret = _engine->compaction_manager()->register_task(tasks[i].get());
        ASSERT_TRUE(ret);
    }

    _engine->compaction_manager()->clear_tasks();

    config::base_compaction_num_threads_per_disk = 4;
    for (int i = 0; i < 1; i++) {
        tasks[i]->set_compaction_type(BASE_COMPACTION);
        bool ret = _engine->compaction_manager()->register_task(tasks[i].get());
        ASSERT_TRUE(ret);
    }
}

TEST_F(CompactionManagerTest, test_next_compaction_task_id) {
    uint64_t start_task_id = _engine->compaction_manager()->next_compaction_task_id();
    ASSERT_LT(0, start_task_id);
}

TEST_F(CompactionManagerTest, test_compaction_parallel) {
    std::vector<TabletSharedPtr> tablets;
    std::vector<std::shared_ptr<MockCompactionTask>> tasks;
    DataDir data_dir("./data_dir");
    // generate compaction task
    config::max_compaction_concurrency = 10;
    int tablet_num = 3;
    int task_id = 0;
    // each tablet has 3 compaction tasks
    for (int i = 0; i < tablet_num; i++) {
        TabletSharedPtr tablet = std::make_shared<Tablet>(DUP_KEYS);
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->set_tablet_id(i);
        tablet->set_tablet_meta(tablet_meta);
        tablet->set_data_dir(&data_dir);
        std::unique_ptr<CompactionContext> compaction_context = std::make_unique<CompactionContext>();
        compaction_context->policy = std::make_unique<DefaultCumulativeBaseCompactionPolicy>(tablet.get());
        tablet->set_compaction_context(compaction_context);
        tablets.push_back(tablet);

        // create base compaction
        std::shared_ptr<MockCompactionTask> task = std::make_shared<MockCompactionTask>();
        task->set_tablet(tablet);
        task->set_task_id(task_id++);
        task->set_compaction_type(BASE_COMPACTION);
        tasks.emplace_back(std::move(task));

        // create cumulative compaction1
        task = std::make_shared<MockCompactionTask>();
        task->set_tablet(tablet);
        task->set_task_id(task_id++);
        task->set_compaction_type(CUMULATIVE_COMPACTION);
        tasks.emplace_back(std::move(task));

        // create cumulative compaction2
        task = std::make_shared<MockCompactionTask>();
        task->set_tablet(tablet);
        task->set_task_id(task_id++);
        task->set_compaction_type(CUMULATIVE_COMPACTION);
        tasks.emplace_back(std::move(task));
    }

    _engine->compaction_manager()->init_max_task_num(config::max_compaction_concurrency);

    for (int i = 0; i < 9; i++) {
        bool ret = _engine->compaction_manager()->register_task(tasks[i].get());
        ASSERT_TRUE(ret);
    }

    ASSERT_EQ(9, _engine->compaction_manager()->running_tasks_num());

    _engine->compaction_manager()->clear_tasks();
    ASSERT_EQ(0, _engine->compaction_manager()->running_tasks_num());
}

TEST_F(CompactionManagerTest, test_compaction_update_thread_pool_num) {
    config::max_compaction_concurrency = 10;
    config::cumulative_compaction_num_threads_per_disk = 2;
    config::base_compaction_num_threads_per_disk = 2;
    _engine->compaction_manager()->set_max_compaction_concurrency(config::max_compaction_concurrency);
    int32_t compaction_concurrency = _engine->compaction_manager()->compute_max_compaction_task_num();
    EXPECT_EQ(4, compaction_concurrency);

    config::cumulative_compaction_num_threads_per_disk = 0;
    config::base_compaction_num_threads_per_disk = 0;
    _engine->compaction_manager()->set_max_compaction_concurrency(config::max_compaction_concurrency);
    compaction_concurrency = _engine->compaction_manager()->compute_max_compaction_task_num();
    EXPECT_EQ(0, compaction_concurrency);

    config::cumulative_compaction_num_threads_per_disk = -1;
    config::base_compaction_num_threads_per_disk = -1;
    _engine->compaction_manager()->set_max_compaction_concurrency(config::max_compaction_concurrency);
    compaction_concurrency = _engine->compaction_manager()->compute_max_compaction_task_num();
    EXPECT_EQ(5, compaction_concurrency);

    _engine->compaction_manager()->init_max_task_num(compaction_concurrency);
    _engine->compaction_manager()->schedule();
    EXPECT_EQ(5, _engine->compaction_manager()->TEST_get_compaction_thread_pool()->max_threads());

    _engine->compaction_manager()->update_max_threads(3);
    EXPECT_EQ(3, _engine->compaction_manager()->TEST_get_compaction_thread_pool()->max_threads());
    EXPECT_EQ(3, _engine->compaction_manager()->max_task_num());

    _engine->compaction_manager()->update_max_threads(0);
    EXPECT_EQ(3, _engine->compaction_manager()->TEST_get_compaction_thread_pool()->max_threads());
    EXPECT_EQ(0, _engine->compaction_manager()->max_task_num());

    _engine->compaction_manager()->update_max_threads(-1);
    EXPECT_EQ(5, _engine->compaction_manager()->TEST_get_compaction_thread_pool()->max_threads());
    EXPECT_EQ(5, _engine->compaction_manager()->max_task_num());
}

TEST_F(CompactionManagerTest, test_get_compaction_status) {
    auto tablet_meta = std::make_shared<TabletMeta>();
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto schema = std::make_shared<const TabletSchema>(schema_pb);
    tablet_meta->set_tablet_schema(schema);
    DataDir data_dir("./data_dir");
    auto tablet = Tablet::create_tablet_from_meta(tablet_meta, &data_dir);
    tablet_meta->set_tablet_id(0);
    auto compaction_context = std::make_unique<CompactionContext>();
    compaction_context->policy = std::make_unique<DefaultCumulativeBaseCompactionPolicy>(tablet.get());
    tablet->set_compaction_context(compaction_context);

    std::vector<RowsetSharedPtr> mock_rowsets;
    auto rs_meta_pb = std::make_unique<RowsetMetaPB>();
    rs_meta_pb->set_rowset_id("123");
    rs_meta_pb->set_start_version(0);
    rs_meta_pb->set_end_version(1);
    auto rowset_meta = std::make_shared<RowsetMeta>(rs_meta_pb);
    auto rowset = std::make_shared<Rowset>(schema, "", rowset_meta, data_dir.get_meta());
    mock_rowsets.emplace_back(rowset);

    // generate compaction task
    auto task = std::make_shared<MockCompactionTask>();
    task->set_tablet(tablet);
    task->set_task_id(1);
    task->set_compaction_type(CUMULATIVE_COMPACTION);
    task->set_input_rowsets(std::move(mock_rowsets));

    _engine->compaction_manager()->init_max_task_num(10);
    bool ret = _engine->compaction_manager()->register_task(task.get());
    ASSERT_TRUE(ret);
    ASSERT_EQ(1, _engine->compaction_manager()->running_tasks_num());

    std::string compaction_status;
    tablet->get_compaction_status(&compaction_status);
    ASSERT_TRUE(compaction_status.find("\"compaction_status\": \"RUNNING\"") != std::string::npos);
    ASSERT_TRUE(compaction_status.find("\"rowset_id\": \"123\"") != std::string::npos);

    _engine->compaction_manager()->clear_tasks();
    ASSERT_EQ(0, _engine->compaction_manager()->running_tasks_num());
}

} // namespace starrocks
