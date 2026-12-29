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

#include "http/action/update_config_action.h"

#include <gtest/gtest.h>

#include "agent/agent_server.h"
#include "cache/datacache.h"
#include "cache/disk_cache/starcache_engine.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "fs/fs_util.h"
#include "gen_cpp/Types_types.h"
#include "runtime/exec_env.h"
#include "storage/lake/compaction_scheduler.h"
#include "storage/lake/tablet_manager.h"
#include "storage/persistent_index_load_executor.h"
#include "storage/storage_engine.h"
#include "storage/update_manager.h"
#include "storage/utils.h"
#include "testutil/assert.h"
#include "testutil/scoped_updater.h"
#include "testutil/sync_point.h"
#include "util/bthreads/executor.h"
#include "util/scoped_cleanup.h"

namespace starrocks {

class UpdateConfigActionTest : public testing::Test {
public:
    UpdateConfigActionTest() = default;
    ~UpdateConfigActionTest() override = default;

    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(UpdateConfigActionTest, update_datacache_config) {
    SCOPED_UPDATE(bool, config::enable_datacache_disk_auto_adjust, false);
    const std::string cache_dir = "./block_cache_for_update_config";
    ASSERT_TRUE(fs::create_directories(cache_dir).ok());

    auto cache = std::make_shared<StarCacheEngine>();
    DiskCacheOptions options = TestCacheUtils::create_simple_options(256 * KB, 0);
    options.dir_spaces.push_back({.path = cache_dir, .size = 50 * MB});
    ASSERT_OK(cache->init(options));
    DataCache::GetInstance()->set_local_disk_cache(cache);

    UpdateConfigAction action(ExecEnv::GetInstance());

    // update disk size
    ASSERT_ERROR(action.update_config("datacache_disk_size", "-200"));
    ASSERT_OK(action.update_config("datacache_disk_size", "100000000"));
    // update inline cache limit
    ASSERT_OK(action.update_config("datacache_inline_item_count_limit", "260344"));
    // update lru shard refill
    ASSERT_OK(action.update_config("datacache_lru_shard_evict_fallback_enable", "false"));
    ASSERT_OK(action.update_config("datacache_lru_shard_refill_low_watermark_percent", "30"));
    ASSERT_OK(action.update_config("datacache_lru_shard_refill_high_watermark_percent", "60"));
    ASSERT_ERROR(action.update_config("datacache_lru_shard_refill_low_watermark_percent", "80"));
    ASSERT_ERROR(action.update_config("datacache_lru_shard_refill_high_watermark_percent", "101"));

    std::vector<DirSpace> spaces;
    cache->disk_spaces(&spaces);
    ASSERT_EQ(spaces.size(), 1);
    ASSERT_EQ(spaces[0].size, 100000000);

    fs::remove_all(cache_dir).ok();
}

TEST_F(UpdateConfigActionTest, test_update_pindex_load_thread_pool_num_max) {
    UpdateConfigAction action(ExecEnv::GetInstance());

    ASSERT_OK(action.update_config("pindex_load_thread_pool_num_max", "16"));

    auto* load_pool = StorageEngine::instance()->update_manager()->get_pindex_load_executor()->TEST_get_load_pool();
    ASSERT_EQ(16, load_pool->max_threads());
}

TEST_F(UpdateConfigActionTest, test_update_number_tablet_writer_threads) {
    UpdateConfigAction action(ExecEnv::GetInstance());
    auto* executor =
            static_cast<bthreads::ThreadPoolExecutor*>(StorageEngine::instance()->async_delta_writer_executor());
    auto* pool = executor->get_thread_pool();

    {
        auto st = action.update_config("number_tablet_writer_threads", "8");
        CHECK_OK(st);
        ASSERT_EQ(8, pool->max_threads());
    }

    {
        auto st = action.update_config("number_tablet_writer_threads", "0");
        CHECK_OK(st);
        // Ask the same helper the hook uses rather than restating its formula: 0 means "derive from
        // the core count", and that derivation has a floor of 16, so a plain CpuInfo::num_cores() / 2
        // only matches on hosts with at least 32 cores.
        ASSERT_EQ(caculate_delta_writer_thread_num(0), pool->max_threads());
    }
}

TEST_F(UpdateConfigActionTest, test_update_transaction_publish_version_worker_count) {
    UpdateConfigAction action(ExecEnv::GetInstance());

<<<<<<< HEAD
    auto st = action.update_config("transaction_publish_version_worker_count", "8");
    CHECK_OK(st);
    ASSERT_EQ(8, ExecEnv::GetInstance()->put_aggregate_metadata_thread_pool()->max_threads());
=======
    const int32_t size = default_capacity + 4;
    ASSERT_OK(registry->update_config("arrow_io_thread_pool_size", std::to_string(size)));
    EXPECT_EQ(size, arrow::io::GetIOThreadPoolCapacity());

    // An out-of-range value is rejected and rolled back, and the pool keeps its size.
    for (const std::string& value : {std::string("-1"), std::to_string(kMaxArrowIOThreadPoolSize + 1)}) {
        EXPECT_TRUE(registry->update_config("arrow_io_thread_pool_size", value).is_invalid_argument()) << value;
        EXPECT_EQ(size, config::arrow_io_thread_pool_size) << value;
        EXPECT_EQ(size, arrow::io::GetIOThreadPoolCapacity()) << value;
    }

    // 0 goes back to the size Arrow chose for itself.
    ASSERT_OK(registry->update_config("arrow_io_thread_pool_size", "0"));
    EXPECT_EQ(default_capacity, arrow::io::GetIOThreadPoolCapacity());
}

TEST_F(ConfigUpdateHooksTest, test_update_transaction_publish_version_worker_count) {
    auto* publish_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::PUBLISH_VERSION);
    ASSERT_NE(nullptr, publish_pool);
    auto* put_metadata_pool = _runtime_env->put_aggregate_metadata_thread_pool();
    ASSERT_NE(nullptr, put_metadata_pool);

    auto* registry = ConfigUpdateRegistry::instance();
    const int32_t orig_config = config::transaction_publish_version_worker_count;
    const int orig_publish_threads = publish_pool->max_threads();
    const int orig_put_metadata_threads = put_metadata_pool->max_threads();
    DeferOp restore([&]() {
        CHECK_OK(registry->update_config("transaction_publish_version_worker_count", std::to_string(orig_config)));
        CHECK_OK(publish_pool->update_max_threads(orig_publish_threads));
        CHECK_OK(put_metadata_pool->update_max_threads(orig_put_metadata_threads));
    });

    ASSERT_OK(registry->update_config("transaction_publish_version_worker_count", "8"));
    EXPECT_EQ(8, publish_pool->max_threads());
    EXPECT_EQ(8, put_metadata_pool->max_threads());

    // 0 goes back to the number of cores, as at startup.
    const int cores = CpuInfo::num_cores();
    ASSERT_OK(registry->update_config("transaction_publish_version_worker_count", "0"));
    EXPECT_EQ(cores, publish_pool->max_threads());
    EXPECT_EQ(cores, put_metadata_pool->max_threads());

    // -N is N times the cores for publish_version, and the number of cores for put_aggregate_metadata.
    ASSERT_OK(registry->update_config("transaction_publish_version_worker_count", "-2"));
    EXPECT_EQ(2 * cores, publish_pool->max_threads());
    EXPECT_EQ(cores, put_metadata_pool->max_threads());
>>>>>>> ec2e687 ([BugFix] Restore the publish thread count when transaction_publish_version_worker_count is set back to 0 (#88672))
}

TEST_F(UpdateConfigActionTest, test_update_tablet_meta_info_worker_count) {
    UpdateConfigAction action(ExecEnv::GetInstance());

    auto* thread_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::UPDATE_TABLET_META_INFO);
    ASSERT_NE(nullptr, thread_pool);

    auto st = action.update_config("update_tablet_meta_info_worker_count", "4");
    CHECK_OK(st);
    ASSERT_EQ(4, thread_pool->max_threads());

    st = action.update_config("update_tablet_meta_info_worker_count", "0");
    CHECK_OK(st);
    ASSERT_EQ(1, thread_pool->max_threads());
}

TEST_F(UpdateConfigActionTest, test_update_parallel_clone_task_per_path) {
    UpdateConfigAction action(ExecEnv::GetInstance());

    auto* thread_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::CLONE);
    ASSERT_NE(nullptr, thread_pool);

    auto st = action.update_config("parallel_clone_task_per_path", "4");
    CHECK_OK(st);

    int expected_max_threads = static_cast<int>(ExecEnv::GetInstance()->store_paths().size()) * 4;
    expected_max_threads = std::max(expected_max_threads, 2);
    ASSERT_EQ(expected_max_threads, thread_pool->max_threads());
}

TEST_F(UpdateConfigActionTest, test_update_parallel_clone_task_per_path_with_missing_clone_pool) {
    UpdateConfigAction action(ExecEnv::GetInstance());

    SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                          [](void* arg) { *(ThreadPool**)arg = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto st = action.update_config("parallel_clone_task_per_path", "4");
    CHECK_OK(st);
}

TEST_F(UpdateConfigActionTest, test_update_lake_metadata_fetch_thread_count) {
    UpdateConfigAction action(ExecEnv::GetInstance());

    auto* thread_pool = ExecEnv::GetInstance()->lake_metadata_fetch_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    ASSERT_EQ(std::max(1, config::lake_metadata_fetch_thread_count), thread_pool->max_threads());

    auto st = action.update_config("lake_metadata_fetch_thread_count", "8");
    CHECK_OK(st);
    ASSERT_EQ(8, thread_pool->max_threads());

    // Verify clamped to at least 1
    st = action.update_config("lake_metadata_fetch_thread_count", "0");
    CHECK_OK(st);
    ASSERT_EQ(1, thread_pool->max_threads());
}

TEST_F(UpdateConfigActionTest, test_update_compact_threads_rolls_back_rejected_value) {
    auto* tablet_manager = ExecEnv::GetInstance()->lake_tablet_manager();
    ASSERT_NE(nullptr, tablet_manager);
    auto* scheduler = tablet_manager->compaction_scheduler();
    auto old_config = config::compact_threads;
    SCOPED_CLEANUP({ config::compact_threads = old_config; });

    UpdateConfigAction action(ExecEnv::GetInstance());
    auto target = scheduler->_task_queues.target_size();
    ASSERT_OK(action.update_config("compact_threads", std::to_string(target)));

    auto st = action.update_config("compact_threads", "0");
    EXPECT_TRUE(st.is_invalid_argument()) << st;
    EXPECT_EQ(target, config::compact_threads);
    EXPECT_EQ(target, scheduler->_task_queues.target_size());
}

} // namespace starrocks
