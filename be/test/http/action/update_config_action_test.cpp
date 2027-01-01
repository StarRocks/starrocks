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

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <iterator>
#include <string>

#include "agent/agent_server.h"
#include "cache/datacache.h"
#include "cache/disk_cache/starcache_engine.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "common/config.h"
#include "fs/fs_util.h"
#ifdef USE_STAROS
#include "fslib/star_cache_configuration.h"
#endif
#include "gen_cpp/Types_types.h"
#include "runtime/exec_env.h"
#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"
#include "storage/lake/update_manager.h"
#include "storage/persistent_index_load_executor.h"
#include "storage/storage_engine.h"
#include "storage/update_manager.h"
#include "storage/utils.h"
#include "testutil/assert.h"
#include "testutil/scoped_updater.h"
#include "testutil/sync_point.h"
#include "util/bthreads/executor.h"
#include "util/cpu_info.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

#ifdef USE_STAROS
DECLARE_int64(fslib_s3_max_single_part_size);
DECLARE_int64(fslib_s3_min_upload_part_size);
DECLARE_int64(fslib_gs_max_single_part_size);
DECLARE_int64(fslib_azure_storage_max_single_part_size);
DECLARE_int64(fslib_azure_storage_min_upload_part_size);
#endif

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

TEST_F(UpdateConfigActionTest, test_update_lake_pk_preload_memory_limit_percent) {
    UpdateConfigAction action(ExecEnv::GetInstance());
    auto* update_mgr = ExecEnv::GetInstance()->lake_update_manager();
    ASSERT_NE(nullptr, update_mgr);
    const int64_t update_mem_limit = update_mgr->mem_tracker()->limit();
    const std::string saved_percent = std::to_string(config::lake_pk_preload_memory_limit_percent);
    DeferOp defer([&]() { CHECK_OK(action.update_config("lake_pk_preload_memory_limit_percent", saved_percent)); });

    ASSERT_OK(action.update_config("lake_pk_preload_memory_limit_percent", "50"));
    ASSERT_EQ(update_mem_limit * 50 / 100, update_mgr->update_state_mem_tracker()->limit());
    ASSERT_EQ(update_mem_limit * 50 / 100, update_mgr->compaction_state_mem_tracker()->limit());

    ASSERT_OK(action.update_config("lake_pk_preload_memory_limit_percent", "10"));
    ASSERT_EQ(update_mem_limit * 10 / 100, update_mgr->update_state_mem_tracker()->limit());
    ASSERT_EQ(update_mem_limit * 10 / 100, update_mgr->compaction_state_mem_tracker()->limit());
}

TEST_F(UpdateConfigActionTest, test_update_lake_pk_index_block_cache_limit_percent) {
    UpdateConfigAction action(ExecEnv::GetInstance());
    auto* update_mgr = ExecEnv::GetInstance()->lake_update_manager();
    ASSERT_NE(nullptr, update_mgr);
    const int64_t update_mem_limit = update_mgr->mem_tracker()->limit();
    const std::string saved_percent = std::to_string(config::lake_pk_index_block_cache_limit_percent);
    DeferOp defer([&]() { CHECK_OK(action.update_config("lake_pk_index_block_cache_limit_percent", saved_percent)); });

    ASSERT_OK(action.update_config("lake_pk_index_block_cache_limit_percent", "20"));
    ASSERT_EQ(update_mem_limit * 20 / 100, update_mgr->block_cache()->cache()->get_capacity());

    ASSERT_OK(action.update_config("lake_pk_index_block_cache_limit_percent", "5"));
    ASSERT_EQ(update_mem_limit * 5 / 100, update_mgr->block_cache()->cache()->get_capacity());
}

TEST_F(UpdateConfigActionTest, test_update_memory_limit_percent) {
    UpdateConfigAction action(ExecEnv::GetInstance());
    auto* global_env = GlobalEnv::GetInstance();
    const int64_t process_mem_limit = global_env->process_mem_limit();
    ASSERT_GT(process_mem_limit, 0);
    const std::string saved_percent = std::to_string(config::update_memory_limit_percent);
    DeferOp defer([&]() { CHECK_OK(action.update_config("update_memory_limit_percent", saved_percent)); });

    auto* update_mgr = ExecEnv::GetInstance()->lake_update_manager();
    ASSERT_NE(nullptr, update_mgr);
    ASSERT_EQ(global_env->update_mem_tracker(), update_mgr->mem_tracker());
    const int64_t preload_mem_percent = config::lake_pk_preload_memory_limit_percent;

    ASSERT_OK(action.update_config("update_memory_limit_percent", "30"));
    ASSERT_EQ(process_mem_limit * 30 / 100, global_env->update_mem_tracker()->limit());
    ASSERT_EQ(process_mem_limit * 30 / 100, StorageEngine::instance()->update_manager()->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 30 / 100, update_mgr->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 30 / 100 * preload_mem_percent / 100,
              update_mgr->compaction_state_mem_tracker()->limit());

    ASSERT_OK(action.update_config("update_memory_limit_percent", "50"));
    ASSERT_EQ(process_mem_limit * 50 / 100, global_env->update_mem_tracker()->limit());
    ASSERT_EQ(process_mem_limit * 50 / 100, StorageEngine::instance()->update_manager()->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 50 / 100, update_mgr->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 50 / 100 * preload_mem_percent / 100,
              update_mgr->compaction_state_mem_tracker()->limit());
}

TEST_F(UpdateConfigActionTest, test_update_load_sink_close_thread_pool_num_max) {
    UpdateConfigAction action(ExecEnv::GetInstance());
    auto* thread_pool = ExecEnv::GetInstance()->load_sink_close_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    const int32_t saved_max_threads = config::load_sink_close_thread_pool_num_max;
    DeferOp restore_pool([&]() {
        CHECK_OK(action.update_config("load_sink_close_thread_pool_num_max", std::to_string(saved_max_threads)));
    });

    // Exercise repeated increases and decreases through the same registry used by /api/update_config.
    for (int32_t max_threads : {2, 4, 1}) {
        ASSERT_OK(action.update_config("load_sink_close_thread_pool_num_max", std::to_string(max_threads)));
        EXPECT_EQ(max_threads, config::load_sink_close_thread_pool_num_max);
        EXPECT_EQ(max_threads, thread_pool->max_threads());
        EXPECT_EQ(thread_pool, ExecEnv::GetInstance()->load_sink_close_thread_pool());
    }

    // A zero-sized pool would strand queued closes. Invalid updates must preserve both the config and pool limit.
    for (const std::string value : {"0", "-1", "invalid", "2147483648"}) {
        SCOPED_TRACE(value);
        EXPECT_FALSE(action.update_config("load_sink_close_thread_pool_num_max", value).ok());
        EXPECT_EQ(1, config::load_sink_close_thread_pool_num_max);
        EXPECT_EQ(1, thread_pool->max_threads());
    }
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

    auto* publish_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::PUBLISH_VERSION);
    ASSERT_NE(nullptr, publish_pool);
    auto* put_metadata_pool = ExecEnv::GetInstance()->put_aggregate_metadata_thread_pool();
    ASSERT_NE(nullptr, put_metadata_pool);

    const int32_t orig_config = config::transaction_publish_version_worker_count;
    const int orig_publish_threads = publish_pool->max_threads();
    const int orig_put_metadata_threads = put_metadata_pool->max_threads();
    DeferOp restore([&]() {
        CHECK_OK(action.update_config("transaction_publish_version_worker_count", std::to_string(orig_config)));
        CHECK_OK(publish_pool->update_max_threads(orig_publish_threads));
        CHECK_OK(put_metadata_pool->update_max_threads(orig_put_metadata_threads));
    });

    ASSERT_OK(action.update_config("transaction_publish_version_worker_count", "8"));
    EXPECT_EQ(8, publish_pool->max_threads());
    EXPECT_EQ(8, put_metadata_pool->max_threads());

    // 0 goes back to the number of cores, as at startup.
    const int cores = CpuInfo::num_cores();
    ASSERT_OK(action.update_config("transaction_publish_version_worker_count", "0"));
    EXPECT_EQ(cores, publish_pool->max_threads());
    EXPECT_EQ(cores, put_metadata_pool->max_threads());

    // -N is N times the cores for publish_version, and the number of cores for put_aggregate_metadata.
    ASSERT_OK(action.update_config("transaction_publish_version_worker_count", "-2"));
    EXPECT_EQ(2 * cores, publish_pool->max_threads());
    EXPECT_EQ(cores, put_metadata_pool->max_threads());
}

TEST_F(UpdateConfigActionTest, test_update_tablet_meta_info_worker_count) {
    UpdateConfigAction action(ExecEnv::GetInstance());

<<<<<<< HEAD
=======
    auto* registry = ConfigUpdateRegistry::instance();
    const int32_t orig_config = config::pindex_major_compaction_num_threads;
    const int orig_threads = pool->max_threads();
    DeferOp restore([&]() {
        CHECK_OK(registry->update_config("pindex_major_compaction_num_threads", std::to_string(orig_config)));
        CHECK_OK(pool->update_max_threads(orig_threads));
    });

    const int default_threads = static_cast<int>(StorageEngine::instance()->get_store_num()) * 2;
    ASSERT_GE(default_threads, 2);
    // 0 and negative values go back to twice the number of stores, as at startup.
    for (const std::string value : {"0", "-1"}) {
        SCOPED_TRACE(value);
        ASSERT_OK(registry->update_config("pindex_major_compaction_num_threads", "7"));
        EXPECT_EQ(7, pool->max_threads());
        ASSERT_OK(registry->update_config("pindex_major_compaction_num_threads", value));
        EXPECT_EQ(default_threads, pool->max_threads());
    }
}

TEST_F(ConfigUpdateHooksTest, test_update_load_channel_rpc_thread_pool_num) {
    auto* pool = _load_channel_mgr->async_rpc_pool();
    ASSERT_NE(nullptr, pool);

    auto* registry = ConfigUpdateRegistry::instance();
    const int32_t orig_config = config::load_channel_rpc_thread_pool_num;
    DeferOp restore([&]() {
        CHECK_OK(registry->update_config("load_channel_rpc_thread_pool_num", std::to_string(orig_config)));
    });

    // Each value gives the limits a pool started with it has, whatever the limits were before.
    const int cores = CpuInfo::num_cores();
    const std::vector<std::pair<int, int>> value_and_max_threads = {{8, 8}, {-1, cores}, {8, 8}, {0, cores}, {3, 3},
                                                                    {1, 1}, {16, 16},    {2, 2}, {-1, cores}};
    for (const auto& [value, max_threads] : value_and_max_threads) {
        SCOPED_TRACE(value);
        EXPECT_OK(registry->update_config("load_channel_rpc_thread_pool_num", std::to_string(value)));
        EXPECT_EQ(value, config::load_channel_rpc_thread_pool_num);
        EXPECT_EQ(max_threads, pool->max_threads());
        EXPECT_EQ(std::min(5, max_threads), pool->_min_threads.load());
    }
}

TEST_F(ConfigUpdateHooksTest, test_update_transaction_publish_version_worker_count_without_put_metadata_pool) {
    auto* publish_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::PUBLISH_VERSION);
    ASSERT_NE(nullptr, publish_pool);
    // ~RuntimeEnv() clears the flag that all instances share. Set it back after `runtime_env` is destroyed, or no thread
    // of this process has a memory tracker any more and the tests that run later fail.
    DeferOp restore_is_init([is_init = RuntimeEnv::_is_init]() { RuntimeEnv::_is_init = is_init; });
    // An uninitialized RuntimeEnv has no put_aggregate_metadata pool, like a build without shared-data support.
    RuntimeEnv runtime_env;
    ASSERT_EQ(nullptr, runtime_env.put_aggregate_metadata_thread_pool());

    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    register_config_update_hooks(ExecEnv::GetInstance(), runtime_env, _load_channel_mgr.get(), nullptr);
    registry->set_ready();

    const int32_t orig_config = config::transaction_publish_version_worker_count;
    const int orig_publish_threads = publish_pool->max_threads();
    DeferOp restore([&]() {
        CHECK_OK(registry->update_config("transaction_publish_version_worker_count", std::to_string(orig_config)));
        CHECK_OK(publish_pool->update_max_threads(orig_publish_threads));
        // The hooks point to runtime_env.
        registry->TEST_reset();
    });

    ASSERT_OK(registry->update_config("transaction_publish_version_worker_count", "8"));
    EXPECT_EQ(8, publish_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_update_brpc_max_connection_pool_size) {
    const int32_t orig_config = config::brpc_max_connection_pool_size;
    const int32_t orig_flag = brpc::FLAGS_max_connection_pool_size;
    DeferOp restore([&]() {
        WARN_IF_ERROR(config::set_config("brpc_max_connection_pool_size", std::to_string(orig_config)),
                      "failed to restore brpc_max_connection_pool_size");
        brpc::FLAGS_max_connection_pool_size = orig_flag;
    });

    // The gflag assertion is the load-bearing one: update_config() still reports OK and still sets the
    // StarRocks config when no callback is registered under the given name, so only the gflag reveals a
    // callback registered under a misspelled key or one that never reached brpc.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("brpc_max_connection_pool_size", "37"));
    ASSERT_EQ(37, config::brpc_max_connection_pool_size);
    ASSERT_EQ(37, brpc::FLAGS_max_connection_pool_size);

    // Update a second time to prove the callback runs on every change, not just the first one.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("brpc_max_connection_pool_size", "512"));
    ASSERT_EQ(512, config::brpc_max_connection_pool_size);
    ASSERT_EQ(512, brpc::FLAGS_max_connection_pool_size);
}

TEST_F(ConfigUpdateHooksTest, test_update_tablet_meta_info_worker_count) {
>>>>>>> 20ded72 ([BugFix] Fix DISTINCT windows with ranking, empty Parquet row groups, MV rewrite of OR with IN and three other small bugs (#89260))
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

TEST_F(UpdateConfigActionTest, test_reset_pk_index_execution_threads_to_auto) {
    auto* thread_pool = ExecEnv::GetInstance()->pk_index_execution_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_parallel_execution_threadpool_max_threads,
                  config::pk_index_parallel_execution_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    UpdateConfigAction action(ExecEnv::GetInstance());

    for (int cores : {8, 1, 0}) {
        SCOPED_TRACE(cores);
        SCOPED_UPDATE(int, CpuInfo::num_cores_, cores);
        for (int automatic_value : {0, -1}) {
            SCOPED_TRACE(automatic_value);
            ASSERT_OK(action.update_config("pk_index_parallel_execution_threadpool_max_threads", "7"));
            EXPECT_EQ(7, thread_pool->max_threads());
            ASSERT_OK(action.update_config("pk_index_parallel_execution_threadpool_max_threads",
                                           std::to_string(automatic_value)));
            EXPECT_EQ(std::max(1, cores), thread_pool->max_threads());
            EXPECT_EQ(automatic_value, config::pk_index_parallel_execution_threadpool_max_threads);
        }
    }
}

TEST_F(UpdateConfigActionTest, test_invalid_pk_index_execution_threads_preserve_pool) {
    auto* thread_pool = ExecEnv::GetInstance()->pk_index_execution_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_parallel_execution_threadpool_max_threads,
                  config::pk_index_parallel_execution_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    UpdateConfigAction action(ExecEnv::GetInstance());

    ASSERT_OK(action.update_config("pk_index_parallel_execution_threadpool_max_threads", "7"));
    EXPECT_TRUE(action.update_config("pk_index_parallel_execution_threadpool_max_threads", "invalid")
                        .is_invalid_argument());
    EXPECT_EQ(7, thread_pool->max_threads());
    EXPECT_EQ(7, config::pk_index_parallel_execution_threadpool_max_threads);
}

TEST_F(UpdateConfigActionTest, test_reset_pk_index_memtable_flush_threads_to_auto) {
    auto* thread_pool = ExecEnv::GetInstance()->pk_index_memtable_flush_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_memtable_flush_threadpool_max_threads,
                  config::pk_index_memtable_flush_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    UpdateConfigAction action(ExecEnv::GetInstance());

    for (int cores : {8, 1}) {
        SCOPED_TRACE(cores);
        SCOPED_UPDATE(int, CpuInfo::num_cores_, cores);
        for (int automatic_value : {0, -1}) {
            SCOPED_TRACE(automatic_value);
            ASSERT_OK(action.update_config("pk_index_memtable_flush_threadpool_max_threads", "7"));
            EXPECT_EQ(7, thread_pool->max_threads());
            ASSERT_OK(action.update_config("pk_index_memtable_flush_threadpool_max_threads",
                                           std::to_string(automatic_value)));
            EXPECT_EQ(std::max(1, cores / 2), thread_pool->max_threads());
            EXPECT_EQ(automatic_value, config::pk_index_memtable_flush_threadpool_max_threads);
        }
    }
}

TEST_F(UpdateConfigActionTest, test_reset_pk_index_parallel_compaction_threads_to_auto) {
    auto* mgr = ExecEnv::GetInstance()->parallel_compact_mgr();
    ASSERT_NE(nullptr, mgr);
    auto* thread_pool = mgr->thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_parallel_compaction_threadpool_max_threads,
                  config::pk_index_parallel_compaction_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    UpdateConfigAction action(ExecEnv::GetInstance());

    for (int cores : {8, 1}) {
        SCOPED_TRACE(cores);
        SCOPED_UPDATE(int, CpuInfo::num_cores_, cores);
        for (int automatic_value : {0, -1}) {
            SCOPED_TRACE(automatic_value);
            ASSERT_OK(action.update_config("pk_index_parallel_compaction_threadpool_max_threads", "7"));
            EXPECT_EQ(7, thread_pool->max_threads());
            ASSERT_OK(action.update_config("pk_index_parallel_compaction_threadpool_max_threads",
                                           std::to_string(automatic_value)));
            EXPECT_EQ(std::max(1, cores / 2), thread_pool->max_threads());
            EXPECT_EQ(automatic_value, config::pk_index_parallel_compaction_threadpool_max_threads);
        }
    }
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

TEST_F(UpdateConfigActionTest, test_update_put_combined_txn_log_thread_pool_num_max) {
    auto* thread_pool = ExecEnv::GetInstance()->put_combined_txn_log_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::put_combined_txn_log_thread_pool_num_max,
                  config::put_combined_txn_log_thread_pool_num_max);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    UpdateConfigAction action(ExecEnv::GetInstance());

    ASSERT_OK(action.update_config("put_combined_txn_log_thread_pool_num_max", "8"));
    EXPECT_EQ(8, thread_pool->max_threads());

    // Non-positive values are clamped to 1 so the pool keeps at least one worker.
    ASSERT_OK(action.update_config("put_combined_txn_log_thread_pool_num_max", "0"));
    EXPECT_EQ(1, thread_pool->max_threads());
}

#ifdef USE_STAROS

namespace {

struct StarletUploadThresholdMapping {
    const char* be_config;
    int64_t* flag;
    int64_t* config_value;
    int64_t valid_value;
};

// Distinct valid_value per row, so deleting one UPDATE_STARLET_CONFIG line or swapping two fails.
const StarletUploadThresholdMapping kStarletUploadThresholdMappings[] = {
        {"starlet_fslib_s3_max_single_part_size", &FLAGS_fslib_s3_max_single_part_size,
         &config::starlet_fslib_s3_max_single_part_size, 21000000},
        {"starlet_fslib_s3_min_upload_part_size", &FLAGS_fslib_s3_min_upload_part_size,
         &config::starlet_fslib_s3_min_upload_part_size, 22000000},
        {"starlet_fslib_gcs_max_single_part_size", &FLAGS_fslib_gs_max_single_part_size,
         &config::starlet_fslib_gcs_max_single_part_size, 23000000},
        {"starlet_fslib_azure_storage_max_single_part_size", &FLAGS_fslib_azure_storage_max_single_part_size,
         &config::starlet_fslib_azure_storage_max_single_part_size, 24000000},
        {"starlet_fslib_azure_storage_min_upload_part_size", &FLAGS_fslib_azure_storage_min_upload_part_size,
         &config::starlet_fslib_azure_storage_min_upload_part_size, 25000000},
};

constexpr size_t kStarletUploadThresholdMappingCount = std::size(kStarletUploadThresholdMappings);

// Saves the BE configs and every starlet gflag on construction and puts them back on destruction.
// Restores through config::set_config, never by assigning the config global directly:
// Field::set_value maintains the _current_set_val/_last_set_val pair that Field::rollback() reads,
// so a raw assignment would leave that metadata pointing at this test's value and a later rejected
// update in another test could roll back to it.
class ScopedStarletUploadThresholdConfigs {
public:
    ScopedStarletUploadThresholdConfigs() {
        for (size_t i = 0; i < kStarletUploadThresholdMappingCount; ++i) {
            _saved[i] = *kStarletUploadThresholdMappings[i].config_value;
        }
    }

    ~ScopedStarletUploadThresholdConfigs() {
        for (size_t i = 0; i < kStarletUploadThresholdMappingCount; ++i) {
            auto st = config::set_config(kStarletUploadThresholdMappings[i].be_config, std::to_string(_saved[i]));
            EXPECT_TRUE(st.ok()) << kStarletUploadThresholdMappings[i].be_config << ": " << st;
        }
    }

private:
    int64_t _saved[kStarletUploadThresholdMappingCount];
    // Restores every gflag it saw at construction. The destructor body above always completes before
    // any member is destroyed, so the config restore runs first and this undoes the gflag side after.
    gflags::FlagSaver _flag_saver;
};

} // namespace

TEST_F(UpdateConfigActionTest, update_starlet_upload_threshold_configs) {
    ScopedStarletUploadThresholdConfigs scoped_configs;
    UpdateConfigAction action(ExecEnv::GetInstance());

    for (const auto& mapping : kStarletUploadThresholdMappings) {
        // ASSERT_OK is a do/while macro and cannot take a trailing `<< message`, so capture the
        // status and use a streamable native assertion instead.
        auto st = action.update_config(mapping.be_config, std::to_string(mapping.valid_value));
        ASSERT_TRUE(st.ok()) << mapping.be_config << ": " << st;
        EXPECT_EQ(mapping.valid_value, *mapping.flag) << mapping.be_config;
    }
}

// starlet's validator rejects non-positive values; the action must roll the BE config back.
// Covers all five mappings, with both 0 and a negative value.
TEST_F(UpdateConfigActionTest, update_starlet_upload_threshold_configs_reject_non_positive) {
    ScopedStarletUploadThresholdConfigs scoped_configs;
    UpdateConfigAction action(ExecEnv::GetInstance());

    for (const auto& mapping : kStarletUploadThresholdMappings) {
        auto st = action.update_config(mapping.be_config, std::to_string(mapping.valid_value));
        ASSERT_TRUE(st.ok()) << mapping.be_config << ": " << st;
        ASSERT_EQ(mapping.valid_value, *mapping.flag) << mapping.be_config;

        for (const char* bad_value : {"0", "-1"}) {
            EXPECT_FALSE(action.update_config(mapping.be_config, bad_value).ok())
                    << mapping.be_config << " should reject " << bad_value;
            EXPECT_EQ(mapping.valid_value, *mapping.flag)
                    << mapping.be_config << " flag changed on rejected " << bad_value;
            EXPECT_EQ(mapping.valid_value, *mapping.config_value)
                    << mapping.be_config << " config not rolled back on rejected " << bad_value;
        }
    }
}

TEST_F(UpdateConfigActionTest, update_starlet_star_cache_write_overwrite) {
    const bool saved_config = config::starlet_star_cache_write_overwrite;
    const bool saved_flag = staros::starlet::fslib::FLAGS_star_cache_write_overwrite;
    DeferOp restore([&] {
        config::starlet_star_cache_write_overwrite = saved_config;
        staros::starlet::fslib::FLAGS_star_cache_write_overwrite = saved_flag;
    });

    UpdateConfigAction action(ExecEnv::GetInstance());
    // Start from the opposite flag value each time, so both directions are really forwarded.
    for (bool value : {true, false}) {
        staros::starlet::fslib::FLAGS_star_cache_write_overwrite = !value;
        Status st = action.update_config("starlet_star_cache_write_overwrite", value ? "true" : "false");
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(value, config::starlet_star_cache_write_overwrite);
        EXPECT_EQ(value, staros::starlet::fslib::FLAGS_star_cache_write_overwrite);
    }
}

#endif // USE_STAROS
} // namespace starrocks
