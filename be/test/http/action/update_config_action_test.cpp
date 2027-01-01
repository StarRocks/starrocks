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

#include <arrow/io/interfaces.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <iterator>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "agent/agent_server.h"
#include "base/container/lru_cache.h"
#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/disk_cache/starcache_engine.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "common/config_agent_fwd.h"
#include "common/config_cache_fwd.h"
#include "common/config_exec_env_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_network_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_staros_worker_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/config_update_registry.h"
#include "common/config_vector_index_fwd.h"
#include "common/configbase.h"
#include "common/system/cpu_info.h"
#include "common/thread/threadpool.h"
#include "common/util/bthreads/executor.h"
#include "compute_env/arrow_io_thread_pool.h"
#include "data_workflows/load/tablet_writer/load_channel_mgr.h"
#include "exec/exec_env.h"
#include "fs/fs_util.h"
#include "fs/remote_read_context.h"
#ifdef USE_STAROS
#include "fslib/star_cache_configuration.h"
#endif
#include "gen_cpp/Types_types.h"
#include "platform/platform_env.h"
#include "platform/store_path.h"
#include "runtime/runtime_env.h"
#include "service/service_be/config_update_hooks.h"
#include "storage/index/vector/vector_index_cache.h"
#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"
#include "storage/lake/metacache.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/tablet_manager.h"
#include "storage/persistent_index_compaction_manager.h"
#include "storage/persistent_index_load_executor.h"
#include "storage/storage_cleanup_executor.h"
#include "storage/storage_engine.h"
#include "storage/storage_env.h"
#include "storage/update_manager.h"
#include "storage/utils.h"

#ifdef USE_STAROS
DECLARE_int64(fslib_s3_max_single_part_size);
DECLARE_int64(fslib_s3_min_upload_part_size);
DECLARE_int64(fslib_gs_max_single_part_size);
DECLARE_int64(fslib_azure_storage_max_single_part_size);
DECLARE_int64(fslib_azure_storage_min_upload_part_size);
DECLARE_bool(fslib_s3_multipart_equal_part_size);
DECLARE_bool(fs_enable_buffer_prefetch);
namespace staros::starlet::fslib {
DECLARE_bool(remote_read_skip_contended_cache_writes);
DECLARE_int64(remote_read_retain_prefetched_bytes);
} // namespace staros::starlet::fslib
#endif

namespace brpc {
DECLARE_int32(max_connection_pool_size);
} // namespace brpc

namespace starrocks {

class ConfigUpdateHooksTest : public testing::Test {
public:
    ConfigUpdateHooksTest() = default;
    ~ConfigUpdateHooksTest() override = default;

    void SetUp() override {
        ConfigUpdateRegistry::instance()->TEST_reset();
        _runtime_env = RuntimeEnv::GetInstance();
        _load_channel_mgr = std::make_unique<LoadChannelMgr>(nullptr, RuntimeEnv::GetInstance()->diagnose_daemon(),
                                                             PlatformEnv::GetInstance()->brpc_stub_cache());
        ASSERT_OK(_load_channel_mgr->init(_runtime_env->load_mem_tracker()));
        register_config_update_hooks(ExecEnv::GetInstance(), *_runtime_env, _load_channel_mgr.get(), nullptr);
        ConfigUpdateRegistry::instance()->set_ready();
    }
    void TearDown() override {
        ConfigUpdateRegistry::instance()->TEST_reset();
        if (_load_channel_mgr != nullptr) {
            _load_channel_mgr->close();
        }
    }

protected:
    RuntimeEnv* _runtime_env = nullptr;
    std::unique_ptr<LoadChannelMgr> _load_channel_mgr;
};

TEST_F(ConfigUpdateHooksTest, update_datacache_config) {
    SCOPED_UPDATE(bool, config::enable_datacache_disk_auto_adjust, false);
    const std::string cache_dir = "./block_cache_for_update_config";
    ASSERT_TRUE(fs::create_directories(cache_dir).ok());

    auto cache = std::make_shared<StarCacheEngine>();
    DiskCacheOptions options = TestCacheUtils::create_simple_options(256 * KB, 0);
    options.dir_spaces.push_back({.path = cache_dir, .size = 50 * MB});
    ASSERT_OK(cache->init(options));
    DataCache::GetInstance()->set_local_disk_cache(cache);

    // update disk size
    ASSERT_ERROR(ConfigUpdateRegistry::instance()->update_config("datacache_disk_size", "-200"));
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("datacache_disk_size", "100000000"));
    // update inline cache limit
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("datacache_inline_item_count_limit", "260344"));
    // update lru shard refill
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("datacache_lru_shard_evict_fallback_enable", "false"));
    ASSERT_OK(
            ConfigUpdateRegistry::instance()->update_config("datacache_lru_shard_refill_low_watermark_percent", "30"));
    ASSERT_OK(
            ConfigUpdateRegistry::instance()->update_config("datacache_lru_shard_refill_high_watermark_percent", "60"));
    ASSERT_ERROR(
            ConfigUpdateRegistry::instance()->update_config("datacache_lru_shard_refill_low_watermark_percent", "80"));
    ASSERT_ERROR(ConfigUpdateRegistry::instance()->update_config("datacache_lru_shard_refill_high_watermark_percent",
                                                                 "101"));

    std::vector<DirSpace> spaces;
    cache->disk_spaces(&spaces);
    ASSERT_EQ(spaces.size(), 1);
    ASSERT_EQ(spaces[0].size, 100000000);

    fs::remove_all(cache_dir).ok();
}

TEST_F(ConfigUpdateHooksTest, test_update_pindex_load_thread_pool_num_max) {
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("pindex_load_thread_pool_num_max", "16"));

    auto* load_pool = StorageEngine::instance()->update_manager()->get_pindex_load_executor()->TEST_get_load_pool();
    ASSERT_EQ(16, load_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_update_lake_pk_preload_memory_limit_percent) {
    auto* primary_key_mgr = StorageEnv::GetInstance()->lake_primary_key_manager();
    ASSERT_NE(nullptr, primary_key_mgr);
    const int64_t primary_key_mem_limit = primary_key_mgr->mem_tracker()->limit();
    const std::string saved_percent = std::to_string(config::lake_pk_preload_memory_limit_percent);
    DeferOp defer([&]() {
        CHECK_OK(
                ConfigUpdateRegistry::instance()->update_config("lake_pk_preload_memory_limit_percent", saved_percent));
    });

    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_pk_preload_memory_limit_percent", "50"));
    ASSERT_EQ(primary_key_mem_limit * 50 / 100, primary_key_mgr->update_state_mem_tracker()->limit());

    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_pk_preload_memory_limit_percent", "10"));
    ASSERT_EQ(primary_key_mem_limit * 10 / 100, primary_key_mgr->update_state_mem_tracker()->limit());
}

TEST_F(ConfigUpdateHooksTest, test_update_lake_pk_index_block_cache_limit_percent) {
    auto* primary_key_mgr = StorageEnv::GetInstance()->lake_primary_key_manager();
    ASSERT_NE(nullptr, primary_key_mgr);
    const int64_t primary_key_mem_limit = primary_key_mgr->mem_tracker()->limit();
    const std::string saved_percent = std::to_string(config::lake_pk_index_block_cache_limit_percent);
    DeferOp defer([&]() {
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config("lake_pk_index_block_cache_limit_percent",
                                                                 saved_percent));
    });

    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_pk_index_block_cache_limit_percent", "20"));
    ASSERT_EQ(primary_key_mem_limit * 20 / 100, primary_key_mgr->block_cache()->cache()->get_capacity());

    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_pk_index_block_cache_limit_percent", "5"));
    ASSERT_EQ(primary_key_mem_limit * 5 / 100, primary_key_mgr->block_cache()->cache()->get_capacity());
}

TEST_F(ConfigUpdateHooksTest, test_update_lake_metadata_cache_limit_percent) {
    auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
    ASSERT_NE(nullptr, tablet_mgr);
    auto* metacache = tablet_mgr->metacache();
    const int64_t process_mem_limit = _runtime_env->process_mem_limit();
    ASSERT_GT(process_mem_limit, 0);
    const std::string saved_tablet_percent = std::to_string(config::lake_tablet_metadata_cache_limit_percent);
    const std::string saved_segment_percent = std::to_string(config::lake_segment_metadata_cache_limit_percent);
    DeferOp defer([&]() {
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config("lake_tablet_metadata_cache_limit_percent",
                                                                 saved_tablet_percent));
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config("lake_segment_metadata_cache_limit_percent",
                                                                 saved_segment_percent));
    });

    // Each knob resizes only its own LRU.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_tablet_metadata_cache_limit_percent", "5"));
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_segment_metadata_cache_limit_percent", "7"));
    ASSERT_EQ(process_mem_limit * 5 / 100, metacache->tablet_metadata_capacity());
    ASSERT_EQ(process_mem_limit * 7 / 100, metacache->segment_metadata_capacity());
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_tablet_metadata_cache_limit_percent", "3"));
    ASSERT_EQ(process_mem_limit * 3 / 100, metacache->tablet_metadata_capacity());
    ASSERT_EQ(process_mem_limit * 7 / 100, metacache->segment_metadata_capacity());

    // Out-of-range percentages are clamped to [0, 100].
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_tablet_metadata_cache_limit_percent", "150"));
    ASSERT_EQ(process_mem_limit, metacache->tablet_metadata_capacity());
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("lake_segment_metadata_cache_limit_percent", "-1"));
    ASSERT_EQ(0, metacache->segment_metadata_capacity());
}

TEST_F(ConfigUpdateHooksTest, test_update_memory_limit_percent) {
    const int64_t process_mem_limit = _runtime_env->process_mem_limit();
    ASSERT_GT(process_mem_limit, 0);
    const std::string saved_percent = std::to_string(config::update_memory_limit_percent);
    DeferOp defer([&]() {
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config("update_memory_limit_percent", saved_percent));
    });

    auto* primary_key_mgr = StorageEnv::GetInstance()->lake_primary_key_manager();
    ASSERT_NE(nullptr, primary_key_mgr);
    ASSERT_EQ(_runtime_env->update_mem_tracker(), primary_key_mgr->mem_tracker());
    const int64_t preload_mem_percent = config::lake_pk_preload_memory_limit_percent;

    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("update_memory_limit_percent", "30"));
    ASSERT_EQ(process_mem_limit * 30 / 100, _runtime_env->update_mem_tracker()->limit());
    ASSERT_EQ(process_mem_limit * 30 / 100, StorageEngine::instance()->update_manager()->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 30 / 100, primary_key_mgr->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 30 / 100 * preload_mem_percent / 100,
              primary_key_mgr->update_state_mem_tracker()->limit());

    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("update_memory_limit_percent", "50"));
    ASSERT_EQ(process_mem_limit * 50 / 100, _runtime_env->update_mem_tracker()->limit());
    ASSERT_EQ(process_mem_limit * 50 / 100, StorageEngine::instance()->update_manager()->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 50 / 100, primary_key_mgr->index_cache().capacity());
    ASSERT_EQ(process_mem_limit * 50 / 100 * preload_mem_percent / 100,
              primary_key_mgr->update_state_mem_tracker()->limit());
}

TEST_F(ConfigUpdateHooksTest, test_update_load_sink_close_thread_pool_num_max) {
    auto* registry = ConfigUpdateRegistry::instance();
    auto* thread_pool = _runtime_env->load_sink_close_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    const int32_t saved_max_threads = config::load_sink_close_thread_pool_num_max;
    DeferOp restore_pool([&]() {
        CHECK_OK(registry->update_config("load_sink_close_thread_pool_num_max", std::to_string(saved_max_threads)));
    });

    // Exercise repeated increases and decreases through the same registry used by /api/update_config.
    for (int32_t max_threads : {2, 4, 1}) {
        ASSERT_OK(registry->update_config("load_sink_close_thread_pool_num_max", std::to_string(max_threads)));
        EXPECT_EQ(max_threads, config::load_sink_close_thread_pool_num_max);
        EXPECT_EQ(max_threads, thread_pool->max_threads());
        EXPECT_EQ(thread_pool, _runtime_env->load_sink_close_thread_pool());
    }

    // A zero-sized pool would strand queued closes. Invalid updates must preserve both the config and pool limit.
    for (const std::string value : {"0", "-1", "invalid", "2147483648"}) {
        SCOPED_TRACE(value);
        EXPECT_FALSE(registry->update_config("load_sink_close_thread_pool_num_max", value).ok());
        EXPECT_EQ(1, config::load_sink_close_thread_pool_num_max);
        EXPECT_EQ(1, thread_pool->max_threads());
    }
}

TEST_F(ConfigUpdateHooksTest, test_update_number_tablet_writer_threads) {
    auto* executor =
            static_cast<bthreads::ThreadPoolExecutor*>(StorageEngine::instance()->async_delta_writer_executor());
    auto* pool = executor->get_thread_pool();

    {
        auto st = ConfigUpdateRegistry::instance()->update_config("number_tablet_writer_threads", "8");
        CHECK_OK(st);
        ASSERT_EQ(8, pool->max_threads());
    }

    {
        auto st = ConfigUpdateRegistry::instance()->update_config("number_tablet_writer_threads", "0");
        CHECK_OK(st);
        // Ask the same helper the hook uses rather than restating its formula: 0 means "derive from
        // the core count", and that derivation has a floor of 16, so a plain CpuInfo::num_cores() / 2
        // only matches on hosts with at least 32 cores.
        ASSERT_EQ(caculate_delta_writer_thread_num(0), pool->max_threads());
    }
}

TEST_F(ConfigUpdateHooksTest, test_update_arrow_io_thread_pool_size) {
    auto* registry = ConfigUpdateRegistry::instance();
    const int default_capacity = arrow_io_thread_pool_default_capacity();
    DeferOp restore([&]() { CHECK_OK(registry->update_config("arrow_io_thread_pool_size", "0")); });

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
}

TEST_F(ConfigUpdateHooksTest, test_update_pindex_major_compaction_num_threads) {
    auto* mgr = StorageEngine::instance()->update_manager()->get_pindex_compaction_mgr();
    ASSERT_NE(nullptr, mgr);
    auto* pool = mgr->_worker_thread_pool.get();
    ASSERT_NE(nullptr, pool);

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
    auto* thread_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::UPDATE_TABLET_META_INFO);
    ASSERT_NE(nullptr, thread_pool);

    auto st = ConfigUpdateRegistry::instance()->update_config("update_tablet_meta_info_worker_count", "4");
    CHECK_OK(st);
    ASSERT_EQ(4, thread_pool->max_threads());

    st = ConfigUpdateRegistry::instance()->update_config("update_tablet_meta_info_worker_count", "0");
    CHECK_OK(st);
    ASSERT_EQ(1, thread_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_update_parallel_clone_task_per_path) {
    auto* thread_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::CLONE);
    ASSERT_NE(nullptr, thread_pool);

    auto st = ConfigUpdateRegistry::instance()->update_config("parallel_clone_task_per_path", "4");
    CHECK_OK(st);

    const auto* store_path_registry = ExecEnv::GetInstance()->platform_services().store_path_registry;
    ASSERT_NE(nullptr, store_path_registry);
    int expected_max_threads = static_cast<int>(store_path_registry->store_path_count()) * 4;
    expected_max_threads = std::max(expected_max_threads, 2);
    ASSERT_EQ(expected_max_threads, thread_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_update_parallel_clone_task_per_path_with_missing_clone_pool) {
    SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                          [](void* arg) { *(ThreadPool**)arg = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto st = ConfigUpdateRegistry::instance()->update_config("parallel_clone_task_per_path", "4");
    CHECK_OK(st);
}

TEST_F(ConfigUpdateHooksTest, test_update_lake_schema_change_pool_size) {
    auto* thread_pool = StorageEngine::instance()->lake_schema_change_thread_pool();
    ASSERT_NE(nullptr, thread_pool);

    const int original_alter_tablet_worker_count = config::alter_tablet_worker_count;
    const int original_lake_schema_change_parallelism = config::lake_schema_change_per_tablet_parallelism;
    DeferOp defer([&]() {
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config("alter_tablet_worker_count",
                                                                 std::to_string(original_alter_tablet_worker_count)));
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config(
                "lake_schema_change_per_tablet_parallelism", std::to_string(original_lake_schema_change_parallelism)));
    });

    auto st = ConfigUpdateRegistry::instance()->update_config("lake_schema_change_per_tablet_parallelism", "3");
    CHECK_OK(st);
    ASSERT_EQ(std::max(1, config::alter_tablet_worker_count * 3), thread_pool->max_threads());

    st = ConfigUpdateRegistry::instance()->update_config("alter_tablet_worker_count", "2");
    CHECK_OK(st);
    ASSERT_EQ(6, thread_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_update_storage_cleanup_worker_count) {
    auto* storage_cleanup_executor = StorageEngine::instance()->storage_cleanup_executor();
    ASSERT_NE(nullptr, storage_cleanup_executor);
    auto* storage_cleanup_pool = storage_cleanup_executor->thread_pool();
    ASSERT_NE(nullptr, storage_cleanup_pool);

    auto* drop_pool = ExecEnv::GetInstance()->agent_server()->get_thread_pool(TTaskType::DROP);
    ASSERT_NE(nullptr, drop_pool);
    const auto original_drop_pool_max_threads = drop_pool->max_threads();
    const auto original_drop_tablet_worker_count = config::drop_tablet_worker_count;
    const auto original_storage_cleanup_worker_count = config::storage_cleanup_worker_count;
    DeferOp defer([&]() {
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config("drop_tablet_worker_count",
                                                                 std::to_string(original_drop_tablet_worker_count)));
        CHECK_OK(ConfigUpdateRegistry::instance()->update_config(
                "storage_cleanup_worker_count", std::to_string(original_storage_cleanup_worker_count)));
    });

    auto st = ConfigUpdateRegistry::instance()->update_config("storage_cleanup_worker_count", "4");
    CHECK_OK(st);
    ASSERT_EQ(4, storage_cleanup_pool->max_threads());
    ASSERT_EQ(original_drop_pool_max_threads, drop_pool->max_threads());

    st = ConfigUpdateRegistry::instance()->update_config("drop_tablet_worker_count", "2");
    CHECK_OK(st);
    ASSERT_EQ(2, drop_pool->max_threads());
    ASSERT_EQ(4, storage_cleanup_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_reset_pk_index_execution_threads_to_auto) {
    auto* thread_pool = _runtime_env->pk_index_execution_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_parallel_execution_threadpool_max_threads,
                  config::pk_index_parallel_execution_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    auto* registry = ConfigUpdateRegistry::instance();

    for (int cores : {8, 1, 0}) {
        SCOPED_TRACE(cores);
        SCOPED_UPDATE(int, CpuInfo::num_cores_, cores);
        for (int automatic_value : {0, -1}) {
            SCOPED_TRACE(automatic_value);
            ASSERT_OK(registry->update_config("pk_index_parallel_execution_threadpool_max_threads", "7"));
            EXPECT_EQ(7, thread_pool->max_threads());
            ASSERT_OK(registry->update_config("pk_index_parallel_execution_threadpool_max_threads",
                                              std::to_string(automatic_value)));
            EXPECT_EQ(std::max(1, cores), thread_pool->max_threads());
            EXPECT_EQ(automatic_value, config::pk_index_parallel_execution_threadpool_max_threads);
        }
    }
}

TEST_F(ConfigUpdateHooksTest, test_invalid_pk_index_execution_threads_preserve_pool) {
    auto* thread_pool = _runtime_env->pk_index_execution_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_parallel_execution_threadpool_max_threads,
                  config::pk_index_parallel_execution_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    auto* registry = ConfigUpdateRegistry::instance();

    ASSERT_OK(registry->update_config("pk_index_parallel_execution_threadpool_max_threads", "7"));
    EXPECT_TRUE(registry->update_config("pk_index_parallel_execution_threadpool_max_threads", "invalid")
                        .is_invalid_argument());
    EXPECT_EQ(7, thread_pool->max_threads());
    EXPECT_EQ(7, config::pk_index_parallel_execution_threadpool_max_threads);
}

TEST_F(ConfigUpdateHooksTest, test_reset_pk_index_memtable_flush_threads_to_auto) {
    auto* thread_pool = _runtime_env->pk_index_memtable_flush_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_memtable_flush_threadpool_max_threads,
                  config::pk_index_memtable_flush_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    auto* registry = ConfigUpdateRegistry::instance();

    for (int cores : {8, 1}) {
        SCOPED_TRACE(cores);
        SCOPED_UPDATE(int, CpuInfo::num_cores_, cores);
        for (int automatic_value : {0, -1}) {
            SCOPED_TRACE(automatic_value);
            ASSERT_OK(registry->update_config("pk_index_memtable_flush_threadpool_max_threads", "7"));
            EXPECT_EQ(7, thread_pool->max_threads());
            ASSERT_OK(registry->update_config("pk_index_memtable_flush_threadpool_max_threads",
                                              std::to_string(automatic_value)));
            EXPECT_EQ(std::max(1, cores / 2), thread_pool->max_threads());
            EXPECT_EQ(automatic_value, config::pk_index_memtable_flush_threadpool_max_threads);
        }
    }
}

TEST_F(ConfigUpdateHooksTest, test_reset_pk_index_parallel_compaction_threads_to_auto) {
    auto* mgr = StorageEnv::GetInstance()->parallel_compact_mgr();
    ASSERT_NE(nullptr, mgr);
    auto* thread_pool = mgr->thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::pk_index_parallel_compaction_threadpool_max_threads,
                  config::pk_index_parallel_compaction_threadpool_max_threads);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    auto* registry = ConfigUpdateRegistry::instance();

    for (int cores : {8, 1}) {
        SCOPED_TRACE(cores);
        SCOPED_UPDATE(int, CpuInfo::num_cores_, cores);
        for (int automatic_value : {0, -1}) {
            SCOPED_TRACE(automatic_value);
            ASSERT_OK(registry->update_config("pk_index_parallel_compaction_threadpool_max_threads", "7"));
            EXPECT_EQ(7, thread_pool->max_threads());
            ASSERT_OK(registry->update_config("pk_index_parallel_compaction_threadpool_max_threads",
                                              std::to_string(automatic_value)));
            EXPECT_EQ(std::max(1, cores / 2), thread_pool->max_threads());
            EXPECT_EQ(automatic_value, config::pk_index_parallel_compaction_threadpool_max_threads);
        }
    }
}

TEST_F(ConfigUpdateHooksTest, test_update_lake_metadata_fetch_thread_count) {
    auto* thread_pool = _runtime_env->lake_metadata_fetch_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    ASSERT_EQ(std::max(1, config::lake_metadata_fetch_thread_count), thread_pool->max_threads());

    auto st = ConfigUpdateRegistry::instance()->update_config("lake_metadata_fetch_thread_count", "8");
    CHECK_OK(st);
    ASSERT_EQ(8, thread_pool->max_threads());

    // Verify clamped to at least 1
    st = ConfigUpdateRegistry::instance()->update_config("lake_metadata_fetch_thread_count", "0");
    CHECK_OK(st);
    ASSERT_EQ(1, thread_pool->max_threads());
}

TEST_F(ConfigUpdateHooksTest, test_update_put_combined_txn_log_thread_pool_num_max) {
    auto* thread_pool = _runtime_env->put_combined_txn_log_thread_pool();
    ASSERT_NE(nullptr, thread_pool);
    SCOPED_UPDATE(int32_t, config::put_combined_txn_log_thread_pool_num_max,
                  config::put_combined_txn_log_thread_pool_num_max);
    const int saved_max_threads = thread_pool->max_threads();
    DeferOp restore_pool([&]() { CHECK_OK(thread_pool->update_max_threads(saved_max_threads)); });
    auto* registry = ConfigUpdateRegistry::instance();

    ASSERT_OK(registry->update_config("put_combined_txn_log_thread_pool_num_max", "8"));
    EXPECT_EQ(8, thread_pool->max_threads());

    // Non-positive values are clamped to 1 so the pool keeps at least one worker.
    ASSERT_OK(registry->update_config("put_combined_txn_log_thread_pool_num_max", "0"));
    EXPECT_EQ(1, thread_pool->max_threads());
}

#ifdef WITH_TENANN
TEST_F(ConfigUpdateHooksTest, vector_query_cache_capacity_uninitialized_cache_returns_internal_error) {
    auto* storage_env = StorageEnv::GetInstance();
    storage_env->destroy_vector_index_cache();
    auto st = ConfigUpdateRegistry::instance()->update_config("vector_query_cache_capacity", "1G");
    EXPECT_FALSE(st.ok()) << st.to_string();
    EXPECT_TRUE(st.is_internal_error()) << st.to_string();

    ASSERT_OK(storage_env->init_vector_index_cache(RuntimeEnv::GetInstance()->process_mem_limit(),
                                                   RuntimeEnv::GetInstance()->vector_index_mem_tracker()));
}

TEST_F(ConfigUpdateHooksTest, vector_query_cache_capacity_happy_path_resizes_cache) {
    auto* cache = StorageEnv::GetInstance()->vector_index_cache();
    ASSERT_NE(cache, nullptr) << "test_main must initialize StorageEnv with vector_index_cache";
    const std::string saved = config::vector_query_cache_capacity;

    // Absolute bytes.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("vector_query_cache_capacity", "4294967296"));
    EXPECT_EQ(cache->capacity(), 4294967296u);

    // Unit-suffixed.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("vector_query_cache_capacity", "512M"));
    EXPECT_EQ(cache->capacity(), 512u * 1024 * 1024);

    // Percentage of process_mem_limit — exact value depends on test env, just
    // sanity-check it parses and resizes to something positive.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("vector_query_cache_capacity", "10%"));
    EXPECT_GT(cache->capacity(), 0u);

    // Restore for downstream tests/files.
    ASSERT_OK(ConfigUpdateRegistry::instance()->update_config("vector_query_cache_capacity", saved));
}
#endif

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

TEST_F(ConfigUpdateHooksTest, update_starlet_upload_threshold_configs) {
    ScopedStarletUploadThresholdConfigs scoped_configs;

    auto* registry = ConfigUpdateRegistry::instance();
    for (const auto& mapping : kStarletUploadThresholdMappings) {
        // ASSERT_OK is a do/while macro and cannot take a trailing `<< message`, so capture the
        // status and use a streamable native assertion instead.
        auto st = registry->update_config(mapping.be_config, std::to_string(mapping.valid_value));
        ASSERT_TRUE(st.ok()) << mapping.be_config << ": " << st;
        EXPECT_EQ(mapping.valid_value, *mapping.flag) << mapping.be_config;
    }
}

// starlet's validator rejects non-positive values; the registry must roll the BE config back.
// Covers all five mappings, with both 0 and a negative value.
TEST_F(ConfigUpdateHooksTest, update_starlet_upload_threshold_configs_reject_non_positive) {
    ScopedStarletUploadThresholdConfigs scoped_configs;

    auto* registry = ConfigUpdateRegistry::instance();
    for (const auto& mapping : kStarletUploadThresholdMappings) {
        auto st = registry->update_config(mapping.be_config, std::to_string(mapping.valid_value));
        ASSERT_TRUE(st.ok()) << mapping.be_config << ": " << st;
        ASSERT_EQ(mapping.valid_value, *mapping.flag) << mapping.be_config;

        for (const char* bad_value : {"0", "-1"}) {
            EXPECT_FALSE(registry->update_config(mapping.be_config, bad_value).ok())
                    << mapping.be_config << " should reject " << bad_value;
            EXPECT_EQ(mapping.valid_value, *mapping.flag)
                    << mapping.be_config << " flag changed on rejected " << bad_value;
            EXPECT_EQ(mapping.valid_value, *mapping.config_value)
                    << mapping.be_config << " config not rolled back on rejected " << bad_value;
        }
    }
}

TEST_F(ConfigUpdateHooksTest, update_s3_multipart_equal_part_size) {
    const bool saved = config::s3_multipart_equal_part_size;
    gflags::FlagSaver flag_saver;
    // Declared after the FlagSaver so it runs first: the config is restored through set_config, for
    // the reason ScopedStarletUploadThresholdConfigs gives, and the gflag is restored after it.
    DeferOp restore_config([saved] {
        auto st = config::set_config("s3_multipart_equal_part_size", saved ? "true" : "false");
        EXPECT_TRUE(st.ok()) << st;
    });

    auto* registry = ConfigUpdateRegistry::instance();
    // Start from the opposite flag value each time, so both directions are really forwarded.
    for (bool value : {true, false}) {
        FLAGS_fslib_s3_multipart_equal_part_size = !value;
        auto st = registry->update_config("s3_multipart_equal_part_size", value ? "true" : "false");
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(value, config::s3_multipart_equal_part_size);
        EXPECT_EQ(value, FLAGS_fslib_s3_multipart_equal_part_size);
    }
}

// While the remote I/O scheduler runs, the read-ahead strategies it replaces cannot be turned back on and the cache
// it needs cannot be turned off: the update is rejected and rolled back. Without the scheduler they update as before.
TEST_F(ConfigUpdateHooksTest, remote_io_scheduler_rejects_conflicting_updates) {
    gflags::FlagSaver flag_saver;
    DeferOp restore([] {
        g_remote_io_scheduler_enabled.store(false);
        EXPECT_OK(config::set_config("io_coalesce_lake_read_enable", "false"));
        EXPECT_OK(config::set_config("starlet_fs_read_prefetch_enable", "false"));
    });
    auto* registry = ConfigUpdateRegistry::instance();

    g_remote_io_scheduler_enabled.store(true);
    EXPECT_TRUE(registry->update_config("io_coalesce_lake_read_enable", "true").is_not_supported());
    EXPECT_FALSE(config::io_coalesce_lake_read_enable);
    EXPECT_OK(registry->update_config("io_coalesce_lake_read_enable", "false"));

    EXPECT_TRUE(registry->update_config("starlet_fs_read_prefetch_enable", "true").is_not_supported());
    EXPECT_FALSE(config::starlet_fs_read_prefetch_enable);
    // Turning it off is accepted, and the starlet flag stays off.
    FLAGS_fs_enable_buffer_prefetch = true;
    EXPECT_OK(registry->update_config("starlet_fs_read_prefetch_enable", "false"));
    EXPECT_FALSE(FLAGS_fs_enable_buffer_prefetch);

    const bool use_star_cache = config::starlet_use_star_cache;
    EXPECT_TRUE(registry->update_config("starlet_use_star_cache", "false").is_not_supported());
    EXPECT_EQ(use_star_cache, config::starlet_use_star_cache);

    g_remote_io_scheduler_enabled.store(false);
    EXPECT_OK(registry->update_config("io_coalesce_lake_read_enable", "true"));
    EXPECT_TRUE(config::io_coalesce_lake_read_enable);
    EXPECT_OK(registry->update_config("starlet_fs_read_prefetch_enable", "true"));
    EXPECT_TRUE(config::starlet_fs_read_prefetch_enable);
    EXPECT_TRUE(FLAGS_fs_enable_buffer_prefetch);
}

// The remote_read_* configs that size and weigh the remote I/O scheduler are checked as at startup: an invalid value is
// refused and rolled back. Without a running scheduler a valid value is only kept, for the next start.
TEST_F(ConfigUpdateHooksTest, remote_io_scheduler_configs_refuse_invalid_values) {
    struct Case {
        const char* name;
        const char* invalid;
        const char* valid;
    };
    const std::vector<Case> cases = {
            {"remote_read_io_threads", "-1", "8"},
            {"remote_read_adaptive_limit", "maybe", "false"},
            {"remote_read_adaptive_min_inflight", "0", "24"},
            {"remote_read_weight_decay_ios", "-5", "64"},
            {"remote_read_weight_decay_min", "2", "0.5"},
            {"remote_read_query_weight", "0", "3"},
            {"remote_read_load_weight", "0", "2"},
            {"remote_read_compaction_weight", "0", "4"},
            {"remote_read_background_weight", "0", "2"},
            {"remote_read_prefetch_weight", "0", "6"},
            {"remote_read_max_queued", "0", "1024"},
    };
    auto value_of = [](const std::string& name) {
        for (const auto& info : config::list_configs()) {
            if (info.name == name) return info.value;
        }
        return std::string();
    };
    std::vector<std::string> saved;
    for (const auto& c : cases) saved.push_back(value_of(c.name));
    // Restored through set_config, so that a later rollback finds the values recorded here.
    DeferOp restore([&] {
        for (size_t i = 0; i < cases.size(); ++i) {
            EXPECT_OK(config::set_config(cases[i].name, saved[i]));
        }
    });
    // Configured for the scheduler, which validates these configs, but not running it.
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    ASSERT_FALSE(remote_io_scheduler_enabled());

    auto* registry = ConfigUpdateRegistry::instance();
    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        const std::string before = value_of(c.name);
        EXPECT_FALSE(registry->update_config(c.name, c.invalid).ok());
        EXPECT_EQ(before, value_of(c.name));
        EXPECT_OK(registry->update_config(c.name, c.valid));
        EXPECT_EQ(c.valid, value_of(c.name));
    }
}

// With remote_read_io_threads = 0 a running scheduler is sized as the lake scan threads, so an update of
// pipeline_connector_scan_thread_num_per_cpu goes through the scheduler's update first. A value that leaves no scan
// thread is refused, and so is one the scheduler update refuses (a unit test has no process-wide scheduler); either is
// rolled back before the scan threads change.
TEST_F(ConfigUpdateHooksTest, scan_threads_update_goes_through_the_remote_io_scheduler) {
    const double saved = config::pipeline_connector_scan_thread_num_per_cpu;
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, 0);
    g_remote_io_scheduler_enabled.store(true);
    DeferOp restore([] { g_remote_io_scheduler_enabled.store(false); });
    auto* registry = ConfigUpdateRegistry::instance();

    auto st = registry->update_config("pipeline_connector_scan_thread_num_per_cpu", "0");
    EXPECT_TRUE(st.is_invalid_argument()) << st;
    EXPECT_EQ(saved, config::pipeline_connector_scan_thread_num_per_cpu);

    st = registry->update_config("pipeline_connector_scan_thread_num_per_cpu", std::to_string(saved + 1));
    EXPECT_TRUE(st.is_invalid_argument()) << st;
    EXPECT_EQ(saved, config::pipeline_connector_scan_thread_num_per_cpu);
}

TEST_F(ConfigUpdateHooksTest, update_remote_read_skip_contended_cache_writes) {
    namespace fslib = staros::starlet::fslib;
    const bool saved = config::remote_read_skip_contended_cache_writes;
    gflags::FlagSaver flag_saver;
    // Declared after the FlagSaver so it runs first: the config is restored through set_config, for
    // the reason ScopedStarletUploadThresholdConfigs gives, and the gflag is restored after it.
    DeferOp restore_config([saved] {
        auto st = config::set_config("remote_read_skip_contended_cache_writes", saved ? "true" : "false");
        EXPECT_TRUE(st.ok()) << st;
    });

    auto* registry = ConfigUpdateRegistry::instance();
    // Start from the opposite flag value each time, so both directions are really forwarded.
    for (bool value : {true, false}) {
        fslib::FLAGS_remote_read_skip_contended_cache_writes = !value;
        auto st = registry->update_config("remote_read_skip_contended_cache_writes", value ? "true" : "false");
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(value, config::remote_read_skip_contended_cache_writes);
        EXPECT_EQ(value, fslib::FLAGS_remote_read_skip_contended_cache_writes);
    }

    // A value that is not a boolean is refused; neither the config nor the flag moves.
    EXPECT_FALSE(registry->update_config("remote_read_skip_contended_cache_writes", "maybe").ok());
    EXPECT_FALSE(config::remote_read_skip_contended_cache_writes);
    EXPECT_FALSE(fslib::FLAGS_remote_read_skip_contended_cache_writes);
}

// The skip and retain configs go through separate hooks. With a small retain budget, which a scan exhausts quickly,
// toggling skip leaves the budget alone, and changing the budget (including a refused value that is rolled back)
// leaves skip alone, in both the BE configs and the starlet flags.
TEST_F(ConfigUpdateHooksTest, update_skip_contended_cache_writes_with_small_retain_budget) {
    namespace fslib = staros::starlet::fslib;
    const bool saved_skip = config::remote_read_skip_contended_cache_writes;
    const int64_t saved_retain = config::remote_read_retain_prefetched_bytes;
    gflags::FlagSaver flag_saver;
    // Declared after the FlagSaver so it runs first: the configs are restored through set_config, for the reason
    // ScopedStarletUploadThresholdConfigs gives, and the gflags are restored after it.
    DeferOp restore_configs([saved_skip, saved_retain] {
        auto st = config::set_config("remote_read_skip_contended_cache_writes", saved_skip ? "true" : "false");
        EXPECT_TRUE(st.ok()) << st;
        st = config::set_config("remote_read_retain_prefetched_bytes", std::to_string(saved_retain));
        EXPECT_TRUE(st.ok()) << st;
    });

    auto* registry = ConfigUpdateRegistry::instance();
    constexpr int64_t kSmallBudget = 1L << 20;
    auto st = registry->update_config("remote_read_retain_prefetched_bytes", std::to_string(kSmallBudget));
    ASSERT_TRUE(st.ok()) << st;

    // Start from the opposite flag value each time, so both directions are really forwarded.
    for (bool value : {true, false, true}) {
        fslib::FLAGS_remote_read_skip_contended_cache_writes = !value;
        st = registry->update_config("remote_read_skip_contended_cache_writes", value ? "true" : "false");
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(value, config::remote_read_skip_contended_cache_writes);
        EXPECT_EQ(value, fslib::FLAGS_remote_read_skip_contended_cache_writes);
        EXPECT_EQ(kSmallBudget, config::remote_read_retain_prefetched_bytes);
        EXPECT_EQ(kSmallBudget, fslib::FLAGS_remote_read_retain_prefetched_bytes);
    }

    // A refused skip value moves neither skip nor the budget.
    EXPECT_FALSE(registry->update_config("remote_read_skip_contended_cache_writes", "maybe").ok());
    EXPECT_TRUE(config::remote_read_skip_contended_cache_writes);
    EXPECT_TRUE(fslib::FLAGS_remote_read_skip_contended_cache_writes);
    EXPECT_EQ(kSmallBudget, config::remote_read_retain_prefetched_bytes);
    EXPECT_EQ(kSmallBudget, fslib::FLAGS_remote_read_retain_prefetched_bytes);

    // With skip on, a refused budget is rolled back to the small one, and accepted budgets reach starlet; skip stays
    // on throughout.
    EXPECT_FALSE(registry->update_config("remote_read_retain_prefetched_bytes", "-1").ok());
    EXPECT_EQ(kSmallBudget, config::remote_read_retain_prefetched_bytes);
    EXPECT_EQ(kSmallBudget, fslib::FLAGS_remote_read_retain_prefetched_bytes);
    EXPECT_TRUE(config::remote_read_skip_contended_cache_writes);
    EXPECT_TRUE(fslib::FLAGS_remote_read_skip_contended_cache_writes);
    for (int64_t bytes : {int64_t{0}, kSmallBudget * 2}) {
        st = registry->update_config("remote_read_retain_prefetched_bytes", std::to_string(bytes));
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(bytes, config::remote_read_retain_prefetched_bytes);
        EXPECT_EQ(bytes, fslib::FLAGS_remote_read_retain_prefetched_bytes);
        EXPECT_TRUE(config::remote_read_skip_contended_cache_writes);
        EXPECT_TRUE(fslib::FLAGS_remote_read_skip_contended_cache_writes);
    }
}

TEST_F(ConfigUpdateHooksTest, update_starlet_star_cache_write_overwrite) {
    const bool saved = config::starlet_star_cache_write_overwrite;
    gflags::FlagSaver flag_saver;
    DeferOp restore_config([saved] {
        auto st = config::set_config("starlet_star_cache_write_overwrite", saved ? "true" : "false");
        EXPECT_TRUE(st.ok()) << st;
    });

    auto* registry = ConfigUpdateRegistry::instance();
    // Start from the opposite flag value each time, so both directions are really forwarded.
    for (bool value : {true, false}) {
        staros::starlet::fslib::FLAGS_star_cache_write_overwrite = !value;
        auto st = registry->update_config("starlet_star_cache_write_overwrite", value ? "true" : "false");
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(value, config::starlet_star_cache_write_overwrite);
        EXPECT_EQ(value, staros::starlet::fslib::FLAGS_star_cache_write_overwrite);
    }
}

#endif // USE_STAROS

} // namespace starrocks
