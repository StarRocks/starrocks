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

#ifdef USE_STAROS
#include "service/staros_worker.h"

#include <aws/core/Aws.h>
#include <fslib/configuration.h>
#include <fslib/fslib_all_initializer.h>
#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <manager.grpc.pb.h>
#include <shard.pb.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iterator>
#include <limits>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/logging.h"
#include "common/shutdown_hook.h"
#include "testutil/scoped_updater.h"
#include "testutil/sync_point.h"
#include "util/defer_op.h"
#include "util/lru_cache.h"
#include "util/starrocks_metrics.h"
#include "util/stopwatch.hpp"
#include "util/table_metrics.h"

DECLARE_int64(fslib_s3_max_single_part_size);
DECLARE_int64(fslib_s3_min_upload_part_size);
DECLARE_int64(fslib_gs_max_single_part_size);
DECLARE_int64(fslib_azure_storage_max_single_part_size);
DECLARE_int64(fslib_azure_storage_min_upload_part_size);

namespace starrocks {

static void add_shard_listener(std::vector<StarOSWorker::ShardId>* shardIds, int* counter, StarOSWorker::ShardId id) {
    shardIds->push_back(id);
    ++*counter;
}

TEST(StarletRequestTimeoutTest, PreserveTimeoutSemanticsForEachHttpClient) {
    auto positive = starlet_request_timeout_ms(10000, true);
    ASSERT_TRUE(positive);
    EXPECT_EQ(10000, *positive);

    auto disabled = starlet_request_timeout_ms(0, true);
    ASSERT_TRUE(disabled);
    EXPECT_EQ(0, *disabled);

    auto poco_unset = starlet_request_timeout_ms(-1, true);
    ASSERT_TRUE(poco_unset);
    EXPECT_EQ(-1, *poco_unset);

    auto curl_unset = starlet_request_timeout_ms(-1, false);
    ASSERT_TRUE(curl_unset);
    EXPECT_EQ(0, *curl_unset);

    auto max = starlet_request_timeout_ms(std::numeric_limits<int32_t>::max(), true);
    ASSERT_TRUE(max);
    EXPECT_EQ(std::numeric_limits<int32_t>::max(), *max);
    EXPECT_FALSE(starlet_request_timeout_ms(static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1, true));
}

static Aws::SDKOptions _s_options;

class RecordingLogSink final : public google::LogSink {
public:
    void send(google::LogSeverity severity, const char* full_filename, const char* base_filename, int line,
              const google::LogMessageTime& time, const char* message, size_t message_len) override {
        std::lock_guard lock(_mutex);
        _messages.emplace_back(severity, std::string(message, message_len));
    }

    size_t count(google::LogSeverity severity, const std::string& needle) const {
        std::lock_guard lock(_mutex);
        return std::count_if(_messages.begin(), _messages.end(), [&](const auto& entry) {
            return entry.first == severity && entry.second.find(needle) != std::string::npos;
        });
    }

private:
    mutable std::mutex _mutex;
    std::vector<std::pair<google::LogSeverity, std::string>> _messages;
};

class StarOSWorkerTest : public ::testing::Test {
public:
    static void SetUpTestCase() { Aws::InitAPI(_s_options); }

    static void TearDownTestCase() {
        staros::starlet::common::ShutdownHook::shutdown();
        Aws::ShutdownAPI(_s_options);
    }

    static void expect_malformed_table_id(std::string table_id, StarOSWorker::ShardId shard_id) {
        TableMetricsManager table_metrics_mgr;
        StarOSWorker worker(&table_metrics_mgr);
        RecordingLogSink sink;
        google::AddLogSink(&sink);
        DeferOp remove_sink([&] { google::RemoveLogSink(&sink); });

        StarOSWorker::ShardInfo shard;
        shard.id = shard_id;
        shard.properties.emplace("tableId", table_id);
        EXPECT_TRUE(worker.add_shard(shard).ok());
        EXPECT_EQ(0, table_metrics_mgr.size());
        EXPECT_TRUE(worker.remove_shard(shard.id).ok());
        EXPECT_EQ(0, table_metrics_mgr.size());
        EXPECT_EQ(2, sink.count(google::GLOG_WARNING, "failed to parse tableId: " + table_id));
    }
};

TEST_F(StarOSWorkerTest, test_add_listener) {
    int counter = 0;
    std::vector<StarOSWorker::ShardId> ids;

    auto worker = std::make_unique<StarOSWorker>();

    StarOSWorker::ShardInfo info;

    EXPECT_EQ(0, counter);
    EXPECT_TRUE(ids.empty());

    auto& shard_count_metric = StarRocksMetrics::instance()->staros_shard_count;

    info.id = 1;
    EXPECT_TRUE(worker->add_shard(info).ok());
    EXPECT_EQ(1, worker->shard_ids().size());
    EXPECT_EQ(1, shard_count_metric.value());

    // no shard registered, counter and ids will not be modified
    EXPECT_EQ(0, counter);
    EXPECT_TRUE(ids.empty());

    // register the counter;
    worker->register_add_shard_listener(std::bind(&add_shard_listener, &ids, &counter, std::placeholders::_1));

    info.id = 2;
    EXPECT_TRUE(worker->add_shard(info).ok());
    EXPECT_EQ(2, worker->shard_ids().size());
    EXPECT_EQ(2, shard_count_metric.value());

    // shard:2 added
    EXPECT_EQ(1, counter);
    EXPECT_EQ(1, ids.size());
    EXPECT_EQ(2, ids[0]);

    // add it again — insert_or_assign keeps the count flat
    EXPECT_TRUE(worker->add_shard(info).ok());
    EXPECT_EQ(1, counter);
    EXPECT_EQ(1, ids.size());
    EXPECT_EQ(2, shard_count_metric.value());

    EXPECT_TRUE(worker->remove_shard(1).ok());
    EXPECT_EQ(1, shard_count_metric.value());

    // remove a shard that does not exist — count unchanged
    EXPECT_TRUE(worker->remove_shard(999).ok());
    EXPECT_EQ(1, shard_count_metric.value());

    EXPECT_TRUE(worker->remove_shard(2).ok());
    EXPECT_EQ(0, shard_count_metric.value());
}

TEST_F(StarOSWorkerTest, TableMetricsIgnoreVirtualShard) {
    const bool old_enable_table_metrics = config::enable_table_metrics;
    DeferOp restore_config([&] { config::enable_table_metrics = old_enable_table_metrics; });
    config::enable_table_metrics = true;

    TableMetricsManager table_metrics_mgr;
    StarOSWorker worker(&table_metrics_mgr);
    RecordingLogSink sink;
    google::AddLogSink(&sink);
    DeferOp remove_sink([&] { google::RemoveLogSink(&sink); });

    StarOSWorker::ShardInfo shard;
    shard.id = 101;
    EXPECT_TRUE(worker.add_shard(shard).ok());
    EXPECT_EQ(0, table_metrics_mgr.size());
    EXPECT_TRUE(worker.remove_shard(shard.id).ok());
    EXPECT_EQ(0, table_metrics_mgr.size());
    EXPECT_EQ(0, sink.count(google::GLOG_WARNING, "tableId"));
}

TEST_F(StarOSWorkerTest, TableMetricsRejectPartiallyParsedTableIds) {
    const bool old_enable_table_metrics = config::enable_table_metrics;
    DeferOp restore_config([&] { config::enable_table_metrics = old_enable_table_metrics; });
    config::enable_table_metrics = true;
    expect_malformed_table_id("-1", 102);
    expect_malformed_table_id("42junk", 103);
}

TEST_F(StarOSWorkerTest, TableMetricsRejectEmptyTableId) {
    const bool old_enable_table_metrics = config::enable_table_metrics;
    DeferOp restore_config([&] { config::enable_table_metrics = old_enable_table_metrics; });
    config::enable_table_metrics = true;
    expect_malformed_table_id("", 104);
}

TEST_F(StarOSWorkerTest, TableMetricsRejectOverflowingTableId) {
    const bool old_enable_table_metrics = config::enable_table_metrics;
    DeferOp restore_config([&] { config::enable_table_metrics = old_enable_table_metrics; });
    config::enable_table_metrics = true;
    expect_malformed_table_id("18446744073709551616", 105);
}

TEST_F(StarOSWorkerTest, TableMetricsRejectEmbeddedNullTableId) {
    const bool old_enable_table_metrics = config::enable_table_metrics;
    DeferOp restore_config([&] { config::enable_table_metrics = old_enable_table_metrics; });
    config::enable_table_metrics = true;
    expect_malformed_table_id(std::string("42\0junk", 7), 108);
}

TEST_F(StarOSWorkerTest, TableMetricsPreserveTableShardReferenceCounts) {
    const bool old_enable_table_metrics = config::enable_table_metrics;
    DeferOp restore_config([&] { config::enable_table_metrics = old_enable_table_metrics; });
    config::enable_table_metrics = true;

    TableMetricsManager table_metrics_mgr;
    StarOSWorker worker(&table_metrics_mgr);
    RecordingLogSink sink;
    google::AddLogSink(&sink);
    DeferOp remove_sink([&] { google::RemoveLogSink(&sink); });

    StarOSWorker::ShardInfo first;
    first.id = 106;
    first.properties.emplace("tableId", "42");
    StarOSWorker::ShardInfo second;
    second.id = 107;
    second.properties.emplace("tableId", " 42 ");

    EXPECT_TRUE(worker.add_shard(first).ok());
    EXPECT_TRUE(worker.add_shard(second).ok());
    ASSERT_EQ(1, table_metrics_mgr.size());
    EXPECT_EQ(2, table_metrics_mgr.get_table_metrics(42)->ref_count);
    EXPECT_TRUE(worker.remove_shard(first.id).ok());
    EXPECT_EQ(1, table_metrics_mgr.get_table_metrics(42)->ref_count);
    EXPECT_TRUE(worker.remove_shard(second.id).ok());
    EXPECT_EQ(0, table_metrics_mgr.get_table_metrics(42)->ref_count);
    EXPECT_EQ(0, sink.count(google::GLOG_WARNING, "tableId"));
}

// erase_if_locked erases a shard only when it is present and the predicate accepts it, and the predicate
// sees the entry that is erased.
TEST_F(StarOSWorkerTest, shard_map_erase_if_locked_erases_the_entry_it_checks) {
    StarOSWorker::ShardMap shards;
    StarOSWorker::ShardInfo info;
    info.id = 7;
    info.properties.emplace("tableId", "42");
    shards.try_emplace(info.id, info);

    int calls = 0;
    EXPECT_FALSE(shards.erase_if_locked(8, [&](const auto&) {
        calls++;
        return true;
    }));
    EXPECT_EQ(0, calls);
    EXPECT_FALSE(shards.erase_if_locked(7, [&](const auto&) {
        calls++;
        return false;
    }));
    EXPECT_EQ(1, calls);
    EXPECT_TRUE(shards.contains(7));

    std::string table_id;
    EXPECT_TRUE(shards.erase_if_locked(7, [&](const auto& details) {
        table_id = details.shard_info.properties.at("tableId");
        return true;
    }));
    EXPECT_EQ("42", table_id);
    EXPECT_FALSE(shards.contains(7));
    EXPECT_TRUE(shards.empty());
}

TEST_F(StarOSWorkerTest, test_fs_cache) {
    staros::starlet::fslib::register_builtin_filesystems();
    staros::starlet::ShardInfo shard_info;
    shard_info.id = 1;
    auto fs_info = shard_info.path_info.mutable_fs_info();
    fs_info->set_fs_type(staros::FileStoreType::S3);
    auto s3_fs_info = fs_info->mutable_s3_fs_info();
    s3_fs_info->set_bucket("test_bucket");
    s3_fs_info->set_endpoint("test_endpoint");
    s3_fs_info->set_region("us-east-1");
    auto credential = s3_fs_info->mutable_credential();
    auto simple_credential = credential->mutable_simple_credential();
    simple_credential->set_access_key("test_ak");
    simple_credential->set_access_key_secret("test_sk");
    // set full path
    shard_info.path_info.set_full_path(absl::StrFormat("s3://%s/%d/", s3_fs_info->bucket(), time(NULL)));

    // cache settings
    shard_info.cache_info.set_enable_cache(false);
    shard_info.cache_info.set_async_write_back(false);

    auto schema_or = StarOSWorker::build_scheme_from_shard_info(shard_info);
    EXPECT_TRUE(schema_or.ok());
    auto schema = schema_or.value();

    auto conf_or = shard_info.fslib_conf_from_this(false, "");
    EXPECT_TRUE(conf_or.ok());
    auto conf = conf_or.value();

    auto cache_key = StarOSWorker::get_cache_key(schema, conf);

    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);

    EXPECT_TRUE(worker->add_shard(shard_info).ok());

    EXPECT_FALSE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->get_shard_filesystem(shard_info.id, conf).ok());

    EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->remove_shard(shard_info.id).ok());

    EXPECT_FALSE(worker->lookup_fs_cache(cache_key));
}

TEST_F(StarOSWorkerTest, test_build_scheme_from_shard_info) {
    staros::starlet::ShardInfo shard_info;
    shard_info.id = 1;

    // Set the file system type to GS
    auto fs_info = shard_info.path_info.mutable_fs_info();
    fs_info->set_fs_type(staros::FileStoreType::GS);

    // Call the function and verify the result
    auto scheme_or = StarOSWorker::build_scheme_from_shard_info(shard_info);
    EXPECT_TRUE(scheme_or.ok());
    EXPECT_EQ("gs://", scheme_or.value());
}

TEST_F(StarOSWorkerTest, test_fs_cache_concurrent) {
    staros::starlet::fslib::register_builtin_filesystems();
    staros::starlet::ShardInfo shard_info;
    shard_info.id = 1;
    auto fs_info = shard_info.path_info.mutable_fs_info();
    fs_info->set_fs_type(staros::FileStoreType::S3);
    auto s3_fs_info = fs_info->mutable_s3_fs_info();
    s3_fs_info->set_bucket("test_bucket");
    s3_fs_info->set_endpoint("test_endpoint");
    s3_fs_info->set_region("us-east-1");
    auto credential = s3_fs_info->mutable_credential();
    auto simple_credential = credential->mutable_simple_credential();
    simple_credential->set_access_key("test_ak");
    simple_credential->set_access_key_secret("test_sk");
    shard_info.path_info.set_full_path(absl::StrFormat("s3://%s/%d/", s3_fs_info->bucket(), time(NULL)));

    shard_info.cache_info.set_enable_cache(true);
    shard_info.cache_info.set_async_write_back(false);

    auto schema_or = StarOSWorker::build_scheme_from_shard_info(shard_info);
    EXPECT_TRUE(schema_or.ok());
    auto schema = schema_or.value();

    auto conf_or = shard_info.fslib_conf_from_this(false, "");
    EXPECT_TRUE(conf_or.ok());
    auto conf = conf_or.value();

    auto cache_key = StarOSWorker::get_cache_key(schema, conf);

    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);

    EXPECT_TRUE(worker->add_shard(shard_info).ok());

    std::shared_ptr<std::string> key1, key2;
    std::mutex mtx;
    std::condition_variable cv;
    bool ready = false;
    int ready_count = 0;

    EXPECT_FALSE(worker->lookup_fs_cache(cache_key));

    auto thread_func = [&](std::shared_ptr<std::string>& key) {
        {
            std::unique_lock<std::mutex> lock(mtx);
            ready_count++;
            cv.notify_all();
            cv.wait(lock, [&] { return ready; });
        }

        auto result = worker->build_filesystem_from_shard_info(shard_info, conf);
        EXPECT_TRUE(result.ok());
        key = result->first;
    };

    std::thread t1(thread_func, std::ref(key1));
    std::thread t2(thread_func, std::ref(key2));

    {
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [&] { return ready_count == 2; });
        ready = true;
    }
    cv.notify_all();

    t1.join();
    t2.join();

    EXPECT_EQ(key1.get(), key2.get());

    EXPECT_EQ(*key1, *key2);

    EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->get_shard_filesystem(shard_info.id, conf).ok());

    EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->remove_shard(shard_info.id).ok());

    EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    key1.reset();
    key2.reset();

    EXPECT_FALSE(worker->lookup_fs_cache(cache_key));
}

static StarOSWorker::ShardInfo make_s3_shard_info(StarOSWorker::ShardId id, const std::string& full_path) {
    StarOSWorker::ShardInfo info;
    info.id = id;
    auto* fs_info = info.path_info.mutable_fs_info();
    fs_info->set_fs_type(staros::FileStoreType::S3);
    auto* s3_fs_info = fs_info->mutable_s3_fs_info();
    s3_fs_info->set_bucket("test_bucket");
    s3_fs_info->set_endpoint("test_endpoint");
    s3_fs_info->set_region("us-east-1");
    auto* simple_credential = s3_fs_info->mutable_credential()->mutable_simple_credential();
    simple_credential->set_access_key("test_ak");
    simple_credential->set_access_key_secret("test_sk");
    info.path_info.set_full_path(full_path);
    info.cache_info.set_enable_cache(false);
    return info;
}

static StarOSWorker::ShardInfo make_s3_shard_info(StarOSWorker::ShardId id, const std::string& full_path,
                                                  int64_t fs_version) {
    auto info = make_s3_shard_info(id, full_path);
    info.path_info.mutable_fs_info()->set_version(fs_version);
    return info;
}

// A delivery built before a storage update can reach the worker after the one built after it: in another AddShard
// request, or added back after a starmgr fetch. It must not bring the old storage back; any other delivery replaces
// what the worker keeps, and every delivery notifies the listener.
TEST_F(StarOSWorkerTest, add_shard_ignores_an_older_storage_version) {
    StarOSWorker worker;
    std::vector<std::string> notified_paths;
    worker.register_add_shard_listener([&](StarOSWorker::ShardId id) {
        // Called with the worker unlocked, so it can look the shard up.
        auto info = worker.get_shard_info(id);
        notified_paths.push_back(info.ok() ? info->path_info.full_path() : info.status().ToString());
    });
    ASSERT_TRUE(worker.add_shard(make_s3_shard_info(11001, "s3://test_bucket/v2", 2)).ok());
    ASSERT_TRUE(worker.add_shard(make_s3_shard_info(11001, "s3://test_bucket/v1", 1)).ok());
    auto kept = worker.get_shard_info(11001);
    ASSERT_TRUE(kept.ok()) << kept.status();
    EXPECT_EQ("s3://test_bucket/v2", kept->path_info.full_path());
    EXPECT_EQ((std::vector<std::string>{"s3://test_bucket/v2", "s3://test_bucket/v2"}), notified_paths);

    auto same_version = make_s3_shard_info(11001, "s3://test_bucket/v2", 2);
    same_version.hash_code = 7;
    ASSERT_TRUE(worker.add_shard(same_version).ok());
    kept = worker.get_shard_info(11001);
    ASSERT_TRUE(kept.ok()) << kept.status();
    EXPECT_EQ(7, kept->hash_code);

    ASSERT_TRUE(worker.add_shard(make_s3_shard_info(11001, "s3://test_bucket/v3", 3)).ok());
    kept = worker.get_shard_info(11001);
    ASSERT_TRUE(kept.ok()) << kept.status();
    EXPECT_EQ("s3://test_bucket/v3", kept->path_info.full_path());
}

// Counts the filesystems `get_shard_filesystem` builds for an owned shard, and runs |on_first_build| once, after
// the first one is built and before it is attached to the shard.
class ShardFilesystemBuilds {
public:
    explicit ShardFilesystemBuilds(std::function<void()> on_first_build = nullptr)
            : _on_first_build(std::move(on_first_build)) {
        SyncPoint::GetInstance()->SetCallBack(kBuilt, [this](void*) {
            if (++_count == 1 && _on_first_build) {
                _on_first_build();
            }
        });
        SyncPoint::GetInstance()->EnableProcessing();
    }

    ~ShardFilesystemBuilds() {
        SyncPoint::GetInstance()->ClearCallBack(kBuilt);
        SyncPoint::GetInstance()->DisableProcessing();
    }

    int count() const { return _count; }

private:
    static constexpr const char* kBuilt = "StarOSWorker::get_shard_filesystem:built";
    std::function<void()> _on_first_build;
    int _count = 0;
};

// A worker installed as the global one, which a released filesystem cache key goes back to. Its shards are removed
// before the previous global worker is restored, so that their keys are released into this one.
class GlobalTestWorker {
public:
    GlobalTestWorker() : _origin(get_staros_worker()), _worker(std::make_shared<StarOSWorker>()) {
        staros::starlet::fslib::register_builtin_filesystems();
        set_staros_worker_for_test(_worker);
    }

    ~GlobalTestWorker() {
        for (auto id : _worker->shard_ids()) {
            (void)_worker->remove_shard(id);
        }
        set_staros_worker_for_test(_origin);
    }

    StarOSWorker* operator->() const { return _worker.get(); }

private:
    std::shared_ptr<StarOSWorker> _origin;
    std::shared_ptr<StarOSWorker> _worker;
};

// While `get_shard_filesystem` builds the filesystem of |info|, its credentials are rotated under storage version
// |update_version|. That lookup and the ones after it must get the filesystem of the rotated storage.
static void expect_filesystem_of_update(const StarOSWorker::ShardInfo& info, int64_t update_version) {
    auto update = info;
    auto* fs_info = update.path_info.mutable_fs_info();
    fs_info->set_version(update_version);
    fs_info->mutable_s3_fs_info()->mutable_credential()->mutable_simple_credential()->set_access_key("rotated_ak");

    GlobalTestWorker worker;
    ASSERT_TRUE(worker->add_shard(info).ok());
    ShardFilesystemBuilds builds([&] { ASSERT_TRUE(worker->add_shard(update).ok()); });
    auto first = worker->get_shard_filesystem(info.id, {});
    ASSERT_TRUE(first.ok()) << first.status();
    // Served from the filesystem cache while the shard holds the key of the filesystem of |update|.
    auto expected = worker->build_filesystem_from_shard_info(update, {});
    ASSERT_TRUE(expected.ok()) << expected.status();
    EXPECT_EQ(expected->second.get(), first->get());
    EXPECT_EQ(2, builds.count());

    auto second = worker->get_shard_filesystem(info.id, {});
    ASSERT_TRUE(second.ok()) << second.status();
    EXPECT_EQ(expected->second.get(), second->get());
    EXPECT_EQ(2, builds.count());
}

// A storage update that keeps the version, as one of an overlay's base store does: nothing invalidates the
// filesystem of the old storage, so attaching it would serve it to every later lookup.
TEST_F(StarOSWorkerTest, shard_filesystem_is_rebuilt_after_a_storage_update_during_its_build) {
    expect_filesystem_of_update(make_s3_shard_info(11002, "s3://test_bucket/db/tbl/p11002", 1), 1);
}

TEST_F(StarOSWorkerTest, shard_filesystem_is_rebuilt_after_a_new_storage_version_during_its_build) {
    expect_filesystem_of_update(make_s3_shard_info(11003, "s3://test_bucket/db/tbl/p11003", 1), 2);
}

// An update that only bumps the storage version leaves the configuration as it is, so the rebuild hashes to the
// cache entry of the filesystem it rejected; with extra configuration, the update's invalidation (of the default
// configuration) does not remove that entry either. The rejected filesystem goes with its key rather than being
// attached by the rebuild.
TEST_F(StarOSWorkerTest, rejected_shard_filesystem_is_not_reused_by_its_rebuild) {
    auto info = make_s3_shard_info(11006, "s3://test_bucket/db/tbl/p11006", 1);
    auto update = make_s3_shard_info(11006, "s3://test_bucket/db/tbl/p11006", 2);
    StarOSWorker::Configuration raw_path;
    raw_path[staros::starlet::fslib::kS3UseRawPathWithScheme] = "true";

    GlobalTestWorker worker;
    ASSERT_TRUE(worker->add_shard(info).ok());
    std::weak_ptr<StarOSWorker::FileSystem> rejected;
    ShardFilesystemBuilds builds([&] {
        // Served from the filesystem cache: the one just built for |info|.
        auto built = worker->build_filesystem_from_shard_info(info, raw_path);
        ASSERT_TRUE(built.ok()) << built.status();
        rejected = built->second;
        ASSERT_TRUE(worker->add_shard(update).ok());
    });
    auto fs = worker->get_shard_filesystem(info.id, raw_path);
    ASSERT_TRUE(fs.ok()) << fs.status();
    EXPECT_EQ(2, builds.count());
    EXPECT_TRUE(rejected.expired());
}

TEST_F(StarOSWorkerTest, shard_filesystem_built_without_a_storage_change_is_kept) {
    GlobalTestWorker worker;
    {
        ASSERT_TRUE(worker->add_shard(make_s3_shard_info(11004, "s3://test_bucket/db/tbl/p11004", 1)).ok());
        ShardFilesystemBuilds builds;
        auto first = worker->get_shard_filesystem(11004, {});
        ASSERT_TRUE(first.ok()) << first.status();
        auto second = worker->get_shard_filesystem(11004, {});
        ASSERT_TRUE(second.ok()) << second.status();
        EXPECT_EQ(first->get(), second->get());
        EXPECT_EQ(1, builds.count());
    }
    {
        // Re-delivered with the same storage while the filesystem is built, as after a replica change.
        auto info = make_s3_shard_info(11005, "s3://test_bucket/db/tbl/p11005", 1);
        auto redelivery = info;
        redelivery.hash_code = 7;
        ASSERT_TRUE(worker->add_shard(info).ok());
        ShardFilesystemBuilds builds([&] { ASSERT_TRUE(worker->add_shard(redelivery).ok()); });
        auto first = worker->get_shard_filesystem(11005, {});
        ASSERT_TRUE(first.ok()) << first.status();
        auto kept = worker->get_shard_info(11005);
        ASSERT_TRUE(kept.ok()) << kept.status();
        EXPECT_EQ(7, kept->hash_code);
        auto second = worker->get_shard_filesystem(11005, {});
        ASSERT_TRUE(second.ok()) << second.status();
        EXPECT_EQ(first->get(), second->get());
        EXPECT_EQ(1, builds.count());
    }
}

static std::set<StarOSWorker::ShardId> owned_shard_ids(const StarOSWorker& worker) {
    auto ids = worker.shard_ids();
    std::set<StarOSWorker::ShardId> id_set(ids.begin(), ids.end());
    EXPECT_EQ(ids.size(), id_set.size()) << "a shard id is listed twice";
    return id_set;
}

// Every id pattern a worker may own, dense, strided or near the end of the id space, stays reachable
// through a lookup and through each walk over all the owned shards.
TEST_F(StarOSWorkerTest, owned_shards_are_reachable_for_every_id_pattern) {
    using ShardId = StarOSWorker::ShardId;
    StarOSWorker worker;
    auto& shard_count_metric = StarRocksMetrics::instance()->staros_shard_count;
    std::set<ShardId> expected;
    for (ShardId i = 0; i < 1000; i++) {
        expected.insert(10000 + i);
        expected.insert((i + 1) << 7);
        expected.insert((i + 1) << 20);
        expected.insert(std::numeric_limits<ShardId>::max() - i);
    }
    for (auto id : expected) {
        StarOSWorker::ShardInfo info;
        info.id = id;
        info.hash_code = static_cast<int>(id % 1000);
        ASSERT_TRUE(worker.add_shard(info).ok());
    }

    auto expect_owned = [&](const std::set<ShardId>& ids) {
        EXPECT_EQ(ids.size(), shard_count_metric.value());
        for (auto id : ids) {
            auto info = worker.get_shard_info(id);
            ASSERT_TRUE(info.ok()) << id;
            EXPECT_EQ(id, info->id);
            EXPECT_EQ(static_cast<int>(id % 1000), info->hash_code);
        }
        EXPECT_EQ(ids, owned_shard_ids(worker));
        std::set<ShardId> from_infos;
        for (const auto& info : worker.shards()) {
            from_infos.insert(info.id);
        }
        EXPECT_EQ(ids, from_infos);
        auto worker_info = worker.worker_info();
        ASSERT_TRUE(worker_info.ok());
        EXPECT_EQ(ids, worker_info->shards);
    };
    expect_owned(expected);

    std::set<ShardId> removed;
    bool remove = false;
    for (auto it = expected.begin(); it != expected.end();) {
        remove = !remove;
        if (remove) {
            ASSERT_TRUE(worker.remove_shard(*it).ok());
            removed.insert(*it);
            it = expected.erase(it);
        } else {
            ++it;
        }
    }
    expect_owned(expected);
    for (auto id : removed) {
        EXPECT_TRUE(absl::IsNotFound(worker.get_shard_info(id).status())) << id;
    }
}

// The ids a worker owns can share a stride. Such shards must still spread over all the submaps, or
// their lookups contend on one lock again and a submap outgrows `kMaxShardsPerSubmap` before the worker
// reaches `kMaxExpectedShards`.
TEST_F(StarOSWorkerTest, strided_shard_ids_spread_over_the_submaps) {
    using ShardId = StarOSWorker::ShardId;
    constexpr size_t kSubmaps = size_t{1} << StarOSWorker::kShardMapSubmapBits;
    constexpr size_t kShardsPerSubmap = 64;
    for (int shift : {0, 7, 20, 32}) {
        StarOSWorker worker;
        for (ShardId i = 0; i < kSubmaps * kShardsPerSubmap; i++) {
            StarOSWorker::ShardInfo info;
            info.id = 1 + (i << shift);
            ASSERT_TRUE(worker.add_shard(info).ok());
        }
        // No submap is left empty, and none holds more than twice its share.
        for (size_t submap = 0; submap < kSubmaps; submap++) {
            size_t size = 0;
            worker._shards.with_submap(submap, [&](const auto& set) { size = set.size(); });
            EXPECT_GT(size, 0) << "stride 2^" << shift << ", submap " << submap;
            EXPECT_LE(size, kShardsPerSubmap * 2) << "stride 2^" << shift << ", submap " << submap;
        }
    }
}

// Adds, re-adds and removes racing on many shards, with lookups and walks over all the shards running
// alongside, leave exactly the shards added last, and the shard count gauge at their number.
TEST_F(StarOSWorkerTest, concurrent_shard_updates_keep_contents_and_count) {
    using ShardId = StarOSWorker::ShardId;
    constexpr ShardId kWriters = 8;
    constexpr ShardId kShardsPerWriter = 2000;
    constexpr int kRounds = 3;
    StarOSWorker worker;
    std::atomic<bool> stop{false};
    std::vector<std::thread> observers;
    observers.emplace_back([&] {
        while (!stop.load()) {
            auto ids = worker.shard_ids();
            EXPECT_LE(ids.size(), kWriters * kShardsPerWriter);
            auto worker_info = worker.worker_info();
            EXPECT_TRUE(worker_info.ok());
            EXPECT_LE(worker.shards().size(), kWriters * kShardsPerWriter);
        }
    });
    for (int r = 0; r < 4; r++) {
        observers.emplace_back([&, r] {
            std::mt19937_64 rng(r);
            while (!stop.load()) {
                const ShardId id = 1 + rng() % (kWriters * kShardsPerWriter);
                auto info = worker.get_shard_info(id);
                if (info.ok()) {
                    EXPECT_EQ(id, info->id);
                } else {
                    EXPECT_TRUE(absl::IsNotFound(info.status())) << info.status();
                }
            }
        });
    }

    std::vector<std::thread> writers;
    for (ShardId w = 0; w < kWriters; w++) {
        writers.emplace_back([&, w] {
            const ShardId first = 1 + w * kShardsPerWriter;
            for (int round = 0; round < kRounds; round++) {
                for (ShardId id = first; id < first + kShardsPerWriter; id++) {
                    StarOSWorker::ShardInfo info;
                    info.id = id;
                    EXPECT_TRUE(worker.add_shard(info).ok());
                    // A repeated add replaces the shard info without counting the shard again.
                    EXPECT_TRUE(worker.add_shard(info).ok());
                }
                const bool last_round = round + 1 == kRounds;
                for (ShardId id = first; id < first + kShardsPerWriter; id++) {
                    if (!last_round || id % 3 == 0) {
                        EXPECT_TRUE(worker.remove_shard(id).ok());
                    }
                }
            }
        });
    }
    for (auto& t : writers) {
        t.join();
    }
    stop = true;
    for (auto& t : observers) {
        t.join();
    }

    std::set<ShardId> expected;
    for (ShardId id = 1; id <= kWriters * kShardsPerWriter; id++) {
        if (id % 3 != 0) {
            expected.insert(id);
        }
    }
    EXPECT_EQ(expected, owned_shard_ids(worker));
    EXPECT_EQ(expected.size(), StarRocksMetrics::instance()->staros_shard_count.value());
}

// Many threads resolve the filesystems of many owned shards while the filesystem cache is emptied
// under them, so lookups keep missing and rebuilding. Every call succeeds, and once the cache is left
// alone, shards on the same storage share one filesystem that later lookups keep returning.
TEST_F(StarOSWorkerTest, concurrent_owned_shard_filesystems_survive_cache_misses) {
    using ShardId = StarOSWorker::ShardId;
    staros::starlet::fslib::register_builtin_filesystems();
    // A released filesystem key erases its entry through the global worker.
    auto origin = get_staros_worker();
    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);
    DeferOp restore([&] { set_staros_worker_for_test(origin); });
    // Room for every filesystem, so only the pruning below makes lookups miss.
    worker->set_fs_cache_capacity(1 << 20);

    constexpr ShardId kShards = 256;
    constexpr ShardId kPaths = 4;
    constexpr ShardId kFirstId = 20001;
    for (ShardId i = 0; i < kShards; i++) {
        auto info = make_s3_shard_info(kFirstId + i, absl::StrFormat("s3://test_bucket/db/tbl/p%d", i % kPaths));
        ASSERT_TRUE(worker->add_shard(info).ok());
    }

    std::atomic<bool> stop{false};
    std::thread pruner([&] {
        while (!stop.load()) {
            worker->_fs_cache->prune();
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; t++) {
        threads.emplace_back([&, t] {
            std::mt19937_64 rng(t);
            for (int i = 0; i < 2000; i++) {
                const ShardId id = kFirstId + rng() % kShards;
                auto handle = worker->get_shard_filesystem(id, {});
                ASSERT_TRUE(handle.ok()) << handle.status();
                EXPECT_NE(nullptr, *handle);
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    stop = true;
    pruner.join();

    std::vector<std::shared_ptr<staros::starlet::fslib::FileSystem>> first(kShards);
    for (ShardId i = 0; i < kShards; i++) {
        auto handle = worker->get_shard_filesystem(kFirstId + i, {});
        ASSERT_TRUE(handle.ok()) << handle.status();
        first[i] = std::move(handle).value();
    }
    for (ShardId i = 0; i < kShards; i++) {
        auto again = worker->get_shard_filesystem(kFirstId + i, {});
        ASSERT_TRUE(again.ok()) << again.status();
        EXPECT_EQ(first[i].get(), again->get()) << i;
        EXPECT_EQ(first[i % kPaths].get(), first[i].get()) << i;
    }
}

// Builds a filesystem for each of |count| partitions of one table and returns the keys of their filesystem
// cache entries. FE gives every partition its own path, so each partition gets its own entry. A caller
// holds the keys for as long as the entries must stay: releasing a key erases its entry.
static std::vector<std::shared_ptr<std::string>> build_partition_filesystems(StarOSWorker* worker, int count) {
    std::vector<std::shared_ptr<std::string>> keys;
    keys.reserve(count);
    for (int i = 0; i < count; ++i) {
        auto info = make_s3_shard_info(20000 + i, absl::StrFormat("s3://test_bucket/db/tbl/p%d", i));
        auto built = worker->build_filesystem_from_shard_info(info, {});
        EXPECT_TRUE(built.ok()) << built.status();
        if (built.ok()) {
            keys.push_back(std::move(built->first));
        }
    }
    return keys;
}

// Whether the filesystem cache still holds its entry under |key| itself, rather than under another key for the
// same configuration or not at all.
static bool is_live_fs_cache_key(StarOSWorker* worker, const std::shared_ptr<std::string>& key) {
    if (key == nullptr) {
        return false;
    }
    auto value_or = worker->find_fs_cache(*key);
    return value_or.ok() && value_or->first == key;
}

static int count_live_fs_cache_keys(StarOSWorker* worker, const std::vector<std::shared_ptr<std::string>>& keys) {
    return std::count_if(keys.begin(), keys.end(),
                         [&](const std::shared_ptr<std::string>& key) { return is_live_fs_cache_key(worker, key); });
}

// What the filesystem cache charges a filesystem: the 1 it is inserted with plus its handle and key.
static size_t fs_cache_entry_charge(const std::string& key) {
    return 1 + LRUCache::key_handle_size(CacheKey(key));
}

// `starlet_filesystem_instance_cache_capacity` is a number of filesystems. A node that reads more
// partitions than that number misses the cache on almost every lookup and builds a new filesystem each time,
// so a number of partitions well below the capacity must all stay cached, although the cache itself charges each
// entry its handle and key as well.
TEST_F(StarOSWorkerTest, fs_cache_capacity_counts_filesystems) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int32_t, config::starlet_filesystem_instance_cache_capacity, 10000);
    // A released key erases its entry through the global worker.
    auto origin = get_staros_worker();
    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);
    DeferOp restore([&] { set_staros_worker_for_test(origin); });

    // Each LRU shard holds a 32nd of the capacity, so stay well below it.
    constexpr int kPartitions = 1000;
    auto keys = build_partition_filesystems(worker.get(), kPartitions);
    ASSERT_EQ(kPartitions, keys.size());
    EXPECT_EQ(kPartitions, count_live_fs_cache_keys(worker.get(), keys));
    // Every filesystem is charged the same, which the conversion of the capacity relies on.
    const size_t entry_charge = fs_cache_entry_charge(*keys.front());
    EXPECT_EQ(kPartitions * entry_charge, worker->_fs_cache->get_memory_usage());
    EXPECT_EQ(10000 * entry_charge, worker->_fs_cache->get_capacity());
}

// Each LRU shard of the filesystem cache gets a 32nd of its capacity, so a multiple of 32 divides evenly.
static constexpr int kExactFsCacheCapacity = 4 * kNumShards;

// The exact bound: once every LRU shard overflows, the cache holds exactly as many filesystems as its capacity.
// One fewer per shard means each filesystem is charged more than the capacity was converted for; the usage check
// catches a charge that is off in either direction.
TEST_F(StarOSWorkerTest, fs_cache_holds_exactly_its_capacity) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int32_t, config::starlet_filesystem_instance_cache_capacity, kExactFsCacheCapacity);
    auto origin = get_staros_worker();
    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);
    DeferOp restore([&] { set_staros_worker_for_test(origin); });

    // About 31 partitions per LRU shard, well above the 4 each one holds.
    constexpr int kPartitions = 1000;
    auto keys = build_partition_filesystems(worker.get(), kPartitions);
    ASSERT_EQ(kPartitions, keys.size());
    EXPECT_EQ(kExactFsCacheCapacity, count_live_fs_cache_keys(worker.get(), keys));
    const size_t entry_charge = fs_cache_entry_charge(*keys.front());
    EXPECT_EQ(kExactFsCacheCapacity * entry_charge, worker->_fs_cache->get_memory_usage());
    EXPECT_EQ(kExactFsCacheCapacity * entry_charge, worker->_fs_cache->get_capacity());
}

// The config is mutable: raising it through `set_fs_cache_capacity` makes room for that many more filesystems,
// and lowering it evicts down to exactly that many.
TEST_F(StarOSWorkerTest, fs_cache_capacity_update_counts_filesystems) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int32_t, config::starlet_filesystem_instance_cache_capacity, 64);
    auto origin = get_staros_worker();
    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);
    DeferOp restore([&] { set_staros_worker_for_test(origin); });

    constexpr int kPartitions = 1000;
    auto evicted = build_partition_filesystems(worker.get(), kPartitions);
    ASSERT_EQ(kPartitions, evicted.size());
    // 64 filesystems split over 32 LRU shards: 2 per shard.
    const size_t entry_charge = fs_cache_entry_charge(*evicted.front());
    EXPECT_GT(count_live_fs_cache_keys(worker.get(), evicted), 0);
    EXPECT_LE(worker->_fs_cache->get_memory_usage(), 64 * entry_charge);

    worker->set_fs_cache_capacity(10000);
    auto keys = build_partition_filesystems(worker.get(), kPartitions);
    ASSERT_EQ(kPartitions, keys.size());
    EXPECT_EQ(kPartitions, count_live_fs_cache_keys(worker.get(), keys));
    EXPECT_EQ(kPartitions * entry_charge, worker->_fs_cache->get_memory_usage());

    worker->set_fs_cache_capacity(kExactFsCacheCapacity);
    EXPECT_EQ(kExactFsCacheCapacity, count_live_fs_cache_keys(worker.get(), keys));
    EXPECT_EQ(kExactFsCacheCapacity * entry_charge, worker->_fs_cache->get_memory_usage());
}

// Verify that a cache hit in retrieve_shard_info() does not trigger the fallback path
// and therefore does not increment the fallback counters.
TEST_F(StarOSWorkerTest, test_fallback_metric_not_incremented_on_cache_hit) {
    auto* metrics = StarRocksMetrics::instance();
    int64_t before_total = metrics->staros_shard_info_fallback_total.value();
    int64_t before_failed = metrics->staros_shard_info_fallback_failed_total.value();

    auto worker = std::make_unique<StarOSWorker>();
    StarOSWorker::ShardInfo info;
    info.id = 7;
    ASSERT_TRUE(worker->add_shard(info).ok());

    auto got = worker->retrieve_shard_info(7);
    ASSERT_TRUE(got.ok());
    EXPECT_EQ(7u, got.value().id);
    // Cache hit -- neither counter should move.
    EXPECT_EQ(before_total, metrics->staros_shard_info_fallback_total.value());
    EXPECT_EQ(before_failed, metrics->staros_shard_info_fallback_failed_total.value());
}

// Mock starmgr gRPC service that returns an error for every GetShard request.
class ErrorStarMgrService : public staros::StarManager::Service {
public:
    ::grpc::Status GetShard(::grpc::ServerContext* /*context*/, const staros::GetShardRequest* /*req*/,
                            staros::GetShardResponse* /*reply*/) override {
        return ::grpc::Status(::grpc::StatusCode::INTERNAL, "mock starmgr error");
    }
    ::grpc::Status WorkerHeartbeat(::grpc::ServerContext* /*context*/, const staros::WorkerHeartbeatRequest* /*req*/,
                                   staros::WorkerHeartbeatResponse* /*reply*/) override {
        return ::grpc::Status::OK;
    }
};

TEST_F(StarOSWorkerTest, test_fallback_metric_increments_on_cache_miss_failure) {
    // Start a mock starmgr gRPC server on localhost that returns error for GetShard.
    ErrorStarMgrService mock_service;
    int port = 0;
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&mock_service);
    auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);
    ASSERT_GT(port, 0);

    // Save original Starlet and set up a temporary one pointing at our mock.
    // Use DeferOp to guarantee cleanup on all exit paths (including ASSERT_* failures).
    auto orig_starlet = swap_starlet_for_test(nullptr);
    DeferOp restore_starlet([&orig_starlet, &server] {
        auto starlet = swap_starlet_for_test(nullptr);
        if (starlet) {
            starlet->stop();
        }
        (void)swap_starlet_for_test(std::move(orig_starlet));
        server->Shutdown();
    });

    auto worker = std::make_shared<StarOSWorker>();
    auto starlet = std::make_shared<staros::starlet::Starlet>(worker);
    auto* starlet_ptr = starlet.get();
    (void)swap_starlet_for_test(std::move(starlet));
    staros::starlet::StarletConfig config;
    config.rpc_port = 0;
    config.heartbeat_interval = 10;
    starlet_ptr->init(config);
    starlet_ptr->start();
    starlet_ptr->set_star_mgr_addr("127.0.0.1:" + std::to_string(port));
    ASSERT_TRUE(starlet_ptr->is_ready());

    auto* metrics = StarRocksMetrics::instance();
    int64_t before_total = metrics->staros_shard_info_fallback_total.value();
    int64_t before_failed = metrics->staros_shard_info_fallback_failed_total.value();

    // Shard 99 is not in the local cache, so retrieve_shard_info triggers the real
    // _fetch_shard_info_from_remote -> Starlet get_shard_info() -> mock starmgr -> error.
    auto got = worker->retrieve_shard_info(99);
    ASSERT_FALSE(got.ok());
    EXPECT_EQ(before_total + 1, metrics->staros_shard_info_fallback_total.value());
    EXPECT_EQ(before_failed + 1, metrics->staros_shard_info_fallback_failed_total.value());
}

namespace {

struct UploadThresholdMapping {
    const char* be_config;
    const char* starlet_flag;
};

const UploadThresholdMapping kUploadThresholdMappings[] = {
        {"starlet_fslib_s3_max_single_part_size", "fslib_s3_max_single_part_size"},
        {"starlet_fslib_s3_min_upload_part_size", "fslib_s3_min_upload_part_size"},
        {"starlet_fslib_gcs_max_single_part_size", "fslib_gs_max_single_part_size"},
        {"starlet_fslib_azure_storage_max_single_part_size", "fslib_azure_storage_max_single_part_size"},
        {"starlet_fslib_azure_storage_min_upload_part_size", "fslib_azure_storage_min_upload_part_size"},
};

} // namespace

// The BE config default must equal the starlet gflag's registered default, so that merging this
// feature changes no behavior. Both sides read declared defaults, never mutable current values.
TEST_F(StarOSWorkerTest, upload_threshold_config_defaults_match_starlet) {
    auto configs = config::list_configs();
    for (const auto& mapping : kUploadThresholdMappings) {
        auto it = std::find_if(configs.begin(), configs.end(),
                               [&](const config::ConfigInfo& info) { return info.name == mapping.be_config; });
        ASSERT_NE(configs.end(), it) << "missing BE config " << mapping.be_config;

        gflags::CommandLineFlagInfo flag_info;
        ASSERT_TRUE(gflags::GetCommandLineFlagInfo(mapping.starlet_flag, &flag_info))
                << "missing starlet gflag " << mapping.starlet_flag;

        EXPECT_EQ(flag_info.default_value, it->defval)
                << mapping.be_config << " default drifted from " << mapping.starlet_flag;
    }

    // Direct typed references: a wrong DECLARE_ type or a misspelled flag name fails to build.
    // Binding to `const int64_t*` is the whole check; no current value is read.
    [[maybe_unused]] const int64_t* const typed_flags[] = {
            &FLAGS_fslib_s3_max_single_part_size, &FLAGS_fslib_s3_min_upload_part_size,
            &FLAGS_fslib_gs_max_single_part_size, &FLAGS_fslib_azure_storage_max_single_part_size,
            &FLAGS_fslib_azure_storage_min_upload_part_size};
    static_assert(std::size(kUploadThresholdMappings) == std::size(typed_flags),
                  "every mapped config needs a typed flag reference above");
}

// Distinct values per flag, so deleting one assignment or swapping two fails.
TEST_F(StarOSWorkerTest, upload_threshold_configs_applied_at_startup) {
    gflags::FlagSaver flag_saver;
    SCOPED_UPDATE(int64_t, config::starlet_fslib_s3_max_single_part_size, 11L << 20);
    SCOPED_UPDATE(int64_t, config::starlet_fslib_s3_min_upload_part_size, 12L << 20);
    SCOPED_UPDATE(int64_t, config::starlet_fslib_gcs_max_single_part_size, 13L << 20);
    SCOPED_UPDATE(int64_t, config::starlet_fslib_azure_storage_max_single_part_size, 14L << 20);
    SCOPED_UPDATE(int64_t, config::starlet_fslib_azure_storage_min_upload_part_size, 15L << 20);

    apply_starlet_upload_threshold_configs();

    EXPECT_EQ(11L << 20, FLAGS_fslib_s3_max_single_part_size);
    EXPECT_EQ(12L << 20, FLAGS_fslib_s3_min_upload_part_size);
    EXPECT_EQ(13L << 20, FLAGS_fslib_gs_max_single_part_size);
    EXPECT_EQ(14L << 20, FLAGS_fslib_azure_storage_max_single_part_size);
    EXPECT_EQ(15L << 20, FLAGS_fslib_azure_storage_min_upload_part_size);
}

// A non-positive config value must not be applied; whatever was already effective stays.
// Covers all five mappings, with a distinct sentinel prior value per flag, so a crossed pair fails.
TEST_F(StarOSWorkerTest, upload_threshold_configs_reject_non_positive_at_startup) {
    gflags::FlagSaver flag_saver;
    FLAGS_fslib_s3_max_single_part_size = 7L << 20;
    FLAGS_fslib_s3_min_upload_part_size = 8L << 20;
    FLAGS_fslib_gs_max_single_part_size = 9L << 20;
    FLAGS_fslib_azure_storage_max_single_part_size = 10L << 20;
    FLAGS_fslib_azure_storage_min_upload_part_size = 11L << 20;

    {
        SCOPED_UPDATE(int64_t, config::starlet_fslib_s3_max_single_part_size, 0);
        SCOPED_UPDATE(int64_t, config::starlet_fslib_s3_min_upload_part_size, -1);
        SCOPED_UPDATE(int64_t, config::starlet_fslib_gcs_max_single_part_size, 0);
        SCOPED_UPDATE(int64_t, config::starlet_fslib_azure_storage_max_single_part_size, -1);
        SCOPED_UPDATE(int64_t, config::starlet_fslib_azure_storage_min_upload_part_size, 0);
        apply_starlet_upload_threshold_configs();
    }

    EXPECT_EQ(7L << 20, FLAGS_fslib_s3_max_single_part_size);
    EXPECT_EQ(8L << 20, FLAGS_fslib_s3_min_upload_part_size);
    EXPECT_EQ(9L << 20, FLAGS_fslib_gs_max_single_part_size);
    EXPECT_EQ(10L << 20, FLAGS_fslib_azure_storage_max_single_part_size);
    EXPECT_EQ(11L << 20, FLAGS_fslib_azure_storage_min_upload_part_size);
}

// `shutdown_staros_worker()` releases the starlet runtime while an in-flight load may still be
// walking a StarOS-backed path. Every call that reaches starlet after that must report a status
// instead of dereferencing the released runtime. See issue #78883.
TEST_F(StarOSWorkerTest, starlet_calls_fail_after_runtime_release) {
    auto orig_starlet = swap_starlet_for_test(nullptr);
    DeferOp restore_starlet([&orig_starlet] { (void)swap_starlet_for_test(std::move(orig_starlet)); });
    ASSERT_EQ(nullptr, get_starlet());

    StarOSWorker worker;

    // A cache miss falls back to the remote fetch, which waits for starlet readiness. With no
    // starlet there is nothing to wait for, so the call must give up right away rather than burn
    // the full 5s readiness timeout.
    MonotonicStopWatch watch;
    watch.start();
    EXPECT_FALSE(worker.retrieve_shard_info(987654321).ok());
    EXPECT_LT(watch.elapsed_time(), 3L * 1000 * 1000 * 1000);
}

// `shutdown_staros_worker()` drops the process-wide starlet reference while an in-flight operation
// may still be using it. The reference that operation already holds must keep the runtime alive: a
// raw pointer would dangle across the blocking starmgr RPC behind `get_shard_info()`, and the
// use-after-free lands in the same `Starlet::_mutex` that a point-in-time null check cannot
// protect. See issue #78883.
TEST_F(StarOSWorkerTest, retained_starlet_outlives_shutdown_release) {
    auto worker = std::make_shared<StarOSWorker>();
    auto orig_starlet = swap_starlet_for_test(std::make_shared<staros::starlet::Starlet>(worker));
    DeferOp restore_starlet([&orig_starlet] { (void)swap_starlet_for_test(std::move(orig_starlet)); });

    // An in-flight operation resolves the runtime before shutdown retires it.
    auto held = get_starlet();
    ASSERT_NE(nullptr, held);

    {
        // Stands in for shutdown: stop the runtime and drop the process-wide reference. `held` is
        // the only remaining owner, so the object must survive this scope.
        auto retired = swap_starlet_for_test(nullptr);
        ASSERT_EQ(held.get(), retired.get());
        retired->stop();
    }
    ASSERT_EQ(nullptr, get_starlet());

    // Touches Starlet::_mutex, the member a use-after-free would have corrupted. Under ASAN this
    // is what fails if the retained reference stops keeping the runtime alive.
    EXPECT_FALSE(held->is_ready());
}

} // namespace starrocks
#endif
