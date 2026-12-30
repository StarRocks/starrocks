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
#include "compute_env/staros/staros_worker.h"

#include <aws/core/Aws.h>
#include <fslib/cache_fill.h>
#include <fslib/configuration.h>
#include <fslib/fslib_all_initializer.h>
#include <fslib/remote_read_scheduler.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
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

#include "base/concurrency/stopwatch.hpp"
#include "base/container/lru_cache.h"
#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_metrics_fwd.h"
#include "common/config_staros_worker_fwd.h"
#include "common/config_update_registry.h"
#include "common/configbase.h"
#include "common/gflags_utils.h"
#include "common/logging.h"
#include "common/shutdown_hook.h"
#include "common/system/cpu_info.h"
#include "common/util/table_metrics.h"
#include "compute_env/staros/staros_worker_metrics.h"
#include "compute_env/staros/staros_worker_runtime.h"
#include "fs/remote_read_context.h"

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

    auto& shard_count_metric = StarOSWorkerMetrics::instance()->staros_shard_count;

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

    auto conf_or = shard_info.fslib_conf_from_this(false, "");
    EXPECT_TRUE(conf_or.ok());
    auto conf = conf_or.value();

    // TODO: Re-enable lookup assertions after StarOSWorker filesystem-cache lookup behavior is fixed.
    // auto schema_or = StarOSWorker::build_scheme_from_shard_info(shard_info);
    // EXPECT_TRUE(schema_or.ok());
    // auto schema = schema_or.value();
    // auto local_conf_or = StarOSWorker::build_conf_from_shard_info(shard_info, &conf);
    // EXPECT_TRUE(local_conf_or.ok());
    // auto cache_key = StarOSWorker::get_cache_key(schema, local_conf_or.value());

    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);

    EXPECT_TRUE(worker->add_shard(shard_info).ok());

    // EXPECT_FALSE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->get_shard_filesystem(shard_info.id, conf).ok());

    // EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->remove_shard(shard_info.id).ok());

    // EXPECT_FALSE(worker->lookup_fs_cache(cache_key));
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

    auto conf_or = shard_info.fslib_conf_from_this(false, "");
    EXPECT_TRUE(conf_or.ok());
    auto conf = conf_or.value();

    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);

    EXPECT_TRUE(worker->add_shard(shard_info).ok());

    std::shared_ptr<std::string> key1, key2;
    std::mutex mtx;
    std::condition_variable cv;
    bool ready = false;
    int ready_count = 0;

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

    ASSERT_NE(nullptr, key1);
    ASSERT_NE(nullptr, key2);
    EXPECT_EQ(*key1, *key2);

    // TODO: Re-enable lookup assertions after StarOSWorker filesystem-cache lookup behavior is fixed.
    // auto cache_key = *key1;
    // EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->get_shard_filesystem(shard_info.id, conf).ok());

    // EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    EXPECT_TRUE(worker->remove_shard(shard_info.id).ok());

    // EXPECT_TRUE(worker->lookup_fs_cache(cache_key));

    key1.reset();
    key2.reset();

    // EXPECT_FALSE(worker->lookup_fs_cache(cache_key));
}

// Verify that a cache hit in retrieve_shard_info() does not trigger the fallback path
// and therefore does not increment the fallback counters.
// A worker whose starmgr fallback is observable, so a test can require that it never happens.
class RemoteCountingStarOSWorker : public StarOSWorker {
public:
    MOCK_METHOD((absl::StatusOr<staros::starlet::ShardInfo>), _fetch_shard_info_from_remote,
                (staros::starlet::ShardId id));
};

static StarOSWorker::ShardInfo make_s3_shard_info(StarOSWorker::ShardId id, const std::string& full_path,
                                                  int64_t fs_version) {
    StarOSWorker::ShardInfo info;
    info.id = id;
    info.hash_code = 0;
    auto* fs_info = info.path_info.mutable_fs_info();
    fs_info->set_fs_type(staros::FileStoreType::S3);
    fs_info->set_version(fs_version);
    auto* s3_fs_info = fs_info->mutable_s3_fs_info();
    s3_fs_info->set_bucket("test_bucket");
    s3_fs_info->set_endpoint("test_endpoint");
    s3_fs_info->set_region("us-east-1");
    auto* simple_credential = s3_fs_info->mutable_credential()->mutable_simple_credential();
    simple_credential->set_access_key("test_ak");
    simple_credential->set_access_key_secret("test_sk");
    info.path_info.set_full_path(full_path);
    info.cache_info.set_enable_cache(false);
    info.properties.emplace("indexId", "42");
    return info;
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
    auto& shard_count_metric = StarOSWorkerMetrics::instance()->staros_shard_count;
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
    EXPECT_EQ(expected.size(), StarOSWorkerMetrics::instance()->staros_shard_count.value());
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
        auto info = make_s3_shard_info(kFirstId + i, absl::StrFormat("s3://test_bucket/db/tbl/p%d", i % kPaths), 1);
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

// The load coordinator writes a combined txn log under the directory of a tablet it does not own. With
// the shard info the owner handed over, that resolves without a starmgr RPC.
TEST_F(StarOSWorkerTest, borrowed_shard_info_resolves_without_starmgr) {
    staros::starlet::fslib::register_builtin_filesystems();
    StarOSWorker owner;
    auto info = make_s3_shard_info(1001, "s3://test_bucket/db/tbl/p1", 1);
    ASSERT_TRUE(owner.add_shard(info).ok());
    EXPECT_TRUE(absl::IsNotFound(owner.export_shard_info(1002).status()));
    auto exported = owner.export_shard_info(1001);
    ASSERT_TRUE(exported.ok()) << exported.status();

    RemoteCountingStarOSWorker borrower;
    EXPECT_CALL(borrower, _fetch_shard_info_from_remote(::testing::_)).Times(0);
    ASSERT_TRUE(borrower.borrow_shard_info(*exported).ok());
    EXPECT_TRUE(borrower.has_borrowed_shard_info(1001));
    // Borrowing does not make the shard owned, so no ownership check changes its answer.
    EXPECT_TRUE(absl::IsNotFound(borrower.get_shard_info(1001).status()));

    auto* metrics = StarOSWorkerMetrics::instance();
    const int64_t borrowed_before = metrics->lake_tablet_location_handoff_hits_total.value();
    const int64_t fallback_before = metrics->staros_shard_info_fallback_total.value();

    auto retrieved = borrower.retrieve_shard_info(1001);
    ASSERT_TRUE(retrieved.ok()) << retrieved.status();
    EXPECT_EQ(info.path_info.full_path(), retrieved->path_info.full_path());
    EXPECT_EQ("42", retrieved->properties.at("indexId"));

    auto first = borrower.get_shard_filesystem(1001, {});
    ASSERT_TRUE(first.ok()) << first.status();
    // The next load writes through the same filesystem instead of building another one.
    auto second = borrower.get_shard_filesystem(1001, {});
    ASSERT_TRUE(second.ok()) << second.status();
    EXPECT_EQ(first->get(), second->get());

    EXPECT_EQ(borrowed_before + 3, metrics->lake_tablet_location_handoff_hits_total.value());
    EXPECT_EQ(fallback_before, metrics->staros_shard_info_fallback_total.value());
}

TEST_F(StarOSWorkerTest, borrowed_shard_info_never_shadows_an_owned_shard) {
    StarOSWorker owner;
    auto info = make_s3_shard_info(2001, "s3://test_bucket/db/tbl/p2", 1);
    ASSERT_TRUE(owner.add_shard(info).ok());
    auto exported = owner.export_shard_info(2001);
    ASSERT_TRUE(exported.ok()) << exported.status();

    // A worker that owns the shard ignores a handed-over copy.
    StarOSWorker also_owner;
    ASSERT_TRUE(also_owner.add_shard(info).ok());
    ASSERT_TRUE(also_owner.borrow_shard_info(*exported).ok());
    EXPECT_FALSE(also_owner.has_borrowed_shard_info(2001));

    // And a borrowed copy goes away once the shard is assigned here.
    StarOSWorker borrower;
    ASSERT_TRUE(borrower.borrow_shard_info(*exported).ok());
    EXPECT_TRUE(borrower.has_borrowed_shard_info(2001));
    ASSERT_TRUE(borrower.add_shard(info).ok());
    EXPECT_FALSE(borrower.has_borrowed_shard_info(2001));
}

// An owner that has not seen a storage update yet must not roll back the copy of one that has.
TEST_F(StarOSWorkerTest, borrowed_shard_info_keeps_the_newer_storage_version) {
    StarOSWorker stale_owner;
    ASSERT_TRUE(stale_owner.add_shard(make_s3_shard_info(3001, "s3://test_bucket/v1", 1)).ok());
    StarOSWorker fresh_owner;
    ASSERT_TRUE(fresh_owner.add_shard(make_s3_shard_info(3001, "s3://test_bucket/v2", 2)).ok());
    auto stale = stale_owner.export_shard_info(3001);
    auto fresh = fresh_owner.export_shard_info(3001);
    ASSERT_TRUE(stale.ok() && fresh.ok());

    StarOSWorker borrower;
    ASSERT_TRUE(borrower.borrow_shard_info(*fresh).ok());
    ASSERT_TRUE(borrower.borrow_shard_info(*stale).ok());
    auto retrieved = borrower.retrieve_shard_info(3001);
    ASSERT_TRUE(retrieved.ok()) << retrieved.status();
    EXPECT_EQ("s3://test_bucket/v2", retrieved->path_info.full_path());
}

// A credential rotation reaches a borrower only with the next handoff, which must then stop the
// filesystem built from the old credentials from being reused.
TEST_F(StarOSWorkerTest, borrowed_shard_info_rebuilds_the_filesystem_on_a_storage_update) {
    staros::starlet::fslib::register_builtin_filesystems();
    StarOSWorker old_owner;
    auto old_info = make_s3_shard_info(6001, "s3://test_bucket/db/tbl/p6", 1);
    ASSERT_TRUE(old_owner.add_shard(old_info).ok());
    StarOSWorker new_owner;
    auto new_info = make_s3_shard_info(6001, "s3://test_bucket/db/tbl/p6", 2);
    new_info.path_info.mutable_fs_info()
            ->mutable_s3_fs_info()
            ->mutable_credential()
            ->mutable_simple_credential()
            ->set_access_key("rotated_ak");
    ASSERT_TRUE(new_owner.add_shard(new_info).ok());
    auto old_exported = old_owner.export_shard_info(6001);
    auto new_exported = new_owner.export_shard_info(6001);
    ASSERT_TRUE(old_exported.ok() && new_exported.ok());

    RemoteCountingStarOSWorker borrower;
    EXPECT_CALL(borrower, _fetch_shard_info_from_remote(::testing::_)).Times(0);
    ASSERT_TRUE(borrower.borrow_shard_info(*old_exported).ok());
    auto before = borrower.get_shard_filesystem(6001, {});
    ASSERT_TRUE(before.ok()) << before.status();
    ASSERT_TRUE(borrower.borrow_shard_info(*new_exported).ok());
    auto after = borrower.get_shard_filesystem(6001, {});
    ASSERT_TRUE(after.ok()) << after.status();
    EXPECT_NE(before->get(), after->get());
}

// If no filesystem can be built from a handed-over shard info, the lookup falls back to starmgr, which
// is what it did before the handoff existed, instead of failing the write.
TEST_F(StarOSWorkerTest, borrowed_shard_info_falls_back_when_no_filesystem_can_be_built) {
    staros::starlet::fslib::register_builtin_filesystems();
    StarOSWorker owner;
    StarOSWorker::ShardInfo unusable;
    unusable.id = 7001;
    unusable.hash_code = 0;
    unusable.path_info.set_full_path("s3://test_bucket/db/tbl/p7"); // fs type left INVALID
    ASSERT_TRUE(owner.add_shard(unusable).ok());
    auto exported = owner.export_shard_info(7001);
    ASSERT_TRUE(exported.ok()) << exported.status();

    RemoteCountingStarOSWorker borrower;
    ASSERT_TRUE(borrower.borrow_shard_info(*exported).ok());
    ASSERT_TRUE(borrower.has_borrowed_shard_info(7001));
    EXPECT_CALL(borrower, _fetch_shard_info_from_remote(7001))
            .WillOnce(::testing::Return(make_s3_shard_info(7001, "s3://test_bucket/db/tbl/p7", 1)));
    auto handle = borrower.get_shard_filesystem(7001, {});
    ASSERT_TRUE(handle.ok()) << handle.status();
}

TEST_F(StarOSWorkerTest, expired_borrowed_shard_info_falls_back_to_starmgr) {
    auto info = make_s3_shard_info(4001, "s3://test_bucket/db/tbl/p4", 1);
    RemoteCountingStarOSWorker borrower;
    {
        std::lock_guard l(borrower._borrowed_mtx);
        borrower.insert_borrowed_shard_info_locked(
                4001, new StarOSWorker::BorrowedShardInfo{info, nullptr, MonotonicSeconds() - 1, false});
    }
    EXPECT_FALSE(borrower.has_borrowed_shard_info(4001));
    EXPECT_CALL(borrower, _fetch_shard_info_from_remote(4001)).WillOnce(::testing::Return(info));
    auto retrieved = borrower.retrieve_shard_info(4001);
    ASSERT_TRUE(retrieved.ok()) << retrieved.status();
}

// A TTL of 0 is a kill switch: it stops using what was borrowed before too, not only new borrowing.
TEST_F(StarOSWorkerTest, borrowed_shard_info_unused_while_the_ttl_is_zero) {
    StarOSWorker owner;
    auto info = make_s3_shard_info(5001, "s3://test_bucket/db/tbl/p5", 1);
    ASSERT_TRUE(owner.add_shard(info).ok());
    auto exported = owner.export_shard_info(5001);
    ASSERT_TRUE(exported.ok()) << exported.status();

    RemoteCountingStarOSWorker borrower;
    ASSERT_TRUE(borrower.borrow_shard_info(*exported).ok());
    ASSERT_TRUE(borrower.has_borrowed_shard_info(5001));
    {
        SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 0);
        EXPECT_FALSE(borrower.has_borrowed_shard_info(5001));
        EXPECT_CALL(borrower, _fetch_shard_info_from_remote(5001)).WillOnce(::testing::Return(info));
        ASSERT_TRUE(borrower.retrieve_shard_info(5001).ok());

        // Nothing handed over while 0 is kept.
        StarOSWorker other_borrower;
        ASSERT_TRUE(other_borrower.borrow_shard_info(*exported).ok());
        SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
        EXPECT_FALSE(other_borrower.has_borrowed_shard_info(5001));
    }
    EXPECT_TRUE(borrower.has_borrowed_shard_info(5001));
}

// lake_tablet_location_handoff_entries is the number of borrowed shard infos held: a handoff adds one, a refresh
// replaces it, and an assignment to this worker, the LRU's eviction or the worker going away drops it.
TEST_F(StarOSWorkerTest, borrowed_shard_count_tracks_the_held_entries) {
    auto& count = StarOSWorkerMetrics::instance()->lake_tablet_location_handoff_entries;
    const int64_t base = count.value();
    StarOSWorker owner;
    std::vector<std::string> exported;
    for (int64_t id : {8001, 8002}) {
        ASSERT_TRUE(owner.add_shard(make_s3_shard_info(id, "s3://test_bucket/db/tbl/p8", 1)).ok());
        auto info = owner.export_shard_info(id);
        ASSERT_TRUE(info.ok()) << info.status();
        exported.push_back(std::move(info).value());
    }
    {
        StarOSWorker borrower;
        ASSERT_TRUE(borrower.borrow_shard_info(exported[0]).ok());
        ASSERT_TRUE(borrower.borrow_shard_info(exported[1]).ok());
        EXPECT_EQ(base + 2, count.value());
        // A refresh replaces the entry.
        ASSERT_TRUE(borrower.borrow_shard_info(exported[1]).ok());
        EXPECT_EQ(base + 2, count.value());
        // Assigned to this worker: no longer borrowed.
        ASSERT_TRUE(borrower.add_shard(make_s3_shard_info(8001, "s3://test_bucket/db/tbl/p8", 1)).ok());
        EXPECT_EQ(base + 1, count.value());
        EXPECT_FALSE(borrower.has_borrowed_shard_info(8001));
        EXPECT_TRUE(borrower.has_borrowed_shard_info(8002));
    }
    EXPECT_EQ(base, count.value());
}

// The borrowed shard infos live in a capacity-bounded LRU: what does not fit is evicted, with no sweep
// and no load needed to make room.
TEST_F(StarOSWorkerTest, borrowed_shard_infos_are_bounded_by_the_cache_capacity) {
    auto& count = StarOSWorkerMetrics::instance()->lake_tablet_location_handoff_entries;
    const int64_t base = count.value();
    StarOSWorker owner;
    ASSERT_TRUE(owner.add_shard(make_s3_shard_info(8101, "s3://test_bucket/db/tbl/p81", 1)).ok());
    auto exported = owner.export_shard_info(8101);
    ASSERT_TRUE(exported.ok()) << exported.status();

    StarOSWorker borrower;
    borrower._borrowed_cache.reset(new_lru_cache(1)); // smaller than any entry
    ASSERT_TRUE(borrower.borrow_shard_info(*exported).ok());
    EXPECT_FALSE(borrower.has_borrowed_shard_info(8101));
    EXPECT_EQ(base, count.value());
}

TEST_F(StarOSWorkerTest, borrowed_shard_info_dynamic_fields_trigger_capacity_eviction) {
    staros::starlet::fslib::register_builtin_filesystems();
    auto& count = StarOSWorkerMetrics::instance()->lake_tablet_location_handoff_entries;
    const int64_t base = count.value();
    // Use two keys in the same LRU shard so their combined charge exceeds its capacity.
    auto cache_shard = [](StarOSWorker::ShardId id) {
        const auto key = std::to_string(id);
        return CacheKey(key).hash(key.data(), key.size(), 0) >> (32 - kNumShardBits);
    };
    const StarOSWorker::ShardId first_id = 8201;
    auto second_id = first_id + 1;
    while (cache_shard(first_id) != cache_shard(second_id)) {
        ++second_id;
    }
    for (bool large_properties : {true, false}) {
        SCOPED_TRACE(large_properties ? "properties" : "replicas");
        {
            StarOSWorker owner;
            auto info = make_s3_shard_info(first_id, "s3://test_bucket/db/tbl/p82", 1);
            if (large_properties) {
                // Exercise both property keys and values.
                info.properties.emplace(std::string(150 * 1024, 'k'), std::string(150 * 1024, 'v'));
            } else {
                // Even scalar-only protobuf replicas occupy memory in the retained vector.
                info.replicas.resize(256 * 1024 / sizeof(staros::ReplicaInfoLite));
                for (size_t i = 0; i < info.replicas.size(); ++i) {
                    info.replicas[i].set_worker_id(i + 1);
                }
            }
            ASSERT_TRUE(owner.add_shard(info).ok());
            auto first = owner.export_shard_info(first_id);
            ASSERT_TRUE(first.ok()) << first.status();
            ASSERT_TRUE(owner.add_shard(make_s3_shard_info(second_id, "s3://test_bucket/db/tbl/p82", 1)).ok());
            auto small = owner.export_shard_info(second_id);
            ASSERT_TRUE(small.ok()) << small.status();
            info.id = second_id;
            ASSERT_TRUE(owner.add_shard(info).ok());
            auto second = owner.export_shard_info(second_id);
            ASSERT_TRUE(second.ok()) << second.status();

            RemoteCountingStarOSWorker borrower;
            EXPECT_CALL(borrower, _fetch_shard_info_from_remote(::testing::_)).Times(0);
            ASSERT_TRUE(borrower.borrow_shard_info(*first).ok());
            ASSERT_TRUE(borrower.has_borrowed_shard_info(first_id));
            EXPECT_EQ(base + 1, count.value());
            ASSERT_TRUE(borrower.borrow_shard_info(*small).ok());
            EXPECT_EQ(base + 2, count.value());
            // Refreshing the large entry must not evict the small neighbor: both still fit.
            ASSERT_TRUE(borrower.borrow_shard_info(*first).ok());
            EXPECT_TRUE(borrower.has_borrowed_shard_info(first_id));
            EXPECT_TRUE(borrower.has_borrowed_shard_info(second_id));
            EXPECT_EQ(base + 2, count.value());
            // Building a filesystem replaces the value and must retain its dynamic-field charge.
            ASSERT_TRUE(borrower.get_shard_filesystem(first_id, {}).ok());
            EXPECT_TRUE(borrower.has_borrowed_shard_info(first_id));
            EXPECT_TRUE(borrower.has_borrowed_shard_info(second_id));
            EXPECT_EQ(base + 2, count.value());
            EXPECT_GE(borrower._borrowed_cache->get_memory_usage(), 256 * 1024);
            // Growing the small neighbor into another large value does require eviction.
            ASSERT_TRUE(borrower.borrow_shard_info(*second).ok());
            EXPECT_FALSE(borrower.has_borrowed_shard_info(first_id));
            EXPECT_TRUE(borrower.has_borrowed_shard_info(second_id));
            EXPECT_EQ(base + 1, count.value());
            // Refreshing a large value still counts as one held entry.
            ASSERT_TRUE(borrower.borrow_shard_info(*second).ok());
            EXPECT_EQ(base + 1, count.value());
            // A reader can retain the old large value while a smaller replacement is inserted.
            // Releasing that reader must subtract the old saved charge, not the new value's size.
            const auto old_charge = borrower._borrowed_cache->get_memory_usage();
            size_t replacement_charge = 0;
            {
                const auto key = std::to_string(second_id);
                auto* handle = borrower._borrowed_cache->lookup(CacheKey(key));
                ASSERT_NE(nullptr, handle);
                DeferOp release([&] { borrower._borrowed_cache->release(handle); });
                ASSERT_TRUE(borrower.borrow_shard_info(*small).ok());
                const auto total_charge = borrower._borrowed_cache->get_memory_usage();
                ASSERT_GT(total_charge, old_charge);
                replacement_charge = total_charge - old_charge;
                EXPECT_EQ(base + 2, count.value());
            }
            EXPECT_EQ(replacement_charge, borrower._borrowed_cache->get_memory_usage());
            EXPECT_EQ(base + 1, count.value());
            borrower._borrowed_cache->erase(CacheKey(std::to_string(second_id)));
            EXPECT_EQ(0, borrower._borrowed_cache->get_memory_usage());
            EXPECT_EQ(base, count.value());
            // Leave a large value for the worker destructor to reclaim as well.
            ASSERT_TRUE(borrower.borrow_shard_info(*second).ok());
            EXPECT_EQ(base + 1, count.value());
        }
        EXPECT_EQ(base, count.value());
    }
}

TEST_F(StarOSWorkerTest, oversized_borrowed_shard_info_dynamic_fields_are_not_retained) {
    auto& count = StarOSWorkerMetrics::instance()->lake_tablet_location_handoff_entries;
    const int64_t base = count.value();
    for (bool large_properties : {true, false}) {
        SCOPED_TRACE(large_properties ? "properties" : "replicas");
        StarOSWorker owner;
        auto info = make_s3_shard_info(8301, "s3://test_bucket/db/tbl/p83", 1);
        ASSERT_TRUE(owner.add_shard(info).ok());
        auto small = owner.export_shard_info(info.id);
        ASSERT_TRUE(small.ok()) << small.status();
        if (large_properties) {
            info.properties.emplace("large", std::string(1024 * 1024, 'v'));
        } else {
            info.replicas.resize(1024 * 1024 / sizeof(staros::ReplicaInfoLite));
        }
        ASSERT_TRUE(owner.add_shard(info).ok());
        auto large = owner.export_shard_info(info.id);
        ASSERT_TRUE(large.ok()) << large.status();

        StarOSWorker borrower;
        ASSERT_TRUE(borrower.borrow_shard_info(*small).ok());
        EXPECT_EQ(base + 1, count.value());
        // A 1 MiB value exceeds the 16 MiB cache's per-shard capacity, including on refresh.
        ASSERT_TRUE(borrower.borrow_shard_info(*large).ok());
        EXPECT_FALSE(borrower.has_borrowed_shard_info(info.id));
        EXPECT_EQ(0, borrower._borrowed_cache->get_memory_usage());
        EXPECT_EQ(base, count.value());
        ASSERT_TRUE(borrower.borrow_shard_info(*large).ok());
        EXPECT_FALSE(borrower.has_borrowed_shard_info(info.id));
        EXPECT_EQ(base, count.value());
    }
}

// The shard gets assigned to this worker while a handoff of it is between its ownership check and its
// insertion. The handoff must not leave a borrowed copy of a shard this worker owns behind.
TEST_F(StarOSWorkerTest, borrow_shard_info_racing_add_shard_keeps_no_copy_of_an_owned_shard) {
    StarOSWorker owner;
    auto info = make_s3_shard_info(9001, "s3://test_bucket/db/tbl/p9", 1);
    ASSERT_TRUE(owner.add_shard(info).ok());
    auto exported = owner.export_shard_info(9001);
    ASSERT_TRUE(exported.ok()) << exported.status();

    const int64_t base = StarOSWorkerMetrics::instance()->lake_tablet_location_handoff_entries.value();
    StarOSWorker worker;
    std::thread assign;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&] {
        SyncPoint::GetInstance()->ClearCallBack("StarOSWorker::borrow_shard_info:ownership_checked");
        SyncPoint::GetInstance()->DisableProcessing();
        if (assign.joinable()) {
            assign.join();
        }
    });
    SyncPoint::GetInstance()->SetCallBack("StarOSWorker::borrow_shard_info:ownership_checked", [&](void*) {
        // StarMgr assigns the shard right after the check found it not owned. Wait until the
        // assignment is visible, so it lands between the check and the insertion.
        assign = std::thread([&] { ASSERT_TRUE(worker.add_shard(info).ok()); });
        while (!worker.get_shard_info(9001).ok()) {
            std::this_thread::yield();
        }
    });
    ASSERT_TRUE(worker.borrow_shard_info(*exported).ok());
    assign.join();

    ASSERT_TRUE(worker.get_shard_info(9001).ok());
    EXPECT_FALSE(worker.has_borrowed_shard_info(9001));
    EXPECT_EQ(base, StarOSWorkerMetrics::instance()->lake_tablet_location_handoff_entries.value());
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
// configuration) does not remove that entry either. When nothing else holds it, the rejected filesystem goes with
// its key rather than being attached by the rebuild.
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

TEST_F(StarOSWorkerTest, borrow_shard_info_rejects_malformed_input) {
    StarOSWorker worker;
    EXPECT_TRUE(absl::IsInvalidArgument(worker.borrow_shard_info("\xff\xff\xff")));
}

// A node that touches a tablet it does not own asks starmgr once, then answers from what it kept: a
// lookup of the shard info and every file opened under the tablet, through one filesystem.
TEST_F(StarOSWorkerTest, fetched_shard_info_is_kept_for_the_next_lookup) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    auto* metrics = StarOSWorkerMetrics::instance();
    const int64_t hits_before = metrics->staros_shard_info_fallback_cache_hits_total.value();
    const int64_t handoff_hits_before = metrics->lake_tablet_location_handoff_hits_total.value();
    const int64_t entries_before = metrics->staros_shard_info_fallback_cache_entries.value();
    const int64_t handoff_entries_before = metrics->lake_tablet_location_handoff_entries.value();
    {
        auto info = make_s3_shard_info(10001, "s3://test_bucket/db/tbl/p10", 1);
        RemoteCountingStarOSWorker worker;
        EXPECT_CALL(worker, _fetch_shard_info_from_remote(10001)).WillOnce(::testing::Return(info));

        auto first = worker.retrieve_shard_info(10001);
        ASSERT_TRUE(first.ok()) << first.status();
        EXPECT_TRUE(worker.has_borrowed_shard_info(10001));
        // Kept apart from the owned shards, like a handed-over one.
        EXPECT_TRUE(absl::IsNotFound(worker.get_shard_info(10001).status()));
        auto second = worker.retrieve_shard_info(10001);
        ASSERT_TRUE(second.ok()) << second.status();
        EXPECT_EQ("42", second->properties.at("indexId"));

        auto fs1 = worker.get_shard_filesystem(10001, {});
        ASSERT_TRUE(fs1.ok()) << fs1.status();
        auto fs2 = worker.get_shard_filesystem(10001, {});
        ASSERT_TRUE(fs2.ok()) << fs2.status();
        EXPECT_EQ(fs1->get(), fs2->get());

        EXPECT_EQ(hits_before + 3, metrics->staros_shard_info_fallback_cache_hits_total.value());
        EXPECT_EQ(handoff_hits_before, metrics->lake_tablet_location_handoff_hits_total.value());
        EXPECT_EQ(entries_before + 1, metrics->staros_shard_info_fallback_cache_entries.value());
        EXPECT_EQ(handoff_entries_before, metrics->lake_tablet_location_handoff_entries.value());
    }
    EXPECT_EQ(entries_before, metrics->staros_shard_info_fallback_cache_entries.value());
}

// The filesystem built for the first file under a tablet the node does not own is kept with the shard
// info, so the next file reuses both.
TEST_F(StarOSWorkerTest, fetched_filesystem_is_reused) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    RemoteCountingStarOSWorker worker;
    EXPECT_CALL(worker, _fetch_shard_info_from_remote(10101))
            .WillOnce(::testing::Return(make_s3_shard_info(10101, "s3://test_bucket/db/tbl/p101", 1)));
    auto first = worker.get_shard_filesystem(10101, {});
    ASSERT_TRUE(first.ok()) << first.status();
    auto second = worker.get_shard_filesystem(10101, {});
    ASSERT_TRUE(second.ok()) << second.status();
    EXPECT_EQ(first->get(), second->get());
    ASSERT_TRUE(worker.retrieve_shard_info(10101).ok());
}

// The entry lives for lake_shard_info_fallback_cache_ttl_sec as set when it is kept.
TEST_F(StarOSWorkerTest, fetched_shard_info_expires_after_the_configured_ttl) {
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 7);
    RemoteCountingStarOSWorker worker;
    EXPECT_CALL(worker, _fetch_shard_info_from_remote(10201))
            .WillOnce(::testing::Return(make_s3_shard_info(10201, "s3://test_bucket/db/tbl/p102", 1)));
    const int64_t now = MonotonicSeconds();
    ASSERT_TRUE(worker.retrieve_shard_info(10201).ok());
    auto* handle = worker._borrowed_cache->lookup(CacheKey(std::to_string(10201)));
    ASSERT_NE(nullptr, handle);
    DeferOp release([&] { worker._borrowed_cache->release(handle); });
    const auto* value = static_cast<const StarOSWorker::BorrowedShardInfo*>(worker._borrowed_cache->value(handle));
    EXPECT_TRUE(value->fetched);
    EXPECT_GE(value->expire_at_sec, now + 7);
    EXPECT_LE(value->expire_at_sec, MonotonicSeconds() + 7);
}

// 0 keeps nothing, and stops using what was kept before: every lookup asks starmgr, as it always did.
TEST_F(StarOSWorkerTest, fetched_shard_info_unused_while_the_ttl_is_zero) {
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    auto info = make_s3_shard_info(10301, "s3://test_bucket/db/tbl/p103", 1);
    RemoteCountingStarOSWorker worker;
    EXPECT_CALL(worker, _fetch_shard_info_from_remote(10301)).Times(3).WillRepeatedly(::testing::Return(info));
    ASSERT_TRUE(worker.retrieve_shard_info(10301).ok());
    ASSERT_TRUE(worker.has_borrowed_shard_info(10301));
    {
        SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 0);
        EXPECT_FALSE(worker.has_borrowed_shard_info(10301));
        ASSERT_TRUE(worker.retrieve_shard_info(10301).ok());
        ASSERT_TRUE(worker.retrieve_shard_info(10301).ok());

        RemoteCountingStarOSWorker other;
        EXPECT_CALL(other, _fetch_shard_info_from_remote(10301)).WillOnce(::testing::Return(info));
        ASSERT_TRUE(other.retrieve_shard_info(10301).ok());
        SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
        EXPECT_FALSE(other.has_borrowed_shard_info(10301));
    }
    // The entry kept before is still there and usable again.
    EXPECT_TRUE(worker.has_borrowed_shard_info(10301));
}

// A fetched copy never stands in for an owned shard: none is kept for a shard the RPC itself got
// assigned here, and one kept before goes away once the shard is assigned here.
TEST_F(StarOSWorkerTest, fetched_shard_info_never_shadows_an_owned_shard) {
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    auto& entries = StarOSWorkerMetrics::instance()->staros_shard_info_fallback_cache_entries;
    const int64_t base = entries.value();
    auto info = make_s3_shard_info(10501, "s3://test_bucket/db/tbl/p105", 1);
    {
        RemoteCountingStarOSWorker worker;
        EXPECT_CALL(worker, _fetch_shard_info_from_remote(10501)).WillOnce(::testing::Return(info));
        ASSERT_TRUE(worker.retrieve_shard_info(10501).ok());
        EXPECT_EQ(base + 1, entries.value());
        ASSERT_TRUE(worker.add_shard(info).ok());
        EXPECT_FALSE(worker.has_borrowed_shard_info(10501));
        EXPECT_EQ(base, entries.value());
    }
    {
        RemoteCountingStarOSWorker worker;
        EXPECT_CALL(worker, _fetch_shard_info_from_remote(10502)).WillOnce([&](staros::starlet::ShardId id) {
            auto assigned = make_s3_shard_info(id, "s3://test_bucket/db/tbl/p105", 1);
            EXPECT_TRUE(worker.add_shard(assigned).ok());
            return absl::StatusOr<staros::starlet::ShardInfo>(assigned);
        });
        ASSERT_TRUE(worker.retrieve_shard_info(10502).ok());
        EXPECT_FALSE(worker.has_borrowed_shard_info(10502));
        EXPECT_EQ(base, entries.value());
    }
}

// The filesystem cache can replace or expire the entry of a kept filesystem's key (its own TTL, LRU
// eviction, an owner's invalidation). The next lookup must then keep the filesystem it rebuilds, and
// releasing the old key must not erase the new entry; otherwise every later lookup builds another one.
TEST_F(StarOSWorkerTest, kept_filesystem_survives_a_replaced_fs_cache_entry) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    // A released key erases its entry through the global worker.
    auto origin = get_staros_worker();
    auto worker = std::make_shared<RemoteCountingStarOSWorker>();
    set_staros_worker_for_test(worker);
    DeferOp restore([&] { set_staros_worker_for_test(origin); });
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(10801))
            .WillOnce(::testing::Return(make_s3_shard_info(10801, "s3://test_bucket/db/tbl/p108", 1)));
    auto first = worker->get_shard_filesystem(10801, {});
    ASSERT_TRUE(first.ok()) << first.status();

    std::shared_ptr<std::string> kept_key;
    {
        auto* handle = worker->_borrowed_cache->lookup(CacheKey(std::to_string(10801)));
        ASSERT_NE(nullptr, handle);
        DeferOp release([&] { worker->_borrowed_cache->release(handle); });
        kept_key = static_cast<const StarOSWorker::BorrowedShardInfo*>(worker->_borrowed_cache->value(handle))
                           ->fs_cache_key;
    }
    ASSERT_TRUE(worker->is_live_fs_cache_key(kept_key));
    // Another key takes the entry over and then goes away, as when the cache expires or evicts it.
    auto other_key = worker->insert_fs_cache(*kept_key, *first);
    ASSERT_NE(nullptr, other_key);
    EXPECT_FALSE(worker->is_live_fs_cache_key(kept_key));
    other_key.reset();
    kept_key.reset();

    auto rebuilt = worker->get_shard_filesystem(10801, {});
    ASSERT_TRUE(rebuilt.ok()) << rebuilt.status();
    auto reused = worker->get_shard_filesystem(10801, {});
    ASSERT_TRUE(reused.ok()) << reused.status();
    EXPECT_EQ(rebuilt->get(), reused->get());
}

// Builds a filesystem for each of |count| partitions of one table and returns the keys of their filesystem
// cache entries. FE gives every partition its own path, so each partition gets its own entry. A caller
// holds the keys for as long as the entries must stay: releasing a key erases its entry.
static std::vector<std::shared_ptr<std::string>> build_partition_filesystems(StarOSWorker* worker, int count) {
    std::vector<std::shared_ptr<std::string>> keys;
    keys.reserve(count);
    for (int i = 0; i < count; ++i) {
        auto info = make_s3_shard_info(20000 + i, absl::StrFormat("s3://test_bucket/db/tbl/p%d", i), 1);
        auto built = worker->build_filesystem_from_shard_info(info, {});
        EXPECT_TRUE(built.ok()) << built.status();
        if (built.ok()) {
            keys.push_back(std::move(built->first));
        }
    }
    return keys;
}

static int count_live_fs_cache_keys(StarOSWorker* worker, const std::vector<std::shared_ptr<std::string>>& keys) {
    return std::count_if(keys.begin(), keys.end(),
                         [&](const std::shared_ptr<std::string>& key) { return worker->is_live_fs_cache_key(key); });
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

TEST_F(StarOSWorkerTest, failed_fetch_is_not_kept) {
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    RemoteCountingStarOSWorker worker;
    EXPECT_CALL(worker, _fetch_shard_info_from_remote(10601))
            .Times(2)
            .WillRepeatedly(::testing::Return(absl::UnavailableError("starmgr unavailable")));
    EXPECT_FALSE(worker.retrieve_shard_info(10601).ok());
    EXPECT_FALSE(worker.has_borrowed_shard_info(10601));
    EXPECT_FALSE(worker.get_shard_filesystem(10601, {}).ok());
}

// Only a filesystem built with the default configuration is kept and handed out again. One asked for
// with extra configuration, as `new_fs_starlet`'s raw-path mode does, still reuses the kept shard info
// but gets a filesystem built with that configuration, and never leaks it to a default lookup.
TEST_F(StarOSWorkerTest, fetched_filesystem_with_extra_configuration_is_not_kept) {
    staros::starlet::fslib::register_builtin_filesystems();
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 60);
    RemoteCountingStarOSWorker worker;
    EXPECT_CALL(worker, _fetch_shard_info_from_remote(10701))
            .WillOnce(::testing::Return(make_s3_shard_info(10701, "s3://test_bucket/db/tbl/p107", 1)));
    StarOSWorker::Configuration raw_path;
    raw_path[staros::starlet::fslib::kS3UseRawPathWithScheme] = "true";
    auto raw = worker.get_shard_filesystem(10701, raw_path);
    ASSERT_TRUE(raw.ok()) << raw.status();
    EXPECT_TRUE(worker.has_borrowed_shard_info(10701));
    auto plain = worker.get_shard_filesystem(10701, {});
    ASSERT_TRUE(plain.ok()) << plain.status();
    EXPECT_NE(raw->get(), plain->get());
    auto raw_again = worker.get_shard_filesystem(10701, raw_path);
    ASSERT_TRUE(raw_again.ok()) << raw_again.status();
    EXPECT_NE(plain->get(), raw_again->get());
}

TEST_F(StarOSWorkerTest, test_fallback_metric_not_incremented_on_cache_hit) {
    auto* metrics = StarOSWorkerMetrics::instance();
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

    auto* metrics = StarOSWorkerMetrics::instance();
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

// The BE config default must equal the starlet gflag's registered default, so that a node without
// the config in its conf file keeps starlet's own choice of whether to use a proxy.
TEST_F(StarOSWorkerTest, grpc_client_proxy_config_default_matches_starlet) {
    auto configs = config::list_configs();
    auto it = std::find_if(configs.begin(), configs.end(), [](const config::ConfigInfo& info) {
        return info.name == "starlet_grpc_client_enable_http_proxy";
    });
    ASSERT_NE(configs.end(), it);
    EXPECT_FALSE(it->valmutable);

    gflags::CommandLineFlagInfo flag_info;
    ASSERT_TRUE(gflags::GetCommandLineFlagInfo("grpc_client_enable_http_proxy", &flag_info));
    EXPECT_EQ(flag_info.default_value, it->defval);
}

TEST_F(StarOSWorkerTest, grpc_client_proxy_config_applied_at_startup) {
    gflags::FlagSaver flag_saver;

    for (bool value : {true, false}) {
        SCOPED_UPDATE(bool, config::starlet_grpc_client_enable_http_proxy, value);
        apply_starlet_grpc_client_proxy_config();
        EXPECT_EQ(value, FLAGS_grpc_client_enable_http_proxy) << value;
    }
}

// s3_multipart_equal_part_size is shared with the BE S3 filesystem, so it has no `starlet_` prefix,
// but it reaches starlet through the same startup hook as the thresholds above.
TEST_F(StarOSWorkerTest, s3_multipart_equal_part_size_applied_at_startup) {
    gflags::FlagSaver flag_saver;

    auto configs = config::list_configs();
    auto it = std::find_if(configs.begin(), configs.end(),
                           [](const config::ConfigInfo& info) { return info.name == "s3_multipart_equal_part_size"; });
    ASSERT_NE(configs.end(), it);
    gflags::CommandLineFlagInfo flag_info;
    ASSERT_TRUE(gflags::GetCommandLineFlagInfo("fslib_s3_multipart_equal_part_size", &flag_info));
    EXPECT_EQ(flag_info.default_value, it->defval);

    // Start from the opposite value each time, so both directions are really assigned.
    for (bool value : {true, false}) {
        SCOPED_UPDATE(bool, config::s3_multipart_equal_part_size, value);
        FLAGS_fslib_s3_multipart_equal_part_size = !value;
        apply_starlet_upload_threshold_configs();
        EXPECT_EQ(value, FLAGS_fslib_s3_multipart_equal_part_size);
    }
}

// The BE default must equal starlet's, so that this config alone changes no behavior.
TEST_F(StarOSWorkerTest, skip_contended_cache_writes_applied_at_startup) {
    gflags::FlagSaver flag_saver;
    namespace fslib = staros::starlet::fslib;

    auto configs = config::list_configs();
    auto it = std::find_if(configs.begin(), configs.end(), [](const config::ConfigInfo& info) {
        return info.name == "remote_read_skip_contended_cache_writes";
    });
    ASSERT_NE(configs.end(), it);
    EXPECT_EQ("false", it->defval);
    EXPECT_TRUE(it->valmutable);
    gflags::CommandLineFlagInfo flag_info;
    ASSERT_TRUE(gflags::GetCommandLineFlagInfo("remote_read_skip_contended_cache_writes", &flag_info));
    EXPECT_EQ(flag_info.default_value, it->defval);

    // Start from the opposite value each time, so both directions are really assigned.
    for (bool value : {true, false}) {
        SCOPED_UPDATE(bool, config::remote_read_skip_contended_cache_writes, value);
        fslib::FLAGS_remote_read_skip_contended_cache_writes = !value;
        apply_remote_read_skip_contended_cache_writes();
        EXPECT_EQ(value, fslib::FLAGS_remote_read_skip_contended_cache_writes);
    }
}

// With the scheduler off, nothing reads the flag, but it still mirrors the config, and starting the scheduler (or
// declining to) leaves it as the config set it.
TEST_F(StarOSWorkerTest, skip_contended_cache_writes_kept_with_scheduler_off) {
    gflags::FlagSaver flag_saver;
    namespace fslib = staros::starlet::fslib;
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, false);
    for (bool value : {true, false}) {
        SCOPED_UPDATE(bool, config::remote_read_skip_contended_cache_writes, value);
        fslib::FLAGS_remote_read_skip_contended_cache_writes = !value;
        apply_remote_read_skip_contended_cache_writes();
        EXPECT_OK(enable_remote_io_scheduler());
        EXPECT_FALSE(remote_io_scheduler_enabled());
        EXPECT_EQ(value, fslib::FLAGS_remote_read_skip_contended_cache_writes);
    }
}

// The BE turns retention on by default with 2 GiB, while starlet's own default keeps it off.
TEST_F(StarOSWorkerTest, remote_read_retain_prefetched_bytes_defaults) {
    auto configs = config::list_configs();
    auto it = std::find_if(configs.begin(), configs.end(), [](const config::ConfigInfo& info) {
        return info.name == "remote_read_retain_prefetched_bytes";
    });
    ASSERT_NE(configs.end(), it);
    EXPECT_EQ("2147483648", it->defval);
    EXPECT_TRUE(it->valmutable);

    gflags::CommandLineFlagInfo flag_info;
    ASSERT_TRUE(gflags::GetCommandLineFlagInfo("remote_read_retain_prefetched_bytes", &flag_info));
    EXPECT_EQ("0", flag_info.default_value);
}

// Startup and every dynamic update go through the same function: raising, lowering and zeroing the budget each
// reach the starlet flag; a negative value is refused and leaves the effective budget as it was.
TEST_F(StarOSWorkerTest, remote_read_retain_prefetched_bytes_applied_to_starlet) {
    gflags::FlagSaver flag_saver;
    namespace fslib = staros::starlet::fslib;
    fslib::FLAGS_remote_read_retain_prefetched_bytes = 7;

    for (int64_t bytes :
         {int64_t{2} << 30, int64_t{1} << 20, int64_t{3} << 30, int64_t{0}, std::numeric_limits<int64_t>::max()}) {
        SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, bytes);
        ASSERT_OK(update_remote_read_retain_prefetched_bytes());
        EXPECT_EQ(bytes, fslib::FLAGS_remote_read_retain_prefetched_bytes);
    }

    fslib::FLAGS_remote_read_retain_prefetched_bytes = 5L << 20;
    for (int64_t bytes : {int64_t{-1}, std::numeric_limits<int64_t>::min()}) {
        SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, bytes);
        auto st = update_remote_read_retain_prefetched_bytes();
        EXPECT_TRUE(st.is_invalid_argument()) << st;
        EXPECT_EQ(5L << 20, fslib::FLAGS_remote_read_retain_prefetched_bytes);
    }
}

// Through the config update registry, as the BE hook registers it: a refused value is rolled back in the BE config,
// so the config and the effective starlet budget never disagree.
TEST_F(StarOSWorkerTest, remote_read_retain_prefetched_bytes_dynamic_update_rolls_back) {
    gflags::FlagSaver flag_saver;
    namespace fslib = staros::starlet::fslib;
    SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, config::remote_read_retain_prefetched_bytes);
    auto* registry = ConfigUpdateRegistry::instance();
    registry->TEST_reset();
    DeferOp reset_registry([registry] { registry->TEST_reset(); });
    registry->register_callback("remote_read_retain_prefetched_bytes", update_remote_read_retain_prefetched_bytes);
    registry->set_ready();

    ASSERT_OK(registry->update_config("remote_read_retain_prefetched_bytes", "1073741824"));
    EXPECT_EQ(1L << 30, config::remote_read_retain_prefetched_bytes);
    EXPECT_EQ(1L << 30, fslib::FLAGS_remote_read_retain_prefetched_bytes);

    EXPECT_FALSE(registry->update_config("remote_read_retain_prefetched_bytes", "-1").ok());
    EXPECT_EQ(1L << 30, config::remote_read_retain_prefetched_bytes);
    EXPECT_EQ(1L << 30, fslib::FLAGS_remote_read_retain_prefetched_bytes);

    ASSERT_OK(registry->update_config("remote_read_retain_prefetched_bytes", "0"));
    EXPECT_EQ(0, config::remote_read_retain_prefetched_bytes);
    EXPECT_EQ(0, fslib::FLAGS_remote_read_retain_prefetched_bytes);
}

// Skipping contended cache writes with a zero retain budget: starlet then retains no block, so nothing is skipped,
// but both flags still mirror their own config whichever is applied first, and applying the budget (accepted or
// refused) never touches the skip flag.
TEST_F(StarOSWorkerTest, skip_contended_cache_writes_with_zero_retain_budget) {
    gflags::FlagSaver flag_saver;
    namespace fslib = staros::starlet::fslib;
    SCOPED_UPDATE(bool, config::remote_read_skip_contended_cache_writes, true);
    SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, 0);

    for (bool skip_first : {true, false}) {
        fslib::FLAGS_remote_read_skip_contended_cache_writes = false;
        fslib::FLAGS_remote_read_retain_prefetched_bytes = 7;
        if (skip_first) {
            apply_remote_read_skip_contended_cache_writes();
            ASSERT_OK(update_remote_read_retain_prefetched_bytes());
        } else {
            ASSERT_OK(update_remote_read_retain_prefetched_bytes());
            apply_remote_read_skip_contended_cache_writes();
        }
        EXPECT_TRUE(config::remote_read_skip_contended_cache_writes);
        EXPECT_EQ(0, config::remote_read_retain_prefetched_bytes);
        EXPECT_TRUE(fslib::FLAGS_remote_read_skip_contended_cache_writes);
        EXPECT_EQ(0, fslib::FLAGS_remote_read_retain_prefetched_bytes);
    }

    // Re-applying the zero budget, or refusing a negative one, leaves the skip flag alone, even if it no longer
    // matches the config, so the budget update cannot be what restores or clears it.
    for (bool skip_flag : {true, false}) {
        fslib::FLAGS_remote_read_skip_contended_cache_writes = skip_flag;
        ASSERT_OK(update_remote_read_retain_prefetched_bytes());
        EXPECT_EQ(skip_flag, fslib::FLAGS_remote_read_skip_contended_cache_writes);
        EXPECT_EQ(0, fslib::FLAGS_remote_read_retain_prefetched_bytes);
        {
            SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, -1);
            EXPECT_TRUE(update_remote_read_retain_prefetched_bytes().is_invalid_argument());
        }
        EXPECT_EQ(skip_flag, fslib::FLAGS_remote_read_skip_contended_cache_writes);
        EXPECT_EQ(0, fslib::FLAGS_remote_read_retain_prefetched_bytes);
    }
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

TEST(RemoteIOSchedulerConfigTest, EnabledByDefault) {
    const auto configs = config::list_configs();
    const auto it = std::find_if(configs.begin(), configs.end(), [](const config::ConfigInfo& info) {
        return info.name == "remote_io_scheduler_enable";
    });
    ASSERT_NE(configs.end(), it);
    EXPECT_EQ("true", it->defval);
    EXPECT_FALSE(it->valmutable);
}

// The remote I/O scheduler configs are only checked when the scheduler is going to run.
TEST(RemoteIOSchedulerConfigTest, ValidateOnlyWhenEnabledWithCache) {
    SCOPED_UPDATE(int32_t, config::remote_read_query_weight, 0);
    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, -1);
    {
        SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, false);
        EXPECT_OK(validate_remote_io_scheduler_config());
    }
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    {
        SCOPED_UPDATE(bool, config::datacache_enable, false);
        EXPECT_OK(validate_remote_io_scheduler_config());
    }
    {
        SCOPED_UPDATE(bool, config::starlet_use_star_cache, false);
        EXPECT_OK(validate_remote_io_scheduler_config());
    }
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument());
}

TEST(RemoteIOSchedulerConfigTest, ValidateRejectsInvalidValues) {
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    EXPECT_OK(validate_remote_io_scheduler_config());
    {
        SCOPED_UPDATE(int32_t, config::remote_read_io_threads, -1);
        EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument());
    }
    for (int32_t* weight :
         {&config::remote_read_query_weight, &config::remote_read_load_weight, &config::remote_read_compaction_weight,
          &config::remote_read_background_weight, &config::remote_read_prefetch_weight}) {
        for (int32_t invalid : {0, -1}) {
            ScopedUpdater<int32_t> update(*weight, invalid);
            EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument()) << invalid;
        }
    }
    {
        SCOPED_UPDATE(int32_t, config::remote_read_prefetch_weight, 0);
        EXPECT_NE(std::string::npos,
                  validate_remote_io_scheduler_config().message().find("remote_read_prefetch_weight"));
    }
    {
        SCOPED_UPDATE(int32_t, config::remote_read_adaptive_min_inflight, 0);
        EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument());
    }
    {
        SCOPED_UPDATE(int64_t, config::remote_read_weight_decay_ios, -1);
        EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument());
    }
    for (double decay_min : {0.0, -0.5, 1.5}) {
        SCOPED_UPDATE(double, config::remote_read_weight_decay_min, decay_min);
        EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument()) << decay_min;
    }
    for (int32_t max_queued : {0, -1}) {
        SCOPED_UPDATE(int32_t, config::remote_read_max_queued, max_queued);
        const Status st = validate_remote_io_scheduler_config();
        EXPECT_TRUE(st.is_invalid_argument()) << max_queued;
        EXPECT_NE(std::string::npos, st.message().find("remote_read_max_queued")) << st;
    }
    {
        SCOPED_UPDATE(int32_t, config::remote_read_max_queued, 1);
        EXPECT_OK(validate_remote_io_scheduler_config());
    }
    {
        SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, -1);
        EXPECT_TRUE(validate_remote_io_scheduler_config().is_invalid_argument());
    }
    {
        SCOPED_UPDATE(int64_t, config::remote_read_retain_prefetched_bytes, 0);
        EXPECT_OK(validate_remote_io_scheduler_config());
    }
    {
        // 0 turns the decay off, and a minimum of 1 means no decay either.
        SCOPED_UPDATE(int64_t, config::remote_read_weight_decay_ios, 0);
        SCOPED_UPDATE(double, config::remote_read_weight_decay_min, 1.0);
        EXPECT_OK(validate_remote_io_scheduler_config());
    }
}

TEST(RemoteIOSchedulerConfigTest, OptionsFollowConfigs) {
    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, 0);
    SCOPED_UPDATE(double, config::pipeline_connector_scan_thread_num_per_cpu, 2.0);
    SCOPED_UPDATE(int32_t, config::starlet_star_cache_block_size_bytes, 1 << 20);
    SCOPED_UPDATE(bool, config::remote_read_adaptive_limit, true);
    SCOPED_UPDATE(int32_t, config::remote_read_adaptive_min_inflight, 8);
    SCOPED_UPDATE(int64_t, config::remote_read_weight_decay_ios, 512);
    SCOPED_UPDATE(double, config::remote_read_weight_decay_min, 0.25);
    SCOPED_UPDATE(int32_t, config::remote_read_query_weight, 7);
    SCOPED_UPDATE(int32_t, config::remote_read_load_weight, 3);
    SCOPED_UPDATE(int32_t, config::remote_read_compaction_weight, 4);
    SCOPED_UPDATE(int32_t, config::remote_read_background_weight, 2);
    SCOPED_UPDATE(int32_t, config::remote_read_prefetch_weight, 6);
    SCOPED_UPDATE(int32_t, config::remote_read_max_queued, 1024);

    namespace fslib = staros::starlet::fslib;
    auto opts = remote_read_scheduler_options();
    // The automatic pool follows the lake scan threads, without any cap.
    EXPECT_EQ(std::max(1, static_cast<int32_t>(2.0 * CpuInfo::num_cores())), opts.io_threads);
    EXPECT_EQ(1 << 20, opts.block_bytes);
    EXPECT_TRUE(opts.adaptive_limit);
    EXPECT_EQ(8, opts.adaptive_min_inflight);
    EXPECT_EQ(512, opts.weight_decay_ios);
    EXPECT_DOUBLE_EQ(0.25, opts.weight_decay_min);
    EXPECT_EQ(1024, opts.max_queued);
    EXPECT_EQ(7, opts.weight(fslib::ReadWorkload::QUERY));
    EXPECT_EQ(3, opts.weight(fslib::ReadWorkload::LOAD));
    EXPECT_EQ(4, opts.weight(fslib::ReadWorkload::COMPACTION));
    EXPECT_EQ(2, opts.weight(fslib::ReadWorkload::OTHER_BACKGROUND));
    EXPECT_EQ(6, opts.weight(fslib::ReadWorkload::PREFETCH));
    EXPECT_EQ("7:3:4:2:6", describe_remote_read_weights(opts));

    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, 1000);
    SCOPED_UPDATE(bool, config::remote_read_adaptive_limit, false);
    opts = remote_read_scheduler_options();
    EXPECT_EQ(1000, opts.io_threads);
    EXPECT_FALSE(opts.adaptive_limit);
}

// The default weights are those of a default-constructed scheduler, the read-ahead's weight included.
TEST(RemoteIOSchedulerConfigTest, DefaultWeightsMatchStarlet) {
    namespace fslib = staros::starlet::fslib;
    EXPECT_EQ(5, config::remote_read_prefetch_weight);
    const fslib::RemoteReadSchedulerOptions starlet_defaults;
    const auto opts = remote_read_scheduler_options();
    for (auto workload : {fslib::ReadWorkload::QUERY, fslib::ReadWorkload::LOAD, fslib::ReadWorkload::COMPACTION,
                          fslib::ReadWorkload::OTHER_BACKGROUND, fslib::ReadWorkload::PREFETCH}) {
        EXPECT_EQ(starlet_defaults.weight(workload), opts.weight(workload)) << static_cast<int>(workload);
    }
    EXPECT_EQ(starlet_defaults.max_queued, opts.max_queued);
}

// Each weight config sets the weight of its own workload only.
TEST(RemoteIOSchedulerConfigTest, WeightsAreSetPerWorkload) {
    namespace fslib = staros::starlet::fslib;
    const auto before = remote_read_scheduler_options();
    {
        SCOPED_UPDATE(int32_t, config::remote_read_prefetch_weight, 2);
        auto opts = remote_read_scheduler_options();
        EXPECT_EQ(2, opts.weight(fslib::ReadWorkload::PREFETCH));
        opts.workload_weights[static_cast<size_t>(fslib::ReadWorkload::PREFETCH)] =
                before.weight(fslib::ReadWorkload::PREFETCH);
        EXPECT_EQ(before.workload_weights, opts.workload_weights);
    }
    for (int32_t* weight : {&config::remote_read_query_weight, &config::remote_read_load_weight,
                            &config::remote_read_compaction_weight, &config::remote_read_background_weight}) {
        ScopedUpdater<int32_t> update(*weight, 100);
        EXPECT_EQ(before.weight(fslib::ReadWorkload::PREFETCH),
                  remote_read_scheduler_options().weight(fslib::ReadWorkload::PREFETCH));
    }
}

// Disabled, or without the cache, the scheduler stays off and the old read-ahead keeps its configured value.
TEST(RemoteIOSchedulerConfigTest, EnableFallsBackWithoutSchedulerOrCache) {
    SCOPED_UPDATE(bool, config::starlet_fs_read_prefetch_enable, true);
    SCOPED_UPDATE(bool, config::io_coalesce_lake_read_enable, true);
    ASSERT_FALSE(staros::starlet::common::GFlagsUtils::UpdateFlagValue("fs_enable_buffer_prefetch", "1").empty());
    DeferOp restore([] {
        (void)staros::starlet::common::GFlagsUtils::UpdateFlagValue(
                "fs_enable_buffer_prefetch", std::to_string(config::starlet_fs_read_prefetch_enable));
    });
    {
        SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, false);
        EXPECT_OK(enable_remote_io_scheduler());
    }
    {
        SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
        SCOPED_UPDATE(bool, config::starlet_use_star_cache, false);
        // Not checked without the cache: the node starts on the old paths.
        SCOPED_UPDATE(int32_t, config::remote_read_query_weight, 0);
        EXPECT_OK(enable_remote_io_scheduler());
    }
    EXPECT_FALSE(remote_io_scheduler_enabled());
    EXPECT_EQ(nullptr, staros::starlet::fslib::RemoteReadScheduler::instance());
    EXPECT_TRUE(FLAGS_fs_enable_buffer_prefetch);
    EXPECT_TRUE(config::io_coalesce_lake_read_enable);
}

// With the scheduler running, a dynamic update that turns io_coalesce_lake_read_enable on is rejected and rolled back.
// The rollback restores the value recorded last, which must be the false the scheduler set, not the true of be.conf.
TEST(RemoteIOSchedulerConfigTest, IoCoalesceStaysOffAfterRejectedUpdate) {
    ASSERT_OK(config::set_config("io_coalesce_lake_read_enable", "true"));
    DeferOp restore([] { (void)config::set_config("io_coalesce_lake_read_enable", "false"); });
    EXPECT_TRUE(turn_io_coalesce_lake_read_off());
    EXPECT_FALSE(config::io_coalesce_lake_read_enable);
    // What ConfigUpdateRegistry::update_config does when the hook refuses the new value.
    ASSERT_OK(config::set_config("io_coalesce_lake_read_enable", "true"));
    ASSERT_OK(config::rollback_config("io_coalesce_lake_read_enable"));
    EXPECT_FALSE(config::io_coalesce_lake_read_enable);
}

// With the cache on and valid configs, startup installs the fill buffer allocator and turns the starlet buffer
// prefetch off before starting the scheduler. A unit test cannot start it (see enable_remote_io_scheduler), so this
// takes the path of a scheduler that failed to start: the prefetch flag is restored and nothing is marked enabled.
TEST(RemoteIOSchedulerConfigTest, EnableFallsBackWhenTheSchedulerDoesNotStart) {
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    SCOPED_UPDATE(bool, config::starlet_fs_read_prefetch_enable, true);
    DeferOp restore([] {
        (void)staros::starlet::fslib::set_fill_buffer_allocator(staros::starlet::fslib::FillBufferAllocator{});
        (void)staros::starlet::common::GFlagsUtils::UpdateFlagValue("fs_enable_buffer_prefetch", "false");
    });
    ASSERT_FALSE(staros::starlet::common::GFlagsUtils::UpdateFlagValue("fs_enable_buffer_prefetch", "1").empty());

    EXPECT_OK(enable_remote_io_scheduler());
    EXPECT_FALSE(remote_io_scheduler_enabled());
    EXPECT_EQ(nullptr, staros::starlet::fslib::RemoteReadScheduler::instance());
    EXPECT_TRUE(FLAGS_fs_enable_buffer_prefetch);
}

// An invalid config refuses startup instead of falling back.
TEST(RemoteIOSchedulerConfigTest, EnableRejectsInvalidConfig) {
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    SCOPED_UPDATE(int32_t, config::remote_read_background_weight, 0);
    EXPECT_TRUE(enable_remote_io_scheduler().is_invalid_argument());
    EXPECT_FALSE(remote_io_scheduler_enabled());
    EXPECT_EQ(nullptr, staros::starlet::fslib::RemoteReadScheduler::instance());
}

TEST(RemoteIOSchedulerConfigTest, EnableRejectsInvalidPrefetchWeight) {
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    SCOPED_UPDATE(int32_t, config::remote_read_prefetch_weight, 0);
    EXPECT_TRUE(enable_remote_io_scheduler().is_invalid_argument());
    EXPECT_FALSE(remote_io_scheduler_enabled());
    EXPECT_EQ(nullptr, staros::starlet::fslib::RemoteReadScheduler::instance());
}

// A remote_read_* update without a running scheduler is checked as at startup and otherwise only kept.
TEST(RemoteIOSchedulerConfigTest, UpdateWithoutSchedulerChecksAndKeepsTheValue) {
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    ASSERT_FALSE(remote_io_scheduler_enabled());
    {
        SCOPED_UPDATE(int32_t, config::remote_read_query_weight, 3);
        EXPECT_OK(apply_remote_io_scheduler_config_update());
    }
    {
        SCOPED_UPDATE(double, config::remote_read_weight_decay_min, 2.0);
        EXPECT_TRUE(apply_remote_io_scheduler_config_update().is_invalid_argument());
    }
    // Without the scheduler configured, the values are not used and not checked.
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, false);
    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, -1);
    EXPECT_OK(apply_remote_io_scheduler_config_update());
}

// The scheduler's executor is a StarRocks ThreadPool: it runs at most the threads it was last given, and its wait()
// returns once the queued tasks have run as well.
TEST(RemoteReadExecutorTest, ThreadPoolExecutorResizesAndWaitsForQueuedTasks) {
    auto created = new_remote_read_executor(1);
    ASSERT_TRUE(created.ok()) << created.status();
    auto executor = std::move(created).value();
    std::atomic<int> running{0};
    std::atomic<int> most{0};
    std::atomic<int> ran{0};
    auto task = [&] {
        const int now = ++running;
        int seen = most.load();
        while (now > seen && !most.compare_exchange_weak(seen, now)) {
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        --running;
        ++ran;
    };
    for (int i = 0; i < 4; ++i) ASSERT_TRUE(executor->submit(task).ok());
    executor->wait();
    EXPECT_EQ(4, ran.load());
    EXPECT_EQ(1, most.load());

    ASSERT_TRUE(executor->set_max_threads(4).ok());
    most = 0;
    for (int i = 0; i < 8; ++i) ASSERT_TRUE(executor->submit(task).ok());
    executor->wait();
    EXPECT_EQ(12, ran.load());
    EXPECT_GT(most.load(), 1);
    EXPECT_LE(most.load(), 4);
    // A size the pool refuses fails the resize.
    EXPECT_FALSE(executor->set_max_threads(-1).ok());
}

// Hands the options to a scheduler the test owns, as the exported entry point does to the process-wide one.
static RemoteReadSchedulerUpdate UpdateOf(staros::starlet::fslib::RemoteReadScheduler* scheduler) {
    return [scheduler](const staros::starlet::fslib::RemoteReadSchedulerOptions& opts) -> Status {
        const absl::Status st = scheduler->update(opts);
        return st.ok() ? Status::OK() : Status::InvalidArgument(st.ToString());
    };
}

// A running scheduler takes the remote_read_* configs: weights, max_queued and the adaptive switch at once, io_threads
// through its executor; block_bytes stays as in force.
TEST(RemoteIOSchedulerConfigTest, UpdateRunningSchedulerFromConfigs) {
    namespace fslib = staros::starlet::fslib;
    auto created = new_remote_read_executor(4);
    ASSERT_TRUE(created.ok()) << created.status();
    fslib::RemoteReadSchedulerOptions opts;
    opts.io_threads = 4;
    opts.executor = std::move(created).value();
    fslib::RemoteReadScheduler scheduler(opts);
    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, 8);
    SCOPED_UPDATE(int32_t, config::remote_read_query_weight, 3);
    SCOPED_UPDATE(int32_t, config::remote_read_prefetch_weight, 7);
    SCOPED_UPDATE(bool, config::remote_read_adaptive_limit, false);
    SCOPED_UPDATE(int32_t, config::remote_read_max_queued, 1024);
    ASSERT_OK(update_remote_io_scheduler(UpdateOf(&scheduler)));
    EXPECT_EQ(8, scheduler.io_threads());
    const auto in_force = scheduler.options();
    EXPECT_EQ(3, in_force.weight(fslib::ReadWorkload::QUERY));
    EXPECT_EQ(7, in_force.weight(fslib::ReadWorkload::PREFETCH));
    EXPECT_FALSE(in_force.adaptive_limit);
    EXPECT_EQ(1024, in_force.max_queued);
    EXPECT_EQ(opts.block_bytes, in_force.block_bytes);
}

// An update the scheduler refuses is reported, and the scheduler keeps its options: one that runs its grants on its
// own pool cannot change io_threads.
TEST(RemoteIOSchedulerConfigTest, UpdateRefusedBySchedulerKeepsItsOptions) {
    namespace fslib = staros::starlet::fslib;
    fslib::RemoteReadSchedulerOptions opts;
    opts.io_threads = 4;
    fslib::RemoteReadScheduler scheduler(opts);
    SCOPED_UPDATE(int32_t, config::remote_read_io_threads, 8);
    SCOPED_UPDATE(int32_t, config::remote_read_query_weight, 3);
    EXPECT_TRUE(update_remote_io_scheduler(UpdateOf(&scheduler)).is_invalid_argument());
    EXPECT_EQ(4, scheduler.io_threads());
    EXPECT_EQ(opts.weight(fslib::ReadWorkload::QUERY), scheduler.options().weight(fslib::ReadWorkload::QUERY));
}

// Marked running without a process-wide scheduler, which a unit test never starts: the exported update entry point
// refuses it.
TEST(RemoteIOSchedulerConfigTest, UpdateWithoutSchedulerInstanceIsRefused) {
    SCOPED_UPDATE(bool, config::remote_io_scheduler_enable, true);
    SCOPED_UPDATE(bool, config::datacache_enable, true);
    SCOPED_UPDATE(bool, config::starlet_use_star_cache, true);
    ASSERT_EQ(nullptr, staros::starlet::fslib::RemoteReadScheduler::instance());
    g_remote_io_scheduler_enabled.store(true);
    DeferOp restore([] { g_remote_io_scheduler_enabled.store(false); });
    EXPECT_TRUE(apply_remote_io_scheduler_config_update().is_invalid_argument());
}

} // namespace starrocks
#endif
