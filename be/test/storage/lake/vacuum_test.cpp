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

#include "storage/lake/vacuum.h"

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <ctime>
#include <initializer_list>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "base/path/path_util.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "common/config_lake_fwd.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "json2pb/json_to_pb.h"
#include "service/mem_hook.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/vacuum_full.h"
#include "storage/lake/vacuum_test_util.h"
#include "storage/protobuf_file.h"
#include "test_util.h"

#if defined(ADDRESS_SANITIZER)
// clang's compiler-rt ships this header; gcc's libsanitizer exports the symbol but not the
// header, so declare it ourselves there.
#if __has_include(<sanitizer/allocator_interface.h>)
#include <sanitizer/allocator_interface.h>
#else
extern "C" size_t __sanitizer_get_current_allocated_bytes(void);
#endif
#elif STARROCKS_ENABLE_JEMALLOC_MEM_HOOK
#include "jemalloc/jemalloc.h"
#endif

namespace starrocks::lake {

// Bytes allocated and not yet freed as the allocator reports them: process-wide under ASAN, the calling
// thread's own when malloc goes through jemalloc. nullopt when the build offers neither.
static std::optional<int64_t> allocated_bytes() {
#if defined(ADDRESS_SANITIZER)
    return static_cast<int64_t>(__sanitizer_get_current_allocated_bytes());
#elif STARROCKS_ENABLE_JEMALLOC_MEM_HOOK
    uint64_t allocated = 0;
    uint64_t deallocated = 0;
    size_t size = sizeof(uint64_t);
    CHECK_EQ(0, je_mallctl("thread.allocated", &allocated, &size, nullptr, 0));
    CHECK_EQ(0, je_mallctl("thread.deallocated", &deallocated, &size, nullptr, 0));
    return static_cast<int64_t>(allocated - deallocated);
#else
    return std::nullopt;
#endif
}

// Forward-declare internal helper exposed for testing (defined in vacuum.cpp).
int64_t calculate_retry_delay(int64_t last_delay, int64_t base, int64_t max_retries);

namespace {

// Like Starlet, tablets have distinct virtual roots for the same partition's files. Symlinks below
// let the local filesystem serve these aliases, while real_location() returns the shared object key.
class StarletStyleLocationProvider final : public LocationProvider {
public:
    explicit StarletStyleLocationProvider(std::string partition_dir) : _partition_dir(std::move(partition_dir)) {}

    std::string root_location(int64_t tablet_id) const override {
        return join_path(_partition_dir, std::to_string(tablet_id));
    }

    StatusOr<std::string> real_location(const std::string& path) const override {
        auto suffix = path.find('/', _partition_dir.size() + 1);
        return suffix == std::string::npos ? _partition_dir : _partition_dir + path.substr(suffix);
    }

private:
    const std::string _partition_dir;
};

} // namespace

struct VacuumTestArg {
    int64_t min_batch_size;
};

class LakeVacuumTest : public TestBase, testing::WithParamInterface<VacuumTestArg> {
public:
    LakeVacuumTest() : TestBase(kTestDir) {}

    void SetUp() override {
        clear_and_init_test_dir();
        _batch_size.emplace(&config::lake_vacuum_min_batch_delete_size, GetParam().min_batch_size);
    }

    void TearDown() override {
        remove_tablet_aliases();
        remove_test_dir_ignore_error();
        _tablet_mgr->prune_metacache();
    }

protected:
    std::optional<ConfigResetGuard<int64_t>> _batch_size;
    constexpr static const char* const kTestDir = "./lake_vacuum_test";

    void remove_tablet_aliases() {
        for (const auto& path : _tablet_aliases) {
            (void)unlink(path.c_str());
        }
        _tablet_aliases.clear();
    }

    void create_data_file(const std::string& name) {
        auto full_path = join_path(join_path(kTestDir, kSegmentDirectoryName), name);
        ASSIGN_OR_ABORT(auto f, FileSystem::Default()->new_writable_file(full_path));
        ASSERT_OK(f->append("aaaa"));
        ASSERT_OK(f->close());
    }

    void create_gc_data_files(std::initializer_list<std::string> names) {
        const auto data_dir = join_path(kTestDir, kSegmentDirectoryName);
        for (const auto& name : names) {
            ASSERT_NO_FATAL_FAILURE(create_data_file(name));
            ASSERT_NO_FATAL_FAILURE(set_vacuum_test_file_mtime(join_path(data_dir, name)));
        }
    }

    bool file_exist(const std::string& name) {
        std::string full_path;
        if (is_tablet_metadata(name)) {
            full_path = join_path(join_path(kTestDir, kMetadataDirectoryName), name);
        } else if (is_txn_log(name) || is_txn_slog(name) || is_txn_vlog(name) || is_combined_txn_log(name)) {
            full_path = join_path(join_path(kTestDir, kTxnLogDirectoryName), name);
        } else if (is_segment(name) || is_delvec(name) || is_del(name) || is_sst(name) || is_vector_index(name) ||
                   is_idx(name) || is_lcrm(name)) {
            full_path = join_path(join_path(kTestDir, kSegmentDirectoryName), name);
        } else {
            CHECK(false) << name;
        }
        auto st = FileSystem::Default()->path_exists(full_path);
        CHECK(st.ok() || st.is_not_found()) << st;
        return st.ok();
    }

    template <class ProtobufMessage>
    std::shared_ptr<ProtobufMessage> json_to_pb(const std::string& json) {
        auto message = std::make_shared<ProtobufMessage>();
        std::string error;
        CHECK(json2pb::JsonToProtoMessage(json, message.get(), &error)) << error;
        return message;
    }

    // Writes one bundle metadata file per version in [first_version, last_version], each holding
    // |tablet_ids| with no rowsets.
    void put_empty_bundles(const std::vector<int64_t>& tablet_ids, int64_t first_version, int64_t last_version) {
        for (int64_t version = first_version; version <= last_version; version++) {
            std::map<int64_t, TabletMetadataPB> tablet_metas;
            for (auto tablet_id : tablet_ids) {
                tablet_metas[tablet_id].set_id(tablet_id);
                tablet_metas[tablet_id].set_version(version);
            }
            ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas));
        }
    }

    void use_starlet_style_locations(const std::vector<int64_t>& tablet_ids) {
        auto provider = std::make_shared<StarletStyleLocationProvider>(kTestDir);
        for (auto tablet_id : tablet_ids) {
            ASSERT_EQ(0, symlink(".", provider->root_location(tablet_id).c_str()));
            _tablet_aliases.push_back(provider->root_location(tablet_id));
        }
        _tablet_mgr->TEST_set_location_provider(std::move(provider));
    }

    void put_empty_metadata(const std::vector<int64_t>& tablet_ids, int64_t first_version, int64_t last_version) {
        for (auto tablet_id : tablet_ids) {
            for (auto version = first_version; version <= last_version; ++version) {
                auto metadata = std::make_shared<TabletMetadataPB>();
                metadata->set_id(tablet_id);
                metadata->set_version(version);
                metadata->set_commit_time(1000);
                metadata->set_prev_garbage_version(version - 1);
                ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
            }
        }
    }

    void put_cached_bundles(const std::vector<int64_t>& tablet_ids, int64_t first_version, int64_t last_version) {
        for (auto version = first_version; version <= last_version; ++version) {
            std::map<int64_t, TabletMetadataPB> metadatas;
            for (auto tablet_id : tablet_ids) {
                auto& metadata = metadatas[tablet_id];
                metadata.set_id(tablet_id);
                metadata.set_version(version);
                metadata.set_commit_time(1000);
                metadata.set_prev_garbage_version(version - 1);
            }
            ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(metadatas));
            for (auto tablet_id : tablet_ids) {
                ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version, false));
                ASSERT_OK(_tablet_mgr->cache_tablet_metadata(metadata));
            }
        }
    }

    // Runs |run| in a process that starts to exit at the |n|-th exit check, counted from 0. Returns whether |run| got
    // that far.
    template <class Run>
    bool run_with_exit_at(int n, Run run) {
        int checks = 0;
        SyncPoint::GetInstance()->SetCallBack("vacuum:check_process_exit",
                                              [&](void* arg) { *static_cast<bool*>(arg) = checks++ >= n; });
        SyncPoint::GetInstance()->EnableProcessing();
        run();
        SyncPoint::GetInstance()->ClearCallBack("vacuum:check_process_exit");
        SyncPoint::GetInstance()->DisableProcessing();
        // A stopped run may leave a batch of deletions behind.
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        return checks > n;
    }

    std::vector<std::string> _tablet_aliases;
};

TEST_P(LakeVacuumTest, combined_txn_log_shares_cache_and_delete_evicts_it) {
    use_starlet_style_locations({500, 501});
    CombinedTxnLogPB combined;
    for (auto tablet_id : {500, 501}) {
        auto* log = combined.add_txn_logs();
        log->set_tablet_id(tablet_id);
        log->set_txn_id(100);
        log->set_partition_id(10);
    }
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined));
    for (const auto& log : combined.txn_logs()) {
        _tablet_mgr->metacache()->cache_txn_log(
                MetacacheKey::txn_log(_tablet_mgr->txn_log_location(log.tablet_id(), log.txn_id())),
                std::make_shared<TxnLogPB>(log));
    }
    auto path = _tablet_mgr->combined_txn_log_location(500, 100);
    auto other_path = _tablet_mgr->combined_txn_log_location(501, 100);
    ASSERT_NE(path, other_path);
    ASSIGN_OR_ABORT(auto key, _tablet_mgr->location_provider()->real_location(path));
    ASSIGN_OR_ABORT(auto other_key, _tablet_mgr->location_provider()->real_location(other_path));
    ASSERT_EQ(key, other_key);
    auto* cache = _tablet_mgr->metacache();

    ASSERT_OK(_tablet_mgr->get_combined_txn_log(path, false));
    ASSERT_EQ(nullptr, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(key)));
    ASSIGN_OR_ABORT(auto first, _tablet_mgr->get_combined_txn_log(path));
    ASSERT_EQ(first, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(key)));
    EXPECT_EQ(nullptr, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(path)));
    EXPECT_EQ(nullptr, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(other_path)));

    // A storage read would now fail. Both aliases must still return the same cached object.
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("unexpected storage read on cache hit");
    });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSIGN_OR_ABORT(auto second, _tablet_mgr->get_combined_txn_log(path));
    ASSIGN_OR_ABORT(auto other, _tablet_mgr->get_combined_txn_log(other_path));
    EXPECT_EQ(first, second);
    EXPECT_EQ(first, other);
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();

    DeleteTxnLogRequest request;
    DeleteTxnLogResponse response;
    request.add_tablet_ids(501);
    auto* info = request.add_txn_infos();
    info->set_txn_id(100);
    info->set_combined_txn_log(true);
    delete_txn_log(_tablet_mgr.get(), request, &response);
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    EXPECT_FALSE(file_exist(combined_txn_log_filename(100)));
    EXPECT_EQ(nullptr, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(key)));
    EXPECT_EQ(nullptr, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(path)));
    EXPECT_EQ(nullptr, cache->lookup_combined_txn_log(MetacacheKey::TEST_from_string(other_path)));
    EXPECT_EQ(nullptr, cache->lookup_txn_log(MetacacheKey::txn_log(_tablet_mgr->txn_log_location(501, 100))));
}

TEST_P(LakeVacuumTest, vacuum_evicts_non_anchor_metadata) {
    // Cover the one-shot vacuum and the incremental protocol's commit path.
    for (bool incremental : {false, true}) {
        SCOPED_TRACE(incremental);
        remove_tablet_aliases();
        clear_and_init_test_dir();
        _tablet_mgr->prune_metacache();
        use_starlet_style_locations({500, 501});
        put_empty_metadata({500, 501}, 1, 3);
        for (auto tablet_id : {500, 501}) {
            ASSERT_NE(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                       _tablet_mgr->tablet_metadata_location(tablet_id, 1))));
        }
        VacuumRequest request;
        VacuumResponse response;
        request.set_partition_id(10);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(2000);
        request.add_retain_versions(2);
        for (auto tablet_id : {500, 501}) {
            auto* info = request.add_tablet_infos();
            info->set_tablet_id(tablet_id);
            info->set_min_version(1);
        }
        if (incremental) {
            request.set_max_versions_per_round(100);
            vacuum(_tablet_mgr.get(), request, &response);
            ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
            request.mutable_vacuum_state()->CopyFrom(response.vacuum_state());
            response.Clear();
        }
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
        for (auto tablet_id : {500, 501}) {
            EXPECT_FALSE(file_exist(tablet_metadata_filename(tablet_id, 1)));
            EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                       _tablet_mgr->tablet_metadata_location(tablet_id, 1))));
            for (auto retained_version : {2, 3}) {
                EXPECT_TRUE(file_exist(tablet_metadata_filename(tablet_id, retained_version)));
                EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                           _tablet_mgr->tablet_metadata_location(tablet_id, retained_version))));
            }
        }
    }
}

TEST_P(LakeVacuumTest, vacuum_full_evicts_non_anchor_metadata) {
    use_starlet_style_locations({500, 501});
    put_empty_metadata({500, 501}, 1, 3);
    VacuumFullRequest request;
    VacuumFullResponse response;
    request.set_partition_id(10);
    request.set_tablet_id(500);
    request.set_min_active_txn_id(1);
    request.set_grace_timestamp(2000);
    request.set_min_check_version(1);
    request.set_max_check_version(3);
    request.add_retain_versions(2);
    vacuum_full(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
    for (auto tablet_id : {500, 501}) {
        EXPECT_FALSE(file_exist(tablet_metadata_filename(tablet_id, 1)));
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(tablet_id, 1))));
        for (auto retained_version : {2, 3}) {
            EXPECT_TRUE(file_exist(tablet_metadata_filename(tablet_id, retained_version)));
            EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                       _tablet_mgr->tablet_metadata_location(tablet_id, retained_version))));
        }
    }
}

TEST_P(LakeVacuumTest, vacuum_evicts_bundled_metadata) {
    for (bool incremental : {false, true}) {
        SCOPED_TRACE(incremental);
        remove_tablet_aliases();
        clear_and_init_test_dir();
        _tablet_mgr->prune_metacache();
        use_starlet_style_locations({500, 501});
        put_cached_bundles({500, 501}, 2, 4);
        VacuumRequest request;
        VacuumResponse response;
        request.set_partition_id(10);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(2000);
        request.set_enable_file_bundling(true);
        request.add_retain_versions(3);
        for (auto tablet_id : {500, 501}) {
            auto* info = request.add_tablet_infos();
            info->set_tablet_id(tablet_id);
            info->set_min_version(2);
        }
        if (incremental) {
            request.set_max_versions_per_round(100);
            vacuum(_tablet_mgr.get(), request, &response);
            ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
            request.mutable_vacuum_state()->CopyFrom(response.vacuum_state());
            response.Clear();
        }
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        for (auto tablet_id : {500, 501}) {
            EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                       _tablet_mgr->tablet_metadata_location(tablet_id, 2))));
            for (auto version : {3, 4}) {
                EXPECT_TRUE(file_exist(tablet_metadata_filename(0, version)));
                EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                           _tablet_mgr->tablet_metadata_location(tablet_id, version))));
            }
        }
    }
}

TEST_P(LakeVacuumTest, vacuum_full_evicts_bundled_metadata) {
    use_starlet_style_locations({500, 501});
    put_cached_bundles({500, 501}, 2, 4);
    VacuumFullRequest request;
    VacuumFullResponse response;
    request.set_partition_id(10);
    request.set_tablet_id(500);
    request.set_min_active_txn_id(1);
    request.set_grace_timestamp(2000);
    request.set_min_check_version(2);
    request.set_max_check_version(4);
    request.add_retain_versions(3);
    vacuum_full(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
    for (auto tablet_id : {500, 501}) {
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(tablet_id, 2))));
        for (auto version : {3, 4}) {
            EXPECT_TRUE(file_exist(tablet_metadata_filename(0, version)));
            EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                       _tablet_mgr->tablet_metadata_location(tablet_id, version))));
        }
    }
}

TEST_P(LakeVacuumTest, delete_txn_log_evicts_both_request_formats) {
    use_starlet_style_locations({500, 501});
    for (bool use_txn_infos : {false, true}) {
        SCOPED_TRACE(use_txn_infos);
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        for (auto tablet_id : {500, 501}) {
            request.add_tablet_ids(tablet_id);
            for (auto txn_id : {100, 101}) {
                auto log = std::make_shared<TxnLogPB>();
                log->set_tablet_id(tablet_id);
                log->set_txn_id(txn_id);
                ASSERT_OK(_tablet_mgr->put_txn_log(log));
                ASSERT_NE(nullptr, _tablet_mgr->metacache()->lookup_txn_log(
                                           MetacacheKey::txn_log(_tablet_mgr->txn_log_location(tablet_id, txn_id))));
            }
        }
        if (use_txn_infos) {
            request.add_txn_infos()->set_txn_id(100);
        } else {
            request.add_txn_ids(100);
        }
        delete_txn_log(_tablet_mgr.get(), request, &response);
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        for (auto tablet_id : {500, 501}) {
            EXPECT_FALSE(file_exist(txn_log_filename(tablet_id, 100)));
            EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_txn_log(
                                       MetacacheKey::txn_log(_tablet_mgr->txn_log_location(tablet_id, 100))));
            EXPECT_TRUE(file_exist(txn_log_filename(tablet_id, 101)));
            EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_txn_log(
                                       MetacacheKey::txn_log(_tablet_mgr->txn_log_location(tablet_id, 101))));
        }
    }
}

TEST_P(LakeVacuumTest, delete_tablets_evicts_metadata_and_txn_logs) {
    use_starlet_style_locations({500, 501});
    put_empty_metadata({500, 501}, 1, 2);
    CombinedTxnLogPB combined;
    for (auto tablet_id : {500, 501}) {
        auto log = std::make_shared<TxnLogPB>();
        log->set_tablet_id(tablet_id);
        log->set_txn_id(100);
        log->set_partition_id(10);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
        ASSERT_OK(_tablet_mgr->put_txn_log(log, _tablet_mgr->txn_slog_location(tablet_id, 100)));
        ASSERT_OK(_tablet_mgr->put_txn_log(log, _tablet_mgr->txn_vlog_location(tablet_id, 2)));
        combined.add_txn_logs()->CopyFrom(*log);
    }
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined));
    // Combined writers cache individual tablet logs without creating individual log files.
    for (auto& log : *combined.mutable_txn_logs()) {
        log.set_txn_id(101);
        _tablet_mgr->metacache()->cache_txn_log(
                MetacacheKey::txn_log(_tablet_mgr->txn_log_location(log.tablet_id(), 101)),
                std::make_shared<TxnLogPB>(log));
    }
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined));
    auto combined_path = _tablet_mgr->combined_txn_log_location(500, 100);
    ASSERT_OK(_tablet_mgr->get_combined_txn_log(combined_path));
    ASSIGN_OR_ABORT(auto combined_key, _tablet_mgr->location_provider()->real_location(combined_path));

    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(500);
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
    // The combined log and tablet 501 must survive a partial drop.
    EXPECT_TRUE(file_exist(combined_txn_log_filename(100)));
    EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_combined_txn_log(MetacacheKey::TEST_from_string(combined_key)));
    EXPECT_NE(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(501));
    EXPECT_EQ(nullptr,
              _tablet_mgr->metacache()->lookup_txn_log(MetacacheKey::txn_log(_tablet_mgr->txn_log_location(500, 101))));
    EXPECT_NE(nullptr,
              _tablet_mgr->metacache()->lookup_txn_log(MetacacheKey::txn_log(_tablet_mgr->txn_log_location(501, 101))));
    EXPECT_EQ(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(500));
    for (auto version : {1, 2}) {
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(500, version))));
    }
    for (const auto& path : {_tablet_mgr->txn_log_location(500, 100), _tablet_mgr->txn_slog_location(500, 100),
                             _tablet_mgr->txn_vlog_location(500, 2)}) {
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_txn_log(MetacacheKey::txn_log(path)));
        EXPECT_TRUE(FileSystem::Default()->path_exists(path).is_not_found());
    }

    request.add_tablet_ids(501);
    response.Clear();
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
    EXPECT_FALSE(file_exist(combined_txn_log_filename(100)));
    EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_combined_txn_log(MetacacheKey::TEST_from_string(combined_key)));
    EXPECT_EQ(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(501));
    EXPECT_EQ(nullptr,
              _tablet_mgr->metacache()->lookup_txn_log(MetacacheKey::txn_log(_tablet_mgr->txn_log_location(501, 101))));
    for (auto version : {1, 2}) {
        EXPECT_FALSE(file_exist(tablet_metadata_filename(501, version)));
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(501, version))));
    }
    for (const auto& path : {_tablet_mgr->txn_log_location(501, 100), _tablet_mgr->txn_slog_location(501, 100),
                             _tablet_mgr->txn_vlog_location(501, 2)}) {
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_txn_log(MetacacheKey::txn_log(path)));
        EXPECT_TRUE(FileSystem::Default()->path_exists(path).is_not_found());
    }
}

TEST_P(LakeVacuumTest, delete_tablets_evicts_bundled_metadata) {
    use_starlet_style_locations({500, 501});
    put_empty_bundles({500, 501}, 2, 3);
    for (auto tablet_id : {500, 501}) {
        for (auto version : {2, 3}) {
            ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version, false));
            ASSERT_OK(_tablet_mgr->cache_tablet_metadata(metadata));
        }
        ASSERT_NE(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(tablet_id));
    }
    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(500);
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
    for (auto version : {2, 3}) {
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, version)));
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(500, version))));
        EXPECT_NE(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(501, version))));
    }
    EXPECT_EQ(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(500));
    EXPECT_NE(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(501));

    request.add_tablet_ids(501);
    response.Clear();
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
    for (auto version : {2, 3}) {
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, version)));
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(
                                   MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(501, version))));
    }
    EXPECT_EQ(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(501));
}

TEST_P(LakeVacuumTest, delete_tablets_evicts_bundled_metadata_after_partial_failure) {
    use_starlet_style_locations({500, 501});
    put_cached_bundles({500, 501}, 2, 3);
    auto old_batch_size = config::lake_vacuum_min_batch_delete_size;
    config::lake_vacuum_min_batch_delete_size = 1;
    int attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [&](void* arg) {
        if (attempts++ > 0) {
            *static_cast<Status*>(arg) = Status::IOError("injected failure after first bundle deletion");
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp restore([&] {
        config::lake_vacuum_min_batch_delete_size = old_batch_size;
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(500);
    request.add_tablet_ids(501);
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_NE(0, response.status().status_code());
    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));
    for (auto tablet_id : {500, 501}) {
        EXPECT_EQ(nullptr, _tablet_mgr->get_latest_cached_tablet_metadata(tablet_id));
        for (auto version : {2, 3}) {
            EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                                       _tablet_mgr->tablet_metadata_location(tablet_id, version))));
        }
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_1) {
    create_data_file("00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec");
    create_data_file("00000000000159e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec");
    create_data_file("00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 500,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 500,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        },
                        {
                            "filename": "00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "orphan_files": [
                {
                    "name": "00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec",
                    "size": 128
                },
                {
                    "name": "00000000000159e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec",
                    "size": 128
                }
            ]
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(500);
        request.set_min_retain_version(2);
        request.set_grace_timestamp(::time(nullptr) + 10);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(3, response.vacuumed_files());
        EXPECT_GT(response.vacuumed_file_size(), 0);

        EXPECT_TRUE(file_exist(tablet_metadata_filename(500, 2)));

        EXPECT_FALSE(file_exist("00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec"));
        EXPECT_FALSE(file_exist("00000000000159e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec"));
        EXPECT_TRUE(file_exist("00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    }
}

// Check that vacuum_full cleans up the expected metadata files
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_full) {
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({"0000000000000001_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                                  "0000000000000001_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat",
                                                  "000000000000FFFF_a542f95a-bff5-48a7-a3a7-2ed05691b58c.dat",
                                                  "0000000000000002_a542ff5a-bff5-48a7-a3a7-2ed05691b58c.dat"}));

    VacuumFullRequest request;
    request.set_partition_id(1);
    request.set_tablet_id(66600);
    request.set_min_active_txn_id(10);
    request.set_grace_timestamp(100);
    request.add_retain_versions(3);
    request.set_min_check_version(0);
    request.set_max_check_version(5);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 66601,
        "version": 5,
        "rowsets": [],
        "commit_time": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 66600,
            "version": 6,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000000001_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ],
            "commit_time": 99,
            "prev_garbage_version": 3
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 66600,
        "version": 5,
        "rowsets": [],
        "commit_time": 99,
        "prev_garbage_version": 3
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 66600,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000000001_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "commit_time": 98,
            "prev_garbage_version": 3
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 66600,
        "version": 3,
        "rowsets": [],
        "commit_time": 97,
        "prev_garbage_version": 3
        }
        )DEL")));

    EXPECT_TRUE(file_exist(tablet_metadata_filename(66601, 5)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 6)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 5)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 4)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 3)));

    VacuumFullResponse response;
    vacuum_full(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_EQ(1 + 2, response.vacuumed_files()); // 1 metadata, 2 data

    EXPECT_TRUE(file_exist(tablet_metadata_filename(66601, 5)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 6)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 5)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(66600, 4)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(66600, 3)));

    EXPECT_TRUE(file_exist("0000000000000001_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    EXPECT_FALSE(file_exist("0000000000000001_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_TRUE(file_exist("000000000000FFFF_a542f95a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_FALSE(file_exist("0000000000000002_a542ff5a-bff5-48a7-a3a7-2ed05691b58c.dat"));
}

// Production full-vacuum path: an orphan .lcrm from a finalized txn (txn_id <
// min_active_txn_id) is reclaimed, while an in-flight .lcrm (txn_id >=
// min_active_txn_id) is protected by the same txn-id gate that guards output
// segments. This exercises the real vacuum_orphaned_datafiles path (runs the
// orphan scan with expired_seconds=0 + the txn-id filter), complementing the
// mtime-window offline datafile_gc test above. .lcrm is never referenced by any
// live metadata, so it relies entirely on that txn-id gate for safety.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_full_reclaims_orphan_lcrm) {
    // txn 2 < min_active(10), unreferenced -> reclaimed.
    const std::string orphan_lcrm = "0000000000000002_a542395a-bff5-48a7-a3a7-2ed05691b58c.lcrm";
    // txn 0xFFFF >= min_active(10) -> in-flight, protected.
    const std::string inflight_lcrm = "000000000000FFFF_bff53950-a542-48a7-a3a7-2ed05691b58c.lcrm";
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({orphan_lcrm, inflight_lcrm}));

    // A retained metadata (version above max_check_version) that references neither
    // .lcrm -- metadata never references .lcrm, so check_reference_files protects
    // nothing here and the txn-id gate is the only guard.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 66610,
        "version": 6,
        "rowsets": [],
        "commit_time": 99
        }
        )DEL")));

    VacuumFullRequest request;
    request.set_partition_id(1);
    request.set_tablet_id(66610);
    request.set_min_active_txn_id(10);
    request.set_grace_timestamp(100);
    request.set_min_check_version(0);
    request.set_max_check_version(5);

    ASSERT_TRUE(file_exist(orphan_lcrm));
    ASSERT_TRUE(file_exist(inflight_lcrm));

    VacuumFullResponse response;
    vacuum_full(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    EXPECT_FALSE(file_exist(orphan_lcrm));  // reclaimed (fix)
    EXPECT_TRUE(file_exist(inflight_lcrm)); // protected (safety)
}

// Ensure full vacuum does not fail when initial metadata 0_1.meta exists and
// there is at least one expired metadata. Previously, trying to read 0_1.meta
// would cause NotFound and fail the whole vacuum. Now it should succeed.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_full_with_initial_meta_no_failure) {
    // Create a physically present but invalid 0_1.meta so that any attempt to read it fails.
    // This ensures pre-fix implementation (which reads 0_1.meta) will fail, while the fixed
    // implementation will skip reading it and succeed.
    {
        auto initial_meta_path =
                join_path(join_path(kTestDir, kMetadataDirectoryName), tablet_initial_metadata_filename());
        ASSIGN_OR_ABORT(auto f, FileSystem::Default()->new_writable_file(initial_meta_path));
        ASSERT_OK(f->append("not-a-valid-protobuf"));
        ASSERT_OK(f->close());
    }

    // Create an expired normal metadata which will be deleted by vacuum_full
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 77001,
        "version": 2,
        "rowsets": [],
        "commit_time": 1
        }
        )DEL")));

    // Sanity: files exist before vacuum
    EXPECT_TRUE(file_exist(tablet_initial_metadata_filename()));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(77001, 2)));

    VacuumFullRequest request;
    request.set_partition_id(1);
    request.set_tablet_id(77000);
    request.set_min_active_txn_id(10);
    request.set_grace_timestamp(100);
    request.set_min_check_version(0);
    request.set_max_check_version(10);

    VacuumFullResponse response;
    vacuum_full(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    // The expired normal metadata must be deleted
    EXPECT_FALSE(file_exist(tablet_metadata_filename(77001, 2)));
}

// Full vacuum must delete the expired metadata of a dropped tablet, whose location no longer resolves, and
// must still read a metadata file again after dropping a corrupted local cache copy of it.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_full_deletes_metadata_of_dropped_tablet) {
    ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, true);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 77101,
        "version": 2,
        "commit_time": 1
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 77101,
        "version": 3,
        "commit_time": 200
        }
        )DEL")));

    // Fail every read by tablet id, as for a tablet whose shard is gone, and corrupt the first metadata read.
    int loads = 0;
    int cache_drops = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    TEST_ENABLE_ERROR_POINT("TabletManager::get_tablet_metadata", Status::InternalError("shard not exist"));
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", [&](void* arg) {
        if (loads++ == 0) {
            *static_cast<Status*>(arg) = Status::Corruption("injected");
        }
    });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler", [&](void* arg) {
        ++cache_drops;
        *static_cast<Status*>(arg) = Status::OK();
    });
    DeferOp defer([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });

    VacuumFullRequest request;
    request.set_partition_id(1);
    request.set_tablet_id(77100);
    request.set_min_active_txn_id(10);
    request.set_grace_timestamp(100);
    request.set_min_check_version(0);
    request.set_max_check_version(10);

    VacuumFullResponse response;
    vacuum_full(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_EQ(1, cache_drops);
    EXPECT_FALSE(file_exist(tablet_metadata_filename(77101, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(77101, 3)));
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_full_with_bundle) {
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({"0000000000000005_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                                  "0000000000000005_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat",
                                                  "0000000000000004_a542f95a-bff5-48a7-a3a7-2ed05691b58c.dat",
                                                  "0000000000000004_a542ff5a-bff5-48a7-a3a7-2ed05691b58c.dat"}));

    VacuumFullRequest request;
    request.set_partition_id(1);
    request.set_tablet_id(66600);
    request.set_min_active_txn_id(10);
    request.set_grace_timestamp(100);
    request.set_min_check_version(0);
    request.set_max_check_version(7);

    auto tablet_66601_v8 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 66601,
        "version": 8,
        "rowsets": [],
        "commit_time": 10010
        }
        )DEL");

    auto tablet_66600_v8 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 66600,
        "version": 8,
        "rowsets": [],
        "commit_time": 10010
        }
        )DEL");

    std::map<int64_t, TabletMetadataPB> tablet_metas_v8;
    tablet_metas_v8[66601] = *tablet_66601_v8;
    tablet_metas_v8[66600] = *tablet_66600_v8;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v8));

    auto tablet_66601_v7 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 66601,
            "version": 7,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000000005_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ],
            "commit_time": 11,
            "prev_garbage_version": 3
        }
        )DEL");

    auto tablet_66600_v7 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 66600,
            "version": 7,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000000005_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "commit_time": 11,
            "prev_garbage_version": 3
        }
        )DEL");

    std::map<int64_t, TabletMetadataPB> tablet_metas_v7;
    tablet_metas_v7[66601] = *tablet_66601_v7;
    tablet_metas_v7[66600] = *tablet_66600_v7;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v7));

    auto tablet_66601_v6 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 66601,
            "version": 6,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000000004_a542f95a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "commit_time": 10,
            "prev_garbage_version": 3
        }
        )DEL");

    auto tablet_66600_v6 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 66600,
            "version": 6,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000000004_a542ff5a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "commit_time": 10,
            "prev_garbage_version": 3
        }
        )DEL");

    std::map<int64_t, TabletMetadataPB> tablet_metas_v6;
    tablet_metas_v6[66601] = *tablet_66601_v6;
    tablet_metas_v6[66600] = *tablet_66600_v6;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v6));

    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 6)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 7)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 8)));

    VacuumFullResponse response;
    vacuum_full(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_EQ(3, response.vacuumed_files()); // 1 metadata, 2 data

    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 6)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 7)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 8)));

    EXPECT_TRUE(file_exist("0000000000000005_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    EXPECT_TRUE(file_exist("0000000000000005_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_FALSE(file_exist("0000000000000004_a542f95a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_FALSE(file_exist("0000000000000004_a542ff5a-bff5-48a7-a3a7-2ed05691b58c.dat"));
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_2) {
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 600,
        "version": 1,
        "rowsets": []
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ]
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        },
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ]
        }
        )DEL")));

    int64_t grace_timestamp = 1687331159;

    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_file_modified_time", [=](void* arg) {
        *(uint64_t*)arg = grace_timestamp; // modification time of version 3 tablet metadata
    });

    SyncPoint::GetInstance()->EnableProcessing();

    // No file will be deleted
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(grace_timestamp);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(0, response.vacuumed_files());
        // The size of deleted metadata files is not counted in vacuumed_file_size.
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_TRUE(file_exist(tablet_metadata_filename(600, 1)));
        // version 2 is the last version created before "grace_timestamp", should be retained
        EXPECT_TRUE(file_exist(tablet_metadata_filename(600, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(600, 3)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    }

    // tablet metadata of version 1, 2 will be deleted.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.set_min_retain_version(3);
        // Now version 3 becomes the last version created before grace_timestamp, version 1/2 can be
        // deleted
        request.set_grace_timestamp(grace_timestamp + 1);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(2, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(600, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(600, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(600, 3)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    }

    SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_file_modified_time");
    SyncPoint::GetInstance()->DisableProcessing();
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_3) {
    create_data_file("00000000000059e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec");
    create_data_file("00000000000059e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec");
    create_data_file("00000000000059e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000059e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");
    create_data_file("00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat");
    create_data_file("00000000000059e6_f7fa431d-b968-4ac7-a8e8-98e9f957f2dc.dat");
    create_data_file("00000000000059e7_41486e67-f4a0-4ae6-b2f0-453852652abc.dat");
    create_data_file("00000000000059e4_7c6505a3-f2b0-441d-9ea9-9781b87c0eda.dat");
    create_data_file("00000000000059e4_e231b341-dfc9-4fe6-9a0e-8b03868539dc.dat");

    const int64_t grace_timestamp = 1687331159;

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 100,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        },
                        {
                            "filename": "00000000000059e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "orphan_files": [
                {
                    "name": "00000000000059e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec",
                    "size": 128
                },
                {
                    "name": "00000000000059e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec",
                    "size": 128
                }
            ],
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 100,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        },
                        {
                            "filename": "00000000000059e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 100,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"
                        }
                    ]
                },
                {
                    "data_size": 1024,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e6_f7fa431d-b968-4ac7-a8e8-98e9f957f2dc.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 3,
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 100,
            "version": 5,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"
                        }
                    ]
                },
                {
                    "data_size": 1024,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e6_f7fa431d-b968-4ac7-a8e8-98e9f957f2dc.dat"
                        }
                    ]
                },
                {
                    "data_size": 1024,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e7_41486e67-f4a0-4ae6-b2f0-453852652abc.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 3,
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 101,
            "version": 4,
            "compaction_inputs": [
                {
                    "data_size": 2048,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e4_7c6505a3-f2b0-441d-9ea9-9781b87c0eda.dat"
                        }
                    ]
                }
            ],
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 101,
        "version": 5,
        "prev_garbage_version": 4,
        "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 102,
            "version": 4,
            "compaction_inputs": [
                {
                    "data_size": 2048,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e4_e231b341-dfc9-4fe6-9a0e-8b03868539dc.dat"
                        }
                    ]
                }
            ],
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 102,
        "version": 5,
        "prev_garbage_version": 4,
        "commit_time": 1687331159
        }
        )DEL")));

    // Vacuumed
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 100,
            "txn_id": 12344
        }
    )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 100,
            "txn_id": 12345
        }
    )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 100,
            "txn_id": 12346
        }
    )DEL")));

    // txn slog
    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 100,
            "txn_id": 12344
        }
    )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 100,
            "txn_id": 12345
        }
    )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 100,
            "txn_id": 12346
        }
    )DEL")));

    auto ensure_all_files_exist = [&]() {
        EXPECT_TRUE(file_exist(tablet_metadata_filename(100, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(100, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(100, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(100, 5)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(101, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(101, 5)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(102, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(102, 5)));
        EXPECT_TRUE(file_exist(txn_log_filename(100, 12344)));
        EXPECT_TRUE(file_exist(txn_log_filename(100, 12345)));
        EXPECT_TRUE(file_exist(txn_log_filename(100, 12346)));
        EXPECT_TRUE(file_exist(txn_slog_filename(100, 12344)));
        EXPECT_TRUE(file_exist(txn_slog_filename(100, 12345)));
        EXPECT_TRUE(file_exist(txn_slog_filename(100, 12346)));

        EXPECT_TRUE(file_exist("00000000000059e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec"));
        EXPECT_TRUE(file_exist("00000000000059e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec"));
        EXPECT_TRUE(file_exist("00000000000059e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000059e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"));
        EXPECT_TRUE(file_exist("00000000000059e6_f7fa431d-b968-4ac7-a8e8-98e9f957f2dc.dat"));
        EXPECT_TRUE(file_exist("00000000000059e7_41486e67-f4a0-4ae6-b2f0-453852652abc.dat"));
        EXPECT_TRUE(file_exist("00000000000059e4_7c6505a3-f2b0-441d-9ea9-9781b87c0eda.dat"));
        EXPECT_TRUE(file_exist("00000000000059e4_e231b341-dfc9-4fe6-9a0e-8b03868539dc.dat"));
    };
    // Invalid request: tablet_mgr is null
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(100);
        request.set_min_retain_version(5);
        request.set_grace_timestamp(::time(nullptr) + 60);
        request.set_min_active_txn_id(12345);
        vacuum(nullptr, request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "*tablet_mgr is null*"))
                << response.status().error_msgs(0);
        ASSERT_NE(0, response.status().status_code());
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());
        EXPECT_EQ(0, response.vacuumed_version());

        ensure_all_files_exist();
    }
    // Invalid request: "tablet_ids()" and "tablet_infos" are empty
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.set_min_retain_version(5);
        request.set_grace_timestamp(::time(nullptr) + 60);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_NE(0, response.status().status_code());
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "*both tablet_ids and tablet_infos are empty*"))
                << response.status().error_msgs(0);
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());
        EXPECT_EQ(0, response.vacuumed_version());

        ensure_all_files_exist();
    }
    // Invalid request: min_retain_version is zero
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(100);
        request.set_min_retain_version(0);
        request.set_grace_timestamp(::time(nullptr) + 60);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_NE(0, response.status().status_code());
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "*value of min_retain_version is zero or negative*"))
                << response.status().error_msgs(0);
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());
        EXPECT_EQ(0, response.vacuumed_version());

        ensure_all_files_exist();
    }
    // Invalid request: grace_timestamp is zero
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(101);
        request.add_tablet_ids(100);
        request.set_min_retain_version(5);
        request.set_grace_timestamp(0);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_NE(0, response.status().status_code());
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "*value of grace_timestamp is zero or nagative*"))
                << response.status().error_msgs(0);
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());
        EXPECT_EQ(0, response.vacuumed_version());

        ensure_all_files_exist();
    }
    // No file been delted: all tablet metadata files are created after the "grace_timestamp"
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(101);
        request.add_tablet_ids(100);
        request.set_min_retain_version(5);
        request.set_grace_timestamp(grace_timestamp - 60);
        request.set_min_active_txn_id(12344);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());
        EXPECT_EQ(1, response.vacuumed_version());

        ensure_all_files_exist();
    }
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        // Does not delete files of tablet 102
        request.add_tablet_ids(101);
        request.add_tablet_ids(100);
        request.set_min_retain_version(5);
        request.set_grace_timestamp(grace_timestamp + 10);
        request.set_min_active_txn_id(12345);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // 4 tablet metadata files: tablet 100 of versions [1],2,3,4 and tablet 101 of version [1],[2],[3],4
        // 3 compaction input files
        // 2 orphan files
        // 1 txn log file
        // 1 txn slog file
        EXPECT_EQ(15, response.vacuumed_files());
        EXPECT_GT(response.vacuumed_file_size(), 0);
        EXPECT_EQ(5, response.vacuumed_version());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(100, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(100, 3)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(100, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(100, 5)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(101, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(101, 5)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(102, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(102, 5)));
        EXPECT_FALSE(file_exist(txn_log_filename(100, 12344)));
        EXPECT_TRUE(file_exist(txn_log_filename(100, 12345)));
        EXPECT_TRUE(file_exist(txn_log_filename(100, 12346)));
        EXPECT_FALSE(file_exist(txn_slog_filename(100, 12344)));
        EXPECT_TRUE(file_exist(txn_slog_filename(100, 12345)));
        EXPECT_TRUE(file_exist(txn_slog_filename(100, 12346)));

        EXPECT_FALSE(file_exist("00000000000059e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec"));
        EXPECT_FALSE(file_exist("00000000000059e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec"));
        EXPECT_FALSE(file_exist("00000000000059e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_FALSE(file_exist("00000000000059e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"));
        EXPECT_TRUE(file_exist("00000000000059e6_f7fa431d-b968-4ac7-a8e8-98e9f957f2dc.dat"));
        EXPECT_TRUE(file_exist("00000000000059e7_41486e67-f4a0-4ae6-b2f0-453852652abc.dat"));
        EXPECT_FALSE(file_exist("00000000000059e4_7c6505a3-f2b0-441d-9ea9-9781b87c0eda.dat"));
        EXPECT_TRUE(file_exist("00000000000059e4_e231b341-dfc9-4fe6-9a0e-8b03868539dc.dat"));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_01) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 700,
        "version": 2
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 700,
        "version": 3
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 701,
        "version": 2
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 701,
        "version": 3
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 702,
        "version": 2
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 702,
        "version": 3
        }
        )DEL")));

    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(700);
    request.add_tablet_ids(701);
    delete_tablets(_tablet_mgr.get(), request, &response);
    EXPECT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code());
    EXPECT_FALSE(file_exist(tablet_metadata_filename(700, 2)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(700, 3)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(701, 2)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(701, 3)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(702, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(702, 3)));
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_02) {
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000359e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");
    create_data_file("00000000000459e4_3d9c9edb-a69d-4a06-9093-a9f557e4c3b0.dat");
    create_data_file("00000000000459e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec");
    create_data_file("0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686154.sst");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 800,
            "version": 2,
            "rowsets": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                },
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000359e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 800,
            "version": 3,
            "rowsets": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000459e4_3d9c9edb-a69d-4a06-9093-a9f557e4c3b0.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                },
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000359e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 800,
            "version": 4,
            "rowsets": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000459e4_3d9c9edb-a69d-4a06-9093-a9f557e4c3b0.dat"
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 4,
                        "value": {
                            "name": "00000000000459e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec",
                            "size": 23
                        }
                    }
                ],
                "delvecs": [
                    {
                        "key": 10,
                        "value": {
                            "version": 4,
                            "offset": 0,
                            "size": 23
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686154.sst"
                    }
                ]
            },
            "prev_garbage_version": 3
        }
        )DEL")));

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(800);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_FALSE(file_exist(tablet_metadata_filename(800, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(800, 3)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(800, 4)));

        EXPECT_FALSE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_FALSE(file_exist("00000000000359e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_FALSE(file_exist("00000000000459e4_3d9c9edb-a69d-4a06-9093-a9f557e4c3b0.dat"));
        EXPECT_FALSE(file_exist("00000000000459e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec"));
        EXPECT_FALSE(file_exist("0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686154.sst"));
    }
    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(800);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_03) {
    // Referenced in the txn log of tablet id 900 and txn id 2000
    create_data_file("00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000001259e4_28dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.del");
    create_data_file("00000000001259e4_29dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.del");

    // Referenced in the txn log of tablet id 900 and txn id 3000
    create_data_file("00000000002259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");

    // Referenced in the txn log of tablet id 900 and txn id 4000
    create_data_file("00000000003259e4_37dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000003259e4_47dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");

    // Referenced in the txn log of tablet id 901 and txn id 5000
    create_data_file("00000000004259e4_47dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 900,
            "txn_id": 2000,
            "op_write": {
                "rowset": {
                    "segment_metas": [
                        {
                            "filename": "00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                },
                "dels_meta": [
                    {
                        "name": "00000000001259e4_28dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.del"
                    },
                    {
                        "name": "00000000001259e4_29dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.del"
                    }
                ]
            }
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 900,
            "txn_id": 3000,
            "op_compaction": {
                "output_rowset": {
                    "segment_metas": [
                        {
                            "filename": "00000000002259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            }
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 900,
            "txn_id": 4000,
            "op_schema_change": {
                "rowsets": [
                    {
                        "segment_metas": [
                            {
                                "filename": "00000000003259e4_37dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                            }
                        ]
                    },
                    {
                        "segment_metas": [
                            {
                                "filename": "00000000003259e4_47dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                            }
                        ]
                    }
                ]
            }
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 901,
            "txn_id": 5000,
            "op_write": {
                "rowset": {
                    "segment_metas": [
                        {
                            "filename": "00000000004259e4_47dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            }
        }
        )DEL")));

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(900);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_FALSE(file_exist(txn_log_filename(900, 2000)));
        EXPECT_FALSE(file_exist(txn_log_filename(900, 3000)));
        EXPECT_FALSE(file_exist(txn_log_filename(900, 4000)));
        EXPECT_TRUE(file_exist(txn_log_filename(901, 5000)));

        // Referenced in the txn log of tablet id 900 and txn id 2000
        EXPECT_FALSE(file_exist("00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_FALSE(file_exist("00000000001259e4_28dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.del"));
        EXPECT_FALSE(file_exist("00000000001259e4_29dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.del"));
        // Referenced in the txn log of tablet id 900 and txn id 3000
        EXPECT_FALSE(file_exist("00000000002259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        // Referenced in the txn log of tablet id 900 and txn id 4000
        EXPECT_FALSE(file_exist("00000000003259e4_37dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_FALSE(file_exist("00000000003259e4_47dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        // Referenced in the txn log of tablet id 901 and txn id 5000
        EXPECT_TRUE(file_exist("00000000004259e4_47dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_bundle_txnlog_files) {
    create_data_file("00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
                {
                    "tablet_id": 10,
                    "txn_id": 1000,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                    "bundle_file_offset": 0
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 11,
                    "txn_id": 1000,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                    "bundle_file_offset": 1024
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 12,
                    "txn_id": 1000,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                    "bundle_file_offset": 2048
                                }
                            ]
                        }
                    }
                }
            ]
        }
        )DEL")));
    {
        // delete tablet 10
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(10);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_TRUE(file_exist(combined_txn_log_filename(1000)));
        EXPECT_TRUE(file_exist("00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    }
    {
        // delete tablet 10,11
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(10);
        request.add_tablet_ids(11);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_TRUE(file_exist(combined_txn_log_filename(1000)));
        EXPECT_TRUE(file_exist("00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    }
    {
        // delete tablet 10,11,12
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(10);
        request.add_tablet_ids(11);
        request.add_tablet_ids(12);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_FALSE(file_exist(combined_txn_log_filename(1000)));
        EXPECT_FALSE(file_exist("00000000001259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_shared_txnlog_files) {
    const std::string shared_segment = "0000000000f259e4_22222222-2222-2222-2222-2222222222b1.dat";
    create_data_file(shared_segment);

    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
                {
                    "tablet_id": 2100,
                    "txn_id": 6600,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "0000000000f259e4_22222222-2222-2222-2222-2222222222b1.dat",
                                    "shared": true
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 2101,
                    "txn_id": 6600,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "0000000000f259e4_22222222-2222-2222-2222-2222222222b1.dat",
                                    "shared": true
                                }
                            ]
                        }
                    }
                }
            ]
        }
        )DEL")));

    {
        // delete tablet 2100 only, keep shared segment because tablet 2101 is still alive.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(2100);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_TRUE(file_exist(combined_txn_log_filename(6600)));
        EXPECT_TRUE(file_exist(shared_segment));
    }
    {
        // delete tablet 2100 and 2101, shared segment can be deleted.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(2100);
        request.add_tablet_ids(2101);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_FALSE(file_exist(combined_txn_log_filename(6600)));
        EXPECT_FALSE(file_exist(shared_segment));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_shared_txnlog_files_compaction_and_schema_change) {
    const std::string shared_compaction_segment = "0000000000f459e4_44444444-4444-4444-4444-4444444444d1.dat";
    const std::string bundle_schema_segment = "0000000000f559e4_55555555-5555-5555-5555-5555555555e1.dat";
    create_data_file(shared_compaction_segment);
    create_data_file(bundle_schema_segment);

    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
                {
                    "tablet_id": 2300,
                    "txn_id": 7700,
                    "partition_id": 111,
                    "op_compaction": {
                        "output_rowset": {
                            "segment_metas": [
                                {
                                    "filename": "0000000000f459e4_44444444-4444-4444-4444-4444444444d1.dat",
                                    "shared": true
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 2301,
                    "txn_id": 7700,
                    "partition_id": 111
                }
            ]
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
                {
                    "tablet_id": 2310,
                    "txn_id": 7701,
                    "partition_id": 111,
                    "op_schema_change": {
                        "rowsets": [
                            {
                                "segment_metas": [
                                    {
                                        "filename": "0000000000f559e4_55555555-5555-5555-5555-5555555555e1.dat",
                                        "bundle_file_offset": 0
                                    }
                                ]
                            }
                        ]
                    }
                },
                {
                    "tablet_id": 2311,
                    "txn_id": 7701,
                    "partition_id": 111
                }
            ]
        }
        )DEL")));

    {
        // keep one tablet alive in each combined txn log, shared/bundle segment should not be deleted.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(2300);
        request.add_tablet_ids(2310);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_TRUE(file_exist(combined_txn_log_filename(7700)));
        EXPECT_TRUE(file_exist(combined_txn_log_filename(7701)));
        EXPECT_TRUE(file_exist(shared_compaction_segment));
        EXPECT_TRUE(file_exist(bundle_schema_segment));
    }

    {
        // delete all tablets in each combined txn log, shared/bundle segment can be deleted.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(2300);
        request.add_tablet_ids(2301);
        request.add_tablet_ids(2310);
        request.add_tablet_ids(2311);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_FALSE(file_exist(combined_txn_log_filename(7700)));
        EXPECT_FALSE(file_exist(combined_txn_log_filename(7701)));
        EXPECT_FALSE(file_exist(shared_compaction_segment));
        EXPECT_FALSE(file_exist(bundle_schema_segment));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_bundle_metadata_files) {
    // create bundile metadata files
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat");

    auto t600_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 600,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t601_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 601,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t600_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t601_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t600_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t601_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                }
            ]
        }
        )DEL");
    // after compaction
    auto t600_v4 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                }
            ],
            "prev_garbage_version": 3
        }
        )DEL");

    auto t601_v4 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                }
            ]
        }
        )DEL");

    // create SharedTabletMetadata
    std::map<int64_t, TabletMetadataPB> tablet_metas_v1;
    tablet_metas_v1[600] = *t600_v1;
    tablet_metas_v1[601] = *t601_v1;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v1));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[600] = *t600_v2;
    tablet_metas_v2[601] = *t601_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v3;
    tablet_metas_v3[600] = *t600_v3;
    tablet_metas_v3[601] = *t601_v3;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v3));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v4;
    tablet_metas_v4[600] = *t600_v4;
    tablet_metas_v4[601] = *t601_v4;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v4));

    // delete tablet 600
    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(600);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 1)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 4)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }
    // delete tablet 601
    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(601);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 1)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 4)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }
    // delete tablet 600,601
    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 3)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 4)));

        EXPECT_FALSE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }
}

// A drop request can carry every tablet a reshard replaced in a partition, and the partition can keep as
// many bundle versions: what delete_tablets() holds must grow with their sum, not their product.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_bundle_state_memory_is_linear) {
    if (!allocated_bytes().has_value()) {
        GTEST_SKIP() << "this build exposes no allocator statistics";
    }
    constexpr int64_t kFullMissing = 20000;
    constexpr int64_t kVersions = 75;
    constexpr int64_t kFullLimit = 8L << 20;
    const char* stress = std::getenv("STARROCKS_VACUUM_STRESS");
    const int64_t missing = stress != nullptr && std::string_view(stress) == "1" ? kFullMissing : 8192;
    // Count tablet 701 too. Keep the original budget per tablet over all 75 versions.
    const int64_t limit = kFullLimit * (missing + 1) / (kFullMissing + 1);
    put_empty_bundles({700, 701}, 2, 1 + kVersions);

    DeleteTabletRequest request;
    request.add_tablet_ids(701);
    // Tablets found in no metadata file, like replaced tablets whose history vacuum has reclaimed.
    for (int64_t i = 0; i < missing; i++) {
        request.add_tablet_ids(800000 + i);
    }

    int64_t max_growth = 0;
    int samples = 0;
    const int64_t baseline = *allocated_bytes();
    SyncPoint::GetInstance()->SetCallBack("TabletManager::get_single_tablet_metadata", [&](void*) {
        max_growth = std::max(max_growth, *allocated_bytes() - baseline);
        samples++;
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::get_single_tablet_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    DeleteTabletResponse response;
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    ASSERT_GT(samples, 0);
    RecordProperty("max_growth_bytes", std::to_string(max_growth));
    EXPECT_LT(max_growth, limit);
}

// A tablet a reshard replaced is not in the newest bundle, so reading it there can only return NotFound.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_skips_tablets_absent_from_newest_bundle) {
    put_empty_bundles({700, 701}, 2, 4);

    DeleteTabletRequest request;
    request.add_tablet_ids(701);
    for (int64_t i = 0; i < 50; i++) {
        request.add_tablet_ids(800000 + i);
    }

    int bundle_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::get_single_tablet_metadata", [&](void*) { bundle_reads++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::get_single_tablet_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    DeleteTabletResponse response;
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // Only tablet 701, which the newest bundle still holds, is read.
    EXPECT_EQ(1, bundle_reads);
    // Tablet 700 is alive, so every bundle stays.
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 4)));
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_deletes_each_bundle_file_once) {
    put_empty_bundles({900, 901, 902}, 2, 4);

    std::atomic<int> deletes{0};
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [&](void*) { deletes++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    DeleteTabletRequest request;
    request.add_tablet_ids(900);
    request.add_tablet_ids(901);
    request.add_tablet_ids(902);
    DeleteTabletResponse response;
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 3)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 4)));
    // The tablets own nothing else, so the three bundle files are the only deletions.
    EXPECT_EQ(3, deletes.load());
}

// When a version has both a tablet's own metadata file and a bundle file, the bundle's state decides. Here
// the bundle holds only the dropped tablet, so its shared files may go, and the tablet's own file stays.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_bundle_state_overrides_tablet_file_at_same_version) {
    const std::string shared_segment = "0000000000f259e4_22222222-2222-2222-2222-2222222222a1.dat";
    const std::string private_segment = "0000000000f259e4_22222222-2222-2222-2222-2222222222a2.dat";
    create_data_file(shared_segment);
    create_data_file(private_segment);

    auto metadata = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 8,
                    "segment_metas": [
                        {"filename": "0000000000f259e4_22222222-2222-2222-2222-2222222222a1.dat", "shared": true},
                        {"filename": "0000000000f259e4_22222222-2222-2222-2222-2222222222a2.dat"}
                    ]
                }
            ]
        }
        )DEL");
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    std::map<int64_t, TabletMetadataPB> bundle;
    bundle[600] = *metadata;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(bundle));

    DeleteTabletRequest request;
    request.add_tablet_ids(600);
    DeleteTabletResponse response;
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(shared_segment));
    EXPECT_FALSE(file_exist(private_segment));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 3)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(600, 3)));
}

// A tablet absent from the newest bundle is still walked when the metacache answers for it at that version.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_reads_cached_metadata_of_tablet_absent_from_newest_bundle) {
    const std::string segment = "0000000000f259e4_33333333-3333-3333-3333-3333333333b1.dat";
    create_data_file(segment);
    put_empty_bundles({700, 701, 702}, 2, 3);
    put_empty_bundles({700, 702}, 4, 4);
    auto cached = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 701,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 4,
                    "segment_metas": [{"filename": "0000000000f259e4_33333333-3333-3333-3333-3333333333b1.dat"}]
                }
            ]
        }
        )DEL");
    _tablet_mgr->metacache()->cache_tablet_metadata(
            MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(701, 4)), cached);

    DeleteTabletRequest request;
    request.add_tablet_ids(701);
    request.add_tablet_ids(702);
    DeleteTabletResponse response;
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(segment));
}

// A version the walk reaches but that no listing recorded can only come from a stale metacache entry. Its
// state is unknown, so the shared files it lists stay.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_unknown_version_keeps_shared_files) {
    const std::string shared_v3 = "0000000000f259e4_44444444-4444-4444-4444-4444444444c1.dat";
    const std::string shared_v5 = "0000000000f259e4_44444444-4444-4444-4444-4444444444c2.dat";
    create_data_file(shared_v3);
    create_data_file(shared_v5);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 5,
            "prev_garbage_version": 3,
            "compaction_inputs": [
                {
                    "data_size": 4,
                    "segment_metas": [
                        {"filename": "0000000000f259e4_44444444-4444-4444-4444-4444444444c2.dat", "shared": true}
                    ]
                }
            ]
        }
        )DEL")));
    auto cached_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 3,
            "compaction_inputs": [
                {
                    "data_size": 4,
                    "segment_metas": [
                        {"filename": "0000000000f259e4_44444444-4444-4444-4444-4444444444c1.dat", "shared": true}
                    ]
                }
            ]
        }
        )DEL");
    _tablet_mgr->metacache()->cache_tablet_metadata(
            MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 3)), cached_v3);

    DeleteTabletRequest request;
    request.add_tablet_ids(600);
    DeleteTabletResponse response;
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_TRUE(file_exist(shared_v3));
    EXPECT_TRUE(file_exist(shared_v5));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(600, 2)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(600, 5)));
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_shared_metadata_files) {
    const std::string shared_segment = "0000000000f159e4_11111111-1111-1111-1111-1111111111a1.dat";
    const std::string shared_delvec = "0000000000f159e4_11111111-1111-1111-1111-1111111111a2.delvec";
    const std::string shared_sstable = "0000000000f159e4_11111111-1111-1111-1111-1111111111a3.sst";
    create_data_file(shared_segment);
    create_data_file(shared_delvec);
    create_data_file(shared_sstable);

    auto t710_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 710,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t711_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 711,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t710_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 710,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000f159e4_11111111-1111-1111-1111-1111111111a1.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 2,
                        "value": {
                            "name": "0000000000f159e4_11111111-1111-1111-1111-1111111111a2.delvec",
                            "size": 32,
                            "shared": true
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000f159e4_11111111-1111-1111-1111-1111111111a3.sst",
                        "shared": true
                    }
                ]
            }
        }
        )DEL");

    auto t711_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 711,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000f159e4_11111111-1111-1111-1111-1111111111a1.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 2,
                        "value": {
                            "name": "0000000000f159e4_11111111-1111-1111-1111-1111111111a2.delvec",
                            "size": 32,
                            "shared": true
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000f159e4_11111111-1111-1111-1111-1111111111a3.sst",
                        "shared": true
                    }
                ]
            }
        }
        )DEL");

    std::map<int64_t, TabletMetadataPB> tablet_metas_v1;
    tablet_metas_v1[710] = *t710_v1;
    tablet_metas_v1[711] = *t711_v1;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v1));

    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[710] = *t710_v2;
    tablet_metas_v2[711] = *t711_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    {
        // delete tablet 710 only, shared files should be kept.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(710);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist(shared_segment));
        EXPECT_TRUE(file_exist(shared_delvec));
        EXPECT_TRUE(file_exist(shared_sstable));
    }

    {
        // delete both tablets, shared files can be deleted.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(710);
        request.add_tablet_ids(711);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_FALSE(file_exist(shared_segment));
        EXPECT_FALSE(file_exist(shared_delvec));
        EXPECT_FALSE(file_exist(shared_sstable));
    }
}

// Deciding whether a bundle file goes with the deleted tablets reads its footer, which may come from a
// read that mixed locally cached blocks of two writes while the object itself is intact. The drop hook
// stands in for the cache drop: restoring the intact bundle proves the footer was read again, and
// leaving the damage in place proves nothing is deleted on a bundle that stays bad.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_rereads_corrupted_bundle) {
    ConfigResetGuard<bool> checksum_guard(&config::lake_enable_protobuf_file_checksum, true);
    ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, true);

    const std::string segment = "0000000000f259e4_22222222-2222-2222-2222-2222222222a1.dat";
    create_data_file(segment);
    auto t720_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 720,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000f259e4_22222222-2222-2222-2222-2222222222a1.dat"
                        }
                    ]
                }
            ]
        }
        )DEL");
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[720] = *t720_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    auto fs = FileSystem::Default();
    auto bundle_path = _tablet_mgr->bundle_tablet_metadata_location(720, 2);
    auto overwrite = [&](const std::string& content) {
        ASSERT_OK(fs->delete_file(bundle_path));
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(bundle_path));
        ASSERT_OK(wf->append(content));
        ASSERT_OK(wf->close());
    };
    ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(bundle_path));
    ASSIGN_OR_ABORT(auto intact_content, rf->read_all());
    // The footer ends with [crc32][size]; flipping a byte of the stored crc fails the footer check.
    std::string mixed_content = intact_content;
    mixed_content[mixed_content.size() - sizeof(uint64_t) - sizeof(uint32_t)] ^= 0xFF;

    bool restore_on_drop = true;
    int cache_drops = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_tablet_meta_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler", [&](void* arg) {
        ++cache_drops;
        if (restore_on_drop) {
            overwrite(intact_content);
        }
        *(Status*)arg = Status::OK();
    });
    auto delete_tablet_720 = [&]() {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(720);
        delete_tablets(_tablet_mgr.get(), request, &response);
        EXPECT_TRUE(response.has_status());
        return response.status().status_code();
    };

    {
        // With lake_clear_corrupted_cache_meta off there is no cache drop and therefore no second read.
        config::lake_clear_corrupted_cache_meta = false;
        overwrite(mixed_content);
        EXPECT_NE(0, delete_tablet_720());
        EXPECT_EQ(0, cache_drops);
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(segment));
    }
    {
        // The damage is still there after the drop, so the second read fails and nothing is deleted.
        config::lake_clear_corrupted_cache_meta = true;
        restore_on_drop = false;
        cache_drops = 0;
        EXPECT_NE(0, delete_tablet_720());
        EXPECT_EQ(1, cache_drops);
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(segment));
    }
    {
        // The damage is gone after the drop, so the second read succeeds and the tablet's files go.
        restore_on_drop = true;
        cache_drops = 0;
        EXPECT_EQ(0, delete_tablet_720());
        EXPECT_EQ(1, cache_drops);
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_FALSE(file_exist(segment));
    }
}

// A split-shared segment's .vi is named by the recorded owner, so it is the SAME file for every
// sibling tablet. It must follow the shared segment's deletion policy: kept while any sibling still
// references the segment, deleted only once none do. Owner (710) differs from the sibling (711) to
// prove the .vi name is owner-based, not per-vacuuming-tablet.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_shared_vector_index_files) {
    const std::string shared_segment = "0000000000f159e5_22222222-2222-2222-2222-2222222222b1.dat";
    // gen_vector_index_filename(shared_segment, owner=710, index=100)
    const std::string shared_vi = "0000000000f159e5_22222222-2222-2222-2222-2222222222b1_710_100.vi";
    // Decoy named by the sibling tablet id (711): must never be touched (proves owner-based naming).
    const std::string decoy_vi = "0000000000f159e5_22222222-2222-2222-2222-2222222222b1_711_100.vi";
    create_data_file(shared_segment);
    create_data_file(shared_vi);
    create_data_file(decoy_vi);

    auto t710_v1 = json_to_pb<TabletMetadataPB>(R"DEL({"id": 710, "version": 1, "rowsets": []})DEL");
    auto t711_v1 = json_to_pb<TabletMetadataPB>(R"DEL({"id": 711, "version": 1, "rowsets": []})DEL");

    // Both tablets reference the shared segment, which records owner 710 (carried verbatim by the
    // split cross-publish CopyFrom), so both resolve the .vi to ..._710_100.vi.
    auto t710_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 710,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000f159e5_22222222-2222-2222-2222-2222222222b1.dat",
                            "shared": true,
                            "vector_index_ids": [100],
                            "segment_vector_index_uid": 710
                        }
                    ]
                }
            ]
        }
        )DEL");
    auto t711_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 711,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000f159e5_22222222-2222-2222-2222-2222222222b1.dat",
                            "shared": true,
                            "vector_index_ids": [100],
                            "segment_vector_index_uid": 710
                        }
                    ]
                }
            ]
        }
        )DEL");

    std::map<int64_t, TabletMetadataPB> tablet_metas_v1{{710, *t710_v1}, {711, *t711_v1}};
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v1));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2{{710, *t710_v2}, {711, *t711_v2}};
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    {
        // Delete tablet 710 only: 711 still references the shared segment, so its owner-named .vi
        // must be kept.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(710);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist(shared_segment));
        EXPECT_TRUE(file_exist(shared_vi));
        EXPECT_TRUE(file_exist(decoy_vi));
    }

    {
        // Delete both: nothing references the shared segment now, so its .vi is deleted too.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(710);
        request.add_tablet_ids(711);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_FALSE(file_exist(shared_segment));
        EXPECT_FALSE(file_exist(shared_vi));
        // The decoy (sibling-id name) was never referenced by metadata, so vacuum leaves it to the
        // orphan-file sweep, not this path — it must remain untouched here.
        EXPECT_TRUE(file_exist(decoy_vi));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_shared_metadata_files_with_dcg) {
    const std::string shared_dcg_file = "0000000000f359e4_33333333-3333-3333-3333-3333333333c1.dat";
    const std::string private_dcg_file_720 = "0000000000f359e4_33333333-3333-3333-3333-3333333333c2.dat";
    const std::string private_dcg_file_721 = "0000000000f359e4_33333333-3333-3333-3333-3333333333c3.dat";
    create_data_file(shared_dcg_file);
    create_data_file(private_dcg_file_720);
    create_data_file(private_dcg_file_721);

    auto t720_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 720,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t721_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 721,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t720_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 720,
        "version": 2,
        "rowsets": [],
        "dcg_meta": {
            "dcgs": [
                {
                    "key": 1,
                    "value": {
                        "column_files": [
                            "0000000000f359e4_33333333-3333-3333-3333-3333333333c1.dat",
                            "0000000000f359e4_33333333-3333-3333-3333-3333333333c2.dat"
                        ],
                        "versions": [
                            2,
                            2
                        ],
                        "shared_files": [
                            true,
                            false
                        ]
                    }
                }
            ]
        }
        }
        )DEL");

    auto t721_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 721,
        "version": 2,
        "rowsets": [],
        "dcg_meta": {
            "dcgs": [
                {
                    "key": 1,
                    "value": {
                        "column_files": [
                            "0000000000f359e4_33333333-3333-3333-3333-3333333333c1.dat",
                            "0000000000f359e4_33333333-3333-3333-3333-3333333333c3.dat"
                        ],
                        "versions": [
                            2,
                            2
                        ],
                        "shared_files": [
                            true,
                            false
                        ]
                    }
                }
            ]
        }
        }
        )DEL");

    std::map<int64_t, TabletMetadataPB> tablet_metas_v1;
    tablet_metas_v1[720] = *t720_v1;
    tablet_metas_v1[721] = *t721_v1;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v1));

    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[720] = *t720_v2;
    tablet_metas_v2[721] = *t721_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    {
        // delete tablet 720 only, keep shared dcg file because tablet 721 is still alive.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(720);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist(shared_dcg_file));
        EXPECT_FALSE(file_exist(private_dcg_file_720));
        EXPECT_TRUE(file_exist(private_dcg_file_721));
    }

    {
        // delete both tablets, shared dcg file can be deleted.
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(720);
        request.add_tablet_ids(721);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_FALSE(file_exist(shared_dcg_file));
        EXPECT_FALSE(file_exist(private_dcg_file_720));
        EXPECT_FALSE(file_exist(private_dcg_file_721));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_file_failed) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 500,
        "version": 2,
        "orphan_files": [
            {
                "name": "00000000000359e3_3ea06130-ccac-4110-9de8-4813512c60d4.delvec",
                "size": 128
            },
            {
                "name": "00000000000359e3_9ae981b3-7d4b-49e9-9723-d7f752686154.delvec",
                "size": 128
            }
        ]
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 500,
        "version": 3,
        "prev_garbage_version": 2
        }
        )DEL")));

    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [](void* arg) {
        auto st = (Status*)arg;
        EXPECT_TRUE(st->ok()) << *st;
        st->update(Status::IOError("injected error"));
    });

    SyncPoint::GetInstance()->EnableProcessing();

    VacuumRequest request;
    VacuumResponse response;
    request.set_delete_txn_log(true);
    request.add_tablet_ids(500);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(::time(nullptr) + 3600);
    request.set_min_active_txn_id(12345);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "injected error")) << response.status().error_msgs(0);
    ASSERT_NE(0, response.status().status_code());
    EXPECT_EQ(0, response.vacuumed_files());
    EXPECT_EQ(0, response.vacuumed_file_size());

    EXPECT_TRUE(file_exist(tablet_metadata_filename(500, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(500, 3)));

    SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
    SyncPoint::GetInstance()->DisableProcessing();
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_dont_delete_txn_log) {
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 1900,
            "txn_id": 2000
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 1900,
            "txn_id": 3000
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 1900,
            "txn_id": 4000
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 2000,
            "txn_id": 3000
        }
        )DEL")));

    // txn slog
    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 1900,
            "txn_id": 2000
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 1900,
            "txn_id": 3000
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 1900,
            "txn_id": 4000
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_slog(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 2000,
            "txn_id": 3000
        }
        )DEL")));

    // delete_txn_log = false
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        request.add_tablet_ids(1900);
        request.set_grace_timestamp(time(nullptr) - 3600);
        request.set_min_active_txn_id(4000);
        request.set_min_retain_version(1000);

        vacuum(_tablet_mgr.get(), request, &response);
        EXPECT_EQ(0, response.status().status_code());
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(1900, 2000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(1900, 3000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(1900, 4000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_slog_location(1900, 2000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_slog_location(1900, 3000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_slog_location(1900, 4000)));
    }
    // delete_txn_log = true
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(1900);
        request.set_grace_timestamp(time(nullptr) - 3600);
        request.set_min_active_txn_id(4000);
        request.set_min_retain_version(1000);

        vacuum(_tablet_mgr.get(), request, &response);
        EXPECT_EQ(0, response.status().status_code());
        EXPECT_EQ(6, response.vacuumed_files());
        EXPECT_GT(response.vacuumed_file_size(), 0);
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(1900, 2000)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(1900, 3000)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(2000, 3000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(1900, 4000)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_slog_location(1900, 2000)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_slog_location(1900, 3000)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_slog_location(2000, 3000)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_slog_location(1900, 4000)));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_commit_time) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 5000,
        "version": 1,
        "commit_time": 1696998530,
        "prev_garbage_version": 0
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 5000,
        "version": 2,
        "commit_time": 1696998535,
        "prev_garbage_version": 0
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 5000,
        "version": 3,
        "commit_time": 1696998540,
        "prev_garbage_version": 2
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 5000,
        "version": 4,
        "commit_time": 1696998545,
        "prev_garbage_version": 3
        }
        )DEL")));

    int invoked = 0;
    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_file_modified_time",
                                          [&](void* arg) { invoked++; });

    SyncPoint::GetInstance()->EnableProcessing();

    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(5000);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998542); // <----- greater than the commit time of version 3
        request.set_min_active_txn_id(10);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code());
        EXPECT_EQ(2, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5000, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5000, 4)));
        EXPECT_EQ(0, invoked);
    }
    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(5000);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998545); // <----- equals to the commit time of version 4
        request.set_min_active_txn_id(10);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code());
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5000, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5000, 4)));
        EXPECT_EQ(0, invoked);
    }
    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(5000);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998550); // <----- greater than the commit time of version 4
        request.set_min_active_txn_id(10);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code());
        EXPECT_EQ(1, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5000, 4)));
        EXPECT_EQ(0, invoked);
    }
    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(5000);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998550); // <----- greater than the commit time of version 4
        request.set_min_active_txn_id(10);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code());
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5000, 4)));
        EXPECT_EQ(0, invoked);
    }
    SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_file_modified_time");
    SyncPoint::GetInstance()->DisableProcessing();
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_thread_pool_full) {
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
          {
              "tablet_id": 1900,
              "txn_id": 14000
          }
          )DEL")));

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
          {
              "tablet_id": 2000,
              "txn_id": 13000
          }
          )DEL")));

    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [&](void* arg) { *(int64_t*)arg = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(1900);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998550);
        request.set_min_active_txn_id(20000);
        request.set_delete_txn_log(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(TStatusCode::SERVICE_UNAVAILABLE, response.status().status_code());

        EXPECT_TRUE(file_exist(txn_log_filename(1900, 14000)));
        EXPECT_TRUE(file_exist(txn_log_filename(2000, 13000)));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_datafile_gc) {
    WritableFileOptions options;
    options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto f, fs::new_writable_file(options, join_path(kTestDir, "test_datafile_gc.txt")));
    ASSERT_OK(f->append("111"));
    ASSERT_OK(f->close());

    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({"00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                                  "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat",
                                                  "0000000000011111_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst",
                                                  "0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"}));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 600,
        "version": 1,
        "rowsets": []
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ],
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"
                    }
                ]
            }
        }
        )DEL")));

    ASSERT_OK(datafile_gc(kTestDir, join_path(kTestDir, "audit.log"), 0, false));
    EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_TRUE(file_exist("0000000000011111_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));
    EXPECT_TRUE(file_exist("0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));

    ASSERT_OK(datafile_gc(kTestDir, "", 0, true));
    EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_FALSE(file_exist("0000000000011111_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));
    EXPECT_TRUE(file_exist("0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));
}

// Regression guard for path_datafile_gc: both load_spill/ (legacy) and
// load_spill_txns/ (active flat layout) must be skipped, otherwise datafile_gc
// would mistake live spill files for orphans and delete them. Reclamation of
// these subtrees is the exclusive responsibility of vacuum_load_spill.
TEST_P(LakeVacuumTest, test_datafile_gc_skips_load_spill_dirs) {
    // Plant a file under each spill subtree. Names are deliberately unrecognized
    // by the lake data-file naming convention so that, were the skip logic to
    // regress, datafile_gc would happily classify them as orphans.
    auto legacy_file = join_path(kTestDir, "load_spill/some_load_uuid/data.bin");
    auto flat_file = join_path(kTestDir, "load_spill_txns/100_aaaa_bbbb_0");
    {
        auto dir = legacy_file.substr(0, legacy_file.find_last_of('/'));
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir));
        ASSIGN_OR_ABORT(auto f, FileSystem::Default()->new_writable_file(legacy_file));
        ASSERT_OK(f->close());
    }
    {
        auto dir = flat_file.substr(0, flat_file.find_last_of('/'));
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir));
        ASSIGN_OR_ABORT(auto f, FileSystem::Default()->new_writable_file(flat_file));
        ASSERT_OK(f->close());
    }

    // Run datafile_gc with do_delete=true and a 0-second expiry so anything
    // not skipped becomes a deletion candidate.
    ASSERT_OK(datafile_gc(kTestDir, /*audit_file_path=*/"", /*expired_seconds=*/0, /*do_delete=*/true));

    auto legacy_st = FileSystem::Default()->path_exists(legacy_file);
    auto flat_st = FileSystem::Default()->path_exists(flat_file);
    ASSERT_TRUE(legacy_st.ok()) << "datafile_gc must not touch legacy load_spill/, got: " << legacy_st;
    ASSERT_TRUE(flat_st.ok()) << "datafile_gc must not touch flat load_spill_txns/, got: " << flat_st;
}

TEST_P(LakeVacuumTest, test_datafile_gc_with_bundle_metadata) {
    WritableFileOptions options;
    options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto f, fs::new_writable_file(options, join_path(kTestDir, "test_datafile_gc.txt")));
    ASSERT_OK(f->append("111"));
    ASSERT_OK(f->close());

    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({"00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                                  "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat",
                                                  "0000000000011111_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst",
                                                  "0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"}));

    TabletSchemaPB schema_pb1;
    {
        schema_pb1.set_id(0);
        schema_pb1.set_num_short_key_columns(1);
        schema_pb1.set_keys_type(DUP_KEYS);
    }

    auto t600_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ],
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"
                    }
                ]
            }
        }
        )DEL");
    auto t601_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ]
        }
        )DEL");

    t600_v2->mutable_schema()->CopyFrom(schema_pb1);
    t601_v2->mutable_schema()->CopyFrom(schema_pb1);

    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[600] = *t600_v2;
    tablet_metas_v2[601] = *t601_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    ASSERT_OK(datafile_gc(kTestDir, join_path(kTestDir, "audit.log"), 0, false));
    EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_TRUE(file_exist("0000000000011111_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));
    EXPECT_TRUE(file_exist("0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));

    ASSERT_OK(datafile_gc(kTestDir, "", 0, true));
    EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
    EXPECT_FALSE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
    EXPECT_FALSE(file_exist("0000000000011111_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));
    EXPECT_TRUE(file_exist("0000000000022222_a542395a-bff5-48a7-a3a7-2ed05691b58c.sst"));
}

TEST_P(LakeVacuumTest, test_vacuum_combined_txn_log) {
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
               {
                  "tablet_id": 10,
                  "txn_id": 1000,
                  "partition_id": 11
               }
            ]
        }
        )DEL")));
    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(10);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998550);
        request.set_min_active_txn_id(1000);
        request.set_delete_txn_log(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        EXPECT_TRUE(file_exist(combined_txn_log_filename(1000)));
    }
    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(10);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1696998550);
        request.set_min_active_txn_id(1001);
        request.set_delete_txn_log(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        EXPECT_FALSE(file_exist(combined_txn_log_filename(1000)));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_drop_tablet_cache) {
    constexpr int64_t kTabletId = 700;

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 700,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 300,
                    "segment_metas": [
                        {
                            "filename": "700_seg_c.dat",
                            "size": 300
                        },
                        {
                            "filename": "700_seg_d.dat"
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 2,
                        "value": {
                            "name": "700_delvec.delvec",
                            "size": 23
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "700_sst.sst",
                        "filesize": 333
                    }
                ]
            },
            "dcg_meta": {
                "dcgs": [
                    {
                        "key": 0,
                        "value": {
                            "column_files": [
                                "700_col_a.cols",
                                "700_col_b.cols"
                            ],
                            "column_file_sizes": [44, 0]
                        }
                    }
                ]
            },
            "prev_garbage_version": 0
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 700,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 300,
                    "segment_metas": [
                        {
                            "filename": "700_seg_a.dat",
                            "size": 100,
                            "bundle_file_offset": 0
                        },
                        {
                            "filename": "700_seg_b.dat",
                            "size": 200,
                            "bundle_file_offset": 1000
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2
        }
        )DEL")));

    std::vector<std::string> dropped;
    SyncPoint::GetInstance()->SetCallBack("drop_tablet_cache:drop_local_cache", [&](void* arg) {
        auto* path = reinterpret_cast<const std::string*>(arg);
        dropped.emplace_back(::starrocks::path_util::base_name(*path));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&] {
        SyncPoint::GetInstance()->ClearCallBack("drop_tablet_cache:drop_local_cache");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    drop_tablet_cache(_tablet_mgr.get(), kTabletId, 3);

    // 700_seg_d.dat has no recorded size, and the size 0 of 700_col_b.cols means unknown: neither is dropped, because
    // the file system would look their sizes up.
    std::vector<std::string> expected{
            "700_seg_a.dat", "700_seg_b.dat", "700_seg_c.dat", "700_delvec.delvec", "700_sst.sst", "700_col_a.cols",
    };

    std::sort(dropped.begin(), dropped.end());
    std::sort(expected.begin(), expected.end());
    ASSERT_EQ(expected, dropped);
}

// The walk follows prev_garbage_version through at most kDropTabletCacheMaxWalkVersions versions and reads nothing
// from storage; the files referenced only by older versions are left to the cache's own eviction.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_drop_tablet_cache_walks_at_most_max_versions) {
    constexpr int64_t kTabletId = 710;
    constexpr int64_t kLatestVersion = kDropTabletCacheMaxWalkVersions + 10;
    // put_tablet_metadata() also puts each version into the metadata cache.
    for (int64_t version = 2; version <= kLatestVersion; version++) {
        auto metadata = std::make_shared<TabletMetadataPB>();
        metadata->set_id(kTabletId);
        metadata->set_version(version);
        metadata->set_prev_garbage_version(version - 1);
        auto* segment = metadata->add_rowsets()->add_segment_metas();
        segment->set_filename(fmt::format("710_{}.dat", version));
        segment->set_size(100);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    }

    std::vector<std::string> dropped;
    int metadata_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("drop_tablet_cache:drop_local_cache", [&](void* arg) {
        dropped.emplace_back(::starrocks::path_util::base_name(*reinterpret_cast<const std::string*>(arg)));
    });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path",
                                          [&](void* arg) { metadata_reads++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&] {
        SyncPoint::GetInstance()->ClearCallBack("drop_tablet_cache:drop_local_cache");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    drop_tablet_cache(_tablet_mgr.get(), kTabletId, kLatestVersion);

    // The file of each of the newest kDropTabletCacheMaxWalkVersions versions.
    std::vector<std::string> expected;
    for (int64_t version = kLatestVersion; version > kLatestVersion - kDropTabletCacheMaxWalkVersions; version--) {
        expected.emplace_back(fmt::format("710_{}.dat", version));
    }
    std::sort(dropped.begin(), dropped.end());
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(expected, dropped);
    EXPECT_EQ(0, metadata_reads);
}

// Only the metadata already in the metadata cache is used: the walk stops at the first version that is not in the
// cache, and nothing is read from storage, also for a file-bundled partition, whose metadata is in one object.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_drop_tablet_cache_stops_at_version_not_in_metacache) {
    constexpr int64_t kTabletId = 720;
    constexpr int64_t kLatestVersion = 5;
    for (int64_t version = 2; version <= kLatestVersion; version++) {
        auto metadata = std::make_shared<TabletMetadataPB>();
        metadata->set_id(kTabletId);
        metadata->set_version(version);
        metadata->set_prev_garbage_version(version - 1);
        auto* segment = metadata->add_rowsets()->add_segment_metas();
        segment->set_filename(fmt::format("720_{}.dat", version));
        segment->set_size(100);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    }
    // Version 3 has left the cache, so the walk ends there and versions 3 and 2 are not dropped.
    _tablet_mgr->metacache()->erase(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(kTabletId, 3)));

    // put_bundle_tablet_metadata() does not put the metadata into the cache, so nothing of this partition is dropped.
    const std::vector<int64_t> bundled_tablet_ids{721, 722};
    std::map<int64_t, TabletMetadataPB> tablet_metas;
    for (auto tablet_id : bundled_tablet_ids) {
        auto& metadata = tablet_metas[tablet_id];
        metadata.set_id(tablet_id);
        metadata.set_version(2);
        auto* segment = metadata.add_rowsets()->add_segment_metas();
        segment->set_filename(fmt::format("{}_2.dat", tablet_id));
        segment->set_size(100);
    }
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas));

    std::vector<std::string> dropped;
    int metadata_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("drop_tablet_cache:drop_local_cache", [&](void* arg) {
        dropped.emplace_back(::starrocks::path_util::base_name(*reinterpret_cast<const std::string*>(arg)));
    });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void*) { metadata_reads++; });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::get_single_tablet_metadata",
                                          [&](void*) { metadata_reads++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&] {
        SyncPoint::GetInstance()->ClearCallBack("drop_tablet_cache:drop_local_cache");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::get_single_tablet_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    drop_tablet_cache(_tablet_mgr.get(), kTabletId, kLatestVersion);
    for (auto tablet_id : bundled_tablet_ids) {
        drop_tablet_cache(_tablet_mgr.get(), tablet_id, 2);
    }

    std::sort(dropped.begin(), dropped.end());
    EXPECT_EQ((std::vector<std::string>{"720_4.dat", "720_5.dat"}), dropped);
    EXPECT_EQ(0, metadata_reads);
}

TEST_P(LakeVacuumTest, test_vacuumed_version) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 10001,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 0,
            "commit_time": 1687331159
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 10001,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1687331160
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 10001,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 3,
            "commit_time": 1687331161
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 10002,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000059e5_5b3c5f4b-2675-4b7a-b5e0-4006cc285815.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 3,
            "commit_time": 1687331162
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(10001);
        request.add_tablet_ids(10002);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1687331158);
        request.set_min_active_txn_id(12344);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(1, response.vacuumed_version());
    }

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(10001);
        request.add_tablet_ids(10002);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1687331161);
        request.set_min_active_txn_id(12344);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(3, response.vacuumed_version());
    }

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(10001);
        request.add_tablet_ids(10002);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1687331162);
        request.set_min_active_txn_id(12344);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(3, response.vacuumed_version());
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_version_control) {
    create_data_file("00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60da.delvec");
    create_data_file("00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e11.dat");
    create_data_file("00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b582.dat");
    create_data_file("0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686155.sst");
    create_data_file("00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b583.dat");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 666,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 666,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 200,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e11.dat",
                            "size": 100
                        },
                        {
                            "filename": "00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b582.dat",
                            "size": 100
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 2,
                        "value": {
                            "name": "00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60da.delvec",
                            "size": 23
                        }
                    }
                ],
                "delvecs": [
                    {
                        "key": 10,
                        "value": {
                            "version": 4,
                            "offset": 0,
                            "size": 23
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686155.sst"
                    }
                ]
            },
            "prev_garbage_version": 0,
            "commit_time": 2
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 666,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b583.dat",
                            "size": 100
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 200,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e11.dat",
                            "size": 100
                        },
                        {
                            "filename": "00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b582.dat",
                            "size": 100
                        }
                    ]
                }
            ],
            "orphan_files": [
                {
                    "name": "00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60da.delvec",
                    "size": 23
                },
                {
                    "name": "0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686155.sst",
                    "size": 24
                }
            ],
            "prev_garbage_version": 0,
            "commit_time": 3
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        request.add_tablet_ids(666);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 60);
        request.set_min_active_txn_id(12345);
        request.add_retain_versions(2);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(1, response.vacuumed_files());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(666, 1)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(666, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(666, 3)));

        EXPECT_TRUE(file_exist("00000000000159e3_3ea06130-ccac-4110-9de8-4813512c60da.delvec"));
        EXPECT_TRUE(file_exist("00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e11.dat"));
        EXPECT_TRUE(file_exist("00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b582.dat"));
        EXPECT_TRUE(file_exist("0000000000011111_9ae981b3-7d4b-49e9-9723-d7f752686155.sst"));
        EXPECT_TRUE(file_exist("00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b583.dat"));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_bundle_snapshot_references) {
    const std::string prefix = "0000000000000100_00000000-0000-0000-0000-000000000001";
    const std::string segment = prefix + ".dat";
    const std::string vi = prefix + "_701_100.vi";
    const std::string del = prefix + ".del";
    const std::string delvec = prefix + ".delvec";
    const std::string dcg = prefix + "_dcg.dat";
    const std::string idg = prefix + ".idx";
    const std::string sst = prefix + ".sst";
    const std::vector<std::string> snapshot_files{segment, vi, del, delvec, dcg, idg, sst};
    const std::string garbage = "0000000000000101_00000000-0000-0000-0000-000000000002.dat";

    for (bool incremental : {false, true}) {
        for (bool retain_snapshot : {false, true}) {
            SCOPED_TRACE(testing::Message() << "incremental=" << incremental << " snapshot=" << retain_snapshot);
            clear_and_init_test_dir();
            _tablet_mgr->prune_metacache();
            for (const auto& file : snapshot_files) {
                create_data_file(file);
            }
            create_data_file(garbage);

            for (int64_t version = 2; version <= 6; ++version) {
                std::map<int64_t, TabletMetadataPB> metas;
                for (int64_t tablet_id : {700, 701}) {
                    auto& meta = metas[tablet_id];
                    meta.set_id(tablet_id);
                    meta.set_version(version);
                    meta.set_commit_time(1000);
                    meta.set_prev_garbage_version(version == 2 ? 0 : version - 1);
                    meta.mutable_schema()->set_id(1);
                    meta.mutable_schema()->set_keys_type(DUP_KEYS);
                }
                // Tablet 700 stops using its pieces before the snapshot at v4. Tablet 701
                // still references the same physical files at v4 and removes its pieces at v5.
                if (version == 3 || version == 5) {
                    auto& meta = metas[version == 3 ? 700 : 701];
                    auto* rowset = meta.add_compaction_inputs();
                    rowset->set_version(2);
                    rowset->set_data_size(64);
                    auto* seg = rowset->add_segment_metas();
                    seg->set_filename(segment);
                    seg->set_bundle_file_offset(version == 3 ? 0 : 4096);
                    seg->set_segment_vector_index_uid(701);
                    seg->add_vector_index_ids(100);
                    for (const auto& file : {del, delvec, dcg, idg, sst}) {
                        auto* orphan = meta.add_orphan_files();
                        orphan->set_name(file);
                        orphan->set_version(2);
                        orphan->set_shared(true);
                        orphan->set_size(8);
                    }
                }
                if (version == 3) {
                    auto* orphan = metas[700].add_orphan_files();
                    orphan->set_name(garbage);
                    orphan->set_shared(true);
                    orphan->set_version(2);
                    orphan->set_size(7);
                }
                if (version == 4) {
                    auto& meta = metas[701];
                    auto* rowset = meta.add_rowsets();
                    rowset->set_version(2);
                    auto* seg = rowset->add_segment_metas();
                    seg->set_filename(segment);
                    seg->set_segment_vector_index_uid(701);
                    seg->add_vector_index_ids(100);
                    // A retained reference can predate the flags marking a file shared.
                    rowset->add_del_files()->set_name(del);
                    (*meta.mutable_delvec_meta()->mutable_version_to_file())[2].set_name(delvec);
                    (*meta.mutable_dcg_meta()->mutable_dcgs())[0].add_column_files(dcg);
                    (*meta.mutable_idg_meta()->mutable_idgs())[0].add_entries()->set_index_file(idg);
                    meta.mutable_sstable_meta()->add_sstables()->set_filename(sst);
                }
                ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(metas));
            }

            VacuumRequest request;
            request.set_min_retain_version(6);
            request.set_grace_timestamp(4000000000);
            request.set_min_active_txn_id(1000000);
            request.set_delete_txn_log(false);
            request.set_enable_file_bundling(true);
            request.set_enable_shared_file_cleanup(true);
            for (int64_t tablet_id : {700, 701}) {
                auto* info = request.add_tablet_infos();
                info->set_tablet_id(tablet_id);
                info->set_min_version(2);
            }
            if (retain_snapshot) {
                auto* snapshot = request.add_retain_snapshots();
                snapshot->set_version(4);
                snapshot->add_tablet_ids(700);
                snapshot->add_tablet_ids(701);
            }
            if (incremental) {
                request.set_max_versions_per_round(100);
                // First discard the newer garbage metadata, then reclaim the older band.
                // The snapshot must protect the bundle even after the v5 garbage is gone.
                auto* state = request.mutable_vacuum_state();
                state->set_to_delete_low(5);
                state->set_to_delete_high(6);
                state->set_pass_start_version(6);
                VacuumResponse response;
                vacuum(_tablet_mgr.get(), request, &response);
                ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
                EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 5)));
                state->set_to_delete_low(2);
                state->set_to_delete_high(5);
            }
            VacuumResponse response;
            vacuum(_tablet_mgr.get(), request, &response);
            ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            for (const auto& file : snapshot_files) {
                EXPECT_EQ(retain_snapshot, file_exist(file)) << file;
            }
            EXPECT_FALSE(file_exist(garbage));
            EXPECT_EQ(retain_snapshot, file_exist(tablet_metadata_filename(0, 4)));
            EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 6)));
        }
    }
}

// The snapshot belongs to an older generation, absent from the current vacuum tablet set.
TEST_P(LakeVacuumTest, test_vacuum_snapshot_tablets_and_failure_before_deletion) {
    const std::string shared = "0000000000000100_00000000-0000-0000-0000-000000000001.dat";
    const std::string ordinary = "0000000000000101_00000000-0000-0000-0000-000000000002.dat";
    class AliasedLocationProvider : public FixedLocationProvider {
    public:
        explicit AliasedLocationProvider(std::string root) : FixedLocationProvider(std::move(root)) {}
        std::string root_location(int64_t tablet_id) const override {
            // Different URI spellings can address the same partition, as with StarOS tablet aliases.
            return FixedLocationProvider::root_location(tablet_id) + (tablet_id == 600 ? "/." : "");
        }
    };
    auto location_provider = std::make_shared<AliasedLocationProvider>(kTestDir);
    TabletManager snapshot_tablet_mgr(location_provider, _primary_key_mgr.get(), 1024 * 1024, 1024 * 1024);
    for (bool incremental : {false, true}) {
        // Success, missing snapshot, I/O failure, deadline expires during the snapshot read.
        for (int failure = 0; failure < 4; ++failure) {
            SCOPED_TRACE(testing::Message() << "incremental=" << incremental << " failure=" << failure);
            clear_and_init_test_dir();
            _tablet_mgr->prune_metacache();
            snapshot_tablet_mgr.prune_metacache();
            create_data_file(shared);
            create_data_file(ordinary);
            auto snapshot = std::make_shared<TabletMetadataPB>();
            snapshot->set_id(600);
            snapshot->set_version(4);
            // The old reference predates the shared flag.
            snapshot->add_rowsets()->add_segment_metas()->set_filename(shared);
            if (failure != 1) {
                ASSERT_OK(_tablet_mgr->put_tablet_metadata(snapshot));
            }
            for (int64_t tablet_id : {700, 701}) {
                for (int64_t version : {3, 6}) {
                    // The reshard child 701 has no version before 6.
                    if (tablet_id == 701 && version == 3) continue;
                    auto meta = std::make_shared<TabletMetadataPB>();
                    meta->set_id(tablet_id);
                    meta->set_version(version);
                    meta->set_commit_time(1000);
                    if (tablet_id == 700 && version == 6) meta->set_prev_garbage_version(3);
                    if (tablet_id == 700 && version == 3) {
                        auto* garbage = meta->add_orphan_files();
                        garbage->set_name(shared);
                        garbage->set_shared(true);
                        garbage->set_version(2);
                        garbage = meta->add_orphan_files();
                        garbage->set_name(ordinary);
                        garbage->set_version(2);
                    }
                    ASSERT_OK(_tablet_mgr->put_tablet_metadata(meta));
                }
            }
            bool snapshot_read = false;
            SyncPoint::GetInstance()->SetCallBack("vacuum:read_snapshot_metadata", [&](void* arg) {
                snapshot_read = true;
                if (failure == 2) {
                    *static_cast<StatusOr<TabletMetadataPtr>*>(arg) = Status::IOError("snapshot unavailable");
                }
            });
            SyncPoint::GetInstance()->SetCallBack("vacuum:check_deadline", [&](void* arg) {
                *static_cast<int64_t*>(arg) = (failure == 3 && snapshot_read) ? 2000000 : 1;
            });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp cleanup([] {
                SyncPoint::GetInstance()->DisableProcessing();
                SyncPoint::GetInstance()->ClearAllCallBacks();
            });
            VacuumRequest request;
            request.set_min_retain_version(6);
            request.set_grace_timestamp(4000000000);
            request.set_delete_txn_log(false);
            request.set_enable_shared_file_cleanup(true);
            for (int64_t tablet_id : {700, 701}) {
                request.add_tablet_infos()->set_tablet_id(tablet_id);
            }
            auto* retained = request.add_retain_snapshots();
            retained->set_version(4);
            retained->add_tablet_ids(600);
            // Deduplication is harmless even when FE sends repeated references.
            retained->add_tablet_ids(600);
            // A committed-but-not-visible version has no mandatory metadata read.
            request.add_retain_snapshots()->set_version(7);
            if (incremental) {
                request.set_max_versions_per_round(100);
                auto* state = request.mutable_vacuum_state();
                state->set_to_delete_low(2);
                state->set_to_delete_high(6);
                state->set_pass_start_version(6);
            }
            VacuumResponse response;
            vacuum(&snapshot_tablet_mgr, request, &response, 1000000);
            ASSERT_TRUE(snapshot_read);
            EXPECT_EQ(failure == 0, response.status().status_code() == 0);
            EXPECT_TRUE(file_exist(shared));
            EXPECT_EQ(failure != 0, file_exist(ordinary));
            EXPECT_EQ(failure != 0, file_exist(tablet_metadata_filename(700, 3)));
        }
    }
}

TEST_P(LakeVacuumTest, test_vacuum_retained_initial_metadata_and_ordinary_file) {
    const std::string file = "0000000000000100_00000000-0000-0000-0000-000000000001.dat";
    for (bool incremental : {false, true}) {
        clear_and_init_test_dir();
        _tablet_mgr->prune_metacache();
        create_data_file(file);
        auto initial = std::make_shared<TabletMetadataPB>();
        initial->set_id(700);
        initial->set_version(1);
        initial->add_rowsets()->add_segment_metas()->set_filename(file);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(initial));
        for (int64_t version : {2, 3}) {
            std::map<int64_t, TabletMetadataPB> metas;
            auto& meta = metas[700];
            meta.set_id(700);
            meta.set_version(version);
            meta.set_commit_time(1000);
            meta.set_prev_garbage_version(version == 3 ? 2 : 0);
            meta.mutable_schema()->set_id(1);
            meta.mutable_schema()->set_keys_type(DUP_KEYS);
            if (version == 2) {
                auto* orphan = meta.add_orphan_files();
                orphan->set_name(file);
                orphan->set_version(1);
            }
            ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(metas));
        }
        VacuumRequest request;
        request.add_tablet_infos()->set_tablet_id(700);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(4000000000);
        request.set_delete_txn_log(false);
        request.set_enable_file_bundling(true);
        auto* snapshot = request.add_retain_snapshots();
        snapshot->set_version(1);
        snapshot->add_tablet_ids(700);
        if (incremental) {
            request.set_max_versions_per_round(100);
            request.mutable_vacuum_state()->set_to_delete_low(1);
            request.mutable_vacuum_state()->set_to_delete_high(3);
            request.mutable_vacuum_state()->set_pass_start_version(3);
        }
        VacuumResponse response;
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_TRUE(file_exist(file));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(700, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
    }
}

// A range-distribution reshard child's retain_versions may reference a pre-reshard version the
// child never had (its earliest metadata is the reshard publish version). The version-interval
// retain must: (a) not fail with NotFound -- it never reads {child}_V.meta; (b) keep a pre-reshard
// segment that was live at the pinned version, purely by its recorded version and WITHOUT relying
// on the `shared` flag (identical-tablet inherited files are not marked shared); and (c) still
// vacuum the child's own post-pin garbage.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_retain_version_below_tablet_earliest) {
    // A: created pre-reshard at version 3, inherited by the child (shared=false), compacted out at v6.
    create_data_file("00000000000159e4_aaaaaaaa-0000-0000-0000-000000000003.dat");
    // B: created by the child at version 6 (> pinned 3), compacted out at v7 -> collectable garbage.
    create_data_file("00000000000159e4_bbbbbbbb-0000-0000-0000-000000000006.dat");
    // C: live rowset segment.
    create_data_file("00000000000159e4_cccccccc-0000-0000-0000-000000000006.dat");

    // Child's earliest metadata is version 6 (the reshard publish version); no version <= 5 exists.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 700,
            "version": 6,
            "rowsets": [
                { "id": 60, "version": 6, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_cccccccc-0000-0000-0000-000000000006.dat", "size": 100 } ] }
            ],
            "compaction_inputs": [
                { "id": 30, "version": 3, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_aaaaaaaa-0000-0000-0000-000000000003.dat", "size": 100, "shared": false } ] }
            ],
            "prev_garbage_version": 0,
            "commit_time": 100
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 700,
            "version": 7,
            "rowsets": [
                { "id": 60, "version": 6, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_cccccccc-0000-0000-0000-000000000006.dat", "size": 100 } ] }
            ],
            "compaction_inputs": [
                { "id": 61, "version": 6, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_bbbbbbbb-0000-0000-0000-000000000006.dat", "size": 100 } ] }
            ],
            "prev_garbage_version": 6,
            "commit_time": 200
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_delete_txn_log(false);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(700);
    info->set_min_version(6);
    request.set_min_retain_version(7);
    request.set_grace_timestamp(::time(nullptr) + 3600);
    request.set_min_active_txn_id(12345);
    request.add_retain_versions(3); // pre-reshard version the child never had
    vacuum(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    // (a) whole RPC succeeds instead of aborting on NotFound.
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // (b) pre-reshard segment pinned by version 3 is retained, though shared=false.
    EXPECT_TRUE(file_exist("00000000000159e4_aaaaaaaa-0000-0000-0000-000000000003.dat"));
    // (c) the child's own post-pin garbage (created at version 6, > 3) is vacuumed.
    EXPECT_FALSE(file_exist("00000000000159e4_bbbbbbbb-0000-0000-0000-000000000006.dat"));
    // live rowset segment untouched.
    EXPECT_TRUE(file_exist("00000000000159e4_cccccccc-0000-0000-0000-000000000006.dat"));
}

// Compaction-input retention: a rowset's SEGMENTS are retained by the rowset's version -- kept when a
// pinned snapshot version falls in [rowset.version, tablet.version), reclaimed otherwise. DEL files are
// retained by their OWN version instead, because a cloud-native PK compaction transfers older del files
// onto a higher-versioned output rowset. A snapshot pins version 5.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_compaction_input_retention_by_version) {
    create_data_file("00000000000159e4_11110000-0000-0000-0000-000000000003.dat"); // rowset created v3, pinned
    create_data_file("00000000000159e4_22220000-0000-0000-0000-000000000008.dat"); // rowset created v8, not pinned
    create_data_file("00000000000159e4_33330000-0000-0000-0000-000000000003.del"); // transferred del, created v3
    create_data_file("00000000000159e4_44440000-0000-0000-0000-000000000008.del"); // fresh del, created v8
    create_data_file("00000000000159e4_55550000-0000-0000-0000-000000000010.dat"); // live

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 950,
            "version": 10,
            "rowsets": [
                { "id": 100, "version": 10, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_55550000-0000-0000-0000-000000000010.dat", "size": 100 } ] }
            ],
            "compaction_inputs": [
                { "id": 90, "version": 3, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_11110000-0000-0000-0000-000000000003.dat", "size": 100 } ] },
                { "id": 91, "version": 8, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_22220000-0000-0000-0000-000000000008.dat", "size": 100 } ],
                  "del_files": [
                      { "name": "00000000000159e4_33330000-0000-0000-0000-000000000003.del", "version": 3 },
                      { "name": "00000000000159e4_44440000-0000-0000-0000-000000000008.del", "version": 8 }
                  ] }
            ],
            "prev_garbage_version": 0,
            "commit_time": 100
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_delete_txn_log(false);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(950);
    info->set_min_version(8);
    request.set_min_retain_version(10);
    request.set_grace_timestamp(::time(nullptr) + 3600);
    request.set_min_active_txn_id(12345);
    request.add_retain_versions(5); // pins version 5
    vacuum(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // Segment of the version-3 rowset is retained: the pin (5) lies in [3, 10).
    EXPECT_TRUE(file_exist("00000000000159e4_11110000-0000-0000-0000-000000000003.dat"));
    // Segment of the version-8 rowset is reclaimed: the pin (5) is not in [8, 10).
    EXPECT_FALSE(file_exist("00000000000159e4_22220000-0000-0000-0000-000000000008.dat"));
    // Del files are retained by their own version: v3 (<= pinned 5) survives, v8 (> pinned 5) is reclaimed.
    EXPECT_TRUE(file_exist("00000000000159e4_33330000-0000-0000-0000-000000000003.del"));
    EXPECT_FALSE(file_exist("00000000000159e4_44440000-0000-0000-0000-000000000008.del"));
    EXPECT_TRUE(file_exist("00000000000159e4_55550000-0000-0000-0000-000000000010.dat"));
}

// Rolling upgrade: a pre-feature BE published rowsets that a newer BE wrote, and changed their legacy arrays
// only. Vacuum must tell by the legacy arrays which files are in use.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_segments_changed_by_pre_feature_be) {
    const std::string partial = "0000000000000001_11110000-0000-0000-0000-000000000001.dat";
    const std::string full = "0000000000000001_22220000-0000-0000-0000-000000000002.dat";
    const std::string compacted = "0000000000000001_33330000-0000-0000-0000-000000000003.dat";
    const std::string carried = "0000000000000001_44440000-0000-0000-0000-000000000004.dat";
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({partial, full, compacted, carried}));

    TabletMetadataPB metadata;
    metadata.set_id(960);
    metadata.set_version(6);
    metadata.set_commit_time(99);
    // A row-mode partial update: the partial segment is replaced and becomes garbage.
    auto* replaced = metadata.add_rowsets();
    replaced->add_segment_metas()->set_filename(partial);
    replaced->add_deprecated_segments(full);
    metadata.add_orphan_files()->set_name(partial);
    // A partial compaction: its output rowset carries one segment of the input rowset forward.
    metadata.add_rowsets()->add_deprecated_segments(carried);
    auto* input = metadata.add_compaction_inputs();
    input->add_segment_metas()->set_filename(compacted);
    input->add_segment_metas()->set_filename(carried);
    input->add_deprecated_segments(compacted);
    ASSERT_OK(ProtobufFile(_tablet_mgr->tablet_metadata_location(960, 6)).save(metadata));

    VacuumRequest request;
    VacuumResponse response;
    request.add_tablet_ids(960);
    request.set_min_retain_version(6);
    request.set_grace_timestamp(::time(nullptr) + 3600);
    request.set_min_active_txn_id(10);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(partial));
    EXPECT_TRUE(file_exist(full));
    EXPECT_FALSE(file_exist(compacted));
    EXPECT_TRUE(file_exist(carried));

    VacuumFullRequest full_request;
    VacuumFullResponse full_response;
    full_request.set_partition_id(1);
    full_request.set_tablet_id(960);
    full_request.set_min_active_txn_id(10);
    full_request.set_grace_timestamp(100);
    full_request.set_min_check_version(0);
    full_request.set_max_check_version(5);
    vacuum_full(_tablet_mgr.get(), full_request, &full_response);
    ASSERT_TRUE(full_response.has_status());
    EXPECT_EQ(0, full_response.status().status_code()) << full_response.status().error_msgs(0);
    EXPECT_TRUE(file_exist(full));
    EXPECT_TRUE(file_exist(carried));
}

// Orphan files carry a stamped creation version; the interval retain keeps exactly the orphan files
// that were live at a pinned version and deletes newer ones -- no {tablet}_V.meta read needed.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_orphan_file_version_interval) {
    create_data_file("00000000000159e3_dddddddd-0000-0000-0000-000000000003.delvec"); // created v3, pinned
    create_data_file("00000000000159e3_eeeeeeee-0000-0000-0000-000000000006.delvec"); // created v6, not pinned
    create_data_file("00000000000159e4_ffffffff-0000-0000-0000-000000000007.dat");    // live

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 800,
            "version": 7,
            "rowsets": [
                { "id": 70, "version": 7, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_ffffffff-0000-0000-0000-000000000007.dat", "size": 100 } ] }
            ],
            "orphan_files": [
                { "name": "00000000000159e3_dddddddd-0000-0000-0000-000000000003.delvec", "size": 23, "version": 3 },
                { "name": "00000000000159e3_eeeeeeee-0000-0000-0000-000000000006.delvec", "size": 23, "version": 6 }
            ],
            "prev_garbage_version": 0,
            "commit_time": 100
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_delete_txn_log(false);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(800);
    info->set_min_version(7);
    request.set_min_retain_version(7);
    request.set_grace_timestamp(::time(nullptr) + 3600);
    request.set_min_active_txn_id(12345);
    request.add_retain_versions(3);
    vacuum(_tablet_mgr.get(), request, &response);

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // orphan created at version 3 was live at pinned version 3 -> retained.
    EXPECT_TRUE(file_exist("00000000000159e3_dddddddd-0000-0000-0000-000000000003.delvec"));
    // orphan created at version 6 (> pinned 3) -> deleted.
    EXPECT_FALSE(file_exist("00000000000159e3_eeeeeeee-0000-0000-0000-000000000006.delvec"));
    EXPECT_TRUE(file_exist("00000000000159e4_ffffffff-0000-0000-0000-000000000007.dat"));
}

// Old-format tablet metadata predates the FileMetaPB.version field and may also carry unset
// `version` on (compaction-input) rowsets, so both read as 0. The interval retain treats an unset
// (0) creation version as "created at the earliest version": such files are conservatively retained
// under a snapshot that pins any older version (never a false delete), and are reclaimed normally
// when no snapshot pins them. This locks down the backward-compat behavior of the switch from the
// old filename-based retain to the version-interval retain.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_legacy_unset_version_fields) {
    // Tablet 900 -- pinned by a snapshot at an old version: legacy unset-version files are kept.
    create_data_file("00000000000159e4_aa000000-0000-0000-0000-000000000000.dat");    // compaction input (no version)
    create_data_file("00000000000159e3_bb000000-0000-0000-0000-000000000000.delvec"); // orphan (no version)
    create_data_file("00000000000159e4_cc000000-0000-0000-0000-000000000000.dat");    // live
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 900,
            "version": 8,
            "rowsets": [
                { "id": 90, "version": 8, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_cc000000-0000-0000-0000-000000000000.dat", "size": 100 } ] }
            ],
            "compaction_inputs": [
                { "id": 80, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_aa000000-0000-0000-0000-000000000000.dat", "size": 100 } ] }
            ],
            "orphan_files": [
                { "name": "00000000000159e3_bb000000-0000-0000-0000-000000000000.delvec", "size": 23 }
            ],
            "prev_garbage_version": 0,
            "commit_time": 100
        }
        )DEL")));
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(900);
        info->set_min_version(8);
        request.set_min_retain_version(8);
        request.set_grace_timestamp(::time(nullptr) + 3600);
        request.set_min_active_txn_id(12345);
        request.add_retain_versions(5); // snapshot pins an old version the legacy files predate
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // unset version reads as 0 -> conservatively retained under the snapshot (no false delete).
        EXPECT_TRUE(file_exist("00000000000159e4_aa000000-0000-0000-0000-000000000000.dat"));
        EXPECT_TRUE(file_exist("00000000000159e3_bb000000-0000-0000-0000-000000000000.delvec"));
        EXPECT_TRUE(file_exist("00000000000159e4_cc000000-0000-0000-0000-000000000000.dat"));
    }

    // Tablet 901 -- identical legacy layout but no snapshot pins it: garbage is reclaimed normally.
    create_data_file("00000000000159e4_dd000000-0000-0000-0000-000000000000.dat");    // compaction input (no version)
    create_data_file("00000000000159e3_ee000000-0000-0000-0000-000000000000.delvec"); // orphan (no version)
    create_data_file("00000000000159e4_ff000000-0000-0000-0000-000000000000.dat");    // live
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 901,
            "version": 8,
            "rowsets": [
                { "id": 91, "version": 8, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_ff000000-0000-0000-0000-000000000000.dat", "size": 100 } ] }
            ],
            "compaction_inputs": [
                { "id": 81, "data_size": 100,
                  "segment_metas": [ { "filename": "00000000000159e4_dd000000-0000-0000-0000-000000000000.dat", "size": 100 } ] }
            ],
            "orphan_files": [
                { "name": "00000000000159e3_ee000000-0000-0000-0000-000000000000.delvec", "size": 23 }
            ],
            "prev_garbage_version": 0,
            "commit_time": 100
        }
        )DEL")));
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(901);
        info->set_min_version(8);
        request.set_min_retain_version(8);
        request.set_grace_timestamp(::time(nullptr) + 3600);
        request.set_min_active_txn_id(12345);
        // no retain_versions: nothing pins these versions.
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // no snapshot -> legacy garbage (unset version) reclaimed normally.
        EXPECT_FALSE(file_exist("00000000000159e4_dd000000-0000-0000-0000-000000000000.dat"));
        EXPECT_FALSE(file_exist("00000000000159e3_ee000000-0000-0000-0000-000000000000.delvec"));
        EXPECT_TRUE(file_exist("00000000000159e4_ff000000-0000-0000-0000-000000000000.dat"));
    }
}

// Test: vacuum deletes .vi files for compaction_inputs using segment_metas
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_vi_files_in_compaction_inputs) {
    // Segment files
    create_data_file("00000000000a59e4_aaaa1111-1111-1111-1111-111111111111.dat");
    create_data_file("00000000000a59e4_bbbb2222-2222-2222-2222-222222222222.dat");
    create_data_file("00000000000a59e5_cccc3333-3333-3333-3333-333333333333.dat");
    // .vi files for the compaction input segments
    create_data_file("00000000000a59e4_aaaa1111-1111-1111-1111-111111111111_5000_100.vi");
    create_data_file("00000000000a59e4_aaaa1111-1111-1111-1111-111111111111_5000_200.vi");
    create_data_file("00000000000a59e4_bbbb2222-2222-2222-2222-222222222222_5000_100.vi");
    // .vi file for the alive segment (should NOT be deleted)
    create_data_file("00000000000a59e5_cccc3333-3333-3333-3333-333333333333_5000_100.vi");

    // Version 2: has the old segments (will become compaction_inputs in v3)
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5000,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000a59e4_aaaa1111-1111-1111-1111-111111111111.dat",
                            "vector_index_ids": [
                                100,
                                200
                            ],
                            "segment_vector_index_uid": 5000
                        },
                        {
                            "filename": "00000000000a59e4_bbbb2222-2222-2222-2222-222222222222.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5000
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    // Version 3: compaction output replaces old segments; compaction_inputs carries segment_metas
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5000,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000a59e5_cccc3333-3333-3333-3333-333333333333.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5000
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000a59e4_aaaa1111-1111-1111-1111-111111111111.dat",
                            "vector_index_ids": [
                                100,
                                200
                            ],
                            "segment_vector_index_uid": 5000
                        },
                        {
                            "filename": "00000000000a59e4_bbbb2222-2222-2222-2222-222222222222.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5000
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5000);
        info->set_min_version(2);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 10);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Compaction input segments and their .vi files should be deleted
        EXPECT_FALSE(file_exist("00000000000a59e4_aaaa1111-1111-1111-1111-111111111111.dat"));
        EXPECT_FALSE(file_exist("00000000000a59e4_bbbb2222-2222-2222-2222-222222222222.dat"));
        EXPECT_FALSE(file_exist("00000000000a59e4_aaaa1111-1111-1111-1111-111111111111_5000_100.vi"));
        EXPECT_FALSE(file_exist("00000000000a59e4_aaaa1111-1111-1111-1111-111111111111_5000_200.vi"));
        EXPECT_FALSE(file_exist("00000000000a59e4_bbbb2222-2222-2222-2222-222222222222_5000_100.vi"));

        // Alive segment and its .vi file should survive
        EXPECT_TRUE(file_exist("00000000000a59e5_cccc3333-3333-3333-3333-333333333333.dat"));
        EXPECT_TRUE(file_exist("00000000000a59e5_cccc3333-3333-3333-3333-333333333333_5000_100.vi"));
    }
}

// Test: vacuum names .vi files by the segment's recorded segment_vector_index_uid (the owning tablet),
// not the tablet running the vacuum. This is what lets a segment shared across tablets after a split
// resolve/GC the same .vi. Here the recorded owner (9999) differs from the vacuumed tablet (6000):
// only the owner-named .vi must be deleted; a decoy named with the local tablet id must survive.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_vi_files_use_recorded_owner_tablet_id) {
    create_data_file("00000000000c59f0_dddd0001-0001-0001-0001-000000000001.dat");
    create_data_file("00000000000c59f1_eeee0002-0002-0002-0002-000000000002.dat");
    // The real .vi for the compaction-input segment, named by its recorded owner tablet (9999).
    create_data_file("00000000000c59f0_dddd0001-0001-0001-0001-000000000001_9999_100.vi");
    // Decoy named by the vacuumed tablet id (6000): must NOT be touched.
    create_data_file("00000000000c59f0_dddd0001-0001-0001-0001-000000000001_6000_100.vi");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 6000,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000c59f0_dddd0001-0001-0001-0001-000000000001.dat",
                            "vector_index_ids": [100],
                            "segment_vector_index_uid": 9999
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 6000,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000c59f1_eeee0002-0002-0002-0002-000000000002.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000c59f0_dddd0001-0001-0001-0001-000000000001.dat",
                            "vector_index_ids": [100],
                            "segment_vector_index_uid": 9999
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(6000);
        info->set_min_version(2);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 10);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // The compaction-input segment and its .vi (named by the recorded owner 9999) are deleted.
        EXPECT_FALSE(file_exist("00000000000c59f0_dddd0001-0001-0001-0001-000000000001.dat"));
        EXPECT_FALSE(file_exist("00000000000c59f0_dddd0001-0001-0001-0001-000000000001_9999_100.vi"));
        // The decoy named by the vacuumed tablet id (6000) is untouched: proves vacuum used the
        // recorded owner, not its own tablet id.
        EXPECT_TRUE(file_exist("00000000000c59f0_dddd0001-0001-0001-0001-000000000001_6000_100.vi"));
        // Alive segment survives.
        EXPECT_TRUE(file_exist("00000000000c59f1_eeee0002-0002-0002-0002-000000000002.dat"));
    }
}

// Test: vacuum does NOT blindly delete .vi files when vector_index_ids is empty
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_no_blind_vi_deletion) {
    create_data_file("00000000000b59e4_dddd4444-4444-4444-4444-444444444444.dat");
    create_data_file("00000000000b59e5_eeee5555-5555-5555-5555-555555555555.dat");
    // A .vi file that happens to match the naming pattern but is NOT tracked in segment_metas
    // (e.g., leftover from a different operation). It should NOT be deleted by vacuum.
    create_data_file("00000000000b59e4_dddd4444-4444-4444-4444-444444444444_5100_999.vi");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5100,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000b59e4_dddd4444-4444-4444-4444-444444444444.dat"
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5100,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000b59e5_eeee5555-5555-5555-5555-555555555555.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000b59e4_dddd4444-4444-4444-4444-444444444444.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5100);
        info->set_min_version(2);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 10);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Segment should be deleted
        EXPECT_FALSE(file_exist("00000000000b59e4_dddd4444-4444-4444-4444-444444444444.dat"));
        // .vi file is NOT tracked in segment_metas, so vacuum should NOT delete it
        EXPECT_TRUE(file_exist("00000000000b59e4_dddd4444-4444-4444-4444-444444444444_5100_999.vi"));
    }
}

// Test: partial compaction correctly trims segment_metas in compaction_inputs
// so vacuum only deletes .vi files for truly consumed segments, not reused ones.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_vi_files_partial_compaction) {
    // Scenario: rowset has segments [a, b, c, d], partial compaction consumes [b, c] -> [m]
    // Output rowset: [a, m, d] (a and d are reused from original)
    // compaction_inputs should only contain consumed segments [b, c] with their vi info
    // a.vi and d.vi must survive because they're still in the output rowset

    // Original segments
    create_data_file("00000000000e59e4_aaaa0001-0001-0001-0001-000000000001.dat"); // a - reused
    create_data_file("00000000000e59e4_bbbb0002-0002-0002-0002-000000000002.dat"); // b - consumed
    create_data_file("00000000000e59e4_cccc0003-0003-0003-0003-000000000003.dat"); // c - consumed
    create_data_file("00000000000e59e4_dddd0004-0004-0004-0004-000000000004.dat"); // d - reused
    // New compacted segment
    create_data_file("00000000000e59e5_mmmm0005-0005-0005-0005-000000000005.dat"); // m - new

    // .vi files for all segments
    create_data_file("00000000000e59e4_aaaa0001-0001-0001-0001-000000000001_5400_100.vi"); // a - must survive
    create_data_file("00000000000e59e4_bbbb0002-0002-0002-0002-000000000002_5400_100.vi"); // b - must be deleted
    create_data_file("00000000000e59e4_cccc0003-0003-0003-0003-000000000003_5400_100.vi"); // c - must be deleted
    create_data_file("00000000000e59e4_dddd0004-0004-0004-0004-000000000004_5400_100.vi"); // d - must survive
    create_data_file("00000000000e59e5_mmmm0005-0005-0005-0005-000000000005_5400_100.vi"); // m - must survive

    // Version 2: original rowset
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5400,
            "version": 2,
            "rowsets": [
                {
                    "id": 10,
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000e59e4_aaaa0001-0001-0001-0001-000000000001.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_bbbb0002-0002-0002-0002-000000000002.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_cccc0003-0003-0003-0003-000000000003.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_dddd0004-0004-0004-0004-000000000004.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    // Version 3: after partial compaction
    // Output rowset has segments [a, m, d] with their vi info
    // compaction_inputs has only consumed segments [b, c] with their vi info
    // (trim_partial_compaction_last_input_rowset should have removed a and d from inputs)
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5400,
            "version": 3,
            "rowsets": [
                {
                    "id": 11,
                    "data_size": 6144,
                    "segment_metas": [
                        {
                            "filename": "00000000000e59e4_aaaa0001-0001-0001-0001-000000000001.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e5_mmmm0005-0005-0005-0005-000000000005.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_dddd0004-0004-0004-0004-000000000004.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "id": 10,
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000e59e4_bbbb0002-0002-0002-0002-000000000002.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_cccc0003-0003-0003-0003-000000000003.dat",
                            "vector_index_ids": [
                                100
                            ],
                            "segment_vector_index_uid": 5400
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5400);
        info->set_min_version(2);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 10);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Consumed segments and their .vi files should be deleted
        EXPECT_FALSE(file_exist("00000000000e59e4_bbbb0002-0002-0002-0002-000000000002.dat"));
        EXPECT_FALSE(file_exist("00000000000e59e4_cccc0003-0003-0003-0003-000000000003.dat"));
        EXPECT_FALSE(file_exist("00000000000e59e4_bbbb0002-0002-0002-0002-000000000002_5400_100.vi"));
        EXPECT_FALSE(file_exist("00000000000e59e4_cccc0003-0003-0003-0003-000000000003_5400_100.vi"));

        // Reused segments and their .vi files must survive
        EXPECT_TRUE(file_exist("00000000000e59e4_aaaa0001-0001-0001-0001-000000000001.dat"));
        EXPECT_TRUE(file_exist("00000000000e59e4_dddd0004-0004-0004-0004-000000000004.dat"));
        EXPECT_TRUE(file_exist("00000000000e59e4_aaaa0001-0001-0001-0001-000000000001_5400_100.vi"));
        EXPECT_TRUE(file_exist("00000000000e59e4_dddd0004-0004-0004-0004-000000000004_5400_100.vi"));

        // New compacted segment and its .vi file must survive
        EXPECT_TRUE(file_exist("00000000000e59e5_mmmm0005-0005-0005-0005-000000000005.dat"));
        EXPECT_TRUE(file_exist("00000000000e59e5_mmmm0005-0005-0005-0005-000000000005_5400_100.vi"));
    }
}

// Test: delete_tablets deletes .vi files using segment_metas
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_vi_files) {
    // Segments in alive rowsets
    create_data_file("00000000000c59e4_1111aaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.dat");
    create_data_file("00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb.dat");
    // .vi files for alive rowsets
    create_data_file("00000000000c59e4_1111aaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa_5200_300.vi");
    create_data_file("00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb_5200_300.vi");
    create_data_file("00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb_5200_400.vi");
    // Segments in compaction_inputs
    create_data_file("00000000000c59e3_3333cccc-cccc-cccc-cccc-cccccccccccc.dat");
    // .vi files for compaction_inputs
    create_data_file("00000000000c59e3_3333cccc-cccc-cccc-cccc-cccccccccccc_5200_300.vi");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5200,
            "version": 2,
            "rowsets": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000c59e4_1111aaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.dat",
                            "vector_index_ids": [
                                300
                            ],
                            "segment_vector_index_uid": 5200
                        },
                        {
                            "filename": "00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb.dat",
                            "vector_index_ids": [
                                300,
                                400
                            ],
                            "segment_vector_index_uid": 5200
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 2048,
                    "segment_metas": [
                        {
                            "filename": "00000000000c59e3_3333cccc-cccc-cccc-cccc-cccccccccccc.dat",
                            "vector_index_ids": [
                                300
                            ],
                            "segment_vector_index_uid": 5200
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(5200);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // All segments should be deleted
        EXPECT_FALSE(file_exist("00000000000c59e4_1111aaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.dat"));
        EXPECT_FALSE(file_exist("00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb.dat"));
        EXPECT_FALSE(file_exist("00000000000c59e3_3333cccc-cccc-cccc-cccc-cccccccccccc.dat"));

        // All .vi files should be deleted (tracked in segment_metas)
        EXPECT_FALSE(file_exist("00000000000c59e4_1111aaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa_5200_300.vi"));
        EXPECT_FALSE(file_exist("00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb_5200_300.vi"));
        EXPECT_FALSE(file_exist("00000000000c59e4_2222bbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb_5200_400.vi"));
        EXPECT_FALSE(file_exist("00000000000c59e3_3333cccc-cccc-cccc-cccc-cccccccccccc_5200_300.vi"));

        // Metadata should be deleted
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5200, 2)));
    }
}

// Test: find_orphan_data_files protects .vi files referenced by segment_metas
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_find_orphan_vi_files) {
    // Referenced segment, its .vi file and an untracked .vi file
    ASSERT_NO_FATAL_FAILURE(
            create_gc_data_files({"00000000000d59e4_aaaa1111-1111-1111-1111-111111111111.dat",
                                  "00000000000d59e4_aaaa1111-1111-1111-1111-111111111111_5300_500.vi",
                                  "00000000000d59e4_aaaa1111-1111-1111-1111-111111111111_5300_999.vi"}));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5300,
            "version": 2,
            "rowsets": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000d59e4_aaaa1111-1111-1111-1111-111111111111.dat",
                            "vector_index_ids": [
                                500
                            ],
                            "segment_vector_index_uid": 5300
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDir));
    auto metadata_root = join_path(kTestDir, kMetadataDirectoryName);
    std::list<std::string> meta_files;
    ASSERT_OK(ignore_not_found(fs->iterate_dir(metadata_root, [&](std::string_view name) {
        if (is_tablet_metadata(name)) {
            meta_files.emplace_back(name);
        }
        return true;
    })));
    std::list<std::string> bundle_meta_files;

    ASSIGN_OR_ABORT(auto orphan_files, find_orphan_data_files(fs.get(), kTestDir, 0 /*expired_seconds*/, meta_files,
                                                              bundle_meta_files, nullptr /*audit_ostream*/));

    // The referenced .vi file should NOT be in orphan list
    EXPECT_EQ(orphan_files.count("00000000000d59e4_aaaa1111-1111-1111-1111-111111111111_5300_500.vi"), 0);
    // The referenced segment should NOT be in orphan list
    EXPECT_EQ(orphan_files.count("00000000000d59e4_aaaa1111-1111-1111-1111-111111111111.dat"), 0);
    // The untracked .vi file SHOULD be in orphan list
    EXPECT_EQ(orphan_files.count("00000000000d59e4_aaaa1111-1111-1111-1111-111111111111_5300_999.vi"), 1);
}

// Test: a segment written before segment_vector_index_uid existed (vector_index_ids, no uid) keeps its
// .vi under the pre-uid name "<segment_base>_<index_id>.vi". The orphan sweep must treat that file as
// referenced; naming it by uid 0 would leave the live .vi unprotected and delete it.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_find_orphan_vi_files_keeps_legacy_segment_vi) {
    // The _999.vi file is untracked. Keep all three files eligible for the age check.
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({"00000000000d69e4_aaaa1111-1111-1111-1111-111111111111.dat",
                                                  "00000000000d69e4_aaaa1111-1111-1111-1111-111111111111_500.vi",
                                                  "00000000000d69e4_aaaa1111-1111-1111-1111-111111111111_999.vi"}));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5310,
            "version": 2,
            "rowsets": [
                {
                    "segment_metas": [
                        {
                            "filename": "00000000000d69e4_aaaa1111-1111-1111-1111-111111111111.dat",
                            "vector_index_ids": [
                                500
                            ]
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDir));
    auto metadata_root = join_path(kTestDir, kMetadataDirectoryName);
    std::list<std::string> meta_files;
    ASSERT_OK(ignore_not_found(fs->iterate_dir(metadata_root, [&](std::string_view name) {
        if (is_tablet_metadata(name)) {
            meta_files.emplace_back(name);
        }
        return true;
    })));
    std::list<std::string> bundle_meta_files;

    ASSIGN_OR_ABORT(auto orphan_files, find_orphan_data_files(fs.get(), kTestDir, 0 /*expired_seconds*/, meta_files,
                                                              bundle_meta_files, nullptr /*audit_ostream*/));

    EXPECT_EQ(orphan_files.count("00000000000d69e4_aaaa1111-1111-1111-1111-111111111111_500.vi"), 0);
    EXPECT_EQ(orphan_files.count("00000000000d69e4_aaaa1111-1111-1111-1111-111111111111.dat"), 0);
    EXPECT_EQ(orphan_files.count("00000000000d69e4_aaaa1111-1111-1111-1111-111111111111_999.vi"), 1);
}

// Test: once a legacy segment (vector_index_ids, no uid) is compacted away, vacuum deletes its .vi
// under the pre-uid name, so the file is reclaimed instead of leaking.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_vi_files_of_legacy_segment) {
    create_data_file("00000000000c69f0_dddd0001-0001-0001-0001-000000000001.dat");
    create_data_file("00000000000c69f1_eeee0002-0002-0002-0002-000000000002.dat");
    create_data_file("00000000000c69f0_dddd0001-0001-0001-0001-000000000001_100.vi");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 6010,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000c69f0_dddd0001-0001-0001-0001-000000000001.dat",
                            "vector_index_ids": [100]
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 6010,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 100,
                    "segment_metas": [
                        {
                            "filename": "00000000000c69f1_eeee0002-0002-0002-0002-000000000002.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000c69f0_dddd0001-0001-0001-0001-000000000001.dat",
                            "vector_index_ids": [100]
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_delete_txn_log(false);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(6010);
    info->set_min_version(2);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(99999);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    EXPECT_FALSE(file_exist("00000000000c69f0_dddd0001-0001-0001-0001-000000000001.dat"));
    EXPECT_FALSE(file_exist("00000000000c69f0_dddd0001-0001-0001-0001-000000000001_100.vi"));
    EXPECT_TRUE(file_exist("00000000000c69f1_eeee0002-0002-0002-0002-000000000002.dat"));
}

// Test: vacuum honours the `i < segment_metas_size()` defensive guard in
// delete_rowset_vi_files when a rowset has only partial segment_metas
// (a mix of segments — some with VI tracking, some without). Pre-existing
// rowsets that landed before precise-vacuum tracking can have segment_metas
// shorter than segments. The vacuum must:
//   * delete .vi files for segments that DO have segment_metas entries, and
//   * not crash and not fabricate filenames for segments without entries.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_partial_segment_metas) {
    // Two segments in the compaction inputs. seg_a has segment_metas with a
    // .vi entry; seg_b does not. Vacuum should delete seg_a's .vi only.
    create_data_file("00000000000e59e4_p1111111-1111-1111-1111-111111111111.dat");
    create_data_file("00000000000e59e4_p2222222-2222-2222-2222-222222222222.dat");
    create_data_file("00000000000e59e4_p1111111-1111-1111-1111-111111111111_5400_700.vi");
    // The fresh-version segment (alive after compaction).
    create_data_file("00000000000e59e5_p3333333-3333-3333-3333-333333333333.dat");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5400,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000e59e4_p1111111-1111-1111-1111-111111111111.dat",
                            "vector_index_ids": [
                                700
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_p2222222-2222-2222-2222-222222222222.dat"
                        }
                    ]
                }
            ],
            "commit_time": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5400,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 200,
                    "segment_metas": [
                        {
                            "filename": "00000000000e59e5_p3333333-3333-3333-3333-333333333333.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000e59e4_p1111111-1111-1111-1111-111111111111.dat",
                            "vector_index_ids": [
                                700
                            ],
                            "segment_vector_index_uid": 5400
                        },
                        {
                            "filename": "00000000000e59e4_p2222222-2222-2222-2222-222222222222.dat"
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2,
            "commit_time": 1
        }
        )DEL")));

    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(5400);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 10);
        request.set_min_active_txn_id(1000);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_OK(Status(response.status()));
    }

    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDir));
    auto data_dir = join_path(kTestDir, kSegmentDirectoryName);
    auto exists = [&](const std::string& name) { return fs->path_exists(join_path(data_dir, name)).ok(); };

    // Both compaction-input segments removed.
    EXPECT_FALSE(exists("00000000000e59e4_p1111111-1111-1111-1111-111111111111.dat"));
    EXPECT_FALSE(exists("00000000000e59e4_p2222222-2222-2222-2222-222222222222.dat"));
    // The .vi tracked by segment_metas[0] is deleted.
    EXPECT_FALSE(exists("00000000000e59e4_p1111111-1111-1111-1111-111111111111_5400_700.vi"));
    // The alive segment must still exist; vacuum did not crash on the partial-metas rowset.
    EXPECT_TRUE(exists("00000000000e59e5_p3333333-3333-3333-3333-333333333333.dat"));
}

// IDG: a referenced .idx file (in idg_meta) survives vacuum, while one only
// listed in orphan_files is removed. Mirrors the DCG referenced/orphan split.
// The .idx file in idg_meta is *not* in orphan_files so it survives the
// orphan-cleanup pass; the .idx file marked orphan gets deleted.
TEST_P(LakeVacuumTest, idg_idx_files_referenced_by_metadata_are_kept) {
    const std::string ref_idx = "0000000000abc001_idg_referenced.idx";
    const std::string orphan_idx = "0000000000abc002_idg_orphan.idx";
    create_data_file(ref_idx);
    create_data_file(orphan_idx);

    auto meta = std::make_shared<TabletMetadataPB>();
    meta->set_id(8001);
    meta->set_version(2);
    auto& ver = (*meta->mutable_idg_meta()->mutable_idgs())[1];
    auto* e = ver.add_entries();
    e->set_index_file(ref_idx);
    auto* of = meta->add_orphan_files();
    of->set_name(orphan_idx);
    of->set_size(11);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(meta));

    VacuumRequest request;
    VacuumResponse response;
    request.set_delete_txn_log(true);
    request.add_tablet_ids(8001);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(12345);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    EXPECT_TRUE(file_exist(ref_idx));
    EXPECT_FALSE(file_exist(orphan_idx));
}

// IDG: when an .idx file is in idg_meta of an old version but the latest
// retained metadata no longer references it, datafile_gc treats it as
// referenced via the live-versions check (lines 1237-1245).
TEST_P(LakeVacuumTest, idg_idx_files_unreferenced_are_orphaned) {
    const std::string live_idx = "0000000000abc010_idg_live.idx";
    const std::string stranded_idx = "0000000000abc011_idg_stranded.idx";
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({live_idx, stranded_idx}));

    auto live = std::make_shared<TabletMetadataPB>();
    live->set_id(8002);
    live->set_version(1);
    auto& ver = (*live->mutable_idg_meta()->mutable_idgs())[2];
    ver.add_entries()->set_index_file(live_idx);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(live));

    // datafile_gc with do_delete=true must drop stranded_idx but keep live_idx.
    ASSERT_OK(datafile_gc(kTestDir, "", 0, true));
    EXPECT_TRUE(file_exist(live_idx));
    EXPECT_FALSE(file_exist(stranded_idx));
}

// .lcrm (Lake Compaction Rows Mapper) files are referenced only from the transaction
// log, never from any live TabletMetadataPB field: on a successful publish they are
// consumed and deleted by RowsMapperIterator, and superseded ones enter orphan_files.
// One left behind by an aborted/failed/crashed PK compaction is therefore referenced
// by nothing durable -- before .lcrm was added to the orphan-file candidate filter it
// could not be reclaimed by any GC path (the reference-driven vacuum never sees it and
// the datafile GC skipped its extension), a permanent storage leak. datafile_gc must
// now treat such an unreferenced .lcrm as an orphan, while still protecting an
// in-flight .lcrm via the same expire window that guards the segments written by the
// same compaction.
TEST_P(LakeVacuumTest, lcrm_files_unreferenced_are_orphaned) {
    const std::string orphan_lcrm = "0000000000abc020_a542395a-bff5-48a7-a3a7-2ed05691b58c.lcrm";
    ASSERT_NO_FATAL_FAILURE(create_gc_data_files({orphan_lcrm}));

    // Safety: within the expire window an .lcrm is never a candidate, even when it is
    // unreferenced -- an in-flight compaction's mapper must survive until publish.
    ASSERT_OK(datafile_gc(kTestDir, "", /*expired_seconds=*/3600, /*do_delete=*/true));
    EXPECT_TRUE(file_exist(orphan_lcrm));

    // Past the expire window, an unreferenced .lcrm is reclaimed as an orphan.
    ASSERT_OK(datafile_gc(kTestDir, "", /*expired_seconds=*/0, /*do_delete=*/true));
    EXPECT_FALSE(file_exist(orphan_lcrm));
}

// With no expire window an unreferenced file is an orphan however recent its mtime. A file system may stamp
// mtime from a finer clock than std::time() reads, so a file written just after a second boundary can carry a
// later second than the scan's "now"; a future mtime stands in for that here.
TEST_P(LakeVacuumTest, datafile_gc_without_expire_window_ignores_mtime) {
    const std::string orphan_delvec = "0000000000abc030_9c0d1f5e-6f0a-4f43-9d55-0c1a2b3c4d5e.delvec";
    create_data_file(orphan_delvec);
    const auto full_path = join_path(join_path(kTestDir, kSegmentDirectoryName), orphan_delvec);
    struct timeval times[2];
    times[0].tv_sec = times[1].tv_sec = ::time(nullptr) + 60;
    times[0].tv_usec = times[1].tv_usec = 0;
    ASSERT_EQ(0, ::utimes(full_path.c_str(), times));

    ASSERT_OK(datafile_gc(kTestDir, "", /*expired_seconds=*/3600, /*do_delete=*/true));
    EXPECT_TRUE(file_exist(orphan_delvec));

    ASSERT_OK(datafile_gc(kTestDir, "", /*expired_seconds=*/0, /*do_delete=*/true));
    EXPECT_FALSE(file_exist(orphan_delvec));
}

// Drop tablet local cache evicts active IDG .idx files (vacuum.cpp 1524-1528).
TEST_P(LakeVacuumTest, full_vacuum_drops_local_cache_for_active_idx) {
    constexpr int64_t kTabletId = 8003;

    auto meta = std::make_shared<TabletMetadataPB>();
    meta->set_id(kTabletId);
    meta->set_version(2);
    meta->set_prev_garbage_version(0);
    auto& ver = (*meta->mutable_idg_meta()->mutable_idgs())[5];
    auto* e = ver.add_entries();
    e->set_index_file("8003_active.idx");
    e->set_file_size(77);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(meta));

    std::vector<std::string> dropped;
    SyncPoint::GetInstance()->SetCallBack("drop_tablet_cache:drop_local_cache", [&](void* arg) {
        auto* path = reinterpret_cast<const std::string*>(arg);
        dropped.emplace_back(::starrocks::path_util::base_name(*path));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&] {
        SyncPoint::GetInstance()->ClearCallBack("drop_tablet_cache:drop_local_cache");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    drop_tablet_cache(_tablet_mgr.get(), kTabletId, 2);
    EXPECT_NE(std::find(dropped.begin(), dropped.end(), std::string("8003_active.idx")), dropped.end());
}

// A deadline that expires while walking the version chain must stop the walk early without
// deleting anything; the next run (no deadline pressure) completes normally.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_deadline_expired_mid_walk) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 20002,
            "version": 2,
            "prev_garbage_version": 0,
            "commit_time": 1687331159
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 20002,
            "version": 3,
            "prev_garbage_version": 2,
            "commit_time": 1687331160
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 20002,
            "version": 4,
            "prev_garbage_version": 3,
            "commit_time": 1687331161
        }
        )DEL")));

    // The first checks (request entry, first two walk iterations) observe a mocked clock
    // before the deadline, every later check observes one far past it, so the deadline
    // expires in the middle of the version chain walk.
    int64_t check_count = 0;
    SyncPoint::GetInstance()->SetCallBack("vacuum:check_deadline", [&](void* arg) {
        check_count++;
        *(int64_t*)arg = (check_count > 3) ? (int64_t{1} << 62) : 0;
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("vacuum:check_deadline");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(20002);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1687331162);
        request.set_min_active_txn_id(12344);
        vacuum(_tablet_mgr.get(), request, &response, /*deadline_ms=*/1);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(TStatusCode::TIMEOUT, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_GT(check_count, 3);
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_TRUE(file_exist(tablet_metadata_filename(20002, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(20002, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(20002, 4)));
    }

    SyncPoint::GetInstance()->ClearCallBack("vacuum:check_deadline");

    {
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(20002);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(1687331162);
        request.set_min_active_txn_id(12344);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(4, response.vacuumed_version());
        EXPECT_FALSE(file_exist(tablet_metadata_filename(20002, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(20002, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(20002, 4)));
    }
}

// A task that reaches the BE with less than 1/10 of the FE timeout window left must abort at the
// entry, before walking any metadata: the walk could not finish in the time remaining and would
// only end in a mid-walk timeout that advances nothing, so it should never start.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_deadline_window_too_small_to_start) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 20003,
            "version": 2,
            "prev_garbage_version": 0,
            "commit_time": 1687331159
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 20003,
            "version": 3,
            "prev_garbage_version": 2,
            "commit_time": 1687331160
        }
        )DEL")));

    // Pin the clock to a moment that is still before the real deadline (1000000) but inside the
    // minimum start window. With timeout_ms=600000 that window is min(5min, 600000/10)=60000ms, so
    // the entry brings the effective deadline forward to 940000 and 950000 >= 940000 fails fast,
    // even though the strict "now >= 1000000" test would not.
    int64_t check_count = 0;
    SyncPoint::GetInstance()->SetCallBack("vacuum:check_deadline", [&](void* arg) {
        check_count++;
        *(int64_t*)arg = 950000;
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("vacuum:check_deadline");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    VacuumRequest request;
    VacuumResponse response;
    request.add_tablet_ids(20003);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(1687331162);
    request.set_min_active_txn_id(12344);
    request.set_timeout_ms(600000);
    vacuum(_tablet_mgr.get(), request, &response, /*deadline_ms=*/1000000);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(TStatusCode::TIMEOUT, response.status().status_code()) << response.status().error_msgs(0);
    // Aborted at the entry: the version chain was never walked.
    EXPECT_EQ(1, check_count);
    EXPECT_EQ(0, response.vacuumed_files());
    EXPECT_TRUE(file_exist(tablet_metadata_filename(20003, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(20003, 3)));
}

// ===========================================================================
// Incremental (bounded, resumable) vacuum protocol.
//
// Selected by VacuumRequest.max_versions_per_round; each round commits the
// range carried in the request's vacuum_state (previous round's proposal),
// walks the prev_garbage_version chain for a bounded budget, and returns the
// next proposal in the response's vacuum_state. These tests drive the FE/BE
// round-trip directly by feeding a round's response state into the next
// request, and assert on the proposed [to_delete_low, to_delete_high) range,
// the next_propose_start_version resume cursor, and which per-tablet metadata
// files (non-bundle layout) the commit phase physically removed.
// ===========================================================================

// A fresh round proposes the full deletable band; the next round commits it (deleting the metadata
// below the retain floor) and re-proposes empty because the pass has drained.
TEST_P(LakeVacuumTest, test_incremental_propose_then_commit) {
    // Chain: v4 -> v3 -> v2 -> bottom(0), all committed long before the grace timestamp.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30001, "version": 2, "prev_garbage_version": 0, "commit_time": 1000 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30001, "version": 3, "prev_garbage_version": 2, "commit_time": 1001 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30001, "version": 4, "prev_garbage_version": 3, "commit_time": 1002 })DEL")));

    // Round 1: fresh round (empty vacuum_state) -- propose only, nothing is deleted.
    VacuumRequest propose_req;
    VacuumResponse propose_resp;
    propose_req.set_partition_id(3000);
    propose_req.set_min_retain_version(4);
    propose_req.set_grace_timestamp(4000000000);
    propose_req.set_max_versions_per_round(100);
    auto* info = propose_req.add_tablet_infos();
    info->set_tablet_id(30001);
    info->set_min_version(1);
    vacuum(_tablet_mgr.get(), propose_req, &propose_resp);
    ASSERT_TRUE(propose_resp.has_status());
    ASSERT_EQ(0, propose_resp.status().status_code()) << propose_resp.status().error_msgs(0);
    ASSERT_TRUE(propose_resp.has_vacuum_state());
    // Deletable band is [1, 4): everything strictly below the retain floor 4.
    EXPECT_EQ(1, propose_resp.vacuum_state().to_delete_low());
    EXPECT_EQ(4, propose_resp.vacuum_state().to_delete_high());
    EXPECT_EQ(0, propose_resp.vacuum_state().next_propose_start_version()); // chain bottom within budget
    EXPECT_EQ(4, propose_resp.vacuum_state().pass_start_version());         // fresh round establishes the floor
    EXPECT_EQ(0, propose_resp.vacuumed_files());                            // propose deletes nothing
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30001, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30001, 3)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30001, 4)));

    // Round 2: feed the proposal back as the range to commit. Commit deletes [1, 4); the re-proposal is
    // empty because the walk from the floor immediately hits the just-deleted versions (pass drained).
    VacuumRequest commit_req;
    VacuumResponse commit_resp;
    commit_req.set_partition_id(3000);
    commit_req.set_min_retain_version(4);
    commit_req.set_grace_timestamp(4000000000);
    commit_req.set_max_versions_per_round(100);
    commit_req.add_tablet_infos()->CopyFrom(*info);
    commit_req.mutable_vacuum_state()->CopyFrom(propose_resp.vacuum_state());
    vacuum(_tablet_mgr.get(), commit_req, &commit_resp);
    ASSERT_EQ(0, commit_resp.status().status_code()) << commit_resp.status().error_msgs(0);
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30001, 2)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30001, 3)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30001, 4))); // retain floor kept
    // Pass drained: re-proposal is empty.
    EXPECT_GE(commit_resp.vacuum_state().to_delete_low(), commit_resp.vacuum_state().to_delete_high());
    EXPECT_EQ(0, commit_resp.vacuum_state().next_propose_start_version());
}

// A single large prev_garbage_version hop (retain floor records prev_garbage 0, collapsing the whole
// range into one jump) must still be clamped to the per-round budget, with the remainder carried on the
// resume cursor -- otherwise one round would commit a range thousands of versions wide.
TEST_P(LakeVacuumTest, test_incremental_budget_width_clamp) {
    // Retain floor v10 points straight at the bottom: [1, 10) is one hop of width 9.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30002, "version": 10, "prev_garbage_version": 0, "commit_time": 1000 })DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_partition_id(3000);
    request.set_min_retain_version(10);
    request.set_grace_timestamp(4000000000);
    request.set_max_versions_per_round(3); // small budget
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(30002);
    info->set_min_version(1);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    ASSERT_TRUE(response.has_vacuum_state());
    // Band clamped to the budget: [10 - 3, 10) = [7, 10), width exactly max_versions_per_round.
    EXPECT_EQ(7, response.vacuum_state().to_delete_low());
    EXPECT_EQ(10, response.vacuum_state().to_delete_high());
    // Remainder carried on the resume cursor (proposed_low - 1), so the next round re-enters below the band.
    EXPECT_EQ(6, response.vacuum_state().next_propose_start_version());
    EXPECT_EQ(10, response.vacuum_state().pass_start_version());
}

// max_empty_walk_versions bounds the pre-anchor step-down (searching for the nearest existing version
// below the resume cursor). A resume cursor above a hole taller than the bound makes the tablet abstain
// (empty proposal); a bound wide enough to reach the real version below the hole anchors and proposes.
TEST_P(LakeVacuumTest, test_incremental_max_empty_walk_versions) {
    // Only v10 exists; a resume cursor at 20 sits above a 10-version hole [11, 20].
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30003, "version": 10, "prev_garbage_version": 0, "commit_time": 1000 })DEL")));

    auto make_resume_req = [&](int64_t empty_walk, VacuumRequest* req) {
        req->set_partition_id(3000);
        req->set_min_retain_version(100);
        req->set_grace_timestamp(4000000000);
        req->set_max_versions_per_round(100);
        req->set_max_empty_walk_versions(empty_walk);
        auto* info = req->add_tablet_infos();
        info->set_tablet_id(30003);
        info->set_min_version(1);
        // Resume round: cursor set, commit range empty (only propose).
        req->mutable_vacuum_state()->set_next_propose_start_version(20);
    };

    // Bound 3: steps 20->19->18->17 exhaust the budget before reaching v10 -- the tablet abstains.
    VacuumRequest narrow_req;
    VacuumResponse narrow_resp;
    make_resume_req(3, &narrow_req);
    vacuum(_tablet_mgr.get(), narrow_req, &narrow_resp);
    ASSERT_EQ(0, narrow_resp.status().status_code()) << narrow_resp.status().error_msgs(0);
    EXPECT_GE(narrow_resp.vacuum_state().to_delete_low(), narrow_resp.vacuum_state().to_delete_high())
            << "hole taller than max_empty_walk_versions should yield an empty proposal";

    // Bound 15: the step-down reaches v10 and anchors, so a band is proposed. max_version for a resume
    // round is resume_from + 1 = 21, and the anchored chain bottoms out at version 1.
    VacuumRequest wide_req;
    VacuumResponse wide_resp;
    make_resume_req(15, &wide_req);
    vacuum(_tablet_mgr.get(), wide_req, &wide_resp);
    ASSERT_EQ(0, wide_resp.status().status_code()) << wide_resp.status().error_msgs(0);
    EXPECT_EQ(1, wide_resp.vacuum_state().to_delete_low());
    EXPECT_EQ(21, wide_resp.vacuum_state().to_delete_high());
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30003, 10))); // propose deletes nothing
}

// When every version the walk reaches is still within the grace window, the round proposes nothing and
// deletes nothing (the whole partition range is the intersection across tablets, so one grace-blocked
// tablet zeroes the round).
TEST_P(LakeVacuumTest, test_incremental_grace_blocked) {
    // All versions committed AFTER the grace timestamp (commit_time 4e9 > grace 1000): none deletable.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30004, "version": 2, "prev_garbage_version": 0, "commit_time": 4000000000 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30004, "version": 3, "prev_garbage_version": 2, "commit_time": 4000000001 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30004, "version": 4, "prev_garbage_version": 3, "commit_time": 4000000002 })DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_partition_id(3000);
    request.set_min_retain_version(4);
    request.set_grace_timestamp(1000);
    request.set_max_versions_per_round(100);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(30004);
    info->set_min_version(1);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // Nothing proposed; every version retained.
    EXPECT_GE(response.vacuum_state().to_delete_low(), response.vacuum_state().to_delete_high());
    // The tablet anchored (read real versions) but every one is still within grace: this is a GENUINE
    // grace block, so the FE must wait -- grace_blocked is set. (Contrast the never-anchored case below.)
    EXPECT_TRUE(response.vacuum_state().grace_blocked());
    EXPECT_EQ(0, response.vacuumed_files());
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30004, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30004, 3)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30004, 4)));
}

// A never-anchored tablet -- its first version sits ABOVE the partition retain floor (a non-base index
// added late, or a cross-generation tablet) -- has no metadata at or below the floor, so a fresh walk
// anchors nothing. It is DRAINED, not grace-blocked: the round must still propose the OTHER tablets'
// garbage and report grace_blocked=false. Regression for the bug where grace_blocked was derived from
// nothing_to_delete, so a never-anchored tablet reported grace_blocked=true and livelocked the FE forever
// (the pass never advances -> the sibling tablet's real garbage is orphaned below the raised floor).
TEST_P(LakeVacuumTest, test_incremental_never_anchored_not_grace_blocked) {
    // Tablet A: real garbage chain v2 -> v3 -> v4 below the retain floor, all older than the grace timestamp.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30006, "version": 2, "prev_garbage_version": 0, "commit_time": 1002 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30006, "version": 3, "prev_garbage_version": 2, "commit_time": 1003 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30006, "version": 4, "prev_garbage_version": 3, "commit_time": 1004 })DEL")));
    // Tablet B: never-anchored -- its only metadata (v5) sits ABOVE the retain floor 4, so v4 and below
    // are all NotFound and the fresh walk anchors nothing.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30007, "version": 5, "prev_garbage_version": 0, "commit_time": 1005 })DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_partition_id(3000);
    request.set_min_retain_version(4);
    // Grace boundary above A's commit times -> A's versions below the floor are all deletable.
    request.set_grace_timestamp(4000000000);
    request.set_max_versions_per_round(100);
    auto* a = request.add_tablet_infos();
    a->set_tablet_id(30006);
    a->set_min_version(1);
    auto* b = request.add_tablet_infos();
    b->set_tablet_id(30007);
    b->set_min_version(1);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    const auto& state = response.vacuum_state();
    // B is drained, not grace-blocked: it does not zero the round.
    EXPECT_FALSE(state.grace_blocked());
    // A's garbage below the retain floor is proposed; the high end is the floor.
    EXPECT_LT(state.to_delete_low(), state.to_delete_high());
    EXPECT_EQ(4, state.to_delete_high());
}

// End-to-end drain: a long chain under a small per-round budget takes several propose/commit rounds
// (following the resume cursor) to reclaim everything below the retain floor. Driving the round-trip to
// convergence must delete every garbage version and keep only the floor.
TEST_P(LakeVacuumTest, test_incremental_multi_round_drain) {
    // Chain v6 -> v5 -> v4 -> v3 -> v2 -> bottom(0).
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30005, "version": 2, "prev_garbage_version": 0, "commit_time": 1002 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30005, "version": 3, "prev_garbage_version": 2, "commit_time": 1003 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30005, "version": 4, "prev_garbage_version": 3, "commit_time": 1004 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30005, "version": 5, "prev_garbage_version": 4, "commit_time": 1005 })DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30005, "version": 6, "prev_garbage_version": 5, "commit_time": 1006 })DEL")));

    VacuumStatePB state;    // empty -> first round is fresh
    int64_t pass_floor = 0; // the FE captures the pass retain floor on the fresh round and holds it constant
    bool drained = false;
    for (int round = 0; round < 20 && !drained; round++) {
        VacuumRequest request;
        VacuumResponse response;
        request.set_partition_id(3000);
        request.set_min_retain_version(6);
        request.set_grace_timestamp(4000000000);
        request.set_max_versions_per_round(2); // small budget -> multiple rounds
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(30005);
        info->set_min_version(1);
        // A fresh round is one whose walk starts from the top (no resume cursor carried in).
        bool fresh = (state.next_propose_start_version() == 0);
        request.mutable_vacuum_state()->CopyFrom(state);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        const auto& resp = response.vacuum_state();
        // Mirror the FE: the BE echoes pass_start_version only on a fresh round, so capture it there and
        // replay it on every resume round's commit (which validates pass_start_version >= delete-range high).
        if (fresh && resp.pass_start_version() > 0) {
            pass_floor = resp.pass_start_version();
        }
        state = resp;
        state.set_pass_start_version(pass_floor);
        // Drained once the round both proposes nothing and leaves no resume cursor.
        drained = state.to_delete_low() >= state.to_delete_high() && state.next_propose_start_version() == 0;
    }
    ASSERT_TRUE(drained) << "pass did not converge within the round budget";
    // Everything below the retain floor 6 reclaimed; only the floor remains.
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30005, 2)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30005, 3)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30005, 4)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30005, 5)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30005, 6)));
}

// A commit that reclaims a garbage version carrying shared segments must run the shared-file liveness scan:
// a shared file still referenced by a live rowset at the retain floor is spared; a shared file referenced only
// by the garbage version is deleted. Exercises the incremental commit's Step 2 (collect_alive_shared_files).
TEST_P(LakeVacuumTest, test_incremental_shared_file_cleanup) {
    const std::string kept = "0000000000030010_00000000-0000-0000-0000-00000000000a.dat";
    const std::string dropped = "0000000000030010_00000000-0000-0000-0000-00000000000b.dat";
    create_data_file(kept);
    create_data_file(dropped);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        { "id": 30010, "version": 1, "prev_garbage_version": 0, "commit_time": 1000 })DEL")));
    // v2 (garbage): both shared segments live here as compaction inputs.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 30010, "version": 2, "prev_garbage_version": 1, "commit_time": 1001,
            "compaction_inputs": [ { "data_size": 4096, "segment_metas": [
                { "filename": "0000000000030010_00000000-0000-0000-0000-00000000000a.dat", "shared": true },
                { "filename": "0000000000030010_00000000-0000-0000-0000-00000000000b.dat", "shared": true } ] } ]
        })DEL")));
    // v3 (retain floor): still references the "kept" shared segment in a live rowset.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 30010, "version": 3, "prev_garbage_version": 2, "commit_time": 1002,
            "rowsets": [ { "data_size": 4096, "segment_metas": [
                { "filename": "0000000000030010_00000000-0000-0000-0000-00000000000a.dat", "shared": true } ] } ]
        })DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_partition_id(3000);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(4000000000);
    request.set_max_versions_per_round(100);
    request.set_enable_shared_file_cleanup(true);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(30010);
    info->set_min_version(1);
    auto* vs = request.mutable_vacuum_state();
    vs->set_to_delete_low(2);
    vs->set_to_delete_high(3);
    vs->set_pass_start_version(3);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // "kept" is still referenced at the floor -> spared; "dropped" is garbage-only -> deleted; v2 meta gone.
    EXPECT_TRUE(file_exist(kept));
    EXPECT_FALSE(file_exist(dropped));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(30010, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(30010, 3)));
}

// The retain floor is a batch-publish hole on this tablet (no v3), but a materialized snapshot at v4 above it
// still references the shared segment. The liveness scan must step UP from the hole floor to v4 to find the
// live reference and spare the file (step-up "anchored" INFO path).
TEST_P(LakeVacuumTest, test_incremental_shared_stepup_anchored) {
    const std::string shared = "0000000000030020_00000000-0000-0000-0000-00000000000c.dat";
    create_data_file(shared);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 30020, "version": 2, "prev_garbage_version": 1, "commit_time": 1000,
            "compaction_inputs": [ { "data_size": 4096, "segment_metas": [
                { "filename": "0000000000030020_00000000-0000-0000-0000-00000000000c.dat", "shared": true } ] } ]
        })DEL")));
    // No version 3 -> the retain floor is a hole; v4 above it references the shared segment in a live rowset.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 30020, "version": 4, "prev_garbage_version": 1, "commit_time": 1002,
            "rowsets": [ { "data_size": 4096, "segment_metas": [
                { "filename": "0000000000030020_00000000-0000-0000-0000-00000000000c.dat", "shared": true } ] } ]
        })DEL")));

    VacuumRequest request;
    VacuumResponse response;
    request.set_partition_id(3000);
    request.set_min_retain_version(4);
    request.set_grace_timestamp(4000000000);
    request.set_max_versions_per_round(100);
    request.set_max_empty_walk_versions(5);
    request.set_enable_shared_file_cleanup(true);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(30020);
    info->set_min_version(1);
    auto* vs = request.mutable_vacuum_state();
    vs->set_to_delete_low(2);
    vs->set_to_delete_high(3);
    vs->set_pass_start_version(3);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // Step-up from hole floor 3 to materialized v4 finds the live reference -> shared file spared.
    EXPECT_TRUE(file_exist(shared));
}

// The retain floor is a hole and NO materialized snapshot exists within max_empty_walk_versions above it, so
// the liveness scan cannot resolve the tablet's references and abandons shared cleanup this round (clear),
// keeping all candidates (step-up "abandoned" WARNING/clear path).
TEST_P(LakeVacuumTest, test_incremental_shared_stepup_abandoned) {
    const std::string shared = "0000000000030021_00000000-0000-0000-0000-00000000000d.dat";
    create_data_file(shared);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 30021, "version": 2, "prev_garbage_version": 1, "commit_time": 1000,
            "compaction_inputs": [ { "data_size": 4096, "segment_metas": [
                { "filename": "0000000000030021_00000000-0000-0000-0000-00000000000d.dat", "shared": true } ] } ]
        })DEL")));
    // No version >= 3: the floor and everything within the step-up bound above it are holes.

    VacuumRequest request;
    VacuumResponse response;
    request.set_partition_id(3000);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(4000000000);
    request.set_max_versions_per_round(100);
    request.set_max_empty_walk_versions(2);
    request.set_enable_shared_file_cleanup(true);
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(30021);
    info->set_min_version(1);
    auto* vs = request.mutable_vacuum_state();
    vs->set_to_delete_low(2);
    vs->set_to_delete_high(3);
    vs->set_pass_start_version(3);
    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // No materialized snapshot within the bound -> shared cleanup abandoned, candidate kept.
    EXPECT_TRUE(file_exist(shared));
}

// FE sends a file-bundling partition's whole tablet set to one aggregator node, which holds few of its
// tablets. Every metadata read of the vacuum, on the legacy path and in both incremental phases, must
// resolve storage through the anchor tablet alone: resolving any other tablet would cost a StarMgr
// GetShard RPC on a real cluster. The provider below serves only the anchor from the partition
// directory, so a read that went through another tablet's location would also miss its metadata.
TEST_P(LakeVacuumTest, test_bundled_vacuum_resolves_only_the_anchor) {
    constexpr int64_t kAnchor = 31001;
    constexpr int64_t kOther = 31002;
    TabletSchemaPB schema;
    schema.set_id(31000);
    schema.set_keys_type(DUP_KEYS);
    for (int64_t version = 2; version <= 5; version++) {
        std::map<int64_t, TabletMetadataPB> bundle;
        for (int64_t tablet_id : {kAnchor, kOther}) {
            auto& metadata = bundle[tablet_id];
            metadata.set_id(tablet_id);
            metadata.set_version(version);
            metadata.set_prev_garbage_version(version == 2 ? 0 : version - 1);
            metadata.set_commit_time(1000 + version);
            metadata.mutable_schema()->CopyFrom(schema);
        }
        ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(bundle));
    }

    auto location_provider =
            std::make_shared<AnchorOnlyLocationProvider>(kTestDir, join_path(kTestDir, "unreachable"), kAnchor);
    auto old_location_provider = _tablet_mgr->TEST_set_location_provider(location_provider);
    DeferOp restore([&]() { _tablet_mgr->TEST_set_location_provider(std::move(old_location_provider)); });
    _tablet_mgr->prune_metacache();

    auto fill_request = [&](VacuumRequest* request, int64_t min_retain_version) {
        request->set_partition_id(31000);
        request->set_min_retain_version(min_retain_version);
        request->set_grace_timestamp(4000000000);
        request->set_enable_file_bundling(true);
        request->set_enable_shared_file_cleanup(true);
        for (int64_t tablet_id : {kAnchor, kOther}) {
            auto* info = request->add_tablet_infos();
            info->set_tablet_id(tablet_id);
            info->set_min_version(2);
        }
    };

    // Legacy one-shot path: version 3 is the retain boundary, so the bundle of version 2 is deleted.
    {
        VacuumRequest request;
        VacuumResponse response;
        fill_request(&request, 3);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));
    }

    // Incremental protocol: a propose round, then a commit round that deletes the bundles below 5.
    {
        VacuumRequest propose_req;
        VacuumResponse propose_resp;
        fill_request(&propose_req, 5);
        propose_req.set_max_versions_per_round(100);
        vacuum(_tablet_mgr.get(), propose_req, &propose_resp);
        ASSERT_EQ(0, propose_resp.status().status_code()) << propose_resp.status().error_msgs(0);
        EXPECT_EQ(5, propose_resp.vacuum_state().to_delete_high());

        VacuumRequest commit_req;
        VacuumResponse commit_resp;
        fill_request(&commit_req, 5);
        commit_req.set_max_versions_per_round(100);
        commit_req.mutable_vacuum_state()->CopyFrom(propose_resp.vacuum_state());
        vacuum(_tablet_mgr.get(), commit_req, &commit_resp);
        ASSERT_EQ(0, commit_resp.status().status_code()) << commit_resp.status().error_msgs(0);
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 3)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 4)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 5)));
    }

    auto outside = location_provider->resolved_outside_partition();
    EXPECT_TRUE(outside.empty()) << outside.size() << " resolutions outside the anchor, first: " << outside.front();
}

INSTANTIATE_TEST_SUITE_P(LakeVacuumTest, LakeVacuumTest,
                         ::testing::Values(VacuumTestArg{1}, VacuumTestArg{3}, VacuumTestArg{100}));

TEST(LakeVacuumTest2, test_delete_files_async) {
    delete_files_async({});

    ASSIGN_OR_ABORT(auto f1, fs::new_writable_file("test_vacuum_delete_files1.txt"));
    ASSIGN_OR_ABORT(auto f2, fs::new_writable_file("test_vacuum_delete_files2.txt"));
    ASSERT_OK(f1->append("111"));
    ASSERT_OK(f1->close());
    ASSERT_OK(f2->append("222"));
    ASSERT_OK(f2->close());

    delete_files_async({"test_vacuum_delete_files1.txt", "test_vacuum_delete_files2.txt"});
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    ASSERT_FALSE(fs::path_exist("test_vacuum_delete_files1.txt"));
    ASSERT_FALSE(fs::path_exist("test_vacuum_delete_files2.txt"));
}

TEST(LakeVacuumTest2, test_delete_files_callable) {
    auto future = delete_files_callable({});
    ASSERT_TRUE(future.valid());
    ASSERT_TRUE(future.get().ok());

    ASSIGN_OR_ABORT(auto f1, fs::new_writable_file("test_vacuum_delete_files_callable1.txt"));
    ASSIGN_OR_ABORT(auto f2, fs::new_writable_file("test_vacuum_delete_files_callable2.txt"));
    ASSERT_OK(f1->append("111"));
    ASSERT_OK(f1->close());
    ASSERT_OK(f2->append("222"));
    ASSERT_OK(f2->close());

    auto future2 =
            delete_files_callable({"test_vacuum_delete_files_callable1.txt", "test_vacuum_delete_files_callable2.txt"});
    ASSERT_TRUE(future2.valid());
    ASSERT_TRUE(future2.get().ok());
    ASSERT_FALSE(fs::path_exist("test_vacuum_delete_files_callable1.txt"));
    ASSERT_FALSE(fs::path_exist("test_vacuum_delete_files_callable2.txt"));
}

TEST(LakeVacuumTest2, test_delete_files_thread_pool_full) {
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto future = delete_files_callable({"any_non_exist_file"});
    ASSERT_TRUE(future.valid());
    ASSERT_EQ(TStatusCode::SERVICE_UNAVAILABLE, future.get().code());

    delete_files_async({"any_non_exist_file"});
}

TEST(LakeVacuumTest2, test_delete_files_retry) {
    WritableFileOptions options;
    options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto f1, fs::new_writable_file(options, "test_vacuum_delete_files_retry.txt"));
    ASSERT_OK(f1->append("111"));
    ASSERT_OK(f1->close());

    int attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [&](void* arg) {
        if (attempts++ < 2) {
            auto st = (Status*)arg;
            EXPECT_TRUE(st->ok()) << *st;
            st->update(Status::InternalError("Reduce your request rate"));
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto future = delete_files_callable({"test_vacuum_delete_files_retry.txt"});
    ASSERT_TRUE(future.valid());
    ASSERT_TRUE(future.get().ok());
    ASSERT_FALSE(fs::path_exist("test_vacuum_delete_files_retry.txt"));
    EXPECT_GT(attempts, 1);
}

TEST(LakeVacuumTest2, test_delete_files_retry2) {
    WritableFileOptions options;
    options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    std::string testFile("test_vacuum_delete_files_retry2.txt");
    ASSIGN_OR_ABORT(auto f1, fs::new_writable_file(options, testFile));
    ASSERT_OK(f1->append("111"));
    ASSERT_OK(f1->close());

    auto backup = config::lake_vacuum_retry_pattern.value();
    config::lake_vacuum_retry_pattern = ""; // Disable retry
    DeferOp defer0([&]() { config::lake_vacuum_retry_pattern = backup; });

    int attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [&](void* arg) {
        auto st = (Status*)arg;
        EXPECT_TRUE(st->ok()) << *st;
        st->update(Status::InternalError("Reduce your request rate"));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        attempts++;
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
        SyncPoint::GetInstance()->DisableProcessing();
        fs::delete_file(testFile);
    });

    auto future2 = delete_files_callable({testFile});
    ASSERT_TRUE(future2.valid());
    ASSERT_FALSE(future2.get().ok());
    ASSERT_TRUE(fs::path_exist(testFile));
    EXPECT_EQ(0, attempts);
}

TEST(LakeVacuumTest2, test_delete_files_retry3) {
    WritableFileOptions options;
    options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    std::string testFile("test_vacuum_delete_files_retry3.txt");
    ASSIGN_OR_ABORT(auto f1, fs::new_writable_file(options, testFile));
    ASSERT_OK(f1->append("111"));
    ASSERT_OK(f1->close());

    auto backup = config::lake_vacuum_retry_max_attempts;
    config::lake_vacuum_retry_max_attempts = 0; // Disable retry
    DeferOp defer0([&]() { config::lake_vacuum_retry_max_attempts = backup; });

    int attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [&](void* arg) {
        auto st = (Status*)arg;
        EXPECT_TRUE(st->ok()) << *st;
        st->update(Status::InternalError("Reduce your request rate"));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        attempts++;
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
        SyncPoint::GetInstance()->DisableProcessing();
        fs::delete_file(testFile);
    });

    auto future = delete_files_callable({testFile});
    ASSERT_TRUE(future.valid());
    ASSERT_FALSE(future.get().ok());
    ASSERT_TRUE(fs::path_exist(testFile));
    EXPECT_EQ(0, attempts);
}

TEST(LakeVacuumTest2, test_delete_files_retry4) {
    WritableFileOptions options;
    options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto f1, fs::new_writable_file(options, "test_vacuum_delete_files_retry.txt"));
    ASSERT_OK(f1->append("111"));
    ASSERT_OK(f1->close());

    int attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_file", [&](void* arg) {
        if (attempts++ < 2) {
            auto st = (Status*)arg;
            EXPECT_TRUE(st->ok()) << *st;
            st->update(Status::ResourceBusy(""));
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_file");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto future = delete_files_callable({"test_vacuum_delete_files_retry.txt"});
    ASSERT_TRUE(future.valid());
    ASSERT_TRUE(future.get().ok());
    ASSERT_FALSE(fs::path_exist("test_vacuum_delete_files_retry.txt"));
    EXPECT_GT(attempts, 1);
}

TEST(LakeVacuumTest2, test_calculate_retry_delay_jitter) {
    // Pure helper: no global config dependency. All knobs passed in.
    const int64_t base = 100;
    const int64_t max_retries = 5;
    const int64_t cap = base * (1L << max_retries); // = 3200
    constexpr int kSamples = 200;

    // 1. First call: last_delay = base. Window is [base, min(cap, base*3)] = [100, 300].
    {
        std::set<int64_t> observed;
        for (int i = 0; i < kSamples; ++i) {
            int64_t delay = calculate_retry_delay(base, base, max_retries);
            EXPECT_GE(delay, base) << "delay=" << delay;
            EXPECT_LE(delay, std::min(cap, base * 3)) << "delay=" << delay;
            observed.insert(delay);
        }
        EXPECT_GT(observed.size(), 1U) << "first-call jitter inactive";
    }

    // 2. Cap clamping: once last_delay * 3 exceeds cap, delays must not exceed cap.
    {
        int64_t large_last = cap; // last_delay already at cap
        std::set<int64_t> observed;
        for (int i = 0; i < kSamples; ++i) {
            int64_t delay = calculate_retry_delay(large_last, base, max_retries);
            EXPECT_GE(delay, base);
            EXPECT_LE(delay, cap) << "cap not enforced, delay=" << delay;
            observed.insert(delay);
        }
        EXPECT_GT(observed.size(), 1U) << "cap-clamped jitter inactive";
    }

    // 3. Simulated retry chain: feed last_delay back; every step stays in [base, cap].
    {
        int64_t last_delay = base;
        for (int step = 0; step < 20; ++step) {
            last_delay = calculate_retry_delay(last_delay, base, max_retries);
            EXPECT_GE(last_delay, base) << "step=" << step;
            EXPECT_LE(last_delay, cap) << "step=" << step;
        }
    }
}

TEST_P(LakeVacuumTest, test_vacuum_bundle_metadata) {
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat");

    auto t600_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 600,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t601_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 601,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t600_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t601_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t600_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        },
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t601_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"
                        },
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"
                        }
                    ]
                }
            ]
        }
        )DEL");

    TabletSchemaPB schema_pb1;
    {
        schema_pb1.set_id(0);
        schema_pb1.set_num_short_key_columns(1);
        schema_pb1.set_keys_type(DUP_KEYS);
    }
    // create SharedTabletMetadata
    std::map<int64_t, TabletMetadataPB> tablet_metas_v1;
    t600_v1->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v1[600] = *t600_v1;
    tablet_metas_v1[601] = *t601_v1;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v1));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    t600_v2->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v2[600] = *t600_v2;
    tablet_metas_v2[601] = *t601_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v3;
    t600_v3->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v3[600] = *t600_v3;
    tablet_metas_v3[601] = *t601_v3;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v3));
    auto* metacache = _tablet_mgr->metacache();
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 1)),
                                     t600_v1);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(601, 1)),
                                     t601_v1);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 2)),
                                     t600_v2);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(601, 2)),
                                     t601_v2);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 3)),
                                     t600_v3);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(601, 3)),
                                     t601_v3);

    int64_t grace_timestamp = 1687331159;

    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_file_modified_time", [=](void* arg) {
        *(uint64_t*)arg = grace_timestamp; // modification time of version 3 tablet metadata
    });

    SyncPoint::GetInstance()->EnableProcessing();

    // No file will be deleted
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(grace_timestamp);
        request.set_min_active_txn_id(12345);
        request.set_enable_file_bundling(true);
        request.set_enable_shared_file_cleanup(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // The grace period stopped every tablet from advancing, so the partition-level version range is
        // empty and vacuum must not speculatively delete each tablet's version-1 metadata.
        EXPECT_EQ(0, response.vacuumed_files());
        // The size of deleted metadata files is not counted in vacuumed_file_size.
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 1)));
        // version 2 is the last version created before "grace_timestamp", should be retained
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }

    // tablet metadata of version 1, 2 will be deleted.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        request.set_min_retain_version(3);
        // Now version 3 becomes the last version created before grace_timestamp, version 1/2 can be
        // deleted
        request.set_grace_timestamp(grace_timestamp + 1);
        request.set_min_active_txn_id(12345);
        request.set_enable_file_bundling(true);
        request.set_enable_shared_file_cleanup(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(4, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }

    SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_file_modified_time");
    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_P(LakeVacuumTest, test_vacuum_shared_data_files) {
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");
    create_data_file("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat");
    TabletSchemaPB schema_pb1;
    {
        schema_pb1.set_id(0);
        schema_pb1.set_num_short_key_columns(1);
        schema_pb1.set_keys_type(DUP_KEYS);
    }

    auto t600_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 600,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t601_v1 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 601,
        "version": 1,
        "rowsets": []
        }
        )DEL");

    auto t600_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t601_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t600_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                }
            ]
        }
        )DEL");

    auto t601_v3 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 3,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                }
            ]
        }
        )DEL");
    // after compaction
    auto t600_v4 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 600,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 0
                        }
                    ]
                }
            ],
            "prev_garbage_version": 3
        }
        )DEL");

    auto t601_v4 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 601,
            "version": 4,
            "rowsets": [
                {
                    "data_size": 8192,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"
                        }
                    ]
                }
            ],
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                },
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat",
                            "bundle_file_offset": 4096
                        }
                    ]
                }
            ]
        }
        )DEL");

    // create SharedTabletMetadata
    std::map<int64_t, TabletMetadataPB> tablet_metas_v1;
    t600_v1->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v1[600] = *t600_v1;
    tablet_metas_v1[601] = *t601_v1;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v1));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    t600_v2->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v2[600] = *t600_v2;
    tablet_metas_v2[601] = *t601_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));
    std::map<int64_t, TabletMetadataPB> tablet_metas_v3;
    t600_v3->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v3[600] = *t600_v3;
    tablet_metas_v3[601] = *t601_v3;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v3));
    auto* metacache = _tablet_mgr->metacache();
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 1)),
                                     t600_v1);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(601, 1)),
                                     t601_v1);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 2)),
                                     t600_v2);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(601, 2)),
                                     t601_v2);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(600, 3)),
                                     t600_v3);
    metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(601, 3)),
                                     t601_v3);

    int64_t grace_timestamp = 1687331159;

    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_file_modified_time", [=](void* arg) {
        *(uint64_t*)arg = grace_timestamp; // modification time of version 3 tablet metadata
    });

    SyncPoint::GetInstance()->EnableProcessing();

    // No file will be deleted
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(grace_timestamp);
        request.set_min_active_txn_id(12345);
        request.set_enable_file_bundling(true);
        request.set_enable_shared_file_cleanup(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // The grace period stopped every tablet from advancing, so the partition-level version range is
        // empty and vacuum must not speculatively delete each tablet's version-1 metadata.
        EXPECT_EQ(0, response.vacuumed_files());
        // The size of deleted metadata files is not counted in vacuumed_file_size.
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 1)));
        // version 2 is the last version created before "grace_timestamp", should be retained
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
    }

    // tablet metadata of version 1, 2 will be deleted.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        request.set_min_retain_version(3);
        // Now version 3 becomes the last version created before grace_timestamp, version 1/2 can be
        // deleted
        request.set_grace_timestamp(grace_timestamp + 1);
        request.set_min_active_txn_id(12345);
        request.set_enable_file_bundling(true);
        request.set_enable_shared_file_cleanup(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(4, response.vacuumed_files());
        EXPECT_EQ(0, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 3)));

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
    }

    // after compaction
    std::map<int64_t, TabletMetadataPB> tablet_metas_v4;
    t600_v4->mutable_schema()->CopyFrom(schema_pb1);
    tablet_metas_v4[600] = *t600_v4;
    tablet_metas_v4[601] = *t601_v4;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v4));

    // shared cleanup is false, shared files will not be deleted.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        TabletInfoPB tablet_info1;
        tablet_info1.set_tablet_id(600);
        tablet_info1.set_min_version(3);
        TabletInfoPB tablet_info2;
        tablet_info2.set_tablet_id(601);
        tablet_info2.set_min_version(3);
        request.add_tablet_infos()->CopyFrom(tablet_info1);
        request.add_tablet_infos()->CopyFrom(tablet_info2);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(grace_timestamp + 1);
        request.set_min_active_txn_id(12345);
        // If shared cleanup is false, we need to clear the shared_file_deleter.
        request.set_enable_shared_file_cleanup(false);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }

    // shared files will be deleted.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(true);
        request.add_tablet_ids(600);
        request.add_tablet_ids(601);
        TabletInfoPB tablet_info1;
        tablet_info1.set_tablet_id(600);
        tablet_info1.set_min_version(3);
        TabletInfoPB tablet_info2;
        tablet_info2.set_tablet_id(601);
        tablet_info2.set_min_version(3);
        request.add_tablet_infos()->CopyFrom(tablet_info1);
        request.add_tablet_infos()->CopyFrom(tablet_info2);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(grace_timestamp + 1);
        request.set_min_active_txn_id(12345);
        request.set_enable_file_bundling(true);
        request.set_enable_shared_file_cleanup(true);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(7, response.vacuumed_files());
        EXPECT_EQ(16384, response.vacuumed_file_size());

        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(0, 3)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(0, 4)));

        EXPECT_FALSE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"));
        EXPECT_FALSE(file_exist("00000000000259e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1e.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat"));
        EXPECT_TRUE(file_exist("00000000000259e4_a542395a-bff5-48a7-a3a7-2ed05691b58d.dat"));
    }

    SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_file_modified_time");
    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup) {
    const std::string compaction_file = "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    const std::string orphan_file = "00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat";
    create_data_file(compaction_file);
    create_data_file(orphan_file);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 700,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 700,
            "version": 2,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "orphan_files": [
                {
                    "name": "00000000000159e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat",
                    "size": 4096,
                    "shared": true
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info;
    tablet_info.set_tablet_id(700);
    tablet_info.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(compaction_file));
    EXPECT_FALSE(file_exist(orphan_file));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_without_file_bundling) {
    const std::string shared_file = "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2f1d.dat";
    create_data_file(shared_file);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 705,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 705,
        "version": 2,
        "prev_garbage_version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 705,
            "version": 3,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2f1d.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info;
    tablet_info.set_tablet_id(705);
    tablet_info.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_file_bundling(false);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(tablet_metadata_filename(705, 1)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(705, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(705, 3)));
    EXPECT_FALSE(file_exist(shared_file));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_without_bundling_flag) {
    const std::string shared_file = "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2f2d.dat";
    create_data_file(shared_file);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 706,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 706,
        "version": 2,
        "prev_garbage_version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 706,
            "version": 3,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2f2d.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 2
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info;
    tablet_info.set_tablet_id(706);
    tablet_info.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(tablet_metadata_filename(706, 1)));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(706, 2)));
    EXPECT_TRUE(file_exist(tablet_metadata_filename(706, 3)));
    EXPECT_FALSE(file_exist(shared_file));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_keep_referenced) {
    const std::string shared_file = "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    create_data_file(shared_file);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 710,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 710,
            "version": 2,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 711,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 711,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000159e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                            "shared": true
                        }
                    ]
                }
            ]
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info_710;
    tablet_info_710.set_tablet_id(710);
    tablet_info_710.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info_710);
    TabletInfoPB tablet_info_711;
    tablet_info_711.set_tablet_id(711);
    tablet_info_711.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info_711);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_TRUE(file_exist(shared_file));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_reference_scan) {
    const std::string shared_segment = "00000000000000a1_44444444-4444-4444-4444-444444444444.dat";
    const std::string shared_del = "00000000000000a2_55555555-5555-5555-5555-555555555555.del";
    create_data_file(shared_segment);
    create_data_file(shared_del);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 720,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 720,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "del_files": [
                        {
                            "name": "00000000000000a4_77777777-7777-7777-7777-777777777777.del",
                            "shared": true
                        }
                    ],
                    "segment_metas": [
                        {
                            "filename": "00000000000000a3_66666666-6666-6666-6666-666666666666.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 1,
                        "value": {
                            "name": "00000000000000a5_88888888-8888-8888-8888-888888888888.delvec",
                            "shared": true
                        }
                    }
                ]
            },
            "dcg_meta": {
                "dcgs": [
                    {
                        "key": 1,
                        "value": {
                            "column_files": [
                                "00000000000000a6_99999999-9999-9999-9999-999999999999.cols"
                            ],
                            "shared_files": [
                                true
                            ]
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.sst",
                        "shared": true
                    }
                ]
            },
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "del_files": [
                        {
                            "name": "00000000000000a2_55555555-5555-5555-5555-555555555555.del",
                            "shared": true
                        }
                    ],
                    "segment_metas": [
                        {
                            "filename": "00000000000000a1_44444444-4444-4444-4444-444444444444.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info;
    tablet_info.set_tablet_id(720);
    tablet_info.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(shared_segment));
    EXPECT_FALSE(file_exist(shared_del));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_skip_bundle_range) {
    const std::string shared_segment = "00000000000000b1_66666666-6666-6666-6666-666666666666.dat";
    create_data_file(shared_segment);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 730,
            "version": 3,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000000b1_66666666-6666-6666-6666-666666666666.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 731,
        "version": 1
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 731,
        "version": 3,
        "rowsets": []
        }
        )DEL")));

    TabletSchemaPB schema_pb;
    schema_pb.set_id(0);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);

    auto t730_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 730,
        "version": 2,
        "rowsets": []
        }
        )DEL");
    t730_v2->mutable_schema()->CopyFrom(schema_pb);
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[730] = *t730_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info_730;
    tablet_info_730.set_tablet_id(730);
    tablet_info_730.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info_730);
    TabletInfoPB tablet_info_731;
    tablet_info_731.set_tablet_id(731);
    tablet_info_731.set_min_version(2);
    request.add_tablet_infos()->CopyFrom(tablet_info_731);
    request.set_min_retain_version(3);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(shared_segment));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_bundle_meta_read_and_missing_meta) {
    const std::string shared_segment = "00000000000000c1_77777777-7777-7777-7777-777777777777.dat";
    create_data_file(shared_segment);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 740,
            "version": 2,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000000c1_77777777-7777-7777-7777-777777777777.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    TabletSchemaPB schema_pb;
    schema_pb.set_id(0);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);
    auto t740_v2 = json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 740,
        "version": 2,
        "rowsets": []
        }
        )DEL");
    t740_v2->mutable_schema()->CopyFrom(schema_pb);
    std::map<int64_t, TabletMetadataPB> tablet_metas_v2;
    tablet_metas_v2[740] = *t740_v2;
    ASSERT_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas_v2));

    std::string meta_dir = join_path(kTestDir, kMetadataDirectoryName);
    std::string broken_meta = join_path(meta_dir, tablet_metadata_filename(0, 0xabc402));
    std::string broken_single_meta = join_path(meta_dir, tablet_metadata_filename(742, 0xabc403));
    DeferOp cleanup_symlink_files([&]() {
        (void)FileSystem::Default()->delete_file(broken_meta);
        (void)FileSystem::Default()->delete_file(broken_single_meta);
    });
    auto delete_status = FileSystem::Default()->delete_file(broken_meta);
    if (!delete_status.ok() && !delete_status.is_not_found()) {
        ASSERT_OK(delete_status);
    }
    ASSERT_EQ(0, symlink("missing_target", broken_meta.c_str()));
    delete_status = FileSystem::Default()->delete_file(broken_single_meta);
    if (!delete_status.ok() && !delete_status.is_not_found()) {
        ASSERT_OK(delete_status);
    }
    ASSERT_EQ(0, symlink("missing_target", broken_single_meta.c_str()));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info_740;
    tablet_info_740.set_tablet_id(740);
    tablet_info_740.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info_740);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(shared_segment));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_scan_error) {
    const std::string shared_segment = "00000000000000d1_88888888-8888-8888-8888-888888888888.dat";
    create_data_file(shared_segment);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 750,
            "version": 2,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000000d1_88888888-8888-8888-8888-888888888888.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    std::string meta_dir = join_path(kTestDir, kMetadataDirectoryName);
    std::string corrupt_bundle_meta = join_path(meta_dir, tablet_metadata_filename(0, 2));
    ASSIGN_OR_ABORT(auto f, FileSystem::Default()->new_writable_file(corrupt_bundle_meta));
    ASSERT_OK(f->append("corrupted"));
    ASSERT_OK(f->close());

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info;
    tablet_info.set_tablet_id(750);
    tablet_info.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1000000);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(shared_segment));
}

TEST_P(LakeVacuumTest, test_vacuum_shared_file_cleanup_skip_new_txn) {
    const std::string shared_segment = "00000000000000f1_99999999-9999-9999-9999-999999999999.dat";
    create_data_file(shared_segment);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 760,
            "version": 2,
            "compaction_inputs": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000000f1_99999999-9999-9999-9999-999999999999.dat",
                            "shared": true
                        }
                    ]
                }
            ],
            "prev_garbage_version": 1
        }
        )DEL")));

    VacuumRequest request;
    VacuumResponse response;
    TabletInfoPB tablet_info;
    tablet_info.set_tablet_id(760);
    tablet_info.set_min_version(1);
    request.add_tablet_infos()->CopyFrom(tablet_info);
    request.set_min_retain_version(2);
    request.set_grace_timestamp(::time(nullptr) + 10);
    request.set_min_active_txn_id(1);
    request.set_enable_shared_file_cleanup(true);
    request.set_delete_txn_log(false);

    vacuum(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    EXPECT_FALSE(file_exist(shared_segment));
}

TEST_P(LakeVacuumTest, test_garbage_file_check) {
    create_data_file("00000000000359e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat");
    create_data_file("00000000000359e4_a542395a-bff5-48a7-a3a7-2ed05691b58c.dat");

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 800,
        "version": 1
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 800,
            "version": 2,
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "00000000000359e4_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"
                        }
                    ]
                }
            ]
        }
        )DEL")));

    auto res = garbage_file_check(kTestDir);
    ASSERT_TRUE(res.ok()) << res.status();
    EXPECT_EQ(1, res.value());
}

// Test for the fix that skips deleting txnlog files for tablets being deleted
TEST_P(LakeVacuumTest, test_delete_tablets_skip_txnlog_files_for_deleted_tablets) {
    // Create data files referenced by different tablets
    create_data_file("00000000001359e4_tablet1_file.dat");
    create_data_file("00000000002359e4_tablet2_file.dat");
    create_data_file("00000000003359e4_tablet3_file.dat");

    // Create combined txn log containing multiple tablets
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
                {
                    "tablet_id": 1000,
                    "txn_id": 5000,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000001359e4_tablet1_file.dat"
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 1001,
                    "txn_id": 5000,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000002359e4_tablet2_file.dat"
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 1002,
                    "txn_id": 5000,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000003359e4_tablet3_file.dat"
                                }
                            ]
                        }
                    }
                }
            ]
        }
        )DEL")));

    // Verify combined txn log and all data files exist
    EXPECT_TRUE(file_exist(combined_txn_log_filename(5000)));
    EXPECT_TRUE(file_exist("00000000001359e4_tablet1_file.dat"));
    EXPECT_TRUE(file_exist("00000000002359e4_tablet2_file.dat"));
    EXPECT_TRUE(file_exist("00000000003359e4_tablet3_file.dat"));

    {
        // Delete only tablets 1000 and 1001, leaving 1002 alive
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(1000);
        request.add_tablet_ids(1001);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Combined txn log should still exist because tablet 1002 is alive
        EXPECT_TRUE(file_exist(combined_txn_log_filename(5000)));

        // Files for deleted tablets (1000, 1001) should be deleted
        // But file for alive tablet (1002) should be preserved
        // Note: The fix ensures that delete_files_under_txnlog is NOT called for tablets being deleted
        // So files for tablets 1000 and 1001 should actually be preserved
        // because they are in the deletion list
        EXPECT_FALSE(file_exist("00000000001359e4_tablet1_file.dat"));
        EXPECT_FALSE(file_exist("00000000002359e4_tablet2_file.dat"));
        EXPECT_TRUE(file_exist("00000000003359e4_tablet3_file.dat"));
    }

    {
        // Now delete the remaining tablet 1002
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(1000);
        request.add_tablet_ids(1001);
        request.add_tablet_ids(1002);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Now combined txn log should be deleted since all tablets are deleted
        EXPECT_FALSE(file_exist(combined_txn_log_filename(5000)));

        // All data files should be deleted now
        EXPECT_FALSE(file_exist("00000000001359e4_tablet1_file.dat"));
        EXPECT_FALSE(file_exist("00000000002359e4_tablet2_file.dat"));
        EXPECT_FALSE(file_exist("00000000003359e4_tablet3_file.dat"));
    }
}

// The reported data loss: a reshard-consumed tablet whose own metadata has already been vacuumed away
// keeps only a txn log, so BE cannot tell it was range-distributed and used to delete the data files that
// log references -- files the split children are still reading. FE knows from the table definition and
// says so, which is what has to stop the deletion now.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_keeps_txnlog_data_when_fe_says_range) {
    const std::string shared = "00000000011259e4_33dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    create_data_file(shared);

    // Tablet 900 has NO metadata left -- only a lingering split txn log referencing the shared file.
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 900,
            "txn_id": 7000,
            "op_write": {
                "rowset": {
                    "segment_metas": [
                        {"filename": "00000000011259e4_33dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"}
                    ]
                }
            }
        }
        )DEL")));

    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(900);
    request.set_is_range_distribution(true);
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    // The data file survives; the txn log itself belongs to the dropped tablet and goes.
    EXPECT_TRUE(file_exist(shared));
    EXPECT_FALSE(file_exist(txn_log_filename(900, 7000)));
}

// Same shape, but the table is not range-distributed: the data must still be deleted, so the new flag
// cannot be a blanket "keep everything".
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_deletes_txnlog_data_when_fe_says_not_range) {
    const std::string owned = "00000000011459e4_77dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    create_data_file(owned);

    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 900,
            "txn_id": 7001,
            "op_write": {
                "rowset": {
                    "segment_metas": [
                        {"filename": "00000000011459e4_77dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"}
                    ]
                }
            }
        }
        )DEL")));

    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(900);
    request.set_is_range_distribution(false);
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    EXPECT_FALSE(file_exist(owned));
    EXPECT_FALSE(file_exist(txn_log_filename(900, 7001)));
}

TEST_P(LakeVacuumTest, test_delete_tablets_statement_vlog_group) {
    const std::vector<std::string> files = {"00000000011659e4_99dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                            "00000000011759e4_aadc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"};
    for (bool is_range : {false, true}) {
        TxnLogVector logs;
        for (const auto& file : files) {
            create_data_file(file);
            auto log = std::make_shared<TxnLog>();
            log->set_tablet_id(900);
            log->set_txn_id(7002);
            log->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(file);
            logs.emplace_back(std::move(log));
        }
        ASSERT_OK(_tablet_mgr->put_txn_vlog_group(logs, 10));
        ASSERT_TRUE(file_exist(txn_vlog_group_filename(900, 10)));

        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(900);
        request.set_is_range_distribution(is_range);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
        EXPECT_FALSE(file_exist(txn_vlog_group_filename(900, 10)));
        for (const auto& file : files) {
            EXPECT_EQ(is_range, file_exist(file));
        }
    }
}

// A retry that straddled a writer-flag change can leave a damaged version log next to a valid one in the other
// format. Whichever of the two is damaged, the drop deletes it without reading it, walks the valid one, and
// succeeds. With both damaged nothing names the data files, so the drop fails and deletes nothing.
TEST_P(LakeVacuumTest, test_delete_tablets_damaged_vlog_next_to_valid_counterpart) {
    // Damaged files fail as written, without dropping cached blocks and reading them again.
    ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, false);
    const int64_t tablet_id = 901;
    const int64_t version = 10;
    const auto legacy = txn_vlog_filename(tablet_id, version);
    const auto group = txn_vlog_group_filename(tablet_id, version);
    const std::vector<std::string> files = {"00000000011859e4_badc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat",
                                            "00000000011959e4_cadc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"};
    // Writes the two statements' version log in both formats, then overwrites the |damaged| files.
    auto put_version_logs = [&](const std::vector<std::string>& damaged) {
        TxnLogVector statements;
        auto merged = std::make_shared<TxnLog>();
        merged->set_tablet_id(tablet_id);
        merged->set_txn_id(7003);
        for (const auto& file : files) {
            // A range-distributed drop keeps the data files of the round before.
            if (!file_exist(file)) {
                create_data_file(file);
            }
            auto log = std::make_shared<TxnLog>();
            log->set_tablet_id(tablet_id);
            log->set_txn_id(7003);
            log->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(file);
            statements.emplace_back(std::move(log));
            merged->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(file);
        }
        ASSERT_OK(_tablet_mgr->put_txn_vlog_group(statements, version));
        ASSERT_OK(_tablet_mgr->put_txn_vlog(merged, version));
        ASSERT_TRUE(file_exist(group));
        ASSERT_TRUE(file_exist(legacy));
        for (const auto& name : damaged) {
            WritableFileOptions opts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
            ASSIGN_OR_ABORT(auto writer, FileSystem::Default()->new_writable_file(
                                                 opts, join_path(join_path(kTestDir, kTxnLogDirectoryName), name)));
            ASSERT_OK(writer->append("damaged"));
            ASSERT_OK(writer->close());
        }
    };
    auto drop = [&](bool is_range) {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(tablet_id);
        request.set_is_range_distribution(is_range);
        delete_tablets(_tablet_mgr.get(), request, &response);
        EXPECT_TRUE(response.has_status());
        return response.status().status_code();
    };

    for (bool is_range : {false, true}) {
        for (const auto& damaged : {group, legacy}) {
            SCOPED_TRACE(damaged + (is_range ? " range" : " non-range"));
            ASSERT_NO_FATAL_FAILURE(put_version_logs({damaged}));
            ASSERT_EQ(0, drop(is_range));
            EXPECT_FALSE(file_exist(group));
            EXPECT_FALSE(file_exist(legacy));
            // A range-distributed tablet keeps its data files: the tablets of a reshard may still read them.
            for (const auto& file : files) {
                EXPECT_EQ(is_range, file_exist(file)) << file;
            }
        }
    }

    ASSERT_NO_FATAL_FAILURE(put_version_logs({group, legacy}));
    EXPECT_NE(0, drop(false));
    EXPECT_TRUE(file_exist(group));
    EXPECT_TRUE(file_exist(legacy));
    for (const auto& file : files) {
        EXPECT_TRUE(file_exist(file)) << file;
    }
}

// An older FE does not send the field at all. BE then falls back to what it did before: the answer comes
// from the dropped tablet's own metadata, and a tablet that still carries a range keeps its data.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_tablets_absent_flag_falls_back_to_metadata) {
    const std::string shared = "00000000011559e4_88dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    create_data_file(shared);

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 900,
            "version": 2,
            "range": {},
            "rowsets": [
                {"segment_metas": [{"filename": "00000000011559e4_88dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat"}]}
            ]
        }
        )DEL")));

    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(900);
    // is_range_distribution deliberately not set.
    delete_tablets(_tablet_mgr.get(), request, &response);
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    EXPECT_TRUE(file_exist(shared));
    EXPECT_FALSE(file_exist(tablet_metadata_filename(900, 2)));
}

TEST_P(LakeVacuumTest, test_delete_range_distribution_tablets_skip_metadata_data_files) {
    // Simulate deleting old range distribution tablets after tablet split.
    // The latest metadata contains data files (segments, delvecs, sstables, del files, dcg files)
    // that may be shared with new split tablets. All data files should be retained for range
    // distribution tablets; they will be cleaned up by new tablets' regular vacuum.
    const std::string segment1 = "0000000000f659e4_66666666-6666-6666-6666-6666666666f1.dat";
    const std::string segment2 = "0000000000f759e4_77777777-7777-7777-7777-7777777777g1.dat";
    const std::string delvec1 = "0000000000f659e4_66666666-6666-6666-6666-6666666666f2.delvec";
    const std::string sstable1 = "0000000000f659e4_66666666-6666-6666-6666-6666666666f3.sst";
    const std::string del_file1 = "0000000000f659e4_66666666-6666-6666-6666-6666666666f4.del";
    const std::string del_file2 = "0000000000f759e4_77777777-7777-7777-7777-7777777777g2.del";
    create_data_file(segment1);
    create_data_file(segment2);
    create_data_file(delvec1);
    create_data_file(sstable1);
    create_data_file(del_file1);
    create_data_file(del_file2);

    // Txn log: file is NOT marked as shared (written before split).
    ASSERT_OK(_tablet_mgr->put_txn_log(*json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 5000,
            "txn_id": 9900,
            "partition_id": 111,
            "op_write": {
                "rowset": {
                    "segment_metas": [
                        {
                            "filename": "0000000000f659e4_66666666-6666-6666-6666-6666666666f1.dat"
                        },
                        {
                            "filename": "0000000000f759e4_77777777-7777-7777-7777-7777777777g1.dat"
                        }
                    ]
                },
                "dels_meta": [
                    {
                        "name": "0000000000f659e4_66666666-6666-6666-6666-6666666666f4.del"
                    },
                    {
                        "name": "0000000000f759e4_77777777-7777-7777-7777-7777777777g2.del"
                    }
                ]
            }
        }
        )DEL")));

    // Metadata v2: range distribution tablet with data files.
    // Some files are marked shared, some are not. After split, ALL data files should be
    // retained regardless of shared flag.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5000,
            "version": 2,
            "range": {
                "lower_bound_included": true,
                "upper_bound_included": false
            },
            "rowsets": [
                {
                    "data_size": 4096,
                    "del_files": [
                        {
                            "name": "0000000000f659e4_66666666-6666-6666-6666-6666666666f4.del",
                            "shared": true
                        },
                        {
                            "name": "0000000000f759e4_77777777-7777-7777-7777-7777777777g2.del",
                            "shared": false
                        }
                    ],
                    "segment_metas": [
                        {
                            "filename": "0000000000f659e4_66666666-6666-6666-6666-6666666666f1.dat",
                            "shared": true
                        },
                        {
                            "filename": "0000000000f759e4_77777777-7777-7777-7777-7777777777g1.dat",
                            "shared": false
                        }
                    ]
                }
            ],
            "delvec_meta": {
                "version_to_file": [
                    {
                        "key": 2,
                        "value": {
                            "name": "0000000000f659e4_66666666-6666-6666-6666-6666666666f2.delvec",
                            "size": 32,
                            "shared": true
                        }
                    }
                ]
            },
            "sstable_meta": {
                "sstables": [
                    {
                        "filename": "0000000000f659e4_66666666-6666-6666-6666-6666666666f3.sst",
                        "shared": true
                    }
                ]
            }
        }
        )DEL")));

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(5000);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // All data files should be retained for range distribution tablets.
        // Both shared and private files are kept because after split, even "private"
        // files in pre-split metadata may be referenced by new tablets.
        EXPECT_TRUE(file_exist(segment1));
        EXPECT_TRUE(file_exist(segment2));
        EXPECT_TRUE(file_exist(delvec1));
        EXPECT_TRUE(file_exist(sstable1));
        EXPECT_TRUE(file_exist(del_file1));
        EXPECT_TRUE(file_exist(del_file2));

        // Txn log and metadata files should be deleted.
        EXPECT_FALSE(file_exist(txn_log_filename(5000, 9900)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(5000, 2)));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_range_distribution_tablets_skip_txnlog_data_files) {
    // Simulate deleting old range distribution tablets after tablet split.
    // Txn logs of the old tablet reference data files that have been applied to new split tablets,
    // so those data files must NOT be deleted.
    const std::string segment1 = "00000000001259e4_aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.dat";
    const std::string del_file1 = "00000000001259e4_bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb.del";
    const std::string compaction_segment = "00000000002259e4_cccccccc-cccc-cccc-cccc-cccccccccccc.dat";
    const std::string schema_change_segment = "00000000003259e4_dddddddd-dddd-dddd-dddd-dddddddddddd.dat";
    create_data_file(segment1);
    create_data_file(del_file1);
    create_data_file(compaction_segment);
    create_data_file(schema_change_segment);

    // Tablet metadata with range field (range distribution tablet)
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 6000,
        "version": 2,
        "range": {
            "lower_bound_included": true,
            "upper_bound_included": false
        }
        }
        )DEL")));

    // Txn log with op_write
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 6000,
            "txn_id": 7000,
            "op_write": {
                "rowset": {
                    "segment_metas": [
                        {
                            "filename": "00000000001259e4_aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.dat"
                        }
                    ]
                },
                "dels_meta": [
                    {
                        "name": "00000000001259e4_bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb.del"
                    }
                ]
            }
        }
        )DEL")));

    // Txn log with op_compaction
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 6000,
            "txn_id": 8000,
            "op_compaction": {
                "output_rowset": {
                    "segment_metas": [
                        {
                            "filename": "00000000002259e4_cccccccc-cccc-cccc-cccc-cccccccccccc.dat"
                        }
                    ]
                }
            }
        }
        )DEL")));

    // Txn log with op_schema_change
    ASSERT_OK(_tablet_mgr->put_txn_log(json_to_pb<TxnLogPB>(R"DEL(
        {
            "tablet_id": 6000,
            "txn_id": 9000,
            "op_schema_change": {
                "rowsets": [
                    {
                        "segment_metas": [
                            {
                                "filename": "00000000003259e4_dddddddd-dddd-dddd-dddd-dddddddddddd.dat"
                            }
                        ]
                    }
                ]
            }
        }
        )DEL")));

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(6000);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Data files referenced by txn logs should be retained (not deleted).
        EXPECT_TRUE(file_exist(segment1));
        EXPECT_TRUE(file_exist(del_file1));
        EXPECT_TRUE(file_exist(compaction_segment));
        EXPECT_TRUE(file_exist(schema_change_segment));

        // Txn log files themselves should be deleted.
        EXPECT_FALSE(file_exist(txn_log_filename(6000, 7000)));
        EXPECT_FALSE(file_exist(txn_log_filename(6000, 8000)));
        EXPECT_FALSE(file_exist(txn_log_filename(6000, 9000)));

        // Metadata file should be deleted.
        EXPECT_FALSE(file_exist(tablet_metadata_filename(6000, 2)));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_range_distribution_tablets_skip_combined_txnlog_data_files) {
    // Simulate deleting range distribution tablets with combined txn logs after tablet split.
    const std::string segment1 = "00000000001259e4_eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee.dat";
    create_data_file(segment1);

    // Tablet metadata with range field for both tablets
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 6100,
        "version": 2,
        "range": {
            "lower_bound_included": true,
            "upper_bound_included": false
        }
        }
        )DEL")));

    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
        "id": 6101,
        "version": 2,
        "range": {
            "lower_bound_included": true,
            "upper_bound_included": false
        }
        }
        )DEL")));

    // Combined txn log referencing data file from both tablets
    ASSERT_OK(_tablet_mgr->put_combined_txn_log(*json_to_pb<CombinedTxnLogPB>(R"DEL(
        {
            "txn_logs": [
                {
                    "tablet_id": 6100,
                    "txn_id": 7100,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000001259e4_eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee.dat"
                                }
                            ]
                        }
                    }
                },
                {
                    "tablet_id": 6101,
                    "txn_id": 7100,
                    "partition_id": 111,
                    "op_write": {
                        "rowset": {
                            "segment_metas": [
                                {
                                    "filename": "00000000001259e4_eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee.dat"
                                }
                            ]
                        }
                    }
                }
            ]
        }
        )DEL")));

    {
        // Delete both tablets
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(6100);
        request.add_tablet_ids(6101);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Data file should be retained.
        EXPECT_TRUE(file_exist(segment1));

        // Combined txn log file should be deleted.
        EXPECT_FALSE(file_exist(combined_txn_log_filename(7100)));

        // Metadata files should be deleted.
        EXPECT_FALSE(file_exist(tablet_metadata_filename(6100, 2)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(6101, 2)));
    }
}

// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_delete_range_distribution_tablets_skip_shared_orphan_files) {
    // Verify that shared files in orphan_files and compaction_inputs are NOT deleted
    // for range distribution tablets, even when can_bundle_meta_file_to_be_deleted
    // would allow it. This protects files that may still be referenced by new split tablets.
    const std::string shared_orphan = "0000000000f859e4_88888888-8888-8888-8888-8888888888h1.dat";
    const std::string private_orphan = "0000000000f859e4_88888888-8888-8888-8888-8888888888h2.dat";
    const std::string shared_compaction_input = "0000000000f859e4_88888888-8888-8888-8888-8888888888h3.dat";
    const std::string latest_segment = "0000000000f959e4_99999999-9999-9999-9999-9999999999i1.dat";
    create_data_file(shared_orphan);
    create_data_file(private_orphan);
    create_data_file(shared_compaction_input);
    create_data_file(latest_segment);

    // Version 3 (latest): range distribution tablet with orphan_files and compaction_inputs
    // from a previous compaction. One orphan file is shared, one is not.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 7000,
            "version": 3,
            "range": {
                "lower_bound_included": true,
                "upper_bound_included": false
            },
            "rowsets": [
                {
                    "data_size": 4096,
                    "segment_metas": [
                        {
                            "filename": "0000000000f959e4_99999999-9999-9999-9999-9999999999i1.dat"
                        }
                    ]
                }
            ],
            "orphan_files": [
                {
                    "name": "0000000000f859e4_88888888-8888-8888-8888-8888888888h1.dat",
                    "size": 100,
                    "shared": true
                },
                {
                    "name": "0000000000f859e4_88888888-8888-8888-8888-8888888888h2.dat",
                    "size": 100,
                    "shared": false
                }
            ],
            "compaction_inputs": [
                {
                    "segment_metas": [
                        {
                            "filename": "0000000000f859e4_88888888-8888-8888-8888-8888888888h3.dat",
                            "shared": true
                        }
                    ]
                }
            ]
        }
        )DEL")));

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(7000);
        delete_tablets(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

        // Shared orphan file should be retained (protected by range distribution check)
        EXPECT_TRUE(file_exist(shared_orphan));
        // Shared compaction input should be retained
        EXPECT_TRUE(file_exist(shared_compaction_input));
        // Private orphan file can be deleted (not shared, so safe)
        EXPECT_FALSE(file_exist(private_orphan));
        // Latest metadata data files should be retained (existing is_range_distribution protection)
        EXPECT_TRUE(file_exist(latest_segment));

        // Metadata file should be deleted
        EXPECT_FALSE(file_exist(tablet_metadata_filename(7000, 3)));
    }
}

// ============================================================================
// vacuum_load_spill (flat-layout) tests
// ----------------------------------------------------------------------------
// All tests below operate on raw files under <kTestDir>/load_spill_txns/ (flat
// layout) and <kTestDir>/load_spill/ (legacy). They do not go through
// LoadSpillBlockManager — vacuum_load_spill only cares about file names and
// directory layout, so we synthesize files directly to keep tests focused.
// ============================================================================

namespace {

// Create an empty file at |full_path|. Parent directories are created lazily.
void create_flat_spill_file(const std::string& full_path) {
    auto dir = full_path.substr(0, full_path.find_last_of('/'));
    ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir));
    ASSIGN_OR_ABORT(auto f, FileSystem::Default()->new_writable_file(full_path));
    ASSERT_OK(f->close());
}

bool path_exists(const std::string& full_path) {
    auto st = FileSystem::Default()->path_exists(full_path);
    CHECK(st.ok() || st.is_not_found()) << st;
    return st.ok();
}

} // namespace

// A flat file whose hex-encoded txn_id < min_active_txn_id is reclaimed.
TEST_P(LakeVacuumTest, vacuum_load_spill_flat_parses_valid_name) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    // 0x100 = 256, well below min_active_txn_id (1000) below.
    auto victim = join_path(txns_dir, "100_aaaa_bbbb_0");
    create_flat_spill_file(victim);
    ASSERT_TRUE(path_exists(victim));

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/1000,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    EXPECT_FALSE(path_exists(victim));
    EXPECT_EQ(1, deleted);
}

// A flat file whose hex-encoded txn_id >= min_active_txn_id is retained.
TEST_P(LakeVacuumTest, vacuum_load_spill_flat_keeps_active_txn) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    // 0x3e8 = 1000, exactly equal to min_active_txn_id below — must be retained.
    auto active = join_path(txns_dir, "3e8_aaaa_bbbb_0");
    create_flat_spill_file(active);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/1000,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    EXPECT_TRUE(path_exists(active));
    EXPECT_EQ(0, deleted);
}

// A residual sub-directory under flat load_spill_txns/ is left untouched
// (defensive guard against accidental deletion of an unexpected layout).
TEST_P(LakeVacuumTest, vacuum_load_spill_flat_skips_subdirectory) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    // Nested file so the parent appears as a directory in iterate_dir2.
    auto nested = join_path(txns_dir, "stray_subdir/100_aaaa_bbbb_0");
    create_flat_spill_file(nested);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/INT64_MAX,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    // Sub-directory must not be auto-removed.
    EXPECT_TRUE(path_exists(nested));
    EXPECT_EQ(0, deleted);
}

// A file whose name does NOT match "<hex>_..." is skipped (not deleted).
TEST_P(LakeVacuumTest, vacuum_load_spill_flat_skips_unparseable_name) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    auto bad1 = join_path(txns_dir, "_leading_underscore_0");          // sep == 0
    auto bad2 = join_path(txns_dir, "noseparator");                    // no '_'
    auto bad3 = join_path(txns_dir, "0123456789abcdef0_too_long_hex"); // sep > 16
    create_flat_spill_file(bad1);
    create_flat_spill_file(bad2);
    create_flat_spill_file(bad3);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/INT64_MAX,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    EXPECT_TRUE(path_exists(bad1));
    EXPECT_TRUE(path_exists(bad2));
    EXPECT_TRUE(path_exists(bad3));
    EXPECT_EQ(0, deleted);
}

// Threshold semantics is strict less-than: txn_id == min_active_txn_id is kept,
// txn_id == min_active_txn_id - 1 is deleted.
TEST_P(LakeVacuumTest, vacuum_load_spill_flat_threshold_strict_less_than) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    auto kept = join_path(txns_dir, "64_a_b_0");   // 0x64 = 100
    auto victim = join_path(txns_dir, "63_a_b_0"); // 0x63 = 99
    create_flat_spill_file(kept);
    create_flat_spill_file(victim);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/100,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    EXPECT_TRUE(path_exists(kept));
    EXPECT_FALSE(path_exists(victim));
    EXPECT_EQ(1, deleted);
}

// Legacy <root>/load_spill/ tree is left untouched when
// cleanup_legacy_load_spill = false (default).
TEST_P(LakeVacuumTest, vacuum_load_spill_legacy_skipped_by_default) {
    auto legacy_dir = join_path(kTestDir, "load_spill");
    auto legacy_file = join_path(legacy_dir, "some_load_uuid/data.bin");
    create_flat_spill_file(legacy_file);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/INT64_MAX,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    EXPECT_TRUE(path_exists(legacy_file));
    EXPECT_EQ(0, deleted);
}

// Legacy tree is fully reclaimed in one shot (delete_dir_recursive) when
// cleanup_legacy_load_spill = true, regardless of min_active_txn_id (the legacy
// layout has no txn_id metadata). The deleted-files counter is incremented by 1
// logical unit — the recursive delete does not surface a per-file count.
TEST_P(LakeVacuumTest, vacuum_load_spill_legacy_cleanup_when_optin) {
    auto legacy_dir = join_path(kTestDir, "load_spill");
    auto legacy_subdir = join_path(legacy_dir, "load_uuid_a");
    auto legacy_file = join_path(legacy_subdir, "data.bin");
    auto legacy_topfile = join_path(legacy_dir, "stray_topfile.bin");
    create_flat_spill_file(legacy_file);
    create_flat_spill_file(legacy_topfile);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/INT64_MAX,
                                /*cleanup_legacy_load_spill=*/true, &deleted));
    EXPECT_FALSE(path_exists(legacy_file));
    EXPECT_FALSE(path_exists(legacy_subdir));
    EXPECT_FALSE(path_exists(legacy_topfile));
    EXPECT_FALSE(path_exists(legacy_dir));
    EXPECT_EQ(1, deleted); // one logical unit for the recursive subtree delete
}

// vacuum is idempotent / no-op when neither directory exists.
TEST_P(LakeVacuumTest, vacuum_load_spill_idempotent_on_missing_dir) {
    // Neither <kTestDir>/load_spill_txns nor <kTestDir>/load_spill is created.
    int64_t deleted = 42; // sentinel — must remain non-decreasing
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/1000,
                                /*cleanup_legacy_load_spill=*/true, &deleted));
    EXPECT_EQ(42, deleted);

    // Calling twice on an empty tree must still succeed.
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/1000,
                                /*cleanup_legacy_load_spill=*/true, &deleted));
    EXPECT_EQ(42, deleted);
}

// |*deleted_files| accumulates across both layouts in a single call. The legacy
// subtree contributes 1 logical unit (one delete_dir_recursive call), regardless
// of how many files lived underneath.
TEST_P(LakeVacuumTest, vacuum_load_spill_increments_deleted_files_counter) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    auto legacy_dir = join_path(kTestDir, "load_spill");
    create_flat_spill_file(join_path(txns_dir, "1_a_b_0"));
    create_flat_spill_file(join_path(txns_dir, "2_a_b_0"));
    create_flat_spill_file(join_path(legacy_dir, "uuid_a/data.bin"));

    int64_t deleted = 100; // pre-existing counter — must accumulate, not reset
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/INT64_MAX,
                                /*cleanup_legacy_load_spill=*/true, &deleted));
    // 2 flat files + 1 legacy-subtree logical unit = 3 deletions, on top of 100.
    EXPECT_EQ(103, deleted);
}

// Various invalid hex prefixes are skipped (txn_id <= 0, parse failure).
TEST_P(LakeVacuumTest, vacuum_load_spill_handles_invalid_hex_prefix) {
    auto txns_dir = join_path(kTestDir, "load_spill_txns");
    auto zero_txn = join_path(txns_dir, "0_a_b_0");   // txn_id == 0 → skip
    auto non_hex = join_path(txns_dir, "ghij_a_b_0"); // not hex → parse fail
    create_flat_spill_file(zero_txn);
    create_flat_spill_file(non_hex);

    int64_t deleted = 0;
    ASSERT_OK(vacuum_load_spill(kTestDir, /*min_active_txn_id=*/INT64_MAX,
                                /*cleanup_legacy_load_spill=*/false, &deleted));
    EXPECT_TRUE(path_exists(zero_txn));
    EXPECT_TRUE(path_exists(non_hex));
    EXPECT_EQ(0, deleted);
}

// Regression test: a PhysicalPartition.metadataSwitchVersion can be permanently stranded when the
// switch version's tablet metadata (and everything at or below it) has already been vacuumed away
// before the FE managed to clear the switch (e.g. an in-memory clear lost across an FE failover).
// In that state collect_files_to_vacuum used to report `min_retain_version - 1`, which is below the
// switch version, so the FE never clears it (it only clears once vacuumed_version >= switch_version).
// The vacuum must instead report the real cleaned watermark so the switch can be cleared.
// NOLINTNEXTLINE
TEST_P(LakeVacuumTest, test_vacuum_min_retain_below_min_version) {
    // Case 1: the tablet's lowest existing version has already advanced past min_retain_version, so
    // the metadata walk never runs. Only the visible version (5) metadata remains.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5200,
            "version": 5,
            "commit_time": 1
        }
        )DEL")));
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5200);
        // Versions <= 4 are already gone; the lowest existing version is 5.
        info->set_min_version(5);
        // min_retain_version is pinned to a switch version (3) whose metadata no longer exists.
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 60);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // Before the fix: min_retain_version - 1 == 2 (< switch version 3 -> stranded forever).
        // After the fix: max(min_retain_version, min_version - 1) == 4 (>= switch version 3).
        EXPECT_EQ(4, response.vacuumed_version());
    }

    // Case 2: the retain-boundary metadata read itself returns NotFound (the boundary version is
    // gone while the FE still believes min_version is low). The watermark must not drop below the
    // retain boundary so the switch version can still be cleared.
    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_tablet_metadata", [](void* arg) {
        auto* res = reinterpret_cast<StatusOr<TabletMetadataPtr>*>(arg);
        *res = Status::NotFound("injected: retain-boundary metadata already vacuumed");
    });
    SyncPoint::GetInstance()->EnableProcessing();
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5200);
        info->set_min_version(1);
        request.set_min_retain_version(3);
        request.set_grace_timestamp(::time(nullptr) + 60);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // Before the fix: min_retain_version - 1 == 2 (< switch version 3). After the fix: 3.
        EXPECT_EQ(3, response.vacuumed_version());
    }
    SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_tablet_metadata");
    SyncPoint::GetInstance()->DisableProcessing();
}

// The grace period stops a round from deleting anything, but a walk that ran off the bottom of the
// prev_garbage_version chain still proved where that bottom is. That floor must be handed back to the
// FE, otherwise every following round re-walks the same versions and re-pays the same NotFound read.
TEST_P(LakeVacuumTest, test_vacuum_grace_blocked_records_chain_bottom) {
    // Tablet 5300's only surviving metadata is version 10; its prev_garbage_version points at version 6,
    // which an earlier vacuum already removed. commit_time 2000 is at/after the grace timestamp used
    // below, so the grace period blocks every deletion this round.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5300,
            "version": 10,
            "prev_garbage_version": 6,
            "commit_time": 2000
        }
        )DEL")));

    int64_t total_reads = 0;
    int64_t not_found_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_tablet_metadata", [&](void* arg) {
        auto* res = reinterpret_cast<StatusOr<TabletMetadataPtr>*>(arg);
        ++total_reads;
        if (res->status().is_not_found()) {
            ++not_found_reads;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_tablet_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    int64_t next_min_version = 0;
    // Round 1: read version 10, follow its prev_garbage_version to the missing version 6, stop there.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5300);
        info->set_min_version(1);
        request.set_min_retain_version(10);
        request.set_grace_timestamp(1000);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(2, total_reads);
        EXPECT_EQ(1, not_found_reads);
        // Inside the grace window nothing may be deleted, and version 10 stays retained.
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5300, 10)));
        EXPECT_EQ(9, response.vacuumed_version());
        // The only bound the walk established: nothing exists at or below version 6. NOT
        // final_retain_version (10) -- version 10 was not deleted and its garbage is still to collect.
        ASSERT_EQ(1, response.tablet_infos_size());
        EXPECT_EQ(7, response.tablet_infos(0).min_version());
        next_min_version = response.tablet_infos(0).min_version();
    }

    // Round 2: the FE replays the floor the BE reported. The walk stops at it instead of re-reading --
    // and re-paying the NotFound on -- version 6. Before the fix this round repeated both reads.
    total_reads = 0;
    not_found_reads = 0;
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5300);
        info->set_min_version(next_min_version);
        request.set_min_retain_version(10);
        request.set_grace_timestamp(1000);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(1, total_reads);
        EXPECT_EQ(0, not_found_reads);
        EXPECT_EQ(0, response.vacuumed_files());
        // Nothing new was proved, so the floor is echoed back unchanged -- never lowered either.
        ASSERT_EQ(1, response.tablet_infos_size());
        EXPECT_EQ(7, response.tablet_infos(0).min_version());
    }
}

// The counterpart of the test above: a NotFound on the very FIRST read is not proof of a chain bottom.
// min_retain_version can be lowered to a bookmark fence version that this tablet never materialized
// (batch publish folds a run of txns into a single snapshot at the batch's final version), so treating
// that hole as the bottom would strand every version below it. The floor must stay put.
TEST_P(LakeVacuumTest, test_vacuum_grace_blocked_keeps_floor_on_unanchored_miss) {
    // Version 8 is a hole for this tablet; versions 5 and 12 are materialized. Both are inside the
    // grace window.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5301,
            "version": 5,
            "commit_time": 2000
        }
        )DEL")));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(json_to_pb<TabletMetadataPB>(R"DEL(
        {
            "id": 5301,
            "version": 12,
            "prev_garbage_version": 5,
            "commit_time": 2000
        }
        )DEL")));

    int64_t total_reads = 0;
    int64_t not_found_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("collect_files_to_vacuum:get_tablet_metadata", [&](void* arg) {
        auto* res = reinterpret_cast<StatusOr<TabletMetadataPtr>*>(arg);
        ++total_reads;
        if (res->status().is_not_found()) {
            ++not_found_reads;
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("collect_files_to_vacuum:get_tablet_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Round 1: the retain boundary is the hole at version 8, so the very first read misses.
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5301);
        info->set_min_version(1);
        request.set_min_retain_version(8);
        request.set_grace_timestamp(1000);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(1, total_reads);
        EXPECT_EQ(1, not_found_reads);
        ASSERT_EQ(1, response.tablet_infos_size());
        // The floor must NOT advance to 9: version 5 is still down there and still has to be walked.
        EXPECT_EQ(1, response.tablet_infos(0).min_version());
    }

    // Round 2: the retain boundary lands on a materialized version again. Version 5 is still reachable,
    // which it would not be had round 1 pushed the floor above it.
    total_reads = 0;
    not_found_reads = 0;
    {
        VacuumRequest request;
        VacuumResponse response;
        request.set_delete_txn_log(false);
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(5301);
        info->set_min_version(1);
        request.set_min_retain_version(5);
        request.set_grace_timestamp(1000);
        request.set_min_active_txn_id(99999);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(1, total_reads);
        EXPECT_EQ(0, not_found_reads);
        EXPECT_TRUE(file_exist(tablet_metadata_filename(5301, 5)));
    }
}

// With file bundling on, vacuum also deletes each tablet's own version-1 metadata -- the initial file
// create_tablet writes under the tablet id rather than into a bundle. That delete is only legal when
// version 1 falls inside the partition-level deletable range; an empty range means nothing at all may
// be deleted this round.
TEST_P(LakeVacuumTest, test_vacuum_bundle_keeps_v1_metadata_when_range_empty) {
    for (int64_t tablet_id : {700, 701}) {
        auto v1 = json_to_pb<TabletMetadataPB>(R"DEL(
            {
                "version": 1,
                "commit_time": 2000
            }
            )DEL");
        v1->set_id(tablet_id);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(v1));
        auto v2 = json_to_pb<TabletMetadataPB>(R"DEL(
            {
                "version": 2,
                "prev_garbage_version": 1,
                "commit_time": 2000
            }
            )DEL");
        v2->set_id(tablet_id);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(v2));
    }
    ASSERT_TRUE(file_exist(tablet_metadata_filename(700, 1)));
    ASSERT_TRUE(file_exist(tablet_metadata_filename(701, 1)));

    auto make_request = [](VacuumRequest* request, int64_t grace_timestamp) {
        request->set_delete_txn_log(false);
        for (int64_t tablet_id : {700, 701}) {
            auto* info = request->add_tablet_infos();
            info->set_tablet_id(tablet_id);
            info->set_min_version(1);
        }
        request->set_min_retain_version(2);
        request->set_grace_timestamp(grace_timestamp);
        request->set_min_active_txn_id(99999);
        request->set_enable_file_bundling(true);
        request->set_enable_shared_file_cleanup(true);
    };

    // Both versions were committed inside the grace window, so no tablet contributes a deletable range
    // and the partition range stays empty. Before the fix the empty range still satisfied
    // `min_version <= 1` and vacuum deleted both tablets' version-1 metadata, reporting 2 vacuumed files.
    {
        VacuumRequest request;
        VacuumResponse response;
        make_request(&request, 1000);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        EXPECT_EQ(0, response.vacuumed_files());
        EXPECT_TRUE(file_exist(tablet_metadata_filename(700, 1)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(701, 1)));
    }

    // Once the grace timestamp moves past the commit time the range becomes [1, 2), which does contain
    // version 1: the special case still applies and both files go away.
    {
        VacuumRequest request;
        VacuumResponse response;
        make_request(&request, 3000);
        vacuum(_tablet_mgr.get(), request, &response);
        ASSERT_TRUE(response.has_status());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        // Two per-tablet version-1 files plus the (absent) bundle file for version 1.
        EXPECT_EQ(3, response.vacuumed_files());
        EXPECT_FALSE(file_exist(tablet_metadata_filename(700, 1)));
        EXPECT_FALSE(file_exist(tablet_metadata_filename(701, 1)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(700, 2)));
        EXPECT_TRUE(file_exist(tablet_metadata_filename(701, 2)));
    }
}

// Dropping tablets stops at any exit check without deleting metadata, so that the next drop can finish the work.
TEST_P(LakeVacuumTest, test_delete_tablets_stops_when_process_exits) {
    const std::string segment = "0000000000000064_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    auto prepare = [&] {
        clear_and_init_test_dir();
        put_cached_bundles({700, 701}, 2, 4);
        create_data_file(segment);
        auto log = std::make_shared<TxnLog>();
        log->set_tablet_id(700);
        log->set_txn_id(100);
        log->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(segment);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
        // The version log of one transaction in both formats.
        ASSERT_OK(_tablet_mgr->put_txn_vlog(log, 5));
        ASSERT_OK(_tablet_mgr->put_txn_vlog_group({log, log}, 5));
        CombinedTxnLogPB combined;
        for (auto tablet_id : {700, 701}) {
            auto* tablet_log = combined.add_txn_logs();
            tablet_log->set_tablet_id(tablet_id);
            tablet_log->set_txn_id(101);
            tablet_log->set_partition_id(10);
        }
        ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined));
        _tablet_mgr->prune_metacache();
    };
    DeleteTabletRequest request;
    request.add_tablet_ids(700);
    request.add_tablet_ids(701);
    int stops = 0;
    for (;; stops++) {
        SCOPED_TRACE(stops);
        ASSERT_NO_FATAL_FAILURE(prepare());
        DeleteTabletResponse response;
        bool stopped = run_with_exit_at(stops, [&] { delete_tablets(_tablet_mgr.get(), request, &response); });
        if (stopped) {
            ASSERT_EQ(TStatusCode::CANCELLED, response.status().status_code()) << response.status().DebugString();
            for (auto version : {2, 3, 4}) {
                ASSERT_TRUE(file_exist(tablet_metadata_filename(0, version)));
            }
            response.Clear();
            delete_tablets(_tablet_mgr.get(), request, &response);
        }
        ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
        for (auto version : {2, 3, 4}) {
            ASSERT_FALSE(file_exist(tablet_metadata_filename(0, version)));
        }
        ASSERT_FALSE(file_exist(segment));
        ASSERT_FALSE(file_exist(txn_log_filename(700, 100)));
        ASSERT_FALSE(file_exist(txn_vlog_filename(700, 5)));
        ASSERT_FALSE(file_exist(txn_vlog_group_filename(700, 5)));
        ASSERT_FALSE(file_exist(combined_txn_log_filename(101)));
        if (!stopped) {
            break;
        }
    }
    // The entry, 3 bundles, 3 versions of each of the 2 tablets, the version log in both formats, 3 logs and the
    // combined log.
    EXPECT_EQ(1 + 3 + 3 * 2 + 1 + 3 + 1, stops);
}

// Vacuum stops at any exit check before it deletes metadata or after it deleted all of the range, so that the next
// round can finish the work.
TEST_P(LakeVacuumTest, test_vacuum_stops_when_process_exits) {
    for (bool incremental : {false, true}) {
        SCOPED_TRACE(incremental);
        VacuumRequest request;
        request.set_partition_id(10);
        request.set_min_retain_version(4);
        request.set_grace_timestamp(2000);
        request.set_enable_file_bundling(true);
        for (auto tablet_id : {500, 501}) {
            auto* info = request.add_tablet_infos();
            info->set_tablet_id(tablet_id);
            info->set_min_version(2);
        }
        if (incremental) {
            request.set_max_versions_per_round(100);
        }
        // The first round of the incremental protocol proposes a range, the second one deletes it.
        for (int round = 0; round < (incremental ? 2 : 1); round++) {
            SCOPED_TRACE(round);
            const bool deletes = !incremental || round == 1;
            VacuumResponse response;
            int stops_before_deletion = 0;
            for (int stops = 0;; stops++) {
                SCOPED_TRACE(stops);
                clear_and_init_test_dir();
                ASSERT_NO_FATAL_FAILURE(put_cached_bundles({500, 501}, 2, 4));
                _tablet_mgr->prune_metacache();
                response.Clear();
                // The exit is reported even though the deadline has passed as well.
                const int64_t deadline_ms = stops == 0 ? 1 : 0;
                bool stopped =
                        run_with_exit_at(stops, [&] { vacuum(_tablet_mgr.get(), request, &response, deadline_ms); });
                if (stopped) {
                    ASSERT_EQ(TStatusCode::CANCELLED, response.status().status_code())
                            << response.status().DebugString();
                    const bool kept = file_exist(tablet_metadata_filename(0, 2));
                    ASSERT_EQ(kept, file_exist(tablet_metadata_filename(0, 3)));
                    ASSERT_TRUE(file_exist(tablet_metadata_filename(0, 4)));
                    // Only the second round goes on after the deletion, to propose the next range.
                    ASSERT_TRUE(kept || round == 1);
                    stops_before_deletion += kept;
                    response.Clear();
                    vacuum(_tablet_mgr.get(), request, &response);
                }
                ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
                ASSERT_EQ(!deletes, file_exist(tablet_metadata_filename(0, 2)));
                ASSERT_EQ(!deletes, file_exist(tablet_metadata_filename(0, 3)));
                ASSERT_TRUE(file_exist(tablet_metadata_filename(0, 4)));
                if (!stopped) {
                    break;
                }
            }
            // The entry and at least 2 checks for each of the 2 tablets.
            EXPECT_GE(stops_before_deletion, 1 + 2 * 2);
            request.mutable_vacuum_state()->CopyFrom(response.vacuum_state());
        }
    }
}

// The commit round reads the retained version of every tablet, even of those with nothing to walk below it.
TEST_P(LakeVacuumTest, test_vacuum_commit_checks_process_exit_for_each_tablet) {
    for (auto tablet_id : {500, 501, 502}) {
        auto metadata = std::make_shared<TabletMetadataPB>();
        metadata->set_id(tablet_id);
        metadata->set_version(4);
        metadata->set_commit_time(1000);
        metadata->set_prev_garbage_version(1);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    }
    _tablet_mgr->prune_metacache();
    VacuumRequest request;
    request.set_partition_id(10);
    request.set_min_retain_version(4);
    request.set_grace_timestamp(2000);
    request.set_max_versions_per_round(100);
    auto* state = request.mutable_vacuum_state();
    state->set_to_delete_low(2);
    state->set_to_delete_high(4);
    state->set_pass_start_version(4);
    for (auto tablet_id : {500, 501, 502}) {
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(tablet_id);
        info->set_min_version(2);
    }
    int reads = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void*) { reads++; });
    DeferOp defer([] { SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path"); });
    VacuumResponse response;
    // The entry and the first tablet pass, the second tablet does not.
    ASSERT_TRUE(run_with_exit_at(2, [&] { vacuum(_tablet_mgr.get(), request, &response); }));
    EXPECT_EQ(TStatusCode::CANCELLED, response.status().status_code()) << response.status().DebugString();
    EXPECT_EQ(1, reads);
}

// Full vacuum stops at any exit check without deleting a data file, and the next one finishes the work.
TEST_P(LakeVacuumTest, test_vacuum_full_stops_when_process_exits) {
    const std::string orphan = "0000000000000001_27dc159f-6bfc-4a3a-9d9c-c97c10bb2e1d.dat";
    VacuumFullRequest request;
    request.set_partition_id(10);
    request.set_tablet_id(500);
    request.set_min_active_txn_id(100);
    request.set_grace_timestamp(2000);
    request.set_min_check_version(1);
    request.set_max_check_version(4);
    int stops = 0;
    for (;; stops++) {
        SCOPED_TRACE(stops);
        clear_and_init_test_dir();
        ASSERT_NO_FATAL_FAILURE(put_empty_metadata({500}, 3, 4));
        ASSERT_NO_FATAL_FAILURE(put_cached_bundles({501, 502}, 3, 4));
        ASSERT_NO_FATAL_FAILURE(create_gc_data_files({orphan}));
        _tablet_mgr->prune_metacache();
        VacuumFullResponse response;
        bool stopped = run_with_exit_at(stops, [&] { vacuum_full(_tablet_mgr.get(), request, &response); });
        if (stopped) {
            ASSERT_EQ(TStatusCode::CANCELLED, response.status().status_code()) << response.status().DebugString();
            ASSERT_TRUE(file_exist(orphan));
            response.Clear();
            vacuum_full(_tablet_mgr.get(), request, &response);
        }
        ASSERT_EQ(0, response.status().status_code()) << response.status().DebugString();
        ASSERT_FALSE(file_exist(orphan));
        for (auto tablet_id : {500, 0}) {
            ASSERT_FALSE(file_exist(tablet_metadata_filename(tablet_id, 3)));
            ASSERT_TRUE(file_exist(tablet_metadata_filename(tablet_id, 4)));
        }
        if (!stopped) {
            break;
        }
    }
    // The entry, 1 expired version and 1 retained version in each of the 2 layouts, and the orphan files.
    EXPECT_EQ(1 + 2 + 2 + 1, stops);
}

} // namespace starrocks::lake
