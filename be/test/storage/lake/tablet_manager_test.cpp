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

#include "storage/lake/tablet_manager.h"

#include <bvar/bvar.h>
#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <fstream>
#include <limits>
#include <map>
#include <thread>

#include "base/bthreads/util.h"
#include "base/coding.h"
#include "base/container/lru_cache.h"
#include "base/failpoint/fail_point.h"
#include "base/hash/crc32c.h"
#include "base/path/filesystem_util.h"
#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "common/config_lake_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/storage_define.h"
#include "fs/fs.h"
#include "fs/fs_memory.h"
#include "fs/fs_posix.h"
#include "fs/fs_registry.h"
#include "fs/fs_util.h"
#include "platform/store_path.h"
#include "storage/chunk_helper.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/metacache.h"
#include "storage/lake/options.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/scoped_local_disk_cache.h"
#include "storage/lake/transactions.h"
#include "storage/lake/txn_vlog_format.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/protobuf_file.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"
#include "storage/tablet_schema_helper.h"
#include "storage/utils.h"
#include "storage_primitive/chunk_iterator.h"
#include "test_util.h"
#include "types/datum.h"

// NOTE: intend to put the following header to the end of the include section
// so that our `gutil/dynamic_annotations.h` takes precedence of the absl's.
// NOLINTNEXTLINE
#include "compute_env/staros/staros_worker.h"
#include "compute_env/staros/staros_worker_runtime.h"
#include "script/script.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

static uint64_t segment_cache_schema_reject_count() {
    return std::stoull(bvar::Variable::describe_exposed("lake_segment_cache_schema_reject_total"));
}

class LakeTabletManagerTest : public testing::Test {
public:
    LakeTabletManagerTest() : _test_dir(){};

    ~LakeTabletManagerTest() override = default;

    void SetUp() override {
        std::vector<starrocks::StorePath> paths;
        CHECK_OK(starrocks::parse_conf_store_paths(starrocks::config::storage_root_path, &paths));
        _test_dir = paths[0].path + "/lake";
        _location_provider = std::make_shared<lake::FixedLocationProvider>(_test_dir);
        CHECK_OK(FileSystem::Default()->create_dir_recursive(_location_provider->metadata_root_location(1)));
        CHECK_OK(FileSystem::Default()->create_dir_recursive(_location_provider->txn_log_root_location(1)));
        CHECK_OK(FileSystem::Default()->create_dir_recursive(_location_provider->segment_root_location(1)));
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _primary_key_manager = std::make_unique<lake::PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = new starrocks::lake::TabletManager(_location_provider, _primary_key_manager.get(),
                                                             1024 * 1024, 1024 * 1024);
    }

    void TearDown() override {
        delete _tablet_manager;
        FileSystem::Default()->delete_dir_recursive(_test_dir);
    }

    starrocks::lake::TabletManager* _tablet_manager{nullptr};
    std::string _test_dir;
    std::shared_ptr<lake::LocationProvider> _location_provider{nullptr};
    std::unique_ptr<MemTracker> _mem_tracker;
    std::unique_ptr<lake::PrimaryKeyManager> _primary_key_manager;
};

namespace {

class MappedCacheKeyLocationProvider final : public lake::LocationProvider {
public:
    std::string root_location(int64_t tablet_id) const override { return fmt::format("virtual://{}", tablet_id); }

    StatusOr<std::string> real_location(const std::string& virtual_path) const override {
        return fmt::format("physical/{}", virtual_path);
    }
};

// Serves |path| from an in-memory copy standing in for the disk cache, or from |remote| when a read bypasses the
// cache or the copy has been dropped.
class LocalCacheFileSystem final : public MemoryFileSystem {
public:
    LocalCacheFileSystem(std::string path, FileSystem* remote) : path(std::move(path)), _remote(remote) {}

    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& filename) override {
        if (opts.skip_disk_cache || !MemoryFileSystem::path_exists(filename).ok()) {
            ++remote_reads;
            return _remote->new_random_access_file(opts, filename);
        }
        ++cached_reads;
        return MemoryFileSystem::new_random_access_file(opts, filename);
    }

    Status drop_local_cache(const std::string& filename, int64_t offset, int64_t size) override {
        dropped.push_back(filename);
        return MemoryFileSystem::delete_file(filename);
    }

    const std::string path;
    int cached_reads = 0;
    int remote_reads = 0;
    std::vector<std::string> dropped;

private:
    FileSystem* _remote;
};

std::shared_ptr<LocalCacheFileSystem> g_local_cache_fs;

bool matches_local_cache(std::string_view uri) {
    return g_local_cache_fs != nullptr && uri == g_local_cache_fs->path;
}

StatusOr<std::shared_ptr<FileSystem>> create_local_cache(std::string_view) {
    return std::static_pointer_cast<FileSystem>(g_local_cache_fs);
}

// Routes the path of |cache_fs| to |cache_fs| and every other path to the local filesystem while in scope.
class ScopedLocalCacheFileSystem {
public:
    explicit ScopedLocalCacheFileSystem(std::shared_ptr<LocalCacheFileSystem> cache_fs)
            : _previous_registry(&fs::default_file_system_provider_registry()) {
        CHECK_OK(_registry.register_provider({.id = "local-cache",
                                              .priority = -1,
                                              .match_shared = matches_local_cache,
                                              .create_shared = create_local_cache}));
        CHECK_OK(_registry.register_provider(fs::new_posix_file_system_provider()));
        g_local_cache_fs = std::move(cache_fs);
        fs::install_default_file_system_provider_registry(_registry.freeze());
    }

    ~ScopedLocalCacheFileSystem() {
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        fs::install_default_file_system_provider_registry(*_previous_registry);
        g_local_cache_fs.reset();
    }

private:
    const fs::FrozenFileSystemProviderRegistry* _previous_registry;
    // Owns the installed frozen registry, so it must outlive the installation.
    fs::FileSystemProviderRegistry _registry;
};

struct SegmentSchemaCacheTestData {
    std::shared_ptr<FileSystem> fs;
    FileInfo file_info;
    std::shared_ptr<TabletSchema> full_schema;
    std::shared_ptr<TabletSchema> narrow_schema;
};

StatusOr<SegmentSchemaCacheTestData> write_segment_schema_cache_test_data(lake::TabletManager* tablet_manager) {
    SegmentSchemaCacheTestData data;
    auto key = create_int_key_pb(0, /*is_nullable=*/false);
    key.set_name("k");
    auto value = create_int_value_pb(1, "NONE", /*is_nullable=*/true, /*default_value=*/"77");
    value.set_name("v");
    data.full_schema = std::shared_ptr<TabletSchema>(TabletSchemaHelper::create_tablet_schema({key, value}, 1));
    data.full_schema->set_id(next_id());
    data.full_schema->set_schema_version(0);
    data.narrow_schema = std::shared_ptr<TabletSchema>(TabletSchemaHelper::create_tablet_schema({key}, 1));
    data.narrow_schema->set_id(next_id());
    data.narrow_schema->set_schema_version(1);
    data.file_info.path = tablet_manager->segment_location(1, fmt::format("schema_cache_{}.dat", next_id()));
    ASSIGN_OR_RETURN(data.fs, FileSystemFactory::CreateSharedFromString(data.file_info.path));
    data.file_info.fs = data.fs;
    ASSIGN_OR_RETURN(auto wfile, data.fs->new_writable_file(data.file_info.path));
    SegmentWriter writer(std::move(wfile), /*segment_id=*/0, data.full_schema, SegmentWriterOptions{});
    RETURN_IF_ERROR(writer.init());
    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(data.full_schema), 3);
    for (int32_t row = 1; row <= 3; ++row) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(row));
        chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(100 + row));
    }
    RETURN_IF_ERROR(writer.append_chunk(*chunk));
    uint64_t file_size = 0, index_size = 0, footer_position = 0;
    RETURN_IF_ERROR(writer.finalize(&file_size, &index_size, &footer_position));
    data.file_info.size = file_size;
    return data;
}

StatusOr<std::vector<int32_t>> read_segment_schema_cache_values(const SegmentSchemaCacheTestData& data,
                                                                const std::shared_ptr<Segment>& segment) {
    ASSIGN_OR_RETURN(auto file, data.fs->new_random_access_file_with_bundling({}, data.file_info));
    OlapReaderStatistics stats;
    ColumnIteratorOptions options;
    options.stats = &stats;
    options.read_file = file.get();
    ASSIGN_OR_RETURN(auto iterator, segment->new_column_iterator_or_default(data.full_schema->column(1), nullptr));
    RETURN_IF_ERROR(iterator->init(options));
    auto values = ChunkFactory::column_from_field_type(TYPE_INT, /*is_nullable=*/true);
    const std::vector<rowid_t> rowids{0, 1, 2};
    RETURN_IF_ERROR(iterator->fetch_values_by_rowid(rowids.data(), rowids.size(), values.get()));
    std::vector<int32_t> result;
    for (size_t row = 0; row < values->size(); ++row) {
        result.push_back(values->get(row).get_int32());
    }
    return result;
}

} // namespace

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, tablet_meta_write_and_read) {
    starrocks::TabletMetadata metadata;
    auto tablet_id = next_id();
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    auto rowset_meta_pb = metadata.add_rowsets();
    rowset_meta_pb->set_id(2);
    rowset_meta_pb->set_overlapped(false);
    rowset_meta_pb->set_data_size(1024);
    rowset_meta_pb->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));
    string result;
    ASSERT_TRUE(
            execute_script(fmt::format("System.print(StorageEngine.get_lake_tablet_metadata_json({},2))", tablet_id),
                           result)
                    .ok());
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    EXPECT_TRUE(res.ok());
    EXPECT_EQ(res.value()->id(), tablet_id);
    EXPECT_EQ(res.value()->version(), 2);
    EXPECT_OK(_tablet_manager->delete_tablet_metadata(tablet_id, 2));
    res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    EXPECT_TRUE(res.status().is_not_found());
}

#ifdef WITH_STARCACHE
// partial_meta lives only in this node's local disk cache. It reads back as written; another gtid or another
// version is a miss; with the cache off nothing is kept.
TEST_F(LakeTabletManagerTest, partial_meta_in_local_disk_cache) {
    auto tablet_id = next_id();
    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(tablet_id);
    metadata->set_version(3);
    metadata->set_gtid(77);
    metadata->add_rowsets()->set_id(5);

    EXPECT_TRUE(_tablet_manager->put_partial_tablet_metadata(metadata).is_not_supported());
    EXPECT_TRUE(_tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 77).status().is_not_found());

    lake::ScopedLocalDiskCache local_disk_cache(_test_dir + "/partial_meta_cache");
    EXPECT_TRUE(_tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 77).status().is_not_found());
    ASSERT_OK(_tablet_manager->put_partial_tablet_metadata(metadata));
    ASSIGN_OR_ABORT(auto read, _tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 77));
    EXPECT_EQ(tablet_id, read->id());
    EXPECT_EQ(3, read->version());
    ASSERT_EQ(1, read->rowsets_size());
    EXPECT_EQ(5, read->rowsets(0).id());
    EXPECT_TRUE(_tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 78).status().is_not_found());
    EXPECT_TRUE(_tablet_manager->get_partial_tablet_metadata(tablet_id, 4, 77).status().is_not_found());
    // Written again for the same version, as every later retry does.
    ASSERT_OK(_tablet_manager->put_partial_tablet_metadata(metadata));
    ASSERT_OK(_tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 77).status());
}

// The header and the payload of a partial_meta entry are two reads, and a retry can overwrite the entry in between.
// A header of one write in front of the longer payload of another is rejected instead of being read as a prefix.
TEST_F(LakeTabletManagerTest, partial_meta_rejects_payload_of_another_write) {
    auto tablet_id = next_id();
    TabletMetadataPB first;
    first.set_id(tablet_id);
    first.set_version(3);
    first.set_gtid(77);
    first.add_rowsets()->set_id(5);
    TabletMetadataPB second = first;
    second.mutable_rowsets(0)->set_id(6);
    second.add_rowsets()->set_id(7);
    const std::string first_payload = first.SerializeAsString();
    const std::string second_payload = second.SerializeAsString();
    ASSERT_GT(second_payload.size(), first_payload.size());

    lake::ScopedLocalDiskCache local_disk_cache(_test_dir + "/partial_meta_torn_read");
    const uint64_t first_size = first_payload.size();
    const uint32_t first_crc = crc32c::Value(first_payload.data(), first_payload.size());
    IOBuffer entry;
    entry.raw_buf().append(&first_size, sizeof(first_size));
    entry.raw_buf().append(&first_crc, sizeof(first_crc));
    entry.raw_buf().append(second_payload);
    DiskCacheWriteOptions options;
    options.overwrite = true;
    ASSERT_OK(DataCache::GetInstance()->local_disk_cache()->write(fmt::format("lpm/{}/{}", tablet_id, 3), entry,
                                                                  &options));
    EXPECT_TRUE(_tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 77).status().is_corruption());

    // A consistent entry for the same version reads back.
    ASSERT_OK(_tablet_manager->put_partial_tablet_metadata(std::make_shared<TabletMetadataPB>(second)));
    ASSIGN_OR_ABORT(auto read, _tablet_manager->get_partial_tablet_metadata(tablet_id, 3, 77));
    EXPECT_EQ(2, read->rowsets_size());
}
#endif

TEST_F(LakeTabletManagerTest, tablet_meta_read_corrupted_and_recover) {
    starrocks::TabletMetadata metadata;
    auto tablet_id = next_id();
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    auto rowset_meta_pb = metadata.add_rowsets();
    rowset_meta_pb->set_id(2);
    rowset_meta_pb->set_overlapped(false);
    rowset_meta_pb->set_data_size(1024);
    rowset_meta_pb->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    EXPECT_TRUE(res.ok());
    _tablet_manager->metacache()->prune();
    bool is_first_time = true;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFileWithHeader::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_tablet_meta_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    // The metadata may be read with the legacy headerless format or the checksummed header format
    // depending on lake_enable_protobuf_file_checksum, so inject the first-read corruption on both.
    auto inject_first_read_corruption = [&](void* arg) {
        if (is_first_time) {
            *(Status*)arg = Status::Corruption("injected error");
            is_first_time = false;
        }
    };
    SyncPoint::GetInstance()->SetCallBack("ProtobufFile::load::corruption", inject_first_read_corruption);
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", inject_first_read_corruption);
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    EXPECT_TRUE(res.ok());
    EXPECT_EQ(res.value()->id(), tablet_id);
    EXPECT_EQ(res.value()->version(), 2);
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, txnlog_write_and_read) {
    starrocks::TxnLog txnLog;
    auto tablet_id = next_id();
    txnLog.set_tablet_id(tablet_id);
    txnLog.set_txn_id(2);
    EXPECT_OK(_tablet_manager->put_txn_log(txnLog));
    auto res = _tablet_manager->get_txn_log(tablet_id, 2);
    EXPECT_TRUE(res.ok());
    EXPECT_EQ(res.value()->tablet_id(), tablet_id);
    EXPECT_EQ(res.value()->txn_id(), 2);
}

// A txn log is immutable once written, so a load that fails with Corruption is most likely served a
// corrupted block from the local data cache. The loader must drop that cache copy and re-read once
// instead of failing every publish until the cache entry is evicted, mirroring
// tablet_meta_read_corrupted_and_recover. The test file system has no local cache to drop, so the
// TabletManager::corrupted_txn_log_handler sync point stands in for a successful drop.
// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, txnlog_read_corrupted_and_recover) {
    starrocks::TxnLog txn_log;
    auto tablet_id = next_id();
    txn_log.set_tablet_id(tablet_id);
    txn_log.set_txn_id(2);
    EXPECT_OK(_tablet_manager->put_txn_log(txn_log));
    // put_txn_log() also fills the metacache; drop it so get_txn_log() has to read the file.
    _tablet_manager->metacache()->prune();

    int read_count = 0;
    int handler_called = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFileWithHeader::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_txn_log_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    // The txn log may be read with the legacy headerless format or the checksummed header format
    // depending on lake_enable_protobuf_file_checksum, so inject the first-read corruption on both.
    auto inject_first_read_corruption = [&](void* arg) {
        if (read_count++ == 0) {
            *(Status*)arg = Status::Corruption("injected error");
        }
    };
    SyncPoint::GetInstance()->SetCallBack("ProtobufFile::load::corruption", inject_first_read_corruption);
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", inject_first_read_corruption);
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_txn_log_handler", [&](void* arg) {
        ++handler_called;
        *(Status*)arg = Status::OK();
    });

    auto res = _tablet_manager->get_txn_log(tablet_id, 2);
    ASSERT_TRUE(res.ok()) << res.status();
    EXPECT_EQ(res.value()->tablet_id(), tablet_id);
    EXPECT_EQ(res.value()->txn_id(), 2);
    EXPECT_EQ(1, handler_called);
    // Exactly one retry: the corrupted first read plus the re-read after the drop.
    EXPECT_EQ(2, read_count);
}

// When the corrupted cache copy cannot be dropped (here: the test file system has no local cache,
// so drop_local_cache reports NotFound), the original Corruption is reported and nothing is re-read.
// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, txnlog_read_corrupted_drop_cache_failed) {
    starrocks::TxnLog txn_log;
    auto tablet_id = next_id();
    txn_log.set_tablet_id(tablet_id);
    txn_log.set_txn_id(3);
    EXPECT_OK(_tablet_manager->put_txn_log(txn_log));
    _tablet_manager->metacache()->prune();

    int read_count = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFileWithHeader::load::corruption");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto inject_corruption = [&](void* arg) {
        ++read_count;
        *(Status*)arg = Status::Corruption("injected error");
    };
    SyncPoint::GetInstance()->SetCallBack("ProtobufFile::load::corruption", inject_corruption);
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", inject_corruption);

    auto res = _tablet_manager->get_txn_log(tablet_id, 3);
    ASSERT_TRUE(res.status().is_corruption()) << res.status();
    EXPECT_EQ(1, read_count);
    // A failed load must not leave anything in the metacache.
    EXPECT_EQ(nullptr, _tablet_manager->metacache()->lookup_txn_log(starrocks::lake::MetacacheKey::txn_log(
                               _tablet_manager->txn_log_location(tablet_id, 3))));
}

// With lake_clear_corrupted_cache_meta off, a corrupted txn log read is reported as is: no cache drop
// is attempted and nothing is re-read.
// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, txnlog_read_corrupted_clear_cache_disabled) {
    auto old_flag = config::lake_clear_corrupted_cache_meta;
    config::lake_clear_corrupted_cache_meta = false;
    DeferOp guard([old_flag]() { config::lake_clear_corrupted_cache_meta = old_flag; });

    starrocks::TxnLog txn_log;
    auto tablet_id = next_id();
    txn_log.set_tablet_id(tablet_id);
    txn_log.set_txn_id(4);
    EXPECT_OK(_tablet_manager->put_txn_log(txn_log));
    _tablet_manager->metacache()->prune();

    int read_count = 0;
    int handler_called = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFileWithHeader::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_txn_log_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto inject_corruption = [&](void* arg) {
        ++read_count;
        *(Status*)arg = Status::Corruption("injected error");
    };
    SyncPoint::GetInstance()->SetCallBack("ProtobufFile::load::corruption", inject_corruption);
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", inject_corruption);
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_txn_log_handler", [&](void* arg) {
        ++handler_called;
        *(Status*)arg = Status::OK();
    });

    auto res = _tablet_manager->get_txn_log(tablet_id, 4);
    ASSERT_TRUE(res.status().is_corruption()) << res.status();
    EXPECT_EQ(0, handler_called);
    EXPECT_EQ(1, read_count);
}

// The combined txn log written by a combined-txn publish takes the same recovery path as a single
// txn log: drop the corrupted cache copy, re-read once, then serve every tablet's entry.
// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, combined_txnlog_read_corrupted_and_recover) {
    const int64_t txn_id = 5;
    auto partition_id = next_id();
    auto tablet_id_1 = next_id();
    auto tablet_id_2 = next_id();
    starrocks::CombinedTxnLogPB combined_log;
    for (auto tablet_id : {tablet_id_1, tablet_id_2}) {
        auto* log = combined_log.add_txn_logs();
        log->set_partition_id(partition_id);
        log->set_tablet_id(tablet_id);
        log->set_txn_id(txn_id);
    }
    EXPECT_OK(_tablet_manager->put_combined_txn_log(combined_log));

    int read_count = 0;
    int handler_called = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("ProtobufFileWithHeader::load::corruption");
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_txn_log_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    auto inject_first_read_corruption = [&](void* arg) {
        if (read_count++ == 0) {
            *(Status*)arg = Status::Corruption("injected error");
        }
    };
    SyncPoint::GetInstance()->SetCallBack("ProtobufFile::load::corruption", inject_first_read_corruption);
    SyncPoint::GetInstance()->SetCallBack("ProtobufFileWithHeader::load::corruption", inject_first_read_corruption);
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_txn_log_handler", [&](void* arg) {
        ++handler_called;
        *(Status*)arg = Status::OK();
    });

    auto log_path = _tablet_manager->combined_txn_log_location(tablet_id_1, txn_id);
    auto res = _tablet_manager->get_combined_txn_log(log_path);
    ASSERT_TRUE(res.ok()) << res.status();
    EXPECT_EQ(1, handler_called);
    EXPECT_EQ(2, read_count);
    ASSERT_EQ(2, res.value()->txn_logs_size());
    EXPECT_EQ(tablet_id_1, res.value()->txn_logs(0).tablet_id());
    EXPECT_EQ(tablet_id_2, res.value()->txn_logs(1).tablet_id());
    EXPECT_EQ(txn_id, res.value()->txn_logs(1).txn_id());
    // The healed copy, not the corrupted one, is what the metacache serves from now on.
    auto cached = _tablet_manager->metacache()->lookup_combined_txn_log(
            starrocks::lake::MetacacheKey::TEST_from_string(log_path));
    ASSERT_NE(nullptr, cached);
    EXPECT_EQ(2, cached->txn_logs_size());
}

// Compatibility: tablet metadata / txn logs written by an older BE without the checksum
// header (legacy plain protobuf) must still be read correctly through the new load path.
// This verifies the LAKE_META_HEADER_MAGIC_NUMBER detection: a legacy file does not carry
// the magic, so the reader must fall back to plain protobuf instead of failing; a file
// written with the checksum on does carry the magic and is read + verified.
// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, read_legacy_format_written_without_checksum) {
    auto old_flag = config::lake_enable_protobuf_file_checksum;
    DeferOp guard([old_flag]() { config::lake_enable_protobuf_file_checksum = old_flag; });

    // ---- tablet metadata: write legacy (no header), read with checksum enabled ----
    auto tablet_id = next_id();
    config::lake_enable_protobuf_file_checksum = false;
    starrocks::TabletMetadata metadata;
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    auto* rowset = metadata.add_rowsets();
    rowset->set_id(2);
    rowset->set_overlapped(false);
    rowset->set_data_size(1024);
    rowset->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    config::lake_enable_protobuf_file_checksum = true;
    _tablet_manager->metacache()->prune(); // drop cached PB so the read hits the file
    auto meta_res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    ASSERT_OK(meta_res.status());
    EXPECT_EQ(meta_res.value()->id(), tablet_id);
    EXPECT_EQ(meta_res.value()->version(), 2);
    ASSERT_EQ(meta_res.value()->rowsets_size(), 1);
    EXPECT_EQ(meta_res.value()->rowsets(0).num_rows(), 5);

    // ---- txn log: write legacy (no header), read with checksum enabled ----
    config::lake_enable_protobuf_file_checksum = false;
    starrocks::TxnLog legacy_log;
    legacy_log.set_tablet_id(tablet_id);
    legacy_log.set_txn_id(99);
    EXPECT_OK(_tablet_manager->put_txn_log(legacy_log));

    config::lake_enable_protobuf_file_checksum = true;
    _tablet_manager->metacache()->prune();
    auto log_res = _tablet_manager->get_txn_log(tablet_id, 99);
    ASSERT_OK(log_res.status());
    EXPECT_EQ(log_res.value()->tablet_id(), tablet_id);
    EXPECT_EQ(log_res.value()->txn_id(), 99);

    // ---- sanity: a checksummed txn log (magic present) is also read back correctly ----
    auto tablet_id2 = next_id();
    starrocks::TxnLog checksummed_log;
    checksummed_log.set_tablet_id(tablet_id2);
    checksummed_log.set_txn_id(100);
    EXPECT_OK(_tablet_manager->put_txn_log(checksummed_log)); // checksum on
    _tablet_manager->metacache()->prune();
    auto log_res2 = _tablet_manager->get_txn_log(tablet_id2, 100);
    ASSERT_OK(log_res2.status());
    EXPECT_EQ(log_res2.value()->tablet_id(), tablet_id2);
    EXPECT_EQ(log_res2.value()->txn_id(), 100);
}

TEST_F(LakeTabletManagerTest, txn_vlog_group_preserves_statement_metadata_and_rejects_old_reader) {
    // The general checksum switch must not make the new group format look like a plain TxnLogPB.
    lake::ConfigResetGuard<bool> checksum_guard(&config::lake_enable_protobuf_file_checksum, false);
    const auto tablet_id = next_id();
    const auto txn_id = next_id();
    auto first = std::make_shared<TxnLog>();
    first->set_tablet_id(tablet_id);
    first->set_txn_id(txn_id);
    first->mutable_load_id()->set_hi(11);
    first->mutable_load_id()->set_lo(0);
    auto* partial = first->mutable_op_write();
    partial->mutable_txn_meta()->add_partial_update_column_unique_ids(1);
    partial->mutable_txn_meta()->add_partial_rowset_footers()->set_position(10);
    // Exercise legacy-array normalization too: the sources need not have been written by this BE.
    partial->mutable_rowset()->add_deprecated_segments("delete.dat");
    partial->mutable_rowset()->set_num_rows(0);
    partial->add_deprecated_rewrite_segments("rewrite.dat");
    partial->add_deprecated_dels("delete.del");
    partial->add_del_op_offsets(0);
    auto second = std::make_shared<TxnLog>();
    second->set_tablet_id(tablet_id);
    second->set_txn_id(txn_id);
    second->mutable_load_id()->set_hi(22);
    second->mutable_load_id()->set_lo(0);
    auto* full = second->mutable_op_write();
    full->mutable_rowset()->set_num_rows(1);
    auto* segment = full->mutable_rowset()->add_segment_metas();
    segment->set_filename("insert.dat");
    segment->set_segment_idx(0);
    segment->set_num_rows(1);
    const auto original_first = first->SerializeAsString();
    const auto original_second = second->SerializeAsString();

    // The group goes to a file of its own: the legacy file of the version, and its metacache entry, stay as
    // they were, so no cached copy of either file can turn stale.
    ASSERT_OK(_tablet_manager->put_txn_vlog(second, 2));
    ASSERT_OK(_tablet_manager->put_txn_vlog_group({first, second}, 2));
    const auto legacy_path = _tablet_manager->txn_vlog_location(tablet_id, 2);
    EXPECT_NE(nullptr, _tablet_manager->metacache()->lookup_txn_log(lake::MetacacheKey::txn_log(legacy_path)));
    _tablet_manager->metacache()->prune();
    ASSIGN_OR_ABORT(auto legacy, _tablet_manager->get_txn_vlog(legacy_path, false));
    EXPECT_EQ(22, legacy->load_id().hi());
    const auto path = _tablet_manager->txn_vlog_group_location(tablet_id, 2);
    EXPECT_EQ(original_first, first->SerializeAsString());
    EXPECT_EQ(original_second, second->SerializeAsString());
    ASSIGN_OR_ABORT(auto logs, _tablet_manager->get_txn_vlog_group(path, false));
    ASSERT_EQ(2, logs.size());
    EXPECT_EQ(11, logs[0]->load_id().hi());
    EXPECT_EQ(22, logs[1]->load_id().hi());
    EXPECT_TRUE(logs[0]->op_write().has_txn_meta());
    EXPECT_FALSE(logs[1]->op_write().has_txn_meta());
    ASSERT_EQ(1, logs[0]->op_write().rewrite_segments_meta_size());
    EXPECT_EQ("rewrite.dat", logs[0]->op_write().rewrite_segments_meta(0).name());
    ASSERT_EQ(1, logs[0]->op_write().rowset().segment_metas_size());
    EXPECT_EQ("delete.dat", logs[0]->op_write().rowset().segment_metas(0).filename());
    ASSERT_EQ(1, logs[0]->op_write().del_op_offsets_size());
    EXPECT_EQ(0, logs[0]->op_write().del_op_offsets(0));
    EXPECT_EQ(0, logs[1]->op_write().rowset().segment_metas(0).segment_idx());
    // The old read path must fail before a reshard conversion could turn an empty parsed log into
    // a no-op for the target tablet. It must never return only the first statement.
    EXPECT_TRUE(_tablet_manager->get_txn_vlog(path, false).status().is_corruption());
}

TEST_F(LakeTabletManagerTest, txn_vlog_group_reads_both_legacy_single_log_formats) {
    lake::ConfigResetGuard<bool> checksum_guard(&config::lake_enable_protobuf_file_checksum, false);
    for (bool checksum : {false, true}) {
        config::lake_enable_protobuf_file_checksum = checksum;
        auto log = std::make_shared<TxnLog>();
        log->set_tablet_id(next_id());
        log->set_txn_id(next_id());
        // Legacy vlogs can hold non-write operations; a one-entry group must preserve that API.
        log->mutable_op_compaction()->set_compact_version(1);
        ASSERT_OK(_tablet_manager->put_txn_vlog_group({log}, 2));
        _tablet_manager->metacache()->prune();
        const auto path = _tablet_manager->txn_vlog_location(log->tablet_id(), 2);
        ASSIGN_OR_ABORT(auto old_read, _tablet_manager->get_txn_vlog(path, false));
        ASSIGN_OR_ABORT(auto group_read, _tablet_manager->get_txn_vlog_group(path, false));
        ASSERT_EQ(1, group_read.size());
        EXPECT_EQ(log->SerializeAsString(), old_read->SerializeAsString());
        EXPECT_EQ(log->SerializeAsString(), group_read[0]->SerializeAsString());
    }
}

TEST_F(LakeTabletManagerTest, txn_vlog_group_rejects_incomplete_or_inconsistent_groups) {
    lake::ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, false);
    const auto tablet_id = next_id();
    auto first = std::make_shared<TxnLog>();
    first->set_tablet_id(tablet_id);
    first->set_txn_id(next_id());
    first->mutable_op_write()->mutable_rowset()->set_num_rows(0);
    auto second = std::make_shared<TxnLog>(*first);
    EXPECT_TRUE(_tablet_manager->put_txn_vlog_group({}, 2).is_invalid_argument());
    EXPECT_TRUE(_tablet_manager->put_txn_vlog_group({nullptr}, 2).is_invalid_argument());
    second->set_tablet_id(tablet_id + 1);
    EXPECT_TRUE(_tablet_manager->put_txn_vlog_group({first, second}, 2).is_invalid_argument());
    second->set_tablet_id(tablet_id);
    second->set_txn_id(first->txn_id() + 1);
    EXPECT_TRUE(_tablet_manager->put_txn_vlog_group({first, second}, 2).is_invalid_argument());
    second->set_txn_id(first->txn_id());
    second->mutable_op_compaction();
    EXPECT_TRUE(_tablet_manager->put_txn_vlog_group({first, second}, 2).is_invalid_argument());
    second->clear_op_compaction();

    ASSERT_OK(_tablet_manager->put_txn_vlog_group({first, second}, 2));
    const auto path = _tablet_manager->txn_vlog_group_location(tablet_id, 2);
    ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(path));
    ASSIGN_OR_ABORT(auto content, file->read_all());
    ASSERT_GE(content.size(), sizeof(uint64_t));
    uint64_t magic = 0;
    std::memcpy(&magic, content.data(), sizeof(magic));
    CombinedTxnLogPB invalid;
    ASSERT_OK(ProtobufFileWithHeader(path, magic).save(invalid));
    EXPECT_TRUE(_tablet_manager->get_txn_vlog_group(path, false).status().is_corruption());
    invalid.add_txn_logs()->CopyFrom(*first);
    invalid.add_txn_logs()->CopyFrom(*second);
    invalid.mutable_txn_logs(1)->clear_txn_id();
    ASSERT_OK(ProtobufFileWithHeader(path, magic).save(invalid));
    EXPECT_TRUE(_tablet_manager->get_txn_vlog_group(path, false).status().is_corruption());
    invalid.mutable_txn_logs(1)->set_txn_id(first->txn_id() + 1);
    ASSERT_OK(ProtobufFileWithHeader(path, magic).save(invalid));
    EXPECT_TRUE(_tablet_manager->get_txn_vlog_group(path, false).status().is_corruption());
}

TEST_F(LakeTabletManagerTest, txn_vlog_group_checksum_detects_corrupt_payload) {
    lake::ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, false);
    auto log = std::make_shared<TxnLog>();
    log->set_tablet_id(next_id());
    log->set_txn_id(next_id());
    log->mutable_op_write()->mutable_rowset()->set_num_rows(1);
    ASSERT_OK(_tablet_manager->put_txn_vlog_group({log, log}, 2));
    const auto path = _tablet_manager->txn_vlog_group_location(log->tablet_id(), 2);
    auto fs = FileSystem::Default();
    ASSIGN_OR_ABORT(auto file, fs->new_random_access_file(path));
    ASSIGN_OR_ABORT(auto content, file->read_all());
    ASSERT_FALSE(content.empty());
    content.back() ^= 1;
    WritableFileOptions opts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    ASSIGN_OR_ABORT(auto writer, fs->new_writable_file(opts, path));
    ASSERT_OK(writer->append(content));
    ASSERT_OK(writer->close());
    auto result = _tablet_manager->get_txn_vlog_group(path, false);
    ASSERT_TRUE(result.status().is_corruption()) << result.status();
    EXPECT_THAT(result.status().to_string(), ::testing::HasSubstr("checksum"));
}

TEST_F(LakeTabletManagerTest, txn_log_inspection_reads_group_in_both_modes) {
    auto first = std::make_shared<TxnLog>();
    first->set_tablet_id(next_id());
    first->set_txn_id(next_id());
    first->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("first.dat");
    first->mutable_op_write()->mutable_txn_meta()->add_partial_update_column_unique_ids(1);
    auto second = std::make_shared<TxnLog>(*first);
    second->mutable_op_write()->clear_txn_meta();
    second->mutable_op_write()->mutable_rowset()->mutable_segment_metas(0)->set_filename("second.dat");
    ASSERT_OK(_tablet_manager->put_txn_vlog_group({first, second}, 2));
    const auto path = _tablet_manager->txn_vlog_group_location(first->tablet_id(), 2);
    ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(path));
    ASSIGN_OR_ABORT(auto content, file->read_all());
    for (auto mode : {lake::TxnLogInspectionMode::SINGLE, lake::TxnLogInspectionMode::COMBINED}) {
        ASSIGN_OR_ABORT(auto message, lake::decode_txn_log_for_inspection(content, mode));
        EXPECT_EQ(CombinedTxnLogPB::descriptor(), message->GetDescriptor());
        CombinedTxnLogPB group;
        ASSERT_TRUE(group.ParseFromString(message->SerializeAsString()));
        ASSERT_EQ(2, group.txn_logs_size());
        EXPECT_EQ("first.dat", group.txn_logs(0).op_write().rowset().segment_metas(0).filename());
        EXPECT_TRUE(group.txn_logs(0).op_write().has_txn_meta());
        EXPECT_EQ("second.dat", group.txn_logs(1).op_write().rowset().segment_metas(0).filename());
        EXPECT_FALSE(group.txn_logs(1).op_write().has_txn_meta());
    }
}

TEST_F(LakeTabletManagerTest, txn_log_inspection_preserves_legacy_plain_and_header_formats) {
    TxnLogPB single;
    single.set_tablet_id(next_id());
    single.set_txn_id(next_id());
    single.mutable_op_write()->mutable_rowset()->add_deprecated_segments("legacy.dat");
    CombinedTxnLogPB combined;
    combined.add_txn_logs()->CopyFrom(single);
    combined.add_txn_logs()->CopyFrom(single);
    const auto path = _tablet_manager->txn_vlog_location(single.tablet_id(), 2);
    for (auto mode : {lake::TxnLogInspectionMode::SINGLE, lake::TxnLogInspectionMode::COMBINED}) {
        const google::protobuf::Message& expected = mode == lake::TxnLogInspectionMode::SINGLE
                                                            ? static_cast<const google::protobuf::Message&>(single)
                                                            : static_cast<const google::protobuf::Message&>(combined);
        for (bool checksum : {false, true}) {
            if (checksum) {
                ASSERT_OK(ProtobufFileWithHeader(path, LAKE_META_HEADER_MAGIC_NUMBER).save(expected));
            } else {
                ASSERT_OK(ProtobufFile(path).save(expected));
            }
            ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(path));
            ASSIGN_OR_ABORT(auto content, file->read_all());
            ASSIGN_OR_ABORT(auto message, lake::decode_txn_log_for_inspection(content, mode));
            EXPECT_EQ(expected.GetDescriptor(), message->GetDescriptor());
            // Inspection retains deprecated fields, unlike the publishing reader's normalization.
            EXPECT_EQ(expected.SerializeAsString(), message->SerializeAsString());
        }
    }
}

TEST_F(LakeTabletManagerTest, txn_log_inspection_rejects_corrupt_and_truncated_headers) {
    TxnLogPB single;
    single.set_tablet_id(next_id());
    single.set_txn_id(next_id());
    CombinedTxnLogPB combined;
    combined.add_txn_logs()->CopyFrom(single);
    combined.add_txn_logs()->CopyFrom(single);
    const auto path = _tablet_manager->txn_vlog_location(single.tablet_id(), 2);
    for (auto mode : {lake::TxnLogInspectionMode::SINGLE, lake::TxnLogInspectionMode::COMBINED}) {
        for (bool grouped : {false, true}) {
            const google::protobuf::Message& input = grouped || mode == lake::TxnLogInspectionMode::COMBINED
                                                             ? static_cast<const google::protobuf::Message&>(combined)
                                                             : static_cast<const google::protobuf::Message&>(single);
            ASSERT_OK(ProtobufFileWithHeader(path, grouped ? lake::kTxnVlogGroupMagic : LAKE_META_HEADER_MAGIC_NUMBER)
                              .save(input));
            ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(path));
            ASSIGN_OR_ABORT(auto content, file->read_all());
            ASSERT_FALSE(content.empty());
            auto damaged = content;
            damaged.back() ^= 1;
            auto corrupt = lake::decode_txn_log_for_inspection(damaged, mode);
            ASSERT_TRUE(corrupt.status().is_corruption()) << corrupt.status();
            EXPECT_THAT(corrupt.status().to_string(), ::testing::HasSubstr("checksum"));
            content.pop_back();
            EXPECT_TRUE(lake::decode_txn_log_for_inspection(content, mode).status().is_corruption());
            EXPECT_TRUE(lake::decode_txn_log_for_inspection(std::string_view{}, mode).status().is_corruption());
        }
    }
}

TEST_F(LakeTabletManagerTest, txn_vlog_group_rereads_after_corrupted_cache_drop) {
    lake::ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, true);
    auto log = std::make_shared<TxnLog>();
    log->set_tablet_id(next_id());
    log->set_txn_id(next_id());
    log->mutable_op_write()->mutable_rowset()->set_num_rows(1);
    ASSERT_OK(_tablet_manager->put_txn_vlog_group({log, log}, 2));
    const auto path = _tablet_manager->txn_vlog_group_location(log->tablet_id(), 2);
    auto fs = FileSystem::Default();
    ASSIGN_OR_ABORT(auto file, fs->new_random_access_file(path));
    ASSIGN_OR_ABORT(auto intact, file->read_all());
    auto damaged = intact;
    ASSERT_FALSE(damaged.empty());
    damaged.back() ^= 1;
    auto overwrite = [&](const std::string& content) -> Status {
        WritableFileOptions opts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_RETURN(auto writer, fs->new_writable_file(opts, path));
        RETURN_IF_ERROR(writer->append(content));
        return writer->close();
    };
    bool restore_on_drop = false;
    int cache_drops = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_txn_log_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_txn_log_handler", [&](void* arg) {
        ++cache_drops;
        // The local filesystem has no cache. Restoring the intact object stands in for a cache
        // drop exposing the healthy remote copy; leaving it damaged tests the bounded retry.
        *static_cast<Status*>(arg) = restore_on_drop ? overwrite(intact) : Status::OK();
    });
    for (bool restore : {false, true}) {
        restore_on_drop = restore;
        cache_drops = 0;
        ASSERT_OK(overwrite(damaged));
        auto result = _tablet_manager->get_txn_vlog_group(path, false);
        EXPECT_EQ(1, cache_drops);
        if (restore) {
            ASSERT_OK(result.status());
            ASSERT_EQ(2, result->size());
            EXPECT_EQ(log->txn_id(), result->front()->txn_id());
        } else {
            EXPECT_TRUE(result.status().is_corruption()) << result.status();
        }
    }
}

// Bytes that pass their checksum and still fail validation are wrong as written: report them without dropping
// the cached copy and reading the same bytes again. A headerless legacy log has no checksum, so its validation
// failure may still be a damaged cached copy and keeps going through the corruption handler.
TEST_F(LakeTabletManagerTest, txn_vlog_group_validation_failure_skips_cache_recovery) {
    lake::ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, true);
    int cache_drops = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_txn_log_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_txn_log_handler", [&](void* arg) {
        ++cache_drops;
        *static_cast<Status*>(arg) = Status::OK();
    });

    TxnLogPB statement;
    statement.set_tablet_id(next_id());
    statement.set_txn_id(next_id());
    statement.mutable_op_write()->mutable_rowset()->set_num_rows(1);
    CombinedTxnLogPB mismatched;
    mismatched.add_txn_logs()->CopyFrom(statement);
    mismatched.add_txn_logs()->CopyFrom(statement);
    mismatched.mutable_txn_logs(1)->set_txn_id(statement.txn_id() + 1);
    const auto group_path = _tablet_manager->txn_vlog_group_location(statement.tablet_id(), 2);
    ASSERT_OK(ProtobufFileWithHeader(group_path, lake::kTxnVlogGroupMagic).save(mismatched));
    auto group = _tablet_manager->get_txn_vlog_group(group_path, false);
    EXPECT_TRUE(group.status().is_corruption()) << group.status();
    EXPECT_EQ(0, cache_drops);

    TxnLogPB without_ids;
    without_ids.mutable_op_write()->mutable_rowset()->set_num_rows(1);
    const auto legacy_path = _tablet_manager->txn_vlog_location(statement.tablet_id(), 2);
    ASSERT_OK(ProtobufFile(legacy_path).save(without_ids));
    auto legacy = _tablet_manager->get_txn_vlog_group(legacy_path, false);
    EXPECT_TRUE(legacy.status().is_corruption()) << legacy.status();
    EXPECT_EQ(1, cache_drops);
}

// Neither version log file is ever rewritten in the other format, so a cached copy stays valid and the reads of
// replay and of a retry that reuses the group go through the disk cache instead of to remote storage.
TEST_F(LakeTabletManagerTest, txn_vlog_group_reads_go_through_the_disk_cache) {
    lake::ConfigResetGuard group_write_guard(&config::lake_enable_txn_vlog_group, false);
    const int64_t tablet_id = next_id();
    const int64_t txn_id = next_id();
    auto first = std::make_shared<TxnLog>();
    first->set_tablet_id(tablet_id);
    first->set_txn_id(txn_id);
    first->mutable_load_id()->set_hi(66273);
    first->mutable_load_id()->set_lo(1);
    first->mutable_op_write()->mutable_rowset()->set_num_rows(0);
    auto second = std::make_shared<TxnLog>(*first);
    second->mutable_load_id()->set_lo(2);
    ASSERT_OK(_tablet_manager->put_txn_log(first));
    ASSERT_OK(_tablet_manager->put_txn_log(second));

    const int64_t version = 2;
    ASSERT_OK(_tablet_manager->put_txn_vlog_group({first, second}, version));
    const auto path = _tablet_manager->txn_vlog_group_location(tablet_id, version);
    auto cache_fs = std::make_shared<LocalCacheFileSystem>(path, FileSystem::Default());
    ASSERT_OK(cache_fs->create_dir_recursive(_location_provider->txn_log_root_location(tablet_id)));
    {
        ASSIGN_OR_ABORT(auto remote_file, FileSystem::Default()->new_random_access_file(path));
        ASSIGN_OR_ABORT(auto content, remote_file->read_all());
        ASSIGN_OR_ABORT(auto cached_file, cache_fs->new_writable_file(path));
        ASSERT_OK(cached_file->append(content));
        ASSERT_OK(cached_file->close());
    }

    ScopedLocalCacheFileSystem local_cache_scope(cache_fs);

    // Replay finds no legacy file and reads the group.
    std::string read_path;
    ASSIGN_OR_ABORT(auto logs, _tablet_manager->get_txn_vlog_group(tablet_id, version, &read_path));
    EXPECT_EQ(path, read_path);
    ASSERT_EQ(2, logs.size());
    EXPECT_EQ(first->load_id().SerializeAsString(), logs[0]->load_id().SerializeAsString());
    EXPECT_EQ(second->load_id().SerializeAsString(), logs[1]->load_id().SerializeAsString());
    EXPECT_EQ(1, cache_fs->cached_reads);

    // A retry that lacks a source looks the group up and validates it through the cache as well.
    ASSERT_OK(fs::delete_file(_tablet_manager->txn_log_location(tablet_id, txn_id, first->load_id())));
    _tablet_manager->metacache()->prune();
    TxnInfoPB info;
    info.set_txn_id(txn_id);
    info.add_load_ids()->CopyFrom(first->load_id());
    info.add_load_ids()->CopyFrom(second->load_id());
    ASSERT_OK(lake::publish_log_version(_tablet_manager, tablet_id, std::span<const TxnInfoPB>(&info, 1), &version));
    EXPECT_EQ(2, cache_fs->cached_reads);
    EXPECT_EQ(0, cache_fs->remote_reads);
}

// A version log is the legacy file when there is one. publish_log_version never adds a group next to it, but
// should two writers still race, every reader takes the same file.
TEST_F(LakeTabletManagerTest, txn_vlog_group_read_prefers_the_legacy_file) {
    const int64_t tablet_id = next_id();
    auto first = std::make_shared<TxnLog>();
    first->set_tablet_id(tablet_id);
    first->set_txn_id(next_id());
    first->mutable_load_id()->set_hi(1);
    first->mutable_load_id()->set_lo(0);
    first->mutable_op_write()->mutable_rowset()->set_num_rows(1);
    auto second = std::make_shared<TxnLog>(*first);
    second->mutable_load_id()->set_hi(2);
    auto merged = std::make_shared<TxnLog>(*first);
    merged->clear_load_id();
    merged->mutable_op_write()->mutable_rowset()->set_num_rows(2);

    ASSERT_OK(_tablet_manager->put_txn_vlog_group({first, second}, 2));
    EXPECT_TRUE(fs::path_exist(_tablet_manager->txn_vlog_group_location(tablet_id, 2)));
    ASSERT_OK(_tablet_manager->put_txn_vlog(merged, 2));
    _tablet_manager->metacache()->prune();
    std::string read_path;
    ASSIGN_OR_ABORT(auto logs, _tablet_manager->get_txn_vlog_group(tablet_id, 2, &read_path));
    EXPECT_EQ(_tablet_manager->txn_vlog_location(tablet_id, 2), read_path);
    ASSERT_EQ(1, logs.size());
    EXPECT_EQ(2, logs[0]->op_write().rowset().num_rows());

    // A damaged legacy file gives way to the group next to it.
    {
        WritableFileOptions opts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto writer, FileSystem::Default()->new_writable_file(
                                             opts, _tablet_manager->txn_vlog_location(tablet_id, 2)));
        ASSERT_OK(writer->append("damaged"));
        ASSERT_OK(writer->close());
    }
    _tablet_manager->metacache()->prune();
    ASSIGN_OR_ABORT(logs, _tablet_manager->get_txn_vlog_group(tablet_id, 2, &read_path));
    EXPECT_EQ(_tablet_manager->txn_vlog_group_location(tablet_id, 2), read_path);
    ASSERT_EQ(2, logs.size());

    // With neither file the read reports the legacy one, as it did before statement groups existed.
    auto missing = _tablet_manager->get_txn_vlog_group(tablet_id, 3, &read_path);
    EXPECT_TRUE(missing.status().is_not_found()) << missing.status();
    EXPECT_EQ(_tablet_manager->txn_vlog_location(tablet_id, 3), read_path);
    auto legacy_missing = _tablet_manager->get_txn_vlog(_tablet_manager->txn_vlog_location(tablet_id, 3), false);
    EXPECT_EQ(legacy_missing.status().message(), missing.status().message());
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, create_tablet) {
    auto fs = FileSystem::Default();
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.__set_enable_persistent_index(true);
    req.__set_persistent_index_type(TPersistentIndexType::LOCAL);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    EXPECT_TRUE(fs->path_exists(_location_provider->tablet_metadata_location(tablet_id, 1)).ok());
    EXPECT_TRUE(fs->path_exists(_location_provider->schema_file_location(tablet_id, schema_id)).ok());
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1, metadata->version());
    EXPECT_EQ(1, metadata->next_rowset_id());
    EXPECT_FALSE(metadata->has_commit_time());
    EXPECT_EQ(0, metadata->rowsets_size());
    EXPECT_EQ(0, metadata->cumulative_point());
    EXPECT_FALSE(metadata->has_delvec_meta());
    EXPECT_TRUE(metadata->enable_persistent_index());
    EXPECT_EQ(TPersistentIndexType::LOCAL, metadata->persistent_index_type());
    EXPECT_EQ(CompactionStrategyPB::DEFAULT, metadata->compaction_strategy());
}

TEST_F(LakeTabletManagerTest, create_tablet_enable_tablet_creation_optimization) {
    auto fs = FileSystem::Default();
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.__set_enable_persistent_index(true);
    req.__set_persistent_index_type(TPersistentIndexType::LOCAL);
    req.__set_enable_tablet_creation_optimization(true);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    EXPECT_TRUE(fs->path_exists(_tablet_manager->tablet_initial_metadata_location(tablet_id)).ok());
    EXPECT_TRUE(fs->path_exists(_location_provider->schema_file_location(tablet_id, schema_id)).ok());
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1, metadata->version());
    EXPECT_EQ(1, metadata->next_rowset_id());
    EXPECT_FALSE(metadata->has_commit_time());
    EXPECT_EQ(0, metadata->rowsets_size());
    EXPECT_EQ(0, metadata->cumulative_point());
    EXPECT_FALSE(metadata->has_delvec_meta());
    EXPECT_TRUE(metadata->enable_persistent_index());
    EXPECT_EQ(TPersistentIndexType::LOCAL, metadata->persistent_index_type());

    ASSIGN_OR_ABORT(auto meta_iter, _tablet_manager->list_tablet_metadata(tablet_id));
    EXPECT_TRUE(meta_iter.has_next());
    ASSIGN_OR_ABORT(metadata, meta_iter.next());
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1, metadata->version());
    EXPECT_EQ(1, metadata->next_rowset_id());
    EXPECT_FALSE(metadata->has_commit_time());
    EXPECT_EQ(0, metadata->rowsets_size());
    EXPECT_EQ(0, metadata->cumulative_point());
    EXPECT_FALSE(metadata->has_delvec_meta());
    EXPECT_TRUE(metadata->enable_persistent_index());
    EXPECT_EQ(TPersistentIndexType::LOCAL, metadata->persistent_index_type());
    EXPECT_EQ(CompactionStrategyPB::DEFAULT, metadata->compaction_strategy());
}

TEST_F(LakeTabletManagerTest, create_tablet_with_duplicate_column_id_or_name) {
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.__set_enable_persistent_index(true);
    req.__set_persistent_index_type(TPersistentIndexType::LOCAL);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
    req.tablet_schema.columns.resize(2);
    auto& c0 = req.tablet_schema.columns[0];
    c0.__set_is_key(true);
    c0.__set_is_allow_null(false);
    c0.__set_column_name("c0");
    c0.__set_aggregation_type(TAggregationType::NONE);
    c0.__set_col_unique_id(0);
    c0.__set_type_desc(ExprsTestHelper::SmallIntTTypeDesc);
    auto& c1 = req.tablet_schema.columns[1];
    c1 = c0;
    c1.__set_column_name("c1");
    auto st = _tablet_manager->create_tablet(req);
    ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, st.code());
    ASSERT_TRUE(MatchPattern(st.message(), "*Duplicate column id*")) << st.message();

    c1.__set_col_unique_id(1);
    c1.__set_column_name(c0.column_name);
    st = _tablet_manager->create_tablet(req);
    ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, st.code());
    ASSERT_TRUE(MatchPattern(st.message(), "*Duplicate column name*")) << st.message();
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, create_tablet_without_schema_file) {
    auto fs = FileSystem::Default();

    for (auto create_schema_file : {false, true}) {
        auto tablet_id = next_id();
        auto schema_id = next_id();

        TCreateTabletReq req;
        req.tablet_id = tablet_id;
        req.__set_version(1);
        req.__set_version_hash(0);
        req.tablet_schema.__set_id(schema_id);
        req.tablet_schema.__set_schema_hash(270068375);
        req.tablet_schema.__set_short_key_column_count(2);
        req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
        req.__set_create_schema_file(create_schema_file);
        EXPECT_OK(_tablet_manager->create_tablet(req));
        EXPECT_TRUE(_tablet_manager->get_tablet(tablet_id).ok());
        EXPECT_TRUE(fs->path_exists(_location_provider->tablet_metadata_location(tablet_id, 1)).ok());
        auto st = fs->path_exists(_location_provider->schema_file_location(tablet_id, schema_id));
        if (create_schema_file) {
            EXPECT_TRUE(st.ok()) << st;
        } else {
            EXPECT_TRUE(st.is_not_found()) << st;
        }
    }
}

TEST_F(LakeTabletManagerTest, create_tablet_with_compaction_strategy) {
    auto fs = FileSystem::Default();
    auto tablet_id = next_id();
    auto schema_id = next_id();
    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.__set_enable_persistent_index(true);
    req.__set_persistent_index_type(TPersistentIndexType::LOCAL);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
    req.__set_compaction_strategy(TCompactionStrategy::REAL_TIME);
    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    EXPECT_TRUE(fs->path_exists(_location_provider->tablet_metadata_location(tablet_id, 1)).ok());
    EXPECT_TRUE(fs->path_exists(_location_provider->schema_file_location(tablet_id, schema_id)).ok());
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1, metadata->version());
    EXPECT_EQ(1, metadata->next_rowset_id());
    EXPECT_FALSE(metadata->has_commit_time());
    EXPECT_EQ(0, metadata->rowsets_size());
    EXPECT_EQ(0, metadata->cumulative_point());
    EXPECT_FALSE(metadata->has_delvec_meta());
    EXPECT_TRUE(metadata->enable_persistent_index());
    EXPECT_EQ(TPersistentIndexType::LOCAL, metadata->persistent_index_type());
    EXPECT_EQ(CompactionStrategyPB::REAL_TIME, metadata->compaction_strategy());
}

TEST_F(LakeTabletManagerTest, create_tablet_with_range) {
    auto fs = FileSystem::Default();
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

    // Set tablet range with lower and upper bounds
    TTabletRange range;
    TTuple lower_bound;
    TVariant lower_val1;
    TTypeDesc type_desc_int;
    type_desc_int.types.resize(1);
    type_desc_int.types[0].type = TTypeNodeType::SCALAR;
    type_desc_int.types[0].scalar_type.type = TPrimitiveType::INT;
    type_desc_int.types[0].__isset.scalar_type = true;
    type_desc_int.__isset.types = true;
    lower_val1.__set_type(type_desc_int);
    lower_val1.__set_value("100");
    lower_val1.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(lower_val1);

    TVariant lower_val2;
    TTypeDesc type_desc_varchar;
    type_desc_varchar.types.resize(1);
    type_desc_varchar.types[0].type = TTypeNodeType::SCALAR;
    type_desc_varchar.types[0].scalar_type.type = TPrimitiveType::VARCHAR;
    type_desc_varchar.types[0].scalar_type.len = 10;
    type_desc_varchar.types[0].__isset.scalar_type = true;
    type_desc_varchar.__isset.types = true;
    lower_val2.__set_type(type_desc_varchar);
    lower_val2.__set_value("abc");
    lower_val2.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(lower_val2);

    TTuple upper_bound;
    TVariant upper_val1;
    upper_val1.__set_type(type_desc_int);
    upper_val1.__set_value("200");
    upper_val1.__set_variant_type(TVariantType::NORMAL_VALUE);
    upper_bound.values.push_back(upper_val1);

    TVariant upper_val2;
    upper_val2.__set_type(type_desc_varchar);
    upper_val2.__set_value("xyz");
    upper_val2.__set_variant_type(TVariantType::NORMAL_VALUE);
    upper_bound.values.push_back(upper_val2);

    range.__set_lower_bound(lower_bound);
    range.__set_upper_bound(upper_bound);
    range.__set_lower_bound_included(true);
    range.__set_upper_bound_included(false);
    req.__set_range(range);

    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    EXPECT_TRUE(fs->path_exists(_location_provider->tablet_metadata_location(tablet_id, 1)).ok());
    EXPECT_TRUE(fs->path_exists(_location_provider->schema_file_location(tablet_id, schema_id)).ok());

    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1, metadata->version());

    // Verify range is set correctly
    EXPECT_TRUE(metadata->has_range());
    const auto& pb_range = metadata->range();
    EXPECT_TRUE(pb_range.has_lower_bound());
    EXPECT_EQ(2, pb_range.lower_bound().values_size());
    EXPECT_EQ("100", pb_range.lower_bound().values(0).value());
    EXPECT_EQ("abc", pb_range.lower_bound().values(1).value());

    EXPECT_TRUE(pb_range.has_upper_bound());
    EXPECT_EQ(2, pb_range.upper_bound().values_size());
    EXPECT_EQ("200", pb_range.upper_bound().values(0).value());
    EXPECT_EQ("xyz", pb_range.upper_bound().values(1).value());

    EXPECT_TRUE(pb_range.has_lower_bound_included());
    EXPECT_TRUE(pb_range.lower_bound_included());
    EXPECT_TRUE(pb_range.has_upper_bound_included());
    EXPECT_FALSE(pb_range.upper_bound_included());
}

TEST_F(LakeTabletManagerTest, create_tablet_with_range_null_values) {
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

    // Set tablet range with NULL values
    TTabletRange range;
    TTuple lower_bound;
    TVariant null_val;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.type = TPrimitiveType::INT;
    type_desc.types[0].__isset.scalar_type = true;
    type_desc.__isset.types = true;
    null_val.__set_type(type_desc);
    null_val.__set_variant_type(TVariantType::NULL_VALUE);
    lower_bound.values.push_back(null_val);
    range.__set_lower_bound(lower_bound);
    req.__set_range(range);

    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));

    // Verify range with NULL value
    EXPECT_TRUE(metadata->has_range());
    const auto& pb_range = metadata->range();
    EXPECT_TRUE(pb_range.has_lower_bound());
    EXPECT_EQ(1, pb_range.lower_bound().values_size());
    EXPECT_EQ(VariantTypePB::NULL_VALUE, pb_range.lower_bound().values(0).variant_type());
}

// MINIMUM/MAXIMUM variants should be rejected — FE must map them to NULL_VALUE.
TEST_F(LakeTabletManagerTest, create_tablet_with_range_rejects_min_max) {
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

    TTabletRange range;
    TTuple lower_bound;
    TVariant min_val;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.type = TPrimitiveType::BIGINT;
    type_desc.types[0].__isset.scalar_type = true;
    type_desc.__isset.types = true;
    min_val.__set_type(type_desc);
    min_val.__set_variant_type(TVariantType::MINIMUM);
    lower_bound.values.push_back(min_val);
    range.__set_lower_bound(lower_bound);
    req.__set_range(range);

    auto status = _tablet_manager->create_tablet(req);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is_invalid_argument());
}

TEST_F(LakeTabletManagerTest, create_tablet_without_range) {
    // Test backward compatibility: create tablet without range
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
    // Explicitly not setting range

    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));

    // Verify no range is set
    EXPECT_FALSE(metadata->has_range());
}

// A range-distribution partition creates every tablet with its own version-1 metadata and range. That
// metadata must win over a partition-shared version-1 object in the same directory (an older partition
// layout), and every later version must keep the tablet's own range, whether it is written per tablet or
// into a bundle.
TEST_F(LakeTabletManagerTest, per_tablet_initial_metadata_keeps_each_tablet_range) {
    auto make_int_bound = [](const std::string& value) {
        TTypeDesc type_desc;
        type_desc.types.resize(1);
        type_desc.types[0].type = TTypeNodeType::SCALAR;
        type_desc.types[0].scalar_type.type = TPrimitiveType::INT;
        type_desc.types[0].__isset.scalar_type = true;
        type_desc.__isset.types = true;
        TVariant variant;
        variant.__set_type(type_desc);
        variant.__set_value(value);
        variant.__set_variant_type(TVariantType::NORMAL_VALUE);
        TTuple tuple;
        tuple.values.push_back(variant);
        return tuple;
    };
    auto make_request = [&](int64_t tablet_id, int64_t schema_id, const std::string* lower, const std::string* upper,
                            bool shared) {
        TCreateTabletReq req;
        req.tablet_id = tablet_id;
        req.__set_version(1);
        req.__set_version_hash(0);
        req.__set_enable_tablet_creation_optimization(shared);
        req.tablet_schema.__set_id(schema_id);
        req.tablet_schema.__set_schema_hash(270068375);
        req.tablet_schema.__set_short_key_column_count(1);
        req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
        TTabletRange range;
        if (lower != nullptr) {
            range.__set_lower_bound(make_int_bound(*lower));
            range.__set_lower_bound_included(true);
        }
        if (upper != nullptr) {
            range.__set_upper_bound(make_int_bound(*upper));
            range.__set_upper_bound_included(false);
        }
        req.__set_range(range);
        return req;
    };

    const std::string v100 = "100";
    const std::string v200 = "200";
    const auto schema_id = next_id();
    const auto first_id = next_id();
    const auto second_id = next_id();
    const auto third_id = next_id();
    // The older layout: one shared object, written from the first tablet, carrying (-inf, 100).
    ASSERT_OK(_tablet_manager->create_tablet(make_request(first_id, schema_id, nullptr, &v100, true)));
    // The per-tablet layout for [100, 200) and [200, +inf).
    ASSERT_OK(_tablet_manager->create_tablet(make_request(second_id, schema_id, &v100, &v200, false)));
    ASSERT_OK(_tablet_manager->create_tablet(make_request(third_id, schema_id, &v200, nullptr, false)));
    _tablet_manager->metacache()->prune();

    auto expect_range = [](const TabletMetadataPtr& metadata, const std::string* lower, const std::string* upper) {
        ASSERT_TRUE(metadata->has_range());
        ASSERT_EQ(lower != nullptr, metadata->range().has_lower_bound());
        if (lower != nullptr) {
            EXPECT_EQ(*lower, metadata->range().lower_bound().values(0).value());
        }
        ASSERT_EQ(upper != nullptr, metadata->range().has_upper_bound());
        if (upper != nullptr) {
            EXPECT_EQ(*upper, metadata->range().upper_bound().values(0).value());
        }
    };

    ASSIGN_OR_ABORT(auto second_v1, _tablet_manager->get_tablet_metadata(second_id, 1));
    expect_range(second_v1, &v100, &v200);
    ASSIGN_OR_ABORT(auto third_v1, _tablet_manager->get_tablet_metadata(third_id, 1));
    expect_range(third_v1, &v200, nullptr);

    // Version 2 written per tablet keeps the range.
    auto publish_empty_write = [&](int64_t tablet_id, int64_t txn_id, bool skip_write_tablet_metadata) {
        auto txn_log = std::make_shared<TxnLog>();
        txn_log->set_tablet_id(tablet_id);
        txn_log->set_txn_id(txn_id);
        txn_log->mutable_op_write()->mutable_rowset()->set_num_rows(0);
        txn_log->mutable_op_write()->mutable_rowset()->set_data_size(0);
        txn_log->mutable_op_write()->mutable_rowset()->set_overlapped(false);
        CHECK_OK(_tablet_manager->put_txn_log(txn_log));
        TxnInfoPB txn_info;
        txn_info.set_txn_id(txn_id);
        txn_info.set_commit_time(time(nullptr));
        txn_info.set_combined_txn_log(false);
        txn_info.set_txn_type(TXN_NORMAL);
        return lake::publish_version(_tablet_manager, lake::PublishTabletInfo(tablet_id), /*base_version=*/1,
                                     /*new_version=*/2, std::span<const TxnInfoPB>(&txn_info, 1),
                                     skip_write_tablet_metadata);
    };
    ASSIGN_OR_ABORT(auto second_v2, publish_empty_write(second_id, next_id(), false));
    expect_range(second_v2, &v100, &v200);

    // Version 2 written into a bundle (what an aggregate publish does) keeps the range too.
    ASSIGN_OR_ABORT(auto third_v2, publish_empty_write(third_id, next_id(), true));
    std::map<int64_t, TabletMetadataPB> bundle;
    bundle.emplace(third_id, *third_v2);
    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(bundle));
    _tablet_manager->metacache()->prune();
    ASSIGN_OR_ABORT(auto third_v2_read, _tablet_manager->get_tablet_metadata(third_id, 2));
    expect_range(third_v2_read, &v200, nullptr);
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, list_tablet_meta) {
    starrocks::TabletMetadata metadata;
    auto tablet_id = next_id();
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    auto rowset_meta_pb = metadata.add_rowsets();
    rowset_meta_pb->set_id(2);
    rowset_meta_pb->set_overlapped(false);
    rowset_meta_pb->set_data_size(1024);
    rowset_meta_pb->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    metadata.set_version(3);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    metadata.set_id(next_id());
    metadata.set_version(2);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    ASSIGN_OR_ABORT(auto metaIter, _tablet_manager->list_tablet_metadata(tablet_id));

    std::vector<std::string> objects;
    while (metaIter.has_next()) {
        ASSIGN_OR_ABORT(auto tabletmeta_ptr, metaIter.next());
        objects.emplace_back(fmt::format("{:016X}_{:016X}.meta", tabletmeta_ptr->id(), tabletmeta_ptr->version()));
    }

    EXPECT_EQ(objects.size(), 2);
    auto iter = std::find(objects.begin(), objects.end(), fmt::format("{:016X}_{:016X}.meta", tablet_id, 2));
    EXPECT_TRUE(iter != objects.end());
    iter = std::find(objects.begin(), objects.end(), fmt::format("{:016X}_{:016X}.meta", tablet_id, 3));
    EXPECT_TRUE(iter != objects.end());
}

// TODO: enable this test.
// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, DISABLED_put_get_tabletmetadata_witch_cache_evict) {
    int64_t tablet_id = 23456;
    std::vector<TabletMetadataPtr> vec;

    // we set meta cache capacity to 16K, and each meta here cost 232 bytes,putting 64 tablet meta will fill up the cache space.
    for (int i = 0; i < 64; ++i) {
        auto metadata = std::make_shared<TabletMetadata>();
        metadata->set_id(tablet_id);
        metadata->set_version(2 + i);
        auto rowset_meta_pb = metadata->add_rowsets();
        rowset_meta_pb->set_id(2);
        rowset_meta_pb->set_overlapped(false);
        rowset_meta_pb->set_data_size(1024);
        rowset_meta_pb->set_num_rows(5);
        EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));
        vec.emplace_back(metadata);
    }

    // get version 4 from cache
    {
        auto res = _tablet_manager->get_tablet_metadata(tablet_id, 4);
        EXPECT_TRUE(res.ok());
        EXPECT_EQ(res.value()->id(), tablet_id);
        EXPECT_EQ(res.value()->version(), 4);
    }

    // put another 32 tablet meta to trigger cache eviction.
    for (int i = 0; i < 32; ++i) {
        auto metadata = std::make_shared<TabletMetadata>();
        metadata->set_id(tablet_id);
        metadata->set_version(66 + i);
        auto rowset_meta_pb = metadata->add_rowsets();
        rowset_meta_pb->set_id(2);
        rowset_meta_pb->set_overlapped(false);
        rowset_meta_pb->set_data_size(1024);
        rowset_meta_pb->set_num_rows(5);
        EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));
    }

    // test eviction result;
    {
        // version 4 expect not evicted
        auto res = _tablet_manager->get_tablet_metadata(tablet_id, 4);
        EXPECT_TRUE(res.ok());
        EXPECT_EQ(res.value()->id(), tablet_id);
        EXPECT_EQ(res.value()->version(), 4);
        EXPECT_EQ(res.value().get(), vec[2].get());
    }
    {
        // version 6 expect evicted
        auto res = _tablet_manager->get_tablet_metadata(tablet_id, 6);
        EXPECT_TRUE(res.ok());
        EXPECT_EQ(res.value()->id(), tablet_id);
        EXPECT_EQ(res.value()->version(), 6);
        EXPECT_NE(res.value().get(), vec[4].get());
    }
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, tablet_schema_load) {
    starrocks::TabletMetadata metadata;
    auto tablet_id = next_id();
    metadata.set_id(tablet_id);
    metadata.set_version(2);

    auto schema = metadata.mutable_schema();
    schema->set_id(10);
    schema->set_num_short_key_columns(1);
    schema->set_keys_type(DUP_KEYS);
    schema->set_num_rows_per_row_block(65535);
    auto c0 = schema->add_column();
    {
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    auto c1 = schema->add_column();
    {
        c1->set_unique_id(1);
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
    }
    ASSERT_OK(_tablet_manager->put_tablet_metadata(metadata));

    const TabletSchema* ptr = nullptr;

    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    {
        auto st = tablet.get_schema();
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(st.value()->id(), 10);
        EXPECT_EQ(st.value()->num_columns(), 2);
        EXPECT_EQ(st.value()->column(0).name(), "c0");
        EXPECT_EQ(st.value()->column(1).name(), "c1");
        ptr = st.value().get();
    }
    {
        auto st = tablet.get_schema();
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(st.value()->id(), 10);
        EXPECT_EQ(st.value()->num_columns(), 2);
        EXPECT_EQ(st.value()->column(0).name(), "c0");
        EXPECT_EQ(st.value()->column(1).name(), "c1");
        EXPECT_EQ(ptr, st.value().get());
    }
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, create_from_base_tablet) {
    // Create base tablet:
    //  - c0 BIGINT KEY
    //  - c1 INT
    //  - c2 FLOAT
    {
        TCreateTabletReq req;
        req.tablet_id = 65535;
        req.__set_version(1);
        req.tablet_schema.__set_id(next_id());
        req.tablet_schema.__set_schema_hash(0);
        req.tablet_schema.__set_short_key_column_count(1);
        req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

        auto& c0 = req.tablet_schema.columns.emplace_back();
        c0.column_name = "c0";
        c0.is_key = true;
        c0.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        c0.is_allow_null = false;

        auto& c1 = req.tablet_schema.columns.emplace_back();
        c1.column_name = "c1";
        c1.is_key = false;
        c1.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        c1.is_allow_null = false;
        c1.default_value = "10";

        auto& c2 = req.tablet_schema.columns.emplace_back();
        c2.column_name = "c2";
        c2.is_key = false;
        c2.__set_type_desc(ExprsTestHelper::FloatTTypeDesc);
        c2.is_allow_null = false;
        EXPECT_OK(_tablet_manager->create_tablet(req));

        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(65535, 1));
        auto schema = tablet.get_schema();
        ASSERT_EQ(0, schema->column(0).unique_id());
        ASSERT_EQ(1, schema->column(1).unique_id());
        ASSERT_EQ(2, schema->column(2).unique_id());
        ASSERT_EQ(3, schema->next_column_unique_id());
    }
    // Add a new column "c3" based on tablet 65535
    {
        TCreateTabletReq req;
        req.tablet_id = 65536;
        req.__set_version(1);
        req.__set_base_tablet_id(65535);
        req.tablet_schema.__set_id(next_id());
        req.tablet_schema.__set_schema_hash(0);
        req.tablet_schema.__set_short_key_column_count(1);
        req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

        auto& c0 = req.tablet_schema.columns.emplace_back();
        c0.column_name = "c0";
        c0.is_key = true;
        c0.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        c0.is_allow_null = false;

        auto& c3 = req.tablet_schema.columns.emplace_back();
        c3.column_name = "c3";
        c3.is_key = false;
        c3.__set_type_desc(ExprsTestHelper::DoubleTTypeDesc);
        c3.is_allow_null = false;

        auto& c1 = req.tablet_schema.columns.emplace_back();
        c1.column_name = "c1";
        c1.is_key = false;
        c1.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        c1.is_allow_null = false;
        c1.default_value = "10";

        auto& c2 = req.tablet_schema.columns.emplace_back();
        c2.column_name = "c2";
        c2.is_key = false;
        c2.__set_type_desc(ExprsTestHelper::FloatTTypeDesc);
        c2.is_allow_null = false;
        EXPECT_OK(_tablet_manager->create_tablet(req));

        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(65536, 1));
        auto schema = tablet.get_schema();
        ASSERT_EQ(0, schema->column(0).unique_id());
        ASSERT_EQ(1, schema->column(1).unique_id());
        ASSERT_EQ(2, schema->column(2).unique_id());
        ASSERT_EQ(3, schema->column(3).unique_id());
        ASSERT_EQ(4, schema->next_column_unique_id());

        ASSERT_EQ("c0", schema->column(0).name());
        ASSERT_EQ("c3", schema->column(1).name());
        ASSERT_EQ("c1", schema->column(2).name());
        ASSERT_EQ("c2", schema->column(3).name());
    }
    // Drop column "c1" based on tablet 65536
    {
        TCreateTabletReq req;
        req.tablet_id = 65537;
        req.__set_version(1);
        req.__set_base_tablet_id(65536);
        req.tablet_schema.__set_id(next_id());
        req.tablet_schema.__set_schema_hash(0);
        req.tablet_schema.__set_short_key_column_count(1);
        req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

        auto& c0 = req.tablet_schema.columns.emplace_back();
        c0.column_name = "c0";
        c0.is_key = true;
        c0.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        c0.is_allow_null = false;

        auto& c3 = req.tablet_schema.columns.emplace_back();
        c3.column_name = "c3";
        c3.is_key = false;
        c3.__set_type_desc(ExprsTestHelper::DoubleTTypeDesc);
        c3.is_allow_null = false;

        auto& c2 = req.tablet_schema.columns.emplace_back();
        c2.column_name = "c2";
        c2.is_key = false;
        c2.__set_type_desc(ExprsTestHelper::FloatTTypeDesc);
        c2.is_allow_null = false;
        EXPECT_OK(_tablet_manager->create_tablet(req));

        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(65537, 1));
        auto schema = tablet.get_schema();
        ASSERT_EQ(0, schema->column(0).unique_id());
        ASSERT_EQ(1, schema->column(1).unique_id());
        ASSERT_EQ(2, schema->column(2).unique_id());
        ASSERT_EQ(3, schema->next_column_unique_id());

        ASSERT_EQ("c0", schema->column(0).name());
        ASSERT_EQ("c3", schema->column(1).name());
        ASSERT_EQ("c2", schema->column(2).name());
    }
}

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, create_tablet_with_cloud_native_persistent_index) {
    auto fs = FileSystem::Default();
    auto tablet_id = next_id();
    auto schema_id = next_id();

    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.__set_version_hash(0);
    req.__set_enable_persistent_index(true);
    req.__set_persistent_index_type(TPersistentIndexType::CLOUD_NATIVE);
    req.tablet_schema.__set_id(schema_id);
    req.tablet_schema.__set_schema_hash(270068375);
    req.tablet_schema.__set_short_key_column_count(2);
    req.tablet_schema.__set_keys_type(TKeysType::PRIMARY_KEYS);
    EXPECT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    EXPECT_TRUE(fs->path_exists(_location_provider->tablet_metadata_location(tablet_id, 1)).ok());
    EXPECT_TRUE(fs->path_exists(_location_provider->schema_file_location(tablet_id, schema_id)).ok());
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1, metadata->version());
    EXPECT_EQ(1, metadata->next_rowset_id());
    EXPECT_FALSE(metadata->has_commit_time());
    EXPECT_EQ(0, metadata->rowsets_size());
    EXPECT_EQ(0, metadata->cumulative_point());
    EXPECT_FALSE(metadata->has_delvec_meta());
    EXPECT_TRUE(metadata->enable_persistent_index());
    EXPECT_EQ(TPersistentIndexType::CLOUD_NATIVE, metadata->persistent_index_type());
}

TEST_F(LakeTabletManagerTest, put_bundle_tablet_metadata) {
    std::map<int64_t, TabletMetadataPB> metadatas;
    TabletSchemaPB schema_pb1;
    {
        schema_pb1.set_id(10);
        schema_pb1.set_num_short_key_columns(1);
        schema_pb1.set_keys_type(DUP_KEYS);
        schema_pb1.set_num_rows_per_row_block(65535);
        auto c0 = schema_pb1.add_column();
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }

    TabletSchemaPB schema_pb2;
    {
        schema_pb2.set_id(11);
        schema_pb2.set_num_short_key_columns(1);
        schema_pb2.set_keys_type(DUP_KEYS);
        schema_pb2.set_num_rows_per_row_block(65535);
        auto c1 = schema_pb2.add_column();
        c1->set_unique_id(1);
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
    }

    TabletSchemaPB schema_pb3;
    {
        schema_pb3.set_id(12);
        schema_pb3.set_num_short_key_columns(1);
        schema_pb3.set_keys_type(DUP_KEYS);
        schema_pb3.set_num_rows_per_row_block(65535);
        auto c2 = schema_pb3.add_column();
        c2->set_unique_id(2);
        c2->set_name("c2");
        c2->set_type("INT");
        c2->set_is_key(false);
        c2->set_is_nullable(false);
    }

    starrocks::TabletMetadataPB metadata1;
    {
        metadata1.set_id(1);
        metadata1.set_version(2);
        metadata1.mutable_schema()->CopyFrom(schema_pb1);
        auto& item1 = (*metadata1.mutable_historical_schemas())[10];
        item1.CopyFrom(schema_pb1);
        auto& item2 = (*metadata1.mutable_historical_schemas())[11];
        item2.CopyFrom(schema_pb2);
        (*metadata1.mutable_rowset_to_schema())[3] = 11;
    }

    starrocks::TabletMetadataPB metadata2;
    {
        metadata2.set_id(2);
        metadata2.set_version(2);
        metadata2.mutable_schema()->CopyFrom(schema_pb2);
        auto& item1 = (*metadata2.mutable_historical_schemas())[10];
        item1.CopyFrom(schema_pb1);
        auto& item2 = (*metadata2.mutable_historical_schemas())[12];
        item2.CopyFrom(schema_pb3);
        (*metadata2.mutable_rowset_to_schema())[3] = 10;
        (*metadata2.mutable_rowset_to_schema())[4] = 12;
    }

    metadatas.emplace(1, metadata1);
    metadatas.emplace(2, metadata2);
    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));

    {
        auto res = _tablet_manager->get_tablet_metadata(1, 2);
        EXPECT_TRUE(res.ok()) << res.status().to_string();
        TabletMetadataPtr metadata = std::move(res).value();
        ASSERT_EQ(metadata->schema().id(), 10);
        ASSERT_EQ(metadata->historical_schemas_size(), 2);
    }

    {
        _tablet_manager->metacache()->prune();
        // inject corruption error
        SyncPoint::GetInstance()->EnableProcessing();
        bool is_first_time = true;
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TabletManager::parse_bundle_tablet_metadata::corruption");
            SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_tablet_meta_handler");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        SyncPoint::GetInstance()->SetCallBack("TabletManager::parse_bundle_tablet_metadata::corruption",
                                              [&](void* arg) {
                                                  if (is_first_time) {
                                                      *(bool*)arg = true;
                                                      is_first_time = false;
                                                  }
                                              });
        SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler",
                                              [](void* arg) { *(Status*)arg = Status::OK(); });
        auto res = _tablet_manager->get_tablet_metadata(1, 2);
        EXPECT_TRUE(res.ok()) << res.status().to_string();
        TabletMetadataPtr metadata = std::move(res).value();
        ASSERT_EQ(metadata->schema().id(), 10);
        ASSERT_EQ(metadata->historical_schemas_size(), 2);
    }

    // multi thread read
    {
        std::vector<std::thread> threads;
        for (int i = 0; i < 2; ++i) {
            threads.emplace_back(
                    [&](int i) {
                        auto res = _tablet_manager->get_tablet_metadata(i + 1, 2);
                        ASSERT_TRUE(res.ok());
                        TabletMetadataPtr metadata = std::move(res).value();
                        ASSERT_EQ(metadata->schema().id(), 10 + i);
                        ASSERT_EQ(metadata->historical_schemas_size(), 2 + i);
                        // check id
                        ASSERT_EQ(metadata->id(), i + 1);
                        // check version
                        ASSERT_EQ(metadata->version(), 2);
                    },
                    i);
        }
        for (auto& thread : threads) {
            thread.join();
        }
    }

    {
        // prune metacache
        _tablet_manager->prune_metacache();
        std::string fp_name = "tablet_schema_not_found_in_bundle_metadata";
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
        PFailPointTriggerMode trigger_mode;
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        fp->setMode(trigger_mode);
        auto res = _tablet_manager->get_tablet_metadata(2, 2);
        ASSERT_FALSE(res.ok());
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(trigger_mode);
        res = _tablet_manager->get_tablet_metadata(2, 2);
        ASSERT_TRUE(res.ok());
        TabletMetadataPtr metadata = std::move(res).value();
        ASSERT_EQ(metadata->schema().id(), 11);
        ASSERT_EQ(metadata->historical_schemas_size(), 3);
    }

    starrocks::TabletMetadata metadata4;
    {
        metadata4.set_id(3);
        metadata4.set_version(3);
        metadata4.mutable_schema()->CopyFrom(schema_pb1);
        auto& item1 = (*metadata4.mutable_historical_schemas())[10];
        item1.CopyFrom(schema_pb1);
        auto& item2 = (*metadata4.mutable_historical_schemas())[12];
        item2.CopyFrom(schema_pb3);
    }
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata4));
    auto res = _tablet_manager->get_tablet_metadata(3, 3);
    ASSERT_TRUE(res.ok());

    // get initial tablet meta by path
    starrocks::TabletMetadata metadata5;
    {
        metadata5.set_id(4);
        metadata5.set_version(1);
        metadata5.mutable_schema()->CopyFrom(schema_pb1);
        auto& item1 = (*metadata5.mutable_historical_schemas())[10];
        item1.CopyFrom(schema_pb1);
        auto& item2 = (*metadata5.mutable_historical_schemas())[12];
        item2.CopyFrom(schema_pb3);
    }
    // put initial tablet meta
    EXPECT_OK(_tablet_manager->put_tablet_metadata(std::make_shared<starrocks::TabletMetadata>(metadata5),
                                                   _tablet_manager->tablet_initial_metadata_location(metadata5.id())));
    ASSERT_TRUE(_tablet_manager->get_tablet_metadata(4, 1).ok());
    ASSERT_TRUE(_tablet_manager->get_tablet_metadata(_tablet_manager->tablet_metadata_location(4, 1)).ok());
}

TEST_F(LakeTabletManagerTest, get_inital_tablet_metadata) {
    auto tablet_id = next_id();

    // Create initial tablet metadata without setting tablet id
    starrocks::TabletMetadata initial_metadata;
    initial_metadata.set_version(1);
    initial_metadata.set_next_rowset_id(1);

    // Save it to initial metadata location
    EXPECT_OK(_tablet_manager->put_tablet_metadata(std::make_shared<starrocks::TabletMetadata>(initial_metadata),
                                                   _tablet_manager->tablet_initial_metadata_location(tablet_id)));

    // Get tablet metadata by tablet_id and version
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 1);
    ASSERT_TRUE(res.ok());

    // Verify that tablet_id is correctly set from the initial metadata
    EXPECT_EQ(res.value()->id(), tablet_id);
    EXPECT_EQ(res.value()->version(), 1);
}

TEST_F(LakeTabletManagerTest, cache_tablet_metadata) {
    auto metadata = std::make_shared<TabletMetadata>();
    auto tablet_id = next_id();
    metadata->set_id(tablet_id);
    metadata->set_version(2);
    ASSERT_TRUE(_tablet_manager->cache_tablet_metadata(metadata).ok());
    auto path = _tablet_manager->tablet_metadata_location(tablet_id, 2);
    ASSERT_TRUE(_tablet_manager->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(path)) != nullptr);
    ASSERT_TRUE(_tablet_manager->get_latest_cached_tablet_metadata(tablet_id) != nullptr);
}

TEST_F(LakeTabletManagerTest, bundled_metadata_partition_marker_uses_real_location) {
    auto location_provider = std::make_shared<MappedCacheKeyLocationProvider>();
    auto old_location_provider = _tablet_manager->TEST_set_location_provider(location_provider);
    DeferOp restore_location_provider(
            [&]() { _tablet_manager->TEST_set_location_provider(std::move(old_location_provider)); });

    auto tablet_id = next_id();
    auto virtual_key = location_provider->metadata_root_location(tablet_id);
    ASSIGN_OR_ABORT(auto real_key, location_provider->real_location(virtual_key));

    _tablet_manager->cache_bundled_metadata_partition_marker(tablet_id);

    EXPECT_TRUE(_tablet_manager->lookup_cached_bundled_metadata_partition_marker(tablet_id));
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_bundled_metadata_marker(
            starrocks::lake::MetacacheKey::TEST_from_string(real_key)));
    EXPECT_FALSE(_tablet_manager->metacache()->lookup_bundled_metadata_marker(
            starrocks::lake::MetacacheKey::TEST_from_string(virtual_key)));
}

TEST_F(LakeTabletManagerTest, bundled_metadata_not_found_reads_bundle_once) {
    auto tablet_id = next_id();
    _tablet_manager->cache_bundled_metadata_partition_marker(tablet_id);

    int bundle_read_attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::get_single_tablet_metadata",
                                          [&](void*) { ++bundle_read_attempts; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::get_single_tablet_metadata");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto metadata = _tablet_manager->get_tablet_metadata(tablet_id, 2, false);

    EXPECT_TRUE(metadata.status().is_not_found()) << metadata.status();
    EXPECT_EQ(1, bundle_read_attempts);
}

namespace {

// Records the remote tablet-metadata reads a get_tablet_metadata() call issues, so a test can assert
// that the per-tablet version-1 key was never probed.
class MetadataReadRecorder {
public:
    MetadataReadRecorder() {
        SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [this](void* arg) {
            _paths.emplace_back(*static_cast<std::string*>(arg));
        });
        SyncPoint::GetInstance()->EnableProcessing();
    }

    ~MetadataReadRecorder() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->DisableProcessing();
    }

    size_t count() const { return _paths.size(); }

    size_t count_ending_with(const std::string& suffix) const {
        size_t n = 0;
        for (const auto& path : _paths) {
            if (path.size() >= suffix.size() && path.compare(path.size() - suffix.size(), suffix.size(), suffix) == 0) {
                ++n;
            }
        }
        return n;
    }

    void clear() { _paths.clear(); }

private:
    std::vector<std::string> _paths;
};

lake::CacheOptions read_opts(bool fill_cache = true) {
    return lake::CacheOptions{.fill_meta_cache = fill_cache, .fill_data_cache = fill_cache};
}

// Reads |tablet_id|'s version-1 metadata with FE's hint applied: shared object first.
StatusOr<TabletMetadataPtr> read_v1_shared_first(lake::TabletManager* mgr, int64_t tablet_id, bool fill_cache = true) {
    return mgr->get_tablet_metadata(tablet_id, 1, read_opts(fill_cache), /*expected_gtid=*/0, /*fs=*/nullptr,
                                    lake::InitialMetadataOrder::kSharedFirst);
}

} // namespace

// With FE's hint, a version-1 read goes straight to the partition-shared object: the per-tablet key
// -- which a `file_bundling` partition never writes -- is not probed at all, and a sibling tablet of
// the same partition is then served from the metacache with no remote read whatsoever.
TEST_F(LakeTabletManagerTest, shared_first_hint_skips_per_tablet_probe) {
    auto tablet_a = next_id();
    auto tablet_b = next_id();

    // FixedLocationProvider puts every tablet under one metadata root, i.e. one physical partition.
    // Write ONLY the shared initial-metadata object, as DDL does for a file_bundling table.
    const auto shared_location = _tablet_manager->tablet_initial_metadata_location(tablet_a);
    auto shared = std::make_shared<TabletMetadata>();
    shared->set_id(tablet_a);
    shared->set_version(1);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shared, shared_location));
    // put_tablet_metadata() caches what it wrote; drop it so the reads below are the real thing.
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    MetadataReadRecorder reads;
    ASSIGN_OR_ABORT(auto meta_a, read_v1_shared_first(_tablet_manager, tablet_a));
    EXPECT_EQ(tablet_a, meta_a->id());
    // Exactly one read, and it is the shared object -- never the per-tablet key.
    EXPECT_EQ(1UL, reads.count());
    EXPECT_EQ(0UL, reads.count_ending_with(lake::tablet_metadata_filename(tablet_a, 1)));
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));

    // Sibling tablet of the same partition: the shared object is cached, so zero reads.
    reads.clear();
    ASSIGN_OR_ABORT(auto meta_b, read_v1_shared_first(_tablet_manager, tablet_b));
    EXPECT_EQ(tablet_b, meta_b->id());
    EXPECT_EQ(0UL, reads.count());

    // Each caller got its own id, and the PB cached under the shared key still carries the id it was
    // written with -- the shared object must never be stamped in place.
    EXPECT_NE(meta_a.get(), meta_b.get());
    auto cached_shared = _tablet_manager->metacache()->lookup_tablet_metadata(
            starrocks::lake::MetacacheKey::tablet_metadata(shared_location));
    ASSERT_TRUE(cached_shared != nullptr);
    EXPECT_EQ(tablet_a, cached_shared->id());
}

// Nothing about the hint is remembered: a later read of the same tablet without it resolves through
// the ordinary path. This is what keeps a bundled partition's layout from leaking onto another
// index's tablets in the same storage path.
TEST_F(LakeTabletManagerTest, shared_first_hint_is_not_remembered) {
    auto tablet_id = next_id();

    const auto shared_location = _tablet_manager->tablet_initial_metadata_location(tablet_id);
    auto shared = std::make_shared<TabletMetadata>();
    shared->set_id(tablet_id);
    shared->set_version(1);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shared, shared_location));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    // A hinted read with per-tablet caching off, as publish issues it. It caches the shared OBJECT
    // (dropped again below so the remote reads stay visible) but nothing about the ORDER.
    ASSIGN_OR_ABORT(auto hinted_meta, read_v1_shared_first(_tablet_manager, tablet_id, /*fill_cache=*/false));
    EXPECT_EQ(tablet_id, hinted_meta->id());
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    // An unhinted read of the same tablet probes its own key first, exactly as before the hint
    // existed, and only then falls back to the shared object.
    // No InitialMetadataOrder argument, so the default per-tablet-first order applies.
    MetadataReadRecorder reads;
    ASSIGN_OR_ABORT(auto plain_meta, _tablet_manager->get_tablet_metadata(tablet_id, 1, read_opts(false)));
    EXPECT_EQ(tablet_id, plain_meta->id());
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_metadata_filename(tablet_id, 1)));
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));
}

// A hint that does not match the layout costs one request, not correctness: the shared probe misses
// and the per-tablet key resolves the read, with no duplicate shared read.
TEST_F(LakeTabletManagerTest, shared_first_hint_falls_back_when_absent) {
    auto tablet_id = next_id();

    // This partition owns a per-tablet version-1 object, as a non-bundling partition does.
    const auto per_tablet_location = _tablet_manager->tablet_metadata_location(tablet_id, 1);
    auto per_tablet = std::make_shared<TabletMetadata>();
    per_tablet->set_id(tablet_id);
    per_tablet->set_version(1);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(per_tablet));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(per_tablet_location));

    MetadataReadRecorder reads;
    ASSIGN_OR_ABORT(auto metadata, read_v1_shared_first(_tablet_manager, tablet_id));
    EXPECT_EQ(tablet_id, metadata->id());
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_metadata_filename(tablet_id, 1)));
}

// Publish reads base-version metadata with fill_meta_cache off so the tablet's own entry stays out of
// the metacache. The partition-shared object must be cached anyway: it is one object per partition,
// and every tablet of the partition reads it in the same publish. Honoring the flag here made a cold
// CN fetch it once per tablet.
TEST_F(LakeTabletManagerTest, shared_object_is_cached_when_per_tablet_caching_is_off) {
    auto tablet_a = next_id();
    auto tablet_b = next_id();

    const auto shared_location = _tablet_manager->tablet_initial_metadata_location(tablet_a);
    auto shared = std::make_shared<TabletMetadata>();
    shared->set_id(tablet_a);
    shared->set_version(1);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shared, shared_location));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    // Exactly the CacheOptions lake::publish_version() reads its base version with.
    MetadataReadRecorder reads;
    ASSIGN_OR_ABORT(auto meta_a, read_v1_shared_first(_tablet_manager, tablet_a, /*fill_cache=*/false));
    EXPECT_EQ(tablet_a, meta_a->id());
    EXPECT_EQ(1UL, reads.count());
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));

    // fill_meta_cache=false is honored for the tablet's own entry ...
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_tablet_metadata(starrocks::lake::MetacacheKey::tablet_metadata(
                        _tablet_manager->tablet_metadata_location(tablet_a, 1))) == nullptr);
    // ... while the shared object is cached regardless, under its own key.
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(shared_location)) != nullptr);

    // So a sibling tablet in the same publish issues no remote read at all.
    reads.clear();
    ASSIGN_OR_ABORT(auto meta_b, read_v1_shared_first(_tablet_manager, tablet_b, /*fill_cache=*/false));
    EXPECT_EQ(tablet_b, meta_b->id());
    EXPECT_EQ(0UL, reads.count());
}

// The unhinted last-resort fallback gets the same dedup. Every tablet still probes its own key first
// -- that is the ordering invariant -- but the shared object behind the probe is fetched once per
// partition, not once per tablet.
TEST_F(LakeTabletManagerTest, unhinted_fallback_reads_shared_object_once_per_partition) {
    auto tablet_a = next_id();
    auto tablet_b = next_id();

    const auto shared_location = _tablet_manager->tablet_initial_metadata_location(tablet_a);
    auto shared = std::make_shared<TabletMetadata>();
    shared->set_id(tablet_a);
    shared->set_version(1);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shared, shared_location));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    MetadataReadRecorder reads;
    ASSIGN_OR_ABORT(auto meta_a, _tablet_manager->get_tablet_metadata(tablet_a, 1, read_opts(false)));
    EXPECT_EQ(tablet_a, meta_a->id());
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_metadata_filename(tablet_a, 1)));
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));

    reads.clear();
    ASSIGN_OR_ABORT(auto meta_b, _tablet_manager->get_tablet_metadata(tablet_b, 1, read_opts(false)));
    EXPECT_EQ(tablet_b, meta_b->id());
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_metadata_filename(tablet_b, 1)));
    EXPECT_EQ(0UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));
}

// A cold CN runs one publish task per tablet, so several tablets miss the metacache before the first
// read of the shared object has landed. Those misses must collapse into one remote read rather than
// one per task.
TEST_F(LakeTabletManagerTest, concurrent_shared_initial_reads_coalesce) {
    auto tablet_a = next_id();
    auto tablet_b = next_id();

    const auto shared_location = _tablet_manager->tablet_initial_metadata_location(tablet_a);
    auto shared = std::make_shared<TabletMetadata>();
    shared->set_id(tablet_a);
    shared->set_version(1);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shared, shared_location));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    constexpr auto kDeadline = std::chrono::seconds(30);
    std::atomic<int> remote_reads{0};
    std::atomic<bool> first_read_in_progress{false};
    std::atomic<bool> second_reader_joined{false};
    // Hold the first remote read open until a second reader has joined the in-flight read, so the
    // second reader provably arrives while the first is still outstanding.
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void*) {
        ++remote_reads;
        first_read_in_progress = true;
        auto deadline = std::chrono::steady_clock::now() + kDeadline;
        while (!second_reader_joined && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    // Fires on the duplicate caller's side of singleflight::Group::Do.
    SyncPoint::GetInstance()->SetCallBack("singleflight::Group::Do:1", [&](void*) { second_reader_joined = true; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->ClearCallBack("singleflight::Group::Do:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    StatusOr<TabletMetadataPtr> result_a = Status::InternalError("not run");
    StatusOr<TabletMetadataPtr> result_b = Status::InternalError("not run");
    std::thread reader_a([&]() { result_a = read_v1_shared_first(_tablet_manager, tablet_a, /*fill_cache=*/false); });
    auto deadline = std::chrono::steady_clock::now() + kDeadline;
    while (!first_read_in_progress && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!first_read_in_progress) {
        reader_a.join();
        FAIL() << "first reader never reached the remote read";
    }
    std::thread reader_b([&]() { result_b = read_v1_shared_first(_tablet_manager, tablet_b, /*fill_cache=*/false); });
    reader_a.join();
    reader_b.join();

    EXPECT_TRUE(second_reader_joined) << "second reader did not join the in-flight read";
    ASSERT_OK(result_a.status());
    ASSERT_OK(result_b.status());
    EXPECT_EQ(tablet_a, result_a.value()->id());
    EXPECT_EQ(tablet_b, result_b.value()->id());
    EXPECT_EQ(1, remote_reads.load());
}

// Regression guard for the ordering invariant in a mixed-index directory. A rollup / schema-change
// shadow index always keeps per-tablet version-1 objects, and shares a storage path with a base index
// that may own a shared version-1 object whose name carries no index discriminator. An unhinted
// version-1 read must therefore try the tablet's OWN key first: resolving the base tablet through the
// shared object must leave the shadow tablet reading its own key and its own schema. Serving it the
// shared object instead would succeed and silently return the base index's schema.
TEST_F(LakeTabletManagerTest, shared_initial_read_does_not_affect_other_index) {
    auto base_tablet = next_id();
    auto shadow_tablet = next_id();

    const auto shared_location = _tablet_manager->tablet_initial_metadata_location(base_tablet);
    auto shared = std::make_shared<TabletMetadata>();
    shared->set_id(base_tablet);
    shared->set_version(1);
    shared->mutable_schema()->set_id(1111);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shared, shared_location));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    const auto shadow_location = _tablet_manager->tablet_metadata_location(shadow_tablet, 1);
    auto shadow = std::make_shared<TabletMetadata>();
    shadow->set_id(shadow_tablet);
    shadow->set_version(1);
    shadow->mutable_schema()->set_id(4242);
    ASSERT_OK(_tablet_manager->put_tablet_metadata(shadow));
    _tablet_manager->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shadow_location));

    // The base tablet resolves through the unhinted last-resort fallback.
    ASSIGN_OR_ABORT(auto base_meta, _tablet_manager->get_tablet_metadata(base_tablet, 1, read_opts(false)));
    EXPECT_EQ(base_tablet, base_meta->id());
    EXPECT_EQ(1111, base_meta->schema().id());

    // The shadow tablet still reads its OWN key and keeps its own schema.
    MetadataReadRecorder reads;
    ASSIGN_OR_ABORT(auto shadow_meta, _tablet_manager->get_tablet_metadata(shadow_tablet, 1, read_opts(false)));
    EXPECT_EQ(shadow_tablet, shadow_meta->id());
    EXPECT_EQ(4242, shadow_meta->schema().id());
    EXPECT_EQ(1UL, reads.count_ending_with(lake::tablet_metadata_filename(shadow_tablet, 1)));
    EXPECT_EQ(0UL, reads.count_ending_with(lake::tablet_initial_metadata_filename()));
}

TEST_F(LakeTabletManagerTest, get_tablet_metadata_cache_options) {
    auto metadata = std::make_shared<TabletMetadata>();
    auto tablet_id = next_id();
    metadata->set_id(tablet_id);
    metadata->set_version(2);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    auto path = _tablet_manager->tablet_metadata_location(tablet_id, 2);

    // 1. fill_meta_cache=true
    _tablet_manager->metacache()->prune();
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2, {true, true});
    EXPECT_TRUE(res.ok());
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(path)) != nullptr);

    // 2. fill_meta_cache=false
    _tablet_manager->metacache()->prune();
    res = _tablet_manager->get_tablet_metadata(tablet_id, 2, {false, true});
    EXPECT_TRUE(res.ok());
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(path)) == nullptr);
}

// skip_meta_cache=true must distinguish "durably persisted" from "only in the
// metacache": a version whose metadata was cached (e.g. during an aggregate
// publish) but never durably written reads as NotFound.
TEST_F(LakeTabletManagerTest, get_tablet_metadata_skip_meta_cache_cache_only) {
    auto metadata = std::make_shared<TabletMetadata>();
    auto tablet_id = next_id();
    metadata->set_id(tablet_id);
    metadata->set_version(2);

    // Cache-only: present in the metacache, no durable file.
    auto path = _tablet_manager->tablet_metadata_location(tablet_id, 2);
    _tablet_manager->metacache()->cache_tablet_metadata(starrocks::lake::MetacacheKey::tablet_metadata(path), metadata);

    // A cache-hitting read sees it...
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2, lake::CacheOptions{});
    EXPECT_TRUE(res.ok());

    // ...but a skip_meta_cache read reports NotFound.
    lake::CacheOptions skip_cache_opts{.fill_meta_cache = true, .fill_data_cache = true, .skip_meta_cache = true};
    res = _tablet_manager->get_tablet_metadata(tablet_id, 2, skip_cache_opts);
    EXPECT_TRUE(res.status().is_not_found()) << res.status();

    // Same contract on the single-tablet (bundle) read path.
    res = _tablet_manager->get_single_tablet_metadata(tablet_id, 2, skip_cache_opts);
    EXPECT_TRUE(res.status().is_not_found()) << res.status();
}

// Each remote metadata read that returns NotFound is counted, including
// fallback reads; hits must leave the metric alone.
TEST_F(LakeTabletManagerTest, get_tablet_metadata_not_found_metric) {
    auto& not_found_metric = StorageMetrics::instance()->lake_tablet_metadata_get_not_found_total;
    auto not_found_before = not_found_metric.value();

    // A missing version 2 probes both the per-tablet metadata object and the
    // bundled metadata fallback in remote storage.
    auto res = _tablet_manager->get_tablet_metadata(next_id(), 2);
    ASSERT_TRUE(res.status().is_not_found()) << res.status();
    EXPECT_EQ(not_found_before + 2, not_found_metric.value());

    auto metadata = std::make_shared<TabletMetadata>();
    auto tablet_id = next_id();
    metadata->set_id(tablet_id);
    metadata->set_version(2);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));
    EXPECT_OK(_tablet_manager->get_tablet_metadata(tablet_id, 2).status());
    EXPECT_EQ(not_found_before + 2, not_found_metric.value());
}

// The bundle file is the other location a tablet's metadata can live in, so the
// bulk bundle reader used by vacuum shares the same accounting.
TEST_F(LakeTabletManagerTest, get_metas_from_bundle_tablet_metadata_not_found_metric) {
    auto& not_found_metric = StorageMetrics::instance()->lake_tablet_metadata_get_not_found_total;
    auto not_found_before = not_found_metric.value();

    auto missing_bundle = _tablet_manager->bundle_tablet_metadata_location(next_id(), 2);
    auto res = lake::TabletManager::get_metas_from_bundle_tablet_metadata(missing_bundle);
    ASSERT_TRUE(res.status().is_not_found()) << res.status();
    EXPECT_EQ(not_found_before + 1, not_found_metric.value());
}

// With a durable copy present, skip_meta_cache reads it from storage (not the
// cached copy) and, with fill_meta_cache=true, refreshes the cache with it.
TEST_F(LakeTabletManagerTest, get_tablet_metadata_skip_meta_cache_reads_durable) {
    constexpr int64_t kDurableCommitTime = 100;
    constexpr int64_t kStaleCommitTime = 999999;

    auto metadata = std::make_shared<TabletMetadata>();
    auto tablet_id = next_id();
    metadata->set_id(tablet_id);
    metadata->set_version(2);
    metadata->set_commit_time(kDurableCommitTime);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    // Overwrite the cache entry with a deliberately-different stale copy.
    auto path = _tablet_manager->tablet_metadata_location(tablet_id, 2);
    auto stale = std::make_shared<TabletMetadata>(*metadata);
    stale->set_commit_time(kStaleCommitTime);
    _tablet_manager->metacache()->cache_tablet_metadata(starrocks::lake::MetacacheKey::tablet_metadata(path), stale);

    // A cache-hitting read returns the stale copy.
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2, lake::CacheOptions{});
    ASSERT_TRUE(res.ok());
    EXPECT_EQ(kStaleCommitTime, res.value()->commit_time());

    // skip_meta_cache returns the durable copy...
    res = _tablet_manager->get_tablet_metadata(
            tablet_id, 2,
            lake::CacheOptions{.fill_meta_cache = true, .fill_data_cache = true, .skip_meta_cache = true});
    ASSERT_TRUE(res.ok());
    EXPECT_EQ(kDurableCommitTime, res.value()->commit_time());

    // ...and fill_meta_cache=true refreshed the cache with it.
    auto cached =
            _tablet_manager->metacache()->lookup_tablet_metadata(starrocks::lake::MetacacheKey::tablet_metadata(path));
    ASSERT_TRUE(cached != nullptr);
    EXPECT_EQ(kDurableCommitTime, cached->commit_time());
}

TEST_F(LakeTabletManagerTest, parse_bundle_tablet_metadata_with_zero_size) {
    // Create a corrupted bundle metadata file with bundle_metadata_size = 0
    std::string serialized_string;
    serialized_string.resize(sizeof(uint64_t));
    // Set bundle_metadata_size to 0 in the footer
    encode_fixed64_le((uint8_t*)serialized_string.data(), 0);

    auto res = starrocks::lake::TabletManager::parse_bundle_tablet_metadata("test_path", serialized_string);
    EXPECT_FALSE(res.ok());
    EXPECT_TRUE(res.status().is_corruption());
}

// The bundle file is the complete metadata of one version and is written with truncate semantics,
// so persisting a map that is short a tablet corrupts that version permanently: FE makes it
// visible, and every later publish must read exactly that version as its base, so no retry can
// ever repair it. Refuse the write instead; the version stays unpublished and the publish is
// retryable.
TEST_F(LakeTabletManagerTest, put_bundle_tablet_metadata_rejects_incomplete_bundle) {
    TabletSchemaPB schema_pb;
    schema_pb.set_id(10);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_rows_per_row_block(65535);
    auto c0 = schema_pb.add_column();
    c0->set_unique_id(0);
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    const int64_t t1 = next_id();
    const int64_t t2 = next_id();
    const int64_t t3 = next_id();
    const std::set<int64_t> expected{t1, t2, t3};

    auto make_meta = [&](int64_t tablet_id) {
        TabletMetadataPB meta;
        meta.set_id(tablet_id);
        meta.set_version(2);
        meta.mutable_schema()->CopyFrom(schema_pb);
        return meta;
    };
    auto fs = FileSystem::Default();
    // All three ids live in the same partition directory, so any of them names the same bundle file.
    auto bundle_path = _tablet_manager->bundle_tablet_metadata_location(t1, 2);

    // Short by one tablet: rejected, and nothing is left on disk.
    {
        std::map<int64_t, TabletMetadataPB> metadatas;
        metadatas.emplace(t1, make_meta(t1));
        metadatas.emplace(t2, make_meta(t2));
        auto st = _tablet_manager->put_bundle_tablet_metadata(metadatas, expected);
        ASSERT_FALSE(st.ok());
        EXPECT_TRUE(MatchPattern(st.message(), fmt::format("*missing 1 of 3 tablets*{}*", t3))) << st.message();
        EXPECT_TRUE(fs->path_exists(bundle_path).is_not_found());
    }

    // An empty expected set skips the check: callers that cannot state the tablet set up front still
    // get their bundle written.
    {
        std::map<int64_t, TabletMetadataPB> metadatas;
        metadatas.emplace(t1, make_meta(t1));
        ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));
        EXPECT_TRUE(fs->path_exists(bundle_path).ok());
        ASSERT_OK(fs->delete_file(bundle_path));
        _tablet_manager->metacache()->prune();
    }

    // Complete: written, and every expected tablet is readable at that version.
    {
        std::map<int64_t, TabletMetadataPB> metadatas;
        for (int64_t tablet_id : expected) {
            metadatas.emplace(tablet_id, make_meta(tablet_id));
        }
        ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas, expected));
        EXPECT_TRUE(fs->path_exists(bundle_path).ok());
        for (int64_t tablet_id : expected) {
            ASSIGN_OR_ABORT(auto metadata, _tablet_manager->get_single_tablet_metadata(tablet_id, 2));
            EXPECT_EQ(tablet_id, metadata->id());
            EXPECT_EQ(2, metadata->version());
        }
    }
}

// Regression for the aggregate-publish data-loss bug: an old worker sends a rowset whose segment_metas
// lack filename, with the real names only in deprecated_segments. put_bundle_tablet_metadata must
// persist metadata whose segment filename survives (reproduces old-worker -> new-aggregator).
TEST_F(LakeTabletManagerTest, put_bundle_preserves_legacy_segment_filenames) {
    auto tablet_id = next_id();
    std::map<int64_t, TabletMetadataPB> metadatas;
    TabletMetadataPB metadata;
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    {
        auto* schema = metadata.mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    // Legacy-shaped rowset: segment_metas carries only sort-key fields (no filename); the real name
    // lives only in deprecated_segments.
    auto* rs = metadata.add_rowsets();
    rs->set_id(2);
    rs->set_overlapped(false);
    rs->set_num_rows(5);
    rs->add_segment_metas()->set_num_rows(5);
    rs->add_deprecated_segments("real_seg.dat");
    metadatas.emplace(tablet_id, metadata);

    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));

    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    auto got = std::move(res).value();
    ASSERT_EQ(1, got->rowsets_size());
    ASSERT_EQ(1, got->rowsets(0).segment_metas_size());
    EXPECT_EQ("real_seg.dat", got->rowsets(0).segment_metas(0).filename());
}

// Rolling upgrade: the BE that computes a tablet's metadata and the BE that saves it can run different
// versions. The first rowset comes from a pre-feature BE that published a row-mode partial update loaded by a
// newer BE: it replaced the partial segment in the legacy arrays only. The second one comes from a newer BE
// that sent segment_metas without the legacy arrays.
TEST_F(LakeTabletManagerTest, segment_replaced_by_pre_feature_be_survives_save_and_load) {
    auto tablet_id = next_id();
    std::map<int64_t, TabletMetadataPB> metadatas;
    auto& metadata = metadatas[tablet_id];
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    metadata.mutable_schema()->set_id(next_id());
    metadata.mutable_schema()->set_keys_type(PRIMARY_KEYS);
    auto* replaced = metadata.add_rowsets();
    replaced->add_segment_metas()->set_filename("partial.dat");
    replaced->add_deprecated_segments("full.dat");
    metadata.add_rowsets()->add_segment_metas()->set_filename("seg.dat");

    // A pre-feature BE saves version 3 as it received it, a newer BE saves version 2.
    auto metadata_v3 = metadata;
    metadata_v3.set_version(3);
    ASSERT_OK(ProtobufFile(_tablet_manager->tablet_metadata_location(tablet_id, 3)).save(metadata_v3));
    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));

    for (int64_t version : {2, 3}) {
        ASSIGN_OR_ABORT(auto got, _tablet_manager->get_tablet_metadata(tablet_id, version));
        ASSERT_EQ(2, got->rowsets_size());
        EXPECT_EQ("full.dat", got->rowsets(0).segment_metas(0).filename()) << "version " << version;
        EXPECT_EQ("seg.dat", got->rowsets(1).segment_metas(0).filename()) << "version " << version;
    }
}

// Layer C (after_load extend) on the aggregate receive path: a sparse legacy rowset
// (segment_metas_size() < deprecated_segments_size()) must keep ALL segment names. Without the
// after_load in put_bundle_tablet_metadata, the no-extend before_save would truncate the tail.
TEST_F(LakeTabletManagerTest, put_bundle_extends_then_preserves_mismatched_legacy_counts) {
    auto tablet_id = next_id();
    std::map<int64_t, TabletMetadataPB> metadatas;
    TabletMetadataPB metadata;
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    {
        auto* schema = metadata.mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    auto* rs = metadata.add_rowsets();
    rs->set_id(2);
    rs->set_overlapped(false);
    rs->set_num_rows(10);
    rs->add_segment_metas()->set_num_rows(10); // only 1 segment_metas...
    rs->add_deprecated_segments("s0.dat");     // ...but 2 real segment names
    rs->add_deprecated_segments("s1.dat");
    metadatas.emplace(tablet_id, metadata);

    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));

    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2);
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    auto got = std::move(res).value();
    ASSERT_EQ(1, got->rowsets_size());
    ASSERT_EQ(2, got->rowsets(0).segment_metas_size());
    EXPECT_EQ("s0.dat", got->rowsets(0).segment_metas(0).filename());
    EXPECT_EQ("s1.dat", got->rowsets(0).segment_metas(1).filename());
}

TEST_F(LakeTabletManagerTest, get_single_tablet_metadata_parse_failure) {
    // First, create a valid bundle metadata to get the file path
    auto tablet_id = next_id();
    std::map<int64_t, TabletMetadataPB> metadatas;
    TabletSchemaPB schema_pb;
    {
        schema_pb.set_id(10);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_rows_per_row_block(65535);
        auto c0 = schema_pb.add_column();
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }

    starrocks::TabletMetadataPB metadata1;
    {
        metadata1.set_id(tablet_id);
        metadata1.set_version(2);
        metadata1.mutable_schema()->CopyFrom(schema_pb);
        auto& item1 = (*metadata1.mutable_historical_schemas())[10];
        item1.CopyFrom(schema_pb);
    }

    metadatas.emplace(tablet_id, metadata1);
    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));

    // Read the bundle file and corrupt it
    auto bundle_path = _tablet_manager->bundle_tablet_metadata_location(tablet_id, 2);
    auto fs = FileSystem::Default();
    ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(bundle_path));
    ASSIGN_OR_ABORT(auto content, read_file->read_all());

    // Corrupt the tablet metadata portion by replacing with invalid data
    // Keep the bundle metadata at the end intact, but corrupt the tablet data
    // Replace the first part (tablet metadata) with garbage
    for (size_t i = 0; i < 5; i++) {
        content[i] = static_cast<char>(0xFF);
    }

    // Write the corrupted content back
    ASSERT_OK(fs->delete_file(bundle_path));
    ASSIGN_OR_ABORT(auto write_file, fs->new_writable_file(bundle_path));
    ASSERT_OK(write_file->append(content));
    ASSERT_OK(write_file->close());

    // Clear cache to force reload from disk
    _tablet_manager->metacache()->prune();

    // Use sync point to mock corrupted_tablet_meta_handler
    SyncPoint::GetInstance()->EnableProcessing();
    bool handler_called = false;
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_tablet_meta_handler");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler", [&](void* arg) {
        handler_called = true;
        // Return OK to allow the code to continue, but the parse will still fail
        *(Status*)arg = Status::OK();
    });

    // Try to get metadata - should fail with corruption error
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, 2);

    // Should fail due to parse error
    EXPECT_FALSE(res.ok());
    EXPECT_TRUE(res.status().is_corruption());
    EXPECT_TRUE(handler_called) << "corrupted_tablet_meta_handler should have been called";
}

// Bundle tablet metadata checksum: the footer carries a crc32 over the bundle header plus a
// magic so the read path can tell the new checksummed layout from the legacy one. Verifies:
//   - new format (flag on): footer magic present, header crc + per-page checksums populated, reads OK;
//   - old format (flag off): no footer magic, read path detects legacy layout and reads OK with flag on;
//   - corrupting the bundle header is caught by the footer crc;
//   - corrupting a tablet page is caught by the per-page checksum.
TEST_F(LakeTabletManagerTest, put_bundle_tablet_metadata_checksum) {
    auto old_flag = config::lake_enable_protobuf_file_checksum;
    DeferOp guard([old_flag]() { config::lake_enable_protobuf_file_checksum = old_flag; });

    auto build_meta = [](int64_t tid) {
        TabletSchemaPB schema_pb;
        schema_pb.set_id(10);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_rows_per_row_block(65535);
        auto* c0 = schema_pb.add_column();
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        TabletMetadataPB m;
        m.set_id(tid);
        m.set_version(2);
        m.mutable_schema()->CopyFrom(schema_pb);
        (*m.mutable_historical_schemas())[10].CopyFrom(schema_pb);
        return m;
    };

    auto fs = FileSystem::Default();
    auto write_bundle = [&](int64_t tid) {
        std::map<int64_t, TabletMetadataPB> metadatas;
        metadatas.emplace(tid, build_meta(tid));
        return _tablet_manager->put_bundle_tablet_metadata(metadatas);
    };
    // The checksummed layout is marked by the high bit of the trailing 8-byte size field.
    auto footer_has_checksum = [&](const std::string& p) -> bool {
        auto rf = *fs->new_random_access_file(p);
        auto content = *rf->read_all();
        uint64_t raw = decode_fixed64_le((const uint8_t*)(content.data() + content.size() - sizeof(uint64_t)));
        return (raw & LAKE_BUNDLE_META_CHECKSUM_FLAG) != 0;
    };
    auto overwrite = [&](const std::string& p, const std::string& content) {
        ASSERT_OK(fs->delete_file(p));
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(p));
        ASSERT_OK(wf->append(content));
        ASSERT_OK(wf->close());
    };

    // ---- NEW format (flag on): footer magic present, header crc + per-page checksums written ----
    config::lake_enable_protobuf_file_checksum = true;
    auto new_id = next_id();
    ASSERT_OK(write_bundle(new_id));
    auto new_path = _tablet_manager->bundle_tablet_metadata_location(new_id, 2);
    EXPECT_TRUE(footer_has_checksum(new_path));
    {
        ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(new_path));
        ASSIGN_OR_ABORT(auto content, rf->read_all());
        ASSIGN_OR_ABORT(auto bundle, starrocks::lake::TabletManager::parse_bundle_tablet_metadata(new_path, content));
        EXPECT_EQ(bundle->tablet_meta_page_checksum_size(), 1);
        EXPECT_EQ(bundle->tablet_meta_page_checksum().count(new_id), 1);
    }
    _tablet_manager->metacache()->prune();
    {
        auto res = _tablet_manager->get_tablet_metadata(new_id, 2);
        ASSERT_OK(res.status());
        EXPECT_EQ(res.value()->id(), new_id);
        EXPECT_EQ(res.value()->schema().id(), 10);
    }

    // ---- OLD format (flag off): no footer magic; the read path detects the legacy layout ----
    config::lake_enable_protobuf_file_checksum = false;
    auto old_id = next_id();
    ASSERT_OK(write_bundle(old_id));
    auto old_path = _tablet_manager->bundle_tablet_metadata_location(old_id, 2);
    EXPECT_FALSE(footer_has_checksum(old_path));
    {
        ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(old_path));
        ASSIGN_OR_ABORT(auto content, rf->read_all());
        ASSIGN_OR_ABORT(auto bundle, starrocks::lake::TabletManager::parse_bundle_tablet_metadata(old_path, content));
        EXPECT_EQ(bundle->tablet_meta_page_checksum_size(), 0);
    }
    // Read the legacy-format bundle with the flag ON: magic absent -> legacy layout -> read OK.
    config::lake_enable_protobuf_file_checksum = true;
    _tablet_manager->metacache()->prune();
    {
        auto res = _tablet_manager->get_tablet_metadata(old_id, 2);
        ASSERT_OK(res.status());
        EXPECT_EQ(res.value()->id(), old_id);
        EXPECT_EQ(res.value()->schema().id(), 10);
    }

    // ---- corrupting the checksummed bundle is caught by the footer crc ----
    {
        ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(new_path));
        ASSIGN_OR_ABORT(auto content, rf->read_all());
        ASSERT_GT(content.size(), sizeof(uint64_t) + sizeof(uint32_t));
        // Footer is [bundle_meta][crc32][size64|flag]. Flip a byte in the stored crc32 field (the
        // 4 bytes immediately before the trailing 8-byte size) so it no longer matches the bundle
        // metadata. This is a fixed position independent of the bundle metadata size.
        size_t crc_off = content.size() - sizeof(uint64_t) - sizeof(uint32_t);
        content[crc_off] ^= 0xFF;
        // Direct parse must reject the tampered bundle. The reported error may be the checksum
        // mismatch or a downstream parse failure depending on where the corruption lands relative
        // to the (small) bundle metadata; the contract verified here is that it is rejected.
        auto parsed = starrocks::lake::TabletManager::parse_bundle_tablet_metadata(new_path, content);
        EXPECT_TRUE(parsed.status().is_corruption()) << parsed.status();
        overwrite(new_path, content);
    }
    _tablet_manager->metacache()->prune();
    {
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp d([]() {
            SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_tablet_meta_handler");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler",
                                              [](void* arg) { *(Status*)arg = Status::OK(); });
        auto res = _tablet_manager->get_tablet_metadata(new_id, 2);
        EXPECT_FALSE(res.ok());
        EXPECT_TRUE(res.status().is_corruption()) << res.status();
    }

    // ---- corrupting a tablet page (new format) is caught by the per-page checksum ----
    config::lake_enable_protobuf_file_checksum = true;
    auto page_id = next_id();
    ASSERT_OK(write_bundle(page_id));
    auto page_path = _tablet_manager->bundle_tablet_metadata_location(page_id, 2);
    {
        ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(page_path));
        ASSIGN_OR_ABORT(auto content, rf->read_all());
        content[0] ^= 0xFF; // flip a byte in the first tablet page (footer/header intact)
        overwrite(page_path, content);
    }
    _tablet_manager->metacache()->prune();
    {
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp d([]() {
            SyncPoint::GetInstance()->ClearCallBack("TabletManager::corrupted_tablet_meta_handler");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        SyncPoint::GetInstance()->SetCallBack("TabletManager::corrupted_tablet_meta_handler",
                                              [](void* arg) { *(Status*)arg = Status::OK(); });
        auto res = _tablet_manager->get_tablet_metadata(page_id, 2);
        EXPECT_FALSE(res.ok());
        EXPECT_TRUE(res.status().is_corruption()) << res.status();
        EXPECT_THAT(res.status().to_string(), ::testing::HasSubstr("checksum"));
    }
}

// A tablet page that fails verification may come from a read that mixed locally cached blocks of one
// write of the bundle with remote blocks of another, while the object itself is intact. The drop hook
// stands in for the cache drop: restoring the intact bundle proves the page was verified again against
// a fresh read, and leaving the damage in place proves a bundle that stays bad is still reported.
// Covers both readers of a bundle, the one for a single tablet and the one for every tablet at once,
// and each way a page fails verification.
TEST_F(LakeTabletManagerTest, bundle_readers_reread_corrupted_page) {
    lake::ConfigResetGuard<bool> checksum_guard(&config::lake_enable_protobuf_file_checksum, true);
    lake::ConfigResetGuard<bool> clear_cache_guard(&config::lake_clear_corrupted_cache_meta, true);

    auto fs = FileSystem::Default();
    auto overwrite = [&](const std::string& path, const std::string& content) {
        ASSERT_OK(fs->delete_file(path));
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(path));
        ASSERT_OK(wf->append(content));
        ASSERT_OK(wf->close());
    };
    auto read_file = [&](const std::string& path) {
        ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(path));
        ASSIGN_OR_ABORT(auto content, rf->read_all());
        return content;
    };

    TabletSchemaPB schema_pb;
    schema_pb.set_id(10);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_rows_per_row_block(65535);
    auto* c0 = schema_pb.add_column();
    c0->set_unique_id(0);
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);
    // Writes a one-tablet bundle for |tablet_id| at version 2.
    auto write_bundle = [&](int64_t tablet_id) {
        TabletMetadataPB metadata;
        metadata.set_id(tablet_id);
        metadata.set_version(2);
        metadata.mutable_schema()->CopyFrom(schema_pb);
        (*metadata.mutable_historical_schemas())[10].CopyFrom(schema_pb);
        std::map<int64_t, TabletMetadataPB> metadatas;
        metadatas.emplace(tablet_id, metadata);
        ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(metadatas));
    };

    std::string bundle_path;
    std::string intact_content;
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
            overwrite(bundle_path, intact_content);
        }
        *(Status*)arg = Status::OK();
    });

    struct Reader {
        const char* name;
        std::function<StatusOr<TabletMetadataPtr>(int64_t tablet_id)> read;
    };
    const std::vector<Reader> readers = {
            {"single tablet", [&](int64_t tablet_id) { return _tablet_manager->get_tablet_metadata(tablet_id, 2); }},
            {"all tablets",
             [&](int64_t) -> StatusOr<TabletMetadataPtr> {
                 ASSIGN_OR_RETURN(auto metas, lake::TabletManager::get_metas_from_bundle_tablet_metadata(bundle_path));
                 if (metas.size() != 1) {
                     return Status::InternalError(fmt::format("expect 1 tablet in the bundle, got {}", metas.size()));
                 }
                 return metas[0];
             }},
    };

    for (bool checksum : {true, false}) {
        config::lake_enable_protobuf_file_checksum = checksum;
        auto tablet_id = next_id();
        bundle_path = _tablet_manager->bundle_tablet_metadata_location(tablet_id, 2);
        write_bundle(tablet_id);
        intact_content = read_file(bundle_path);
        ASSIGN_OR_ABORT(auto footer, lake::TabletManager::parse_bundle_tablet_metadata(bundle_path, intact_content));
        const auto& page = footer->tablet_meta_pages().at(tablet_id);

        // Garbles only this tablet's page; the page is tiny once the schema is stripped, so a
        // fixed-size overwrite would spill into the footer.
        std::string garbled_content = intact_content;
        garbled_content.replace(page.offset(), page.size(), page.size(), static_cast<char>(0xFF));
        // Points the page past the end of the file with an offset that makes offset + size wrap around.
        std::string beyond_end_content;
        {
            auto bad_footer = *footer;
            (*bad_footer.mutable_tablet_meta_pages())[tablet_id].set_offset(std::numeric_limits<uint64_t>::max());
            std::string footer_bytes;
            ASSERT_TRUE(bad_footer.SerializeToString(&footer_bytes));
            uint64_t size_field = decode_fixed64_le(
                    (const uint8_t*)(intact_content.data() + intact_content.size() - sizeof(uint64_t)));
            const uint64_t footer_size = size_field & ~LAKE_BUNDLE_META_CHECKSUM_FLAG;
            const size_t tail_size = sizeof(uint64_t) + (checksum ? sizeof(uint32_t) : 0);
            beyond_end_content = intact_content.substr(0, intact_content.size() - tail_size - footer_size);
            beyond_end_content.append(footer_bytes);
            size_field = footer_bytes.size();
            if (checksum) {
                put_fixed32_le(&beyond_end_content,
                               olap_adler32(ADLER32_INIT, footer_bytes.data(), footer_bytes.size()));
                size_field |= LAKE_BUNDLE_META_CHECKSUM_FLAG;
            }
            put_fixed64_le(&beyond_end_content, size_field);
        }

        struct Damage {
            const char* name;
            const std::string& content;
            const char* error;
        };
        const std::vector<Damage> damages = {
                {"garbled page", garbled_content, checksum ? "mismatched checksum of tablet" : "deserialized tablet"},
                {"page beyond the end", beyond_end_content, "too small"},
        };
        for (const auto& damage : damages) {
            for (const auto& reader : readers) {
                SCOPED_TRACE(fmt::format("{} bundle, {}, {} reader", checksum ? "checksummed" : "legacy", damage.name,
                                         reader.name));
                // With lake_clear_corrupted_cache_meta off there is no cache drop and therefore no second read.
                config::lake_clear_corrupted_cache_meta = false;
                restore_on_drop = true;
                cache_drops = 0;
                overwrite(bundle_path, damage.content);
                _tablet_manager->metacache()->prune();
                auto res = reader.read(tablet_id);
                ASSERT_TRUE(res.status().is_corruption()) << res.status();
                EXPECT_THAT(res.status().to_string(), ::testing::HasSubstr(damage.error));
                EXPECT_EQ(0, cache_drops);

                // The damage is gone after the drop, so the second read succeeds.
                config::lake_clear_corrupted_cache_meta = true;
                _tablet_manager->metacache()->prune();
                res = reader.read(tablet_id);
                ASSERT_OK(res.status());
                EXPECT_EQ(tablet_id, res.value()->id());
                EXPECT_EQ(2, res.value()->version());
                EXPECT_EQ(1, cache_drops);

                // The damage is still there after the drop, so the second read reports it.
                restore_on_drop = false;
                cache_drops = 0;
                overwrite(bundle_path, damage.content);
                _tablet_manager->metacache()->prune();
                res = reader.read(tablet_id);
                ASSERT_TRUE(res.status().is_corruption()) << res.status();
                EXPECT_THAT(res.status().to_string(), ::testing::HasSubstr(damage.error));
                EXPECT_EQ(1, cache_drops);
            }
        }
    }
}

// A tablet's metadata in a bundle is read out of the whole bundle file, so when it carries an unexpected gtid, the
// stale bytes are in the cached copy of the bundle. The lookup must drop that copy for the retry to read the
// object in remote storage, here written again after this node cached the earlier write.
TEST_F(LakeTabletManagerTest, bundle_gtid_mismatch_drops_bundle_cache) {
    constexpr int64_t kOldGtid = 100;
    constexpr int64_t kNewGtid = 200;
    const int64_t version = 2;
    auto metadata = lake::generate_simple_tablet_metadata(DUP_KEYS, 1);
    const int64_t tablet_id = metadata->id();
    metadata->set_version(version);
    auto write_bundle = [&](int64_t gtid) {
        metadata->set_gtid(gtid);
        std::map<int64_t, TabletMetadataPB> metadatas{{tablet_id, *metadata}};
        return _tablet_manager->put_bundle_tablet_metadata(metadatas);
    };

    const auto bundle_path = _tablet_manager->bundle_tablet_metadata_location(tablet_id, version);
    ASSERT_OK(write_bundle(kOldGtid));
    ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(bundle_path));
    ASSIGN_OR_ABORT(auto stale_content, file->read_all());
    ASSERT_OK(write_bundle(kNewGtid));

    auto cache_fs = std::make_shared<LocalCacheFileSystem>(bundle_path, FileSystem::Default());
    ASSERT_OK(cache_fs->create_dir_recursive(_location_provider->metadata_root_location(tablet_id)));
    ASSERT_OK(cache_fs->append_file(bundle_path, stale_content));
    ScopedLocalCacheFileSystem local_cache_scope(cache_fs);

    // The cached copy carries the earlier gtid: the lookup drops it and reports the metadata as not found.
    auto res = _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/true, kNewGtid);
    EXPECT_TRUE(res.status().is_not_found()) << res.status();
    EXPECT_EQ(std::vector<std::string>{bundle_path}, cache_fs->dropped);
    EXPECT_EQ(1, cache_fs->cached_reads);
    EXPECT_EQ(0, cache_fs->remote_reads);

    // The retry reads the bundle in remote storage.
    res = _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/true, kNewGtid);
    ASSERT_OK(res.status());
    EXPECT_EQ(kNewGtid, res.value()->gtid());
    EXPECT_EQ(1, cache_fs->cached_reads);
    EXPECT_EQ(1, cache_fs->remote_reads);
}

namespace {
class PartitionedLocationProvider : public lake::LocationProvider {
public:
    PartitionedLocationProvider(std::string root_dir, int num_partition)
            : _root_dir(std::move(root_dir)), _num_partition(num_partition) {
        for (int i = 0; i < _num_partition; i++) {
            auto dir = lake::join_path(_root_dir, std::to_string(i));
            CHECK_OK(fs::create_directories(lake::join_path(dir, lake::kMetadataDirectoryName)));
        }
    }

    std::string root_location(int64_t tablet_id) const override {
        return lake::join_path(_root_dir, std::to_string(tablet_id % _num_partition));
    }

private:
    std::string _root_dir;
    const int _num_partition;
};

TCreateTabletReq build_create_tablet_request(int64_t tablet_id, int64_t index_id) {
    TCreateTabletReq req;
    req.tablet_id = tablet_id;
    req.__set_version(1);
    req.tablet_schema.__set_id(index_id);
    req.tablet_schema.__set_schema_hash(0);
    req.tablet_schema.__set_short_key_column_count(1);
    req.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);

    auto& c0 = req.tablet_schema.columns.emplace_back();
    c0.column_name = "c0";
    c0.is_key = true;
    c0.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
    c0.is_allow_null = false;

    return req;
}

} // namespace

// NOLINTNEXTLINE
TEST_F(LakeTabletManagerTest, test_multi_partition_schema_file) {
    const static int kNumPartition = 4;
    const static int64_t kIndexId = 123454321;
    auto lp = std::make_shared<PartitionedLocationProvider>(_test_dir, kNumPartition);
    _tablet_manager->TEST_set_location_provider(lp);
    for (int i = 0; i < 10; i++) {
        auto req = build_create_tablet_request(next_id(), kIndexId);
        ASSERT_OK(_tablet_manager->create_tablet(req));
    }
    for (int i = 0; i < kNumPartition; i++) {
        auto partition_dir = lake::join_path(_test_dir, std::to_string(i));
        auto schema_file_path = lake::join_path(partition_dir, lake::schema_filename(kIndexId));
        EXPECT_TRUE(fs::path_exist(schema_file_path)) << schema_file_path;
    }
}

TEST_F(LakeTabletManagerTest, test_get_schema_file_concurrently) {
    auto tablet_id = next_id();
    auto schema_id = next_id();
    auto req = build_create_tablet_request(tablet_id, schema_id);
    ASSERT_OK(_tablet_manager->create_tablet(req));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto schema, tablet.get_schema_by_id(schema_id));

    auto fn_read_schema = [&]() {
        for (int i = 0; i < 50; i++) {
            ASSIGN_OR_ABORT(auto real_schema, tablet.get_schema_by_id(schema_id));
            EXPECT_EQ(*schema, *real_schema);
            _tablet_manager->metacache()->prune();
        }
    };

    auto pthreads = std::vector<std::thread>{};
    pthreads.reserve(10);
    for (int i = 0; i < 10; i++) {
        pthreads.emplace_back(fn_read_schema);
    }

    auto bthreads = std::vector<bthread_t>{};
    bthreads.reserve(10);
    for (int i = 0; i < 10; i++) {
        ASSIGN_OR_ABORT(auto bid, bthreads::start_bthread(fn_read_schema));
        bthreads.emplace_back(bid);
    }

    for (auto&& t : pthreads) {
        t.join();
    }
    for (auto&& t : bthreads) {
        bthread_join(t, nullptr);
    }
}

// Bundle-format segments let multiple rowsets point at the same physical file at disjoint
// byte ranges. Keying the segment cache on path alone would return the first-loaded slice to
// every later caller, silently replacing their data. The key must include the bundle offset.
TEST_F(LakeTabletManagerTest, segment_cache_key_distinguishes_bundle_slices) {
    FileInfo plain{.path = "oss://bucket/data/abc.dat"};
    FileInfo slice0{.path = "oss://bucket/data/abc.dat"};
    FileInfo slice1{.path = "oss://bucket/data/abc.dat"};
    slice0.bundle_file_offset = 0;
    slice1.bundle_file_offset = 10704;

    const auto plain_key = plain.cache_key();
    const auto slice0_key = slice0.cache_key();
    const auto slice1_key = slice1.cache_key();

    // offset absent or zero collapses to the legacy path-only key so the cache layout for
    // non-bundled segments is unchanged.
    EXPECT_EQ(plain.path, plain_key);
    EXPECT_EQ(plain_key, slice0_key);

    // A non-zero bundle offset must fork off its own key; otherwise slice1 would collide with
    // slice0 and receive slice0's Segment on cache hit.
    EXPECT_NE(plain_key, slice1_key);
    EXPECT_THAT(slice1_key, testing::HasSubstr("#10704"));
}

TEST_F(LakeTabletManagerTest, load_segment_returns_distinct_slices_for_same_path) {
    // Construct a real file that encodes two back-to-back segments (a common shape produced
    // by cross-boundary UPSERTs written through BundleWritableFile). We cannot call the full
    // load_segment+open() path here without a SegmentWriter scaffold — Segment::open parses the
    // bundle slice's footer — so the cheapest correctness check is that load_segment routes
    // two different bundle offsets to distinct metacache entries. That is the specific
    // invariant the cache-key fix protects.
    const std::string path = _location_provider->segment_location(1, "segment_slice_test.dat");
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(path));
    const std::string payload_a(1024, 'A');
    const std::string payload_b(2048, 'B');
    {
        WritableFileOptions opts;
        ASSIGN_OR_ABORT(auto of, fs->new_writable_file(opts, path));
        ASSERT_OK(of->append(payload_a));
        ASSERT_OK(of->append(payload_b));
        ASSERT_OK(of->close());
    }

    FileInfo info_a{.path = path};
    info_a.size = payload_a.size();
    info_a.bundle_file_offset = 0;

    FileInfo info_b{.path = path};
    info_b.size = payload_b.size();
    info_b.bundle_file_offset = static_cast<int64_t>(payload_a.size());

    const auto key_a = info_a.cache_key();
    const auto key_b = info_b.cache_key();
    ASSERT_NE(key_a, key_b);

    // Seed the metacache with a marker for key_a, prove a lookup by key_b does NOT find it.
    // This mirrors the failure mode pre-fix: lookup by path-only would collide.
    auto marker = std::make_shared<Segment>(fs, info_a, /*segment_id*/ 0, nullptr, _tablet_manager);
    auto cached = _tablet_manager->metacache()->cache_segment_if_absent(
            starrocks::lake::MetacacheKey::TEST_from_string(key_a), marker);
    ASSERT_NE(cached, nullptr);
    EXPECT_EQ(
            _tablet_manager->metacache()->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(key_a)).get(),
            marker.get());
    EXPECT_EQ(_tablet_manager->metacache()->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(key_b)),
              nullptr);

    ASSERT_OK(fs->delete_file(path));
}

TEST_F(LakeTabletManagerTest, load_segment_schema_mismatch_reads_physical_values) {
    ASSIGN_OR_ABORT(auto data, write_segment_schema_cache_test_data(_tablet_manager));
    const auto cache_key = data.file_info.cache_key();
    const LakeIOOptions options{.fill_data_cache = false, .buffer_size = 4096};
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto cached, _tablet_manager->load_segment(data.file_info, 0, &footer_hint, options,
                                                               /*fill_meta_cache=*/true, data.narrow_schema));
    ASSERT_EQ(nullptr, cached->column_with_uid(1));
    ASSIGN_OR_ABORT(auto hidden, read_segment_schema_cache_values(data, cached));
    EXPECT_EQ(std::vector<int32_t>({77, 77, 77}), hidden);
    for (bool fill_cache : {false, true}) {
        SCOPED_TRACE(fill_cache);
        const auto cache_size = _tablet_manager->metacache()->segment_metadata_memory_usage();
        const auto rejected_before = segment_cache_schema_reject_count();
        auto requested_file = data.file_info;
        if (fill_cache) requested_file.fs.reset(); // Also exercise the cached Segment's shared filesystem.
        OlapReaderStatistics open_stats;
        ASSIGN_OR_ABORT(auto reopened, _tablet_manager->load_segment(requested_file, 0, &footer_hint, options,
                                                                     fill_cache, data.full_schema, &open_stats));
        EXPECT_NE(cached.get(), reopened.get());
        EXPECT_EQ(rejected_before + 1, segment_cache_schema_reject_count());
        EXPECT_EQ(fill_cache ? _tablet_manager : nullptr, reopened->lake_tablet_manager());
        EXPECT_EQ(1, open_stats.segments_opened);
        EXPECT_NE(nullptr, reopened->column_with_uid(1));
        ASSIGN_OR_ABORT(auto values, read_segment_schema_cache_values(data, reopened));
        EXPECT_EQ(std::vector<int32_t>({101, 102, 103}), values);
        EXPECT_EQ(fill_cache ? reopened.get() : cached.get(),
                  _tablet_manager->metacache()
                          ->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key))
                          .get());
        if (!fill_cache) EXPECT_EQ(cache_size, _tablet_manager->metacache()->segment_metadata_memory_usage());

        OlapReaderStatistics repeated_stats;
        ASSIGN_OR_ABORT(auto repeated, _tablet_manager->load_segment(data.file_info, 0, &footer_hint, options,
                                                                     fill_cache, data.full_schema, &repeated_stats));
        EXPECT_EQ(fill_cache ? 0 : 1, repeated_stats.segments_opened);
        if (fill_cache) {
            EXPECT_EQ(reopened.get(), repeated.get());
        } else {
            EXPECT_NE(reopened.get(), repeated.get());
        }
        EXPECT_EQ(rejected_before + (fill_cache ? 1 : 2), segment_cache_schema_reject_count());

        // Replacing the cache entry must not mutate a Segment held by an older reader.
        EXPECT_EQ(nullptr, cached->column_with_uid(1));
        ASSIGN_OR_ABORT(auto old_values, read_segment_schema_cache_values(data, cached));
        EXPECT_EQ(std::vector<int32_t>({77, 77, 77}), old_values);
    }
}

TEST_F(LakeTabletManagerTest, load_segment_schema_mismatch_preserves_inflight_full_schema) {
    ASSIGN_OR_ABORT(auto data, write_segment_schema_cache_test_data(_tablet_manager));
    const auto cache_key = data.file_info.cache_key();
    ASSIGN_OR_ABORT(auto cached, _tablet_manager->load_segment(data.file_info, 0, LakeIOOptions{},
                                                               /*fill_meta_cache=*/true, data.full_schema));
    for (bool fill_cache : {false, true}) {
        SCOPED_TRACE(fill_cache);
        const auto rejected_before = segment_cache_schema_reject_count();
        ASSIGN_OR_ABORT(auto narrowed, _tablet_manager->load_segment(data.file_info, 0, LakeIOOptions{}, fill_cache,
                                                                     data.narrow_schema));
        EXPECT_NE(cached.get(), narrowed.get());
        EXPECT_EQ(rejected_before + 1, segment_cache_schema_reject_count());
        EXPECT_EQ(fill_cache ? _tablet_manager : nullptr, narrowed->lake_tablet_manager());
        EXPECT_EQ(nullptr, narrowed->column_with_uid(1));
        EXPECT_EQ(fill_cache ? narrowed.get() : cached.get(),
                  _tablet_manager->metacache()
                          ->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key))
                          .get());
        if (fill_cache) {
            OlapReaderStatistics stats;
            size_t footer_hint = 16 * 1024;
            ASSIGN_OR_ABORT(auto repeated,
                            _tablet_manager->load_segment(data.file_info, 0, &footer_hint, LakeIOOptions{}, fill_cache,
                                                          data.narrow_schema, &stats));
            EXPECT_EQ(narrowed.get(), repeated.get());
            EXPECT_EQ(0, stats.segments_opened);
        }
        ASSIGN_OR_ABORT(auto unspecified,
                        _tablet_manager->load_segment(data.file_info, 0, LakeIOOptions{}, fill_cache, nullptr));
        EXPECT_EQ(fill_cache ? narrowed.get() : cached.get(), unspecified.get());
        EXPECT_EQ(rejected_before + 1, segment_cache_schema_reject_count());
        ASSIGN_OR_ABORT(auto old_values, read_segment_schema_cache_values(data, cached));
        EXPECT_EQ(std::vector<int32_t>({101, 102, 103}), old_values);
    }
    ASSIGN_OR_ABORT(auto values, read_segment_schema_cache_values(data, cached));
    EXPECT_EQ(std::vector<int32_t>({101, 102, 103}), values);
}

TEST_F(LakeTabletManagerTest, load_segment_schema_mismatch_handles_null_cached_schema) {
    ASSIGN_OR_ABORT(auto data, write_segment_schema_cache_test_data(_tablet_manager));
    auto marker = std::make_shared<Segment>(data.fs, data.file_info, 0, nullptr, _tablet_manager);
    const auto cache_key = data.file_info.cache_key();
    _tablet_manager->metacache()->cache_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key), marker);
    for (bool fill_cache : {false, true}) {
        SCOPED_TRACE(fill_cache);
        const auto rejected_before = segment_cache_schema_reject_count();
        ASSIGN_OR_ABORT(auto reopened, _tablet_manager->load_segment(data.file_info, 0, LakeIOOptions{}, fill_cache,
                                                                     data.full_schema));
        EXPECT_NE(marker.get(), reopened.get());
        EXPECT_EQ(rejected_before + 1, segment_cache_schema_reject_count());
        EXPECT_EQ(fill_cache ? _tablet_manager : nullptr, reopened->lake_tablet_manager());
        ASSIGN_OR_ABORT(auto values, read_segment_schema_cache_values(data, reopened));
        EXPECT_EQ(std::vector<int32_t>({101, 102, 103}), values);
        EXPECT_EQ(fill_cache ? reopened.get() : marker.get(),
                  _tablet_manager->metacache()
                          ->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key))
                          .get());
        EXPECT_EQ(nullptr, marker->tablet_schema_share_ptr());
    }
}

TEST_F(LakeTabletManagerTest, load_segment_schema_mismatch_checks_cache_insert_winner) {
    ASSIGN_OR_ABORT(auto data, write_segment_schema_cache_test_data(_tablet_manager));
    const auto cache_key = data.file_info.cache_key();
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto winner, Segment::open(data.fs, data.file_info, 0, data.narrow_schema, &footer_hint, nullptr,
                                               LakeIOOptions{}, _tablet_manager));
    ASSERT_EQ(nullptr,
              _tablet_manager->metacache()->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key)));
    int callback_count = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_segment:before_cache_insert", [&](void*) {
        ++callback_count;
        auto inserted = _tablet_manager->metacache()->cache_segment_if_absent(
                starrocks::lake::MetacacheKey::TEST_from_string(cache_key), winner);
        EXPECT_EQ(winner.get(), inserted.get());
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_callback([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_segment:before_cache_insert");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    const auto rejected_before = segment_cache_schema_reject_count();
    ASSIGN_OR_ABORT(auto reopened, _tablet_manager->load_segment(data.file_info, 0, &footer_hint, LakeIOOptions{},
                                                                 /*fill_meta_cache=*/true, data.full_schema));
    ASSERT_EQ(1, callback_count);
    EXPECT_EQ(rejected_before + 1, segment_cache_schema_reject_count());
    EXPECT_NE(winner.get(), reopened.get());
    EXPECT_EQ(_tablet_manager, reopened->lake_tablet_manager());
    EXPECT_NE(nullptr, reopened->column_with_uid(1));
    ASSIGN_OR_ABORT(auto values, read_segment_schema_cache_values(data, reopened));
    EXPECT_EQ(std::vector<int32_t>({101, 102, 103}), values);
    EXPECT_EQ(reopened.get(), _tablet_manager->metacache()
                                      ->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key))
                                      .get());
    EXPECT_EQ(nullptr, winner->column_with_uid(1));
    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto repeated, _tablet_manager->load_segment(data.file_info, 0, &footer_hint, LakeIOOptions{},
                                                                 /*fill_meta_cache=*/true, data.full_schema, &stats));
    EXPECT_EQ(reopened.get(), repeated.get());
    EXPECT_EQ(0, stats.segments_opened);
}

TEST_F(LakeTabletManagerTest, load_segment_schema_mismatch_preserves_newer_replace_winner) {
    ASSIGN_OR_ABORT(auto data, write_segment_schema_cache_test_data(_tablet_manager));
    const auto cache_key = data.file_info.cache_key();
    ASSIGN_OR_ABORT(auto old, _tablet_manager->load_segment(data.file_info, 0, LakeIOOptions{},
                                                            /*fill_meta_cache=*/true, data.narrow_schema));
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto winner, Segment::open(data.fs, data.file_info, 0, data.full_schema, &footer_hint, nullptr,
                                               LakeIOOptions{}, _tablet_manager));
    int callback_count = 0;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_segment:before_cache_replace", [&](void*) {
        ++callback_count;
        _tablet_manager->metacache()->cache_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key), winner);
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_callback([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_segment:before_cache_replace");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    const auto rejected_before = segment_cache_schema_reject_count();
    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto reopened, _tablet_manager->load_segment(data.file_info, 0, &footer_hint, LakeIOOptions{},
                                                                 /*fill_meta_cache=*/true, data.full_schema, &stats));
    EXPECT_EQ(1, callback_count);
    EXPECT_EQ(rejected_before + 1, segment_cache_schema_reject_count());
    EXPECT_EQ(1, stats.segments_opened);
    EXPECT_EQ(nullptr, reopened->lake_tablet_manager());
    EXPECT_EQ(winner.get(), _tablet_manager->metacache()
                                    ->lookup_segment(starrocks::lake::MetacacheKey::TEST_from_string(cache_key))
                                    .get());
    ASSIGN_OR_ABORT(auto values, read_segment_schema_cache_values(data, reopened));
    EXPECT_EQ(std::vector<int32_t>({101, 102, 103}), values);
    ASSIGN_OR_ABORT(auto old_values, read_segment_schema_cache_values(data, old));
    EXPECT_EQ(std::vector<int32_t>({77, 77, 77}), old_values);
    OlapReaderStatistics repeated_stats;
    ASSIGN_OR_ABORT(auto repeated,
                    _tablet_manager->load_segment(data.file_info, 0, &footer_hint, LakeIOOptions{},
                                                  /*fill_meta_cache=*/true, data.full_schema, &repeated_stats));
    EXPECT_EQ(winner.get(), repeated.get());
    EXPECT_EQ(0, repeated_stats.segments_opened);
    EXPECT_EQ(1, callback_count);
}

// The segment metadata cache sizes itself by the charge each segment reports, and Segment::mem_usage() adds up what
// its column readers report instead of walking them. The charge must still move with mem_usage() when an iterator
// init loads the column indexes with the cache size updated in batch mode, and equal it when the entry leaves.
TEST_F(LakeTabletManagerTest, segment_cache_charge_follows_column_index_loads) {
    ASSIGN_OR_ABORT(auto data, write_segment_schema_cache_test_data(_tablet_manager));
    const auto cache_key = starrocks::lake::MetacacheKey::TEST_from_string(data.file_info.cache_key());
    auto* metacache = _tablet_manager->metacache();
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(data.file_info, 0, &footer_hint, LakeIOOptions{},
                                                                /*fill_meta_cache=*/true, data.full_schema));
    ASSERT_EQ(segment.get(), metacache->lookup_segment(cache_key).get());
    const size_t opened_cache_usage = metacache->segment_metadata_memory_usage();
    const size_t opened_mem_usage = segment->mem_usage();

    {
        auto schema = ChunkHelper::convert_schema(data.full_schema);
        SegmentReadOptions read_opts;
        read_opts.fs = data.fs;
        OlapReaderStatistics stats;
        read_opts.stats = &stats;
        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(schema, read_opts));
        auto chunk = ChunkFactory::new_chunk(schema, 16);
        ASSERT_OK(iter->get_next(chunk.get()));
        ASSERT_EQ(3, chunk->num_rows());
        iter->close();
    }
    ASSERT_TRUE(segment->column_with_uid(0)->has_loaded_ordinal_index());
    ASSERT_TRUE(segment->column_with_uid(1)->has_loaded_ordinal_index());
    const size_t read_mem_usage = segment->mem_usage();
    // Otherwise the checks below would hold even if no load reached the cache.
    ASSERT_NE(opened_mem_usage, read_mem_usage);

    // The charge moved by exactly what mem_usage() moved...
    EXPECT_EQ(static_cast<int64_t>(read_mem_usage) - static_cast<int64_t>(opened_mem_usage),
              static_cast<int64_t>(metacache->segment_metadata_memory_usage()) -
                      static_cast<int64_t>(opened_cache_usage));
    // ...and is mem_usage() itself: erasing the entry gives back that much, plus the handle and key the cache charges
    // for every entry.
    const size_t cache_usage_before_erase = metacache->segment_metadata_memory_usage();
    metacache->erase(cache_key);
    EXPECT_EQ(read_mem_usage + LRUCache::key_handle_size(CacheKey(cache_key.view())),
              cache_usage_before_erase - metacache->segment_metadata_memory_usage());
}

#ifdef USE_STAROS
class MockStarOSWorker : public StarOSWorker {
public:
    MOCK_METHOD((absl::StatusOr<staros::starlet::ShardInfo>), _fetch_shard_info_from_remote,
                (staros::starlet::ShardId id));
};

TEST_F(LakeTabletManagerTest, tablet_schema_load_from_remote) {
    auto tablet_id = next_id();
    int64_t schema_id = 10086;

    TabletSchemaPB schema_pb;
    schema_pb.set_id(10);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_rows_per_row_block(65535);
    auto c0 = schema_pb.add_column();
    {
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    auto c1 = schema_pb.add_column();
    {
        c1->set_unique_id(1);
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
    }
    // prepare and set schema info in global_schema_cache
    auto schema_ptr = TabletSchema::create(schema_pb);
    _tablet_manager->TEST_set_global_schema_cache(schema_id, schema_ptr);

    // prepare fake shard_info returned by mocked `_fetch_shard_info_from_remote()`
    staros::starlet::ShardInfo shard_info;
    shard_info.id = tablet_id;
    shard_info.properties.emplace("indexId", std::to_string(schema_id));

    // Preserve original worker value, and reset it to our mocked worker.
    std::shared_ptr<StarOSWorker> origin_worker = get_staros_worker();
    set_staros_worker_for_test(std::make_shared<MockStarOSWorker>());
    DeferOp op([origin_worker] { set_staros_worker_for_test(origin_worker); });

    // set mock function excepted call
    MockStarOSWorker* worker = dynamic_cast<MockStarOSWorker*>(get_staros_worker().get());
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(tablet_id)).WillOnce(::testing::Return(shard_info));

    // fire the testing
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
    auto st = tablet.get_schema();
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(st.value()->id(), 10);
    EXPECT_EQ(st.value()->num_columns(), 2);
    EXPECT_EQ(st.value()->column(0).name(), "c0");
    EXPECT_EQ(st.value()->column(1).name(), "c1");
}

// SCHEMA_{id} is a headerless protobuf, so a truncated file often still parses, as a schema that lacks the
// trailing fields. Every strict prefix must fail to load and must not reach the schema caches.
TEST_F(LakeTabletManagerTest, truncated_schema_file_is_corruption) {
    const int64_t tablet_id = next_id();
    TabletSchemaPB schema_pb;
    schema_pb.set_id(next_id());
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(65535);
    for (int i = 0; i < 3; i++) {
        auto* column = schema_pb.add_column();
        column->set_unique_id(i);
        column->set_name(fmt::format("c{}", i));
        column->set_type("INT");
        column->set_is_key(i == 0);
        column->set_is_nullable(false);
    }

    std::shared_ptr<StarOSWorker> origin_worker = get_staros_worker();
    set_staros_worker_for_test(std::make_shared<MockStarOSWorker>());
    DeferOp op([origin_worker] { set_staros_worker_for_test(origin_worker); });
    auto* worker = dynamic_cast<MockStarOSWorker*>(get_staros_worker().get());
    staros::starlet::ShardInfo shard_info;
    shard_info.id = tablet_id;
    shard_info.properties.emplace("indexId", std::to_string(schema_pb.id()));
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(tablet_id)).WillRepeatedly(::testing::Return(shard_info));

    ASSERT_OK(FileSystem::Default()->create_dir_recursive(_location_provider->root_location(tablet_id)));
    const auto path = _location_provider->schema_file_location(tablet_id, schema_pb.id());
    // The bytes every released version writes, spelled out so that a format change breaks this test.
    const std::string content = schema_pb.SerializeAsString();
    auto write_file = [&](size_t size) {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(content.data(), size);
        out.close();
        ASSERT_TRUE(out.good());
    };

    int parsable_prefixes = 0;
    for (size_t size = 0; size < content.size(); size++) {
        SCOPED_TRACE(fmt::format("truncated to {} of {} bytes", size, content.size()));
        parsable_prefixes += TabletSchemaPB().ParseFromArray(content.data(), size);
        write_file(size);
        auto res = _tablet_manager->get_tablet_schema(tablet_id);
        ASSERT_TRUE(res.status().is_corruption()) << res.status();
        ASSERT_EQ(nullptr, _tablet_manager->get_cached_schema(schema_pb.id()));
    }
    // 0 bytes and the end of each column at least, otherwise the loop only exercised parse errors.
    ASSERT_GE(parsable_prefixes, 4);

    // The complete headerless file still loads.
    write_file(content.size());
    ASSIGN_OR_ABORT(auto schema, _tablet_manager->get_tablet_schema(tablet_id));
    EXPECT_EQ(schema_pb.id(), schema->id());
    EXPECT_EQ(3, schema->num_columns());
    EXPECT_NE(nullptr, _tablet_manager->get_cached_schema(schema_pb.id()));

    // create_schema_file() keeps writing that format, which older versions can read.
    ASSERT_OK(_tablet_manager->create_schema_file(tablet_id, schema_pb));
    ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(path));
    ASSIGN_OR_ABORT(auto written, file->read_all());
    EXPECT_EQ(content, written);
}

// Truncation detection of the SCHEMA file relies on `id` being serialized last.
TEST_F(LakeTabletManagerTest, tablet_schema_pb_id_has_largest_field_number) {
    const auto* descriptor = TabletSchemaPB::descriptor();
    for (int i = 0; i < descriptor->field_count(); i++) {
        EXPECT_LE(descriptor->field(i)->number(), TabletSchemaPB::kIdFieldNumber) << descriptor->field(i)->name();
    }
}

// A version-1 read without a version-1 file resolves the tablet's shard to build the metadata. StarMgr
// answers NOT_EXIST for a dropped shard, which must read as NotFound like every other version of the
// tablet; failures that may be transient must not.
TEST_F(LakeTabletManagerTest, resolve_shard_properties) {
    using ShardInfoOr = absl::StatusOr<staros::starlet::ShardInfo>;
    std::shared_ptr<StarOSWorker> origin_worker = get_staros_worker();
    set_staros_worker_for_test(std::make_shared<MockStarOSWorker>());
    DeferOp op([origin_worker] { set_staros_worker_for_test(origin_worker); });
    MockStarOSWorker* worker = dynamic_cast<MockStarOSWorker*>(get_staros_worker().get());

    int64_t table_id = 0;
    int64_t partition_id = 0;
    int64_t index_id = 0;

    // StarMgr no longer has the shard.
    auto dropped_id = next_id();
    auto not_exist = "shard " + std::to_string(dropped_id) + " not exist.";
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(dropped_id))
            .WillOnce(::testing::Return(ShardInfoOr(absl::NotFoundError(not_exist))));
    auto st = lake::TabletManager::resolve_shard_properties(dropped_id, &table_id, &partition_id, &index_id);
    ASSERT_TRUE(st.is_not_found()) << st;
    EXPECT_NE(std::string::npos, st.message().find(not_exist)) << st;

    // Starlet is not ready yet.
    auto unavailable_id = next_id();
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(unavailable_id))
            .WillOnce(::testing::Return(ShardInfoOr(absl::UnavailableError("starlet is still not ready!"))));
    st = lake::TabletManager::resolve_shard_properties(unavailable_id, &table_id, &partition_id, &index_id);
    ASSERT_TRUE(st.is_internal_error()) << st;

    // The StarMgr RPC failed.
    auto timeout_id = next_id();
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(timeout_id))
            .WillOnce(::testing::Return(ShardInfoOr(absl::DeadlineExceededError("grpc.GetShard error"))));
    st = lake::TabletManager::resolve_shard_properties(timeout_id, &table_id, &partition_id, &index_id);
    ASSERT_TRUE(st.is_internal_error()) << st;

    // The shard resolves.
    auto live_id = next_id();
    staros::starlet::ShardInfo shard_info;
    shard_info.id = live_id;
    shard_info.properties.emplace("tableId", "11");
    shard_info.properties.emplace("partitionId", "12");
    shard_info.properties.emplace("indexId", "13");
    EXPECT_CALL(*worker, _fetch_shard_info_from_remote(live_id)).WillOnce(::testing::Return(shard_info));
    ASSERT_OK(lake::TabletManager::resolve_shard_properties(live_id, &table_id, &partition_id, &index_id));
    EXPECT_EQ(11, table_id);
    EXPECT_EQ(12, partition_id);
    EXPECT_EQ(13, index_id);

    // No StarOS worker at all.
    set_staros_worker_for_test(nullptr);
    st = lake::TabletManager::resolve_shard_properties(next_id(), &table_id, &partition_id, &index_id);
    ASSERT_TRUE(st.is_not_found()) << st;
}

TEST_F(LakeTabletManagerTest, test_in_writing_data_size) {
    ASSERT_EQ(_tablet_manager->in_writing_data_size(1), 0);
    _tablet_manager->add_in_writing_data_size(1, 100);

    _tablet_manager->add_in_writing_data_size(1, 100);
    _tablet_manager->clean_in_writing_data_size();
    ASSERT_EQ(_tablet_manager->in_writing_data_size(1), 200);

    // Preserve original worker value, and reset it to our mocked worker.
    std::shared_ptr<StarOSWorker> origin_worker = get_staros_worker();
    set_staros_worker_for_test(std::make_shared<MockStarOSWorker>());
    DeferOp op([origin_worker] { set_staros_worker_for_test(origin_worker); });

    _tablet_manager->clean_in_writing_data_size();
    ASSERT_EQ(_tablet_manager->in_writing_data_size(1), 0);
}

TEST_F(LakeTabletManagerTest, test_in_writing_data_size_with_cached_metadata) {
    auto tablet_id = next_id();

    // Put a tablet metadata with known data_size into the cache
    starrocks::TabletMetadata metadata;
    metadata.set_id(tablet_id);
    metadata.set_version(2);
    auto* rowset1 = metadata.add_rowsets();
    rowset1->set_id(1);
    rowset1->set_data_size(500);
    rowset1->set_num_rows(10);
    auto* rowset2 = metadata.add_rowsets();
    rowset2->set_id(2);
    rowset2->set_data_size(300);
    rowset2->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    // First call to add_in_writing_data_size should pick up the cached
    // metadata data_size (500 + 300 = 800) as the base, rather than
    // triggering list_tablet_metadata (object storage LIST).
    auto result = _tablet_manager->add_in_writing_data_size(tablet_id, 100);
    EXPECT_EQ(result, 900); // base_size(800) + size(100)

    // Subsequent call should just accumulate
    result = _tablet_manager->add_in_writing_data_size(tablet_id, 200);
    EXPECT_EQ(result, 1100); // 900 + 200

    // in_writing_data_size should return the same accumulated value
    EXPECT_EQ(_tablet_manager->in_writing_data_size(tablet_id), 1100);
}

TEST_F(LakeTabletManagerTest, test_in_writing_data_size_without_cached_metadata) {
    auto tablet_id = next_id();
    // No metadata exists for this tablet_id.
    auto result = _tablet_manager->add_in_writing_data_size(tablet_id, 100);
    EXPECT_EQ(result, 100);
}

TEST_F(LakeTabletManagerTest, test_in_writing_data_size_cache_miss_fallback_list_configurable) {
    auto make_meta = [&](int64_t tablet_id) {
        starrocks::TabletMetadata metadata;
        metadata.set_id(tablet_id);
        metadata.set_version(2);
        auto* rowset1 = metadata.add_rowsets();
        rowset1->set_id(1);
        rowset1->set_data_size(500);
        rowset1->set_num_rows(10);
        auto* rowset2 = metadata.add_rowsets();
        rowset2->set_id(2);
        rowset2->set_data_size(300);
        rowset2->set_num_rows(5);
        return metadata;
    };

    auto put_meta_without_latest_cache = [&](const TabletMetadata& metadata) {
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TabletManager::skip_cache_latest_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        SyncPoint::GetInstance()->SetCallBack("TabletManager::skip_cache_latest_metadata",
                                              [](void* arg) { *(bool*)arg = true; });
        EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));
        _tablet_manager->metacache()->prune();
    };

    bool old = config::allow_list_object_for_random_bucketing_on_cache_miss;
    DeferOp config_guard([old] { config::allow_list_object_for_random_bucketing_on_cache_miss = old; });

    // cache miss + LIST fallback enabled -> list metadata and recover base_size from meta files.
    {
        auto tablet_id = next_id();
        auto metadata = make_meta(tablet_id);
        put_meta_without_latest_cache(metadata);
        config::allow_list_object_for_random_bucketing_on_cache_miss = true;
        auto result = _tablet_manager->add_in_writing_data_size(tablet_id, 100);
        EXPECT_EQ(result, 900);
    }

    // cache miss + LIST fallback disabled -> skip LIST, base_size stays 0.
    {
        auto tablet_id = next_id();
        auto metadata = make_meta(tablet_id);
        put_meta_without_latest_cache(metadata);
        config::allow_list_object_for_random_bucketing_on_cache_miss = false;
        auto result = _tablet_manager->add_in_writing_data_size(tablet_id, 100);
        EXPECT_EQ(result, 100);
    }
}

TEST_F(LakeTabletManagerTest, test_get_output_rorwset_schema) {
    std::shared_ptr<TabletMetadata> tablet_metadata = lake::generate_simple_tablet_metadata(DUP_KEYS);
    for (int i = 0; i < 5; i++) {
        auto rs = tablet_metadata->add_rowsets();
        rs->set_id(next_id());
    }

    // set historical schema
    auto schema_id1 = next_id();
    auto& schema_pb1 = (*tablet_metadata->mutable_historical_schemas())[schema_id1];
    schema_pb1.set_id(schema_id1);
    schema_pb1.set_schema_version(0);

    auto schema_id2 = next_id();
    auto& schema_pb2 = (*tablet_metadata->mutable_historical_schemas())[schema_id2];
    schema_pb2.set_id(schema_id2);
    schema_pb2.set_schema_version(1);

    auto schema_id3 = tablet_metadata->schema().id();
    auto& schema_pb3 = (*tablet_metadata->mutable_historical_schemas())[schema_id3];
    schema_pb3.set_id(schema_id3);
    schema_pb3.set_schema_version(2);

    (*tablet_metadata->mutable_rowset_to_schema())[tablet_metadata->rowsets(0).id()] = schema_id3;
    (*tablet_metadata->mutable_rowset_to_schema())[tablet_metadata->rowsets(1).id()] = schema_id1;
    (*tablet_metadata->mutable_rowset_to_schema())[tablet_metadata->rowsets(2).id()] = schema_id3;
    (*tablet_metadata->mutable_rowset_to_schema())[tablet_metadata->rowsets(3).id()] = schema_id2;
    (*tablet_metadata->mutable_rowset_to_schema())[tablet_metadata->rowsets(4).id()] = schema_id3;
    lake::VersionedTablet tablet(_tablet_manager, tablet_metadata);

    {
        for (int i = 0; i < 5; i++) {
            std::vector<uint32_t> input_rowsets;
            input_rowsets.emplace_back(tablet_metadata->rowsets(i).id());
            auto res = _tablet_manager->get_output_rowset_schema(input_rowsets, tablet_metadata.get());
            ASSERT_TRUE(res.ok());
            auto schema_id = tablet_metadata->rowset_to_schema().at(tablet_metadata->rowsets(i).id());
            ASSERT_EQ(res.value()->id(), schema_id);
        }
    }

    auto rs1 = std::make_shared<lake::Rowset>(_tablet_manager, tablet_metadata, 0, 0 /* compaction_segment_limit */);
    auto rs2 = std::make_shared<lake::Rowset>(_tablet_manager, tablet_metadata, 1, 0 /* compaction_segment_limit */);
    auto rs3 = std::make_shared<lake::Rowset>(_tablet_manager, tablet_metadata, 2, 0 /* compaction_segment_limit */);
    auto rs4 = std::make_shared<lake::Rowset>(_tablet_manager, tablet_metadata, 3, 0 /* compaction_segment_limit */);
    auto rs5 = std::make_shared<lake::Rowset>(_tablet_manager, tablet_metadata, 4, 0 /* compaction_segment_limit */);

    {
        std::vector<uint32_t> input_rowsets;
        input_rowsets.emplace_back(tablet_metadata->rowsets(0).id());
        input_rowsets.emplace_back(tablet_metadata->rowsets(1).id());
        auto res = _tablet_manager->get_output_rowset_schema(input_rowsets, tablet_metadata.get());
        ASSERT_TRUE(res.ok());
        ASSERT_EQ(res.value()->id(), schema_id3);

        input_rowsets.emplace_back(tablet_metadata->rowsets(2).id());
        res = _tablet_manager->get_output_rowset_schema(input_rowsets, tablet_metadata.get());
        ASSERT_TRUE(res.ok());
        ASSERT_EQ(res.value()->id(), schema_id3);

        input_rowsets.clear();
        input_rowsets.emplace_back(tablet_metadata->rowsets(3).id());
        input_rowsets.emplace_back(tablet_metadata->rowsets(1).id());
        res = _tablet_manager->get_output_rowset_schema(input_rowsets, tablet_metadata.get());
        ASSERT_TRUE(res.ok());
        ASSERT_EQ(res.value()->id(), schema_id2);
    }

    {
        tablet_metadata->mutable_rowset_to_schema()->clear();
        for (int i = 0; i < 5; i++) {
            std::vector<uint32_t> input_rowsets;
            input_rowsets.emplace_back(tablet_metadata->rowsets(i).id());
            auto res = _tablet_manager->get_output_rowset_schema(input_rowsets, tablet_metadata.get());
            ASSERT_TRUE(res.ok());
            ASSERT_EQ(res.value()->id(), tablet_metadata->schema().id());
        }
    }
}

TEST_F(LakeTabletManagerTest, capture_tablet_and_rowsets) {
    auto old_capture_tablet_and_rowsets_config = config::experimental_enable_lake_capture_tablet_and_rowsets;
    DeferOp defer([old_capture_tablet_and_rowsets_config]() {
        config::experimental_enable_lake_capture_tablet_and_rowsets = old_capture_tablet_and_rowsets_config;
    });
    config::experimental_enable_lake_capture_tablet_and_rowsets = true;

    starrocks::TabletMetadata metadata;
    auto schema = metadata.mutable_schema();
    schema->set_id(1);
    auto tablet_id = next_id();
    metadata.set_id(tablet_id);
    metadata.set_version(1);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    metadata.set_version(2);
    auto rowset_meta_pb2 = metadata.add_rowsets();
    rowset_meta_pb2->set_id(2);
    rowset_meta_pb2->set_overlapped(false);
    rowset_meta_pb2->set_data_size(1024);
    rowset_meta_pb2->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    metadata.set_version(3);
    auto rowset_meta_pb3 = metadata.add_rowsets();
    rowset_meta_pb3->set_id(3);
    rowset_meta_pb3->set_overlapped(false);
    rowset_meta_pb3->set_data_size(1024);
    rowset_meta_pb3->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 0, 3);
        EXPECT_TRUE(res.ok());
        auto& [tablet, rowsets] = res.value();
        ASSERT_EQ(2, rowsets.size());
    }

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 1, 3);
        EXPECT_TRUE(res.ok());
        auto& [tablet, rowsets] = res.value();
        ASSERT_EQ(2, rowsets.size());
    }

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 2, 3);
        EXPECT_TRUE(res.ok());
        auto& [tablet, rowsets] = res.value();
        ASSERT_EQ(2, rowsets.size());
    }

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 3, 3);
        EXPECT_TRUE(res.ok());
        auto& [tablet, rowsets] = res.value();
        ASSERT_EQ(1, rowsets.size());
    }
}

TEST_F(LakeTabletManagerTest, capture_tablet_and_rowsets_capture_delta_versions_disabled) {
    auto old_capture_tablet_and_rowsets_config = config::experimental_enable_lake_capture_tablet_and_rowsets;
    DeferOp defer([old_capture_tablet_and_rowsets_config]() {
        config::experimental_enable_lake_capture_tablet_and_rowsets = old_capture_tablet_and_rowsets_config;
    });
    config::experimental_enable_lake_capture_tablet_and_rowsets = false;

    starrocks::TabletMetadata metadata;
    auto schema = metadata.mutable_schema();
    schema->set_id(1);
    auto tablet_id = next_id();
    metadata.set_id(tablet_id);
    metadata.set_version(1);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    metadata.set_version(2);
    auto rowset_meta_pb2 = metadata.add_rowsets();
    rowset_meta_pb2->set_id(2);
    rowset_meta_pb2->set_overlapped(false);
    rowset_meta_pb2->set_data_size(1024);
    rowset_meta_pb2->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    metadata.set_version(3);
    auto rowset_meta_pb3 = metadata.add_rowsets();
    rowset_meta_pb3->set_id(3);
    rowset_meta_pb3->set_overlapped(false);
    rowset_meta_pb3->set_data_size(1024);
    rowset_meta_pb3->set_num_rows(5);
    EXPECT_OK(_tablet_manager->put_tablet_metadata(metadata));

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 1, 3);
        EXPECT_TRUE(res.status().is_not_supported());
    }

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 2, 3);
        EXPECT_TRUE(res.status().is_not_supported());
    }

    {
        auto res = _tablet_manager->capture_tablet_and_rowsets(tablet_id, 0, 3);
        EXPECT_TRUE(res.status().is_not_supported());
    }
}

// Verify that pick_local_anchor_tablet_id prefers a tablet id that this worker owns.
// In file-bundling mode the aggregator derives bundle/txn-log paths from a single
// tablet id of the batch; using a remote tablet id forces the staros worker to fetch
// shard info via RPC, so the helper must skip non-local ids and pick a local one.
TEST_F(LakeTabletManagerTest, pick_local_anchor_tablet_id_skips_non_local) {
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("is_tablet_in_worker:2");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Mock: tablets 100 and 101 are NOT on this worker; 102 is.
    SyncPoint::GetInstance()->SetCallBack("is_tablet_in_worker:2", [](void* arg) {
        auto* p = static_cast<std::pair<int64_t, bool*>*>(arg);
        if (p->first == 100 || p->first == 101) {
            *(p->second) = false;
        }
    });

    std::vector<int64_t> candidates{100, 101, 102, 103};
    EXPECT_EQ(102, _tablet_manager->pick_local_anchor_tablet_id(candidates));
}

TEST_F(LakeTabletManagerTest, pick_local_anchor_tablet_id_falls_back_to_first_when_none_local) {
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("is_tablet_in_worker:2");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Mock: no tablet is on this worker.
    SyncPoint::GetInstance()->SetCallBack("is_tablet_in_worker:2", [](void* arg) {
        auto* p = static_cast<std::pair<int64_t, bool*>*>(arg);
        *(p->second) = false;
    });

    std::vector<int64_t> candidates{200, 201, 202};
    // No local tablet available → the helper must still return a usable id (the first).
    EXPECT_EQ(200, _tablet_manager->pick_local_anchor_tablet_id(candidates));
}

TEST_F(LakeTabletManagerTest, pick_local_anchor_tablet_id_returns_first_when_all_local) {
    // Without any sync-point override, is_tablet_in_worker returns true by default in
    // unit tests (the StarOS worker is null), so the first candidate is picked immediately.
    std::vector<int64_t> candidates{300, 301, 302};
    EXPECT_EQ(300, _tablet_manager->pick_local_anchor_tablet_id(candidates));
}

// A tablet whose shard info its owner handed over resolves without a starmgr RPC too, so it is the
// anchor when no candidate is local. A local candidate still wins.
TEST_F(LakeTabletManagerTest, pick_local_anchor_tablet_id_prefers_borrowed_over_remote) {
    std::shared_ptr<StarOSWorker> origin_worker = get_staros_worker();
    auto worker = std::make_shared<StarOSWorker>();
    set_staros_worker_for_test(worker);
    DeferOp op([origin_worker] { set_staros_worker_for_test(origin_worker); });

    StarOSWorker owner;
    staros::starlet::ShardInfo borrowed;
    borrowed.id = 401;
    borrowed.hash_code = 0;
    ASSERT_TRUE(owner.add_shard(borrowed).ok());
    auto exported = owner.export_shard_info(401);
    ASSERT_TRUE(exported.ok()) << exported.status();
    _tablet_manager->borrow_shard_info(*exported);
    // The tablet manager only hands out shard infos of tablets this node owns.
    EXPECT_TRUE(_tablet_manager->export_shard_info(401).empty());

    std::vector<int64_t> candidates{400, 401, 402};
    EXPECT_EQ(401, _tablet_manager->pick_local_anchor_tablet_id(candidates));

    staros::starlet::ShardInfo local;
    local.id = 402;
    local.hash_code = 0;
    ASSERT_TRUE(worker->add_shard(local).ok());
    EXPECT_EQ(402, _tablet_manager->pick_local_anchor_tablet_id(candidates));
    EXPECT_FALSE(_tablet_manager->export_shard_info(402).empty());
}

#endif // USE_STAROS

namespace {

TabletMetadataPB build_bundle_member_metadata(int64_t tablet_id, int64_t version, const TabletSchemaPB& schema) {
    TabletMetadataPB metadata;
    metadata.set_id(tablet_id);
    metadata.set_version(version);
    metadata.mutable_schema()->CopyFrom(schema);
    (*metadata.mutable_historical_schemas())[schema.id()].CopyFrom(schema);
    return metadata;
}

} // namespace

// A vacuum or drop-tablet aggregator reads the metadata of every tablet in a partition but holds few of
// them. get_tablet_metadata_via_anchor() must reach both the bundle and the per-tablet object through the
// anchor alone, so that no non-anchor tablet location is resolved, while keying the metacache by the
// requested tablet.
TEST_F(LakeTabletManagerTest, get_tablet_metadata_via_anchor_resolves_only_the_anchor) {
    const int64_t anchor_id = next_id();
    const int64_t remote_id = next_id();
    TabletSchemaPB schema;
    schema.set_id(next_id());
    schema.set_num_short_key_columns(1);
    schema.set_keys_type(DUP_KEYS);
    auto* c0 = schema.add_column();
    c0->set_unique_id(0);
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    // Version 2 lives in the partition's bundle; version 3 of the remote tablet is a per-tablet object.
    std::map<int64_t, TabletMetadataPB> bundle;
    bundle.emplace(anchor_id, build_bundle_member_metadata(anchor_id, 2, schema));
    bundle.emplace(remote_id, build_bundle_member_metadata(remote_id, 2, schema));
    ASSERT_OK(_tablet_manager->put_bundle_tablet_metadata(bundle));
    ASSERT_OK(_tablet_manager->put_tablet_metadata(build_bundle_member_metadata(remote_id, 3, schema)));

    auto location_provider = std::make_shared<lake::AnchorOnlyLocationProvider>(
            _test_dir, lake::join_path(_test_dir, "unreachable"), anchor_id);
    auto old_location_provider = _tablet_manager->TEST_set_location_provider(location_provider);
    DeferOp restore([&]() { _tablet_manager->TEST_set_location_provider(std::move(old_location_provider)); });
    _tablet_manager->metacache()->prune();

    // The plain overload resolves the remote tablet through its own location and cannot find it.
    EXPECT_FALSE(_tablet_manager->get_tablet_metadata(remote_id, 2, false).ok());
    _tablet_manager->metacache()->prune();
    auto plain_resolved = location_provider->resolved_outside_partition().size();
    EXPECT_GT(plain_resolved, 0);

    // A bundled version: the first read discovers the bundle, the second takes the cached marker path.
    for (int i = 0; i < 2; i++) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_manager->get_tablet_metadata_via_anchor(
                                               remote_id, 2, anchor_id,
                                               lake::CacheOptions{.fill_meta_cache = false, .fill_data_cache = false}));
        EXPECT_EQ(remote_id, metadata->id());
        EXPECT_EQ(2, metadata->version());
        EXPECT_EQ(schema.id(), metadata->schema().id());
    }

    // A per-tablet version, cached under the requested tablet's own metadata path.
    ASSIGN_OR_ABORT(auto metadata, _tablet_manager->get_tablet_metadata_via_anchor(
                                           remote_id, 3, anchor_id,
                                           lake::CacheOptions{.fill_meta_cache = true, .fill_data_cache = false}));
    EXPECT_EQ(remote_id, metadata->id());
    EXPECT_EQ(3, metadata->version());
    EXPECT_NE(nullptr,
              _tablet_manager->metacache()->lookup_tablet_metadata(starrocks::lake::MetacacheKey::tablet_metadata(
                      _tablet_manager->tablet_metadata_location(remote_id, 3))));

    // A missing version still reports NotFound, so vacuum can tell the chain bottom from an error.
    EXPECT_TRUE(_tablet_manager
                        ->get_tablet_metadata_via_anchor(
                                remote_id, 4, anchor_id,
                                lake::CacheOptions{.fill_meta_cache = false, .fill_data_cache = false})
                        .status()
                        .is_not_found());

    EXPECT_EQ(plain_resolved, location_provider->resolved_outside_partition().size());
}

} // namespace starrocks
