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

#include "connector/hive/paimon/paimon_file_system.h"

#include <gtest/gtest.h>
#include <paimon/memory/memory_pool.h>
#include <paimon/table/source/data_split.h>
#include <paimon/table/source/split.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "base/url_coding.h"
#include "cache/datacache.h"
#include "cache/disk_cache/test_cache_utils.h"
#include "formats/scan_context.h"
#include "fs/fs.h"
#include "fs/fs_memory.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"

namespace starrocks {

namespace {
struct MemoryOwnershipObservations {
    MemTracker* opened = nullptr;
    MemTracker* read = nullptr;
    MemTracker* sized = nullptr;
    MemTracker* destroyed = nullptr;
};

class OwnershipRecordingStream final : public io::SeekableInputStream {
public:
    explicit OwnershipRecordingStream(MemoryOwnershipObservations* observations) : _observations(observations) {}
    ~OwnershipRecordingStream() override { _observations->destroyed = CurrentThread::mem_tracker(); }

    StatusOr<int64_t> read(void* data, int64_t size) override {
        _observations->read = CurrentThread::mem_tracker();
        if (size > 16) {
            return Status::IOError("injected SDK worker read failure with a retained error message");
        }
        // Model a read buffer that is allocated by one SDK thread and freed by another.
        _buffer.resize(4096);
        std::memset(data, 'x', size);
        _position += size;
        return size;
    }
    Status seek(int64_t position) override {
        _position = position;
        return Status::OK();
    }
    StatusOr<int64_t> position() override { return _position; }
    StatusOr<int64_t> get_size() override {
        _observations->sized = CurrentThread::mem_tracker();
        return 16;
    }

private:
    MemoryOwnershipObservations* _observations;
    int64_t _position = 0;
    std::vector<char> _buffer;
};

class OwnershipRecordingFileSystem final : public MemoryFileSystem {
public:
    explicit OwnershipRecordingFileSystem(MemoryOwnershipObservations* observations) : _observations(observations) {}
    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions&,
                                                                       const std::string& path) override {
        _observations->opened = CurrentThread::mem_tracker();
        if (path == "/missing") {
            return Status::NotFound("injected SDK worker open failure with a retained error message");
        }
        return std::make_unique<RandomAccessFile>(std::make_shared<OwnershipRecordingStream>(_observations), path);
    }

private:
    MemoryOwnershipObservations* _observations;
};

std::shared_ptr<PaimonFileSystem> tracked_file_system(FileSystem* file_system, const std::shared_ptr<MemTracker>& owner,
                                                      const DataCacheOptions& options = {},
                                                      const PaimonFileSystem::QueryStateCheck& check = {}) {
    return std::allocate_shared<PaimonFileSystem>(PaimonQueryAllocator<PaimonFileSystem>(owner), file_system, options,
                                                  check, owner);
}
} // namespace

class PaimonFileSystemTest : public ::testing::Test {
protected:
    void SetUp() override {
#ifdef WITH_STARCACHE
        _block_cache = TestCacheUtils::create_cache(TestCacheUtils::create_simple_options(256 * KB, 4 * MB));
        DataCache::GetInstance()->set_block_cache(_block_cache);
#endif

        _local_fs = FileSystem::Default();
        (void)_local_fs->delete_dir_recursive(_root);
        ASSERT_OK(_local_fs->create_dir_recursive(_child_dir));

        ASSIGN_OR_ABORT(auto file, _local_fs->new_writable_file(_data_path));
        ASSERT_OK(file->append(_content));
        ASSERT_OK(file->close());
    }

    void TearDown() override {
        (void)_local_fs->delete_dir_recursive(_root);
        DataCache::GetInstance()->set_block_cache(nullptr);
        _block_cache.reset();
    }

    const std::string _root = "./ut_dir/paimon_file_system_test";
    const std::string _child_dir = _root + "/child";
    const std::string _data_path = _root + "/data.bin";
    const std::string _content = "abcdefghij";
    FileSystem* _local_fs = nullptr;
    std::shared_ptr<BlockCache> _block_cache;
};

TEST_F(PaimonFileSystemTest, OpenReadSeekAndReadAsync) {
    MemoryFileSystem memory_fs;
    ASSERT_OK(memory_fs.append_file("/data.bin", _content));

    PaimonFileSystem file_system(&memory_fs, DataCacheOptions{});

    auto open_result = file_system.Open("/data.bin");
    ASSERT_TRUE(open_result.ok()) << open_result.status().ToString();
    auto input = std::move(open_result).value();

    auto uri_result = input->GetUri();
    ASSERT_TRUE(uri_result.ok()) << uri_result.status().ToString();
    EXPECT_EQ("/data.bin", uri_result.value());

    auto length_result = input->Length();
    ASSERT_TRUE(length_result.ok()) << length_result.status().ToString();
    EXPECT_EQ(_content.size(), length_result.value());

    std::string sequential_buffer(4, '\0');
    auto read_result = input->Read(sequential_buffer.data(), sequential_buffer.size());
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    EXPECT_EQ(4, read_result.value());
    EXPECT_EQ("abcd", sequential_buffer);

    auto position_result = input->GetPos();
    ASSERT_TRUE(position_result.ok()) << position_result.status().ToString();
    EXPECT_EQ(4, position_result.value());

    std::string positional_buffer(3, '\0');
    read_result = input->Read(positional_buffer.data(), positional_buffer.size(), 5);
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    EXPECT_EQ(3, read_result.value());
    EXPECT_EQ("fgh", positional_buffer);

    EXPECT_TRUE(input->Seek(2, paimon::FS_SEEK_SET).ok());
    EXPECT_TRUE(input->Seek(2, paimon::FS_SEEK_CUR).ok());
    position_result = input->GetPos();
    ASSERT_TRUE(position_result.ok()) << position_result.status().ToString();
    EXPECT_EQ(4, position_result.value());

    EXPECT_TRUE(input->Seek(-2, paimon::FS_SEEK_END).ok());
    position_result = input->GetPos();
    ASSERT_TRUE(position_result.ok()) << position_result.status().ToString();
    EXPECT_EQ(8, position_result.value());
    EXPECT_TRUE(input->Seek(-11, paimon::FS_SEEK_END).IsInvalid());

    EXPECT_TRUE(input->Read(nullptr, -1).status().IsInvalid());
    EXPECT_TRUE(input->Read(nullptr, 1, -1).status().IsInvalid());

    std::string async_buffer(4, '\0');
    bool callback_invoked = false;
    paimon::Status async_status;
    input->ReadAsync(async_buffer.data(), async_buffer.size(), 1, [&](paimon::Status status) {
        callback_invoked = true;
        async_status = std::move(status);
    });
    EXPECT_TRUE(callback_invoked);
    EXPECT_TRUE(async_status.ok()) << async_status.ToString();
    EXPECT_EQ("bcde", async_buffer);

    std::string short_buffer(3, '\0');
    callback_invoked = false;
    input->ReadAsync(short_buffer.data(), short_buffer.size(), 9, [&](paimon::Status status) {
        callback_invoked = true;
        async_status = std::move(status);
    });
    EXPECT_TRUE(callback_invoked);
    EXPECT_TRUE(async_status.IsIOError()) << async_status.ToString();
    EXPECT_EQ('j', short_buffer[0]);

    callback_invoked = false;
    input->ReadAsync(nullptr, -1, 0, [&](paimon::Status status) {
        callback_invoked = true;
        async_status = std::move(status);
    });
    EXPECT_TRUE(callback_invoked);
    EXPECT_TRUE(async_status.IsInvalid()) << async_status.ToString();

    const auto io_stats = file_system.get_stats();
    EXPECT_EQ(1, io_stats.sequential_read_count);
    EXPECT_EQ(4, io_stats.sequential_read_bytes);
    EXPECT_EQ(1, io_stats.positional_read_count);
    EXPECT_EQ(3, io_stats.positional_read_bytes);
    EXPECT_EQ(2, io_stats.async_read_count);
    EXPECT_EQ(4, io_stats.async_read_bytes);
    EXPECT_EQ(4, io_stats.app_io_count());
    EXPECT_EQ(11, io_stats.app_io_bytes());
    EXPECT_EQ(4, io_stats.fs_io_count);
    EXPECT_EQ(11, io_stats.fs_io_bytes);
    EXPECT_TRUE(input->Close().ok());

    auto missing_result = file_system.Open("/missing.bin");
    EXPECT_FALSE(missing_result.ok());
    EXPECT_TRUE(missing_result.status().IsIOError()) << missing_result.status().ToString();
}

TEST_F(PaimonFileSystemTest, ReadsThroughDataCache) {
#ifndef WITH_STARCACHE
    GTEST_SKIP() << "DataCache test requires StarCache";
#endif
    MemoryFileSystem memory_fs;
    ASSERT_OK(memory_fs.append_file("/cached.bin", _content));

    DataCacheOptions cache_options{.enable_datacache = true, .enable_populate_datacache = true};
    PaimonFileSystem file_system(&memory_fs, cache_options);

    auto open_result = file_system.Open("/cached.bin");
    ASSERT_TRUE(open_result.ok()) << open_result.status().ToString();
    auto input = std::move(open_result).value();

    std::string sequential_buffer(_content.size(), '\0');
    auto read_result = input->Read(sequential_buffer.data(), sequential_buffer.size());
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    EXPECT_EQ(_content, sequential_buffer);
    std::string same_stream_positional_buffer(4, '\0');
    read_result = input->Read(same_stream_positional_buffer.data(), same_stream_positional_buffer.size(), 0);
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    EXPECT_EQ("abcd", same_stream_positional_buffer);
    auto position_result = input->GetPos();
    ASSERT_TRUE(position_result.ok()) << position_result.status().ToString();
    EXPECT_EQ(_content.size(), position_result.value());
    input.reset();

    open_result = file_system.Open("/cached.bin");
    ASSERT_TRUE(open_result.ok()) << open_result.status().ToString();
    input = std::move(open_result).value();
    std::string positional_buffer(4, '\0');
    read_result = input->Read(positional_buffer.data(), positional_buffer.size(), 0);
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    EXPECT_EQ("abcd", positional_buffer);
    input.reset();

    open_result = file_system.Open("/cached.bin");
    ASSERT_TRUE(open_result.ok()) << open_result.status().ToString();
    input = std::move(open_result).value();
    const auto finalized_cache_reads_before_async = file_system.get_stats().datacache.read_block_cache_count;
    std::string async_buffer(4, '\0');
    bool callback_invoked = false;
    paimon::Status async_status;
    input->ReadAsync(async_buffer.data(), async_buffer.size(), 0, [&](paimon::Status status) {
        callback_invoked = true;
        async_status = std::move(status);
    });
    EXPECT_TRUE(callback_invoked);
    EXPECT_TRUE(async_status.ok()) << async_status.ToString();
    EXPECT_EQ("abcd", async_buffer);
    EXPECT_EQ(finalized_cache_reads_before_async, file_system.get_stats().datacache.read_block_cache_count);
    EXPECT_TRUE(input->Close().ok());
    const auto stats_after_close = file_system.get_stats();
    EXPECT_TRUE(input->Close().ok());
    const auto stats_after_second_close = file_system.get_stats();
    EXPECT_EQ(stats_after_close.datacache.read_block_cache_count,
              stats_after_second_close.datacache.read_block_cache_count);
    EXPECT_EQ(stats_after_close.datacache.read_block_cache_bytes,
              stats_after_second_close.datacache.read_block_cache_bytes);
    input.reset();

    const auto io_stats = file_system.get_stats();
    const auto& cache_stats = io_stats.datacache;
    EXPECT_GT(cache_stats.write_block_cache_count, 0);
    EXPECT_GE(cache_stats.read_block_cache_count, 2);
    EXPECT_EQ(4, io_stats.app_io_count());
    EXPECT_EQ(22, io_stats.app_io_bytes());
    EXPECT_GT(io_stats.fs_io_count, 0);
    EXPECT_GT(io_stats.fs_io_bytes, 0);
}

TEST_F(PaimonFileSystemTest, GetStatusListAndExists) {
    PaimonFileSystem file_system(_local_fs, DataCacheOptions{});

    auto exists_result = file_system.Exists(_data_path);
    ASSERT_TRUE(exists_result.ok()) << exists_result.status().ToString();
    EXPECT_TRUE(exists_result.value());

    exists_result = file_system.Exists(_root + "/missing");
    ASSERT_TRUE(exists_result.ok()) << exists_result.status().ToString();
    EXPECT_FALSE(exists_result.value());

    auto file_status_result = file_system.GetFileStatus(_data_path);
    ASSERT_TRUE(file_status_result.ok()) << file_status_result.status().ToString();
    auto file_status = std::move(file_status_result).value();
    EXPECT_EQ(_data_path, file_status.GetPath());
    EXPECT_FALSE(file_status.IsDir());
    EXPECT_EQ(_content.size(), file_status.GetLen());
    ASSIGN_OR_ABORT(auto starrocks_modification_time, _local_fs->get_file_modified_time(_data_path));
    // StarRocks reports seconds, paimon::FileStatus carries milliseconds.
    EXPECT_EQ(starrocks_modification_time * 1000, file_status.GetModificationTime());

    // Open(const FileStatus&) default overload must remain visible and work via using declaration.
    auto status_opened = file_system.Open(file_status);
    ASSERT_TRUE(status_opened.ok()) << status_opened.status().ToString();
    std::string status_read_buf(_content.size(), '\0');
    ASSERT_TRUE(status_opened.value()->Read(status_read_buf.data(), status_read_buf.size()).ok());
    EXPECT_EQ(_content, status_read_buf);
    ASSERT_TRUE(status_opened.value()->Close().ok());

    auto directory_status_result = file_system.GetFileStatus(_child_dir);
    ASSERT_TRUE(directory_status_result.ok()) << directory_status_result.status().ToString();
    auto directory_status = std::move(directory_status_result).value();
    EXPECT_EQ(_child_dir, directory_status.GetPath());
    EXPECT_TRUE(directory_status.IsDir());

    auto missing_status_result = file_system.GetFileStatus(_root + "/missing");
    EXPECT_FALSE(missing_status_result.ok());
    EXPECT_TRUE(missing_status_result.status().IsNotExist()) << missing_status_result.status().ToString();

    std::vector<paimon::BasicFileStatus> basic_statuses;
    auto list_status = file_system.ListDir(_root, &basic_statuses);
    ASSERT_TRUE(list_status.ok()) << list_status.ToString();
    std::sort(basic_statuses.begin(), basic_statuses.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.GetPath() < rhs.GetPath(); });
    ASSERT_EQ(2, basic_statuses.size());
    EXPECT_EQ(_child_dir, basic_statuses[0].GetPath());
    EXPECT_TRUE(basic_statuses[0].IsDir());
    EXPECT_EQ(_data_path, basic_statuses[1].GetPath());
    EXPECT_FALSE(basic_statuses[1].IsDir());

    std::vector<paimon::FileStatus> detailed_statuses;
    list_status = file_system.ListFileStatus(_root, &detailed_statuses);
    ASSERT_TRUE(list_status.ok()) << list_status.ToString();
    std::sort(detailed_statuses.begin(), detailed_statuses.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.GetPath() < rhs.GetPath(); });
    ASSERT_EQ(2, detailed_statuses.size());
    EXPECT_EQ(_child_dir, detailed_statuses[0].GetPath());
    EXPECT_TRUE(detailed_statuses[0].IsDir());
    EXPECT_EQ(_data_path, detailed_statuses[1].GetPath());
    EXPECT_FALSE(detailed_statuses[1].IsDir());
    EXPECT_EQ(_content.size(), detailed_statuses[1].GetLen());

    detailed_statuses.clear();
    list_status = file_system.ListFileStatus(_data_path, &detailed_statuses);
    ASSERT_TRUE(list_status.ok()) << list_status.ToString();
    ASSERT_EQ(1, detailed_statuses.size());
    EXPECT_EQ(_data_path, detailed_statuses[0].GetPath());
    EXPECT_EQ(_content.size(), detailed_statuses[0].GetLen());

    // 0.4.0 contract: missing directories return OK with empty results for SchemaManager/SnapshotManager.
    basic_statuses.clear();
    list_status = file_system.ListDir(_root + "/missing", &basic_statuses);
    EXPECT_TRUE(list_status.ok()) << list_status.ToString();
    EXPECT_TRUE(basic_statuses.empty());

    detailed_statuses.clear();
    list_status = file_system.ListFileStatus(_root + "/missing", &detailed_statuses);
    EXPECT_TRUE(list_status.ok()) << list_status.ToString();
    EXPECT_TRUE(detailed_statuses.empty());

    EXPECT_TRUE(file_system.ListDir(_root, nullptr).IsInvalid());
    EXPECT_TRUE(file_system.ListFileStatus(_root, nullptr).IsInvalid());
}

TEST_F(PaimonFileSystemTest, RejectsWrites) {
    PaimonFileSystem file_system(_local_fs, DataCacheOptions{});
    auto create_result = file_system.Create(_root + "/new-file", false);
    ASSERT_FALSE(create_result.ok());
    EXPECT_TRUE(create_result.status().IsNotImplemented());
    EXPECT_TRUE(file_system.Mkdirs(_root + "/new-directory").IsNotImplemented());
    EXPECT_TRUE(file_system.Rename(_data_path, _root + "/renamed-file").IsNotImplemented());
    EXPECT_TRUE(file_system.Delete(_data_path, false).IsNotImplemented());
}

TEST(PaimonFileSystemStatsTest, ConcurrentUpdates) {
    PaimonFileSystemStats stats;
    constexpr int kThreadCount = 8;
    constexpr int kUpdatesPerThread = 1000;
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);
    for (int i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&]() {
            for (int j = 0; j < kUpdatesPerThread; ++j) {
                stats.record_app_read(PaimonFileSystemStats::ReadType::ASYNC, 4096, 10);
                stats.record_fs_read(4096, 5);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    const auto snapshot = stats.snapshot();
    constexpr int64_t kUpdates = kThreadCount * kUpdatesPerThread;
    EXPECT_EQ(kUpdates, snapshot.async_read_count);
    EXPECT_EQ(kUpdates * 4096, snapshot.async_read_bytes);
    EXPECT_EQ(kUpdates * 10, snapshot.async_read_ns);
    EXPECT_EQ(kUpdates, snapshot.app_io_count());
    EXPECT_EQ(kUpdates * 4096, snapshot.app_io_bytes());
    EXPECT_EQ(kUpdates * 10, snapshot.app_io_ns());
    EXPECT_EQ(kUpdates, snapshot.fs_io_count);
    EXPECT_EQ(kUpdates * 4096, snapshot.fs_io_bytes);
    EXPECT_EQ(kUpdates * 5, snapshot.fs_io_ns);
}

TEST(PaimonFileSystemStatsTest, AccumulatesFinalizedStreamStats) {
    PaimonFileSystemStats stats;
    CacheInputStream::Stats cache_stats;
    cache_stats.read_block_cache_count = 2;
    cache_stats.read_block_cache_bytes = 20;
    cache_stats.read_peer_cache_count = 3;
    cache_stats.read_peer_cache_bytes = 30;
    cache_stats.write_block_cache_count = 3;
    cache_stats.write_block_cache_bytes = 30;
    PaimonFileSystemStats::SharedBufferedStats shared_stats{
            .shared_io_count = 4,
            .shared_io_bytes = 40,
            .direct_io_count = 5,
            .direct_io_bytes = 50,
    };

    stats.record_stream_stats(cache_stats, shared_stats);
    stats.record_stream_stats(cache_stats, shared_stats);
    const auto snapshot = stats.snapshot();
    EXPECT_EQ(4, snapshot.datacache.read_block_cache_count);
    EXPECT_EQ(40, snapshot.datacache.read_block_cache_bytes);
    EXPECT_EQ(6, snapshot.datacache.read_peer_cache_count);
    EXPECT_EQ(60, snapshot.datacache.read_peer_cache_bytes);
    EXPECT_EQ(6, snapshot.datacache.write_block_cache_count);
    EXPECT_EQ(60, snapshot.datacache.write_block_cache_bytes);
    EXPECT_EQ(8, snapshot.shared_buffered.shared_io_count);
    EXPECT_EQ(80, snapshot.shared_buffered.shared_io_bytes);
    EXPECT_EQ(10, snapshot.shared_buffered.direct_io_count);
    EXPECT_EQ(100, snapshot.shared_buffered.direct_io_bytes);
}

void expect_v9_split_round_trip(const std::shared_ptr<paimon::Split>& split,
                                const std::shared_ptr<paimon::MemoryPool>& memory_pool, int32_t expected_bucket,
                                int64_t expected_file_size) {
    // paimon-cpp 0.4.0 decodes Java 2.0.0 v8 DataSplits and serializes them at v9.
    // Verify canonical v9 serialization round-trips cleanly without changing any split fields.
    auto serialize_result = paimon::Split::Serialize(split, memory_pool);
    ASSERT_TRUE(serialize_result.ok()) << serialize_result.status().ToString();

    auto round_trip_result =
            paimon::Split::Deserialize(serialize_result.value().data(), serialize_result.value().size(), memory_pool);
    ASSERT_TRUE(round_trip_result.ok()) << round_trip_result.status().ToString();
    auto round_trip_data_split = std::dynamic_pointer_cast<paimon::DataSplit>(round_trip_result.value());
    ASSERT_NE(nullptr, round_trip_data_split);
    EXPECT_EQ(expected_bucket, round_trip_data_split->Bucket());
    const auto round_trip_files = round_trip_data_split->GetFileList();
    ASSERT_EQ(1, round_trip_files.size());
    EXPECT_EQ(expected_file_size, round_trip_files[0].file_size);

    auto reserialize_result = paimon::Split::Serialize(round_trip_result.value(), memory_pool);
    ASSERT_TRUE(reserialize_result.ok()) << reserialize_result.status().ToString();
    EXPECT_EQ(serialize_result.value(), reserialize_result.value());
}

TEST(PaimonSplitCompatibilityTest, DeserializeJavaVersion8DataSplit) {
    // Generated by paimon-java and kept in paimon-cpp's version-8 DataSplit
    // compatibility corpus. This guards the FE DataSplit.serialize() -> BE
    // Split::Deserialize() wire contract independently of either serializer.
    const std::string encoded_split =
            "3sPSMCwZ7GYAAAAIAAAAAAAAAAQAAAAUAAAAAQAAAAAAAAAACgAAAAAAAAAAAAABAF5kYXRhL29yYy9wa19kdl9pbmRleF9pbl9k"
            "YXRhX3dpdGhfZXh0ZXJuYWwuZGIvcGtfZHZfaW5kZXhfaW5fZGF0YV93aXRoX2V4dGVybmFsL2YxPTEwL2J1Y2tldC0xAQAAAAIA"
            "AAAAAAAAAAEAAAKYAABADQAAAAAvAAAAqAAAAMEDAAAAAAAABQAAAAAAAAAcAAAA2AAAABwAAAD4AAAAeAAAABgBAACoAAAAkAEA"
            "AAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAUAAAAAAAAACAAAADgCAABfVnwqmQEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            "AAAAAAAAUQAAAEACAAAAAAAAAAAAAAAAAAAAAAAAZGF0YS03MmI2MmE1Zi1kNjk4LTRkYjUtYjUxYS0wNGMwZGMwMjc3MDItMC5v"
            "cmMAAAAAAgAAAAAAAAAAQWxleAAAAIQAAAAAAAAAAAAAAAAAAAACAAAAAAAAAABUb255AAAAhAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            "HAAAACAAAAAcAAAAQAAAABgAAABgAAAAAAAAAgAAAAAAAAAAQWxleAAAAIQAAAAAAAAAAAAAAAAAAAACAAAAAAAAAABUb255AAAA"
            "hAAAAAAAAAAAAAAAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAALAAAACAAAAAsAAAAUAAAACgAAACAAAAAAAAABAAA"
            "AAAAAAAAQWxleAAAAIQKAAAAAAAAAAAAAAAAAAAAMzMzMzMzKEAAAAAAAAAABAAAAAAAAAAAVG9ueQAAAIQKAAAAAAAAAAAAAAAA"
            "AAAAmpmZmZkZMUAAAAAABAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAARklMRTovdG1wL2V4"
            "dGVybmFsL2YxPTEwL2J1Y2tldC0xL2RhdGEtNzJiNjJhNWYtZDY5OC00ZGI1LWI1MWEtMDRjMGRjMDI3NzAyLTAub3JjAAAAAAAA"
            "AAEAAAABAQBORklMRTovdG1wL2V4dGVybmFsL2YxPTEwL2J1Y2tldC0xL2luZGV4LTQxOWU3YzZiLTljYWQtNDllOC05Y2QyLTYx"
            "ODc0NzFkZjk1NC0xAAAAAAAAAAEAAAAAAAAAFgAAAAAAAAABAAE=";

    std::string serialized_split;
    ASSERT_TRUE(base64_decode(encoded_split, &serialized_split));
    auto memory_pool = paimon::GetDefaultPool();
    auto split_result = paimon::Split::Deserialize(serialized_split.data(), serialized_split.size(), memory_pool);
    ASSERT_TRUE(split_result.ok()) << split_result.status().ToString();

    auto data_split = std::dynamic_pointer_cast<paimon::DataSplit>(split_result.value());
    ASSERT_NE(nullptr, data_split);
    EXPECT_EQ(1, data_split->Bucket());
    const auto files = data_split->GetFileList();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(961, files[0].file_size);

    expect_v9_split_round_trip(split_result.value(), memory_pool, 1, 961);
}

TEST(PaimonSplitCompatibilityTest, DeserializePaimonJava200DataSplit) {
    // Generated by writing a bucketed primary-key table with paimon-java 2.0.0,
    // then serializing its planned DataSplit with DataSplit.serialize().
    const std::string encoded_split =
            "3sPSMCwZ7GYAAAAIAAAAAAAAAAEAAAAMAAAAAAAAAAAAAAAAAAAAAABUZmlsZTovdG1wL3BhaW1vbi0yLXNwbGl0LTE0MzA2ODQx"
            "MjQ4MDI4MjkxOTgzL2NvbXBhdGliaWxpdHkuZGIvbmF0aXZlX3NwbGl0L2J1Y2tldC0wAQAAAAEAAAAAAAAAAAEAAAIQAABADwAA"
            "AAAzAAAAqAAAALsEAAAAAAAAAgAAAAAAAAAUAAAA4AAAABQAAAD4AAAAYAAAABABAACYAAAAcAEAAAAAAAAAAAAAAQAAAAAAAAAA"
            "AAAAAAAAAAAAAAAAAAAACAAAAAgCAAAkA6HGoAEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            "AAAAAAAAAAAAAAAAZGF0YS05NjkzMjllYy1lZDFhLTRlODAtYmE2Ni0yMGZlZDQwZDZkZDQtMC5wYXJxdWV0AAAAAAAAAAABAAAA"
            "AAAAAAABAAAAAAAAAAAAAAAAAAABAAAAAAAAAAACAAAAAAAAAAAAAAAAAAAAAAAAABQAAAAgAAAAFAAAADgAAAAQAAAAUAAAAAAA"
            "AAEAAAAAAAAAAAEAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAIAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAACwAAAAg"
            "AAAALAAAAFAAAAAYAAAAgAAAAAAAAAIAAAAAAAAAAAEAAAAAAAAAEAAAABgAAABwYWltb24tY3BwLTAuMy4wAAAAAAAAAAIAAAAA"
            "AAAAAAIAAAAAAAAAEAAAABgAAABwYWltb24tamF2YS0yLjAvAAAAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB";

    std::string serialized_split;
    ASSERT_TRUE(base64_decode(encoded_split, &serialized_split));
    auto memory_pool = paimon::GetDefaultPool();
    auto split_result = paimon::Split::Deserialize(serialized_split.data(), serialized_split.size(), memory_pool);
    ASSERT_TRUE(split_result.ok()) << split_result.status().ToString();

    auto data_split = std::dynamic_pointer_cast<paimon::DataSplit>(split_result.value());
    ASSERT_NE(nullptr, data_split);
    EXPECT_EQ(0, data_split->Bucket());
    const auto files = data_split->GetFileList();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(1211, files[0].file_size);

    expect_v9_split_round_trip(split_result.value(), memory_pool, 0, 1211);
}

TEST_F(PaimonFileSystemTest, CancellationStopsReadsAndMetadataOperations) {
    MemoryFileSystem memory_fs;
    ASSERT_OK(memory_fs.append_file("/cancelled.bin", _content));
    std::atomic<bool> cancelled{false};
    auto check = [&] {
        return cancelled.load() ? paimon::Status::Cancelled("test query cancelled") : paimon::Status::OK();
    };
    for (bool use_cache : {false, true}) {
#ifndef WITH_STARCACHE
        if (use_cache) {
            continue;
        }
#endif
        cancelled.store(false);
        PaimonFileSystem file_system(
                &memory_fs, DataCacheOptions{.enable_datacache = use_cache, .enable_populate_datacache = use_cache},
                check);
        auto opened = file_system.Open("/cancelled.bin");
        ASSERT_TRUE(opened.ok()) << opened.status().ToString();
        auto input = std::move(opened).value();
        std::string buffer(_content.size(), '\0');
        ASSERT_TRUE(input->Read(buffer.data(), buffer.size(), 0).ok());
        const auto before = file_system.get_stats();
        cancelled.store(true);
        EXPECT_TRUE(input->Read(buffer.data(), buffer.size()).status().IsCancelled());
        EXPECT_TRUE(input->Read(buffer.data(), buffer.size(), 0).status().IsCancelled());
        int callbacks = 0;
        input->ReadAsync(buffer.data(), buffer.size(), 0, [&](paimon::Status status) {
            ++callbacks;
            EXPECT_TRUE(status.IsCancelled());
        });
        EXPECT_EQ(1, callbacks);
        EXPECT_TRUE(input->Length().status().IsCancelled());
        EXPECT_TRUE(file_system.Open("/cancelled.bin").status().IsCancelled());
        EXPECT_TRUE(file_system.Exists("/cancelled.bin").status().IsCancelled());
        EXPECT_TRUE(file_system.GetFileStatus("/cancelled.bin").status().IsCancelled());
        std::vector<paimon::BasicFileStatus> basic;
        std::vector<paimon::FileStatus> detailed;
        EXPECT_TRUE(file_system.ListDir("/", &basic).IsCancelled());
        EXPECT_TRUE(file_system.ListFileStatus("/", &detailed).IsCancelled());
        EXPECT_EQ(before.app_io_count(), file_system.get_stats().app_io_count());
        EXPECT_EQ(before.fs_io_count, file_system.get_stats().fs_io_count);
        // Cleanup must remain possible after cancellation, including cached stream statistics.
        EXPECT_TRUE(input->Close().ok());
        EXPECT_TRUE(input->Close().ok());
    }
}

TEST_F(PaimonFileSystemTest, CancellationAfterReadKeepsIoStatistics) {
    MemoryFileSystem memory_fs;
    ASSERT_OK(memory_fs.append_file("/data.bin", _content));
    int checks = 0;
    PaimonFileSystem file_system(&memory_fs, DataCacheOptions{}, [&] {
        return ++checks == 4 ? paimon::Status::Cancelled("cancelled after I/O") : paimon::Status::OK();
    });
    auto opened = file_system.Open("/data.bin");
    ASSERT_TRUE(opened.ok());
    auto input = std::move(opened).value();
    std::string buffer(_content.size(), '\0');
    // Two open checks, then pre-read and post-read; completed I/O is still accounted once.
    EXPECT_TRUE(input->Read(buffer.data(), buffer.size(), 0).status().IsCancelled());
    const auto stats = file_system.get_stats();
    EXPECT_EQ(1, stats.app_io_count());
    EXPECT_EQ(_content.size(), stats.app_io_bytes());
    EXPECT_EQ(1, stats.fs_io_count);
    EXPECT_EQ(_content.size(), stats.fs_io_bytes);
}

TEST_F(PaimonFileSystemTest, MemoryOwnershipAcrossSdkWorkers) {
    for (bool use_cache : {false, true}) {
#ifndef WITH_STARCACHE
        if (use_cache) {
            continue;
        }
#endif
        SCOPED_TRACE(use_cache);
        auto owner = std::make_shared<MemTracker>();
        auto caller = std::make_shared<MemTracker>();
        MemoryOwnershipObservations observations;
        OwnershipRecordingFileSystem source(&observations);
        auto file_system = tracked_file_system(
                &source, owner, DataCacheOptions{.enable_datacache = use_cache, .enable_populate_datacache = false});
        std::unique_ptr<paimon::InputStream> input;
        std::thread opener([&] {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(caller.get());
            auto opened = file_system->Open("/ownership-read");
            ASSERT_TRUE(opened.ok()) << opened.status().ToString();
            input = std::move(opened).value();
            EXPECT_EQ(owner.get(), observations.opened);
            EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
        });
        opener.join();
        ASSERT_NE(nullptr, input);
        std::thread reader([&] {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(caller.get());
            char buffer[4];
            EXPECT_TRUE(input->Read(buffer, sizeof(buffer)).ok());
            EXPECT_EQ(owner.get(), observations.read);
            EXPECT_TRUE(input->Length().ok());
            EXPECT_EQ(owner.get(), observations.sized);
            EXPECT_TRUE(input->Seek(0, paimon::FS_SEEK_SET).ok());
            int callbacks = 0;
            input->ReadAsync(buffer, sizeof(buffer), 0, [&](paimon::Status status) {
                ++callbacks;
                EXPECT_TRUE(status.ok());
                EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
                // Reentry must not inherit the previous read's tracker.
                EXPECT_TRUE(input->Read(buffer, sizeof(buffer), 0).ok());
                EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
                EXPECT_TRUE(input->Close().ok());
                EXPECT_EQ(owner.get(), observations.destroyed);
            });
            EXPECT_EQ(1, callbacks);
            EXPECT_EQ('x', buffer[0]);
            EXPECT_TRUE(input->Close().ok());
            input.reset();
            EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
        });
        reader.join();
        const auto stats = file_system->get_stats();
        EXPECT_EQ(1, stats.sequential_read_count);
        EXPECT_EQ(1, stats.positional_read_count);
        EXPECT_EQ(1, stats.async_read_count);
        EXPECT_EQ(12, stats.app_io_bytes());
    }
}

TEST_F(PaimonFileSystemTest, MemoryOwnershipErrorsAndCancellationRestoreCaller) {
    auto owner = std::make_shared<MemTracker>();
    auto caller = std::make_shared<MemTracker>();
    MemoryOwnershipObservations observations;
    OwnershipRecordingFileSystem source(&observations);
    bool cancelled = false;
    auto file_system = tracked_file_system(&source, owner, {}, [&] {
        EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
        return cancelled ? paimon::Status::Cancelled("injected query cancellation with a retained error message")
                         : paimon::Status::OK();
    });
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(caller.get());
    EXPECT_TRUE(file_system->Open("/missing").status().IsIOError());
    auto opened = file_system->Open("/ownership-errors");
    ASSERT_TRUE(opened.ok());
    auto input = std::move(opened).value();
    char buffer[32];
    EXPECT_TRUE(input->Read(buffer, sizeof(buffer)).status().IsIOError());
    EXPECT_EQ(owner.get(), observations.read);
    int callbacks = 0;
    for (int64_t size : {-1, 32}) {
        input->ReadAsync(buffer, size, 0, [&](paimon::Status status) {
            ++callbacks;
            EXPECT_FALSE(status.ok());
            EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
        });
    }
    cancelled = true;
    input->ReadAsync(buffer, 4, 0, [&](paimon::Status status) {
        ++callbacks;
        EXPECT_TRUE(status.IsCancelled());
        EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
    });
    EXPECT_EQ(3, callbacks);
    EXPECT_TRUE(input->Close().ok());
    EXPECT_EQ(owner.get(), observations.destroyed);
    EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
}

TEST_F(PaimonFileSystemTest, LastStreamReleaseRetainsOwnerAfterFileSystemCloses) {
    auto owner = std::make_shared<MemTracker>();
    auto caller = std::make_shared<MemTracker>();
    std::weak_ptr<MemTracker> weak_owner = owner;
    auto* owner_address = owner.get();
    MemoryOwnershipObservations observations;
    OwnershipRecordingFileSystem source(&observations);
    auto file_system = tracked_file_system(&source, owner);
    auto opened = file_system->Open("/ownership-release");
    ASSERT_TRUE(opened.ok());
    auto input = std::move(opened).value();
    char buffer[4];
    ASSERT_TRUE(input->Read(buffer, sizeof(buffer), 0).ok());
    file_system.reset();
    owner.reset();
    ASSERT_FALSE(weak_owner.expired());
    std::thread closer([&] {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(caller.get());
        input.reset();
        EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
    });
    closer.join();
    EXPECT_EQ(owner_address, observations.destroyed);
    EXPECT_TRUE(weak_owner.expired());
}

TEST_F(PaimonFileSystemTest, WeakFileSystemReferenceRetainsControlBlockOwner) {
    auto owner = std::make_shared<MemTracker>();
    auto caller = std::make_shared<MemTracker>();
    std::weak_ptr<MemTracker> weak_owner = owner;
    auto file_system = tracked_file_system(_local_fs, owner);
    std::weak_ptr<PaimonFileSystem> weak_file_system = file_system;
    file_system.reset();
    owner.reset();
    ASSERT_TRUE(weak_file_system.expired());
    ASSERT_FALSE(weak_owner.expired());
    std::thread closer([&] {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(caller.get());
        weak_file_system.reset();
        EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
    });
    closer.join();
    EXPECT_TRUE(weak_owner.expired());
}

TEST_F(PaimonFileSystemTest, CancelledOpenReleasesStreamUnderOwner) {
    auto owner = std::make_shared<MemTracker>();
    auto caller = std::make_shared<MemTracker>();
    MemoryOwnershipObservations observations;
    OwnershipRecordingFileSystem source(&observations);
    int checks = 0;
    auto file_system = tracked_file_system(&source, owner, {}, [&] {
        EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
        return ++checks == 2 ? paimon::Status::Cancelled("cancelled after opening the stream") : paimon::Status::OK();
    });
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(caller.get());
    EXPECT_TRUE(file_system->Open("/ownership-cancelled-open").status().IsCancelled());
    EXPECT_EQ(owner.get(), observations.opened);
    EXPECT_EQ(owner.get(), observations.destroyed);
    EXPECT_EQ(caller.get(), CurrentThread::mem_tracker());
}

} // namespace starrocks
