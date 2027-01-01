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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "base/testutil/assert.h"
#include "base/uid_util.h"
#include "common/config_storage_fwd.h"
#include "compute_env/spill/dir_manager.h"
#include "compute_env/spill/file_block_manager.h"
#include "compute_env/spill/hybird_block_manager.h"
#include "compute_env/spill/log_block_manager.h"
#include "fmt/format.h"
#include "fs/fs_memory.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/Types_types.h"
#include "io/input_stream.h"

namespace starrocks::vectorized {

std::string generate_spill_path(const TUniqueId& query_id, const std::string& path) {
    return fmt::format("{}/{}/{}", config::storage_root_path, path, print_id(query_id));
}

spill::DirPtr create_spill_dir(const std::string& path, int64_t capacity_limit, const std::shared_ptr<FileSystem>& fs) {
    return std::make_shared<spill::Dir>(path, fs, capacity_limit);
}

std::unique_ptr<spill::DirManager> create_spill_dir_manager(const std::vector<spill::DirPtr>& dirs) {
    auto dir_mgr = std::make_unique<spill::DirManager>(dirs);
    return dir_mgr;
}

class SpillBlockManagerTest : public ::testing::Test {
public:
    void SetUp() override {
        dummy_query_id = generate_uuid();
        local_path = fmt::format("{}/{}", config::storage_root_path, "local_data");
        remote_path = fmt::format("{}/{}", config::storage_root_path, "remote_data");
        fs_handle = std::shared_ptr<FileSystem>(&fs, [](FileSystem*) {});
        ASSERT_OK(fs.create_dir_recursive(local_path));
        ASSERT_OK(fs.create_dir_recursive(remote_path));
        local_dir = create_spill_dir(local_path, 100, fs_handle);
        remote_dir = create_spill_dir(remote_path, INT64_MAX, fs_handle);
        local_dir_mgr = create_spill_dir_manager({local_dir});
        remote_dir_mgr = create_spill_dir_manager({remote_dir});
    }

    void TearDown() override {}

protected:
    MemoryFileSystem fs;
    std::shared_ptr<FileSystem> fs_handle;
    TUniqueId dummy_query_id;
    std::string local_path;
    std::string remote_path;
    spill::DirPtr local_dir;
    spill::DirPtr remote_dir;
    std::unique_ptr<spill::DirManager> local_dir_mgr;
    std::unique_ptr<spill::DirManager> remote_dir_mgr;
};

TEST_F(SpillBlockManagerTest, dir_choose_strategy) {
    using DirInfo = std::pair<std::string, size_t>;
    std::vector<DirInfo> dir_info_list = {{"dir1", 100}, {"dir2", 120}};
    TUniqueId dummy_query_id = generate_uuid();
    std::vector<spill::DirPtr> dir_list;
    for (auto& dir_info : dir_info_list) {
        auto path = generate_spill_path(dummy_query_id, dir_info.first);
        auto dir = create_spill_dir(path, dir_info.second, fs_handle);
        dir_list.emplace_back(std::move(dir));
    }
    auto dir_mgr = create_spill_dir_manager(dir_list);
    {
        spill::AcquireDirOptions opts{.data_size = 10};
        auto res = dir_mgr->acquire_writable_dir(opts);
        ASSERT_TRUE(res.ok());
        std::string expected_dir = generate_spill_path(dummy_query_id, "dir2");
        ASSERT_EQ(expected_dir, res.value()->dir());
        // after allocation
        // dir1 used 0, dir2 used 10
    }
    {
        spill::AcquireDirOptions opts{.data_size = 20};
        auto res = dir_mgr->acquire_writable_dir(opts);
        ASSERT_TRUE(res.ok());
        std::string expected_dir = generate_spill_path(dummy_query_id, "dir2");
        ASSERT_EQ(expected_dir, res.value()->dir());
        // after allocation
        // dir1 used 0, dir2 used 30
    }
    {
        // only dir1 can meet the capacity requirements
        spill::AcquireDirOptions opts{.data_size = 100};
        auto res = dir_mgr->acquire_writable_dir(opts);
        ASSERT_TRUE(res.ok());
        std::string expected_dir = generate_spill_path(dummy_query_id, "dir1");
        ASSERT_EQ(expected_dir, res.value()->dir());
        // after allocation
        // dir1 used 100, dir2 used 30
    }
    {
        // no dirs can meet the capacity requirements
        spill::AcquireDirOptions opts{.data_size = 100};
        auto res = dir_mgr->acquire_writable_dir(opts);
        ASSERT_FALSE(res.ok());
    }
    {
        // only dir2 can meet the capacity requirements
        spill::AcquireDirOptions opts{.data_size = 90};
        auto res = dir_mgr->acquire_writable_dir(opts);
        ASSERT_TRUE(res.ok());
        std::string expected_dir = generate_spill_path(dummy_query_id, "dir2");
        ASSERT_EQ(expected_dir, res.value()->dir());
    }
}

TEST_F(SpillBlockManagerTest, log_block_allocation_test) {
    auto log_block_mgr = std::make_shared<spill::LogBlockManager>(dummy_query_id, local_dir_mgr.get());
    ASSERT_OK(log_block_mgr->open());

    std::vector<spill::BlockPtr> blocks;
    {
        // 1. allocate the first block but not release it
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        ASSERT_TRUE(block->try_acquire_sizes(10));
        std::string expected = fmt::format("LogBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-0");
        ASSERT_EQ(block->debug_string(), expected);
        blocks.emplace_back(std::move(block));
    }
    {
        // 2. allocate the second block, since the first block didn't release, a new container should be created.
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("LogBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-1");
        ASSERT_EQ(block->debug_string(), expected);
        blocks.emplace_back(std::move(block));
    }
    // 3. release the first block
    ASSERT_OK(log_block_mgr->release_block(blocks.at(0)));
    {
        // 4. allocate the third block, it will use the first container
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("LogBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-0");
        ASSERT_EQ(block->debug_string(), expected);
    }
}

TEST_F(SpillBlockManagerTest, file_block_allocation_test) {
    auto file_block_mgr = std::make_shared<spill::FileBlockManager>(dummy_query_id, local_dir_mgr.get());
    ASSERT_OK(file_block_mgr->open());

    std::vector<spill::BlockPtr> blocks;
    {
        // 1. allocate the first block but not release it
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = file_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        ASSERT_TRUE(block->try_acquire_sizes(10));
        std::string expected = fmt::format("FileBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-0");
        ASSERT_EQ(block->debug_string(), expected);
        blocks.emplace_back(std::move(block));
    }
    {
        // 2. allocate the second block, since the first block didn't release, a new container should be created.
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = file_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("FileBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-1");
        ASSERT_EQ(block->debug_string(), expected);
        blocks.emplace_back(std::move(block));
    }
    // 3. release the first block
    ASSERT_OK(file_block_mgr->release_block(blocks.at(0)));
    {
        // 4. allocate the third block, it will use a new container, this is differ from LogBlockManager
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = file_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("FileBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-2");
        ASSERT_EQ(block->debug_string(), expected);
    }
}

namespace {
// Stands in for starlet: records the read context a file is opened with, as passed in its options.
class StarletLikeFileSystem final : public MemoryFileSystem {
public:
    Type type() const override { return STARLET; }

    using MemoryFileSystem::new_sequential_file;

    StatusOr<std::unique_ptr<SequentialFile>> new_sequential_file(const SequentialFileOptions& opts,
                                                                  const std::string& url) override {
        opened_with.push_back(opts.remote_read);
        return MemoryFileSystem::new_sequential_file(opts, url);
    }

    std::vector<RemoteReadContext> opened_with;
};
} // namespace

// Starlet schedules the reads of a spill in its storage as reads of whoever opened the file: a load's spill block is
// opened with the load's context.
TEST_F(SpillBlockManagerTest, starlet_file_block_is_opened_as_its_spiller) {
    StarletLikeFileSystem starlet_fs;
    std::shared_ptr<FileSystem> starlet_fs_handle(&starlet_fs, [](FileSystem*) {});
    ASSERT_OK(starlet_fs.create_dir_recursive(remote_path));
    auto remote_store = std::make_shared<spill::RemoteDir>(remote_path, starlet_fs_handle, nullptr, INT64_MAX);
    auto remote_store_mgr = create_spill_dir_manager({remote_store});
    const auto load = RemoteReadContext::for_load(RemoteReadContext::flow_id_of(dummy_query_id.hi, dummy_query_id.lo));
    spill::FileBlockManager block_mgr(dummy_query_id, remote_store_mgr.get(), load);
    ASSERT_OK(block_mgr.open());
    spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                    .fragment_instance_id = dummy_query_id,
                                    .plan_node_id = 1,
                                    .name = "node1",
                                    .block_size = 4};
    ASSIGN_OR_ABORT(auto block, block_mgr.acquire_block(opts));
    ASSERT_TRUE(block->is_remote());
    ASSERT_OK(block->append({Slice("abcd")}));
    ASSERT_OK(block_mgr.release_block(block));
    ASSIGN_OR_ABORT(auto stream, block->get_readable());
    char buf[4];
    ASSERT_OK(stream->read_fully(buf, sizeof(buf)));
    ASSERT_EQ("abcd", std::string(buf, sizeof(buf)));

    ASSERT_EQ(1u, starlet_fs.opened_with.size());
    const auto& opened = starlet_fs.opened_with[0];
    EXPECT_TRUE(opened.is_set);
    EXPECT_EQ(RemoteReadContext::Workload::LOAD, opened.workload);
    EXPECT_EQ(load.flow_id, opened.flow_id);
}

namespace {
// Stands in for S3: a file needs no parent directory, and every directory call is a request that is recorded.
class S3LikeFileSystem final : public MemoryFileSystem {
public:
    Type type() const override { return S3; }

    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const WritableFileOptions& opts,
                                                              const std::string& url) override {
        RETURN_IF_ERROR(MemoryFileSystem::create_dir_recursive(url.substr(0, url.rfind('/'))));
        return MemoryFileSystem::new_writable_file(opts, url);
    }

    Status create_dir_if_missing(const std::string& dirname, bool* created) override {
        dir_requests.push_back("create " + dirname);
        return MemoryFileSystem::create_dir_if_missing(dirname, created);
    }

    Status delete_dir(const std::string& dirname) override {
        dir_requests.push_back("delete " + dirname);
        return MemoryFileSystem::delete_dir(dirname);
    }

    std::vector<std::string> dir_requests;
};
} // namespace

// A query spilling to S3 sends no request for its directory: a marker object PUT there could outlive the query.
TEST_F(SpillBlockManagerTest, s3_file_block_creates_no_dir_marker) {
    S3LikeFileSystem s3_fs;
    std::shared_ptr<FileSystem> s3_fs_handle(&s3_fs, [](FileSystem*) {});
    ASSERT_OK(s3_fs.create_dir_recursive(remote_path));
    auto s3_dir = std::make_shared<spill::RemoteDir>(remote_path, s3_fs_handle, nullptr, INT64_MAX);
    auto s3_dir_mgr = create_spill_dir_manager({s3_dir});
    spill::FileBlockManager block_mgr(dummy_query_id, s3_dir_mgr.get());
    ASSERT_OK(block_mgr.open());
    spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                    .fragment_instance_id = dummy_query_id,
                                    .plan_node_id = 1,
                                    .name = "node1",
                                    .block_size = 4};
    std::string file =
            fmt::format("{}/{}/{}-node1-1-0", remote_path, print_id(dummy_query_id), print_id(dummy_query_id));
    {
        ASSIGN_OR_ABORT(auto block, block_mgr.acquire_block(opts));
        ASSERT_OK(block->append({Slice("abcd")}));
        ASSERT_OK(block_mgr.release_block(block));
        ASSERT_OK(s3_fs.path_exists(file));
    }
    EXPECT_TRUE(s3_fs.path_exists(file).is_not_found());
    EXPECT_TRUE(s3_fs.dir_requests.empty()) << s3_fs.dir_requests[0];
}

// Where directories are real, the query's directory is created for its first file and removed with its last one.
TEST_F(SpillBlockManagerTest, file_block_dir_lives_as_long_as_its_files) {
    spill::FileBlockManager block_mgr(dummy_query_id, remote_dir_mgr.get());
    ASSERT_OK(block_mgr.open());
    spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                    .fragment_instance_id = dummy_query_id,
                                    .plan_node_id = 1,
                                    .name = "node1",
                                    .block_size = 4};
    std::string query_dir = fmt::format("{}/{}", remote_path, print_id(dummy_query_id));
    ASSIGN_OR_ABORT(auto first, block_mgr.acquire_block(opts));
    ASSIGN_OR_ABORT(auto second, block_mgr.acquire_block(opts));
    first.reset();
    ASSERT_OK(fs.path_exists(query_dir));
    second.reset();
    EXPECT_TRUE(fs.path_exists(query_dir).is_not_found());
}

TEST_F(SpillBlockManagerTest, hybird_block_allocation_test) {
    std::shared_ptr<spill::HyBirdBlockManager> hybird_block_mgr;
    {
        auto local_block_mgr = std::make_unique<spill::LogBlockManager>(dummy_query_id, local_dir_mgr.get());
        ASSERT_OK(local_block_mgr->open());

        auto remote_block_mgr = std::make_unique<spill::FileBlockManager>(dummy_query_id, remote_dir_mgr.get());
        ASSERT_OK(remote_block_mgr->open());

        hybird_block_mgr = std::make_shared<spill::HyBirdBlockManager>(dummy_query_id, std::move(local_block_mgr),
                                                                       std::move(remote_block_mgr));
        ASSERT_OK(hybird_block_mgr->open());
    }
    {
        // 1. allocate the first block, local block manager can hold it
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = hybird_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("LogBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-0");
        ASSERT_EQ(block->debug_string(), expected);
        ASSERT_OK(hybird_block_mgr->release_block(block));
    }
    {
        // 2. allocate the second block, local block manager's capacity exceeds limit, and it will be put in remote block manger
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 100};
        auto res = hybird_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("FileBlock[container={}/{}/{}-{}]", remote_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-0");
        ASSERT_EQ(block->debug_string(), expected);
    }
    {
        // 3. allocate the third block, it's small enough that local block manger can hold it
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 90};
        auto res = hybird_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        auto block = res.value();
        std::string expected = fmt::format("LogBlock[container={}/{}/{}-{}]", local_path, print_id(dummy_query_id),
                                           print_id(dummy_query_id), "node1-1-0");
        ASSERT_EQ(block->debug_string(), expected);
    }
}

TEST_F(SpillBlockManagerTest, dir_allocate_test) {
    auto log_block_mgr = std::make_shared<spill::LogBlockManager>(dummy_query_id, local_dir_mgr.get());
    ASSERT_OK(log_block_mgr->open());
    {
        // 1. allocate the first block but not release it
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        auto res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
    }
    ASSERT_EQ(local_dir_mgr->_dirs[0]->get_current_size(), 0);
}

TEST_F(SpillBlockManagerTest, block_capacity_test) {
    {
        auto log_block_mgr = std::make_shared<spill::LogBlockManager>(dummy_query_id, local_dir_mgr.get());
        ASSERT_OK(log_block_mgr->open());
        char vals[4096];
        // 1. allocate the first block but not release it
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 10};
        opts.affinity_group = log_block_mgr->acquire_affinity_group();
        auto res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        ASSERT_EQ(local_dir->get_current_size(), 10);
        ASSERT_OK(res.value()->append(std::vector<Slice>{Slice(vals, 5)}));
        ASSERT_EQ(local_dir->get_current_size(), 10);
        ASSERT_OK(res.value()->append(std::vector<Slice>{Slice(vals, 5)}));
        ASSERT_EQ(local_dir->get_current_size(), 10);
        ASSERT_OK(res.value()->append(std::vector<Slice>{Slice(vals, 5)}));
        ASSERT_EQ(local_dir->get_current_size(), 15);
        ASSERT_OK(log_block_mgr->release_block(res.value()));

        res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        ASSERT_EQ(local_dir->get_current_size(), 25);
        ASSERT_OK(log_block_mgr->release_block(res.value()));

        res = log_block_mgr->acquire_block(opts);
        ASSERT_TRUE(res.ok());
        ASSERT_EQ(local_dir->get_current_size(), 25);
    }
    ASSERT_EQ(local_dir->get_current_size(), 0);
}

<<<<<<< HEAD
=======
// Regression test: HyBirdBlockManager must forward release_affinity_group() to its child
// block managers so local containers, directory quota, and open FDs of split partitions are
// reclaimed immediately instead of leaking until query teardown.
TEST_F(SpillBlockManagerTest, hybird_release_affinity_group_reclaims_local_containers) {
    auto local_block_mgr = std::make_unique<spill::LogBlockManager>(dummy_query_id, local_dir_mgr.get());
    ASSERT_OK(local_block_mgr->open());
    auto remote_block_mgr = std::make_unique<spill::FileBlockManager>(dummy_query_id, remote_dir_mgr.get());
    ASSERT_OK(remote_block_mgr->open());
    auto hybird_block_mgr = std::make_shared<spill::HyBirdBlockManager>(dummy_query_id, std::move(local_block_mgr),
                                                                        std::move(remote_block_mgr));
    ASSERT_OK(hybird_block_mgr->open());

    const auto group = hybird_block_mgr->acquire_affinity_group();
    std::string expected_container_path =
            fmt::format("{}/{}/{}-node1-1-0", local_path, print_id(dummy_query_id), print_id(dummy_query_id));
    {
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 16,
                                        .affinity_group = group};
        ASSIGN_OR_ABORT(auto block, hybird_block_mgr->acquire_block(opts));
        ASSERT_FALSE(block->is_remote());
        ASSERT_OK(block->append({Slice("0123456789abcdef")}));
        ASSERT_OK(hybird_block_mgr->release_block(block));
    }

    // Container stays pooled for reuse until its affinity group is released.
    ASSERT_EQ(local_dir->get_current_size(), 16);
    ASSERT_OK(local_dir->fs()->path_exists(expected_container_path));

    // Releasing the affinity group must immediately drop the pooled container, delete the file,
    // and return the directory quota while HyBirdBlockManager is still alive.
    ASSERT_OK(hybird_block_mgr->release_affinity_group(group));
    EXPECT_EQ(local_dir->get_current_size(), 0);
    EXPECT_TRUE(local_dir->fs()->path_exists(expected_container_path).is_not_found());
}

// Regression test: releasing an affinity group whose blocks only landed on remote storage
// must succeed without failing on the local LogBlockManager.
TEST_F(SpillBlockManagerTest, hybird_release_affinity_group_remote_only_succeeds) {
    std::shared_ptr<FileSystem> remote_fs(remote_dir->fs(), [](FileSystem*) {});
    auto remote_store = std::make_shared<spill::RemoteDir>(remote_path, std::move(remote_fs), nullptr, INT64_MAX);
    auto remote_store_mgr = create_spill_dir_manager({remote_store});

    auto local_block_mgr = std::make_unique<spill::LogBlockManager>(dummy_query_id, local_dir_mgr.get());
    ASSERT_OK(local_block_mgr->open());
    auto remote_block_mgr = std::make_unique<spill::FileBlockManager>(dummy_query_id, remote_store_mgr.get());
    ASSERT_OK(remote_block_mgr->open());
    auto hybird_block_mgr = std::make_shared<spill::HyBirdBlockManager>(dummy_query_id, std::move(local_block_mgr),
                                                                        std::move(remote_block_mgr));
    ASSERT_OK(hybird_block_mgr->open());

    const auto group = hybird_block_mgr->acquire_affinity_group();
    {
        spill::AcquireBlockOptions opts{.query_id = dummy_query_id,
                                        .fragment_instance_id = dummy_query_id,
                                        .plan_node_id = 1,
                                        .name = "node1",
                                        .block_size = 16,
                                        .affinity_group = group,
                                        .force_remote = true};
        ASSIGN_OR_ABORT(auto block, hybird_block_mgr->acquire_block(opts));
        ASSERT_TRUE(block->is_remote());
        ASSERT_OK(block->append({Slice("0123456789abcdef")}));
        ASSERT_OK(hybird_block_mgr->release_block(block));
    }
    ASSERT_EQ(local_dir->get_current_size(), 0);
    ASSERT_OK(hybird_block_mgr->release_affinity_group(group));
}

// Serves `available` bytes, then returns 0 from every read, like a file that is shorter than the block it holds.
class TruncatedInputStream final : public io::InputStream {
public:
    explicit TruncatedInputStream(int64_t available) : _available(available) {}

    StatusOr<int64_t> read(void* data, int64_t count) override {
        int64_t len = std::min(count, _available);
        memset(data, 'x', len);
        _available -= len;
        return len;
    }

    Status skip(int64_t count) override { return Status::NotSupported("skip"); }

private:
    int64_t _available;
};

class TruncatedBlock final : public spill::Block {
public:
    TruncatedBlock(size_t size, int64_t available) : _available(available) { _size = size; }

    Status append(const std::vector<Slice>& data) override { return Status::NotSupported("append"); }
    Status flush() override { return Status::OK(); }
    StatusOr<std::unique_ptr<io::InputStreamWrapper>> get_readable() const override {
        return std::make_unique<io::InputStreamWrapper>(std::make_unique<TruncatedInputStream>(_available));
    }
    std::shared_ptr<spill::BlockReader> get_reader(const spill::BlockReaderOptions& options) override {
        return std::make_shared<Reader>(this, options);
    }
    std::string debug_string() const override { return "TruncatedBlock"; }
    bool try_acquire_sizes(size_t size) override { return true; }

private:
    class Reader final : public spill::BlockReader {
    public:
        using spill::BlockReader::BlockReader;
        std::string debug_string() override { return _block->debug_string(); }
        const spill::Block* block() const override { return _block; }
    };

    int64_t _available;
};

// EndOfFile means that the whole block has been read. A file that ends before the block does is an error, also when it
// ends exactly between two reads.
TEST_F(SpillBlockManagerTest, truncated_block_is_not_end_of_file) {
    RuntimeProfile::Counter timer(TUnit::TIME_NS);
    RuntimeProfile::Counter count(TUnit::UNIT);
    RuntimeProfile::Counter bytes(TUnit::BYTES);
    for (bool buffered : {false, true}) {
        // A buffer of 4 bytes is bypassed by the 8-byte reads, a buffer of 12 bytes is refilled for them.
        for (size_t buffer_bytes : {4, 12}) {
            SCOPED_TRACE(fmt::format("buffered={}, buffer_bytes={}", buffered, buffer_bytes));
            spill::BlockReaderOptions options;
            options.enable_buffer_read = buffered;
            options.max_buffer_bytes = buffer_bytes;
            options.read_io_timer = &timer;
            options.read_io_count = &count;
            options.read_io_bytes = &bytes;
            char buf[8];

            // Nothing can be read at all.
            TruncatedBlock empty(16, 0);
            auto st = empty.get_reader(options)->read_fully(buf, sizeof(buf));
            EXPECT_TRUE(st.is_io_error()) << st;

            // The file ends after the first read.
            TruncatedBlock half(16, 8);
            auto reader = half.get_reader(options);
            ASSERT_OK(reader->read_fully(buf, sizeof(buf)));
            st = reader->read_fully(buf, sizeof(buf));
            EXPECT_TRUE(st.is_io_error()) << st;

            // A complete block still ends with EndOfFile.
            TruncatedBlock full(16, 16);
            reader = full.get_reader(options);
            ASSERT_OK(reader->read_fully(buf, sizeof(buf)));
            ASSERT_OK(reader->read_fully(buf, sizeof(buf)));
            st = reader->read_fully(buf, sizeof(buf));
            EXPECT_TRUE(st.is_end_of_file()) << st;
        }
    }
}

>>>>>>> 01aaf30 ([BugFix] Fail the query when a spill block is shorter than recorded (#89165))
} // namespace starrocks::vectorized
