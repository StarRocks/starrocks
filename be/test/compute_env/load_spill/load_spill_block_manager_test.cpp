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

#include "compute_env/load_spill/load_spill_block_manager.h"

#include <gtest/gtest.h>

#include <limits>

#include "base/container/raw_container.h"
#include "base/testutil/assert.h"
#include "base/uid_util.h"
#include "common/runtime_profile.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "fs/fs_memory.h"
#include "fs/remote_read_context.h"

namespace starrocks {

class LoadSpillBlockManagerTest : public ::testing::Test {
public:
    void SetUp() override {
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(kTestDir));
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(local_spill_dir()));
        ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(local_spill_dir()));
        _local_spill_dir_mgr = std::make_unique<spill::DirManager>(std::vector<std::shared_ptr<spill::Dir>>{
                std::make_shared<spill::Dir>(local_spill_dir(), local_fs, std::numeric_limits<int64_t>::max())});
    }

    void TearDown() override {
        _local_spill_dir_mgr.reset();
        (void)FileSystem::Default()->delete_dir_recursive(kTestDir);
    }

protected:
    std::string local_spill_dir() const { return std::string(kTestDir) + "/local_spill"; }

    constexpr static const char* const kTestDir = "./lake_load_spill_block_manager_test";
    std::unique_ptr<spill::DirManager> _local_spill_dir_mgr;
};

// Test that destroying LoadSpillBlockManager without calling init() does not crash.
// This covers the case where init() fails or is never called, and the destructor
// should safely skip clear_parent_path() when _remote_dir_manager is null.
TEST_F(LoadSpillBlockManagerTest, test_destroy_without_init) {
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, nullptr,
                                                                 _local_spill_dir_mgr.get());
    // Destroy without calling init() — should not crash
    block_manager.reset();
}

TEST_F(LoadSpillBlockManagerTest, test_basic) {
    std::unique_ptr<LoadSpillBlockManager> block_manager = std::make_unique<LoadSpillBlockManager>(
            TUniqueId(), TUniqueId(), kTestDir, nullptr, _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());
    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024));
    ASSERT_FALSE(block->is_remote());
    ASSERT_OK(block_manager->release_block(block));
}

TEST_F(LoadSpillBlockManagerTest, test_init_without_local_spill_dir_manager_fails) {
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, nullptr, nullptr);
    auto status = block_manager->init();
    ASSERT_TRUE(status.is_internal_error()) << status;
}

TEST_F(LoadSpillBlockManagerTest, test_write_read) {
    std::unique_ptr<LoadSpillBlockManager> block_manager = std::make_unique<LoadSpillBlockManager>(
            TUniqueId(), TUniqueId(), kTestDir, nullptr, _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());
    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024));
    ASSERT_OK(block->append({Slice("hello"), Slice("world")}));
    ASSERT_OK(block->flush());
    ASSIGN_OR_ABORT(auto input_stream, block->get_readable());
    ASSERT_TRUE(input_stream != nullptr);
    raw::RawString buffer;
    buffer.resize(10);
    ASSERT_OK(input_stream->read_fully(buffer.data(), 10));
    ASSERT_EQ(buffer, "helloworld");
    ASSERT_OK(block_manager->release_block(block));
}

// Test that clear_parent_path() cleans up the spill parent directory.
TEST_F(LoadSpillBlockManagerTest, test_clear_parent_path) {
    TUniqueId load_id;
    load_id.hi = 12345;
    load_id.lo = 67890;
    auto block_manager = std::make_unique<LoadSpillBlockManager>(load_id, TUniqueId(), kTestDir, nullptr,
                                                                 _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());

    // Acquire a block with force_remote=true to create the remote spill directory
    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_OK(block->append({Slice("test_data")}));
    ASSERT_OK(block->flush());

    // Check that the parent path exists
    std::string parent_path = std::string(kTestDir) + "/load_spill/" + print_id(load_id);
    auto status = FileSystem::Default()->iterate_dir(parent_path, [](std::string_view) -> bool { return true; });
    ASSERT_OK(status);

    ASSERT_OK(block_manager->release_block(block));
    block.reset();

    // Explicitly call clear_parent_path() — should clean up the parent path
    ASSERT_OK(block_manager->clear_parent_path());

    // The parent directory should have been deleted
    status = FileSystem::Default()->iterate_dir(parent_path, [](std::string_view) -> bool { return true; });
    ASSERT_TRUE(status.is_not_found()) << "Expected parent path to be deleted, but got: " << status;
}

namespace {
// Records the read context each file is opened with.
class RecordingFileSystem final : public MemoryFileSystem {
public:
    using MemoryFileSystem::new_sequential_file;

    StatusOr<std::unique_ptr<SequentialFile>> new_sequential_file(const SequentialFileOptions& opts,
                                                                  const std::string& url) override {
        opened_with.push_back(opts.remote_read);
        return MemoryFileSystem::new_sequential_file(opts, url);
    }

    std::vector<RemoteReadContext> opened_with;
};
} // namespace

// A load reads its spill on remote storage back as a load, one flow per load.
TEST_F(LoadSpillBlockManagerTest, test_remote_reads_are_the_loads) {
    TUniqueId load_id;
    load_id.hi = 12345;
    load_id.lo = 67890;
    auto fs = std::make_shared<RecordingFileSystem>();
    ASSERT_OK(fs->create_dir_recursive("/load_spill_remote"));
    auto block_manager = std::make_unique<LoadSpillBlockManager>(load_id, TUniqueId(), "/load_spill_remote", fs,
                                                                 _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());

    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_TRUE(block->is_remote());
    ASSERT_OK(block->append({Slice("test_data")}));
    ASSERT_OK(block_manager->release_block(block));
    ASSIGN_OR_ABORT(auto input_stream, block->get_readable());
    raw::RawString buffer;
    buffer.resize(9);
    ASSERT_OK(input_stream->read_fully(buffer.data(), 9));
    ASSERT_EQ(buffer, "test_data");

    ASSERT_EQ(1u, fs->opened_with.size());
    const auto& ctx = fs->opened_with[0];
    EXPECT_TRUE(ctx.is_set);
    EXPECT_EQ(RemoteReadContext::Workload::LOAD, ctx.workload);
    EXPECT_EQ(RemoteReadContext::flow_id_of(load_id.hi, load_id.lo), ctx.flow_id);
}

// Test that destroying LoadSpillBlockManager does NOT clean up the spill parent directory.
// The cleanup should be done explicitly via clear_parent_path() in DeltaWriter::close().
TEST_F(LoadSpillBlockManagerTest, test_destroy_does_not_clear_parent_path) {
    TUniqueId load_id;
    load_id.hi = 12345;
    load_id.lo = 67890;
    auto block_manager = std::make_unique<LoadSpillBlockManager>(load_id, TUniqueId(), kTestDir, nullptr,
                                                                 _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());

    // Acquire a block with force_remote=true to create the remote spill directory
    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_OK(block->append({Slice("test_data")}));
    ASSERT_OK(block->flush());

    std::string parent_path = std::string(kTestDir) + "/load_spill/" + print_id(load_id);
    auto status = FileSystem::Default()->iterate_dir(parent_path, [](std::string_view) -> bool { return true; });
    ASSERT_OK(status);

    ASSERT_OK(block_manager->release_block(block));
    block.reset();

    // Destroy without calling clear_parent_path()
    block_manager.reset();

    // The parent directory should still exist — destructor no longer cleans it up
    status = FileSystem::Default()->iterate_dir(parent_path, [](std::string_view) -> bool { return true; });
    ASSERT_TRUE(status.ok()) << "Expected parent path to still exist after destroy, but got: " << status;
}

// Test that clear_parent_path() is safe to call when init() was not called.
TEST_F(LoadSpillBlockManagerTest, test_clear_parent_path_without_init) {
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, nullptr,
                                                                 _local_spill_dir_mgr.get());
    // Call clear_parent_path() without init() — should return OK without crashing
    ASSERT_OK(block_manager->clear_parent_path());
}

class LoadSpillBlockContainerTest : public ::testing::Test {
public:
    void SetUp() override {
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(kTestDir));
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(local_spill_dir()));
        ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(local_spill_dir()));
        _local_spill_dir_mgr = std::make_unique<spill::DirManager>(std::vector<std::shared_ptr<spill::Dir>>{
                std::make_shared<spill::Dir>(local_spill_dir(), local_fs, std::numeric_limits<int64_t>::max())});
    }
    void TearDown() override {
        _local_spill_dir_mgr.reset();
        (void)FileSystem::Default()->delete_dir_recursive(kTestDir);
    }

protected:
    std::string local_spill_dir() const { return std::string(kTestDir) + "/local_spill"; }

    constexpr static const char* const kTestDir = "./lake_load_spill_block_container_test";
    std::unique_ptr<spill::DirManager> _local_spill_dir_mgr;
};

TEST_F(LoadSpillBlockContainerTest, test_block_group_with_slot_idx) {
    std::unique_ptr<LoadSpillBlockManager> block_manager = std::make_unique<LoadSpillBlockManager>(
            TUniqueId(), TUniqueId(), "./lake_load_spill_block_container_test", nullptr, _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());

    auto container = block_manager->block_container();
    ASSERT_TRUE(container->empty());

    auto group0 = std::make_shared<spill::BlockGroup>();
    auto group1 = std::make_shared<spill::BlockGroup>();
    auto group2 = std::make_shared<spill::BlockGroup>();

    ASSIGN_OR_ABORT(auto block0, block_manager->acquire_block(1024));
    ASSERT_OK(block0->append({Slice("data0")}));
    ASSERT_OK(block0->flush());
    group0->append(block0);
    container->add_block_group(std::move(group0), 0);

    ASSIGN_OR_ABORT(auto block1, block_manager->acquire_block(1024));
    ASSERT_OK(block1->append({Slice("data1")}));
    ASSERT_OK(block1->flush());
    group1->append(block1);
    container->add_block_group(std::move(group1), 1);

    ASSIGN_OR_ABORT(auto block2, block_manager->acquire_block(1024));
    ASSERT_OK(block2->append({Slice("data2")}));
    ASSERT_OK(block2->flush());
    group2->append(block2);
    container->add_block_group(std::move(group2), 2);

    ASSERT_FALSE(container->empty());

    auto& groups = container->block_groups();
    ASSERT_EQ(3, groups.size());
    ASSERT_EQ(0, groups[0].slot_idx);
    ASSERT_EQ(1, groups[1].slot_idx);
    ASSERT_EQ(2, groups[2].slot_idx);

    ASSERT_EQ(1, groups[0].block_group->blocks().size());
    ASSERT_EQ(1, groups[1].block_group->blocks().size());
    ASSERT_EQ(1, groups[2].block_group->blocks().size());

    ASSERT_OK(block_manager->release_block(block0));
    ASSERT_OK(block_manager->release_block(block1));
    ASSERT_OK(block_manager->release_block(block2));
}

TEST_F(LoadSpillBlockContainerTest, test_block_group_ordering) {
    std::unique_ptr<LoadSpillBlockManager> block_manager = std::make_unique<LoadSpillBlockManager>(
            TUniqueId(), TUniqueId(), "./lake_load_spill_block_container_test", nullptr, _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());

    auto container = block_manager->block_container();

    auto group5 = std::make_shared<spill::BlockGroup>();
    auto group2 = std::make_shared<spill::BlockGroup>();
    auto group8 = std::make_shared<spill::BlockGroup>();
    auto group1 = std::make_shared<spill::BlockGroup>();

    ASSIGN_OR_ABORT(auto block0, block_manager->acquire_block(1024));
    ASSERT_OK(block0->flush());
    group5->append(block0);
    container->add_block_group(std::move(group5), 5);

    ASSIGN_OR_ABORT(auto block1, block_manager->acquire_block(1024));
    ASSERT_OK(block1->flush());
    group2->append(block1);
    container->add_block_group(std::move(group2), 2);

    ASSIGN_OR_ABORT(auto block2, block_manager->acquire_block(1024));
    ASSERT_OK(block2->flush());
    group8->append(block2);
    container->add_block_group(std::move(group8), 8);

    ASSIGN_OR_ABORT(auto block3, block_manager->acquire_block(1024));
    ASSERT_OK(block3->flush());
    group1->append(block3);
    container->add_block_group(std::move(group1), 1);

    auto& groups = container->block_groups();
    ASSERT_EQ(4, groups.size());
    ASSERT_EQ(5, groups[0].slot_idx);
    ASSERT_EQ(2, groups[1].slot_idx);
    ASSERT_EQ(8, groups[2].slot_idx);
    ASSERT_EQ(1, groups[3].slot_idx);

    std::sort(groups.begin(), groups.end(),
              [](const BlockGroupPtrWithSlot& a, const BlockGroupPtrWithSlot& b) { return a.slot_idx < b.slot_idx; });

    ASSERT_EQ(1, groups[0].slot_idx);
    ASSERT_EQ(2, groups[1].slot_idx);
    ASSERT_EQ(5, groups[2].slot_idx);
    ASSERT_EQ(8, groups[3].slot_idx);

    ASSERT_OK(block_manager->release_block(block0));
    ASSERT_OK(block_manager->release_block(block1));
    ASSERT_OK(block_manager->release_block(block2));
    ASSERT_OK(block_manager->release_block(block3));
}

TEST_F(LoadSpillBlockContainerTest, test_multiple_blocks_per_group) {
    std::unique_ptr<LoadSpillBlockManager> block_manager = std::make_unique<LoadSpillBlockManager>(
            TUniqueId(), TUniqueId(), "./lake_load_spill_block_container_test", nullptr, _local_spill_dir_mgr.get());
    ASSERT_OK(block_manager->init());

    auto container = block_manager->block_container();

    auto group = std::make_shared<spill::BlockGroup>();

    std::vector<spill::BlockPtr> blocks;
    for (int i = 0; i < 5; i++) {
        ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024));
        std::string data = "data" + std::to_string(i);
        ASSERT_OK(block->append({Slice(data)}));
        ASSERT_OK(block->flush());
        group->append(block);
        blocks.push_back(block);
    }

    container->add_block_group(std::move(group), 10);
    auto& groups = container->block_groups();
    ASSERT_EQ(1, groups.size());
    ASSERT_EQ(10, groups[0].slot_idx);
    ASSERT_EQ(5, groups[0].block_group->blocks().size());
    ASSERT_EQ(25, container->total_bytes());

    for (auto& block : blocks) {
        ASSERT_OK(block_manager->release_block(block));
    }
}

// ============================================================================
// flat-layout mode tests
// ----------------------------------------------------------------------------
// In flat-layout mode (Lake DeltaWriter path), spill files live under
// <root>/load_spill_txns/ with names "<txn_id_hex>_<load_id>_<frag_id>_<seq>".
// Per-file deletion at release time is suppressed; reclamation is delegated to
// the merge-task hot-delete path and vacuum_load_spill.
// ============================================================================

// flat-layout mode places spill files under <root>/load_spill_txns/
// (and NOT under <root>/load_spill/).
TEST_F(LoadSpillBlockManagerTest, flat_layout_mode_writes_to_load_spill_txns_dir) {
    constexpr int64_t kTxnId = 0x123456;
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, /*fs=*/nullptr,
                                                                 _local_spill_dir_mgr.get(),
                                                                 /*enable_flat_layout=*/true, /*txn_id=*/kTxnId);
    ASSERT_OK(block_manager->init());

    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_OK(block->append({Slice("vacuum_mode_payload")}));
    ASSERT_OK(block->flush());

    // Flat-mode tree must exist; legacy tree must NOT have been created.
    std::string txns_dir = std::string(kTestDir) + "/load_spill_txns";
    std::string legacy_dir = std::string(kTestDir) + "/load_spill";
    auto txns_st = FileSystem::Default()->path_exists(txns_dir);
    ASSERT_TRUE(txns_st.ok()) << "expected " << txns_dir << " to exist in flat-layout mode, got: " << txns_st;
    auto legacy_st = FileSystem::Default()->path_exists(legacy_dir);
    ASSERT_TRUE(legacy_st.is_not_found())
            << "legacy " << legacy_dir << " should not be created in flat-layout mode, got: " << legacy_st;

    // Flat-layout invariant: <txns_dir>/<hex>/ must NOT exist. If it does, the writer
    // is producing a 2-level path that vacuum_load_spill cannot reclaim.
    std::string nested_hex_dir = txns_dir + "/" + fmt::format("{:016x}", kTxnId);
    auto nested_st = FileSystem::Default()->path_exists(nested_hex_dir);
    ASSERT_TRUE(nested_st.is_not_found())
            << "flat layout broken: nested " << nested_hex_dir << " must not exist, got: " << nested_st;

    ASSERT_OK(block_manager->release_block(block));
}

// In flat-layout mode, the on-disk file name must start with the
// 16-char hex-encoded txn_id followed by '_', placed directly under load_spill_txns/
// (no nested <hex>/ directory). This is what vacuum_load_spill's flat scan relies on.
TEST_F(LoadSpillBlockManagerTest, flat_layout_mode_filename_starts_with_hex_txn_id) {
    constexpr int64_t kTxnId = 0xABCD1234;
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, /*fs=*/nullptr,
                                                                 _local_spill_dir_mgr.get(),
                                                                 /*enable_flat_layout=*/true, /*txn_id=*/kTxnId);
    ASSERT_OK(block_manager->init());

    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_OK(block->append({Slice("payload")}));
    ASSERT_OK(block->flush());

    std::string txns_dir = std::string(kTestDir) + "/load_spill_txns";
    bool found_hex_prefixed_file = false;
    auto expected_prefix = fmt::format("{:016x}_", kTxnId);
    auto st = FileSystem::Default()->iterate_dir(txns_dir, [&](std::string_view name) -> bool {
        if (name.find(expected_prefix) == 0) {
            found_hex_prefixed_file = true;
            return false; // stop early
        }
        return true;
    });
    ASSERT_OK(st);
    // ASSERT_TRUE (not EXPECT_TRUE): if the writer regresses to a 2-level layout, the
    // first-level entry will be a directory named just "<hex>" (no '_' suffix) and this
    // search will fail. We want that regression to abort the test so the next assertion
    // does not mask the real failure.
    ASSERT_TRUE(found_hex_prefixed_file) << "expected a file beginning with hex prefix '" << expected_prefix
                                         << "' directly under " << txns_dir
                                         << " (flat layout). Did the writer regress to a nested <hex>/ directory?";

    ASSERT_OK(block_manager->release_block(block));
}

// Legacy mode (enable_flat_layout=false) keeps the historical
// <root>/load_spill/ layout for non-Lake callers. Regression guard so a
// future refactor does not silently migrate them onto the flat layout.
TEST_F(LoadSpillBlockManagerTest, legacy_mode_writes_to_load_spill_dir) {
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, /*fs=*/nullptr,
                                                                 _local_spill_dir_mgr.get(),
                                                                 /*enable_flat_layout=*/false);
    ASSERT_OK(block_manager->init());

    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_OK(block->append({Slice("legacy_payload")}));
    ASSERT_OK(block->flush());

    std::string txns_dir = std::string(kTestDir) + "/load_spill_txns";
    std::string legacy_dir = std::string(kTestDir) + "/load_spill";
    auto legacy_st = FileSystem::Default()->path_exists(legacy_dir);
    ASSERT_TRUE(legacy_st.ok()) << "expected legacy " << legacy_dir
                                << " to exist when enable_flat_layout=false, got: " << legacy_st;
    auto txns_st = FileSystem::Default()->path_exists(txns_dir);
    ASSERT_TRUE(txns_st.is_not_found()) << "flat " << txns_dir
                                        << " must not be created in legacy mode, got: " << txns_st;

    ASSERT_OK(block_manager->release_block(block));
}

// In flat-layout mode, release_block() must NOT physically delete the
// spill file (per-file deletion is delegated to merge-task hot-delete path and
// vacuum_load_spill). Contract guard for skip_file_deletion = true.
//
// Also asserts the snapshot enumerates *files* (not sub-directories): in flat
// layout the writer must produce regular files directly under load_spill_txns/.
TEST_F(LoadSpillBlockManagerTest, flat_layout_mode_release_block_does_not_delete_file) {
    constexpr int64_t kTxnId = 0xCAFE;
    auto block_manager = std::make_unique<LoadSpillBlockManager>(TUniqueId(), TUniqueId(), kTestDir, /*fs=*/nullptr,
                                                                 _local_spill_dir_mgr.get(),
                                                                 /*enable_flat_layout=*/true, /*txn_id=*/kTxnId);
    ASSERT_OK(block_manager->init());

    ASSIGN_OR_ABORT(auto block, block_manager->acquire_block(1024, /*force_remote=*/true));
    ASSERT_OK(block->append({Slice("must_survive_release")}));
    ASSERT_OK(block->flush());

    // Snapshot file list before release. In flat layout every entry under txns_dir is
    // a regular file (no sub-directories); enforce that here so a nested-layout
    // regression is caught.
    std::string txns_dir = std::string(kTestDir) + "/load_spill_txns";
    std::vector<std::string> files_before;
    std::string nonfile_entry; // captured for diagnostics if a sub-directory leaks in
    ASSERT_OK(FileSystem::Default()->iterate_dir2(txns_dir, [&](DirEntry entry) -> bool {
        const bool is_regular_file = entry.is_dir.has_value() && !entry.is_dir.value();
        if (!is_regular_file) {
            // First non-file entry wins; keep iterating so files_before still reflects truth.
            if (nonfile_entry.empty()) {
                nonfile_entry.assign(entry.name);
            }
            return true;
        }
        files_before.emplace_back(entry.name);
        return true;
    }));
    ASSERT_TRUE(nonfile_entry.empty())
            << "flat layout broken: entry '" << nonfile_entry << "' under " << txns_dir
            << " is not a regular file. Did the writer regress to a nested <hex>/ directory?";
    ASSERT_FALSE(files_before.empty()) << "no spill file was produced under " << txns_dir;

    ASSERT_OK(block_manager->release_block(block));
    block.reset();

    // After release, the same files must still exist (not deleted on hot path).
    for (const auto& name : files_before) {
        auto st = FileSystem::Default()->path_exists(txns_dir + "/" + name);
        EXPECT_TRUE(st.ok()) << "spill file '" << name
                             << "' was unexpectedly deleted by release_block in flat-layout mode: " << st;
    }
}

} // namespace starrocks
