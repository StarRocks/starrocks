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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/env/env_posix_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>

<<<<<<< HEAD
=======
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
>>>>>>> 6a792b6 ([BugFix] Keep reporting a failed fdatasync on a local file (#88744))
#include "common/logging.h"
#include "fs/encrypt_file.h"
#include "fs/fs.h"
#include "fs/fs_util.h"
#include "testutil/assert.h"

namespace starrocks {

class PosixFileSystemTest : public testing::Test {
public:
    PosixFileSystemTest() = default;
    ~PosixFileSystemTest() override = default;
    void SetUp() override {
        // Clean up any leftover directories from previous test runs
        (void)fs::remove_all("./ut_dir");
        ASSERT_TRUE(fs::create_directories("./ut_dir/fs_posix").ok());
    }
    void TearDown() override {
        // Ignore errors in cleanup - directory might not exist or have permission issues
        (void)fs::remove_all("./ut_dir");
    }
};

TEST_F(PosixFileSystemTest, random_access) {
    std::string fname = "./ut_dir/fs_posix/random_access";
    std::unique_ptr<WritableFile> wfile;
    auto fs = FileSystem::Default();
    WritableFileOptions opts{.sync_on_close = false, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    wfile = *fs->new_writable_file(opts, fname);
    auto st = wfile->pre_allocate(1024);
    ASSERT_TRUE(st.ok());
    // wirte data
    Slice field1("123456789");
    st = wfile->append(field1);
    ASSERT_TRUE(st.ok());
    std::string buf;
    for (int i = 0; i < 100; ++i) {
        buf.push_back((char)i);
    }
    st = wfile->append(buf);
    ASSERT_TRUE(st.ok());
    Slice abc("abc");
    Slice bcd("bcd");
    Slice slices[2]{abc, bcd};
    st = wfile->appendv(slices, 2);
    ASSERT_TRUE(st.ok());
    st = wfile->flush(WritableFile::FLUSH_ASYNC);
    ASSERT_TRUE(st.ok());
    st = wfile->sync();
    ASSERT_TRUE(st.ok());
    st = wfile->close();
    ASSERT_TRUE(st.ok());

    ASSERT_EQ(115, wfile->size());

    const auto status_or = fs->get_file_size(fname);
    ASSERT_TRUE(status_or.ok());
    const uint64_t size = status_or.value();
    ASSERT_EQ(115, size);
    {
        char mem[1024];
        auto rfile = *fs->new_random_access_file(fname);

        Slice slice1(mem, 9);
        Slice slice2(mem + 9, 100);
        Slice slice3(mem + 9 + 100, 3);

        ASSERT_OK(rfile->read_at_fully(0, slice1.data, slice1.size));
        ASSERT_OK(rfile->read_at_fully(9, slice2.data, slice2.size));
        ASSERT_OK(rfile->read_at_fully(109, slice3.data, slice3.size));
        ASSERT_STREQ("123456789", std::string(slice1.data, slice1.size).c_str());
        ASSERT_STREQ("abc", std::string(slice3.data, slice3.size).c_str());

        st = rfile->read_at_fully(112, mem, 3);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_STREQ("bcd", std::string(mem, 3).c_str());

        ASSERT_ERROR(rfile->read_at_fully(114, mem, 3));
    }
    // test try read
    {
        char mem[1024];
        auto rfile = *fs->new_random_access_file(fname);

        // normal read
        {
            ASSIGN_OR_ABORT(auto nread, rfile->read_at(0, mem, 9));
            ASSERT_EQ(9, nread);
            ASSERT_EQ("123456789", std::string_view(mem, 9));
        }
        // read too many
        {
            ASSIGN_OR_ABORT(auto nread, rfile->read_at(16, mem, 100));
            ASSERT_EQ(99, nread);
        }
        // read empty
        {
            Slice slice(mem, 100);
            ASSIGN_OR_ABORT(auto nread, rfile->read_at(115, mem, 100));
            ASSERT_EQ(0, nread);
        }
    }
}

TEST_F(PosixFileSystemTest, encryption_io) {
    LOG(INFO) << "openssl aesni support:" << openssl_supports_aesni();
    ASSERT_EQ(0, get_openssl_errors().size());
    std::string fname = "./ut_dir/fs_posix/encryption_io";
    FileEncryptionInfo encryption_info;
    encryption_info.algorithm = EncryptionAlgorithmPB::AES_128;
    encryption_info.key = "1234567890123456";
    FileEncryptionInfo encryption_info_invalid;
    encryption_info_invalid.algorithm = EncryptionAlgorithmPB::AES_128;
    encryption_info_invalid.key = "1234567890123";
    auto fs = FileSystem::Default();
    WritableFileOptions opts_invalid{.sync_on_close = false,
                                     .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                     .encryption_info = encryption_info_invalid};
    std::unique_ptr<WritableFile> wfile_invalid = *fs->new_writable_file(opts_invalid, fname);
    auto st_invalid = wfile_invalid->append("123456789");
    ASSERT_FALSE(st_invalid.ok());
    WritableFileOptions opts{.sync_on_close = false,
                             .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                             .encryption_info = encryption_info};
    std::unique_ptr<WritableFile> wfile = *fs->new_writable_file(opts, fname);
    // writedata
    Slice field1("123456789");
    auto st = wfile->append(field1);
    ASSERT_TRUE(st.ok());
    std::string buf;
    for (int i = 0; i < 100; ++i) {
        buf.push_back((char)i);
    }
    st = wfile->append(buf);
    ASSERT_TRUE(st.ok());
    Slice abc("abc");
    Slice bcd("bcd");
    Slice slices[2]{abc, bcd};
    st = wfile->appendv(slices, 2);
    ASSERT_TRUE(st.ok());
    st = wfile->flush(WritableFile::FLUSH_ASYNC);
    ASSERT_TRUE(st.ok());
    st = wfile->sync();
    ASSERT_TRUE(st.ok());
    st = wfile->close();
    ASSERT_TRUE(st.ok());

    ASSERT_EQ(115, wfile->size());

    const auto status_or = fs->get_file_size(fname);
    ASSERT_TRUE(status_or.ok());
    const uint64_t size = status_or.value();
    ASSERT_EQ(115, size);
    RandomAccessFileOptions opts_invalid_read{.encryption_info = encryption_info_invalid};
    auto rfile_invalid = *fs->new_random_access_file(opts_invalid_read, fname);
    auto st_invalid_read = rfile_invalid->read_all();
    ASSERT_FALSE(st_invalid_read.ok());
    {
        char mem[1024];
        RandomAccessFileOptions opts{.encryption_info = encryption_info};
        auto rfile = *fs->new_random_access_file(opts, fname);

        Slice slice1(mem, 9);
        Slice slice2(mem + 9, 100);
        Slice slice3(mem + 9 + 100, 3);

        ASSERT_OK(rfile->read(slice1.data, slice1.size));
        ASSERT_OK(rfile->read_fully(slice2.data, slice2.size));
        ASSERT_OK(rfile->read_at_fully(109, slice3.data, slice3.size));
        ASSERT_STREQ("123456789", std::string(slice1.data, slice1.size).c_str());
        ASSERT_STREQ("abc", std::string(slice3.data, slice3.size).c_str());

        auto st = rfile->read_at(112, mem, 3);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_STREQ("bcd", std::string(mem, 3).c_str());

        ASSERT_ERROR(rfile->read_at_fully(114, mem, 3));
        std::string content = *rfile->read_all();
        ASSERT_EQ(115, content.size());
        SequentialFileOptions opts_seq{.encryption_info = encryption_info};
        auto sq = *fs->new_sequential_file(opts_seq, fname);
        auto ret = sq->read(mem, 115);
        ASSERT_TRUE(ret.ok());
        ASSERT_EQ(content, std::string(mem, 115));
    }
    // test try read
    {
        char mem[1024];
        RandomAccessFileOptions opts{.encryption_info = encryption_info};
        auto rfile = *fs->new_random_access_file(opts, fname);

        // normal read
        {
            ASSIGN_OR_ABORT(auto nread, rfile->read_at(0, mem, 9));
            ASSERT_EQ(9, nread);
            ASSERT_EQ("123456789", std::string_view(mem, 9));
        }
        // read too many
        {
            ASSIGN_OR_ABORT(auto nread, rfile->read_at(16, mem, 100));
            ASSERT_EQ(99, nread);
        }
        // read empty
        {
            Slice slice(mem, 100);
            ASSIGN_OR_ABORT(auto nread, rfile->read_at(115, mem, 100));
            ASSERT_EQ(0, nread);
        }
    }
}

TEST_F(PosixFileSystemTest, iterate_dir) {
    const std::string dir_path = "./ut_dir/fs_posix/iterate_dir";
    ASSERT_OK(fs::remove_all(dir_path));
    ASSERT_OK(FileSystem::Default()->create_dir_if_missing(dir_path));

    ASSERT_OK(FileSystem::Default()->create_dir_if_missing(dir_path + "/abc"));

    ASSERT_OK(FileSystem::Default()->create_dir_if_missing(dir_path + "/123"));

    {
        std::vector<std::string> children;
        ASSERT_OK(FileSystem::Default()->get_children(dir_path, &children));
        ASSERT_EQ(2, children.size());
        std::sort(children.begin(), children.end());

        ASSERT_STREQ("123", children[0].c_str());
        ASSERT_STREQ("abc", children[1].c_str());
    }
    {
        std::vector<std::string> children;
        ASSERT_OK(FileSystem::Default()->get_children(dir_path, &children));
        ASSERT_EQ(2, children.size());
        std::sort(children.begin(), children.end());

        ASSERT_STREQ("123", children[0].c_str());
        ASSERT_STREQ("abc", children[1].c_str());
    }
    {
        ASSERT_OK(FileSystem::Default()->iterate_dir(dir_path, [](std::string_view) {
            errno = EBADF;
            return false;
        }));
        ASSERT_OK(FileSystem::Default()->iterate_dir(dir_path, [](std::string_view) {
            errno = EBADF;
            return true;
        }));
    }

    // Delete non-empty directory, should fail.
    ASSERT_ERROR(FileSystem::Default()->delete_dir(dir_path));
    {
        std::vector<std::string> children;
        ASSERT_OK(FileSystem::Default()->get_children(dir_path, &children));
        ASSERT_EQ(2, children.size());
        std::sort(children.begin(), children.end());

        ASSERT_STREQ("123", children[0].c_str());
        ASSERT_STREQ("abc", children[1].c_str());
    }

    // Delete directory recursively, should success.
    ASSERT_OK(FileSystem::Default()->delete_dir_recursive(dir_path));
    ASSERT_TRUE(FileSystem::Default()->path_exists(dir_path).is_not_found());
}

TEST_F(PosixFileSystemTest, create_dir_recursive) {
    const std::string dir_path = "./ut_dir/fs_posix/a/b/c/d";

    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a").status().is_not_found());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a/b").status().is_not_found());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a/b/c").status().is_not_found());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a/b/c/d").status().is_not_found());

    ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir_path));
    ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir_path));

    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir").value());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a").value());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a/b").value());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a/b/c").value());
    ASSERT_TRUE(FileSystem::Default()->is_directory("./ut_dir/fs_posix/a/b/c/d").value());

    // Create soft link ./ut_dir/fs_posix/soft_link_to_d -> ./ut_dir/fs_posix/a/b/c/d.
    std::filesystem::create_directory_symlink(std::filesystem::absolute("./ut_dir/fs_posix/a/b/c/d"),
                                              "./ut_dir/fs_posix/soft_link_to_d");
    ASSERT_OK(FileSystem::Default()->create_dir_recursive("./ut_dir/fs_posix/soft_link_to_d"));

    // Clean.
    ASSERT_OK(FileSystem::Default()->delete_dir_recursive(dir_path));
    ASSERT_TRUE(FileSystem::Default()->path_exists(dir_path).is_not_found());
    ASSERT_TRUE(std::filesystem::remove("./ut_dir/fs_posix/soft_link_to_d"));
}

TEST_F(PosixFileSystemTest, create_dir_recursive_permission_denied) {
    if (geteuid() == 0) {
        GTEST_SKIP() << "Skipping test: running as root, permission checks won't work.";
    }

    const std::string dir_path = "./ut_dir/fs_posix/permission_denied";

    // Ensure the directory doesn't exist before the test
    // First, try to recover permissions if the directory exists from a previous test run
    std::error_code ec;
    if (std::filesystem::exists(dir_path, ec)) {
        // Try to restore permissions in case they were removed by a previous test
        std::filesystem::permissions(dir_path, std::filesystem::perms::owner_all, ec);
    }
    // Now try to remove it
    (void)fs::remove_all(dir_path);
    // Also try std::filesystem::remove_all as a fallback
    std::filesystem::remove_all(dir_path, ec);
    ASSERT_TRUE(FileSystem::Default()->is_directory(dir_path).status().is_not_found());
    ASSERT_OK(FileSystem::Default()->create_dir_recursive(dir_path));

    // Remove all permissions
    ec.clear();
    std::filesystem::permissions(dir_path, std::filesystem::perms::none, ec);
    ASSERT_EQ(0, ec.value());

    // Check
    auto st = FileSystem::Default()->create_dir_recursive(dir_path + "/a");
    ASSERT_TRUE(st.is_internal_error());
    ASSERT_TRUE(st.message().find("Permission denied") != std::string::npos);

    // Recover permissions and clean
    std::filesystem::permissions(dir_path, std::filesystem::perms::owner_all, ec);
    ASSERT_EQ(0, ec.value());
    ASSERT_OK(FileSystem::Default()->delete_dir_recursive(dir_path));
    ASSERT_TRUE(FileSystem::Default()->path_exists(dir_path).is_not_found());
}

TEST_F(PosixFileSystemTest, iterate_dir2) {
    auto fs = FileSystem::Default();
    auto now = ::time(nullptr);

    // Clean up any leftover files/directories from previous tests
    (void)fs->delete_dir_recursive("./ut_dir/fs_posix/permission_denied");
    (void)fs->delete_file("./ut_dir/fs_posix/permission_denied");

    ASSERT_OK(fs->create_dir_recursive("./ut_dir/fs_posix/iterate_dir2.d"));
    ASSIGN_OR_ABORT(auto f, fs->new_writable_file("./ut_dir/fs_posix/iterate_dir2"));
    ASSERT_OK(f->append("test"));
    ASSERT_OK(f->close());

    ASSERT_OK(fs->iterate_dir2("./ut_dir/fs_posix/", [&](DirEntry entry) -> bool {
        auto name = entry.name;
        if (name == "iterate_dir2.d") {
            CHECK(entry.is_dir.has_value());
            CHECK(entry.is_dir.value());
            CHECK(entry.mtime.has_value());
            CHECK_GE(entry.mtime.value(), now);
        } else if (name == "iterate_dir2") {
            CHECK(entry.is_dir.has_value());
            CHECK(!entry.is_dir.value());
            CHECK(entry.size.has_value());
            CHECK_EQ(4, entry.size.value());
            CHECK(entry.mtime.has_value());
            CHECK_GE(entry.mtime.value(), now);
        } else {
            // Ignore leftover files from other tests (e.g., permission_denied)
            // Only fail on unexpected files that we know shouldn't exist
            if (name != "permission_denied") {
                CHECK(false) << "Unexpected file " << name;
            }
        }
        return true;
    }));

    ASSERT_OK(fs->iterate_dir2("./ut_dir/fs_posix/", [&](DirEntry entry) -> bool {
        errno = EBADF;
        return false;
    }));

    ASSERT_OK(fs->iterate_dir2("./ut_dir/fs_posix/", [&](DirEntry entry) -> bool {
        errno = EBADF;
        return true;
    }));
}

// Makes fdatasync() of a written local file fail with an IOError while the guard lives.
class ScopedSyncError {
public:
    ScopedSyncError() {
        SyncPoint::GetInstance()->SetCallBack(
                kPoint, [](void* arg) { *static_cast<Status*>(arg) = Status::IOError("injected sync error"); });
        SyncPoint::GetInstance()->EnableProcessing();
    }

    ~ScopedSyncError() {
        SyncPoint::GetInstance()->ClearCallBack(kPoint);
        SyncPoint::GetInstance()->DisableProcessing();
    }

private:
    static constexpr const char* kPoint = "PosixWritableFile::sync:after_fdatasync";
};

// Only the first fdatasync() fails, as the kernel reports a write-back error only once. Every later call on the file
// must keep failing.
TEST_F(PosixFileSystemTest, sync_error_is_sticky) {
    auto fs = FileSystem::Default();
    for (bool sync_on_close : {true, false}) {
        SCOPED_TRACE(sync_on_close);
        WritableFileOptions opts{.sync_on_close = sync_on_close, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(opts, "./ut_dir/fs_posix/sync_eio"));
        EXPECT_OK(wf->append("hello"));
        Status first;
        {
            ScopedSyncError sync_error;
            first = wf->sync();
        }
        ASSERT_TRUE(first.is_io_error()) << first;
        // to_string() also holds the source lines the error passed through, which differ between the calls.
        auto expect_first_error = [&](const Status& st) {
            EXPECT_EQ(first.code(), st.code()) << st;
            EXPECT_EQ(first.message(), st.message()) << st;
        };

        expect_first_error(wf->sync());
        expect_first_error(wf->append(" world"));
        expect_first_error(wf->pre_allocate(4096));
        expect_first_error(wf->flush(WritableFile::FLUSH_ASYNC));
        expect_first_error(wf->flush(WritableFile::FLUSH_SYNC));
        EXPECT_EQ(5, wf->size());
        expect_first_error(wf->sync());
        expect_first_error(wf->close());
        expect_first_error(wf->close());
    }
}

// The sync that fails is the one close() does.
TEST_F(PosixFileSystemTest, close_after_failed_close_reports_sync_error) {
    auto fs = FileSystem::Default();
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file("./ut_dir/fs_posix/close_eio"));
    EXPECT_OK(wf->append("hello"));
    {
        ScopedSyncError sync_error;
        EXPECT_TRUE(wf->close().is_io_error());
    }
    EXPECT_TRUE(wf->close().is_io_error());
}

// A failed flush(FLUSH_SYNC) also uses up the write-back error of the kernel. sync_file_range() really fails on a
// character device.
TEST_F(PosixFileSystemTest, failed_sync_flush_is_sticky) {
    auto fs = FileSystem::Default();
    WritableFileOptions opts{.mode = FileSystem::CREATE_OR_OPEN};
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(opts, "/dev/null"));
    Status first = wf->flush(WritableFile::FLUSH_SYNC);
    ASSERT_FALSE(first.ok());
    EXPECT_EQ(first.message(), wf->append("hello").message());
    EXPECT_EQ(first.message(), wf->sync().message());
    EXPECT_EQ(first.message(), wf->close().message());
}

// The error belongs to the file handle. A file opened again after a failure starts clean, which is what
// BinlogFileWriter::abort() relies on to go on writing.
TEST_F(PosixFileSystemTest, sync_error_does_not_outlive_the_handle) {
    auto fs = FileSystem::Default();
    const std::string path = "./ut_dir/fs_posix/reopen_after_eio";
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(path));
    EXPECT_OK(wf->append("hello"));
    {
        ScopedSyncError sync_error;
        EXPECT_TRUE(wf->sync().is_io_error());
    }
    wf.reset();

    WritableFileOptions reopen_opts{.mode = FileSystem::MUST_EXIST};
    ASSIGN_OR_ABORT(wf, fs->new_writable_file(reopen_opts, path));
    EXPECT_OK(wf->append("hello"));
    EXPECT_OK(wf->sync());
    EXPECT_OK(wf->close());
}

TEST_F(PosixFileSystemTest, test_delete_files) {
    auto fs = FileSystem::Default();

    auto path1 = std::string("./ut_dir/fs_posix/f1");
    ASSIGN_OR_ABORT(auto wf1, fs->new_writable_file(path1));
    EXPECT_OK(wf1->append("hello"));
    EXPECT_OK(wf1->append(" world!"));
    EXPECT_OK(wf1->sync());
    EXPECT_OK(wf1->close());
    EXPECT_EQ(sizeof("hello world!"), wf1->size() + 1);
    EXPECT_OK(fs->path_exists(path1));

    auto path2 = std::string("./ut_dir/fs_posix/f2");
    ASSIGN_OR_ABORT(auto wf2, fs->new_writable_file(path2));
    EXPECT_OK(wf2->append("hello"));
    EXPECT_OK(wf2->append(" world!"));
    EXPECT_OK(wf2->sync());
    EXPECT_OK(wf2->close());
    EXPECT_EQ(sizeof("hello world!"), wf2->size() + 1);
    EXPECT_OK(fs->path_exists(path2));

    std::vector<std::string> paths{path1, path2};
    EXPECT_OK(fs->delete_files(paths));
    EXPECT_TRUE(fs->path_exists(path1).is_not_found());
    EXPECT_TRUE(fs->path_exists(path2).is_not_found());
    EXPECT_OK(fs->delete_dir_recursive(path1));
    EXPECT_OK(fs->delete_dir_recursive(path2));
}

TEST_F(PosixFileSystemTest, get_cache_stats) {
    auto fs = FileSystem::Default();
    std::string fname = "./ut_dir/fs_posix/cache_stats_test";
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(fname));
    ASSERT_OK(wf->append("hello world!"));
    ASSERT_OK(wf->close());

    // size < 0: uses get_file_size
    {
        ASSIGN_OR_ABORT(auto stats, fs->get_cache_stats(fname, 0, -1));
        ASSERT_EQ(stats.first, 12);
        ASSERT_EQ(stats.second, 12);
    }
    // size >= 0: returns size directly
    {
        ASSIGN_OR_ABORT(auto stats, fs->get_cache_stats(fname, 0, 100));
        ASSERT_EQ(stats.first, 100);
        ASSERT_EQ(stats.second, 100);
    }
}

} // namespace starrocks
