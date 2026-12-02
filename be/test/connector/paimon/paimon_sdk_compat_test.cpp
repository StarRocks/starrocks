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

#include "connector/hive/paimon/paimon_sdk_compat.h"

#include <gtest/gtest.h>
#include <paimon/catalog/catalog.h>
#include <paimon/catalog/identifier.h>
#include <paimon/defs.h>
#include <paimon/fs/file_system_factory.h>
#include <paimon/read_context.h>
#include <paimon/schema/schema.h>

#include <memory>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "cache/datacache.h"
#include "connector/hive/paimon/paimon_file_system.h"
#include "fs/fs_memory.h"

namespace starrocks {
namespace {

// Minimal FileSystem wrapper translating an "oss://test-bucket/..." URI prefix to local
// MemoryFileSystem paths so tests can verify remote-scheme routing without network I/O.
class OssSchemeMemoryFileSystem final : public FileSystem {
public:
    explicit OssSchemeMemoryFileSystem(std::string prefix) : _prefix(std::move(prefix)) {}

    Type type() const override { return MEMORY; }

    using FileSystem::new_random_access_file;
    using FileSystem::new_sequential_file;

    StatusOr<std::unique_ptr<SequentialFile>> new_sequential_file(const SequentialFileOptions& opts,
                                                                  const std::string& path) override {
        return _mem.new_sequential_file(opts, _strip(path));
    }

    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& path) override {
        return _mem.new_random_access_file(opts, _strip(path));
    }

    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const std::string& path) override {
        return _mem.new_writable_file(_strip(path));
    }

    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const WritableFileOptions& opts,
                                                              const std::string& path) override {
        return _mem.new_writable_file(opts, _strip(path));
    }

    Status path_exists(const std::string& path) override { return _mem.path_exists(_strip(path)); }
    Status get_children(const std::string& dir, std::vector<std::string>* file) override {
        return _mem.get_children(_strip(dir), file);
    }
    Status iterate_dir(const std::string& dir, const std::function<bool(std::string_view)>& cb) override {
        return _mem.iterate_dir(_strip(dir), cb);
    }
    Status iterate_dir2(const std::string& dir, const std::function<bool(DirEntry)>& cb) override {
        return _mem.iterate_dir2(_strip(dir), cb);
    }
    Status delete_file(const std::string& path) override { return _mem.delete_file(_strip(path)); }
    Status create_dir(const std::string& dirname) override { return _mem.create_dir(_strip(dirname)); }
    Status create_dir_recursive(const std::string& dirname) override {
        return _mem.create_dir_recursive(_strip(dirname));
    }
    Status create_dir_if_missing(const std::string& dirname, bool* created) override {
        return _mem.create_dir_if_missing(_strip(dirname), created);
    }
    Status delete_dir(const std::string& dirname) override { return _mem.delete_dir(_strip(dirname)); }
    Status delete_dir_recursive(const std::string& dirname) override {
        return _mem.delete_dir_recursive(_strip(dirname));
    }
    Status sync_dir(const std::string& dirname) override { return _mem.sync_dir(_strip(dirname)); }
    StatusOr<bool> is_directory(const std::string& path) override { return _mem.is_directory(_strip(path)); }
    Status canonicalize(const std::string& path, std::string* file) override {
        return _mem.canonicalize(_strip(path), file);
    }
    StatusOr<uint64_t> get_file_size(const std::string& path) override { return _mem.get_file_size(_strip(path)); }
    StatusOr<uint64_t> get_file_modified_time(const std::string& path) override {
        return _mem.get_file_modified_time(_strip(path));
    }
    Status rename_file(const std::string& src, const std::string& target) override {
        return _mem.rename_file(_strip(src), _strip(target));
    }
    Status link_file(const std::string& old_path, const std::string& new_path) override {
        return _mem.link_file(_strip(old_path), _strip(new_path));
    }

    MemoryFileSystem& backing() { return _mem; }

private:
    std::string _strip(const std::string& path) const {
        if (path.rfind(_prefix, 0) == 0) {
            std::string rest = path.substr(_prefix.size());
            return rest.empty() ? "/" : rest;
        }
        return path;
    }

    std::string _prefix;
    MemoryFileSystem _mem;
};

TEST(PaimonSdkCompatTest, LoadLatestDataSchemaFromCustomDirectory) {
    MemoryFileSystem mem_fs;
    ASSERT_OK(mem_fs.create_dir("/custom_root"));
    ASSERT_OK(mem_fs.create_dir("/custom_root/schema"));
    ASSERT_OK(mem_fs.append_file(
            "/custom_root/schema/schema-0",
            R"({"version":3,"id":0,"fields":[{"id":0,"name":"id","type":"INT"}],"highestFieldId":0,"partitionKeys":[],"primaryKeys":[],"options":{},"timeMillis":1})"));
    ASSERT_OK(mem_fs.append_file(
            "/custom_root/schema/schema-1",
            R"({"version":3,"id":1,"fields":[{"id":0,"name":"id","type":"INT"},{"id":1,"name":"name","type":"STRING"}],"highestFieldId":1,"partitionKeys":[],"primaryKeys":["id"],"options":{"bucket":"2"},"timeMillis":2})"));

    auto paimon_fs = std::make_shared<PaimonFileSystem>(&mem_fs, DataCacheOptions{});
    auto result = paimon_compat::load_latest_data_schema(paimon_fs, "/custom_root/");
    ASSERT_TRUE(result.ok()) << result.status().ToString();
    ASSERT_NE(nullptr, result.value());
    EXPECT_EQ(1, result.value()->Id());
    EXPECT_EQ((std::vector<std::string>{"id", "name"}), result.value()->FieldNames());
    EXPECT_EQ((std::vector<std::string>{"id"}), result.value()->PrimaryKeys());
    EXPECT_EQ(2, result.value()->NumBuckets());
    auto arrow_schema = result.value()->GetArrowSchema();
    EXPECT_TRUE(arrow_schema.ok()) << arrow_schema.status().ToString();

    EXPECT_TRUE(paimon_compat::load_latest_data_schema(paimon_fs, "/missing_root").status().IsNotExist());
    EXPECT_TRUE(paimon_compat::load_latest_data_schema(nullptr, "/custom_root").status().IsInvalid());
    EXPECT_TRUE(paimon_compat::load_latest_data_schema(paimon_fs, "").status().IsInvalid());
}

TEST(PaimonSdkCompatTest, ScopedBlobViewFsRegistrationRoutesRemoteScheme) {
    OssSchemeMemoryFileSystem oss_fs("oss://test-bucket");
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods.db"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods.db/upstream"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods.db/upstream/schema"));
    ASSERT_OK(oss_fs.backing().append_file(
            "/warehouse/ods.db/upstream/schema/schema-0",
            R"({"version":3,"id":0,"fields":[{"id":0,"name":"k","type":"INT"}],"highestFieldId":0,"partitionKeys":[],"primaryKeys":[],"options":{},"timeMillis":1})"));

    auto paimon_fs = std::make_shared<PaimonFileSystem>(&oss_fs, DataCacheOptions{});
    std::map<std::string, std::string> captured_options;
    {
        paimon::ReadContextBuilder builder("oss://test-bucket/warehouse/app.db/downstream");
        builder.WithFileSystem(paimon_fs);
        paimon_compat::ScopedBlobViewFsRegistration registration;
        registration.register_fs(paimon_fs, &builder);
        ASSERT_NE(0U, registration.token());
        auto context = builder.Finish();
        ASSERT_TRUE(context.ok()) << context.status().ToString();
        captured_options = context.value()->GetOptions();

        // Simulate BlobViewLookup::LoadTableDescriptorChunk creating a dependency Catalog with
        // file_system=nullptr and routing an oss:// URI through ResolvingFileSystem -> StarRocks factory.
        auto factory_fs = paimon::FileSystemFactory::Get(
                "starrocks", "oss://test-bucket/warehouse/ods.db/upstream/schema/schema-0", captured_options);
        ASSERT_TRUE(factory_fs.ok()) << factory_fs.status().ToString();

        auto catalog = paimon::Catalog::Create("oss://test-bucket/warehouse", captured_options);
        ASSERT_TRUE(catalog.ok()) << catalog.status().ToString();
        auto upstream_schema = catalog.value()->LoadTableSchema(paimon::Identifier("ods", "upstream"));
        ASSERT_TRUE(upstream_schema.ok()) << upstream_schema.status().ToString();
        EXPECT_EQ((std::vector<std::string>{"k"}), upstream_schema.value()->FieldNames());

        // Calling register_fs again retires the previous token and issues a fresh one.
        const uint64_t first_token = registration.token();
        paimon::ReadContextBuilder builder2("oss://test-bucket/warehouse/app.db/downstream");
        registration.register_fs(paimon_fs, &builder2);
        EXPECT_NE(first_token, registration.token());
        auto expired_first = paimon::FileSystemFactory::Get("starrocks", "oss://test-bucket/warehouse/ods.db/upstream",
                                                            captured_options);
        EXPECT_TRUE(expired_first.status().IsInvalid());
        captured_options = builder2.Finish().value()->GetOptions();
    }

    // Out-of-scope registration invalidates the token cleanly.
    EXPECT_TRUE(paimon::FileSystemFactory::Get("starrocks", "oss://test-bucket/warehouse", captured_options)
                        .status()
                        .IsInvalid());
    EXPECT_TRUE(paimon::FileSystemFactory::Get("starrocks", "oss://test-bucket/warehouse", {}).status().IsInvalid());
    EXPECT_TRUE(paimon::FileSystemFactory::Get("starrocks", "oss://test-bucket/warehouse",
                                               {{"starrocks.paimon.fs.token", "not-a-number"}})
                        .status()
                        .IsInvalid());
}

} // namespace
} // namespace starrocks
