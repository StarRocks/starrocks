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
#include <paimon/fs/file_system.h>
#include <paimon/fs/file_system_factory.h>
#include <paimon/read_context.h>
#include <paimon/schema/schema.h>
#include <unistd.h>

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "cache/datacache.h"
#include "connector/hive/paimon/paimon_file_system.h"
#include "fs/fs_memory.h"

namespace starrocks {
namespace {

class ScopedTempDir {
public:
    explicit ScopedTempDir(const std::string& prefix)
            : _path(std::filesystem::temp_directory_path() / (prefix + "_" + std::to_string(getpid()))) {
        std::filesystem::remove_all(_path);
        std::filesystem::create_directories(_path);
    }

    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(_path, ec);
    }

    const std::filesystem::path& path() const { return _path; }

private:
    std::filesystem::path _path;
};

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
        auto st = _mem.get_file_modified_time(_strip(path));
        if (st.status().is_not_supported()) {
            RETURN_IF_ERROR(_mem.path_exists(_strip(path)));
            return uint64_t{1};
        }
        return st;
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
        const std::string downstream_path = "oss://test-bucket/warehouse/app.db/downstream";
        paimon::ReadContextBuilder builder(downstream_path);
        builder.WithFileSystem(paimon_fs);
        paimon_compat::ScopedBlobViewFsRegistration registration;
        registration.register_fs(paimon_fs, downstream_path, &builder);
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
        paimon::ReadContextBuilder builder2(downstream_path);
        registration.register_fs(paimon_fs, downstream_path, &builder2);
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

TEST(PaimonSdkCompatTest, ScopedBlobViewFsRegistrationResolvesNonDbHiveLocationAndDetectsAmbiguity) {
    OssSchemeMemoryFileSystem oss_fs("oss://test-bucket");
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods/upstream"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods/upstream/schema"));
    ASSERT_OK(oss_fs.backing().append_file(
            "/warehouse/ods/upstream/schema/schema-0",
            R"({"version":3,"id":0,"fields":[{"id":0,"name":"k","type":"INT"}],"highestFieldId":0,"partitionKeys":[],"primaryKeys":[],"options":{},"timeMillis":1})"));

    auto paimon_fs = std::make_shared<PaimonFileSystem>(&oss_fs, DataCacheOptions{});
    const std::string downstream_path = "oss://test-bucket/warehouse/ods/downstream";
    paimon::ReadContextBuilder builder(downstream_path);
    builder.WithFileSystem(paimon_fs);
    paimon_compat::ScopedBlobViewFsRegistration registration;
    registration.register_fs(paimon_fs, downstream_path, &builder);
    auto context = builder.Finish();
    ASSERT_TRUE(context.ok()) << context.status().ToString();
    auto captured_options = context.value()->GetOptions();

    auto catalog = paimon::Catalog::Create("oss://test-bucket/warehouse", captured_options);
    ASSERT_TRUE(catalog.ok()) << catalog.status().ToString();
    auto upstream_schema = catalog.value()->LoadTableSchema(paimon::Identifier("ods", "upstream"));
    ASSERT_TRUE(upstream_schema.ok()) << upstream_schema.status().ToString();
    EXPECT_EQ((std::vector<std::string>{"k"}), upstream_schema.value()->FieldNames());

    auto dfs_res = paimon::FileSystemFactory::Get(
            "starrocks", "oss://test-bucket/warehouse/ods.db/upstream/schema/schema-0", captured_options);
    ASSERT_TRUE(dfs_res.ok()) << dfs_res.status().ToString();
    auto dfs = std::move(dfs_res).value();

    const std::string virtual_schema = "oss://test-bucket/warehouse/ods.db/upstream/schema/schema-0";
    auto exists_res = dfs->Exists(virtual_schema);
    ASSERT_TRUE(exists_res.ok()) << exists_res.status().ToString();
    EXPECT_TRUE(exists_res.value());

    auto status_res = dfs->GetFileStatus(virtual_schema);
    ASSERT_TRUE(status_res.ok()) << status_res.status().ToString();
    EXPECT_EQ(virtual_schema, status_res.value().GetPath());

    std::vector<paimon::BasicFileStatus> basic_entries;
    ASSERT_TRUE(dfs->ListDir("oss://test-bucket/warehouse/ods.db/upstream/schema", &basic_entries).ok());
    ASSERT_EQ(1U, basic_entries.size());
    EXPECT_EQ(virtual_schema, basic_entries[0].GetPath());

    std::vector<paimon::FileStatus> full_entries;
    ASSERT_TRUE(dfs->ListFileStatus("oss://test-bucket/warehouse/ods.db/upstream/schema", &full_entries).ok());
    ASSERT_EQ(1U, full_entries.size());
    EXPECT_EQ(virtual_schema, full_entries[0].GetPath());

    auto in_by_path = dfs->Open(virtual_schema);
    ASSERT_TRUE(in_by_path.ok()) << in_by_path.status().ToString();
    EXPECT_TRUE(in_by_path.value()->Close().ok());

    auto in_by_status = dfs->Open(full_entries[0]);
    ASSERT_TRUE(in_by_status.ok()) << in_by_status.status().ToString();
    EXPECT_TRUE(in_by_status.value()->Close().ok());

    std::string content;
    EXPECT_TRUE(dfs->ReadFile(virtual_schema, &content).ok());
    EXPECT_NE(std::string::npos, content.find("\"name\":\"k\""));

    // Paths outside the registered warehouse (e.g., external blob URIs) pass through untouched.
    auto missing_outside = dfs->Exists("oss://test-bucket/external/blob.bin");
    ASSERT_TRUE(missing_outside.ok()) << missing_outside.status().ToString();
    EXPECT_FALSE(missing_outside.value());

    // Creating both ods.db/upstream and ods/upstream makes resolution ambiguous.
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods.db"));
    ASSERT_OK(oss_fs.backing().create_dir("/warehouse/ods.db/upstream"));
    paimon_compat::ScopedBlobViewFsRegistration ambig_reg;
    paimon::ReadContextBuilder ambig_builder(downstream_path);
    ambig_reg.register_fs(paimon_fs, downstream_path, &ambig_builder);
    auto ambig_opts = ambig_builder.Finish().value()->GetOptions();
    auto ambig_catalog = paimon::Catalog::Create("oss://test-bucket/warehouse", ambig_opts);
    ASSERT_TRUE(ambig_catalog.ok()) << ambig_catalog.status().ToString();
    auto ambig_res = ambig_catalog.value()->LoadTableSchema(paimon::Identifier("ods", "upstream"));
    EXPECT_TRUE(ambig_res.status().IsInvalid()) << ambig_res.status().ToString();
}

TEST(PaimonSdkCompatTest, TableRootFileSystemMapsPathsAndRejectsWrites) {
    ScopedTempDir temp("paimon_sdk_compat_table_root");
    const std::filesystem::path table_dir = temp.path() / "custom_root";
    const std::filesystem::path schema_file = table_dir / "schema" / "schema-0";

    FileSystem* local_fs = FileSystem::Default();
    ASSERT_OK(local_fs->create_dir_recursive((table_dir / "schema").string()));
    auto wf = local_fs->new_writable_file(schema_file.string());
    ASSERT_OK(wf.status());
    ASSERT_OK(wf.value()->append("schema-payload"));
    ASSERT_OK(wf.value()->close());

    auto paimon_fs = std::make_shared<PaimonFileSystem>(local_fs, DataCacheOptions{});
    auto root_fs = paimon_compat::create_table_root_file_system(paimon_fs, table_dir.string() + "/");
    ASSERT_NE(nullptr, root_fs);

    auto exists_root = root_fs->Exists("/_db.db/_tbl");
    ASSERT_TRUE(exists_root.ok()) << exists_root.status().ToString();
    EXPECT_TRUE(exists_root.value());

    auto exists_file = root_fs->Exists("/_db.db/_tbl/schema/schema-0");
    ASSERT_TRUE(exists_file.ok()) << exists_file.status().ToString();
    EXPECT_TRUE(exists_file.value());

    auto root_status_res = root_fs->GetFileStatus("/_db.db/_tbl");
    ASSERT_TRUE(root_status_res.ok()) << root_status_res.status().ToString();
    EXPECT_EQ("/_db.db/_tbl", root_status_res.value().GetPath());

    auto status_res = root_fs->GetFileStatus("/_db.db/_tbl/schema/schema-0");
    ASSERT_TRUE(status_res.ok()) << status_res.status().ToString();
    EXPECT_EQ("/_db.db/_tbl/schema/schema-0", status_res.value().GetPath());
    EXPECT_EQ(14U, status_res.value().GetLen());

    auto in_by_path = root_fs->Open("/_db.db/_tbl/schema/schema-0");
    ASSERT_TRUE(in_by_path.ok()) << in_by_path.status().ToString();
    EXPECT_TRUE(in_by_path.value()->Close().ok());

    auto in_by_status = root_fs->Open(status_res.value());
    ASSERT_TRUE(in_by_status.ok()) << in_by_status.status().ToString();
    EXPECT_TRUE(in_by_status.value()->Close().ok());

    std::vector<paimon::BasicFileStatus> basic_entries;
    EXPECT_TRUE(root_fs->ListDir("/_db.db/_tbl/schema", &basic_entries).ok());
    ASSERT_EQ(1U, basic_entries.size());
    EXPECT_EQ("/_db.db/_tbl/schema/schema-0", basic_entries[0].GetPath());

    std::vector<paimon::FileStatus> full_entries;
    EXPECT_TRUE(root_fs->ListFileStatus("/_db.db/_tbl/schema", &full_entries).ok());
    ASSERT_EQ(1U, full_entries.size());
    EXPECT_EQ("/_db.db/_tbl/schema/schema-0", full_entries[0].GetPath());

    auto in_by_list_status = root_fs->Open(full_entries[0]);
    ASSERT_TRUE(in_by_list_status.ok()) << in_by_list_status.status().ToString();
    EXPECT_TRUE(in_by_list_status.value()->Close().ok());

    std::string content;
    EXPECT_TRUE(root_fs->ReadFile("/_db.db/_tbl/schema/schema-0", &content).ok());
    EXPECT_EQ("schema-payload", content);

    auto slash_root_fs = paimon_compat::create_table_root_file_system(paimon_fs, "/");
    auto slash_exists = slash_root_fs->Exists("/_db.db/_tbl" + schema_file.string());
    ASSERT_TRUE(slash_exists.ok()) << slash_exists.status().ToString();
    EXPECT_TRUE(slash_exists.value());
    auto slash_root_status = slash_root_fs->GetFileStatus("/_db.db/_tbl");
    ASSERT_TRUE(slash_root_status.ok()) << slash_root_status.status().ToString();
    EXPECT_EQ("/_db.db/_tbl", slash_root_status.value().GetPath());
    auto slash_file_status = slash_root_fs->GetFileStatus("/_db.db/_tbl" + schema_file.string());
    ASSERT_TRUE(slash_file_status.ok()) << slash_file_status.status().ToString();
    EXPECT_EQ("/_db.db/_tbl" + schema_file.string(), slash_file_status.value().GetPath());

    EXPECT_TRUE(root_fs->Exists("/other/path").status().IsInvalid());
    EXPECT_TRUE(root_fs->Create("/_db.db/_tbl/file", true).status().IsNotImplemented());
    EXPECT_TRUE(root_fs->Mkdirs("/_db.db/_tbl/dir").IsNotImplemented());
    EXPECT_TRUE(root_fs->Rename("/_db.db/_tbl/a", "/_db.db/_tbl/b").IsNotImplemented());
    EXPECT_TRUE(root_fs->Delete("/_db.db/_tbl/a", false).IsNotImplemented());
    EXPECT_TRUE(root_fs->WriteFile("/_db.db/_tbl/a", "data", true).IsNotImplemented());
    EXPECT_TRUE(root_fs->AtomicStore("/_db.db/_tbl/a", "data").IsNotImplemented());
}

TEST(PaimonSdkCompatTest, DelegatingFileSystemForwardsAllOperationsAndHandlesExpiredTargets) {
    ScopedTempDir temp("paimon_sdk_compat_delegate");
    const std::string work_dir = (temp.path() / "work").string();
    FileSystem* local_fs = FileSystem::Default();
    ASSERT_OK(local_fs->create_dir_recursive(work_dir));
    auto wf = local_fs->new_writable_file(work_dir + "/f1.txt");
    ASSERT_OK(wf.status());
    ASSERT_OK(wf.value()->append("hello"));
    ASSERT_OK(wf.value()->close());

    auto paimon_fs = std::make_shared<PaimonFileSystem>(local_fs, DataCacheOptions{});

    paimon_compat::ScopedBlobViewFsRegistration registration;
    {
        paimon::ReadContextBuilder builder(work_dir);
        registration.register_fs(nullptr, work_dir, &builder);
        EXPECT_EQ(0U, registration.token());
        registration.register_fs(paimon_fs, work_dir, nullptr);
        EXPECT_EQ(0U, registration.token());
    }

    std::map<std::string, std::string> opts;
    {
        paimon::ReadContextBuilder builder(work_dir);
        registration.register_fs(paimon_fs, work_dir, &builder);
        ASSERT_NE(0U, registration.token());
        opts = builder.Finish().value()->GetOptions();
    }

    auto dfs_res = paimon::FileSystemFactory::Get("starrocks", work_dir, opts);
    ASSERT_TRUE(dfs_res.ok()) << dfs_res.status().ToString();
    auto dfs = std::move(dfs_res).value();

    auto exists_res = dfs->Exists(work_dir + "/f1.txt");
    ASSERT_TRUE(exists_res.ok()) << exists_res.status().ToString();
    EXPECT_TRUE(exists_res.value());

    auto fs_status = dfs->GetFileStatus(work_dir + "/f1.txt");
    ASSERT_TRUE(fs_status.ok()) << fs_status.status().ToString();
    EXPECT_EQ(5U, fs_status.value().GetLen());

    std::string content;
    EXPECT_TRUE(dfs->ReadFile(work_dir + "/f1.txt", &content).ok());
    EXPECT_EQ("hello", content);

    auto in1 = dfs->Open(work_dir + "/f1.txt");
    ASSERT_TRUE(in1.ok()) << in1.status().ToString();
    EXPECT_TRUE(in1.value()->Close().ok());

    auto in2 = dfs->Open(fs_status.value());
    ASSERT_TRUE(in2.ok()) << in2.status().ToString();
    EXPECT_TRUE(in2.value()->Close().ok());

    std::vector<paimon::BasicFileStatus> basic_entries;
    EXPECT_TRUE(dfs->ListDir(work_dir, &basic_entries).ok());
    EXPECT_EQ(1U, basic_entries.size());

    std::vector<paimon::FileStatus> full_entries;
    EXPECT_TRUE(dfs->ListFileStatus(work_dir, &full_entries).ok());
    EXPECT_EQ(1U, full_entries.size());

    EXPECT_TRUE(dfs->Mkdirs(work_dir + "/sub").IsNotImplemented());
    EXPECT_TRUE(dfs->Create(work_dir + "/f2.txt", true).status().IsNotImplemented());
    EXPECT_TRUE(dfs->WriteFile(work_dir + "/f2.txt", "data", true).IsNotImplemented());
    EXPECT_TRUE(dfs->AtomicStore(work_dir + "/f3.txt", "atomic").IsNotImplemented());
    EXPECT_TRUE(dfs->Rename(work_dir + "/f1.txt", work_dir + "/f1_renamed.txt").IsNotImplemented());
    EXPECT_TRUE(dfs->Delete(work_dir + "/f1.txt", false).IsNotImplemented());

    // Dropping the last strong FileSystem reference while registration stays in scope
    // should purge the expired weak_ptr entry and return Invalid on lookup.
    dfs.reset();
    paimon_fs.reset();
    auto expired_res = paimon::FileSystemFactory::Get("starrocks", work_dir, opts);
    EXPECT_TRUE(expired_res.status().IsInvalid());
}

} // namespace
} // namespace starrocks
