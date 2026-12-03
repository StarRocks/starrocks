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

#include <fmt/format.h>
#include <paimon/catalog/catalog.h>
#include <paimon/catalog/identifier.h>
#include <paimon/defs.h>
#include <paimon/factories/factory_creator.h>
#include <paimon/fs/file_system.h>
#include <paimon/fs/file_system_factory.h>
#include <paimon/read_context.h>
#include <paimon/schema/schema.h>
#include <paimon/status.h>

#include <atomic>
#include <charconv>
#include <mutex>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

namespace starrocks::paimon_compat {
namespace {

constexpr const char* kVirtualWarehouse = "/";
constexpr const char* kVirtualDb = "_db";
constexpr const char* kVirtualTable = "_tbl";
constexpr std::string_view kVirtualPrefix = "/_db.db/_tbl";

constexpr const char* kStarRocksFsIdentifier = "starrocks";
constexpr const char* kStarRocksFsTokenOption = "starrocks.paimon.fs.token";

std::string trim_trailing_slashes(std::string path) {
    while (path.size() > 1 && path.back() == '/') {
        path.pop_back();
    }
    return path;
}

// Read-only FileSystem wrapper that maps virtual "/_db.db/_tbl[/...]" paths onto the caller's
// physical table location so FileSystemCatalog::LoadTableSchema() works for non-catalog layouts.
class TableRootFileSystem final : public paimon::FileSystem {
public:
    TableRootFileSystem(std::shared_ptr<paimon::FileSystem> base, std::string table_location)
            : _base(std::move(base)), _table_location(trim_trailing_slashes(std::move(table_location))) {}

    using paimon::FileSystem::Open;
    paimon::Result<std::unique_ptr<paimon::InputStream>> Open(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(path));
        return _base->Open(mapped);
    }

    paimon::Result<std::unique_ptr<paimon::InputStream>> Open(const paimon::FileStatus& file_status) const override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(file_status.GetPath()));
        paimon::FileStatus mapped_status(std::move(mapped), file_status.GetLen(), file_status.IsDir(),
                                         file_status.GetModificationTime());
        return _base->Open(mapped_status);
    }

    paimon::Result<std::unique_ptr<paimon::OutputStream>> Create(const std::string&, bool) const override {
        return paimon::Status::NotImplemented("TableRootFileSystem is read-only");
    }

    paimon::Status Mkdirs(const std::string&) const override {
        return paimon::Status::NotImplemented("TableRootFileSystem is read-only");
    }

    paimon::Status Rename(const std::string&, const std::string&) const override {
        return paimon::Status::NotImplemented("TableRootFileSystem is read-only");
    }

    paimon::Status Delete(const std::string&, bool) const override {
        return paimon::Status::NotImplemented("TableRootFileSystem is read-only");
    }

    paimon::Result<paimon::FileStatus> GetFileStatus(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(path));
        PAIMON_ASSIGN_OR_RAISE(paimon::FileStatus status, _base->GetFileStatus(mapped));
        PAIMON_ASSIGN_OR_RAISE(std::string virtual_path, _to_virtual(status.GetPath()));
        return paimon::FileStatus(std::move(virtual_path), status.GetLen(), status.IsDir(),
                                  status.GetModificationTime());
    }

    paimon::Status ListDir(const std::string& directory,
                           std::vector<paimon::BasicFileStatus>* file_status_list) const override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(directory));
        const size_t start = file_status_list != nullptr ? file_status_list->size() : 0;
        PAIMON_RETURN_NOT_OK(_base->ListDir(mapped, file_status_list));
        return _rewrite_list(file_status_list, start, [](const paimon::BasicFileStatus& entry, std::string vpath) {
            return paimon::BasicFileStatus(std::move(vpath), entry.IsDir());
        });
    }

    paimon::Status ListFileStatus(const std::string& path,
                                  std::vector<paimon::FileStatus>* file_status_list) const override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(path));
        const size_t start = file_status_list != nullptr ? file_status_list->size() : 0;
        PAIMON_RETURN_NOT_OK(_base->ListFileStatus(mapped, file_status_list));
        return _rewrite_list(file_status_list, start, [](const paimon::FileStatus& entry, std::string vpath) {
            return paimon::FileStatus(std::move(vpath), entry.GetLen(), entry.IsDir(), entry.GetModificationTime());
        });
    }

    paimon::Result<bool> Exists(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(path));
        return _base->Exists(mapped);
    }

    paimon::Status ReadFile(const std::string& path, std::string* content) override {
        PAIMON_ASSIGN_OR_RAISE(std::string mapped, _rewrite(path));
        return _base->ReadFile(mapped, content);
    }

    paimon::Status WriteFile(const std::string&, const std::string&, bool) override {
        return paimon::Status::NotImplemented("TableRootFileSystem is read-only");
    }

    paimon::Status AtomicStore(const std::string&, const std::string&) override {
        return paimon::Status::NotImplemented("TableRootFileSystem is read-only");
    }

private:
    paimon::Result<std::string> _rewrite(std::string_view path) const {
        if (path == kVirtualPrefix) {
            return _table_location;
        }
        if (path.size() > kVirtualPrefix.size() && path.substr(0, kVirtualPrefix.size()) == kVirtualPrefix &&
            path[kVirtualPrefix.size()] == '/') {
            std::string_view suffix = path.substr(kVirtualPrefix.size());
            if (_table_location == "/") {
                return std::string(suffix);
            }
            return std::string(_table_location) + std::string(suffix);
        }
        return paimon::Status::Invalid(fmt::format("Unexpected virtual table path: {}", path));
    }

    paimon::Result<std::string> _to_virtual(std::string_view physical_path) const {
        std::string_view trimmed = physical_path;
        while (trimmed.size() > 1 && trimmed.back() == '/') {
            trimmed.remove_suffix(1);
        }
        if (trimmed == _table_location) {
            return std::string(kVirtualPrefix);
        }
        const std::string_view prefix = _table_location == "/" ? std::string_view{} : std::string_view(_table_location);
        if (trimmed.size() > prefix.size() && trimmed.substr(0, prefix.size()) == prefix &&
            trimmed[prefix.size()] == '/') {
            return std::string(kVirtualPrefix) + std::string(trimmed.substr(prefix.size()));
        }
        return paimon::Status::Invalid(fmt::format("Unexpected physical table path: {}", physical_path));
    }

    template <typename Entry, typename RebuildFn>
    paimon::Status _rewrite_list(std::vector<Entry>* list, size_t start, RebuildFn&& rebuild) const {
        for (size_t i = start; i < list->size(); ++i) {
            auto virtual_res = _to_virtual((*list)[i].GetPath());
            if (!virtual_res.ok()) {
                list->resize(start);
                return virtual_res.status();
            }
            (*list)[i] = rebuild((*list)[i], std::move(virtual_res).value());
        }
        return paimon::Status::OK();
    }

    std::shared_ptr<paimon::FileSystem> _base;
    std::string _table_location;
};

// Lightweight wrapper that keeps a strong reference to the registered FileSystem for the duration
// of a dependency reader lookup without leaking ownership into paimon's FactoryCreator.
class DelegatingFileSystem final : public paimon::FileSystem {
public:
    explicit DelegatingFileSystem(std::shared_ptr<paimon::FileSystem> target) : _target(std::move(target)) {}

    using paimon::FileSystem::Open;
    paimon::Result<std::unique_ptr<paimon::InputStream>> Open(const std::string& path) const override {
        return _target->Open(path);
    }

    paimon::Result<std::unique_ptr<paimon::InputStream>> Open(const paimon::FileStatus& file_status) const override {
        return _target->Open(file_status);
    }

    paimon::Result<std::unique_ptr<paimon::OutputStream>> Create(const std::string& path,
                                                                 bool overwrite) const override {
        return _target->Create(path, overwrite);
    }

    paimon::Status Mkdirs(const std::string& path) const override { return _target->Mkdirs(path); }

    paimon::Status Rename(const std::string& src, const std::string& dst) const override {
        return _target->Rename(src, dst);
    }

    paimon::Status Delete(const std::string& path, bool recursive) const override {
        return _target->Delete(path, recursive);
    }

    paimon::Result<paimon::FileStatus> GetFileStatus(const std::string& path) const override {
        return _target->GetFileStatus(path);
    }

    paimon::Status ListDir(const std::string& directory,
                           std::vector<paimon::BasicFileStatus>* file_status_list) const override {
        return _target->ListDir(directory, file_status_list);
    }

    paimon::Status ListFileStatus(const std::string& path,
                                  std::vector<paimon::FileStatus>* file_status_list) const override {
        return _target->ListFileStatus(path, file_status_list);
    }

    paimon::Result<bool> Exists(const std::string& path) const override { return _target->Exists(path); }

    paimon::Status ReadFile(const std::string& path, std::string* content) override {
        return _target->ReadFile(path, content);
    }

    paimon::Status WriteFile(const std::string& path, const std::string& content, bool overwrite) override {
        return _target->WriteFile(path, content, overwrite);
    }

    paimon::Status AtomicStore(const std::string& path, const std::string& content) override {
        return _target->AtomicStore(path, content);
    }

private:
    std::shared_ptr<paimon::FileSystem> _target;
};

struct FsRegistry {
    std::mutex mutex;
    std::unordered_map<uint64_t, std::weak_ptr<paimon::FileSystem>> entries;
    std::atomic<uint64_t> next_token{1};
};

FsRegistry& fs_registry() {
    static auto* registry = new FsRegistry();
    return *registry;
}

class StarRocksPaimonFileSystemFactory final : public paimon::FileSystemFactory {
public:
    const char* Identifier() const override { return kStarRocksFsIdentifier; }

    paimon::Result<std::unique_ptr<paimon::FileSystem>> Create(
            const std::string& path, const std::map<std::string, std::string>& options) const override {
        auto it = options.find(kStarRocksFsTokenOption);
        if (it == options.end() || it->second.empty()) {
            return paimon::Status::Invalid(
                    fmt::format("Missing '{}' option when opening '{}'", kStarRocksFsTokenOption, path));
        }
        uint64_t token = 0;
        const std::string& raw = it->second;
        const auto [ptr, ec] = std::from_chars(raw.data(), raw.data() + raw.size(), token);
        if (ec != std::errc{} || ptr != raw.data() + raw.size() || token == 0) {
            return paimon::Status::Invalid(fmt::format("Invalid '{}' token '{}'", kStarRocksFsTokenOption, raw));
        }
        std::shared_ptr<paimon::FileSystem> target;
        {
            auto& reg = fs_registry();
            std::lock_guard<std::mutex> lock(reg.mutex);
            auto entry = reg.entries.find(token);
            if (entry != reg.entries.end()) {
                target = entry->second.lock();
                if (!target) {
                    reg.entries.erase(entry);
                }
            }
        }
        if (!target) {
            return paimon::Status::Invalid(
                    fmt::format("Expired or unknown Paimon FileSystem token '{}' for '{}'", raw, path));
        }
        return std::make_unique<DelegatingFileSystem>(std::move(target));
    }
};

void ensure_factory_registered() {
    static std::once_flag once;
    std::call_once(once, []() {
        auto* factory = new StarRocksPaimonFileSystemFactory();
        paimon::FactoryCreator::GetInstance()->Register(factory->Identifier(), factory);
    });
}

} // namespace

std::shared_ptr<paimon::FileSystem> create_table_root_file_system(std::shared_ptr<paimon::FileSystem> base,
                                                                  std::string table_location) {
    return std::make_shared<TableRootFileSystem>(std::move(base), std::move(table_location));
}

paimon::Result<std::shared_ptr<paimon::DataSchema>> load_latest_data_schema(
        const std::shared_ptr<paimon::FileSystem>& fs, const std::string& table_location) {
    if (!fs) {
        return paimon::Status::Invalid("Paimon file system is null when loading table schema");
    }
    if (table_location.empty()) {
        return paimon::Status::Invalid("Paimon table location is empty when loading table schema");
    }
    auto mapped_fs = create_table_root_file_system(fs, table_location);
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::Catalog> catalog,
                           paimon::Catalog::Create(kVirtualWarehouse, {}, std::move(mapped_fs)));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::Schema> schema,
                           catalog->LoadTableSchema(paimon::Identifier(kVirtualDb, kVirtualTable)));
    auto data_schema = std::dynamic_pointer_cast<paimon::DataSchema>(schema);
    if (!data_schema) {
        return paimon::Status::NotImplemented("Paimon sink target is not a data table");
    }
    return data_schema;
}

ScopedBlobViewFsRegistration::~ScopedBlobViewFsRegistration() {
    reset();
}

void ScopedBlobViewFsRegistration::register_fs(const std::shared_ptr<paimon::FileSystem>& fs,
                                               paimon::ReadContextBuilder* builder) {
    reset();
    if (!fs || builder == nullptr) {
        return;
    }
    ensure_factory_registered();
    auto& reg = fs_registry();
    const uint64_t token = reg.next_token.fetch_add(1, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lock(reg.mutex);
        reg.entries.emplace(token, fs);
    }
    _token = token;
    builder->AddOption(paimon::Options::FILE_SYSTEM, kStarRocksFsIdentifier);
    builder->AddOption(kStarRocksFsTokenOption, std::to_string(token));
}

void ScopedBlobViewFsRegistration::reset() noexcept {
    if (_token == 0) {
        return;
    }
    auto& reg = fs_registry();
    std::lock_guard<std::mutex> lock(reg.mutex);
    reg.entries.erase(_token);
    _token = 0;
}

} // namespace starrocks::paimon_compat
