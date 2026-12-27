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
constexpr std::string_view kDbSuffix = ".db";

std::string trim_trailing_slashes(std::string path) {
    while (path.size() > 1 && path.back() == '/') {
        path.pop_back();
    }
    return path;
}

std::string derive_warehouse_root(std::string_view table_path) {
    while (table_path.size() > 1 && table_path.back() == '/') {
        table_path.remove_suffix(1);
    }
    if (table_path.empty()) {
        return {};
    }
    size_t min_prefix = 0;
    if (const size_t scheme = table_path.find("://"); scheme != std::string_view::npos) {
        min_prefix = scheme + 3;
    } else if (table_path.front() == '/') {
        min_prefix = 1;
    }
    std::string_view cursor = table_path;
    for (int i = 0; i < 2; ++i) {
        while (cursor.size() > min_prefix && cursor.back() == '/') {
            cursor.remove_suffix(1);
        }
        if (cursor.size() <= min_prefix) {
            return {};
        }
        const size_t slash = cursor.rfind('/');
        if (slash == std::string_view::npos || slash < min_prefix) {
            return {};
        }
        cursor = cursor.substr(0, slash);
        while (cursor.size() > min_prefix && cursor.back() == '/') {
            cursor.remove_suffix(1);
        }
    }
    if (cursor.size() == min_prefix && min_prefix > 1) {
        // Bare scheme root like "oss://" without authority is not a valid warehouse path.
        return {};
    }
    return std::string(cursor);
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

// FileSystem wrapper used for BLOB View dependency reads.
// 1) Keeps a strong reference to the registered FileSystem for the duration of the lookup without
//    leaking ownership into paimon's FactoryCreator.
// 2) Preserves paimon-cpp 0.3.0's two-layout lookup (<warehouse>/<db>.db/<table> vs
//    <warehouse>/<db>/<table> with ambiguity check) for Hive databases whose LOCATION lacks ".db",
//    since 0.4.0's path-only FileSystemCatalog only constructs the ".db" layout.
class DelegatingFileSystem final : public paimon::FileSystem {
public:
    DelegatingFileSystem(std::shared_ptr<paimon::FileSystem> target, std::string warehouse)
            : _target(std::move(target)), _warehouse(trim_trailing_slashes(std::move(warehouse))) {}

    using paimon::FileSystem::Open;
    paimon::Result<std::unique_ptr<paimon::InputStream>> Open(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->Open(resolved.physical_path);
    }

    paimon::Result<std::unique_ptr<paimon::InputStream>> Open(const paimon::FileStatus& file_status) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(file_status.GetPath()));
        paimon::FileStatus mapped_status(std::move(resolved.physical_path), file_status.GetLen(), file_status.IsDir(),
                                         file_status.GetModificationTime());
        return _target->Open(mapped_status);
    }

    paimon::Result<std::unique_ptr<paimon::OutputStream>> Create(const std::string& path,
                                                                 bool overwrite) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->Create(resolved.physical_path, overwrite);
    }

    paimon::Status Mkdirs(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->Mkdirs(resolved.physical_path);
    }

    paimon::Status Rename(const std::string& src, const std::string& dst) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved_src, _resolve_path(src));
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved_dst, _resolve_path(dst));
        return _target->Rename(resolved_src.physical_path, resolved_dst.physical_path);
    }

    paimon::Status Delete(const std::string& path, bool recursive) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->Delete(resolved.physical_path, recursive);
    }

    paimon::Result<paimon::FileStatus> GetFileStatus(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        PAIMON_ASSIGN_OR_RAISE(paimon::FileStatus status, _target->GetFileStatus(resolved.physical_path));
        std::string restored = _to_virtual(status.GetPath(), resolved);
        return paimon::FileStatus(std::move(restored), status.GetLen(), status.IsDir(), status.GetModificationTime());
    }

    paimon::Status ListDir(const std::string& directory,
                           std::vector<paimon::BasicFileStatus>* file_status_list) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(directory));
        const size_t start = file_status_list != nullptr ? file_status_list->size() : 0;
        PAIMON_RETURN_NOT_OK(_target->ListDir(resolved.physical_path, file_status_list));
        _rewrite_list(file_status_list, start, resolved, [](const paimon::BasicFileStatus& entry, std::string vpath) {
            return paimon::BasicFileStatus(std::move(vpath), entry.IsDir());
        });
        return paimon::Status::OK();
    }

    paimon::Status ListFileStatus(const std::string& path,
                                  std::vector<paimon::FileStatus>* file_status_list) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        const size_t start = file_status_list != nullptr ? file_status_list->size() : 0;
        PAIMON_RETURN_NOT_OK(_target->ListFileStatus(resolved.physical_path, file_status_list));
        _rewrite_list(file_status_list, start, resolved, [](const paimon::FileStatus& entry, std::string vpath) {
            return paimon::FileStatus(std::move(vpath), entry.GetLen(), entry.IsDir(), entry.GetModificationTime());
        });
        return paimon::Status::OK();
    }

    paimon::Result<bool> Exists(const std::string& path) const override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->Exists(resolved.physical_path);
    }

    paimon::Status ReadFile(const std::string& path, std::string* content) override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->ReadFile(resolved.physical_path, content);
    }

    paimon::Status WriteFile(const std::string& path, const std::string& content, bool overwrite) override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->WriteFile(resolved.physical_path, content, overwrite);
    }

    paimon::Status AtomicStore(const std::string& path, const std::string& content) override {
        PAIMON_ASSIGN_OR_RAISE(ResolvedPath resolved, _resolve_path(path));
        return _target->AtomicStore(resolved.physical_path, content);
    }

private:
    enum class LayoutResolution { PRIMARY, FALLBACK, AMBIGUOUS };

    struct ResolvedPath {
        std::string physical_path;
        std::string virtual_root;
        std::string fallback_root;
    };

    paimon::Result<ResolvedPath> _resolve_path(const std::string& path) const {
        if (_warehouse.empty()) {
            return ResolvedPath{path, {}, {}};
        }
        std::string_view sv(path);
        const std::string_view prefix = _warehouse == "/" ? std::string_view("/") : std::string_view(_warehouse);
        std::string_view rel;
        if (_warehouse == "/") {
            if (sv.empty() || sv.front() != '/') {
                return ResolvedPath{path, {}, {}};
            }
            rel = sv.substr(1);
        } else {
            if (sv.size() <= prefix.size() || sv.substr(0, prefix.size()) != prefix || sv[prefix.size()] != '/') {
                return ResolvedPath{path, {}, {}};
            }
            rel = sv.substr(prefix.size() + 1);
        }
        const size_t slash1 = rel.find('/');
        if (slash1 == std::string_view::npos) {
            return ResolvedPath{path, {}, {}};
        }
        std::string_view db_dir = rel.substr(0, slash1);
        if (db_dir.size() <= kDbSuffix.size() || db_dir.substr(db_dir.size() - kDbSuffix.size()) != kDbSuffix) {
            return ResolvedPath{path, {}, {}};
        }
        std::string_view after_db = rel.substr(slash1 + 1);
        const size_t slash2 = after_db.find('/');
        std::string_view table_name = slash2 == std::string_view::npos ? after_db : after_db.substr(0, slash2);
        if (table_name.empty() || table_name == "." || table_name == "..") {
            return ResolvedPath{path, {}, {}};
        }
        std::string_view suffix = slash2 == std::string_view::npos ? std::string_view{} : after_db.substr(slash2);
        std::string warehouse_sep = _warehouse == "/" ? std::string("/") : _warehouse + "/";
        std::string virtual_root = warehouse_sep + std::string(db_dir) + "/" + std::string(table_name);
        std::string_view db_name = db_dir.substr(0, db_dir.size() - kDbSuffix.size());
        std::string fallback_root = warehouse_sep + std::string(db_name) + "/" + std::string(table_name);

        LayoutResolution layout;
        bool has_cached = false;
        {
            std::lock_guard<std::mutex> lock(_cache_mutex);
            if (auto it = _layout_cache.find(virtual_root); it != _layout_cache.end()) {
                layout = it->second;
                has_cached = true;
            }
        }
        if (!has_cached) {
            PAIMON_ASSIGN_OR_RAISE(bool primary_exists, _target->Exists(virtual_root));
            PAIMON_ASSIGN_OR_RAISE(bool fallback_exists, _target->Exists(fallback_root));
            if (primary_exists && fallback_exists) {
                std::lock_guard<std::mutex> lock(_cache_mutex);
                _layout_cache[virtual_root] = LayoutResolution::AMBIGUOUS;
                return paimon::Status::Invalid(
                        fmt::format("Ambiguous table path: both table path {} and fallback table path {} exist",
                                    virtual_root, fallback_root));
            }
            if (!primary_exists && !fallback_exists) {
                return ResolvedPath{path, {}, {}};
            }
            layout = primary_exists ? LayoutResolution::PRIMARY : LayoutResolution::FALLBACK;
            std::lock_guard<std::mutex> lock(_cache_mutex);
            _layout_cache[virtual_root] = layout;
        }
        if (layout == LayoutResolution::AMBIGUOUS) {
            return paimon::Status::Invalid(
                    fmt::format("Ambiguous table path: both table path {} and fallback table path {} exist",
                                virtual_root, fallback_root));
        }
        if (layout == LayoutResolution::PRIMARY) {
            return ResolvedPath{path, {}, {}};
        }
        return ResolvedPath{fallback_root + std::string(suffix), std::move(virtual_root), std::move(fallback_root)};
    }

    static std::string _to_virtual(const std::string& physical_path, const ResolvedPath& resolved) {
        if (resolved.fallback_root.empty()) {
            return physical_path;
        }
        std::string_view trimmed = physical_path;
        while (trimmed.size() > 1 && trimmed.back() == '/') {
            trimmed.remove_suffix(1);
        }
        if (trimmed == resolved.fallback_root) {
            return resolved.virtual_root;
        }
        if (trimmed.size() > resolved.fallback_root.size() &&
            trimmed.substr(0, resolved.fallback_root.size()) == resolved.fallback_root &&
            trimmed[resolved.fallback_root.size()] == '/') {
            return resolved.virtual_root + std::string(trimmed.substr(resolved.fallback_root.size()));
        }
        return physical_path;
    }

    template <typename Entry, typename RebuildFn>
    static void _rewrite_list(std::vector<Entry>* list, size_t start, const ResolvedPath& resolved,
                              RebuildFn&& rebuild) {
        if (list == nullptr || resolved.fallback_root.empty()) {
            return;
        }
        for (size_t i = start; i < list->size(); ++i) {
            std::string vpath = _to_virtual((*list)[i].GetPath(), resolved);
            if (vpath != (*list)[i].GetPath()) {
                (*list)[i] = rebuild((*list)[i], std::move(vpath));
            }
        }
    }

    std::shared_ptr<paimon::FileSystem> _target;
    std::string _warehouse;
    mutable std::mutex _cache_mutex;
    mutable std::unordered_map<std::string, LayoutResolution> _layout_cache;
};

struct RegisteredFsEntry {
    std::weak_ptr<paimon::FileSystem> fs;
    std::string warehouse;
};

struct FsRegistry {
    std::mutex mutex;
    std::unordered_map<uint64_t, RegisteredFsEntry> entries;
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
        std::string warehouse;
        {
            auto& reg = fs_registry();
            std::lock_guard<std::mutex> lock(reg.mutex);
            auto entry = reg.entries.find(token);
            if (entry != reg.entries.end()) {
                target = entry->second.fs.lock();
                if (!target) {
                    reg.entries.erase(entry);
                } else {
                    warehouse = entry->second.warehouse;
                }
            }
        }
        if (!target) {
            return paimon::Status::Invalid(
                    fmt::format("Expired or unknown Paimon FileSystem token '{}' for '{}'", raw, path));
        }
        return std::make_unique<DelegatingFileSystem>(std::move(target), std::move(warehouse));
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
                                               std::string_view table_path, paimon::ReadContextBuilder* builder) {
    reset();
    if (!fs || builder == nullptr) {
        return;
    }
    ensure_factory_registered();
    auto& reg = fs_registry();
    const uint64_t token = reg.next_token.fetch_add(1, std::memory_order_relaxed);
    std::string warehouse = derive_warehouse_root(table_path);
    {
        std::lock_guard<std::mutex> lock(reg.mutex);
        reg.entries.emplace(token, RegisteredFsEntry{fs, std::move(warehouse)});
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
