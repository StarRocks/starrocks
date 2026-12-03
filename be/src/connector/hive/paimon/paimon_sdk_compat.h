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

#pragma once

#include <paimon/result.h>

#include <cstdint>
#include <memory>
#include <string>

namespace paimon {
class DataSchema;
class FileSystem;
class ReadContextBuilder;
} // namespace paimon

namespace starrocks::paimon_compat {

// paimon-cpp 0.4.0 compatibility helpers.
// Each helper isolates a gap introduced in upstream paimon-cpp 0.4.0 and is intended to be
// removed once upstream paimon-cpp (target: 0.5.0) restores native support.

// paimon-cpp 0.4.0 workaround: Table::Create(fs, table_path, identifier) was removed in 0.4.0
// without exposing a direct path-based schema loader in public headers. This maps a virtual
// FileSystemCatalog table root onto `table_location` so Catalog::LoadTableSchema() runs
// SchemaManager::Latest() against arbitrary physical locations (HMS/DLF/REST/external tables).
std::shared_ptr<paimon::FileSystem> create_table_root_file_system(std::shared_ptr<paimon::FileSystem> base,
                                                                  std::string table_location);
paimon::Result<std::shared_ptr<paimon::DataSchema>> load_latest_data_schema(
        const std::shared_ptr<paimon::FileSystem>& fs, const std::string& table_location);

// paimon-cpp 0.4.0 workaround: BlobViewLookup::LoadTableDescriptorChunk() instantiates its
// upstream dependency catalog with file_system=nullptr even in path-only (!catalog) reads, causing
// remote tables (OSS/S3/HDFS) to fall back to LocalFileSystem. Register a StarRocks
// FileSystemFactory and bind a scoped per-scanner token via ReadContext options so
// ResolvingFileSystem routes upstream table I/O back through the scanner's PaimonFileSystem.
class ScopedBlobViewFsRegistration {
public:
    ScopedBlobViewFsRegistration() = default;
    ~ScopedBlobViewFsRegistration();

    ScopedBlobViewFsRegistration(const ScopedBlobViewFsRegistration&) = delete;
    ScopedBlobViewFsRegistration& operator=(const ScopedBlobViewFsRegistration&) = delete;

    // Register `fs` for this scan lifetime and configure `builder` to route dependency reads to it.
    void register_fs(const std::shared_ptr<paimon::FileSystem>& fs, paimon::ReadContextBuilder* builder);
    void reset() noexcept;

    uint64_t token() const { return _token; }

private:
    uint64_t _token = 0;
};

} // namespace starrocks::paimon_compat
