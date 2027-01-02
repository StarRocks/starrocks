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

#include <lance_rs_ffi.h>

#ifdef SR_LANCE_HAS_SCAN_OPTIONS

#include <atomic>
#include <cstdint>
#include <memory>

#include "gutil/ref_counted.h"

namespace starrocks {
class BlockCache;
class LocalDiskCacheEngine;
class RuntimeProfile;
class THdfsScanNode;
class TQueryOptions;

// The scanner and any detached Lance I/O share the callback context. It must
// never hold pointers into the query, its profile or the native reader.
class LanceDataCache final : public RefCountedThreadSafe<LanceDataCache> {
public:
    static scoped_refptr<LanceDataCache> create(const TQueryOptions& query, const THdfsScanNode& scan,
                                                BlockCache* blocks);
    SrLanceCache callbacks();
    void update_profile(RuntimeProfile* profile) const;

private:
    friend class RefCountedThreadSafe<LanceDataCache>;
    LanceDataCache(std::shared_ptr<LocalDiskCacheEngine> engine, const TQueryOptions& query, bool populate);
    ~LanceDataCache() = default;

    static bool read(void* context, SrLanceString key, uint8_t* out, size_t len) noexcept;
    static void write(void* context, SrLanceString key, const uint8_t* data, size_t len) noexcept;

    const std::shared_ptr<LocalDiskCacheEngine> _engine;
    const bool _populate;
    const bool _async;
    const int8_t _priority;
    const uint64_t _ttl;
    std::atomic<int64_t> _hit_bytes{0};
    std::atomic<int64_t> _miss_bytes{0};
    std::atomic<int64_t> _write_bytes{0};
    std::atomic<int64_t> _write_fail_bytes{0};
};
} // namespace starrocks

#endif // SR_LANCE_HAS_SCAN_OPTIONS
