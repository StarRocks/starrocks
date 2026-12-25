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

#include "connector/lance/lance_data_cache.h"

#ifdef SR_LANCE_HAS_SCAN_OPTIONS

#include <string>
#include <utility>

#include "cache/data_cache_hit_rate_counter.hpp"
#include "cache/disk_cache/block_cache.h"
#include "common/runtime_profile.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gutil/strings/escaping.h"

namespace starrocks {
namespace {
std::string cache_key(SrLanceString key) {
    // Only the digest supplied by the FFI is visible to DataCache and its logs.
    return "lance/" + strings::b2a_hex(key.data, static_cast<int>(key.len));
}
} // namespace

scoped_refptr<LanceDataCache> LanceDataCache::create(const TQueryOptions& query, const THdfsScanNode& scan,
                                                     BlockCache* blocks) {
    if (!query.__isset.enable_scan_datacache || !query.enable_scan_datacache || blocks == nullptr ||
        !blocks->available()) {
        return nullptr;
    }
    bool populate = query.__isset.enable_populate_datacache && query.enable_populate_datacache;
    if (scan.__isset.datacache_options && scan.datacache_options.__isset.enable_populate_datacache) {
        populate = scan.datacache_options.enable_populate_datacache;
    }
    return new LanceDataCache(blocks->local_cache(), query, populate);
}

LanceDataCache::LanceDataCache(std::shared_ptr<LocalDiskCacheEngine> engine, const TQueryOptions& query, bool populate)
        : _engine(std::move(engine)),
          _populate(populate),
          _async(query.__isset.enable_datacache_async_populate_mode && query.enable_datacache_async_populate_mode),
          _priority(query.__isset.datacache_priority ? query.datacache_priority : 0),
          _ttl(query.__isset.datacache_ttl_seconds && query.datacache_ttl_seconds > 0 ? query.datacache_ttl_seconds
                                                                                      : 0) {}

SrLanceCache LanceDataCache::callbacks() {
    return {.context = this,
            .retain = [](void* context) noexcept { static_cast<LanceDataCache*>(context)->AddRef(); },
            .release = [](void* context) noexcept { static_cast<LanceDataCache*>(context)->Release(); },
            .read = read,
            .write = _populate ? write : nullptr};
}

bool LanceDataCache::read(void* context, SrLanceString key, uint8_t* out, size_t len) noexcept {
    auto* cache = static_cast<LanceDataCache*>(context);
    try {
        IOBuffer buffer;
        DiskCacheReadOptions options;
        if (cache->_engine->available() && cache->_engine->read(cache_key(key), 0, len, &buffer, &options).ok() &&
            buffer.size() == len && buffer.copy_to(out, len) == len) {
            cache->_hit_bytes.fetch_add(len, std::memory_order_relaxed);
            return true;
        }
    } catch (...) {
        // Cache failures are misses. Never propagate a C++ exception across the ABI.
    }
    cache->_miss_bytes.fetch_add(len, std::memory_order_relaxed);
    return false;
}

void LanceDataCache::write(void* context, SrLanceString key, const uint8_t* data, size_t len) noexcept {
    auto* cache = static_cast<LanceDataCache*>(context);
    try {
        // Copy before returning to Rust. An asynchronous write can outlive the source buffer.
        IOBuffer buffer;
        DiskCacheWriteOptions options;
        options.priority = cache->_priority;
        options.ttl_seconds = cache->_ttl;
        options.async = cache->_async;
        if (cache->_engine->available() && buffer.raw_buf().append(data, len) == 0 &&
            cache->_engine->write(cache_key(key), buffer, &options).ok()) {
            cache->_write_bytes.fetch_add(len, std::memory_order_relaxed);
            return;
        }
    } catch (...) {
        // Population is best effort. The SDK already has the requested bytes.
    }
    cache->_write_fail_bytes.fetch_add(len, std::memory_order_relaxed);
}

void LanceDataCache::update_profile(RuntimeProfile* profile) const {
    const auto hits = _hit_bytes.load(std::memory_order_relaxed);
    const auto misses = _miss_bytes.load(std::memory_order_relaxed);
    DataCacheHitRateCounter::instance()->update_block_cache_stat(hits, misses);
    if (profile != nullptr) {
        COUNTER_UPDATE(ADD_COUNTER(profile, "DataCacheReadBytes", TUnit::BYTES), hits);
        COUNTER_UPDATE(ADD_COUNTER(profile, "DataCacheMissBytes", TUnit::BYTES), misses);
        COUNTER_UPDATE(ADD_COUNTER(profile, "DataCacheWriteBytes", TUnit::BYTES), _write_bytes.load());
        COUNTER_UPDATE(ADD_COUNTER(profile, "DataCacheWriteFailBytes", TUnit::BYTES), _write_fail_bytes.load());
    }
}
} // namespace starrocks

#endif // SR_LANCE_HAS_SCAN_OPTIONS
