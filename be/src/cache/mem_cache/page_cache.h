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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/page_cache.h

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

#pragma once

#include <string>
#include <utility>

#include "base/metrics.h"
#include "cache/mem_cache/local_mem_cache_engine.h"

namespace starrocks {

class PageCacheHandle;
class MemTracker;
class StoragePageCache;
struct MemCacheWriteOptions;

// Page cache min size is 256MB
static constexpr int64_t kcacheMinSize = 268435456;

// What a cached page is for. The page footer cannot tell: the body pages of zone map, bloom filter and bitmap
// indexes are written as DATA_PAGE too, and a lookup happens before the footer is read. So the reader says it.
enum class PageCacheKind : uint8_t {
    // Column data pages of internal tables and Parquet files.
    DATA = 0,
    // Index and dictionary pages of internal tables.
    INDEX = 1,
};

struct StoragePageCacheMetrics {
    static std::atomic<size_t> returned_page_handle_count;
    static std::atomic<size_t> released_page_handle_count;
};

class PageCacheMetrics {
public:
    static PageCacheMetrics* instance();

    void install(MetricRegistry* registry, StoragePageCache* cache);

    METRIC_DEFINE_UINT_GAUGE(page_cache_lookup_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_UINT_GAUGE(page_cache_hit_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_UINT_GAUGE(page_cache_insert_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_UINT_GAUGE(page_cache_insert_evict_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_UINT_GAUGE(page_cache_release_evict_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_UINT_GAUGE(page_cache_evict_unused_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_UINT_GAUGE(page_cache_capacity, MetricUnit::BYTES);
    METRIC_DEFINE_UINT_GAUGE(page_cache_pinned_count, MetricUnit::BYTES);

    // Broken down by PageCacheKind. Parquet footers and residency probes belong to no kind, so the kinds add up to
    // less than the totals above.
    METRIC_DEFINE_INT_COUNTER(page_cache_data_lookup_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_COUNTER(page_cache_data_hit_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_GAUGE(page_cache_data_bytes, MetricUnit::BYTES);
    METRIC_DEFINE_INT_COUNTER(page_cache_index_lookup_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_COUNTER(page_cache_index_hit_count, MetricUnit::OPERATIONS);
    METRIC_DEFINE_INT_GAUGE(page_cache_index_bytes, MetricUnit::BYTES);

    void record_lookup(PageCacheKind kind, bool hit);
    void add_bytes(PageCacheKind kind, int64_t delta);

private:
    PageCacheMetrics() = default;

    void _set_cache(StoragePageCache* cache) { _cache = cache; }
    void _update_lookup_count();
    void _update_hit_count();
    void _update_insert_count();
    void _update_insert_evict_count();
    void _update_release_evict_count();
    void _update_evict_unused_count();
    void _update_capacity();
    void _update_pinned_count();

    MetricRegistry* _registry = nullptr;
    StoragePageCache* _cache = nullptr;
};

// Wrapper around Cache, and used for cache page of column datas in Segment.
// TODO(zc): We should add some metric to see cache hit/miss rate.
class StoragePageCache {
public:
    StoragePageCache() = default;
    virtual ~StoragePageCache() = default;

    void init_metrics(MetricRegistry* metrics = nullptr);

    // Return global instance.
    // Client should call create_global_cache before.
    static StoragePageCache* instance();

    StoragePageCache(LocalMemCacheEngine* cache_engine) : _cache(cache_engine), _initialized(true) {}

    void init(LocalMemCacheEngine* cache_engine) {
        _cache = cache_engine;
        _initialized.store(true, std::memory_order_relaxed);
    }

    // Lookup the given page in the cache.
    //
    // If the page is found, the cache entry will be written into handle.
    // PageCacheHandle will release cache entry to cache when it
    // destructs.
    //
    // Return true if entry is found, otherwise return false.
    bool lookup(const std::string& key, PageCacheHandle* handle);

    // Same, for a page read: also counted under its kind.
    bool lookup(const std::string& key, PageCacheHandle* handle, PageCacheKind kind);

    // Whether the page is cached, for a caller that only decides whether to prefetch it and does not read it now.
    bool contains(const std::string& key) const { return _cache->exist(key); }

    // Insert a page with key into this cache.
    // Given handle will be set to valid reference.
    // This function is thread-safe, and when two clients insert two same key
    // concurrently, this function can assure that only one page is cached.
    // The in_memory page will have higher priority.
    Status insert(const std::string& key, std::vector<uint8_t>* data, const MemCacheWriteOptions& opts,
                  PageCacheHandle* handle, PageCacheKind kind = PageCacheKind::DATA);

    Status insert(const std::string& key, void* data, int64_t size, MemCacheDeleter deleter,
                  const MemCacheWriteOptions& opts, PageCacheHandle* handle);

    size_t memory_usage() const { return _cache->mem_usage(); }

    void set_capacity(size_t capacity);

    size_t get_capacity() const;

    uint64_t get_lookup_count() const;

    uint64_t get_hit_count() const;

    uint64_t get_insert_count() const;

    uint64_t get_insert_evict_count() const;

    uint64_t get_release_evict_count() const;

    uint64_t get_evict_unused_count() const;

    bool adjust_capacity(int64_t delta, size_t min_capacity = 0);

    void prune();

    bool is_initialized() const { return _initialized.load(std::memory_order_relaxed); }
    bool available() const { return is_initialized() && _cache->mem_cache_available(); }

    // get the number of pinned pages in the page cache
    // used for metrics
    size_t get_pinned_count() const;

private:
    LocalMemCacheEngine* _cache = nullptr;
    std::atomic<bool> _initialized = false;
};

// A handle for StoragePageCache entry. This class make it easy to handle
// Cache entry. Users don't need to release the obtained cache entry. This
// class will release the cache entry when it is destroyed.
class PageCacheHandle {
public:
    PageCacheHandle() = default;
    PageCacheHandle(LocalMemCacheEngine* cache, MemCacheHandle* handle) : _cache(cache), _handle(handle) {}

    // Don't allow copy and assign
    PageCacheHandle(const PageCacheHandle&) = delete;
    const PageCacheHandle& operator=(const PageCacheHandle&) = delete;

    ~PageCacheHandle() {
        if (_handle != nullptr) {
            StoragePageCacheMetrics::released_page_handle_count++;
            _cache->release(_handle);
        }
    }

    PageCacheHandle(PageCacheHandle&& other) noexcept {
        // we can use std::exchange if we switch c++14 on
        std::swap(_cache, other._cache);
        std::swap(_handle, other._handle);
    }

    PageCacheHandle& operator=(PageCacheHandle&& other) noexcept {
        std::swap(_cache, other._cache);
        std::swap(_handle, other._handle);
        return *this;
    }

    LocalMemCacheEngine* cache() const { return _cache; }
    const void* data() const { return _cache->value(_handle); }

private:
    LocalMemCacheEngine* _cache = nullptr;
    MemCacheHandle* _handle = nullptr;
};

} // namespace starrocks
