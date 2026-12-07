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
//   https://github.com/apache/incubator-doris/blob/master/be/src/util/brpc_stub_cache.h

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

#include <memory>
#include <mutex>
#include <vector>

#include "base/brpc/brpc.h"
#include "base/concurrency/spinlock.h"
#include "base/network/network_util.h"
#include "base/time/time.h"
#include "common/brpc/internal_service_recoverable_stub.h"
#include "common/bthread_timer.h"
#include "common/logging.h"
#include "common/statusor.h"
#include "gen_cpp/Types_types.h" // TNetworkAddress

#ifndef __APPLE__
#include "common/brpc/lake_service_recoverable_stub.h"
#endif

namespace starrocks {

class MetricRegistry;

constexpr int TIMER_TASK_RUNNING = 1;

template <typename StubCacheT>
class FailedChannelResetTask;

template <typename StubCacheT>
class EndpointCleanupTask : public BthreadTimerTask {
public:
    // ttl_seconds is the cache-wide expire window (config::brpc_stub_expire_s).
    EndpointCleanupTask(StubCacheT* cache, const butil::EndPoint& endpoint, int64_t ttl_seconds)
            : _cache(cache), _endpoint(endpoint), _ttl_seconds(ttl_seconds) {}
    // The actual cleanup/renewal decision must run while the cache's _lock is held so
    // that _stopping and _deadline are observed atomically with the cache state.
    void Run() override {
        std::lock_guard<SpinLock> l(_cache->_lock);
        if (_cache->_stopping) {
            return;
        }
        // Make sure this task is still the authoritative cleanup task for the
        // endpoint before rescheduling. If shutdown() cleared the cache or a new
        // entry was created for the same endpoint, this task is stale and must
        // not schedule anything.
        if (!_cache->is_cleanup_task_owner_locked(_endpoint, this)) {
            return;
        }
        int64_t now_us = butil::gettimeofday_us();
        if (now_us >= _deadline) {
            // Only evict once no caller outside the cache still references the entry. A caller may hold the
            // StubPool for a long time without going through the cache again; evicting it then would let a later
            // lookup create a second pool, and a second set of connections, for the same endpoint. While it is
            // still referenced, extend the window and reschedule instead of evicting.
            if (!_cache->is_cached_entry_in_use_locked(_endpoint)) {
                LOG(INFO) << "cleanup brpc stub, endpoint:" << _endpoint << ", idle for " << (now_us - _deadline) / 1000
                          << "ms past deadline";
                _cache->_stub_map.erase(_endpoint);
                return;
            }
            _deadline = now_us + _ttl_seconds * 1000 * 1000;
        }
        auto new_task = std::make_shared<EndpointCleanupTask<StubCacheT>>(_cache, _endpoint, _ttl_seconds);
        new_task->_deadline = _deadline;
        if (!_cache->replace_cleanup_task_locked(_endpoint, new_task)) {
            return;
        }
        timespec tm = butil::microseconds_to_timespec(_deadline);
        auto status = _cache->_timer->schedule(new_task.get(), tm);
        if (!status.ok()) {
            LOG(WARNING) << "Failed to reschedule brpc cleanup task: " << _endpoint;
            // Drop the entry; the next get_*_stub() will recreate it with a fresh task.
            _cache->_stub_map.erase(_endpoint);
        }
    }

    // Reset the absolute deadline (in butil::gettimeofday_us() units) used by the next
    // Run() invocation to decide between evict and reschedule. Caller must hold the
    // cache lock.
    void renew_deadline_locked(int64_t new_deadline) { _deadline = new_deadline; }
    int64_t deadline_locked() const { return _deadline; }

private:
    StubCacheT* _cache;
    butil::EndPoint _endpoint;
    // Absolute deadline (in butil::gettimeofday_us() units) used to decide whether a
    // firing task should evict the stub or simply reschedule itself. Read/written only
    // under the cache's _lock, so it does not need to be atomic.
    int64_t _deadline{0};
    int64_t _ttl_seconds{0};
};

class BrpcStubCache {
public:
    struct StubSelection {
        std::shared_ptr<PInternalService_RecoverableStub> stub;
        bool created_on_contention = false;
        bool selected_at_connection_limit = false;
    };

    // StubPool stores all stubs of one endpoint. The client in a BE process keeps up to
    // brpc_max_connections_per_server single connections to each server; they are created by the first few
    // accesses and reused afterwards.
    struct StubPool {
        StubPool();
        ~StubPool();
        std::shared_ptr<PInternalService_RecoverableStub> get_or_create(const butil::EndPoint& endpoint);
        StatusOr<StubSelection> acquire_least_loaded(const butil::EndPoint& endpoint);
        std::vector<std::shared_ptr<PInternalService_RecoverableStub>> snapshot_stubs();

        std::shared_ptr<PInternalService_RecoverableStub> _create_stub_locked(const butil::EndPoint& endpoint);

        // Protects _stubs and the cursors. A caller can hold the pool outside the cache, so the cache lock, which
        // only protects the map and the cleanup tasks, does not cover them.
        std::mutex _mutex;
        std::vector<std::shared_ptr<PInternalService_RecoverableStub>> _stubs;
        // Round-robin cursor for get_or_create(). Kept separate from the least-loaded cursor below so that
        // least-loaded selection (used by exchange sinks) does not perturb the even distribution that
        // get_or_create()'s callers rely on when brpc_max_connections_per_server > 1.
        int64_t _last_selected_idx = -1;
        // Rotation cursor for acquire_least_loaded(), used to break ties between equally-idle stubs.
        int64_t _last_least_loaded_idx = -1;
        std::shared_ptr<EndpointCleanupTask<BrpcStubCache>> _cleanup_task;
    };

    explicit BrpcStubCache(BthreadTimer* timer, MetricRegistry* metrics = nullptr);
    ~BrpcStubCache();

    std::shared_ptr<PInternalService_RecoverableStub> get_stub(const butil::EndPoint& endpoint);
    std::shared_ptr<PInternalService_RecoverableStub> get_stub(const TNetworkAddress& taddr);
    std::shared_ptr<PInternalService_RecoverableStub> get_stub(const std::string& host, int port);
    StatusOr<StubSelection> acquire_least_loaded_stub(const butil::EndPoint& endpoint);

    // Returns the StubPool of an endpoint, creating it and scheduling its cleanup task if absent, and renews its
    // expiry deadline. Takes the cache lock. A caller that sends many RPCs to the same endpoint can hold the pool
    // and pick stubs from it directly, without taking the cache lock for each RPC.
    std::shared_ptr<StubPool> get_or_create_pool(const butil::EndPoint& endpoint);

private:
    friend class EndpointCleanupTask<BrpcStubCache>;
    friend class FailedChannelResetTask<BrpcStubCache>;

    template <typename CacheT, typename ExtractFn>
    friend void wait_clean_tasks_terminate(CacheT* cache, ExtractFn extract);

    template <typename CacheT>
    friend void reset_state_for_rebind(CacheT* cache, BthreadTimer* timer);

    bool is_cleanup_task_owner_locked(const butil::EndPoint& endpoint,
                                      const EndpointCleanupTask<BrpcStubCache>* task) const {
        auto pool = _stub_map.seek(endpoint);
        return pool != nullptr && (*pool)->_cleanup_task.get() == task;
    }

    // True while a caller outside the cache still holds the StubPool (the map itself holds one reference). The
    // cleanup task keeps such a pool in the map, so callers to the same endpoint keep sharing it, and evicts it only
    // after the last outside reference is dropped.
    bool is_cached_entry_in_use_locked(const butil::EndPoint& endpoint) const {
        auto pool = _stub_map.seek(endpoint);
        return pool != nullptr && pool->use_count() > 1;
    }

    bool replace_cleanup_task_locked(const butil::EndPoint& endpoint,
                                     std::shared_ptr<EndpointCleanupTask<BrpcStubCache>> task);

    void reset_failed_channels();

    struct Metrics;

    SpinLock _lock;
    butil::FlatMap<butil::EndPoint, std::shared_ptr<StubPool>> _stub_map;
    BthreadTimer* _timer;
    std::unique_ptr<Metrics> _metrics;
    bool _stopping{false};
    std::shared_ptr<FailedChannelResetTask<BrpcStubCache>> _channel_reset_task;
};

class HttpBrpcStubCache {
public:
    HttpBrpcStubCache(const HttpBrpcStubCache&) = delete;
    HttpBrpcStubCache& operator=(const HttpBrpcStubCache&) = delete;

    static void initialize(BthreadTimer* timer);
    static HttpBrpcStubCache* getInstance();
    StatusOr<std::shared_ptr<PInternalService_RecoverableStub>> get_http_stub(const TNetworkAddress& taddr);
    void shutdown();

private:
    explicit HttpBrpcStubCache(BthreadTimer* timer);
    ~HttpBrpcStubCache();
    void bind_timer(BthreadTimer* timer);
    friend class EndpointCleanupTask<HttpBrpcStubCache>;

    template <typename CacheT, typename ExtractFn>
    friend void wait_clean_tasks_terminate(CacheT* cache, ExtractFn extract);

    template <typename CacheT>
    friend void reset_state_for_rebind(CacheT* cache, BthreadTimer* timer);

    bool is_cleanup_task_owner_locked(const butil::EndPoint& endpoint,
                                      const EndpointCleanupTask<HttpBrpcStubCache>* task) const {
        auto entry = _stub_map.seek(endpoint);
        return entry != nullptr && entry->cleanup_task.get() == task;
    }

    // HTTP stub entries are never held outside the map, so they follow pure idle-TTL eviction.
    bool is_cached_entry_in_use_locked(const butil::EndPoint&) const { return false; }

    bool replace_cleanup_task_locked(const butil::EndPoint& endpoint,
                                     std::shared_ptr<EndpointCleanupTask<HttpBrpcStubCache>> task);

    struct StubEntry {
        std::shared_ptr<PInternalService_RecoverableStub> stub;
        std::shared_ptr<EndpointCleanupTask<HttpBrpcStubCache>> cleanup_task;
    };

    SpinLock _lock;
    butil::FlatMap<butil::EndPoint, StubEntry> _stub_map;
    BthreadTimer* _timer;
    bool _stopping{false};
};

#ifndef __APPLE__
class LakeServiceBrpcStubCache {
public:
    LakeServiceBrpcStubCache(const LakeServiceBrpcStubCache&) = delete;
    LakeServiceBrpcStubCache& operator=(const LakeServiceBrpcStubCache&) = delete;

    static void initialize(BthreadTimer* timer);
    static LakeServiceBrpcStubCache* getInstance();
    StatusOr<std::shared_ptr<starrocks::LakeService_RecoverableStub>> get_stub(const std::string& host, int port);
    void shutdown();

private:
    explicit LakeServiceBrpcStubCache(BthreadTimer* timer);
    ~LakeServiceBrpcStubCache();
    void bind_timer(BthreadTimer* timer);
    friend class EndpointCleanupTask<LakeServiceBrpcStubCache>;
    friend class FailedChannelResetTask<LakeServiceBrpcStubCache>;

    template <typename CacheT, typename ExtractFn>
    friend void wait_clean_tasks_terminate(CacheT* cache, ExtractFn extract);

    template <typename CacheT>
    friend void reset_state_for_rebind(CacheT* cache, BthreadTimer* timer);

    bool is_cleanup_task_owner_locked(const butil::EndPoint& endpoint,
                                      const EndpointCleanupTask<LakeServiceBrpcStubCache>* task) const {
        auto entry = _stub_map.seek(endpoint);
        return entry != nullptr && entry->cleanup_task.get() == task;
    }

    // Lake stub entries are never held outside the map, so they follow pure idle-TTL eviction.
    bool is_cached_entry_in_use_locked(const butil::EndPoint&) const { return false; }

    bool replace_cleanup_task_locked(const butil::EndPoint& endpoint,
                                     std::shared_ptr<EndpointCleanupTask<LakeServiceBrpcStubCache>> task);

    void reset_failed_channels();

    struct StubEntry {
        std::shared_ptr<LakeService_RecoverableStub> stub;
        std::shared_ptr<EndpointCleanupTask<LakeServiceBrpcStubCache>> cleanup_task;
    };

    SpinLock _lock;
    butil::FlatMap<butil::EndPoint, StubEntry> _stub_map;
    BthreadTimer* _timer;
    bool _stopping{false};
    std::shared_ptr<FailedChannelResetTask<LakeServiceBrpcStubCache>> _channel_reset_task;
};
#endif

} // namespace starrocks
