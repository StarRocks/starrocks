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

#include "common/brpc/brpc_stub_cache.h"

#include <algorithm>
#include <atomic>
#include <limits>

#include "base/concurrency/stopwatch.hpp"
#include "base/failpoint/fail_point.h"
#include "base/metrics.h"
#include "base/time/time.h"
#include "common/config_exec_flow_fwd.h"
#include "common/config_network_fwd.h"
#include "common/config_rpc_client_fwd.h"
#include "gen_cpp/internal_service.pb.h"
#ifndef __APPLE__
#include "gen_cpp/lake_service.pb.h"
#endif

namespace starrocks {

DEFINE_FAIL_POINT(brpc_stub_cache_create_stub_failed);

namespace {

const char* const kBrpcEndpointStubCountMetric = "brpc_endpoint_stub_count";
constexpr int64_t kSlowStubPoolLockWaitMs = 100;
constexpr int64_t kSlowStubPoolLockWarningIntervalMs = 60 * MILLIS_PER_SEC;
constexpr uint64_t kNanosecondsPerMillisecond = NANOS_PER_SEC / MILLIS_PER_SEC;

bool should_log_slow_stub_pool_lock_wait() {
    static std::atomic<int64_t> last_warning_ms{-kSlowStubPoolLockWarningIntervalMs};
    const int64_t now_ms = MonotonicMillis();
    int64_t previous_warning_ms = last_warning_ms.load(std::memory_order_relaxed);
    if (now_ms - previous_warning_ms < kSlowStubPoolLockWarningIntervalMs) {
        return false;
    }
    return last_warning_ms.compare_exchange_strong(previous_warning_ms, now_ms, std::memory_order_relaxed);
}

template <typename Cache>
Cache*& singleton_cache() {
    static Cache* cache = nullptr;
    return cache;
}

template <typename Cache>
std::mutex& singleton_cache_mutex() {
    static std::mutex mutex;
    return mutex;
}

inline int64_t absolute_deadline_us(int64_t ttl_seconds) {
    return butil::gettimeofday_us() + ttl_seconds * 1000 * 1000;
}

// brpc_failed_channel_reset_interval_s is mutable, and a value <= 0 disables the reset. While it's disabled,
// FailedChannelResetTask still wakes up at this interval, only to read the config, so that setting it back to a
// positive value takes effect without restarting the BE.
constexpr int64_t kDisabledChannelResetPollIntervalS = 10;
} // namespace

bool brpc_least_loaded_selection_enabled() {
    return config::brpc_connection_type == "single" && config::brpc_max_connections_per_server > 1;
}

template <typename CacheT, typename ExtractFn>
void wait_clean_tasks_terminate(CacheT* cache, ExtractFn extract) {
    std::vector<std::shared_ptr<EndpointCleanupTask<CacheT>>> tasks;
    BthreadTimer* timer = nullptr;
    {
        std::lock_guard<SpinLock> l(cache->_lock);
        cache->_stopping = true;
        timer = cache->_timer;
        cache->_timer = nullptr;
        for (auto& stub : cache->_stub_map) {
            tasks.push_back(extract(stub.second));
        }
        cache->_stub_map.clear();
    }
    if (timer != nullptr) {
        for (auto& task : tasks) {
            task->unschedule_and_join(timer);
        }
    }
}

template <typename CacheT>
void reset_state_for_rebind(CacheT* cache, BthreadTimer* timer) {
    DCHECK(timer != nullptr);
    std::lock_guard<SpinLock> l(cache->_lock);
    DCHECK(cache->_stub_map.empty() || cache->_timer == timer);
    cache->_stopping = false;
    cache->_timer = timer;
}

template <typename CacheT>
class FailedChannelResetTask : public BthreadTimerTask {
public:
    static void start(CacheT* cache) {
        std::lock_guard<SpinLock> l(cache->_lock);
        if (cache->_timer != nullptr && cache->_channel_reset_task == nullptr) {
            schedule_locked(cache);
        }
    }

    static void stop(CacheT* cache) {
        std::shared_ptr<FailedChannelResetTask<CacheT>> task;
        BthreadTimer* timer = nullptr;
        {
            std::lock_guard<SpinLock> l(cache->_lock);
            task = std::move(cache->_channel_reset_task);
            timer = cache->_timer;
        }
        if (task != nullptr && timer != nullptr) {
            task->unschedule_and_join(timer);
        }
    }

    explicit FailedChannelResetTask(CacheT* cache) : _cache(cache) {}

    void Run() override {
        if (config::brpc_failed_channel_reset_interval_s > 0) {
            _cache->reset_failed_channels();
        }
        std::lock_guard<SpinLock> l(_cache->_lock);
        if (_cache->_stopping || _cache->_channel_reset_task.get() != this) {
            return;
        }
        schedule_locked(_cache);
    }

private:
    static void schedule_locked(CacheT* cache) {
        const int64_t interval_s = config::brpc_failed_channel_reset_interval_s;
        auto task = std::make_shared<FailedChannelResetTask<CacheT>>(cache);
        timespec tm = butil::seconds_from_now(interval_s > 0 ? interval_s : kDisabledChannelResetPollIntervalS);
        auto status = cache->_timer->schedule(task.get(), tm);
        if (!status.ok()) {
            LOG(WARNING) << "Failed to schedule brpc failed channel reset task, failed brpc channels won't be reset "
                            "until BE restarts: "
                         << status;
            cache->_channel_reset_task.reset();
            return;
        }
        cache->_channel_reset_task = std::move(task);
    }

    CacheT* _cache;
};

struct BrpcStubCache::Metrics {
    Metrics(MetricRegistry* metric_registry, BrpcStubCache* cache) : registry(metric_registry), cache(cache) {
        DCHECK(registry != nullptr);
        registry->register_metric(kBrpcEndpointStubCountMetric, &brpc_endpoint_stub_count);
        registry->register_hook(kBrpcEndpointStubCountMetric, [this] {
            std::lock_guard<SpinLock> l(this->cache->_lock);
            brpc_endpoint_stub_count.set_value(this->cache->_stub_map.size());
        });
    }

    ~Metrics() {
        registry->deregister_hook(kBrpcEndpointStubCountMetric);
        brpc_endpoint_stub_count.hide();
    }

    MetricRegistry* registry;
    BrpcStubCache* cache;
    UIntGauge brpc_endpoint_stub_count{MetricUnit::NOUNIT};
};

BrpcStubCache::BrpcStubCache(BthreadTimer* timer, MetricRegistry* metric_registry) : _timer(timer) {
    _stub_map.init(239);
    if (metric_registry != nullptr) {
        _metrics = std::make_unique<Metrics>(metric_registry, this);
    }
    FailedChannelResetTask<BrpcStubCache>::start(this);
}

BrpcStubCache::~BrpcStubCache() {
    _metrics.reset();
    FailedChannelResetTask<BrpcStubCache>::stop(this);
    wait_clean_tasks_terminate(this, [](const std::shared_ptr<StubPool>& pool) { return pool->_cleanup_task; });
}

void BrpcStubCache::reset_failed_channels() {
    std::vector<std::pair<butil::EndPoint, std::shared_ptr<StubPool>>> pools;
    {
        std::lock_guard<SpinLock> l(_lock);
        pools.reserve(_stub_map.size());
        for (auto& entry : _stub_map) {
            pools.emplace_back(entry.first, entry.second);
        }
    }
    // Snapshot each pool without holding the cache lock, then reset outside both locks.
    for (const auto& [endpoint, pool] : pools) {
        const auto stubs = pool->snapshot_stubs();
        size_t num_reset = 0;
        for (const auto& stub : stubs) {
            if (stub->reset_channel_if_failed()) {
                ++num_reset;
            }
        }
        if (num_reset > 0) {
            LOG(INFO) << "reset " << num_reset << " of " << stubs.size()
                      << " brpc stubs whose connection failed, endpoint:" << endpoint;
        }
    }
}

bool BrpcStubCache::replace_cleanup_task_locked(const butil::EndPoint& endpoint,
                                                std::shared_ptr<EndpointCleanupTask<BrpcStubCache>> task) {
    auto pool = _stub_map.seek(endpoint);
    if (pool != nullptr) {
        (*pool)->_cleanup_task = std::move(task);
        return true;
    }
    return false;
}

std::shared_ptr<BrpcStubCache::StubPool> BrpcStubCache::get_or_create_pool(const butil::EndPoint& endpoint) {
    std::lock_guard<SpinLock> l(_lock);

    auto stub_pool = _stub_map.seek(endpoint);
    if (stub_pool == nullptr) {
        auto new_pool = std::make_shared<StubPool>();
        new_pool->_cleanup_task =
                std::make_shared<EndpointCleanupTask<BrpcStubCache>>(this, endpoint, config::brpc_stub_expire_s);
        new_pool->_cleanup_task->renew_deadline_locked(absolute_deadline_us(config::brpc_stub_expire_s));
        _stub_map.insert(endpoint, new_pool);
        stub_pool = _stub_map.seek(endpoint);

        timespec tm = butil::microseconds_to_timespec((*stub_pool)->_cleanup_task->deadline_locked());
        auto status = _timer->schedule((*stub_pool)->_cleanup_task.get(), tm);
        if (!status.ok()) {
            LOG(WARNING) << "Failed to schedule brpc cleanup task: " << endpoint;
            _stub_map.erase(endpoint);
            return new_pool;
        }
    } else {
        (*stub_pool)->_cleanup_task->renew_deadline_locked(absolute_deadline_us(config::brpc_stub_expire_s));
    }

    return *stub_pool;
}

std::shared_ptr<PInternalService_RecoverableStub> BrpcStubCache::get_stub(const butil::EndPoint& endpoint) {
    return get_or_create_pool(endpoint)->get_or_create(endpoint);
}

std::shared_ptr<PInternalService_RecoverableStub> BrpcStubCache::get_stub(const TNetworkAddress& taddr) {
    return get_stub(taddr.hostname, taddr.port);
}

std::shared_ptr<PInternalService_RecoverableStub> BrpcStubCache::get_stub(const std::string& host, int port) {
    butil::EndPoint endpoint;
    std::string realhost;
    std::string brpc_url;
    realhost = host;
    if (!is_valid_ip(host)) {
        Status status = hostname_to_ip(host, realhost);
        if (!status.ok()) {
            LOG(WARNING) << "failed to get ip from host:" << status.to_string();
            return nullptr;
        }
    }
    brpc_url = get_host_port(realhost, port);
    if (str2endpoint(brpc_url.c_str(), &endpoint)) {
        LOG(WARNING) << "unknown endpoint, host=" << host;
        return nullptr;
    }
    return get_stub(endpoint);
}

StatusOr<BrpcStubCache::StubSelection> BrpcStubCache::acquire_least_loaded_stub(const butil::EndPoint& endpoint,
                                                                                int64_t payload_bytes) {
    if (!brpc_least_loaded_selection_enabled()) {
        return Status::NotSupported(
                "dynamic bRPC stub selection requires connection_type=single and brpc_max_connections_per_server > 1");
    }
    return get_or_create_pool(endpoint)->acquire_least_loaded(endpoint, payload_bytes);
}

BrpcStubCache::StubPool::StubPool() {
    _stubs.reserve(config::brpc_max_connections_per_server);
}

BrpcStubCache::StubPool::~StubPool() {
    _stubs.clear();
    _cleanup_task.reset();
}

std::vector<std::shared_ptr<PInternalService_RecoverableStub>> BrpcStubCache::StubPool::snapshot_stubs() {
    std::lock_guard l(_mutex);
    return _stubs;
}

std::shared_ptr<PInternalService_RecoverableStub> BrpcStubCache::StubPool::get_or_create(
        const butil::EndPoint& endpoint) {
    std::lock_guard l(_mutex);
    if (UNLIKELY(_stubs.size() < config::brpc_max_connections_per_server)) {
        auto stub = _create_stub_locked(endpoint);
        if (stub != nullptr) {
            _last_selected_idx = static_cast<int64_t>(_stubs.size()) - 1;
        }
        return stub;
    }
    if (++_last_selected_idx >= static_cast<int64_t>(_stubs.size())) {
        _last_selected_idx = 0;
    }
    return _stubs[static_cast<size_t>(_last_selected_idx)];
}

std::shared_ptr<PInternalService_RecoverableStub> BrpcStubCache::StubPool::_create_stub_locked(
        const butil::EndPoint& endpoint) {
    FAIL_POINT_TRIGGER_RETURN(brpc_stub_cache_create_stub_failed, nullptr);
    auto stub = std::make_shared<PInternalService_RecoverableStub>(endpoint, "", static_cast<int64_t>(_stubs.size()));
    if (!stub->reset_channel().ok()) {
        return nullptr;
    }
    _stubs.push_back(stub);
    return stub;
}

StatusOr<BrpcStubCache::StubSelection> BrpcStubCache::StubPool::acquire_least_loaded(const butil::EndPoint& endpoint,
                                                                                     int64_t payload_bytes) {
    MonotonicStopWatch lock_wait;
    lock_wait.start();
    auto selection = [&]() -> StatusOr<StubSelection> {
        std::unique_lock l(_mutex);
        lock_wait.stop();
        const size_t size = _stubs.size();
        size_t selected = 0;
        int64_t minimum = std::numeric_limits<int64_t>::max();
        const int64_t batch_bytes = std::max<int64_t>(config::max_transmit_batched_bytes, 1);
        if (size > 0) {
            const size_t start = static_cast<size_t>(_last_least_loaded_idx + 1) % size;
            for (size_t offset = 0; offset < size; ++offset) {
                const size_t index = (start + offset) % size;
                const int64_t in_flight = _stubs[index]->num_in_flight_rpcs();
                if (in_flight == 0) {
                    _last_least_loaded_idx = static_cast<int64_t>(index);
                    return StubSelection{.reservation = _stubs[index]->reserve_rpc(payload_bytes)};
                }
                const int64_t load = in_flight + _stubs[index]->num_in_flight_payload_bytes() / batch_bytes;
                if (load < minimum) {
                    minimum = load;
                    selected = index;
                }
            }
        }

        const bool at_connection_limit = size >= config::brpc_max_connections_per_server;
        if (!at_connection_limit) {
            auto stub = _create_stub_locked(endpoint);
            if (stub != nullptr) {
                _last_least_loaded_idx = static_cast<int64_t>(size);
                return StubSelection{.reservation = stub->reserve_rpc(payload_bytes),
                                     .created_on_contention = size > 0};
            }
            LOG(WARNING) << "Failed to create bRPC stub on contention for endpoint: " << endpoint;
        }

        if (_stubs.empty()) {
            return Status::ServiceUnavailable("empty bRPC stub pool");
        }
        // If no idle stub exists and the pool cannot grow, reuse the least-loaded busy stub.
        _last_least_loaded_idx = static_cast<int64_t>(selected);
        return StubSelection{.reservation = _stubs[selected]->reserve_rpc(payload_bytes),
                             .selected_at_connection_limit = at_connection_limit};
    }();

    const int64_t lock_wait_ms = static_cast<int64_t>(lock_wait.elapsed_time() / kNanosecondsPerMillisecond);
    if (lock_wait_ms > kSlowStubPoolLockWaitMs && should_log_slow_stub_pool_lock_wait()) {
        LOG(WARNING) << "Waited " << lock_wait_ms << " ms acquiring bRPC stub pool mutex for endpoint: " << endpoint;
    }
    return selection;
}

void HttpBrpcStubCache::initialize(BthreadTimer* timer) {
    DCHECK(timer != nullptr);
    std::lock_guard<std::mutex> l(singleton_cache_mutex<HttpBrpcStubCache>());
    auto*& cache = singleton_cache<HttpBrpcStubCache>();
    if (cache == nullptr) {
        cache = new HttpBrpcStubCache(timer);
        return;
    }
    cache->bind_timer(timer);
}

HttpBrpcStubCache* HttpBrpcStubCache::getInstance() {
    return singleton_cache<HttpBrpcStubCache>();
}

HttpBrpcStubCache::HttpBrpcStubCache(BthreadTimer* timer) : _timer(timer) {
    _stub_map.init(500);
}

HttpBrpcStubCache::~HttpBrpcStubCache() {
    shutdown();
}

void HttpBrpcStubCache::bind_timer(BthreadTimer* timer) {
    reset_state_for_rebind(this, timer);
}

void HttpBrpcStubCache::shutdown() {
    wait_clean_tasks_terminate(this, [](const StubEntry& entry) { return entry.cleanup_task; });
}

bool HttpBrpcStubCache::replace_cleanup_task_locked(const butil::EndPoint& endpoint,
                                                    std::shared_ptr<EndpointCleanupTask<HttpBrpcStubCache>> task) {
    auto entry = _stub_map.seek(endpoint);
    if (entry != nullptr) {
        entry->cleanup_task = std::move(task);
        return true;
    }
    return false;
}

StatusOr<std::shared_ptr<PInternalService_RecoverableStub>> HttpBrpcStubCache::get_http_stub(
        const TNetworkAddress& taddr) {
    butil::EndPoint endpoint;
    std::string realhost;
    std::string brpc_url;
    realhost = taddr.hostname;
    if (!is_valid_ip(taddr.hostname)) {
        Status status = hostname_to_ip(taddr.hostname, realhost);
        if (!status.ok()) {
            LOG(WARNING) << "failed to get ip from host:" << status.to_string();
            return nullptr;
        }
    }
    brpc_url = get_host_port(realhost, taddr.port);
    if (str2endpoint(brpc_url.c_str(), &endpoint)) {
        return Status::RuntimeError("unknown endpoint, host = " + taddr.hostname);
    }
    // get is exist
    std::lock_guard<SpinLock> l(_lock);
    if (_timer == nullptr) {
        return Status::ServiceUnavailable("HttpBrpcStubCache is not initialized");
    }

    auto stub_pair_ptr = _stub_map.seek(endpoint);
    if (stub_pair_ptr == nullptr) {
        // create
        auto new_task =
                std::make_shared<EndpointCleanupTask<HttpBrpcStubCache>>(this, endpoint, config::brpc_stub_expire_s);
        auto stub = std::make_shared<PInternalService_RecoverableStub>(endpoint, "http");
        if (!stub->reset_channel().ok()) {
            return Status::RuntimeError("init http brpc channel error on " + taddr.hostname + ":" +
                                        std::to_string(taddr.port));
        }
        new_task->renew_deadline_locked(absolute_deadline_us(config::brpc_stub_expire_s));
        _stub_map.insert(endpoint, StubEntry{stub, new_task});
        stub_pair_ptr = _stub_map.seek(endpoint);

        timespec tm = butil::microseconds_to_timespec(stub_pair_ptr->cleanup_task->deadline_locked());
        auto status = _timer->schedule(stub_pair_ptr->cleanup_task.get(), tm);
        if (!status.ok()) {
            LOG(WARNING) << "Failed to schedule brpc cleanup task: " << endpoint;
            _stub_map.erase(endpoint);
            return stub;
        }
    } else {
        stub_pair_ptr->cleanup_task->renew_deadline_locked(absolute_deadline_us(config::brpc_stub_expire_s));
    }

    return stub_pair_ptr->stub;
}

#ifndef __APPLE__

void LakeServiceBrpcStubCache::initialize(BthreadTimer* timer) {
    DCHECK(timer != nullptr);
    std::lock_guard<std::mutex> l(singleton_cache_mutex<LakeServiceBrpcStubCache>());
    auto*& cache = singleton_cache<LakeServiceBrpcStubCache>();
    if (cache == nullptr) {
        cache = new LakeServiceBrpcStubCache(timer);
        return;
    }
    cache->bind_timer(timer);
}

LakeServiceBrpcStubCache* LakeServiceBrpcStubCache::getInstance() {
    return singleton_cache<LakeServiceBrpcStubCache>();
}

LakeServiceBrpcStubCache::LakeServiceBrpcStubCache(BthreadTimer* timer) : _timer(timer) {
    _stub_map.init(500);
    FailedChannelResetTask<LakeServiceBrpcStubCache>::start(this);
}

LakeServiceBrpcStubCache::~LakeServiceBrpcStubCache() {
    shutdown();
}

void LakeServiceBrpcStubCache::bind_timer(BthreadTimer* timer) {
    reset_state_for_rebind(this, timer);
    FailedChannelResetTask<LakeServiceBrpcStubCache>::start(this);
}

void LakeServiceBrpcStubCache::shutdown() {
    FailedChannelResetTask<LakeServiceBrpcStubCache>::stop(this);
    wait_clean_tasks_terminate(this, [](const StubEntry& entry) { return entry.cleanup_task; });
}

void LakeServiceBrpcStubCache::reset_failed_channels() {
    std::vector<std::pair<butil::EndPoint, std::shared_ptr<LakeService_RecoverableStub>>> stubs;
    {
        std::lock_guard<SpinLock> l(_lock);
        stubs.reserve(_stub_map.size());
        for (auto& entry : _stub_map) {
            stubs.emplace_back(entry.first, entry.second.stub);
        }
    }
    // Reset outside the lock
    for (const auto& [endpoint, stub] : stubs) {
        if (stub->reset_channel_if_failed()) {
            LOG(INFO) << "reset lake service brpc stub whose connection failed, endpoint:" << endpoint;
        }
    }
}

bool LakeServiceBrpcStubCache::replace_cleanup_task_locked(
        const butil::EndPoint& endpoint, std::shared_ptr<EndpointCleanupTask<LakeServiceBrpcStubCache>> task) {
    auto entry = _stub_map.seek(endpoint);
    if (entry != nullptr) {
        entry->cleanup_task = std::move(task);
        return true;
    }
    return false;
}

DEFINE_FAIL_POINT(get_stub_return_nullptr);
StatusOr<std::shared_ptr<starrocks::LakeService_RecoverableStub>> LakeServiceBrpcStubCache::get_stub(
        const std::string& host, int port) {
    butil::EndPoint endpoint;
    std::string realhost;
    std::string brpc_url;
    realhost = host;
    if (!is_valid_ip(host)) {
        RETURN_IF_ERROR(hostname_to_ip(host, realhost));
    }
    brpc_url = get_host_port(realhost, port);
    if (str2endpoint(brpc_url.c_str(), &endpoint)) {
        return Status::RuntimeError("unknown endpoint, host = " + host);
    }
    // get if exist
    std::lock_guard<SpinLock> l(_lock);
    if (_timer == nullptr) {
        return Status::ServiceUnavailable("LakeServiceBrpcStubCache is not initialized");
    }

    auto stub_pair_ptr = _stub_map.seek(endpoint);
    FAIL_POINT_TRIGGER_EXECUTE(get_stub_return_nullptr, { stub_pair_ptr = nullptr; });
    if (stub_pair_ptr == nullptr) {
        // create
        auto stub = std::make_shared<starrocks::LakeService_RecoverableStub>(endpoint, "");
        auto new_task = std::make_shared<EndpointCleanupTask<LakeServiceBrpcStubCache>>(this, endpoint,
                                                                                        config::brpc_stub_expire_s);
        if (!stub->reset_channel().ok()) {
            return Status::RuntimeError("init lakeService brpc channel error on " + host + ":" + std::to_string(port));
        }
        new_task->renew_deadline_locked(absolute_deadline_us(config::brpc_stub_expire_s));
        _stub_map.insert(endpoint, StubEntry{stub, new_task});
        stub_pair_ptr = _stub_map.seek(endpoint);

        timespec tm = butil::microseconds_to_timespec(stub_pair_ptr->cleanup_task->deadline_locked());
        auto status = _timer->schedule(stub_pair_ptr->cleanup_task.get(), tm);
        if (!status.ok()) {
            LOG(WARNING) << "Failed to schedule brpc cleanup task: " << endpoint;
            _stub_map.erase(endpoint);
            return stub;
        }
    } else {
        stub_pair_ptr->cleanup_task->renew_deadline_locked(absolute_deadline_us(config::brpc_stub_expire_s));
    }

    return stub_pair_ptr->stub;
}

#endif

} // namespace starrocks
