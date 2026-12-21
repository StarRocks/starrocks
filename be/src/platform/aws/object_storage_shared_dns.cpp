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

#include "platform/aws/object_storage_shared_dns.h"

#include <aws/core/http/HttpRequest.h>
#include <aws/core/http/HttpResponse.h>
#include <aws/core/http/URI.h>
#include <aws/core/monitoring/HttpClientMetrics.h>

#include <algorithm>
#include <optional>
#include <utility>

#include "common/config_object_storage_fwd.h"
#include "common/logging.h"

namespace starrocks {

namespace {

// The part in the first lookup of the send in progress on this thread, handed to OverrideOptionsOnConnectionHandle().
// CurlHttpClient::MakeRequest() sends synchronously on the calling thread and calls the override right before
// curl_easy_perform(); the override clears it, and ScopedFirstLookup clears it again when the send returns.
thread_local ObjectStorageSharedDns::FirstLookup* tls_first_lookup = nullptr;
// The shared cache of the send in progress on this thread, handed over like tls_first_lookup; nullptr when the send
// keeps the handle's own cache.
thread_local CURLSH* tls_share = nullptr;
// When the send in progress on this thread started a lookup, and whether it opened a socket afterwards. libcurl
// reports no name lookup time for a send whose lookup failed, so a lookup that ends the send is timed with these.
thread_local std::optional<std::chrono::steady_clock::time_point> tls_lookup_start;
thread_local bool tls_opened_socket = false;

class ScopedFirstLookup {
public:
    explicit ScopedFirstLookup(ObjectStorageSharedDns::FirstLookup* lookup) : _lookup(lookup) {
        tls_first_lookup = lookup;
    }
    ~ScopedFirstLookup() {
        tls_first_lookup = nullptr;
        tls_share = nullptr;
        if (_lookup != nullptr) {
            _lookup->on_send_end(_succeeded);
        }
    }

    void set_succeeded(bool succeeded) { _succeeded = succeeded; }

    ScopedFirstLookup(const ScopedFirstLookup&) = delete;
    ScopedFirstLookup& operator=(const ScopedFirstLookup&) = delete;

private:
    ObjectStorageSharedDns::FirstLookup* const _lookup;
    bool _succeeded = false;
};

// CURLOPT_RESOLVER_START_FUNCTION: libcurl calls it when it starts a lookup, that is when the answer is not in the
// handle's DNS cache.
int on_resolver_start(void* /*resolver_state*/, void* /*reserved*/, void* /*user*/) {
    ObjectStorageSharedDns::instance()->on_lookup();
    tls_lookup_start = std::chrono::steady_clock::now();
    return 0;
}

// CURLOPT_SOCKOPTFUNCTION: libcurl calls it for every socket that it opens for a new connection, after the address
// is known.
int on_socket(void* user, curl_socket_t /*fd*/, curlsocktype /*purpose*/) {
    ObjectStorageSharedDns::instance()->on_new_socket();
    tls_opened_socket = true;
    if (user != nullptr) {
        static_cast<ObjectStorageSharedDns::FirstLookup*>(user)->on_socket();
    }
    return CURL_SOCKOPT_OK;
}

int64_t elapsed_ms(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
}

// The key of the DNS cache of libcurl: host and port.
std::string host_key(const Aws::Http::URI& uri) {
    return std::string(uri.GetAuthority().c_str()) + ":" + std::to_string(uri.GetPort());
}

} // namespace

ObjectStorageSharedDns::ObjectStorageSharedDns() {
    for (Shard& shard : _shards) {
        shard.share = curl_share_init();
        if (shard.share == nullptr) {
            LOG(WARNING) << "curl_share_init failed, the object storage sends of a DNS cache shard keep a DNS cache "
                            "per connection";
            continue;
        }
        curl_share_setopt(shard.share, CURLSHOPT_LOCKFUNC, &ObjectStorageSharedDns::lock);
        curl_share_setopt(shard.share, CURLSHOPT_UNLOCKFUNC, &ObjectStorageSharedDns::unlock);
        curl_share_setopt(shard.share, CURLSHOPT_USERDATA, &shard);
        curl_share_setopt(shard.share, CURLSHOPT_SHARE, CURL_LOCK_DATA_DNS);
    }
}

ObjectStorageSharedDns* ObjectStorageSharedDns::instance() {
    // Process-lifetime singleton: handles that use the share may be cleaned up at any time until the process exits,
    // and registered metrics keep back-pointers to the registry.
    static auto* instance = new ObjectStorageSharedDns();
    return instance;
}

void ObjectStorageSharedDns::lock(CURL* /*handle*/, curl_lock_data data, curl_lock_access /*access*/, void* user) {
    static_cast<Shard*>(user)->mutexes[data].lock();
}

void ObjectStorageSharedDns::unlock(CURL* /*handle*/, curl_lock_data data, void* user) {
    static_cast<Shard*>(user)->mutexes[data].unlock();
}

void ObjectStorageSharedDns::install(MetricRegistry* registry) {
    if (_registry != nullptr) {
        DCHECK_EQ(_registry, registry);
        return;
    }
    _registry = registry;
    registry->register_metric("object_storage_dns_lookup_total", &_lookups);
    registry->register_metric("object_storage_dns_slow_lookup_total", &_slow_lookups);
    registry->register_metric("object_storage_new_socket_total", &_new_sockets);
}

std::unique_ptr<ObjectStorageSharedDns::FirstLookup> ObjectStorageSharedDns::before_send(
        const std::string& host, std::chrono::milliseconds turn, std::chrono::milliseconds max_wait,
        const std::function<bool()>& cancelled) {
    std::unique_lock lock(_hosts_mutex);
    HostState& state = _hosts[host];
    const auto deadline = std::chrono::steady_clock::now() + max_wait;
    bool waited = false;
    while (!state.looked_up) {
        const auto now = std::chrono::steady_clock::now();
        if (!state.leading || now >= state.turn_end) {
            // No lookup in flight, the one before failed, or its turn is over: this request leads the next one.
            if (state.leading) {
                LOG(INFO) << "object storage DNS: the lookup of " << host
                          << " got no answer within its turn, the next request looks it up";
            }
            state.leading = true;
            state.turn_end = now + turn;
            if (waited) {
                --state.waiters;
            }
            return std::make_unique<FirstLookup>(this, host, true, ++state.turn);
        }
        if (!waited) {
            waited = true;
            ++state.waiters;
        }
        if (now >= deadline) {
            LOG(WARNING) << "object storage DNS: gave up waiting for the first lookup of " << host << " after "
                         << max_wait.count() << " ms";
            break;
        }
        _hosts_cv.wait_until(lock, std::min({deadline, state.turn_end, now + kWaitSlice}));
        if (cancelled != nullptr && !state.looked_up) {
            // Checked without the lock: it reads the client and the request, not the host states.
            lock.unlock();
            const bool stop = cancelled();
            lock.lock();
            if (stop) {
                break;
            }
        }
    }
    if (state.looked_up) {
        return nullptr;
    }
    --state.waiters;
    // Goes on by itself, and still opens the gate for the others if it gets an answer.
    return std::make_unique<FirstLookup>(this, host, false, state.turn);
}

void ObjectStorageSharedDns::end_first_lookup(const std::string& host, bool looked_up, bool leader, uint64_t turn,
                                              int64_t elapsed_ms) {
    int64_t waiters = 0;
    bool opened = false;
    bool turn_failed = false;
    {
        std::lock_guard lock(_hosts_mutex);
        HostState& state = _hosts[host];
        if (looked_up && !state.looked_up) {
            state.looked_up = true;
            state.leading = false;
            opened = true;
            waiters = std::exchange(state.waiters, 0);
        } else if (!looked_up && leader && state.leading && state.turn == turn) {
            // Only the current leader ends its turn: a late failure of an earlier turn leaves the current one alone.
            state.leading = false;
            turn_failed = true;
            waiters = state.waiters;
        }
    }
    if (!opened && !turn_failed) {
        return;
    }
    _hosts_cv.notify_all();
    if (opened) {
        LOG(INFO) << "object storage DNS: first lookup of " << host << " done after " << elapsed_ms << " ms, "
                  << waiters << " requests waited for it";
    } else if (waiters > 0) {
        LOG(INFO) << "object storage DNS: the first lookup of " << host << " failed after " << elapsed_ms << " ms, "
                  << waiters << " requests wait for the next one";
    }
}

void ObjectStorageSharedDns::FirstLookup::on_socket() {
    if (!_ended) {
        _ended = true;
        _dns->end_first_lookup(_host, true, _leader, _turn, elapsed_ms(_start));
    }
}

void ObjectStorageSharedDns::FirstLookup::on_send_end(bool succeeded) {
    if (!_ended) {
        _ended = true;
        // A send that succeeded without a socket used a connection that was open already, so the host needs no
        // lookup for the waiting requests to go on.
        _dns->end_first_lookup(_host, succeeded, _leader, _turn, elapsed_ms(_start));
    }
}

SharedDnsCurlHttpClient::SharedDnsCurlHttpClient(const Aws::Client::ClientConfiguration& client_config)
        : Aws::Http::CurlHttpClient(client_config),
          _first_lookup_turn(std::clamp(std::chrono::milliseconds(client_config.connectTimeoutMs),
                                        ObjectStorageSharedDns::kWaitSlice,
                                        ObjectStorageSharedDns::kFirstLookupMaxWait)),
          _first_lookup_max_wait(std::clamp(std::chrono::milliseconds(ObjectStorageSharedDns::kFirstLookupAttempts *
                                                                      client_config.connectTimeoutMs),
                                            ObjectStorageSharedDns::kWaitSlice,
                                            ObjectStorageSharedDns::kFirstLookupMaxWait)) {}

std::shared_ptr<Aws::Http::HttpResponse> SharedDnsCurlHttpClient::MakeRequest(
        const std::shared_ptr<Aws::Http::HttpRequest>& request,
        Aws::Utils::RateLimits::RateLimiterInterface* readLimiter,
        Aws::Utils::RateLimits::RateLimiterInterface* writeLimiter) const {
    auto* dns = ObjectStorageSharedDns::instance();
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> first_lookup;
    size_t shard = 0;
    CURLSH* share = nullptr;
    if (config::enable_object_storage_shared_dns_cache) {
        shard = dns->next_shard();
        share = dns->share(shard);
    }
    if (share != nullptr) {
        first_lookup = dns->before_send(
                host_key(request->GetUri()) + "#" + std::to_string(shard), _first_lookup_turn, _first_lookup_max_wait,
                [this, &request] { return !IsRequestProcessingEnabled() || !ContinueRequest(*request); });
    }
    std::shared_ptr<Aws::Http::HttpResponse> response;
    {
        ScopedFirstLookup scoped_first_lookup(first_lookup.get());
        tls_share = share;
        tls_lookup_start.reset();
        tls_opened_socket = false;
        response = CurlHttpClient::MakeRequest(request, readLimiter, writeLimiter);
        scoped_first_lookup.set_succeeded(!response->HasClientError());
    }

    // CurlHttpClient records the name lookup time of the send, 0 when it reused a connection. It records 0 also when
    // the lookup failed, so a send that started a lookup and opened no socket counts the time since the lookup began.
    int64_t lookup_ms = 0;
    const auto& metrics = request->GetRequestMetrics();
    const auto it = metrics.find(
            Aws::Monitoring::GetHttpClientMetricNameByType(Aws::Monitoring::HttpClientMetricsType::DnsLatency));
    if (it != metrics.end()) {
        lookup_ms = it->second;
    }
    if (tls_lookup_start.has_value() && !tls_opened_socket) {
        lookup_ms = std::max(lookup_ms, elapsed_ms(*tls_lookup_start));
    }
    tls_lookup_start.reset();
    if (lookup_ms >= ObjectStorageSharedDns::kSlowLookupMs) {
        dns->on_slow_lookup();
        LOG(WARNING) << "object storage DNS: looking up " << request->GetUri().GetAuthority() << " took " << lookup_ms
                     << " ms" << (tls_opened_socket ? "" : " and opened no connection");
    }
    return response;
}

void SharedDnsCurlHttpClient::OverrideOptionsOnConnectionHandle(CURL* handle) const {
    // A handle keeps its share across curl_easy_reset() when the pool takes it back, so it is set, or cleared when
    // the switch is off, for every send.
    curl_easy_setopt(handle, CURLOPT_SHARE, std::exchange(tls_share, nullptr));
    curl_easy_setopt(handle, CURLOPT_DNS_CACHE_TIMEOUT, ObjectStorageSharedDns::kDnsCacheTimeoutSec);
    curl_easy_setopt(handle, CURLOPT_RESOLVER_START_FUNCTION, &on_resolver_start);
    curl_easy_setopt(handle, CURLOPT_SOCKOPTFUNCTION, &on_socket);
    curl_easy_setopt(handle, CURLOPT_SOCKOPTDATA, std::exchange(tls_first_lookup, nullptr));
}

} // namespace starrocks
