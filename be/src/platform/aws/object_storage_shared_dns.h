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

#include <aws/core/http/curl/CurlHttpClient.h>
#include <curl/curl.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "base/metrics.h"

namespace starrocks {

// One DNS cache for the curl handles of all object storage clients in the process.
//
// The SDK's curl client gives each connection handle a DNS cache of its own, so every new connection looks the
// endpoint up again. After a restart the pools are empty, and the first scan opens hundreds of connections within a
// second, each with an A and an AAAA query. When the local stub resolver or the upstream resolver drops one of them,
// glibc sends it again only after 5 seconds, and the connection starts that late.
//
// With enable_object_storage_shared_dns_cache, the handles share kCacheShards libcurl DNS caches (CURLOPT_SHARE with
// CURL_LOCK_DATA_DNS), and the sends take them in turn: a host and port is looked up once per shard, and the answer
// serves the sends of that shard until it is kDnsCacheTimeoutSec old. libcurl connects to the first address of an
// answer, and resolvers return the addresses of an object storage endpoint in a different order for each query, so
// the shards spread new connections over the endpoint's addresses as separate lookups did. libcurl does not merge
// lookups that miss the cache at the same time, so until a host and port has been looked up once in a shard, one
// request leads its lookup and the other requests of the shard wait until the answer is in the cache.
// - A leader's turn lasts one connect timeout of its client. A lookup whose query was lost does not end the send then:
//   libcurl's threaded resolver waits for getaddrinfo() when it gives up, which glibc lets resend the query only
//   after 5 seconds. So when the turn is over without an answer, one waiting request leads the next lookup, and the
//   waiting requests do not all look the host up at once.
// - A request waits at most kFirstLookupAttempts connect timeouts, never longer than kFirstLookupMaxWait, and stops at
//   once when it is cancelled or its client shuts down. Any request that went through the gate opens it for the others
//   when it opens a socket.
// The lookup itself is unchanged: A and AAAA queries as before, so IPv4 and IPv6 both work.
class ObjectStorageSharedDns {
public:
    // How long an answer stays in the shared cache, as libcurl's default for a handle's own cache.
    static constexpr long kDnsCacheTimeoutSec = 60;
    // Number of shared caches. Each takes its own answer, so the sends connect to up to this many first addresses.
    static constexpr size_t kCacheShards = 8;
    // A request waits for the first lookup of its host by other requests at most for this many connect timeouts of
    // its client, that is this many turns of leaders.
    static constexpr int64_t kFirstLookupAttempts = 3;
    // Upper bound of that wait, whatever the connect timeout.
    static constexpr std::chrono::milliseconds kFirstLookupMaxWait{10000};
    // How often a waiting request checks whether it was cancelled.
    static constexpr std::chrono::milliseconds kWaitSlice{50};
    // A send whose name lookup took this long counts as a slow lookup.
    static constexpr int64_t kSlowLookupMs = 1000;

    static ObjectStorageSharedDns* instance();

    // The shared cache of a shard, nullptr when libcurl could not create it.
    CURLSH* share(size_t shard) const { return _shards[shard % kCacheShards].share; }
    // The shard of the next send: the sends take the shards in turn.
    size_t next_shard() { return _next_shard.fetch_add(1, std::memory_order_relaxed) % kCacheShards; }

    // object_storage_dns_lookup_total: lookups that libcurl started, that is answers not found in a DNS cache.
    // object_storage_dns_slow_lookup_total: sends whose name lookup took kSlowLookupMs or longer, also when it failed.
    // object_storage_new_socket_total: sockets opened for new connections, one per address tried, whether the
    // address came from a cache or from a lookup.
    void install(MetricRegistry* registry);

    int64_t lookups() const { return _lookups.value(); }
    int64_t slow_lookups() const { return _slow_lookups.value(); }
    int64_t new_sockets() const { return _new_sockets.value(); }

    // A send to a host and port that has not been looked up yet in the process. The host counts as looked up once any
    // such send opens a socket, which libcurl does after the address is in the cache, or once one succeeds without a
    // socket, on a connection that was open already. A leader's turn ends when its send fails without a socket, or
    // when the turn is over; a late end of an earlier turn does not end the current one.
    class FirstLookup {
    public:
        FirstLookup(ObjectStorageSharedDns* dns, std::string host, bool leader, uint64_t turn)
                : _dns(dns), _host(std::move(host)), _leader(leader), _turn(turn) {}

        bool leader() const { return _leader; }

        // Called by libcurl when the send opens a socket.
        void on_socket();
        // Called when the send returns, also when it throws (succeeded = false).
        void on_send_end(bool succeeded);

    private:
        ObjectStorageSharedDns* const _dns;
        const std::string _host;
        const bool _leader;
        const uint64_t _turn;
        const std::chrono::steady_clock::time_point _start = std::chrono::steady_clock::now();
        bool _ended = false;
    };

    // Before a send to host ("host:port#shard"). Returns nullptr when the host has been looked up already, also after
    // waiting for others to look it up. Otherwise returns the send's part in the first lookup: as the leader, for a
    // turn of at most `turn`, when no other request leads or the current turn is over; or, after waiting for leaders
    // for max_wait or until cancelled() returns true, as a send that goes on by itself.
    std::unique_ptr<FirstLookup> before_send(const std::string& host,
                                             std::chrono::milliseconds turn = kFirstLookupMaxWait,
                                             std::chrono::milliseconds max_wait = kFirstLookupMaxWait,
                                             const std::function<bool()>& cancelled = nullptr);

    void on_lookup() { _lookups.increment(1); }
    void on_new_socket() { _new_sockets.increment(1); }
    void on_slow_lookup() { _slow_lookups.increment(1); }

private:
    ObjectStorageSharedDns();

    struct HostState {
        bool looked_up = false;
        bool leading = false;
        // Counts the turns of leaders; identifies the current one.
        uint64_t turn = 0;
        std::chrono::steady_clock::time_point turn_end;
        int64_t waiters = 0;
    };

    // The end of a send that went through the gate of an unresolved host.
    void end_first_lookup(const std::string& host, bool looked_up, bool leader, uint64_t turn, int64_t elapsed_ms);

    struct Shard {
        CURLSH* share = nullptr;
        std::array<std::mutex, CURL_LOCK_DATA_LAST> mutexes;
    };

    static void lock(CURL* handle, curl_lock_data data, curl_lock_access access, void* user);
    static void unlock(CURL* handle, curl_lock_data data, void* user);

    std::array<Shard, kCacheShards> _shards;
    std::atomic<size_t> _next_shard{0};

    std::mutex _hosts_mutex;
    std::condition_variable _hosts_cv;
    std::unordered_map<std::string, HostState> _hosts;

    IntCounter _lookups{MetricUnit::OPERATIONS};
    IntCounter _slow_lookups{MetricUnit::OPERATIONS};
    IntCounter _new_sockets{MetricUnit::OPERATIONS};
    MetricRegistry* _registry = nullptr;
};

// The SDK's curl HTTP client with the shared DNS cache of ObjectStorageSharedDns. Every request is sent as the SDK's
// own client sends it, except that its handle uses the shared cache while enable_object_storage_shared_dns_cache is
// true.
class SharedDnsCurlHttpClient : public Aws::Http::CurlHttpClient {
public:
    explicit SharedDnsCurlHttpClient(const Aws::Client::ClientConfiguration& client_config);

    std::shared_ptr<Aws::Http::HttpResponse> MakeRequest(
            const std::shared_ptr<Aws::Http::HttpRequest>& request,
            Aws::Utils::RateLimits::RateLimiterInterface* readLimiter = nullptr,
            Aws::Utils::RateLimits::RateLimiterInterface* writeLimiter = nullptr) const override;

protected:
    // Subclasses that override it call it first.
    void OverrideOptionsOnConnectionHandle(CURL* handle) const override;

private:
    // Length of a leader's turn: the connect timeout of the client.
    const std::chrono::milliseconds _first_lookup_turn;
    // Longest wait for the first lookup of a host by other requests.
    const std::chrono::milliseconds _first_lookup_max_wait;
};

} // namespace starrocks
