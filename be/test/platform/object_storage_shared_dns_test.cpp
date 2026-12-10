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

#include <aws/core/Aws.h>
#include <aws/core/client/ClientConfiguration.h>
#include <aws/core/http/HttpRequest.h>
#include <aws/core/http/HttpResponse.h>
#include <aws/core/http/URI.h>
#include <aws/core/http/standard/StandardHttpRequest.h>
#include <aws/core/utils/memory/AWSMemory.h>
#include <aws/core/utils/memory/stl/AWSStringStream.h>
#include <curl/curl.h>
#include <dlfcn.h>
#include <gtest/gtest.h>
#include <netdb.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/delaying_http_server.h"
#include "common/config_object_storage_fwd.h"
#include "fs/plain_aws_http_client_scope.h"
#include "platform/aws/object_storage_fast_retry.h"

// Resolves kSlowDnsHost to 127.0.0.1, the first time only after a stall: like a query that was lost and that glibc
// sends again 5 seconds later. Every other name goes to the real getaddrinfo().
namespace starrocks::shared_dns_test {
constexpr char kSlowDnsHost[] = "slow-dns.shared-dns-test";
constexpr int kStallMs = 3000;
std::atomic<int> slow_dns_lookups{0};
} // namespace starrocks::shared_dns_test

extern "C" int getaddrinfo(const char* node, const char* service, const struct addrinfo* hints, struct addrinfo** res) {
    using Fn = int (*)(const char*, const char*, const struct addrinfo*, struct addrinfo**);
    static const auto real = reinterpret_cast<Fn>(dlsym(RTLD_NEXT, "getaddrinfo"));
    if (node != nullptr && strcmp(node, starrocks::shared_dns_test::kSlowDnsHost) == 0) {
        if (starrocks::shared_dns_test::slow_dns_lookups.fetch_add(1) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(starrocks::shared_dns_test::kStallMs));
        }
        return real("127.0.0.1", service, hints, res);
    }
    return real(node, service, hints, res);
}

namespace starrocks {

namespace {

constexpr char kTag[] = "ObjectStorageSharedDnsTest";

using testutil::DelayingHttpServer;
using testutil::ReceivedRequest;

constexpr int kThreads = 32;

} // namespace

class ObjectStorageSharedDnsTest : public testing::Test {
public:
    // Like the BE process, libcurl is set up outside the SDK.
    static void SetUpTestCase() {
        ASSERT_EQ(CURLE_OK, curl_global_init(CURL_GLOBAL_ALL));
        Aws::InitAPI(sdk_options());
    }

    static void TearDownTestCase() {
        Aws::ShutdownAPI(sdk_options());
        curl_global_cleanup();
    }

protected:
    void SetUp() override {
        _saved_enable = config::enable_object_storage_shared_dns_cache;
        config::enable_object_storage_shared_dns_cache = true;
    }

    void TearDown() override { config::enable_object_storage_shared_dns_cache = _saved_enable; }

    static Aws::SDKOptions sdk_options() {
        Aws::SDKOptions options;
        options.httpOptions.initAndCleanupCurl = false;
        return options;
    }

    static Aws::Client::ClientConfiguration client_config() {
        Aws::Client::ClientConfiguration config("default", /*shouldDisableIMDS=*/true);
        config.scheme = Aws::Http::Scheme::HTTP;
        config.connectTimeoutMs = 1000;
        config.requestTimeoutMs = 10000;
        config.maxConnections = kThreads;
        return config;
    }

    // A URL with a host name, so that libcurl looks it up. libcurl answers "localhost" itself, with both 127.0.0.1
    // and ::1, and caches the answer like any other.
    static std::string localhost_url(const DelayingHttpServer& server, const std::string& path) {
        return "http://localhost:" + std::to_string(server.port()) + path;
    }

    static std::shared_ptr<Aws::Http::HttpRequest> head_request(const std::string& url) {
        auto request = Aws::MakeShared<Aws::Http::Standard::StandardHttpRequest>(kTag, Aws::Http::URI(url.c_str()),
                                                                                 Aws::Http::HttpMethod::HTTP_HEAD);
        request->SetResponseStreamFactory([] { return Aws::New<Aws::StringStream>(kTag); });
        return request;
    }

    // Sends kThreads HEADs at once on the client. The server holds every response, so that each request takes a
    // connection of its own. Returns the number of failed requests.
    static int send_at_once(Aws::Http::HttpClient& client, const DelayingHttpServer& server) {
        std::atomic<int> failures{0};
        std::vector<std::thread> threads;
        for (int i = 0; i < kThreads; ++i) {
            threads.emplace_back([&, i] {
                auto response =
                        client.MakeRequest(head_request(localhost_url(server, "/bucket/key-" + std::to_string(i))));
                if (response->HasClientError() || response->GetResponseCode() != Aws::Http::HttpResponseCode::OK) {
                    failures.fetch_add(1);
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        return failures.load();
    }

private:
    bool _saved_enable = true;
};

TEST_F(ObjectStorageSharedDnsTest, concurrent_new_connections_share_one_lookup) {
    DelayingHttpServer server([](size_t, const ReceivedRequest&) -> int64_t { return 300; });
    auto* dns = ObjectStorageSharedDns::instance();
    const int64_t lookups = dns->lookups();
    const int64_t sockets = dns->new_sockets();

    SharedDnsCurlHttpClient client(client_config());
    EXPECT_EQ(0, send_at_once(client, server));
    EXPECT_EQ(static_cast<size_t>(kThreads), server.requests().size());
    // One request per cache shard looked the host up, the others waited for it and took the answer from the shard.
    EXPECT_EQ(static_cast<int64_t>(ObjectStorageSharedDns::kCacheShards), dns->lookups() - lookups);
    EXPECT_GE(dns->new_sockets() - sockets, kThreads);

    // Another client, with new handles of its own, takes the answer from the shared cache too.
    SharedDnsCurlHttpClient other(client_config());
    const int64_t sockets_before_other = dns->new_sockets();
    EXPECT_EQ(0, send_at_once(other, server));
    EXPECT_EQ(static_cast<int64_t>(ObjectStorageSharedDns::kCacheShards), dns->lookups() - lookups);
    EXPECT_GE(dns->new_sockets() - sockets_before_other, kThreads);
}

TEST_F(ObjectStorageSharedDnsTest, each_connection_looks_up_when_switched_off) {
    config::enable_object_storage_shared_dns_cache = false;
    DelayingHttpServer server([](size_t, const ReceivedRequest&) -> int64_t { return 300; });
    auto* dns = ObjectStorageSharedDns::instance();
    const int64_t lookups = dns->lookups();

    SharedDnsCurlHttpClient client(client_config());
    EXPECT_EQ(0, send_at_once(client, server));
    // Without the shared cache every new handle looks the host up, as with the SDK's own client.
    EXPECT_EQ(kThreads, dns->lookups() - lookups);
}

TEST_F(ObjectStorageSharedDnsTest, switching_off_detaches_reused_handles) {
    DelayingHttpServer server([](size_t, const ReceivedRequest&) -> int64_t { return 0; });
    DelayingHttpServer other_server([](size_t, const ReceivedRequest&) -> int64_t { return 0; });
    auto* dns = ObjectStorageSharedDns::instance();
    Aws::Client::ClientConfiguration config = client_config();
    config.maxConnections = 1;
    // A client with a single handle, which uses the shared cache for its first request.
    SharedDnsCurlHttpClient client(config);
    auto response = client.MakeRequest(head_request(localhost_url(server, "/bucket/key")));
    ASSERT_FALSE(response->HasClientError()) << response->GetClientErrorMessage();
    // Other clients put the answer for the other server's port into every shard: the sends take the shards in turn,
    // and each new client opens a new connection.
    for (size_t i = 0; i < ObjectStorageSharedDns::kCacheShards; ++i) {
        SharedDnsCurlHttpClient helper(client_config());
        response = helper.MakeRequest(head_request(localhost_url(other_server, "/bucket/key")));
        ASSERT_FALSE(response->HasClientError()) << response->GetClientErrorMessage();
    }

    // With the switch off, the handle that the pool took back uses its own cache again, which does not have the
    // answer: its new connection to the other server looks the host up.
    config::enable_object_storage_shared_dns_cache = false;
    const int64_t lookups = dns->lookups();
    response = client.MakeRequest(head_request(localhost_url(other_server, "/bucket/key-2")));
    ASSERT_FALSE(response->HasClientError()) << response->GetClientErrorMessage();
    EXPECT_EQ(1, dns->lookups() - lookups);
}

TEST_F(ObjectStorageSharedDnsTest, waiters_go_on_once_the_leader_opens_a_socket) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "waiters-go-on.test:1";
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> leader = dns->before_send(host);
    ASSERT_NE(nullptr, leader);

    std::atomic<bool> waiter_done{false};
    std::thread waiter([&] {
        EXPECT_EQ(nullptr, dns->before_send(host));
        waiter_done = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(waiter_done.load());

    leader->on_socket();
    waiter.join();
    EXPECT_TRUE(waiter_done.load());
    // A socket that the leader opens later, and the end of its send, change nothing.
    leader->on_socket();
    leader->on_send_end(false);
    // The host is looked up: later requests neither lead nor wait.
    EXPECT_EQ(nullptr, dns->before_send(host));
}

TEST_F(ObjectStorageSharedDnsTest, a_waiter_leads_when_the_leader_fails_without_a_socket) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "leader-fails.test:1";
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> leader = dns->before_send(host);
    ASSERT_NE(nullptr, leader);

    constexpr int kWaiters = 4;
    std::atomic<int> leaders{0};
    std::atomic<int> done{0};
    std::mutex next_mutex;
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> next_leader;
    std::vector<std::thread> waiters;
    for (int i = 0; i < kWaiters; ++i) {
        waiters.emplace_back([&] {
            std::unique_ptr<ObjectStorageSharedDns::FirstLookup> lookup = dns->before_send(host);
            if (lookup != nullptr) {
                leaders.fetch_add(1);
                std::lock_guard lock(next_mutex);
                next_leader = std::move(lookup);
            }
            done.fetch_add(1);
        });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(0, done.load());

    // The lookup failed, for example it ran out of the connect timeout: exactly one waiter leads the next lookup,
    // the others keep waiting instead of all looking the host up at once.
    leader->on_send_end(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(1, leaders.load());
    EXPECT_EQ(1, done.load());

    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> second;
    {
        std::lock_guard lock(next_mutex);
        second = std::move(next_leader);
    }
    ASSERT_NE(nullptr, second);
    second->on_socket();
    for (auto& waiter : waiters) {
        waiter.join();
    }
    EXPECT_EQ(1, leaders.load());
    EXPECT_EQ(nullptr, dns->before_send(host));
}

TEST_F(ObjectStorageSharedDnsTest, a_send_on_an_open_connection_ends_the_first_lookup) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "open-connection.test:1";
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> leader = dns->before_send(host);
    ASSERT_NE(nullptr, leader);
    // The send succeeded without a socket: it reused a connection, and the waiting requests need no lookup either.
    leader->on_send_end(true);
    EXPECT_EQ(nullptr, dns->before_send(host));
}

TEST_F(ObjectStorageSharedDnsTest, a_waiter_stops_at_its_max_wait) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "max-wait.test:1";
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> leader = dns->before_send(host);
    ASSERT_NE(nullptr, leader);
    EXPECT_TRUE(leader->leader());

    // The leader's lookup hangs within its turn: the waiter goes on by itself after its max wait, without leading.
    const auto start = std::chrono::steady_clock::now();
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> released =
            dns->before_send(host, std::chrono::milliseconds(60000), std::chrono::milliseconds(300));
    const auto waited_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    ASSERT_NE(nullptr, released);
    EXPECT_FALSE(released->leader());
    EXPECT_GE(waited_ms, 300);
    EXPECT_LT(waited_ms, 5000);

    // A request that went on by itself opens the gate for the others when it gets an answer.
    released->on_socket();
    EXPECT_EQ(nullptr, dns->before_send(host));
    leader->on_send_end(false);
    EXPECT_EQ(nullptr, dns->before_send(host));
}

TEST_F(ObjectStorageSharedDnsTest, a_cancelled_waiter_stops_waiting) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "cancelled.test:1";
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> leader = dns->before_send(host);
    ASSERT_NE(nullptr, leader);

    std::atomic<bool> cancelled{false};
    std::atomic<bool> waiter_done{false};
    std::thread waiter([&] {
        std::unique_ptr<ObjectStorageSharedDns::FirstLookup> lookup =
                dns->before_send(host, std::chrono::milliseconds(60000), std::chrono::milliseconds(60000),
                                 [&] { return cancelled.load(); });
        ASSERT_NE(nullptr, lookup);
        EXPECT_FALSE(lookup->leader());
        waiter_done = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(waiter_done.load());
    // The request is cancelled, or its client shuts down, while the leader's lookup still hangs.
    cancelled = true;
    waiter.join();
    EXPECT_TRUE(waiter_done.load());
    leader->on_socket();
}

TEST_F(ObjectStorageSharedDnsTest, the_next_request_leads_when_a_turn_is_over) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "turn-over.test:1";
    const std::chrono::milliseconds turn(200);
    // The first leader's query was lost: libcurl's threaded resolver keeps its send until glibc resends the query,
    // long after the connect timeout, so its send neither opens a socket nor ends within its turn.
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> stuck = dns->before_send(host, turn);
    ASSERT_NE(nullptr, stuck);
    ASSERT_TRUE(stuck->leader());

    const auto start = std::chrono::steady_clock::now();
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> next =
            dns->before_send(host, std::chrono::milliseconds(60000), std::chrono::milliseconds(60000));
    const auto waited_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    ASSERT_NE(nullptr, next);
    EXPECT_TRUE(next->leader());
    EXPECT_GE(waited_ms, 150);
    EXPECT_LT(waited_ms, 5000);

    // The late failure of the first turn does not end the second: a new request still waits for it.
    stuck->on_send_end(false);
    std::atomic<bool> waiter_done{false};
    std::thread waiter([&] {
        EXPECT_EQ(nullptr, dns->before_send(host, std::chrono::milliseconds(60000), std::chrono::milliseconds(60000)));
        waiter_done = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(waiter_done.load());
    next->on_socket();
    waiter.join();
    EXPECT_TRUE(waiter_done.load());
}

TEST_F(ObjectStorageSharedDnsTest, a_lost_query_holds_the_others_for_one_connect_timeout) {
    // The first lookup of the host stalls for kStallMs. libcurl's threaded resolver keeps that send until the stalled
    // getaddrinfo() returns, although its connect timeout of 1 second is over long before. The other requests must
    // not wait for it: after one connect timeout the next request looks the host up, and opens the gate for the rest.
    DelayingHttpServer server([](size_t, const ReceivedRequest&) -> int64_t { return 0; });
    const std::string url = std::string("http://") + shared_dns_test::kSlowDnsHost + ":" +
                            std::to_string(server.port()) + "/bucket/key";

    std::atomic<int> failures{0};
    std::atomic<int64_t> slowest_ok_ms{0};
    auto send = [&] {
        // Each request has a client of its own, with no connection that another request has opened and given back
        // already: on a shared client, a shard's first request could send on such a connection without a lookup,
        // depending on how the threads are scheduled. The shards and their gates are shared by all clients.
        SharedDnsCurlHttpClient client(client_config());
        const auto start = std::chrono::steady_clock::now();
        auto response = client.MakeRequest(head_request(url));
        const int64_t ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
        if (response->HasClientError()) {
            failures.fetch_add(1);
        } else {
            int64_t seen = slowest_ok_ms.load();
            while (ms > seen && !slowest_ok_ms.compare_exchange_weak(seen, ms)) {
            }
        }
    };
    // Two requests per cache shard: the first one starts alone, so that its shard's lookup is the one that stalls.
    constexpr int kRequests = 2 * static_cast<int>(ObjectStorageSharedDns::kCacheShards);
    const int64_t slow_lookups_before = ObjectStorageSharedDns::instance()->slow_lookups();
    std::thread first(send);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    std::vector<std::thread> others;
    for (int i = 1; i < kRequests; ++i) {
        others.emplace_back(send);
    }
    for (auto& thread : others) {
        thread.join();
    }
    first.join();

    // Only the request whose lookup stalled fails, with its connect timeout.
    EXPECT_EQ(1, failures.load());
    // The others got through after about one connect timeout, not after the stall.
    EXPECT_LT(slowest_ok_ms.load(), shared_dns_test::kStallMs - 500);
    // One lookup per shard, plus the one that took over in the stalled shard, whose cache had no answer yet; the rest
    // came from the shared caches.
    EXPECT_EQ(static_cast<int>(ObjectStorageSharedDns::kCacheShards) + 1, shared_dns_test::slow_dns_lookups.load());
    // libcurl reports no lookup time for the send whose lookup failed, and it still counts as a slow lookup.
    EXPECT_EQ(1, ObjectStorageSharedDns::instance()->slow_lookups() - slow_lookups_before);
}

TEST_F(ObjectStorageSharedDnsTest, plain_clients_share_the_cache) {
    FastRetryHttpClientFactory factory;
    EXPECT_NE(nullptr, dynamic_cast<SharedDnsCurlHttpClient*>(factory.CreateHttpClient(client_config()).get()));
    fs::ScopedPlainAwsHttpClient plain;
    std::shared_ptr<Aws::Http::HttpClient> client = factory.CreateHttpClient(client_config());
    EXPECT_EQ(nullptr, dynamic_cast<FastRetryCurlHttpClient*>(client.get()));
    EXPECT_NE(nullptr, dynamic_cast<SharedDnsCurlHttpClient*>(client.get()));
}

} // namespace starrocks
