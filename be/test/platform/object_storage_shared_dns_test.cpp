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
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/delaying_http_server.h"
#include "common/config_object_storage_fwd.h"
#include "fs/plain_aws_http_client_scope.h"
#include "platform/aws/object_storage_fast_retry.h"

namespace starrocks {

namespace {

constexpr char kTag[] = "ObjectStorageSharedDnsTest";

using testutil::DelayingHttpServer;
using testutil::ReceivedRequest;

constexpr int kThreads = 8;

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
    // One request looked the host up, the others waited for it and took the answer from the shared cache.
    EXPECT_EQ(1, dns->lookups() - lookups);
    EXPECT_GE(dns->new_sockets() - sockets, kThreads);

    // Another client, with new handles of its own, takes the answer from the shared cache too.
    SharedDnsCurlHttpClient other(client_config());
    const int64_t sockets_before_other = dns->new_sockets();
    EXPECT_EQ(0, send_at_once(other, server));
    EXPECT_EQ(1, dns->lookups() - lookups);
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
    // Another client puts the answer for the other server's port into the shared cache.
    SharedDnsCurlHttpClient helper(client_config());
    response = helper.MakeRequest(head_request(localhost_url(other_server, "/bucket/key")));
    ASSERT_FALSE(response->HasClientError()) << response->GetClientErrorMessage();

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

    // The leader's lookup hangs: the waiter goes on by itself after its max wait, without leading.
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(nullptr, dns->before_send(host, std::chrono::milliseconds(300)));
    const auto waited_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    EXPECT_GE(waited_ms, 300);
    EXPECT_LT(waited_ms, 5000);
    leader->on_socket();
}

TEST_F(ObjectStorageSharedDnsTest, a_cancelled_waiter_stops_waiting) {
    auto* dns = ObjectStorageSharedDns::instance();
    const std::string host = "cancelled.test:1";
    std::unique_ptr<ObjectStorageSharedDns::FirstLookup> leader = dns->before_send(host);
    ASSERT_NE(nullptr, leader);

    std::atomic<bool> cancelled{false};
    std::atomic<bool> waiter_done{false};
    std::thread waiter([&] {
        EXPECT_EQ(nullptr, dns->before_send(host, std::chrono::milliseconds(60000), [&] { return cancelled.load(); }));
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

TEST_F(ObjectStorageSharedDnsTest, plain_clients_share_the_cache) {
    FastRetryHttpClientFactory factory;
    EXPECT_NE(nullptr, dynamic_cast<SharedDnsCurlHttpClient*>(factory.CreateHttpClient(client_config()).get()));
    fs::ScopedPlainAwsHttpClient plain;
    std::shared_ptr<Aws::Http::HttpClient> client = factory.CreateHttpClient(client_config());
    EXPECT_EQ(nullptr, dynamic_cast<FastRetryCurlHttpClient*>(client.get()));
    EXPECT_NE(nullptr, dynamic_cast<SharedDnsCurlHttpClient*>(client.get()));
}

} // namespace starrocks
