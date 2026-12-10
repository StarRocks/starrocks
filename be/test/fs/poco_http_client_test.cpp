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

#include "platform/aws/poco_http_client.h"

#include <Poco/Exception.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetSSL.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/client/DefaultRetryStrategy.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/DeleteObjectRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "common/config_object_storage_fwd.h"
#include "common/logging.h"
#include "fs/fs_s3.h"
#include "io/s3_input_stream.h"
#include "platform/aws/poco_common.h"
#include "platform/aws/poco_http_client_factory.h"

namespace starrocks::poco {

static const char* kObjectName = "starrocks_ut_poco_test.txt";
static const char* kObjectContent = "0123456789";

class S3PocoHttpClientTest : public testing::Test {
public:
    S3PocoHttpClientTest() = default;
    ~S3PocoHttpClientTest() override = default;

    static void SetUpTestCase();
    static void TearDownTestCase();

    static void put_object(const std::string& object_content);
    static const char* get_config_or_env(const std::string& config_value, const char* env_name);
    static void apply_endpoint_override(Aws::Client::ClientConfiguration* config);

protected:
    void SetUp() override;

    inline static const char* s_bucket_name = nullptr;
    inline static const char* ak = nullptr;
    inline static const char* sk = nullptr;
    inline static bool s_skip = false;
    inline static std::string s_skip_reason;
};

void S3PocoHttpClientTest::SetUpTestCase() {
    s_skip = false;
    s_skip_reason.clear();
    Aws::InitAPI(Aws::SDKOptions());
    Aws::Http::SetHttpClientFactory(std::make_shared<starrocks::poco::PocoHttpClientFactory>());

    s_bucket_name = get_config_or_env(config::object_storage_bucket, "STARROCKS_UT_S3_BUCKET");
    if (s_bucket_name == nullptr) {
        s_skip = true;
        s_skip_reason = "s3 bucket name not set";
        return;
    }

    ak = get_config_or_env(config::object_storage_access_key_id, "STARROCKS_UT_S3_AK");
    sk = get_config_or_env(config::object_storage_secret_access_key, "STARROCKS_UT_S3_SK");
    if (ak == nullptr) {
        s_skip = true;
        s_skip_reason = "s3 access key id not set";
        return;
    }
    if (sk == nullptr) {
        s_skip = true;
        s_skip_reason = "s3 secret access key not set";
        return;
    }
    put_object(kObjectContent);
}

void S3PocoHttpClientTest::TearDownTestCase() {
    HTTPSessionPools::instance().shutdown();
    Aws::ShutdownAPI(Aws::SDKOptions());
}

void S3PocoHttpClientTest::SetUp() {
    if (s_skip) {
        GTEST_SKIP() << s_skip_reason;
    }
}

const char* S3PocoHttpClientTest::get_config_or_env(const std::string& config_value, const char* env_name) {
    return config_value.empty() ? std::getenv(env_name) : config_value.c_str();
}

void S3PocoHttpClientTest::apply_endpoint_override(Aws::Client::ClientConfiguration* config) {
    const char* endpoint = get_config_or_env(config::object_storage_endpoint, "STARROCKS_UT_S3_ENDPOINT");
    if (endpoint != nullptr) {
        config->endpointOverride = endpoint;
    }
}

void S3PocoHttpClientTest::put_object(const std::string& object_content) {
    Aws::Client::ClientConfiguration config = S3ClientFactory::getClientConfig();
    apply_endpoint_override(&config);

    auto credentials = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(ak, sk);
    auto client = std::make_shared<Aws::S3::S3Client>(std::move(credentials), std::move(config),
                                                      Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never, true);

    std::shared_ptr<Aws::IOStream> stream = Aws::MakeShared<Aws::StringStream>("", object_content);

    Aws::S3::Model::PutObjectRequest request;
    request.SetBucket(s_bucket_name);
    request.SetKey(kObjectName);
    request.SetBody(stream);

    Aws::S3::Model::PutObjectOutcome outcome = client->PutObject(request);
    CHECK(outcome.IsSuccess()) << outcome.GetError().GetMessage();
}

TEST_F(S3PocoHttpClientTest, TestNormalAccess) {
    Aws::Client::ClientConfiguration config = S3ClientFactory::getClientConfig();
    apply_endpoint_override(&config);
    // Set timeout for faster test execution
    config.connectTimeoutMs = 500;
    config.requestTimeoutMs = 2000;
    // Create a custom retry strategy
    int maxRetries = 2;
    long scaleFactor = 25;
    std::shared_ptr<Aws::Client::RetryStrategy> retryStrategy =
            std::make_shared<Aws::Client::DefaultRetryStrategy>(maxRetries, scaleFactor);

    // Create a client configuration object and set the custom retry strategy
    config.retryStrategy = retryStrategy;

    auto credentials = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(ak, sk);

    auto client = std::make_shared<Aws::S3::S3Client>(std::move(credentials), std::move(config),
                                                      Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never, true);

    auto stream = std::make_unique<starrocks::io::S3InputStream>(client, s_bucket_name, kObjectName);
    char buf[6];
    ASSIGN_OR_ABORT(auto r, stream->read(buf, sizeof(buf)));
    ASSERT_EQ("012345", std::string_view(buf, r));
}

TEST_F(S3PocoHttpClientTest, TestErrorEndpoint) {
    Aws::Client::ClientConfiguration config = S3ClientFactory::getClientConfig();
    config.endpointOverride = "http://127.0.0.1";
    // Set very short timeout for faster failure detection
    config.connectTimeoutMs = 100;
    config.requestTimeoutMs = 200;
    // Disable retry for error test to speed up
    int maxRetries = 0;
    long scaleFactor = 25;
    std::shared_ptr<Aws::Client::RetryStrategy> retryStrategy =
            std::make_shared<Aws::Client::DefaultRetryStrategy>(maxRetries, scaleFactor);

    // Create a client configuration object and set the custom retry strategy
    config.retryStrategy = retryStrategy;

    auto credentials = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(ak, sk);
    auto client = std::make_shared<Aws::S3::S3Client>(std::move(credentials), std::move(config),
                                                      Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never, true);

    auto stream = std::make_unique<starrocks::io::S3InputStream>(client, s_bucket_name, kObjectName);
    char buf[6];
    auto r = stream->read(buf, sizeof(buf));
    EXPECT_TRUE(r.status().message().find("Poco::Exception") != std::string::npos);
}

TEST_F(S3PocoHttpClientTest, TestErrorAkSk) {
    Aws::Client::ClientConfiguration config = S3ClientFactory::getClientConfig();
    apply_endpoint_override(&config);
    // Set timeout for faster test execution
    config.connectTimeoutMs = 500;
    config.requestTimeoutMs = 2000;
    // Reduce retry for error test to speed up
    int maxRetries = 1;
    long scaleFactor = 25;
    std::shared_ptr<Aws::Client::RetryStrategy> retryStrategy =
            std::make_shared<Aws::Client::DefaultRetryStrategy>(maxRetries, scaleFactor);

    // Create a client configuration object and set the custom retry strategy
    config.retryStrategy = retryStrategy;

    std::string error_sk = "12345";
    auto credentials = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(ak, error_sk.data());
    auto client = std::make_shared<Aws::S3::S3Client>(std::move(credentials), std::move(config),
                                                      Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never, true);

    auto stream = std::make_unique<starrocks::io::S3InputStream>(client, s_bucket_name, kObjectName);
    char buf[6];
    auto r = stream->read(buf, sizeof(buf));
    EXPECT_TRUE(r.status().message().find("SdkResponseCode=403") != std::string::npos);
}

TEST_F(S3PocoHttpClientTest, TestNotFoundKey) {
    Aws::Client::ClientConfiguration config = S3ClientFactory::getClientConfig();
    apply_endpoint_override(&config);
    // Set timeout for faster test execution
    config.connectTimeoutMs = 500;
    config.requestTimeoutMs = 2000;
    // Reduce retry for error test to speed up
    int maxRetries = 1;
    long scaleFactor = 25;
    std::shared_ptr<Aws::Client::RetryStrategy> retryStrategy =
            std::make_shared<Aws::Client::DefaultRetryStrategy>(maxRetries, scaleFactor);

    // Create a client configuration object and set the custom retry strategy
    config.retryStrategy = retryStrategy;

    auto credentials = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(ak, sk);

    auto client = std::make_shared<Aws::S3::S3Client>(std::move(credentials), std::move(config),
                                                      Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never, true);

    auto stream = std::make_unique<starrocks::io::S3InputStream>(client, s_bucket_name, "not_found_key");
    char buf[6];
    auto r = stream->read(buf, sizeof(buf));
    EXPECT_TRUE(r.status().message().find("SdkResponseCode=404") != std::string::npos);
    // ErrorCode 16 means RESOURCE_NOT_FOUND
    EXPECT_TRUE(r.status().message().find("SdkErrorType=16") != std::string::npos);
}

// The timeouts a caller hands to makeHTTPSession() have to reach the session. They used to be
// dropped: getSession() consumed only connection_timeout, to bound the pool wait, and returned
// without touching send/receive, so object_storage_request_timeout_ms had no effect on this path
// and a read that stopped receiving waited out Poco's own default instead.
//
// No network is involved -- Poco connects lazily on sendRequest(), so constructing a session for
// an address nothing listens on is enough to inspect what was applied to it.
TEST(PocoSessionTimeoutTest, SendAndReceiveTimeoutsReachTheSession) {
    const Poco::Timespan connect(1 * 1000000);
    const Poco::Timespan request(5 * 1000000);
    ConnectionTimeouts timeouts(connect, request, request);

    Poco::URI uri("http://127.0.0.1:1/");
    auto session = makeHTTPSession(uri, timeouts, false);

    EXPECT_EQ(request.totalMicroseconds(), session->getSendTimeout().totalMicroseconds());
    EXPECT_EQ(request.totalMicroseconds(), session->getReceiveTimeout().totalMicroseconds());
}

// A request with no timeout must not inherit the previous borrower's. Sessions are pooled per
// endpoint rather than per client, and clients sharing an endpoint do not share a timeout: a
// RENAME_FILE client carries object_storage_rename_file_request_timeout_ms while an ordinary read
// carries the runtime-mutable object_storage_request_timeout_ms. Checking out a session must
// therefore put it in the state this request asked for, not leave it in the state the last one did.
TEST(PocoSessionTimeoutTest, UnsetTimeoutDoesNotInheritThePreviousRequests) {
    Poco::Net::HTTPClientSession session("127.0.0.1", 1);
    const Poco::Timespan pristine = session.getReceiveTimeout();

    // A client with a timeout borrows it first.
    const Poco::Timespan thirty(30 * 1000000);
    apply_request_timeouts(session, ConnectionTimeouts(Poco::Timespan(1 * 1000000), thirty, thirty));
    ASSERT_EQ(thirty.totalMicroseconds(), session.getReceiveTimeout().totalMicroseconds());

    // A client without one borrows it next, and must not be left on the 30 s above.
    ConnectionTimeouts unset(Poco::Timespan(1 * 1000000), Poco::Timespan(-1 * 1000), Poco::Timespan(-1 * 1000));
    apply_request_timeouts(session, unset);

    EXPECT_EQ(pristine.totalMicroseconds(), session.getReceiveTimeout().totalMicroseconds());
    EXPECT_EQ(pristine.totalMicroseconds(), session.getSendTimeout().totalMicroseconds());
}

// Zero explicitly disables the request timeout. It must not be confused with an unset (negative)
// timeout and restored to Poco's default, especially after a pooled session carried a positive
// timeout for its previous borrower.
TEST(PocoSessionTimeoutTest, ZeroTimeoutDisablesThePreviousRequestsTimeout) {
    Poco::Net::HTTPClientSession session("127.0.0.1", 1);
    const Poco::Timespan thirty(30 * 1000000);
    apply_request_timeouts(session, ConnectionTimeouts(Poco::Timespan(1 * 1000000), thirty, thirty));
    ASSERT_EQ(thirty.totalMicroseconds(), session.getReceiveTimeout().totalMicroseconds());

    const Poco::Timespan zero(0);
    apply_request_timeouts(session, ConnectionTimeouts(Poco::Timespan(1 * 1000000), zero, zero));

    EXPECT_EQ(0, session.getReceiveTimeout().totalMicroseconds());
    EXPECT_EQ(0, session.getSendTimeout().totalMicroseconds());
}

// Keep-alive belongs to the pool, not to a single request: ConnectionTimeouts default-initializes
// http_keep_alive_timeout to zero, and pushing that onto a pooled session would work against the
// pool, which exists to reuse connections.
TEST(PocoSessionTimeoutTest, KeepAliveTimeoutIsLeftAlone) {
    Poco::Net::HTTPClientSession session("127.0.0.1", 1);
    const Poco::Timespan before = session.getKeepAliveTimeout();

    ConnectionTimeouts timeouts(Poco::Timespan(1 * 1000000), Poco::Timespan(5 * 1000000), Poco::Timespan(5 * 1000000));
    ASSERT_EQ(0, timeouts.http_keep_alive_timeout.totalMicroseconds());
    apply_request_timeouts(session, timeouts);

    EXPECT_EQ(before.totalMicroseconds(), session.getKeepAliveTimeout().totalMicroseconds());
}

// A peer that completes the TCP handshake and then never answers -- the half-open flow a NAT
// leaves behind when it forgets an idle entry -- used to cost connect_timeout + 2 x receive_timeout
// on a single socket. The TLS handshake spent the connect timeout without failing, because
// connectSSL() discarded the ERR_SSL_WANT_READ that handleError() returns instead of throwing; the
// first write then re-entered the handshake for a full receive timeout; and mustRetry() polled for
// another full receive timeout on top before giving up. With the timeouts below that is 1 + 5 + 5
// seconds to fail a request the caller asked to bound at 5, and with the defaults a stalled
// PutObject cost 30 + 60 + 60 on a production CN. Fixed in thirdparty/patches, so this test only
// passes against a Poco built with that patch applied.
TEST(PocoSessionTimeoutTest, StalledPeerCostsOneTimeoutNotThree) {
    Poco::Net::initializeSSL();

    // Accept connections and hold them open without ever writing a byte.
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    std::atomic<bool> stop{false};
    std::vector<Poco::Net::StreamSocket> accepted;
    std::thread acceptor([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            if (listener.poll(Poco::Timespan(0, 100 * 1000), Poco::Net::Socket::SELECT_READ)) {
                accepted.push_back(listener.acceptConnection());
            }
        }
    });

    const Poco::Timespan connect(1 * 1000000);
    const Poco::Timespan request(5 * 1000000);
    const Poco::URI uri("https://127.0.0.1:" + std::to_string(listener.address().port()) + "/");

    int64_t elapsed_us;
    {
        auto session = makeHTTPSession(uri, ConnectionTimeouts(connect, request, request), false);
        Poco::Net::HTTPRequest req(Poco::Net::HTTPRequest::HTTP_GET, "/", Poco::Net::HTTPMessage::HTTP_1_1);
        Poco::Net::HTTPResponse response;
        // Session construction can initialize the TLS context and load CA certificates. Only
        // measure the request, using a monotonic clock so wall-clock adjustments cannot affect it.
        const auto started = std::chrono::steady_clock::now();
        EXPECT_THROW(
                {
                    session->sendRequest(req);
                    session->receiveResponse(response);
                },
                Poco::TimeoutException);
        elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
                             .count();
    }

    stop.store(true, std::memory_order_relaxed);
    acceptor.join();

    // Lower bound: the request has to have actually waited on the peer, so a session that fails
    // for some unrelated reason does not pass this test by being fast.
    EXPECT_GE(elapsed_us, connect.totalMicroseconds() / 2)
            << "gave up after " << elapsed_us / 1000000.0 << " s, before it could have reached the peer";
    // Upper bound: one timeout, not three. Unpatched Poco takes connect + 2 x receive = 11 s here.
    EXPECT_LT(elapsed_us, (connect + request).totalMicroseconds())
            << "one stalled connection took " << elapsed_us / 1000000.0 << " s";

    Poco::Net::uninitializeSSL();
}

// ---- Pooled sessions the server closed while idle (hermetic, local socket server) ----

namespace {

// A one-connection HTTP server on 127.0.0.1: answers one request with an empty keep-alive 200, then either closes
// the connection right away (what S3 does to an idle keep-alive connection) or keeps it open until destroyed.
class OneShotHttpServer {
public:
    explicit OneShotHttpServer(bool close_after_response)
            : _server(Poco::Net::SocketAddress("127.0.0.1", 0)), _close(close_after_response) {
        _thread = std::thread([this]() { _serve(); });
    }
    ~OneShotHttpServer() {
        _stop.set_value();
        _thread.join();
    }
    Poco::URI uri() const { return Poco::URI("http://127.0.0.1:" + std::to_string(_server.address().port()) + "/"); }
    // Returns once the server has written the response (and closed, when close_after_response).
    void wait_responded() { _responded.get_future().wait(); }

private:
    void _serve() {
        // Wait for a client without blocking forever, so a failed test cannot hang the destructor.
        while (!_server.poll(Poco::Timespan(0, 100 * 1000), Poco::Net::Socket::SELECT_READ)) {
            if (_stop_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready) return;
        }
        Poco::Net::StreamSocket conn = _server.acceptConnection();
        std::string request;
        char buf[4096];
        while (request.find("\r\n\r\n") == std::string::npos) {
            int n = conn.receiveBytes(buf, sizeof(buf));
            if (n <= 0) break;
            request.append(buf, n);
        }
        const std::string response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
        conn.sendBytes(response.data(), static_cast<int>(response.size()));
        if (_close) conn.close();
        _responded.set_value();
        _stop_future.wait();
    }

    Poco::Net::ServerSocket _server;
    const bool _close;
    std::promise<void> _responded;
    std::promise<void> _stop;
    std::shared_future<void> _stop_future{_stop.get_future().share()};
    std::thread _thread;
};

// Sends one GET on a pooled session and returns it to the pool still connected.
void do_one_request(const Poco::URI& uri, const ConnectionTimeouts& timeouts) {
    auto session = makeHTTPSession(uri, timeouts, false);
    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, "/", Poco::Net::HTTPMessage::HTTP_1_1);
    session->sendRequest(request);
    Poco::Net::HTTPResponse response;
    session->receiveResponse(response);
    ASSERT_EQ(Poco::Net::HTTPResponse::HTTP_OK, response.getStatus());
    ASSERT_TRUE(session->connected());
}

const ConnectionTimeouts kTimeouts(Poco::Timespan(1, 0), Poco::Timespan(3, 0), Poco::Timespan(3, 0));

} // namespace

// An unconnected session has nothing to check.
TEST(PocoSessionPoolTest, UnconnectedSessionIsNotPeerClosed) {
    Poco::Net::HTTPClientSession session("127.0.0.1", 1);
    EXPECT_FALSE(is_peer_closed_while_idle(session));
}

// S3 closes idle keep-alive connections while they sit in the pool. Checking such a session out must reset it, so
// the next sendRequest() reconnects instead of writing into a dead connection.
TEST(PocoSessionPoolTest, ResetsASessionTheServerClosedWhileIdle) {
    OneShotHttpServer server(/*close_after_response=*/true);
    do_one_request(server.uri(), kTimeouts);
    server.wait_responded();
    // Give the server's FIN time to reach the client socket (loopback: well under this).
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    auto session = makeHTTPSession(server.uri(), kTimeouts, false);
    EXPECT_FALSE(session->connected());
}

// A connection the server still holds open must be reused, not reset.
TEST(PocoSessionPoolTest, KeepsALiveIdleSession) {
    OneShotHttpServer server(/*close_after_response=*/false);
    do_one_request(server.uri(), kTimeouts);
    server.wait_responded();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    auto session = makeHTTPSession(server.uri(), kTimeouts, false);
    EXPECT_TRUE(session->connected());
    EXPECT_FALSE(is_peer_closed_while_idle(*session));
}

// A pooled socket that cannot even be polled is no use to the next request either: it counts as closed, so checking
// it out resets the session instead of throwing out of the request.
TEST(PocoSessionPoolTest, SessionWhoseSocketCannotBePolledCountsAsClosed) {
    // A connected session with no HTTP exchange, thread or blocking read: the kernel completes the handshake from
    // the listen backlog, and the check under test only polls the socket.
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    Poco::Net::HTTPClientSession session;
    session.socket().connect(listener.address(), Poco::Timespan(3, 0));
    ASSERT_TRUE(session.connected());

    // Swap the connection's descriptor for /dev/null, which epoll (Poco's poll() on Linux) refuses, so poll() throws.
    // The session still owns, and closes when destroyed, a valid descriptor.
    const int devnull = ::open("/dev/null", O_RDONLY);
    ASSERT_GE(devnull, 0);
    ASSERT_GE(::dup2(devnull, session.socket().impl()->sockfd()), 0);
    ::close(devnull);

    EXPECT_TRUE(is_peer_closed_while_idle(session));
}

} // namespace starrocks::poco
