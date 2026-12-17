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

#include <aws/core/http/HttpClientFactory.h>
#include <aws/core/http/curl/CurlHttpClient.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include "base/metrics.h"
#include "platform/aws/object_storage_shared_dns.h"

namespace starrocks {

// Fast retry for small object storage requests.
//
// Object storage now and then answers a small request one or two seconds late, while the same request sent
// again is answered within tens of milliseconds. Fast retry gives the SDK's first attempt of such a request a
// short whole-request timeout; a ranged GET gets a limit on the time it may go without receiving a byte instead,
// so that a transfer that is slow but moving is never cut. When a send with the short timeout times out, it is
// aborted and the same signed request is sent again at once, without the SDK's retry back-off. At most FastRetryPolicy::short_attempts sends
// carry the short timeout, each with a token from the budget. Once they are used up or no token is left, the next
// send is an ordinary one.
//
// It has three parts, so that a new request class, another way to set the threshold or another HTTP stack only
// changes one of them:
// - classification: classify_fast_retry_request() tells the class of a request from its shape;
// - the policy table: fast_retry_policy() gives the short timeout, the number of sends that carry it and the
//   body size limit of a class, from BE configs;
// - the executor: FastRetryCurlHttpClient sends a request as the policy of its class says. Only this part
//   depends on the HTTP stack.
// The budget (FastRetryBudget) and the metrics (ObjectStorageFastRetryMetrics) are kept per class.

enum class FastRetryRequestClass : uint8_t {
    PUT_OBJECT = 0,
    HEAD_OBJECT = 1,
    GET_OBJECT = 2,
};
inline constexpr size_t kNumFastRetryRequestClasses = 3;

const char* fast_retry_request_class_name(FastRetryRequestClass request_class);

// The class of a request, or nullopt when fast retry does not apply to it. Only the SDK's first attempt of a
// request qualifies, so the SDK's own retries keep their timing.
// - PUT_OBJECT: a PUT to an object key with a non-empty body of known length and no query string, sent as is
//   (no transfer encoding, no aws-chunked content encoding) and not conditional (no If-Match or If-None-Match).
//   This leaves out multipart uploads, copies and writes of sub-resources such as tags.
// - HEAD_OBJECT: a HEAD on an object key with no query string.
// - GET_OBJECT: a GET of a closed byte range (Range: bytes=first-last) of an object key with no query string. A
//   resend writes the body from the start of the same response stream again, which starts over from the first
//   byte of the range.
std::optional<FastRetryRequestClass> classify_fast_retry_request(const Aws::Http::HttpRequest& request);

inline constexpr int32_t kMaxFastRetryShortAttempts = 3;

struct FastRetryPolicy {
    // Whole-request timeout of a send that carries the short timeout. For GET_OBJECT, the longest time such a send may
    // go without receiving a byte, from its start. 0 turns fast retry off.
    int64_t timeout_ms = 0;
    // Largest number of sends that carry the short timeout, 1 to kMaxFastRetryShortAttempts. A send carries it only
    // with a token from the budget. Once these sends are used up or no token is left, the next send is an ordinary
    // one.
    int32_t short_attempts = 1;
    // Largest request body the class covers. For GET_OBJECT, the largest byte range.
    int64_t max_body_bytes = 0;
    // Upper bound of the extra requests, in percent of the requests of the class. 0 turns fast retry off.
    int32_t budget_percent = 0;
    // Most tokens that the budget of the class holds on one client. 0 turns fast retry off.
    int64_t budget_max_tokens = 0;

    bool enabled() const { return timeout_ms > 0 && budget_percent > 0 && budget_max_tokens > 0; }
};

// The current policy of a class, read from the mutable BE configs.
FastRetryPolicy fast_retry_policy(FastRetryRequestClass request_class);

// Bounds the extra requests that fast retry sends for one class on one client. A send takes a whole token before
// it carries the short timeout, keeps it when the send times out and gives it back otherwise; a send that finds no
// whole token goes without the short timeout. Every request of the class that completes without such a timeout
// adds budget_percent / 100 of a token. A client starts with budget_max_tokens, which is also the cap. Since a token
// is taken before the send, concurrent sends cannot overdraw it: the extra requests stay within budget_percent of the
// requests plus budget_max_tokens, and fast retry stops by itself when the object storage is slow as a whole. How
// many sends carry the short timeout at the same time depends on the tokens left when they start: requests that
// complete while tokens are held still add their share, so the sends that hold a token can outnumber the cap.
// The budget counts the tokens in use, that is taken and not yet given back or earned again, and the tokens left
// are the cap minus them, never less than 0. The cap comes with the policy of each request, so a change of it
// applies to the requests that start after it, also on the clients that exist already, and does not clear the
// tokens in use.
// A GET_OBJECT send takes its token only when its idle limit has run out, to abort the send: it holds none while it
// runs, so the GETs in flight are all watched however many there are. Without a token it is not aborted.
class FastRetryBudget {
public:
    // Takes a whole token for a send that carries the short timeout. Returns false, and takes nothing, when less than
    // a whole token is left under max_tokens.
    bool try_acquire(int64_t max_tokens);
    // Gives back the token of a send that did not time out.
    void release() { give_back(kMilliTokensPerToken); }
    void on_completed(int32_t budget_percent) {
        give_back(static_cast<int64_t>(budget_percent) * kMilliTokensPerPercent);
    }

    // Whole tokens left under max_tokens, 0 when none is left.
    int64_t tokens(int64_t max_tokens) const;

private:
    static constexpr int64_t kMilliTokensPerToken = 1000;
    static constexpr int64_t kMilliTokensPerPercent = kMilliTokensPerToken / 100;

    // Takes milli_tokens off the tokens in use, down to none, so that the tokens left never exceed the cap.
    void give_back(int64_t milli_tokens);

    std::atomic<int64_t> _used_milli_tokens{0};
};

enum class FastRetryResult : uint8_t {
    // A send that carried the short timeout timed out and was aborted.
    EXPIRED = 0,
    // A resend got a response within the short timeout.
    RESEND_FAST = 1,
    // A resend got a response, but took longer than the short timeout.
    RESEND_SLOW = 2,
    // A resend ended with a network error. The SDK retries the request as it does without fast retry.
    RESEND_ERROR = 3,
    // A send went without the short timeout because the budget had run out; for GET_OBJECT, a send whose idle
    // limit ran out was not aborted because the budget had run out.
    NO_BUDGET = 4,
};
inline constexpr size_t kNumFastRetryResults = 5;

// object_storage_fast_retry_total{request="put_object|head_object|get_object",
//                                 result="expired|resend_fast|resend_slow|resend_error|no_budget"}
class ObjectStorageFastRetryMetrics {
public:
    ObjectStorageFastRetryMetrics();

    static ObjectStorageFastRetryMetrics* instance();

    void install(MetricRegistry* registry);
    void increment(FastRetryRequestClass request_class, FastRetryResult result);
    int64_t value(FastRetryRequestClass request_class, FastRetryResult result) const;

private:
    IntCounter* counter(FastRetryRequestClass request_class, FastRetryResult result) const;

    std::array<std::unique_ptr<IntCounter>, kNumFastRetryRequestClasses * kNumFastRetryResults> _counters;
    MetricRegistry* _registry = nullptr;
};

// The SDK's curl HTTP client with fast retry. Requests that fast retry does not apply to, and every request while
// enable_object_storage_fast_retry is false, are sent unchanged.
// A resend takes a new connection: after an error the SDK replaces the handle of the aborted send with a new one
// on top of its pool, and the resend gets that handle.
class FastRetryCurlHttpClient : public SharedDnsCurlHttpClient {
public:
    explicit FastRetryCurlHttpClient(const Aws::Client::ClientConfiguration& client_config)
            : SharedDnsCurlHttpClient(client_config) {}

    std::shared_ptr<Aws::Http::HttpResponse> MakeRequest(
            const std::shared_ptr<Aws::Http::HttpRequest>& request,
            Aws::Utils::RateLimits::RateLimiterInterface* readLimiter = nullptr,
            Aws::Utils::RateLimits::RateLimiterInterface* writeLimiter = nullptr) const override;

protected:
    void OverrideOptionsOnConnectionHandle(CURL* handle) const override;

private:
    std::shared_ptr<Aws::Http::HttpResponse> make_request_with_fast_retry(
            const std::shared_ptr<Aws::Http::HttpRequest>& request, FastRetryRequestClass request_class,
            const FastRetryPolicy& policy, Aws::Utils::RateLimits::RateLimiterInterface* read_limiter,
            Aws::Utils::RateLimits::RateLimiterInterface* write_limiter) const;

    mutable std::array<FastRetryBudget, kNumFastRetryRequestClasses> _budgets;
};

// Gives AWS SDK clients a FastRetryCurlHttpClient, except the clients created in a fs::ScopedPlainAwsHttpClient,
// which get a SharedDnsCurlHttpClient: the SDK's own curl client with the shared DNS cache. It leaves the global state of libcurl alone, like the SDK's default
// factory with initAndCleanupCurl = false: the BE process sets libcurl up itself.
class FastRetryHttpClientFactory : public Aws::Http::HttpClientFactory {
public:
    std::shared_ptr<Aws::Http::HttpClient> CreateHttpClient(
            const Aws::Client::ClientConfiguration& client_config) const override;
    std::shared_ptr<Aws::Http::HttpRequest> CreateHttpRequest(
            const Aws::String& uri, Aws::Http::HttpMethod method,
            const Aws::IOStreamFactory& stream_factory) const override;
    std::shared_ptr<Aws::Http::HttpRequest> CreateHttpRequest(
            const Aws::Http::URI& uri, Aws::Http::HttpMethod method,
            const Aws::IOStreamFactory& stream_factory) const override;
};

} // namespace starrocks
