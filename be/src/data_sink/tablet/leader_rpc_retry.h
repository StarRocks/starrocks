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

#include <algorithm>
#include <cstdint>
#include <functional>

#include "base/time/monotime.h"
#include "base/time/time.h"
#include "common/status.h"
#include "gen_cpp/StatusCode_types.h"
#include "gen_cpp/Types_types.h"

namespace starrocks {

// The clock and the sleep the loop uses. Production passes the default; tests pass a fake clock.
struct LeaderRpcClock {
    std::function<int64_t()> now_ms = [] { return MonotonicMillis(); };
    std::function<void(int64_t)> sleep_ms = [](int64_t ms) { SleepFor(MonoDelta::FromMilliseconds(ms)); };
};

// Sends a request to the leader FE again while it answers LEADER_TRANSFERRED, from an FE that is not the active
// leader, or SERVICE_UNAVAILABLE, from a leader that throttles create-partition requests. No attempt starts at or
// after deadline_ms; the attempt in flight runs to its own end. The address is read before every attempt, so a retry
// follows a leader change once a heartbeat announced it. A transport error returns at once: ThriftRpcHelper already
// retries those within an attempt.
//
// deadline_ms is on clock.now_ms(). cancelled, when given, is asked before every attempt and before every backoff:
// once it answers true, nothing more is sent and the call returns Cancelled. The return value is the transport
// status; the FE's answer stays in result->status.
template <typename Result>
Status call_leader_with_retry(const std::function<TNetworkAddress()>& leader_address,
                              const std::function<Status(const TNetworkAddress&, int timeout_ms, Result*)>& call,
                              int64_t deadline_ms, Result* result, const LeaderRpcClock& clock = {},
                              const std::function<bool()>& cancelled = {}) {
    const auto cancel_requested = [&cancelled] { return cancelled && cancelled(); };
    int attempts = 0;
    while (true) {
        if (cancel_requested()) {
            return Status::Cancelled("the load was cancelled while calling the leader FE");
        }
        TNetworkAddress address = leader_address();
        int64_t left_ms = deadline_ms - clock.now_ms();
        if (left_ms <= 0) {
            if (attempts == 0) {
                return Status::TimedOut("no time left to call the leader FE");
            }
            return Status::OK();
        }
        ++attempts;
        // A Thrift read leaves the fields an answer does not carry as they were, so every attempt starts from an
        // empty result: a refusal's message must not ride along on the answer that follows it.
        *result = Result();
        RETURN_IF_ERROR(call(address, static_cast<int>(std::min<int64_t>(left_ms, INT32_MAX)), result));
        if (result->status.status_code != TStatusCode::LEADER_TRANSFERRED &&
            result->status.status_code != TStatusCode::SERVICE_UNAVAILABLE) {
            return Status::OK();
        }
        // Back off from the second refusal on, so only the third and later attempts wait. The backoff is at most 5 s
        // and at most half the time left, rounded up, so another attempt follows it even on a short budget. A load
        // cancelled during the refused call stops at the top of the loop without waiting.
        const int64_t left_after_call_ms = deadline_ms - clock.now_ms();
        if (attempts >= 2 && left_after_call_ms > 0 && !cancel_requested()) {
            clock.sleep_ms(std::min<int64_t>(5000, (left_after_call_ms + 1) / 2));
        }
    }
}

// Calls the leader with a budget of budget_ms from now. A stream load can carry a query_timeout of 0, which gives a
// budget of 0: the request then goes out once, with that budget as its timeout, and is not sent again.
template <typename Result>
Status call_leader_within_budget(const std::function<TNetworkAddress()>& leader_address,
                                 const std::function<Status(const TNetworkAddress&, int timeout_ms, Result*)>& call,
                                 int64_t budget_ms, Result* result, const LeaderRpcClock& clock = {},
                                 const std::function<bool()>& cancelled = {}) {
    if (budget_ms <= 0) {
        if (cancelled && cancelled()) {
            return Status::Cancelled("the load was cancelled while calling the leader FE");
        }
        return call(leader_address(), static_cast<int>(budget_ms), result);
    }
    return call_leader_with_retry<Result>(leader_address, call, clock.now_ms() + budget_ms, result, clock, cancelled);
}

} // namespace starrocks
