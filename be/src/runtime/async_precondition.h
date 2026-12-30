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

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "runtime/query_context_lifetime.h"

namespace starrocks {

// Something a fragment needs before its drivers can run, made ready by a thread outside the query: for example a
// UDF module that a background pool compiles. Preparing the fragment only starts the work, so a slow one blocks no
// RPC and no execution thread.
class AsyncPrecondition {
public:
    virtual ~AsyncPrecondition() = default;

    // Once true, stays true. Ready does not mean successful: whoever uses the result checks its status.
    virtual bool is_ready() const = 0;

    // Runs `callback` once, on the thread that makes this ready, after is_ready() turned true. Returns false and drops
    // the callback when this is ready already.
    virtual bool add_ready_callback(std::function<void()> callback) = 0;

    // For the reasons a driver reports while it waits.
    virtual std::string name() const = 0;
};

// The AsyncPreconditions of a fragment, which its drivers wait for in PRECONDITION_BLOCK beside their operators'
// dependencies and runtime filters.
//
// Conditions are added while the fragment prepares (an expression's open(), from a plan node's init() or an operator
// factory's prepare()), before any driver is submitted. Each driver checks all_ready() when it is submitted and, while
// blocked, when the poller polls it. With the event scheduler nothing polls, so a driver adds a waiter that wakes it,
// and every condition, once ready, wakes the waiters (see enable_wakeups()).
class AsyncPreconditions {
public:
    AsyncPreconditions() = default;
    AsyncPreconditions(const AsyncPreconditions&) = delete;
    AsyncPreconditions& operator=(const AsyncPreconditions&) = delete;

    // Makes every condition, once ready, wake the waiters; conditions added before are reached too. Called when the
    // fragment's state joins its query, before the fragment prepares.
    //
    // A condition outlives the queries that wait for it, so it wakes the waiters only while `query` lasts. That is
    // enough, with no need to find the fragment: a waiter is added when its driver is submitted, and a fragment whose
    // drivers were submitted stays in its query until the query ends, whereas one that leaves the query earlier (it
    // failed to prepare) has no waiters.
    void enable_wakeups(QueryContextLifetimeWeakPtr query);

    void add(std::shared_ptr<AsyncPrecondition> condition);

    bool empty() const;

    bool all_ready() const;

    // The names of the conditions not ready yet.
    std::string waiting_for() const;

    // A driver that waits under the event scheduler; `wake` must stay valid while the fragment lives.
    void add_waiter(std::function<void()> wake);

    // Runs every waiter, outside the lock. A waiter added after a condition became ready is not missed: its driver
    // checks all_ready() after adding it.
    void wake_waiters() const;

private:
    // Shared with the wakers, which may run after the fragment is gone.
    struct Waiters {
        void add(std::function<void()> wake);
        void wake_all() const;

        mutable std::mutex lock;
        std::vector<std::function<void()>> wakes;
    };

    mutable std::mutex _lock;
    std::function<void()> _waker;
    std::vector<std::shared_ptr<AsyncPrecondition>> _conditions;
    const std::shared_ptr<Waiters> _waiters = std::make_shared<Waiters>();
};

} // namespace starrocks
