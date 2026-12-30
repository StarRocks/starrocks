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

#include "runtime/async_precondition.h"

namespace starrocks {

void AsyncPreconditions::enable_wakeups(QueryContextLifetimeWeakPtr query) {
    std::function<void()> waker = [query = std::move(query), waiters = _waiters]() {
        // Holding the query holds every fragment that has waiters, and so their drivers.
        if (auto alive = query.lock(); alive != nullptr) {
            waiters->wake_all();
        }
    };
    std::vector<std::shared_ptr<AsyncPrecondition>> added;
    {
        std::lock_guard guard(_lock);
        _waker = waker;
        added = _conditions;
    }
    // A condition added from now on gets the waker in add(); one added before gets it here. One that is ready already
    // drops it, which misses nothing: a driver checks all_ready() when it is submitted.
    for (const auto& condition : added) {
        condition->add_ready_callback(waker);
    }
}

void AsyncPreconditions::add(std::shared_ptr<AsyncPrecondition> condition) {
    std::function<void()> waker;
    {
        std::lock_guard guard(_lock);
        _conditions.emplace_back(condition);
        waker = _waker;
    }
    if (waker) {
        condition->add_ready_callback(std::move(waker));
    }
}

bool AsyncPreconditions::empty() const {
    std::lock_guard guard(_lock);
    return _conditions.empty();
}

bool AsyncPreconditions::all_ready() const {
    std::lock_guard guard(_lock);
    for (const auto& condition : _conditions) {
        if (!condition->is_ready()) {
            return false;
        }
    }
    return true;
}

std::string AsyncPreconditions::waiting_for() const {
    std::lock_guard guard(_lock);
    std::string names;
    for (const auto& condition : _conditions) {
        if (!condition->is_ready()) {
            names.append(names.empty() ? "" : ",").append(condition->name());
        }
    }
    return names;
}

void AsyncPreconditions::add_waiter(std::function<void()> wake) {
    _waiters->add(std::move(wake));
}

void AsyncPreconditions::wake_waiters() const {
    _waiters->wake_all();
}

void AsyncPreconditions::Waiters::add(std::function<void()> wake) {
    std::lock_guard guard(lock);
    wakes.emplace_back(std::move(wake));
}

void AsyncPreconditions::Waiters::wake_all() const {
    std::vector<std::function<void()>> copy;
    {
        std::lock_guard guard(lock);
        copy = wakes;
    }
    for (const auto& wake : copy) {
        wake();
    }
}

} // namespace starrocks
