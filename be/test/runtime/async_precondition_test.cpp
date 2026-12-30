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

#include <gtest/gtest.h>

#include <functional>
#include <string>
#include <vector>

namespace starrocks {

namespace {

struct Condition final : public AsyncPrecondition {
    bool is_ready() const override { return ready; }
    bool add_ready_callback(std::function<void()> callback) override {
        if (ready) {
            return false;
        }
        callbacks.emplace_back(std::move(callback));
        return true;
    }
    std::string name() const override { return "condition"; }
    void make_ready() {
        ready = true;
        for (auto& callback : callbacks) {
            callback();
        }
    }
    bool ready = false;
    std::vector<std::function<void()>> callbacks;
};

} // namespace

TEST(AsyncPreconditionsTest, wakes_waiters_when_a_condition_is_ready) {
    AsyncPreconditions conditions;
    ASSERT_TRUE(conditions.empty());
    ASSERT_TRUE(conditions.all_ready());
    auto query = std::make_shared<QueryContextLifetime>();
    conditions.enable_wakeups(query);
    int woken = 0;
    auto first = std::make_shared<Condition>();
    auto second = std::make_shared<Condition>();
    conditions.add(first);
    conditions.add(second);
    conditions.add_waiter([&woken] { ++woken; });
    ASSERT_FALSE(conditions.all_ready());
    ASSERT_EQ(conditions.waiting_for(), "condition,condition");

    first->make_ready();
    ASSERT_EQ(woken, 1);
    ASSERT_FALSE(conditions.all_ready());
    second->make_ready();
    ASSERT_EQ(woken, 2);
    ASSERT_TRUE(conditions.all_ready());
    ASSERT_EQ(conditions.waiting_for(), "");
}

// A condition added before wakeups are enabled wakes the waiters too.
TEST(AsyncPreconditionsTest, wakeups_reach_conditions_added_before) {
    AsyncPreconditions conditions;
    auto early = std::make_shared<Condition>();
    auto ready = std::make_shared<Condition>();
    ready->make_ready();
    conditions.add(early);
    conditions.add(ready);
    auto query = std::make_shared<QueryContextLifetime>();
    conditions.enable_wakeups(query);
    int woken = 0;
    conditions.add_waiter([&woken] { ++woken; });
    ASSERT_EQ(early->callbacks.size(), 1u);
    ASSERT_EQ(ready->callbacks.size(), 0u);
    ASSERT_EQ(conditions.waiting_for(), "condition");

    early->make_ready();
    ASSERT_EQ(woken, 1);
    ASSERT_TRUE(conditions.all_ready());
}

// A condition made ready after its query ended, and its fragment with it, wakes nothing.
TEST(AsyncPreconditionsTest, no_wakeup_after_the_query) {
    auto condition = std::make_shared<Condition>();
    int woken = 0;
    {
        AsyncPreconditions conditions;
        auto query = std::make_shared<QueryContextLifetime>();
        conditions.enable_wakeups(query);
        conditions.add(condition);
        conditions.add_waiter([&woken] { ++woken; });
        query.reset();
    }
    condition->make_ready();
    ASSERT_EQ(woken, 0);
}

} // namespace starrocks
