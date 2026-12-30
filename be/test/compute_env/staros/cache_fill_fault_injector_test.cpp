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

#include "compute_env/staros/cache_fill_fault_injector.h"

#if defined(USE_STAROS) && defined(FIU_ENABLE) && defined(STARLET_HAS_CACHE_FILL_FAULT_INJECTOR)

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "base/failpoint/fail_point.h"
#include "base/utility/defer_op.h"

namespace starrocks {
namespace {

using Point = staros::starlet::fslib::CacheFillFaultPoint;

struct FaultCase {
    Point point;
    const char* name;
    absl::StatusCode code;
};

constexpr std::array<FaultCase, 4> kFaults = {{
        {Point::BEFORE_READ, "remote_io_block_read_error", absl::StatusCode::kUnavailable},
        {Point::SHORT_READ, "remote_io_block_short_read", absl::StatusCode::kDataLoss},
        {Point::BEFORE_COMPLETE, "remote_io_fill_complete_error", absl::StatusCode::kUnavailable},
        {Point::BEFORE_HANDLE_RELEASE, "remote_io_handle_release_pause", absl::StatusCode::kOk},
}};

void disable(failpoint::FailPoint& point) {
    PFailPointTriggerMode mode;
    mode.set_mode(FailPointTriggerModeType::DISABLE);
    point.setMode(mode);
}

class CacheFillFaultInjectorTest : public ::testing::Test {
protected:
    void SetUp() override {
        for (const auto& fault : kFaults) {
            auto* point = failpoint::FailPointRegistry::GetInstance()->get(fault.name);
            ASSERT_NE(nullptr, point) << fault.name;
            disable(*point);
        }
    }

    void TearDown() override {
        for (const auto& fault : kFaults) {
            if (auto* point = failpoint::FailPointRegistry::GetInstance()->get(fault.name); point != nullptr) {
                disable(*point);
            }
        }
    }

    static failpoint::FailPoint& registered_point(const char* name) {
        return *failpoint::FailPointRegistry::GetInstance()->get(name);
    }
};

TEST_F(CacheFillFaultInjectorTest, DisabledHooksDoNotCountAsHits) {
    for (const auto& fault : kFaults) {
        auto& point = registered_point(fault.name);
        const auto before = point.to_pb().trigger_count();
        EXPECT_TRUE(inject_cache_fill_fault(fault.point).ok()) << fault.name;
        EXPECT_EQ(before, point.to_pb().trigger_count()) << fault.name;
        EXPECT_EQ(0, point.to_pb().paused_thread_count()) << fault.name;
    }
}

class CacheFillErrorInjectorTest : public CacheFillFaultInjectorTest,
                                   public ::testing::WithParamInterface<FaultCase> {};

TEST_P(CacheFillErrorInjectorTest, OneShotIsIsolatedAndRecovers) {
    const auto fault = GetParam();
    auto& point = registered_point(fault.name);
    const auto before = point.to_pb().trigger_count();
    PFailPointTriggerMode mode;
    mode.set_mode(FailPointTriggerModeType::ENABLE_N_TIMES);
    mode.set_n_times(1);
    point.setMode(mode);

    for (const auto& other : kFaults) {
        if (other.point != fault.point) {
            EXPECT_TRUE(inject_cache_fill_fault(other.point).ok()) << other.name;
        }
    }
    EXPECT_EQ(before, point.to_pb().trigger_count());
    const auto status = inject_cache_fill_fault(fault.point);
    EXPECT_EQ(fault.code, status.code());
    EXPECT_EQ(std::string("injected ") + fault.name, status.message());
    EXPECT_EQ(before + 1, point.to_pb().trigger_count());
    EXPECT_TRUE(inject_cache_fill_fault(fault.point).ok());
    EXPECT_EQ(before + 1, point.to_pb().trigger_count());
}

TEST_P(CacheFillErrorInjectorTest, PersistentFailureStopsAfterDisarm) {
    const auto fault = GetParam();
    auto& point = registered_point(fault.name);
    const auto before = point.to_pb().trigger_count();
    PFailPointTriggerMode mode;
    mode.set_mode(FailPointTriggerModeType::ENABLE);
    point.setMode(mode);

    for (int i = 0; i < 2; ++i) {
        const auto status = inject_cache_fill_fault(fault.point);
        EXPECT_EQ(fault.code, status.code());
        EXPECT_EQ(std::string("injected ") + fault.name, status.message());
    }
    EXPECT_EQ(before + 2, point.to_pb().trigger_count());
    disable(point);
    EXPECT_TRUE(inject_cache_fill_fault(fault.point).ok());
    EXPECT_EQ(before + 2, point.to_pb().trigger_count());
}

INSTANTIATE_TEST_SUITE_P(ReadFaults, CacheFillErrorInjectorTest, ::testing::Values(kFaults[0], kFaults[1], kFaults[2]),
                         [](const auto& info) { return info.param.name; });

TEST_F(CacheFillFaultInjectorTest, ReleasePauseIsObservableAndDisarmContinuesNormally) {
    using namespace std::chrono_literals;
    auto& point = registered_point("remote_io_handle_release_pause");
    const auto before = point.to_pb().trigger_count();
    PFailPointTriggerMode mode;
    mode.set_mode(FailPointTriggerModeType::DISABLE);
    mode.set_pause(true);
    mode.set_pause_timeout_second(10);
    point.setMode(mode);

    std::promise<absl::Status> result;
    auto future = result.get_future();
    std::thread worker([&] { result.set_value(inject_cache_fill_fault(Point::BEFORE_HANDLE_RELEASE)); });
    DeferOp cleanup([&] {
        disable(point);
        if (worker.joinable()) {
            worker.join();
        }
    });

    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (point.to_pb().paused_thread_count() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    ASSERT_EQ(1, point.to_pb().paused_thread_count());
    EXPECT_EQ(before + 1, point.to_pb().trigger_count());
    EXPECT_EQ(std::future_status::timeout, future.wait_for(0s));

    disable(point);
    ASSERT_EQ(std::future_status::ready, future.wait_for(5s));
    EXPECT_TRUE(future.get().ok());
    worker.join();
    EXPECT_EQ(0, point.to_pb().paused_thread_count());
    EXPECT_TRUE(inject_cache_fill_fault(Point::BEFORE_HANDLE_RELEASE).ok());
    EXPECT_EQ(before + 1, point.to_pb().trigger_count());
}

} // namespace
} // namespace starrocks
#endif
