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

#include "service/service_be/start_failure.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <string>

#include "common/status.h"

namespace starrocks {

// The death tests fork and re-run the binary; the threadsafe style is the one that is safe with the
// threads the test environment has already started. The previous style comes back after each test.
class StartFailureTest : public testing::Test {
protected:
    void SetUp() override { testing::FLAGS_gtest_death_test_style = "threadsafe"; }
    void TearDown() override { testing::FLAGS_gtest_death_test_style = _death_test_style; }

private:
    std::string _death_test_style = testing::FLAGS_gtest_death_test_style;
};

// The atexit handler stands in for the static destructor that aborts a failed BE start which leaves
// through exit(): the process only ends with the given code if the handler never runs.
TEST_F(StartFailureTest, exit_on_start_failure_skips_static_destructors) {
    EXPECT_EXIT(
            {
                std::atexit([] { std::abort(); });
                exit_on_start_failure(3);
            },
            testing::ExitedWithCode(3), "");
}

TEST_F(StartFailureTest, exit_start_if_error_logs_status_and_exits_with_1) {
    EXPECT_EXIT(
            {
                std::atexit([] { std::abort(); });
                EXIT_START_IF_ERROR(Status::InternalError("start step failed"));
            },
            testing::ExitedWithCode(1), "start step failed");
}

TEST_F(StartFailureTest, exit_start_if_error_continues_on_ok) {
    EXIT_START_IF_ERROR(Status::OK());
    SUCCEED();
}

} // namespace starrocks
