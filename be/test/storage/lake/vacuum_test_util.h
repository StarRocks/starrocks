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

#include <gtest/gtest.h>
#include <sys/stat.h>
#include <utime.h>

#include <ctime>
#include <string>

namespace starrocks::lake {

// Orphan scans compare mtime with the current time even when expired_seconds is zero.
// Keep test files eligible for that scan but inside the one-hour protection window.
inline void set_vacuum_test_file_mtime(const std::string& path) {
    const auto mtime = std::time(nullptr) - 60;
    struct utimbuf times {
        mtime, mtime
    };
    ASSERT_EQ(0, ::utime(path.c_str(), &times)) << path;
    struct stat st {};
    ASSERT_EQ(0, ::stat(path.c_str(), &st)) << path;
    ASSERT_EQ(mtime, st.st_mtime) << path;
}

} // namespace starrocks::lake
