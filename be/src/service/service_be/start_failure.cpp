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

#include <glog/logging.h>
#include <unistd.h>

#include <cstdio>

namespace starrocks {

void exit_on_start_failure(int exit_code) {
    // Flush rather than shut glog down: shutdown_logging() may only run once, and _exit() skips the
    // static destructors that would otherwise flush the buffered log lines.
    google::FlushLogFiles(google::GLOG_INFO);
    std::fflush(nullptr);
    _exit(exit_code);
}

void exit_on_start_failure(const Status& status) {
    LOG(ERROR) << status.message();
    exit_on_start_failure(1);
}

} // namespace starrocks
