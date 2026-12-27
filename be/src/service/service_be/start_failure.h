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

#include "common/status.h"

namespace starrocks {

// Ends the BE process with `exit_code` after a start-up step failed, without running atexit handlers or
// static destructors: log files and stdio are flushed, then the process leaves through _exit().
//
// Once the caches and background threads are up, exit() destroys statics those threads still use. It
// also aborts the process outright when a cache is up: the StarCache that starlet keeps in a static
// shared_ptr closes its RocksDB instance from that static's destructor, which runs after RocksDB's own
// static PeriodicWorkScheduler is gone, so the close locks a destroyed mutex and RocksDB aborts with
// "pthread lock: Invalid argument". A failed start must exit with its code, not leave a crash behind.
[[noreturn]] void exit_on_start_failure(int exit_code);

// Logs `status` and ends the process through exit_on_start_failure(1).
[[noreturn]] void exit_on_start_failure(const Status& status);

} // namespace starrocks

// Like EXIT_IF_ERROR, but ends the process through exit_on_start_failure(). Use it in the BE start-up
// sequence, where a failure can come after caches or background threads exist.
#define EXIT_START_IF_ERROR(stmt)                         \
    do {                                                  \
        auto&& status__ = (stmt);                         \
        if (!status__.ok()) {                             \
            ::starrocks::exit_on_start_failure(status__); \
        }                                                 \
    } while (false)
