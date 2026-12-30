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

#include <deque>
#include <future>
#include <mutex>

#include "common/status.h"
#include "formats/io/async_flush_output_stream.h"
#include "formats/utils.h"

namespace starrocks::formats {

/// own a FIFO queue of `AsyncFlushOutputStream`
/// client periodically poll the state of async io operations via `poll()`
/// each `AsyncFlushOutputStream` will be destroyed once its async status is ready and fetched
/// thread-safe, because a sink may open files in a background thread while the operator polls
class AsyncFlushStreamPoller {
public:
    using Stream = AsyncFlushOutputStream;

    AsyncFlushStreamPoller() = default;

    virtual ~AsyncFlushStreamPoller() = default;

    virtual void enqueue(std::shared_ptr<Stream> stream);

    // return a pair of
    // 1. io status
    // 2. bool indicates if all io finished
    std::pair<Status, bool> poll();

    int64_t releasable_memory();

private:
    struct StreamWithStatus {
        std::shared_ptr<Stream> stream;
        std::future<Status> async_status;
    };

    std::mutex _mutex;
    std::deque<StreamWithStatus> _queue;
};

} // namespace starrocks::formats
