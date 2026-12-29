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

#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <vector>

#include "base/container/raw_container.h"
#include "common/statusor.h"

namespace arrow {
class Buffer;
} // namespace arrow

namespace starrocks {
class WritableFile;
class PriorityThreadPool;
class RuntimeState;
} // namespace starrocks

namespace starrocks::formats {

// NOT thread-safe
class AsyncFlushOutputStream {
public:
    inline static const int64_t BUFFER_MAX_SIZE = 16L * 1024 * 1024;     // 16MB
    inline static const int64_t INITIAL_SMALL_RESERVE_SIZE = 64L * 1024; // 64KB

    class SliceChunk {
    public:
        using Buffer = raw::RawVector<uint8_t>;

        explicit SliceChunk(int64_t max_size, bool reserve_full = false) : max_size_(max_size) {
            if (reserve_full && max_size_ > 0) {
                buffer_.reserve(max_size_);
            }
        }

        // return the number of bytes appended
        int64_t append(const uint8_t* data, int64_t size);

        int64_t size() const { return static_cast<int64_t>(buffer_.size()); }

        int64_t capacity() const { return static_cast<int64_t>(buffer_.capacity()); }

        bool is_full() { return static_cast<int64_t>(buffer_.size()) == max_size_; }

        bool is_empty() { return buffer_.empty(); }

        Buffer* get_buffer_ptr() { return &buffer_; }

    private:
        Buffer buffer_;
        int64_t max_size_{0};
    };

    using SliceChunkPtr = SliceChunk*;
    using Task = std::function<void()>;

    AsyncFlushOutputStream(std::unique_ptr<WritableFile> file, PriorityThreadPool* io_executor,
                           RuntimeState* runtime_state);
    ~AsyncFlushOutputStream();

    Status write(const uint8_t* data, int64_t size);

    // Zero-copy fast path for full >= BUFFER_MAX_SIZE slices when backed by a ref-counted Arrow buffer.
    Status write(const std::shared_ptr<arrow::Buffer>& data);

    const std::string& filename() const;

    int64_t tell() const { return _total_size; }

    int64_t releasable_memory() const { return _releasable_bytes.load(); }

    // called exactly once
    Status close();

    // called exactly once
    std::future<Status> io_status() { return _promise->get_future(); };

    void enqueue_tasks_and_maybe_submit_task(std::vector<Task> tasks);

private:
    Task _make_slice_flush_task(SliceChunkPtr chunk, bool allow_sleep_failpoint);
    void _finish_io_task(const Status& status);

    int64_t _total_size{0};
    // Held by shared_ptr so that it outlives the stream. Satisfying the promise hands this object
    // to the waiter, who may destroy it immediately -- AsyncFlushStreamPoller::poll() drops the
    // stream as soon as the future reads ready -- while set_value() is still finishing its wake of
    // the waiters. The close task keeps its own reference for exactly that tail.
    std::shared_ptr<std::promise<Status>> _promise = std::make_shared<std::promise<Status>>();
    std::unique_ptr<WritableFile> _file;
    PriorityThreadPool* _io_executor = nullptr;
    RuntimeState* _runtime_state = nullptr;
    std::deque<SliceChunkPtr> _slice_chunk_queue;
    std::atomic_int64_t _releasable_bytes{0};

    std::mutex _mutex; // guards following
    bool _has_in_flight_io{false};
    std::queue<std::function<void()>> _task_queue;
    Status _io_status;
};

} // namespace starrocks::formats
