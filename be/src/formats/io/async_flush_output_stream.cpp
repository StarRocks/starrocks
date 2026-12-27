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

#include "formats/io/async_flush_output_stream.h"

#include <arrow/buffer.h>

#include <algorithm>
#include <cstring>

#include "base/failpoint/fail_point.h"
#include "common/thread/priority_thread_pool.hpp"
#include "fs/fs.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"

namespace starrocks::formats {

DEFINE_FAIL_POINT(async_flush_output_stream_sleep);

int64_t AsyncFlushOutputStream::SliceChunk::append(const uint8_t* data, int64_t size) {
    int64_t old_size = static_cast<int64_t>(buffer_.size());
    int64_t to_write_bytes = std::min(max_size_ - old_size, size);
    int64_t new_size = old_size + to_write_bytes;
    if (new_size > static_cast<int64_t>(buffer_.capacity())) {
        if (old_size == 0 && new_size <= INITIAL_SMALL_RESERVE_SIZE) {
            buffer_.reserve(std::min(max_size_, INITIAL_SMALL_RESERVE_SIZE));
        } else {
            buffer_.reserve(max_size_);
        }
    }
    buffer_.resize(new_size);
    if (to_write_bytes > 0) {
        std::memcpy(buffer_.data() + old_size, data, to_write_bytes);
    }
    DCHECK(static_cast<int64_t>(buffer_.size()) <= max_size_);
    return to_write_bytes;
}

AsyncFlushOutputStream::AsyncFlushOutputStream(std::unique_ptr<WritableFile> file, PriorityThreadPool* io_executor,
                                               RuntimeState* runtime_state)
        : _file(std::move(file)), _io_executor(io_executor), _runtime_state(runtime_state) {}

AsyncFlushOutputStream::~AsyncFlushOutputStream() = default;

void AsyncFlushOutputStream::_finish_io_task(const Status& status) {
    std::scoped_lock lock(_mutex);
    _io_status.update(status);
    if (_task_queue.empty()) {
        _has_in_flight_io = false;
        return;
    }
    auto task = std::move(_task_queue.front());
    _task_queue.pop();
    bool ok = _io_executor->offer(std::move(task));
    if (!ok) {
        _io_status.update(Status::ResourceBusy("fail to submit io task"));
    }
}

AsyncFlushOutputStream::Task AsyncFlushOutputStream::_make_slice_flush_task(SliceChunkPtr chunk,
                                                                            bool allow_sleep_failpoint) {
    _releasable_bytes.fetch_add(chunk->get_buffer_ptr()->capacity());
    return [this, chunk, allow_sleep_failpoint]() {
        Status status;
        {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_runtime_state != nullptr ? _runtime_state->instance_mem_tracker()
                                                                             : nullptr);
            if (_runtime_state != nullptr) {
                CurrentThread::current().set_query_id(_runtime_state->query_id());
                CurrentThread::current().set_fragment_instance_id(_runtime_state->fragment_instance_id());
            }
            auto buffer = chunk->get_buffer_ptr();
            DeferOp op([this, chunk, capacity = buffer->capacity(), allow_sleep_failpoint] {
                _releasable_bytes.fetch_sub(capacity);
                delete chunk;
                if (allow_sleep_failpoint) {
                    FAIL_POINT_TRIGGER_EXECUTE(async_flush_output_stream_sleep, { sleep(2); });
                }
            });
            status = _file->append(Slice(buffer->data(), buffer->size()));
        }
        _finish_io_task(status);
    };
}

Status AsyncFlushOutputStream::write(const uint8_t* data, int64_t size) {
    if (size <= 0) {
        return Status::OK();
    }
    int64_t prior_total_size = _total_size;
    _total_size += size;
    DCHECK(_slice_chunk_queue.empty() || (_slice_chunk_queue.size() == 1 && !_slice_chunk_queue.front()->is_full()))
            << "empty or at most one not full buffer";
    while (size > 0) {
        // append a new buffer if queue is empty or the last buffer is full
        if (_slice_chunk_queue.empty() || _slice_chunk_queue.back()->is_full()) {
            bool reserve_full = (prior_total_size >= BUFFER_MAX_SIZE) || (size > INITIAL_SMALL_RESERVE_SIZE);
            _slice_chunk_queue.push_back(new SliceChunk(BUFFER_MAX_SIZE, reserve_full));
        }
        SliceChunkPtr& last_chunk = _slice_chunk_queue.back();
        int64_t appended_bytes = last_chunk->append(data, size);
        data += appended_bytes;
        size -= appended_bytes;
    }
    DCHECK(size == 0);

    std::vector<Task> to_enqueue_tasks;
    while (!_slice_chunk_queue.empty() && _slice_chunk_queue.front()->is_full()) {
        auto chunk = _slice_chunk_queue.front();
        _slice_chunk_queue.pop_front();
        to_enqueue_tasks.emplace_back(_make_slice_flush_task(chunk, /*allow_sleep_failpoint=*/true));
    }

    if (!to_enqueue_tasks.empty()) {
        enqueue_tasks_and_maybe_submit_task(std::move(to_enqueue_tasks));
    }
    return Status::OK();
}

Status AsyncFlushOutputStream::write(const std::shared_ptr<arrow::Buffer>& data) {
    if (data == nullptr || data->size() <= 0) {
        return Status::OK();
    }
    DCHECK(_slice_chunk_queue.empty() || (_slice_chunk_queue.size() == 1 && !_slice_chunk_queue.front()->is_full()))
            << "empty or at most one not full buffer";

    const uint8_t* ptr = data->data();
    int64_t remaining = data->size();
    int64_t pending = _slice_chunk_queue.empty() ? 0 : _slice_chunk_queue.front()->size();
    if (pending + remaining < BUFFER_MAX_SIZE) {
        return write(ptr, remaining);
    }

    _total_size += remaining;
    int64_t offset = 0;
    std::vector<Task> to_enqueue_tasks;

    // 1. Fill and flush any partially buffered SliceChunk first to preserve strict byte order and >= 16MB part size.
    if (!_slice_chunk_queue.empty()) {
        SliceChunkPtr front_chunk = _slice_chunk_queue.front();
        int64_t appended = front_chunk->append(ptr + offset, remaining);
        offset += appended;
        remaining -= appended;
        DCHECK(front_chunk->is_full());
        _slice_chunk_queue.pop_front();
        to_enqueue_tasks.emplace_back(_make_slice_flush_task(front_chunk, /*allow_sleep_failpoint=*/true));
    }

    // 2. Directly enqueue fixed BUFFER_MAX_SIZE (16MB) zero-copy slices so every non-final
    //    multipart upload part has identical size (required by strict S3-compatible stores such as Cloudflare R2).
    //    Tasks for a stream are enqueued in strict FIFO order, so account the full pinned buffer size on the
    //    final zero-copy slice (when the last shared_ptr reference is actually released).
    const int64_t pinned_bytes = std::max(data->size(), data->capacity());
    while (remaining >= BUFFER_MAX_SIZE) {
        constexpr int64_t part_size = BUFFER_MAX_SIZE;
        const bool is_last_zero_copy_slice = (remaining - part_size) < BUFFER_MAX_SIZE;
        const int64_t accounted_bytes = is_last_zero_copy_slice ? pinned_bytes : 0;
        std::shared_ptr<arrow::Buffer> part_buf =
                (offset == 0 && part_size == data->size()) ? data : arrow::SliceBuffer(data, offset, part_size);
        if (accounted_bytes > 0) {
            _releasable_bytes.fetch_add(accounted_bytes);
        }
        to_enqueue_tasks.emplace_back([this, buf = std::move(part_buf), accounted_bytes]() mutable {
            Status status;
            {
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(
                        _runtime_state != nullptr ? _runtime_state->instance_mem_tracker() : nullptr);
                if (_runtime_state != nullptr) {
                    CurrentThread::current().set_query_id(_runtime_state->query_id());
                    CurrentThread::current().set_fragment_instance_id(_runtime_state->fragment_instance_id());
                }
                DeferOp op([this, &buf, accounted_bytes] {
                    buf.reset();
                    if (accounted_bytes > 0) {
                        _releasable_bytes.fetch_sub(accounted_bytes);
                    }
                    FAIL_POINT_TRIGGER_EXECUTE(async_flush_output_stream_sleep, { sleep(2); });
                });
                status = _file->append(Slice(buf->data(), buf->size()));
            }
            _finish_io_task(status);
        });
        offset += part_size;
        remaining -= part_size;
    }

    // 3. Buffer any < BUFFER_MAX_SIZE tail in a pre-reserved SliceChunk to coalesce with subsequent writes.
    if (remaining > 0) {
        auto* tail_chunk = new SliceChunk(BUFFER_MAX_SIZE, /*reserve_full=*/true);
        int64_t appended = tail_chunk->append(ptr + offset, remaining);
        DCHECK_EQ(appended, remaining);
        DCHECK(!tail_chunk->is_full());
        _slice_chunk_queue.push_back(tail_chunk);
    }

    if (!to_enqueue_tasks.empty()) {
        enqueue_tasks_and_maybe_submit_task(std::move(to_enqueue_tasks));
    }
    return Status::OK();
}

const std::string& AsyncFlushOutputStream::filename() const {
    return _file->filename();
}

Status AsyncFlushOutputStream::close() {
    DCHECK(_slice_chunk_queue.empty() || (_slice_chunk_queue.size() == 1 && !_slice_chunk_queue.front()->is_full()))
            << "empty or at most one not full buffer";

    std::vector<Task> to_enqueue_tasks;
    if (!_slice_chunk_queue.empty() && !_slice_chunk_queue.front()->is_empty()) {
        auto chunk = _slice_chunk_queue.front();
        _slice_chunk_queue.pop_front();
        to_enqueue_tasks.emplace_back(_make_slice_flush_task(chunk, /*allow_sleep_failpoint=*/false));
    } else if (!_slice_chunk_queue.empty()) {
        delete _slice_chunk_queue.front();
        _slice_chunk_queue.pop_front();
    }

    auto close_task = [this, promise = _promise]() {
        Status status;
        {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(_runtime_state != nullptr ? _runtime_state->instance_mem_tracker()
                                                                             : nullptr);
            if (_runtime_state != nullptr) {
                CurrentThread::current().set_query_id(_runtime_state->query_id());
                CurrentThread::current().set_fragment_instance_id(_runtime_state->fragment_instance_id());
            }
            status = _file->close();
        }
        Status io_status;
        {
            std::scoped_lock lock(_mutex);
            _io_status.update(status);
            DCHECK(_task_queue.empty()); // close task is the last task
            _has_in_flight_io = false;
            io_status = _io_status;
        }
        // Signal outside the lock, and as the last statement that reaches anything this stream
        // owns: the waiter may destroy the stream the moment the promise is satisfied, which would
        // leave the scoped_lock above unlocking a dead mutex.
        promise->set_value(std::move(io_status)); // notify
    };
    to_enqueue_tasks.emplace_back(close_task);
    enqueue_tasks_and_maybe_submit_task(std::move(to_enqueue_tasks));
    return Status::OK();
}

void AsyncFlushOutputStream::enqueue_tasks_and_maybe_submit_task(std::vector<Task> tasks) {
    if (_io_executor == nullptr) {
        for (auto& task : tasks) {
            task();
        }
        return;
    }

    std::scoped_lock lock(_mutex);
    for (auto& task : tasks) {
        _task_queue.push(std::move(task));
    }

    if (_has_in_flight_io) {
        return;
    }
    auto task = std::move(_task_queue.front());
    _task_queue.pop();
    _has_in_flight_io = true;
    bool ok = _io_executor->offer(std::move(task));
    if (!ok) {
        _io_status.update(Status::ResourceBusy("fail to submit io task"));
    }
}
} // namespace starrocks::formats
