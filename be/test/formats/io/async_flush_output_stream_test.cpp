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
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <condition_variable>
#include <mutex>

#include "base/testutil/assert.h"
#include "common/object_pool.h"
#include "common/thread/priority_thread_pool.hpp"
#include "formats/utils.h"
#include "fs/fs_memory.h"
#include "runtime/runtime_state.h"

namespace starrocks::formats {
namespace {

using Stream = AsyncFlushOutputStream;

class AsyncFlushOutputStreamTest : public ::testing::Test {
protected:
    void SetUp() override {
        _runtime_state = _pool.add(new RuntimeState(TQueryGlobals()));
        _runtime_state->init_instance_mem_tracker();
        _io_executor = _pool.add(new PriorityThreadPool("test", 1, 100));
        _file = _fs.new_writable_file("/test.out").value();
    }

    void TearDown() override {}

    ObjectPool _pool;
    RuntimeState* _runtime_state;
    PriorityThreadPool* _io_executor;
    MemoryFileSystem _fs;
    std::unique_ptr<WritableFile> _file;
};

TEST_F(AsyncFlushOutputStreamTest, test_empty) {
    Stream stream = Stream(std::move(_file), _io_executor, _runtime_state);
    EXPECT_FALSE(is_ready(stream.io_status()));
}

TEST_F(AsyncFlushOutputStreamTest, test_close_empty) {
    Stream stream = Stream(std::move(_file), _io_executor, _runtime_state);
    EXPECT_OK(stream.close());
    EXPECT_OK(stream.io_status().get());
}

TEST_F(AsyncFlushOutputStreamTest, test_append_one_shot) {
    Stream stream = Stream(std::move(_file), _io_executor, _runtime_state);
    const int N = 1000'000;
    std::vector<uint8> data(N, 'a');
    EXPECT_OK(stream.write(data.data(), data.size()));
    EXPECT_OK(stream.close());
    EXPECT_GE(stream.releasable_memory(), 0);
    EXPECT_OK(stream.io_status().get());
    EXPECT_EQ(stream.releasable_memory(), 0);
    EXPECT_EQ(stream.tell(), N);
}

TEST_F(AsyncFlushOutputStreamTest, test_append_repeated) {
    Stream stream = Stream(std::move(_file), _io_executor, _runtime_state);
    const int N = 1000'000;
    const int M = 100;
    std::vector<uint8> data(N, 'a');
    for (int i = 0; i < M; i++) {
        EXPECT_OK(stream.write(data.data(), data.size()));
    }
    EXPECT_OK(stream.close());
    EXPECT_GE(stream.releasable_memory(), 0);
    EXPECT_OK(stream.io_status().get());
    EXPECT_EQ(stream.releasable_memory(), 0);
    EXPECT_EQ(stream.tell(), N * M);
}

TEST_F(AsyncFlushOutputStreamTest, test_slice_chunk_reservation) {
    Stream::SliceChunk chunk(Stream::BUFFER_MAX_SIZE, /*reserve_full=*/false);
    EXPECT_EQ(chunk.capacity(), 0);

    std::vector<uint8_t> small(16, 'x');
    EXPECT_EQ(chunk.append(small.data(), small.size()), 16);
    EXPECT_EQ(chunk.capacity(), Stream::INITIAL_SMALL_RESERVE_SIZE);

    std::vector<uint8_t> medium(1024, 'y');
    EXPECT_EQ(chunk.append(medium.data(), medium.size()), 1024);
    EXPECT_EQ(chunk.capacity(), Stream::INITIAL_SMALL_RESERVE_SIZE);

    std::vector<uint8_t> grow(128 * 1024, 'z');
    EXPECT_EQ(chunk.append(grow.data(), grow.size()), 128 * 1024);
    EXPECT_EQ(chunk.capacity(), Stream::BUFFER_MAX_SIZE);

    Stream::SliceChunk pre_reserved(Stream::BUFFER_MAX_SIZE, /*reserve_full=*/true);
    EXPECT_EQ(pre_reserved.capacity(), Stream::BUFFER_MAX_SIZE);
}

TEST_F(AsyncFlushOutputStreamTest, test_zero_copy_releasable_memory_accounting) {
    class GateWritableFile final : public WritableFile {
    public:
        Status append(const Slice& data) override {
            std::unique_lock<std::mutex> lock(mu);
            appended_sizes.push_back(data.size);
            ++started_calls;
            cv.notify_all();
            cv.wait(lock, [&] { return allowed_calls >= started_calls; });
            return Status::OK();
        }
        Status appendv(const Slice* data, size_t cnt) override {
            for (size_t i = 0; i < cnt; ++i) {
                RETURN_IF_ERROR(append(data[i]));
            }
            return Status::OK();
        }
        Status pre_allocate(uint64_t) override { return Status::OK(); }
        Status close() override { return Status::OK(); }
        Status flush(FlushMode) override { return Status::OK(); }
        Status sync() override { return Status::OK(); }
        uint64_t size() const override { return 0; }
        const std::string& filename() const override { return name; }

        void wait_for_call(size_t n) {
            std::unique_lock<std::mutex> lock(mu);
            cv.wait(lock, [&] { return started_calls >= n; });
        }
        void allow_up_to(size_t n) {
            std::unique_lock<std::mutex> lock(mu);
            allowed_calls = n;
            cv.notify_all();
        }

        std::string name = "/gate.out";
        std::mutex mu;
        std::condition_variable cv;
        size_t started_calls = 0;
        size_t allowed_calls = 0;
        std::vector<size_t> appended_sizes;
    };

    auto gate_file = std::make_unique<GateWritableFile>();
    auto* gate_ptr = gate_file.get();
    Stream stream(std::move(gate_file), _io_executor, _runtime_state);

    // Allocate a 48 MB Arrow buffer whose logical size is 40 MB (2 zero-copy 16 MB slices + 8 MB tail).
    constexpr int64_t kCapacity = 48 * 1024 * 1024;
    constexpr int64_t kLogicalSize = 40 * 1024 * 1024;
    auto maybe_buf = arrow::AllocateResizableBuffer(kCapacity);
    ASSERT_TRUE(maybe_buf.ok());
    std::shared_ptr<arrow::ResizableBuffer> buf = std::move(*maybe_buf);
    ASSERT_TRUE(buf->Resize(kLogicalSize, /*shrink_to_fit=*/false).ok());
    ASSERT_EQ(buf->size(), kLogicalSize);
    ASSERT_GE(buf->capacity(), kCapacity);
    const int64_t expected_pinned = std::max(buf->size(), buf->capacity());

    EXPECT_OK(stream.write(std::static_pointer_cast<arrow::Buffer>(buf)));
    buf.reset();

    // First 16 MB slice starts: full pinned capacity must be accounted.
    gate_ptr->wait_for_call(1);
    EXPECT_EQ(stream.releasable_memory(), expected_pinned);

    // Let first slice finish and block second 16 MB slice: underlying Arrow buffer is still pinned.
    gate_ptr->allow_up_to(1);
    gate_ptr->wait_for_call(2);
    EXPECT_EQ(stream.releasable_memory(), expected_pinned);

    // Release second slice and close (flushing 8 MB tail).
    gate_ptr->allow_up_to(3);
    EXPECT_OK(stream.close());
    EXPECT_OK(stream.io_status().get());
    EXPECT_EQ(stream.releasable_memory(), 0);
    EXPECT_EQ(stream.tell(), kLogicalSize);
    EXPECT_EQ(gate_ptr->appended_sizes,
              (std::vector<size_t>{Stream::BUFFER_MAX_SIZE, Stream::BUFFER_MAX_SIZE, 8 * 1024 * 1024}));
}

} // namespace
} // namespace starrocks::formats
