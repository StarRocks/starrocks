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

#include "formats/io/async_flush_stream_poller.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "common/object_pool.h"
#include "common/thread/priority_thread_pool.hpp"
#include "formats/io/async_flush_output_stream.h"
#include "fs/fs_memory.h"
#include "runtime/runtime_state.h"

namespace starrocks::formats {
namespace {

using Stream = AsyncFlushOutputStream;

class AsyncFlushStreamPollerTest : public ::testing::Test {
protected:
    void SetUp() override {
        _runtime_state = _pool.add(new RuntimeState(TQueryGlobals()));
        _runtime_state->init_instance_mem_tracker();
        _io_executor = _pool.add(new PriorityThreadPool("test", 1, 100));
        _file = _fs.new_writable_file("/test.out").value();
    }

    ObjectPool _pool;
    RuntimeState* _runtime_state;
    PriorityThreadPool* _io_executor;
    MemoryFileSystem _fs;
    std::unique_ptr<WritableFile> _file;
};

TEST_F(AsyncFlushStreamPollerTest, poll_until_async_status_ready) {
    auto stream = std::make_shared<Stream>(std::move(_file), _io_executor, _runtime_state);
    auto* raw_stream = stream.get();
    AsyncFlushStreamPoller poller;
    poller.enqueue(std::move(stream));
    EXPECT_EQ(poller.releasable_memory(), 0);

    auto [initial_status, initial_done] = poller.poll();
    EXPECT_OK(initial_status);
    EXPECT_FALSE(initial_done);

    const int N = 1000'000;
    const int M = 100;
    std::vector<uint8_t> data(N, 'a');
    for (int i = 0; i < M; i++) {
        EXPECT_OK(raw_stream->write(data.data(), data.size()));
    }
    EXPECT_OK(raw_stream->close());

    using namespace std::chrono_literals;
    while (true) {
        auto [status, done] = poller.poll();
        EXPECT_OK(status);
        if (done) {
            break;
        }
        std::this_thread::sleep_for(10ms);
    }
}

// Sinks open and close files in background threads while the operator polls.
TEST_F(AsyncFlushStreamPollerTest, enqueue_while_polling) {
    constexpr int kThreads = 4;
    constexpr int kStreamsPerThread = 500;
    std::vector<std::shared_ptr<Stream>> streams;
    for (int i = 0; i < kThreads * kStreamsPerThread; ++i) {
        auto file = _fs.new_writable_file("/test.out." + std::to_string(i)).value();
        streams.push_back(std::make_shared<Stream>(std::move(file), _io_executor, _runtime_state));
    }

    AsyncFlushStreamPoller poller;
    std::atomic<int> running = kThreads;
    std::vector<std::thread> writers;
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            for (int i = 0; i < kStreamsPerThread; ++i) {
                auto stream = std::move(streams[t * kStreamsPerThread + i]);
                poller.enqueue(stream);
                EXPECT_OK(stream->close());
            }
            running.fetch_sub(1);
        });
    }

    bool finished = false;
    while (!finished) {
        const bool no_more_streams = running.load() == 0;
        EXPECT_EQ(poller.releasable_memory(), 0);
        auto [status, all_ready] = poller.poll();
        EXPECT_OK(status);
        finished = no_more_streams && all_ready;
    }
    for (auto& writer : writers) {
        writer.join();
    }
}

} // namespace
} // namespace starrocks::formats
