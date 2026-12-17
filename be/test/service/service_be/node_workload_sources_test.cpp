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

#include "service/service_be/node_workload_sources.h"

#include <gtest/gtest.h>

#include <memory>

#include "base/concurrency/countdown_latch.h"
#include "common/thread/threadpool.h"
#include "compute_env/load/stream_load_context.h"
#include "compute_env/load/stream_load_metrics.h"
#include "compute_env/result/buffer_control_block.h"
#include "compute_env/result/result_buffer_mgr.h"
#include "data_workflows/load/tablet_writer/load_channel_mgr.h"
#include "gen_cpp/InternalService_types.h"
#include "storage/storage_cleanup_executor.h"

namespace starrocks {

// The stream load gauges are process wide, so the tests compare with the count they start from.

TEST(NodeWorkloadSourcesTest, running_loads_follow_the_live_stream_load_contexts) {
    const int64_t before = count_running_loads(nullptr, nullptr);
    auto* metrics = StreamLoadMetrics::instance();

    auto stream_load = std::make_unique<StreamLoadContext>(nullptr, &metrics->streaming_load_current_processing);
    EXPECT_EQ(before + 1, count_running_loads(nullptr, nullptr));

    auto txn_stream_load =
            std::make_unique<StreamLoadContext>(nullptr, &metrics->transaction_streaming_load_current_processing);
    EXPECT_EQ(before + 2, count_running_loads(nullptr, nullptr));

    // A context that does not belong to either kind of stream load is not counted here.
    auto other = std::make_unique<StreamLoadContext>(nullptr);
    EXPECT_EQ(before + 2, count_running_loads(nullptr, nullptr));

    stream_load.reset();
    EXPECT_EQ(before + 1, count_running_loads(nullptr, nullptr));
    txn_stream_load.reset();
    EXPECT_EQ(before, count_running_loads(nullptr, nullptr));
}

TEST(NodeWorkloadSourcesTest, running_loads_include_the_load_channels) {
    const int64_t before = count_running_loads(nullptr, nullptr);
    LoadChannelMgr load_channel_mgr(nullptr, nullptr, nullptr);
    ASSERT_EQ(0U, load_channel_mgr.num_load_channels());
    EXPECT_EQ(before, count_running_loads(&load_channel_mgr, nullptr));
}

TEST(NodeWorkloadSourcesTest, unfetched_query_results_come_from_the_result_buffers) {
    EXPECT_EQ(0, count_unfetched_query_results(nullptr, nullptr));

    ResultBufferMgr result_mgr;
    EXPECT_EQ(0, count_unfetched_query_results(&result_mgr, nullptr));

    TUniqueId query_id;
    query_id.__set_hi(20261210);
    query_id.__set_lo(1);
    std::shared_ptr<BufferControlBlock> block;
    ASSERT_TRUE(result_mgr.create_sender(query_id, 1024, &block).ok());
    EXPECT_EQ(0, count_unfetched_query_results(&result_mgr, nullptr));

    auto batch = std::make_unique<TFetchDataResult>();
    batch->result_batch.rows.emplace_back("row");
    ASSERT_TRUE(block->add_batch(batch).ok());
    EXPECT_EQ(1, count_unfetched_query_results(&result_mgr, nullptr));

    TFetchDataResult fetched;
    ASSERT_TRUE(result_mgr.fetch_data(query_id, &fetched).ok());
    EXPECT_EQ(0, count_unfetched_query_results(&result_mgr, nullptr));
}

TEST(NodeWorkloadSourcesTest, pending_storage_cleanup_tasks_are_the_queued_and_the_running_ones) {
    EXPECT_EQ(0, count_pending_storage_cleanup_tasks(nullptr));

    StorageCleanupExecutor not_started;
    EXPECT_EQ(0, count_pending_storage_cleanup_tasks(&not_started));

    StorageCleanupExecutor executor;
    ASSERT_TRUE(executor.init().ok());
    ASSERT_TRUE(executor.thread_pool()->update_max_threads(1).ok());
    EXPECT_EQ(0, count_pending_storage_cleanup_tasks(&executor));

    CountDownLatch started(1);
    CountDownLatch release(1);
    ASSERT_TRUE(executor.submit([&]() {
                            started.count_down();
                            release.wait();
                        })
                        .ok());
    started.wait();
    // One task is running, the two behind it wait for the only thread.
    ASSERT_TRUE(executor.submit([]() {}).ok());
    ASSERT_TRUE(executor.submit([]() {}).ok());
    EXPECT_EQ(3, count_pending_storage_cleanup_tasks(&executor));

    release.count_down();
    executor.wait();
    EXPECT_EQ(0, count_pending_storage_cleanup_tasks(&executor));
    executor.shutdown(1000);
}

TEST(NodeWorkloadSourcesTest, sources_without_environments_count_nothing_of_theirs) {
    auto sources = make_node_workload_sources(nullptr, nullptr, nullptr);
    ASSERT_TRUE(sources.num_running_loads);
    ASSERT_TRUE(sources.num_unfetched_query_results);
    ASSERT_TRUE(sources.num_deferred_background_tasks);
    EXPECT_EQ(count_running_loads(nullptr, nullptr), sources.num_running_loads());
    EXPECT_EQ(0, sources.num_unfetched_query_results());
}

} // namespace starrocks
