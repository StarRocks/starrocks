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

#include "compute_env/result/buffer_control_block.h"

#include <arrow/api.h>
#include <gtest/gtest.h>
#include <pthread.h>

#include <atomic>
#include <future>
#include <thread>
#include <vector>

#include "compute_env/query/fragment_runtime_state.h"
#include "compute_env/result/result_buffer_mgr.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/query_statistics.h"
#include "service/brpc_service_test_util.h"

namespace starrocks {

class BufferControlBlockTest : public testing::Test {
public:
    BufferControlBlockTest() = default;
    ~BufferControlBlockTest() override = default;

protected:
    void SetUp() override {}

private:
};

TEST_F(BufferControlBlockTest, init_normal) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());
}

TEST_F(BufferControlBlockTest, shutdown_fails_pending_and_late_fetches) {
    PFetchDataResult pending;
    MockClosure pending_done;
    PFetchDataResult late;
    MockClosure late_done;
    ResultBufferMgr mgr;
    pipeline::FragmentRuntimeState fragment;
    const auto id = UniqueId::gen_uid();
    std::shared_ptr<BufferControlBlock> sender;
    ASSERT_TRUE(mgr.create_sender(id.to_thrift(), 1, &sender).ok());
    mgr.fetch_data(id.to_proto(), new GetResultBatchCtx(nullptr, &pending, &pending_done));
    ASSERT_FALSE(pending_done.has_run());

    // The grace period expires before the fragment produces a row or publishes a final status.
    mgr.stop();
    EXPECT_TRUE(pending_done.has_run());
    // Reproduce ResultSinkOperatorFactory::close() running later during fragment teardown.
    ASSERT_TRUE(sender->close(fragment.final_status()).ok());
    EXPECT_TRUE(Status(pending.status()).is_shutdown());
    EXPECT_FALSE(pending.has_eos());
    EXPECT_FALSE(pending.has_packet_seq());

    mgr.fetch_data(id.to_proto(), new GetResultBatchCtx(nullptr, &late, &late_done));
    ASSERT_TRUE(late_done.has_run());
    EXPECT_TRUE(Status(late.status()).is_shutdown());
    EXPECT_FALSE(late.has_eos());
    EXPECT_FALSE(late.has_packet_seq());

    auto batch = std::make_unique<TFetchDataResult>();
    EXPECT_TRUE(sender->add_batch(batch).is_cancelled());
    std::shared_ptr<BufferControlBlock> new_sender;
    EXPECT_TRUE(mgr.create_sender(UniqueId::gen_uid().to_thrift(), 1, &new_sender).is_shutdown());
}

TEST_F(BufferControlBlockTest, shutdown_preserves_completed_results_and_errors) {
    ResultBufferMgr mgr;
    const auto success_id = UniqueId::gen_uid();
    const auto empty_id = UniqueId::gen_uid();
    const auto error_id = UniqueId::gen_uid();
    std::shared_ptr<BufferControlBlock> success;
    std::shared_ptr<BufferControlBlock> empty;
    std::shared_ptr<BufferControlBlock> failed;
    ASSERT_TRUE(mgr.create_sender(success_id.to_thrift(), 1, &success).ok());
    ASSERT_TRUE(mgr.create_sender(empty_id.to_thrift(), 1, &empty).ok());
    ASSERT_TRUE(mgr.create_sender(error_id.to_thrift(), 1, &failed).ok());
    auto batch = std::make_unique<TFetchDataResult>();
    batch->result_batch.rows.emplace_back("complete");
    ASSERT_TRUE(success->add_batch(batch).ok());
    ASSERT_TRUE(success->close(Status::OK()).ok());
    ASSERT_TRUE(empty->close(Status::OK()).ok());
    ASSERT_TRUE(failed->close(Status::InternalError("original error")).ok());

    mgr.stop();
    TFetchDataResult result;
    ASSERT_TRUE(mgr.fetch_data(success_id.to_thrift(), &result).ok());
    ASSERT_EQ(1U, result.result_batch.rows.size());
    EXPECT_EQ("complete", result.result_batch.rows[0]);
    EXPECT_FALSE(result.eos);
    ASSERT_TRUE(mgr.fetch_data(success_id.to_thrift(), &result).ok());
    EXPECT_TRUE(result.eos);

    TFetchDataResult empty_result;
    ASSERT_TRUE(mgr.fetch_data(empty_id.to_thrift(), &empty_result).ok());
    EXPECT_TRUE(empty_result.eos);
    TFetchDataResult error_result;
    auto status = mgr.fetch_data(error_id.to_thrift(), &error_result);
    EXPECT_TRUE(status.is_internal_error());
    EXPECT_EQ("original error", status.message());
}

TEST_F(BufferControlBlockTest, add_one_get_one) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    std::unique_ptr<TFetchDataResult> add_result(new TFetchDataResult());
    add_result->result_batch.rows.emplace_back("hello test");
    ASSERT_TRUE(control_block.add_batch(add_result).ok());

    TFetchDataResult get_result;
    ASSERT_TRUE(control_block.get_batch(&get_result).ok());
    ASSERT_FALSE(get_result.eos);
    ASSERT_EQ(1U, get_result.result_batch.rows.size());
    ASSERT_STREQ("hello test", get_result.result_batch.rows[0].c_str());
}

TEST_F(BufferControlBlockTest, get_one_after_close) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    control_block.close(Status::OK());
    TFetchDataResult get_result;
    ASSERT_TRUE(control_block.get_batch(&get_result).ok());
    ASSERT_TRUE(get_result.eos);
}

TEST_F(BufferControlBlockTest, get_add_after_cancel) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    control_block.cancel();
    std::unique_ptr<TFetchDataResult> add_result(new TFetchDataResult());
    add_result->result_batch.rows.emplace_back("hello test");
    ASSERT_FALSE(control_block.add_batch(add_result).ok());

    TFetchDataResult get_result;
    ASSERT_FALSE(control_block.get_batch(&get_result).ok());
}

// The result sink hands the final statistics to the control block while RPC and timer threads read them under
// the block lock (RB-1284). Replacing them without that lock races with the readers and with another writer, and a
// torn shared_ptr assignment releases the statistics twice.
TEST_F(BufferControlBlockTest, query_statistics_replaced_concurrently) {
    auto control_block = std::make_shared<BufferControlBlock>(TUniqueId(), 1024);
    ASSERT_TRUE(control_block->init().ok());

    constexpr int kWriters = 4;
    constexpr int kRounds = 20000;
    std::vector<std::shared_ptr<QueryStatistics>> statistics;
    for (int i = 0; i < kWriters; ++i) {
        statistics.emplace_back(std::make_shared<QueryStatistics>());
    }
    std::atomic<bool> stop{false};
    std::thread reader([&] {
        while (!stop) {
            control_block->update_num_written_rows(1);
        }
    });
    std::vector<std::thread> writers;
    for (int i = 0; i < kWriters; ++i) {
        writers.emplace_back([&, i] {
            for (int round = 0; round < kRounds; ++round) {
                control_block->set_query_statistics(statistics[i]);
                control_block->update_num_written_rows(round);
            }
        });
    }
    for (auto& writer : writers) {
        writer.join();
    }
    stop = true;
    reader.join();

    // Exactly one of the statistics is still held by the block, each of the others only by the test.
    long held = 0;
    for (const auto& s : statistics) {
        held += s.use_count() - 1;
    }
    EXPECT_EQ(1, held);
    control_block->cancel();
    control_block.reset();
    for (const auto& s : statistics) {
        EXPECT_EQ(1, s.use_count());
    }
}

void* cancel_thread(void* param) {
    auto* control_block = static_cast<BufferControlBlock*>(param);
    sleep(1);
    control_block->cancel();
    return nullptr;
}

TEST_F(BufferControlBlockTest, add_then_cancel) {
    // only can add one batch
    BufferControlBlock control_block(TUniqueId(), 1);
    ASSERT_TRUE(control_block.init().ok());

    // add_batch in main thread -> cancel in cancel_thread -> add_batch in main thread
    std::promise<void> p1, p2;
    std::future<void> f1 = p1.get_future(), f2 = p2.get_future();
    auto cancel_thread = std::thread([&]() {
        f1.wait();
        control_block.cancel();
        p2.set_value();
    });

    {
        std::unique_ptr<TFetchDataResult> add_result(new TFetchDataResult());
        add_result->result_batch.rows.emplace_back("hello test1");
        add_result->result_batch.rows.emplace_back("hello test2");
        ASSERT_TRUE(control_block.add_batch(add_result).ok());
        p1.set_value();
    }
    {
        f2.wait();
        std::unique_ptr<TFetchDataResult> add_result(new TFetchDataResult());
        add_result->result_batch.rows.emplace_back("hello test1");
        add_result->result_batch.rows.emplace_back("hello test2");
        ASSERT_FALSE(control_block.add_batch(add_result).ok());
    }

    TFetchDataResult get_result;
    ASSERT_FALSE(control_block.get_batch(&get_result).ok());

    cancel_thread.join();
}

TEST_F(BufferControlBlockTest, get_then_cancel) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    pthread_t id;
    pthread_create(&id, nullptr, cancel_thread, &control_block);

    // get block until cancel
    TFetchDataResult get_result;
    ASSERT_FALSE(control_block.get_batch(&get_result).ok());

    pthread_join(id, nullptr);
}

void* add_thread(void* param) {
    auto* control_block = static_cast<BufferControlBlock*>(param);
    sleep(1);
    {
        std::unique_ptr<TFetchDataResult> add_result(new TFetchDataResult());
        add_result->result_batch.rows.emplace_back("hello test1");
        add_result->result_batch.rows.emplace_back("hello test2");
        control_block->add_batch(add_result);
    }
    return nullptr;
}

TEST_F(BufferControlBlockTest, get_then_add) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    pthread_t id;
    pthread_create(&id, nullptr, add_thread, &control_block);

    // get block until a batch add
    TFetchDataResult get_result;
    ASSERT_TRUE(control_block.get_batch(&get_result).ok());
    ASSERT_FALSE(get_result.eos);
    ASSERT_EQ(2U, get_result.result_batch.rows.size());
    ASSERT_STREQ("hello test1", get_result.result_batch.rows[0].c_str());
    ASSERT_STREQ("hello test2", get_result.result_batch.rows[1].c_str());

    pthread_join(id, nullptr);
}

void* close_thread(void* param) {
    auto* control_block = static_cast<BufferControlBlock*>(param);
    sleep(1);
    control_block->close(Status::OK());
    return nullptr;
}

TEST_F(BufferControlBlockTest, get_then_close) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    pthread_t id;
    pthread_create(&id, nullptr, close_thread, &control_block);

    // get block until a batch add
    TFetchDataResult get_result;
    ASSERT_TRUE(control_block.get_batch(&get_result).ok());
    ASSERT_TRUE(get_result.eos);
    ASSERT_EQ(0U, get_result.result_batch.rows.size());

    pthread_join(id, nullptr);
}

TEST_F(BufferControlBlockTest, is_full_arrow_batch_queue) {
    BufferControlBlock control_block(TUniqueId(), 1);
    ASSERT_TRUE(control_block.init().ok());

    arrow::Int32Builder builder;
    ASSERT_TRUE(builder.Resize(4097).ok());
    for (int i = 0; i < 4097; ++i) {
        ASSERT_TRUE(builder.Append(i).ok());
    }

    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    auto schema = arrow::schema({arrow::field("int_col", arrow::int32())});
    auto record_batch = arrow::RecordBatch::Make(schema, 4097, {array});
    ASSERT_TRUE(control_block.add_arrow_batch(record_batch).ok());

    ASSERT_TRUE(control_block.is_full());
}

TEST_F(BufferControlBlockTest, get_arrow_batch_simple) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    ASSERT_TRUE(control_block.init().ok());

    arrow::Int32Builder builder;
    ASSERT_TRUE(builder.Append(100).ok());
    ASSERT_TRUE(builder.Append(200).ok());

    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    auto schema = arrow::schema({arrow::field("int_col", arrow::int32())});
    auto record_batch = arrow::RecordBatch::Make(schema, 2, {array});

    ASSERT_TRUE(control_block.add_arrow_batch(record_batch).ok());

    std::shared_ptr<arrow::RecordBatch> result;
    Status st = control_block.get_arrow_batch(&result);

    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(result != nullptr);
    ASSERT_EQ(result->num_rows(), 2);
    ASSERT_EQ(result->num_columns(), 1);

    auto int_array = std::static_pointer_cast<arrow::Int32Array>(result->column(0));
    ASSERT_EQ(int_array->Value(0), 100);
    ASSERT_EQ(int_array->Value(1), 200);
}

} // namespace starrocks

/* vim: set ts=4 sw=4 sts=4 tw=100 noet: */
