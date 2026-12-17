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

#include "compute_env/result/result_buffer_mgr.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/query_statistics.h"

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

namespace {

std::unique_ptr<TFetchDataResult> make_result_batch() {
    auto result = std::make_unique<TFetchDataResult>();
    result->result_batch.rows.emplace_back("hello test");
    return result;
}

std::shared_ptr<arrow::RecordBatch> make_arrow_batch() {
    arrow::Int32Builder builder;
    EXPECT_TRUE(builder.Append(100).ok());
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    auto schema = arrow::schema({arrow::field("int_col", arrow::int32())});
    return arrow::RecordBatch::Make(schema, 1, {array});
}

class CountingClosure : public google::protobuf::Closure {
public:
    void Run() override { ++num_runs; }
    int num_runs = 0;
};

TUniqueId make_query_id(int64_t lo) {
    TUniqueId id;
    id.__set_hi(20261210);
    id.__set_lo(lo);
    return id;
}

} // namespace

TEST_F(BufferControlBlockTest, unfetched_result_is_a_queued_batch_or_an_end_nobody_fetched) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    // Open and empty: the query is still running, there is nothing to fetch yet.
    EXPECT_FALSE(control_block.has_unfetched_result());

    auto batch = make_result_batch();
    ASSERT_TRUE(control_block.add_batch(batch).ok());
    EXPECT_TRUE(control_block.has_unfetched_result());

    TFetchDataResult fetched;
    ASSERT_TRUE(control_block.get_batch(&fetched).ok());
    ASSERT_FALSE(fetched.eos);
    EXPECT_FALSE(control_block.has_unfetched_result());

    // The query finished, but the client has not been told yet: it still has to come back for the end.
    ASSERT_TRUE(control_block.close(Status::OK()).ok());
    EXPECT_TRUE(control_block.has_unfetched_result());

    TFetchDataResult end;
    ASSERT_TRUE(control_block.get_batch(&end).ok());
    ASSERT_TRUE(end.eos);
    EXPECT_FALSE(control_block.has_unfetched_result());
}

TEST_F(BufferControlBlockTest, unfetched_result_stays_until_the_last_batch_and_the_end_are_fetched) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    auto batch = make_result_batch();
    ASSERT_TRUE(control_block.add_batch(batch).ok());
    ASSERT_TRUE(control_block.close(Status::OK()).ok());
    EXPECT_TRUE(control_block.has_unfetched_result());

    TFetchDataResult fetched;
    ASSERT_TRUE(control_block.get_batch(&fetched).ok());
    ASSERT_FALSE(fetched.eos);
    EXPECT_TRUE(control_block.has_unfetched_result());

    TFetchDataResult end;
    ASSERT_TRUE(control_block.get_batch(&end).ok());
    ASSERT_TRUE(end.eos);
    EXPECT_FALSE(control_block.has_unfetched_result());
}

TEST_F(BufferControlBlockTest, cancelled_block_has_no_unfetched_result) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    auto batch = make_result_batch();
    ASSERT_TRUE(control_block.add_batch(batch).ok());
    ASSERT_TRUE(control_block.has_unfetched_result());

    control_block.cancel();
    EXPECT_FALSE(control_block.has_unfetched_result());
}

TEST_F(BufferControlBlockTest, failed_query_has_no_unfetched_result) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    auto batch = make_result_batch();
    ASSERT_TRUE(control_block.add_batch(batch).ok());
    ASSERT_TRUE(control_block.close(Status::InternalError("query failed")).ok());
    // A fetch now gets the error and none of the queued batches.
    EXPECT_FALSE(control_block.has_unfetched_result());
}

TEST_F(BufferControlBlockTest, dropped_batches_are_not_an_unfetched_result) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    auto batch = make_result_batch();
    ASSERT_TRUE(control_block.add_batch(batch).ok());
    ASSERT_TRUE(control_block.has_unfetched_result());

    control_block.cancel_pending_rpc();
    EXPECT_FALSE(control_block.has_unfetched_result());
}

TEST_F(BufferControlBlockTest, unfetched_result_covers_the_arrow_queue) {
    BufferControlBlock control_block(TUniqueId(), 1024);
    auto batch = make_arrow_batch();
    ASSERT_TRUE(control_block.add_arrow_batch(batch).ok());
    EXPECT_TRUE(control_block.has_unfetched_result());

    std::shared_ptr<arrow::RecordBatch> fetched;
    ASSERT_TRUE(control_block.get_arrow_batch(&fetched).ok());
    ASSERT_TRUE(fetched != nullptr);
    EXPECT_FALSE(control_block.has_unfetched_result());

    ASSERT_TRUE(control_block.close(Status::OK()).ok());
    EXPECT_TRUE(control_block.has_unfetched_result());
    ASSERT_TRUE(control_block.get_arrow_batch(&fetched).ok());
    ASSERT_TRUE(fetched == nullptr);
    EXPECT_FALSE(control_block.has_unfetched_result());
}

TEST_F(BufferControlBlockTest, fetch_rpc_that_gets_the_end_leaves_no_unfetched_result) {
    // The fetch arrives after the query finished.
    {
        BufferControlBlock control_block(TUniqueId(), 1024);
        ASSERT_TRUE(control_block.close(Status::OK()).ok());
        ASSERT_TRUE(control_block.has_unfetched_result());

        PFetchDataResult result;
        CountingClosure done;
        control_block.get_batch(new GetResultBatchCtx(nullptr, &result, &done));
        ASSERT_EQ(1, done.num_runs);
        ASSERT_TRUE(result.eos());
        EXPECT_FALSE(control_block.has_unfetched_result());
    }
    // The fetch is already waiting when the query finishes.
    {
        BufferControlBlock control_block(TUniqueId(), 1024);
        PFetchDataResult result;
        CountingClosure done;
        control_block.get_batch(new GetResultBatchCtx(nullptr, &result, &done));
        ASSERT_EQ(0, done.num_runs);
        EXPECT_FALSE(control_block.has_unfetched_result());

        ASSERT_TRUE(control_block.close(Status::OK()).ok());
        ASSERT_EQ(1, done.num_runs);
        ASSERT_TRUE(result.eos());
        EXPECT_FALSE(control_block.has_unfetched_result());
    }
}

TEST_F(BufferControlBlockTest, result_buffer_mgr_counts_only_the_results_left_to_fetch) {
    ResultBufferMgr mgr;
    EXPECT_EQ(0U, mgr.num_unfetched_results());

    std::shared_ptr<BufferControlBlock> running;
    std::shared_ptr<BufferControlBlock> with_data;
    std::shared_ptr<BufferControlBlock> drained;
    std::shared_ptr<BufferControlBlock> cancelled;
    ASSERT_TRUE(mgr.create_sender(make_query_id(1), 1024, &running).ok());
    ASSERT_TRUE(mgr.create_sender(make_query_id(2), 1024, &with_data).ok());
    ASSERT_TRUE(mgr.create_sender(make_query_id(3), 1024, &drained).ok());
    ASSERT_TRUE(mgr.create_sender(make_query_id(4), 1024, &cancelled).ok());
    // Four blocks are registered, none of them has anything to fetch.
    EXPECT_EQ(0U, mgr.num_unfetched_results());

    for (auto* block : {with_data.get(), drained.get(), cancelled.get()}) {
        auto batch = make_result_batch();
        ASSERT_TRUE(block->add_batch(batch).ok());
        ASSERT_TRUE(block->close(Status::OK()).ok());
    }
    EXPECT_EQ(3U, mgr.num_unfetched_results());

    // Fetched to the end: the block stays registered, as it does until its cancel time, but no longer counts.
    TFetchDataResult fetched;
    ASSERT_TRUE(mgr.fetch_data(make_query_id(3), &fetched).ok());
    ASSERT_FALSE(fetched.eos);
    EXPECT_EQ(3U, mgr.num_unfetched_results());
    TFetchDataResult end;
    ASSERT_TRUE(mgr.fetch_data(make_query_id(3), &end).ok());
    ASSERT_TRUE(end.eos);
    EXPECT_EQ(2U, mgr.num_unfetched_results());

    ASSERT_TRUE(mgr.cancel(make_query_id(4)).ok());
    EXPECT_EQ(1U, mgr.num_unfetched_results());

    ASSERT_TRUE(mgr.cancel(make_query_id(2)).ok());
    EXPECT_EQ(0U, mgr.num_unfetched_results());
}

} // namespace starrocks

/* vim: set ts=4 sw=4 sts=4 tw=100 noet: */
