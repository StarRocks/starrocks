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

#include "data_sink/tablet/multi_olap_table_sink.h"

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "runtime/runtime_state.h"

using ::testing::_;
using ::testing::Return;
using ::testing::AtLeast;
using ::testing::DoAll;
using ::testing::SetArgPointee;
using ::testing::InSequence;
using ::testing::Invoke;

namespace starrocks {

class MockOlapTableSink : public OlapTableSink {
public:
    MockOlapTableSink(ObjectPool* pool, const std::vector<TExpr>& texprs, Status* status, RuntimeState* state)
            : OlapTableSink(pool, texprs, status, state) {}

    MOCK_METHOD(Status, init, (const TDataSink& sink, RuntimeState* state), (override));
    MOCK_METHOD(Status, prepare, (RuntimeState * state), (override));
    MOCK_METHOD(Status, open, (RuntimeState * state), (override));
    MOCK_METHOD(Status, send_chunk_nonblocking, (RuntimeState * state, Chunk* chunk), (override));
    MOCK_METHOD(Status, close, (RuntimeState * state, const Status& close_status), (override));
    MOCK_METHOD(Status, try_close, (RuntimeState * state), (override));
    // Add other methods as needed for your tests
};

class MultiOlapTableSinkTest : public ::testing::Test {
protected:
    std::unique_ptr<MultiOlapTableSink> multi_sink;
    ObjectPool pool;
    std::vector<TExpr> texprs;
    TDataSink t_data_sink;
    RuntimeState state;

    void SetUp() override {
        multi_sink = std::make_unique<MultiOlapTableSink>(&pool, texprs);
        // Configure t_data_sink and state as necessary
    }

    void TearDown() override { multi_sink.reset(); }

    void addMockSinks(int num_sinks) {
        for (int i = 0; i < num_sinks; ++i) {
            auto mock_sink = std::make_unique<MockOlapTableSink>(&pool, texprs, nullptr, &state);
            multi_sink->add_olap_table_sink(std::move(mock_sink));
        }
    }
};

TEST_F(MultiOlapTableSinkTest, SendChunkFailure) {
    addMockSinks(1);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())),
                send_chunk_nonblocking(_, _))
            .WillOnce(Return(Status::InternalError("Send failed")));

    Chunk chunk;
    EXPECT_FALSE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

TEST_F(MultiOlapTableSinkTest, PreparationSuccess) {
    addMockSinks(2); // Assuming multiple sinks could be tested for preparation
    for (int i = 0; i < 2; ++i) {
        EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(i).get())), prepare(_))
                .WillOnce(Return(Status::OK()));
    }

    EXPECT_TRUE(multi_sink->prepare(&state).ok());
}

// The operator sends a deferred chunk again to every sink, from the pipeline poller when it is the last chunk, so no
// sink defers a chunk to update immutable partitions.
TEST_F(MultiOlapTableSinkTest, EverySinkUpdatesImmutablePartitionsInline) {
    addMockSinks(3);
    for (int i = 0; i < 3; ++i) {
        EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(i).get())), prepare(_))
                .WillOnce(Return(Status::OK()));
    }

    ASSERT_TRUE(multi_sink->prepare(&state).ok());
    EXPECT_TRUE(multi_sink->get_olap_table_sink(0)->_update_immutable_partitions_inline);
    EXPECT_TRUE(multi_sink->get_olap_table_sink(1)->_update_immutable_partitions_inline);
    EXPECT_TRUE(multi_sink->get_olap_table_sink(2)->_update_immutable_partitions_inline);
}

// The sinks after the first send the rows of the first sink, which validates them once.
TEST_F(MultiOlapTableSinkTest, LaterSinksTakeTheRowsOfTheFirst) {
    addMockSinks(3);
    for (int i = 0; i < 3; ++i) {
        EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(i).get())), prepare(_))
                .WillOnce(Return(Status::OK()));
    }

    ASSERT_TRUE(multi_sink->prepare(&state).ok());
    const OlapTableSink* first = multi_sink->get_olap_table_sink(0).get();
    EXPECT_EQ(nullptr, multi_sink->get_olap_table_sink(0)->_first_sink);
    EXPECT_EQ(first, multi_sink->get_olap_table_sink(1)->_first_sink);
    EXPECT_EQ(first, multi_sink->get_olap_table_sink(2)->_first_sink);
    EXPECT_TRUE(multi_sink->get_olap_table_sink(0)->_keeps_routed_char_columns);
    EXPECT_FALSE(multi_sink->get_olap_table_sink(1)->_keeps_routed_char_columns);
    EXPECT_FALSE(multi_sink->get_olap_table_sink(2)->_keeps_routed_char_columns);
}

// A later sink reads what the first sink did with the chunk, so it sees a chunk only once the first sink took it: an
// EAgain from the first sink returns before the later sinks, and the resend reaches them once.
TEST_F(MultiOlapTableSinkTest, LaterSinksSeeAChunkOnlyAfterTheFirstTookIt) {
    addMockSinks(2);
    auto* first = static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get());
    auto* second = static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get());
    Chunk chunk;
    {
        InSequence order;
        EXPECT_CALL(*first, send_chunk_nonblocking(_, &chunk)).WillOnce(Return(Status::EAgain("")));
        EXPECT_CALL(*first, send_chunk_nonblocking(_, &chunk)).WillOnce(Return(Status::OK()));
        EXPECT_CALL(*second, send_chunk_nonblocking(_, &chunk)).WillOnce(Return(Status::OK()));
    }
    EXPECT_TRUE(multi_sink->send_chunk_nonblocking(&state, &chunk).is_eagain());
    EXPECT_TRUE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

TEST_F(MultiOlapTableSinkTest, OpenSuccess) {
    addMockSinks(1);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), open(_))
            .WillOnce(Return(Status::OK()));

    EXPECT_TRUE(multi_sink->open(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, CloseSuccess) {
    addMockSinks(1);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), close(_, _))
            .WillOnce(Return(Status::OK()));

    EXPECT_TRUE(multi_sink->close(&state, Status::OK()).ok());
}

TEST_F(MultiOlapTableSinkTest, MultipleSinksSendChunk) {
    addMockSinks(2); // Testing with two sinks
    Chunk chunk;
    for (int i = 0; i < 2; ++i) {
        EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(i).get())),
                    send_chunk_nonblocking(_, &chunk))
                .WillOnce(Return(Status::OK()));
    }

    EXPECT_TRUE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

TEST_F(MultiOlapTableSinkTest, PreparationPartialFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), prepare(_))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())), prepare(_))
            .WillOnce(Return(Status::RuntimeError("Preparation failed")));

    EXPECT_FALSE(multi_sink->prepare(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, OpenPartialFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), open(_))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())), open(_))
            .WillOnce(Return(Status::IOError("Open failed")));

    EXPECT_FALSE(multi_sink->open(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, SendChunkPartialFailure) {
    addMockSinks(2);
    Chunk chunk;
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())),
                send_chunk_nonblocking(_, &chunk))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())),
                send_chunk_nonblocking(_, &chunk))
            .WillOnce(Return(Status::InternalError("Send chunk failed")));

    EXPECT_FALSE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

// A sink that fails its close, or returns a cancellation it has yet to finish, does not keep the sinks after it from
// being closed: they get its error, and cancel their channels.
TEST_F(MultiOlapTableSinkTest, CloseReachesEverySinkAfterAFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), close(_, _))
            .WillOnce(Return(Status::Cancelled("cancelled")));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())),
                close(_, ::testing::Truly([](const Status& st) { return st.is_cancelled(); })))
            .WillOnce(Return(Status::Cancelled("cancelled")));

    EXPECT_TRUE(multi_sink->close(&state, Status::OK()).is_cancelled());
}

// A cancellation came while the second sink ran a partition request, so that sink cancels its channels only in a later
// try_close(). The failure of the first sink must not end the close before then, nor keep the second from being called.
TEST_F(MultiOlapTableSinkTest, TryCloseWaitsForADeferredCancellation) {
    addMockSinks(2);
    auto* first = static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get());
    auto* second = static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get());
    second->_close_status_after_request = Status::Cancelled("cancelled");
    EXPECT_CALL(*first, try_close(_)).WillRepeatedly(Return(Status::Cancelled("cancelled")));
    EXPECT_CALL(*second, try_close(_)).WillOnce(Return(Status::OK())).WillOnce(Invoke([&](RuntimeState*) {
        // The request is done, and the second sink cancels its channels.
        second->_close_wait_done = true;
        return Status::Cancelled("cancelled");
    }));

    EXPECT_TRUE(multi_sink->try_close(&state).ok());
    EXPECT_TRUE(multi_sink->try_close(&state).is_cancelled());
}

TEST_F(MultiOlapTableSinkTest, ClosePartialFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), close(_, _))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())), close(_, _))
            .WillOnce(Return(Status::Cancelled("Close cancelled")));

    EXPECT_FALSE(multi_sink->close(&state, Status::OK()).ok());
}

} // namespace starrocks
