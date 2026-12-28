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

#include "exec/pipeline/limit_operator.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

class AutoIncChunkBuilder {
public:
    AutoIncChunkBuilder(size_t chunk_size = 4096) : _chunk_size(chunk_size) {}

    ChunkPtr get_next() {
        ChunkPtr chunk = std::make_shared<Chunk>();
        auto col = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
        for (size_t i = 0; i < _chunk_size; i++) {
            col->append_datum(Datum(_next_value++));
        }
        chunk->append_column(std::move(col), 0);
        return chunk;
    }
    uint64_t _next_value = 0;
    size_t _chunk_size;
};

class LimitOperatorTest : public ::testing::Test {
public:
    void SetUp() override { dummy_runtime_state.set_chunk_size(chunk_size); }

    void TearDown() override {}

protected:
    RuntimeState dummy_runtime_state;
    int limit = 6000;
    size_t chunk_size = 4096;
    AutoIncChunkBuilder builder{chunk_size};
};

TEST_F(LimitOperatorTest, test_limit_chunk_in_place) {
    LimitOperatorFactory factory(1, 1, limit, true /*limit_chunk_in_place*/);
    auto limit_op = factory.create(1, 1);

    auto first_pushed_chunk = builder.get_next();
    EXPECT_TRUE(limit_op->push_chunk(&dummy_runtime_state, first_pushed_chunk).ok());
    auto first_pulled_chunk_or_status = limit_op->pull_chunk(&dummy_runtime_state);
    ASSERT_OK(first_pulled_chunk_or_status.status());
    auto first_pulled_chunk = first_pulled_chunk_or_status.value();
    EXPECT_TRUE(first_pushed_chunk == first_pulled_chunk);
    EXPECT_TRUE(first_pulled_chunk->num_rows() == chunk_size);

    auto second_pushed_chunk = builder.get_next();
    EXPECT_TRUE(limit_op->push_chunk(&dummy_runtime_state, second_pushed_chunk).ok());
    auto second_pulled_chunk_or_status = limit_op->pull_chunk(&dummy_runtime_state);
    ASSERT_OK(second_pulled_chunk_or_status.status());
    auto second_pulled_chunk = second_pulled_chunk_or_status.value();
    EXPECT_TRUE(second_pushed_chunk == second_pulled_chunk);
    EXPECT_TRUE(second_pulled_chunk->num_rows() == limit - chunk_size);
}

TEST_F(LimitOperatorTest, test_limit_chunk_clone_on_update) {
    LimitOperatorFactory factory(1, 1, limit, false /*limit_chunk_in_place*/);
    auto limit_op = factory.create(1, 1);

    auto first_pushed_chunk = builder.get_next();
    EXPECT_TRUE(limit_op->push_chunk(&dummy_runtime_state, first_pushed_chunk).ok());
    auto first_pulled_chunk_or_status = limit_op->pull_chunk(&dummy_runtime_state);
    ASSERT_OK(first_pulled_chunk_or_status.status());
    auto first_pulled_chunk = first_pulled_chunk_or_status.value();
    EXPECT_TRUE(first_pushed_chunk == first_pulled_chunk);
    EXPECT_TRUE(first_pulled_chunk->num_rows() == chunk_size);

    auto second_pushed_chunk = builder.get_next();
    EXPECT_TRUE(limit_op->push_chunk(&dummy_runtime_state, second_pushed_chunk).ok());
    auto second_pulled_chunk_or_status = limit_op->pull_chunk(&dummy_runtime_state);
    ASSERT_OK(second_pulled_chunk_or_status.status());
    auto second_pulled_chunk = second_pulled_chunk_or_status.value();
    EXPECT_TRUE(second_pushed_chunk != second_pulled_chunk);
    EXPECT_TRUE(second_pushed_chunk->num_rows() == chunk_size);
    EXPECT_TRUE(second_pulled_chunk->num_rows() == limit - chunk_size);
}

class RescheduleCountingObserver final : public PipelineObserver {
public:
    void source_trigger() override {}
    void sink_trigger() override {}
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    void reschedule_trigger() override { ++reschedules; }
    std::string debug_string() const override { return "limit-operator-test-observer"; }

    size_t reschedules = 0;
};

// All drivers of a pipeline count against one LIMIT. A driver blocked on an empty source sees no more input once
// another driver has used the LIMIT up, possibly not until every upstream sender has read all of its input, so the
// driver that uses it up wakes them all, once.
TEST_F(LimitOperatorTest, test_using_up_the_shared_limit_wakes_every_driver) {
    dummy_runtime_state.set_enable_event_scheduler(true);
    LimitOperatorFactory factory(1, 1, limit);
    RescheduleCountingObserver observer0;
    RescheduleCountingObserver observer1;
    auto limit_op0 = factory.create(2, 0);
    auto limit_op1 = factory.create(2, 1);
    limit_op0->set_observer(&observer0);
    limit_op1->set_observer(&observer1);
    ASSERT_OK(limit_op0->prepare(&dummy_runtime_state));
    ASSERT_OK(limit_op1->prepare(&dummy_runtime_state));

    ASSERT_OK(limit_op0->push_chunk(&dummy_runtime_state, builder.get_next()));
    ASSERT_OK(limit_op0->pull_chunk(&dummy_runtime_state).status());
    EXPECT_EQ(0, observer0.reschedules) << "rows of the LIMIT are left";
    EXPECT_EQ(0, observer1.reschedules);
    EXPECT_FALSE(limit_op1->is_finished());

    ASSERT_OK(limit_op1->push_chunk(&dummy_runtime_state, builder.get_next()));
    EXPECT_EQ(1, observer0.reschedules);
    EXPECT_EQ(1, observer1.reschedules);
    EXPECT_TRUE(limit_op0->is_finished()) << "the LIMIT is used up, with no input of its own";
    EXPECT_FALSE(limit_op0->need_input());

    ASSERT_OK(limit_op1->pull_chunk(&dummy_runtime_state).status());
    EXPECT_TRUE(limit_op1->is_finished());
    EXPECT_EQ(1, observer0.reschedules) << "woken once";
}

} // namespace starrocks::pipeline
