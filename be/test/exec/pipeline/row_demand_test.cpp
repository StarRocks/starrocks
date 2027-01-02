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

#include "exec/pipeline/row_demand.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "exec/pipeline/chunk_accumulate_operator.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

namespace {

class RescheduleCountingObserver final : public PipelineObserver {
public:
    void source_trigger() override {}
    void sink_trigger() override {}
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    void reschedule_trigger() override { ++reschedules; }
    std::string debug_string() const override { return "row-demand-test-observer"; }

    size_t reschedules = 0;
};

ChunkPtr chunk_of_rows(size_t rows) {
    auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_BIGINT), false);
    for (size_t i = 0; i < rows; ++i) {
        column->append_datum(Datum(static_cast<int64_t>(i)));
    }
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(column), 0);
    return chunk;
}

} // namespace

// Until it is bound to a consumer, a demand releases nothing.
TEST(RowDemandTest, UnboundDemandIsNeverMet) {
    RowDemand demand;
    EXPECT_FALSE(demand.bound());
    EXPECT_FALSE(demand.add_held(100));
    EXPECT_FALSE(demand.met());
    demand.notify_holders();
}

// The demand is met once the rows held together reach what the consumer still needs, and add_held() reports the
// moment they first do, so that the holders are woken once and not for every row after.
TEST(RowDemandTest, MetOnceTheRowsHeldReachTheRemainingRows) {
    std::atomic<int64_t> remaining{3};
    Observable changed;
    RowDemand demand;
    demand.bind(&remaining, &changed);
    ASSERT_TRUE(demand.bound());

    EXPECT_FALSE(demand.add_held(2));
    EXPECT_FALSE(demand.met());
    EXPECT_TRUE(demand.add_held(1)) << "2 + 1 rows held meet the 3 rows still needed";
    EXPECT_TRUE(demand.met());
    EXPECT_FALSE(demand.add_held(5)) << "already met";

    // The holders release what they hold. Until the consumer has counted those rows, the rest of what it needs may
    // still be held elsewhere, so the demand stays met.
    EXPECT_FALSE(demand.add_held(-8));
    EXPECT_TRUE(demand.met());

    // Once the consumer needs fewer rows, only the rows held count again.
    remaining = 2;
    EXPECT_FALSE(demand.met());
    EXPECT_FALSE(demand.add_held(1));
    EXPECT_TRUE(demand.add_held(1));
    EXPECT_TRUE(demand.met());
    // A consumer that needs nothing more has finished: there is nothing to release for.
    remaining = 0;
    EXPECT_FALSE(demand.met());
    EXPECT_FALSE(demand.add_held(1));
}

class ChunkAccumulateRowDemandTest : public ::testing::Test {
protected:
    void SetUp() override {
        _state.set_chunk_size(4096);
        _state.set_enable_event_scheduler(true);
        _demand = std::make_shared<RowDemand>();
        _demand->bind(&_remaining, &_changed);
        _factory = std::make_shared<ChunkAccumulateOperatorFactory>(1, 1);
        _factory->set_row_demand(_demand);
    }

    OperatorPtr accumulate(int32_t driver_sequence, RescheduleCountingObserver* observer) {
        auto op = _factory->create(2, driver_sequence);
        op->set_observer(observer);
        EXPECT_OK(op->prepare(&_state));
        return op;
    }

    RuntimeState _state;
    std::atomic<int64_t> _remaining{3};
    Observable _changed;
    std::shared_ptr<RowDemand> _demand;
    std::shared_ptr<ChunkAccumulateOperatorFactory> _factory;
};

// A selective scan gives ChunkAccumulate a few rows at a time, and it holds them until a chunk fills up or its input
// ends. When the consumer needs only a few more rows, the rows held may be all that it waits for: they are
// released once the rows held by all drivers together could meet the demand.
TEST_F(ChunkAccumulateRowDemandTest, ReleasesTheRowsHeldOnceAllDriversTogetherCouldMeetTheDemand) {
    RescheduleCountingObserver observer0;
    RescheduleCountingObserver observer1;
    auto acc0 = accumulate(0, &observer0);
    auto acc1 = accumulate(1, &observer1);

    ASSERT_OK(acc0->push_chunk(&_state, chunk_of_rows(2)));
    EXPECT_FALSE(acc0->has_output()) << "2 rows of the 3 still needed";
    EXPECT_FALSE(acc0->has_output_released_by_others());
    EXPECT_EQ(0, observer0.reschedules);

    ASSERT_OK(acc1->push_chunk(&_state, chunk_of_rows(1)));
    EXPECT_TRUE(acc1->has_output());
    // The other driver may be blocked on its source: it is woken, and its driver sees the rows released.
    EXPECT_EQ(1, observer0.reschedules);
    EXPECT_EQ(1, observer1.reschedules);
    EXPECT_TRUE(acc0->has_output());
    EXPECT_TRUE(acc0->has_output_released_by_others());

    ASSIGN_OR_ABORT(auto pulled1, acc1->pull_chunk(&_state));
    ASSERT_NE(nullptr, pulled1);
    EXPECT_EQ(1, pulled1->num_rows());
    // The row released has not reached the consumer yet, which may still need the rows the other driver holds.
    EXPECT_TRUE(acc0->has_output());
    ASSIGN_OR_ABORT(auto pulled0, acc0->pull_chunk(&_state));
    ASSERT_NE(nullptr, pulled0);
    EXPECT_EQ(2, pulled0->num_rows());
    EXPECT_FALSE(acc0->has_output());

    // The consumer counted one new row and needs two more. The rows released are no longer held: new rows are
    // batched again until they could meet the demand.
    _remaining = 2;
    ASSERT_OK(acc0->push_chunk(&_state, chunk_of_rows(1)));
    EXPECT_FALSE(acc0->has_output());
    ASSERT_OK(acc0->push_chunk(&_state, chunk_of_rows(1)));
    EXPECT_TRUE(acc0->has_output());
}

// Rows held once the consumer needs no more, or with fewer rows than it needs, are batched as before.
TEST_F(ChunkAccumulateRowDemandTest, BatchesAsBeforeWhileTheDemandIsNotMet) {
    RescheduleCountingObserver observer;
    auto acc = accumulate(0, &observer);
    _remaining = 100;
    ASSERT_OK(acc->push_chunk(&_state, chunk_of_rows(10)));
    EXPECT_FALSE(acc->has_output());

    _remaining = 0;
    ASSERT_OK(acc->push_chunk(&_state, chunk_of_rows(10)));
    EXPECT_FALSE(acc->has_output());

    // The end of input flushes them, as before, and they are no longer held.
    ASSERT_OK(acc->set_finishing(&_state));
    ASSIGN_OR_ABORT(auto pulled, acc->pull_chunk(&_state));
    ASSERT_NE(nullptr, pulled);
    EXPECT_EQ(20, pulled->num_rows());
    _remaining = 1;
    EXPECT_FALSE(_demand->met());
}

// Without a demand ChunkAccumulate batches as it always did.
TEST(ChunkAccumulateWithoutRowDemandTest, HoldsRowsUntilAChunkFillsUp) {
    RuntimeState state;
    state.set_chunk_size(4096);
    ChunkAccumulateOperatorFactory factory(1, 1);
    auto acc = factory.create(1, 0);
    ASSERT_OK(acc->prepare(&state));
    ASSERT_OK(acc->push_chunk(&state, chunk_of_rows(1)));
    EXPECT_FALSE(acc->has_output());
    EXPECT_FALSE(acc->has_output_released_by_others());
}

} // namespace starrocks::pipeline
