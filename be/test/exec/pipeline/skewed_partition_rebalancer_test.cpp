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

#include "exec/pipeline/exchange/skewed_partition_rebalancer.h"

#include <gtest/gtest.h>

#include <set>
#include <vector>

namespace starrocks::pipeline {

namespace {
constexpr int64_t kMB = 1024L * 1024L;
}

TEST(SkewedPartitionRebalancerTest, InitialAssignmentsUniformAcrossTasks) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    EXPECT_EQ(rebalancer.partition_count(), SkewedPartitionRebalancer::kPartitionCount);
    EXPECT_EQ(rebalancer.task_count(), 4);
    EXPECT_EQ(rebalancer.max_assigned_tasks(), 1);
    EXPECT_EQ(rebalancer.spread_partition_count(), 0);

    for (uint32_t p = 0; p < static_cast<uint32_t>(SkewedPartitionRebalancer::kPartitionCount); ++p) {
        EXPECT_EQ(rebalancer.get_task_id(p, 0), static_cast<int32_t>(p % 4));
        EXPECT_EQ(rebalancer.get_task_id(p, 7), static_cast<int32_t>(p % 4));
    }
}

TEST(SkewedPartitionRebalancerTest, NoRebalanceBeforeGlobalThreshold) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    rebalancer.add_partition_row_count(0, 100000);
    rebalancer.add_data_processed(199 * kMB);

    EXPECT_FALSE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.rebalance_pass_count(), 0);
    EXPECT_EQ(rebalancer.spread_events_count(), 0);
    EXPECT_EQ(rebalancer.max_assigned_tasks(), 1);
}

TEST(SkewedPartitionRebalancerTest, NoRebalanceWhenUniformLoad) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    for (int round = 0; round < 5; ++round) {
        for (uint32_t p = 0; p < 4; ++p) {
            rebalancer.add_partition_row_count(p, 100000);
        }
        rebalancer.add_data_processed(400 * kMB);
        EXPECT_FALSE(rebalancer.rebalance());
    }

    EXPECT_EQ(rebalancer.rebalance_pass_count(), 5);
    EXPECT_EQ(rebalancer.spread_events_count(), 0);
    EXPECT_EQ(rebalancer.spread_partition_count(), 0);
    EXPECT_EQ(rebalancer.max_assigned_tasks(), 1);
}

TEST(SkewedPartitionRebalancerTest, SingleHotPartitionSpreadsProgressively) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    constexpr uint32_t kHotPartition = 100; // 100 % 4 == 0

    // Pass 1: 200 MB on hot partition -> expands from 1 to 2 tasks.
    rebalancer.add_partition_row_count(kHotPartition, 100000);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[kHotPartition].size(), 2);
    EXPECT_EQ(rebalancer.spread_events_count(), 1);
    EXPECT_EQ(rebalancer.spread_partition_count(), 1);

    // Pass 2: 400 MB total (>= 120 * 2) -> expands from 2 to 3 tasks.
    rebalancer.add_partition_row_count(kHotPartition, 100000);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[kHotPartition].size(), 3);

    // Pass 3: 600 MB total (>= 120 * 3) -> expands from 3 to 4 tasks.
    rebalancer.add_partition_row_count(kHotPartition, 100000);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[kHotPartition].size(), 4);
    EXPECT_EQ(rebalancer.max_assigned_tasks(), 4);

    // Verify all 4 distinct tasks are assigned and round-robin rotates across them.
    std::set<int32_t> seen;
    for (int64_t idx = 0; idx < 4; ++idx) {
        seen.insert(rebalancer.get_task_id(kHotPartition, idx));
    }
    EXPECT_EQ(seen.size(), 4);

    // Pass 4: already spread to all tasks -> no further spread.
    rebalancer.add_partition_row_count(kHotPartition, 100000);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_FALSE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.spread_events_count(), 3);
}

TEST(SkewedPartitionRebalancerTest, MultipleHotPartitionsSpreadToDistinctIdleTasks) {
    // Two equally hot partitions both start on task 0 (p=0 and p=4); tasks 1, 2, 3 are idle.
    SkewedPartitionRebalancer rebalancer(4, 100 * kMB, 200 * kMB);
    rebalancer.add_partition_row_count(0, 100000);
    rebalancer.add_partition_row_count(4, 100000);
    rebalancer.add_data_processed(400 * kMB); // 200 MB each

    EXPECT_TRUE(rebalancer.rebalance());

    const auto& a0 = rebalancer.partition_assignments()[0];
    const auto& a4 = rebalancer.partition_assignments()[4];
    ASSERT_EQ(a0.size(), 2);
    ASSERT_EQ(a4.size(), 2);
    // Live load re-selection ensures the two hot partitions pick distinct idle tasks.
    EXPECT_NE(a0[1], a4[1]);
    EXPECT_NE(a0[1], 0);
    EXPECT_NE(a4[1], 0);
}

TEST(SkewedPartitionRebalancerTest, SmallPartitionsNeverSpreadAlongsideHotPartition) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    // Hot partition p=0 gets 95% of rows; small partition p=4 (also on task 0) gets 5%.
    rebalancer.add_partition_row_count(0, 95000);
    rebalancer.add_partition_row_count(4, 5000);
    rebalancer.add_data_processed(200 * kMB); // p=0 ~ 190 MB, p=4 ~ 10 MB

    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 2);
    EXPECT_EQ(rebalancer.partition_assignments()[4].size(), 1);
    EXPECT_EQ(rebalancer.spread_partition_count(), 1);
}

TEST(SkewedPartitionRebalancerTest, CanScaleTaskPredicateGatesRebalancing) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    rebalancer.add_partition_row_count(0, 100000);
    rebalancer.add_data_processed(200 * kMB);

    // Simulate no local backpressure on task 0 -> rebalance pass runs, but spread is suppressed.
    EXPECT_FALSE(rebalancer.rebalance([](int32_t /*task_id*/) { return false; }));
    EXPECT_EQ(rebalancer.rebalance_pass_count(), 1);
    EXPECT_EQ(rebalancer.spread_events_count(), 0);
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 1);

    // Next pass with pressure on task 0 -> spread now proceeds.
    rebalancer.add_partition_row_count(0, 100000);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance([](int32_t task_id) { return task_id == 0; }));
    EXPECT_EQ(rebalancer.spread_events_count(), 1);
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 2);
}

TEST(SkewedPartitionRebalancerTest, LargeScaleNoInt64Overflow) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    // 200M rows * 200 GB (~2e8 * 2.15e11 = 4.3e19) overflows int64_t (~9.22e18).
    const int64_t kRows = 200'000'000L;
    const int64_t kBytes = 200L * 1024L * kMB;

    rebalancer.add_partition_row_count(0, kRows);
    rebalancer.add_partition_row_count(1, 1000);
    rebalancer.add_data_processed(kBytes);

    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 2);
    EXPECT_EQ(rebalancer.partition_assignments()[1].size(), 1);
    EXPECT_EQ(rebalancer.total_data_processed(), kBytes);
}

TEST(SkewedPartitionRebalancerTest, SingleTaskAndInvalidInputsSafe) {
    SkewedPartitionRebalancer single_task(1, 120 * kMB, 200 * kMB);
    single_task.add_partition_row_count(0, 100000);
    single_task.add_data_processed(500 * kMB);
    EXPECT_FALSE(single_task.rebalance());
    EXPECT_EQ(single_task.get_task_id(0, 0), 0);
    EXPECT_EQ(single_task.max_assigned_tasks(), 1);

    // Non-positive row counts and bytes are ignored safely.
    SkewedPartitionRebalancer guarded(2, 1, 1);
    guarded.add_data_processed(0);
    guarded.add_data_processed(-100);
    guarded.add_partition_row_count(0, 0);
    guarded.add_partition_row_count(0, -10);
    EXPECT_EQ(guarded.total_data_processed(), 0);
    EXPECT_FALSE(guarded.rebalance());
}

TEST(SkewedPartitionRebalancerTest, SkewnessBoundaryAndProgressivePerPartitionGate) {
    // 1) Exact skewness threshold boundary: (max - min) / max == 0.70 must NOT spread.
    SkewedPartitionRebalancer boundary(2, 100 * kMB, 200 * kMB);
    boundary.add_partition_row_count(0, 1000); // task 0: 1000 / 1300 of 260 MB = 200 MB
    boundary.add_partition_row_count(1, 300);  // task 1: 300 / 1300 of 260 MB = 60 MB -> (200-60)/200 = 0.70
    boundary.add_data_processed(260 * kMB);
    EXPECT_FALSE(boundary.rebalance());
    EXPECT_EQ(boundary.spread_events_count(), 0);

    // Pushing skewness strictly above 0.70 triggers spread.
    boundary.add_partition_row_count(0, 1000);
    boundary.add_partition_row_count(1, 200);
    boundary.add_data_processed(260 * kMB);
    EXPECT_TRUE(boundary.rebalance());
    EXPECT_EQ(boundary.spread_events_count(), 1);
    EXPECT_EQ(boundary.partition_assignments()[0].size(), 2);

    // 2) Progressive per-partition threshold when old_task_count == 2:
    // Spread p=0 once (1 -> 2 tasks) at 120 MB, then give 100 MB more (total 220 MB < 120 MB * 2 = 240 MB)
    // across a 3-task cluster so task 2 is completely idle (skewness = 1.0 > 0.7), yet p=0 must NOT expand to 3.
    SkewedPartitionRebalancer gated(3, 120 * kMB, 120 * kMB);
    gated.add_partition_row_count(0, 1000);
    gated.add_data_processed(120 * kMB);
    EXPECT_TRUE(gated.rebalance());
    EXPECT_EQ(gated.partition_assignments()[0].size(), 2);

    gated.add_partition_row_count(0, 1000);
    gated.add_data_processed(110 * kMB); // below 120 MB global gate -> add 10 MB on p=1 to cross global gate
    gated.add_partition_row_count(1, 100);
    gated.add_data_processed(10 * kMB); // total 240 MB, p=0 estimated ~228 MB < 240 MB (= 120 MB * 2)
    EXPECT_FALSE(gated.rebalance());
    EXPECT_EQ(gated.partition_assignments()[0].size(), 2);

    // One more pass brings p=0 well above 240 MB -> now expands from 2 to 3 tasks.
    gated.add_partition_row_count(0, 1000);
    gated.add_data_processed(120 * kMB);
    EXPECT_TRUE(gated.rebalance());
    EXPECT_EQ(gated.partition_assignments()[0].size(), 3);
}

TEST(SkewedPartitionRebalancerTest, CyclicTieBreakSpreadsDistinctPartitionsAcrossIndependentSenders) {
    constexpr int32_t kTasks = 8;

    // 1) Simulate 8 independent upstream senders, each scanning a distinct hot partition p = s
    // (initial task = s). All other tasks have 0 bytes, so tie-breaking decides the 2nd task.
    // Cyclic tie-breaking from `(p + 1) % kTasks` must spread the 8 expansions across all 8 tasks
    // rather than piling onto task 0.
    std::set<int32_t> chosen_second_tasks;
    for (int32_t s = 0; s < kTasks; ++s) {
        SkewedPartitionRebalancer sender(kTasks, 120 * kMB, 200 * kMB);
        sender.add_partition_row_count(static_cast<uint32_t>(s), 100000);
        sender.add_data_processed(200 * kMB);
        ASSERT_TRUE(sender.rebalance());
        const auto& assigned = sender.partition_assignments()[s];
        ASSERT_EQ(assigned.size(), 2);
        EXPECT_EQ(assigned[0], s);
        EXPECT_EQ(assigned[1], (s + 1) % kTasks);
        chosen_second_tasks.insert(assigned[1]);
    }
    EXPECT_EQ(chosen_second_tasks.size(), static_cast<size_t>(kTasks));

    // 2) Two independent senders observing the same hot partition still converge to the exact same target.
    constexpr uint32_t kSharedHot = 135; // 135 % 8 == 7 -> next ring task is 0
    SkewedPartitionRebalancer sender_a(kTasks, 120 * kMB, 200 * kMB);
    SkewedPartitionRebalancer sender_b(kTasks, 120 * kMB, 200 * kMB);
    sender_a.add_partition_row_count(kSharedHot, 100000);
    sender_a.add_data_processed(200 * kMB);
    sender_b.add_partition_row_count(kSharedHot, 100000);
    sender_b.add_data_processed(200 * kMB);
    ASSERT_TRUE(sender_a.rebalance());
    ASSERT_TRUE(sender_b.rebalance());
    EXPECT_EQ(sender_a.partition_assignments()[kSharedHot], (std::vector<int32_t>{7, 0}));
    EXPECT_EQ(sender_b.partition_assignments()[kSharedHot], (std::vector<int32_t>{7, 0}));

    // 3) When loads are NOT tied, strictly least-loaded task still wins over `(p + 1) % task_count`.
    SkewedPartitionRebalancer non_tied(4, 120 * kMB, 200 * kMB);
    non_tied.add_partition_row_count(0, 80000); // task 0: ~200 MB
    non_tied.add_partition_row_count(1, 20000); // task 1 (= (0+1)%4): ~50 MB
    // tasks 2 and 3 have 0 bytes; cyclic scan from 1 skips 1 (50 MB) and picks 2 (0 MB).
    non_tied.add_data_processed(250 * kMB);
    ASSERT_TRUE(non_tied.rebalance());
    EXPECT_EQ(non_tied.partition_assignments()[0], (std::vector<int32_t>{0, 2}));
}

} // namespace starrocks::pipeline
