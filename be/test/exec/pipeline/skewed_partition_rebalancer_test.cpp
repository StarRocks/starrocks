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

#include <limits>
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
    EXPECT_EQ(rebalancer.min_partition_rebalance_bytes(), 120 * kMB);
    EXPECT_EQ(rebalancer.min_global_rebalance_bytes(), 200 * kMB);
    EXPECT_EQ(rebalancer.max_assigned_tasks(), 1);
    EXPECT_EQ(rebalancer.spread_partition_count(), 0);

    for (uint32_t p = 0; p < static_cast<uint32_t>(SkewedPartitionRebalancer::kPartitionCount); ++p) {
        EXPECT_EQ(rebalancer.get_task_id(p, 0), static_cast<int32_t>(p % 4));
        EXPECT_EQ(rebalancer.get_task_id(p, 7), static_cast<int32_t>(p % 4));
    }
}

TEST(SkewedPartitionRebalancerTest, NoRebalanceBeforeGlobalThreshold) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    rebalancer.add_partition_bytes(0, 199 * kMB);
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
            rebalancer.add_partition_bytes(p, 100 * kMB);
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
    rebalancer.add_partition_bytes(kHotPartition, 200 * kMB);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[kHotPartition].size(), 2);
    EXPECT_EQ(rebalancer.spread_events_count(), 1);
    EXPECT_EQ(rebalancer.spread_partition_count(), 1);

    // Pass 2: 400 MB total (>= 120 * 2) -> expands from 2 to 3 tasks.
    rebalancer.add_partition_bytes(kHotPartition, 200 * kMB);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[kHotPartition].size(), 3);

    // Pass 3: 600 MB total (>= 120 * 3) -> expands from 3 to 4 tasks.
    rebalancer.add_partition_bytes(kHotPartition, 200 * kMB);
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
    rebalancer.add_partition_bytes(kHotPartition, 200 * kMB);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_FALSE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.spread_events_count(), 3);
}

TEST(SkewedPartitionRebalancerTest, MultipleHotPartitionsSpreadToDistinctIdleTasks) {
    // Two equally hot partitions both start on task 0 (p=0 and p=4); tasks 1, 2, 3 are idle.
    SkewedPartitionRebalancer rebalancer(4, 100 * kMB, 200 * kMB);
    rebalancer.add_partition_bytes(0, 200 * kMB);
    rebalancer.add_partition_bytes(4, 200 * kMB);
    rebalancer.add_data_processed(400 * kMB);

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
    // Hot partition p=0 gets 190 MB; small partition p=4 (also on task 0) gets 10 MB.
    rebalancer.add_partition_bytes(0, 190 * kMB);
    rebalancer.add_partition_bytes(4, 10 * kMB);
    rebalancer.add_data_processed(200 * kMB);

    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 2);
    EXPECT_EQ(rebalancer.partition_assignments()[4].size(), 1);
    EXPECT_EQ(rebalancer.spread_partition_count(), 1);
}

TEST(SkewedPartitionRebalancerTest, CanScaleTaskPredicateGatesRebalancing) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    rebalancer.add_partition_bytes(0, 200 * kMB);
    rebalancer.add_data_processed(200 * kMB);

    // Simulate no local backpressure on task 0 -> rebalance pass runs, but spread is suppressed.
    EXPECT_FALSE(rebalancer.rebalance([](int32_t /*task_id*/) { return false; }));
    EXPECT_EQ(rebalancer.rebalance_pass_count(), 1);
    EXPECT_EQ(rebalancer.spread_events_count(), 0);
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 1);

    // Next pass with pressure on task 0 -> spread now proceeds.
    rebalancer.add_partition_bytes(0, 200 * kMB);
    rebalancer.add_data_processed(200 * kMB);
    EXPECT_TRUE(rebalancer.rebalance([](int32_t task_id) { return task_id == 0; }));
    EXPECT_EQ(rebalancer.spread_events_count(), 1);
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 2);
}

TEST(SkewedPartitionRebalancerTest, LargeScaleNoInt64Overflow) {
    SkewedPartitionRebalancer rebalancer(4, 120 * kMB, 200 * kMB);
    const int64_t kBytes = 200L * 1024L * kMB; // 200 GB

    rebalancer.add_partition_bytes(0, kBytes);
    rebalancer.add_partition_bytes(1, kMB);
    rebalancer.add_data_processed(kBytes + kMB);

    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 2);
    EXPECT_EQ(rebalancer.partition_assignments()[1].size(), 1);
    EXPECT_EQ(rebalancer.total_data_processed(), kBytes + kMB);

    // Saturating addition guards against int64_t overflow on extreme values.
    rebalancer.add_partition_bytes(0, std::numeric_limits<int64_t>::max());
    rebalancer.add_partition_bytes(0, kMB); // already saturated -> ignored safely
    rebalancer.add_data_processed(std::numeric_limits<int64_t>::max());
    EXPECT_EQ(rebalancer.total_data_processed(), std::numeric_limits<int64_t>::max());
    EXPECT_TRUE(rebalancer.rebalance());
    EXPECT_EQ(rebalancer.partition_assignments()[0].size(), 3);
}

TEST(SkewedPartitionRebalancerTest, SingleTaskAndInvalidInputsSafe) {
    SkewedPartitionRebalancer single_task(1, 120 * kMB, 200 * kMB);
    single_task.add_partition_bytes(0, 500 * kMB);
    single_task.add_data_processed(500 * kMB);
    EXPECT_FALSE(single_task.rebalance());
    EXPECT_EQ(single_task.get_task_id(0, 0), 0);
    EXPECT_EQ(single_task.max_assigned_tasks(), 1);

    // Non-positive bytes are ignored safely.
    SkewedPartitionRebalancer guarded(2, 1, 1);
    guarded.add_data_processed(0);
    guarded.add_data_processed(-100);
    guarded.add_partition_bytes(0, 0);
    guarded.add_partition_bytes(0, -10);
    EXPECT_EQ(guarded.total_data_processed(), 0);
    EXPECT_FALSE(guarded.rebalance());
}

TEST(SkewedPartitionRebalancerTest, SkewnessBoundaryAndProgressivePerPartitionGate) {
    // 1) Exact skewness threshold boundary: (max - min) / max == 0.70 must NOT spread.
    SkewedPartitionRebalancer boundary(2, 100 * kMB, 200 * kMB);
    boundary.add_partition_bytes(0, 200 * kMB);
    boundary.add_partition_bytes(1, 60 * kMB); // (200 - 60) / 200 = 0.70
    boundary.add_data_processed(260 * kMB);
    EXPECT_FALSE(boundary.rebalance());
    EXPECT_EQ(boundary.spread_events_count(), 0);

    // Pushing skewness strictly above 0.70 triggers spread: (200 - 40) / 200 = 0.80.
    boundary.add_partition_bytes(0, 200 * kMB);
    boundary.add_partition_bytes(1, 40 * kMB);
    boundary.add_data_processed(240 * kMB);
    EXPECT_TRUE(boundary.rebalance());
    EXPECT_EQ(boundary.spread_events_count(), 1);
    EXPECT_EQ(boundary.partition_assignments()[0].size(), 2);

    // 2) Progressive per-partition threshold when old_task_count == 2:
    // Spread p=0 once (1 -> 2 tasks) at 120 MB, then give 110 MB more (total 230 MB < 120 MB * 2 = 240 MB)
    // across a 3-task cluster so task 2 is completely idle (skewness = 1.0 > 0.7), yet p=0 must NOT expand to 3.
    SkewedPartitionRebalancer gated(3, 120 * kMB, 120 * kMB);
    gated.add_partition_bytes(0, 120 * kMB);
    gated.add_data_processed(120 * kMB);
    EXPECT_TRUE(gated.rebalance());
    EXPECT_EQ(gated.partition_assignments()[0].size(), 2);

    gated.add_partition_bytes(0, 110 * kMB);
    gated.add_partition_bytes(1, 10 * kMB);
    gated.add_data_processed(120 * kMB); // p=0 total 230 MB < 240 MB (= 120 MB * 2)
    EXPECT_FALSE(gated.rebalance());
    EXPECT_EQ(gated.partition_assignments()[0].size(), 2);

    // One more pass brings p=0 well above 240 MB -> now expands from 2 to 3 tasks.
    gated.add_partition_bytes(0, 120 * kMB);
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
        sender.add_partition_bytes(static_cast<uint32_t>(s), 200 * kMB);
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
    sender_a.add_partition_bytes(kSharedHot, 200 * kMB);
    sender_a.add_data_processed(200 * kMB);
    sender_b.add_partition_bytes(kSharedHot, 200 * kMB);
    sender_b.add_data_processed(200 * kMB);
    ASSERT_TRUE(sender_a.rebalance());
    ASSERT_TRUE(sender_b.rebalance());
    EXPECT_EQ(sender_a.partition_assignments()[kSharedHot], (std::vector<int32_t>{7, 0}));
    EXPECT_EQ(sender_b.partition_assignments()[kSharedHot], (std::vector<int32_t>{7, 0}));

    // 3) When loads are NOT tied, strictly least-loaded task still wins over `(p + 1) % task_count`.
    SkewedPartitionRebalancer non_tied(4, 120 * kMB, 200 * kMB);
    non_tied.add_partition_bytes(0, 200 * kMB); // task 0: 200 MB
    non_tied.add_partition_bytes(1, 50 * kMB);  // task 1 (= (0+1)%4): 50 MB
    // tasks 2 and 3 have 0 bytes; cyclic scan from 1 skips 1 (50 MB) and picks 2 (0 MB).
    non_tied.add_data_processed(250 * kMB);
    ASSERT_TRUE(non_tied.rebalance());
    EXPECT_EQ(non_tied.partition_assignments()[0], (std::vector<int32_t>{0, 2}));
}

TEST(SkewedPartitionRebalancerTest, PartitionClusteredSourceBaselineAndBackpressureGate) {
    // Model a partition-clustered source (e.g., scanning partitioned source files one partition
    // after another) across 8 independent senders and 8 targets where every partition is uniform (1 GB).
    constexpr int32_t kTasks = 8;
    constexpr int32_t kSenders = 8;
    constexpr int32_t kPartitionsPerSender = 2;
    constexpr int32_t kChunksPerPartition = 5; // 5 * 200 MB = 1 GB per partition

    // 1) Baseline without a backpressure callback (CanScaleTaskFn == nullptr):
    // Within each 200 MB window a single sender sees only the partition it is currently scanning,
    // so local skewness is 100% and each 1 GB partition spreads across multiple targets.
    int64_t ungated_total_spreads = 0;
    for (int32_t s = 0; s < kSenders; ++s) {
        SkewedPartitionRebalancer sender(kTasks, 120 * kMB, 200 * kMB);
        for (int32_t local_p = 0; local_p < kPartitionsPerSender; ++local_p) {
            const uint32_t partition_id = static_cast<uint32_t>(s + local_p * kSenders);
            for (int32_t c = 0; c < kChunksPerPartition; ++c) {
                sender.add_partition_bytes(partition_id, 200 * kMB);
                sender.add_data_processed(200 * kMB);
                sender.rebalance();
            }
            // Each 1 GB clustered partition spreads past its initial single task.
            EXPECT_GT(sender.partition_assignments()[partition_id].size(), 1U);
        }
        ungated_total_spreads += sender.spread_events_count();
    }
    EXPECT_GT(ungated_total_spreads, 0);

    // 2) With a backpressure predicate indicating targets are not congested (returns false):
    // Even under partition-clustered input, zero unnecessary spreads occur and every partition
    // remains pinned to its initial single target.
    for (int32_t s = 0; s < kSenders; ++s) {
        SkewedPartitionRebalancer sender(kTasks, 120 * kMB, 200 * kMB);
        for (int32_t local_p = 0; local_p < kPartitionsPerSender; ++local_p) {
            const uint32_t partition_id = static_cast<uint32_t>(s + local_p * kSenders);
            for (int32_t c = 0; c < kChunksPerPartition; ++c) {
                sender.add_partition_bytes(partition_id, 200 * kMB);
                sender.add_data_processed(200 * kMB);
                EXPECT_FALSE(sender.rebalance([](int32_t /*task_id*/) { return false; }));
            }
            EXPECT_EQ(sender.partition_assignments()[partition_id].size(), 1U);
        }
        EXPECT_EQ(sender.spread_events_count(), 0);
        EXPECT_EQ(sender.max_assigned_tasks(), 1);
    }
}

} // namespace starrocks::pipeline
