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

#include "exec/pipeline/exchange/skewed_partition_shuffler.h"

#include <gtest/gtest.h>

#include <atomic>
#include <set>
#include <thread>
#include <vector>

#include "common/runtime_profile.h"

namespace starrocks::pipeline {

namespace {
constexpr int64_t kKB = 1024L;
constexpr int64_t kMB = 1024L * 1024L;
} // namespace

TEST(SkewedPartitionShufflerTest, PerChunkCacheAndCrossChunkRotation) {
    SkewedPartitionShuffler shuffler(4, 120 * kMB, 200 * kMB);
    constexpr size_t kRows = 1024;
    std::vector<uint32_t> hashes(kRows, 0); // all map to logical partition 0 -> initially channel 0
    std::vector<uint32_t> channel_ids(kRows, 0);

    // First chunk crosses 200 MB -> flushes and triggers spread of partition 0 from [0] to [0, 1] at chunk end.
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 200 * kMB);
    for (uint32_t cid : channel_ids) {
        EXPECT_EQ(cid, 0U);
    }

    // Subsequent chunks should keep all rows within each chunk on the same channel,
    // while rotating across the two assigned channels across consecutive chunks.
    std::set<uint32_t> chunk_targets;
    for (int c = 0; c < 4; ++c) {
        shuffler.exchange_shuffle(channel_ids, hashes, kRows, 1 * kMB);
        uint32_t first = channel_ids[0];
        for (uint32_t cid : channel_ids) {
            EXPECT_EQ(cid, first);
        }
        chunk_targets.insert(first);
    }
    EXPECT_EQ(chunk_targets.size(), 2);
}

TEST(SkewedPartitionShufflerTest, LocalBatchingFlushesAtThresholdAndExplicitFlush) {
    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 120 * kMB, 200 * kMB);
    SkewedPartitionShuffler shuffler(shared, 0);
    EXPECT_EQ(shuffler.local_flush_bytes(), SkewedPartitionShuffler::kMaxLocalFlushBytes);

    constexpr size_t kRows = 64;
    std::vector<uint32_t> hashes(kRows, 0);
    std::vector<uint32_t> channel_ids(kRows, 0);

    // Three 256 KB chunks stay below the 1 MB local flush threshold -> no lock commit yet.
    for (int i = 0; i < 3; ++i) {
        shuffler.exchange_shuffle(channel_ids, hashes, kRows, 256 * kKB);
    }
    EXPECT_EQ(shared->metrics().total_data_processed, 0);

    // 4th 256 KB chunk reaches 1 MB -> auto-flushes to shared rebalancer.
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 256 * kKB);
    EXPECT_EQ(shared->metrics().total_data_processed, 1 * kMB);

    // Sub-threshold tail chunk remains local until explicit flush(); repeated flush() is a no-op.
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 128 * kKB);
    EXPECT_EQ(shared->metrics().total_data_processed, 1 * kMB);
    shuffler.flush();
    EXPECT_EQ(shared->metrics().total_data_processed, 1 * kMB + 128 * kKB);
    shuffler.flush();
    EXPECT_EQ(shared->metrics().total_data_processed, 1 * kMB + 128 * kKB);

    // Small global rebalance threshold scales local flush threshold down proportionally (G / 16).
    auto small_shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 800, 1600);
    SkewedPartitionShuffler small_shuffler(small_shared, 0);
    EXPECT_EQ(small_shuffler.local_flush_bytes(), 100);
}

TEST(SkewedPartitionShufflerTest, FlatSnapshotLayoutMatchesAssignments) {
    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 120 * kMB, 200 * kMB);
    auto [v0, snap0] = shared->snapshot();
    EXPECT_EQ(v0, 0U);
    ASSERT_EQ(snap0->offsets.size(), static_cast<size_t>(SkewedPartitionRebalancer::kPartitionCount + 1));
    EXPECT_EQ(snap0->tasks.size(), static_cast<size_t>(SkewedPartitionRebalancer::kPartitionCount));
    EXPECT_EQ(snap0->offsets[SkewedPartitionRebalancer::kPartitionCount], snap0->tasks.size());

    // Trigger spread of hot partition 0 from [0] to [0, 1].
    shared->record_batch({{0, 200 * kMB}}, 200 * kMB);
    auto [v1, snap1] = shared->snapshot();
    EXPECT_EQ(v1, 1U);
    EXPECT_EQ(snap1->tasks.size(), static_cast<size_t>(SkewedPartitionRebalancer::kPartitionCount + 1));
    EXPECT_EQ(snap1->offsets[1] - snap1->offsets[0], 2U);

    const auto assignments = shared->partition_assignments();
    for (int32_t p = 0; p < SkewedPartitionRebalancer::kPartitionCount; ++p) {
        const uint32_t begin = snap1->offsets[p];
        const uint32_t end = snap1->offsets[p + 1];
        ASSERT_EQ(end - begin, assignments[p].size());
        for (uint32_t i = 0; i < end - begin; ++i) {
            EXPECT_EQ(snap1->tasks[begin + i], assignments[p][i]);
        }
    }
}

TEST(SkewedPartitionShufflerTest, SharedRebalancerForwardsShouldScaleFromTaskFn) {
    std::atomic<bool> allow_scale{false};
    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(
            4, 120 * kMB, 200 * kMB, [&](int32_t /*task_id*/) { return allow_scale.load(); });
    SkewedPartitionShuffler shuffler(shared, 0);

    constexpr size_t kRows = 128;
    std::vector<uint32_t> hashes(kRows, 0);
    std::vector<uint32_t> channel_ids(kRows, 0);

    // Instance-level predicate returns false -> pass executes, but spread is suppressed.
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 200 * kMB);
    EXPECT_EQ(shared->version(), 0U);
    EXPECT_EQ(shared->metrics().rebalance_pass_count, 1);
    EXPECT_EQ(shared->metrics().spread_events_count, 0);

    // Enabling instance-level predicate allows the next pass to spread.
    allow_scale.store(true);
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 200 * kMB);
    EXPECT_EQ(shared->version(), 1U);
    EXPECT_EQ(shared->metrics().spread_events_count, 1);
    EXPECT_EQ(shared->metrics().max_assigned_tasks, 2);

    // Explicit per-call callback overrides the instance-level predicate.
    shared->record_batch({{0, 200 * kMB}}, 200 * kMB, [](int32_t /*task_id*/) { return false; });
    EXPECT_EQ(shared->version(), 1U);
    EXPECT_EQ(shared->metrics().spread_events_count, 1);

    allow_scale.store(false);
    shared->record_batch({{0, 200 * kMB}}, 200 * kMB, [](int32_t task_id) { return task_id == 0 || task_id == 1; });
    EXPECT_EQ(shared->version(), 2U);
    EXPECT_EQ(shared->metrics().spread_events_count, 2);
    EXPECT_EQ(shared->metrics().max_assigned_tasks, 3);
}

TEST(SkewedPartitionShufflerTest, WideRowAndNarrowRowChunksTrackedAccurately) {
    // Partition 0 has wide rows (1000 rows = 250 MB); partition 1 has narrow rows (1000 rows = 1 MB).
    // Global row-average estimation would misassign ~125.5 MB to both (skewness = 0 -> no spread).
    // Per-chunk proportional byte accumulation tracks 250 MB vs 1 MB accurately and spreads only partition 0.
    SkewedPartitionShuffler shuffler(4, 120 * kMB, 200 * kMB);
    constexpr size_t kRows = 1000;
    std::vector<uint32_t> wide_hashes(kRows, 0);
    std::vector<uint32_t> narrow_hashes(kRows, 1);
    std::vector<uint32_t> channel_ids(kRows, 0);

    shuffler.exchange_shuffle(channel_ids, narrow_hashes, kRows, 1 * kMB);
    shuffler.exchange_shuffle(channel_ids, wide_hashes, kRows, 250 * kMB);

    const auto assignments = shuffler.shared_rebalancer()->partition_assignments();
    EXPECT_EQ(assignments[0].size(), 2);
    EXPECT_EQ(assignments[1].size(), 1);
    EXPECT_EQ(shuffler.shared_rebalancer()->metrics().spread_partition_count, 1);
}

TEST(SkewedPartitionShufflerTest, SharedRebalancerAggregatesAcrossDrivers) {
    // 4 drivers sharing one rebalancer: each sends only 50 MB (below 200 MB alone),
    // but combined 200 MB triggers rebalance for all drivers.
    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 120 * kMB, 200 * kMB);
    std::vector<SkewedPartitionShuffler> shufflers;
    for (int d = 0; d < 4; ++d) {
        shufflers.emplace_back(shared, d);
    }

    constexpr size_t kRows = 256;
    std::vector<uint32_t> hashes(kRows, 0);
    std::vector<uint32_t> channel_ids(kRows, 0);

    for (int d = 0; d < 4; ++d) {
        shufflers[d].exchange_shuffle(channel_ids, hashes, kRows, 50 * kMB);
    }

    const auto m = shared->metrics();
    EXPECT_EQ(m.total_data_processed, 200 * kMB);
    EXPECT_EQ(m.rebalance_pass_count, 1);
    EXPECT_EQ(m.spread_events_count, 1);
    EXPECT_EQ(m.max_assigned_tasks, 2);

    // Because each driver seeds its cursor with driver_sequence, drivers immediately split across both channels.
    std::set<uint32_t> next_chunk_channels;
    for (int d = 0; d < 4; ++d) {
        shufflers[d].exchange_shuffle(channel_ids, hashes, kRows, 1 * kMB);
        next_chunk_channels.insert(channel_ids[0]);
    }
    EXPECT_EQ(next_chunk_channels.size(), 2);
}

TEST(SkewedPartitionShufflerTest, ConcurrentMultiThreadedDriversSafe) {
    constexpr int kDrivers = 4;
    constexpr int kChunksPerDriver = 25;
    constexpr int64_t kChunkBytes = 10 * kMB; // total 1000 MB across all drivers

    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 120 * kMB, 200 * kMB);
    std::vector<std::thread> threads;
    threads.reserve(kDrivers);

    for (int d = 0; d < kDrivers; ++d) {
        threads.emplace_back([&, d]() {
            SkewedPartitionShuffler shuffler(shared, d);
            constexpr size_t kRows = 128;
            std::vector<uint32_t> hashes(kRows, 8); // hot partition 8 -> starts on channel 0
            std::vector<uint32_t> channel_ids(kRows, 0);
            for (int c = 0; c < kChunksPerDriver; ++c) {
                shuffler.exchange_shuffle(channel_ids, hashes, kRows, kChunkBytes);
                uint32_t first = channel_ids[0];
                EXPECT_LT(first, 4U);
                for (uint32_t cid : channel_ids) {
                    EXPECT_EQ(cid, first);
                }
            }
            shuffler.flush();
        });
    }
    for (auto& t : threads) {
        t.join();
    }

    const auto m = shared->metrics();
    EXPECT_EQ(m.total_data_processed, static_cast<int64_t>(kDrivers) * kChunksPerDriver * kChunkBytes);
    EXPECT_GE(m.rebalance_pass_count, 1);
    EXPECT_EQ(m.max_assigned_tasks, 4);
    EXPECT_EQ(m.spread_partition_count, 1);
}

TEST(SkewedPartitionShufflerTest, UpdateProfileAndEmptyChunk) {
    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 120 * kMB, 200 * kMB);
    SkewedPartitionShuffler shuffler(shared, 0);

    std::vector<uint32_t> empty_ids;
    std::vector<uint32_t> empty_hashes;
    shuffler.exchange_shuffle(empty_ids, empty_hashes, 0, 100 * kMB);
    EXPECT_EQ(shared->metrics().total_data_processed, 0);

    std::vector<uint32_t> ids(64, 0);
    std::vector<uint32_t> hashes(64, 0);
    // Zero-byte chunk routes safely without touching shared metrics.
    shuffler.exchange_shuffle(ids, hashes, 64, 0);
    shuffler.flush();
    EXPECT_EQ(shared->metrics().total_data_processed, 0);

    shuffler.exchange_shuffle(ids, hashes, 64, 200 * kMB);

    shared->update_profile(nullptr);
    RuntimeProfile profile("test_exchange_sink");
    shared->update_profile(&profile);

    auto* pass_counter = profile.get_counter("SkewRebalancePassCount");
    auto* spread_counter = profile.get_counter("SkewRebalanceSpreadEvents");
    auto* skipped_counter = profile.get_counter("SkewRebalanceBackpressureSkipped");
    auto* early_counter = profile.get_counter("SkewRebalanceBackpressureEarlyTriggers");
    auto* max_tasks_counter = profile.get_counter("SkewRebalanceMaxAssignedTasks");
    auto* spread_parts_counter = profile.get_counter("SkewRebalanceSpreadPartitionCount");
    auto* bytes_counter = profile.get_counter("SkewRebalanceDataProcessed");

    ASSERT_NE(pass_counter, nullptr);
    ASSERT_NE(spread_counter, nullptr);
    ASSERT_NE(skipped_counter, nullptr);
    ASSERT_NE(early_counter, nullptr);
    ASSERT_NE(max_tasks_counter, nullptr);
    ASSERT_NE(spread_parts_counter, nullptr);
    ASSERT_NE(bytes_counter, nullptr);

    EXPECT_EQ(pass_counter->value(), 1);
    EXPECT_EQ(spread_counter->value(), 1);
    EXPECT_EQ(skipped_counter->value(), 0);
    EXPECT_EQ(early_counter->value(), 0);
    EXPECT_EQ(max_tasks_counter->value(), 2);
    EXPECT_EQ(spread_parts_counter->value(), 1);
    EXPECT_EQ(bytes_counter->value(), 200 * kMB);
}

TEST(SkewedPartitionShufflerTest, MultiPartitionChunkSparseScratchReset) {
    // Mix a hot partition (p=0 -> task 0) and two cold partitions (p=1 -> task 1, p=2 -> task 2)
    // in every chunk to verify _chunk_touched_partitions sparse scratch reset across consecutive chunks.
    SkewedPartitionShuffler shuffler(4, 120 * kMB, 200 * kMB);
    constexpr size_t kHotRows = 950;
    constexpr size_t kColdRows = 25;
    constexpr size_t kTotalRows = kHotRows + 2 * kColdRows;

    std::vector<uint32_t> hashes;
    hashes.reserve(kTotalRows);
    for (size_t i = 0; i < kHotRows; ++i) {
        hashes.push_back(0);
    }
    for (size_t i = 0; i < kColdRows; ++i) {
        hashes.push_back(1);
    }
    for (size_t i = 0; i < kColdRows; ++i) {
        hashes.push_back(2);
    }
    std::vector<uint32_t> channel_ids(kTotalRows, 0);

    // Chunk 1 crosses 200 MB -> spreads only hot partition 0 (190 MB >= 120 MB).
    shuffler.exchange_shuffle(channel_ids, hashes, kTotalRows, 200 * kMB);
    for (size_t i = 0; i < kHotRows; ++i) {
        EXPECT_EQ(channel_ids[i], 0U);
    }
    for (size_t i = kHotRows; i < kHotRows + kColdRows; ++i) {
        EXPECT_EQ(channel_ids[i], 1U);
    }
    for (size_t i = kHotRows + kColdRows; i < kTotalRows; ++i) {
        EXPECT_EQ(channel_ids[i], 2U);
    }

    // Subsequent chunks: hot partition rotates across 2 channels while cold partitions stay pinned to 1 and 2.
    std::set<uint32_t> hot_channels;
    for (int c = 0; c < 4; ++c) {
        shuffler.exchange_shuffle(channel_ids, hashes, kTotalRows, 1 * kMB);
        uint32_t hot_ch = channel_ids[0];
        for (size_t i = 0; i < kHotRows; ++i) {
            EXPECT_EQ(channel_ids[i], hot_ch);
        }
        for (size_t i = kHotRows; i < kHotRows + kColdRows; ++i) {
            EXPECT_EQ(channel_ids[i], 1U);
        }
        for (size_t i = kHotRows + kColdRows; i < kTotalRows; ++i) {
            EXPECT_EQ(channel_ids[i], 2U);
        }
        hot_channels.insert(hot_ch);
    }
    EXPECT_EQ(hot_channels.size(), 2);
    EXPECT_EQ(shuffler.shared_rebalancer()->metrics().spread_partition_count, 1);
}

TEST(SkewedPartitionShufflerTest, SmallPartitionSharingLogicalBucketWithHotPartition) {
    // Two distinct raw 32-bit hashes colliding in the lower 12 bits (logical bucket 5 -> initial channel 1):
    // correctness is unaffected, and because rebalancing operates at logical-bucket granularity,
    // the colliding small partition also spreads across the bucket's expanded channels while a
    // non-colliding cold partition (bucket 6 -> channel 2) stays pinned to a single channel.
    constexpr uint32_t kHotHash = 0x00001005U;
    constexpr uint32_t kCollidingColdHash = 0x12345005U;
    constexpr uint32_t kOtherColdHash = 0x00000006U;
    static_assert((kHotHash & 4095U) == 5U && (kCollidingColdHash & 4095U) == 5U);
    static_assert((kOtherColdHash & 4095U) == 6U);

    SkewedPartitionShuffler shuffler(4, 120 * kMB, 200 * kMB);
    constexpr size_t kHotRows = 980;
    constexpr size_t kCollidingColdRows = 10;
    constexpr size_t kOtherColdRows = 10;
    constexpr size_t kTotalRows = kHotRows + kCollidingColdRows + kOtherColdRows;

    std::vector<uint32_t> hashes;
    hashes.reserve(kTotalRows);
    hashes.insert(hashes.end(), kHotRows, kHotHash);
    hashes.insert(hashes.end(), kCollidingColdRows, kCollidingColdHash);
    hashes.insert(hashes.end(), kOtherColdRows, kOtherColdHash);
    std::vector<uint32_t> channel_ids(kTotalRows, 0);

    // Chunk 1 crosses 200 MB -> logical bucket 5 spreads from [1] to [1, 2]; bucket 6 stays [2].
    shuffler.exchange_shuffle(channel_ids, hashes, kTotalRows, 200 * kMB);
    for (size_t i = 0; i < kHotRows + kCollidingColdRows; ++i) {
        EXPECT_EQ(channel_ids[i], 1U);
    }
    for (size_t i = kHotRows + kCollidingColdRows; i < kTotalRows; ++i) {
        EXPECT_EQ(channel_ids[i], 2U);
    }

    // Subsequent chunks containing only the colliding small partition and the non-colliding cold partition:
    // the colliding small partition rotates across bucket 5's 2 channels, while bucket 6 remains pinned.
    std::vector<uint32_t> small_only_hashes = {kCollidingColdHash, kCollidingColdHash, kOtherColdHash};
    std::vector<uint32_t> small_only_channels(small_only_hashes.size(), 0);
    std::set<uint32_t> colliding_cold_channels;
    for (int c = 0; c < 4; ++c) {
        shuffler.exchange_shuffle(small_only_channels, small_only_hashes, small_only_hashes.size(), 1 * kMB);
        EXPECT_LT(small_only_channels[0], 4U);
        EXPECT_EQ(small_only_channels[0], small_only_channels[1]);
        colliding_cold_channels.insert(small_only_channels[0]);
        EXPECT_EQ(small_only_channels[2], 2U);
    }
    EXPECT_EQ(colliding_cold_channels.size(), 2U);
    EXPECT_EQ(shuffler.shared_rebalancer()->metrics().spread_partition_count, 1);
}

TEST(SkewedPartitionShufflerTest, EarlyBackpressureTriggerAndCooldownPacing) {
    constexpr int64_t kCooldownNs = 1'000'000'000L; // 1000 ms
    std::atomic<int64_t> fake_now_ns{10'000'000'000L};
    std::atomic<bool> congested{false};

    SharedSkewedPartitionRebalancer::BackpressureOptions bp;
    bp.should_scale_from_task_fn = [&](int32_t task_id) { return congested.load() && task_id == 0; };
    bp.can_assign_to_task_fn = [&](int32_t task_id) { return !(congested.load() && task_id == 0); };
    bp.has_sustained_backpressure_fn = [&]() { return congested.load(); };
    bp.cooldown_ns = kCooldownNs;
    bp.now_ns_fn = [&]() { return fake_now_ns.load(); };

    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(
            4, 120 * kMB, 200 * kMB, SkewedPartitionRebalancer::kDefaultTaskSkewnessThreshold, std::move(bp));
    SkewedPartitionShuffler shuffler(shared, 0);

    constexpr size_t kRows = 64;
    std::vector<uint32_t> hashes(kRows, 0);
    std::vector<uint32_t> channel_ids(kRows, 0);

    // 1) Cross 200 MB while uncongested: quantitative pass runs, spread is suppressed,
    //    and the 200 MB round window closes (cumulative 200 MB stays intact).
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 200 * kMB);
    EXPECT_EQ(shared->version(), 0U);
    EXPECT_EQ(shared->metrics().rebalance_pass_count, 1);
    EXPECT_EQ(shared->metrics().backpressure_skipped_count, 1);
    EXPECT_EQ(shared->metrics().spread_events_count, 0);

    // 2) Subsequent sub-200 MB flushes while uncongested do not re-enter rebalance.
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 1 * kMB);
    EXPECT_EQ(shared->metrics().rebalance_pass_count, 1);

    // 3) Congestion appears within 1000 ms of the last check: sub-200 MB periodic check waits
    //    for the 1000 ms interval.
    fake_now_ns.fetch_add(500'000'000L); // +500 ms < 1000 ms
    congested.store(true);
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 1 * kMB);
    EXPECT_EQ(shared->metrics().rebalance_pass_count, 1);
    EXPECT_EQ(shared->version(), 0U);

    // 4) Once 1000 ms elapses while congested, the periodic check triggers early below 200 MB
    //    and spreads immediately (cumulative 203 MB >= 120 MB * 1).
    fake_now_ns.fetch_add(600'000'000L); // +1100 ms total >= 1000 ms
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 1 * kMB);
    EXPECT_EQ(shared->version(), 1U);
    EXPECT_EQ(shared->metrics().backpressure_early_trigger_count, 1);
    EXPECT_EQ(shared->metrics().spread_events_count, 1);
    EXPECT_EQ(shared->metrics().max_assigned_tasks, 2);

    // 5) Reaching another 200 MB while congested runs the quantitative pass immediately even
    //    within 1000 ms of the previous pass (cumulative 403 MB >= 120 MB * 2).
    fake_now_ns.fetch_add(100'000'000L); // +100 ms < 1000 ms
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 200 * kMB);
    EXPECT_EQ(shared->version(), 2U);
    EXPECT_EQ(shared->metrics().backpressure_early_trigger_count, 1);
    EXPECT_EQ(shared->metrics().spread_events_count, 2);
    EXPECT_EQ(shared->metrics().max_assigned_tasks, 3);

    // 6) Sustained congestion below 200 MB triggers another periodic check once 1000 ms elapses,
    //    even when the triggering chunk itself exceeds local_flush_bytes (1 MB).
    //    Cumulative 533 MB >= 120 MB * 3 = 360 MB, while global delta is 130 MB < 200 MB.
    fake_now_ns.fetch_add(1'100'000'000L);
    shuffler.exchange_shuffle(channel_ids, hashes, kRows, 130 * kMB);
    EXPECT_EQ(shared->version(), 3U);
    EXPECT_EQ(shared->metrics().backpressure_early_trigger_count, 2);
    EXPECT_EQ(shared->metrics().spread_events_count, 3);
    EXPECT_EQ(shared->metrics().max_assigned_tasks, 4);
}

} // namespace starrocks::pipeline
