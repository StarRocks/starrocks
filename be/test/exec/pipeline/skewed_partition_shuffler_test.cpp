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

#include <set>
#include <thread>
#include <vector>

#include "common/runtime_profile.h"

namespace starrocks::pipeline {

namespace {
constexpr int64_t kMB = 1024L * 1024L;
}

TEST(SkewedPartitionShufflerTest, PerChunkCacheAndCrossChunkRotation) {
    SkewedPartitionShuffler shuffler(4, 120 * kMB, 200 * kMB);
    constexpr size_t kRows = 1024;
    std::vector<uint32_t> hashes(kRows, 0); // all map to logical partition 0 -> initially channel 0
    std::vector<uint32_t> channel_ids(kRows, 0);

    // First chunk crosses 200 MB -> triggers spread of partition 0 from [0] to [0, 1] at chunk end.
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

TEST(SkewedPartitionShufflerTest, TwoLevelShuffleProducesValidShuffleIds) {
    // 4 channels * 4 shuffles per channel = 16 shuffle IDs in [0, 16).
    constexpr int32_t kChannels = 4;
    constexpr int32_t kShufflesPerChannel = 4;
    SkewedPartitionShuffler shuffler(kChannels, 120 * kMB, 200 * kMB, kShufflesPerChannel, true);

    constexpr size_t kRows = 512;
    std::vector<uint32_t> hashes(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        // Different upper bits (so xorshift32 spreads driver_sequence),
        // identical lower 12 bits (all map to logical partition 2 -> initially channel 2).
        hashes[i] = (static_cast<uint32_t>(i) << 12) | 2U;
    }
    std::vector<uint32_t> shuffle_ids(kRows, 0);

    shuffler.exchange_shuffle(shuffle_ids, hashes, kRows, 200 * kMB);
    std::set<uint32_t> driver_seqs;
    for (uint32_t sid : shuffle_ids) {
        EXPECT_LT(sid, static_cast<uint32_t>(kChannels * kShufflesPerChannel));
        // Channel 2 occupies shuffle IDs [8, 12).
        EXPECT_EQ(sid / kShufflesPerChannel, 2U);
        driver_seqs.insert(sid % kShufflesPerChannel);
    }
    EXPECT_GT(driver_seqs.size(), 1);

    // After spreading partition 2 to a second channel, consecutive chunks must hit a second channel's shuffle range.
    std::set<uint32_t> channels_seen;
    for (int c = 0; c < 4; ++c) {
        shuffler.exchange_shuffle(shuffle_ids, hashes, kRows, 1 * kMB);
        uint32_t ch = shuffle_ids[0] / kShufflesPerChannel;
        for (uint32_t sid : shuffle_ids) {
            EXPECT_LT(sid, static_cast<uint32_t>(kChannels * kShufflesPerChannel));
            EXPECT_EQ(sid / kShufflesPerChannel, ch);
        }
        channels_seen.insert(ch);
    }
    EXPECT_EQ(channels_seen.size(), 2);
}

TEST(SkewedPartitionShufflerTest, SharedRebalancerAggregatesAcrossDrivers) {
    // 4 drivers sharing one rebalancer: each sends only 50 MB (below 200 MB alone),
    // but combined 200 MB triggers rebalance for all drivers.
    auto shared = std::make_shared<SharedSkewedPartitionRebalancer>(4, 120 * kMB, 200 * kMB);
    std::vector<SkewedPartitionShuffler> shufflers;
    for (int d = 0; d < 4; ++d) {
        shufflers.emplace_back(shared, 1, false, d);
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
            SkewedPartitionShuffler shuffler(shared, 1, false, d);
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
    SkewedPartitionShuffler shuffler(shared, 1, false, 0);

    std::vector<uint32_t> empty_ids;
    std::vector<uint32_t> empty_hashes;
    shuffler.exchange_shuffle(empty_ids, empty_hashes, 0, 100 * kMB);
    EXPECT_EQ(shared->metrics().total_data_processed, 0);

    std::vector<uint32_t> ids(64, 0);
    std::vector<uint32_t> hashes(64, 0);
    shuffler.exchange_shuffle(ids, hashes, 64, 200 * kMB);

    RuntimeProfile profile("test_exchange_sink");
    shared->update_profile(&profile);

    auto* pass_counter = profile.get_counter("SkewRebalancePassCount");
    auto* spread_counter = profile.get_counter("SkewRebalanceSpreadEvents");
    auto* max_tasks_counter = profile.get_counter("SkewRebalanceMaxAssignedTasks");
    auto* spread_parts_counter = profile.get_counter("SkewRebalanceSpreadPartitionCount");
    auto* bytes_counter = profile.get_counter("SkewRebalanceDataProcessed");

    ASSERT_NE(pass_counter, nullptr);
    ASSERT_NE(spread_counter, nullptr);
    ASSERT_NE(max_tasks_counter, nullptr);
    ASSERT_NE(spread_parts_counter, nullptr);
    ASSERT_NE(bytes_counter, nullptr);

    EXPECT_EQ(pass_counter->value(), 1);
    EXPECT_EQ(spread_counter->value(), 1);
    EXPECT_EQ(max_tasks_counter->value(), 2);
    EXPECT_EQ(spread_parts_counter->value(), 1);
    EXPECT_EQ(bytes_counter->value(), 200 * kMB);
}

TEST(SkewedPartitionShufflerTest, MultiPartitionChunkSparseScratchReset) {
    // Mix a hot partition (p=0 -> task 0) and two cold partitions (p=1 -> task 1, p=2 -> task 2)
    // in every chunk to verify _touched_partitions sparse scratch reset across consecutive chunks.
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

    // Chunk 1 crosses 200 MB -> spreads only hot partition 0 (estimated ~190 MB >= 120 MB).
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

} // namespace starrocks::pipeline
