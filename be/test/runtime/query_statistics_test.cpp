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

#include "runtime/query_statistics.h"

#include <gtest/gtest.h>

#include <atomic>
#include <thread>

#include "gen_cpp/data.pb.h"

namespace starrocks {

class QueryStatisticsTest : public ::testing::Test {};

TEST_F(QueryStatisticsTest, pb) {
    QueryStatistics s;
    s.set_returned_rows(1);
    s.add_scan_stats(2, 3);
    s.add_cpu_costs(4);
    s.add_mem_costs(5);
    s.add_spill_bytes(6);
    s.add_read_stats(7, 8);
    s.add_transmitted_bytes(9);

    PQueryStatistics ps;
    s.to_pb(&ps);
    ASSERT_EQ(ps.returned_rows(), 1);
    ASSERT_EQ(ps.scan_rows(), 2);
    ASSERT_EQ(ps.scan_bytes(), 3);
    ASSERT_EQ(ps.cpu_cost_ns(), 4);
    ASSERT_EQ(ps.mem_cost_bytes(), 5);
    ASSERT_EQ(ps.spill_bytes(), 6);
    ASSERT_EQ(ps.read_local_cnt(), 7);
    ASSERT_EQ(ps.read_remote_cnt(), 8);
    ASSERT_EQ(ps.transmitted_bytes(), 9);

    s.merge_pb(ps);
    ASSERT_EQ(s.get_scan_rows(), 4);
    ASSERT_EQ(s.get_mem_bytes(), 5);
    ASSERT_EQ(s.get_transmitted_bytes(), 18);
    ASSERT_EQ(s.get_cpu_ns(), 8);
    ASSERT_EQ(s.get_read_local_cnt(), 14);
    ASSERT_EQ(s.get_read_remote_cnt(), 16);
}

TEST_F(QueryStatisticsTest, basic) {
    QueryStatistics s;
    s.set_returned_rows(1);
    s.add_scan_stats(2, 3);
    s.add_cpu_costs(4);
    s.add_mem_costs(5);
    s.add_spill_bytes(6);
    s.add_read_stats(7, 8);
    s.add_transmitted_bytes(9);

    QueryStatistics s2;
    s2.merge(0, s);
    ASSERT_EQ(s2.get_scan_rows(), 2);
    ASSERT_EQ(s2.get_mem_bytes(), 5);
    ASSERT_EQ(s2.get_transmitted_bytes(), 9);
    ASSERT_EQ(s2.get_cpu_ns(), 4);
    ASSERT_EQ(s2.get_read_local_cnt(), 7);
    ASSERT_EQ(s2.get_read_remote_cnt(), 8);

    s2.clear();
    ASSERT_EQ(s2.get_scan_rows(), 0);
    ASSERT_EQ(s2.get_mem_bytes(), 0);
    ASSERT_EQ(s2.get_transmitted_bytes(), 0);
    ASSERT_EQ(s2.get_cpu_ns(), 0);
    ASSERT_EQ(s2.get_read_local_cnt(), 0);
    ASSERT_EQ(s2.get_read_remote_cnt(), 0);
}

// add_exec_stats_item, to_pb and merge run on different threads for the same statistics (RB-1284). Without
// _lock around the node exec stats map, concurrent inserts and iteration corrupt it.
TEST_F(QueryStatisticsTest, ExecStatsConcurrentAddMergeAndReadDoNotLoseRows) {
    QueryStatistics source;
    QueryStatistics destination;
    constexpr int kNodes = 64;
    constexpr int kRounds = 200;
    std::atomic<bool> done{false};
    std::thread producer([&] {
        for (int round = 0; round < kRounds; ++round) {
            for (int node = 0; node < kNodes; ++node) {
                source.add_exec_stats_item(round * kNodes + node, 1, 2, 0, 0, 0);
                destination.add_exec_stats_item(node, 1, 0, 0, 0, 0);
            }
        }
        done = true;
    });
    std::thread reader([&] {
        while (!done) {
            PQueryStatistics pb;
            destination.to_pb(&pb);
            source.to_pb(&pb);
        }
    });
    while (!done) {
        destination.merge(0, source);
    }
    producer.join();
    reader.join();
    destination.merge(0, source);

    PQueryStatistics pb;
    destination.to_pb(&pb);
    int64_t push_rows = 0;
    int64_t pull_rows = 0;
    for (const auto& item : pb.node_exec_stats_items()) {
        push_rows += item.push_rows();
        pull_rows += item.pull_rows();
    }
    EXPECT_EQ(2 * kNodes * kRounds, push_rows);
    EXPECT_EQ(2 * kNodes * kRounds, pull_rows);
}

} // namespace starrocks
