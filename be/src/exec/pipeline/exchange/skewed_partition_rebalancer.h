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

#pragma once

#include <cstdint>
#include <functional>
#include <vector>

namespace starrocks::pipeline {

// Connector-agnostic dynamic partition rebalancer for partitioned writes.
//
// Maps a fixed logical partition space (kPartitionCount = 4096) onto
// task_count downstream targets (e.g., BE channels in ExchangeSinkOperator or
// local writers in KeyPartitionExchanger). Initially each logical partition is
// pinned to a single task (`partition_id % task_count`), keeping small
// partitions consolidated on one target. As data flows, rebalance passes check
// for load skew across tasks and progressively assign additional idle tasks to
// hot partitions whose accumulated byte volume exceeds
// `min_partition_rebalance_bytes * current_assigned_task_count`.
//
// This class is NOT thread-safe; callers that share an instance across drivers
// must serialize mutations externally (see SharedSkewedPartitionRebalancer).
class SkewedPartitionRebalancer {
public:
    static constexpr int32_t kPartitionCount = 4096;
    static_assert((kPartitionCount & (kPartitionCount - 1)) == 0, "kPartitionCount must be a power of two");

    static constexpr double kTaskSkewnessThreshold = 0.7;

    // Optional predicate invoked before scaling partitions off a busy task.
    // Callers with local backpressure visibility (e.g., KeyPartitionExchanger)
    // can gate rebalancing on real local queue pressure; callers without it
    // (e.g., cross-BE ExchangeSinkOperator) pass nullptr to always allow.
    using CanScaleTaskFn = std::function<bool(int32_t task_id)>;

    struct Metrics {
        int64_t rebalance_pass_count = 0;
        int64_t spread_events_count = 0;
        int64_t total_data_processed = 0;
        int32_t max_assigned_tasks = 0;
        int32_t spread_partition_count = 0;
    };

    SkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_rebalance_bytes,
                              int64_t min_global_rebalance_bytes);

    int32_t partition_count() const { return kPartitionCount; }
    int32_t task_count() const { return _task_count; }
    int64_t min_partition_rebalance_bytes() const { return _min_partition_rebalance_bytes; }
    int64_t min_global_rebalance_bytes() const { return _min_global_rebalance_bytes; }

    int32_t get_task_id(uint32_t partition_id, int64_t round_robin_index) const;

    void add_data_processed(int64_t data_bytes);
    void add_partition_bytes(uint32_t partition_id, int64_t data_bytes);

    // Executes a rebalance pass when accumulated bytes since the last pass
    // reach the global threshold. Returns true if at least one partition
    // received a new task assignment during this call.
    bool rebalance(const CanScaleTaskFn& can_scale_task_fn = nullptr);

    const std::vector<std::vector<int32_t>>& partition_assignments() const { return _partition_assignments; }

    int64_t rebalance_pass_count() const { return _rebalance_pass_count; }
    int64_t spread_events_count() const { return _spread_events_count; }
    int64_t total_data_processed() const { return _total_bytes_processed; }
    int32_t max_assigned_tasks() const;
    int32_t spread_partition_count() const;
    Metrics metrics() const;

private:
    bool _should_rebalance(int64_t total_bytes) const;
    bool _rebalance_partitions(int64_t total_bytes, const CanScaleTaskFn& can_scale_task_fn);

    const int32_t _task_count;
    const int64_t _min_partition_rebalance_bytes;
    const int64_t _min_global_rebalance_bytes;

    int64_t _total_bytes_processed = 0;
    int64_t _bytes_at_last_rebalance = 0;

    int64_t _rebalance_pass_count = 0;
    int64_t _spread_events_count = 0;

    std::vector<int64_t> _partition_bytes;
    std::vector<int64_t> _partition_bytes_at_last_rebalance;
    std::vector<int64_t> _partition_delta_bytes_per_task;
    std::vector<uint32_t> _dirty_partitions;
    std::vector<int64_t> _task_delta_bytes;

    // partition_id -> ordered list of task_ids assigned to this logical partition.
    std::vector<std::vector<int32_t>> _partition_assignments;
};

} // namespace starrocks::pipeline
