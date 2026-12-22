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
// partitions consolidated on one writer. As data flows, rebalance passes check
// for load skew across tasks and progressively assign additional idle tasks to
// hot partitions whose estimated volume exceeds
// `min_partition_data_processed * current_assigned_task_count`.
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
    // can gate rebalancing on real writer queue pressure; callers without it
    // (e.g., cross-BE ExchangeSinkOperator) pass nullptr to always allow.
    using CanScaleTaskFn = std::function<bool(int32_t task_id)>;

    struct Metrics {
        int64_t rebalance_pass_count = 0;
        int64_t spread_events_count = 0;
        int64_t total_data_processed = 0;
        int32_t max_assigned_tasks = 0;
        int32_t spread_partition_count = 0;
    };

    SkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_data_processed_rebalance_threshold,
                              int64_t min_data_processed_rebalance_threshold);

    int32_t partition_count() const { return kPartitionCount; }
    int32_t task_count() const { return _task_count; }

    int32_t get_task_id(uint32_t partition_id, int64_t index) const;

    void add_data_processed(int64_t data_size);
    void add_partition_row_count(uint32_t partition_id, int64_t row_count);

    // Executes a rebalance pass when accumulated bytes since the last pass
    // reach the global threshold. Returns true if at least one partition
    // received a new task assignment during this call.
    bool rebalance(const CanScaleTaskFn& can_scale_task_fn = nullptr);

    const std::vector<std::vector<int32_t>>& partition_assignments() const { return _partition_assignments; }

    int64_t rebalance_pass_count() const { return _rebalance_pass_count; }
    int64_t spread_events_count() const { return _spread_events_count; }
    int64_t total_data_processed() const { return _data_processed; }
    int32_t max_assigned_tasks() const;
    int32_t spread_partition_count() const;
    Metrics metrics() const;

private:
    bool _should_rebalance(int64_t data_processed) const;
    bool _rebalance_partitions(int64_t data_processed, const CanScaleTaskFn& can_scale_task_fn);
    void _calculate_partition_data_size(int64_t data_processed);

    const int32_t _task_count;
    const int64_t _min_partition_data_processed_rebalance_threshold;
    const int64_t _min_data_processed_rebalance_threshold;

    int64_t _data_processed = 0;
    int64_t _data_processed_at_last_rebalance = 0;

    int64_t _rebalance_pass_count = 0;
    int64_t _spread_events_count = 0;

    std::vector<int64_t> _partition_row_count;
    std::vector<int64_t> _partition_data_size;
    std::vector<int64_t> _partition_data_size_at_last_rebalance;
    std::vector<int64_t> _partition_data_size_since_last_rebalance_per_task;
    std::vector<int64_t> _estimated_task_data_size_since_last_rebalance;

    // partition_id -> ordered list of task_ids assigned to this partition.
    std::vector<std::vector<int32_t>> _partition_assignments;
};

} // namespace starrocks::pipeline
