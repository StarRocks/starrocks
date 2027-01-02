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
#include <utility>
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
// `min_partition_rebalance_bytes * current_assigned_task_count` and whose
// per-task delta since the last committed pass exceeds the candidate target's
// current-round load.
//
// This class is NOT thread-safe; callers that share an instance across drivers
// must serialize mutations externally (see SharedSkewedPartitionRebalancer).
class SkewedPartitionRebalancer {
public:
    static constexpr int32_t kPartitionCount = 4096;
    static_assert((kPartitionCount & (kPartitionCount - 1)) == 0, "kPartitionCount must be a power of two");

    static constexpr double kDefaultTaskSkewnessThreshold = 0.7;

    // Optional predicate invoked on a skewed busiest task to check whether we should
    // scale/offload hot partitions off it (e.g., its SinkBuffer send queue is congested);
    // nullptr always allows scaling off any skewed busy task.
    using ShouldScaleFromTaskFn = std::function<bool(int32_t task_id)>;

    // Optional predicate invoked on a candidate receiver task to check whether it can
    // accept an additional partition assignment (e.g., its send queue is not congested).
    using CanAssignToTaskFn = std::function<bool(int32_t task_id)>;

    struct Metrics {
        int64_t rebalance_pass_count = 0;
        int64_t spread_events_count = 0;
        int64_t backpressure_skipped_count = 0;
        int64_t backpressure_early_trigger_count = 0;
        int64_t total_data_processed = 0;
        int32_t max_assigned_tasks = 0;
        int32_t spread_partition_count = 0;
    };

    SkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_rebalance_bytes,
                              int64_t min_global_rebalance_bytes,
                              double task_skewness_threshold = kDefaultTaskSkewnessThreshold);

    int32_t partition_count() const { return kPartitionCount; }
    int32_t task_count() const { return _task_count; }
    int64_t min_partition_rebalance_bytes() const { return _min_partition_rebalance_bytes; }
    int64_t min_global_rebalance_bytes() const { return _min_global_rebalance_bytes; }
    double task_skewness_threshold() const { return _task_skewness_threshold; }

    int32_t get_task_id(uint32_t partition_id, int64_t round_robin_index) const;

    void add_data_processed(int64_t data_bytes);
    void add_partition_bytes(uint32_t partition_id, int64_t data_bytes);

    bool has_reached_global_threshold() const { return _should_rebalance(_total_bytes_processed); }
    bool has_dirty_partitions() const { return !_dirty_partitions.empty(); }

    // Executes a rebalance pass when accumulated bytes since the last committed
    // pass reach `_min_global_rebalance_bytes` (size trigger), or when
    // `trigger_by_timer` is true (periodic backpressure check) and there are
    // dirty partitions.
    //
    // Size-triggered passes always close and reset the current round delta window
    // (cumulative `_partition_bytes` stays intact). Timer-triggered passes below
    // `_min_global_rebalance_bytes` preserve unconsumed deltas when nothing spreads
    // so the next timer check or size pass still sees them.
    //
    // Returns true if at least one partition received a new task assignment.
    bool rebalance(const ShouldScaleFromTaskFn& should_scale_from_task_fn = nullptr,
                   const CanAssignToTaskFn& can_assign_to_task_fn = nullptr, bool trigger_by_timer = false);

    const std::vector<std::vector<int32_t>>& partition_assignments() const { return _partition_assignments; }

    int64_t rebalance_pass_count() const { return _rebalance_pass_count; }
    int64_t spread_events_count() const { return _spread_events_count; }
    int64_t backpressure_skipped_count() const { return _backpressure_skipped_count; }
    int64_t backpressure_early_trigger_count() const { return _backpressure_early_trigger_count; }
    int64_t total_data_processed() const { return _total_bytes_processed; }
    int32_t max_assigned_tasks() const;
    int32_t spread_partition_count() const;
    Metrics metrics() const;

private:
    bool _should_rebalance(int64_t total_bytes) const;
    bool _is_skewed(int64_t high_bytes, int64_t low_bytes) const;
    int64_t _min_task_delta_bytes() const;
    void _close_round_window(int64_t total_bytes);
    void _compute_round_deltas();
    std::pair<int32_t, int64_t> _find_next_busiest_task(const std::vector<uint8_t>& task_excluded_as_busiest) const;
    bool _can_expand_partition(int32_t partition_id, const std::vector<uint8_t>& partition_expanded_in_pass) const;
    int32_t _find_receiver_task(int32_t partition_id, int32_t busiest_task,
                                const std::vector<uint8_t>& task_can_receive, std::vector<uint32_t>& task_assigned_mark,
                                uint32_t* assigned_mark_epoch, bool* blocked_by_backpressure) const;
    void _assign_partition_to_task(int32_t partition_id, int32_t receiver_task);
    bool _rebalance_partitions(int64_t total_bytes, const ShouldScaleFromTaskFn& should_scale_from_task_fn,
                               const CanAssignToTaskFn& can_assign_to_task_fn, bool is_timer_trigger);

    const int32_t _task_count;
    const int64_t _min_partition_rebalance_bytes;
    const int64_t _min_global_rebalance_bytes;
    const double _task_skewness_threshold;

    int64_t _total_bytes_processed = 0;
    int64_t _bytes_at_last_rebalance = 0;

    int64_t _rebalance_pass_count = 0;
    int64_t _spread_events_count = 0;
    int64_t _backpressure_skipped_count = 0;
    int64_t _backpressure_early_trigger_count = 0;

    std::vector<int64_t> _partition_bytes;
    std::vector<int64_t> _partition_bytes_at_last_rebalance;
    std::vector<int64_t> _partition_delta_bytes_per_task;
    std::vector<uint32_t> _dirty_partitions;
    std::vector<int64_t> _task_delta_bytes;

    // partition_id -> ordered list of task_ids assigned to this logical partition.
    std::vector<std::vector<int32_t>> _partition_assignments;
};

} // namespace starrocks::pipeline
