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

#include <glog/logging.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <vector>

namespace starrocks::pipeline {

namespace {

double sanitize_skewness_threshold(double threshold) {
    if (!std::isfinite(threshold) || threshold <= 0.0 || threshold >= 1.0) {
        LOG(WARNING) << "Invalid skewed partition rebalance skewness threshold " << threshold
                     << ", falling back to default " << SkewedPartitionRebalancer::kDefaultTaskSkewnessThreshold;
        return SkewedPartitionRebalancer::kDefaultTaskSkewnessThreshold;
    }
    return threshold;
}

} // namespace

SkewedPartitionRebalancer::SkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_rebalance_bytes,
                                                     int64_t min_global_rebalance_bytes, double task_skewness_threshold)
        : _task_count(std::max<int32_t>(1, task_count)),
          _min_partition_rebalance_bytes(std::max<int64_t>(1, min_partition_rebalance_bytes)),
          _min_global_rebalance_bytes(
                  std::max<int64_t>(_min_partition_rebalance_bytes, std::max<int64_t>(1, min_global_rebalance_bytes))),
          _task_skewness_threshold(sanitize_skewness_threshold(task_skewness_threshold)),
          _partition_bytes(kPartitionCount, 0),
          _partition_bytes_at_last_rebalance(kPartitionCount, 0),
          _partition_delta_bytes_per_task(kPartitionCount, 0),
          _task_delta_bytes(_task_count, 0),
          _partition_assignments(kPartitionCount) {
    DCHECK_GT(task_count, 0);
    DCHECK_GT(min_partition_rebalance_bytes, 0);
    DCHECK_GT(min_global_rebalance_bytes, 0);

    for (int32_t partition_id = 0; partition_id < kPartitionCount; ++partition_id) {
        _partition_assignments[partition_id].push_back(partition_id % _task_count);
    }
}

int32_t SkewedPartitionRebalancer::get_task_id(uint32_t partition_id, int64_t round_robin_index) const {
    DCHECK_LT(partition_id, static_cast<uint32_t>(kPartitionCount));
    DCHECK_GE(round_robin_index, 0);
    const auto& assigned_tasks = _partition_assignments[partition_id & static_cast<uint32_t>(kPartitionCount - 1)];
    DCHECK(!assigned_tasks.empty());
    const uint64_t safe_index = round_robin_index >= 0 ? static_cast<uint64_t>(round_robin_index) : 0;
    return assigned_tasks[safe_index % assigned_tasks.size()];
}

void SkewedPartitionRebalancer::add_data_processed(int64_t data_bytes) {
    if (data_bytes <= 0) {
        return;
    }
    if (data_bytes > std::numeric_limits<int64_t>::max() - _total_bytes_processed) {
        _total_bytes_processed = std::numeric_limits<int64_t>::max();
    } else {
        _total_bytes_processed += data_bytes;
    }
}

void SkewedPartitionRebalancer::add_partition_bytes(uint32_t partition_id, int64_t data_bytes) {
    DCHECK_LT(partition_id, static_cast<uint32_t>(kPartitionCount));
    if (partition_id >= static_cast<uint32_t>(kPartitionCount) || data_bytes <= 0) {
        return;
    }
    int64_t& entry = _partition_bytes[partition_id];
    if (entry == std::numeric_limits<int64_t>::max()) {
        return;
    }
    if (entry == _partition_bytes_at_last_rebalance[partition_id]) {
        _dirty_partitions.push_back(partition_id);
    }
    if (data_bytes > std::numeric_limits<int64_t>::max() - entry) {
        entry = std::numeric_limits<int64_t>::max();
    } else {
        entry += data_bytes;
    }
}

bool SkewedPartitionRebalancer::rebalance(const ShouldScaleFromTaskFn& should_scale_from_task_fn,
                                          const CanAssignToTaskFn& can_assign_to_task_fn, bool trigger_by_timer) {
    const int64_t total_bytes = _total_bytes_processed;
    const bool trigger_by_size = _should_rebalance(total_bytes);
    if (!trigger_by_size && !(trigger_by_timer && !_dirty_partitions.empty())) {
        return false;
    }
    const bool is_timer_trigger = !trigger_by_size;
    if (is_timer_trigger) {
        ++_backpressure_early_trigger_count;
    }
    return _rebalance_partitions(total_bytes, should_scale_from_task_fn, can_assign_to_task_fn, is_timer_trigger);
}

int32_t SkewedPartitionRebalancer::max_assigned_tasks() const {
    int32_t max_tasks = 0;
    for (const auto& assigned_tasks : _partition_assignments) {
        max_tasks = std::max(max_tasks, static_cast<int32_t>(assigned_tasks.size()));
    }
    return max_tasks;
}

int32_t SkewedPartitionRebalancer::spread_partition_count() const {
    int32_t count = 0;
    for (const auto& assigned_tasks : _partition_assignments) {
        if (assigned_tasks.size() > 1) {
            ++count;
        }
    }
    return count;
}

SkewedPartitionRebalancer::Metrics SkewedPartitionRebalancer::metrics() const {
    return Metrics{
            .rebalance_pass_count = _rebalance_pass_count,
            .spread_events_count = _spread_events_count,
            .backpressure_skipped_count = _backpressure_skipped_count,
            .backpressure_early_trigger_count = _backpressure_early_trigger_count,
            .total_data_processed = _total_bytes_processed,
            .max_assigned_tasks = max_assigned_tasks(),
            .spread_partition_count = spread_partition_count(),
    };
}

bool SkewedPartitionRebalancer::_should_rebalance(int64_t total_bytes) const {
    return (total_bytes - _bytes_at_last_rebalance) >= _min_global_rebalance_bytes;
}

bool SkewedPartitionRebalancer::_is_skewed(int64_t high_bytes, int64_t low_bytes) const {
    if (high_bytes <= 0 || high_bytes <= low_bytes) {
        return false;
    }
    const double skewness = static_cast<double>(high_bytes - low_bytes) / static_cast<double>(high_bytes);
    return skewness > _task_skewness_threshold;
}

int64_t SkewedPartitionRebalancer::_min_task_delta_bytes() const {
    int64_t min_bytes = std::numeric_limits<int64_t>::max();
    for (int64_t bytes : _task_delta_bytes) {
        min_bytes = std::min(min_bytes, bytes);
    }
    return min_bytes;
}

void SkewedPartitionRebalancer::_close_round_window(int64_t total_bytes) {
    _bytes_at_last_rebalance = total_bytes;
    for (uint32_t partition_id : _dirty_partitions) {
        _partition_bytes_at_last_rebalance[partition_id] = _partition_bytes[partition_id];
    }
    _dirty_partitions.clear();
}

void SkewedPartitionRebalancer::_compute_round_deltas() {
    std::fill(_task_delta_bytes.begin(), _task_delta_bytes.end(), 0);
    for (uint32_t partition_id : _dirty_partitions) {
        const int64_t delta_bytes = _partition_bytes[partition_id] - _partition_bytes_at_last_rebalance[partition_id];
        const auto& assigned_tasks = _partition_assignments[partition_id];
        const int64_t delta_bytes_per_task = delta_bytes / static_cast<int64_t>(assigned_tasks.size());
        _partition_delta_bytes_per_task[partition_id] = delta_bytes_per_task;

        if (delta_bytes_per_task > 0) {
            for (int32_t task_id : assigned_tasks) {
                _task_delta_bytes[task_id] += delta_bytes_per_task;
            }
        }
    }
}

std::pair<int32_t, int64_t> SkewedPartitionRebalancer::_find_next_busiest_task(
        const std::vector<uint8_t>& task_excluded_as_busiest) const {
    int32_t busiest_task = -1;
    int64_t busiest_task_bytes = 0;
    int64_t min_task_bytes = std::numeric_limits<int64_t>::max();
    for (int32_t task_id = 0; task_id < _task_count; ++task_id) {
        const int64_t bytes = _task_delta_bytes[task_id];
        min_task_bytes = std::min(min_task_bytes, bytes);
        if (task_excluded_as_busiest[task_id]) {
            continue;
        }
        if (bytes > busiest_task_bytes) {
            busiest_task_bytes = bytes;
            busiest_task = task_id;
        }
    }
    return {busiest_task, min_task_bytes};
}

bool SkewedPartitionRebalancer::_can_expand_partition(int32_t partition_id,
                                                      const std::vector<uint8_t>& partition_expanded_in_pass) const {
    if (partition_expanded_in_pass[partition_id]) {
        return false;
    }
    const int32_t old_task_count = static_cast<int32_t>(_partition_assignments[partition_id].size());
    if (old_task_count >= _task_count) {
        return false;
    }
    const __int128 required_bytes = static_cast<__int128>(_min_partition_rebalance_bytes) * old_task_count;
    return static_cast<__int128>(_partition_bytes[partition_id]) >= required_bytes;
}

int32_t SkewedPartitionRebalancer::_find_receiver_task(int32_t partition_id, int32_t busiest_task,
                                                       const std::vector<uint8_t>& task_can_receive,
                                                       std::vector<uint32_t>& task_assigned_mark,
                                                       uint32_t* assigned_mark_epoch,
                                                       bool* blocked_by_backpressure) const {
    const auto& assigned_tasks = _partition_assignments[partition_id];
    const uint32_t epoch = ++(*assigned_mark_epoch);
    for (int32_t assigned_task : assigned_tasks) {
        task_assigned_mark[assigned_task] = epoch;
    }

    const int64_t current_busiest_bytes = _task_delta_bytes[busiest_task];
    const int64_t delta_bytes_per_task = _partition_delta_bytes_per_task[partition_id];

    // Pick the least-loaded eligible receiver whose skewness vs busiest_task exceeds threshold
    // AND whose current-round load is strictly smaller than this partition's per-task delta
    // (prevents normal low-delta or cooled-down partitions over `_min_partition_rebalance_bytes`
    // from being split). Start scanning from `(partition_id + 1) % _task_count` to spread ties
    // deterministically across tasks.
    int32_t idlest_task = -1;
    int64_t idlest_task_bytes = std::numeric_limits<int64_t>::max();
    bool had_skewed_target_rejected = false;
    const int32_t ring_start = (partition_id + 1) % _task_count;
    for (int32_t offset = 0; offset < _task_count; ++offset) {
        const int32_t candidate_task = (ring_start + offset) % _task_count;
        if (candidate_task == busiest_task) {
            continue;
        }
        const int64_t candidate_bytes = _task_delta_bytes[candidate_task];
        if (candidate_bytes >= idlest_task_bytes || delta_bytes_per_task <= candidate_bytes) {
            continue;
        }
        if (!_is_skewed(current_busiest_bytes, candidate_bytes)) {
            continue;
        }
        if (task_assigned_mark[candidate_task] == epoch) {
            continue;
        }
        if (!task_can_receive[candidate_task]) {
            had_skewed_target_rejected = true;
            continue;
        }
        idlest_task = candidate_task;
        idlest_task_bytes = candidate_bytes;
    }

    if (idlest_task < 0 && had_skewed_target_rejected) {
        *blocked_by_backpressure = true;
    }
    return idlest_task;
}

void SkewedPartitionRebalancer::_assign_partition_to_task(int32_t partition_id, int32_t receiver_task) {
    auto& assigned_tasks = _partition_assignments[partition_id];
    const int32_t old_task_count = static_cast<int32_t>(assigned_tasks.size());
    const int32_t new_task_count = old_task_count + 1;
    const int64_t delta_bytes_per_task = _partition_delta_bytes_per_task[partition_id];

    assigned_tasks.push_back(receiver_task);
    const int64_t added_bytes_to_new_task =
            static_cast<int64_t>((static_cast<__int128>(delta_bytes_per_task) * old_task_count) / new_task_count);
    const int64_t removed_bytes_from_existing_tasks = delta_bytes_per_task / new_task_count;

    for (int32_t task_id : assigned_tasks) {
        if (task_id == receiver_task) {
            _task_delta_bytes[task_id] += added_bytes_to_new_task;
        } else {
            _task_delta_bytes[task_id] -= removed_bytes_from_existing_tasks;
        }
    }
}

bool SkewedPartitionRebalancer::_rebalance_partitions(int64_t total_bytes,
                                                      const ShouldScaleFromTaskFn& should_scale_from_task_fn,
                                                      const CanAssignToTaskFn& can_assign_to_task_fn,
                                                      bool is_timer_trigger) {
    ++_rebalance_pass_count;

    if (_task_count <= 1) {
        _close_round_window(total_bytes);
        return false;
    }

    auto finish_without_spread = [&]() {
        if (!is_timer_trigger) {
            _close_round_window(total_bytes);
        }
        return false;
    };

    // 1) Compute per-partition and per-task delta bytes for this round.
    _compute_round_deltas();

    // 2) Fast exit if there is no load skew across tasks.
    int64_t max_task_bytes = 0;
    int64_t min_task_bytes = std::numeric_limits<int64_t>::max();
    for (int64_t bytes : _task_delta_bytes) {
        max_task_bytes = std::max(max_task_bytes, bytes);
        min_task_bytes = std::min(min_task_bytes, bytes);
    }
    if (!_is_skewed(max_task_bytes, min_task_bytes)) {
        return finish_without_spread();
    }

    // 3) Fast exit if no skewed task is under backpressure or no receiver task is available.
    if (should_scale_from_task_fn) {
        bool any_skewed_task_pressured = false;
        for (int32_t task_id = 0; task_id < _task_count; ++task_id) {
            if (_is_skewed(_task_delta_bytes[task_id], min_task_bytes) && should_scale_from_task_fn(task_id)) {
                any_skewed_task_pressured = true;
                break;
            }
        }
        if (!any_skewed_task_pressured) {
            ++_backpressure_skipped_count;
            return finish_without_spread();
        }
    }
    std::vector<uint8_t> task_can_receive(_task_count, 1);
    if (can_assign_to_task_fn) {
        bool any_receiver_available = false;
        for (int32_t task_id = 0; task_id < _task_count; ++task_id) {
            const bool can_receive = can_assign_to_task_fn(task_id);
            task_can_receive[task_id] = can_receive ? 1 : 0;
            if (can_receive) {
                any_receiver_available = true;
            }
        }
        if (!any_receiver_available) {
            ++_backpressure_skipped_count;
            return finish_without_spread();
        }
    }

    // 4) Group active partitions per task and expand hot partitions from busiest pressured tasks.
    std::vector<std::vector<int32_t>> task_active_partitions(_task_count);
    for (uint32_t partition_id : _dirty_partitions) {
        if (_partition_delta_bytes_per_task[partition_id] > 0) {
            for (int32_t task_id : _partition_assignments[partition_id]) {
                task_active_partitions[task_id].push_back(static_cast<int32_t>(partition_id));
            }
        }
    }

    std::vector<uint8_t> task_excluded_as_busiest(_task_count, 0);
    std::vector<uint8_t> partition_expanded_in_pass(kPartitionCount, 0);
    std::vector<uint32_t> task_assigned_mark(_task_count, 0);
    uint32_t assigned_mark_epoch = 0;
    bool any_spread = false;
    bool blocked_by_backpressure = false;

    while (true) {
        auto [busiest_task, current_min_task_bytes] = _find_next_busiest_task(task_excluded_as_busiest);
        if (busiest_task < 0 || !_is_skewed(_task_delta_bytes[busiest_task], current_min_task_bytes)) {
            break;
        }
        task_excluded_as_busiest[busiest_task] = 1;

        auto& active_partitions = task_active_partitions[busiest_task];
        if (active_partitions.empty()) {
            continue;
        }
        if (should_scale_from_task_fn && !should_scale_from_task_fn(busiest_task)) {
            blocked_by_backpressure = true;
            continue;
        }

        if (active_partitions.size() > 1) {
            std::sort(active_partitions.begin(), active_partitions.end(), [this](int32_t lhs, int32_t rhs) {
                const int64_t lhs_delta = _partition_delta_bytes_per_task[lhs];
                const int64_t rhs_delta = _partition_delta_bytes_per_task[rhs];
                return lhs_delta != rhs_delta ? (lhs_delta > rhs_delta) : (lhs < rhs);
            });
        }

        for (int32_t partition_id : active_partitions) {
            if (!_is_skewed(_task_delta_bytes[busiest_task], current_min_task_bytes) ||
                _partition_delta_bytes_per_task[partition_id] <= current_min_task_bytes) {
                break;
            }
            if (!_can_expand_partition(partition_id, partition_expanded_in_pass)) {
                continue;
            }

            const int32_t receiver_task =
                    _find_receiver_task(partition_id, busiest_task, task_can_receive, task_assigned_mark,
                                        &assigned_mark_epoch, &blocked_by_backpressure);
            if (receiver_task < 0) {
                continue;
            }

            _assign_partition_to_task(partition_id, receiver_task);
            current_min_task_bytes = _min_task_delta_bytes();
            task_excluded_as_busiest[receiver_task] = 1;
            partition_expanded_in_pass[partition_id] = 1;
            ++_spread_events_count;
            any_spread = true;
        }
    }

    if (!any_spread && blocked_by_backpressure) {
        ++_backpressure_skipped_count;
    }

    // Size-triggered passes always close and reset the current round window;
    // timer-triggered passes preserve unconsumed deltas when nothing spread.
    if (any_spread || !is_timer_trigger) {
        _close_round_window(total_bytes);
    }

    return any_spread;
}

} // namespace starrocks::pipeline
