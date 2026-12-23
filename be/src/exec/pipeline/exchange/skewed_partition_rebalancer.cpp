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

SkewedPartitionRebalancer::SkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_rebalance_bytes,
                                                     int64_t min_global_rebalance_bytes)
        : _task_count(std::max<int32_t>(1, task_count)),
          _min_partition_rebalance_bytes(std::max<int64_t>(1, min_partition_rebalance_bytes)),
          _min_global_rebalance_bytes(
                  std::max<int64_t>(_min_partition_rebalance_bytes, std::max<int64_t>(1, min_global_rebalance_bytes))),
          _partition_row_counts(kPartitionCount, 0),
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

void SkewedPartitionRebalancer::add_partition_row_count(uint32_t partition_id, int64_t row_count) {
    DCHECK_LT(partition_id, static_cast<uint32_t>(kPartitionCount));
    if (partition_id >= static_cast<uint32_t>(kPartitionCount) || row_count <= 0) {
        return;
    }
    _partition_row_counts[partition_id] += row_count;
}

bool SkewedPartitionRebalancer::rebalance(const CanScaleTaskFn& can_scale_task_fn) {
    const int64_t total_bytes = _total_bytes_processed;
    if (!_should_rebalance(total_bytes)) {
        return false;
    }
    return _rebalance_partitions(total_bytes, can_scale_task_fn);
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
            .total_data_processed = _total_bytes_processed,
            .max_assigned_tasks = max_assigned_tasks(),
            .spread_partition_count = spread_partition_count(),
    };
}

bool SkewedPartitionRebalancer::_should_rebalance(int64_t total_bytes) const {
    return (total_bytes - _bytes_at_last_rebalance) >= _min_global_rebalance_bytes;
}

void SkewedPartitionRebalancer::_estimate_partition_bytes(int64_t total_bytes) {
    int64_t total_rows = 0;
    for (int32_t partition_id = 0; partition_id < kPartitionCount; ++partition_id) {
        total_rows += _partition_row_counts[partition_id];
    }
    if (total_rows <= 0) {
        return;
    }
    for (int32_t partition_id = 0; partition_id < kPartitionCount; ++partition_id) {
        if (_partition_row_counts[partition_id] == 0) {
            continue;
        }
        // Use __int128 to prevent int64_t overflow on large writes (e.g. 1e8 rows * 1e11 bytes).
        const __int128 numerator = static_cast<__int128>(_partition_row_counts[partition_id]) * total_bytes;
        const int64_t estimated_bytes = static_cast<int64_t>(numerator / total_rows);
        if (estimated_bytes > _partition_bytes[partition_id]) {
            _partition_bytes[partition_id] = estimated_bytes;
        }
    }
}

bool SkewedPartitionRebalancer::_rebalance_partitions(int64_t total_bytes, const CanScaleTaskFn& can_scale_task_fn) {
    DCHECK(_should_rebalance(total_bytes));
    ++_rebalance_pass_count;

    _estimate_partition_bytes(total_bytes);
    _bytes_at_last_rebalance = total_bytes;

    if (_task_count <= 1) {
        for (int32_t partition_id = 0; partition_id < kPartitionCount; ++partition_id) {
            _partition_bytes_at_last_rebalance[partition_id] = _partition_bytes[partition_id];
        }
        return false;
    }

    std::vector<std::vector<int32_t>> task_active_partitions(_task_count);
    std::fill(_task_delta_bytes.begin(), _task_delta_bytes.end(), 0);

    for (int32_t partition_id = 0; partition_id < kPartitionCount; ++partition_id) {
        const int64_t current_bytes = _partition_bytes[partition_id];
        const int64_t delta_bytes = current_bytes - _partition_bytes_at_last_rebalance[partition_id];
        _partition_bytes_at_last_rebalance[partition_id] = current_bytes;

        const auto& assigned_tasks = _partition_assignments[partition_id];
        const int64_t delta_bytes_per_task = delta_bytes / static_cast<int64_t>(assigned_tasks.size());
        _partition_delta_bytes_per_task[partition_id] = delta_bytes_per_task;

        if (delta_bytes_per_task > 0) {
            for (int32_t task_id : assigned_tasks) {
                task_active_partitions[task_id].push_back(partition_id);
                _task_delta_bytes[task_id] += delta_bytes_per_task;
            }
        }
    }

    for (auto& active_partitions : task_active_partitions) {
        if (active_partitions.size() > 1) {
            std::sort(active_partitions.begin(), active_partitions.end(), [this](int32_t lhs, int32_t rhs) {
                const int64_t lhs_delta = _partition_delta_bytes_per_task[lhs];
                const int64_t rhs_delta = _partition_delta_bytes_per_task[rhs];
                if (lhs_delta != rhs_delta) {
                    return lhs_delta > rhs_delta;
                }
                return lhs < rhs;
            });
        }
    }

    std::vector<uint8_t> task_visited(_task_count, 0);
    std::vector<uint8_t> partition_spread(kPartitionCount, 0);
    bool any_spread = false;

    while (true) {
        int32_t busiest_task = -1;
        int64_t busiest_task_bytes = 0;
        for (int32_t task_id = 0; task_id < _task_count; ++task_id) {
            if (task_visited[task_id]) {
                continue;
            }
            const int64_t bytes = _task_delta_bytes[task_id];
            if (bytes > busiest_task_bytes) {
                busiest_task_bytes = bytes;
                busiest_task = task_id;
            }
        }
        if (busiest_task < 0 || busiest_task_bytes <= 0) {
            break;
        }
        task_visited[busiest_task] = 1;

        if (task_active_partitions[busiest_task].empty()) {
            continue;
        }
        if (can_scale_task_fn && !can_scale_task_fn(busiest_task)) {
            continue;
        }

        for (int32_t partition_id : task_active_partitions[busiest_task]) {
            if (partition_spread[partition_id]) {
                continue;
            }

            auto& assigned_tasks = _partition_assignments[partition_id];
            const int32_t old_task_count = static_cast<int32_t>(assigned_tasks.size());
            if (old_task_count >= _task_count) {
                continue;
            }

            const __int128 required_bytes = static_cast<__int128>(_min_partition_rebalance_bytes) * old_task_count;
            if (static_cast<__int128>(_partition_bytes[partition_id]) < required_bytes) {
                continue;
            }

            const int64_t current_busiest_bytes = _task_delta_bytes[busiest_task];
            if (current_busiest_bytes <= 0) {
                break;
            }

            // Pick the currently least-loaded eligible task whose skewness vs busiest_task exceeds threshold.
            // Start scanning from `(partition_id + 1) % _task_count` so ties (e.g., idle tasks with 0 bytes)
            // break deterministically per logical partition: independent senders still agree on the same
            // target for the same hot partition, while distinct hot partitions on different senders
            // spread evenly around the ring instead of piling onto task 0.
            int32_t idlest_task = -1;
            int64_t idlest_task_bytes = std::numeric_limits<int64_t>::max();
            const int32_t ring_start = (partition_id + 1) % _task_count;
            for (int32_t offset = 0; offset < _task_count; ++offset) {
                const int32_t candidate_task = (ring_start + offset) % _task_count;
                if (candidate_task == busiest_task) {
                    continue;
                }
                const int64_t candidate_bytes = _task_delta_bytes[candidate_task];
                if (candidate_bytes >= idlest_task_bytes) {
                    continue;
                }
                const double skewness = static_cast<double>(current_busiest_bytes - candidate_bytes) /
                                        static_cast<double>(current_busiest_bytes);
                if (skewness <= kTaskSkewnessThreshold || std::isnan(skewness)) {
                    continue;
                }
                if (std::find(assigned_tasks.begin(), assigned_tasks.end(), candidate_task) != assigned_tasks.end()) {
                    continue;
                }
                idlest_task = candidate_task;
                idlest_task_bytes = candidate_bytes;
            }

            if (idlest_task < 0) {
                // No remaining candidate task is skewed relative to busiest_task for this partition.
                continue;
            }

            assigned_tasks.push_back(idlest_task);
            const int32_t new_task_count = old_task_count + 1;
            const int64_t delta_bytes_per_task = _partition_delta_bytes_per_task[partition_id];
            const int64_t added_bytes_to_new_task = static_cast<int64_t>(
                    (static_cast<__int128>(delta_bytes_per_task) * old_task_count) / new_task_count);
            const int64_t removed_bytes_from_existing_tasks = delta_bytes_per_task / new_task_count;

            for (int32_t task_id : assigned_tasks) {
                if (task_id == idlest_task) {
                    _task_delta_bytes[task_id] += added_bytes_to_new_task;
                } else {
                    _task_delta_bytes[task_id] -= removed_bytes_from_existing_tasks;
                }
            }

            partition_spread[partition_id] = 1;
            ++_spread_events_count;
            any_spread = true;
        }
    }

    return any_spread;
}

} // namespace starrocks::pipeline
