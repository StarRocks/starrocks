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

SkewedPartitionRebalancer::SkewedPartitionRebalancer(int32_t task_count,
                                                     int64_t min_partition_data_processed_rebalance_threshold,
                                                     int64_t min_data_processed_rebalance_threshold)
        : _task_count(std::max<int32_t>(1, task_count)),
          _min_partition_data_processed_rebalance_threshold(
                  std::max<int64_t>(1, min_partition_data_processed_rebalance_threshold)),
          _min_data_processed_rebalance_threshold(
                  std::max<int64_t>(_min_partition_data_processed_rebalance_threshold,
                                    std::max<int64_t>(1, min_data_processed_rebalance_threshold))),
          _partition_row_count(kPartitionCount, 0),
          _partition_data_size(kPartitionCount, 0),
          _partition_data_size_at_last_rebalance(kPartitionCount, 0),
          _partition_data_size_since_last_rebalance_per_task(kPartitionCount, 0),
          _estimated_task_data_size_since_last_rebalance(_task_count, 0),
          _partition_assignments(kPartitionCount) {
    DCHECK_GT(task_count, 0);
    DCHECK_GT(min_partition_data_processed_rebalance_threshold, 0);
    DCHECK_GT(min_data_processed_rebalance_threshold, 0);

    for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
        _partition_assignments[partition].push_back(partition % _task_count);
    }
}

int32_t SkewedPartitionRebalancer::get_task_id(uint32_t partition_id, int64_t index) const {
    DCHECK_LT(partition_id, static_cast<uint32_t>(kPartitionCount));
    DCHECK_GE(index, 0);
    const auto& tasks = _partition_assignments[partition_id & static_cast<uint32_t>(kPartitionCount - 1)];
    DCHECK(!tasks.empty());
    const uint64_t safe_index = index >= 0 ? static_cast<uint64_t>(index) : 0;
    return tasks[safe_index % tasks.size()];
}

void SkewedPartitionRebalancer::add_data_processed(int64_t data_size) {
    if (data_size <= 0) {
        return;
    }
    if (data_size > std::numeric_limits<int64_t>::max() - _data_processed) {
        _data_processed = std::numeric_limits<int64_t>::max();
    } else {
        _data_processed += data_size;
    }
}

void SkewedPartitionRebalancer::add_partition_row_count(uint32_t partition_id, int64_t row_count) {
    DCHECK_LT(partition_id, static_cast<uint32_t>(kPartitionCount));
    if (partition_id >= static_cast<uint32_t>(kPartitionCount) || row_count <= 0) {
        return;
    }
    _partition_row_count[partition_id] += row_count;
}

bool SkewedPartitionRebalancer::rebalance(const CanScaleTaskFn& can_scale_task_fn) {
    const int64_t current_data_processed = _data_processed;
    if (!_should_rebalance(current_data_processed)) {
        return false;
    }
    return _rebalance_partitions(current_data_processed, can_scale_task_fn);
}

int32_t SkewedPartitionRebalancer::max_assigned_tasks() const {
    int32_t max_tasks = 0;
    for (const auto& assigned : _partition_assignments) {
        max_tasks = std::max(max_tasks, static_cast<int32_t>(assigned.size()));
    }
    return max_tasks;
}

int32_t SkewedPartitionRebalancer::spread_partition_count() const {
    int32_t count = 0;
    for (const auto& assigned : _partition_assignments) {
        if (assigned.size() > 1) {
            ++count;
        }
    }
    return count;
}

SkewedPartitionRebalancer::Metrics SkewedPartitionRebalancer::metrics() const {
    return Metrics{
            .rebalance_pass_count = _rebalance_pass_count,
            .spread_events_count = _spread_events_count,
            .total_data_processed = _data_processed,
            .max_assigned_tasks = max_assigned_tasks(),
            .spread_partition_count = spread_partition_count(),
    };
}

bool SkewedPartitionRebalancer::_should_rebalance(int64_t data_processed) const {
    return (data_processed - _data_processed_at_last_rebalance) >= _min_data_processed_rebalance_threshold;
}

void SkewedPartitionRebalancer::_calculate_partition_data_size(int64_t data_processed) {
    int64_t total_row_count = 0;
    for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
        total_row_count += _partition_row_count[partition];
    }
    if (total_row_count <= 0) {
        return;
    }
    for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
        if (_partition_row_count[partition] == 0) {
            continue;
        }
        // Use __int128 to prevent int64_t overflow on large writes (e.g. 1e8 rows * 1e11 bytes).
        const __int128 numerator = static_cast<__int128>(_partition_row_count[partition]) * data_processed;
        const int64_t estimated = static_cast<int64_t>(numerator / total_row_count);
        if (estimated > _partition_data_size[partition]) {
            _partition_data_size[partition] = estimated;
        }
    }
}

bool SkewedPartitionRebalancer::_rebalance_partitions(int64_t data_processed, const CanScaleTaskFn& can_scale_task_fn) {
    DCHECK(_should_rebalance(data_processed));
    ++_rebalance_pass_count;

    _calculate_partition_data_size(data_processed);
    _data_processed_at_last_rebalance = data_processed;

    if (_task_count <= 1) {
        for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
            _partition_data_size_at_last_rebalance[partition] = _partition_data_size[partition];
        }
        return false;
    }

    std::vector<std::vector<int32_t>> task_active_partitions(_task_count);
    std::fill(_estimated_task_data_size_since_last_rebalance.begin(),
              _estimated_task_data_size_since_last_rebalance.end(), 0);

    for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
        const int64_t data_size = _partition_data_size[partition];
        const int64_t delta = data_size - _partition_data_size_at_last_rebalance[partition];
        _partition_data_size_at_last_rebalance[partition] = data_size;

        const auto& assigned = _partition_assignments[partition];
        const int64_t delta_per_task = delta / static_cast<int64_t>(assigned.size());
        _partition_data_size_since_last_rebalance_per_task[partition] = delta_per_task;

        if (delta_per_task > 0) {
            for (int32_t task_id : assigned) {
                task_active_partitions[task_id].push_back(partition);
                _estimated_task_data_size_since_last_rebalance[task_id] += delta_per_task;
            }
        }
    }

    for (auto& partitions : task_active_partitions) {
        if (partitions.size() > 1) {
            std::sort(partitions.begin(), partitions.end(), [this](int32_t lhs, int32_t rhs) {
                const int64_t l_delta = _partition_data_size_since_last_rebalance_per_task[lhs];
                const int64_t r_delta = _partition_data_size_since_last_rebalance_per_task[rhs];
                if (l_delta != r_delta) {
                    return l_delta > r_delta;
                }
                return lhs < rhs;
            });
        }
    }

    std::vector<uint8_t> task_processed(_task_count, 0);
    std::vector<uint8_t> partition_scaled(kPartitionCount, 0);
    bool any_spread = false;

    while (true) {
        int32_t max_task = -1;
        int64_t max_task_bytes = 0;
        for (int32_t task_id = 0; task_id < _task_count; ++task_id) {
            if (task_processed[task_id]) {
                continue;
            }
            const int64_t bytes = _estimated_task_data_size_since_last_rebalance[task_id];
            if (bytes > max_task_bytes) {
                max_task_bytes = bytes;
                max_task = task_id;
            }
        }
        if (max_task < 0 || max_task_bytes <= 0) {
            break;
        }
        task_processed[max_task] = 1;

        if (task_active_partitions[max_task].empty()) {
            continue;
        }
        if (can_scale_task_fn && !can_scale_task_fn(max_task)) {
            continue;
        }

        for (int32_t partition : task_active_partitions[max_task]) {
            if (partition_scaled[partition]) {
                continue;
            }

            auto& assigned = _partition_assignments[partition];
            const int32_t old_task_count = static_cast<int32_t>(assigned.size());
            if (old_task_count >= _task_count) {
                continue;
            }

            const __int128 required_bytes =
                    static_cast<__int128>(_min_partition_data_processed_rebalance_threshold) * old_task_count;
            if (static_cast<__int128>(_partition_data_size[partition]) < required_bytes) {
                continue;
            }

            const int64_t current_max_bytes = _estimated_task_data_size_since_last_rebalance[max_task];
            if (current_max_bytes <= 0) {
                break;
            }

            // Pick the currently least-loaded eligible task whose skewness vs max_task exceeds threshold.
            // Start scanning from `(partition + 1) % _task_count` so ties (e.g., idle tasks with 0 bytes)
            // break deterministically per logical partition: independent senders still agree on the same
            // target for the same hot partition, while distinct hot partitions on different senders
            // spread evenly around the ring instead of piling onto task 0.
            int32_t best_min_task = -1;
            int64_t best_min_bytes = std::numeric_limits<int64_t>::max();
            const int32_t start = (partition + 1) % _task_count;
            for (int32_t offset = 0; offset < _task_count; ++offset) {
                const int32_t candidate = (start + offset) % _task_count;
                if (candidate == max_task) {
                    continue;
                }
                const int64_t candidate_bytes = _estimated_task_data_size_since_last_rebalance[candidate];
                if (candidate_bytes >= best_min_bytes) {
                    continue;
                }
                const double skewness = static_cast<double>(current_max_bytes - candidate_bytes) /
                                        static_cast<double>(current_max_bytes);
                if (skewness <= kTaskSkewnessThreshold || std::isnan(skewness)) {
                    continue;
                }
                if (std::find(assigned.begin(), assigned.end(), candidate) != assigned.end()) {
                    continue;
                }
                best_min_task = candidate;
                best_min_bytes = candidate_bytes;
            }

            if (best_min_task < 0) {
                // No remaining candidate task is skewed relative to max_task for this partition.
                continue;
            }

            assigned.push_back(best_min_task);
            const int32_t new_task_count = old_task_count + 1;
            const int64_t delta_per_task = _partition_data_size_since_last_rebalance_per_task[partition];
            const int64_t added_to_new =
                    static_cast<int64_t>((static_cast<__int128>(delta_per_task) * old_task_count) / new_task_count);
            const int64_t removed_from_existing = delta_per_task / new_task_count;

            for (int32_t task_id : assigned) {
                if (task_id == best_min_task) {
                    _estimated_task_data_size_since_last_rebalance[task_id] += added_to_new;
                } else {
                    _estimated_task_data_size_since_last_rebalance[task_id] -= removed_from_existing;
                }
            }

            partition_scaled[partition] = 1;
            ++_spread_events_count;
            any_spread = true;
        }
    }

    return any_spread;
}

} // namespace starrocks::pipeline
