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

#include <glog/logging.h>

#include <algorithm>
#include <limits>
#include <utility>

#include "common/config_connector_sink_fwd.h"
#include "common/runtime_profile.h"

namespace starrocks::pipeline {

namespace {

inline void saturating_add(int64_t& dst, int64_t delta) {
    if (delta > std::numeric_limits<int64_t>::max() - dst) {
        dst = std::numeric_limits<int64_t>::max();
    } else {
        dst += delta;
    }
}

} // namespace

SharedSkewedPartitionRebalancer::SharedSkewedPartitionRebalancer(int32_t task_count,
                                                                 int64_t min_partition_rebalance_bytes,
                                                                 int64_t min_global_rebalance_bytes,
                                                                 CanScaleTaskFn can_scale_task_fn)
        : _task_count(std::max<int32_t>(1, task_count)),
          _can_scale_task_fn(std::move(can_scale_task_fn)),
          _rebalancer(_task_count, min_partition_rebalance_bytes, min_global_rebalance_bytes),
          _snapshot(_build_snapshot_locked()) {}

std::shared_ptr<SharedSkewedPartitionRebalancer> SharedSkewedPartitionRebalancer::create_from_config(
        int32_t task_count, CanScaleTaskFn can_scale_task_fn) {
    return std::make_shared<SharedSkewedPartitionRebalancer>(
            task_count, std::max<int64_t>(1, config::connector_sink_skew_rebalance_min_partition_data_processed),
            std::max<int64_t>(1, config::connector_sink_skew_rebalance_min_data_processed),
            std::move(can_scale_task_fn));
}

std::shared_ptr<const SharedSkewedPartitionRebalancer::AssignmentSnapshot>
SharedSkewedPartitionRebalancer::_build_snapshot_locked() const {
    auto snap = std::make_shared<AssignmentSnapshot>();
    const auto& assignments = _rebalancer.partition_assignments();

    size_t total_tasks = 0;
    for (int32_t partition_id = 0; partition_id < SkewedPartitionRebalancer::kPartitionCount; ++partition_id) {
        total_tasks += assignments[partition_id].size();
    }
    snap->tasks.reserve(total_tasks);

    uint32_t offset = 0;
    for (int32_t partition_id = 0; partition_id < SkewedPartitionRebalancer::kPartitionCount; ++partition_id) {
        snap->offsets[partition_id] = offset;
        const auto& assigned = assignments[partition_id];
        snap->tasks.insert(snap->tasks.end(), assigned.begin(), assigned.end());
        offset += static_cast<uint32_t>(assigned.size());
    }
    snap->offsets[SkewedPartitionRebalancer::kPartitionCount] = offset;
    return snap;
}

std::pair<uint64_t, std::shared_ptr<const SharedSkewedPartitionRebalancer::AssignmentSnapshot>>
SharedSkewedPartitionRebalancer::snapshot() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return {_version.load(std::memory_order_relaxed), _snapshot};
}

void SharedSkewedPartitionRebalancer::record_batch(const std::vector<std::pair<uint32_t, int64_t>>& partition_bytes,
                                                   int64_t batch_bytes, const CanScaleTaskFn& can_scale_task_fn) {
    if (partition_bytes.empty() && batch_bytes <= 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(_mutex);
    for (const auto& [partition_id, bytes] : partition_bytes) {
        _rebalancer.add_partition_bytes(partition_id, bytes);
    }
    _rebalancer.add_data_processed(batch_bytes);
    const auto& effective_can_scale = can_scale_task_fn ? can_scale_task_fn : _can_scale_task_fn;
    if (_rebalancer.rebalance(effective_can_scale)) {
        _snapshot = _build_snapshot_locked();
        _version.fetch_add(1, std::memory_order_release);
    }
}

SkewedPartitionRebalancer::Metrics SharedSkewedPartitionRebalancer::metrics() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return _rebalancer.metrics();
}

std::vector<std::vector<int32_t>> SharedSkewedPartitionRebalancer::partition_assignments() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return _rebalancer.partition_assignments();
}

void SharedSkewedPartitionRebalancer::update_profile(RuntimeProfile* profile) const {
    if (profile == nullptr) {
        return;
    }
    // Hold `_mutex` across reading metrics and updating counters so concurrent live
    // updates and final close updates cannot overwrite newer values with stale ones.
    std::lock_guard<std::mutex> lock(_mutex);
    const auto m = _rebalancer.metrics();
    auto* pass_count = ADD_COUNTER(profile, "SkewRebalancePassCount", TUnit::UNIT);
    auto* spread_events = ADD_COUNTER(profile, "SkewRebalanceSpreadEvents", TUnit::UNIT);
    auto* max_assigned_tasks =
            profile->add_counter("SkewRebalanceMaxAssignedTasks", TUnit::UNIT,
                                 RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    auto* spread_partition_count =
            profile->add_counter("SkewRebalanceSpreadPartitionCount", TUnit::UNIT,
                                 RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    auto* data_processed = ADD_COUNTER(profile, "SkewRebalanceDataProcessed", TUnit::BYTES);

    COUNTER_SET(pass_count, m.rebalance_pass_count);
    COUNTER_SET(spread_events, m.spread_events_count);
    COUNTER_SET(max_assigned_tasks, static_cast<int64_t>(m.max_assigned_tasks));
    COUNTER_SET(spread_partition_count, static_cast<int64_t>(m.spread_partition_count));
    COUNTER_SET(data_processed, m.total_data_processed);
}

SkewedPartitionShuffler::SkewedPartitionShuffler(std::shared_ptr<SharedSkewedPartitionRebalancer> shared_rebalancer,
                                                 int32_t driver_sequence)
        : _shared_rebalancer(std::move(shared_rebalancer)),
          _local_flush_bytes(
                  _shared_rebalancer != nullptr
                          ? std::min<int64_t>(
                                    kMaxLocalFlushBytes,
                                    std::max<int64_t>(1, _shared_rebalancer->min_global_rebalance_bytes() / 16))
                          : 1),
          _partition_rr_cursors(SkewedPartitionRebalancer::kPartitionCount, std::max<int32_t>(0, driver_sequence)),
          _partition_channel_cache(SkewedPartitionRebalancer::kPartitionCount, -1),
          _chunk_partition_row_counts(SkewedPartitionRebalancer::kPartitionCount, 0),
          _pending_partition_bytes(SkewedPartitionRebalancer::kPartitionCount, 0) {
    DCHECK(_shared_rebalancer != nullptr);
    auto [ver, snap] = _shared_rebalancer->snapshot();
    _cached_version = ver;
    _cached_snapshot = std::move(snap);
}

SkewedPartitionShuffler::SkewedPartitionShuffler(int32_t num_channels, int64_t min_partition_rebalance_bytes,
                                                 int64_t min_global_rebalance_bytes, int32_t driver_sequence)
        : SkewedPartitionShuffler(std::make_shared<SharedSkewedPartitionRebalancer>(
                                          num_channels, min_partition_rebalance_bytes, min_global_rebalance_bytes),
                                  driver_sequence) {}

void SkewedPartitionShuffler::exchange_shuffle(std::vector<uint32_t>& shuffle_channel_ids,
                                               const std::vector<uint32_t>& hash_values, size_t num_rows,
                                               int64_t chunk_bytes) {
    if (num_rows == 0) {
        return;
    }

    if (_cached_version != _shared_rebalancer->version()) {
        auto [ver, snap] = _shared_rebalancer->snapshot();
        _cached_version = ver;
        _cached_snapshot = std::move(snap);
    }

    constexpr uint32_t kPartitionMask = static_cast<uint32_t>(SkewedPartitionRebalancer::kPartitionCount - 1);
    const auto& offsets = _cached_snapshot->offsets;
    const auto& assigned_tasks = _cached_snapshot->tasks;

    _chunk_touched_partitions.clear();
    for (size_t i = 0; i < num_rows; ++i) {
        const uint32_t partition_id = hash_values[i] & kPartitionMask;
        int32_t channel_id = _partition_channel_cache[partition_id];
        if (channel_id == -1) {
            const uint32_t begin = offsets[partition_id];
            const uint32_t count = offsets[partition_id + 1] - begin;
            const int64_t rr_cursor = _partition_rr_cursors[partition_id]++;
            channel_id = assigned_tasks[begin + (static_cast<uint64_t>(rr_cursor) % count)];
            _partition_channel_cache[partition_id] = channel_id;
            _chunk_touched_partitions.push_back(partition_id);
        }
        ++_chunk_partition_row_counts[partition_id];
        shuffle_channel_ids[i] = static_cast<uint32_t>(channel_id);
    }

    if (chunk_bytes > 0) {
        if (_chunk_touched_partitions.size() == 1) {
            const uint32_t partition_id = _chunk_touched_partitions[0];
            if (_pending_partition_bytes[partition_id] == 0) {
                _pending_touched_partitions.push_back(partition_id);
            }
            saturating_add(_pending_partition_bytes[partition_id], chunk_bytes);
            _chunk_partition_row_counts[partition_id] = 0;
            _partition_channel_cache[partition_id] = -1;
        } else {
            for (uint32_t partition_id : _chunk_touched_partitions) {
                const int64_t part_rows = _chunk_partition_row_counts[partition_id];
                const int64_t part_bytes = static_cast<int64_t>((static_cast<__int128>(chunk_bytes) * part_rows) /
                                                                static_cast<__int128>(num_rows));
                if (part_bytes > 0) {
                    if (_pending_partition_bytes[partition_id] == 0) {
                        _pending_touched_partitions.push_back(partition_id);
                    }
                    saturating_add(_pending_partition_bytes[partition_id], part_bytes);
                }
                _chunk_partition_row_counts[partition_id] = 0;
                _partition_channel_cache[partition_id] = -1;
            }
        }
        saturating_add(_pending_bytes, chunk_bytes);
        if (_pending_bytes >= _local_flush_bytes) {
            flush();
        }
    } else {
        for (uint32_t partition_id : _chunk_touched_partitions) {
            _chunk_partition_row_counts[partition_id] = 0;
            _partition_channel_cache[partition_id] = -1;
        }
    }
}

void SkewedPartitionShuffler::flush() {
    if (_pending_touched_partitions.empty() && _pending_bytes <= 0) {
        return;
    }
    _flush_partition_bytes.clear();
    _flush_partition_bytes.reserve(_pending_touched_partitions.size());
    for (uint32_t partition_id : _pending_touched_partitions) {
        _flush_partition_bytes.emplace_back(partition_id, _pending_partition_bytes[partition_id]);
        _pending_partition_bytes[partition_id] = 0;
    }
    _pending_touched_partitions.clear();
    const int64_t batch_bytes = _pending_bytes;
    _pending_bytes = 0;

    _shared_rebalancer->record_batch(_flush_partition_bytes, batch_bytes);
}

} // namespace starrocks::pipeline
