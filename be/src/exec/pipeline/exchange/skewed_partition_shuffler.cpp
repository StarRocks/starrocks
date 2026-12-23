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

#include "base/hash/hash_std.hpp"
#include "common/config_connector_sink_fwd.h"
#include "common/runtime_profile.h"

namespace starrocks::pipeline {

SharedSkewedPartitionRebalancer::SharedSkewedPartitionRebalancer(int32_t task_count,
                                                                 int64_t min_partition_rebalance_bytes,
                                                                 int64_t min_global_rebalance_bytes)
        : _task_count(std::max<int32_t>(1, task_count)),
          _rebalancer(_task_count, min_partition_rebalance_bytes, min_global_rebalance_bytes),
          _snapshot(_build_snapshot_locked()) {}

std::shared_ptr<SharedSkewedPartitionRebalancer> SharedSkewedPartitionRebalancer::create_from_config(
        int32_t task_count) {
    return std::make_shared<SharedSkewedPartitionRebalancer>(
            task_count, std::max<int64_t>(1, config::connector_sink_skew_rebalance_min_partition_data_processed),
            std::max<int64_t>(1, config::connector_sink_skew_rebalance_min_data_processed));
}

std::shared_ptr<const SharedSkewedPartitionRebalancer::AssignmentSnapshot>
SharedSkewedPartitionRebalancer::_build_snapshot_locked() const {
    auto snap = std::make_shared<AssignmentSnapshot>();
    const auto& assignments = _rebalancer.partition_assignments();
    for (int32_t partition_id = 0; partition_id < SkewedPartitionRebalancer::kPartitionCount; ++partition_id) {
        snap->assignments[partition_id] = assignments[partition_id];
    }
    return snap;
}

std::pair<uint64_t, std::shared_ptr<const SharedSkewedPartitionRebalancer::AssignmentSnapshot>>
SharedSkewedPartitionRebalancer::snapshot() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return {_version.load(std::memory_order_relaxed), _snapshot};
}

void SharedSkewedPartitionRebalancer::record_chunk(
        const std::vector<std::pair<uint32_t, int64_t>>& partition_row_counts, int64_t chunk_bytes) {
    if (partition_row_counts.empty() && chunk_bytes <= 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(_mutex);
    for (const auto& [partition_id, row_count] : partition_row_counts) {
        _rebalancer.add_partition_row_count(partition_id, row_count);
    }
    _rebalancer.add_data_processed(chunk_bytes);
    if (_rebalancer.rebalance()) {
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
    const auto m = metrics();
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
                                                 int32_t num_shuffles_per_channel, bool is_two_level_shuffle,
                                                 int32_t driver_sequence)
        : _shared_rebalancer(std::move(shared_rebalancer)),
          _num_shuffles_per_channel(std::max<int32_t>(1, num_shuffles_per_channel)),
          _is_two_level_shuffle(is_two_level_shuffle && _num_shuffles_per_channel > 1),
          _partition_rr_cursors(SkewedPartitionRebalancer::kPartitionCount, std::max<int32_t>(0, driver_sequence)),
          _partition_channel_cache(SkewedPartitionRebalancer::kPartitionCount, -1),
          _partition_row_counts(SkewedPartitionRebalancer::kPartitionCount, 0) {
    DCHECK(_shared_rebalancer != nullptr);
    auto [ver, snap] = _shared_rebalancer->snapshot();
    _cached_version = ver;
    _cached_snapshot = std::move(snap);
}

SkewedPartitionShuffler::SkewedPartitionShuffler(int32_t num_channels, int64_t min_partition_rebalance_bytes,
                                                 int64_t min_global_rebalance_bytes, int32_t num_shuffles_per_channel,
                                                 bool is_two_level_shuffle, int32_t driver_sequence)
        : SkewedPartitionShuffler(std::make_shared<SharedSkewedPartitionRebalancer>(
                                          num_channels, min_partition_rebalance_bytes, min_global_rebalance_bytes),
                                  num_shuffles_per_channel, is_two_level_shuffle, driver_sequence) {}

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
    const auto& assignments = _cached_snapshot->assignments;

    _touched_partitions.clear();
    if (!_is_two_level_shuffle) {
        for (size_t i = 0; i < num_rows; ++i) {
            const uint32_t partition_id = hash_values[i] & kPartitionMask;
            int32_t channel_id = _partition_channel_cache[partition_id];
            if (channel_id == -1) {
                const auto& assigned_channels = assignments[partition_id];
                const int64_t rr_cursor = _partition_rr_cursors[partition_id]++;
                channel_id = assigned_channels[static_cast<uint64_t>(rr_cursor) % assigned_channels.size()];
                _partition_channel_cache[partition_id] = channel_id;
                _touched_partitions.push_back(partition_id);
            }
            ++_partition_row_counts[partition_id];
            shuffle_channel_ids[i] = static_cast<uint32_t>(channel_id);
        }
    } else {
        const uint32_t shuffles_per_channel = static_cast<uint32_t>(_num_shuffles_per_channel);
        for (size_t i = 0; i < num_rows; ++i) {
            const uint32_t partition_id = hash_values[i] & kPartitionMask;
            int32_t channel_id = _partition_channel_cache[partition_id];
            if (channel_id == -1) {
                const auto& assigned_channels = assignments[partition_id];
                const int64_t rr_cursor = _partition_rr_cursors[partition_id]++;
                channel_id = assigned_channels[static_cast<uint64_t>(rr_cursor) % assigned_channels.size()];
                _partition_channel_cache[partition_id] = channel_id;
                _touched_partitions.push_back(partition_id);
            }
            ++_partition_row_counts[partition_id];
            const uint32_t driver_sequence = HashUtil::xorshift32(hash_values[i]) % shuffles_per_channel;
            shuffle_channel_ids[i] = static_cast<uint32_t>(channel_id) * shuffles_per_channel + driver_sequence;
        }
    }

    _chunk_partition_row_counts.clear();
    _chunk_partition_row_counts.reserve(_touched_partitions.size());
    for (uint32_t partition_id : _touched_partitions) {
        _chunk_partition_row_counts.emplace_back(partition_id, _partition_row_counts[partition_id]);
        _partition_row_counts[partition_id] = 0;
        _partition_channel_cache[partition_id] = -1;
    }

    _shared_rebalancer->record_chunk(_chunk_partition_row_counts, chunk_bytes);
}

} // namespace starrocks::pipeline
