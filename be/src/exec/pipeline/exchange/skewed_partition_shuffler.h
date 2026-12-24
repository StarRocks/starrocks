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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "exec/pipeline/exchange/skewed_partition_rebalancer.h"

namespace starrocks {
class RuntimeProfile;
}

namespace starrocks::pipeline {

// Thread-safe wrapper around SkewedPartitionRebalancer shared across all
// ExchangeSinkOperator drivers belonging to the same FragmentInstance on a BE.
//
// Sharing at the FragmentInstance/BE level ensures rebalance thresholds are
// evaluated against the combined byte volume of all local drivers rather than
// being inflated by `dop`. Readers access an immutable assignment snapshot
// without taking locks unless an actual spread event bumps `_version`.
class SharedSkewedPartitionRebalancer {
public:
    using CanScaleTaskFn = SkewedPartitionRebalancer::CanScaleTaskFn;

    struct AssignmentSnapshot {
        // Flat CSR layout: logical partition `p` owns downstream target IDs in
        // `tasks[offsets[p] .. offsets[p + 1])`. Keeps snapshot creation/destruction
        // to a single contiguous heap allocation rather than 4096 separate vectors.
        std::array<uint32_t, SkewedPartitionRebalancer::kPartitionCount + 1> offsets{};
        std::vector<int32_t> tasks;
    };

    // `can_scale_task_fn` is optional; when provided (e.g., local backpressure gating in
    // KeyPartitionExchanger), it is invoked while holding `_mutex`, so it must be lightweight
    // and must not call back into this SharedSkewedPartitionRebalancer.
    SharedSkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_rebalance_bytes,
                                    int64_t min_global_rebalance_bytes, CanScaleTaskFn can_scale_task_fn = nullptr);

    // Builds a shared rebalancer from the current mutable BE configs, clamping
    // non-positive values to at least 1 byte.
    static std::shared_ptr<SharedSkewedPartitionRebalancer> create_from_config(
            int32_t task_count, CanScaleTaskFn can_scale_task_fn = nullptr);

    int32_t task_count() const { return _task_count; }
    int64_t min_global_rebalance_bytes() const { return _rebalancer.min_global_rebalance_bytes(); }

    uint64_t version() const { return _version.load(std::memory_order_acquire); }

    std::pair<uint64_t, std::shared_ptr<const AssignmentSnapshot>> snapshot() const;

    // Batch-commits accumulated per-partition byte counts and total byte volume,
    // running a rebalance pass if the global threshold has been crossed.
    // An explicit `can_scale_task_fn` overrides the instance-level callback for this call.
    void record_batch(const std::vector<std::pair<uint32_t, int64_t>>& partition_bytes, int64_t batch_bytes,
                      const CanScaleTaskFn& can_scale_task_fn = nullptr);

    SkewedPartitionRebalancer::Metrics metrics() const;

    std::vector<std::vector<int32_t>> partition_assignments() const;

    void update_profile(RuntimeProfile* profile) const;

private:
    std::shared_ptr<const AssignmentSnapshot> _build_snapshot_locked() const;

    const int32_t _task_count;
    CanScaleTaskFn _can_scale_task_fn;
    mutable std::mutex _mutex;
    SkewedPartitionRebalancer _rebalancer;
    std::shared_ptr<const AssignmentSnapshot> _snapshot;
    std::atomic<uint64_t> _version{0};
};

// Per-driver shuffler backed by a SharedSkewedPartitionRebalancer.
//
// Hot-path properties:
// - Lock-free assignment lookup whenever no spread occurred (single acquire
//   load on `version()`).
// - Per-chunk channel cache keeps all rows of the same logical partition within
//   a single chunk routed to the same target channel; rotation across assigned
//   channels happens at chunk granularity.
// - Scratch state resets only partitions touched in the current chunk
//   (O(distinct partitions in chunk)), avoiding O(4096) per-chunk clears.
// - Per-driver local batching accumulates proportional per-partition bytes and
//   flushes to SharedSkewedPartitionRebalancer once `_pending_bytes` reaches
//   `_local_flush_bytes` (or on explicit `flush()` at finishing/close).
// - Operates strictly at single-level BE/channel granularity (`dest_dop == 1`).
//
// NOT thread-safe: owned by a single ExchangeSinkOperator driver.
class SkewedPartitionShuffler {
public:
    static constexpr int64_t kMaxLocalFlushBytes = 1L * 1024L * 1024L;

    explicit SkewedPartitionShuffler(std::shared_ptr<SharedSkewedPartitionRebalancer> shared_rebalancer,
                                     int32_t driver_sequence = 0);

    // Convenience constructor for standalone / single-driver usage and tests.
    SkewedPartitionShuffler(int32_t num_channels, int64_t min_partition_rebalance_bytes,
                            int64_t min_global_rebalance_bytes, int32_t driver_sequence = 0);

    void exchange_shuffle(std::vector<uint32_t>& shuffle_channel_ids, const std::vector<uint32_t>& hash_values,
                          size_t num_rows, int64_t chunk_bytes);

    // Flushes any buffered local byte counts to `_shared_rebalancer`. Idempotent when empty.
    void flush();

    int64_t local_flush_bytes() const { return _local_flush_bytes; }

    const std::shared_ptr<SharedSkewedPartitionRebalancer>& shared_rebalancer() const { return _shared_rebalancer; }

private:
    std::shared_ptr<SharedSkewedPartitionRebalancer> _shared_rebalancer;
    const int64_t _local_flush_bytes;

    uint64_t _cached_version = 0;
    std::shared_ptr<const SharedSkewedPartitionRebalancer::AssignmentSnapshot> _cached_snapshot;

    // Per-partition round-robin cursor seeded with driver_sequence so multiple
    // drivers immediately spread across newly assigned channels without herding.
    std::vector<int64_t> _partition_rr_cursors;

    // Per-chunk scratch; only entries listed in _chunk_touched_partitions are mutated
    // and cleared each chunk.
    std::vector<int32_t> _partition_channel_cache;
    std::vector<int64_t> _chunk_partition_row_counts;
    std::vector<uint32_t> _chunk_touched_partitions;

    // Per-driver batched stats flushed once `_pending_bytes >= _local_flush_bytes`
    // or on explicit `flush()`.
    std::vector<int64_t> _pending_partition_bytes;
    std::vector<uint32_t> _pending_touched_partitions;
    int64_t _pending_bytes = 0;
    std::vector<std::pair<uint32_t, int64_t>> _flush_partition_bytes;
};

} // namespace starrocks::pipeline
