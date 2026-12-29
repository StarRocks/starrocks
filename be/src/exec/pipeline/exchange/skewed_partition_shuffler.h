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
#include <functional>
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
    using ShouldScaleFromTaskFn = SkewedPartitionRebalancer::ShouldScaleFromTaskFn;
    using CanAssignToTaskFn = SkewedPartitionRebalancer::CanAssignToTaskFn;
    using HasSustainedBackpressureFn = std::function<bool()>;
    using NowNanosFn = std::function<int64_t()>;

    struct BackpressureOptions {
        ShouldScaleFromTaskFn should_scale_from_task_fn;
        CanAssignToTaskFn can_assign_to_task_fn;
        HasSustainedBackpressureFn has_sustained_backpressure_fn;
        int64_t cooldown_ns = 0;
        NowNanosFn now_ns_fn;
    };

    struct AssignmentSnapshot {
        // Flat CSR layout: logical partition `p` owns downstream target IDs in
        // `tasks[offsets[p] .. offsets[p + 1])`. Keeps snapshot creation/destruction
        // to a single contiguous heap allocation rather than 4096 separate vectors.
        std::array<uint32_t, SkewedPartitionRebalancer::kPartitionCount + 1> offsets{};
        std::vector<int32_t> tasks;
    };

    // Callbacks in `backpressure` (or `should_scale_from_task_fn`) are invoked while holding `_mutex`
    // (except `has_sustained_backpressure_fn`, which is also queried lock-free on the hot path),
    // so they must be lightweight and must not call back into this SharedSkewedPartitionRebalancer.
    SharedSkewedPartitionRebalancer(
            int32_t task_count, int64_t min_partition_rebalance_bytes, int64_t min_global_rebalance_bytes,
            ShouldScaleFromTaskFn should_scale_from_task_fn = nullptr,
            double task_skewness_threshold = SkewedPartitionRebalancer::kDefaultTaskSkewnessThreshold);

    SharedSkewedPartitionRebalancer(int32_t task_count, int64_t min_partition_rebalance_bytes,
                                    int64_t min_global_rebalance_bytes, double task_skewness_threshold,
                                    BackpressureOptions backpressure);

    int32_t task_count() const { return _task_count; }
    int64_t min_global_rebalance_bytes() const { return _rebalancer.min_global_rebalance_bytes(); }
    double task_skewness_threshold() const { return _rebalancer.task_skewness_threshold(); }
    bool backpressure_enabled() const {
        return static_cast<bool>(_should_scale_from_task_fn) || static_cast<bool>(_can_assign_to_task_fn);
    }

    uint64_t version() const { return _version.load(std::memory_order_acquire); }

    // Lock-free hot-path probe: returns true when sustained downstream backpressure is detected
    // and the cooldown interval since the last backpressure check has elapsed.
    bool should_trigger_early_backpressure_check() const;

    std::pair<uint64_t, std::shared_ptr<const AssignmentSnapshot>> snapshot() const;

    // Batch-commits accumulated per-partition byte counts and total byte volume,
    // running a rebalance pass on size trigger (global threshold reached) or
    // timer trigger (`trigger_by_timer == true` under sustained backpressure).
    // An explicit `should_scale_from_task_fn` overrides the instance-level callback for this call.
    void record_batch(const std::vector<std::pair<uint32_t, int64_t>>& partition_bytes, int64_t batch_bytes,
                      const ShouldScaleFromTaskFn& should_scale_from_task_fn = nullptr, bool trigger_by_timer = false);

    SkewedPartitionRebalancer::Metrics metrics() const;

    std::vector<std::vector<int32_t>> partition_assignments() const;

    void update_profile(RuntimeProfile* profile) const;

private:
    std::shared_ptr<const AssignmentSnapshot> _build_snapshot_locked() const;
    int64_t _now_ns() const;

    const int32_t _task_count;
    ShouldScaleFromTaskFn _should_scale_from_task_fn;
    CanAssignToTaskFn _can_assign_to_task_fn;
    HasSustainedBackpressureFn _has_sustained_backpressure_fn;
    const int64_t _backpressure_cooldown_ns = 0;
    NowNanosFn _now_ns_fn;

    mutable std::mutex _mutex;
    SkewedPartitionRebalancer _rebalancer;
    std::shared_ptr<const AssignmentSnapshot> _snapshot;
    std::atomic<uint64_t> _version{0};
    std::atomic<int64_t> _last_rebalance_check_ns{0};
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
//   `_local_flush_bytes`, when sustained destination backpressure warrants an
//   early check, or on explicit `flush()` at finishing/close.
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

    // Flushes buffered local byte counts and requests a backpressure rebalance check bypassing
    // the global byte threshold.
    void flush_for_backpressure_check();

    int64_t local_flush_bytes() const { return _local_flush_bytes; }

    const std::shared_ptr<SharedSkewedPartitionRebalancer>& shared_rebalancer() const { return _shared_rebalancer; }

private:
    void _flush_impl(bool trigger_by_timer);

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

    // Per-driver batched stats flushed once `_pending_bytes >= _local_flush_bytes`,
    // under sustained backpressure, or on explicit `flush()`.
    std::vector<int64_t> _pending_partition_bytes;
    std::vector<uint32_t> _pending_touched_partitions;
    int64_t _pending_bytes = 0;
    std::vector<std::pair<uint32_t, int64_t>> _flush_partition_bytes;
};

} // namespace starrocks::pipeline
