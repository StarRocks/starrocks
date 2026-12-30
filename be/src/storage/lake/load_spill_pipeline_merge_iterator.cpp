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

#include "storage/lake/load_spill_pipeline_merge_iterator.h"

#include <algorithm>

#include "base/testutil/sync_point.h"
#include "common/config_ingest_fwd.h"
#include "compute_env/load_spill/load_chunk_spiller.h"
#include "compute_env/spill/spiller.h"
#include "storage/lake/tablet_internal_parallel_merge_task.h"
#include "storage/lake/tablet_writer.h"

namespace starrocks {

LoadSpillPipelineMergeIterator::LoadSpillPipelineMergeIterator(
        LoadChunkSpiller* spiller, lake::TabletWriter* parent_writer, std::atomic<bool>* quit_flag, bool final_round,
        bool op_aware, std::optional<lake::AdaptiveLoadSpillMerge> adaptive_merge)
        : _spiller(spiller),
          _parent_writer(parent_writer),
          _quit_flag(quit_flag),
          _final_round(final_round),
          _op_aware(op_aware),
          _adaptive_merge(adaptive_merge) {
    SchemaPtr schema = _spiller->schema();

    // PERFORMANCE OPTIMIZATION: DUP_KEYS tables don't require sorting or aggregation
    // during merge, so we can use a simpler union iterator instead of merge iterator.
    // This saves significant CPU time (no comparisons) and memory (no aggregation state).
    // For AGG_KEYS/UNIQUE_KEYS tables, we must perform sorted merge with aggregation
    // to maintain correctness (combine duplicate keys, apply aggregate functions).
    if (schema->keys_type() == KeysType::DUP_KEYS) {
        _do_agg = false;
    } else if (schema->keys_type() == KeysType::PRIMARY_KEYS &&
               _parent_writer->tablet_schema()->has_separate_sort_key()) {
        // Separate sort key: the merge orders output by the sort key, so primary keys are NOT
        // adjacent and the aggregate iterator cannot collapse duplicate PKs on the right axis.
        // Disable aggregation and instead carry a per-row ordering key (rssid_rowids) so the unsort
        // SST writer resolves duplicate PKs by last-flushed-wins and records losers into a delvec.
        _do_agg = false;
        _need_rssid_rowids = true;
    } else {
        _do_agg = true;
    }
}

void LoadSpillPipelineMergeIterator::_next() {
    // Simple forwarding wrapper to allow public API (init/next) to remain clean
    // while keeping actual generation logic in a separate Status-returning method
    _status = _generate_next_task();
}

size_t LoadSpillPipelineMergeIterator::merge_target_bytes(
        size_t spilled_bytes, const std::optional<lake::AdaptiveLoadSpillMerge>& adaptive_merge) {
    const size_t max_bytes = config::load_spill_max_merge_bytes;
    if (!adaptive_merge.has_value()) {
        return max_bytes;
    }
    const size_t min_bytes = std::max<int64_t>(adaptive_merge->min_bytes, 1);
    const size_t tasks = std::max(adaptive_merge->tasks, 1);
    return std::clamp(spilled_bytes / tasks, std::min(min_bytes, max_bytes), max_bytes);
}

Status LoadSpillPipelineMergeIterator::_generate_next_task() {
    // Pull next batch of block groups from spiller and create merge task.
    // PARAMETERS EXPLAINED:
    // - target_bytes: Max total bytes per task (load balancing)
    // - config::load_spill_memory_usage_per_merge: Memory budget for merge operation
    // - true (sort): Whether to sort during merge (always true for correctness)
    // - _do_agg: Whether to perform aggregation (depends on table keys type)
    // - _final_round: Whether this merges to final tablet vs intermediate blocks
    size_t target_bytes = merge_target_bytes(_spiller->total_bytes(), _adaptive_merge);
    TEST_SYNC_POINT_CALLBACK("LoadSpillPipelineMergeIterator::target_bytes", &target_bytes);
    ASSIGN_OR_RETURN(auto batch,
                     _spiller->generate_merge_input_batch(target_bytes, config::load_spill_memory_usage_per_merge,
                                                          true /*sort*/, _do_agg, _final_round, _need_rssid_rowids));

    // nullptr merge_itr indicates no more block groups available - iteration complete
    if (batch.merge_itr != nullptr) {
        // Update metrics for monitoring merge workload and performance analysis.
        // These counters help identify bottlenecks (too many small merges vs few large ones)
        // and validate that workload is being distributed evenly across pipeline tasks.
        COUNTER_UPDATE(ADD_COUNTER(_spiller->profile(), "SpillMergeInputGroups", TUnit::UNIT),
                       batch.total_block_groups);
        COUNTER_UPDATE(ADD_COUNTER(_spiller->profile(), "SpillMergeInputBytes", TUnit::BYTES), batch.total_block_bytes);
        COUNTER_UPDATE(ADD_COUNTER(_spiller->profile(), "SpillMergeCount", TUnit::UNIT), 1);

        // WHY CLONE WRITER: Each parallel merge task needs its own writer instance to
        // avoid lock contention and enable true parallel writes. The cloned writers
        // maintain independent file handles and buffers. Results are merged back to
        // parent writer later via merge_other_writer() in the merge context.
        ASSIGN_OR_RETURN(auto writer, _parent_writer->clone());

        // Create the parallel merge task with all necessary context: writer clone,
        // merge iterator, schema, quit flag for cancellation, and I/O metrics timer.
        auto task = std::make_unique<LoadSpillMergeInputBatch>(std::move(batch));
        _current_task = std::make_shared<lake::TabletInternalParallelMergeTask>(
                std::move(writer), std::move(task), _spiller->schema().get(), _quit_flag,
                _spiller->spiller()->metrics().write_io_timer, _op_aware, _need_rssid_rowids);
    } else {
        // No more data to merge - signal iteration completion by returning nullptr.
        // Pipeline operators check has_more() which tests for nullptr to know when to stop.
        _current_task = nullptr;
    }
    return Status::OK();
}

} // namespace starrocks
