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

#include <atomic>
#include <memory>
#include <optional>

#include "common/status.h"
#include "storage/lake/adaptive_load_spill_merge.h"

namespace starrocks {

class LoadChunkSpiller;

namespace lake {
class TabletInternalParallelMergeTask;
class TabletWriter;
} // namespace lake

/**
 * Iterator that generates parallel merge tasks from spilled block groups.
 *
 * WHY ITERATOR PATTERN: Enables lazy task generation and natural integration with
 * pipeline execution model. Instead of creating all merge tasks upfront (high memory),
 * we generate tasks on-demand as pipeline operators become available. This provides
 * better memory control and load balancing.
 *
 * MERGE ROUNDS EXPLAINED:
 * - Non-final round: Merges spilled blocks back to fewer, larger blocks (reduce fanout)
 * - Final round: Merges spilled blocks directly to tablet writer (final destination)
 *
 * This multi-round strategy prevents exceeding max file descriptor limits and reduces
 * merge complexity when dealing with huge datasets split across thousands of blocks.
 */
class LoadSpillPipelineMergeIterator {
public:
    /**
     * @param spiller - Source of spilled block groups to merge
     * @param parent_writer - Tablet writer to clone for each parallel task
     * @param quit_flag - Shared cancellation flag for all generated tasks
     * @param final_round - If true, merge directly to tablet; if false, merge to intermediate blocks
     */
    // @param op_aware - forwarded to each TabletInternalParallelMergeTask: whether the merge input carries
    //                   a trailing hidden __op column (set by the sink, not inferred from the schema).
    LoadSpillPipelineMergeIterator(LoadChunkSpiller* spiller, lake::TabletWriter* parent_writer,
                                   std::atomic<bool>* quit_flag, bool final_round, bool op_aware,
                                   std::optional<lake::AdaptiveLoadSpillMerge> adaptive_merge = std::nullopt);
    ~LoadSpillPipelineMergeIterator() = default;

    // Returns current merge task, or nullptr if iteration exhausted
    std::shared_ptr<lake::TabletInternalParallelMergeTask> current_task() { return _current_task; }

    // Initialize iterator by generating first task
    void init() { _next(); }

    // Advance to next task (generates new task on-demand)
    void next() { _next(); }

    // Check if more tasks are available. Pipeline operators use this for work scheduling.
    bool has_more() const { return _current_task != nullptr && _status.ok(); }

    // Returns error status if task generation failed (e.g., OOM, I/O error)
    const Status& status() const { return _status; }

    // Input bytes at which a merge task is cut. A task runs in one thread and writes its own segments: |adaptive_merge|
    // gives a tablet that spilled about load_spill_max_merge_bytes several tasks, and a larger one no flood of small
    // segments.
    static size_t merge_target_bytes(size_t spilled_bytes,
                                     const std::optional<lake::AdaptiveLoadSpillMerge>& adaptive_merge);

private:
    void _next();

    /**
     * Generates next merge task by pulling block groups from spiller.
     *
     * BATCHING STRATEGY: Groups multiple block groups into single task based on
     * merge_target_bytes() to balance parallelism vs merge efficiency.
     * Too small = excessive overhead; too large = poor load balancing.
     */
    Status _generate_next_task();

    LoadChunkSpiller* _spiller = nullptr;
    lake::TabletWriter* _parent_writer = nullptr;

    // Shared quit flag for cancellation support across all tasks
    std::atomic<bool>* _quit_flag = nullptr;

    // If true, this is the final merge round writing to tablet. If false, intermediate
    // round writing back to spill blocks for next iteration.
    bool _final_round = false;

    // Whether the merge input carries a trailing hidden __op column (forwarded to each task).
    bool _op_aware = false;

    const std::optional<lake::AdaptiveLoadSpillMerge> _adaptive_merge;

    // WHY NEEDED: Determines merge iterator type. DUP_KEYS tables use union iterator
    // (simple concatenation), while AGG/UNIQUE keys use merge iterator (sorted merge
    // with aggregation). This optimization saves CPU cycles for duplicate key tables
    // that don't need ordering/deduplication.
    bool _do_agg = false;

    // Separate-sort-key PK path: the merge orders output by sort key (not PK), so the writer needs a
    // per-row ordering key (rssid_rowids, carrying slot_idx) to resolve duplicate primary keys by
    // last-flushed-wins. When true, merge inputs emit rssid_rowids and tasks forward them to the
    // unsort SST writer.
    bool _need_rssid_rowids = false;

    // Currently available task for pipeline operator to consume
    std::shared_ptr<lake::TabletInternalParallelMergeTask> _current_task;

    // Tracks errors during task generation (sticky - once failed, stays failed)
    Status _status;
};

} // namespace starrocks
