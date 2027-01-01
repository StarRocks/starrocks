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

#include <gtest/gtest_prod.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "gen_cpp/lake_service.pb.h"
#include "storage/lake/compaction_task_context.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_splitter.h"
#include "storage/variant_tuple.h"
#include "storage_primitive/olap_tuple.h"

namespace starrocks {
class ThreadPool;
}

// Token callbacks for Limiter integration
// AcquireTokenFunc: Returns true if a token was acquired, false otherwise
using AcquireTokenFunc = std::function<bool()>;
// ReleaseTokenFunc: Releases a token, parameter indicates if memory limit was exceeded
using ReleaseTokenFunc = std::function<void(bool mem_limit_exceeded)>;
// ReturnTokenFunc: Hands back a token that was reserved for a subtask which never ran. Unlike
// ReleaseTokenFunc it records no task outcome: the limiter restores concurrency it reduced under memory
// pressure by counting successful completions, and a reservation that did no work is not one.
using ReturnTokenFunc = std::function<void()>;

namespace starrocks::lake {

class TabletManager;
class CompactionTaskCallback;
struct CompactionTaskInfo;

// Subtask type for parallel compaction
enum class SubtaskType {
    NORMAL,            // Normal subtask containing multiple complete rowsets
    LARGE_ROWSET_PART, // Subtask that is part of a large rowset split
    RANGE_SPLIT        // Subtask processing a sort key range across all rowsets
};

// Group of rowsets/segments for a single subtask
struct SubtaskGroup {
    SubtaskType type = SubtaskType::NORMAL;

    // For NORMAL type: multiple complete rowsets
    std::vector<RowsetPtr> rowsets;

    // For LARGE_ROWSET_PART type: single rowset with segment range
    RowsetPtr large_rowset;
    uint32_t large_rowset_id = 0;
    int32_t segment_start = 0;
    int32_t segment_end = 0;

    // For RANGE_SPLIT type: all input rowsets (shared) and key range
    std::vector<RowsetPtr> range_split_rowsets;
    VariantTuple range_lower_bound;
    VariantTuple range_upper_bound;
    bool range_lower_inclusive = true;
    bool range_upper_inclusive = false;
    bool is_first_range = false;
    bool is_last_range = false;

    // Total data size of this group
    int64_t total_bytes = 0;
};

// Subtask info for tracking parallel compaction progress
struct SubtaskInfo {
    int32_t subtask_id = 0;
    std::vector<uint32_t> input_rowset_ids;
    int64_t input_bytes = 0;
    int64_t start_time = 0;
    int64_t enqueue_time_ns = 0;
    // Pointer to the running context (valid only during execution)
    // Used to get real-time progress and status in list_tasks()
    CompactionTaskContext* context = nullptr;
    // Subtask type
    SubtaskType type = SubtaskType::NORMAL;
    // For LARGE_ROWSET_PART type: the original large rowset ID
    uint32_t large_rowset_id = 0;
    // For LARGE_ROWSET_PART type: segment range [segment_start, segment_end)
    int32_t segment_start = 0;
    int32_t segment_end = 0;
    // For RANGE_SPLIT type: sort key range boundaries
    VariantTuple range_lower_bound;
    VariantTuple range_upper_bound;
};

// Single tablet's parallel compaction state
struct TabletParallelCompactionState {
    int64_t tablet_id = 0;
    int64_t txn_id = 0;
    int64_t version = 0;
    bool is_unshare = false;
    // An UNSHARE that also rewrites the index files the tablet cannot keep: false when the tablet has no primary key, or
    // a sort key that is not its primary key, whose UNSHARE rewrites shared data files only.
    bool unshare_rewrites_index = false;
    bool is_base_compaction = false;

    // Rowsets currently being compacted (to avoid conflicts)
    // Key: rowset_id, Value: reference count (number of subtasks using this rowset)
    // For large rowset split, multiple subtasks share the same rowset_id, so we use
    // reference counting instead of a simple set to ensure the rowset is only unmarked
    // when ALL subtasks using it have completed.
    std::unordered_map<uint32_t, int> compacting_rowsets;

    // Running subtasks
    std::unordered_map<int32_t, SubtaskInfo> running_subtasks;

    // Completed subtask contexts
    std::vector<std::unique_ptr<CompactionTaskContext>> completed_subtasks;

    // Configuration
    int32_t max_parallel = 0;
    int64_t max_bytes_per_subtask = 0;

    // Next subtask ID
    int32_t next_subtask_id = 0;

    // Total number of subtasks created
    int32_t total_subtasks_created = 0;

    // Callback for the original compaction request
    std::shared_ptr<CompactionTaskCallback> callback;

    // Callback to release limiter token when subtask completes
    ReleaseTokenFunc release_token;

    // For large rowset split: map from original rowset_id to list of subtask_ids
    // All subtasks in the same group must succeed for the large rowset compaction to be applied
    std::unordered_map<uint32_t, std::vector<int32_t>> large_rowset_split_groups;

    // Expected number of subtasks for each large rowset split.
    // This is recorded BEFORE subtask creation to detect incomplete splits
    // (when acquire_token() fails after some subtasks are created).
    // If large_rowset_split_groups[rowset_id].size() != expected_large_rowset_split_counts[rowset_id],
    // the split is incomplete and should be treated as failed.
    std::unordered_map<uint32_t, int32_t> expected_large_rowset_split_counts;

    // For RANGE_SPLIT: all subtasks share the same input rowsets.
    // All subtasks must succeed for the output to be non-overlapping.
    bool is_range_split = false;
    std::vector<uint32_t> range_split_input_rowset_ids;

    // Expected number of range split subtasks. Recorded BEFORE subtask creation
    // to detect incomplete splits (when submit_func fails after some subtasks
    // are already submitted). If completed_subtasks.size() != expected_range_split_count,
    // the split is incomplete and must be treated as failed.
    int32_t expected_range_split_count = 0;

    // UNSHARE is all-or-nothing across every physical subtask. Recorded before
    // submission so a partial thread-pool submission cannot be published.
    int32_t expected_unshare_subtask_count = 0;

    // Mutex for thread-safe access
    mutable std::mutex mutex;

    // Time this tablet's context spent queued before a worker picked it up and planned the subtasks.
    // That context is destroyed at the hand-off, so without carrying these the merged context would only
    // report each subtask's own queue wait and CompactResponse would under-report the total -- missing
    // exactly the wait that the hand-off introduces.
    int64_t handoff_in_queue_time_sec = 0;
    int64_t handoff_queue_wait_ns = 0;

    // Set once submit_subtasks_from_groups() has stopped registering subtasks for this tablet.
    // Subtasks are registered and submitted one group at a time, so without this the tablet can look
    // "complete" in the middle of submission: a subtask that finishes before the next group is registered
    // finds running_subtasks empty and drives the completion transition, and a later subtask drives it
    // AGAIN -- two finish_task() calls for one tablet id, which pushes CompactionTaskCallback::_contexts
    // past the request's tablet count, completes the RPC while other tablets are still running, and leaves
    // the next real completion dereferencing an already-nulled _response.
    bool submission_done = false;

    // Guards the completion transition so it runs exactly once per tablet, taken by whoever gets there
    // first: the last finishing subtask, or the end of submission if every subtask already finished.
    bool completion_claimed = false;

    // Limiter token left behind by the last subtask to finish while submission was still unsealed.
    // That subtask cannot run the completion (see is_complete), so rather than releasing its token
    // it parks it here for whoever seals and finalizes, which keeps the finalization -- LCRM
    // rewriting, the PK SST compaction wait -- inside the limiter, exactly as when the last subtask
    // finalizes itself. At most one token is parked; a later subtask releases its own as usual. Taken
    // under `mutex` exactly once: by the sealer that claims completion, by shutdown, or by cleanup.
    bool token_parked = false;
    bool parked_token_mem_limit_exceeded = false;

    // Check if we can create a new subtask
    bool can_create_subtask() const { return running_subtasks.size() < static_cast<size_t>(max_parallel); }

    // Check if a rowset is being compacted (reference count > 0)
    bool is_rowset_compacting(uint32_t rowset_id) const {
        auto it = compacting_rowsets.find(rowset_id);
        return it != compacting_rowsets.end() && it->second > 0;
    }

    // Check if all subtasks are completed. Requires submission to be sealed -- see submission_done.
    bool is_complete() const { return submission_done && running_subtasks.empty() && total_subtasks_created > 0; }

    // Take the right to run the completion transition, if it is due and nobody has taken it yet.
    // Caller must hold `mutex`.
    bool claim_completion() {
        if (!is_complete() || completion_claimed) {
            return false;
        }
        completion_claimed = true;
        return true;
    }
};

// Manager for per-tablet parallel compaction
// This enables running multiple compaction tasks concurrently within a single tablet
// by selecting non-overlapping rowset groups for each subtask.
class TabletParallelCompactionManager {
public:
    explicit TabletParallelCompactionManager(TabletManager* tablet_mgr);
    ~TabletParallelCompactionManager();

    // Create parallel compaction tasks for a tablet
    // Returns the number of subtasks created
    // |handoff_in_queue_time_sec| / |handoff_queue_wait_ns| carry the queue wait already accumulated by
    // the caller's context, which is destroyed once the subtasks take over; they are added once to the
    // merged context so the reported queue time stays complete.
    StatusOr<int> create_parallel_tasks(int64_t tablet_id, int64_t txn_id, int64_t version,
                                        const TabletParallelConfig& config,
                                        std::shared_ptr<CompactionTaskCallback> callback, bool force_base_compaction,
                                        ThreadPool* thread_pool, const AcquireTokenFunc& acquire_token,
                                        const ReleaseTokenFunc& release_token, bool is_unshare = false,
                                        int64_t handoff_in_queue_time_sec = 0, int64_t handoff_queue_wait_ns = 0,
                                        const ReturnTokenFunc& return_token = {}, bool allow_base_compaction = true);

    // Get tablet's parallel state (for testing/monitoring)
    // Returns shared_ptr to ensure the state remains valid while being used.
    std::shared_ptr<TabletParallelCompactionState> get_tablet_state(int64_t tablet_id, int64_t txn_id);

    // Subtask completion callback
    // |mem_limit_exceeded| is the outcome the subtask would report when releasing its limiter token.
    // Returns true if the token was parked for the sealer instead (see
    // TabletParallelCompactionState::token_parked); the caller must then not release it.
    bool on_subtask_complete(int64_t tablet_id, int64_t txn_id, int32_t subtask_id,
                             std::unique_ptr<CompactionTaskContext> context, bool mem_limit_exceeded = false);

    // Settles every tablet still being compacted in parallel, for shutdown. MUST be called only after the
    // compaction thread pool has shut down, because it assumes no subtask can still run: shutdown() drops
    // queued subtasks through a no-op cancel(), and their tablet's context is already gone, so without this
    // nothing would ever complete those tablets and the compact RPC would hang.
    void abort_pending_states();

    // Collects the request callbacks of every tablet currently being compacted in parallel under |txn_id|.
    // CompactionScheduler::abort() needs this because a tablet handed off to subtasks has no node in
    // CompactionScheduler::_contexts between the hand-off and the merged context being appended, so a walk
    // of that list alone reports the txn as not found and cancels nothing.
    std::vector<std::shared_ptr<CompactionTaskCallback>> collect_callbacks_for_txn(int64_t txn_id) const;

    // Declare that no further subtasks will be registered for |tablet_id|, and run the completion
    // transition if they have all finished already. Must be called on every path that stops registering
    // subtasks while leaving some running; see TabletParallelCompactionState::submission_done.
    void seal_submission(int64_t tablet_id, int64_t txn_id,
                         const std::shared_ptr<TabletParallelCompactionState>& state);

    // Run the one-time completion transition for a tablet. The caller must already have won
    // TabletParallelCompactionState::claim_completion().
    void finalize_tablet_completion(int64_t tablet_id, int64_t txn_id,
                                    const std::shared_ptr<TabletParallelCompactionState>& state,
                                    const std::shared_ptr<CompactionTaskCallback>& callback);

    // The two halves of finalize_tablet_completion(): build the merged context from the completed
    // subtasks (may throw), and build the failed completion that replaces it when that did throw.
    std::unique_ptr<CompactionTaskContext> build_merged_context(
            int64_t tablet_id, int64_t txn_id, const std::shared_ptr<TabletParallelCompactionState>& state,
            const std::shared_ptr<CompactionTaskCallback>& callback);
    std::unique_ptr<CompactionTaskContext> fail_merged_context(
            int64_t tablet_id, int64_t txn_id, const std::shared_ptr<TabletParallelCompactionState>& state,
            const std::shared_ptr<CompactionTaskCallback>& callback, const Status& failure);
    // Completes the tablet as failed after finish_task() refused |merged_context| (an allocation failure
    // before acceptance, which leaves the callback untouched and the context with us).
    void retry_failed_acceptance(int64_t tablet_id, int64_t txn_id,
                                 const std::shared_ptr<CompactionTaskCallback>& callback,
                                 std::unique_ptr<CompactionTaskContext> merged_context, const char* what);

    // Check if all subtasks for a tablet are complete
    bool is_tablet_complete(int64_t tablet_id, int64_t txn_id);

    // Cleanup tablet state after all subtasks complete
    void cleanup_tablet(int64_t tablet_id, int64_t txn_id);

    // Get merged TxnLog from all completed subtasks
    StatusOr<TxnLogPB> get_merged_txn_log(int64_t tablet_id, int64_t txn_id);

    // Metrics
    int64_t running_subtasks() const { return _running_subtasks.load(); }
    int64_t completed_subtasks() const { return _completed_subtasks.load(); }

    // List all running parallel compaction tasks for monitoring
    // Forward declaration of CompactionTaskInfo is in compaction_scheduler.h
    void list_tasks(std::vector<CompactionTaskInfo>* infos);

    // Test-only: Register a pre-created tablet state for unit testing
    // This allows tests to bypass the normal create_parallel_tasks flow.
    // The handed-over state already lists every subtask the test intends to run, which is exactly what
    // submit_subtasks_from_groups() would have sealed on its way out, so seal it here too -- otherwise
    // is_complete() stays false forever and the subtasks could never complete the tablet.
    void register_tablet_state_for_test(int64_t tablet_id, int64_t txn_id,
                                        std::shared_ptr<TabletParallelCompactionState> state) {
        if (state != nullptr) {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            state->submission_done = true;
        }
        std::lock_guard<std::mutex> lock(_states_mutex);
        std::string key = make_state_key(tablet_id, txn_id);
        _tablet_states[key] = std::move(state);
    }

private:
    // Mark rowsets as being compacted
    void mark_rowsets_compacting(TabletParallelCompactionState* state, const std::vector<uint32_t>& rowset_ids);

    // Unmark rowsets after compaction completes
    void unmark_rowsets_compacting(TabletParallelCompactionState* state, const std::vector<uint32_t>& rowset_ids);

    // Execute a single subtask
    void execute_subtask(int64_t tablet_id, int64_t txn_id, int32_t subtask_id, std::vector<RowsetPtr> input_rowsets,
                         int64_t version, bool force_base_compaction, const ReleaseTokenFunc& release_token);

    // Execute SST compaction once after all subtasks complete
    // This is called from get_merged_txn_log to perform unified SST compaction
    // Results are stored in OpParallelCompaction instead of OpCompaction
    // With unshare, rewrite the index files the tablet cannot keep as they are, and fail when the tablet metadata
    // cannot be read.
    Status execute_sst_compaction_for_parallel(int64_t tablet_id, int64_t version,
                                               TxnLogPB_OpParallelCompaction* op_parallel, bool unshare);

    // Pick rowsets for compaction using CompactionPolicy
    StatusOr<std::vector<RowsetPtr>> pick_rowsets_for_compaction(int64_t tablet_id, int64_t txn_id, int64_t version,
                                                                 bool force_base_compaction, bool is_unshare,
                                                                 bool allow_base_compaction, bool* is_base_compaction);

    // Split rowsets into groups for parallel compaction
    // Returns empty vector if no valid groups can be formed
    // is_pk_table: if true, skip adjacency gap detection (PK tables don't require adjacent rowsets)
    std::vector<std::vector<RowsetPtr>> split_rowsets_into_groups(int64_t tablet_id, std::vector<RowsetPtr> all_rowsets,
                                                                  int32_t max_parallel, int64_t max_bytes,
                                                                  bool is_pk_table);

    // Create and register tablet state for parallel compaction
    // Returns nullptr if state already exists
    StatusOr<std::shared_ptr<TabletParallelCompactionState>> create_and_register_tablet_state(
            int64_t tablet_id, int64_t txn_id, int64_t version, int32_t max_parallel, int64_t max_bytes,
            bool is_unshare, std::shared_ptr<CompactionTaskCallback> callback, const ReleaseTokenFunc& release_token);

    // Submit subtasks to thread pool
    // Returns the number of subtasks successfully submitted
    StatusOr<int> submit_subtasks(const std::shared_ptr<TabletParallelCompactionState>& state_ptr,
                                  std::vector<std::vector<RowsetPtr>> groups, bool force_base_compaction,
                                  ThreadPool* thread_pool, const AcquireTokenFunc& acquire_token,
                                  const ReleaseTokenFunc& release_token);

    // Submit subtasks from SubtaskGroup to thread pool (new API for large rowset split)
    // Returns the number of subtasks successfully submitted.
    // |submitted_out|, when non-null, is kept up to date with that count as the subtasks are handed to the
    // thread pool, so it stays readable if this throws. The tablet state cannot be used for that: a subtask
    // may already have completed and cleaned the state up by the time the exception is handled.
    // |reserved_tokens| is the number of limiter tokens the caller already holds for this submission
    // (create_parallel_tasks() reserves them before it settles the plan). This function settles them from
    // then on: one goes to each subtask, and the rest go back through |return_token|, whatever the outcome.
    // It acquires the tokens the groups need beyond that itself, all or nothing.
    StatusOr<int> submit_subtasks_from_groups(const std::shared_ptr<TabletParallelCompactionState>& state_ptr,
                                              std::vector<SubtaskGroup> groups, bool force_base_compaction,
                                              ThreadPool* thread_pool, const AcquireTokenFunc& acquire_token,
                                              const ReleaseTokenFunc& release_token,
                                              const ReturnTokenFunc& return_token, int* submitted_out = nullptr,
                                              int32_t reserved_tokens = 0);

    // Execute a single subtask for large rowset split (segment range mode)
    void execute_subtask_segment_range(int64_t tablet_id, int64_t txn_id, int32_t subtask_id,
                                       const RowsetPtr& input_rowset, uint32_t large_rowset_id, int32_t segment_start,
                                       int32_t segment_end, int64_t version, bool force_base_compaction,
                                       const ReleaseTokenFunc& release_token);

    // Execute a single subtask for range split (sort key range mode)
    void execute_subtask_range_split(int64_t tablet_id, int64_t txn_id, int32_t subtask_id,
                                     std::vector<RowsetPtr> all_rowsets, const VariantTuple& range_lower,
                                     const VariantTuple& range_upper, bool lower_inclusive, bool upper_inclusive,
                                     bool is_first_range, bool is_last_range, int64_t version,
                                     bool force_base_compaction, const ReleaseTokenFunc& release_token);

    // Generate state key from tablet_id and txn_id
    static std::string make_state_key(int64_t tablet_id, int64_t txn_id) {
        return std::to_string(tablet_id) + "_" + std::to_string(txn_id);
    }

    // ================================================================================
    // Helper structures and functions for split_rowsets_into_groups
    // ================================================================================

    // Statistics about rowsets for planning parallel compaction
    struct RowsetStats {
        int64_t total_bytes = 0;
        int64_t total_segments = 0;
        bool has_delete_predicate = false;
    };

    // Configuration for grouping algorithm
    struct GroupingConfig {
        int32_t num_subtasks = 1;
        int64_t target_bytes_per_subtask = 0;
        size_t target_rowsets_per_subtask = 2;
        bool skip_excess_data = false;
        // Maximum segments per subtask for non-PK tables to avoid partial compaction.
        // Only applies when enable_lake_compaction_use_partial_segments is true.
        // 0 means no limit.
        int64_t max_segments_per_subtask = 0;
    };

    // Check if a group is valid for compaction
    static bool _is_group_valid_for_compaction(const std::vector<RowsetPtr>& group);

    // Filter out large non-overlapped rowsets that don't need compaction
    static std::vector<RowsetPtr> _filter_compactable_rowsets(int64_t tablet_id, std::vector<RowsetPtr> all_rowsets);

    // Calculate statistics about rowsets
    static RowsetStats _calculate_rowset_stats(const std::vector<RowsetPtr>& rowsets);

    // Calculate optimal grouping configuration
    static GroupingConfig _calculate_grouping_config(int64_t tablet_id, const std::vector<RowsetPtr>& rowsets,
                                                     const RowsetStats& stats, int32_t max_parallel, int64_t max_bytes);

    // Group rowsets into subtasks based on the configuration
    static std::vector<std::vector<RowsetPtr>> _group_rowsets_into_subtasks(int64_t tablet_id,
                                                                            std::vector<RowsetPtr> all_rowsets,
                                                                            const GroupingConfig& config,
                                                                            int64_t max_bytes, bool is_pk_table);

    // Filter out invalid groups that cannot be compacted
    static std::vector<std::vector<RowsetPtr>> _filter_invalid_groups(int64_t tablet_id,
                                                                      std::vector<std::vector<RowsetPtr>> groups);

    // ================================================================================
    // Large rowset split related functions (all table types)
    // ================================================================================

    // Check if a rowset should be split into multiple subtasks
    // Criteria: data_size >= 2 * lake_compaction_max_rowset_size AND
    //           data_size > max_bytes_per_subtask AND
    //           segments_size >= 4 AND is_overlapped
    static bool _is_large_rowset_for_split(const RowsetPtr& rowset, int64_t max_bytes_per_subtask);

    // Split a large rowset into multiple SubtaskGroups based on segment data size.
    // Each group contains a segment range [start, end) with approximate target_bytes_per_subtask.
    // If max_subtasks > 0 and the rowset would need more subtasks than max_subtasks,
    // it caps the split to max_subtasks (allowing each subtask to exceed target_bytes_per_subtask).
    // This ensures the large rowset split is always complete and avoids data loss.
    // Note: max_subtasks should be >= 2 for meaningful splitting; the caller should skip
    // splitting if only 1 slot is available.
    static std::vector<SubtaskGroup> _split_large_rowset(const RowsetPtr& rowset, int64_t target_bytes_per_subtask,
                                                         int32_t max_subtasks = 0);

    // Group small rowsets into SubtaskGroups
    // Each group contains multiple complete rowsets with total size <= target_bytes_per_subtask
    // For non-PK tables the rowsets of a group are also adjacent in the tablet metadata
    static std::vector<SubtaskGroup> _group_small_rowsets(std::vector<RowsetPtr> rowsets,
                                                          int64_t target_bytes_per_subtask, bool is_pk_table);

    // Create SubtaskGroups from selected rowsets (main entry for all table types)
    // This handles both large rowset splitting and small rowset grouping
    std::vector<SubtaskGroup> _create_subtask_groups(int64_t tablet_id, std::vector<RowsetPtr> rowsets,
                                                     int32_t max_parallel, int64_t max_bytes_per_subtask,
                                                     bool is_pk_table);

    // UNSHARE must rewrite every selected shared rowset atomically. This planner
    // partitions the physical rowset/segment work without using sort-key ranges and
    // never drops an input merely because a one-rowset group is normally compacted.
    std::vector<SubtaskGroup> _create_unshare_subtask_groups(int64_t tablet_id, const std::vector<RowsetPtr>& rowsets,
                                                             int32_t max_parallel, int64_t max_bytes_per_subtask);

    static Status _validate_unshare_group_coverage(const std::vector<RowsetPtr>& rowsets,
                                                   const std::vector<SubtaskGroup>& groups);

    // Merge multiple subtask LCRM files into a single LCRM file for the merged compaction.
    // This enables the light publish path (SST ingestion) for large rowset split compaction.
    Status _merge_subtask_lcrm_files(int64_t tablet_id, int64_t txn_id, const std::vector<FileMetaPB>& lcrm_files,
                                     const std::vector<int64_t>& num_rows_per_subtask,
                                     TxnLogPB_OpCompaction* merged_compaction);

    // ================================================================================
    // Range split related functions
    // ================================================================================

    // Check if range split is applicable for the given rowsets.
    // All segments must have sort_key_min/max metadata, and no rowset may be in partial segments compaction.
    static bool _can_use_range_split(const std::vector<RowsetPtr>& rowsets);

    // Whether _create_subtask_groups() would plan |rowsets| as a range split. That plan samples the sort keys
    // of the input segments, the only planning step that reads segment files; this check reads metadata only.
    static bool _plans_range_split(const std::vector<RowsetPtr>& rowsets, int32_t max_parallel,
                                   int64_t max_bytes_per_subtask);

    // Collect sort key bounds from all segments across all rowsets.
    // Returns SegmentSplitInfo (defined in tablet_splitter.h) for each segment.
    //
    // Each segment's sort key is also sampled through SegmentSplitInfo::load_samples, which turns
    // it from one coarse [min, max] range into a run of sub-segments with known row counts -- that
    // is what lets the boundaries below divide an overlapping set of rowsets evenly. Sampling only
    // ever ADDS precision: a segment whose file fails to load, whose LoadedSegment is null
    // (skipped/ignored/lost), or whose schema does not resolve degrades to its coarse [min, max]
    // range rather than failing the split.
    //
    // |split_width| scales the per-segment sample budget and must be the width the caller can
    // actually produce, NOT its max_parallel: the budget is 32 samples per unit of width, so a
    // width taken from a user-set table property buys page reads for splits that will never happen
    // (see _create_range_split_groups). It must also be >= 2, or the budget is all zeroes.
    //
    // Unlike tablet_splitter's build_segments_from_rowsets, the tuples returned here are NOT
    // projected onto the tablet's current sort key: they stay in each segment's own key space,
    // which is what the compaction subtasks then seek with. Both paths now enter the sampler
    // through the same load_samples, but only the split path, which persists its boundaries as
    // tablet ranges, has to lift them.
    static StatusOr<std::vector<SegmentSplitInfo>> _collect_segment_key_bounds(const std::vector<RowsetPtr>& rowsets,
                                                                               int64_t split_width);

    // Create SubtaskGroups using range split strategy.
    // Uses calculate_range_split_boundaries() from tablet_splitter to calculate boundaries.
    std::vector<SubtaskGroup> _create_range_split_groups(int64_t tablet_id, const std::vector<RowsetPtr>& rowsets,
                                                         int32_t max_parallel, int64_t max_bytes_per_subtask);

    // Convert VariantTuple to OlapTuple for TabletReaderParams.
    static OlapTuple _variant_tuple_to_olap_tuple(const VariantTuple& vt);

    // Test access to private methods
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_can_use_range_split);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_collect_segment_key_bounds);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_variant_tuple_to_olap_tuple);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_range_split_groups);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_group_small_rowsets_basic);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_small_groups_do_not_cross_a_split_rowset_for_non_pk);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_group_small_rowsets_empty);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_group_small_rowsets_single_large);
    FRIEND_TEST(TabletParallelCompactionManagerLargeRowsetTest, test_is_large_rowset_next_compaction_offset);
    FRIEND_TEST(TabletParallelCompactionManagerLargeRowsetTest, test_split_large_rowset_merge_with_previous);
    FRIEND_TEST(TabletParallelCompactionManagerLargeRowsetTest, test_split_large_rowset_too_few_segments);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_range_split_groups_error_paths);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_range_split_vlog_paths);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_parallel_tasks_range_split);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_unshare_groups_cover_all_segments);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_unshare_groups_degenerate_inputs);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_unshare_groups_pack_whole_rowsets);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_create_unshare_groups_mixed_part_counts);
    FRIEND_TEST(TabletParallelCompactionManagerTest, test_validate_unshare_coverage_rejects_a_missing_rowset);
    FRIEND_TEST(TabletParallelCompactionManagerTest, subtask_count_stays_at_the_target_for_this_fixture);
    FRIEND_TEST(TabletParallelCompactionManagerTest, range_split_subtasks_are_balanced_with_sampling);
    FRIEND_TEST(TabletParallelCompactionManagerTest, requested_width_is_floored_at_two);
    FRIEND_TEST(TabletParallelCompactionManagerTest, requested_width_tracks_the_achievable_width);

    TabletManager* _tablet_mgr;

    // State map: key = tablet_id_txn_id
    // Using shared_ptr to allow safe access from on_subtask_complete even if cleanup_tablet
    // concurrently removes the state from the map.
    std::unordered_map<std::string, std::shared_ptr<TabletParallelCompactionState>> _tablet_states;
    mutable std::mutex _states_mutex;

    // Metrics
    std::atomic<int64_t> _running_subtasks{0};
    std::atomic<int64_t> _completed_subtasks{0};
};

} // namespace starrocks::lake
