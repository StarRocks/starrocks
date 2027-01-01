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

#include "storage/lake/tablet_parallel_compaction_manager.h"

#include <fmt/format.h>

#include <algorithm>
#include <ctime>
#include <sstream>
#include <utility>

#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "column/datum_convert.h"
#include "column/schema.h"
#include "common/config_compaction_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/logging.h"
#include "common/thread/threadpool.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/lake_types.pb.h"
#include "gutil/strings/join.h"
#include "gutil/strings/substitute.h"
#include "storage/chunk_helper.h"
#include "storage/lake/compaction_policy.h"
#include "storage/lake/compaction_scheduler.h"
#include "storage/lake/compaction_task.h"
#include "storage/lake/filenames.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/memtable_flush_executor.h"
#include "storage/rows_mapper.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_file_info.h"
#include "storage/sort_key_bounds.h"
#include "storage/sort_key_sampler.h"
#include "storage/storage_engine.h"
#include "storage/tablet_schema.h"

namespace starrocks::lake {

// ================================================================================
// Helper functions for split_rowsets_into_groups
// ================================================================================

// Check if a group is valid for compaction.
// A group is valid if:
// - It has >= 2 rowsets (can merge multiple rowsets), OR
// - It has 1 overlapped rowset with >= 2 segments (can merge internal segments)
bool TabletParallelCompactionManager::_is_group_valid_for_compaction(const std::vector<RowsetPtr>& group) {
    if (group.size() >= 2) {
        return true;
    }
    if (group.size() == 1) {
        const auto& meta = group[0]->metadata();
        return meta.overlapped() && meta.segment_metas_size() >= 2;
    }
    return false;
}

// Filter out large non-overlapped rowsets that don't need compaction.
// Returns the compactable rowsets and logs the skipped ones.
// Uses lake_compaction_max_rowset_size for filtering large rowsets.
std::vector<RowsetPtr> TabletParallelCompactionManager::_filter_compactable_rowsets(
        int64_t tablet_id, std::vector<RowsetPtr> all_rowsets) {
    std::vector<RowsetPtr> compactable_rowsets;
    std::vector<RowsetPtr> skipped_large_rowsets;
    int64_t max_rowset_size = config::lake_compaction_max_rowset_size;

    for (auto& r : all_rowsets) {
        const auto& meta = r->metadata();
        // A rowset is considered "already well-compacted" if:
        // 1. It's non-overlapped (segments don't overlap with each other)
        // 2. Its size >= lake_compaction_max_rowset_size (already large enough)
        // 3. It has no delete predicate (if it has delete, it needs to be processed)
        bool is_large_non_overlapped =
                !meta.overlapped() && r->data_size() >= max_rowset_size && !meta.has_delete_predicate();
        if (is_large_non_overlapped) {
            skipped_large_rowsets.push_back(std::move(r));
        } else {
            compactable_rowsets.push_back(std::move(r));
        }
    }

    if (!skipped_large_rowsets.empty()) {
        std::vector<uint32_t> skipped_ids;
        int64_t skipped_bytes = 0;
        for (const auto& r : skipped_large_rowsets) {
            skipped_ids.push_back(r->id());
            skipped_bytes += r->data_size();
        }
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " skipped " << skipped_large_rowsets.size()
                << " large non-overlapped rowsets (" << skipped_bytes << " bytes) that don't need compaction, ids=["
                << JoinInts(skipped_ids, ",") << "]";
    }

    return compactable_rowsets;
}

// Calculate statistics about rowsets
TabletParallelCompactionManager::RowsetStats TabletParallelCompactionManager::_calculate_rowset_stats(
        const std::vector<RowsetPtr>& rowsets) {
    RowsetStats stats;
    for (const auto& r : rowsets) {
        const auto& meta = r->metadata();
        stats.total_bytes += r->data_size();
        if (meta.has_delete_predicate()) {
            stats.has_delete_predicate = true;
        }
        // Count effective segments
        if (meta.overlapped()) {
            stats.total_segments += std::max(1, meta.segment_metas_size());
        } else {
            stats.total_segments += 1;
        }
    }
    return stats;
}

// Calculate optimal number of subtasks
TabletParallelCompactionManager::GroupingConfig TabletParallelCompactionManager::_calculate_grouping_config(
        int64_t tablet_id, const std::vector<RowsetPtr>& rowsets, const RowsetStats& stats, int32_t max_parallel,
        int64_t max_bytes) {
    GroupingConfig config;

    // Key constraint: each subtask should have at least 2 segments to be meaningful.
    // So max possible subtasks = total_segments / 2
    int32_t max_subtasks_by_segments = static_cast<int32_t>(stats.total_segments / 2);
    int32_t num_subtasks_by_bytes = static_cast<int32_t>((stats.total_bytes + max_bytes - 1) / max_bytes);

    // Take the minimum of: bytes-based count, max_parallel, and segments-based count
    config.num_subtasks = std::min({num_subtasks_by_bytes, max_parallel, max_subtasks_by_segments});
    config.num_subtasks = std::max(config.num_subtasks, 1);

    // Check if we need to skip some data due to limits
    config.skip_excess_data = num_subtasks_by_bytes > config.num_subtasks;
    if (config.skip_excess_data) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id
                << " data exceeds capacity, will skip excess data for later compaction"
                << ", num_subtasks=" << config.num_subtasks << ", would need by bytes=" << num_subtasks_by_bytes
                << ", max_parallel=" << max_parallel << ", max_by_segments=" << max_subtasks_by_segments;
    }

    // Calculate target bytes per subtask for even distribution
    int64_t processable_bytes =
            config.skip_excess_data ? (static_cast<int64_t>(config.num_subtasks) * max_bytes) : stats.total_bytes;
    config.target_bytes_per_subtask = processable_bytes / config.num_subtasks;

    // Calculate target rowsets per subtask for balanced distribution
    config.target_rowsets_per_subtask = std::max(static_cast<size_t>(2), rowsets.size() / config.num_subtasks);

    // For non-PK tables, if partial segments compaction is enabled, limit segments per subtask
    // to avoid triggering partial compaction within each subtask.
    // This ensures each subtask can be applied atomically without segment-level splitting.
    if (config::enable_lake_compaction_use_partial_segments) {
        config.max_segments_per_subtask = config::max_cumulative_compaction_num_singleton_deltas;
    }

    VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " planning " << config.num_subtasks
            << " subtasks with target_bytes_per_subtask=" << config.target_bytes_per_subtask
            << " target_rowsets_per_subtask=" << config.target_rowsets_per_subtask
            << " max_segments_per_subtask=" << config.max_segments_per_subtask
            << " (processable_bytes=" << processable_bytes << ")";

    return config;
}

// Group rowsets into subtasks based on the configuration.
// Returns groups of rowsets, where each group will become a subtask.
std::vector<std::vector<RowsetPtr>> TabletParallelCompactionManager::_group_rowsets_into_subtasks(
        int64_t tablet_id, std::vector<RowsetPtr> all_rowsets, const GroupingConfig& config, int64_t max_bytes,
        bool is_pk_table) {
    std::vector<std::vector<RowsetPtr>> valid_groups;
    std::vector<RowsetPtr> current_group;
    int64_t current_bytes = 0;
    int64_t current_segments = 0; // Track segments count for non-PK tables
    size_t skipped_rowsets = 0;
    int64_t skipped_bytes = 0;
    int32_t last_rowset_index = -1;

    // Helper lambda to get segment count for a rowset
    auto get_rowset_segments = [](const RowsetPtr& rowset) -> int64_t {
        const auto& meta = rowset->metadata();
        return std::max(1, meta.segment_metas_size());
    };

    for (size_t rowset_idx = 0; rowset_idx < all_rowsets.size(); rowset_idx++) {
        auto& rowset = all_rowsets[rowset_idx];
        int64_t rowset_bytes = rowset->data_size();
        int64_t rowset_segments = get_rowset_segments(rowset);
        int32_t current_rowset_index = rowset->index();

        // Check if we should skip this rowset due to capacity limits
        if (config.skip_excess_data) {
            // Case 1: We've already finalized all planned groups, skip remaining
            if (static_cast<int32_t>(valid_groups.size()) >= config.num_subtasks) {
                skipped_rowsets++;
                skipped_bytes += rowset_bytes;
                continue;
            }
            // Case 2: We're building the last group and adding would exceed max_bytes
            if (static_cast<int32_t>(valid_groups.size()) == config.num_subtasks - 1 && current_group.size() >= 2 &&
                current_bytes + rowset_bytes > max_bytes) {
                skipped_rowsets++;
                skipped_bytes += rowset_bytes;
                continue;
            }
        }

        // Check for adjacency gap (only for non-PK tables)
        bool has_adjacency_gap = false;
        if (!is_pk_table) {
            has_adjacency_gap =
                    !current_group.empty() && last_rowset_index >= 0 && (current_rowset_index - last_rowset_index) > 1;
        }

        // Determine if we should start a new group
        size_t remaining_rowsets = all_rowsets.size() - rowset_idx;
        bool has_enough_remaining = remaining_rowsets >= 1;
        bool current_group_valid = _is_group_valid_for_compaction(current_group);
        // For PK tables: use greedy strategy - fill up current group to max_bytes before starting new one
        // For non-PK tables: use balanced strategy - distribute evenly using target_bytes_per_subtask
        int64_t bytes_threshold = is_pk_table ? max_bytes : config.target_bytes_per_subtask;
        bool would_exceed_target = current_bytes + rowset_bytes > bytes_threshold;
        bool can_create_more_groups = static_cast<int32_t>(valid_groups.size()) < config.num_subtasks - 1;

        bool should_start_new_group = !current_group.empty() && current_group_valid && would_exceed_target &&
                                      can_create_more_groups && has_enough_remaining;

        // Force new group on adjacency gap
        if (has_adjacency_gap && !current_group.empty()) {
            should_start_new_group = true;
        }

        // For non-PK tables: check if adding this rowset would exceed segment limit.
        // This avoids triggering partial compaction within each subtask.
        // Note: Only force new group if current group already has content and is valid.
        bool would_exceed_segments = false;
        if (!is_pk_table && config.max_segments_per_subtask > 0 && !current_group.empty()) {
            would_exceed_segments = (current_segments + rowset_segments > config.max_segments_per_subtask);
            if (would_exceed_segments && current_group_valid && can_create_more_groups && has_enough_remaining) {
                should_start_new_group = true;
            }
        }

        if (should_start_new_group) {
            std::vector<uint32_t> group_ids;
            group_ids.reserve(current_group.size());
            for (const auto& r : current_group) {
                group_ids.push_back(r->id());
            }
            std::string reason =
                    has_adjacency_gap ? " (adjacency gap)" : would_exceed_segments ? " (segment limit)" : "";
            VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " group " << valid_groups.size() << ": "
                    << current_group.size() << " rowsets, " << current_bytes << " bytes, " << current_segments
                    << " segments, ids=[" << JoinInts(group_ids, ",") << "]" << reason;

            valid_groups.push_back(std::move(current_group));
            current_group.clear();
            current_bytes = 0;
            current_segments = 0;
        }

        current_group.push_back(std::move(rowset));
        current_bytes += rowset_bytes;
        current_segments += rowset_segments;
        last_rowset_index = current_rowset_index;
    }

    // Add the last group if not empty
    if (!current_group.empty()) {
        std::vector<uint32_t> group_ids;
        group_ids.reserve(current_group.size());
        for (const auto& r : current_group) {
            group_ids.push_back(r->id());
        }
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " group " << valid_groups.size() << ": "
                << current_group.size() << " rowsets, " << current_bytes << " bytes, " << current_segments
                << " segments, ids=[" << JoinInts(group_ids, ",") << "]";
        valid_groups.push_back(std::move(current_group));
    }

    if (skipped_rowsets > 0) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " skipped " << skipped_rowsets << " rowsets ("
                << skipped_bytes << " bytes) for later compaction due to capacity limit";
    }

    return valid_groups;
}

// Filter out invalid groups that cannot be compacted.
// Single-rowset groups are only valid if they are overlapped with multiple segments.
std::vector<std::vector<RowsetPtr>> TabletParallelCompactionManager::_filter_invalid_groups(
        int64_t tablet_id, std::vector<std::vector<RowsetPtr>> groups) {
    std::vector<std::vector<RowsetPtr>> filtered_groups;
    std::vector<uint32_t> discarded_rowset_ids;

    for (auto& group : groups) {
        if (group.size() >= 2) {
            filtered_groups.push_back(std::move(group));
        } else if (group.size() == 1) {
            const auto& rowset = group[0];
            const auto& meta = rowset->metadata();
            // An overlapped rowset with multiple segments can be compacted to merge its segments
            bool can_compact_alone = meta.overlapped() && meta.segment_metas_size() >= 2;
            if (can_compact_alone) {
                filtered_groups.push_back(std::move(group));
                VLOG(1) << "Parallel compaction: tablet=" << tablet_id
                        << " keeping single overlapped rowset (id=" << rowset->id()
                        << ", segments=" << meta.segment_metas_size() << ") as valid group";
            } else {
                discarded_rowset_ids.push_back(rowset->id());
            }
        }
    }

    if (!discarded_rowset_ids.empty()) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " discarded " << discarded_rowset_ids.size()
                << " single non-overlapped rowset groups (ids=[" << JoinInts(discarded_rowset_ids, ",")
                << "]) due to adjacency gaps, will be processed in next compaction cycle";
    }

    return filtered_groups;
}

TabletParallelCompactionManager::TabletParallelCompactionManager(TabletManager* tablet_mgr) : _tablet_mgr(tablet_mgr) {}

TabletParallelCompactionManager::~TabletParallelCompactionManager() = default;

StatusOr<std::vector<RowsetPtr>> TabletParallelCompactionManager::pick_rowsets_for_compaction(
        int64_t tablet_id, int64_t txn_id, int64_t version, bool force_base_compaction, bool is_unshare,
        bool allow_base_compaction, bool* is_base_compaction) {
    // Get tablet metadata
    ASSIGN_OR_RETURN(auto tablet, _tablet_mgr->get_tablet(tablet_id, version));
    const auto& metadata = tablet.metadata();
    if (!metadata) {
        return Status::NotFound(strings::Substitute("Tablet metadata not found: tablet_id=$0, txn_id=$1, version=$2",
                                                    tablet_id, txn_id, version));
    }

    // Log metadata details for debugging duplicate compaction issues
    std::vector<uint32_t> first_rowset_ids;
    int count = std::min(10, metadata->rowsets_size());
    first_rowset_ids.reserve(count);
    for (int i = 0; i < count; i++) {
        first_rowset_ids.push_back(metadata->rowsets(i).id());
    }
    VLOG(1) << "Parallel compaction pick_rowsets: tablet=" << tablet_id << " version=" << version
            << " metadata_rowsets_size=" << metadata->rowsets_size() << " next_rowset_id=" << metadata->next_rowset_id()
            << " first_10_rowset_ids=[" << JoinInts(first_rowset_ids, ",") << "]";

    // Get all rowsets to compact using standard pick_rowsets()
    ASSIGN_OR_RETURN(auto policy, CompactionPolicy::create(_tablet_mgr, metadata, force_base_compaction, is_unshare,
                                                           allow_base_compaction));
    auto all_rowsets_or = policy->pick_rowsets();
    if (!all_rowsets_or.ok() || all_rowsets_or.value().empty()) {
        return Status::NotFound(strings::Substitute(
                "No rowsets to compact: tablet_id=$0, txn_id=$1, version=$2, force_base_compaction=$3, "
                "pick_rowsets_status=$4",
                tablet_id, txn_id, version, force_base_compaction,
                all_rowsets_or.ok() ? "OK(empty)" : all_rowsets_or.status().to_string()));
    }

    *is_base_compaction = policy->picked_base_compaction();
    return std::move(all_rowsets_or.value());
}

std::vector<std::vector<RowsetPtr>> TabletParallelCompactionManager::split_rowsets_into_groups(
        int64_t tablet_id, std::vector<RowsetPtr> all_rowsets, int32_t max_parallel, int64_t max_bytes,
        bool is_pk_table) {
    // Step 1: Sort rowsets by their index in metadata to ensure adjacency when grouped.
    // This is critical because pick_rowsets() may return rowsets sorted by compaction score,
    // not by their position in metadata.
    std::sort(all_rowsets.begin(), all_rowsets.end(),
              [](const RowsetPtr& a, const RowsetPtr& b) { return a->index() < b->index(); });

    // Step 2: Filter out large non-overlapped rowsets that don't need compaction.
    all_rowsets = _filter_compactable_rowsets(tablet_id, std::move(all_rowsets));
    if (all_rowsets.empty()) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id
                << " all rowsets are large non-overlapped, no compaction needed";
        return {};
    }

    // Step 3: Calculate statistics about the rowsets.
    RowsetStats stats = _calculate_rowset_stats(all_rowsets);

    VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " total_rowsets=" << all_rowsets.size()
            << " total_segments=" << stats.total_segments << " total_bytes=" << stats.total_bytes
            << " max_bytes_per_subtask=" << max_bytes << " has_delete_predicate=" << stats.has_delete_predicate;

    // Step 4: Check early return conditions for falling back to normal compaction.
    // Conditions:
    // 1. Data size is small enough to fit in one subtask - no benefit from parallelism
    // 2. max_parallel is 1 (parallelism disabled)
    // 3. Has delete predicate (must be applied atomically)
    // 4. Not enough segments for meaningful parallel compaction (need at least 4 segments)
    constexpr int64_t kMinSegmentsForParallel = 4; // 2 subtasks * 2 segments each
    bool not_enough_segments = stats.total_segments < kMinSegmentsForParallel;

    if (stats.total_bytes <= max_bytes || max_parallel <= 1 || stats.has_delete_predicate || not_enough_segments) {
        std::vector<uint32_t> group_ids;
        group_ids.reserve(all_rowsets.size());
        for (const auto& r : all_rowsets) {
            group_ids.push_back(r->id());
        }
        std::string reason = stats.has_delete_predicate
                                     ? "has_delete_predicate"
                                     : (max_parallel <= 1)
                                               ? "max_parallel<=1"
                                               : not_enough_segments ? "not_enough_segments" : "data_size_small";
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " fallback to normal compaction (" << reason
                << "): " << all_rowsets.size() << " rowsets, " << stats.total_segments << " segments, "
                << stats.total_bytes << " bytes, ids=[" << JoinInts(group_ids, ",") << "]";
        return {};
    }

    // Step 5: Calculate grouping configuration (number of subtasks, target bytes, etc.)
    GroupingConfig config = _calculate_grouping_config(tablet_id, all_rowsets, stats, max_parallel, max_bytes);

    // Step 6: Group rowsets into subtasks.
    std::vector<std::vector<RowsetPtr>> groups =
            _group_rowsets_into_subtasks(tablet_id, std::move(all_rowsets), config, max_bytes, is_pk_table);

    // Step 7: Filter out invalid groups (single non-overlapped rowsets).
    std::vector<std::vector<RowsetPtr>> filtered_groups = _filter_invalid_groups(tablet_id, std::move(groups));

    // Log if only 1 valid group remains.
    if (filtered_groups.size() == 1) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id
                << " only 1 valid group after filtering, using single group mode";
    }

    return filtered_groups;
}

StatusOr<std::shared_ptr<TabletParallelCompactionState>>
TabletParallelCompactionManager::create_and_register_tablet_state(int64_t tablet_id, int64_t txn_id, int64_t version,
                                                                  int32_t max_parallel, int64_t max_bytes,
                                                                  bool is_unshare,
                                                                  std::shared_ptr<CompactionTaskCallback> callback,
                                                                  const ReleaseTokenFunc& release_token) {
    std::string state_key = make_state_key(tablet_id, txn_id);
    std::lock_guard<std::mutex> lock(_states_mutex);

    auto it = _tablet_states.find(state_key);
    if (it != _tablet_states.end()) {
        return Status::AlreadyExist(
                strings::Substitute("Parallel compaction already exists: tablet_id=$0, txn_id=$1, version=$2, "
                                    "existing_version=$3, existing_running_subtasks=$4, existing_completed_subtasks=$5",
                                    tablet_id, txn_id, version, it->second->version,
                                    it->second->running_subtasks.size(), it->second->completed_subtasks.size()));
    }

    auto state = std::make_shared<TabletParallelCompactionState>();
    state->tablet_id = tablet_id;
    state->txn_id = txn_id;
    state->version = version;
    state->is_unshare = is_unshare;
    state->max_parallel = max_parallel;
    state->max_bytes_per_subtask = max_bytes;
    state->callback = std::move(callback);
    state->release_token = release_token;
    _tablet_states[state_key] = state;

    return state;
}

StatusOr<int> TabletParallelCompactionManager::submit_subtasks(
        const std::shared_ptr<TabletParallelCompactionState>& state_ptr, std::vector<std::vector<RowsetPtr>> groups,
        bool force_base_compaction, ThreadPool* thread_pool, const AcquireTokenFunc& acquire_token,
        const ReleaseTokenFunc& release_token) {
    int64_t tablet_id = state_ptr->tablet_id;
    int64_t txn_id = state_ptr->txn_id;
    int64_t version = state_ptr->version;
    int32_t max_parallel = state_ptr->max_parallel;

    int subtasks_created = 0;
    int submitted_rowsets_count = 0;
    int64_t submitted_bytes = 0;

    for (size_t group_idx = 0; group_idx < groups.size(); group_idx++) {
        auto& rowsets = groups[group_idx];

        // Collect rowset IDs and calculate input bytes
        std::vector<uint32_t> rowset_ids;
        int64_t input_bytes = 0;
        for (const auto& rowset : rowsets) {
            rowset_ids.push_back(rowset->id());
            input_bytes += rowset->data_size();
        }
        submitted_rowsets_count += rowset_ids.size();
        submitted_bytes += input_bytes;

        int32_t subtask_id = static_cast<int32_t>(group_idx);

        // Mark rowsets as compacting and create subtask info
        {
            std::lock_guard<std::mutex> lock(state_ptr->mutex);
            mark_rowsets_compacting(state_ptr.get(), rowset_ids);

            SubtaskInfo info;
            info.subtask_id = subtask_id;
            info.input_rowset_ids = rowset_ids;
            info.input_bytes = input_bytes;
            info.start_time = ::time(nullptr);
            info.enqueue_time_ns = MonotonicNanos();
            state_ptr->running_subtasks[subtask_id] = std::move(info);
            state_ptr->total_subtasks_created++;
        }

        _running_subtasks++;

        // Acquire limiter token before submitting
        if (!acquire_token()) {
            LOG(WARNING) << "Parallel compaction: failed to acquire limiter token for subtask " << subtask_id
                         << " tablet " << tablet_id << ", will skip remaining groups";
            // Failed to acquire token, revert state changes
            {
                std::lock_guard<std::mutex> lock(state_ptr->mutex);
                unmark_rowsets_compacting(state_ptr.get(), rowset_ids);
                state_ptr->running_subtasks.erase(subtask_id);
                state_ptr->total_subtasks_created--;
            }
            _running_subtasks--;

            if (subtasks_created == 0) {
                cleanup_tablet(tablet_id, txn_id);
                return Status::ResourceBusy(strings::Substitute(
                        "Failed to acquire limiter token for parallel compaction: tablet_id=$0, txn_id=$1, "
                        "version=$2, subtask_id=$3, total_groups=$4, max_parallel=$5",
                        tablet_id, txn_id, version, subtask_id, groups.size(), max_parallel));
            }
            break;
        }

        // Submit task to thread pool
        auto submit_st = thread_pool->submit_func([this, tablet_id, txn_id, subtask_id, rowsets = std::move(rowsets),
                                                   version, force_base_compaction, release_token]() mutable {
            execute_subtask(tablet_id, txn_id, subtask_id, std::move(rowsets), version, force_base_compaction,
                            release_token);
        });

        if (!submit_st.ok()) {
            LOG(WARNING) << "Parallel compaction: failed to submit subtask " << subtask_id << " for tablet "
                         << tablet_id << ": " << submit_st;
            // Failed to submit, revert state changes and release token
            {
                std::lock_guard<std::mutex> lock(state_ptr->mutex);
                unmark_rowsets_compacting(state_ptr.get(), rowset_ids);
                state_ptr->running_subtasks.erase(subtask_id);
                state_ptr->total_subtasks_created--;
            }
            _running_subtasks--;
            release_token(false);

            if (subtasks_created == 0) {
                cleanup_tablet(tablet_id, txn_id);
                return submit_st;
            }
            break;
        }

        subtasks_created++;

        VLOG(1) << "Parallel compaction: created subtask " << subtask_id << " for tablet " << tablet_id
                << ", txn_id=" << txn_id << ", rowsets=" << rowset_ids.size() << " (ids: " << JoinInts(rowset_ids, ",")
                << "), input_bytes=" << input_bytes;
    }

    if (subtasks_created == 0) {
        cleanup_tablet(tablet_id, txn_id);
        // Note: Cannot calculate total_rowsets/total_bytes here because groups elements may have been
        // moved into lambdas during the loop. This edge case should rarely happen since we return
        // immediately when subtask creation fails on the first group.
        return Status::NotFound(strings::Substitute(
                "Failed to create any subtask for parallel compaction: tablet_id=$0, txn_id=$1, version=$2, "
                "total_groups=$3, max_parallel=$4",
                tablet_id, txn_id, version, groups.size(), max_parallel));
    }

    VLOG(1) << "Parallel compaction: successfully created " << subtasks_created << " subtasks for tablet " << tablet_id
            << ", txn_id=" << txn_id << ", total_rowsets=" << submitted_rowsets_count
            << ", total_bytes=" << submitted_bytes;

    return subtasks_created;
}

// ================================================================================
// create_parallel_tasks - Create parallel compaction subtasks
// ================================================================================
//
// Purpose:
// --------
// Split a single tablet's compaction work into multiple subtasks that execute in parallel,
// accelerating the compaction process for large data volumes. Each subtask processes an
// independent group of rowsets, and results are merged at the end.
//
// Strategy:
// ---------
// 1. Rowset Selection: Use standard CompactionPolicy to select rowsets for compaction.
//
// 2. Grouping Strategy: Divide rowsets into groups based on max_bytes_per_subtask.
//    - Maximum number of groups is limited by max_parallel.
//    - If data volume exceeds max_parallel * max_bytes_per_subtask, excess rowsets are
//      skipped and left for the next compaction cycle.
//    - For small data volumes, falls back to single-task mode.
//    - Load Balancing: Calculates target_bytes_per_subtask = total_bytes / num_subtasks
//      to distribute data evenly across subtasks.
//      (Note: Rowsets are assigned in order and cannot be split, so balancing is best-effort)
//
// 3. Concurrent Execution: Each subtask executes compaction independently, generating
//    its own segments and rows_mapper files.
//
// 4. Result Merging: After all subtasks complete, merge TxnLogs (segments, statistics, etc.)
//    and execute SST compaction once.
//
// Partial Failure Handling:
// -------------------------
// - Subtasks execute independently; one failure does not interrupt others.
// - The tablet is marked as failed ONLY if ALL subtasks fail.
// - As long as at least one subtask succeeds, the tablet is considered (partially) successful
//   and can be published.
// - Merging strategy for successful subtasks:
//     * PK tables: Merge results from all successful subtasks (non-consecutive allowed)
//     * Non-PK tables: Merge only the longest consecutive sequence of successful subtasks
//       Example: [✓, ✗, ✓, ✓, ✓] → only use subtasks 2,3,4 (longest consecutive run of 3)
// - Rowsets from failed subtasks are not included in the merged TxnLog and will be
//   reprocessed in the next compaction cycle.
//
// ================================================================================
StatusOr<int> TabletParallelCompactionManager::create_parallel_tasks(
        int64_t tablet_id, int64_t txn_id, int64_t version, const TabletParallelConfig& config,
        std::shared_ptr<CompactionTaskCallback> callback, bool force_base_compaction, ThreadPool* thread_pool,
        const AcquireTokenFunc& acquire_token, const ReleaseTokenFunc& release_token, bool is_unshare,
        int64_t handoff_in_queue_time_sec, int64_t handoff_queue_wait_ns, const ReturnTokenFunc& return_token,
        bool allow_base_compaction) {
    // Planning reads as this compaction: the tablet metadata, and the footers and data pages range-split sampling
    // opens (_collect_segment_key_bounds). The subtasks carry their own context.
    ScopedRemoteReadContext remote_read_scope(
            RemoteReadContext::for_background(RemoteReadContext::Workload::COMPACTION, static_cast<uint64_t>(txn_id)));
    // Validate configuration
    // max_parallel comes from table property (via FE)
    // max_bytes comes from BE config if FE passes 0
    int32_t max_parallel = config.max_parallel_per_tablet();
    int64_t max_bytes = config.max_bytes_per_subtask();

    // If FE doesn't specify max_bytes (passes 0), use BE config
    if (max_bytes <= 0) {
        max_bytes = starrocks::config::lake_compaction_max_bytes_per_subtask;
    }

    if (max_parallel <= 0 || max_bytes <= 0) {
        return Status::InvalidArgument(
                strings::Substitute("Invalid parallel compaction configuration: tablet_id=$0, txn_id=$1, version=$2, "
                                    "max_parallel=$3, max_bytes=$4, force_base_compaction=$5",
                                    tablet_id, txn_id, version, max_parallel, max_bytes, force_base_compaction));
    }

    VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " txn=" << txn_id << " version=" << version
            << " max_parallel=" << max_parallel << " max_bytes=" << max_bytes;

    // Get tablet metadata to check if it's a PK table
    ASSIGN_OR_RETURN(auto tablet, _tablet_mgr->get_tablet(tablet_id, version));
    const auto& metadata = tablet.metadata();
    bool is_pk_table = metadata->schema().keys_type() == PRIMARY_KEYS;
    ASSIGN_OR_RETURN(is_unshare, CompactionPolicy::runs_as_unshare(*metadata, is_unshare, force_base_compaction));

    // Parallel compaction supports PK tables unconditionally, and non-PK tables only with the
    // size-tiered compaction strategy (no cumulative_point). For non-PK tables with the default
    // (base+cumulative) strategy, the cumulative_point calculation in parallel compaction is
    // complex and error-prone, so we fallback to normal compaction.
    if (!is_pk_table && !config::enable_size_tiered_compaction_strategy) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " txn=" << txn_id
                << " fallback to normal compaction because non-PK table with default compaction strategy";
        return 0;
    }

    // Step 1: Pick rowsets for compaction
    bool is_base_compaction = false;
    ASSIGN_OR_RETURN(auto all_rowsets,
                     pick_rowsets_for_compaction(tablet_id, txn_id, version, force_base_compaction, is_unshare,
                                                 allow_base_compaction, &is_base_compaction));
    size_t total_rowsets_count = all_rowsets.size();

    // Use the unified grouping algorithm that supports both large rowset splitting
    // and small rowset grouping. _split_large_rowset and execute_subtask_segment_range
    // are segment-based and do not depend on primary index, so this works for all table
    // types (PK, duplicate key, unique key, aggregate key).
    // Step 2: Create subtask groups (handles both large rowset split and small rowset grouping), and reserve
    // one limiter token for each.
    //
    // The subtasks have to be submitted all together (see submit_subtasks_from_groups()), so each needs its
    // token before the first one is submitted. That does not make the number of subtasks all or nothing,
    // though: a tablet that wanted five subtasks and found three tokens free is better off as three subtasks
    // than as a serial compaction, which is what giving the tokens back would make it. Only with fewer than
    // two tokens is there nothing to run in parallel. Before this, one other compaction on the node -- of a
    // statistics table, say -- was enough to turn every parallel compaction planned at the limiter's full
    // width into a serial one.
    //
    // A token reserved for a subtask that never ran goes back through `return_token`, which records no
    // outcome. Callers that supply none (tests) get the old behaviour of reporting it as a completion.
    const ReturnTokenFunc return_unused = return_token ? return_token : ReturnTokenFunc([&release_token]() {
        if (release_token) {
            release_token(false);
        }
    });
    int32_t reserved_tokens = 0;
    bool tokens_handed_over = false;
    DeferOp return_reserved_tokens([&] {
        if (tokens_handed_over) {
            return;
        }
        for (int32_t i = 0; i < reserved_tokens; i++) {
            return_unused();
        }
    });
    const auto too_few_tokens = [&](int32_t wanted) {
        return Status::ResourceBusy(
                strings::Substitute("Failed to acquire two limiter tokens: tablet_id=$0, txn_id=$1, acquired=$2, "
                                    "wanted=$3",
                                    tablet_id, txn_id, reserved_tokens, wanted));
    };

    // A range-split plan is the one plan that reads segment files: it samples the sort keys of its input.
    // Take the two tokens any parallel plan needs before paying for that, so that a tablet which cannot run
    // in parallel now is not sampled first. The other plans read metadata only and are made before any token
    // is taken, which keeps a tablet that is not split at all away from the limiter.
    if (!is_unshare && _plans_range_split(all_rowsets, max_parallel, max_bytes)) {
        while (reserved_tokens < 2 && acquire_token()) {
            reserved_tokens++;
        }
        if (reserved_tokens < 2) {
            return too_few_tokens(2);
        }
    }

    // |width| is the largest number of subtasks the plan may have. The plan is made for max_parallel first,
    // and again in step 3 if the limiter has fewer tokens free than that plan needs.
    auto plan_subtask_groups = [&](int32_t width) -> StatusOr<std::vector<SubtaskGroup>> {
        auto groups = is_unshare ? _create_unshare_subtask_groups(tablet_id, all_rowsets, width, max_bytes)
                                 : _create_subtask_groups(tablet_id, all_rowsets, width, max_bytes, is_pk_table);
        if (is_unshare && !groups.empty()) {
            RETURN_IF_ERROR(_validate_unshare_group_coverage(all_rowsets, groups));
        }
        return groups;
    };
    ASSIGN_OR_RETURN(auto subtask_groups, plan_subtask_groups(max_parallel));

    if (subtask_groups.empty()) {
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " txn=" << txn_id
                << " fallback to normal compaction, total_rowsets=" << total_rowsets_count;
        return 0;
    }

    VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " created " << subtask_groups.size()
            << " subtask groups from " << total_rowsets_count << " rowsets";

    // Step 3: Reserve the tokens the plan still needs, and plan again for the tokens obtained when the limiter
    // has fewer free than that.
    const auto planned_subtasks = static_cast<int32_t>(subtask_groups.size());
    while (reserved_tokens < planned_subtasks && acquire_token()) {
        reserved_tokens++;
    }
    if (reserved_tokens < planned_subtasks) {
        if (reserved_tokens < 2) {
            return too_few_tokens(planned_subtasks);
        }
        ASSIGN_OR_RETURN(subtask_groups, plan_subtask_groups(reserved_tokens));
        LOG(INFO) << "Parallel compaction: tablet=" << tablet_id << " txn=" << txn_id << " got " << reserved_tokens
                  << " of the " << planned_subtasks << " limiter tokens its plan needs and is planned again for "
                  << subtask_groups.size() << " subtasks";
        if (subtask_groups.empty()) {
            return 0;
        }
    }

    // Step 4: Create and register tablet state
    ASSIGN_OR_RETURN(auto state_ptr,
                     create_and_register_tablet_state(tablet_id, txn_id, version, max_parallel, max_bytes, is_unshare,
                                                      std::move(callback), release_token));
    state_ptr->is_base_compaction = is_base_compaction;
    state_ptr->unshare_rewrites_index = is_unshare && is_pk_table && !tablet.get_schema()->has_separate_sort_key();
    {
        // Carry over the queue wait of the caller's context, which is about to be destroyed.
        std::lock_guard<std::mutex> lock(state_ptr->mutex);
        state_ptr->handoff_in_queue_time_sec = handoff_in_queue_time_sec;
        state_ptr->handoff_queue_wait_ns = handoff_queue_wait_ns;
    }

    // Step 5: Submit subtasks
    //
    // Decide here whether an escaping exception may be reported to the caller, because only here is the
    // "did anything get submitted" answer race-free. `submitted` is on this stack, so it survives; the
    // tablet state does not answer the question reliably -- a subtask that fails fast (a missing segment
    // file, an unreachable object store) can complete, run finish_task() and have the state cleaned up
    // before the exception is even handled, which would make the state look like "nothing was submitted".
    // Acting on that stale answer lets the caller fall back to normal compaction for a tablet that has
    // already completed, producing a second finish_task() for one tablet id and a SIGSEGV in it.
    int submitted = 0;
    try {
        // submit_subtasks_from_groups() settles the reserved tokens from here on.
        tokens_handed_over = true;
        return submit_subtasks_from_groups(state_ptr, std::move(subtask_groups), force_base_compaction, thread_pool,
                                           acquire_token, release_token, return_unused, &submitted, reserved_tokens);
    } catch (const std::exception& e) {
        if (submitted > 0) {
            LOG(WARNING) << "Exception after submitting " << submitted << " parallel compaction subtask(s); they own "
                         << "the tablet's completion. tablet_id=" << tablet_id << ", txn_id=" << txn_id << ": "
                         << e.what();
            // submit_subtasks_from_groups() never reached its own seal, so do it here: those subtasks are
            // the only ones that can complete this tablet, and they cannot do it while it is unsealed.
            seal_submission(tablet_id, txn_id, state_ptr);
            return submitted;
        }
        cleanup_tablet(tablet_id, txn_id);
        return Status::InternalError(
                strings::Substitute("exception while submitting parallel compaction subtasks: $0", e.what()));
    } catch (...) {
        if (submitted > 0) {
            LOG(WARNING) << "Unknown exception after submitting " << submitted << " parallel compaction subtask(s); "
                         << "they own the tablet's completion. tablet_id=" << tablet_id << ", txn_id=" << txn_id;
            seal_submission(tablet_id, txn_id, state_ptr);
            return submitted;
        }
        cleanup_tablet(tablet_id, txn_id);
        return Status::InternalError("unknown exception while submitting parallel compaction subtasks");
    }
}

std::shared_ptr<TabletParallelCompactionState> TabletParallelCompactionManager::get_tablet_state(int64_t tablet_id,
                                                                                                 int64_t txn_id) {
    std::string state_key = make_state_key(tablet_id, txn_id);
    std::lock_guard<std::mutex> lock(_states_mutex);
    auto it = _tablet_states.find(state_key);
    if (it == _tablet_states.end()) {
        return nullptr;
    }
    return it->second; // Return shared_ptr copy to keep state alive
}

bool TabletParallelCompactionManager::on_subtask_complete(int64_t tablet_id, int64_t txn_id, int32_t subtask_id,
                                                          std::unique_ptr<CompactionTaskContext> context,
                                                          bool mem_limit_exceeded) {
    std::string state_key = make_state_key(tablet_id, txn_id);

    // Get a shared_ptr copy to prevent use-after-free if cleanup_tablet is called concurrently.
    // The shared_ptr keeps the state alive even if it's removed from _tablet_states map.
    std::shared_ptr<TabletParallelCompactionState> state;
    {
        std::lock_guard<std::mutex> lock(_states_mutex);
        auto it = _tablet_states.find(state_key);
        if (it == _tablet_states.end()) {
            // State was cleaned up (e.g., due to timeout or cancellation from FE).
            // We must still decrement the counter since it was incremented in create_parallel_tasks.
            _running_subtasks--;
            LOG(WARNING) << "Tablet state not found for subtask completion, tablet=" << tablet_id
                         << ", txn_id=" << txn_id << ", subtask_id=" << subtask_id
                         << ". Decremented running_subtasks counter.";
            return false;
        }
        state = it->second; // Copy shared_ptr to extend lifetime
    }

    std::shared_ptr<CompactionTaskCallback> callback;
    bool all_complete = false;
    bool parked = false;
    ReleaseTokenFunc release_parked;
    bool parked_mem_limit_exceeded = false;

    {
        std::lock_guard<std::mutex> lock(state->mutex);

        auto it = state->running_subtasks.find(subtask_id);
        if (it == state->running_subtasks.end()) {
            // Subtask was already removed (should not happen in normal flow, but handle defensively).
            // We must still decrement the counter to prevent counter leakage.
            _running_subtasks--;
            LOG(WARNING) << "Subtask not found, tablet=" << tablet_id << ", txn_id=" << txn_id
                         << ", subtask_id=" << subtask_id << ". Decremented running_subtasks counter.";
            return false;
        }

        // Unmark rowsets
        unmark_rowsets_compacting(state.get(), it->second.input_rowset_ids);

        // Move to completed
        state->completed_subtasks.push_back(std::move(context));
        state->running_subtasks.erase(it);

        _running_subtasks--;
        _completed_subtasks++;

        all_complete = state->claim_completion();
        callback = state->callback;
        if (all_complete) {
            // Not expected: a token is only parked while submission is unsealed, and sealing takes it.
            // Return it after the completion anyway rather than leave it stranded.
            if (state->token_parked) {
                state->token_parked = false;
                parked_mem_limit_exceeded = state->parked_token_mem_limit_exceeded;
                release_parked = state->release_token;
            }
        } else if (state->running_subtasks.empty() && !state->submission_done && !state->token_parked) {
            // This was the last subtask, but submission is not sealed yet, so the sealer will run the
            // completion: leave it this token so that it does so inside the limiter.
            state->token_parked = true;
            state->parked_token_mem_limit_exceeded = mem_limit_exceeded;
            parked = true;
        }

        VLOG(1) << "Parallel compaction subtask completed, tablet=" << tablet_id << ", txn_id=" << txn_id
                << ", subtask_id=" << subtask_id << ", remaining=" << state->running_subtasks.size()
                << ", completed=" << state->completed_subtasks.size();
    }

    // If all subtasks are complete, notify the callback
    // The completion transition is claimed exactly once (see claim_completion), so whoever gets
    // here -- the last finishing subtask, or the end of submission -- is the only one who runs it.
    DeferOp return_parked([&]() {
        if (release_parked) {
            release_parked(parked_mem_limit_exceeded);
        }
    });
    if (all_complete && callback) {
        finalize_tablet_completion(tablet_id, txn_id, state, callback);
    }
    return parked;
}

void TabletParallelCompactionManager::abort_pending_states() {
    // Must run only after the thread pool has shut down: ThreadPool::shutdown() drops subtasks that were
    // queued but never started and "cancels" them through FunctionRunnable's no-op cancel(), so those
    // subtasks never call on_subtask_complete(). Their tablet's own context was already destroyed at the
    // hand-off, which leaves nobody able to drain the state or complete the tablet -- the compact RPC would
    // hang until its deadline. Checking `_stopped` before planning narrows that window but cannot close it:
    // stop() can begin right after the check and still drop a subtask submitted a moment later.
    //
    // By this point no subtask can be running or about to start, so this is the one place where the
    // remaining states can be settled without racing anyone.
    std::vector<std::shared_ptr<TabletParallelCompactionState>> states;
    {
        std::lock_guard<std::mutex> lock(_states_mutex);
        states.reserve(_tablet_states.size());
        for (const auto& entry : _tablet_states) {
            if (entry.second != nullptr) {
                states.push_back(entry.second);
            }
        }
    }

    for (const auto& state : states) {
        bool claimed = false;
        std::shared_ptr<CompactionTaskCallback> callback;
        ReleaseTokenFunc release_parked;
        bool parked_mem_limit_exceeded = false;
        int64_t tablet_id = 0;
        int64_t txn_id = 0;
        int64_t version = 0;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            tablet_id = state->tablet_id;
            txn_id = state->txn_id;
            version = state->version;
            if (state->total_subtasks_created == 0) {
                // Nothing was ever submitted for this tablet, so its context is still in the scheduler's
                // task queue and abort_all() takes care of it.
                continue;
            }
            // Those subtasks were dropped and will never report back.
            state->running_subtasks.clear();
            state->submission_done = true;
            claimed = state->claim_completion();
            callback = state->callback;
            if (state->token_parked) {
                // A token parked for a sealer that never came must not leave with the state.
                state->token_parked = false;
                parked_mem_limit_exceeded = state->parked_token_mem_limit_exceeded;
                release_parked = state->release_token;
            }
        }
        DeferOp return_parked([&]() {
            if (release_parked) {
                release_parked(parked_mem_limit_exceeded);
            }
        });
        if (claimed && callback) {
            LOG(WARNING) << "Aborting parallel compaction on shutdown, its subtasks were dropped. tablet_id="
                         << tablet_id << ", txn_id=" << txn_id;
            // Report the same abort a serial compaction reports when stop() interrupts it (see
            // CompactionScheduler::abort_compaction) rather than finalizing whatever the subtasks that did
            // run produced. finalize_tablet_completion() would keep an OK status for such a partial set --
            // it only fails when EVERY completed subtask failed, and dropped subtasks are not counted as
            // failures at all -- and on the regular path it would then persist that partial (or, when
            // nothing completed, empty) merged log, telling FE that a compaction happened which largely,
            // or entirely, did not run.
            auto context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version,
                                                                   false /* force_base_compaction */,
                                                                   callback->skip_write_txnlog(), callback);
            // Marked merged so that CompactionScheduler::remove_states cleans this tablet's state up, and
            // so list_tasks() keeps hiding it, exactly as for a finalized parallel compaction.
            context->is_parallel_merged = true;
            context->status = Status::Aborted("Parallel compaction aborted due to BE/CN shutdown!");
            callback->finish_task(std::move(context));
        }
    }
}

std::vector<std::shared_ptr<CompactionTaskCallback>> TabletParallelCompactionManager::collect_callbacks_for_txn(
        int64_t txn_id) const {
    std::vector<std::shared_ptr<CompactionTaskCallback>> callbacks;
    std::lock_guard<std::mutex> lock(_states_mutex);
    for (const auto& entry : _tablet_states) {
        const auto& state = entry.second;
        if (state == nullptr) {
            continue;
        }
        std::lock_guard<std::mutex> state_lock(state->mutex);
        if (state->txn_id == txn_id && state->callback != nullptr) {
            callbacks.push_back(state->callback);
        }
    }
    return callbacks;
}

// Declares that no further subtasks will be registered for this tablet, then runs the completion
// transition if every subtask has already finished in the meantime.
//
// Sealing is what makes is_complete() trustworthy: while submission is in progress running_subtasks can
// be empty simply because the next group has not been registered yet. It must therefore happen on EVERY
// path that stops registering subtasks while leaving some of them running -- the normal end of
// submission and an exception unwinding out of it -- or the last subtask's completion (which found the
// tablet unsealed and skipped the transition) would be the last chance anyone had, and the compact RPC
// would hang forever.
void TabletParallelCompactionManager::seal_submission(int64_t tablet_id, int64_t txn_id,
                                                      const std::shared_ptr<TabletParallelCompactionState>& state) {
    if (state == nullptr) {
        return;
    }
    bool claimed = false;
    std::shared_ptr<CompactionTaskCallback> callback;
    ReleaseTokenFunc release_parked;
    bool parked_mem_limit_exceeded = false;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->submission_done = true;
        claimed = state->claim_completion();
        callback = state->callback;
        // Take a parked token whether or not this sealer runs the completion. It was parked for the
        // sealer's finalization; when a later subtask is still running, that subtask finalizes on its
        // own token and the parked one would only be held hostage until the whole RPC's cleanup --
        // which can never come if a sibling tablet in that RPC is itself waiting for a token.
        if (state->token_parked) {
            state->token_parked = false;
            parked_mem_limit_exceeded = state->parked_token_mem_limit_exceeded;
            release_parked = state->release_token;
        }
    }
    // Returned on every exit: after the completion when this sealer runs it, so that the finalization
    // stays inside the limiter, and right away otherwise.
    DeferOp return_parked([&]() {
        if (release_parked) {
            release_parked(parked_mem_limit_exceeded);
        }
    });
    if (claimed && callback) {
        VLOG(1) << "Parallel compaction: all subtasks already finished when submission was sealed, tablet=" << tablet_id
                << ", txn_id=" << txn_id;
        finalize_tablet_completion(tablet_id, txn_id, state, callback);
    }
}

// Runs the one-time completion transition for a tablet whose parallel subtasks have all finished:
// merges their txn logs into a single merged context and hands it to the request callback. The caller
// must already have won TabletParallelCompactionState::claim_completion(), which is what makes this
// exactly-once; this function itself does not re-check completeness.
void TabletParallelCompactionManager::finalize_tablet_completion(
        int64_t tablet_id, int64_t txn_id, const std::shared_ptr<TabletParallelCompactionState>& state,
        const std::shared_ptr<CompactionTaskCallback>& callback) {
    // Whoever gets here has claimed the tablet's single completion (see claim_completion), so this
    // must end in finish_task() no matter what: nothing else will ever complete the RPC. Everything
    // below that allocates or touches storage can throw, so an exception is turned into a failed
    // completion of the same merged context rather than escaping. Escaping would either crash the
    // CN (from a subtask thread) or, when the sealer finalizes from create_parallel_tasks(), be
    // caught there and reported as a successful hand-off -- leaving the RPC hanging forever.
    std::unique_ptr<CompactionTaskContext> merged_context;
    try {
        merged_context = build_merged_context(tablet_id, txn_id, state, callback);
    } catch (const std::exception& e) {
        merged_context = fail_merged_context(tablet_id, txn_id, state, callback,
                                             Status::InternalError(strings::Substitute(
                                                     "exception while finalizing parallel compaction: $0", e.what())));
    } catch (...) {
        merged_context =
                fail_merged_context(tablet_id, txn_id, state, callback,
                                    Status::InternalError("unknown exception while finalizing parallel compaction"));
    }
    try {
        callback->finish_task(std::move(merged_context));
    } catch (const std::exception& e) {
        retry_failed_acceptance(tablet_id, txn_id, callback, std::move(merged_context), e.what());
    } catch (...) {
        retry_failed_acceptance(tablet_id, txn_id, callback, std::move(merged_context), "unknown exception");
    }
    // Note: Do NOT call cleanup_tablet here. The cleanup will be done by
    // CompactionScheduler::remove_states when RPC response is sent.
}

void TabletParallelCompactionManager::retry_failed_acceptance(int64_t tablet_id, int64_t txn_id,
                                                              const std::shared_ptr<CompactionTaskCallback>& callback,
                                                              std::unique_ptr<CompactionTaskContext> merged_context,
                                                              const char* what) {
    if (merged_context == nullptr) {
        // finish_task() had already taken the context, so this tablet is accepted and only the work
        // that follows an acceptance failed. Completing it again would be worse than the failure:
        // the accepted count would pass tablet_ids_size(), and the block that answers the RPC only
        // runs on equality, so it would never run. finish_task() does not let anything escape once
        // it has accepted, which makes this a guard rather than an expected path.
        LOG(ERROR) << "Parallel compaction result was already accepted when completing the RPC failed; not "
                      "completing the tablet again. tablet_id="
                   << tablet_id << ", txn_id=" << txn_id << ": " << what;
        return;
    }
    // finish_task() allocates before it accepts a context and leaves the callback untouched when that
    // fails, with the context still ours, so completing the tablet as failed is safe to try once more.
    // A second failure escapes as before: there is no memory left to complete the RPC with.
    LOG(WARNING) << "Parallel compaction result was not accepted, completing the tablet as failed. tablet_id="
                 << tablet_id << ", txn_id=" << txn_id << ": " << what;
    merged_context->status =
            Status::InternalError(strings::Substitute("parallel compaction result was not accepted: $0", what));
    merged_context->txn_log.reset();
    callback->finish_task(std::move(merged_context));
}

std::unique_ptr<CompactionTaskContext> TabletParallelCompactionManager::fail_merged_context(
        int64_t tablet_id, int64_t txn_id, const std::shared_ptr<TabletParallelCompactionState>& state,
        const std::shared_ptr<CompactionTaskCallback>& callback, const Status& failure) {
    LOG(WARNING) << "Parallel compaction finalization failed, completing the tablet as failed. tablet_id=" << tablet_id
                 << ", txn_id=" << txn_id << ": " << failure;
    // A bare context: nothing of the partially built result may be published, FE must see this tablet as
    // failed. (If even this small allocation fails, the exception escapes as it did before; there is no
    // memory to be found for a completion vehicle in that case.)
    auto merged_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, state->version, false,
                                                                  callback->skip_write_txnlog(), callback);
    merged_context->status = failure;
    merged_context->is_parallel_merged = true;
    return merged_context;
}

std::unique_ptr<CompactionTaskContext> TabletParallelCompactionManager::build_merged_context(
        int64_t tablet_id, int64_t txn_id, const std::shared_ptr<TabletParallelCompactionState>& state,
        const std::shared_ptr<CompactionTaskCallback>& callback) {
    // Build merged context.
    // Honor the ORIGINATING request's skip_write_txnlog intent for the merged log:
    //  - aggregate/file-bundling path (skip=true): keep skip=true so the merged log is returned
    //    inline via CompactResponse.txn_logs for the aggregator to combine and persist once;
    //  - regular path (skip=false): the individual subtasks were forced to skip_write_txnlog=true
    //    only so their partial logs could be merged into one (a single tablet+txn has exactly one
    //    txn log location). There is NO aggregator on this path, so the merged context must carry
    //    skip=false and we persist the merged log below, exactly as a serial compaction would.
    const bool req_skip_write_txnlog = callback->skip_write_txnlog();
    auto merged_context = std::make_unique<CompactionTaskContext>(
            txn_id, tablet_id, state->version, false /* force_base_compaction */, req_skip_write_txnlog, callback);
    // Lets a test throw from inside the finalization, after completion has been claimed.
    TEST_SYNC_POINT("TabletParallelCompactionManager::finalize_tablet_completion:after_context");

    // Copy table_id and partition_id from one of the completed subtask contexts.
    // These values are populated in TabletManager::compact() from shard info,
    // and are needed for downstream processes (e.g., metrics, catalog operations).
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        for (const auto& subtask_ctx : state->completed_subtasks) {
            if (subtask_ctx->table_id != 0) {
                merged_context->table_id = subtask_ctx->table_id;
            }
            if (subtask_ctx->partition_id != 0) {
                merged_context->partition_id = subtask_ctx->partition_id;
            }
            // All subtasks belong to the same tablet, so table_id and partition_id
            // should be the same. Break once we've found valid values.
            if (merged_context->table_id != 0 && merged_context->partition_id != 0) {
                break;
            }
        }
    }

    // Merge TxnLogs
    auto merged_txn_log_or = get_merged_txn_log(tablet_id, txn_id);
    if (merged_txn_log_or.ok()) {
        merged_context->txn_log = std::make_unique<TxnLogPB>(std::move(merged_txn_log_or.value()));
    } else {
        merged_context->status = merged_txn_log_or.status();
    }

    // Set status based on subtask statuses
    // Support partial success: only fail if ALL subtasks failed
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        int successful_count = 0;
        int failed_count = 0;
        Status first_failure;

        for (const auto& subtask_ctx : state->completed_subtasks) {
            if (subtask_ctx->status.ok()) {
                successful_count++;
            } else {
                failed_count++;
                if (first_failure.ok()) {
                    first_failure = subtask_ctx->status;
                }
            }
            // Merge stats from all subtasks (including failed ones for diagnostic purposes)
            if (subtask_ctx->stats) {
                *(merged_context->stats) = *(merged_context->stats) + *(subtask_ctx->stats);
            }
        }
        // Add the pre-hand-off queue wait once, not per subtask: it was spent by the single context that
        // waited for a worker, not by each subtask.
        merged_context->stats->in_queue_time_sec += state->handoff_in_queue_time_sec;
        merged_context->stats->queue_wait_ns += state->handoff_queue_wait_ns;

        // Only mark as failed if ALL subtasks failed
        // If at least one subtask succeeded, the compaction is considered (partially) successful
        if (successful_count == 0 && failed_count > 0) {
            merged_context->status = first_failure;
            LOG(WARNING) << "Parallel compaction failed: all " << failed_count
                         << " subtasks failed for tablet=" << tablet_id << ", txn_id=" << txn_id
                         << ", first_error=" << first_failure;
        } else if (failed_count > 0) {
            // Partial success: some subtasks failed but at least one succeeded
            VLOG(1) << "Parallel compaction partial success: tablet=" << tablet_id << ", txn_id=" << txn_id
                    << ", successful=" << successful_count << ", failed=" << failed_count;
        }
    }

    // Persist the merged txn log on the regular (non-aggregate) path.
    // On this path FE never sets skip_write_txnlog and there is no aggregator to consume
    // CompactResponse.txn_logs, so if the merged log is not written to object storage here it is
    // silently dropped: FE still sees an empty failed_tablets and commits the compaction txn, but
    // the publish daemon later 404s on a txn log that was never written and the txn is stuck in
    // COMMITTED forever, blocking every subsequent txn on the partition. Writing it here mirrors
    // what a serial (non-parallel) compaction does in CompactionTask::execute(). put_txn_log()
    // normalizes the log before saving. On the aggregate/file-bundling path
    // (req_skip_write_txnlog == true) the log is instead returned via the RPC response and
    // persisted as a single combined txn log by the aggregator, so we must NOT write it here.
    if (!req_skip_write_txnlog && merged_context->status.ok() && merged_context->txn_log != nullptr) {
        if (auto st = _tablet_mgr->put_txn_log(merged_context->txn_log); !st.ok()) {
            LOG(WARNING) << "Failed to write merged parallel-compaction txn log, tablet=" << tablet_id
                         << ", txn_id=" << txn_id << ": " << st;
            merged_context->status.update(st);
        }
    }

    // Mark as parallel merged context so that cleanup_tablet will be called
    // by CompactionScheduler::remove_states after RPC response is sent.
    // This ensures parallel compaction tasks remain visible in list_tasks
    // until all tablets complete, consistent with normal compaction behavior.
    merged_context->is_parallel_merged = true;

    // Set subtask_count to the actual number of subtasks
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        merged_context->subtask_count = static_cast<int32_t>(state->completed_subtasks.size());
    }
    return merged_context;
}

bool TabletParallelCompactionManager::is_tablet_complete(int64_t tablet_id, int64_t txn_id) {
    auto state = get_tablet_state(tablet_id, txn_id);
    if (state == nullptr) {
        return true;
    }
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->is_complete();
}

void TabletParallelCompactionManager::cleanup_tablet(int64_t tablet_id, int64_t txn_id) {
    std::string state_key = make_state_key(tablet_id, txn_id);

    ReleaseTokenFunc release_parked;
    bool parked_mem_limit_exceeded = false;
    {
        std::lock_guard<std::mutex> lock(_states_mutex);
        auto it = _tablet_states.find(state_key);
        if (it != _tablet_states.end()) {
            // Use nested scope to ensure state_lock is released before erase.
            // Otherwise, erase() destroys the mutex while state_lock still holds it,
            // causing use-after-free when state_lock's destructor tries to unlock.
            {
                std::lock_guard<std::mutex> state_lock(it->second->mutex);
                // A token parked for a sealer that never came (see TabletParallelCompactionState::
                // token_parked) must not leave with the state.
                if (it->second->token_parked) {
                    it->second->token_parked = false;
                    parked_mem_limit_exceeded = it->second->parked_token_mem_limit_exceeded;
                    release_parked = it->second->release_token;
                }
            }
            _tablet_states.erase(it);
        }
    }
    if (release_parked) {
        release_parked(parked_mem_limit_exceeded);
    }

    // NOTE: Do NOT delete rows mapper files here!
    // These files are needed by publish_primary_compaction which happens in a
    // separate publish RPC after compaction completes. That publish records each
    // rows mapper file as an orphan file, and vacuum deletes it.

    VLOG(1) << "Cleaned up parallel compaction state for tablet " << tablet_id << ", txn_id=" << txn_id;
}

StatusOr<TxnLogPB> TabletParallelCompactionManager::get_merged_txn_log(int64_t tablet_id, int64_t txn_id) {
    auto state = get_tablet_state(tablet_id, txn_id);
    if (state == nullptr) {
        return Status::NotFound(strings::Substitute(
                "Tablet state not found for get_merged_txn_log: tablet_id=$0, txn_id=$1", tablet_id, txn_id));
    }

    TxnLogPB merged_log;
    merged_log.set_tablet_id(tablet_id);
    merged_log.set_txn_id(txn_id);

    // Use the new OpParallelCompaction format
    auto* op_parallel = merged_log.mutable_op_parallel_compaction();

    // Variables to be used outside the lock
    int64_t version = 0;
    std::vector<int32_t> success_subtask_ids;

    struct LcrmMergeTask {
        int merged_compaction_idx;
        std::vector<FileMetaPB> lcrm_files;
        std::vector<int64_t> num_rows_per_subtask;
    };
    std::vector<LcrmMergeTask> lcrm_merge_tasks;

    {
        std::lock_guard<std::mutex> lock(state->mutex);

        // Cache version for use outside the lock
        version = state->version;
        // Sort completed_subtasks by subtask_id to ensure consistent ordering
        // This is critical because rows_mapper files are merged by subtask_id order,
        // so segments must also be merged in the same order.
        std::sort(state->completed_subtasks.begin(), state->completed_subtasks.end(),
                  [](const std::unique_ptr<CompactionTaskContext>& a, const std::unique_ptr<CompactionTaskContext>& b) {
                      return a->subtask_id < b->subtask_id;
                  });

        if (state->is_unshare) {
            if (state->expected_unshare_subtask_count <= 0 ||
                static_cast<int32_t>(state->completed_subtasks.size()) != state->expected_unshare_subtask_count) {
                return Status::InternalError(strings::Substitute(
                        "Incomplete parallel UNSHARE: tablet_id=$0, txn_id=$1, completed=$2, expected=$3", tablet_id,
                        txn_id, state->completed_subtasks.size(), state->expected_unshare_subtask_count));
            }
            for (const auto& ctx : state->completed_subtasks) {
                if (!ctx->status.ok() || ctx->txn_log == nullptr || !ctx->txn_log->has_op_compaction()) {
                    return Status::InternalError(strings::Substitute(
                            "Parallel UNSHARE subtask failed: tablet_id=$0, txn_id=$1, subtask_id=$2, status=$3",
                            tablet_id, txn_id, ctx->subtask_id,
                            ctx->status.ok() ? "missing compaction txn log" : ctx->status.to_string()));
                }
            }
        }

        // Build a map from subtask_id to status for quick lookup
        std::unordered_map<int32_t, bool> subtask_success_map;
        for (const auto& ctx : state->completed_subtasks) {
            subtask_success_map[ctx->subtask_id] = ctx->status.ok();
        }

        // Handle range split: all subtasks must succeed for non-overlapping output
        if (state->is_range_split) {
            // Check that all expected range split subtasks were created and completed.
            // If submit_func failed after some subtasks were already submitted,
            // completed_subtasks.size() < expected_range_split_count, meaning some
            // ranges are missing and merging would cause data loss.
            if (state->expected_range_split_count > 0 &&
                static_cast<int32_t>(state->completed_subtasks.size()) != state->expected_range_split_count) {
                return Status::InternalError(strings::Substitute(
                        "Range split compaction incomplete: tablet_id=$0, txn_id=$1, "
                        "expected=$2 subtasks but got $3",
                        tablet_id, txn_id, state->expected_range_split_count, state->completed_subtasks.size()));
            }

            bool all_success = true;
            for (const auto& ctx : state->completed_subtasks) {
                if (!ctx->status.ok()) {
                    all_success = false;
                    break;
                }
            }

            if (!all_success) {
                return Status::InternalError(strings::Substitute(
                        "Range split compaction requires all subtasks to succeed: tablet_id=$0, txn_id=$1", tablet_id,
                        txn_id));
            }

            // All subtasks succeeded - merge into a single non-overlapping compaction
            auto* merged_compaction = op_parallel->add_subtask_compactions();
            int64_t total_num_rows = 0;
            int64_t total_data_size = 0;
            bool first = true;
            LcrmMergeTask lcrm_task;
            lcrm_task.merged_compaction_idx = 0;

            for (const auto& ctx : state->completed_subtasks) {
                success_subtask_ids.push_back(ctx->subtask_id);

                if (ctx->txn_log == nullptr || !ctx->txn_log->has_op_compaction()) {
                    continue;
                }
                const auto& subtask_op = ctx->txn_log->op_compaction();

                if (first) {
                    for (const auto& input_rowset : subtask_op.input_rowsets()) {
                        merged_compaction->add_input_rowsets(input_rowset);
                    }
                    merged_compaction->set_subtask_id(ctx->subtask_id);
                    if (subtask_op.has_compact_version()) {
                        merged_compaction->set_compact_version(subtask_op.compact_version());
                    }
                    first = false;
                }

                if (subtask_op.has_output_rowset()) {
                    const auto& output = subtask_op.output_rowset();
                    auto* merged_output = merged_compaction->mutable_output_rowset();
                    // Add segment_metas
                    const int merged_segment_idx_base = merged_output->segment_metas_size();
                    for (int i = 0; i < output.segment_metas_size(); i++) {
                        auto* segment_meta = merged_output->add_segment_metas();
                        segment_meta->CopyFrom(output.segment_metas(i));
                        // Rebuild segment_idx in the merged rowset's local id space.
                        segment_meta->set_segment_idx(merged_segment_idx_base + i);
                    }

                    total_num_rows += output.num_rows();
                    total_data_size += output.data_size();
                }

                for (const auto& sst : subtask_op.ssts()) {
                    merged_compaction->add_ssts()->CopyFrom(sst);
                }
                for (const auto& sst_range : subtask_op.sst_ranges()) {
                    merged_compaction->add_sst_ranges()->CopyFrom(sst_range);
                }

                if (subtask_op.has_lcrm_file()) {
                    lcrm_task.lcrm_files.push_back(subtask_op.lcrm_file());
                    lcrm_task.num_rows_per_subtask.push_back(
                            subtask_op.has_output_rowset() ? subtask_op.output_rowset().num_rows() : 0);
                    op_parallel->add_orphan_lcrm_files()->CopyFrom(subtask_op.lcrm_file());
                }
            }

            if (merged_compaction->has_output_rowset()) {
                auto* merged_output = merged_compaction->mutable_output_rowset();
                merged_output->set_num_rows(total_num_rows);
                merged_output->set_data_size(total_data_size);
                merged_output->set_overlapped(false);
                // next_compaction_offset must only be set > 0 when overlapped=true.
                // For non-overlapped range-split output, leave it unset (defaults to 0).
                merged_output->clear_next_compaction_offset();
                // Fresh uid: the manager-assembled merged compaction output is a new
                // logical rowset distinct from the per-subtask outputs it concatenates.
                tablet_reshard_helper::set_rowset_uid(merged_output);
            }

            op_parallel->set_is_range_split(true);

            for (int32_t id : success_subtask_ids) {
                op_parallel->add_success_subtask_ids(id);
            }

            if (!lcrm_task.lcrm_files.empty()) {
                lcrm_merge_tasks.push_back(std::move(lcrm_task));
            }

            VLOG(1) << "Range split merge: tablet=" << tablet_id << ", txn_id=" << txn_id
                    << ", subtasks=" << state->completed_subtasks.size() << ", total_rows=" << total_num_rows
                    << ", total_data_size=" << total_data_size << ", overlapped=false";
        }

        // Non-range-split merge path: handles NORMAL and LARGE_ROWSET_PART subtasks
        if (!state->is_range_split) {
            // For large rowset split groups, check if ALL subtasks in the group succeeded
            // AND the actual count matches the expected count.
            // If any subtask in a group failed, or if the group is incomplete (some subtasks
            // were not created due to acquire_token() failure), the entire group is considered failed.
            // This ensures data consistency - we either replace the entire large rowset or keep it unchanged.
            std::unordered_set<uint32_t> failed_large_rowset_ids;
            for (const auto& [large_rowset_id, subtask_ids] : state->large_rowset_split_groups) {
                // Check if the split is complete by comparing actual vs expected subtask count
                auto expected_it = state->expected_large_rowset_split_counts.find(large_rowset_id);
                int32_t expected_count = (expected_it != state->expected_large_rowset_split_counts.end())
                                                 ? expected_it->second
                                                 : static_cast<int32_t>(subtask_ids.size());
                bool is_complete = (static_cast<int32_t>(subtask_ids.size()) == expected_count);

                if (!is_complete) {
                    failed_large_rowset_ids.insert(large_rowset_id);
                    LOG(WARNING) << "Large rowset split group incomplete: tablet=" << tablet_id << ", txn_id=" << txn_id
                                 << ", large_rowset_id=" << large_rowset_id
                                 << ", actual_subtasks=" << subtask_ids.size()
                                 << ", expected_subtasks=" << expected_count << ", created_subtask_ids=["
                                 << JoinInts(subtask_ids, ",") << "]"
                                 << ". All subtasks in this group will be skipped to prevent data loss.";
                    continue;
                }

                // Check if all subtasks in the group succeeded
                bool all_success = true;
                for (int32_t sid : subtask_ids) {
                    auto it = subtask_success_map.find(sid);
                    if (it == subtask_success_map.end() || !it->second) {
                        all_success = false;
                        break;
                    }
                }
                if (!all_success) {
                    failed_large_rowset_ids.insert(large_rowset_id);
                    LOG(WARNING) << "Large rowset split group failed: tablet=" << tablet_id << ", txn_id=" << txn_id
                                 << ", large_rowset_id=" << large_rowset_id << ", subtask_ids=["
                                 << JoinInts(subtask_ids, ",") << "]"
                                 << ". All subtasks in this group will be skipped.";
                }
            }

            // Build a map from subtask_id to its large_rowset_id (if it's a LARGE_ROWSET_PART type)
            std::unordered_map<int32_t, uint32_t> subtask_to_large_rowset;
            for (const auto& [large_rowset_id, subtask_ids] : state->large_rowset_split_groups) {
                for (int32_t sid : subtask_ids) {
                    subtask_to_large_rowset[sid] = large_rowset_id;
                }
            }

            // Collect successful subtask IDs, excluding subtasks from failed large rowset groups
            int32_t actual_failure_count = 0;
            for (const auto& ctx : state->completed_subtasks) {
                if (!ctx->status.ok()) {
                    LOG(WARNING) << "Parallel compaction: skipping failed subtask " << ctx->subtask_id << " for tablet "
                                 << tablet_id << ", txn_id=" << txn_id << ", status=" << ctx->status;
                    actual_failure_count++;
                    continue;
                }

                // Check if this subtask belongs to a failed large rowset group
                auto it = subtask_to_large_rowset.find(ctx->subtask_id);
                if (it != subtask_to_large_rowset.end()) {
                    if (failed_large_rowset_ids.count(it->second) > 0) {
                        LOG(WARNING) << "Parallel compaction: skipping subtask " << ctx->subtask_id
                                     << " because its large rowset group " << it->second << " failed";
                        continue;
                    }
                }

                success_subtask_ids.push_back(ctx->subtask_id);
            }

            // If no successful subtasks remain after filtering, return error.
            // This covers two cases:
            //   1. actual_failure_count > 0: some subtasks actually failed.
            //   2. !failed_large_rowset_ids.empty(): all subtasks were skipped because they
            //      belonged to incomplete large rowset split groups (the split was not fully
            //      created, e.g. due to acquire_token() failures). In this case, continuing
            //      would produce a txn_log that silently drops the unprocessed segments,
            //      causing data loss. Returning an error prevents the txn_log from being
            //      added to the response so the compaction fails entirely.
            if (success_subtask_ids.empty() && (actual_failure_count > 0 || !failed_large_rowset_ids.empty())) {
                return Status::InternalError(strings::Substitute(
                        "All subtasks failed for parallel compaction: tablet_id=$0, txn_id=$1, total_subtasks=$2",
                        tablet_id, txn_id, state->completed_subtasks.size()));
            }

            std::unordered_set<int32_t> success_subtask_id_set(success_subtask_ids.begin(), success_subtask_ids.end());

            // Build a set of successful large rowset IDs for merging
            std::unordered_set<uint32_t> successful_large_rowset_ids;
            for (const auto& [large_rowset_id, subtask_ids] : state->large_rowset_split_groups) {
                if (failed_large_rowset_ids.count(large_rowset_id) == 0) {
                    successful_large_rowset_ids.insert(large_rowset_id);
                }
            }

            // Track which subtasks have been processed (for large rowset split merging)
            std::unordered_set<int32_t> processed_subtask_ids;

            // Process large rowset split groups: merge all subtasks into a single OpCompaction
            for (const auto& [large_rowset_id, subtask_ids] : state->large_rowset_split_groups) {
                if (failed_large_rowset_ids.count(large_rowset_id) > 0) {
                    continue; // Skip failed groups
                }

                // Create merged OpCompaction for this large rowset split
                int merged_compaction_idx = op_parallel->subtask_compactions_size();
                auto* merged_compaction = op_parallel->add_subtask_compactions();

                // Use the first subtask's input_rowsets (all subtasks share the same input)
                bool first_subtask = true;
                int64_t total_num_rows = 0;
                int64_t total_data_size = 0;
                LcrmMergeTask lcrm_task;
                lcrm_task.merged_compaction_idx = merged_compaction_idx;

                // Sort subtask_ids to ensure consistent segment ordering
                std::vector<int32_t> sorted_subtask_ids(subtask_ids.begin(), subtask_ids.end());
                std::sort(sorted_subtask_ids.begin(), sorted_subtask_ids.end());

                for (int32_t sid : sorted_subtask_ids) {
                    // Find the context for this subtask
                    const CompactionTaskContext* ctx = nullptr;
                    for (const auto& c : state->completed_subtasks) {
                        if (c->subtask_id == sid) {
                            ctx = c.get();
                            break;
                        }
                    }
                    if (ctx == nullptr || ctx->txn_log == nullptr || !ctx->txn_log->has_op_compaction()) {
                        continue;
                    }

                    const auto& subtask_op = ctx->txn_log->op_compaction();

                    if (first_subtask) {
                        // Copy input_rowsets from first subtask
                        for (const auto& input_rowset : subtask_op.input_rowsets()) {
                            merged_compaction->add_input_rowsets(input_rowset);
                        }
                        // Set subtask_id to the first subtask's id for tracking
                        merged_compaction->set_subtask_id(sid);
                        // Copy compact_version from the first subtask for conflict detection
                        if (subtask_op.has_compact_version()) {
                            merged_compaction->set_compact_version(subtask_op.compact_version());
                        }
                        first_subtask = false;
                    }

                    // Merge output_rowset segments
                    if (subtask_op.has_output_rowset()) {
                        const auto& output = subtask_op.output_rowset();
                        auto* merged_output = merged_compaction->mutable_output_rowset();

                        // Add segment_metas, renumbering segment_idx sequentially.
                        // Each subtask assigns segment_idx starting from 0; direct CopyFrom
                        // would produce duplicate indices and RSSID collisions in PK tables.
                        {
                            uint32_t seg_idx_base = static_cast<uint32_t>(merged_output->segment_metas_size());
                            for (int i = 0; i < output.segment_metas_size(); i++) {
                                auto* sm = merged_output->add_segment_metas();
                                sm->CopyFrom(output.segment_metas(i));
                                sm->set_segment_idx(seg_idx_base + static_cast<uint32_t>(i));
                            }
                        }

                        total_num_rows += output.num_rows();
                        total_data_size += output.data_size();
                    }

                    // Merge ssts and sst_ranges (they are generated together in compaction)
                    for (const auto& sst : subtask_op.ssts()) {
                        merged_compaction->add_ssts()->CopyFrom(sst);
                    }
                    for (const auto& sst_range : subtask_op.sst_ranges()) {
                        merged_compaction->add_sst_ranges()->CopyFrom(sst_range);
                    }

                    // Collect subtask LCRM files for merging into a single LCRM
                    if (subtask_op.has_lcrm_file()) {
                        lcrm_task.lcrm_files.push_back(subtask_op.lcrm_file());
                        lcrm_task.num_rows_per_subtask.push_back(
                                subtask_op.has_output_rowset() ? subtask_op.output_rowset().num_rows() : 0);
                        op_parallel->add_orphan_lcrm_files()->CopyFrom(subtask_op.lcrm_file());
                    }

                    // Mark this subtask as processed
                    processed_subtask_ids.insert(sid);
                }

                // Collect LCRM merge task if subtask LCRMs are available
                if (!lcrm_task.lcrm_files.empty()) {
                    lcrm_merge_tasks.push_back(std::move(lcrm_task));
                }

                // If no valid subtask was processed, remove the empty merged_compaction
                // to avoid undefined behavior when dereferencing empty input_rowsets
                if (first_subtask) {
                    op_parallel->mutable_subtask_compactions()->RemoveLast();
                    if (!lcrm_merge_tasks.empty() &&
                        lcrm_merge_tasks.back().merged_compaction_idx == merged_compaction_idx) {
                        lcrm_merge_tasks.pop_back();
                    }
                    LOG(WARNING) << "Large rowset split group has no valid subtasks, removing empty compaction"
                                 << ", tablet=" << tablet_id << ", large_rowset_id=" << large_rowset_id;
                    continue;
                }

                // Set merged output rowset properties
                if (merged_compaction->has_output_rowset()) {
                    auto* merged_output = merged_compaction->mutable_output_rowset();
                    merged_output->set_num_rows(total_num_rows);
                    merged_output->set_data_size(total_data_size);
                    merged_output->set_overlapped(true);
                    merged_output->set_next_compaction_offset(merged_output->segment_metas_size());
                    // Fresh uid: the manager-assembled merged compaction output is a new
                    // logical rowset distinct from the per-subtask outputs it concatenates.
                    tablet_reshard_helper::set_rowset_uid(merged_output);
                }

                // Log segment file names for debugging data consistency
                std::stringstream seg_names;
                const auto& merged_output_rowset = merged_compaction->output_rowset();
                for (int i = 0; i < merged_output_rowset.segment_metas_size(); i++) {
                    if (i > 0) seg_names << ",";
                    seg_names << merged_output_rowset.segment_metas(i).filename();
                }
                VLOG(1) << "Merged large rowset split result: tablet=" << tablet_id << ", txn_id=" << txn_id
                        << ", large_rowset_id=" << large_rowset_id << ", subtask_count=" << sorted_subtask_ids.size()
                        << ", total_segments=" << merged_output_rowset.segment_metas_size()
                        << ", total_rows=" << total_num_rows << ", total_data_size=" << total_data_size
                        << ", merged_ssts=" << merged_compaction->ssts_size()
                        << ", merged_sst_ranges=" << merged_compaction->sst_ranges_size()
                        << ", compact_version=" << merged_compaction->compact_version() << ", input_rowsets=["
                        << JoinInts(std::vector<uint32_t>(merged_compaction->input_rowsets().begin(),
                                                          merged_compaction->input_rowsets().end()),
                                    ",")
                        << "]"
                        << ", orphan_lcrm_count=" << op_parallel->orphan_lcrm_files_size() << ", segment_files=["
                        << seg_names.str() << "]";
            }

            // Process normal subtasks (not part of large rowset split)
            for (const auto& ctx : state->completed_subtasks) {
                if (success_subtask_id_set.count(ctx->subtask_id) == 0) {
                    continue;
                }
                // Skip if already processed as part of large rowset split
                if (processed_subtask_ids.count(ctx->subtask_id) > 0) {
                    continue;
                }
                if (ctx->txn_log == nullptr || !ctx->txn_log->has_op_compaction()) {
                    continue;
                }

                // Copy the entire OpCompaction from this normal subtask
                auto* subtask_compaction = op_parallel->add_subtask_compactions();
                subtask_compaction->CopyFrom(ctx->txn_log->op_compaction());
                subtask_compaction->set_subtask_id(ctx->subtask_id);
                // Clear segment_range fields for normal subtasks (not needed)
                subtask_compaction->clear_segment_range_start();
                subtask_compaction->clear_segment_range_end();
            }

            // Record success_subtask_ids for tracking
            for (int32_t id : success_subtask_ids) {
                op_parallel->add_success_subtask_ids(id);
            }

            size_t failed_count = state->completed_subtasks.size() - success_subtask_ids.size();
            if (failed_count > 0) {
                VLOG(1) << "Parallel compaction partial success: tablet=" << tablet_id << ", txn_id=" << txn_id
                        << ", successful=" << success_subtask_ids.size() << ", failed=" << failed_count
                        << ", success_subtask_ids=[" << JoinInts(success_subtask_ids, ",") << "]";
            }

            VLOG(1) << "Merged TxnLog for tablet " << tablet_id << ", txn_id=" << txn_id
                    << ", total_subtasks=" << state->completed_subtasks.size()
                    << ", successful_subtasks=" << success_subtask_ids.size()
                    << ", subtask_compactions=" << op_parallel->subtask_compactions_size();
        } // end if (!state->is_range_split)

        // A partially successful parallel Base compaction still did Base work. Stamp the
        // interval only when at least one selected subtask with rowset inputs succeeded.
        if (state->is_base_compaction) {
            for (const auto& subtask : op_parallel->subtask_compactions()) {
                if (!subtask.input_rowsets().empty()) {
                    op_parallel->set_base_compaction_time(time(nullptr));
                    break;
                }
            }
        }
    }
    // Lock released here

    // Merge subtask LCRM files into a single LCRM for each large rowset split group.
    // Publish resolves a compaction through its LCRM, so the merged output needs one too.
    for (auto& task : lcrm_merge_tasks) {
        auto st = _merge_subtask_lcrm_files(tablet_id, txn_id, task.lcrm_files, task.num_rows_per_subtask,
                                            op_parallel->mutable_subtask_compactions(task.merged_compaction_idx));
        if (!st.ok()) {
            LOG(WARNING) << "Failed to merge LCRM files for large rowset split, tablet=" << tablet_id
                         << ", txn_id=" << txn_id << ", status=" << st;
            return st;
        }
    }

    // Execute SST compaction once after all subtasks complete.
    // Store results in OpParallelCompaction (not in individual subtask OpCompactions).
    // An UNSHARE of a tablet whose sort key is not its primary key rewrites shared data files only, so it skips this
    // step, and the tablet metadata read it starts with, entirely.
    if (!state->is_unshare || state->unshare_rewrites_index) {
        // Read the index sstables as this compaction, like CompactionTask::execute_index_major_compaction().
        ScopedRemoteReadContext remote_read_scope(RemoteReadContext::for_background(
                RemoteReadContext::Workload::COMPACTION, static_cast<uint64_t>(txn_id)));
        RETURN_IF_ERROR(execute_sst_compaction_for_parallel(tablet_id, version, op_parallel, state->is_unshare));
    }

    return merged_log;
}

void TabletParallelCompactionManager::mark_rowsets_compacting(TabletParallelCompactionState* state,
                                                              const std::vector<uint32_t>& rowset_ids) {
    // Assumes state->mutex is already held
    // Use reference counting: increment count for each rowset_id.
    // For large rowset split, multiple subtasks share the same rowset_id,
    // so we increment the count each time instead of just inserting.
    for (uint32_t rid : rowset_ids) {
        state->compacting_rowsets[rid]++;
    }
}

void TabletParallelCompactionManager::unmark_rowsets_compacting(TabletParallelCompactionState* state,
                                                                const std::vector<uint32_t>& rowset_ids) {
    // Assumes state->mutex is already held
    // Use reference counting: decrement count for each rowset_id.
    // Only remove the entry when count reaches zero.
    // This ensures that for large rowset split, the rowset is only unmarked
    // when ALL subtasks using it have completed.
    for (uint32_t rid : rowset_ids) {
        auto it = state->compacting_rowsets.find(rid);
        if (it != state->compacting_rowsets.end()) {
            if (--it->second <= 0) {
                state->compacting_rowsets.erase(it);
            }
        }
    }
}

void TabletParallelCompactionManager::execute_subtask(int64_t tablet_id, int64_t txn_id, int32_t subtask_id,
                                                      std::vector<RowsetPtr> input_rowsets, int64_t version,
                                                      bool force_base_compaction,
                                                      const ReleaseTokenFunc& release_token) {
    VLOG(1) << "Executing parallel compaction subtask " << subtask_id << " for tablet " << tablet_id
            << ", txn_id=" << txn_id << ", rowsets=" << input_rowsets.size();

    // Get tablet state and callback
    auto state = get_tablet_state(tablet_id, txn_id);
    if (state == nullptr) {
        // State has been cleaned up (possibly due to timeout or cancellation).
        // We must still decrement the global counter to prevent counter leakage.
        // Note: Since state is gone, we cannot call on_subtask_complete or notify the callback.
        // This is acceptable because state cleanup implies the compaction request has been
        // abandoned (e.g., timeout from FE side).
        _running_subtasks--;
        // Release limiter token
        if (release_token) {
            release_token(false);
        }
        LOG(WARNING) << "Tablet state not found during subtask execution, tablet=" << tablet_id << ", txn_id=" << txn_id
                     << ", subtask_id=" << subtask_id << ". Decremented running_subtasks counter.";
        return;
    }

    // Create compaction context for this subtask
    // Note: skip_write_txnlog must be true for parallel compaction, so that txn_log is saved to context
    // and can be merged later in on_subtask_complete
    // Pass subtask_id so that rows_mapper files use subtask-specific filenames
    auto context = CompactionTaskContext::create_for_subtask(txn_id, tablet_id, version, force_base_compaction,
                                                             true /* skip_write_txnlog */, state->callback, subtask_id,
                                                             state->is_unshare);
    context->enable_tablet_write_log = state->callback != nullptr && state->callback->enable_tablet_write_log();

    auto start_time = ::time(nullptr);
    auto start_time_ns = MonotonicNanos();
    context->task_attempt_start_ns.store(start_time_ns, std::memory_order_release);
    context->start_time.store(start_time, std::memory_order_relaxed);
    context->stats->task_attempt_count++;
    context->runs.fetch_add(1, std::memory_order_relaxed);

    // Calculate in_queue_time_sec using the enqueue time from SubtaskInfo
    // Also store context pointer in SubtaskInfo for progress/status tracking in list_tasks()
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        auto it = state->running_subtasks.find(subtask_id);
        if (it != state->running_subtasks.end()) {
            int64_t enqueue_time = it->second.start_time;
            int64_t in_queue_time_sec = start_time > enqueue_time ? (start_time - enqueue_time) : 0;
            context->stats->in_queue_time_sec += in_queue_time_sec;
            if (it->second.enqueue_time_ns > 0 && start_time_ns > it->second.enqueue_time_ns) {
                context->stats->queue_wait_ns += start_time_ns - it->second.enqueue_time_ns;
            }
            // Snapshot the subtask input footprint onto the context so list_tasks() can
            // surface it consistently for both running and completed subtasks.
            context->subtask_input_rowsets = static_cast<int64_t>(it->second.input_rowset_ids.size());
            context->publish_stats_snapshot();
            // Store context pointer for real-time progress/status tracking
            it->second.context = context.get();
        }
    }

    // Create compaction task using pre-selected rowsets
    auto task_prepare_start_ns = MonotonicNanos();
    auto compaction_task_or = _tablet_mgr->compact(context.get(), std::move(input_rowsets));
    context->stats->task_prepare_ns += MonotonicNanos() - task_prepare_start_ns;
    if (!compaction_task_or.ok()) {
        LOG(WARNING) << "Failed to create compaction task for tablet " << tablet_id << " subtask " << subtask_id << ": "
                     << compaction_task_or.status();
        context->status = compaction_task_or.status();
        context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
        context->task_attempt_start_ns.store(0, std::memory_order_release);
        context->finish_time.store(std::max<int64_t>(::time(nullptr), start_time), std::memory_order_release);
        if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
            LOG(INFO) << "Parallel compaction task finished. tablet_id=" << tablet_id << " version=" << version
                      << " txn_id=" << txn_id << " subtask_id=" << subtask_id << " status=" << context->status
                      << " profile=" << context->stats->to_json_stats();
        }
        const bool mem_limit_exceeded = compaction_task_or.status().is_mem_limit_exceeded() ||
                                        compaction_task_or.status().is_mem_alloc_failed();
        // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
        if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), mem_limit_exceeded) &&
            release_token) {
            release_token(mem_limit_exceeded);
        }
        return;
    }

    const auto& compaction_task = compaction_task_or.value();

    // Execute compaction
    // Note: We capture 'this', tablet_id, and txn_id instead of the raw 'state' pointer
    // because the state could be cleaned up by another thread calling cleanup_tablet()
    // while this subtask is executing. By capturing stable values and using get_tablet_state()
    // inside the lambda, we safely check if the state still exists before accessing it.
    auto cancel_func = [this, tablet_id, txn_id, subtask_id, version]() {
        // Check if tablet state still exists - if not, the compaction has been cancelled/timed out
        auto state = get_tablet_state(tablet_id, txn_id);
        if (state == nullptr) {
            return Status::Cancelled(strings::Substitute(
                    "Tablet parallel compaction state has been cleaned up: tablet_id=$0, txn_id=$1, "
                    "version=$2, subtask_id=$3",
                    tablet_id, txn_id, version, subtask_id));
        }
        // Also honour a cancellation of the originating request. abort() and the request deadline are
        // recorded on the callback, not on the tablet state, so without this a subtask keeps burning IO
        // and CPU to completion for a txn that FE has already given up on.
        std::shared_ptr<CompactionTaskCallback> callback;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            callback = state->callback;
        }
        if (callback != nullptr) {
            RETURN_IF_ERROR(callback->has_error());
        }
        return Status::OK();
    };

    ThreadPool* flush_pool = nullptr;
    if (config::lake_enable_compaction_async_write) {
        flush_pool = StorageEngine::instance()->lake_memtable_flush_executor()->get_thread_pool();
    }

    auto task_execute_start_ns = MonotonicNanos();
    context->task_execute_start_ns.store(task_execute_start_ns, std::memory_order_release);
    auto exec_st = compaction_task->execute(cancel_func, flush_pool);
    context->stats->task_execute_ns += MonotonicNanos() - task_execute_start_ns;
    context->task_execute_start_ns.store(0, std::memory_order_release);
    context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
    context->task_attempt_start_ns.store(0, std::memory_order_release);
    context->publish_stats_snapshot();

    auto finish_time = std::max<int64_t>(::time(nullptr), start_time);
    auto cost = finish_time - start_time;

    if (!exec_st.ok()) {
        LOG(WARNING) << "Compaction subtask " << subtask_id << " failed for tablet " << tablet_id << ": " << exec_st
                     << ", cost=" << cost << "s";
        context->status = exec_st;
    } else {
        VLOG(1) << "Compaction subtask " << subtask_id << " completed for tablet " << tablet_id << ", cost=" << cost
                << "s";
    }

    context->finish_time.store(finish_time, std::memory_order_release);

    if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
        LOG(INFO) << "Parallel compaction task finished. tablet_id=" << tablet_id << " version=" << version
                  << " txn_id=" << txn_id << " subtask_id=" << subtask_id << " status=" << exec_st
                  << " profile=" << context->stats->to_json_stats();
    }

    // Check if memory limit was exceeded before moving context
    bool mem_limit_exceeded = exec_st.is_mem_limit_exceeded() || exec_st.is_mem_alloc_failed();

    // Notify completion
    // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
    if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), mem_limit_exceeded) && release_token) {
        release_token(mem_limit_exceeded);
    }
}

Status TabletParallelCompactionManager::execute_sst_compaction_for_parallel(int64_t tablet_id, int64_t version,
                                                                            TxnLogPB_OpParallelCompaction* op_parallel,
                                                                            bool unshare) {
    // Get tablet metadata to check if SST compaction is applicable
    auto tablet_or = _tablet_mgr->get_tablet(tablet_id, version);
    if (!tablet_or.ok()) {
        LOG(WARNING) << "Failed to get tablet for SST compaction, tablet=" << tablet_id << ", version=" << version
                     << ": " << tablet_or.status();
        // An UNSHARE must not succeed while it may leave index files the tablet cannot keep, so it fails and the next
        // COMPACT retries it. Any other compaction goes on without its SST compaction.
        if (unshare) {
            return tablet_or.status();
        }
        return Status::OK();
    }

    const auto& tablet = tablet_or.value();
    const auto& metadata = tablet.metadata();

    // Only a primary key tablet has an index to compact. Its index is always cloud native.
    if (!metadata || metadata->schema().keys_type() != KeysType::PRIMARY_KEYS) {
        return Status::OK();
    }

    // Execute SST compaction
    VLOG(1) << "Executing unified SST compaction for parallel compaction, tablet=" << tablet_id
            << ", version=" << version;

    auto* primary_key_mgr = _tablet_mgr->primary_key_mgr();
    if (primary_key_mgr == nullptr) {
        LOG(WARNING) << "PrimaryKeyManager is null, skip SST compaction for tablet " << tablet_id;
        return Status::OK();
    }

    // Use a temporary TxnLogPB to capture SST compaction results
    TxnLogPB temp_log;
    auto st = primary_key_mgr->execute_index_major_compaction(metadata, &temp_log, unshare);
    if (!st.ok()) {
        // Propagate, like horizontal_compaction_task.cpp, vertical_compaction_task.cpp and
        // cloud_native_index_compaction_task.cpp do for the same call. Swallowing it here let the
        // index compactor stop for good while the flush side kept producing sstables, and it
        // downgraded every consistency guard inside major compaction ("sstables are not ordered",
        // "inconsistent fileset_id in sstables", "no matching sstable fileset found") to a single
        // WARNING on this path only.
        LOG(WARNING) << "SST compaction failed for tablet " << tablet_id << ": " << st;
        return st;
    }

    // Copy SST compaction results from temp_log.op_compaction() to op_parallel
    if (temp_log.has_op_compaction()) {
        const auto& temp_op = temp_log.op_compaction();

        // Copy input sstables
        for (const auto& input_sst : temp_op.input_sstables()) {
            op_parallel->add_input_sstables()->CopyFrom(input_sst);
        }

        // Copy output sstable (single output)
        if (temp_op.has_output_sstable()) {
            op_parallel->mutable_output_sstable()->CopyFrom(temp_op.output_sstable());
        }

        // Copy output sstables (multiple outputs from parallel SST compaction)
        for (const auto& output_sst : temp_op.output_sstables()) {
            op_parallel->add_output_sstables()->CopyFrom(output_sst);
        }

        // Log SST compaction results
        if (!temp_op.input_sstables().empty()) {
            size_t total_input_sst_size = 0;
            for (const auto& input_sst : temp_op.input_sstables()) {
                total_input_sst_size += input_sst.filesize();
            }
            VLOG(1) << "SST compaction completed for tablet " << tablet_id
                    << ", input_ssts=" << temp_op.input_sstables_size() << ", input_size=" << total_input_sst_size;
        }
    }

    return Status::OK();
}

void TabletParallelCompactionManager::list_tasks(std::vector<CompactionTaskInfo>* infos) {
    std::lock_guard<std::mutex> lock(_states_mutex);
    for (const auto& [state_key, state_ptr] : _tablet_states) {
        std::lock_guard<std::mutex> state_lock(state_ptr->mutex);

        // Add running subtasks
        for (const auto& [subtask_id, subtask_info] : state_ptr->running_subtasks) {
            auto& info = infos->emplace_back();
            info.txn_id = state_ptr->txn_id;
            info.tablet_id = state_ptr->tablet_id;
            info.version = state_ptr->version;
            info.subtask_id = subtask_id;
            info.skipped = false;
            info.runs = 1; // Parallel subtasks run once
            info.start_time = subtask_info.start_time;
            info.finish_time = 0; // Still running
            // Get real-time progress from context if available.
            // Note: We only read progress (which uses atomic operations) for running tasks.
            // We don't read status here because context->status may be modified concurrently
            // in execute_subtask() without lock protection, which would cause a data race.
            // For running tasks, status is always shown as OK (in-progress).
            // Final status is only available after task completion (in completed_subtasks).
            if (subtask_info.context != nullptr) {
                info.progress = subtask_info.context->progress.value();
            } else {
                info.progress = 0;
            }
            info.status = Status::OK();
            // Build profile combining CompactionTaskStats (from the running context, when
            // available) with subtask-specific metadata. Falling back to a default-constructed
            // stats object keeps the JSON schema stable when the context has not yet been linked.
            CompactionTaskStats stats_snapshot;
            if (subtask_info.context != nullptr && subtask_info.context->stats) {
                stats_snapshot = subtask_info.context->stats_snapshot(true);
            }
            info.profile = stats_snapshot.to_json_stats_with_subtask_metadata(
                    subtask_id, subtask_info.input_rowset_ids.size(), false);
        }

        // Add completed subtasks that haven't been cleaned up yet
        for (const auto& ctx : state_ptr->completed_subtasks) {
            auto& info = infos->emplace_back();
            info.txn_id = ctx->txn_id;
            info.tablet_id = ctx->tablet_id;
            info.version = ctx->version;
            info.subtask_id = ctx->subtask_id;
            info.skipped = ctx->skipped.load(std::memory_order_relaxed);
            info.runs = ctx->runs.load(std::memory_order_relaxed);
            info.start_time = ctx->start_time.load(std::memory_order_relaxed);
            info.finish_time = ctx->finish_time.load(std::memory_order_acquire);
            info.progress = ctx->progress.value();
            if (info.runs > 0 && ctx->stats) {
                // Keep the PROFILE schema consistent with the running-subtasks branch above:
                // emit subtask metadata alongside the stats whenever the context belongs to a
                // parallel subtask.
                if (ctx->subtask_id >= 0) {
                    info.profile = ctx->stats->to_json_stats_with_subtask_metadata(
                            ctx->subtask_id, static_cast<size_t>(ctx->subtask_input_rowsets), true);
                } else {
                    info.profile = ctx->stats->to_json_stats();
                }
            }
            if (info.finish_time > 0) {
                info.status = ctx->status;
            }
        }
    }
}

// ================================================================================
// Large rowset split related functions (all table types)
// ================================================================================

bool TabletParallelCompactionManager::_is_large_rowset_for_split(const RowsetPtr& rowset,
                                                                 int64_t max_bytes_per_subtask) {
    int64_t data_size = rowset->data_size();
    int64_t min_size = 2 * config::lake_compaction_max_rowset_size;
    const auto& meta = rowset->metadata();

    // Skip rowsets where all segments have already been processed by a previous
    // split compaction. Re-splitting would just produce the same overlapped output
    // and cause an infinite compaction loop.
    if (meta.next_compaction_offset() >= static_cast<uint32_t>(meta.segment_metas_size())) {
        return false;
    }

    // A rowset is considered "large" and should be split if:
    // 1. data_size >= 2 * lake_compaction_max_rowset_size (at least twice the max rowset size)
    // 2. data_size > max_bytes_per_subtask (larger than what a single subtask should handle)
    // 3. segments_size >= 4 (enough segments to split into at least 2 subtasks with 2 segments each)
    // 4. is_overlapped (non-overlapped rowsets don't need segment-level compaction)
    return data_size >= min_size && data_size > max_bytes_per_subtask && meta.segment_metas_size() >= 4 &&
           rowset->is_overlapped();
}

std::vector<SubtaskGroup> TabletParallelCompactionManager::_split_large_rowset(const RowsetPtr& rowset,
                                                                               int64_t target_bytes_per_subtask,
                                                                               int32_t max_subtasks) {
    std::vector<SubtaskGroup> groups;

    const auto& meta = rowset->metadata();
    int32_t total_segments = meta.segment_metas_size();
    int64_t total_data_size = rowset->data_size();

    if (total_segments < 2 || total_data_size <= 0) {
        return groups;
    }

    // Estimate average bytes per segment
    int64_t avg_bytes_per_segment = total_data_size / total_segments;

    // Calculate how many subtasks we would need based on target_bytes_per_subtask
    int32_t ideal_num_subtasks = 1;
    if (target_bytes_per_subtask > 0) {
        ideal_num_subtasks =
                static_cast<int32_t>((total_data_size + target_bytes_per_subtask - 1) / target_bytes_per_subtask);
    }

    // Limit to max_subtasks if specified (> 0)
    // When max_subtasks is specified and less than ideal_num_subtasks, we allow each subtask
    // to process more data than target_bytes_per_subtask to ensure completeness
    int32_t actual_num_subtasks = ideal_num_subtasks;
    if (max_subtasks > 0 && actual_num_subtasks > max_subtasks) {
        actual_num_subtasks = max_subtasks;
        VLOG(1) << "Large rowset " << rowset->id() << " capped from " << ideal_num_subtasks << " to "
                << actual_num_subtasks << " subtasks (exceeding size limit to ensure completeness)";
    }

    // Ensure at least 1 subtask
    actual_num_subtasks = std::max(1, actual_num_subtasks);

    // Calculate segments per subtask for even distribution
    int32_t segments_per_subtask = (total_segments + actual_num_subtasks - 1) / actual_num_subtasks;

    // Ensure we have at least 2 segments per subtask for meaningful compaction
    segments_per_subtask = std::max(2, segments_per_subtask);

    // Recalculate actual number of subtasks based on segments_per_subtask
    actual_num_subtasks = (total_segments + segments_per_subtask - 1) / segments_per_subtask;

    // Split segments into groups
    int32_t segment_start = 0;
    while (segment_start < total_segments) {
        int32_t segment_end = std::min(segment_start + segments_per_subtask, total_segments);

        // Ensure we have at least 2 segments in the group (except for the last group)
        if (segment_end - segment_start < 2 && segment_start > 0) {
            // Merge with previous group
            if (!groups.empty()) {
                groups.back().segment_end = total_segments;
                groups.back().total_bytes = total_data_size - (groups.back().segment_start * avg_bytes_per_segment);
            }
            break;
        }

        SubtaskGroup group;
        group.type = SubtaskType::LARGE_ROWSET_PART;
        group.large_rowset = rowset;
        group.large_rowset_id = rowset->id();
        group.segment_start = segment_start;
        group.segment_end = segment_end;
        group.total_bytes = (segment_end - segment_start) * avg_bytes_per_segment;

        groups.push_back(std::move(group));
        segment_start = segment_end;
    }

    VLOG(1) << "Split large rowset " << rowset->id() << " into " << groups.size() << " subtasks"
            << ", total_segments=" << total_segments << ", total_bytes=" << total_data_size
            << ", segments_per_subtask=" << segments_per_subtask << ", ideal_num_subtasks=" << ideal_num_subtasks
            << ", max_subtasks=" << max_subtasks;

    return groups;
}

std::vector<SubtaskGroup> TabletParallelCompactionManager::_group_small_rowsets(std::vector<RowsetPtr> rowsets,
                                                                                int64_t target_bytes_per_subtask,
                                                                                bool is_pk_table) {
    std::vector<SubtaskGroup> groups;

    if (rowsets.empty()) {
        return groups;
    }

    SubtaskGroup current_group;
    current_group.type = SubtaskType::NORMAL;
    current_group.total_bytes = 0;

    for (auto& rowset : rowsets) {
        int64_t rowset_bytes = rowset->data_size();

        // A large rowset that is split on its own, or skipped for lack of slots, leaves a gap between the small
        // rowsets around it. Publish of a non-PK table rejects a compaction whose inputs are not adjacent in the
        // tablet metadata, so a group must not cross such a gap.
        bool has_gap = !is_pk_table && !current_group.rowsets.empty() &&
                       rowset->index() != current_group.rowsets.back()->index() + 1;

        // If adding this rowset would cross a gap or exceed the target and current group has content,
        // start a new group
        if (!current_group.rowsets.empty() &&
            (has_gap || current_group.total_bytes + rowset_bytes > target_bytes_per_subtask)) {
            // Only add groups with at least 1 rowset that needs compaction
            if (!current_group.rowsets.empty()) {
                groups.push_back(std::move(current_group));
                current_group = SubtaskGroup();
                current_group.type = SubtaskType::NORMAL;
                current_group.total_bytes = 0;
            }
        }

        current_group.rowsets.push_back(std::move(rowset));
        current_group.total_bytes += rowset_bytes;
    }

    // Add the last group
    if (!current_group.rowsets.empty()) {
        groups.push_back(std::move(current_group));
    }

    return groups;
}

std::vector<SubtaskGroup> TabletParallelCompactionManager::_create_unshare_subtask_groups(
        int64_t tablet_id, const std::vector<RowsetPtr>& rowsets, int32_t max_parallel, int64_t max_bytes_per_subtask) {
    if (rowsets.empty() || max_parallel <= 1 || max_bytes_per_subtask <= 0) {
        return {};
    }
    // A subtask reads with the newest schema of its own inputs. Without the rowset of a delete predicate among them, that
    // schema may lack a column the predicate names.
    if (std::any_of(rowsets.begin(), rowsets.end(),
                    [](const RowsetPtr& rowset) { return rowset->metadata().has_delete_predicate(); })) {
        return {};
    }

    int64_t total_bytes = 0;
    int32_t max_physical_parts = 0;
    for (const auto& rowset : rowsets) {
        total_bytes += rowset->data_size();
        // Segment-range compaction keeps at least two segments in each part. A
        // one-part rowset is represented by a NORMAL group and is still rewritten.
        max_physical_parts += std::max<int32_t>(1, rowset->num_segments() / 2);
    }
    int32_t target_parts = static_cast<int32_t>((total_bytes + max_bytes_per_subtask - 1) / max_bytes_per_subtask);
    target_parts = std::min({max_parallel, max_physical_parts, target_parts});
    if (target_parts <= 1) {
        VLOG(1) << "Parallel UNSHARE fallback: tablet=" << tablet_id << ", rowsets=" << rowsets.size()
                << ", bytes=" << total_bytes << ", max_parallel=" << max_parallel;
        return {};
    }

    std::vector<SubtaskGroup> groups;
    if (static_cast<int32_t>(rowsets.size()) >= target_parts) {
        // There are enough rowsets to parallelize without splitting a rowset. Keep
        // metadata order and form exactly target_parts whole-rowset groups.
        int64_t remaining_bytes = total_bytes;
        int32_t remaining_groups = target_parts;
        SubtaskGroup current;
        current.type = SubtaskType::NORMAL;
        for (size_t i = 0; i < rowsets.size(); ++i) {
            const auto& rowset = rowsets[i];
            current.rowsets.push_back(rowset);
            current.total_bytes += rowset->data_size();
            remaining_bytes -= rowset->data_size();

            const size_t remaining_rowsets = rowsets.size() - i - 1;
            const int64_t target_bytes =
                    remaining_groups > 0 ? (current.total_bytes + remaining_bytes) / remaining_groups : 0;
            if (remaining_groups > 1 && remaining_rowsets >= static_cast<size_t>(remaining_groups - 1) &&
                current.total_bytes >= target_bytes) {
                groups.push_back(std::move(current));
                current = SubtaskGroup();
                current.type = SubtaskType::NORMAL;
                --remaining_groups;
            }
        }
        if (!current.rowsets.empty()) {
            groups.push_back(std::move(current));
        }
    } else {
        // Start with one part per rowset, then give extra slots to the rowset
        // with the largest remaining bytes per part.
        std::vector<int32_t> part_counts(rowsets.size(), 1);
        int32_t assigned_parts = static_cast<int32_t>(rowsets.size());
        while (assigned_parts < target_parts) {
            size_t best = rowsets.size();
            double best_score = -1;
            for (size_t i = 0; i < rowsets.size(); ++i) {
                int32_t max_parts = std::max<int32_t>(1, rowsets[i]->num_segments() / 2);
                if (part_counts[i] >= max_parts) {
                    continue;
                }
                double score = static_cast<double>(rowsets[i]->data_size()) / part_counts[i];
                if (score > best_score) {
                    best = i;
                    best_score = score;
                }
            }
            if (best == rowsets.size()) {
                break;
            }
            ++part_counts[best];
            ++assigned_parts;
        }

        for (size_t i = 0; i < rowsets.size(); ++i) {
            const auto& rowset = rowsets[i];
            const int32_t part_count = part_counts[i];
            if (part_count == 1) {
                SubtaskGroup group;
                group.type = SubtaskType::NORMAL;
                group.rowsets.push_back(rowset);
                group.total_bytes = rowset->data_size();
                groups.push_back(std::move(group));
                continue;
            }

            const int32_t total_segments = rowset->num_segments();
            int32_t segment_start = 0;
            for (int32_t part = 0; part < part_count; ++part) {
                int32_t remaining_segments = total_segments - segment_start;
                int32_t remaining_parts = part_count - part;
                int32_t segments_in_part = (remaining_segments + remaining_parts - 1) / remaining_parts;
                int32_t segment_end = segment_start + segments_in_part;

                SubtaskGroup group;
                group.type = SubtaskType::LARGE_ROWSET_PART;
                group.large_rowset = rowset;
                group.large_rowset_id = rowset->id();
                group.segment_start = segment_start;
                group.segment_end = segment_end;
                group.total_bytes =
                        part + 1 == part_count
                                ? rowset->data_size() - (rowset->data_size() * segment_start / total_segments)
                                : rowset->data_size() * segments_in_part / total_segments;
                groups.push_back(std::move(group));
                segment_start = segment_end;
            }
        }
    }

    VLOG(1) << "Parallel UNSHARE: tablet=" << tablet_id << " created " << groups.size() << " physical subtasks for "
            << rowsets.size() << " shared rowsets, bytes=" << total_bytes;
    return groups;
}

Status TabletParallelCompactionManager::_validate_unshare_group_coverage(const std::vector<RowsetPtr>& rowsets,
                                                                         const std::vector<SubtaskGroup>& groups) {
    struct Coverage {
        int64_t segment_count = 0;
        bool whole_rowset = false;
        std::vector<std::pair<int32_t, int32_t>> segment_ranges;
    };
    std::unordered_map<uint32_t, Coverage> coverage;
    for (const auto& rowset : rowsets) {
        if (!coverage.emplace(rowset->id(), Coverage{rowset->num_segments(), false, {}}).second) {
            return Status::InternalError(fmt::format("duplicate UNSHARE input rowset {}", rowset->id()));
        }
    }

    for (const auto& group : groups) {
        if (group.type == SubtaskType::RANGE_SPLIT) {
            return Status::InternalError("parallel UNSHARE must not use sort-key range subtasks");
        }
        if (group.type == SubtaskType::NORMAL) {
            for (const auto& rowset : group.rowsets) {
                auto it = coverage.find(rowset->id());
                if (it == coverage.end() || it->second.whole_rowset || !it->second.segment_ranges.empty()) {
                    return Status::InternalError(
                            fmt::format("UNSHARE rowset {} is missing or covered more than once", rowset->id()));
                }
                it->second.whole_rowset = true;
            }
            continue;
        }

        auto it = coverage.find(group.large_rowset_id);
        if (it == coverage.end() || group.large_rowset == nullptr ||
            group.large_rowset->id() != group.large_rowset_id || it->second.whole_rowset || group.segment_start < 0 ||
            group.segment_start >= group.segment_end || group.segment_end > it->second.segment_count) {
            return Status::InternalError(
                    fmt::format("invalid UNSHARE segment coverage for rowset {}", group.large_rowset_id));
        }
        it->second.segment_ranges.emplace_back(group.segment_start, group.segment_end);
    }

    for (auto& [rowset_id, item] : coverage) {
        if (item.whole_rowset) {
            continue;
        }
        std::sort(item.segment_ranges.begin(), item.segment_ranges.end());
        int32_t next_segment = 0;
        for (const auto& [begin, end] : item.segment_ranges) {
            if (begin != next_segment) {
                return Status::InternalError(fmt::format(
                        "parallel UNSHARE rowset {} has a gap/overlap before segment {}", rowset_id, begin));
            }
            next_segment = end;
        }
        if (next_segment != item.segment_count) {
            return Status::InternalError(fmt::format("parallel UNSHARE rowset {} covers {} of {} segments", rowset_id,
                                                     next_segment, item.segment_count));
        }
    }
    return Status::OK();
}

std::vector<SubtaskGroup> TabletParallelCompactionManager::_create_subtask_groups(int64_t tablet_id,
                                                                                  std::vector<RowsetPtr> rowsets,
                                                                                  int32_t max_parallel,
                                                                                  int64_t max_bytes_per_subtask,
                                                                                  bool is_pk_table) {
    // Perform validation checks similar to split_rowsets_into_groups
    RowsetStats stats = _calculate_rowset_stats(rowsets);

    // Check early return conditions for falling back to normal compaction.
    constexpr int64_t kMinSegmentsForParallel = 4; // 2 subtasks * 2 segments each
    bool not_enough_segments = stats.total_segments < kMinSegmentsForParallel;

    if (stats.total_bytes <= max_bytes_per_subtask || max_parallel <= 1 || stats.has_delete_predicate ||
        not_enough_segments) {
        std::string reason = stats.has_delete_predicate
                                     ? "has_delete_predicate"
                                     : (max_parallel <= 1)
                                               ? "max_parallel<=1"
                                               : not_enough_segments ? "not_enough_segments" : "data_size_small";
        VLOG(1) << "Parallel compaction: tablet=" << tablet_id << " fallback to normal compaction (" << reason
                << "): " << rowsets.size() << " rowsets, " << stats.total_segments << " segments, " << stats.total_bytes
                << " bytes";
        return {};
    }

    // Try range split if enabled and applicable
    if (config::enable_lake_compaction_range_split && _can_use_range_split(rowsets)) {
        auto range_groups = _create_range_split_groups(tablet_id, rowsets, max_parallel, max_bytes_per_subtask);
        if (!range_groups.empty()) {
            return range_groups;
        }
        VLOG(1) << "Range split fallback for tablet=" << tablet_id << ", using existing strategy";
    }

    std::vector<SubtaskGroup> all_groups;

    // Separate large rowsets (to be split) from small rowsets (to be grouped)
    std::vector<RowsetPtr> large_rowsets;
    std::vector<RowsetPtr> small_rowsets;

    for (auto& rowset : rowsets) {
        if (_is_large_rowset_for_split(rowset, max_bytes_per_subtask)) {
            large_rowsets.push_back(std::move(rowset));
        } else {
            small_rowsets.push_back(std::move(rowset));
        }
    }

    VLOG(1) << "Create subtask groups: tablet=" << tablet_id << ", large_rowsets=" << large_rowsets.size()
            << ", small_rowsets=" << small_rowsets.size() << ", max_parallel=" << max_parallel
            << ", max_bytes_per_subtask=" << max_bytes_per_subtask;

    // Track remaining parallel slots
    int32_t remaining_parallel = max_parallel;

    // Process large rowsets first, ensuring each large rowset's split is complete.
    // Strategy:
    // 1. If a large rowset can be split within remaining_parallel slots, split it normally
    // 2. If a large rowset needs more slots than remaining_parallel AND remaining_parallel >= 2,
    //    cap it to remaining_parallel (allowing it to exceed max_bytes_per_subtask to ensure completeness)
    // 3. If remaining_parallel < 2, skip this large rowset (splitting with only 1 slot is meaningless)
    // 4. If no slots remain, skip this large rowset entirely (it won't participate in this compaction)
    for (auto& large_rowset : large_rowsets) {
        if (remaining_parallel <= 0) {
            VLOG(1) << "Skipping large rowset " << large_rowset->id()
                    << " - no remaining parallel slots (max_parallel=" << max_parallel << ")";
            continue;
        }

        // Calculate how many subtasks this rowset would need based on target_bytes_per_subtask
        int64_t total_data_size = large_rowset->data_size();
        int32_t ideal_subtasks = 1;
        if (max_bytes_per_subtask > 0) {
            ideal_subtasks =
                    static_cast<int32_t>((total_data_size + max_bytes_per_subtask - 1) / max_bytes_per_subtask);
        }

        // If ideal_subtasks > remaining_parallel, we need to cap it.
        // But capping only makes sense if remaining_parallel >= 2 (splitting with 1 slot is meaningless)
        if (ideal_subtasks > remaining_parallel && remaining_parallel < 2) {
            VLOG(1) << "Skipping large rowset " << large_rowset->id() << " - needs " << ideal_subtasks
                    << " subtasks but only " << remaining_parallel << " slots remaining (need at least 2 to split)";
            continue;
        }

        // Cap to remaining_parallel if needed (this may exceed max_bytes_per_subtask per group)
        int32_t actual_max_subtasks = std::min(ideal_subtasks, remaining_parallel);

        auto split_groups = _split_large_rowset(large_rowset, max_bytes_per_subtask, actual_max_subtasks);

        if (!split_groups.empty()) {
            remaining_parallel -= static_cast<int32_t>(split_groups.size());
            for (auto& g : split_groups) {
                all_groups.push_back(std::move(g));
            }
        }
    }

    // Group small rowsets into the remaining parallel slots
    if (remaining_parallel > 0 && !small_rowsets.empty()) {
        auto small_groups = _group_small_rowsets(std::move(small_rowsets), max_bytes_per_subtask, is_pk_table);
        for (auto& g : small_groups) {
            if (remaining_parallel <= 0) {
                VLOG(1) << "Skipping remaining small rowset groups - no remaining parallel slots";
                break;
            }
            // Only add groups that are valid for compaction (>= 2 rowsets or 1 overlapped rowset)
            if (g.rowsets.size() >= 2 || (g.rowsets.size() == 1 && g.rowsets[0]->is_overlapped() &&
                                          g.rowsets[0]->metadata().segment_metas_size() >= 2)) {
                all_groups.push_back(std::move(g));
                remaining_parallel--;
            } else {
                VLOG(1) << "Skipping small group with " << g.rowsets.size() << " rowsets (not enough for compaction)";
            }
        }
    }

    VLOG(1) << "Created " << all_groups.size() << " subtask groups for tablet " << tablet_id
            << " (max_parallel=" << max_parallel << ", used=" << (max_parallel - remaining_parallel) << ")";

    return all_groups;
}

StatusOr<int> TabletParallelCompactionManager::submit_subtasks_from_groups(
        const std::shared_ptr<TabletParallelCompactionState>& state_ptr, std::vector<SubtaskGroup> groups,
        bool force_base_compaction, ThreadPool* thread_pool, const AcquireTokenFunc& acquire_token,
        const ReleaseTokenFunc& release_token, const ReturnTokenFunc& return_token, int* submitted_out,
        int32_t reserved_tokens) {
    int64_t tablet_id = state_ptr->tablet_id;
    int64_t txn_id = state_ptr->txn_id;
    int64_t version = state_ptr->version;
    int32_t max_parallel = state_ptr->max_parallel;

    // The tokens the caller reserved are settled here from now on. A plan that needs fewer of them than were
    // reserved -- or no plan at all -- gives the surplus back before anything else can fail.
    int32_t total_groups = static_cast<int32_t>(groups.size());
    int32_t tokens_acquired = std::max<int32_t>(0, reserved_tokens);
    for (; tokens_acquired > total_groups; tokens_acquired--) {
        return_token();
    }

    if (groups.empty()) {
        cleanup_tablet(tablet_id, txn_id);
        return Status::NotFound(strings::Substitute("No groups to submit: tablet_id=$0, txn_id=$1", tablet_id, txn_id));
    }

    // Hold one token per subtask before submitting any, to ensure atomic submission of all subtasks.
    // This prevents partial large-rowset splits which would cause data loss:
    // if only some subtasks of a large rowset split are created, get_merged_txn_log()
    // would treat the partial split as complete and the first subtask would delete
    // the original rowset, dropping segments that never got a subtask.
    //
    // create_parallel_tasks() reserves the tokens before it settles the plan and passes them in, so this
    // loop has nothing left to acquire for it. A caller that reserved none gets them here, all or nothing.
    if (state_ptr->is_unshare) {
        std::lock_guard<std::mutex> lock(state_ptr->mutex);
        state_ptr->expected_unshare_subtask_count = total_groups;
    }

    for (int32_t i = tokens_acquired; i < total_groups; i++) {
        if (!acquire_token()) {
            LOG(WARNING) << "Parallel compaction: failed to acquire limiter token " << i << "/" << total_groups
                         << " for tablet " << tablet_id << ", txn_id=" << txn_id << ". Releasing " << tokens_acquired
                         << " acquired tokens.";
            // Hand back the tokens acquired so far; none of them ran anything.
            for (int32_t j = 0; j < tokens_acquired; j++) {
                return_token();
            }
            cleanup_tablet(tablet_id, txn_id);
            return Status::ResourceBusy(strings::Substitute(
                    "Failed to acquire all limiter tokens: tablet_id=$0, txn_id=$1, acquired=$2, total=$3", tablet_id,
                    txn_id, tokens_acquired, total_groups));
        }
        tokens_acquired++;
    }

    VLOG(1) << "Parallel compaction: acquired all " << tokens_acquired << " tokens for tablet " << tablet_id
            << ", txn_id=" << txn_id;

    int subtasks_created = 0;
    int64_t submitted_bytes = 0;

    // All `total_groups` tokens are held from here on, and each submitted subtask releases its own on
    // completion. Every ordinary exit below settles the rest explicitly and sets `tokens_settled`; an exception
    // would otherwise strand them, and with compact_threads defaulting to 4, leaking a couple per failure
    // starves lake compaction for the whole BE until it restarts. So install this guard immediately after the
    // acquisition succeeds -- everything below it, including the split bookkeeping, can throw std::bad_alloc.
    //
    // The tokens go back through return_token(), not release_token(false): they never ran a subtask, and
    // reporting them as successful completions would let one planning failure restore concurrency that the
    // limiter had reduced under memory pressure.
    bool tokens_settled = false;
    DeferOp release_unused_tokens([&] {
        if (tokens_settled) {
            return;
        }
        for (int32_t j = subtasks_created; j < total_groups; j++) {
            return_token();
        }
    });

    // Record expected split counts for each large rowset as a safety net.
    // Even though we've acquired all tokens, thread pool submission can still fail.
    // This allows get_merged_txn_log() to detect incomplete splits.
    {
        std::unordered_map<uint32_t, int32_t> expected_counts;
        int32_t range_split_count = 0;
        for (const auto& group : groups) {
            if (group.type == SubtaskType::LARGE_ROWSET_PART) {
                expected_counts[group.large_rowset_id]++;
            } else if (group.type == SubtaskType::RANGE_SPLIT) {
                range_split_count++;
            }
        }
        if (!expected_counts.empty() || range_split_count > 0) {
            std::lock_guard<std::mutex> lock(state_ptr->mutex);
            state_ptr->expected_large_rowset_split_counts = std::move(expected_counts);
            if (range_split_count > 0) {
                state_ptr->expected_range_split_count = range_split_count;
            }
        }
    }

    // Now create and submit all subtasks. Since we've acquired all tokens,
    // we won't have partial large-rowset splits due to token exhaustion.
    // Thread pool submission failures are still possible but rare.
    for (size_t group_idx = 0; group_idx < groups.size(); group_idx++) {
        auto& group = groups[group_idx];
        int32_t subtask_id = static_cast<int32_t>(group_idx);

        // Nothing below is exception-safe on its own: the bookkeeping (vector growth, the
        // running_subtasks[] node allocation) and submit_func() itself can throw std::bad_alloc. If that
        // happens once this subtask has been registered but before it was handed to the thread pool, the
        // entry would describe a subtask that never runs, so running_subtasks could never drain and
        // is_complete() (`running_subtasks.empty() && total_subtasks_created > 0`) would never become true
        // -- the tablet would never call finish_task() and its compact RPC would hang. Undo the
        // registration while unwinding so the state keeps describing only subtasks that are really running.
        bool registered = false;
        bool submitted = false;
        DeferOp rollback_registration([&] {
            if (!registered || submitted) {
                return;
            }
            bool nothing_left_running = false;
            {
                std::lock_guard<std::mutex> lock(state_ptr->mutex);
                auto it = state_ptr->running_subtasks.find(subtask_id);
                if (it != state_ptr->running_subtasks.end()) {
                    unmark_rowsets_compacting(state_ptr.get(), it->second.input_rowset_ids);
                    if (group.type == SubtaskType::LARGE_ROWSET_PART) {
                        auto& split_ids = state_ptr->large_rowset_split_groups[group.large_rowset_id];
                        split_ids.erase(std::remove(split_ids.begin(), split_ids.end(), subtask_id), split_ids.end());
                    }
                    state_ptr->running_subtasks.erase(it);
                    state_ptr->total_subtasks_created--;
                }
                nothing_left_running = state_ptr->running_subtasks.empty();
            }
            _running_subtasks--;
            if (nothing_left_running && submitted_out != nullptr) {
                // Every subtask submitted so far has already completed, and each of those completions saw
                // this registration still present -- is_complete() requires running_subtasks to be empty --
                // so none of them performed the completion transition. Removing the entry here does not
                // re-check it, and no further completion is coming, so nothing would ever call finish_task()
                // and the compact RPC would hang. Report that no subtask owns this tablet's completion, which
                // sends the caller down the fallback path instead.
                *submitted_out = 0;
            }
        });

        // Collect rowset IDs
        std::vector<uint32_t> rowset_ids;
        int64_t input_bytes = group.total_bytes;

        if (group.type == SubtaskType::NORMAL) {
            for (const auto& rowset : group.rowsets) {
                rowset_ids.push_back(rowset->id());
            }
        } else if (group.type == SubtaskType::LARGE_ROWSET_PART) {
            rowset_ids.push_back(group.large_rowset_id);
        } else if (group.type == SubtaskType::RANGE_SPLIT) {
            for (const auto& rowset : group.range_split_rowsets) {
                rowset_ids.push_back(rowset->id());
            }
        }
        submitted_bytes += input_bytes;

        // Mark rowsets as compacting and create subtask info
        {
            std::lock_guard<std::mutex> lock(state_ptr->mutex);
            mark_rowsets_compacting(state_ptr.get(), rowset_ids);

            SubtaskInfo info;
            info.subtask_id = subtask_id;
            info.input_rowset_ids = rowset_ids;
            info.input_bytes = input_bytes;
            info.start_time = ::time(nullptr);
            info.enqueue_time_ns = MonotonicNanos();
            info.type = group.type;
            if (group.type == SubtaskType::LARGE_ROWSET_PART) {
                info.large_rowset_id = group.large_rowset_id;
                info.segment_start = group.segment_start;
                info.segment_end = group.segment_end;

                // Record in large_rowset_split_groups for tracking
                state_ptr->large_rowset_split_groups[group.large_rowset_id].push_back(subtask_id);
            } else if (group.type == SubtaskType::RANGE_SPLIT) {
                info.range_lower_bound = group.range_lower_bound;
                info.range_upper_bound = group.range_upper_bound;
                state_ptr->is_range_split = true;
                if (state_ptr->range_split_input_rowset_ids.empty()) {
                    state_ptr->range_split_input_rowset_ids = rowset_ids;
                }
            }
            state_ptr->running_subtasks[subtask_id] = std::move(info);
            state_ptr->total_subtasks_created++;
        }

        _running_subtasks++;
        // From here on the subtask is registered: rollback_registration owns undoing it until the submit
        // below succeeds.
        registered = true;

        // Test hook for the opposite window of ":after_submit": lets a test throw while this subtask is
        // registered but has NOT been handed to the thread pool, which is the case rollback_registration
        // exists for.
        TEST_SYNC_POINT("TabletParallelCompactionManager::submit_subtasks_from_groups:after_register");

        // Submit task to thread pool (token already acquired)
        Status submit_st;
        if (group.type == SubtaskType::NORMAL) {
            auto rowsets = std::move(group.rowsets);
            submit_st = thread_pool->submit_func([this, tablet_id, txn_id, subtask_id, rowsets = std::move(rowsets),
                                                  version, force_base_compaction, release_token]() mutable {
                execute_subtask(tablet_id, txn_id, subtask_id, std::move(rowsets), version, force_base_compaction,
                                release_token);
            });
        } else if (group.type == SubtaskType::LARGE_ROWSET_PART) {
            auto large_rowset = group.large_rowset;
            auto large_rowset_id = group.large_rowset_id;
            auto segment_start = group.segment_start;
            auto segment_end = group.segment_end;
            submit_st = thread_pool->submit_func([this, tablet_id, txn_id, subtask_id, large_rowset, large_rowset_id,
                                                  segment_start, segment_end, version, force_base_compaction,
                                                  release_token]() mutable {
                execute_subtask_segment_range(tablet_id, txn_id, subtask_id, large_rowset, large_rowset_id,
                                              segment_start, segment_end, version, force_base_compaction,
                                              release_token);
            });
        } else if (group.type == SubtaskType::RANGE_SPLIT) {
            auto all_rowsets = group.range_split_rowsets;
            auto range_lower = group.range_lower_bound;
            auto range_upper = group.range_upper_bound;
            auto lower_inc = group.range_lower_inclusive;
            auto upper_inc = group.range_upper_inclusive;
            auto first_range = group.is_first_range;
            auto last_range = group.is_last_range;
            submit_st = thread_pool->submit_func(
                    [this, tablet_id, txn_id, subtask_id, all_rowsets = std::move(all_rowsets),
                     range_lower = std::move(range_lower), range_upper = std::move(range_upper), lower_inc, upper_inc,
                     first_range, last_range, version, force_base_compaction, release_token]() mutable {
                        execute_subtask_range_split(tablet_id, txn_id, subtask_id, std::move(all_rowsets), range_lower,
                                                    range_upper, lower_inc, upper_inc, first_range, last_range, version,
                                                    force_base_compaction, release_token);
                    });
        }

        if (!submit_st.ok()) {
            LOG(WARNING) << "Parallel compaction: failed to submit subtask " << subtask_id << " for tablet "
                         << tablet_id << ": " << submit_st;
            // Revert state changes
            {
                std::lock_guard<std::mutex> lock(state_ptr->mutex);
                unmark_rowsets_compacting(state_ptr.get(), rowset_ids);
                state_ptr->running_subtasks.erase(subtask_id);
                state_ptr->total_subtasks_created--;
                if (group.type == SubtaskType::LARGE_ROWSET_PART) {
                    auto& split_ids = state_ptr->large_rowset_split_groups[group.large_rowset_id];
                    split_ids.erase(std::remove(split_ids.begin(), split_ids.end(), subtask_id), split_ids.end());
                }
            }
            _running_subtasks--;
            // This branch has just undone the registration itself; stop rollback_registration from
            // repeating it.
            registered = false;

            // Hand back the token of this subtask, which never ran, and those of the groups after it.
            return_token();
            int32_t remaining_tokens = total_groups - static_cast<int32_t>(group_idx) - 1;
            for (int32_t j = 0; j < remaining_tokens; j++) {
                return_token();
            }
            // This branch has accounted for every unused token; release_unused_tokens must not repeat it,
            // whether we return just below or break out of the loop.
            tokens_settled = true;

            if (subtasks_created == 0) {
                cleanup_tablet(tablet_id, txn_id);
                return submit_st;
            }
            // Note: If some subtasks were already submitted, we break and let them run.
            // This is a thread pool submission failure, not a token acquisition failure,
            // so partial execution is acceptable for NORMAL type groups.
            // For LARGE_ROWSET_PART groups, the incomplete split detection in
            // get_merged_txn_log will handle this case.
            break;
        }

        subtasks_created++;
        // The subtask is now owned by the thread pool and will report its own completion, so the
        // registration must survive this scope.
        submitted = true;
        if (submitted_out != nullptr) {
            *submitted_out = subtasks_created;
        }

        // Test hook: lets a test throw from here, i.e. *after* a subtask has been submitted and is running.
        // A throw in this window must not route the tablet into the caller's fallback path, or the tablet
        // would get a second CompactionTaskContext and thus a second finish_task().
        TEST_SYNC_POINT("TabletParallelCompactionManager::submit_subtasks_from_groups:after_submit");

        if (group.type == SubtaskType::NORMAL) {
            VLOG(1) << "Parallel compaction: created NORMAL subtask " << subtask_id << " for tablet " << tablet_id
                    << ", txn_id=" << txn_id << ", rowsets=" << rowset_ids.size() << ", input_bytes=" << input_bytes;
        } else if (group.type == SubtaskType::LARGE_ROWSET_PART) {
            VLOG(1) << "Parallel compaction: created LARGE_ROWSET_PART subtask " << subtask_id << " for tablet "
                    << tablet_id << ", txn_id=" << txn_id << ", large_rowset_id=" << group.large_rowset_id
                    << ", segment_range=[" << group.segment_start << "," << group.segment_end << ")"
                    << ", input_bytes=" << input_bytes;
        } else if (group.type == SubtaskType::RANGE_SPLIT) {
            VLOG(1) << "Parallel compaction: created RANGE_SPLIT subtask " << subtask_id << " for tablet " << tablet_id
                    << ", txn_id=" << txn_id << ", is_first=" << group.is_first_range
                    << ", is_last=" << group.is_last_range << ", input_bytes=" << input_bytes;
        }
    }
    // The loop ran to completion (or broke out after settling tokens itself), so nothing is stranded.
    tokens_settled = true;

    if (subtasks_created == 0) {
        cleanup_tablet(tablet_id, txn_id);
        return Status::NotFound(strings::Substitute(
                "Failed to create any subtask: tablet_id=$0, txn_id=$1, total_groups=$2, max_parallel=$3", tablet_id,
                txn_id, groups.size(), max_parallel));
    }

    VLOG(1) << "Parallel compaction: successfully created " << subtasks_created << " subtasks for tablet " << tablet_id
            << ", txn_id=" << txn_id << ", total_bytes=" << submitted_bytes;

    // No more subtasks will be registered for this tablet. Any subtask that finished while the remaining
    // groups were still being registered deliberately skipped the completion transition, so this is where
    // it gets run if they have all finished already.
    seal_submission(tablet_id, txn_id, state_ptr);

    return subtasks_created;
}

void TabletParallelCompactionManager::execute_subtask_segment_range(int64_t tablet_id, int64_t txn_id,
                                                                    int32_t subtask_id, const RowsetPtr& input_rowset,
                                                                    uint32_t large_rowset_id, int32_t segment_start,
                                                                    int32_t segment_end, int64_t version,
                                                                    bool force_base_compaction,
                                                                    const ReleaseTokenFunc& release_token) {
    VLOG(1) << "Executing parallel compaction segment-range subtask " << subtask_id << " for tablet " << tablet_id
            << ", txn_id=" << txn_id << ", large_rowset_id=" << large_rowset_id << ", segment_range=[" << segment_start
            << "," << segment_end << ")";

    // Get tablet state
    auto state = get_tablet_state(tablet_id, txn_id);
    if (state == nullptr) {
        _running_subtasks--;
        if (release_token) {
            release_token(false);
        }
        LOG(WARNING) << "Tablet state not found during segment-range subtask execution, tablet=" << tablet_id
                     << ", txn_id=" << txn_id << ", subtask_id=" << subtask_id;
        return;
    }

    // Create compaction context
    auto context = CompactionTaskContext::create_for_subtask(txn_id, tablet_id, version, force_base_compaction,
                                                             true /* skip_write_txnlog */, state->callback, subtask_id,
                                                             state->is_unshare);
    context->enable_tablet_write_log = state->callback != nullptr && state->callback->enable_tablet_write_log();

    auto start_time = ::time(nullptr);
    auto start_time_ns = MonotonicNanos();
    context->task_attempt_start_ns.store(start_time_ns, std::memory_order_release);
    context->start_time.store(start_time, std::memory_order_relaxed);
    context->stats->task_attempt_count++;
    context->runs.fetch_add(1, std::memory_order_relaxed);

    {
        std::lock_guard<std::mutex> lock(state->mutex);
        auto it = state->running_subtasks.find(subtask_id);
        if (it != state->running_subtasks.end()) {
            int64_t enqueue_time = it->second.start_time;
            int64_t in_queue_time_sec = start_time > enqueue_time ? (start_time - enqueue_time) : 0;
            context->stats->in_queue_time_sec += in_queue_time_sec;
            if (it->second.enqueue_time_ns > 0 && start_time_ns > it->second.enqueue_time_ns) {
                context->stats->queue_wait_ns += start_time_ns - it->second.enqueue_time_ns;
            }
            context->subtask_input_rowsets = static_cast<int64_t>(it->second.input_rowset_ids.size());
            context->publish_stats_snapshot();
            it->second.context = context.get();
        }
    }

    // Get tablet metadata and build the segment-range compaction task.
    auto task_prepare_start_ns = MonotonicNanos();
    auto tablet_or = _tablet_mgr->get_tablet(tablet_id, version);
    if (!tablet_or.ok()) {
        LOG(WARNING) << "Failed to get tablet for segment-range subtask " << subtask_id << ": " << tablet_or.status();
        context->status = tablet_or.status();
        context->stats->task_prepare_ns += MonotonicNanos() - task_prepare_start_ns;
        context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
        context->task_attempt_start_ns.store(0, std::memory_order_release);
        context->finish_time.store(std::max<int64_t>(::time(nullptr), start_time), std::memory_order_release);
        if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
            LOG(INFO) << "Parallel segment-range compaction task finished. tablet_id=" << tablet_id
                      << " version=" << version << " txn_id=" << txn_id << " subtask_id=" << subtask_id
                      << " status=" << context->status << " profile=" << context->stats->to_json_stats();
        }
        // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
        if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), false) && release_token) {
            release_token(false);
        }
        return;
    }

    auto& tablet = tablet_or.value();
    const auto& metadata = tablet.metadata();

    // Find the rowset index in metadata
    int rowset_index = -1;
    for (int i = 0; i < metadata->rowsets_size(); i++) {
        if (metadata->rowsets(i).id() == large_rowset_id) {
            rowset_index = i;
            break;
        }
    }

    if (rowset_index < 0) {
        LOG(WARNING) << "Rowset " << large_rowset_id << " not found in metadata for tablet " << tablet_id;
        context->status = Status::NotFound(strings::Substitute("Rowset $0 not found in metadata", large_rowset_id));
        context->stats->task_prepare_ns += MonotonicNanos() - task_prepare_start_ns;
        context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
        context->task_attempt_start_ns.store(0, std::memory_order_release);
        context->finish_time.store(std::max<int64_t>(::time(nullptr), start_time), std::memory_order_release);
        if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
            LOG(INFO) << "Parallel segment-range compaction task finished. tablet_id=" << tablet_id
                      << " version=" << version << " txn_id=" << txn_id << " subtask_id=" << subtask_id
                      << " status=" << context->status << " profile=" << context->stats->to_json_stats();
        }
        // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
        if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), false) && release_token) {
            release_token(false);
        }
        return;
    }

    // Create segment-range rowset
    auto segment_range_rowset =
            std::make_shared<Rowset>(_tablet_mgr, metadata, rowset_index, segment_start, segment_end);

    // Create compaction task using segment-range rowset
    std::vector<RowsetPtr> input_rowsets;
    input_rowsets.push_back(std::move(segment_range_rowset));

    auto compaction_task_or = _tablet_mgr->compact(context.get(), std::move(input_rowsets));
    context->stats->task_prepare_ns += MonotonicNanos() - task_prepare_start_ns;
    if (!compaction_task_or.ok()) {
        LOG(WARNING) << "Failed to create compaction task for segment-range subtask " << subtask_id << ": "
                     << compaction_task_or.status();
        context->status = compaction_task_or.status();
        context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
        context->task_attempt_start_ns.store(0, std::memory_order_release);
        context->finish_time.store(std::max<int64_t>(::time(nullptr), start_time), std::memory_order_release);
        if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
            LOG(INFO) << "Parallel segment-range compaction task finished. tablet_id=" << tablet_id
                      << " version=" << version << " txn_id=" << txn_id << " subtask_id=" << subtask_id
                      << " status=" << context->status << " profile=" << context->stats->to_json_stats();
        }
        const bool mem_limit_exceeded = compaction_task_or.status().is_mem_limit_exceeded() ||
                                        compaction_task_or.status().is_mem_alloc_failed();
        // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
        if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), mem_limit_exceeded) &&
            release_token) {
            release_token(mem_limit_exceeded);
        }
        return;
    }

    const auto& compaction_task = compaction_task_or.value();
    // Execute compaction
    auto cancel_func = [this, tablet_id, txn_id, subtask_id, version]() {
        auto state = get_tablet_state(tablet_id, txn_id);
        if (state == nullptr) {
            return Status::Cancelled(strings::Substitute(
                    "Tablet parallel compaction state has been cleaned up: tablet_id=$0, txn_id=$1, "
                    "version=$2, subtask_id=$3",
                    tablet_id, txn_id, version, subtask_id));
        }
        // Also honour a cancellation of the originating request. abort() and the request deadline are
        // recorded on the callback, not on the tablet state, so without this a subtask keeps burning IO
        // and CPU to completion for a txn that FE has already given up on.
        std::shared_ptr<CompactionTaskCallback> callback;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            callback = state->callback;
        }
        if (callback != nullptr) {
            RETURN_IF_ERROR(callback->has_error());
        }
        return Status::OK();
    };

    ThreadPool* flush_pool = nullptr;
    if (config::lake_enable_compaction_async_write) {
        flush_pool = StorageEngine::instance()->lake_memtable_flush_executor()->get_thread_pool();
    }

    auto task_execute_start_ns = MonotonicNanos();
    context->task_execute_start_ns.store(task_execute_start_ns, std::memory_order_release);
    auto exec_st = compaction_task->execute(cancel_func, flush_pool);
    context->stats->task_execute_ns += MonotonicNanos() - task_execute_start_ns;
    context->task_execute_start_ns.store(0, std::memory_order_release);
    context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
    context->task_attempt_start_ns.store(0, std::memory_order_release);
    context->publish_stats_snapshot();

    auto finish_time = std::max<int64_t>(::time(nullptr), start_time);
    auto cost = finish_time - start_time;

    if (!exec_st.ok()) {
        LOG(WARNING) << "Segment-range compaction subtask " << subtask_id << " failed for tablet " << tablet_id << ": "
                     << exec_st << ", cost=" << cost << "s";
        context->status = exec_st;
    } else {
        VLOG(1) << "Segment-range compaction subtask " << subtask_id << " completed for tablet " << tablet_id
                << ", cost=" << cost << "s";

        // For segment-range subtask, we need to set segment_range in OpCompaction
        if (context->txn_log != nullptr && context->txn_log->has_op_compaction()) {
            auto* op_compaction = context->txn_log->mutable_op_compaction();
            op_compaction->set_segment_range_start(segment_start);
            op_compaction->set_segment_range_end(segment_end);
        }
    }

    context->finish_time.store(finish_time, std::memory_order_release);

    if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
        LOG(INFO) << "Parallel segment-range compaction task finished. tablet_id=" << tablet_id
                  << " version=" << version << " txn_id=" << txn_id << " subtask_id=" << subtask_id
                  << " status=" << exec_st << " profile=" << context->stats->to_json_stats();
    }

    bool mem_limit_exceeded = exec_st.is_mem_limit_exceeded() || exec_st.is_mem_alloc_failed();
    // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
    if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), mem_limit_exceeded) && release_token) {
        release_token(mem_limit_exceeded);
    }
}

Status TabletParallelCompactionManager::_merge_subtask_lcrm_files(int64_t tablet_id, int64_t txn_id,
                                                                  const std::vector<FileMetaPB>& lcrm_files,
                                                                  const std::vector<int64_t>& num_rows_per_subtask,
                                                                  TxnLogPB_OpCompaction* merged_compaction) {
    if (lcrm_files.empty()) {
        return Status::OK();
    }
    DCHECK(lcrm_files.size() == num_rows_per_subtask.size());

    ASSIGN_OR_RETURN(auto output_path, new_lake_rows_mapper_filename(_tablet_mgr, tablet_id, txn_id));

    auto merge_impl = [&]() -> Status {
        RowsMapperBuilder builder(output_path);

        static constexpr size_t kBatchSize = 65536;
        int64_t total_rows = 0;

        for (size_t i = 0; i < lcrm_files.size(); i++) {
            const auto& lcrm_file = lcrm_files[i];
            int64_t num_rows = num_rows_per_subtask[i];
            if (num_rows <= 0) {
                continue;
            }

            RowsMapperIterator iter;
            FileInfo info;
            ASSIGN_OR_RETURN(info.path, lake_rows_mapper_filename(_tablet_mgr, tablet_id, lcrm_file.name()));
            if (lcrm_file.size() > 0) {
                info.size = lcrm_file.size();
            }
            RETURN_IF_ERROR(iter.open(info));

            int64_t remaining = num_rows;
            while (remaining > 0) {
                size_t fetch = std::min(remaining, (int64_t)kBatchSize);
                std::vector<uint64_t> batch;
                RETURN_IF_ERROR(iter.next_values(fetch, &batch));
                RETURN_IF_ERROR(builder.append(batch));
                remaining -= fetch;
            }
            RETURN_IF_ERROR(iter.status());
            total_rows += num_rows;
        }

        RETURN_IF_ERROR(builder.finalize());

        auto file_info = builder.file_info();
        if (!file_info.path.empty()) {
            to_file_meta_pb(file_info, merged_compaction->mutable_lcrm_file());
            VLOG(1) << "Merged " << lcrm_files.size() << " subtask LCRM files into " << file_info.path
                    << ", tablet=" << tablet_id << ", txn_id=" << txn_id << ", total_rows=" << total_rows
                    << ", size=" << (file_info.size.has_value() ? file_info.size.value() : -1);
        }

        return Status::OK();
    };

    auto st = merge_impl();
    if (!st.ok()) {
        (void)fs::delete_file(output_path);
    }
    return st;
}

// ================================================================================
// Range split related functions
// ================================================================================

bool TabletParallelCompactionManager::_plans_range_split(const std::vector<RowsetPtr>& rowsets, int32_t max_parallel,
                                                         int64_t max_bytes_per_subtask) {
    // The conditions under which _create_subtask_groups() gets to its range-split branch. They are repeated
    // here, not shared, because a difference only moves the point at which tokens are taken: the tokens are
    // accounted for either way.
    const RowsetStats stats = _calculate_rowset_stats(rowsets);
    constexpr int64_t kMinSegmentsForParallel = 4;
    if (stats.total_bytes <= max_bytes_per_subtask || max_parallel <= 1 || stats.has_delete_predicate ||
        stats.total_segments < kMinSegmentsForParallel) {
        return false;
    }
    return config::enable_lake_compaction_range_split && _can_use_range_split(rowsets);
}

bool TabletParallelCompactionManager::_can_use_range_split(const std::vector<RowsetPtr>& rowsets) {
    if (rowsets.empty()) {
        return false;
    }
    for (const auto& rowset : rowsets) {
        // A rowset in partial segments compaction (enable_lake_compaction_use_partial_segments) keeps the
        // segments this round does not compact: the ones compacted before and the ones left for later. A
        // task that compacts it lists them in its own output (Rowset::add_partial_compaction_segments_info).
        // Every range-split subtask is such a task over the same rowset, and the range-split merge
        // concatenates the outputs of all subtasks into one non-overlapping rowset, so those segments would
        // be referenced once per subtask and their rows read that many times.
        if (rowset->partial_segments_compaction()) {
            return false;
        }
        const auto& rowset_meta = rowset->metadata();
        if (rowset_meta.segment_metas_size() == 0) {
            return false;
        }
        for (const auto& segment_meta : rowset_meta.segment_metas()) {
            if (!has_segment_sort_key_bounds(segment_meta)) {
                return false;
            }
        }
    }
    return true;
}

// Returns true iff any of |rowset_meta|'s segments has a nonzero entry in |budget|, i.e. this
// rowset has something to sample and is therefore worth opening. |flat_index| is the running index
// of this rowset's FIRST segment in the tablet-wide per-segment budget vector. A rowset with no
// segments returns false (nothing to open).
//
// Mirrors tablet_splitter.cpp's rowset_wants_samples; this path has a single budget because one
// allocation funds both sampler paths (see _collect_segment_key_bounds).
static bool rowset_wants_samples(const std::vector<int64_t>& budget, size_t flat_index,
                                 const RowsetMetadataPB& rowset_meta) {
    for (int i = 0; i < rowset_meta.segment_metas_size(); ++i) {
        const size_t index = flat_index + static_cast<size_t>(i);
        // budget was filled by walking the same metadata this loop walks, so it is long enough;
        // bail out rather than index out of bounds if that ever stops holding.
        if (index >= budget.size()) return false;
        if (budget[index] > 0) return true;
    }
    return false;
}

StatusOr<std::vector<SegmentSplitInfo>> TabletParallelCompactionManager::_collect_segment_key_bounds(
        const std::vector<RowsetPtr>& rowsets, int64_t split_width) {
    // Protobuf-only pre-pass: the allocation needs row counts, not schemas, so no segment is opened
    // to compute it. Read the PER-SEGMENT num_rows, never the rowset's -- partial compaction splices
    // SegmentMetadataPB entries out of a rowset while adjusting the rowset total separately, so on
    // that path the two legitimately disagree and the rowset count would mis-weight every segment.
    //
    // Only the segments Rowset::load_segments will actually hand back can be sampled: under
    // partial-segment compaction it trims its result to
    // [next_compaction_offset, next_compaction_offset + num_segments()), so an out-of-window entry
    // is counted as ZERO rows here. Giving it a proportional share would
    // spend part of the cap on a segment that is never opened, leaving the segments actually being
    // compacted with a diluted budget and dropping some of them to coarse boundaries. Zeroed rather
    // than omitted, because this vector has to stay parallel to the flat_index walk below, and
    // allocate_sort_key_sample_budget already reads a zero row count as "skip, budget 0".
    //
    // Pre-computing the whole vector, rather than decrementing a running budget inside the loop, is
    // what makes the distribution proportional instead of first-come-first-served.
    std::vector<int64_t> segment_num_rows;
    for (const auto& rowset : rowsets) {
        const auto& rowset_meta = rowset->metadata();
        const int32_t num_segments = rowset_meta.segment_metas_size();
        int32_t window_start = 0;
        int32_t window_end = num_segments;
        if (rowset->partial_segments_compaction()) {
            window_start = std::min(num_segments, static_cast<int32_t>(rowset_meta.next_compaction_offset()));
            window_end = std::min(num_segments, window_start + static_cast<int32_t>(rowset->num_segments()));
        }
        for (int32_t i = 0; i < num_segments; ++i) {
            const bool in_window = i >= window_start && i < window_end;
            segment_num_rows.push_back(in_window ? rowset_meta.segment_metas(i).num_rows() : 0);
        }
    }
    // ONE allocation, spent on both sampler paths: unlike tablet split, range-split compaction is
    // about to read every one of these segments in full, so the data-page path costs it nothing it
    // was not already going to pay and needs no separate, smaller budget.
    const auto budget = allocate_sort_key_sample_budget(segment_num_rows, split_width);

    std::vector<SegmentSplitInfo> segments;
    // Running index of the current segment across all rowsets, i.e. the index into |budget|.
    size_t flat_index = 0;

    for (const auto& rowset : rowsets) {
        const auto& rowset_meta = rowset->metadata();
        int32_t num_segments = rowset_meta.segment_metas_size();
        int64_t rowset_data_size = rowset->data_size();
        int64_t rowset_num_rows = rowset->num_rows();
        const size_t rowset_flat_index = flat_index;
        flat_index += static_cast<size_t>(num_segments);

        // Opportunistically open this rowset's segments (already-constructed Rowset --
        // no schema-resolution risk, unlike tablet_splitter's synthetic-metadata callers)
        // and sample each one's sort key, gated by rowset_wants_samples so a tablet whose
        // sampling cap is 0 performs zero segment I/O.
        std::unordered_map<int32_t, Segment*> opened_by_meta_pos;
        std::vector<Rowset::LoadedSegment> loaded_segments; // keeps the Segments alive for this rowset's scope
        Schema rowset_schema;
        std::vector<uint32_t> sort_key_idxes;
        // The Schema above and the sort_key_idxes must BOTH come from this TabletSchema object: the
        // data-page sampler rejects a sort_key_idxes that is not its segment_schema's own --
        // silently, with empty samples -- because a divergent argument would publish split
        // boundaries in the wrong column order. nullptr => this rowset is not sampled at all.
        TabletSchemaCSPtr rowset_tablet_schema;
        if (rowset_wants_samples(budget, rowset_flat_index, rowset_meta) &&
            rowset->load_segments(&loaded_segments, /*fill_cache=*/false).ok()) {
            note_sort_key_sampling_rowset_opened();
            if (auto tablet_schema = rowset->tablet_schema(); tablet_schema != nullptr) {
                rowset_tablet_schema = tablet_schema;
                rowset_schema = ChunkHelper::convert_schema(tablet_schema);
                const auto& idxes = tablet_schema->sort_key_idxes();
                sort_key_idxes.assign(idxes.begin(), idxes.end());
            }
            for (auto& loaded : loaded_segments) {
                if (loaded.segment != nullptr) {
                    opened_by_meta_pos.emplace(loaded.segment_meta_pos, loaded.segment.get());
                }
            }
        }

        for (int meta_pos = 0; meta_pos < num_segments; ++meta_pos) {
            const auto& segment_meta = rowset_meta.segment_metas(meta_pos);
            SegmentSplitInfo segment;
            RETURN_IF_ERROR(decode_segment_sort_key_bounds(segment_meta, &segment.min_key, &segment.max_key));
            segment.num_rows = segment_meta.has_num_rows() ? segment_meta.num_rows() : 0;
            if (segment.num_rows > 0 && rowset_num_rows > 0) {
                // In double: the int64 product overflows for a large rowset with many rows in one segment
                // (100GB with 86 million rows in a segment is enough), and a wrapped size skews the ranges or
                // makes the splitter give up. The size is an estimate, so the rounding does not matter.
                segment.data_size = static_cast<int64_t>(static_cast<double>(rowset_data_size) * segment.num_rows /
                                                         rowset_num_rows);
            } else if (num_segments > 0) {
                segment.data_size = rowset_data_size / num_segments;
            }

            Segment* opened_segment = nullptr;
            if (auto it = opened_by_meta_pos.find(meta_pos); it != opened_by_meta_pos.end()) {
                opened_segment = it->second;
            }
            // load_index() is what parses the short key index page the free sampling path reads;
            // failing it (or failing to open the segment at all) leaves this segment coarse.
            if (rowset_tablet_schema != nullptr && opened_segment != nullptr && opened_segment->load_index().ok()) {
                const size_t index = rowset_flat_index + static_cast<size_t>(meta_pos);
                const int64_t target = index < budget.size() ? budget[index] : 0;
                RETURN_IF_ERROR(segment.load_samples(*opened_segment, rowset_schema, rowset_tablet_schema,
                                                     sort_key_idxes, target, /*data_page_target=*/target,
                                                     // This compaction is about to read all of this
                                                     // data anyway, so warming the cache is free.
                                                     /*fill_data_cache=*/true));
            }
            segments.push_back(std::move(segment));
        }
    }

    return segments;
}

OlapTuple TabletParallelCompactionManager::_variant_tuple_to_olap_tuple(const VariantTuple& vt) {
    OlapTuple olap;
    olap.reserve(vt.size());
    for (size_t i = 0; i < vt.size(); i++) {
        const auto& dv = vt[i];
        if (dv.value().is_null()) {
            olap.add_null();
        } else {
            olap.add_value(datum_to_string(dv.type().get(), dv.value()));
        }
    }
    return olap;
}

std::vector<SubtaskGroup> TabletParallelCompactionManager::_create_range_split_groups(
        int64_t tablet_id, const std::vector<RowsetPtr>& rowsets, int32_t max_parallel, int64_t max_bytes_per_subtask) {
    // Sample for the width this call can actually produce, not for max_parallel. target_subtasks
    // below is max(2, min(max_parallel, ceil(total_bytes / max_bytes_per_subtask))), and max_parallel
    // is a user-set table property: at max_parallel = 64 over two and a half subtasks' worth of
    // data, budgeting at max_parallel would buy 1024 samples for a 3-way split that can use about
    // 96 -- roughly ten times the data-page reads, taken synchronously here before any subtask
    // starts.
    //
    // These are the same bytes target_subtasks is computed from, up to the per-segment
    // integer-division remainder (_collect_segment_key_bounds apportions each rowset's data_size
    // across its segments), and they are protobuf reads: no segment is opened to obtain them.
    // data_size comes from object storage, so accumulate in __int128 -- the style
    // allocate_sort_key_sample_budget uses for the row counts it likewise does not get to trust.
    __int128 total_rowset_bytes = 0;
    for (const auto& rowset : rowsets) {
        total_rowset_bytes += std::max<int64_t>(0, rowset->data_size());
    }
    // A non-positive max_bytes_per_subtask must not be divided by -- the division below would be
    // undefined -- so max_parallel is left as the only bound available here. Note that
    // target_subtasks itself does NOT survive such an input: at zero its own division is a
    // divide-by-zero, and at a negative value its min() goes negative and max(2, ...) clamps it to
    // 2. Production never reaches either, because create_parallel_tasks rejects max_bytes <= 0 with
    // InvalidArgument before any of this runs. This guard therefore keeps THIS line defined; it does
    // not make the surrounding computation total.
    int64_t achievable_width = max_parallel;
    if (max_bytes_per_subtask > 0) {
        const __int128 by_bytes = (total_rowset_bytes + max_bytes_per_subtask - 1) / max_bytes_per_subtask;
        achievable_width = static_cast<int64_t>(std::min<__int128>(achievable_width, by_bytes));
    }
    // The floor mirrors target_subtasks' own max(2, ...) and is what keeps split_width >= 2, below
    // which allocate_sort_key_sample_budget returns an all-zero budget and every segment falls back
    // to its coarse [min, max] range.
    const int64_t split_width = std::max<int64_t>(2, achievable_width);

    // Collect segment key bounds.
    auto segments_or = _collect_segment_key_bounds(rowsets, split_width);
    if (!segments_or.ok() || segments_or.value().empty()) {
        VLOG(1) << "Range split: tablet=" << tablet_id << " failed to collect segment key bounds, fallback";
        return {};
    }
    auto& segments = segments_or.value();

    // Calculate total data
    int64_t total_bytes = 0;
    for (const auto& segment : segments) {
        total_bytes += segment.data_size;
    }

    int32_t target_subtasks = std::min(
            max_parallel, static_cast<int32_t>((total_bytes + max_bytes_per_subtask - 1) / max_bytes_per_subtask));
    target_subtasks = std::max(2, target_subtasks);

    // max_bytes_per_subtask only sizes target_subtasks; it is deliberately NOT passed as the per-split
    // target. Every range-split subtask reads all input rowsets restricted to its key range, so the
    // ranges must tile the whole key space and no data can be left for a later round. Once max_parallel
    // caps target_subtasks (total_bytes > max_parallel * max_bytes_per_subtask), the per-subtask limit
    // is unreachable, and as a target it would make the greedy loop close the first N - 1 ranges at
    // max_bytes_per_subtask each and leave everything else to the last one (100GB at max_parallel = 3
    // and 5GB per subtask came out as 5/5/90GB). Below the cap, total / target_subtasks is already at
    // most max_bytes_per_subtask, so the limit did nothing there -- unless the input had fewer candidate
    // ranges than target_subtasks, where it skewed the split in the same way. Passing 0 lets the splitter
    // balance on total / actual_split_count in every case.
    auto split_result_or = calculate_range_split_boundaries(segments, target_subtasks, /*target_value_per_split=*/0,
                                                            /*use_num_rows=*/false);
    if (!split_result_or.ok() || split_result_or.value().boundaries.empty()) {
        VLOG(1) << "Range split: tablet=" << tablet_id << " failed to calculate boundaries, fallback";
        return {};
    }
    auto& split_result = split_result_or.value();
    auto& boundaries = split_result.boundaries;

    // Create subtask groups
    int32_t num_subtasks = static_cast<int32_t>(boundaries.size()) + 1;
    std::vector<SubtaskGroup> groups;

    for (int32_t i = 0; i < num_subtasks; i++) {
        SubtaskGroup group;
        group.type = SubtaskType::RANGE_SPLIT;
        group.range_split_rowsets = rowsets;
        group.is_first_range = (i == 0);
        group.is_last_range = (i == num_subtasks - 1);

        if (i == 0) {
            // First range: [MIN, boundaries[0])
            group.range_lower_inclusive = true;
            group.range_upper_inclusive = false;
            group.range_upper_bound = boundaries[0];
        } else if (i == num_subtasks - 1) {
            // Last range: [boundaries[i-1], MAX]
            group.range_lower_bound = boundaries[i - 1];
            group.range_lower_inclusive = true;
            group.range_upper_inclusive = true;
        } else {
            // Middle range: [boundaries[i-1], boundaries[i])
            group.range_lower_bound = boundaries[i - 1];
            group.range_upper_bound = boundaries[i];
            group.range_lower_inclusive = true;
            group.range_upper_inclusive = false;
        }

        group.total_bytes = split_result.range_data_sizes[i];

        groups.push_back(std::move(group));
    }

    VLOG(1) << "Range split: tablet=" << tablet_id << " created " << groups.size() << " range split subtasks"
            << " from " << rowsets.size() << " rowsets, " << segments.size() << " segments"
            << ", boundaries=" << boundaries.size() << ", total_bytes=" << total_bytes
            << ", target_subtasks=" << target_subtasks << ", max_bytes_per_subtask=" << max_bytes_per_subtask
            << ", range_bytes=[" << JoinInts(split_result.range_data_sizes, ",") << "]";

    return groups;
}

void TabletParallelCompactionManager::execute_subtask_range_split(
        int64_t tablet_id, int64_t txn_id, int32_t subtask_id, std::vector<RowsetPtr> all_rowsets,
        const VariantTuple& range_lower, const VariantTuple& range_upper, bool lower_inclusive, bool upper_inclusive,
        bool is_first_range, bool is_last_range, int64_t version, bool force_base_compaction,
        const ReleaseTokenFunc& release_token) {
    VLOG(1) << "Executing parallel compaction range-split subtask " << subtask_id << " for tablet " << tablet_id
            << ", txn_id=" << txn_id << ", is_first=" << is_first_range << ", is_last=" << is_last_range;

    auto state = get_tablet_state(tablet_id, txn_id);
    if (state == nullptr) {
        _running_subtasks--;
        if (release_token) {
            release_token(false);
        }
        LOG(WARNING) << "Tablet state not found during range-split subtask execution, tablet=" << tablet_id
                     << ", txn_id=" << txn_id << ", subtask_id=" << subtask_id;
        return;
    }

    auto context = CompactionTaskContext::create_for_subtask(txn_id, tablet_id, version, force_base_compaction,
                                                             true /* skip_write_txnlog */, state->callback, subtask_id,
                                                             state->is_unshare);
    context->enable_tablet_write_log = state->callback != nullptr && state->callback->enable_tablet_write_log();

    auto start_time = ::time(nullptr);
    auto start_time_ns = MonotonicNanos();
    context->task_attempt_start_ns.store(start_time_ns, std::memory_order_release);
    context->start_time.store(start_time, std::memory_order_relaxed);
    context->stats->task_attempt_count++;
    context->runs.fetch_add(1, std::memory_order_relaxed);

    {
        std::lock_guard<std::mutex> lock(state->mutex);
        auto it = state->running_subtasks.find(subtask_id);
        if (it != state->running_subtasks.end()) {
            int64_t enqueue_time = it->second.start_time;
            int64_t in_queue_time_sec = start_time > enqueue_time ? (start_time - enqueue_time) : 0;
            context->stats->in_queue_time_sec += in_queue_time_sec;
            if (it->second.enqueue_time_ns > 0 && start_time_ns > it->second.enqueue_time_ns) {
                context->stats->queue_wait_ns += start_time_ns - it->second.enqueue_time_ns;
            }
            context->subtask_input_rowsets = static_cast<int64_t>(it->second.input_rowset_ids.size());
            context->publish_stats_snapshot();
            it->second.context = context.get();
        }
    }

    auto task_prepare_start_ns = MonotonicNanos();

    // Set range split info on context so compaction task applies range filtering.
    //
    // has_lower_bound / has_upper_bound explicitly indicate whether the range has a
    // finite bound on each side. For open-ended ranges (first range has no lower bound,
    // last range has no upper bound), the corresponding OlapTuple remains empty. Both
    // sides are still passed to TabletReader because it represents one logical range
    // with paired start/end vectors; the empty tuple becomes an unbounded SeekTuple.
    context->has_range_split = true;
    context->is_first_range = is_first_range;
    context->is_last_range = is_last_range;

    context->has_lower_bound = !is_first_range && !range_lower.empty();
    context->has_upper_bound = !is_last_range && !range_upper.empty();

    OlapTuple lower_olap = context->has_lower_bound ? _variant_tuple_to_olap_tuple(range_lower) : OlapTuple();
    OlapTuple upper_olap = context->has_upper_bound ? _variant_tuple_to_olap_tuple(range_upper) : OlapTuple();
    context->range_start_key.push_back(std::move(lower_olap));
    context->range_end_key.push_back(std::move(upper_olap));
    context->range_lower_inclusive = context->has_lower_bound ? lower_inclusive : true;
    context->range_upper_inclusive = context->has_upper_bound ? upper_inclusive : true;

    auto compaction_task_or = _tablet_mgr->compact(context.get(), std::move(all_rowsets));
    context->stats->task_prepare_ns += MonotonicNanos() - task_prepare_start_ns;
    if (!compaction_task_or.ok()) {
        LOG(WARNING) << "Failed to create compaction task for range-split subtask " << subtask_id << ": "
                     << compaction_task_or.status();
        context->status = compaction_task_or.status();
        context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
        context->task_attempt_start_ns.store(0, std::memory_order_release);
        context->finish_time.store(std::max<int64_t>(::time(nullptr), start_time), std::memory_order_release);
        if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
            LOG(INFO) << "Parallel range-split compaction task finished. tablet_id=" << tablet_id
                      << " version=" << version << " txn_id=" << txn_id << " subtask_id=" << subtask_id
                      << " status=" << context->status << " profile=" << context->stats->to_json_stats();
        }
        const bool mem_limit_exceeded = compaction_task_or.status().is_mem_limit_exceeded() ||
                                        compaction_task_or.status().is_mem_alloc_failed();
        // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
        if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), mem_limit_exceeded) &&
            release_token) {
            release_token(mem_limit_exceeded);
        }
        return;
    }

    auto compaction_task = compaction_task_or.value();

    auto cancel_func = [this, tablet_id, txn_id, subtask_id, version]() {
        auto state = get_tablet_state(tablet_id, txn_id);
        if (state == nullptr) {
            return Status::Cancelled(strings::Substitute(
                    "Tablet parallel compaction state has been cleaned up: tablet_id=$0, txn_id=$1, "
                    "version=$2, subtask_id=$3",
                    tablet_id, txn_id, version, subtask_id));
        }
        // Also honour a cancellation of the originating request. abort() and the request deadline are
        // recorded on the callback, not on the tablet state, so without this a subtask keeps burning IO
        // and CPU to completion for a txn that FE has already given up on.
        std::shared_ptr<CompactionTaskCallback> callback;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            callback = state->callback;
        }
        if (callback != nullptr) {
            RETURN_IF_ERROR(callback->has_error());
        }
        return Status::OK();
    };

    ThreadPool* flush_pool = nullptr;
    if (config::lake_enable_compaction_async_write) {
        flush_pool = StorageEngine::instance()->lake_memtable_flush_executor()->get_thread_pool();
    }

    auto task_execute_start_ns = MonotonicNanos();
    context->task_execute_start_ns.store(task_execute_start_ns, std::memory_order_release);
    auto exec_st = compaction_task->execute(cancel_func, flush_pool);
    context->stats->task_execute_ns += MonotonicNanos() - task_execute_start_ns;
    context->task_execute_start_ns.store(0, std::memory_order_release);
    context->stats->task_total_ns += MonotonicNanos() - start_time_ns;
    context->task_attempt_start_ns.store(0, std::memory_order_release);
    context->publish_stats_snapshot();

    auto finish_time = std::max<int64_t>(::time(nullptr), start_time);
    auto cost = finish_time - start_time;

    if (!exec_st.ok()) {
        LOG(WARNING) << "Range-split compaction subtask " << subtask_id << " failed for tablet " << tablet_id << ": "
                     << exec_st << ", cost=" << cost << "s";
        context->status = exec_st;
    } else {
        VLOG(1) << "Range-split compaction subtask " << subtask_id << " completed for tablet " << tablet_id
                << ", cost=" << cost << "s";

        // Store range info in OpCompaction for merge logic
        if (context->txn_log != nullptr && context->txn_log->has_op_compaction()) {
            auto* op = context->txn_log->mutable_op_compaction();
            if (!range_lower.empty()) {
                range_lower.to_proto(op->mutable_range_split_lower_bound());
                op->set_range_split_lower_inclusive(lower_inclusive);
            }
            if (!range_upper.empty()) {
                range_upper.to_proto(op->mutable_range_split_upper_bound());
                op->set_range_split_upper_inclusive(upper_inclusive);
            }
        }
    }

    context->finish_time.store(finish_time, std::memory_order_release);

    if (context->stats->is_slow(config::lake_compact_slow_log_ms)) {
        LOG(INFO) << "Parallel range-split compaction task finished. tablet_id=" << tablet_id << " version=" << version
                  << " txn_id=" << txn_id << " subtask_id=" << subtask_id << " status=" << exec_st
                  << " profile=" << context->stats->to_json_stats();
    }

    bool mem_limit_exceeded = exec_st.is_mem_limit_exceeded() || exec_st.is_mem_alloc_failed();
    // The token stays with the sealer when the subtask parked it there (see on_subtask_complete).
    if (!on_subtask_complete(tablet_id, txn_id, subtask_id, std::move(context), mem_limit_exceeded) && release_token) {
        release_token(mem_limit_exceeded);
    }
}

} // namespace starrocks::lake
