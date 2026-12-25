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

#include "storage/lake/primary_key_compaction_policy.h"

#include <algorithm>

#include "common/config_compaction_fwd.h"
#include "common/config_storage_fwd.h"
#include "gutil/strings/join.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/sst_seek_range.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/tablet_schema.h"

namespace starrocks::lake {

double RowsetCandidate::io_count() const {
    int64_t large_rowset_threshold = config::lake_compaction_max_rowset_size;

    // For non-overlapped rowsets that are already large enough, return 0
    // to indicate they don't need compaction. The only exception is if they have deletes,
    // in which case we still want to consider compacting them to reclaim space.
    if (!rowset_meta_ptr->overlapped() && stat.num_dels == 0) {
        int64_t rowset_size = static_cast<int64_t>(rowset_meta_ptr->data_size());
        if (rowset_size >= large_rowset_threshold) {
            // Already a large, well-compacted rowset with no deletes - zero priority
            return 0;
        }
    }

    double cnt = 1;
    if (rowset_meta_ptr->overlapped()) {
        int segments_size = rowset_meta_ptr->segment_metas_size();
        int segment_size_cnt = 0;
        for (int i = 0; i < segments_size; i++) {
            if (rowset_meta_ptr->segment_metas(i).has_size()) {
                segment_size_cnt++;
            }
        }
        if (segments_size == 0) {
            cnt = 1;
        } else if (segment_size_cnt == 0) {
            // No segment_size info, fall back to counting all segments
            cnt = segments_size;
        } else {
            // Count only segments smaller than the large segment threshold
            int effective_count = 0;
            for (int i = 0; i < segments_size; i++) {
                const auto& segment_meta = rowset_meta_ptr->segment_metas(i);
                if (segment_meta.has_size() && static_cast<int64_t>(segment_meta.size()) < large_rowset_threshold) {
                    effective_count++;
                }
            }
            cnt = std::max(1, effective_count);
        }
    }
    if (stat.num_dels > 0) {
        // if delvec file exist, that means we need to read segment files and delvec files both
        // And update_compaction_delvec_file_io_ratio control the io amp ratio of delvec files, default is 2.
        // Bigger update_compaction_delvec_file_io_amp_ratio means high priority about merge rowset with delvec files.
        cnt *= config::update_compaction_delvec_file_io_amp_ratio;
    }
    return cnt;
}

StatusOr<std::unique_ptr<PKSizeTieredLevel>> PrimaryCompactionPolicy::pick_max_level(
        std::vector<RowsetCandidate>& rowsets) {
    int64_t max_level_size =
            config::size_tiered_min_level_size * pow(config::size_tiered_level_multiple, config::size_tiered_level_num);

    if (rowsets.empty()) {
        return nullptr;
    }
    // sort rowset by bytes
    std::sort(rowsets.begin(), rowsets.end(),
              [](const RowsetCandidate& r1, const RowsetCandidate& r2) { return r1.read_bytes() > r2.read_bytes(); });

    std::priority_queue<PKSizeTieredLevel> order_levels;
    // current level rowsets
    std::vector<RowsetCandidate> current_level_rowsets;
    const int64_t level_multiple = config::size_tiered_level_multiple;
    int64_t level_size = -1;
    for (const auto& rowset : rowsets) {
        int64_t rowset_size = rowset.read_bytes() > 0 ? rowset.read_bytes() : 1;
        if (level_size == -1) {
            level_size = rowset_size < max_level_size ? rowset_size : max_level_size;
        }

        // When calculate score, we don't need to distribute rowsets into different levels.
        if (config::enable_pk_size_tiered_compaction_strategy && level_size > config::size_tiered_min_level_size &&
            rowset_size < level_size && ((double)level_size / (double)rowset_size) > (double)(level_multiple - 1)) {
            // Meet next level rowset
            if (!current_level_rowsets.empty()) {
                order_levels.emplace(current_level_rowsets, level_size);
            }
            current_level_rowsets.clear();
            level_size = rowset_size < max_level_size ? rowset_size : max_level_size;
        }

        current_level_rowsets.emplace_back(rowset);
    }

    if (!current_level_rowsets.empty()) {
        order_levels.emplace(current_level_rowsets, level_size);
    }

    auto top_level_ptr = std::make_unique<PKSizeTieredLevel>(order_levels.top());
    int32_t compaction_level = 1;
    order_levels.pop();
    // When largest score level only have one rowset (without segment overlapped), merge with second larger score level.
    if (top_level_ptr->rowsets.size() == 1 && !top_level_ptr->rowsets.top().multi_segment_with_overlapped() &&
        !order_levels.empty()) {
        auto second_level_ptr = std::make_unique<PKSizeTieredLevel>(order_levels.top());
        top_level_ptr->merge_level(*second_level_ptr);
        order_levels.pop();
        compaction_level++;
    }

    // While loads keep arriving, the newest and smallest rowsets give their level the highest score in every
    // round, so a level of larger rowsets (outputs of earlier rounds, medium-sized loads) is never on top and
    // only gets merged by the rule above, when a compaction happens to start while the tablet takes no loads.
    // Until then it keeps growing, and every rowset in it is one more segment for readers to open. Once such a
    // level holds lake_pk_compaction_max_rowsets_per_level rowsets that still need compaction, merge it into
    // this compaction, but only when all of them fit in it next to the rowsets already picked
    // (pick_rowset_indexes stops at update_compaction_result_bytes and lake_pk_compaction_max_input_rowsets):
    // a level of large rowsets is left to the score as before, and so is any level while the picked one
    // already takes most of a compaction.
    const int64_t max_rowsets_per_level = config::lake_pk_compaction_max_rowsets_per_level;
    double picked_bytes = 0;
    int64_t picked_rowsets = 0;
    if (max_rowsets_per_level > 0) {
        for (auto picked = top_level_ptr->rowsets; !picked.empty(); picked.pop()) {
            picked_bytes += picked.top().read_bytes();
        }
        picked_rowsets = static_cast<int64_t>(top_level_ptr->rowsets.size());
    }
    // Take the other levels out of the heap once, in descending score order, and choose the overfull level on
    // the way; the scan for other-level rowsets below walks the same vector.
    std::vector<PKSizeTieredLevel> other_levels;
    other_levels.reserve(order_levels.size());
    int overfull_index = -1;
    while (!order_levels.empty()) {
        const auto& level = order_levels.top();
        if (max_rowsets_per_level > 0 && level.num_compactable_rowsets >= max_rowsets_per_level &&
            picked_bytes + level.compactable_bytes <= static_cast<double>(config::update_compaction_result_bytes) &&
            picked_rowsets + level.num_compactable_rowsets <= config::lake_pk_compaction_max_input_rowsets &&
            (overfull_index < 0 ||
             level.num_compactable_rowsets > other_levels[overfull_index].num_compactable_rowsets)) {
            overfull_index = static_cast<int>(other_levels.size());
        }
        other_levels.push_back(level);
        order_levels.pop();
    }
    if (overfull_index >= 0) {
        auto& overfull_level = other_levels[overfull_index];
        top_level_ptr->overfull.level_size = overfull_level.compact_level;
        top_level_ptr->overfull.rowsets = overfull_level.num_compactable_rowsets;
        top_level_ptr->merge_compactable_rowsets(overfull_level);
        compaction_level++;
    }

    int32_t max_compaction_levels = config::size_tiered_max_compaction_level;
    for (int i = 0; i < static_cast<int>(other_levels.size()) && compaction_level <= max_compaction_levels; ++i) {
        if (i == overfull_index) {
            continue;
        }
        auto& next_level = other_levels[i];
        if (next_level.get_compact_level() < top_level_ptr->get_compact_level()) {
            top_level_ptr->add_other_level_rowsets(next_level);
            compaction_level++;
        }
    }
    return top_level_ptr;
}

StatusOr<std::vector<RowsetPtr>> PrimaryCompactionPolicy::pick_rowsets() {
    return pick_rowsets(_tablet_metadata, nullptr);
}

// A cross-published rowset's segments are handed to every child by the split, so UNSHARE has to
// rewrite them privately. A rowset that a partial-update rewrite already produced needs nothing:
// SegmentRewriter's owned-only rewrites drop the rows this tablet does not own, so that output is
// private and foreign-row-free the moment it is published. `shared` is therefore the whole signal,
// and it terminates because the UNSHARE clears it -- unlike a rowset's range, which a tablet merge
// stamps on every rowset it emits and nothing ever clears.
static bool carries_shared_segment(const RowsetMetadataPB& rowset) {
    return std::any_of(rowset.segment_metas().begin(), rowset.segment_metas().end(),
                       [](const SegmentMetadataPB& segment) { return segment.shared(); });
}

// A rowset holds a file shared with a split sibling when any of its segments, any of its del files,
// or a DCG/IDG sidecar keyed by one of its segments' rssids is shared.
// The kinds mirror tablet_reshard_helper::has_shared_files, except the tablet-wide index files.
static bool holds_shared_file(const TabletMetadataPB& metadata, const RowsetMetadataPB& rowset) {
    if (carries_shared_segment(rowset) || std::any_of(rowset.del_files().begin(), rowset.del_files().end(),
                                                      [](const DelfileWithRowsetId& del) { return del.shared(); })) {
        return true;
    }
    const auto& dcgs = metadata.dcg_meta().dcgs();
    const auto& idgs = metadata.idg_meta().idgs();
    for (int i = 0; i < rowset.segment_metas_size(); ++i) {
        const uint32_t rssid = get_rssid(rowset, i);
        if (auto it = dcgs.find(rssid);
            it != dcgs.end() && std::any_of(it->second.shared_files().begin(), it->second.shared_files().end(),
                                            [](bool shared) { return shared; })) {
            return true;
        }
        if (auto it = idgs.find(rssid);
            it != idgs.end() && std::any_of(it->second.entries().begin(), it->second.entries().end(),
                                            [](const IndexDeltaGroupEntryPB& entry) { return entry.shared_file(); })) {
            return true;
        }
    }
    return false;
}

// UNSHARE picks every rowset that holds any file shared with a split sibling (segment, del file,
// or DCG/IDG sidecar). A tablet whose sort key differs from the primary key keeps the narrower
// rule: only rowsets with a shared segment.
static bool unshare_picks(const TabletMetadataPB& metadata, const RowsetMetadataPB& rowset, bool separate_sort_key) {
    return separate_sort_key ? carries_shared_segment(rowset) : holds_shared_file(metadata, rowset);
}

<<<<<<< HEAD
=======
bool awaits_unshare(const TabletMetadataPB& metadata) {
    return metadata.has_range() && TabletSchema::create(metadata.schema())->has_separate_sort_key() &&
           std::any_of(metadata.rowsets().begin(), metadata.rowsets().end(), carries_shared_segment);
}

// Outside primary-key tablets the order of the rowsets decides which value of a key wins and which rows a delete predicate
// covers, so a compaction replaces adjacent rowsets by one: here, those from the first to the last holding a shared file.
//
// A tablet with delete predicates is rewritten from its first rowset, up to the last predicate at least, as a base
// compaction would: a predicate may only be dropped together with all the rowsets before it, and none should stay. A
// rewritten rowset left in front of a predicate is newer than the predicate, and a tablet merge, which orders the rowsets
// of its sources by version, could then place the predicate behind rows a sibling got after the delete.
std::vector<RowsetPtr> UnshareCompactionPolicy::pick_adjacent_rowsets() {
    int first = -1;
    int last = -1;
    int last_predicate = -1;
    for (int i = 0; i < _tablet_metadata->rowsets_size(); ++i) {
        const auto& rowset = _tablet_metadata->rowsets(i);
        if (rowset.has_delete_predicate()) {
            last_predicate = i;
        } else if (holds_shared_file(*_tablet_metadata, rowset)) {
            first = first < 0 ? i : first;
            last = i;
        }
    }
    std::vector<RowsetPtr> input_rowsets;
    if (first < 0) {
        return input_rowsets;
    }
    if (last_predicate >= 0) {
        first = 0;
        last = std::max(last, last_predicate);
    }
    for (int i = first; i <= last; ++i) {
        input_rowsets.emplace_back(
                std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, 0 /* compaction_segment_limit */));
    }
    return input_rowsets;
}

>>>>>>> f99a1dcc41d... [BugFix][RB-2987] Unshare split tablets of all range tables with ALTER TABLE COMPACT (#75030)
StatusOr<std::vector<RowsetPtr>> UnshareCompactionPolicy::pick_rowsets() {
    if (_tablet_metadata->schema().keys_type() != PRIMARY_KEYS) {
        return pick_adjacent_rowsets();
    }
    const bool separate_sort_key = TabletSchema::create(_tablet_metadata->schema())->has_separate_sort_key();
    std::vector<RowsetPtr> input_rowsets;
    for (int i = 0; i < _tablet_metadata->rowsets_size(); ++i) {
        if (unshare_picks(*_tablet_metadata, _tablet_metadata->rowsets(i), separate_sort_key)) {
            input_rowsets.emplace_back(
                    std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, 0 /* compaction_segment_limit */));
        }
    }
    return input_rowsets;
}

StatusOr<bool> UnshareCompactionPolicy::has_work(const TabletMetadataPB& metadata) {
    const auto schema = TabletSchema::create(metadata.schema());
    const bool primary_key = schema->keys_type() == PRIMARY_KEYS;
    const bool separate_sort_key = primary_key && schema->has_separate_sort_key();
    if (std::any_of(metadata.rowsets().begin(), metadata.rowsets().end(), [&](const RowsetMetadataPB& rowset) {
            return unshare_picks(metadata, rowset, separate_sort_key);
        })) {
        return true;
    }
    // Mirrors the index step of an UNSHARE, which runs only on a primary-key tablet without a separate sort key.
    if (!primary_key || separate_sort_key || !metadata.has_range()) {
        return false;
    }
    ASSIGN_OR_RETURN(auto tablet_range, TabletRangeHelper::create_sst_seek_range_from(metadata.range(), schema));
    const auto& sstables = metadata.sstable_meta().sstables();
    return std::any_of(sstables.begin(), sstables.end(), [&](const PersistentIndexSstablePB& sstable) {
        return sstable_needs_rewrite(sstable, &tablet_range);
    });
}

StatusOr<CompactionAlgorithm> UnshareCompactionPolicy::choose_compaction_algorithm(
        const std::vector<RowsetPtr>& rowsets) {
    if (rowsets.empty()) {
        return CLOUD_NATIVE_INDEX_COMPACTION;
    }
    return CompactionPolicy::choose_compaction_algorithm(rowsets);
}

// Return true if segment number meet the requirement of min input
bool min_input_segment_check(const std::shared_ptr<const TabletMetadataPB>& tablet_metadata) {
    int64_t total_segment_cnt = 0;
    int64_t large_rowset_threshold = config::lake_compaction_max_rowset_size;
    for (const auto& rowset : tablet_metadata->rowsets()) {
        if (!rowset.overlapped()) {
            // Large non-overlapped rowsets are already well-compacted, skip them
            if (rowset.data_size() >= large_rowset_threshold) {
                continue;
            }
            total_segment_cnt += 1;
        } else if (rowset.segment_metas_size() == 0) {
            // No segments in the rowset, count as 1
            total_segment_cnt += 1;
        } else {
            int segment_size_cnt = 0;
            for (const auto& segment_meta : rowset.segment_metas()) {
                if (segment_meta.has_size()) {
                    segment_size_cnt++;
                }
            }
            if (segment_size_cnt == 0) {
                // No segment_size info, fall back to counting all segments
                total_segment_cnt += rowset.segment_metas_size();
                continue;
            }
            // Count only segments smaller than the large segment threshold
            int64_t rowset_effective_count = 0;
            for (const auto& segment_meta : rowset.segment_metas()) {
                if (segment_meta.has_size() && static_cast<int64_t>(segment_meta.size()) < large_rowset_threshold) {
                    rowset_effective_count++;
                }
            }
            // At least count 1 for non-empty overlapped rowset
            if (rowset_effective_count == 0) {
                rowset_effective_count = 1;
            }
            total_segment_cnt += rowset_effective_count;
        }
        if (total_segment_cnt >= config::lake_pk_compaction_min_input_segments) {
            // Return when requirement meet
            return true;
        }
    }
    return false;
}

// Aggregate delete stats across all of a tablet's rowsets. Base compaction keys on both the
// delete ratio (sum(num_dels)/sum(num_rows)) and the absolute delete-row count (sum(num_dels)):
// on hot update/delete tables the deletes can be large in absolute terms -- driving delete-vector
// size and space waste -- while the aggregate ratio stays low because many mostly-live rowsets
// dilute it.
struct TabletDeleteStats {
    int64_t total_dels = 0;
    int64_t total_rows = 0;
    double ratio() const { return total_rows > 0 ? std::min(1.0, (double)total_dels / (double)total_rows) : 0.0; }
};

TabletDeleteStats tablet_delete_stats(const std::shared_ptr<const TabletMetadataPB>& tablet_metadata,
                                      PrimaryKeyManager* mgr) {
    TabletDeleteStats stats;
    for (const auto& rowset_pb : tablet_metadata->rowsets()) {
        stats.total_rows += rowset_pb.num_rows();
        if (rowset_pb.has_num_dels()) {
            stats.total_dels += rowset_pb.num_dels();
        } else {
            stats.total_dels += mgr->get_rowset_num_deletes(*tablet_metadata, rowset_pb);
        }
    }
    return stats;
}

// 2b. Decide whether a picked low-score level should be skipped to avoid low-value
// sparse mid-tier merges (high rewrite cost, negligible IO-count reduction). Returns
// true => skip compaction this round.
//
// Background: size-tiered selection always returns the highest-score level, even
// when no level genuinely needs compaction. On large PK tablets this manifests as
// pathological "sparse mid-tier base merges": a level with only a few large
// non-overlapped rowsets (e.g., 4 x 700MB on a 13GB tablet) has very low score
// (~0.006) but still gets picked because L0 was already drained by prior cumulative
// compactions, leaving this mid-tier as the only candidate. Each such pick rewrites
// GBs of data with negligible file-count reduction, dominating write amplification.
//
// Levels that contain overlapped (multi-segment) rowsets are always allowed to
// compact since their inherent IO overhead can only be reduced by compaction.
// Levels containing deletes are also allowed, since delete vectors must eventually
// be applied/cleaned up via compaction.
//
// Four overrides (any one fires => compaction proceeds):
//   [A] has_overlap            - structural read amp, always compact
//   [B] size_overflow_ratio    - level total bytes exceed alpha * next-tier-target
//   [C] benefit_cost_ratio     - segments saved + delete cleanup density vs rewrite
//                                cost is acceptable
//   [D] emergency_score        - tablet-wide read pressure forces compaction
static bool skip_sparse_low_score_level(const PKSizeTieredLevel& pick_level,
                                        const std::vector<RowsetCandidate>& rowset_vec, int64_t tablet_id) {
    if (!config::enable_lake_pk_compaction_score_gate) {
        // Gate disabled in one step: never skip, every picked level compacts (pre-gate behavior).
        return false;
    }
    if (pick_level.score >= config::lake_pk_compaction_min_level_score) {
        return false;
    }
    bool has_overlap = false;
    double total_dels = 0.0;
    double total_rows = 0.0;
    int64_t total_input_bytes = 0;
    int64_t input_segs = 0;
    // Track the largest rowset size across the picked level. This is the
    // size_overflow basis (not pick_level.compact_level), because
    // pick_max_level may MERGE the top level with the second-largest level when the
    // top is a single non-overlap rowset. After such a merge, compact_level retains
    // the ORIGINAL top's level_size (e.g., 20 MB from L0), while the merged level
    // actually contains 500 MB / 5 GB rowsets. Using compact_level directly inflates
    // size_overflow by orders of magnitude and incorrectly forces compaction.
    int64_t max_rowset_bytes = 0;
    auto rs_copy = pick_level.rowsets;
    while (!rs_copy.empty()) {
        const auto& r = rs_copy.top();
        if (r.multi_segment_with_overlapped()) has_overlap = true;
        total_dels += static_cast<double>(r.stat.num_dels);
        total_rows += static_cast<double>(r.stat.num_rows);
        // Cost basis uses full bytes (not read_bytes which subtracts delete bytes):
        // compaction reads the entire rowset to filter via delvec, so the I/O cost
        // is dominated by the raw byte count.
        total_input_bytes += static_cast<int64_t>(r.stat.bytes);
        input_segs += r.rowset_meta_ptr->segment_metas_size();
        max_rowset_bytes = std::max(max_rowset_bytes, static_cast<int64_t>(r.stat.bytes));
        rs_copy.pop();
    }
    const double delete_ratio = total_rows > 0 ? total_dels / total_rows : 0.0;
    const double estimated_io_mb = static_cast<double>(total_input_bytes) / (1024.0 * 1024.0);

    bool override_compact = has_overlap;

    // [B] size_overflow_ratio: bound accumulation at alpha * next-tier-target.
    // next-tier-target = level_size * level_multiple (size-tiered natural promotion
    // point). alpha=2 means "tolerate 2x the natural promotion threshold before
    // forced compaction". Scales with level_size so it works uniformly across levels.
    double size_overflow = 0.0;
    if (!override_compact) {
        // Use max_rowset_bytes from the actual picked level (which may have been
        // merged across multiple size-tiered levels by pick_max_level), not the
        // pick_level.compact_level field which can be stale post-merge.
        const int64_t next_level_target = max_rowset_bytes * static_cast<int64_t>(config::size_tiered_level_multiple);
        if (next_level_target > 0) {
            size_overflow = static_cast<double>(total_input_bytes) / static_cast<double>(next_level_target);
        }
        if (config::lake_pk_compaction_size_overflow_ratio > 0.0 &&
            size_overflow >= config::lake_pk_compaction_size_overflow_ratio) {
            override_compact = true;
        }
    }

    // [C] benefit_cost_ratio (corrected formula):
    //   real_benefit_segs = max(0, input_segs - output_segs)
    //     where output_segs = ceil(total_input_bytes / lake_compaction_max_rowset_size)
    //   benefit_score = real_benefit_segs + delete_ratio * input_segs * delvec_benefit_weight
    //     (folds delete cleanup value into segment-count benefit)
    //   bcr = benefit_score / io_mb
    double benefit_cost_ratio = 0.0;
    if (!override_compact) {
        const int64_t max_rowset_size_bytes = config::lake_compaction_max_rowset_size;
        int64_t output_segs = 1;
        if (max_rowset_size_bytes > 0) {
            output_segs = std::max<int64_t>(1, (total_input_bytes + max_rowset_size_bytes - 1) / max_rowset_size_bytes);
        }
        const double real_benefit_segs = std::max(0.0, static_cast<double>(input_segs - output_segs));
        const double benefit_score = real_benefit_segs + delete_ratio * static_cast<double>(input_segs) *
                                                                 config::lake_pk_compaction_delvec_benefit_weight;
        benefit_cost_ratio = benefit_score / std::max(estimated_io_mb, 1.0);
        if (config::lake_pk_compaction_min_benefit_cost_ratio > 0.0 &&
            benefit_cost_ratio >= config::lake_pk_compaction_min_benefit_cost_ratio) {
            override_compact = true;
        }
    }

    // [D] tablet-wide read pressure emergency.
    double tablet_read_pressure = 0.0;
    if (!override_compact) {
        for (const auto& rc : rowset_vec) {
            tablet_read_pressure += rc.score;
        }
        if (config::lake_pk_compaction_emergency_score > 0.0 &&
            tablet_read_pressure >= config::lake_pk_compaction_emergency_score) {
            override_compact = true;
        }
    }

    if (!override_compact) {
        VLOG(2) << strings::Substitute(
                "lake PK compaction skipped: tablet=$0 level_score=$1 < mls=$2 "
                "delete_ratio=$3 size_overflow=$4 (alpha=$5) "
                "bcr=$6 (min_bcr=$7) tablet_pressure=$8 (em=$9) — sparse mid-tier",
                tablet_id, pick_level.score, config::lake_pk_compaction_min_level_score, delete_ratio, size_overflow,
                config::lake_pk_compaction_size_overflow_ratio, benefit_cost_ratio,
                config::lake_pk_compaction_min_benefit_cost_ratio, tablet_read_pressure,
                config::lake_pk_compaction_emergency_score);
        return true; // skip -> no compaction this round
    }
    return false;
}

StatusOr<std::vector<int64_t>> PrimaryCompactionPolicy::pick_rowset_indexes(
        const std::shared_ptr<const TabletMetadataPB>& tablet_metadata, std::vector<bool>* has_dels,
        OverfullMergeInfo* overfull) {
    bool is_real_time = is_real_time_compaction_strategy(tablet_metadata);
    PrimaryKeyManager* mgr = _tablet_mgr->primary_key_mgr();
    std::vector<int64_t> rowset_indexes;
    if (!min_input_segment_check(tablet_metadata)) {
        // When the number of segments cannot meet the requirement
        // 1. Compaction score will be zero.
        // 2. None of rowset will be picked.
        return rowset_indexes;
    }
    std::vector<RowsetCandidate> rowset_vec;
    const int64_t compaction_data_size_threshold =
            static_cast<int64_t>((double)_get_data_size(tablet_metadata) * config::update_compaction_ratio_threshold);
    // 1. generate rowset candidate vector
    for (int i = 0, sz = tablet_metadata->rowsets_size(); i < sz; i++) {
        const RowsetMetadataPB& rowset_pb = tablet_metadata->rowsets(i);
        RowsetStat stat;
        stat.num_rows = rowset_pb.num_rows();
        stat.bytes = rowset_pb.data_size();
        if (rowset_pb.has_num_dels()) {
            stat.num_dels = rowset_pb.num_dels();
        } else {
            stat.num_dels = mgr->get_rowset_num_deletes(*tablet_metadata, rowset_pb);
        }
        rowset_vec.emplace_back(&rowset_pb, stat, i);
    }
    // 2. pick largest score level
    ASSIGN_OR_RETURN(auto pick_level_ptr, pick_max_level(rowset_vec));
    if (pick_level_ptr == nullptr) {
        return rowset_indexes;
    }
    if (overfull != nullptr) {
        *overfull = pick_level_ptr->overfull;
    }

    // 2b. Skip low-value sparse mid-tier picks (see skip_sparse_low_score_level).
    if (skip_sparse_low_score_level(*pick_level_ptr, rowset_vec, tablet_metadata->id())) {
        return rowset_indexes; // empty -> no compaction this round
    }

    // 3. pick input rowsets from level
    size_t cur_compaction_result_bytes = 0;
    bool reach_max_input_per_compaction = false;
    while (!pick_level_ptr->rowsets.empty()) {
        const auto& rowset_candidate = pick_level_ptr->rowsets.top();
        cur_compaction_result_bytes += rowset_candidate.read_bytes();
        rowset_indexes.push_back(rowset_candidate.rowset_index);
        if (has_dels != nullptr) {
            has_dels->push_back(rowset_candidate.delete_bytes() > 0);
        }

        if (cur_compaction_result_bytes >
            std::max(config::update_compaction_result_bytes, compaction_data_size_threshold)) {
            reach_max_input_per_compaction = true;
            break;
        }
        if (rowset_indexes.size() >= config::lake_pk_compaction_max_input_rowsets) {
            reach_max_input_per_compaction = true;
            break;
        }
        pick_level_ptr->rowsets.pop();
    }
    if (is_real_time && !reach_max_input_per_compaction) {
        for (int i = 0; i < pick_level_ptr->other_level_rowsets.size(); i++) {
            const auto& rowset_candidate = pick_level_ptr->other_level_rowsets[i];
            cur_compaction_result_bytes += rowset_candidate.read_bytes();
            rowset_indexes.push_back(rowset_candidate.rowset_index);
            if (has_dels != nullptr) {
                has_dels->push_back(rowset_candidate.delete_bytes() > 0);
            }

            if (cur_compaction_result_bytes >
                std::max(config::update_compaction_result_bytes, compaction_data_size_threshold)) {
                break;
            }
            if (rowset_indexes.size() >= config::lake_pk_compaction_max_input_rowsets) {
                reach_max_input_per_compaction = true;
                break;
            }
        }
    }

    return rowset_indexes;
}

StatusOr<std::vector<RowsetPtr>> PrimaryCompactionPolicy::pick_base_rowsets(
        const std::shared_ptr<const TabletMetadataPB>& tablet_metadata, std::vector<bool>* has_dels) {
    PrimaryKeyManager* mgr = _tablet_mgr->primary_key_mgr();
    // Base compaction is a full merge: collect ALL rowsets (like non-primary-key base compaction),
    // then order them by absolute delete-row count (num_dels) descending. Both the delete-vector
    // size and the reclaimable space scale with the absolute delete count -- not the ratio -- so
    // when the result-bytes budget forces a subset, the rowsets holding the most delete marks are
    // rewritten first. (Ordering by ratio would let a tiny fully-deleted rowset outrank a rowset
    // holding orders of magnitude more delete marks, which is backwards for shrinking the delvec.)
    std::vector<RowsetCandidate> candidates;
    for (int i = 0, sz = tablet_metadata->rowsets_size(); i < sz; i++) {
        const RowsetMetadataPB& rowset_pb = tablet_metadata->rowsets(i);
        RowsetStat stat;
        stat.num_rows = rowset_pb.num_rows();
        stat.bytes = rowset_pb.data_size();
        if (rowset_pb.has_num_dels()) {
            stat.num_dels = rowset_pb.num_dels();
        } else {
            stat.num_dels = mgr->get_rowset_num_deletes(*tablet_metadata, rowset_pb);
        }
        candidates.emplace_back(&rowset_pb, stat, i);
    }
    std::sort(candidates.begin(), candidates.end(),
              [](const RowsetCandidate& a, const RowsetCandidate& b) { return a.stat.num_dels > b.stat.num_dels; });

    std::vector<RowsetPtr> input_rowsets;
    const int64_t compaction_data_size_threshold =
            static_cast<int64_t>((double)_get_data_size(tablet_metadata) * config::update_compaction_ratio_threshold);
    size_t cur_compaction_result_bytes = 0;
    for (const auto& candidate : candidates) {
        input_rowsets.emplace_back(std::make_shared<Rowset>(_tablet_mgr, tablet_metadata, candidate.rowset_index,
                                                            0 /* compaction_segment_limit */));
        if (has_dels != nullptr) {
            has_dels->push_back(candidate.stat.num_dels > 0);
        }
        cur_compaction_result_bytes += candidate.read_bytes();
        if (cur_compaction_result_bytes >
            std::max(config::update_compaction_result_bytes, compaction_data_size_threshold)) {
            break;
        }
        if (input_rowsets.size() >= config::lake_pk_compaction_max_input_rowsets) {
            break;
        }
    }
    VLOG(2) << strings::Substitute(
            "lake PrimaryCompactionPolicy pick_base_rowsets tabletid:$0 version:$1 inputs:$2", tablet_metadata->id(),
            tablet_metadata->version(),
            JoinMapped(
                    input_rowsets, [&](const RowsetPtr& rowset) -> std::string { return std::to_string(rowset->id()); },
                    "|"));
    return input_rowsets;
}

StatusOr<std::vector<RowsetPtr>> PrimaryCompactionPolicy::pick_rowsets(
        const std::shared_ptr<const TabletMetadataPB>& tablet_metadata, std::vector<bool>* has_dels) {
    // Ordinary compaction cannot range-filter a separate-sort-key segment and would make sibling
    // rows permanently private. Wait for the scheduled UNSHARE to remove them first.
    //
    // Wait on shared segments, never on a rowset's range: a tablet merge stamps its range onto every
    // rowset it emits and nothing ever clears one, so waiting on that would stall this tablet's
    // ordinary compaction for good -- ahead of the _force_base_compaction branch below, so an
    // ALTER TABLE ... COMPACT could not break it either -- while FE schedules an UNSHARE only from a
    // split. Nothing is left behind: a rewrite's output no longer holds foreign rows at all.
    if (tablet_metadata->has_range() && TabletSchema::create(tablet_metadata->schema())->has_separate_sort_key()) {
        const bool awaiting_unshare = std::any_of(tablet_metadata->rowsets().begin(), tablet_metadata->rowsets().end(),
                                                  carries_shared_segment);
        if (awaiting_unshare) {
            VLOG(2) << "skip ordinary compaction while a split's shared segments await UNSHARE, tablet="
                    << tablet_metadata->id() << " version=" << tablet_metadata->version();
            return std::vector<RowsetPtr>{};
        }
    }

    // Base compaction reclaims space from delete-bearing rowsets. Trigger it when a manual
    // ALTER TABLE ... COMPACT requested a base compaction, or, while
    // lake_pk_compaction_base_enable_delete_trigger is on, when the tablet has accumulated
    // enough deletes to be worth reclaiming -- either as a fraction of its rows
    // (lake_pk_compaction_base_delete_ratio_threshold) or in absolute delete-row count
    // (lake_pk_compaction_base_delete_rows_threshold). The absolute-count trigger matters because
    // on hot update/delete tables the deletes bloat the delete vectors and waste space long before
    // the aggregate ratio -- diluted by many mostly-live rowsets -- crosses the ratio threshold.
    // Otherwise run the normal size-tiered cumulative selection. When base compaction finds nothing
    // to reclaim (no delete-bearing rowsets), fall through to cumulative so a forced compaction
    // still merges small files. With neither a manual request nor the switch, skip collecting the
    // delete stats: for each rowset that does not record num_dels, collecting them reads the
    // delete vector of every segment.
    if ((_force_base_compaction || config::lake_pk_compaction_base_enable_delete_trigger) &&
        base_compaction_allowed()) {
        const auto del_stats = tablet_delete_stats(tablet_metadata, _tablet_mgr->primary_key_mgr());
        // The total_dels > 0 guard short-circuits delete-free (e.g. append-only) tablets, including
        // under a forced base compaction: there is nothing for base compaction to reclaim, so skip
        // the second rowset walk in pick_base_rowsets and go straight to cumulative selection.
        if (del_stats.total_dels > 0 &&
            (_force_base_compaction || del_stats.ratio() >= config::lake_pk_compaction_base_delete_ratio_threshold ||
             del_stats.total_dels >= config::lake_pk_compaction_base_delete_rows_threshold)) {
            ASSIGN_OR_RETURN(auto base_rowsets, pick_base_rowsets(tablet_metadata, has_dels));
            if (!base_rowsets.empty()) {
                _picked_base_compaction = true;
                return base_rowsets;
            }
        }
    }

    std::vector<RowsetPtr> input_rowsets;
    OverfullMergeInfo overfull;
    ASSIGN_OR_RETURN(auto rowset_indexes, pick_rowset_indexes(tablet_metadata, has_dels, &overfull));
    if (overfull.rowsets > 0 && !rowset_indexes.empty()) {
        // Logged on the compaction path only: the compaction score is computed with the same pick on every publish.
        LOG(INFO) << "lake PK compaction merges an overfull level: tablet=" << tablet_metadata->id()
                  << " version=" << tablet_metadata->version() << " level_size=" << overfull.level_size
                  << " level_rowsets=" << overfull.rowsets
                  << " max_rowsets_per_level=" << config::lake_pk_compaction_max_rowsets_per_level
                  << " input_rowsets=" << rowset_indexes.size();
    }
    input_rowsets.reserve(rowset_indexes.size());
    for (auto rowset_index : rowset_indexes) {
        input_rowsets.emplace_back(
                std::make_shared<Rowset>(_tablet_mgr, tablet_metadata, rowset_index, 0 /* compaction_segment_limit */));
    }
    VLOG(2) << strings::Substitute(
            "lake PrimaryCompactionPolicy pick_rowsets tabletid:$0 version:$1 inputs:$2", tablet_metadata->id(),
            tablet_metadata->version(),
            JoinMapped(
                    input_rowsets, [&](const RowsetPtr& rowset) -> std::string { return std::to_string(rowset->id()); },
                    "|"));
    return input_rowsets;
}

int64_t PrimaryCompactionPolicy::_get_data_size(const std::shared_ptr<const TabletMetadataPB>& tablet_metadata) {
    int64_t size = 0;
    for (const auto& rowset : tablet_metadata->rowsets()) {
        size += rowset.data_size();
    }
    return size;
}

} // namespace starrocks::lake
