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

#include "storage/lake/compaction_policy.h"

#include <fmt/format.h>

#include <algorithm>
#include <ctime>
#include <unordered_map>

#include "common/config_compaction_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/logging.h"
#include "gutil/strings/join.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/primary_key_compaction_policy.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet.h"
#include "storage/tablet_schema.h"

namespace starrocks::lake {

// Calculate segment count for overlapped rowset, skipping large segments.
// Large non-overlapped rowsets (>= lake_compaction_max_rowset_size) are already well-compacted
// and don't contribute to the compaction score (return 0).
inline int64_t calc_effective_segment_count(const RowsetMetadataPB& rowset) {
    // For non-overlapped rowsets, check if they're large enough to skip
    if (!rowset.overlapped()) {
        // Large non-overlapped rowsets are already well-compacted, return 0 to skip
        if (rowset.data_size() >= config::lake_compaction_max_rowset_size) {
            return 0;
        }
        return 1;
    }
    int segments_size = rowset.segment_metas_size();
    // Only skip rowsets produced by large-rowset-split compaction.
    // Use a narrow condition to avoid affecting other overlapped rowsets whose
    // next_compaction_offset may also reach segments_size for different reasons.
    if (rowset.next_compaction_offset() >= static_cast<uint32_t>(segments_size) &&
        rowset.data_size() >= config::lake_compaction_max_rowset_size) {
        return 0;
    }
    if (segments_size == 0) {
        return 1;
    }
    // If no segment_size info is available, fall back to counting all segments
    bool has_segment_size = false;
    for (const auto& segment_meta : rowset.segment_metas()) {
        if (segment_meta.has_size()) {
            has_segment_size = true;
            break;
        }
    }
    if (!has_segment_size) {
        return segments_size;
    }
    // Count only segments smaller than the large segment threshold
    int64_t large_segment_threshold = config::lake_compaction_max_rowset_size;
    int64_t effective_count = 0;
    for (const auto& segment_meta : rowset.segment_metas()) {
        if (static_cast<int64_t>(segment_meta.size()) < large_segment_threshold) {
            effective_count++;
        }
    }
    // Return at least 1 to avoid returning 0 for a non-empty overlapped rowset
    return std::max<int64_t>(1, effective_count);
}

// Calculate effective segment count starting from a given offset.
// This is used by partial compaction to correctly count remaining uncompacted segments,
// avoiding the semantic mismatch between calc_effective_segment_count (which counts all effective segments)
// and next_compaction_offset (which is an actual segment index).
inline int64_t calc_effective_segment_count_from_offset(const RowsetMetadataPB& rowset, uint32_t start_offset) {
    if (!rowset.overlapped()) {
        if (start_offset > 0) {
            return 0;
        }
        // Large non-overlapped rowsets are already well-compacted
        if (rowset.data_size() >= config::lake_compaction_max_rowset_size) {
            return 0;
        }
        return 1;
    }
    // Use size_t for proper unsigned comparisons to avoid overflow when start_offset > INT_MAX
    size_t segments_size = static_cast<size_t>(rowset.segment_metas_size());
    if (segments_size == 0 || static_cast<size_t>(start_offset) >= segments_size) {
        return 0;
    }
    // If no segment_size info is available, fall back to counting all remaining segments
    bool has_segment_size = false;
    for (const auto& segment_meta : rowset.segment_metas()) {
        if (segment_meta.has_size()) {
            has_segment_size = true;
            break;
        }
    }
    if (!has_segment_size) {
        return static_cast<int64_t>(segments_size - start_offset);
    }
    // Count only segments smaller than the large segment threshold
    int64_t large_segment_threshold = config::lake_compaction_max_rowset_size;
    int64_t effective_count = 0;
    size_t end_index = segments_size;
    for (size_t i = static_cast<size_t>(start_offset); i < end_index; i++) {
        if (static_cast<int64_t>(rowset.segment_metas(static_cast<int>(i)).size()) < large_segment_threshold) {
            effective_count++;
        }
    }
    return effective_count;
}

class BaseAndCumulativeCompactionPolicy : public CompactionPolicy {
public:
    explicit BaseAndCumulativeCompactionPolicy(TabletManager* tablet_mgr,
                                               std::shared_ptr<const TabletMetadataPB> tablet_metadata,
                                               bool force_base_compaction, bool allow_base_compaction)
            : CompactionPolicy(tablet_mgr, std::move(tablet_metadata), force_base_compaction, allow_base_compaction) {}

    ~BaseAndCumulativeCompactionPolicy() override = default;

    StatusOr<std::vector<RowsetPtr>> pick_rowsets() override;

private:
    StatusOr<std::vector<RowsetPtr>> pick_cumulative_rowsets();
    StatusOr<std::vector<RowsetPtr>> pick_base_rowsets();
    void debug_rowsets(CompactionType type, const std::vector<RowsetPtr>& input_rowset_ids);
};

struct SizeTieredLevel {
    SizeTieredLevel(std::vector<int> r, int64_t s, int64_t l, int64_t t, double sc)
            : rowsets(std::move(r)), segment_num(s), level_size(l), total_size(t), score(sc) {}

    std::vector<int> rowsets;
    int64_t segment_num;
    int64_t level_size;
    int64_t total_size;
    double score;
};

class SizeTieredCompactionPolicy : public CompactionPolicy {
public:
    explicit SizeTieredCompactionPolicy(TabletManager* tablet_mgr,
                                        std::shared_ptr<const TabletMetadataPB> tablet_metadata,
                                        bool force_base_compaction, bool allow_base_compaction)
            : CompactionPolicy(tablet_mgr, std::move(tablet_metadata), force_base_compaction, allow_base_compaction) {}

    ~SizeTieredCompactionPolicy() override = default;

    StatusOr<std::vector<RowsetPtr>> pick_rowsets() override;

    static StatusOr<std::unique_ptr<SizeTieredLevel>> pick_max_level(const TabletMetadataPB& metadata,
                                                                     bool force_base_compaction,
                                                                     bool allow_base_compaction = true,
                                                                     bool* forced_base_compaction = nullptr);

private:
    static double cal_compaction_score(int64_t segment_num, int64_t level_size, int64_t total_size,
                                       int64_t max_level_size, KeysType keys_type, bool reached_max_version);

    struct LevelReverseOrderComparator {
        bool operator()(const SizeTieredLevel* left, const SizeTieredLevel* right) const {
            return left->score > right->score || (left->score == right->score && left->rowsets[0] > right->rowsets[0]);
        }
    };
};

bool CompactionPolicy::is_real_time_compaction_strategy(const std::shared_ptr<const TabletMetadataPB>& metadata) {
    return metadata->has_compaction_strategy() && metadata->compaction_strategy() == CompactionStrategyPB::REAL_TIME;
}

// In this function, we only count the number of filesets, not the number of SSTables.
// This is because the SSTables within a fileset are ordered, and during a query,
// each key will only map to a single SSTable. Therefore, the amplification factor for
// queries on a fileset is just 1.
double sstable_score(const TabletMetadataPB& metadata) {
    std::unordered_set<UniqueId> fileset_set;
    for (const auto& sst_meta : metadata.sstable_meta().sstables()) {
        if (sst_meta.has_fileset_id()) {
            fileset_set.insert(UniqueId(sst_meta.fileset_id()));
        } else {
            fileset_set.insert(UniqueId::gen_uid());
        }
    }
    return (double)fileset_set.size() * config::pk_index_compaction_score_ratio;
}

StatusOr<double> primary_compaction_score_by_policy(TabletManager* tablet_mgr,
                                                    const std::shared_ptr<const TabletMetadataPB>& metadata) {
    PrimaryCompactionPolicy policy(tablet_mgr, metadata, false /* force_base_compaction */);
    uint32_t update_compaction_delvec_file_io_amp_ratio =
            policy.is_real_time_compaction_strategy(metadata) ? 1 : config::update_compaction_delvec_file_io_amp_ratio;
    std::vector<bool> has_dels;
    ASSIGN_OR_RETURN(auto pick_rowset_indexes, policy.pick_rowset_indexes(metadata, &has_dels));
    double segment_num_score = 0;
    for (int i = 0; i < pick_rowset_indexes.size(); i++) {
        const auto& pick_rowset = metadata->rowsets(pick_rowset_indexes[i]);
        const bool has_del = has_dels[i];
        auto current_score = calc_effective_segment_count(pick_rowset);
        if (has_del) {
            // if delvec file exist, expand score by config.
            current_score *= update_compaction_delvec_file_io_amp_ratio;
        }
        segment_num_score += current_score;
    }
    // Calculate the number of SSTables and use it as a score
    const double sst_num_score = sstable_score(*metadata);
    // Return the maximum score between the segment number score and the SST number score
    return std::max(segment_num_score, sst_num_score);
}

double primary_compaction_score(TabletManager* tablet_mgr, const std::shared_ptr<const TabletMetadataPB>& metadata) {
    // calc compaction score by picked rowsets
    auto score_st = primary_compaction_score_by_policy(tablet_mgr, metadata);
    if (!score_st.ok()) {
        // should not happen, return score zero if error
        LOG(ERROR) << "primary_compaction_score by policy fail, tablet_id: " << metadata->id()
                   << ", st: " << score_st.status();
        return 0;
    } else {
        return *score_st;
    }
}

StatusOr<std::vector<RowsetPtr>> BaseAndCumulativeCompactionPolicy::pick_cumulative_rowsets() {
    std::vector<RowsetPtr> input_rowsets;
    uint32_t cumulative_point = _tablet_metadata->cumulative_point();
    uint32_t segment_num_score = 0;
    for (uint32_t i = cumulative_point, size = _tablet_metadata->rowsets_size(); i < size; ++i) {
        const auto& rowset = _tablet_metadata->rowsets(i);
        if (rowset.has_delete_predicate()) {
            if (!input_rowsets.empty()) {
                break;
            } else {
                DCHECK(segment_num_score == 0);
                continue;
            }
        }
        input_rowsets.emplace_back(
                std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, 0 /* compaction_segment_limit */));

        segment_num_score += calc_effective_segment_count(rowset);
        if (segment_num_score >= config::max_cumulative_compaction_num_singleton_deltas) {
            break;
        }
    }
    // TODO: need check min_cumulative_compaction_num_singleton_deltas?

    debug_rowsets(CUMULATIVE_COMPACTION, input_rowsets);

    return input_rowsets;
}

StatusOr<std::vector<RowsetPtr>> BaseAndCumulativeCompactionPolicy::pick_base_rowsets() {
    std::vector<RowsetPtr> input_rowsets;
    uint32_t cumulative_point = _tablet_metadata->cumulative_point();
    uint32_t segment_num_score = 0;
    for (uint32_t i = 0; i < cumulative_point; ++i) {
        input_rowsets.emplace_back(
                std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, 0 /* compaction_segment_limit */));
        if (++segment_num_score >= config::max_base_compaction_num_singleton_deltas) {
            break;
        }
    }

    debug_rowsets(BASE_COMPACTION, input_rowsets);

    return input_rowsets;
}

void BaseAndCumulativeCompactionPolicy::debug_rowsets(CompactionType type,
                                                      const std::vector<RowsetPtr>& input_rowsets) {
    static const int verboselevel = 3;

    if (!VLOG_IS_ON(verboselevel)) {
        return;
    }
    std::vector<uint32_t> rowset_ids;
    std::vector<uint32_t> delete_rowset_ids;
    std::vector<uint32_t> input_rowset_ids;
    for (const auto& rowset : _tablet_metadata->rowsets()) {
        rowset_ids.emplace_back(rowset.id());
        if (rowset.has_delete_predicate()) {
            delete_rowset_ids.emplace_back(rowset.id());
        }
    }
    input_rowset_ids.reserve(input_rowsets.size());
    for (const auto& input_rowset : input_rowsets) {
        input_rowset_ids.emplace_back(input_rowset->id());
    }
    VLOG(verboselevel) << "Pick compaction input rowsets. tablet: " << _tablet_metadata->id()
                       << ", type: " << to_string(type) << ", version: " << _tablet_metadata->version()
                       << ", cumulative point: " << _tablet_metadata->cumulative_point()
                       << ", input rowsets size: " << input_rowset_ids.size() << ", input rowsets: ["
                       << JoinInts(input_rowset_ids, ",") << "]"
                       << ", rowsets: [" << JoinInts(rowset_ids, ",") << "]"
                       << ", delete rowsets: [" << JoinInts(delete_rowset_ids, ",") + "]";
}

double cumulative_compaction_score(const std::shared_ptr<const TabletMetadataPB>& metadata) {
    if (metadata->rowsets_size() == 0) {
        return 0;
    }

    uint32_t segment_num_score = 0;
    for (uint32_t i = metadata->cumulative_point(), size = metadata->rowsets_size(); i < size; ++i) {
        const auto& rowset = metadata->rowsets(i);
        segment_num_score += calc_effective_segment_count(rowset);
    }
    VLOG(2) << "Tablet: " << metadata->id() << ", cumulative compaction score: " << segment_num_score;
    return segment_num_score;
}

double base_compaction_score(const std::shared_ptr<const TabletMetadataPB>& metadata) {
    return metadata->cumulative_point();
}

static bool base_compaction_interval_elapsed(const TabletMetadataPB& metadata) {
    const auto last_base = metadata.last_base_compaction_time();
    const auto interval = config::base_compaction_interval_seconds_since_last_operation;
    return last_base == 0 || interval <= 0 || time(nullptr) - last_base >= interval;
}

StatusOr<std::vector<RowsetPtr>> BaseAndCumulativeCompactionPolicy::pick_rowsets() {
    DCHECK(_tablet_metadata != nullptr) << "_tablet_metadata is null";
    double cumulative_score = cumulative_compaction_score(_tablet_metadata);
    double base_score = base_compaction_score(_tablet_metadata);
    if ((base_score > cumulative_score || _force_base_compaction) && base_compaction_allowed()) {
        ASSIGN_OR_RETURN(auto rowsets, pick_base_rowsets());
        _picked_base_compaction = !rowsets.empty();
        return rowsets;
    } else {
        return pick_cumulative_rowsets();
    }
}

double SizeTieredCompactionPolicy::cal_compaction_score(int64_t segment_num, int64_t level_size, int64_t total_size,
                                                        int64_t max_level_size, KeysType keys_type,
                                                        bool reached_max_version) {
    // base score is segment num
    double score = segment_num;

    // data bonus
    double data_bonus = 0;
    if (keys_type == KeysType::DUP_KEYS) {
        // duplicate keys only has write amplification, so that we use more aggressive size-tiered strategy
        data_bonus = ((double)(total_size - level_size) / level_size) * 2;
    } else {
        // agg/unique key also has read amplification, segment num occupies a greater weight
        data_bonus = (segment_num - 1) * 2 + ((double)(total_size - level_size) / level_size);
    }
    // Normalized score, max data bonus limit to triple size_tiered_level_multiple
    data_bonus = std::min((double)config::size_tiered_level_multiple * 3, data_bonus);
    score += data_bonus;

    // level bonus: The lower the level means the smaller the data volume of the compaction,
    // the higher the execution priority
    int64_t level_bonus = 0;
    for (int64_t v = level_size; v < max_level_size && level_bonus <= 7; ++level_bonus) {
        v = v * config::size_tiered_level_multiple;
    }
    score += level_bonus;

    // version limit bonus: The version num of the tablet is about to exceed the limit,
    // we let it perform compaction faster and reduce the version num
    if (reached_max_version) {
        score *= 2;
    }

    return score;
}

StatusOr<std::unique_ptr<SizeTieredLevel>> SizeTieredCompactionPolicy::pick_max_level(const TabletMetadataPB& metadata,
                                                                                      bool force_base_compaction,
                                                                                      bool allow_base_compaction,
                                                                                      bool* forced_base_compaction) {
    int64_t max_level_size =
            config::size_tiered_min_level_size * pow(config::size_tiered_level_multiple, config::size_tiered_level_num);
    const auto& rowsets = metadata.rowsets();

    if (rowsets.empty() || (rowsets.size() == 1 && !rowsets[0].overlapped())) {
        return nullptr;
    }

    // too many delete version will incur read overhead
    size_t num_delete_rowsets = 0;
    for (auto& rowset : rowsets) {
        if (rowset.has_delete_predicate()) {
            ++num_delete_rowsets;
        }
    }
    // Only gate the delete-version trigger; explicit force and level selection keep their original behavior.
    force_base_compaction =
            force_base_compaction || (allow_base_compaction && num_delete_rowsets >= config::tablet_max_versions / 10);
    if (forced_base_compaction != nullptr) {
        *forced_base_compaction = force_base_compaction;
    }

    // check reach max version
    bool reached_max_version = (rowsets.size() > config::tablet_max_versions / 10 * 9);
    VLOG(3) << "Pick compaction max level. force base compaction: " << force_base_compaction
            << ", reached max version: " << reached_max_version;

    std::vector<std::unique_ptr<SizeTieredLevel>> order_levels;
    std::set<SizeTieredLevel*, LevelReverseOrderComparator> priority_levels;
    // rowset index
    std::vector<int> transient_rowsets;
    size_t segment_num = 0;
    int64_t level_multiple = config::size_tiered_level_multiple;
    auto keys_type = metadata.schema().keys_type();
    auto min_compaction_segment_num =
            std::max<int64_t>(2, std::min(config::min_cumulative_compaction_num_singleton_deltas, level_multiple));
    int64_t level_size = -1;
    int64_t total_size = 0;
    for (int i = 0, size = rowsets.size(); i < size; ++i) {
        const auto& rowset = rowsets[i];
        int64_t rowset_size = rowset.data_size() > 0 ? rowset.data_size() : 1;
        if (level_size == -1) {
            level_size = rowset_size < max_level_size ? rowset_size : max_level_size;
            total_size = 0;
        }

        if (rowset.has_delete_predicate()) {
            // meet a delete version
            // base compaction can handle delete condition
            // 1. the first level that has some data rowsets
            // 2. the first rowset is delete rowset
            if ((!transient_rowsets.empty() && transient_rowsets[0] == 0) || i == 0) {
                // do nothing
            } else {
                // while upper level segment num less min_compaction_segment_num, we can merge into one level
                int64_t upper_level = order_levels.size() - 1;
                while (upper_level >= 0) {
                    if ((order_levels[upper_level]->segment_num < min_compaction_segment_num ||
                         order_levels[upper_level]->rowsets.front() == 0) &&
                        transient_rowsets.front() == order_levels[upper_level]->rowsets.back() + 1) {
                        transient_rowsets.insert(transient_rowsets.begin(), order_levels[upper_level]->rowsets.begin(),
                                                 order_levels[upper_level]->rowsets.end());
                        level_size = std::max(order_levels[upper_level]->level_size, level_size);
                        segment_num += order_levels[upper_level]->segment_num;
                        total_size += order_levels[upper_level]->total_size;
                        priority_levels.erase(order_levels[upper_level].get());
                        upper_level--;
                    } else {
                        break;
                    }
                }
                order_levels.resize(upper_level + 1);

                // after merge, check if we match base compaction condition
                if (!transient_rowsets.empty() && transient_rowsets[0] != 0) {
                    auto level = std::make_unique<SizeTieredLevel>(
                            transient_rowsets, segment_num, level_size, total_size,
                            cal_compaction_score(segment_num, level_size, total_size, max_level_size, keys_type,
                                                 reached_max_version));
                    priority_levels.emplace(level.get());
                    order_levels.emplace_back(std::move(level));
                }

                if (transient_rowsets.empty() || transient_rowsets[0] != 0) {
                    segment_num = 0;
                    transient_rowsets.clear();
                    level_size = -1;
                    continue;
                }
            }
        } else if ((!force_base_compaction || (!transient_rowsets.empty() && transient_rowsets[0] != 0)) &&
                   level_size > config::size_tiered_min_level_size && rowset_size < level_size &&
                   level_size / rowset_size > (level_multiple - 1)) {
            if (!transient_rowsets.empty()) {
                auto level = std::make_unique<SizeTieredLevel>(
                        transient_rowsets, segment_num, level_size, total_size,
                        cal_compaction_score(segment_num, level_size, total_size, max_level_size, keys_type,
                                             reached_max_version));
                priority_levels.emplace(level.get());
                order_levels.emplace_back(std::move(level));
            }
            segment_num = 0;
            transient_rowsets.clear();
            level_size = rowset_size < max_level_size ? rowset_size : max_level_size;
            total_size = 0;
        }

        segment_num += calc_effective_segment_count(rowset);
        total_size += rowset_size;
        transient_rowsets.emplace_back(i);
    }

    if (!transient_rowsets.empty()) {
        auto level =
                std::make_unique<SizeTieredLevel>(transient_rowsets, segment_num, level_size, total_size,
                                                  cal_compaction_score(segment_num, level_size, total_size,
                                                                       max_level_size, keys_type, reached_max_version));
        priority_levels.emplace(level.get());
        order_levels.emplace_back(std::move(level));
    }

    if (priority_levels.empty()) {
        return nullptr;
    }

    auto* selected_level = *priority_levels.begin();
    return std::make_unique<SizeTieredLevel>(selected_level->rowsets, selected_level->segment_num,
                                             selected_level->level_size, selected_level->total_size,
                                             selected_level->score);
}

StatusOr<std::vector<RowsetPtr>> SizeTieredCompactionPolicy::pick_rowsets() {
    bool forced_base_compaction = false;
    ASSIGN_OR_RETURN(auto selected_level, pick_max_level(*_tablet_metadata, _force_base_compaction,
                                                         base_compaction_allowed(), &forced_base_compaction));
    std::vector<RowsetPtr> input_rowsets;
    if (selected_level == nullptr) {
        return input_rowsets;
    }
    int64_t level_multiple = config::size_tiered_level_multiple;
    auto min_compaction_segment_num =
            std::max<int64_t>(2, std::min(config::min_cumulative_compaction_num_singleton_deltas, level_multiple));
    if (_force_base_compaction) { // make sure there is only one rowset
        min_compaction_segment_num = 2;
    }

    // We need a minimum number of segments that trigger compaction to
    // avoid triggering compaction too frequently compared to the old version
    // But in the old version of compaction, the user may set a large min_cumulative_compaction_num_singleton_deltas
    // to avoid TOO_MANY_VERSION errors, it is unnecessary in size tiered compaction
    if (selected_level->segment_num >= min_compaction_segment_num) {
        uint32_t segment_num_score = 0;
        bool partial_compaction = config::enable_lake_compaction_use_partial_segments;
        int64_t max_segments = config::max_cumulative_compaction_num_singleton_deltas;
        for (auto i : selected_level->rowsets) {
            DCHECK_LT(i, _tablet_metadata->rowsets_size());
            const auto& rowset = _tablet_metadata->rowsets(i);
            int64_t cur_segment_score = calc_effective_segment_count(rowset);
            // Calculate uncompacted segments by counting effective segments from next_compaction_offset.
            // This correctly handles rowsets with large segments that were partially compacted,
            // avoiding the semantic mismatch between effective count and actual segment index.
            int64_t uncompacted_segments =
                    calc_effective_segment_count_from_offset(rowset, rowset.next_compaction_offset());
            if (partial_compaction && uncompacted_segments > max_segments) {
                size_t compaction_segment_limit = max_segments;
                // this optimization can not be applied to multiple rowsets,
                // otherwise it will have efficiency issue or correctness issue
                input_rowsets.clear();
                input_rowsets.emplace_back(
                        std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, compaction_segment_limit));
                break;
            }
            segment_num_score += cur_segment_score;
            input_rowsets.emplace_back(
                    std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, 0 /* copmaction_segment_limit */));
            if (segment_num_score >= max_segments) {
                break;
            }
        }
    }
    // An ordinary size-tiered pick may also start at rowset 0; only a forced pick counts for the base interval.
    _picked_base_compaction = forced_base_compaction && !input_rowsets.empty() && input_rowsets.front()->index() == 0;

    const int log_level = 3;
    // debug
    if (!VLOG_IS_ON(log_level)) {
        return input_rowsets;
    }

    std::vector<uint32_t> input_rowset_ids;
    input_rowset_ids.reserve(input_rowsets.size());
    for (const auto& r : input_rowsets) {
        input_rowset_ids.emplace_back(r->id());
    }
    const auto& level_rowsets = selected_level->rowsets;
    auto type = _picked_base_compaction ? BASE_COMPACTION : CUMULATIVE_COMPACTION;
    VLOG(log_level) << "Pick compaction input rowsets. tablet: " << _tablet_metadata->id()
                    << ", type: " << to_string(type) << ", input rowsets: [" << JoinInts(input_rowset_ids, ",") << "]"
                    << ", input rowsets size: " << input_rowset_ids.size()
                    << ", level rowsets size: " << level_rowsets.size()
                    << ", level segment num: " << selected_level->segment_num
                    << ", level size: " << selected_level->level_size
                    << ", level total size: " << selected_level->total_size
                    << ", level score: " << selected_level->score;
    return input_rowsets;
}

double size_tiered_compaction_score(const std::shared_ptr<const TabletMetadataPB>& metadata) {
    auto selected_level_or = SizeTieredCompactionPolicy::pick_max_level(*metadata, false /* force_base_compaction */,
                                                                        base_compaction_interval_elapsed(*metadata));
    if (!selected_level_or.ok()) {
        return 0;
    }
    auto selected_level = std::move(selected_level_or).value();
    if (selected_level == nullptr) {
        return 0;
    }
    return selected_level->segment_num;
}

CompactionPolicy::~CompactionPolicy() = default;

StatusOr<std::vector<RowsetPtr>> CompactionPolicy::pick_rowsets_with_limit(
        const std::unordered_set<uint32_t>& excluded_rowset_ids, int64_t max_input_bytes) {
    // Default implementation: pick_rowsets() then post-filter. Subclasses can
    // override for an integrated, score-aware selection that benefits from the
    // exclusion set during scoring.
    ASSIGN_OR_RETURN(auto picked, pick_rowsets());
    std::vector<RowsetPtr> result;
    result.reserve(picked.size());
    int64_t total_bytes = 0;
    for (const auto& r : picked) {
        if (excluded_rowset_ids.count(r->id()) > 0) {
            continue;
        }
        int64_t rsz = r->data_size();
        if (max_input_bytes > 0 && total_bytes > 0 && total_bytes + rsz > max_input_bytes) {
            // Stop accumulating; but if a single rowset exceeds the cap and is
            // the first, include it anyway so progress is possible.
            break;
        }
        result.push_back(r);
        total_bytes += rsz;
    }
    return result;
}

bool CompactionPolicy::base_compaction_allowed() const {
    if (_force_base_compaction) {
        return true;
    }
    if (!_request_allows_base_compaction) {
        VLOG(2) << "Skip automatic lake base compaction in forbidden time range. tablet=" << _tablet_metadata->id();
        return false;
    }
    if (!base_compaction_interval_elapsed(*_tablet_metadata)) {
        VLOG(2) << "Skip automatic lake base compaction before minimum interval. tablet=" << _tablet_metadata->id()
                << " last_base_compaction_time=" << _tablet_metadata->last_base_compaction_time()
                << " interval_seconds=" << config::base_compaction_interval_seconds_since_last_operation;
        return false;
    }
    return true;
}

StatusOr<CompactionAlgorithm> CompactionPolicy::choose_compaction_algorithm(const std::vector<RowsetPtr>& rowsets) {
    // If there are no rowsets, it could be cloud native index compaction, default to CLOUD_NATIVE_INDEX_COMPACTION
    if (rowsets.empty()) {
        return CLOUD_NATIVE_INDEX_COMPACTION;
    }

    // TODO: support row source mask buffer based on starlet fs
    // The current row source mask buffer is based on posix tmp file,
    // if there is no storage root path, use horizontal compaction.
    const auto* store_path_registry = _tablet_mgr->store_path_registry();
    if (store_path_registry == nullptr || !store_path_registry->has_store_paths()) {
        return HORIZONTAL_COMPACTION;
    }

    // Calculate the total number of read iterators across all rowsets
    size_t total_iterator_num = 0;
    for (auto& rowset : rowsets) {
        ASSIGN_OR_RETURN(auto rowset_iterator_num, rowset->get_read_iterator_num());
        total_iterator_num += rowset_iterator_num;
    }

    // Get the number of columns in the tablet schema
    size_t num_columns = _tablet_metadata->schema().column_size();

    // Choose the compaction algorithm based on the number of columns and total iterator number
    return CompactionUtils::choose_compaction_algorithm(num_columns, config::vertical_compaction_max_columns_per_group,
                                                        total_iterator_num);
}

StatusOr<CompactionPolicyPtr> CompactionPolicy::create(TabletManager* tablet_mgr,
                                                       std::shared_ptr<const TabletMetadataPB> tablet_metadata,
                                                       bool force_base_compaction, bool is_unshare,
                                                       bool allow_base_compaction) {
    if (is_unshare) {
        if (tablet_metadata->schema().keys_type() != PRIMARY_KEYS) {
            return Status::NotSupported("unshare compaction only supports primary-key tablets");
        }
        if (!tablet_metadata->has_range()) {
            return Status::InvalidArgument("unshare compaction requires a tablet range");
        }
        // A column-mode update or ADD INDEX that lands on an input segment between pick and publish makes the
        // conflict check drop the rewrite of that one child, while a split of a tablet with a separate sort key
        // needs every child to switch to its rewritten files together. Keep refusing DCG and IDG for that shape.
        if (TabletSchema::create(tablet_metadata->schema())->has_separate_sort_key()) {
            if ((tablet_metadata->has_dcg_meta() && !tablet_metadata->dcg_meta().dcgs().empty()) ||
                (tablet_metadata->has_idg_meta() && !tablet_metadata->idg_meta().idgs().empty())) {
                return Status::NotSupported("unshare compaction does not support DCG or IDG metadata yet");
            }
        }
        return std::make_shared<UnshareCompactionPolicy>(tablet_mgr, std::move(tablet_metadata));
    }
    if (tablet_metadata->schema().keys_type() == PRIMARY_KEYS) {
        return std::make_shared<PrimaryCompactionPolicy>(tablet_mgr, std::move(tablet_metadata), force_base_compaction,
                                                         allow_base_compaction);
    } else if (config::enable_size_tiered_compaction_strategy) {
        return std::make_shared<SizeTieredCompactionPolicy>(tablet_mgr, std::move(tablet_metadata),
                                                            force_base_compaction, allow_base_compaction);
    } else {
        return std::make_shared<BaseAndCumulativeCompactionPolicy>(tablet_mgr, std::move(tablet_metadata),
                                                                   force_base_compaction, allow_base_compaction);
    }
}

StatusOr<CompactionPolicyPtr> CompactionPolicy::create_for(
        std::shared_ptr<const TabletMetadataPB> tablet_metadata) const {
    return create(_tablet_mgr, std::move(tablet_metadata), /*force_base_compaction=*/false, /*is_unshare=*/false,
                  /*allow_base_compaction=*/false);
}

StatusOr<std::vector<RowsetPtr>> CompactionPolicy::pick_rowsets_from(int first) {
    if (first <= 0 || first >= _tablet_metadata->rowsets_size()) {
        return Status::InvalidArgument(
                fmt::format("pick from rowset {} of {}", first, _tablet_metadata->rowsets_size()));
    }
    auto tail = std::make_shared<TabletMetadataPB>(*_tablet_metadata);
    tail->mutable_rowsets()->DeleteSubrange(0, first);
    ASSIGN_OR_RETURN(auto tail_policy, create_for(std::move(tail)));
    ASSIGN_OR_RETURN(auto tail_rowsets, tail_policy->pick_rowsets());
    // A rowset of the tail is numbered from the tail's start. Rebuild it on the whole tablet: a compaction reader keys
    // the delete predicates by the position in the tablet, and a rowset numbered from the tail would be read with
    // every delete predicate of the rowsets before it.
    std::vector<RowsetPtr> rowsets;
    rowsets.reserve(tail_rowsets.size());
    for (const auto& r : tail_rowsets) {
        const int index = first + r->index();
        if (r->is_segment_range_mode() || index >= _tablet_metadata->rowsets_size() ||
            _tablet_metadata->rowsets(index).id() != r->id()) {
            return Status::InternalError(
                    fmt::format("rowset {} picked from position {} does not map to the tablet", r->id(), first));
        }
        rowsets.push_back(std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, index,
                                                   r->partial_segments_compaction() ? r->num_segments() : 0));
    }
    return rowsets;
}

StatusOr<bool> CompactionPolicy::runs_as_unshare(const TabletMetadataPB& metadata, bool is_unshare,
                                                 bool force_base_compaction) {
    if (!is_unshare || !force_base_compaction) {
        return is_unshare;
    }
    return UnshareCompactionPolicy::has_work(metadata);
}

double compaction_score(TabletManager* tablet_mgr, const std::shared_ptr<const TabletMetadataPB>& metadata) {
    if (is_primary_key(*metadata)) {
        return primary_compaction_score(tablet_mgr, metadata);
    }
    if (config::enable_size_tiered_compaction_strategy) {
        return size_tiered_compaction_score(metadata);
    }
    return std::max(base_compaction_interval_elapsed(*metadata) ? base_compaction_score(metadata) : 0,
                    cumulative_compaction_score(metadata));
}

} // namespace starrocks::lake
