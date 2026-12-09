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

#include "storage/lake/tablet_reshard_helper.h"

#include <fmt/format.h>

#include <algorithm>
#include <numeric>
#include <unordered_set>

#include "base/uid_util.h"
#include "common/logging.h"
#include "storage/lake/filenames.h"
#include "storage/lake/tablet_manager.h"
#include "storage/tablet_range.h"

namespace starrocks::lake::tablet_reshard_helper {

// Generates a fresh, non-zero global rowset uid (a 128-bit PUniqueId).
PUniqueId make_rowset_uid() {
    return UniqueId(generate_uuid()).to_proto();
}

// Mints the rowset's global `uid` if absent; idempotent so an inherited uid
// (CopyFrom from split / cross-publish) is preserved.
void ensure_rowset_uid(RowsetMetadataPB* rowset_metadata) {
    if (has_valid_uid(*rowset_metadata)) {
        return;
    }
    rowset_metadata->mutable_uid()->CopyFrom(make_rowset_uid());
}

// Unconditionally assigns a fresh uid, replacing any existing one.
void set_rowset_uid(RowsetMetadataPB* rowset_metadata) {
    rowset_metadata->mutable_uid()->CopyFrom(make_rowset_uid());
}

// True iff the rowset carries a usable uid (present and non-zero).
bool has_valid_uid(const RowsetMetadataPB& rowset_metadata) {
    return rowset_metadata.has_uid() && (rowset_metadata.uid().hi() != 0 || rowset_metadata.uid().lo() != 0);
}

// True iff both rowsets carry the same valid uid (the same logical rowset).
bool same_rowset_uid(const RowsetMetadataPB& a, const RowsetMetadataPB& b) {
    return has_valid_uid(a) && has_valid_uid(b) && UniqueId(a.uid()) == UniqueId(b.uid());
}

// Gives |dst| the identity of |src|: copies src's uid if it has a valid one, else mints a
// fresh uid on |dst|. The validity check keys off |src| (not |dst|, which may already hold a
// stale or default uid, e.g. after proto MergeFrom), so this is not interchangeable with
// ensure_rowset_uid (which keys off |dst|). Used where a rowset should adopt a source's
// identity but the source might predate the uid field (legacy rolling-upgrade txn log, never
// cross-published) — that case is backfilled rather than failing the in-flight publish.
void inherit_or_set_uid(RowsetMetadataPB* dst, const RowsetMetadataPB& src) {
    if (has_valid_uid(src)) {
        dst->mutable_uid()->CopyFrom(src.uid());
    } else {
        set_rowset_uid(dst);
    }
}

void allocate_proportionally(int64_t total, const std::vector<int64_t>& weights, std::vector<int64_t>* out) {
    DCHECK(out != nullptr);
    DCHECK_GE(total, 0);
    DCHECK_EQ(weights.size(), out->size());
    DCHECK(!weights.empty());
    for (auto w : weights) DCHECK_GE(w, 0);

    const size_t n = weights.size();

    if (total == 0) {
        std::fill(out->begin(), out->end(), 0);
        return;
    }

    __int128 sum_w = 0;
    for (auto w : weights) sum_w += static_cast<__int128>(w);

    // All-zero weights with non-zero total: deterministic uniform fallback.
    // Allocate floor(total/N) to each, +1 to the lowest indices to absorb the
    // remainder. Preserves Σ exactly without stranding any of the total.
    if (sum_w == 0) {
        const int64_t base = total / static_cast<int64_t>(n);
        const int64_t leftover = total - base * static_cast<int64_t>(n);
        for (size_t i = 0; i < n; ++i) {
            (*out)[i] = base + (static_cast<int64_t>(i) < leftover ? 1 : 0);
        }
        return;
    }

    // Largest-remainder method. base[i] = floor(total * w[i] / sum_w);
    // remainder[i] = (total * w[i]) mod sum_w. The total minus Σ base[i]
    // is the leftover (always in [0, n)) and is distributed +1 each to the
    // entries with the largest fractional remainders, breaking ties by
    // ascending index for determinism.
    //
    // remainder is stored as __int128 because rem can be in [0, sum_w) and
    // sum_w may itself exceed INT64_MAX when there are many large weights;
    // truncating to int64_t there would corrupt the largest-remainder ordering.
    // numerator and base also stay in __int128: numerator = total * weights[i]
    // ≤ INT64_MAX * INT64_MAX ≈ 8.5e37, well within __int128's ~1.7e38 limit.
    std::vector<__int128> remainders(n, 0);
    int64_t sum_base = 0;
    for (size_t i = 0; i < n; ++i) {
        if (weights[i] == 0) {
            (*out)[i] = 0;
            remainders[i] = 0;
            continue;
        }
        const __int128 numerator = static_cast<__int128>(total) * static_cast<__int128>(weights[i]);
        const __int128 base = numerator / sum_w;
        const __int128 rem = numerator - base * sum_w;
        (*out)[i] = static_cast<int64_t>(base);
        remainders[i] = rem;
        sum_base += static_cast<int64_t>(base);
    }
    int64_t leftover = total - sum_base;

    if (leftover > 0) {
        std::vector<size_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
            if (remainders[a] != remainders[b]) return remainders[a] > remainders[b];
            return a < b;
        });
        for (size_t k = 0; k < n && leftover > 0; ++k, --leftover) {
            (*out)[order[k]]++;
        }
    }

#ifndef NDEBUG
    int64_t actual_sum = 0;
    for (auto v : *out) actual_sum += v;
    DCHECK_EQ(actual_sum, total);
#endif
}

void cap_and_redistribute_dels(const std::vector<int64_t>& rows, std::vector<int64_t>* dels) {
    DCHECK(dels != nullptr);
    DCHECK_EQ(rows.size(), dels->size());
    for (auto r : rows) DCHECK_GE(r, 0);
    for (auto d : *dels) DCHECK_GE(d, 0);

    const size_t n = rows.size();

    // Cap each (*dels)[i] to rows[i]; accumulate the over-cap mass as overflow.
    int64_t overflow = 0;
    for (size_t i = 0; i < n; ++i) {
        if ((*dels)[i] > rows[i]) {
            overflow += (*dels)[i] - rows[i];
            (*dels)[i] = rows[i];
        }
    }
    if (overflow == 0) return;

    // Redistribute overflow to buckets with headroom, ordered by
    // (headroom desc, index asc) for deterministic output.
    std::vector<size_t> order(n);
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        const int64_t ha = rows[a] - (*dels)[a];
        const int64_t hb = rows[b] - (*dels)[b];
        if (ha != hb) return ha > hb;
        return a < b;
    });
    for (size_t idx : order) {
        if (overflow <= 0) break;
        const int64_t headroom = rows[idx] - (*dels)[idx];
        if (headroom <= 0) break; // remaining are zero-headroom under desc sort
        const int64_t take = std::min(headroom, overflow);
        (*dels)[idx] += take;
        overflow -= take;
    }
    // overflow > 0 here only if the input violated the feasibility precondition
    // (Σ pre-cap dels > Σ rows). The post-condition becomes Σ dels == Σ rows
    // (the maximum feasible) with per-bucket cap honored, matching the
    // best-effort contract in tablet_reshard_helper.h.
}

void set_all_data_files_shared(RowsetMetadataPB* rowset_metadata) {
    for (auto& segment_meta : *rowset_metadata->mutable_segment_metas()) {
        segment_meta.set_shared(true);
    }

    for (auto& del : *rowset_metadata->mutable_del_files()) {
        del.set_shared(true);
    }
}

// Marks all data files referenced by an OpWrite as shared. Used for both the
// top-level op_write and every op_replication.op_writes[*], which share the same
// OpWrite schema and the same publish path (apply_opwrite / batch_apply_opwrite).
static void set_all_data_files_shared(TxnLogPB_OpWrite* op_write) {
    if (op_write->has_rowset()) {
        set_all_data_files_shared(op_write->mutable_rowset());
    }
    for (auto& sst : *op_write->mutable_ssts()) {
        sst.set_shared(true);
    }
    // Mark every del file as shared so that apply_opwrite can transfer the shared
    // state into RowsetMetadataPB.del_files when the txn is published on a child.
    for (auto& del_meta : *op_write->mutable_dels_meta()) {
        del_meta.set_shared(true);
    }
    // Pre-built tombstone sstables are ingested by every child during split cross-publish; mark them
    // shared too so bulk_erase records them as shared and a child's vacuum/compaction cannot delete a
    // file the siblings still reference.
    for (auto& del_sst : *op_write->mutable_del_ssts()) {
        del_sst.set_shared(true);
    }
}

// Marks all data files referenced by an OpCompaction as shared. Used both for the
// top-level op_compaction and for every nested subtask in op_parallel_compaction,
// so the rule must stay consistent across both.
static void set_all_data_files_shared(TxnLogPB_OpCompaction* op_compaction) {
    if (op_compaction->has_output_rowset()) {
        set_all_data_files_shared(op_compaction->mutable_output_rowset());
    }
    if (op_compaction->has_output_sstable()) {
        op_compaction->mutable_output_sstable()->set_shared(true);
    }
    for (auto& sstable : *op_compaction->mutable_output_sstables()) {
        sstable.set_shared(true);
    }
    for (auto& sst : *op_compaction->mutable_ssts()) {
        sst.set_shared(true);
    }
}

void set_all_data_files_shared(TxnLogPB* txn_log) {
    if (txn_log->has_op_write()) {
        set_all_data_files_shared(txn_log->mutable_op_write());
    }

    if (txn_log->has_op_compaction()) {
        set_all_data_files_shared(txn_log->mutable_op_compaction());
    }

    if (txn_log->has_op_schema_change()) {
        auto* op_schema_change = txn_log->mutable_op_schema_change();
        for (auto& rowset : *op_schema_change->mutable_rowsets()) {
            set_all_data_files_shared(&rowset);
        }
        if (op_schema_change->has_delvec_meta()) {
            for (auto& pair : *op_schema_change->mutable_delvec_meta()->mutable_version_to_file()) {
                pair.second.set_shared(true);
            }
        }
    }

    if (txn_log->has_op_add_index()) {
        // ADD INDEX fast-path .idx files, peer of op_schema_change above: on a split
        // cross-publish this OpAddIndex is applied to every new tablet, so its .idx must be
        // marked shared or one child could later reclaim a file another child still uses.
        for (auto& se : *txn_log->mutable_op_add_index()->mutable_segment_entries()) {
            if (se.has_entry()) {
                se.mutable_entry()->set_shared_file(true);
            }
        }
        // Same rule for the `.cols` files the fast path rewrote for DCG-overlaid
        // columns: every child publishes this op and ends up referencing the same
        // file, so publish must record it as shared (apply_add_index carries the
        // flag into DeltaColumnGroupVerPB.shared_files).
        for (auto& de : *txn_log->mutable_op_add_index()->mutable_dcg_entries()) {
            de.set_shared(true);
        }
    }

    if (txn_log->has_op_replication()) {
        // Each replication op_write flows through the same apply_opwrite path on
        // publish (see txn_log_applier.cpp apply_write_log). Share the same rule as
        // the top-level op_write so dels_meta[].shared / ssts are populated consistently.
        for (auto& op_write : *txn_log->mutable_op_replication()->mutable_op_writes()) {
            set_all_data_files_shared(&op_write);
        }
    }

    if (txn_log->has_op_parallel_compaction()) {
        auto* op_parallel_compaction = txn_log->mutable_op_parallel_compaction();
        // Each subtask is a full OpCompaction that gets republished via
        // publish_primary_compaction (see txn_log_applier.cpp) and whose ssts are
        // merged back into parent compactions (see tablet_parallel_compaction_manager.cpp).
        // Treat its files identically to a top-level OpCompaction.
        for (auto& subtask_op : *op_parallel_compaction->mutable_subtask_compactions()) {
            set_all_data_files_shared(&subtask_op);
        }
        if (op_parallel_compaction->has_output_sstable()) {
            op_parallel_compaction->mutable_output_sstable()->set_shared(true);
        }
        for (auto& sstable : *op_parallel_compaction->mutable_output_sstables()) {
            sstable.set_shared(true);
        }
    }
}

void set_non_segment_files_shared(TabletMetadataPB* tablet_metadata, bool skip_delvecs) {
    if (!skip_delvecs && tablet_metadata->has_delvec_meta()) {
        for (auto& pair : *tablet_metadata->mutable_delvec_meta()->mutable_version_to_file()) {
            pair.second.set_shared(true);
        }
    }

    if (tablet_metadata->has_dcg_meta()) {
        for (auto& dcg : *tablet_metadata->mutable_dcg_meta()->mutable_dcgs()) {
            set_dcg_shared(&dcg.second, true);
        }
    }

    if (tablet_metadata->has_idg_meta()) {
        for (auto& idg : *tablet_metadata->mutable_idg_meta()->mutable_idgs()) {
            set_idg_shared(&idg.second, true);
        }
    }

    if (tablet_metadata->has_sstable_meta()) {
        for (auto& sstable : *tablet_metadata->mutable_sstable_meta()->mutable_sstables()) {
            sstable.set_shared(true);
        }
    }
}

void set_dcg_shared(DeltaColumnGroupVerPB* dcg, bool shared) {
    auto* shared_files = dcg->mutable_shared_files();
    shared_files->Clear();
    shared_files->Resize(dcg->column_files_size(), shared);
}

void set_idg_shared(IndexDeltaGroupVerPB* idg, bool shared) {
    for (auto& entry : *idg->mutable_entries()) {
        entry.set_shared_file(shared);
    }
}

void set_all_data_files_shared(TabletMetadataPB* tablet_metadata, bool skip_delvecs) {
    for (auto& rowset_metadata : *tablet_metadata->mutable_rowsets()) {
        set_all_data_files_shared(&rowset_metadata);
    }
    set_non_segment_files_shared(tablet_metadata, skip_delvecs);
}

bool has_shared_files(const TabletMetadataPB& metadata) {
    // Field order below follows TabletMetadataPB / RowsetMetadataPB declaration order; see the
    // header for the full walk and for why each remaining field is skipped.
    for (const auto& rowset : metadata.rowsets()) {
        for (const auto& del : rowset.del_files()) {
            if (del.shared()) {
                return true;
            }
        }
        for (const auto& segment : rowset.segment_metas()) {
            if (segment.shared()) {
                return true;
            }
        }
    }
    for (const auto& sstable : metadata.sstable_meta().sstables()) {
        if (sstable.shared()) {
            return true;
        }
    }
    for (const auto& dcg_entry : metadata.dcg_meta().dcgs()) {
        for (bool shared : dcg_entry.second.shared_files()) {
            if (shared) {
                return true;
            }
        }
    }
    for (const auto& idg_entry : metadata.idg_meta().idgs()) {
        for (const auto& entry : idg_entry.second.entries()) {
            if (entry.shared_file()) {
                return true;
            }
        }
    }
    return false;
}

StatusOr<TabletRangePB> intersect_range(const TabletRangePB& lhs_pb, const TabletRangePB& rhs_pb) {
    TabletRange lhs;
    RETURN_IF_ERROR(lhs.from_proto(lhs_pb));
    TabletRange rhs;
    RETURN_IF_ERROR(rhs.from_proto(rhs_pb));
    ASSIGN_OR_RETURN(auto intersected, lhs.intersect(rhs));
    TabletRangePB result;
    intersected.to_proto(&result);
    return result;
}

StatusOr<TabletRangePB> union_range(const TabletRangePB& lhs_pb, const TabletRangePB& rhs_pb) {
    TabletRange lhs;
    RETURN_IF_ERROR(lhs.from_proto(lhs_pb));
    TabletRange rhs;
    RETURN_IF_ERROR(rhs.from_proto(rhs_pb));
    auto result = lhs.union_with(rhs);
    TabletRangePB result_pb;
    result.to_proto(&result_pb);
    return result_pb;
}

StatusOr<std::vector<TabletRangePB>> compute_disjoint_gaps_within(
        const TabletRangePB& bound_pb, const std::vector<TabletRangePB>& sorted_disjoint_children) {
    TabletRange bound;
    RETURN_IF_ERROR(bound.from_proto(bound_pb));
    if (bound.is_empty()) return std::vector<TabletRangePB>{};

    // Clip each child to within bound; drop empty post-clip.
    std::vector<TabletRange> children;
    children.reserve(sorted_disjoint_children.size());
    for (const auto& c_pb : sorted_disjoint_children) {
        TabletRange c;
        RETURN_IF_ERROR(c.from_proto(c_pb));
        if (c.is_empty()) continue;
        ASSIGN_OR_RETURN(auto clipped, c.intersect(bound));
        if (!clipped.is_empty()) {
            children.push_back(std::move(clipped));
        }
    }

    std::vector<TabletRangePB> result;

    // Walk gap = [running_lower, child.lower); after last child, gap to bound.upper.
    // running_* tracks the next-gap left edge. Initial value = bound's lower.
    VariantTuple running_lower = bound.lower_bound();
    bool running_lower_included = bound.is_minimum() ? false : bound.lower_bound_included();
    bool running_lower_unbounded = bound.is_minimum();

    auto emit_gap = [&](const VariantTuple& upper, bool upper_included, bool upper_unbounded) -> Status {
        TabletRangePB pb;
        if (!running_lower_unbounded) {
            running_lower.to_proto(pb.mutable_lower_bound());
            pb.set_lower_bound_included(running_lower_included);
        }
        if (!upper_unbounded) {
            upper.to_proto(pb.mutable_upper_bound());
            pb.set_upper_bound_included(upper_included);
        }
        TabletRange tr;
        RETURN_IF_ERROR(tr.from_proto(pb));
        if (!tr.is_empty()) {
            result.push_back(std::move(pb));
        }
        return Status::OK();
    };

    for (const auto& child : children) {
        // Left side of gap: [running_lower, child.lower) with flipped included.
        if (!child.is_minimum()) {
            RETURN_IF_ERROR(emit_gap(child.lower_bound(), !child.lower_bound_included(), false));
        }
        // Advance: if child reaches +∞, no further gap is possible.
        if (child.is_maximum()) {
            return result;
        }
        running_lower = child.upper_bound();
        running_lower_included = !child.upper_bound_included();
        running_lower_unbounded = false;
    }

    // Final gap: [running_lower, bound.upper].
    RETURN_IF_ERROR(emit_gap(bound.upper_bound(), bound.is_maximum() ? false : bound.upper_bound_included(),
                             bound.is_maximum()));
    return result;
}

StatusOr<std::vector<TabletRangePB>> compute_non_contributed_ranges(
        const std::vector<TabletRangePB>& sorted_disjoint_children) {
    TabletRangePB unbounded; // empty PB is treated as (-∞, +∞)
    return compute_disjoint_gaps_within(unbounded, sorted_disjoint_children);
}

const TabletRangePB& effective_old_tablet_local_range(const RowsetMetadataPB& rowset,
                                                      const TabletMetadataPB& ctx_metadata) {
    static const TabletRangePB kUnbounded;
    if (rowset.has_range()) return rowset.range();
    if (ctx_metadata.has_range()) return ctx_metadata.range();
    return kUnbounded;
}

Status update_rowset_range(RowsetMetadataPB* rowset, const TabletRangePB& range) {
    DCHECK(rowset != nullptr);
    if (!rowset->has_range()) {
        rowset->mutable_range()->CopyFrom(range);
        return Status::OK();
    }

    ASSIGN_OR_RETURN(auto intersected, intersect_range(rowset->range(), range));
    rowset->mutable_range()->CopyFrom(intersected);
    return Status::OK();
}

Status update_rowset_ranges(TxnLogPB* txn_log, const TabletRangePB& range) {
    if (txn_log->has_op_write() && txn_log->mutable_op_write()->has_rowset()) {
        RETURN_IF_ERROR(update_rowset_range(txn_log->mutable_op_write()->mutable_rowset(), range));
    }
    if (txn_log->has_op_compaction() && txn_log->mutable_op_compaction()->has_output_rowset()) {
        RETURN_IF_ERROR(update_rowset_range(txn_log->mutable_op_compaction()->mutable_output_rowset(), range));
    }
    if (txn_log->has_op_schema_change()) {
        for (auto& rowset : *txn_log->mutable_op_schema_change()->mutable_rowsets()) {
            RETURN_IF_ERROR(update_rowset_range(&rowset, range));
        }
    }
    if (txn_log->has_op_replication()) {
        for (auto& op_write : *txn_log->mutable_op_replication()->mutable_op_writes()) {
            if (op_write.has_rowset()) {
                RETURN_IF_ERROR(update_rowset_range(op_write.mutable_rowset(), range));
            }
        }
    }
    if (txn_log->has_op_parallel_compaction()) {
        for (auto& subtask : *txn_log->mutable_op_parallel_compaction()->mutable_subtask_compactions()) {
            if (subtask.has_output_rowset()) {
                RETURN_IF_ERROR(update_rowset_range(subtask.mutable_output_rowset(), range));
            }
        }
    }
    return Status::OK();
}

void update_rowset_data_stats(RowsetMetadataPB* rowset, int32_t split_count, int32_t split_index) {
    if (split_count <= 1) return;
    auto apportion = [split_count, split_index](int64_t value) {
        return value / split_count + (split_index < value % split_count ? 1 : 0);
    };
    if (rowset->has_num_rows()) rowset->set_num_rows(apportion(rowset->num_rows()));
    if (rowset->has_data_size()) rowset->set_data_size(apportion(rowset->data_size()));
    if (rowset->has_num_dels()) {
        rowset->set_num_dels(std::min<int64_t>(apportion(rowset->num_dels()), rowset->num_rows()));
    }
}

namespace {

// Append the output sstable file paths of |op|, skipping any that alias an input
// sstable. The persistent-index parallel compaction "full contain / only do move"
// optimization (LakePersistentIndexParallelCompactMgr) re-emits an input sstable as
// its own output verbatim, keeping the same physical file and only re-stamping the
// fileset_id. Such a file is still referenced by the base metadata and every sibling
// tablet, so it must NOT be queued for deletion when a pending compaction is dropped
// during a split/merge cross-publish. Templated over the op message so both
// OpCompaction and OpParallelCompaction share it. This is the deletion-side mirror of
// MetaFileBuilder::remove_compacted_sst, which applies the same invariant (by
// filename) to the orphaning side of a normal compaction publish.
template <typename OpCompactionLike>
void append_non_reused_output_sstables(const OpCompactionLike& op, int64_t tablet_id, TabletManager* tablet_manager,
                                       std::vector<std::string>* output_paths) {
    std::unordered_set<std::string> input_filenames;
    for (const auto& sstable : op.input_sstables()) {
        input_filenames.insert(sstable.filename());
    }
    if (op.has_output_sstable() && !input_filenames.contains(op.output_sstable().filename())) {
        output_paths->emplace_back(tablet_manager->sst_location(tablet_id, op.output_sstable().filename()));
    }
    for (const auto& sstable : op.output_sstables()) {
        if (!input_filenames.contains(sstable.filename())) {
            output_paths->emplace_back(tablet_manager->sst_location(tablet_id, sstable.filename()));
        }
    }
}

// Append output-side files of a single OpCompaction. Used both for the
// top-level op_compaction and for every op_parallel_compaction.subtask_compactions[*].
//
// Only files newly written by this compaction are collected. In partial
// compaction the output_rowset.segment_metas() list concatenates uncompacted
// (reused) input segments with newly written ones; the slice
// [new_segment_offset, new_segment_offset + new_segment_count) identifies the
// new ones. output_rowset.del_files() may likewise be carried over from input
// rowsets (PK publish rebuilds them from input del files in
// MetaFileBuilder::apply_opcompaction), so they are not collected here.
// input_rowsets / input_sstables are also excluded — they have been absorbed
// into the merged tablet by the preceding merge publish and remain live.
//
// No path-level dedup is performed: file names in this log are produced by
// UUID-based writers per tablet/txn, so collisions are not expected in
// practice. Follows the same no-dedup pattern as
// transactions.cpp::collect_files_in_log.
void append_compaction_output_files(const TxnLogPB_OpCompaction& op_compaction, int64_t tablet_id,
                                    TabletManager* tablet_manager, std::vector<std::string>* output_paths) {
    if (op_compaction.has_output_rowset()) {
        auto append_segment_files = [&](const SegmentMetadataPB& segment) {
            output_paths->emplace_back(tablet_manager->segment_location(tablet_id, segment.filename()));
            for (int64_t index_id : segment.vector_index_ids()) {
                output_paths->emplace_back(tablet_manager->segment_location(
                        tablet_id, gen_vector_index_filename_for_segment(segment, index_id)));
            }
        };
        const auto& segments = op_compaction.output_rowset().segment_metas();
        if (op_compaction.has_new_segment_count()) {
            // Normal or partial compaction: only the
            // [new_segment_offset, new_segment_offset + new_segment_count)
            // slice is newly written; the rest are reused input segments.
            // Defensively skip the whole slice if either field is negative
            // (malformed log), matching the skip-on-empty-count behavior.
            const int32_t new_segment_offset = op_compaction.new_segment_offset();
            const int32_t new_segment_count = op_compaction.new_segment_count();
            if (new_segment_offset >= 0 && new_segment_count > 0) {
                for (int32_t idx = new_segment_offset, taken = 0; idx < segments.size() && taken < new_segment_count;
                     ++idx, ++taken) {
                    append_segment_files(segments[idx]);
                }
            }
        } else {
            // Synthesized logs without an explicit new-segment marker — notably
            // the merged subtask in op_parallel_compaction built by
            // tablet_parallel_compaction_manager, whose output_rowset only
            // contains segments the subtasks newly produced. Treat all as new.
            for (const auto& segment : segments) {
                append_segment_files(segment);
            }
        }
    }
    for (const auto& file_meta : op_compaction.ssts()) {
        output_paths->emplace_back(tablet_manager->sst_location(tablet_id, file_meta.name()));
    }
    append_non_reused_output_sstables(op_compaction, tablet_id, tablet_manager, output_paths);
    if (op_compaction.has_lcrm_file()) {
        output_paths->emplace_back(tablet_manager->lcrm_location(tablet_id, op_compaction.lcrm_file().name()));
    }
}

} // namespace

std::vector<std::string> collect_compaction_output_files(const TxnLogPB& txn_log, TabletManager* tablet_manager) {
    DCHECK(tablet_manager != nullptr);

    const int64_t tablet_id = txn_log.tablet_id();
    std::vector<std::string> output_paths;

    if (txn_log.has_op_compaction()) {
        append_compaction_output_files(txn_log.op_compaction(), tablet_id, tablet_manager, &output_paths);
    }
    if (txn_log.has_op_parallel_compaction()) {
        const auto& op_parallel_compaction = txn_log.op_parallel_compaction();
        for (const auto& subtask : op_parallel_compaction.subtask_compactions()) {
            append_compaction_output_files(subtask, tablet_id, tablet_manager, &output_paths);
        }
        append_non_reused_output_sstables(op_parallel_compaction, tablet_id, tablet_manager, &output_paths);
        // orphan_lcrm_files holds the ORIGINAL per-subtask lcrm files copied
        // by the parallel-compaction manager (tablet_parallel_compaction_manager.cpp),
        // distinct from the merged lcrm placed on each subtask_compactions[i]
        // by _merge_subtask_lcrm_files. Both sets need cleanup on drop.
        for (const auto& file_meta : op_parallel_compaction.orphan_lcrm_files()) {
            output_paths.emplace_back(tablet_manager->lcrm_location(tablet_id, file_meta.name()));
        }
    }
    return output_paths;
}

void update_txn_log_data_stats(TxnLogPB* txn_log, int32_t split_count, int32_t split_index) {
    if (txn_log->has_op_write() && txn_log->mutable_op_write()->has_rowset()) {
        update_rowset_data_stats(txn_log->mutable_op_write()->mutable_rowset(), split_count, split_index);
    }
    if (txn_log->has_op_compaction() && txn_log->mutable_op_compaction()->has_output_rowset()) {
        update_rowset_data_stats(txn_log->mutable_op_compaction()->mutable_output_rowset(), split_count, split_index);
    }
    if (txn_log->has_op_schema_change()) {
        for (auto& rowset : *txn_log->mutable_op_schema_change()->mutable_rowsets()) {
            update_rowset_data_stats(&rowset, split_count, split_index);
        }
    }
    if (txn_log->has_op_replication()) {
        for (auto& op_write : *txn_log->mutable_op_replication()->mutable_op_writes()) {
            if (op_write.has_rowset()) {
                update_rowset_data_stats(op_write.mutable_rowset(), split_count, split_index);
            }
        }
    }
    if (txn_log->has_op_parallel_compaction()) {
        for (auto& subtask : *txn_log->mutable_op_parallel_compaction()->mutable_subtask_compactions()) {
            if (subtask.has_output_rowset()) {
                update_rowset_data_stats(subtask.mutable_output_rowset(), split_count, split_index);
            }
        }
    }
}

} // namespace starrocks::lake::tablet_reshard_helper
