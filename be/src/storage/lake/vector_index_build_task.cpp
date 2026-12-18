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

#include "storage/lake/vector_index_build_task.h"

#include <fmt/format.h>

#include <algorithm>
#include <set>

#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "platform/key_cache.h"
#include "storage/index/vector/vector_index_builder.h"
#include "storage/index/vector/vector_index_builder_factory.h"
#include "storage/index/vector/vector_index_file_footer.h"
#include "storage/index/vector/vector_index_file_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/tablet_manager.h"
#include "storage/olap_common.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/schema_helper.h"

namespace starrocks::lake {

static constexpr int kDefaultMaxRowsetsPerBatch = 5;
static constexpr int kReadBatchSize = 4096;

// A .vi counts as built only if it ends with a footer that matches its size, or is the mark of an empty index. One
// without a footer is built again: above the watermark it is either cut short by a process that died while writing it
// on a file system that shows a file from the moment it is opened, or written by an earlier version just before an
// upgrade; rebuilding the latter costs little and leaves no truncated .vi in place (StarRocksTest#12734).
static bool vector_index_file_built(const std::string& vi_path) {
    auto fs = FileSystemFactory::CreateSharedFromString(vi_path);
    if (!fs.ok()) return false;
    auto file = (*fs)->new_random_access_file(vi_path);
    if (!file.ok()) return false;
    auto size = (*file)->get_size();
    if (!size.ok()) return false;
    auto state = check_vector_index_file(file->get(), *size);
    LOG_IF(WARNING, !state.ok()) << "VectorIndexBuildTask: failed to check " << vi_path << ": " << state.status();
    return state.ok() && (*state == VectorIndexFileState::kComplete || *state == VectorIndexFileState::kEmptyMark);
}

// Removes what a failed build left at `vi_path`. Nothing is committed on an object store; a file system that shows a
// file from the moment it is opened (HDFS, local disk) keeps the `written` bytes. Removed only while the file is still
// that one: split children share a segment's .vi, so a sibling may have committed a complete index there meanwhile,
// and a complete index is longer than a partial one. A sibling that commits between the check and the delete only
// costs a rebuild: the failed build's watermark did not advance, so its next cycle builds the .vi again.
static void remove_unfinished_vector_index(const std::string& vi_path, uint64_t written) {
    auto fs = FileSystemFactory::CreateSharedFromString(vi_path);
    if (!fs.ok()) return;
    TEST_SYNC_POINT("VectorIndexBuildTask::remove_unfinished_vector_index");
    auto size = (*fs)->get_file_size(vi_path);
    if (!size.ok() || *size != written) return;
    auto st = (*fs)->delete_file(vi_path);
    LOG_IF(WARNING, !st.ok() && !st.is_not_found())
            << "VectorIndexBuildTask: failed to remove unfinished .vi " << vi_path << ": " << st;
}

VectorIndexBuildTask::VectorIndexBuildTask(TabletManager* tablet_mgr) : _tablet_mgr(tablet_mgr) {}

Status VectorIndexBuildTask::prepare(const BuildVectorIndexRequest& request) {
    // Reset task state so the same instance is safe to reuse across prepare() calls.
    _work_items.clear();
    _rowset_versions.clear();
    _tablet_schema.reset();
    _built_version = 0;
    _target_version = 0;

    _tablet_id = request.tablet_id();
    int64_t version = request.version();
    int batch_limit =
            request.has_max_rowsets_per_batch() ? request.max_rowsets_per_batch() : kDefaultMaxRowsetsPerBatch;
    if (batch_limit <= 0) {
        batch_limit = kDefaultMaxRowsetsPerBatch;
    }

    ASSIGN_OR_RETURN(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, version));
    _tablet_schema = TabletSchema::create(metadata->schema());
    int64_t metadata_bv = metadata->has_vector_index_built_version() ? metadata->vector_index_built_version() : 0;
    int64_t request_bv = request.has_built_version() ? request.built_version() : 0;
    _built_version = std::max(metadata_bv, request_bv);
    _target_version = version;

    LOG(INFO) << "VectorIndexBuildTask::prepare: tablet=" << _tablet_id << " version=" << version
              << " built_version=" << _built_version << " rowsets=" << metadata->rowsets_size();

    // Collect all rowset versions above built_version and identify candidates.
    struct CandidateInfo {
        const RowsetMetadataPB* rowset;
        int64_t version;
    };
    std::vector<CandidateInfo> candidates;

    for (const auto& rowset : metadata->rowsets()) {
        int64_t rv = rowset.has_version() ? rowset.version() : 0;
        if (rv <= _built_version) {
            continue;
        }
        bool has_vi = false;
        for (const auto& segment_meta : rowset.segment_metas()) {
            if (segment_meta.vector_index_ids_size() > 0) {
                has_vi = true;
                break;
            }
        }
        if (has_vi) {
            candidates.push_back({&rowset, rv});
        }
        _rowset_versions.push_back({rv, has_vi, /*processed=*/false});
    }

    std::sort(candidates.begin(), candidates.end(), [](const auto& a, const auto& b) { return a.version < b.version; });
    std::sort(_rowset_versions.begin(), _rowset_versions.end(),
              [](const auto& a, const auto& b) { return a.version < b.version; });

    // Collect segment work items. The batch budget bounds only candidates that produce real build
    // work; candidates whose .vi already exist are marked done for free (no batch cost) so an
    // already-built prefix never starves the unbuilt suffix. Several merged rowsets can share a
    // version, so mark the first UNPROCESSED matching VI entry (has_vi) to avoid marking a
    // same-version no-vi entry and stranding this candidate's own vi entry.
    // The budget is enforced at VERSION-GROUP boundaries, never mid-group: compute_built_version can
    // advance the watermark only once EVERY rowset at a version is built, so splitting an oversized
    // group (more rowsets at one version than batch_limit -- e.g. a large multi-source merge) across
    // cycles would make no progress and re-probe its already-built members with fs::path_exist (an
    // object-store HEAD) every cycle, an O(k^2/batch) amplification. By finishing each group it
    // starts and stopping only before the next group, a version group is built in a single cycle and
    // then skipped next cycle (rv <= built_version), so a large backlog drains in O(N) remote HEADs.
    auto mark_processed = [&](int64_t version) {
        for (auto& rv_info : _rowset_versions) {
            if (rv_info.version == version && rv_info.has_vi && !rv_info.processed) {
                rv_info.processed = true;
                break;
            }
        }
    };
    int work_budget = 0;
    int64_t last_version = -1;
    for (const auto& cand : candidates) {
        // Budget check at version-group boundaries only (candidates are version-sorted): once enough
        // real work is queued, stop BEFORE the next group -- but never split a group, so an oversized
        // group is finished in this cycle and the watermark can advance past it. A later cycle then
        // skips the now-built prefix (rv <= built_version) instead of re-probing it.
        if (cand.version != last_version && work_budget >= batch_limit) {
            break;
        }
        last_version = cand.version;

        const auto& rowset = *cand.rowset;
        std::vector<SegmentWork> cand_work;

        for (const auto& segment_meta : rowset.segment_metas()) {
            if (segment_meta.vector_index_ids_size() == 0) {
                continue;
            }

            const auto& seg_name = segment_meta.filename();
            // Name .vi files by the segment's recorded owner tablet id so a segment shared across
            // tablets after a split builds/reads the same .vi.
            const int64_t vi_tablet_id = resolve_segment_vector_index_uid(segment_meta);
            std::vector<int64_t> index_ids;
            for (int64_t idx_id : segment_meta.vector_index_ids()) {
                // Skip indexes whose .vi file is already built (partial retry recovery).
                std::string vi_name = gen_vector_index_filename(seg_name, vi_tablet_id, idx_id);
                std::string vi_path = _tablet_mgr->segment_location(_tablet_id, vi_name);
                if (vector_index_file_built(vi_path)) {
                    LOG(INFO) << "VectorIndexBuildTask: tablet=" << _tablet_id
                              << " skip existing .vi file: " << vi_name;
                    continue;
                }
                index_ids.push_back(idx_id);
            }
            if (index_ids.empty()) {
                continue;
            }

            std::string seg_path = _tablet_mgr->segment_location(_tablet_id, seg_name);
            SegmentFileInfo segment_file_info;
            segment_file_info.path = seg_path;
            if (segment_meta.has_size()) {
                segment_file_info.size = segment_meta.size();
            }
            if (segment_meta.has_bundle_file_offset()) {
                segment_file_info.bundle_file_offset = segment_meta.bundle_file_offset();
            }
            if (segment_meta.has_encryption_meta()) {
                segment_file_info.encryption_meta = segment_meta.encryption_meta();
            }
            // index_ids is non-empty here; pair the owner with it (see FileInfo's field comment).
            segment_file_info.segment_vector_index_uid = vi_tablet_id;

            cand_work.push_back({cand.version, std::move(segment_file_info), std::move(index_ids)});
        }

        if (cand_work.empty()) {
            // All .vi for this rowset already exist -> done for free, no batch cost.
            mark_processed(cand.version);
            continue;
        }
        for (auto& w : cand_work) {
            _work_items.push_back(std::move(w));
        }
        mark_processed(cand.version);
        work_budget++;
    }

    LOG(INFO) << "VectorIndexBuildTask::prepare: tablet=" << _tablet_id << " candidates=" << candidates.size()
              << " batch_limit=" << batch_limit << " segments=" << _work_items.size();

    return Status::OK();
}

Status VectorIndexBuildTask::build_one_segment(size_t work_index) {
    DCHECK_LT(work_index, _work_items.size());
    const auto& work = _work_items[work_index];
    LOG(INFO) << "VectorIndexBuildTask: tablet=" << _tablet_id << " building segment=" << work.segment_file_info.path
              << " version=" << work.rowset_version << " index_ids_count=" << work.index_ids.size();
    RETURN_IF_ERROR(build_segment(_tablet_id, work.segment_file_info, work.index_ids, _tablet_schema));
    LOG(INFO) << "VectorIndexBuildTask: tablet=" << _tablet_id << " built segment=" << work.segment_file_info.path
              << " successfully";
    return Status::OK();
}

int64_t VectorIndexBuildTask::compute_built_version(const std::vector<Status>& segment_results) const {
    // Find versions where any segment build failed.
    std::set<int64_t> failed_versions;
    for (size_t i = 0; i < _work_items.size() && i < segment_results.size(); i++) {
        if (!segment_results[i].ok()) {
            failed_versions.insert(_work_items[i].rowset_version);
        }
    }

    // Walk rowset versions by VERSION GROUP. A version is "done" only when EVERY
    // _rowset_versions entry at that version is done (no-vi, or processed and not
    // failed) -- merge can place several rowsets at one version, and advancing the
    // watermark to a version while one of its rowsets is not yet built would
    // permanently exclude that rowset next cycle (version <= _built_version). Advance
    // through fully-done groups; stop at the first incomplete one. (_rowset_versions is
    // sorted ascending by version, so equal versions are contiguous.)
    int64_t watermark = _built_version;
    bool advanced_through_all = true;
    size_t i = 0;
    while (i < _rowset_versions.size()) {
        const int64_t v = _rowset_versions[i].version;
        bool group_done = true;
        size_t j = i;
        for (; j < _rowset_versions.size() && _rowset_versions[j].version == v; ++j) {
            const auto& info = _rowset_versions[j];
            const bool done = !info.has_vi || (info.processed && failed_versions.count(info.version) == 0);
            if (!done) {
                group_done = false;
            }
        }
        if (!group_done) {
            advanced_through_all = false;
            break;
        }
        watermark = v; // entire version group is built
        i = j;
    }

    if (advanced_through_all && _target_version > watermark) {
        watermark = _target_version;
    }
    return watermark;
}

Status VectorIndexBuildTask::execute(const BuildVectorIndexRequest& request, BuildVectorIndexResponse* response) {
    RETURN_IF_ERROR(prepare(request));

    std::vector<Status> results(_work_items.size());
    for (size_t i = 0; i < _work_items.size(); i++) {
        results[i] = build_one_segment(i);
        if (!results[i].ok()) {
            LOG(WARNING) << "VectorIndexBuildTask: tablet=" << _tablet_id << " segment[" << i
                         << "] failed: " << results[i];
            for (size_t j = i + 1; j < _work_items.size(); j++) {
                results[j] = Status::Cancelled("vector index segment build cancelled after earlier failure");
            }
            break; // Stop on first failure in sequential mode
        }
    }

    // compute_built_version advances through fully-built rowsets and stops at the first
    // rowset version that had a failed segment, so the watermark reflects exactly how
    // far this run got even on partial failure. The Status here only reflects whether
    // the task itself ran; FE infers per-segment failure from new_built_version not
    // reaching its target version and reschedules.
    response->set_new_built_version(compute_built_version(results));
    return Status::OK();
}

Status VectorIndexBuildTask::build_segment(int64_t tablet_id, const SegmentFileInfo& segment_file_info,
                                           const std::vector<int64_t>& index_ids,
                                           const TabletSchemaCSPtr& tablet_schema) {
    // Open the segment file (FileInfo carries size/encryption for proper access)
    ASSIGN_OR_RETURN(auto segment_fs, FileSystemFactory::CreateSharedFromString(segment_file_info.path));
    ASSIGN_OR_RETURN(auto segment, Segment::open(segment_fs, segment_file_info, 0, tablet_schema));

    // For each vector index, read column data and build .vi file
    for (int64_t index_id : index_ids) {
        // Find the column with this vector index
        std::shared_ptr<TabletIndex> tablet_index;
        int32_t col_unique_id = -1;
        for (uint32_t i = 0; i < tablet_schema->num_columns(); ++i) {
            const auto& col = tablet_schema->column(i);
            std::shared_ptr<TabletIndex> idx;
            if (tablet_schema->get_indexes_for_column(col.unique_id(), IndexType::VECTOR, idx).ok() && idx &&
                idx->index_id() == index_id) {
                tablet_index = idx;
                col_unique_id = col.unique_id();
                break;
            }
        }
        if (!tablet_index || col_unique_id < 0) {
            return Status::InternalError(fmt::format("vector index {} not found in schema", index_id));
        }

        // Find column index by unique_id
        int col_idx = -1;
        for (uint32_t i = 0; i < tablet_schema->num_columns(); ++i) {
            if (tablet_schema->column(i).unique_id() == col_unique_id) {
                col_idx = static_cast<int>(i);
                break;
            }
        }
        if (col_idx < 0) {
            return Status::InternalError(fmt::format("column with unique_id {} not found", col_unique_id));
        }

        const auto& column = tablet_schema->column(col_idx);

        // Create column iterator with encryption + bundling support
        ASSIGN_OR_RETURN(auto col_iter, segment->new_column_iterator(column, nullptr));
        RandomAccessFileOptions file_opts;
        if (!segment_file_info.encryption_meta.empty()) {
            ASSIGN_OR_RETURN(auto enc_info,
                             KeyCache::instance().unwrap_encryption_meta(segment_file_info.encryption_meta));
            file_opts.encryption_info = std::move(enc_info);
        }
        ASSIGN_OR_RETURN(auto read_file,
                         segment_fs->new_random_access_file_with_bundling(file_opts, segment_file_info));
        ColumnIteratorOptions iter_opts;
        iter_opts.read_file = read_file.get();
        OlapReaderStatistics stats;
        iter_opts.stats = &stats;
        RETURN_IF_ERROR(col_iter->init(iter_opts));
        RETURN_IF_ERROR(col_iter->seek_to_first());

        // Build vector index
        // Extract segment filename from full path for .vi filename generation
        auto seg_basename = std::string_view(segment_file_info.path);
        if (auto pos = seg_basename.rfind('/'); pos != std::string_view::npos) {
            seg_basename = seg_basename.substr(pos + 1);
        }
        std::string vi_name =
                gen_vector_index_filename(seg_basename, segment_file_info.segment_vector_index_uid, index_id);
        std::string vi_path = _tablet_mgr->segment_location(tablet_id, vi_name);

        ASSIGN_OR_RETURN(auto builder_type,
                         VectorIndexBuilderFactory::get_index_builder_type_from_config(tablet_index));

        [[maybe_unused]] bool built = false;
        // Every byte of the index reached the writer: if only the commit failed, what it committed is a whole index.
        [[maybe_unused]] bool data_written = false;
#ifdef WITH_TENANN
        // Truncate: a rebuild may find the incomplete .vi of an earlier interrupted build.
        WritableFileOptions wopts;
        wopts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
        ASSIGN_OR_RETURN(auto wfile, fs::new_writable_file(wopts, vi_path));
        auto file_writer = std::make_unique<VectorIndexFileWriter>(std::move(wfile));
        // A failed build aborts its .vi and removes what is left of it. Declared between the writer and
        // the builder: it runs after the builder is gone and before the writer is.
        DeferOp discard_unfinished_vi([&] {
            if (built || data_written) return;
            remove_unfinished_vector_index(vi_path, file_writer->abort());
        });
        ASSIGN_OR_RETURN(auto builder,
                         VectorIndexBuilderFactory::create_index_builder(tablet_index, vi_path, builder_type, true,
                                                                         _omp_threads, file_writer.get()));
#else
        ASSIGN_OR_RETURN(auto builder, VectorIndexBuilderFactory::create_index_builder(
                                               tablet_index, vi_path, builder_type, true, _omp_threads));
#endif
        RETURN_IF_ERROR(builder->init());

        // Read column data in batches and add to builder
        auto field = StorageSchemaHelper::convert_field(col_idx, column);
        auto col_ptr = ChunkFactory::column_from_field(field);
        ordinal_t total_rows = col_iter->num_rows();
        ordinal_t rows_read = 0;

        while (rows_read < total_rows) {
            col_ptr->reset_column();
            size_t batch = std::min(static_cast<size_t>(kReadBatchSize), static_cast<size_t>(total_rows - rows_read));
            RETURN_IF_ERROR(col_iter->next_batch(&batch, col_ptr.get()));
            if (batch == 0) break;
            RETURN_IF_ERROR(builder->add(*col_ptr, rows_read));
            rows_read += batch;
        }

        RETURN_IF_ERROR(builder->flush());
#ifdef WITH_TENANN
        data_written = file_writer->status().ok();
#endif
        RETURN_IF_ERROR(builder->close());
        built = true;
    }

    return Status::OK();
}

} // namespace starrocks::lake
