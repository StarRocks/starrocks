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

#include "rowset_update_state.h"

#include <unordered_set>

#include "base/debug/trace.h"
#include "base/phmap/phmap.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/raw_data_visitor.h"
#include "column/serde/column_array_serde.h"
#include "common/stack_util.h"
#include "common/tracer.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gutil/strings/substitute.h"
#include "platform/key_cache.h"
#include "runtime/current_thread.h"
#include "storage/chunk_helper.h"
#include "storage/lake/filenames.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/lake/txn_log_applier.h"
#include "storage/lake/vector_index_utils.h"
#include "storage/olap_common.h"
#include "storage/pk_vector_chunk_size.h"
#include "storage/rowset/segment_rewriter.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/flat_json_config.h"
#include "storage_primitive/primary_key_encoder.h"

namespace starrocks::lake {

RowsetUpdateState::RowsetUpdateState() = default;

RowsetUpdateState::~RowsetUpdateState() = default;

// Restore state to what it was before the data was loaded
void RowsetUpdateState::_reset() {
    _upserts.clear();
    _deletes.clear();
    _partial_update_states.clear();
    _auto_increment_partial_update_states.clear();
    _auto_increment_delete_pks.clear();
    _memory_usage = 0;
    _base_versions.clear();
    _schema_version = 0;
    _segment_iters.clear();
    _rowset_ptr.reset();
}

void RowsetUpdateState::init(const RowsetUpdateStateParams& params) {
    DCHECK_GT(params.metadata->version(), 0);
    DCHECK_EQ(params.tablet->id(), params.metadata->id());
    if (!_base_versions.empty() && _schema_version < params.metadata->schema().schema_version()) {
        LOG(INFO) << "schema version has changed from " << _schema_version << " to "
                  << params.metadata->schema().schema_version() << ", need to reload the update state."
                  << " tablet_id: " << params.tablet->id() << " old base version: " << _base_versions[0]
                  << " new base version: " << params.metadata->version();
        // The data has been loaded, but the schema has changed and needs to be reloaded according to the new schema
        _reset();
    }
    _tablet_id = params.metadata->id();
    _schema_version = params.metadata->schema().schema_version();
}

static bool has_partial_update_state(const RowsetUpdateStateParams& params) {
    return !params.op_write.txn_meta().partial_update_column_unique_ids().empty();
}

static bool has_auto_increment_partial_update_state(const RowsetUpdateStateParams& params) {
    return params.op_write.txn_meta().has_auto_increment_partial_update_column_id();
}

// Helper to check if this transaction involves any type of partial update
static bool has_partial_update(const RowsetUpdateStateParams& params) {
    return has_partial_update_state(params) || has_auto_increment_partial_update_state(params);
}

// A flexible partial update applied in row mode (partial_update_mode=flexible_row): every row of the
// update files writes only the columns of its own column set (RowsetTxnMetaPB.distinct_column_sets,
// indexed by the row's hidden "__cset__" value).
static bool flexible_partial_update_enabled(const TxnLogPB_OpWrite& op_write) {
    return op_write.has_txn_meta() && op_write.txn_meta().flexible_partial_update();
}

// Determines whether segment lazy loading should be enabled for primary key column iteration.
// Lazy loading defers reading the full primary key column into memory until actually needed,
// reducing memory usage for large segments.
//
// Lazy load is ENABLED when:
// 1. Normal transaction (no txn_meta) - safe to defer loading as no special merge logic needed
// 2. Condition update without partial updates - both the SST-backed parallel path and the
//    non-SST chunk-parallel path iterate the PK column chunk by chunk, so neither needs the
//    full segment materialized upfront.
//
// Lazy load is DISABLED when:
// 1. Partial updates are involved - WHY: partial update handler needs immediate access to standalone
//    PK columns to merge with existing data, can't wait for lazy loading.
//
// PERFORMANCE: Enabling lazy load reduces peak memory by ~50% for large primary key columns (>100MB)
// and, for the non-SST condition-merge path, lets _do_update_with_condition produce multiple
// per-segment chunks so its compare phase actually scales on lake_partial_update_thread_pool.
static bool should_enable_lazy_load(const RowsetUpdateStateParams& params) {
    return !params.op_write.has_txn_meta() ||
           (!params.op_write.txn_meta().merge_condition().empty() && !has_partial_update(params));
}

Status RowsetUpdateState::load_segment(uint32_t segment_id, const RowsetUpdateStateParams& params, int64_t base_version,
                                       bool need_resolve_conflict, bool need_lock) {
    TRACE_COUNTER_SCOPE_LATENCY_US("load_segment_us");
    // prepare() must have been called before load_segment.
    DCHECK(_rowset_ptr != nullptr);

    if (_upserts.size() == 0) {
        // Empty rowset
        return Status::OK();
    }
    if (_upserts[segment_id] == nullptr) {
        _base_versions[segment_id] = base_version;
        RETURN_IF_ERROR(_do_load_upserts(segment_id, params));
    }

    // Early return optimization: Skip partial update state loading for condition-only updates.
    // WHY: Condition updates without partial columns don't need the complex partial update machinery.
    // This applies to both normal transactions and condition updates that only compare full rows.
    if (!params.op_write.has_txn_meta() || !has_partial_update(params)) {
        return Status::OK();
    }
    if (has_partial_update_state(params)) {
        if (_partial_update_states[segment_id].src_rss_rowids.empty()) {
            RETURN_IF_ERROR(_prepare_partial_update_states(segment_id, params, need_lock));
        }
    }
    if (has_auto_increment_partial_update_state(params)) {
        if (_auto_increment_partial_update_states[segment_id].src_rss_rowids.empty()) {
            RETURN_IF_ERROR(_prepare_auto_increment_partial_update_states(segment_id, params, need_lock));
        }
    }
    if (need_resolve_conflict) {
        RETURN_IF_ERROR(_resolve_conflict(segment_id, params, base_version));
    }
    return Status::OK();
}

struct RowidSortEntry {
    uint32_t rowid;
    uint32_t idx;
    RowidSortEntry(uint32_t rowid, uint32_t idx) : rowid(rowid), idx(idx) {}
    bool operator<(const RowidSortEntry& rhs) const { return rowid < rhs.rowid; }
};

// True when an iterator emitted fewer rows than the segment holds: it was narrowed to this tablet's
// slice, and reported no mask because every row it did emit is this tablet's. |mask| then receives the
// all-owned mask over that slice, which is EMPTY when the slice itself is empty -- the tablet owns none
// of the source's rows and the rewrite must keep none of them. That is why the answer is a bool rather
// than the mask's emptiness: "own nothing" and "no narrowing at all" are different instructions, and
// the first is the common case, a shared segment none of whose rows fall in this tablet's range.
bool RowsetUpdateState::narrowed_emit_owns_only(size_t emitted_rows, size_t source_rows, Filter* mask) {
    mask->clear();
    if (emitted_rows >= source_rows) {
        return false;
    }
    mask->assign(emitted_rows, 1);
    return true;
}

void RowsetUpdateState::mask_unowned_rowids(const Filter& owned, std::vector<uint64_t>* rss_rowids) {
    if (owned.empty()) {
        return;
    }
    DCHECK_EQ(owned.size(), rss_rowids->size());
    const size_t n = std::min(owned.size(), rss_rowids->size());
    for (size_t i = 0; i < n; i++) {
        if (owned[i] == 0) {
            (*rss_rowids)[i] = static_cast<uint64_t>(-1);
        }
    }
}

// group rowids by rssid, and for each group sort by rowid, return as `rowids_by_rssid`
// num_default: return the number of rows that need to fill in default values
// idxes: reverse indexes to restore values from (rssid,rowid) order to rowid order
// i.e.
// input rowids: [
//    (0, 3),
//    (-1,-1),
//    (1, 3),
//    (0, 1),
//    (-1,-1),
//    (1, 2),
// ]
// output:
//   num_default: 2
//   rowids_by_rssid: {
//     0: [
//        1,
//        3
//     ],
//     1: [
//        2,
//        3
//	   ]
//   }
//   the read column values will be in this order: [default_value, (0,1), (0,3), (1,2), (1,3)]
//   the indexes used to convert read columns values to write order will be: [2, 0, 4, 1, 0, 3]
void RowsetUpdateState::plan_read_by_rssid(const std::vector<uint64_t>& rowids, size_t* num_default,
                                           std::map<uint32_t, std::vector<uint32_t>>* rowids_by_rssid,
                                           std::vector<uint32_t>* idxes) {
    uint32_t n = rowids.size();
    phmap::node_hash_map<uint32_t, vector<RowidSortEntry>> sort_entry_by_rssid;
    std::vector<uint32_t> defaults;
    for (uint32_t i = 0; i < n; i++) {
        uint64_t v = rowids[i];
        uint32_t rssid = v >> 32;
        if (rssid == (uint32_t)-1) {
            defaults.push_back(i);
        } else {
            uint32_t rowid = v & ROWID_MASK;
            sort_entry_by_rssid[rssid].emplace_back(rowid, i);
        }
    }
    *num_default = defaults.size();
    idxes->resize(rowids.size());
    size_t ridx = 0;
    if (defaults.size() > 0) {
        // set defaults idxes to 0
        for (uint32_t e : defaults) {
            (*idxes)[e] = ridx;
        }
        ridx++;
    }
    // construct rowids_by_rssid
    for (auto& e : sort_entry_by_rssid) {
        std::sort(e.second.begin(), e.second.end());
        rowids_by_rssid->emplace(e.first, vector<uint32_t>(e.second.size()));
    }
    // iterate rowids_by_rssid by rssid order
    for (auto& e : *rowids_by_rssid) {
        auto& sort_entries = sort_entry_by_rssid[e.first];
        for (uint32_t i = 0; i < sort_entries.size(); i++) {
            e.second[i] = sort_entries[i].rowid;
            (*idxes)[sort_entries[i].idx] = ridx;
            ridx++;
        }
    }
}

Status RowsetUpdateState::_do_load_upserts(uint32_t segment_id, const RowsetUpdateStateParams& params) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_do_load_upserts");
    TRACE_COUNTER_SCOPE_LATENCY_US("do_load_upserts_us");
    // prepare() must have initialized _segment_iters and _pkey_schema already.
    DCHECK(!_segment_iters.empty());
    RETURN_ERROR_IF_FALSE(_segment_iters.size() == _rowset_ptr->num_segments());
    ASSIGN_OR_RETURN(auto pk_encoding_type, params.tablet_schema->primary_key_encoding_type_or_error());
    auto& iter = _segment_iters[segment_id];
    SegmentPKIteratorPtr result = std::make_unique<SegmentPKIterator>();
    // Before init(), which eagerly loads the first chunk: the selection is built inside _load().
    result->set_row_selector(_row_selector.get());
    RETURN_IF_ERROR(result->init(iter, _pkey_schema, should_enable_lazy_load(params), pk_encoding_type));
    _upserts[segment_id] = std::move(result);
    _memory_usage += _upserts[segment_id]->memory_usage();

    return Status::OK();
}

// Return the id, i.e, position index, of unmodified columns in the |tablet_schema|
static std::vector<ColumnId> get_read_columns_ids(const TxnLogPB_OpWrite& op_write,
                                                  const TabletSchemaCSPtr& tablet_schema) {
    const auto& txn_meta = op_write.txn_meta();

    // Flexible partial update: each row writes only the columns of its own column set, so no value
    // column is written by every row, and the rewrite needs the current value of EVERY value column as
    // the fallback for the rows that do not declare it (a default for a new key). Key columns come from
    // the update file itself; auto-increment tables are rejected before a flexible load is planned.
    if (flexible_partial_update_enabled(op_write)) {
        std::vector<ColumnId> value_column_ids;
        for (uint32_t i = 0, num_cols = tablet_schema->num_columns(); i < num_cols; i++) {
            const auto& col = tablet_schema->column(i);
            if (!col.is_key() && !col.is_auto_increment()) {
                value_column_ids.push_back(i);
            }
        }
        return value_column_ids;
    }

    std::set<ColumnUID> modified_column_unique_ids(txn_meta.partial_update_column_unique_ids().begin(),
                                                   txn_meta.partial_update_column_unique_ids().end());

    std::vector<ColumnId> unmodified_column_ids;
    for (uint32_t i = 0, num_cols = tablet_schema->num_columns(); i < num_cols; i++) {
        auto uid = tablet_schema->column(i).unique_id();
        if (modified_column_unique_ids.count(uid) == 0) {
            unmodified_column_ids.push_back(i);
        }
    }

    return unmodified_column_ids;
}

// Resolve the rewrite-path vector index options for the dest segment, mirroring the normal lake
// writer (reset_segment_writer): location-provider-resolved .vi paths keyed on |dest_path| — also
// filled in async mode, where they only feed id recording — plus the schema's index_build_mode
// and deferred-build threshold.
static StatusOr<RewriteVectorIndexOptions> resolve_rewrite_vector_index_options(const RowsetUpdateStateParams& params,
                                                                                const std::string& dest_path) {
    RewriteVectorIndexOptions vi_opts;
    SegmentWriterOptions opts;
    RETURN_IF_ERROR(fill_vector_index_file_paths(params.tablet_schema, params.tablet->id(), dest_path,
                                                 params.tablet->tablet_mgr(), /*location_provider=*/nullptr,
                                                 /*fs=*/nullptr, opts));
    vi_opts.file_paths = std::move(opts.vector_index_file_paths);
    vi_opts.defer_build = has_async_vector_index(params.tablet_schema);
    vi_opts.build_threshold = get_vector_index_build_threshold(params.tablet_schema);
    return vi_opts;
}

// A partial update whose update set includes a vector-indexed column raw-copies that column's
// data into the dest segment (rewrite_partial_update creates no column writer for it), so a sync
// .vi built inline for the src partial segment is still valid for the dest — the rewrite keeps
// the row order. Carry it over to the dest segment name and record the id; the src ids in the
// op_write metadata list exactly the indexes whose .vi was built on the updated columns. Async
// mode has no src .vi to carry: the dest ids recorded by the rewrite already cover all indexes.
static Status carry_src_segment_vector_indexes(const RowsetUpdateStateParams& params,
                                               const SegmentMetadataPB& src_seg_meta, const std::string& src_path,
                                               const std::string& dest_path, SegmentFileInfo* file_info) {
    // The src .vi is named by the src segment's recorded owner; the dest is a brand-new segment
    // written by this tablet, so its .vi is named by this tablet (owner recorded by the caller
    // via stamp_rewrite_vector_index_owner).
    for (int64_t index_id : src_seg_meta.vector_index_ids()) {
        auto src_vi = params.tablet->segment_location(
                gen_vector_index_filename(src_path, resolve_segment_vector_index_uid(src_seg_meta), index_id));
        auto dest_vi =
                params.tablet->segment_location(gen_vector_index_filename(dest_path, params.tablet->id(), index_id));
        RETURN_IF_ERROR(fs::copy_file(src_vi, dest_vi).status());
        file_info->vector_index_ids.push_back(index_id);
    }
    return Status::OK();
}

// The dest segment of a rewrite is a brand-new file written by this tablet, so whatever
// vector_index_ids the rewrite recorded (built inline, scheduled async, or carried from the src)
// have their .vi named under params.tablet->id(); record it as the owner for every rewrite path.
static void stamp_rewrite_vector_index_owner(const RowsetUpdateStateParams& params, SegmentFileInfo* file_info) {
    if (!file_info->vector_index_ids.empty()) {
        file_info->segment_vector_index_uid = params.tablet->id();
    }
}

Status RowsetUpdateState::_prepare_auto_increment_partial_update_states(uint32_t segment_id,
                                                                        const RowsetUpdateStateParams& params,
                                                                        bool need_lock) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_prepare_auto_increment_partial_update_states");
    const auto& txn_meta = params.op_write.txn_meta();

    uint32_t auto_increment_column_id = 0;
    for (int i = 0; i < params.tablet_schema->num_columns(); ++i) {
        if (params.tablet_schema->column(i).is_auto_increment()) {
            auto_increment_column_id = i;
            break;
        }
    }
    std::vector<uint32_t> column_id{auto_increment_column_id};
    auto auto_inc_column_schema = ChunkHelper::convert_schema(params.tablet_schema, column_id);
    auto column = ChunkFactory::column_from_field(*auto_inc_column_schema.field(0).get());
    MutableColumns read_column;

    std::shared_ptr<TabletSchema> modified_columns_schema = nullptr;
    if (has_partial_update_state(params)) {
        std::vector<ColumnUID> update_column_ids(txn_meta.partial_update_column_unique_ids().begin(),
                                                 txn_meta.partial_update_column_unique_ids().end());
        modified_columns_schema = TabletSchema::create_with_uid(params.tablet_schema, update_column_ids);
    } else {
        std::vector<int32_t> all_column_ids;
        all_column_ids.resize(params.tablet_schema->num_columns());
        std::iota(all_column_ids.begin(), all_column_ids.end(), 0);
        modified_columns_schema = TabletSchema::create(params.tablet_schema, all_column_ids);
    }

    _auto_increment_partial_update_states[segment_id].init(
            modified_columns_schema, txn_meta.auto_increment_partial_update_column_id(), segment_id);
    _auto_increment_partial_update_states[segment_id].src_rss_rowids.resize(
            _upserts[segment_id]->standalone_pk_column()->size());
    read_column.resize(1);
    read_column[0] = column->clone_empty();
    _auto_increment_partial_update_states[segment_id].write_column = column->clone_empty();

    // use upserts to get rowids in this segment
    RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_rowids_from_pkindex(
            params.tablet->id(), _base_versions[segment_id], _upserts[segment_id]->standalone_pk_column(),
            &(_auto_increment_partial_update_states[segment_id].src_rss_rowids), need_lock));

    // A cross-published child receives its siblings' rows too, and resolving one can name a rowset the
    // split pruned away, so blank those answers out. A sibling's row then looks like a row with no old
    // value, and it must KEEP looking like one: every such row gets its own slot in the idxes remap
    // below, and the values filling those slots are fetched per entry of `rowids` -- from this rowset's
    // own segment, which is always readable. Dropping siblings from `rowids` here would leave the remap
    // pointing past the end of the fetched column. What a sibling's row must not reach is the delete
    // decision further down, which is derived from `rowids` and erases keys.
    const Filter& owned = _upserts[segment_id]->standalone_owned();
    mask_unowned_rowids(owned, &_auto_increment_partial_update_states[segment_id].src_rss_rowids);

    std::vector<uint32_t> rowids;
    uint32_t n = _auto_increment_partial_update_states[segment_id].src_rss_rowids.size();
    for (uint32_t j = 0; j < n; j++) {
        uint64_t v = _auto_increment_partial_update_states[segment_id].src_rss_rowids[j];
        uint32_t rssid = v >> 32;
        if (rssid == (uint32_t)-1) {
            rowids.emplace_back(j);
        }
    }
    std::swap(_auto_increment_partial_update_states[segment_id].rowids, rowids);

    size_t new_rows = 0;
    std::vector<uint32_t> idxes;
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    plan_read_by_rssid(_auto_increment_partial_update_states[segment_id].src_rss_rowids, &new_rows, &rowids_by_rssid,
                       &idxes);

    if (new_rows == n) {
        _auto_increment_partial_update_states[segment_id].skip_rewrite = true;
    }

    if (new_rows > 0) {
        uint32_t last = idxes.size() - new_rows;
        for (unsigned int& idx : idxes) {
            if (idx != 0) {
                --idx;
            } else {
                idx = last;
                ++last;
            }
        }
    }

    RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_column_values(
            params, column_id, new_rows > 0, rowids_by_rssid, &read_column, &_column_to_expr_value,
            &_auto_increment_partial_update_states[segment_id]));

    TRY_CATCH_BAD_ALLOC(_auto_increment_partial_update_states[segment_id].write_column->append_selective(
            *read_column[0], idxes.data(), 0, idxes.size()));
    _memory_usage += _auto_increment_partial_update_states[segment_id].write_column->memory_usage();
    /*
        * Suppose we have auto increment ids for the rows which are not exist in the previous version.
        * The ids are allocated by system for partial update in this case. It is impossible that the ids
        * contain 0 in the normal case. But if the delete-partial update conflict happen with the previous transaction,
        * it is possible that the ids contain 0 in current transaction. So if we detect the 0, we should handle
        * this conflict case with deleting the row directly. This mechanism will cause some potential side effects as follow:
        *
        * 1. If the delete-partial update conflict happen, partial update operation maybe lost.
        * 2. If it is the streamload combine with the delete and partial update ops and manipulate on a row which has existed
        *    in the previous version, all the partial update ops after delete ops maybe lost for this row if they contained in
        *    different segment file.
        *
        * Writers now give every row an id, so a 0 here comes only from a transaction log written by a node without that
        * change. Keep this branch while such nodes can still be in a cluster.
        */
    _auto_increment_delete_pks[segment_id].reset();
    _auto_increment_delete_pks[segment_id] = _upserts[segment_id]->standalone_pk_column()->clone_empty();
    std::vector<uint32_t> delete_idxes;
    const int64* data = nullptr;
    RawDataVisitor visitor;
    RETURN_IF_ERROR(_auto_increment_partial_update_states[segment_id].write_column->accept(&visitor));
    data = reinterpret_cast<const int64*>(visitor.result());

    // just check the rows which are not exist in the previous version
    // because the rows exist in the previous version may contain 0 which are specified by the user
    for (unsigned int row_idx : _auto_increment_partial_update_states[segment_id].rowids) {
        if (!owned.empty() && owned[row_idx] == 0) {
            // A sibling's row only looks like a new row because its lookup was masked. Erasing its key
            // is what #77744 had to clip out of a cross-published del file: the key is not this child's,
            // and its location resolves against sstables inherited from the parent.
            continue;
        }
        if (data[row_idx] == 0) {
            delete_idxes.emplace_back(row_idx);
        }
    }

    if (delete_idxes.size() != 0) {
        TRY_CATCH_BAD_ALLOC(_auto_increment_delete_pks[segment_id]->append_selective(
                *(_upserts[segment_id]->standalone_pk_column()), delete_idxes.data(), 0, delete_idxes.size()));
        _memory_usage += _auto_increment_delete_pks[segment_id]->memory_usage();
    }
    return Status::OK();
}

Status RowsetUpdateState::_prepare_partial_update_states(uint32_t segment_id, const RowsetUpdateStateParams& params,
                                                         bool need_lock) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_prepare_partial_update_states");
    std::vector<ColumnId> read_column_ids = get_read_columns_ids(params.op_write, params.tablet_schema);

    // _column_to_expr_value is already populated by prepare().
    auto read_column_schema = ChunkHelper::convert_schema(params.tablet_schema, read_column_ids);
    // column list that need to read from source segment
    MutableColumns read_columns;
    read_columns.resize(read_column_ids.size());
    _partial_update_states[segment_id].write_columns.resize(read_columns.size());
    const auto& segment_pk_column = _upserts[segment_id]->standalone_pk_column();
    auto& src_rss_rowids = _partial_update_states[segment_id].src_rss_rowids;
    src_rss_rowids.resize(segment_pk_column->size());
    for (uint32_t j = 0; j < read_columns.size(); ++j) {
        auto column = ChunkFactory::column_from_field(*read_column_schema.field(j).get());
        read_columns[j] = column->clone_empty();
        _partial_update_states[segment_id].write_columns[j] = column->clone_empty();
    }

    // use upsert to get rowids for this segment
    RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_rowids_from_pkindex(
            params.tablet->id(), _base_versions[segment_id], segment_pk_column, &src_rss_rowids, need_lock));
    // A cross-published child receives its siblings' rows too. Those are not its rows to merge, and
    // resolving one can name a rowset the split pruned away, so leave them at the "no old row"
    // sentinel -- plan_read_by_rssid turns it into default values, and rewrite_segment then writes a
    // default in the column this write does not carry.
    mask_unowned_rowids(_upserts[segment_id]->standalone_owned(), &src_rss_rowids);

    size_t num_default = 0;
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    vector<uint32_t> idxes;
    plan_read_by_rssid(src_rss_rowids, &num_default, &rowids_by_rssid, &idxes);
    size_t total_rows = src_rss_rowids.size();
    // get column values by rowid, also get default values if needed
    RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_column_values(
            params, read_column_ids, num_default > 0, rowids_by_rssid, &read_columns, &_column_to_expr_value));
    for (size_t col_idx = 0; col_idx < read_column_ids.size(); col_idx++) {
        TRY_CATCH_BAD_ALLOC(_partial_update_states[segment_id].write_columns[col_idx]->append_selective(
                *read_columns[col_idx], idxes.data(), 0, idxes.size()));
        _memory_usage += _partial_update_states[segment_id].write_columns[col_idx]->memory_usage();
    }
    TRACE_COUNTER_INCREMENT("partial_upt_total_rows", total_rows);
    TRACE_COUNTER_INCREMENT("partial_upt_default_rows", num_default);

    return Status::OK();
}

StatusOr<bool> RowsetUpdateState::file_exist(const std::string& full_path) {
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(full_path));
    auto st = fs->path_exists(full_path);
    if (st.ok()) {
        return true;
    } else if (st.is_not_found()) {
        return false;
    } else {
        return st;
    }
}

// The publish iterator hands out an empty ownership mask when it has no row selector, which is every
// publish but a split child's cross publish. Named so the rewrite call site can say "no mask" without
// materializing one per segment.
static const Filter kNoRowSelector;

// The table-level flat JSON config the rewritten segment must be written with. It is read from the
// version-pinned publish metadata, not from TabletManager's metadata cache: a cache miss there would
// silently fall back to the be.conf globals and undo the table's own flat_json properties. Returns
// nullptr for a table that carries no config, which is what SegmentWriter reads as "use the globals".
std::shared_ptr<FlatJsonConfig> publish_flat_json_config(const RowsetUpdateStateParams& params) {
    if (params.metadata == nullptr || !params.metadata->has_flat_json_config()) {
        return nullptr;
    }
    auto config = std::make_shared<FlatJsonConfig>();
    config->update(params.metadata->flat_json_config());
    return config;
}

Status RowsetUpdateState::_rewrite_flexible_segment(uint32_t segment_id, const RowsetUpdateStateParams& params,
                                                    const FileInfo& src,
                                                    const std::shared_ptr<FlatJsonConfig>& flat_json_config,
                                                    const std::vector<ColumnId>& value_column_ids,
                                                    RewriteVectorIndexOptions vector_index_opts,
                                                    SegmentFileInfo* file_info) {
    const auto& txn_meta = params.op_write.txn_meta();
    const size_t num_rows = _upserts[segment_id]->standalone_pk_column()->size();
    // The current value of every value column of each update row (a default for a new key), in the row
    // order of the update file: see get_read_columns_ids().
    MutableColumns& write_columns = _partial_update_states[segment_id].write_columns;
    RETURN_ERROR_IF_FALSE(write_columns.size() == value_column_ids.size(),
                          "flexible partial update: base columns do not match the value columns");
    for (const auto& column : write_columns) {
        // update_rows() below only DCHECKs its destination rowids.
        RETURN_ERROR_IF_FALSE(column != nullptr && column->size() == num_rows,
                              "flexible partial update: base column row count differs from the update rows");
    }

    ASSIGN_OR_RETURN(auto set_ids, _rowset_ptr->read_column_set_ids(static_cast<int>(segment_id)));
    if (set_ids.size() != num_rows) {
        return Status::InternalError(
                fmt::format("flexible partial update: segment {} has {} rows but {} column-set ids", segment_id,
                            num_rows, set_ids.size()));
    }
    std::vector<std::unordered_set<ColumnUID>> column_sets;
    column_sets.reserve(txn_meta.distinct_column_sets_size());
    for (const auto& set_pb : txn_meta.distinct_column_sets()) {
        column_sets.emplace_back(set_pb.column_unique_ids().begin(), set_pb.column_unique_ids().end());
    }
    std::vector<uint8_t> set_used(column_sets.size(), 0);
    for (int16_t set_id : set_ids) {
        if (set_id < 0 || static_cast<size_t>(set_id) >= column_sets.size()) {
            return Status::InternalError(fmt::format("flexible partial update: column-set id {} out of range ({} sets)",
                                                     set_id, column_sets.size()));
        }
        set_used[set_id] = 1;
    }
    // The columns that some row of this segment declares. Every other column of the load carries only
    // placeholders, or is not in the segment at all: the writer writes in a segment only the value columns its
    // rows declare (MemTable::FlexibleColumns).
    std::unordered_set<ColumnUID> declared_uids;
    for (size_t s = 0; s < column_sets.size(); ++s) {
        if (set_used[s]) {
            declared_uids.insert(column_sets[s].begin(), column_sets[s].end());
        }
    }

    // The value columns the update file holds (partial_update_column_unique_ids also lists the key, which
    // every row carries) and some row declares, in schema order, read by the tablet schema's column ids.
    std::unordered_map<ColumnUID, size_t> uid_to_write_pos;
    for (size_t p = 0; p < value_column_ids.size(); ++p) {
        uid_to_write_pos.emplace(params.tablet_schema->column(value_column_ids[p]).unique_id(), p);
    }
    std::unordered_set<ColumnUID> written_uids(txn_meta.partial_update_column_unique_ids().begin(),
                                               txn_meta.partial_update_column_unique_ids().end());
    std::vector<ColumnId> upt_column_ids;
    for (ColumnId cid : value_column_ids) {
        const ColumnUID uid = params.tablet_schema->column(cid).unique_id();
        if (written_uids.count(uid) > 0 && declared_uids.count(uid) > 0) {
            upt_column_ids.push_back(cid);
        }
    }
    if (!upt_column_ids.empty()) {
        Schema upt_schema = ChunkHelper::convert_schema(params.tablet_schema, upt_column_ids);
        OlapReaderStatistics stats;
        ASSIGN_OR_RETURN(auto iter,
                         _rowset_ptr->get_segment_iterator_with_schema(static_cast<int>(segment_id), upt_schema,
                                                                       params.tablet_schema, true, &stats));
        RETURN_ERROR_IF_FALSE(iter != nullptr, "flexible partial update: the update segment has no rows to read");
        DeferOp close_iter([&]() { iter->close(); });
        auto upt_chunk = ChunkFactory::new_chunk(upt_schema, num_rows);
        auto tmp_chunk = ChunkFactory::new_chunk(upt_schema, DEFAULT_CHUNK_SIZE);
        while (true) {
            tmp_chunk->reset();
            auto st = iter->get_next(tmp_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            RETURN_IF_ERROR(st);
            TRY_CATCH_BAD_ALLOC(upt_chunk->append(*tmp_chunk));
        }
        if (upt_chunk->num_rows() != num_rows) {
            return Status::InternalError(fmt::format("flexible partial update: segment {} read {} rows, expected {}",
                                                     segment_id, upt_chunk->num_rows(), num_rows));
        }

        // A cell takes the update file's value only when the row's column set covers the column; every
        // other cell keeps the current value already in write_columns, never the placeholder.
        std::vector<uint32_t> covered_rows;
        covered_rows.reserve(num_rows);
        for (size_t c = 0; c < upt_column_ids.size(); ++c) {
            const ColumnUID uid = params.tablet_schema->column(upt_column_ids[c]).unique_id();
            covered_rows.clear();
            for (uint32_t r = 0; r < num_rows; ++r) {
                if (column_sets[set_ids[r]].count(uid) > 0) {
                    covered_rows.push_back(r);
                }
            }
            if (covered_rows.empty()) {
                continue;
            }
            const auto& upt_col = upt_chunk->get_column_by_index(c);
            auto selected = upt_col->clone_empty();
            TRY_CATCH_BAD_ALLOC(selected->append_selective(*upt_col, covered_rows.data(), 0, covered_rows.size()));
            RETURN_IF_EXCEPTION(write_columns[uid_to_write_pos.at(uid)]->update_rows(*selected, covered_rows.data()));
        }
    }

    // Keys from the update file, every value column from the merge: a complete new segment, without
    // "__cset__" (the tablet schema has no such column).
    return SegmentRewriter::rewrite_full_row_lake(src, file_info, params.tablet_schema, flat_json_config,
                                                  value_column_ids, write_columns, segment_id, params.tablet,
                                                  std::move(vector_index_opts), &file_info->vector_index_ids);
}

Status RowsetUpdateState::rewrite_segment(uint32_t segment_id, int64_t txn_id, const RowsetUpdateStateParams& params,
                                          std::map<int, SegmentFileInfo>* replace_segments,
                                          std::vector<FileMetaPB>* orphan_files) {
    CHECK_MEM_LIMIT("RowsetUpdateState::rewrite_segment");
    TRACE_COUNTER_SCOPE_LATENCY_US("rewrite_segment_latency_us");
    const RowsetMetadata& rowset_meta = params.op_write.rowset();
    auto root_path = params.tablet->metadata_root_location();
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_path));
    std::shared_ptr<TabletSchema> tablet_schema = std::make_shared<TabletSchema>(params.metadata->schema());
    // get rowset schema
    // Whether there is anything to rewrite is exactly "does this rowset hold rows", so ask the shared
    // predicate rather than either count on its own. The rowset counter is apportioned per sibling on
    // a split cross publish, so a row-mode partial update whose segments hold this tablet's rows can
    // arrive with num_rows == 0; returning on it alone would leave the partial segment (only the
    // updated columns) attached without its unmodified columns rewritten in. Merely counting segments
    // is not enough either: a DELETE-only write is also a "partial update" (its write schema is just
    // the primary key columns) and it emits one segment per flush that is empty by construction --
    // the segment exists only to reserve the del file's op_offset. Rewriting those is pointless IO,
    // and fatal once ORDER BY puts value columns into a primary key table's sort key, because the
    // rewrite writes the unmodified (value-only) column set and SegmentWriter::init then demands the
    // whole sort key be present in it.
    if (!params.op_write.has_txn_meta() || params.op_write.rewrite_segments_meta_size() == 0 ||
        !rowset_holds_rows(rowset_meta)) {
        return Status::OK();
    }
    RETURN_ERROR_IF_FALSE(params.op_write.rewrite_segments_meta_size() == rowset_meta.segment_metas_size());
    // currently assume it's a partial update
    const auto& txn_meta = params.op_write.txn_meta();
    std::vector<ColumnId> unmodified_column_ids = get_read_columns_ids(params.op_write, params.tablet_schema);

    bool has_auto_increment_col = false;
    for (uint32_t i = 0; i < params.tablet_schema->num_columns(); i++) {
        if (params.tablet_schema->column(i).is_auto_increment()) {
            has_auto_increment_col = true;
        }
    }
    // Correct the unmodified_column_ids if there is a auto increment column in the schema
    // This is a very special scene which we only partial update the auto increment column itself
    // but not other columns.
    // In this case, txn_meta.partial_update_column_unique_ids() will be always empty and we
    // will get unmodified_column_ids is full schema which is wrong.
    // To solve it, we can simply clear the unmodified_column_ids.
    if (has_auto_increment_col && unmodified_column_ids.size() == params.tablet_schema->num_columns() &&
        !has_partial_update_state(params)) {
        unmodified_column_ids.clear();
    }

    bool need_rename = true;
    const auto& src_seg_meta = rowset_meta.segment_metas(segment_id);
    const auto& src_path = src_seg_meta.filename();
    const auto& dest_path = gen_segment_filename(txn_id);
    DCHECK(src_path != dest_path);

    FileInfo src{.path = params.tablet->segment_location(src_path)};
    if (src_seg_meta.has_size()) {
        src.size = src_seg_meta.size();
    }
    if (src_seg_meta.has_encryption_meta()) {
        src.encryption_meta = src_seg_meta.encryption_meta();
    }
    if (src_seg_meta.has_bundle_file_offset()) {
        src.bundle_file_offset = src_seg_meta.bundle_file_offset();
    }

    // The dest segment is a full rewrite, so mirror the normal lake writer's vector-index
    // handling: sync indexes are built inline at the reader-visible location-provider path;
    // async builds are deferred to the FE-scheduled VectorIndexBuildTask; and the dest segment's
    // vector_index_ids are persisted via the replace FileInfo. Without this the SegmentWriter
    // would fall back to the IndexDescriptor path (unreachable in shared-data, since reads/builds
    // key off the segment-name path) and the dest segment would carry no vector_index_ids,
    // silently dropping the index after publish.
    ASSIGN_OR_RETURN(auto vector_index_opts, resolve_rewrite_vector_index_options(params, dest_path));
    const bool defer_vector_index_build = vector_index_opts.defer_build;

    MutableColumns* rewrite_write_columns = &_partial_update_states[segment_id].write_columns;

    // A cross-published segment carries the siblings' rows as well, and the publish iterator was
    // narrowed to this tablet's, so the columns resolved above cover only those. Hand the mask to the
    // rewrite and let it drop the rest: the output is then an ordinary private segment with no
    // foreign rows, which is what keeps them from having to be masked in a delete vector, withheld
    // by a range at read time, or unshared by a later compaction.
    const Filter& reported_owned =
            _upserts[segment_id] != nullptr ? _upserts[segment_id]->standalone_owned() : kNoRowSelector;

    // An empty mask does NOT mean the iterator emitted the whole segment. A tablet that can turn its
    // range into a rowid window -- a primary-key tablet whose sort key IS its primary key -- gets a
    // NARROWED iterator over a shared post-split segment instead of a mask: it emits only this
    // tablet's slice and reports no mask, because every row it did emit is this tablet's. The
    // copy-and-append rewrite cannot represent that. It copies every row of the source's written
    // columns while appending only the emitted rows' resolved ones, so the two halves disagree on row
    // count and the publish fails identically on every retry:
    //
    //   num rows written 0 is not equal to segment num rows 300
    //
    // Give such a segment an all-owned mask so it takes the owned-only rewrite, which writes exactly
    // the emitted rows and stamps the output's own row count.
    Filter narrowed_owned;
    bool narrowed_emit = false;
    if (reported_owned.empty() && _upserts[segment_id] != nullptr && params.metadata->has_range()) {
        const auto& src_seg_meta = params.op_write.rowset().segment_metas(segment_id);
        size_t source_rows = src_seg_meta.num_rows();
        if (!src_seg_meta.has_num_rows()) {
            // A txn log written by an older BE carries only the deprecated per-segment arrays, whose
            // synthesized segment_metas have no row count. Read it off the file rather than skip the
            // check, or a narrowed publish stalls forever on the mismatch above.
            size_t footer_size_hint = 16 * 1024;
            LakeIOOptions lake_io_opts{.fill_data_cache = false, .buffer_size = -1};
            lake_io_opts.remote_read = ScopedRemoteReadContext::current_or_load();
            ASSIGN_OR_RETURN(auto segment, params.tablet->tablet_mgr()->load_segment(
                                                   src, segment_id, &footer_size_hint, lake_io_opts,
                                                   false /*fill_meta_cache*/, params.tablet_schema));
            source_rows = segment->num_rows();
            TEST_SYNC_POINT_CALLBACK("RowsetUpdateState::rewrite_segment:source_rows_from_file", &source_rows);
        }
        // One byte per emitted row, so a wide segment's mask is worth the repository's
        // allocation-to-Status bridge: a publish worker must get MemoryLimitExceeded back, not an
        // exception unwinding out of it.
        TRY_CATCH_BAD_ALLOC(narrowed_emit =
                                    narrowed_emit_owns_only(_upserts[segment_id]->standalone_pk_column()->size(),
                                                            source_rows, &narrowed_owned));
    }
    const Filter& owned = narrowed_emit ? narrowed_owned : reported_owned;
    const bool filter_unowned_rows = narrowed_emit || !reported_owned.empty();

    auto flat_json_config = publish_flat_json_config(params);
    int64_t t_rewrite_start = MonotonicMillis();
    if (flexible_partial_update_enabled(params.op_write)) {
        // FE keeps flexible loads off range-distributed tables, so this segment holds only this tablet's
        // rows; the masked rewrite below writes every row of it.
        if (filter_unowned_rows) {
            return Status::NotSupported("flexible partial update is not supported on range-distributed tables");
        }
        // FE also rejects tables with an auto-increment column.
        if (has_auto_increment_col) {
            return Status::NotSupported("flexible partial update does not support auto-increment columns");
        }
        if (_upserts[segment_id] == nullptr || _upserts[segment_id]->standalone_pk_column()->size() == 0) {
            // A flush that held only deletes leaves an empty segment; there is no row to merge and the
            // segment stays as it is.
            need_rename = false;
        } else {
            SegmentFileInfo file_info;
            file_info.path = params.tablet->segment_location(dest_path);
            // No table flat JSON config: like the other partial update rewrites here, the new segment follows be.conf.
            RETURN_IF_ERROR(_rewrite_flexible_segment(segment_id, params, src, flat_json_config, unmodified_column_ids,
                                                      std::move(vector_index_opts), &file_info));
            file_info.path = dest_path;
            // Every column goes through a column writer, so a synchronous vector index of the dest has been
            // built inline and nothing is carried over from src, as for rewrite_auto_increment_lake.
            stamp_rewrite_vector_index_owner(params, &file_info);
            (*replace_segments)[segment_id] = file_info;
        }
    } else if (has_auto_increment_partial_update_state(params) &&
               !_auto_increment_partial_update_states[segment_id].skip_rewrite) {
        SegmentFileInfo file_info;
        file_info.path = params.tablet->segment_location(dest_path);
        RETURN_IF_ERROR(SegmentRewriter::rewrite_auto_increment_lake(
                src, &file_info, params.tablet_schema, flat_json_config,
                _auto_increment_partial_update_states[segment_id], unmodified_column_ids,
                has_partial_update_state(params) ? rewrite_write_columns : nullptr, params.tablet,
                std::move(vector_index_opts), &file_info.vector_index_ids, owned,
                _upserts[segment_id] != nullptr ? _upserts[segment_id]->physical_rowid_base() : 0,
                filter_unowned_rows));
        file_info.path = dest_path;
        stamp_rewrite_vector_index_owner(params, &file_info);
        (*replace_segments)[segment_id] = file_info;
    } else if (has_partial_update_state(params)) {
        const FooterPointerPB& partial_rowset_footer = txn_meta.partial_rowset_footers(segment_id);
        SegmentFileInfo file_info;
        file_info.path = params.tablet->segment_location(dest_path);

        if (filter_unowned_rows) {
            RETURN_IF_ERROR(SegmentRewriter::rewrite_partial_update_owned_only(
                    src, &file_info, params.tablet_schema, flat_json_config, unmodified_column_ids,
                    *rewrite_write_columns, owned, _upserts[segment_id]->physical_rowid_base(), segment_id,
                    partial_rowset_footer, {root_path, std::to_string(rowset_meta.id())}, std::move(vector_index_opts),
                    &file_info.vector_index_ids));
        } else {
            RETURN_IF_ERROR(SegmentRewriter::rewrite_partial_update(
                    src, &file_info, params.tablet_schema, flat_json_config, unmodified_column_ids,
                    *rewrite_write_columns, segment_id, partial_rowset_footer,
                    {root_path, std::to_string(rowset_meta.id())}, std::move(vector_index_opts),
                    &file_info.vector_index_ids));
        }
        file_info.path = dest_path;

        // Sync indexes on the *updated* columns are not rebuilt by the rewrite (their data is
        // raw-copied without a column writer); carry the src partial segment's .vi over to the
        // dest segment name instead. Async mode normally needs no carry — the rewrite records the
        // scheduled ids itself — except on the copy-only fast path (no unmodified columns left,
        // reachable when a schema change lands between the partial write and its publish): there
        // the rewrite never sees a SegmentWriter, so carry the src's scheduled ids (async has no
        // .vi file to copy) lest the metadata refresh wipe them.
        if (filter_unowned_rows) {
            // The owned-only rewrites put every column through a column writer, so a synchronous
            // vector index for the dest has already been built over the filtered, renumbered rows and
            // recorded in file_info. Carrying the source's would copy_file OVER that index with one
            // whose row ids address the unfiltered source, and a vector query could then return rows
            // the dest no longer holds.
        } else if (!defer_vector_index_build) {
            RETURN_IF_ERROR(carry_src_segment_vector_indexes(params, src_seg_meta, src_path, dest_path, &file_info));
        } else if (unmodified_column_ids.empty()) {
            // Copy-only async fast path (see the block comment above).
            for (int64_t index_id : src_seg_meta.vector_index_ids()) {
                file_info.vector_index_ids.push_back(index_id);
            }
        }
        stamp_rewrite_vector_index_owner(params, &file_info);
        (*replace_segments)[segment_id] = file_info;
    } else {
        need_rename = false;
    }
    // A filtered rewrite renumbers the rows it keeps, which would invalidate the row ids inside an
    // eager-built primary-key SST that op_write carries -- dropping the unowned entries cannot remap
    // the survivors. The two cannot co-occur: op_write SSTs come only from a spilling load
    // (SpillMemTableSink is the sole write-side caller of try_enable_pk_index_eager_build) and
    // should_enable_load_spill() requires !is_partial_update(), while a rewrite requires
    // rewrite_segments_meta, which only a partial write emits. Assert it rather than leave the
    // reasoning in a comment, because the renumbering below is what makes it load-bearing.
    if (filter_unowned_rows && params.op_write.ssts_size() > 0) {
        return Status::InternalError("an owned-only rewrite cannot renumber rows under an eager-built primary key SST");
    }
    if (filter_unowned_rows && need_rename) {
        // The rewrite dropped the siblings' rows and renumbered what is left from zero. Collapse the
        // iterator onto exactly those rows so it presents an ordinary publish over the new segment --
        // one numbering space, which is what every consumer downstream already expects. Adjusting a
        // base instead cannot work: the output is in OWNED order while the emit order still counts
        // the rows that were dropped.
        RETURN_IF_ERROR(_upserts[segment_id]->collapse_to_owned_rows(owned));
    }
    int64_t t_rewrite_end = MonotonicMillis();
    LOG(INFO) << strings::Substitute(
            "lake apply partial segment tablet:$0 rowset:$1 seg:$2 #column:$3 #rewrite:$4ms [$5 -> $6]",
            params.tablet->id(), rowset_meta.id(), segment_id, unmodified_column_ids.size(),
            t_rewrite_end - t_rewrite_start, src_path, dest_path);

    // rename segment file
    if (need_rename) {
        // after rename, add old segment to orphan files, for gc later.
        FileMetaPB file_meta;
        file_meta.set_name(src_seg_meta.filename());
        // A bundled segment is physically shared with sibling tablets, but its shared-ness is
        // encoded by bundle_file_offset rather than the `shared` flag. The orphan FileMetaPB only
        // carries `shared`, so mirror is_shared_segment() here (shared || has_bundle_file_offset).
        // Otherwise vacuum's collect_garbage_files sees file.shared()==false, routes the orphan to
        // the plain deleter, and deletes the physical bundle file even while a sibling tablet still
        // references it in a live rowset -- wedging that sibling's publish.
        file_meta.set_shared(src_seg_meta.shared() || src_seg_meta.has_bundle_file_offset());
        orphan_files->push_back(std::move(file_meta));
        // A sync .vi built for the replaced src segment is keyed on the src segment name and
        // unreachable after the replace (the dest segment has its own copy); orphan it too. In
        // async mode the src ids only marked a scheduled build — no .vi file ever existed.
        if (!defer_vector_index_build) {
            // The replaced src .vi was named by the src segment's owner tablet id. Carry the src's
            // shared flag (like the segment orphan above) so a split-shared .vi still referenced by
            // sibling tablets is routed through the shared-file deleter and delayed, not deleted.
            for (int64_t index_id : src_seg_meta.vector_index_ids()) {
                FileMetaPB vi_meta;
                vi_meta.set_name(gen_vector_index_filename_for_segment(src_seg_meta, index_id));
                if (src_seg_meta.has_shared()) {
                    vi_meta.set_shared(src_seg_meta.shared());
                }
                orphan_files->push_back(std::move(vi_meta));
            }
        }
    }
    TRACE("end rewrite segment");
    return Status::OK();
}

Status RowsetUpdateState::_resolve_conflict(uint32_t segment_id, const RowsetUpdateStateParams& params,
                                            int64_t base_version) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_resolve_conflict");
    // There are two cases that we must resolve conflict here:
    // 1. Current transaction's base version isn't equal latest base version, which means that conflict happens.
    // 2. We use batch publish here. This transaction may conflict with a transaction in the same batch.
    if (base_version == _base_versions[segment_id] && base_version + 1 == params.metadata->version()) {
        return Status::OK();
    }
    _base_versions[segment_id] = base_version;
    TRACE_COUNTER_SCOPE_LATENCY_US("resolve_conflict_latency_us");
    // skip resolve conflict when not partial update happen.
    if (!params.op_write.has_txn_meta() || params.op_write.rowset().segment_metas_size() == 0) {
        return Status::OK();
    }

    // use upserts to get rowids in this segment
    std::vector<uint64_t> new_rss_rowids(_upserts[segment_id]->standalone_pk_column()->size());
    RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_rowids_from_pkindex(
            params.tablet->id(), _base_versions[segment_id], _upserts[segment_id]->standalone_pk_column(),
            &new_rss_rowids, false));

    size_t total_conflicts = 0;
    std::shared_ptr<TabletSchema> tablet_schema = std::make_shared<TabletSchema>(params.metadata->schema());
    std::vector<ColumnId> read_column_ids = get_read_columns_ids(params.op_write, params.tablet_schema);
    // get rss_rowids to identify conflict exist or not
    int64_t t_start = MonotonicMillis();

    // reslove normal partial update
    if (has_partial_update_state(params)) {
        RETURN_IF_ERROR(
                _resolve_conflict_partial_update(params, new_rss_rowids, read_column_ids, segment_id, total_conflicts));
    }

    // reslove auto increment
    if (has_auto_increment_partial_update_state(params)) {
        RETURN_IF_ERROR(_resolve_conflict_auto_increment(params, new_rss_rowids, segment_id, total_conflicts));
    }
    int64_t t_end = MonotonicMillis();
    LOG(INFO) << strings::Substitute(
            "lake resolve_conflict tablet:$0 base_version:$1 #conflict-row:$2 "
            "#column:$3 time:$4ms",
            params.tablet->id(), _base_versions[segment_id], total_conflicts, read_column_ids.size(), t_end - t_start);

    return Status::OK();
}

Status RowsetUpdateState::_resolve_conflict_partial_update(const RowsetUpdateStateParams& params,
                                                           const std::vector<uint64_t>& new_rss_rowids,
                                                           std::vector<uint32_t>& read_column_ids, uint32_t segment_id,
                                                           size_t& total_conflicts) {
    uint32_t num_rows = new_rss_rowids.size();
    std::vector<uint32_t> conflict_idxes;
    std::vector<uint64_t> conflict_rowids;
    DCHECK_EQ(num_rows, _partial_update_states[segment_id].src_rss_rowids.size());
    // A cross-published child holds its siblings' rows too. Their old values were never read (the first
    // lookup was masked, so they sit at the "no old row" sentinel and the rewrite fills a default), so
    // there is nothing to re-read for them here either -- and re-reading would resolve against sstables
    // inherited from the parent, whose location can name a rowset the split pruned away.
    const Filter& owned = _upserts[segment_id]->standalone_owned();
    for (size_t i = 0; i < new_rss_rowids.size(); ++i) {
        if (!owned.empty() && owned[i] == 0) {
            continue;
        }
        uint64_t new_rss_rowid = new_rss_rowids[i];
        uint32_t new_rssid = new_rss_rowid >> 32;
        uint64_t rss_rowid = _partial_update_states[segment_id].src_rss_rowids[i];
        uint32_t rssid = rss_rowid >> 32;

        if (rssid != new_rssid) {
            conflict_idxes.emplace_back(i);
            conflict_rowids.emplace_back(new_rss_rowid);
        }
    }
    if (!conflict_idxes.empty()) {
        total_conflicts += conflict_idxes.size();
        MutableColumns read_columns;
        read_columns.resize(_partial_update_states[segment_id].write_columns.size());
        for (uint32_t i = 0; i < read_columns.size(); ++i) {
            read_columns[i] = _partial_update_states[segment_id].write_columns[i]->clone_empty();
        }
        size_t num_default = 0;
        std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
        std::vector<uint32_t> read_idxes;
        plan_read_by_rssid(conflict_rowids, &num_default, &rowids_by_rssid, &read_idxes);
        DCHECK_EQ(conflict_idxes.size(), read_idxes.size());
        RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_column_values(
                params, read_column_ids, num_default > 0, rowids_by_rssid, &read_columns, &_column_to_expr_value));

        for (size_t col_idx = 0; col_idx < read_column_ids.size(); col_idx++) {
            MutableColumnPtr new_write_column =
                    _partial_update_states[segment_id].write_columns[col_idx]->clone_empty();
            TRY_CATCH_BAD_ALLOC(new_write_column->append_selective(*read_columns[col_idx], read_idxes.data(), 0,
                                                                   read_idxes.size()));
            RETURN_IF_EXCEPTION(_partial_update_states[segment_id].write_columns[col_idx]->update_rows(
                    *new_write_column, conflict_idxes.data()));
        }
    }

    return Status::OK();
}

// NOT cross-publish aware beyond the erase guard at the end: |new_rss_rowids| arrives unmasked, so a
// sibling's row that this child's inherited sstables still answer for is re-read from its old location,
// which the split may have pruned from this child. Masking it here is not enough -- this function
// rebuilds `rowids` from every sentinel entry in the whole vector while its idxes remap is derived from
// the conflicting rows alone, so the two have different bases and widening one silently misaligns the
// fetched column. Whatever relaxes ORDER BY on a range-distributed primary-key table owes this path a
// rework with tests; until then the mask is all ones here, because the publish iterator is narrowed by
// the tablet range (see CrossPublishRowSelector).
Status RowsetUpdateState::_resolve_conflict_auto_increment(const RowsetUpdateStateParams& params,
                                                           const std::vector<uint64_t>& new_rss_rowids,
                                                           uint32_t segment_id, size_t& total_conflicts) {
    uint32_t num_rows = new_rss_rowids.size();
    const Filter& owned = _upserts[segment_id]->standalone_owned();
    std::vector<uint32_t> conflict_idxes;
    std::vector<uint64_t> conflict_rowids;
    DCHECK_EQ(num_rows, _auto_increment_partial_update_states[segment_id].src_rss_rowids.size());
    for (size_t i = 0; i < new_rss_rowids.size(); ++i) {
        uint64_t new_rss_rowid = new_rss_rowids[i];
        uint32_t new_rssid = new_rss_rowid >> 32;
        uint64_t rss_rowid = _auto_increment_partial_update_states[segment_id].src_rss_rowids[i];
        uint32_t rssid = rss_rowid >> 32;

        if (rssid != new_rssid) {
            conflict_idxes.emplace_back(i);
            conflict_rowids.emplace_back(new_rss_rowid);
        }
    }
    if (!conflict_idxes.empty()) {
        total_conflicts += conflict_idxes.size();
        // in conflict case, rewrite segment must be needed
        _auto_increment_partial_update_states[segment_id].skip_rewrite = false;
        _auto_increment_partial_update_states[segment_id].src_rss_rowids = new_rss_rowids;

        std::vector<uint32_t> rowids;
        uint32_t n = _auto_increment_partial_update_states[segment_id].src_rss_rowids.size();
        for (uint32_t j = 0; j < n; j++) {
            uint64_t v = _auto_increment_partial_update_states[segment_id].src_rss_rowids[j];
            uint32_t rssid = v >> 32;
            if (rssid == (uint32_t)-1) {
                rowids.emplace_back(j);
            }
        }
        std::swap(_auto_increment_partial_update_states[segment_id].rowids, rowids);

        size_t new_rows = 0;
        std::vector<uint32_t> idxes;
        std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
        plan_read_by_rssid(conflict_rowids, &new_rows, &rowids_by_rssid, &idxes);

        if (new_rows > 0) {
            uint32_t last = idxes.size() - new_rows;
            for (unsigned int& idx : idxes) {
                if (idx != 0) {
                    --idx;
                } else {
                    idx = last;
                    ++last;
                }
            }
        }

        uint32_t auto_increment_column_id = 0;
        for (int i = 0; i < params.tablet_schema->num_columns(); ++i) {
            if (params.tablet_schema->column(i).is_auto_increment()) {
                auto_increment_column_id = i;
                break;
            }
        }
        std::vector<uint32_t> column_id{auto_increment_column_id};
        MutableColumns auto_increment_read_column;
        auto_increment_read_column.resize(1);
        auto_increment_read_column[0] = _auto_increment_partial_update_states[segment_id].write_column->clone_empty();
        RETURN_IF_ERROR(params.tablet->primary_key_mgr()->get_column_values(
                params, column_id, new_rows > 0, rowids_by_rssid, &auto_increment_read_column, &_column_to_expr_value,
                &_auto_increment_partial_update_states[segment_id]));

        MutableColumnPtr new_write_column =
                _auto_increment_partial_update_states[segment_id].write_column->clone_empty();
        TRY_CATCH_BAD_ALLOC(
                new_write_column->append_selective(*auto_increment_read_column[0], idxes.data(), 0, idxes.size()));
        RETURN_IF_EXCEPTION(_auto_increment_partial_update_states[segment_id].write_column->update_rows(
                *new_write_column, conflict_idxes.data()));

        // reslove delete-partial update conflict base on latest column values
        _auto_increment_delete_pks[segment_id].reset();
        _auto_increment_delete_pks[segment_id] = _upserts[segment_id]->standalone_pk_column()->clone_empty();
        std::vector<uint32_t> delete_idxes;
        const int64* data = nullptr;
        RawDataVisitor visitor;
        RETURN_IF_ERROR(_auto_increment_partial_update_states[segment_id].write_column->accept(&visitor));
        data = reinterpret_cast<const int64*>(visitor.result());

        // just check the rows which are not exist in the previous version
        // because the rows exist in the previous version may contain 0 which are specified by the user
        for (unsigned int row_idx : _auto_increment_partial_update_states[segment_id].rowids) {
            if (!owned.empty() && owned[row_idx] == 0) {
                // Not this child's key to erase -- see the same guard in
                // _prepare_auto_increment_partial_update_states.
                continue;
            }
            if (data[row_idx] == 0) {
                delete_idxes.emplace_back(row_idx);
            }
        }

        if (delete_idxes.size() != 0) {
            TRY_CATCH_BAD_ALLOC(_auto_increment_delete_pks[segment_id]->append_selective(
                    *(_upserts[segment_id]->standalone_pk_column()), delete_idxes.data(), 0, delete_idxes.size()));
        }
    }
    return Status::OK();
}

void RowsetUpdateState::release_segment(uint32_t segment_id) {
    _memory_usage -= _upserts[segment_id] ? _upserts[segment_id]->memory_usage() : 0;
    _upserts[segment_id].reset();
    _memory_usage -= _partial_update_states[segment_id].memory_usage();
    _partial_update_states[segment_id].reset();
    _memory_usage -= _auto_increment_partial_update_states[segment_id].memory_usage();
    _auto_increment_partial_update_states[segment_id].reset();
    _memory_usage -=
            _auto_increment_delete_pks[segment_id] ? _auto_increment_delete_pks[segment_id]->memory_usage() : 0;
    _auto_increment_delete_pks[segment_id].reset();
}

void RowsetUpdateState::release_segment_partial_state(uint32_t segment_id) {
    // Release write_columns and auto-increment partial state used only by rewrite_segment.
    // Keep _upserts and _auto_increment_delete_pks for Phase 2 (_do_update + index.erase).
    _memory_usage -= _partial_update_states[segment_id].memory_usage();
    _partial_update_states[segment_id].reset();
    _memory_usage -= _auto_increment_partial_update_states[segment_id].memory_usage();
    _auto_increment_partial_update_states[segment_id].reset();
}

Status RowsetUpdateState::prepare(const RowsetUpdateStateParams& params) {
    // Initialize shared state: rowset, per-segment vectors, segment iterators, column expr values.
    // Must be called once on the main thread before any load_segment call.
    if (_rowset_ptr == nullptr) {
        _rowset_meta_ptr = std::make_unique<const RowsetMetadata>(params.op_write.rowset());
        _rowset_ptr = std::make_unique<Rowset>(params.tablet->tablet_mgr(), params.tablet->id(), _rowset_meta_ptr.get(),
                                               -1 /*unused*/, params.tablet_schema);
    }
    if (_upserts.size() != _rowset_ptr->num_segments()) {
        TRY_CATCH_BAD_ALLOC({
            _upserts.resize(_rowset_ptr->num_segments());
            _base_versions.resize(_rowset_ptr->num_segments());
            _partial_update_states.resize(_rowset_ptr->num_segments());
            _auto_increment_partial_update_states.resize(_rowset_ptr->num_segments());
            _auto_increment_delete_pks.resize(_rowset_ptr->num_segments());
        });
    }
    if (_segment_iters.empty()) {
        vector<uint32_t> pk_columns;
        pk_columns.reserve(params.tablet_schema->num_key_columns());
        for (size_t i = 0; i < params.tablet_schema->num_key_columns(); i++) {
            pk_columns.push_back((uint32_t)i);
        }
        _pkey_schema = ChunkHelper::convert_schema(params.tablet_schema, pk_columns);
        // Only a SPLIT child's cross publish gets one; it is nullptr on every ordinary publish and
        // costs nothing there. Built once per rowset and reused by every segment's iterator, which
        // is what lets it hold its encode buffer across chunks.
        ASSIGN_OR_RETURN(_row_selector, CrossPublishRowSelector::create_if_needed(
                                                *params.metadata, params.tablet_schema, params.op_write.rowset()));
        ASSIGN_OR_RETURN(_segment_iters, _rowset_ptr->get_each_segment_iterator(_pkey_schema, false, &_stats,
                                                                                get_pk_vector_chunk_size()));
    }
    if (_column_to_expr_value.empty() && params.op_write.has_txn_meta()) {
        for (auto& entry : params.op_write.txn_meta().column_to_expr_value()) {
            _column_to_expr_value.insert({entry.first, entry.second});
        }
    }
    return Status::OK();
}

// Drop the delete keys that fall outside this tablet's key range.
//
// A del file is cross-published verbatim to every SPLIT child: each child reads the SAME parent del
// file and erases every key in it from its OWN primary index. The upsert side does not have this
// problem because it is clipped at read time -- convert_txn_log_for_splitting stamps this tablet's
// range onto op_write.rowset, and get_each_segment_iterator turns it into
// SegmentReadOptions::tablet_range, which _apply_tablet_range resolves to a rowid range via the short
// key index so out-of-range rows are never even read. Where that resolution is impossible -- a
// primary-key tablet ordered by a separate sort key, whose range describes no rowid interval --
// CrossPublishRowSelector answers per row instead; see cross_publish_context.h. A del file is a flat
// serialized PK column with no index and no guaranteed key order, so it gets neither: it is clipped
// against the range directly, here.
//
// Erasing a key it does not own is not merely wasted work: the child's primary index still carries
// the ancestor entries inherited through its shared sstables (the tablet-range gate on those runs
// only in the index compaction manager's merge, i.e. at sstable compaction time), so the lookup can
// SUCCEED and hand back a location in a rowset the split pruned away from this child. That rssid
// then reaches MetaFileBuilder::update_num_del_stat, which finds no such rowset and fails the
// publish with "unexpected segment id: <rssid> tablet id: <child>" -- permanently, since the load
// txn is retried forever and the SPLIT job's CLEANING waits on it.
//
// Dropping them is correct, not just safe: a key outside this tablet's range belongs to a sibling by
// definition, the same del file is cross-published to that sibling, and the sibling erases it from
// its own index. Each child erasing only its own slice is exactly what the upsert side already does.
//
// Costs nothing extra in I/O: the caller has already read and decoded the whole del file, so this is
// one pass over an in-memory column. Byte comparison is valid because create_sst_seek_range_from
// encodes the bounds with the same PrimaryKeyEncoder and pkey_schema used to materialize this column,
// and requires PK_ENCODING_TYPE_V2 (big-endian, order preserving) for range-distribution tables.
static Status clip_deletes_to_tablet_range(const RowsetUpdateStateParams& params, Column* deletes) {
    // No tablet range at all => not a range-distribution tablet, nothing to clip against.
    if (!params.metadata->has_range() || deletes->empty()) {
        return Status::OK();
    }
    ASSIGN_OR_RETURN(auto seek_range,
                     TabletRangeHelper::create_sst_seek_range_from(params.metadata->range(), params.tablet_schema));
    // Both bounds empty means (-inf, +inf): every key belongs here. Mirrors SeekRange::all_range()'s
    // short-circuit in SegmentIterator::_apply_tablet_range.
    if (seek_range.seek_key.empty() && seek_range.stop_key.empty()) {
        return Status::OK();
    }

    // Resolve a per-key accessor WITHOUT materializing a Slice array. Building one (e.g. via
    // PrimaryIndex::build_persistent_keys) would cost ~16 bytes per key on top of the already-resident
    // decoded column -- ~160 MB for a 10M-key delete -- and would not be counted in _memory_usage. That
    // is worst exactly on the large-delete path, whose prebuilt tombstone sstable exists to bound
    // publish memory in the first place.
    const size_t num_keys = deletes->size();
    const Column* data_column = ColumnHelper::get_data_column(deletes);
    const BinaryColumn* binary_column = nullptr;
    const uint8_t* fixed_width_data = nullptr;
    size_t fixed_width_key_size = 0;
    if (data_column->is_binary()) {
        binary_column = down_cast<const BinaryColumn*>(data_column);
    } else {
        // A non-binary PK column is fixed width: keys sit back to back, type_size() bytes each.
        RawDataVisitor visitor;
        RETURN_IF_ERROR(data_column->accept(&visitor));
        fixed_width_data = visitor.result();
        fixed_width_key_size = data_column->type_size();
    }
    auto key_at = [&](size_t i) -> Slice {
        if (binary_column != nullptr) {
            return binary_column->get_slice(i);
        }
        return Slice(fixed_width_data + i * fixed_width_key_size, fixed_width_key_size);
    };

    // The selection buffer is allocated lazily, on the first out-of-range key. A tablet whose del file
    // is entirely inside its own range -- every non-split tablet, and any child that owns all the keys
    // it was handed -- therefore pays no allocation at all, only the comparisons.
    Filter selection;
    size_t num_dropped = 0;
    for (size_t i = 0; i < num_keys; i++) {
        const Slice key = key_at(i);
        // [seek_key, stop_key): lower inclusive, upper exclusive (see SstSeekRange).
        if (seek_range.contains(key)) {
            continue;
        }
        if (selection.empty()) {
            selection.assign(num_keys, 1);
        }
        selection[i] = 0;
        ++num_dropped;
    }
    if (num_dropped == 0) {
        // Nothing to drop: no selection buffer was ever allocated, and the column is untouched.
        return Status::OK();
    }
    deletes->filter(selection);
    VLOG(2) << "clip_deletes_to_tablet_range tablet:" << params.metadata->id() << " dropped " << num_dropped << " of "
            << num_keys << " delete keys";
    return Status::OK();
}

Status RowsetUpdateState::load_delete(uint32_t del_id, const RowsetUpdateStateParams& params) {
    CHECK_MEM_LIMIT("RowsetUpdateState::load_delete");
    // always one file for now.
    TRACE_COUNTER_SCOPE_LATENCY_US("load_delete_us");
    _deletes.resize(params.op_write.dels_meta_size());
    if (_deletes[del_id] != nullptr) {
        // Already load.
        return Status::OK();
    }
    vector<uint32_t> pk_columns;
    pk_columns.reserve(params.tablet_schema->num_key_columns());
    for (size_t i = 0; i < params.tablet_schema->num_key_columns(); i++) {
        pk_columns.push_back((uint32_t)i);
    }
    Schema pkey_schema = ChunkHelper::convert_schema(params.tablet_schema, pk_columns);
    MutableColumnPtr pk_column;
    ASSIGN_OR_RETURN(auto pk_encoding_type, params.tablet_schema->primary_key_encoding_type_or_error());
    RETURN_IF_ERROR(PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, pk_encoding_type));

    auto root_path = params.tablet->metadata_root_location();
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_path));
    const auto& del_meta = params.op_write.dels_meta(del_id);
    const std::string& path = del_meta.name();
    RandomAccessFileOptions opts;
    opts.remote_read = ScopedRemoteReadContext::current_or_load();
    if (del_meta.has_encryption_meta()) {
        // When upgrade from old version, `encryption_meta` could be empty.
        auto& meta = del_meta.encryption_meta();
        if (!meta.empty()) {
            ASSIGN_OR_RETURN(auto info, KeyCache::instance().unwrap_encryption_meta(meta));
            opts.encryption_info = std::move(info);
        }
    }
    ASSIGN_OR_RETURN(auto read_file, fs->new_random_access_file(opts, params.tablet->del_location(path)));
    // Verify before decoding: a corrupt del file that still deserializes cleanly would erase the
    // wrong primary keys. Drops the local data cache and re-reads once on a checksum mismatch.
    ASSIGN_OR_RETURN(auto read_buffer, read_and_verify_del_file(read_file.get(), del_meta, params.tablet->id()));
    auto col = pk_column->clone();
    using Serd = serde::ColumnArraySerde;
    const auto* begin = reinterpret_cast<const uint8_t*>(read_buffer.data());
    const auto* end = begin + read_buffer.size();
    RETURN_IF_ERROR(Serd::deserialize(begin, end, col.get()));
    // Clip before accounting memory, so a heavily-pruned SPLIT child only holds its own slice of the
    // parent's del file rather than the whole thing.
    RETURN_IF_ERROR(clip_deletes_to_tablet_range(params, col.get()));
    _memory_usage += col->memory_usage();
    _deletes[del_id] = std::move(col);
    TRACE("end read $0-th deletes files", del_id);
    return Status::OK();
}

void RowsetUpdateState::release_delete(uint32_t del_id) {
    _memory_usage -= _deletes[del_id] ? _deletes[del_id]->memory_usage() : 0;
    _deletes[del_id].reset();
}

const MutableColumnPtr& RowsetUpdateState::auto_increment_deletes(uint32_t segment_id) const {
    return _auto_increment_delete_pks[segment_id];
}

std::string RowsetUpdateState::to_string() const {
    return strings::Substitute("RowsetUpdateState tablet:$0", _tablet_id);
}

} // namespace starrocks::lake
