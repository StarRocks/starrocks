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

#include "base/debug/trace.h"
#include "base/phmap/phmap.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/raw_data_visitor.h"
#include "column/serde/column_array_serde.h"
#include "common/config_primary_key_fwd.h"
#include "common/stack_util.h"
#include "common/tracer.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gutil/strings/substitute.h"
#include "platform/key_cache.h"
#include "runtime/current_thread.h"
#include "storage/chunk_helper.h"
#include "storage/pk_vector_chunk_size.h"
#include "storage/row_store_encoder_factory.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/segment_rewriter.h"
#include "storage/tablet.h"
#include "storage_primitive/primary_key_encoder.h"

namespace starrocks {

RowsetUpdateState::RowsetUpdateState() = default;

RowsetUpdateState::~RowsetUpdateState() {
    if (!_status.ok()) {
        LOG(WARNING) << "bad RowsetUpdateState released tablet:" << _tablet_id;
    }
}

Status RowsetUpdateState::load(Tablet* tablet, Rowset* rowset) {
    if (UNLIKELY(!_status.ok())) {
        return _status;
    }
    std::call_once(_load_once_flag, [&] {
        _tablet = tablet;
        _rowset = rowset;
        _rowset_guard.emplace(rowset->shared_from_this());
        _tablet_id = tablet->tablet_id();
        _status = _do_load();
        if (!_status.ok() && !_status.is_mem_limit_exceeded() && !_status.is_time_out()) {
            LOG(WARNING) << "load RowsetUpdateState error: " << _status << " tablet:" << _tablet_id << " stack:\n"
                         << get_stack_trace();
        }
        if (_status.is_mem_limit_exceeded()) {
            LOG(WARNING) << CurrentThread::mem_tracker()->debug_string();
        }
    });
    // This cached state is pinned to the (tablet, rowset) captured on the first load;
    // reusing the same instance for a different one would leave the member pointers stale.
    DCHECK_EQ(_tablet, tablet);
    DCHECK_EQ(_rowset, rowset);
    return _status;
}

Status RowsetUpdateState::_load_deletes(uint32_t idx, Column* pk_column) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_load_deletes");
    DCHECK(_deletes.size() >= idx);
    // always one file for now.
    if (_deletes.size() == 0) {
        _deletes.resize(_rowset->num_delete_files());
    }
    if (_deletes.size() == 0 || _deletes[idx] != nullptr) {
        return Status::OK();
    }

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(_rowset->rowset_path()));
    auto path = Rowset::segment_del_file_path(_rowset->rowset_path(), _rowset->rowset_id(), idx);
    RandomAccessFileOptions opts;
    auto& encryption_meta = _rowset->rowset_meta()->get_delfile_encryption_meta(idx);
    if (!encryption_meta.empty()) {
        ASSIGN_OR_RETURN(opts.encryption_info, KeyCache::instance().unwrap_encryption_meta(encryption_meta));
    }
    ASSIGN_OR_RETURN(auto read_file, fs->new_random_access_file(opts, path));
    ASSIGN_OR_RETURN(auto file_size, read_file->get_size());
    std::vector<uint8_t> read_buffer;
    TRY_CATCH_BAD_ALLOC(read_buffer.resize(file_size));
    RETURN_IF_ERROR(read_file->read_at_fully(0, read_buffer.data(), read_buffer.size()));
    auto col = pk_column->clone();
    const auto* end = read_buffer.data() + read_buffer.size();
    RETURN_IF_ERROR(serde::ColumnArraySerde::deserialize(read_buffer.data(), end, col.get()));
    _memory_usage += col != nullptr ? col->memory_usage() : 0;
    _deletes[idx] = std::move(col);
    return Status::OK();
}

Status RowsetUpdateState::_load_upserts(uint32_t idx, Column* pk_column) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_load_upserts");
    DCHECK(_upserts.size() >= idx);
    if (_upserts.size() == 0) {
        _upserts.resize(_rowset->num_segments());
    }
    if (_upserts.size() == 0 || _upserts[idx] != nullptr) {
        return Status::OK();
    }

    const auto& schema = _rowset->schema();
    vector<uint32_t> pk_columns;
    pk_columns.reserve(schema->num_key_columns());
    for (size_t i = 0; i < schema->num_key_columns(); i++) {
        pk_columns.push_back((uint32_t)i);
    }
    Schema pkey_schema = ChunkHelper::convert_schema(schema, pk_columns);
    auto itr = _segment_iters[idx].get();

    // only hold pkey, so can use larger chunk size
    ChunkUniquePtr chunk_shared_ptr;
    TRY_CATCH_BAD_ALLOC(chunk_shared_ptr = ChunkFactory::new_chunk(pkey_schema, get_pk_vector_chunk_size()));
    auto chunk = chunk_shared_ptr.get();
    auto& dest = _upserts[idx];
    auto col = pk_column->clone();
    if (itr != nullptr) {
        auto num_rows = _rowset->segments()[idx]->num_rows();
        col->reserve(num_rows);
        while (true) {
            chunk->reset();
            auto st = itr->get_next(chunk);
            if (st.is_end_of_file()) {
                break;
            } else if (!st.ok()) {
                return st;
            } else {
                TRY_CATCH_BAD_ALLOC(PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, chunk->num_rows(), col.get(),
                                                              PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
            }
        }
        RETURN_ERROR_IF_FALSE(col->size() == num_rows, "read segment: iter rows != num rows");
        itr->close();
    }
    dest = std::move(col);
    _memory_usage += dest != nullptr ? dest->memory_usage() : 0;

    return Status::OK();
}

Status RowsetUpdateState::_do_load() {
    TRACE_COUNTER_SCOPE_LATENCY_US("rowset_update_state_load");
    CHECK_MEM_LIMIT("RowsetUpdateState::_do_load");
    auto span = Tracer::Instance().start_trace_txn_tablet("rowset_update_state_load", _rowset->txn_id(),
                                                          _tablet->tablet_id());
    _tablet_id = _tablet->tablet_id();
    const auto& schema = _rowset->schema();
    vector<uint32_t> pk_columns;
    pk_columns.reserve(schema->num_key_columns());
    for (size_t i = 0; i < schema->num_key_columns(); i++) {
        pk_columns.push_back((uint32_t)i);
    }
    Schema pkey_schema = ChunkHelper::convert_schema(schema, pk_columns);
    auto res = _rowset->get_segment_iterators2(pkey_schema, schema, MetaLoadMode::NONE, 0, &_segment_iters_stats,
                                               get_pk_vector_chunk_size());
    if (!res.ok()) {
        return res.status();
    }
    _segment_iters.swap(res.value());
    RETURN_ERROR_IF_FALSE(_segment_iters.size() == _rowset->num_segments(), "segment iters size != num_segments");
    MutableColumnPtr pk_column;
    RETURN_IF_ERROR(
            PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
    // if rowset is partial rowset, we need to load rowset totally because we don't support load multiple load
    // for partial update so far
    bool ignore_mem_limit =
            _rowset->rowset_meta()->get_meta_pb_without_schema().has_txn_meta() && _rowset->num_segments() != 0;

    if (ignore_mem_limit) {
        for (size_t i = 0; i < _rowset->num_delete_files(); i++) {
            RETURN_IF_ERROR(_load_deletes(i, pk_column.get()));
        }
        for (size_t i = 0; i < _rowset->num_segments(); i++) {
            RETURN_IF_ERROR(_load_upserts(i, pk_column.get()));
        }
    } else {
        RETURN_IF_ERROR(_load_deletes(0, pk_column.get()));
        RETURN_IF_ERROR(_load_upserts(0, pk_column.get()));
    }

    if (!_check_partial_update()) {
        return Status::OK();
    }

    return _prepare_partial_update_states(0, true, _tablet->tablet_schema());
}

Status RowsetUpdateState::load_deletes(uint32_t idx) {
    DCHECK(_rowset != nullptr);
    const auto& schema = _rowset->schema();
    vector<uint32_t> pk_columns;
    pk_columns.reserve(schema->num_key_columns());
    for (size_t i = 0; i < schema->num_key_columns(); i++) {
        pk_columns.push_back((uint32_t)i);
    }
    Schema pkey_schema = ChunkHelper::convert_schema(schema, pk_columns);
    MutableColumnPtr pk_column;
    RETURN_IF_ERROR(
            PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
    return _load_deletes(idx, pk_column.get());
}

Status RowsetUpdateState::load_upserts(uint32_t upsert_id) {
    DCHECK(_rowset != nullptr);
    const auto& schema = _rowset->schema();
    vector<uint32_t> pk_columns;
    pk_columns.reserve(schema->num_key_columns());
    for (size_t i = 0; i < schema->num_key_columns(); i++) {
        pk_columns.push_back((uint32_t)i);
    }
    Schema pkey_schema = ChunkHelper::convert_schema(schema, pk_columns);
    MutableColumnPtr pk_column;
    RETURN_IF_ERROR(
            PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
    return _load_upserts(upsert_id, pk_column.get());
}

void RowsetUpdateState::release_upserts(uint32_t idx) {
    if (idx >= _upserts.size()) {
        return;
    }
    if (_upserts[idx] != nullptr) {
        _memory_usage -= _upserts[idx]->memory_usage();
        _upserts[idx].reset();
    }
}

void RowsetUpdateState::release_deletes(uint32_t idx) {
    if (idx >= _deletes.size()) {
        return;
    }
    if (_deletes[idx] != nullptr) {
        _memory_usage -= _deletes[idx]->memory_usage();
        _deletes[idx].reset();
    }
}

struct RowidSortEntry {
    uint32_t rowid;
    uint32_t idx;
    RowidSortEntry(uint32_t rowid, uint32_t idx) : rowid(rowid), idx(idx) {}
    bool operator<(const RowidSortEntry& rhs) const { return rowid < rhs.rowid; }
};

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
void RowsetUpdateState::plan_read_by_rssid(const vector<uint64_t>& rowids, size_t* num_default,
                                           std::map<uint32_t, std::vector<uint32_t>>* rowids_by_rssid,
                                           vector<uint32_t>* idxes) {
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
// update_column_ids needed read by rowset
Status RowsetUpdateState::_prepare_partial_update_value_columns(uint32_t idx,
                                                                const std::vector<uint32_t>& update_column_ids,
                                                                const TabletSchemaCSPtr& tablet_schema) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_prepare_partial_update_value_columns");
    if (!_partial_update_value_column_inited) {
        // need to init
        for (uint32_t cid : update_column_ids) {
            if (cid >= tablet_schema->num_key_columns()) {
                _partial_update_value_column_ids.emplace_back(cid);
            }
        }
        if (_partial_update_value_column_ids.empty()) {
            // no value column need to be read
            return Status::OK();
        }
        _partial_update_value_columns_schema =
                ChunkHelper::convert_schema(tablet_schema, _partial_update_value_column_ids);
        auto res = _rowset->get_segment_iterators2(_partial_update_value_columns_schema, tablet_schema,
                                                   MetaLoadMode::NONE, 0, &_partial_update_value_column_read_stats,
                                                   get_pk_vector_chunk_size());
        if (!res.ok()) {
            return res.status();
        }
        _partial_update_value_column_iterators.swap(res.value());
        // Only now: a load that names only key columns opens no iterator, and every segment must return above.
        _partial_update_value_column_inited = true;
    }
    auto& itr = _partial_update_value_column_iterators[idx];
    if (!itr) {
        // empty segment, read do nothing
        return Status::OK();
    }
    ChunkUniquePtr chunk;
    TRY_CATCH_BAD_ALLOC(
            chunk = ChunkFactory::new_chunk(_partial_update_value_columns_schema, get_pk_vector_chunk_size()));
    auto num_rows = _rowset->segments()[idx]->num_rows();
    _partial_update_states[idx].partial_update_value_columns =
            ChunkFactory::new_chunk(_partial_update_value_columns_schema, num_rows);
    while (true) {
        chunk->reset();
        auto st = itr->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (!st.ok()) {
            return st;
        } else {
            TRY_CATCH_BAD_ALLOC(_partial_update_states[idx].partial_update_value_columns->append(*chunk));
        }
    }
    itr->close();
    return Status::OK();
}

// Assume segment idx has been loaded and _upserts[idx] is not null
// The caller should make sure `load_upserts` has been called success before call this function
Status RowsetUpdateState::_prepare_partial_update_states(uint32_t idx, bool need_lock,
                                                         const TabletSchemaCSPtr& tablet_schema) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_prepare_partial_update_states");
    if (_partial_update_states.size() == 0) {
        _partial_update_states.resize(_rowset->num_segments());
    }

    if (_partial_update_states[idx].inited == true) {
        return Status::OK();
    }

    int64_t t_start = MonotonicMillis();
    const auto& txn_meta = _rowset->rowset_meta()->get_meta_pb_without_schema().txn_meta();

    _column_to_expr_value.clear();
    for (auto& entry : txn_meta.column_to_expr_value()) {
        _column_to_expr_value.insert({entry.first, entry.second});
    }

    std::vector<uint32_t> update_column_uids(txn_meta.partial_update_column_unique_ids().begin(),
                                             txn_meta.partial_update_column_unique_ids().end());
    std::set<uint32_t> update_columns_set(update_column_uids.begin(), update_column_uids.end());
    std::vector<uint32_t> read_column_ids;
    for (uint32_t i = 0; i < tablet_schema->num_columns(); i++) {
        const auto& tablet_column = tablet_schema->column(i);
        if (tablet_column.name() == Schema::FULL_ROW_COLUMN) {
            continue;
        }
        if (update_columns_set.find(tablet_column.unique_id()) == update_columns_set.end()) {
            read_column_ids.emplace_back(i);
        }
    }

    DCHECK(_upserts[idx] != nullptr);
    auto read_column_schema = ChunkHelper::convert_schema(tablet_schema, read_column_ids);
    MutableColumns read_columns(read_column_ids.size());

    TRY_CATCH_BAD_ALLOC(_partial_update_states[idx].write_columns.resize(read_columns.size()));
    TRY_CATCH_BAD_ALLOC(_partial_update_states[idx].write_columns_uid.resize(read_columns.size()));
    TRY_CATCH_BAD_ALLOC(_partial_update_states[idx].src_rss_rowids.resize(_upserts[idx]->size()));
    for (uint32_t i = 0; i < read_columns.size(); ++i) {
        auto column = ChunkFactory::column_from_field(*read_column_schema.field(i).get());
        read_columns[i] = column->clone_empty();
        _partial_update_states[idx].write_columns[i] = column->clone_empty();
        _partial_update_states[idx].write_columns_uid[i] = read_column_schema.field(i)->uid();
    }

    int64_t t_read_index = MonotonicMillis();
    if (need_lock) {
        RETURN_IF_ERROR(_tablet->updates()->get_rss_rowids_by_pk(
                _tablet, *_upserts[idx], &(_partial_update_states[idx].read_version),
                &(_partial_update_states[idx].src_rss_rowids), 3000 /* timeout_ms */));
    } else {
        RETURN_IF_ERROR(_tablet->updates()->get_rss_rowids_by_pk_unlock(_tablet, *_upserts[idx],
                                                                        &(_partial_update_states[idx].read_version),
                                                                        &(_partial_update_states[idx].src_rss_rowids)));
    }

    int64_t t_read_values = MonotonicMillis();
    size_t total_rows = 0;
    // rows actually needed to be read, excluding rows with default values
    size_t num_default = 0;
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    vector<uint32_t> idxes;
    plan_read_by_rssid(_partial_update_states[idx].src_rss_rowids, &num_default, &rowids_by_rssid, &idxes);
    total_rows += _partial_update_states[idx].src_rss_rowids.size();
    RETURN_IF_ERROR(_tablet->updates()->get_column_values(
            read_column_ids, _partial_update_states[idx].read_version.major_number(), num_default > 0, rowids_by_rssid,
            &read_columns, nullptr, tablet_schema, &_column_to_expr_value));
    for (size_t col_idx = 0; col_idx < read_column_ids.size(); col_idx++) {
        _partial_update_states[idx].write_columns[col_idx]->append_selective(*read_columns[col_idx], idxes.data(), 0,
                                                                             idxes.size());
        _memory_usage += _partial_update_states[idx].write_columns[col_idx]->memory_usage();
    }

    if (_tablet->is_column_with_row_store()) {
        RETURN_IF_ERROR(_prepare_partial_update_value_columns(idx, update_column_uids, tablet_schema));
    }
    int64_t t_end = MonotonicMillis();
    _partial_update_states[idx].update_byte_size();
    _partial_update_states[idx].inited = true;
    _partial_update_states[idx].schema_version = tablet_schema->schema_version();

    VLOG(1) << strings::Substitute(
            "prepare PartialUpdateState tablet:$0 segment:$1 #row:$2(#non-default:$3) #column:$4 "
            "time:$5ms(index:$6/value:$7)",
            _tablet_id, idx, total_rows, total_rows - num_default, read_columns.size(), t_end - t_start,
            t_read_values - t_read_index, t_end - t_read_values);
    return Status::OK();
}

Status RowsetUpdateState::_prepare_auto_increment_partial_update_states(uint32_t idx,
                                                                        EditVersion latest_applied_version,
                                                                        const std::vector<uint32_t>& column_id,
                                                                        const TabletSchemaCSPtr& tablet_schema) {
    if (_auto_increment_partial_update_states.size() == 0) {
        _auto_increment_partial_update_states.resize(_rowset->num_segments());
    }
    DCHECK_EQ(column_id.size(), 1);
    const auto& rowset_meta_pb = _rowset->rowset_meta()->get_meta_pb_without_schema();
    auto read_column_schema = ChunkHelper::convert_schema(tablet_schema, column_id);
    MutableColumns read_column;
    read_column.resize(1);

    // this schema is used to open the partial segment, so we will used the tablet schema when we write data into segment
    // file
    std::shared_ptr<TabletSchema> schema = nullptr;
    if (!rowset_meta_pb.txn_meta().partial_update_column_ids().empty()) {
        std::vector<int32_t> update_column_ids(rowset_meta_pb.txn_meta().partial_update_column_ids().begin(),
                                               rowset_meta_pb.txn_meta().partial_update_column_ids().end());
        schema = TabletSchema::create(_rowset->schema() ? _rowset->schema() : tablet_schema, update_column_ids);
    }

    _auto_increment_partial_update_states[idx].init(_rowset, schema != nullptr ? schema : tablet_schema,
                                                    rowset_meta_pb.txn_meta().auto_increment_partial_update_column_id(),
                                                    idx);
    _auto_increment_partial_update_states[idx].src_rss_rowids.resize(_upserts[idx]->size());

    auto column = ChunkFactory::column_from_field(*read_column_schema.field(0).get());
    read_column[0] = column->clone_empty();
    _auto_increment_partial_update_states[idx].write_column = column->clone_empty();

    RETURN_IF_ERROR(_tablet->updates()->get_rss_rowids_by_pk_unlock(
            _tablet, *_upserts[idx], nullptr, &_auto_increment_partial_update_states[idx].src_rss_rowids));

    std::vector<uint32_t> rowids;
    uint32_t n = _auto_increment_partial_update_states[idx].src_rss_rowids.size();
    for (uint32_t i = 0; i < n; i++) {
        uint64_t v = _auto_increment_partial_update_states[idx].src_rss_rowids[i];
        uint32_t rssid = v >> 32;
        if (rssid == (uint32_t)-1) {
            rowids.emplace_back(i);
        }
    }
    std::swap(_auto_increment_partial_update_states[idx].rowids, rowids);

    size_t new_rows = 0;
    std::vector<uint32_t> idxes;
    std::map<uint32_t, std::vector<uint32_t>> rowids_by_rssid;
    plan_read_by_rssid(_auto_increment_partial_update_states[idx].src_rss_rowids, &new_rows, &rowids_by_rssid, &idxes);

    if (new_rows == n) {
        _auto_increment_partial_update_states[idx].skip_rewrite = true;
    }

    if (new_rows > 0) {
        uint32_t last = idxes.size() - new_rows;
        for (uint32_t& idx : idxes) {
            if (idx != 0) {
                --idx;
            } else {
                idx = last;
                ++last;
            }
        }
    }

    RETURN_IF_ERROR(_tablet->updates()->get_column_values(
            column_id, latest_applied_version.major_number(), new_rows > 0, rowids_by_rssid, &read_column,
            &_auto_increment_partial_update_states[idx], tablet_schema, &_column_to_expr_value));

    _auto_increment_partial_update_states[idx].write_column->append_selective(*read_column[0], idxes.data(), 0,
                                                                              idxes.size());

    /*
     * Suppose we have auto increment ids for the rows which are not exist in the previous version.
     * The ids are allocated by system for partial update in this case. It is impossible that the ids
     * contain 0 in the normal case. But if the delete-partial update conflict happen with the previous transaction,
     * it is possible that the ids contain 0 in current transaction. So if we detect the 0, we should handle
     * this conflict case with deleting the row directly. This mechanism has a potential side effect: if the
     * delete-partial update conflict happen, partial update operation maybe lost.
     *
     * A key that this load itself deletes before it writes the row does not get here with 0 when DeltaWriter gives out
     * the ids: it gives one to every row that it flushes after a delete. An older BE, and a writer of a table without
     * replicated storage, can still leave 0 in it.
    */
    _auto_increment_partial_update_states[idx].delete_pks = _upserts[idx]->clone_empty();
    std::vector<uint32_t> delete_idxes;
    RawDataVisitor visitor;
    RETURN_IF_ERROR(_auto_increment_partial_update_states[idx].write_column->accept(&visitor));
    const auto* data = reinterpret_cast<const int64*>(visitor.result());

    // just check the rows which are not exist in the previous version
    // because the rows exist in the previous version may contain 0 which are specified by the user
    for (const auto& row_idx : _auto_increment_partial_update_states[idx].rowids) {
        if (data[row_idx] == 0) {
            delete_idxes.emplace_back(row_idx);
        }
    }

    if (delete_idxes.size() != 0) {
        _auto_increment_partial_update_states[idx].delete_pks->append_selective(*_upserts[idx], delete_idxes.data(), 0,
                                                                                delete_idxes.size());
    }

    return Status::OK();
}

bool RowsetUpdateState::_check_partial_update() {
    if (_rowset->num_segments() == 0) {
        return false;
    }
    return _rowset->is_partial_update();
}

Status RowsetUpdateState::_rebuild_partial_update_states(uint32_t rowset_id, uint32_t segment_id,
                                                         const TabletSchemaCSPtr& tablet_schema) {
    if (_partial_update_states.size() <= segment_id) {
        std::string msg = strings::Substitute(
                "_rebuild_partial_update_states tablet:$0 rowset:$1 segment:$2 failed, partial_update_states size:$3",
                _tablet->tablet_id(), rowset_id, segment_id, _partial_update_states.size());
        LOG(WARNING) << msg;
        return Status::InternalError(msg);
    }
    _partial_update_states[segment_id].release();
    return _prepare_partial_update_states(segment_id, false, tablet_schema);
}

Status RowsetUpdateState::_check_and_resolve_conflict(uint32_t rowset_id, uint32_t segment_id,
                                                      EditVersion latest_applied_version,
                                                      std::vector<uint32_t>& read_column_ids, const PrimaryIndex& index,
                                                      const TabletSchemaCSPtr& tablet_schema) {
    CHECK_MEM_LIMIT("RowsetUpdateState::_check_and_resolve_conflict");
    if (_partial_update_states.size() <= segment_id || !_partial_update_states[segment_id].inited) {
        std::string msg = strings::Substitute(
                "_check_and_reslove_conflict tablet:$0 rowset:$1 segment:$2 failed, partial_update_states size:$3",
                _tablet->tablet_id(), rowset_id, segment_id, _partial_update_states.size());
        LOG(WARNING) << msg;
        return Status::InternalError(msg);
    }

    // TODO
    // we don't need to rebuil all partial update state but just resolve the conflict rows and columns
    if (_partial_update_states[segment_id].schema_version != tablet_schema->schema_version()) {
        Status st = _rebuild_partial_update_states(rowset_id, segment_id, tablet_schema);
        LOG(INFO) << "tablet schema version change from " << _partial_update_states[segment_id].schema_version << " to "
                  << tablet_schema->schema_version() << " before partial state apply finished, rebuild"
                  << " segment: " << segment_id << ", status: " << st;
        return st;
    }

    // _read_version is equal to latest_applied_version which means there is no other rowset is applied
    // the data of write_columns can be write to segment file directly
    VLOG(2) << "latest_applied_version is " << latest_applied_version.to_string() << " read version is "
            << _partial_update_states[segment_id].read_version.to_string();
    if (latest_applied_version == _partial_update_states[segment_id].read_version) {
        return Status::OK();
    }

    // check if there are delta column files generated from read_version to now.
    // If yes, then need to force resolve conflict.
    const bool need_resolve_conflict = _tablet->updates()->check_delta_column_generate_from_version(
            _partial_update_states[segment_id].read_version);

    // get rss_rowids to identify conflict exist or not
    int64_t t_start = MonotonicMillis();
    std::vector<uint64_t> new_rss_rowids(_upserts[segment_id]->size());
    RETURN_IF_ERROR(index.get(*_upserts[segment_id], &new_rss_rowids));
    int64_t t_read_index = MonotonicMillis();

    size_t total_conflicts = 0;
    uint32_t num_rows = new_rss_rowids.size();
    std::vector<uint32_t> conflict_idxes;
    std::vector<uint64_t> conflict_rowids;
    DCHECK_EQ(num_rows, _partial_update_states[segment_id].src_rss_rowids.size());
    for (size_t i = 0; i < new_rss_rowids.size(); ++i) {
        uint64_t new_rss_rowid = new_rss_rowids[i];
        uint32_t new_rssid = new_rss_rowid >> 32;
        uint64_t rss_rowid = _partial_update_states[segment_id].src_rss_rowids[i];
        uint32_t rssid = rss_rowid >> 32;

        if (rssid != new_rssid || need_resolve_conflict) {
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
        RETURN_IF_ERROR(_tablet->updates()->get_column_values(read_column_ids, latest_applied_version.major_number(),
                                                              num_default > 0, rowids_by_rssid, &read_columns, nullptr,
                                                              tablet_schema, &_column_to_expr_value));

        for (size_t col_idx = 0; col_idx < read_column_ids.size(); col_idx++) {
            MutableColumnPtr new_write_column =
                    _partial_update_states[segment_id].write_columns[col_idx]->clone_empty();
            TRY_CATCH_BAD_ALLOC(new_write_column->append_selective(*read_columns[col_idx], read_idxes.data(), 0,
                                                                   read_idxes.size()));
            RETURN_IF_EXCEPTION(_partial_update_states[segment_id].write_columns[col_idx]->update_rows(
                    *new_write_column, conflict_idxes.data()));
        }
    }
    int64_t t_end = MonotonicMillis();
    LOG(INFO) << strings::Substitute(
            "_check_and_resolve_conflict tablet:$0 rowset:$1 segmet:$2 version:($3 $4) #conflict-row:$5 #column:$6 "
            "time:$7ms(index:$8/value:$9)",
            _tablet->tablet_id(), rowset_id, segment_id, _partial_update_states[segment_id].read_version.to_string(),
            latest_applied_version.to_string(), total_conflicts, read_column_ids.size(), t_end - t_start,
            t_read_index - t_start, t_end - t_read_index);

    return Status::OK();
}

template <class T>
std::ostream& operator<<(std::ostream& os, const std::vector<T>& vs) {
    for (auto& v : vs) {
        os << v << ",";
    }
    return os;
}

static Status append_full_row_column(const Schema& tschema,
                                     const std::vector<uint32_t>& partial_update_value_column_ids,
                                     const std::vector<uint32_t>& read_column_ids, PartialUpdateState& state) {
    RETURN_ERROR_IF_FALSE(state.write_columns.size() == read_column_ids.size());
    size_t input_column_size = tschema.num_fields() - tschema.num_key_fields() - 1;
    VLOG(1) << "partial_update_value_column_ids:" << partial_update_value_column_ids
            << " read_column_ids:" << read_column_ids << " input_column_size:" << input_column_size;
    RETURN_ERROR_IF_FALSE(partial_update_value_column_ids.size() + read_column_ids.size() == input_column_size);
    Columns columns(input_column_size); // all values columns
    for (size_t i = 0; i < partial_update_value_column_ids.size(); ++i) {
        columns[partial_update_value_column_ids[i] - tschema.num_key_fields()] =
                state.partial_update_value_columns->columns()[i];
    }
    for (size_t i = 0; i < read_column_ids.size(); ++i) {
        columns[read_column_ids[i] - tschema.num_key_fields()] = state.write_columns[i]->clone();
    }
    auto full_row_column = BinaryColumn::create();
    auto row_encoder = RowStoreEncoderFactory::instance()->get_or_create_encoder(SIMPLE);
    RETURN_IF_ERROR(row_encoder->encode_columns_to_full_row_column(tschema, columns, *full_row_column));
    state.write_columns.emplace_back(std::move(full_row_column));
    return Status::OK();
}

Status RowsetUpdateState::apply(Tablet* tablet, const TabletSchemaCSPtr& tablet_schema, Rowset* rowset,
                                uint32_t rowset_id, uint32_t segment_id, EditVersion latest_applied_version,
                                const PrimaryIndex& index, MutableColumnPtr& delete_pks, int64_t* append_column_size) {
    CHECK_MEM_LIMIT("RowsetUpdateState::apply");
    // apply always runs after load on the same cached instance, so the bound
    // members must match the (tablet, rowset) the caller applies against.
    DCHECK_EQ(_tablet, tablet);
    DCHECK_EQ(_rowset, rowset);
    const auto& rowset_meta_pb = rowset->rowset_meta()->get_meta_pb_without_schema();
    if (!rowset_meta_pb.has_txn_meta() || rowset->num_segments() == 0) {
        return Status::OK();
    }
    int64_t t_start = MonotonicMillis();
    // The apply is performed segment by segment, so the tablet schema may change during the apply process
    // So, we use the tablet schema from the first segment when applying the entire process. Because apply
    // is executed sequentially, if we were to change the tablet schema midway, it ensures that the schema \
    // for all segments within the rowset remains consistent.
    if (_tablet_schema == nullptr) {
        _tablet_schema = tablet_schema;
    }

    const auto& txn_meta = rowset_meta_pb.txn_meta();
    // columns needs to be read from tablet's data
    std::vector<uint32_t> read_column_ids;
    std::vector<uint32_t> read_column_ids_without_full_row;
    // currently assume it's a partial update (explict for normal, implict for auto increment)
    if (!txn_meta.partial_update_column_ids().empty()) {
        std::vector<uint32_t> update_column_uids(txn_meta.partial_update_column_unique_ids().begin(),
                                                 txn_meta.partial_update_column_unique_ids().end());
        std::set<uint32_t> update_columns_set(update_column_uids.begin(), update_column_uids.end());
        for (uint32_t i = 0; i < _tablet_schema->num_columns(); i++) {
            const auto& tablet_column = _tablet_schema->column(i);
            if (update_columns_set.find(tablet_column.unique_id()) == update_columns_set.end()) {
                read_column_ids.emplace_back(i);
                if (tablet_column.name() != Schema::FULL_ROW_COLUMN) {
                    read_column_ids_without_full_row.push_back(i);
                }
            }
        }

        DCHECK(_upserts[segment_id] != nullptr);
        if (_partial_update_states.size() == 0 || !_partial_update_states[segment_id].inited) {
            RETURN_IF_ERROR(_prepare_partial_update_states(segment_id, false, _tablet_schema));
        } else {
            // reslove conflict of segment
            RETURN_IF_ERROR(_check_and_resolve_conflict(rowset_id, segment_id, latest_applied_version,
                                                        read_column_ids_without_full_row, index, _tablet_schema));
        }
    }

    bool rewrite_ids = false;
    if (txn_meta.has_auto_increment_partial_update_column_id()) {
        uint32_t id = 0;
        for (int i = 0; i < _tablet_schema->num_columns(); ++i) {
            if (_tablet_schema->column(i).is_auto_increment()) {
                id = i;
                break;
            }
        }
        std::vector<uint32_t> column_id(1, id);
        RETURN_IF_ERROR(_prepare_auto_increment_partial_update_states(segment_id, latest_applied_version, column_id,
                                                                      _tablet_schema));
        rewrite_ids = !_auto_increment_partial_update_states[segment_id].skip_rewrite;
    }

    // rewrite_auto_increment() packs the rows itself: only there they have their final ids.
    if (!txn_meta.partial_update_column_ids().empty() && tablet->is_column_with_row_store() && !rewrite_ids) {
        RETURN_IF_ERROR(append_full_row_column(*_tablet_schema->schema(), _partial_update_value_column_ids,
                                               read_column_ids_without_full_row, _partial_update_states[segment_id]));
    }

    // segment maybe keep redundant column data. For example
    // 1. when we do data ingestion, the table schema is k1,v1,v2,v3 and partial segment write k1,v1
    // 2. we drop k1 and add column v4 before apply, the table schema currently is k1,v2,v3,v4
    // 3. we will read column v2,v3,v3 from historical data and combine k1,v1 as a new segment. And the segment
    //    will keep column k1,v1,v2,v3,v4,v5 which is a table schema never exist and the segment footer also save
    //    column k1,v1,v2,v3,v4.
    // This condition is a bit trick. But we save the table scheam k1,v2,v3,v4 in rowset meta, so when we open segment
    // after BE restart, we will ignore the colum v1
    auto src_path = Rowset::segment_file_path(tablet->schema_hash_path(), rowset->rowset_id(), segment_id);
    auto dest_path = Rowset::segment_temp_file_path(tablet->schema_hash_path(), rowset->rowset_id(), segment_id);
    DeferOp clean_temp_files([&] { (void)FileSystem::Default()->delete_file(dest_path); });
    int64_t t_rewrite_start = MonotonicMillis();
    // TODO(cbl): non-cloud-native mode currently doesn't support encryption,
    // so encryption meta support in segment file rewrite is not supported here
    SegmentFileMark segment_file_mark{rowset->rowset_path(), rowset->rowset_id().to_string()};
    if (rewrite_ids) {
        MutableColumns* partial_update_columns =
                _partial_update_states.size() != 0 ? &_partial_update_states[segment_id].write_columns : nullptr;
        RETURN_IF_ERROR(
                SegmentRewriter::rewrite_auto_increment(src_path, dest_path, _tablet_schema, tablet->flat_json_config(),
                                                        _auto_increment_partial_update_states[segment_id],
                                                        read_column_ids, partial_update_columns, segment_file_mark));
    } else if (_partial_update_states.size() != 0) {
        FooterPointerPB partial_rowset_footer = txn_meta.partial_rowset_footers(segment_id);
        FileInfo src{.path = src_path};
        FileInfo dest{.path = dest_path};
        RETURN_IF_ERROR(SegmentRewriter::rewrite_partial_update(src, &dest, _tablet_schema, tablet->flat_json_config(),
                                                                read_column_ids,
                                                                _partial_update_states[segment_id].write_columns,
                                                                segment_id, partial_rowset_footer, segment_file_mark));
    }
    int64_t t_rewrite_end = MonotonicMillis();

    // we should reload segment after rewrite segment file because we may read data from the segment during
    // the subsequent apply process. And the segment will be treated as a full segment, so we must reload
    // segment[segment_id] of partial rowset
    if (FileSystem::Default()->path_exists(dest_path).ok()) {
        RETURN_IF_ERROR(FileSystem::Default()->rename_file(dest_path, src_path));
        RETURN_IF_ERROR(rowset->reload_segment_with_schema(segment_id, _tablet_schema));
    }

    if (!txn_meta.partial_update_column_ids().empty()) {
        for (auto& write_column : _partial_update_states[segment_id].write_columns) {
            if (write_column != nullptr) {
                _memory_usage -= write_column->memory_usage();
            }
        }
        *append_column_size += _partial_update_states[segment_id].byte_size;
        _partial_update_states[segment_id].release();
    }
    if (txn_meta.has_auto_increment_partial_update_column_id()) {
        if (_auto_increment_partial_update_states[segment_id].delete_pks->size() != 0) {
            delete_pks.swap(_auto_increment_partial_update_states[segment_id].delete_pks);
        }
        _auto_increment_partial_update_states[segment_id].release();
    }
    int64_t t_end = MonotonicMillis();
    bool is_slow = (t_end - t_start) > config::apply_version_slow_log_sec * 1000;
    std::string msg =
            strings::Substitute("apply partial segment tablet:$0 rowset:$1 seg:$2 #column:$3 #duration$4ms($5/$6/$7)",
                                tablet->tablet_id(), rowset_id, segment_id, read_column_ids.size(), t_end - t_start,
                                t_rewrite_start - t_start, t_rewrite_end - t_rewrite_start, t_end - t_rewrite_end);
    if (is_slow) {
        LOG(INFO) << msg;
    } else {
        VLOG(1) << msg;
    }
    return Status::OK();
}

std::string RowsetUpdateState::to_string() const {
    return strings::Substitute("RowsetUpdateState tablet:$0", _tablet_id);
}

} // namespace starrocks
