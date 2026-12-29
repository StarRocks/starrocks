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

#include "storage/lake/delta_writer.h"

#include <bthread/bthread.h>
#include <fmt/format.h>

#include <memory>
#include <shared_mutex>
#include <utility>

#include "column/chunk.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/raw_data_visitor.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/system/master_info.h"
#include "compute_env/load_spill/load_spill_block_manager.h"
#include "fs/bundle_file.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/load_fail_point.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "storage/chunk_helper.h"
#include "storage/del_vector.h"
#include "storage/delta_writer.h"
#include "storage/flexible_row_merger.h"
#include "storage/lake/filenames.h"
#include "storage/lake/load_spill_pipeline_merge_context.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/pk_tablet_writer.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/spill_mem_table_sink.h"
#include "storage/lake/table_schema_service.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/tablet_write_log_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/memtable.h"
#include "storage/memtable_sink.h"
#include "storage/storage_engine.h"
#include "storage/storage_env.h"
#include "storage/storage_metrics.h"
#include "storage_primitive/primary_key_encoder.h"

namespace starrocks::lake {

using TxnLogPtr = DeltaWriter::TxnLogPtr;

#define ADD_COUNTER_RELAXED(counter, value) counter.fetch_add(value, std::memory_order_relaxed)

// Sink for writing memtable data directly to tablet segments
// Used in non-spilling scenarios where data is written immediately to final storage
class TabletWriterSink : public MemTableSink {
public:
    explicit TabletWriterSink(TabletWriter* w) : _writer(w) {}

    ~TabletWriterSink() override = default;

    DISALLOW_COPY_AND_MOVE(TabletWriterSink);

    // Write chunk directly to segment
    // @param slot_idx: slot index for tracking flush order in parallel flush scenarios.
    //                  Default -1 means slot tracking is not needed (slot_idx is ignored here).
    //                  In TabletWriterSink, serial flush mode is used, so data is written to
    //                  segments in order and slot_idx tracking is unnecessary.
    Status flush_chunk(const Chunk& chunk, starrocks::SegmentPB* segment = nullptr, bool eos = false,
                       int64_t* flush_data_size = nullptr, int64_t slot_idx = -1) override {
        RETURN_IF_ERROR(_writer->write(chunk, segment, eos));
        return _writer->flush(segment);
    }

    // Write chunk with deletes directly to segment
    // @param slot_idx: slot index for tracking flush order in parallel flush scenarios.
    //                  Default -1 means slot tracking is not needed (slot_idx is ignored here).
    //                  In TabletWriterSink, serial flush mode is used, so data is written to
    //                  segments in order and slot_idx tracking is unnecessary.
    Status flush_chunk_with_deletes(const Chunk& upserts, const Column& deletes,
                                    starrocks::SegmentPB* segment = nullptr, bool eos = false,
                                    int64_t* flush_data_size = nullptr, int64_t slot_idx = -1) override {
        // Serial flush: write() below produces this flush's own segment (even a delete-only flush
        // writes a 0-row segment for the empty upsert chunk), which will occupy index
        // segments().size() since flush_del_file() runs before it. The delete logically follows that
        // segment (delete rssid = rowset_id + op_offset), so it sorts after this flush's own upserts
        // and before any later-flush re-upsert of the same key, preserving the in-transaction order.
        // A leading delete-only flush is handled the same way: its empty segment takes this slot and
        // the re-upsert lands in a later segment that correctly wins.
        const uint32_t op_offset = static_cast<uint32_t>(_writer->segments().size());
        RETURN_IF_ERROR(_writer->flush_del_file(deletes, op_offset));
        RETURN_IF_ERROR(_writer->write(upserts, segment, eos));
        return _writer->flush(segment);
    }

    // Serial flush: every flush writes and closes its own segment right after setting its schema.
    Status set_segment_schema(std::shared_ptr<const TabletSchema> schema) override {
        _writer->set_segment_schema(std::move(schema));
        return Status::OK();
    }

    int64_t txn_id() override { return _writer->txn_id(); }
    int64_t tablet_id() override { return _writer->tablet_id(); }

private:
    TabletWriter* _writer;
};

/// DeltaWriterImpl

class DeltaWriterImpl {
public:
    explicit DeltaWriterImpl(TabletManager* tablet_manager, int64_t tablet_id, int64_t txn_id, int64_t partition_id,
                             const std::vector<SlotDescriptor*>* slots, std::string merge_condition,
                             bool miss_auto_increment_column, int64_t db_id, int64_t table_id,
                             int64_t immutable_tablet_size, MemTracker* mem_tracker, int64_t max_buffer_size,
                             int64_t schema_id, const PartialUpdateMode& partial_update_mode,
                             bool flexible_partial_update, const std::map<string, string>* column_to_expr_value,
                             PUniqueId load_id, RuntimeProfile* profile,
                             BundleWritableFileContext* bundle_writable_file_context,
                             GlobalDictByNameMaps* global_dicts, bool is_multi_statements_txn, bool multi_node_write,
                             std::shared_ptr<const TabletSchema> tablet_schema, bool force_build_vector_index_inline,
                             std::shared_ptr<FlatJsonConfig> flat_json_config, bool enable_tablet_write_log,
<<<<<<< HEAD
                             std::optional<AdaptiveLoadSpillMerge> adaptive_load_spill_merge)
=======
                             std::optional<AdaptiveLoadSpillMerge> adaptive_load_spill_merge,
                             bool allow_separate_sort_key_spill, std::optional<PositionDeleteParams> position_delete)
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)
            : _tablet_manager(tablet_manager),
              _tablet_id(tablet_id),
              _txn_id(txn_id),
              _db_id(db_id),
              _table_id(table_id),
              _partition_id(partition_id),
              _schema_id(schema_id),
              _mem_tracker(mem_tracker),
              _slots(slots),
              _max_buffer_size(max_buffer_size > 0 ? max_buffer_size : config::write_buffer_size),
              _tablet_schema(std::move(tablet_schema)),
              _immutable_tablet_size(immutable_tablet_size),
              _merge_condition(std::move(merge_condition)),
              _miss_auto_increment_column(miss_auto_increment_column),
              _partial_update_mode(partial_update_mode),
              _flexible_partial_update(flexible_partial_update),
              _column_to_expr_value(column_to_expr_value),
              _load_id(std::move(load_id)),
              _profile(profile),
              _bundle_writable_file_context(bundle_writable_file_context),
              _global_dicts(global_dicts),
              _is_multi_statements_txn(is_multi_statements_txn),
              _multi_node_write(multi_node_write),
              _force_build_vector_index_inline(force_build_vector_index_inline),
              _flat_json_config(std::move(flat_json_config)),
              _enable_tablet_write_log(enable_tablet_write_log),
<<<<<<< HEAD
              _adaptive_load_spill_merge(adaptive_load_spill_merge) {}
=======
              _adaptive_load_spill_merge(adaptive_load_spill_merge),
              _allow_separate_sort_key_spill(allow_separate_sort_key_spill),
              _position_delete(std::move(position_delete)) {}
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)

    ~DeltaWriterImpl() = default;

    DISALLOW_COPY_AND_MOVE(DeltaWriterImpl);

    Status open();

    Status write(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size);

    StatusOr<TxnLogPtr> finish_with_txnlog(DeltaWriterFinishMode mode);

    Status finish();

    void close();

    void cancel(const Status& st);

    [[nodiscard]] int64_t partition_id() const { return _partition_id; }

    [[nodiscard]] int64_t tablet_id() const { return _tablet_id; }

    [[nodiscard]] int64_t txn_id() const { return _txn_id; }

    [[nodiscard]] MemTracker* mem_tracker() { return _mem_tracker; }

    Status manual_flush();

    Status flush();

    // Wait for flush token with memory pressure awareness.
    // When memory limit is exceeded, this method will keep waiting until either:
    // 1. All flush tasks are completed, or
    // 2. Memory usage drops below 70% of the limit
    // This prevents memory overflow during high-throughput loading scenarios.
    // @param tracker: The memory tracker to check for memory pressure. This should be
    //                 the tracker that triggered the flush (either _mem_tracker or its parent).
    Status wait_for_flush_token(MemTracker* tracker);

    Status flush_async();

    int64_t queueing_memtable_num() const;

    const std::vector<SegmentFileInfo>& segments() const;

    const std::vector<FileInfo>& dels() const;

    int64_t data_size() const;

    int64_t num_rows() const;

    bool is_immutable() const;

    Status check_immutable();

    int64_t last_write_ts() const;

    void update_task_stat(int32_t num_tasks, int64_t pending_time_ns) {
        ADD_COUNTER_RELAXED(_stats.task_count, num_tasks);
        ADD_COUNTER_RELAXED(_stats.pending_time_ns, pending_time_ns);
    }

    const DeltaWriterStat& get_writer_stat() const { return _stats; }

    const FlushStatistic* get_flush_stats() const {
        return _flush_token == nullptr ? nullptr : &(_flush_token->get_stats());
    }

    // Thread-safe accessor: returns a shared_ptr copy so the caller keeps the
    // FlushToken alive while reading its stats, preventing use-after-free when
    // close() concurrently resets _flush_token.
    std::shared_ptr<FlushToken> get_flush_token() const {
        std::shared_lock l(_cancel_lock);
        return _flush_token;
    }

    bool has_spill_block() const;

    const DictColumnsValidMap* global_dict_columns_valid_info() const;

    const GlobalDictByNameMaps* global_dicts() const { return _global_dicts; }

    void set_already_finished(bool val) { _already_finished = val; }

    bool already_finished() const { return _already_finished; }

    // Returns the status passed to `cancel()`, or OK if the writer has never been cancelled.
    Status current_cancel_status() const;

private:
    Status reset_memtable();

    Status fill_auto_increment_id(Chunk& chunk);

    Status init_tablet_schema();

    Status init_write_schema();

    Status build_schema_and_writer();

    Status init_tablet_writer();

    Status init_memtable_sink();

    void init_memtable_schema();

    void init_partial_update_buffer_limit();

    Status check_partial_update_with_sort_key(const Chunk& chunk);

    // Flexible partial update: fails when an upsert row of |chunk| at |indexes| omits a column of the sort key.
    Status check_flexible_rows_with_sort_key(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size);

    bool is_partial_update() const;

    // Flexible partial update: record the load's per-row column-set dictionary in the txn meta.
    Status fold_column_set_dict(TxnLogPB_OpWrite* op_write) const;

    // Flexible partial update: the columns a memtable holds. A flexible row declares a few of the columns the
    // load plans, the whole table, and carries a placeholder in the others, which the publish replaces with the
    // current value. So a memtable holds only the value columns that some row written to this writer declares,
    // besides the key columns, "__cset__" and "__op", and so does every segment it flushes; holding every column
    // would make a wide table's load copy, sort, merge, write and read a placeholder in every column of every
    // row, and open a column writer for every column of every tablet. The columns only grow: when a row declares
    // one more, the current memtable widens (MemTable::widen()) and the next ones start from the wider set.
    // Returns the columns for the fields in _flexible_declared, fields of _write_schema_for_mem_table; their segment
    // schema has the columns of _write_schema among them ("__op" is not one).
    StatusOr<std::shared_ptr<const MemTable::FlexibleColumns>> flexible_columns();

    // Flexible partial update: widens the current memtable when a row of `chunk` declares a column it does not
    // hold yet.
    Status widen_flexible_memtable(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size);

    Status merge_blocks_to_segments();

    bool should_enable_load_spill() const;

    TabletManager* _tablet_manager;
    const int64_t _tablet_id;
    const int64_t _txn_id;
    const int64_t _db_id;
    const int64_t _table_id;
    const int64_t _partition_id;
    const int64_t _schema_id;
    MemTracker* const _mem_tracker;

    const std::vector<SlotDescriptor*>* const _slots;

    int64_t _max_buffer_size;

    // Effective "preserve in-transaction upsert/delete order" for this load, snapshotted ONCE (in
    // build_schema_and_writer, once the schema is known) via pk_preserve_txn_delete_order_enabled(): the
    // config OR the separate-sort-key load-spill path (which always needs op-aware ordering). It must not
    // change mid-load: it drives both whether the spill path keeps the __op column (fixing
    // LoadChunkSpiller's serde/schema from the first chunk) and whether finish() emits del_op_offsets.
    // Reading the mutable configs live in each place could tear a single load across the legacy and
    // op-aware paths.
    bool _preserve_txn_delete_order = false;

    std::unique_ptr<TabletWriter> _tablet_writer;
    std::unique_ptr<MemTable> _mem_table;
    std::unique_ptr<MemTableSink> _mem_table_sink;
    std::shared_ptr<FlushToken> _flush_token;

    // The full list of columns defined
    std::shared_ptr<const TabletSchema> _tablet_schema;

    // The list of columns to write/update
    // Invariant: _write_schema->num_columns() <= _tablet_schema->num_columns()
    // _write_schema->num_columns() < _tablet_schema->num_columns() means this is a partial update
    std::shared_ptr<const TabletSchema> _write_schema;

    // Subscripts in _tablet_schema for each column in _write_schema.
    // Empty when _write_schema equals _tablet_schema. Otherwise it holds one entry per REAL tablet
    // column of _write_schema, in the same order, so _write_column_ids[i] describes _write_schema
    // column i.
    //
    // A flexible partial update breaks the "sizes are equal" form of that: _write_schema carries a
    // trailing synthetic "__cset__" set-id column that maps to no tablet column and therefore has no
    // entry here, so num_columns() is one LARGER. Code that walks _write_schema and indexes into this
    // vector is only safe because "__cset__" is appended LAST and skipped by uid -- moving it
    // anywhere else would silently misalign every column after it (wrong column ids, not a crash).
    std::vector<int32_t> _write_column_ids;

    // Converted from |_write_schema|.
    // Invariant: _write_schema_for_mem_table.num_fields() >= _write_schema->num_columns()
    // Compared with _write_schema, may contain an extra "op" column, see `MemTable::convert_schema()` for reference.
    Schema _write_schema_for_mem_table;

    // for automatic bucket
    int64_t _immutable_tablet_size = 0;
    std::atomic<bool> _is_immutable = false;

    // for condition update
    std::string _merge_condition;

    // for auto increment
    // true if miss AUTO_INCREMENT column in partial update mode
    bool _miss_auto_increment_column;

    PartialUpdateMode _partial_update_mode;
    bool _partial_schema_with_sort_key_conflict = false;
    // Flexible partial update: the explicit PTabletWriterOpenRequest.flexible_partial_update flag threaded
    // in through DeltaWriterBuilder::set_flexible_partial_update (never inferred from the slot names).
    // When true FE has injected the hidden "__cset__" slot directly before "__op".
    bool _flexible_partial_update = false;
    // Flexible partial update: merges the rows of a repeated key in every memtable, and owns the column-set
    // dictionary of this writer that the written "__cset__" ids refer to.
    std::unique_ptr<FlexibleRowMerger> _flexible_row_merger;
    // Flexible partial update: the columns of the latest memtable, which the next one starts from. Every memtable
    // keeps the columns it holds until it is destroyed, after its flush, so the writer keeps no others.
    std::shared_ptr<const MemTable::FlexibleColumns> _flexible_columns;
    // Flexible partial update: one entry per field of _write_schema_for_mem_table, set for the key columns,
    // "__cset__", "__op" and the columns that the rows written so far declare.
    std::vector<uint8_t> _flexible_declared;
    // Flexible partial update: the slots of "__cset__" and of "__op" (-1 when the load has none).
    SlotId _cset_slot_id = -1;
    SlotId _op_slot_id = -1;
    // Flexible partial update on a table whose sort key holds a value column: for every set id of the load's
    // dictionary that a row checked so far uses, the value column of the sort key (a memtable column) that the
    // set omits, kSetDeclaresSortKey, or kSetUnchecked. Indexed by the load's set id.
    static constexpr int32_t kSetDeclaresSortKey = -1;
    static constexpr int32_t kSetUnchecked = -2;
    std::vector<int32_t> _omitted_sort_key_column_of_set;

    int64_t _last_write_ts = 0;

    const std::map<string, string>* _column_to_expr_value = nullptr;

    PUniqueId _load_id;
    RuntimeProfile* _profile = nullptr;
    // Used for maintain spill block for bulk load.
    std::unique_ptr<LoadSpillBlockManager> _load_spill_block_mgr;
    // End of data ingestion
    bool _eos = false;
    DeltaWriterStat _stats;

    // Used in partial update to limit too much rows which will cause OOM.
    size_t _max_buffer_rows = std::numeric_limits<size_t>::max();

    BundleWritableFileContext* _bundle_writable_file_context = nullptr;

    GlobalDictByNameMaps* _global_dicts = nullptr;
    bool _is_multi_statements_txn = false;
    // See TOlapTableSink.enable_multi_node_write: this writer holds only PART of the tablet's rows for
    // this transaction, so the txn log it produces must not be cached as if it were the whole thing.
    bool _multi_node_write = false;
    // When true, the internal TabletWriter builds the vector index inline (overriding async
    // index_build_mode). Set by lake schema-change conversions (SortedSchemaChange) so the
    // shadow tablet's existing data is fully indexed during the ALTER, matching DirectSchemaChange.
    bool _force_build_vector_index_inline = false;
    // Table flat_json.* settings from the load request; forwarded to the tablet writer when set.
    std::shared_ptr<FlatJsonConfig> _flat_json_config;
    // The table's enable_tablet_write_log property from the load request: record this write in
    // be_tablet_write_log even when config::enable_tablet_write_log is off.
    bool _enable_tablet_write_log = false;
    std::optional<AdaptiveLoadSpillMerge> _adaptive_load_spill_merge;
<<<<<<< HEAD
=======
    // See DeltaWriterBuilder::set_allow_separate_sort_key_spill.
    bool _allow_separate_sort_key_spill = false;
    // Set for a writer of a position delete, which writes no segment: its memtables flush into a
    // PositionDeleteMemTableSink, its |_mem_table_sink|.
    std::optional<PositionDeleteParams> _position_delete;
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)

    // Record the time when DeltaWriter is opened
    int64_t _begin_time_ms = 0;

    // Whether finish() has been called. Used to prevent write/flush tasks after finish task.
    // This is critical because:
    // 1. During load spill, finish task may run in a separate thread pool, causing concurrent
    //    memtable access with write/flush tasks that would still run in the original thread.
    // 2. After finish completes, txnlog is generated with all data files. Any subsequent write
    //    tasks will have their data discarded, resulting in data loss.
    bool _already_finished = false;

    // The cancel status set by cancel(). Used to support fast cancel when transaction is aborted.
    // Once set to a non-OK status, subsequent write/flush operations will fail quickly with this status.
    // Protected by _cancel_lock. Read paths (write/flush_async) use shared_lock for minimal contention,
    // while cancel() and close() use unique_lock for exclusive access.
    Status _cancel_status;
    mutable std::shared_mutex _cancel_lock;
};

Status DeltaWriterImpl::current_cancel_status() const {
    // Shared lock keeps the write/flush/finish hot paths cheap while preserving synchronization
    // with cancel()/close() updates to cancel state and flush token lifecycle.
    std::shared_lock l(_cancel_lock);
    return _cancel_status;
}

bool DeltaWriterImpl::is_immutable() const {
    return _is_immutable.load(std::memory_order_relaxed);
}

Status DeltaWriterImpl::check_immutable() {
    if (_immutable_tablet_size > 0 && !_is_immutable.load(std::memory_order_relaxed)) {
        if (_tablet_manager->in_writing_data_size(_tablet_id) > _immutable_tablet_size) {
            _is_immutable.store(true, std::memory_order_relaxed);
        }
        VLOG(2) << "check delta writer, tablet=" << _tablet_id << ", txn=" << _txn_id
                << ", immutable_tablet_size=" << _immutable_tablet_size
                << ", data_size=" << _tablet_manager->in_writing_data_size(_tablet_id)
                << ", is_immutable=" << _is_immutable.load(std::memory_order_relaxed);
    }
    return Status::OK();
}

int64_t DeltaWriterImpl::last_write_ts() const {
    return _last_write_ts;
}

bool DeltaWriterImpl::has_spill_block() const {
    return _load_spill_block_mgr != nullptr && _load_spill_block_mgr->has_spill_block();
}

const DictColumnsValidMap* DeltaWriterImpl::global_dict_columns_valid_info() const {
    if (_tablet_writer == nullptr) {
        return nullptr;
    }
    return &_tablet_writer->global_dict_columns_valid_info();
}

// Determines whether load spilling should be enabled for this write operation.
// Load spilling allows writing data to disk when memory is insufficient, improving stability for large loads.
//
// CONSTRAINTS for Primary Key tables - spilling is disabled when:
// 1. Merge conditions exist AND config doesn't allow ignoring same-transaction conditions
//    WHY: Condition merge requires reading old values during ingestion, which conflicts with spilling
// 2. Partial updates are involved
//    WHY: Partial updates need to merge with existing data, requiring all columns in memory
// 3. Separate sort keys are used AND eager PK-index build is NOT supported for this schema, or the
//    caller does not allow the spill
//    Note: separate-sort-key tables normally DO spill -- the spill orders the merge output by the
//    sort key (primary keys are not adjacent), so duplicate primary keys are resolved by the unsort
//    SST writer, which runs under eager build. Spilling is disabled in two cases:
//    - Eager build is unavailable (V1 single non-VARCHAR/CHAR key): there is then no unsort SST writer
//      to resolve dups and lazy publish rebuild would tie-break by sort-key order instead of flush order.
//    - A node too old to delete the rows that the unsort SST writer reports as duplicates may publish the
//      load, see DeltaWriterBuilder::set_allow_separate_sort_key_spill.
//    In both cases the load falls back to the non-spill memtable path, which is correct: for PK tables
//    the memtable sorts by primary key and removes duplicates first, then re-sorts by the sort key (see
//    MemTable::_sort).
//
// For non-PK tables: Always allow spilling if globally enabled (no special constraints)
bool DeltaWriterImpl::should_enable_load_spill() const {
    return config::enable_load_spill &&
           (_tablet_schema->keys_type() != KeysType::PRIMARY_KEYS ||
            ((config::ignore_merge_condition_inside_same_transaction || _merge_condition.empty()) &&
             !is_partial_update() &&
             (!_tablet_schema->has_separate_sort_key() ||
              (_allow_separate_sort_key_spill && pk_index_eager_build_supported(*_tablet_schema)))));
}

Status DeltaWriterImpl::build_schema_and_writer() {
    if (_mem_table_sink != nullptr) {
        return Status::OK();
    }

    DCHECK(_tablet_writer == nullptr);
    ASSIGN_OR_RETURN([[maybe_unused]] auto tablet, _tablet_manager->get_tablet(_tablet_id));
    RETURN_IF_ERROR(init_tablet_schema());
    RETURN_IF_ERROR(init_write_schema());
    // Snapshot the effective preserve-order decision once, now that the schema is known.
    _preserve_txn_delete_order = pk_preserve_txn_delete_order_enabled(*_tablet_schema);
    RETURN_IF_ERROR(init_tablet_writer());
    RETURN_IF_ERROR(init_memtable_sink());
    init_memtable_schema();
    init_partial_update_buffer_limit();
    return Status::OK();
}

Status DeltaWriterImpl::init_tablet_writer() {
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS) {
        _tablet_writer = std::make_unique<HorizontalPkTabletWriter>(_tablet_manager, _tablet_id, _write_schema, _txn_id,
                                                                    nullptr, false /** no compaction**/,
                                                                    _bundle_writable_file_context, _global_dicts);
    } else {
        _tablet_writer = std::make_unique<HorizontalGeneralTabletWriter>(_tablet_manager, _tablet_id, _write_schema,
                                                                         _txn_id, false, nullptr,
                                                                         _bundle_writable_file_context, _global_dicts);
    }
    if (_force_build_vector_index_inline) {
        _tablet_writer->force_set_build_vector_index_inline();
    }
    // The load request carries the table's flat_json.* settings (TOlapTableSink.flat_json_config).
    // A request without them comes from a table that sets none, or from an FE or sender CN that
    // predates the field (rolling upgrade). Both fall back to the tablet metadata cache, which is
    // what every load did before the field existed: for a table that sets none the cached metadata
    // carries none either, so the writer still follows the be.conf globals, and an older sender's
    // load keeps the table's settings whenever the cache is warm.
    auto flat_json_config = _flat_json_config;
    if (flat_json_config == nullptr) {
        if (auto metadata = _tablet_manager->get_latest_cached_tablet_metadata(_tablet_id);
            metadata != nullptr && metadata->has_flat_json_config()) {
            flat_json_config = std::make_shared<FlatJsonConfig>();
            flat_json_config->update(metadata->flat_json_config());
        }
    }
    if (flat_json_config != nullptr) {
        _tablet_writer->set_flat_json_config(std::move(flat_json_config));
    }
    // A column partial-update publish routes through PrimaryKeyManager::_handle_delete_files, which erases
    // every del file via the memtable path and never reads op_write.del_ssts(). Building a tombstone
    // sstable here would cost a full sort+SST write at import and then leave the file orphaned (it never
    // reaches sstable_meta(), so only a full vacuum's orphan scan reclaims it), with no publish speedup
    // in return. The del file itself is still written and carried normally.
    // The condition mirrors the publish-side dispatch exactly: txn_meta (and with it the mode publish
    // reads) is only emitted for a real partial update, so a full-column write keeps the optimization
    // even when the load carries a column mode.
    if (is_partial_update() && (_partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE ||
                                _partial_update_mode == PartialUpdateMode::COLUMN_UPSERT_MODE)) {
        _tablet_writer->set_skip_del_tombstone_sstable();
    }
    RETURN_IF_ERROR(_tablet_writer->open());
    return Status::OK();
}

Status DeltaWriterImpl::init_memtable_sink() {
    if (should_enable_load_spill()) {
        // Eager PK-index build (the unsort SST writer that a separate-sort-key spill load needs to
        // dedup non-adjacent duplicate primary keys) is enabled at merge time by try_enable, which
        // fires for any spilled load and, for separate-sort-key tables, regardless of size
        // (merge_blocks_to_segments / init_parallel_merge). A single flush never spills and takes the
        // direct write_single_flush* path, which does not need it. So there is no build-time force
        // here; the decision follows the data volume (whether the load actually spills).
        if (_load_spill_block_mgr == nullptr || !_load_spill_block_mgr->is_initialized()) {
            // Pass txn_id to LoadSpillBlockManager so that spill files are placed under
            // the flat layout <tablet_root>/load_spill_txns/<txn_id_hex>_<load_id>_<frag_id>_<seq>,
            // enabling offline vacuum to reclaim expired entries by comparing the leading
            // hex txn_id against the cluster-wide min_active_txn_id.
            _load_spill_block_mgr = std::make_unique<LoadSpillBlockManager>(
                    UniqueId(_load_id).to_thrift(),
                    UniqueId(_tablet_id, _txn_id)
                            .to_thrift(), // use tablet id + txn id to generate fragment instance id
                    _tablet_manager->tablet_root_location(_tablet_id), nullptr,
                    StorageEnv::GetInstance()->spill_dir_mgr(),
                    /*enable_flat_layout=*/true, _txn_id);
            RETURN_IF_ERROR(_load_spill_block_mgr->init());
        }
        // Init SpillMemTableSink
        _mem_table_sink =
                std::make_unique<SpillMemTableSink>(_load_spill_block_mgr.get(), _tablet_writer.get(), _profile,
                                                    _preserve_txn_delete_order, _adaptive_load_spill_merge);
        // Use concurrent flush token to improve the flush speed when spilling is enabled.
        // PERFORMANCE: Concurrent mode allows multiple memtables to flush in parallel,
        // which improves throughput when data is spilled to temporary storage before
        // being merged and written to final segments. The slot_idx ensures correct
        // ordering during the final merge phase.
        _flush_token = StorageEngine::instance()->lake_memtable_flush_executor()->create_flush_token(
                ThreadPool::ExecutionMode::CONCURRENT);
    } else {
        // Init normal TabletWriterSink
        _mem_table_sink = std::make_unique<TabletWriterSink>(_tablet_writer.get());
        // Use serial flush token to ensure all mem-tables from one tablet are flushed in order.
        // CORRECTNESS: Serial mode is required for non-spill scenario because data is written
        // directly to segments, and segment files must be created in the correct order to
        // maintain data consistency and allow proper delta file management.
        _flush_token = StorageEngine::instance()->lake_memtable_flush_executor()->create_flush_token(
                ThreadPool::ExecutionMode::SERIAL);
    }
    if (_flush_token == nullptr) {
        return Status::InternalError(fmt::format(
                "Failed to create flush token for delta writer, tablet_id={}, txn_id={}", _tablet_id, _txn_id));
    }
    return Status::OK();
}

void DeltaWriterImpl::init_memtable_schema() {
    _write_schema_for_mem_table = MemTable::convert_schema(_write_schema, _slots);
    if (_flexible_partial_update) {
        // init_write_schema() appends "__cset__" as the last column of _write_schema, and "__op", when
        // the load has it, follows it in the memtable schema.
        const int cset_column = static_cast<int>(_write_schema->num_columns()) - 1;
        const int last_field = static_cast<int>(_write_schema_for_mem_table.num_fields()) - 1;
        DCHECK_EQ(LOAD_CSET_COLUMN, _write_schema_for_mem_table.field(cset_column)->name());
        const int op_column = last_field > cset_column ? last_field : -1;
        _flexible_row_merger =
                std::make_unique<FlexibleRowMerger>(_txn_id, _write_schema_for_mem_table, cset_column, op_column);
        // MemTable::insert() fills memtable column i from slot i.
        _cset_slot_id = (*_slots)[cset_column]->id();
        _op_slot_id = op_column >= 0 ? (*_slots)[op_column]->id() : -1;
        // A memtable always holds the key columns, "__cset__" and "__op"; the value columns join it as rows
        // declare them (see flexible_columns()).
        _flexible_declared.assign(_write_schema_for_mem_table.num_fields(), 0);
        for (size_t f = 0; f < _write_schema_for_mem_table.num_key_fields(); ++f) {
            _flexible_declared[f] = 1;
        }
        _flexible_declared[cset_column] = 1;
        if (op_column >= 0) {
            _flexible_declared[op_column] = 1;
        }
    }

    // A flexible partial update appends a synthetic "__cset__" column to _write_schema that maps to
    // no tablet column, so _write_schema may hold one column more than the tablet schema and
    // _write_column_ids is exactly one shorter than _write_schema.
    const size_t synthetic_columns = _flexible_partial_update ? 1 : 0;
    DCHECK_LE(_write_schema->num_columns(), _tablet_schema->num_columns() + synthetic_columns);
    DCHECK_GE(_write_schema_for_mem_table.num_fields(), _write_schema->num_columns());
    if (_write_schema->num_columns() < _tablet_schema->num_columns()) {
        DCHECK_EQ(_write_column_ids.size() + synthetic_columns, _write_schema->num_columns());
    }
}

void DeltaWriterImpl::init_partial_update_buffer_limit() {
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS && is_partial_update() &&
        _partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE &&
        _partial_update_mode != PartialUpdateMode::COLUMN_UPSERT_MODE) {
        // calucate max buffer rows for partial update (row mode).
        int64_t avg_row_size = _tablet_manager->get_average_row_size_from_latest_metadata(_tablet_id);
        if (avg_row_size <= 0) {
            // If tablet is a new created tablet and has no historical data, average_row_size is 0
            // And we use schema size as average row size. If there are complex type(i.e. BITMAP/ARRAY) or varchar,
            // we will consider it as 16 bytes.
            avg_row_size = _tablet_schema->estimate_row_size(16);
        }
        if (avg_row_size > 0) {
            _max_buffer_rows = _max_buffer_size / avg_row_size;
        }
    }
}

StatusOr<std::shared_ptr<const MemTable::FlexibleColumns>> DeltaWriterImpl::flexible_columns() {
    const size_t num_declared = std::count(_flexible_declared.begin(), _flexible_declared.end(), 1);
    // The declared fields only grow, so the same count means the same set.
    if (_flexible_columns != nullptr && _flexible_columns->fields.size() == num_declared) {
        return _flexible_columns;
    }
    // The memtable fills field i from slot i (MemTable::insert()); MemTable::prepare() reports a mismatch.
    if (_slots->size() != _write_schema_for_mem_table.num_fields()) {
        return Status::InternalError(fmt::format(
                "flexible partial update: tablet {} has {} memtable columns but the load carries {} columns, so the "
                "load was planned against another version of the table schema. Retry the load",
                _tablet_id, _write_schema_for_mem_table.num_fields(), _slots->size()));
    }
    auto columns = std::make_shared<MemTable::FlexibleColumns>();
    std::vector<int32_t> segment_columns;
    for (uint32_t f = 0; f < _flexible_declared.size(); ++f) {
        if (!_flexible_declared[f]) {
            continue;
        }
        columns->fields.push_back(f);
        columns->slots.push_back((*_slots)[f]);
        // "__op" is the one memtable field past the columns of _write_schema.
        if (f < _write_schema->num_columns()) {
            segment_columns.push_back(static_cast<int32_t>(f));
        }
    }
    columns->schema = std::make_unique<Schema>(&_write_schema_for_mem_table, columns->fields);
    if (segment_columns.size() == _write_schema->num_columns()) {
        columns->segment_schema = _write_schema;
    } else {
        columns->segment_schema = TabletSchema::create(_write_schema, segment_columns);
    }
    _flexible_columns = std::move(columns);
    return _flexible_columns;
}

Status DeltaWriterImpl::widen_flexible_memtable(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size) {
    if (_cset_slot_id < 0 || !chunk.is_slot_exist(_cset_slot_id)) {
        return Status::InternalError(
                fmt::format("flexible partial update: the load chunk has no \"{}\" column", LOAD_CSET_COLUMN));
    }
    ASSIGN_OR_RETURN(bool grew, _flexible_row_merger->mark_declared(*chunk.get_column_by_slot_id(_cset_slot_id),
                                                                    indexes, indexes_size, &_flexible_declared));
    if (!grew) {
        return Status::OK();
    }
    ASSIGN_OR_RETURN(auto columns, flexible_columns());
    return _mem_table->widen(std::move(columns));
}

inline Status DeltaWriterImpl::reset_memtable() {
    RETURN_IF_ERROR(build_schema_and_writer());
    // Install the memtable only once prepare() accepts it. write() skips this function while _mem_table is set, so a
    // memtable left behind by a failed prepare() -- e.g. slots that do not match the write schema -- would take the
    // next write as is, from another sink instance or a later batch of this writer's queue.
    std::unique_ptr<MemTable> mem_table;
    std::shared_ptr<const MemTable::FlexibleColumns> memtable_columns;
    if (_flexible_row_merger != nullptr) {
        ASSIGN_OR_RETURN(memtable_columns, flexible_columns());
        mem_table = std::make_unique<MemTable>(_tablet_id, memtable_columns->schema.get(), &memtable_columns->slots,
                                               _mem_table_sink.get(), _merge_condition, _mem_tracker);
    } else if (_slots != nullptr || !_merge_condition.empty()) {
        mem_table = std::make_unique<MemTable>(_tablet_id, &_write_schema_for_mem_table, _slots, _mem_table_sink.get(),
                                               _merge_condition, _mem_tracker);
    } else {
        mem_table = std::make_unique<MemTable>(_tablet_id, &_write_schema_for_mem_table, _mem_table_sink.get(),
                                               _max_buffer_size, _mem_tracker);
    }

    if (memtable_columns != nullptr) {
        mem_table->set_flexible_row_merger(_flexible_row_merger.get(), std::move(memtable_columns));
    }

    PrimaryKeyEncodingType pk_encoding_type = PrimaryKeyEncodingType::PK_ENCODING_TYPE_NONE;
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS) {
        ASSIGN_OR_RETURN(pk_encoding_type, _tablet_schema->primary_key_encoding_type_or_error());
    }
    RETURN_IF_ERROR(mem_table->prepare(pk_encoding_type));
    mem_table->set_write_buffer_row(_max_buffer_rows);
    _mem_table = std::move(mem_table);
    return Status::OK();
}

inline Status DeltaWriterImpl::flush_async() {
    // Fast-fail if writer has been cancelled.
    auto cancel_st = current_cancel_status();
    if (!cancel_st.ok()) {
        return cancel_st;
    }

    Status st;
    if (_mem_table != nullptr) {
        DeferOp defer([this] {
            _mem_table.reset();
            _last_write_ts = 0;
        });

        // When parallel memtable finalize is enabled, the finalize operation is deferred to
        // the flush thread (see FlushToken::_flush_memtable). This allows the write thread to
        // continue inserting data into a new memtable in parallel.
        // However, if auto-increment columns need to be filled, we must finalize here in the
        // write thread because auto-increment ID assignment requires the finalized result chunk
        // and must be completed before the memtable is submitted for async flush.
        if (_miss_auto_increment_column || !config::enable_parallel_memtable_finalize) {
            RETURN_IF_ERROR(_mem_table->finalize());
            if (_miss_auto_increment_column && _mem_table->get_result_chunk() != nullptr) {
                RETURN_IF_ERROR(fill_auto_increment_id(*_mem_table->get_result_chunk()));
            }
        }
        st = _flush_token->submit(
                std::move(_mem_table), _eos, [this](SegmentPBPtr seg, bool eos, int64_t flush_data_size) {
                    if (_immutable_tablet_size > 0 && !_is_immutable.load(std::memory_order_relaxed)) {
                        if (seg) {
                            _tablet_manager->add_in_writing_data_size(_tablet_id, seg->data_size());
                        } else if (flush_data_size > 0) {
                            // When enable load spill, seg is nullptr, so we need to use flush_data_size
                            _tablet_manager->add_in_writing_data_size(_tablet_id, flush_data_size);
                        }
                        if (_tablet_manager->in_writing_data_size(_tablet_id) > _immutable_tablet_size) {
                            _is_immutable.store(true, std::memory_order_relaxed);
                        }
                        VLOG(2) << "flush memtable, tablet=" << _tablet_id << ", txn=" << _txn_id
                                << " _immutable_tablet_size=" << _immutable_tablet_size
                                << ", flush data size=" << (seg ? seg->data_size() : flush_data_size)
                                << ", in_writing_data_size=" << _tablet_manager->in_writing_data_size(_tablet_id)
                                << ", is_immutable=" << _is_immutable.load(std::memory_order_relaxed);
                    }
                });
    }
    return st;
}

inline Status DeltaWriterImpl::init_tablet_schema() {
    if (_tablet_schema != nullptr) {
        return Status::OK();
    }
    ASSIGN_OR_RETURN(auto tablet, _tablet_manager->get_tablet(_tablet_id));
    TabletMetadataPtr latest_metadata = _tablet_manager->get_latest_cached_tablet_metadata(_tablet_id);
    TableSchemaKeyPB schema_key;
    schema_key.set_schema_id(_schema_id);
    schema_key.set_db_id(_db_id);
    schema_key.set_table_id(_table_id);
    ASSIGN_OR_RETURN(_tablet_schema, _tablet_manager->table_schema_service()->get_schema_for_load(
                                             schema_key, _tablet_id, _txn_id, latest_metadata));
    return Status::OK();
}

inline Status DeltaWriterImpl::manual_flush() {
    SCOPED_THREAD_LOCAL_MEM_SETTER(_mem_tracker, false);
    return flush_async();
}

inline Status DeltaWriterImpl::flush() {
    RETURN_IF_ERROR(flush_async());
    MonotonicStopWatch watch;
    watch.start();
    DeferOp defer([&] {
        ADD_COUNTER_RELAXED(_stats.write_wait_flush_time_ns, watch.elapsed_time());
        StorageMetrics::instance()->delta_writer_wait_flush_task_total.increment(1);
        StorageMetrics::instance()->delta_writer_wait_flush_duration_us.increment(watch.elapsed_time() /
                                                                                  NANOSECS_PER_USEC);
    });
    if (_flush_token == nullptr) {
        // This will happen when flush is invoked before any write.
        return Status::OK();
    }
    return _flush_token->wait();
}

// Wait for flush tasks with memory pressure awareness.
// This method implements a smart waiting strategy:
// - Polls every 1000ms to check flush completion and memory status
// - Continues waiting while memory usage exceeds 70% of the limit AND flush is not complete
// - Returns immediately if all flush tasks are done OR memory pressure is relieved
// This approach balances between:
// 1. Allowing the write thread to continue early when memory is available
// 2. Preventing OOM by waiting when memory pressure is high
// @param tracker: The memory tracker to check for memory pressure. This should be
//                 the tracker that triggered the flush (either _mem_tracker or its parent).
Status DeltaWriterImpl::wait_for_flush_token(MemTracker* tracker) {
    if (_flush_token == nullptr) {
        // This will happen when flush is invoked before any write.
        return Status::OK();
    }
    bool wait_finish = false;
    do {
        ASSIGN_OR_RETURN(wait_finish, _flush_token->wait_for(1000 /* ms */));
    } while (tracker != nullptr && tracker->limit_exceeded_by_ratio(70) && !wait_finish);
    return Status::OK();
}

// To developers: Do NOT perform any I/O in this method, because this method may be invoked
// in a bthread.
Status DeltaWriterImpl::open() {
    SCOPED_THREAD_LOCAL_MEM_SETTER(_mem_tracker, false);
    if (_bundle_writable_file_context) {
        _bundle_writable_file_context->increase_active_writers();
    }
    // Record the time when DeltaWriter is opened for write amplification tracking
    _begin_time_ms = UnixMillis();
    return Status::OK();
}

Status DeltaWriterImpl::check_partial_update_with_sort_key(const Chunk& chunk) {
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS && _partial_schema_with_sort_key_conflict) {
        bool ok = true;
        if (_slots != nullptr && _slots->back()->col_name() == "__op") {
            size_t op_column_id = chunk.num_columns() - 1;
            const auto& op_column = chunk.get_column_by_index(op_column_id);
            RawDataVisitor visitor;
            RETURN_IF_ERROR(op_column->accept(&visitor));
            const auto* ops = visitor.result();
            if (_flexible_partial_update) {
                // Only a delete writes no row. MemTable::_split_upserts_deletes() writes a row whose op is neither
                // UPSERT nor DELETE as an upsert when its memtable holds no delete, so a flexible load treats such
                // a row as an upsert here, as check_flexible_rows_with_sort_key() does.
                ok = std::all_of(ops, ops + chunk.num_rows(), [](auto op) { return op == TOpType::DELETE; });
            } else {
                ok = !std::any_of(ops, ops + chunk.num_rows(), [](auto op) { return op == TOpType::UPSERT; });
            }
        } else {
            ok = false;
        }
        if (!ok) {
            string msg;
            if (_partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
                msg = "partial update on table with sort key must provide all sort key columns";
            } else {
                msg = "column mode partial update on table with sort key cannot update sort key column";
            }
            LOG(WARNING) << msg;
            return Status::NotSupported(msg);
        }
    }
    return Status::OK();
}

// A flexible row writes only the columns of its column set and carries a placeholder in the others. The
// memtable orders the rows of a segment by the sort key, and the publish keeps that order when it fills in the
// columns a row omits, so a row that omitted a value column of the sort key would be ordered by its placeholder
// and leave the segment out of order for its short key index. check_partial_update_with_sort_key() rejects a
// load whose columns lack a sort key column; this applies the same rule to every upsert row. It runs here, before
// the rows enter the memtable, so that the load fails on the chunk that carries such a row, and whether it fails
// depends on the rows the load sends, not on the rows that are left once the memtable merges a key's rows. A
// delete needs only the primary key.
Status DeltaWriterImpl::check_flexible_rows_with_sort_key(const Chunk& chunk, const uint32_t* indexes,
                                                          uint32_t indexes_size) {
    if (_flexible_row_merger == nullptr || !_flexible_row_merger->sort_key_has_value_columns()) {
        return Status::OK();
    }
    const ColumnPtr& cset_column = chunk.get_column_by_slot_id(_cset_slot_id);
    const bool cset_is_const = cset_column->is_constant();
    const auto* set_ids =
            down_cast<const Int16Column*>(ColumnHelper::get_data_column(cset_column.get()))->immutable_data().data();
    const int8_t* ops = nullptr;
    bool ops_is_const = false;
    if (_op_slot_id >= 0) {
        const ColumnPtr& op_column = chunk.get_column_by_slot_id(_op_slot_id);
        ops_is_const = op_column->is_constant();
        ops = down_cast<const Int8Column*>(ColumnHelper::get_data_column(op_column.get()))->immutable_data().data();
    }
    for (uint32_t i = 0; i < indexes_size; ++i) {
        const uint32_t row = indexes[i];
        // Only a delete is exempt. MemTable::_split_upserts_deletes() writes a row whose op is neither UPSERT nor
        // DELETE as an upsert when its memtable holds no delete, so such a row is checked like an upsert.
        if (ops != nullptr && ops[ops_is_const ? 0 : row] == TOpType::DELETE) {
            continue;
        }
        const int16_t set_id = set_ids[cset_is_const ? 0 : row];
        if (UNLIKELY(set_id < 0)) {
            return Status::InternalError(fmt::format("flexible partial update: invalid set-id {}", set_id));
        }
        if (static_cast<size_t>(set_id) >= _omitted_sort_key_column_of_set.size()) {
            _omitted_sort_key_column_of_set.resize(static_cast<size_t>(set_id) + 1, kSetUnchecked);
        }
        int32_t& omitted = _omitted_sort_key_column_of_set[set_id];
        if (UNLIKELY(omitted == kSetUnchecked)) {
            ASSIGN_OR_RETURN(omitted, _flexible_row_merger->first_omitted_sort_key_column(set_id));
        }
        if (LIKELY(omitted == kSetDeclaresSortKey)) {
            continue;
        }
        const auto column = _write_schema_for_mem_table.field(omitted)->name();
        // Neither the log nor the error carries the row's key, which is the user's data: the async delta writer
        // logs the error too. The column name tells the loader which field its rows lack.
        LOG(WARNING) << "flexible partial update: an upsert row omits sort key column '" << column
                     << "', tablet_id=" << _tablet_id << " txn_id=" << _txn_id;
        return Status::NotSupported(fmt::format(
                "flexible partial update on table with sort key must provide all sort key columns in every row "
                "except a delete, but a row omits sort key column '{}'",
                column));
    }
    return Status::OK();
}

Status DeltaWriterImpl::write(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size) {
    SCOPED_THREAD_LOCAL_MEM_SETTER(_mem_tracker, false);
    // A column addresses its bytes with uint32 offsets, so a chunk wider than that cannot be
    // carried through to apply. Fail the load here, where the statement can still be retried with
    // less data per batch, rather than let it commit and leave apply to fail on every retry.
    RETURN_IF_ERROR(ChunkHelper::reject_if_over_capacity(chunk, "load chunk", _tablet_id, _txn_id));

    // Fast-fail if writer has been cancelled.
    auto cancel_st = current_cancel_status();
    if (!cancel_st.ok()) {
        return cancel_st;
    }

    if (_mem_table == nullptr) {
        // When loading memory usage is larger than hard limit, we will reject new loading task.
        if (!config::enable_new_load_on_memory_limit_exceeded &&
            is_tracker_hit_hard_limit(RuntimeEnv::GetInstance()->load_mem_tracker(),
                                      config::load_process_max_memory_hard_limit_ratio)) {
            return Status::MemoryLimitExceeded(
                    "memory limit exceeded, please reduce load frequency or increase config "
                    "`load_process_max_memory_hard_limit_ratio` or add more BE nodes");
        }
        RETURN_IF_ERROR(reset_memtable());
    }
    if (_flexible_row_merger != nullptr) {
        RETURN_IF_ERROR(widen_flexible_memtable(chunk, indexes, indexes_size));
    }
    RETURN_IF_ERROR(check_partial_update_with_sort_key(chunk));
    RETURN_IF_ERROR(check_flexible_rows_with_sort_key(chunk, indexes, indexes_size));
    ADD_COUNTER_RELAXED(_stats.write_count, 1);
    ADD_COUNTER_RELAXED(_stats.row_count, indexes_size);
    ADD_COUNTER_RELAXED(_stats.input_bytes, chunk.bytes_usage());
    auto start_time = MonotonicNanos();
    DeferOp defer([&]() { ADD_COUNTER_RELAXED(_stats.write_time_ns, MonotonicNanos() - start_time); });
    _last_write_ts = butil::gettimeofday_s();
    auto res = _mem_table->insert(chunk, indexes, 0, indexes_size);
    if (!res.ok()) {
        return res.status();
    }
    auto full = res.value();
    // Memory pressure handling with parallel finalize optimization:
    // - When memory limit is exceeded, trigger async flush and wait with memory awareness
    // - The wait_for_flush_token() will block until memory drops below 70% threshold
    // - When memtable is full but no memory pressure, only trigger async flush without waiting,
    //   allowing the write thread to continue inserting into a new memtable immediately
    if (_mem_tracker->limit_exceeded()) {
        VLOG(2) << "Flushing memory table due to memory limit exceeded";
        RETURN_IF_ERROR(flush_async());
        RETURN_IF_ERROR(wait_for_flush_token(_mem_tracker));
        ADD_COUNTER_RELAXED(_stats.memory_exceed_count, 1);
    } else if (_mem_tracker->parent() && _mem_tracker->parent()->limit_exceeded()) {
        VLOG(2) << "Flushing memory table due to parent memory limit exceeded";
        RETURN_IF_ERROR(flush_async());
        RETURN_IF_ERROR(wait_for_flush_token(_mem_tracker->parent()));
        ADD_COUNTER_RELAXED(_stats.memory_exceed_count, 1);
    } else if (full) {
        // Memtable is full but memory is sufficient - just submit for async flush
        // without waiting, enabling parallel processing
        RETURN_IF_ERROR(flush_async());
        ADD_COUNTER_RELAXED(_stats.memtable_full_count, 1);
    }
    return Status::OK();
}

Status DeltaWriterImpl::init_write_schema() {
    if (_tablet_schema == nullptr) {
        return Status::InternalError("init_write_schema() must be invoked after init_tablet_schema()");
    }
    // default value of _write_schema is _tablet_schema
    _write_schema = _tablet_schema;
    if (_slots == nullptr) {
        // The hidden "__cset__" column of a flexible load is one of its slots.
        if (_flexible_partial_update) {
            return Status::InternalError("flexible partial update: the load has no slot descriptors");
        }
        return Status::OK();
    }
    const auto has_op_column = (this->_slots->size() > 0 && this->_slots->back()->col_name() == "__op");
    const auto write_columns = has_op_column ? _slots->size() - 1 : _slots->size();

    // Flexible partial update: _flexible_partial_update is the explicit PTabletWriterOpenRequest flag, and
    // when it is set FE has injected the hidden "__cset__" SMALLINT slot directly before "__op". FE plans
    // it only for primary key tables, in row mode and without merge_condition; reject anything else here,
    // before any data is written, because the apply has no flexible-aware path for it.
    if (_flexible_partial_update) {
        if (_tablet_schema->keys_type() != KeysType::PRIMARY_KEYS) {
            return Status::NotSupported("flexible partial update is only supported on primary key tables");
        }
        // Only the row-mode apply (partial_update_mode=flexible_row) understands the per-row column sets. The
        // column-mode apply would overlay the update files' NULL placeholders onto every column a row did
        // not declare; that mode is not supported yet.
        if (_partial_update_mode != PartialUpdateMode::ROW_MODE) {
            return Status::NotSupported(
                    "flexible partial update is only supported in row mode (partial_update_mode=flexible_row)");
        }
        if (!_merge_condition.empty()) {
            return Status::NotSupported("flexible partial update combined with merge_condition is not supported");
        }
        // A sort key may hold value columns: every row that is not a delete must carry them, which
        // check_partial_update_with_sort_key() and check_flexible_rows_with_sort_key() enforce.
    }

    // maybe partial update, change to partial tablet schema.
    // A flexible load always takes this branch: when it lists every column of the table, write_columns
    // (which counts "__cset__" but not "__op") is not below num_columns, yet "__cset__" must still be
    // appended to _write_schema -- MemTable::convert_schema expects it there, and without it the memtable
    // chunk would have one column fewer than _slots.
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS &&
        (write_columns < _tablet_schema->num_columns() || _flexible_partial_update)) {
        _write_column_ids.reserve(write_columns);
        for (auto i = 0; i < write_columns; ++i) {
            const auto& slot_col_name = (*_slots)[i]->col_name();
            // "__cset__" is not a tablet column: it stays out of _write_column_ids (which keeps meaning
            // the real columns this load writes) and is appended to the write schema below.
            if (_flexible_partial_update && slot_col_name == LOAD_CSET_COLUMN) {
                continue;
            }
            int32_t index = _tablet_schema->field_index(slot_col_name);
            if (index < 0) {
                return Status::InvalidArgument(strings::Substitute("Invalid column name: $0", slot_col_name));
            }
            _write_column_ids.push_back(index);
        }
        auto sort_key_idxes = _tablet_schema->sort_key_idxes();
        std::sort(sort_key_idxes.begin(), sort_key_idxes.end());
        _partial_schema_with_sort_key_conflict = starrocks::DeltaWriter::is_partial_update_with_sort_key_conflict(
                _partial_update_mode, _write_column_ids, sort_key_idxes, _tablet_schema->num_key_columns());
        auto write_schema = TabletSchema::create(_tablet_schema, _write_column_ids);
        if (_flexible_partial_update) {
            // The per-row set-id travels into the written segment as a real column under a reserved
            // unique id, LAST, so it shifts no real column (see _write_column_ids).
            TabletColumn cset_col(STORAGE_AGGREGATE_REPLACE, LogicalType::TYPE_SMALLINT, /*is_nullable=*/false);
            cset_col.set_name(LOAD_CSET_COLUMN);
            cset_col.set_unique_id(kCsetReservedColumnUid);
            cset_col.set_length(sizeof(int16_t));
            write_schema->append_column(cset_col);
        }
        _write_schema = write_schema;
    }

    auto sort_key_idxes = _write_schema->sort_key_idxes();
    std::sort(sort_key_idxes.begin(), sort_key_idxes.end());
    bool auto_increment_in_sort_key = false;
    for (auto& idx : sort_key_idxes) {
        auto& col = _write_schema->column(idx);
        if (col.is_auto_increment()) {
            auto_increment_in_sort_key = true;
            break;
        }
    }

    if (auto_increment_in_sort_key && _miss_auto_increment_column) {
        LOG(WARNING) << "auto increment column in sort key do not support partial update";
        return Status::NotSupported("auto increment column in sort key do not support partial update");
    }
    return Status::OK();
}

bool DeltaWriterImpl::is_partial_update() const {
    // A flexible load is a partial update even when the union of its column sets covers every column:
    // _write_schema (those columns plus "__cset__") is then not narrower than the tablet schema, but each
    // row still writes only the columns it declares.
    return _flexible_partial_update || _write_schema->num_columns() < _tablet_schema->num_columns();
}

Status DeltaWriterImpl::fold_column_set_dict(TxnLogPB_OpWrite* op_write) const {
    // Every flushed row carries a set id of this writer's dictionary (FlexibleRowMerger), which the merge of
    // each memtable filled from the load's dictionary. A missing dictionary cannot be read as "no column
    // sets": applied as a plain partial update, the load would overwrite every column a row did not
    // declare with its NULL placeholder. Fail the load instead.
    const auto column_sets = _flexible_row_merger != nullptr ? _flexible_row_merger->column_sets()
                                                             : std::vector<std::vector<uint32_t>>();
    if (column_sets.empty()) {
        if (op_write->rowset().num_rows() > 0) {
            return Status::InternalError(fmt::format(
                    "flexible partial update: the per-row column-set dictionary of txn {} is missing on this node",
                    _txn_id));
        }
        // Nothing was written, so there is no set-id to decode.
        return Status::OK();
    }
    auto* txn_meta = op_write->mutable_txn_meta();
    for (const auto& columns : column_sets) {
        auto* set_pb = txn_meta->add_distinct_column_sets();
        for (auto column : columns) {
            // The sets hold memtable columns, the first of which are the columns of _write_schema; the
            // merger never lists "__cset__" or "__op".
            DCHECK_LT(column, _write_schema->num_columns());
            set_pb->add_column_unique_ids(_write_schema->column(column).unique_id());
        }
    }
    txn_meta->set_flexible_partial_update(true);
    return Status::OK();
}

Status DeltaWriterImpl::merge_blocks_to_segments() {
    if (auto spill_sink = dynamic_cast<SpillMemTableSink*>(_mem_table_sink.get())) {
        // merge spill blocks to segments
        RETURN_IF_ERROR(spill_sink->merge_blocks_to_segments());
    }
    return Status::OK();
}

Status DeltaWriterImpl::finish() {
    // Fast-fail cancelled writer before any schema/tablet writer initialization.
    auto cancel_st = current_cancel_status();
    if (!cancel_st.ok()) {
        return cancel_st;
    }

    _eos = true;
    SCOPED_THREAD_LOCAL_MEM_SETTER(_mem_tracker, false);
    RETURN_IF_ERROR(build_schema_and_writer());
    RETURN_IF_ERROR(flush());
    RETURN_IF_ERROR(merge_blocks_to_segments());
    // Merging spilled blocks can take long and does not observe cancel(). A cancel that arrived meanwhile must
    // still fail the load before the tablet writer is marked finished: close() deletes the files of an unfinished
    // writer only, and nothing else deletes them when the load is aborted before its txn log is persisted.
    RETURN_IF_ERROR(current_cancel_status());
    RETURN_IF_ERROR(_tablet_writer->finish());
    if (_bundle_writable_file_context) {
        RETURN_IF_ERROR(_bundle_writable_file_context->decrease_active_writers());
    }
    return Status::OK();
}

StatusOr<TxnLogPtr> DeltaWriterImpl::finish_with_txnlog(DeltaWriterFinishMode mode) {
    SCOPED_THREAD_LOCAL_MEM_SETTER(_mem_tracker, false);
    MonotonicStopWatch watch;
    watch.start();
    DeferOp defer([&] {
        ADD_COUNTER_RELAXED(_stats.finish_time_ns, watch.elapsed_time());
        StorageMetrics::instance()->delta_writer_commit_task_total.increment(1);
    });
    RETURN_IF_ERROR(finish());
    auto wait_flush_ts = watch.elapsed_time();
    ADD_COUNTER_RELAXED(_stats.finish_wait_flush_time_ns, wait_flush_ts);
    StorageMetrics::instance()->delta_writer_wait_flush_task_total.increment(1);
    StorageMetrics::instance()->delta_writer_wait_flush_duration_us.increment(wait_flush_ts / NANOSECS_PER_USEC);

    if (UNLIKELY(_txn_id < 0)) {
        return Status::InvalidArgument(fmt::format("negative txn id: {}", _txn_id));
    }

    ASSIGN_OR_RETURN(auto tablet, _tablet_manager->get_tablet(_tablet_id));
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(_tablet_id);
    txn_log->set_txn_id(_txn_id);
    txn_log->set_partition_id(_partition_id);
    if (_is_multi_statements_txn) {
        *txn_log->mutable_load_id() = _load_id;
    }
    auto op_write = txn_log->mutable_op_write();
    auto table_schema_key = op_write->mutable_schema_key();
    table_schema_key->set_db_id(_db_id);
    table_schema_key->set_table_id(_table_id);
    table_schema_key->set_schema_id(_tablet_schema->id());

    for (const auto& f : _tablet_writer->segments()) {
        uint32_t segment_idx = op_write->rowset().segment_metas_size();
        f.to_proto(segment_idx, op_write->mutable_rowset()->add_segment_metas());
    }
    {
        const auto& del_op_offsets = _tablet_writer->del_op_offsets();
        size_t del_idx = 0;
        for (const auto& f : _tablet_writer->dels()) {
            auto* del_meta = op_write->add_dels_meta();
            to_file_meta_pb(f, del_meta);
            ++del_idx;
        }
        // Carry the per-del op_offset (parallel to dels_meta, index by del_id) so the apply/persist
        // path can preserve in-transaction upsert/delete ordering. A kUnknownDelOpOffset entry (spill /
        // concurrent flush) keeps the array aligned and is read as "not recorded" -> max segment id.
        // Only emitted when the effective preserve-order snapshot is on (pk_preserve_txn_delete_order_enabled
        // -- the config, which defaults on, OR any separate-sort-key table). The separate-sort-key path
        // MUST emit it: its parallel merge can split a key's DELETE and later re-UPSERT across tasks, and
        // without the offsets the earlier del file would erase the later re-insert. This is new on-disk
        // state (del_op_offsets) that a pre-feature BE (rollback / not-yet-upgraded node / cross-version
        // OpReplication target) would misread; its read side must be deployed fleet-wide before relying on
        // it (see the seg_delvecs read-side backport).
        if (_preserve_txn_delete_order) {
            for (size_t i = 0; i < del_idx; ++i) {
                op_write->add_del_op_offsets(i < del_op_offsets.size() ? del_op_offsets[i] : kUnknownDelOpOffset);
            }
        }
        // Carry the per-del tombstone count (parallel to dels_meta, index by del_id). Unlike
        // del_op_offsets this has no downgrade-safety concern: a pre-fix reader simply ignores
        // DelfileWithRowsetId.num_rows, so it is emitted unconditionally.
        const auto& del_num_rows = _tablet_writer->del_num_rows();
        for (size_t i = 0; i < del_idx; ++i) {
            op_write->add_del_num_rows(i < del_num_rows.size() ? del_num_rows[i] : 0);
        }
    }
    for (const auto& sst : _tablet_writer->ssts()) {
        to_file_meta_pb(sst, op_write->add_ssts());
    }
    for (auto& sst_range : _tablet_writer->sst_ranges()) {
        op_write->add_sst_ranges()->CopyFrom(sst_range);
    }
    // Per-segment dedup delete vectors from the unsort SST writer (separate-sort-key PK). Kept
    // parallel to `ssts` by index; an entry with no data means that segment had no dedup losers.
    // The bitmap version is a placeholder here; publish stamps it with the real tablet version.
    // Only the separate-sort-key path can leave intra-segment duplicate-PK losers, so only it emits
    // seg_delvecs: the common sort-key==PK path would otherwise append one empty entry per SST (and hand
    // a pre-feature publisher an unknown field for no reason). Publish guards missing indices as empty,
    // so emitting nothing here is equivalent to emitting all-empty entries.
    if (_tablet_schema->has_separate_sort_key()) {
        for (const auto& seg_del_rowids : _tablet_writer->seg_delvecs()) {
            auto* seg_delvec_pb = op_write->add_seg_delvecs();
            if (!seg_del_rowids.empty()) {
                DelVector dv;
                dv.init(0 /* version stamped at publish */, seg_del_rowids.data(), seg_del_rowids.size());
                seg_delvec_pb->set_version(0);
                seg_delvec_pb->set_data(dv.save());
            }
        }
    }
    // Threshold-based pre-built tombstone sstables for the del files, parallel to dels_meta.
    for (const auto& del_sst : _tablet_writer->del_ssts()) {
        to_file_meta_pb(del_sst, op_write->add_del_ssts());
    }
    for (auto& del_sst_range : _tablet_writer->del_sst_ranges()) {
        op_write->add_del_sst_ranges()->CopyFrom(del_sst_range);
    }
    op_write->mutable_rowset()->set_num_rows(_tablet_writer->num_rows());
    op_write->mutable_rowset()->set_data_size(_tablet_writer->data_size());
    op_write->mutable_rowset()->set_overlapped(op_write->rowset().segment_metas_size() > 1);
    // Mint the rowset's global uid here so it lives in the txn log and is inherited
    // identically by every split child this write may be cross-published to. This is a
    // freshly built op_write (no uid to inherit), so always assign one.
    tablet_reshard_helper::set_rowset_uid(op_write->mutable_rowset());

    // Column-mode PCU combined with condition update requires the condition column to be part of
    // the partial update column set: the handler compares old vs new values from the partial chunk
    // itself and cannot read the new value otherwise.
    if (is_partial_update() && !_merge_condition.empty() &&
        (_partial_update_mode == PartialUpdateMode::COLUMN_UPDATE_MODE ||
         _partial_update_mode == PartialUpdateMode::COLUMN_UPSERT_MODE)) {
        if (_write_schema->field_index(_merge_condition) == static_cast<size_t>(-1)) {
            return Status::NotSupported(fmt::format(
                    "partial update with column mode requires merge_condition column '{}' to be included in the "
                    "partial update column set",
                    _merge_condition));
        }
    }

    // handle partial update
    RowsetTxnMetaPB* rowset_txn_meta = _tablet_writer->rowset_txn_meta();
    if (rowset_txn_meta != nullptr) {
        if (is_partial_update()) {
            op_write->mutable_txn_meta()->CopyFrom(*rowset_txn_meta);
            for (auto i = 0; i < _write_schema->columns().size(); ++i) {
                const auto& tablet_column = _write_schema->column(i);
                // The synthetic "__cset__" column is physical in the written segment but maps to no
                // tablet column, so it stays out of partial_update_column_ids / unique_ids, which keep
                // meaning the union of the columns the rows write.
                if (_flexible_partial_update && tablet_column.unique_id() == kCsetReservedColumnUid) {
                    continue;
                }
                // Indexing _write_column_ids with a _write_schema subscript lines up only because
                // "__cset__" is the LAST column, so the skip above fires at the one index without an
                // entry. Moving it earlier would not crash; it would emit the wrong column id for every
                // column after it.
                DCHECK_LT(i, static_cast<int>(_write_column_ids.size()))
                        << "the synthetic __cset__ column must be last in _write_schema";
                op_write->mutable_txn_meta()->add_partial_update_column_ids(_write_column_ids[i]);
                op_write->mutable_txn_meta()->add_partial_update_column_unique_ids(tablet_column.unique_id());
            }
            if (_partial_update_mode != PartialUpdateMode::COLUMN_UPDATE_MODE) {
                // rewrite segments are useless now, just for compatibility
                for (auto i = 0; i < op_write->rowset().segment_metas_size(); i++) {
                    op_write->add_rewrite_segments_meta()->set_name(gen_segment_filename(_txn_id));
                }
            }
            // handle partial update
            op_write->mutable_txn_meta()->set_partial_update_mode(_partial_update_mode);
            if (_column_to_expr_value != nullptr) {
                for (auto& [name, value] : (*_column_to_expr_value)) {
                    op_write->mutable_txn_meta()->mutable_column_to_expr_value()->insert({name, value});
                }
            }
            if (_flexible_partial_update) {
                RETURN_IF_ERROR(fold_column_set_dict(op_write));
            }
        }
        // handle condition update
        if (_merge_condition != "") {
            op_write->mutable_txn_meta()->set_merge_condition(_merge_condition);
        }
        // handle auto increment
        if (_miss_auto_increment_column) {
            for (auto i = 0; i < _write_schema->num_columns(); ++i) {
                auto col = _write_schema->column(i);
                if (col.is_auto_increment()) {
                    /*
                        The auto increment id set here is inconsistent with the id in
                        full tablet schema. The id here is indicate the offset id of
                        auto increment column in partial segment file.
                    */
                    op_write->mutable_txn_meta()->set_auto_increment_partial_update_column_id(i);
                    break;
                }
            }

            if (op_write->rewrite_segments_meta_size() == 0) {
                // rewrite segments are useless now, just for compatibility
                for (auto i = 0; i < op_write->rowset().segment_metas_size(); i++) {
                    op_write->add_rewrite_segments_meta()->set_name(gen_segment_filename(_txn_id));
                }
            }
        }
    }
    auto prepare_txn_log_ts = watch.elapsed_time();
    ADD_COUNTER_RELAXED(_stats.finish_prepare_txn_log_time_ns, prepare_txn_log_ts - wait_flush_ts);
    if (mode == kWriteTxnLog) {
        Status res;
        FAIL_POINT_TRIGGER_ASSIGN_STATUS_OR_DEFAULT(load_commit_txn, res, COMMIT_TXN_FP_ACTION(_txn_id, _tablet_id),
                                                    tablet.put_txn_log(txn_log));
        RETURN_IF_ERROR(res);
        VLOG(2) << "Wrote txn log for tablet=" << _tablet_id << " txn=" << _txn_id
                << " load_id=" << UniqueId(_load_id).to_string();
    } else {
        if (_multi_node_write) {
            // Under multi-node write this log covers only the rows THIS node received, while the cache key
            // below claims to hold the tablet's whole transaction. publish consults that key before
            // reading the aggregated {txn_id}.logs and would stop at this partial log, dropping every
            // other node's data. Skipping the fill makes publish miss and read the aggregated file.
            VLOG(2) << "Skipped caching partial multi-node write txn log for tablet=" << _tablet_id
                    << " txn=" << _txn_id;
        } else if (_is_multi_statements_txn) {
            auto cache_key = _tablet_manager->txn_log_location(_tablet_id, _txn_id, _load_id);
            _tablet_manager->metacache()->cache_txn_log(MetacacheKey::txn_log(cache_key), txn_log);
        } else {
            auto cache_key = _tablet_manager->txn_log_location(_tablet_id, _txn_id);
            _tablet_manager->metacache()->cache_txn_log(MetacacheKey::txn_log(cache_key), txn_log);
        }
        VLOG(2) << "Cached txn log for tablet=" << _tablet_id << " txn=" << _txn_id
                << " load_id=" << UniqueId(_load_id).to_string();
    }
    auto put_txn_log_ts = watch.elapsed_time();
    auto commit_txn_duration_ns = put_txn_log_ts - prepare_txn_log_ts;
    ADD_COUNTER_RELAXED(_stats.finish_put_txn_log_time_ns, commit_txn_duration_ns);
    StorageMetrics::instance()->delta_writer_txn_commit_duration_us.increment(commit_txn_duration_ns /
                                                                              NANOSECS_PER_USEC);
    VLOG(2) << "txn_log: " << txn_log->DebugString();

    if (config::enable_tablet_write_log || _enable_tablet_write_log) {
        int64_t finish_time = UnixMillis();
        int32_t sst_output_files = static_cast<int32_t>(_tablet_writer->ssts().size());
        int64_t sst_output_bytes = 0;
        for (const auto& sst : _tablet_writer->ssts()) {
            sst_output_bytes += sst.size.value_or(0);
        }
        TabletWriteLogManager::instance()->add_load_log(
                get_backend_id().value_or(0), _txn_id, _tablet_id, _table_id, _partition_id, _stats.row_count,
                _stats.input_bytes, _tablet_writer->num_rows(), _tablet_writer->data_size(),
                op_write->rowset().segment_metas_size(), UniqueId(_load_id).to_string(), _begin_time_ms, finish_time,
                sst_output_files, sst_output_bytes);
    }

    return txn_log;
}

Status DeltaWriterImpl::fill_auto_increment_id(Chunk& chunk) {
    ASSIGN_OR_RETURN(auto tablet, _tablet_manager->get_tablet(_tablet_id));
    // 1. get pk column from chunk
    vector<uint32_t> pk_columns;
    pk_columns.reserve(_write_schema->num_key_columns());
    for (size_t i = 0; i < _write_schema->num_key_columns(); i++) {
        pk_columns.push_back((uint32_t)i);
    }
    Schema pkey_schema = ChunkHelper::convert_schema(_write_schema, pk_columns);
    MutableColumnPtr pk_column;
    ASSIGN_OR_RETURN(auto pk_encoding_type, _tablet_schema->primary_key_encoding_type_or_error());
    if (!PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, pk_encoding_type).ok()) {
        CHECK(false) << "create column for primary key encoder failed";
    }
    auto col = pk_column->clone();

    PrimaryKeyEncoder::encode(pkey_schema, chunk, 0, chunk.num_rows(), col.get(), pk_encoding_type);
    MutableColumns upserts;
    upserts.resize(1);
    upserts[0] = std::move(col);

    std::vector<uint64_t> rss_rowid_map(upserts[0]->size(), (uint64_t)((uint32_t)-1) << 32);
    std::vector<std::vector<uint64_t>*> rss_rowids;
    rss_rowids.resize(1);
    rss_rowids[0] = &rss_rowid_map;

    // 2. probe index
    auto metadata = _tablet_manager->get_latest_cached_tablet_metadata(_tablet_id);
    Status st;
    if (metadata != nullptr) {
        st = tablet.primary_key_mgr()->get_rowids_from_pkindex(tablet.id(), metadata->version(), upserts, &rss_rowids,
                                                               true);
    }

    Filter filter;
    uint32_t gen_num = 0;
    // There are two cases we should allocate full id for this chunk for simplicity:
    // 1. We can not get the tablet meta from cache.
    // 2. fail in seeking index
    if (metadata != nullptr && st.ok()) {
        for (unsigned long v : rss_rowid_map) {
            uint32_t rssid = v >> 32;
            if (rssid == (uint32_t)-1) {
                filter.emplace_back(1);
                ++gen_num;
            } else {
                filter.emplace_back(0);
            }
        }
    } else {
        gen_num = rss_rowid_map.size();
        filter.resize(gen_num, 1);
    }

    // 3. fill the non-existing rows
    std::vector<int64_t> ids(gen_num);
    RETURN_IF_ERROR(StorageEngine::instance()->get_next_increment_id_interval(_table_id, gen_num, ids));

    for (int i = 0; i < _write_schema->num_columns(); i++) {
        const TabletColumn& tablet_column = _write_schema->column(i);
        if (tablet_column.is_auto_increment()) {
            auto* column = chunk.get_column_raw_ptr_by_index(i);
            auto* int64_column = down_cast<Int64Column*>(column);
            RETURN_IF_ERROR(int64_column->fill_range(ids, filter));
            break;
        }
    }

    return Status::OK();
}

void DeltaWriterImpl::close() {
    SCOPED_THREAD_LOCAL_MEM_SETTER(_mem_tracker, false);
    auto start_time = MonotonicNanos();
    DeferOp defer([&] { ADD_COUNTER_RELAXED(_stats.close_time_ns, MonotonicNanos() - start_time); });
    if (_flush_token != nullptr) {
        auto st = _flush_token->wait();
        LOG_IF(WARNING, !st.ok()) << "flush token error: " << st;
        VLOG(3) << "Tablet_id: " << tablet_id() << ", flush stats: " << _flush_token->get_stats();
    }

    // Destruct variables manually for counting memory usage into |_mem_tracker|
    if (_tablet_writer != nullptr) {
        _tablet_writer->close();
    }
    _tablet_writer.reset();
    _mem_table.reset();
    _mem_table_sink.reset();
    // Lake spill files moved from per-load directory layout
    //   <root>/load_spill/<load_id_uuid>/<file>
    // to flat
    //   <root>/load_spill_txns/<txn_id_hex>_..._<seq>
    // vacuum now reclaims by parsing txn_id_hex from the filename, removing
    // per-load LIST. clear_parent_path() no longer applies (no per-load dir);
    // deletion is done by TabletInternalParallelMergeTask after a successful
    // merge, with vacuum_full as the asynchronous fallback for residuals.
    {
        // Take exclusive lock before resetting _flush_token to prevent race with cancel()
        // and get_flush_token(), which may be accessing _flush_token concurrently.
        std::unique_lock l(_cancel_lock);
        _flush_token.reset();
    }
    _tablet_schema.reset();
    _write_schema.reset();
    _merge_condition.clear();
}

void DeltaWriterImpl::cancel(const Status& st) {
    if (st.ok()) {
        return;
    }

    {
        std::unique_lock l(_cancel_lock);
        if (!_cancel_status.ok()) {
            return;
        }
        _cancel_status = st;
        // Cancel the flush token under the lock to prevent race with close() which resets _flush_token.
        // FlushToken::cancel() is lightweight (just sets a status flag), so holding the lock is fine.
        if (_flush_token != nullptr) {
            _flush_token->cancel(st);
        }
    }

    LOG(INFO) << "Lake DeltaWriter cancelled. tablet_id=" << _tablet_id << ", txn_id=" << _txn_id
              << ", status=" << st.message();
}

const std::vector<SegmentFileInfo>& DeltaWriterImpl::segments() const {
    if (_tablet_writer != nullptr) {
        return _tablet_writer->segments();
    } else {
        static std::vector<SegmentFileInfo> empty_segments;
        return empty_segments;
    }
}

const std::vector<FileInfo>& DeltaWriterImpl::dels() const {
    if (_tablet_writer != nullptr) {
        return _tablet_writer->dels();
    } else {
        static std::vector<FileInfo> empty_dels;
        return empty_dels;
    }
}

int64_t DeltaWriterImpl::data_size() const {
    return (_tablet_writer != nullptr) ? _tablet_writer->data_size() : 0;
}

int64_t DeltaWriterImpl::num_rows() const {
    return (_tablet_writer != nullptr) ? _tablet_writer->num_rows() : 0;
}

int64_t DeltaWriterImpl::queueing_memtable_num() const {
    auto token = get_flush_token();
    return token ? token->get_stats().queueing_memtable_num.load() : 0;
}

//// DeltaWriter

DeltaWriter::~DeltaWriter() {
    delete _impl;
}

Status DeltaWriter::open() {
    return _impl->open();
}

Status DeltaWriter::write(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size) {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::write() in a bthread";
    return _impl->write(chunk, indexes, indexes_size);
}

StatusOr<TxnLogPtr> DeltaWriter::finish_with_txnlog(DeltaWriterFinishMode mode) {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::finish_with_txnlog() in a bthread";
    return _impl->finish_with_txnlog(mode);
}

Status DeltaWriter::finish() {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::finish() in a bthread";
    return _impl->finish();
}

void DeltaWriter::close() {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::close() in a bthread";
    _impl->close();
}

void DeltaWriter::cancel(const Status& st) {
    _impl->cancel(st);
}

Status DeltaWriter::cancel_status() const {
    return _impl->current_cancel_status();
}

int64_t DeltaWriter::partition_id() const {
    return _impl->partition_id();
}

int64_t DeltaWriter::tablet_id() const {
    return _impl->tablet_id();
}

int64_t DeltaWriter::txn_id() const {
    return _impl->txn_id();
}

MemTracker* DeltaWriter::mem_tracker() {
    return _impl->mem_tracker();
}

Status DeltaWriter::manual_flush() {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::manual_flush() in a bthread";
    return _impl->manual_flush();
}

Status DeltaWriter::flush() {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::flush() in a bthread";
    return _impl->flush();
}

Status DeltaWriter::flush_async() {
    DCHECK_EQ(0, bthread_self()) << "Should not invoke DeltaWriter::flush_async() in a bthread";
    return _impl->flush_async();
}

const std::vector<SegmentFileInfo>& DeltaWriter::segments() const {
    return _impl->segments();
}

const std::vector<FileInfo>& DeltaWriter::dels() const {
    return _impl->dels();
}

const int64_t DeltaWriter::queueing_memtable_num() const {
    return _impl->queueing_memtable_num();
}

int64_t DeltaWriter::data_size() const {
    return _impl->data_size();
}

int64_t DeltaWriter::num_rows() const {
    return _impl->num_rows();
}

bool DeltaWriter::is_immutable() const {
    return _impl->is_immutable();
}

Status DeltaWriter::check_immutable() {
    return _impl->check_immutable();
}

int64_t DeltaWriter::last_write_ts() const {
    return _impl->last_write_ts();
}

void DeltaWriter::update_task_stat(int32_t num_tasks, int64_t pending_time_ns) {
    _impl->update_task_stat(num_tasks, pending_time_ns);
}

const DeltaWriterStat& DeltaWriter::get_writer_stat() const {
    return _impl->get_writer_stat();
}

const FlushStatistic* DeltaWriter::get_flush_stats() const {
    return _impl->get_flush_stats();
}

std::shared_ptr<FlushToken> DeltaWriter::get_flush_token() const {
    return _impl->get_flush_token();
}

bool DeltaWriter::has_spill_block() const {
    return _impl->has_spill_block();
}

const DictColumnsValidMap* DeltaWriter::global_dict_columns_valid_info() const {
    return _impl->global_dict_columns_valid_info();
}

const GlobalDictByNameMaps* DeltaWriter::global_dict_map() const {
    return _impl->global_dicts();
}

void DeltaWriter::set_already_finished(bool val) {
    _impl->set_already_finished(val);
}

bool DeltaWriter::already_finished() const {
    return _impl->already_finished();
}

ThreadPool* DeltaWriter::io_threads() {
    if (UNLIKELY(StorageEngine::instance() == nullptr)) {
        return nullptr;
    }
    if (UNLIKELY(StorageEngine::instance()->lake_memtable_flush_executor() == nullptr)) {
        return nullptr;
    }
    return StorageEngine::instance()->lake_memtable_flush_executor()->get_thread_pool();
}

StatusOr<DeltaWriterBuilder::DeltaWriterPtr> DeltaWriterBuilder::build() {
    if (UNLIKELY(_tablet_mgr == nullptr)) {
        return Status::InvalidArgument("tablet_manager not set");
    }
    if (UNLIKELY(_tablet_id == 0)) {
        return Status::InvalidArgument("tablet_id not set");
    }
    if (UNLIKELY(_txn_id == 0)) {
        return Status::InvalidArgument("txn_id not set");
    }
    if (UNLIKELY(_mem_tracker == nullptr)) {
        return Status::InvalidArgument("mem_tracker not set");
    }
    if (UNLIKELY(_max_buffer_size < 0)) {
        return Status::InvalidArgument(fmt::format("invalid max_buffer_size: {}", _max_buffer_size));
    }
    if (UNLIKELY(_miss_auto_increment_column && _table_id == 0)) {
        return Status::InvalidArgument("must set table_id when miss_auto_increment_column is true");
    }
    if (UNLIKELY(_schema_id == 0)) {
        return Status::InvalidArgument("schema_id not set");
    }
    if (UNLIKELY(_tablet_schema != nullptr && _tablet_schema->id() != _schema_id)) {
        return Status::InvalidArgument(
                fmt::format("tablet_schema id {} mismatches schema_id {}", _tablet_schema->id(), _schema_id));
    }
    auto impl = new DeltaWriterImpl(
            _tablet_mgr, _tablet_id, _txn_id, _partition_id, _slots, _merge_condition, _miss_auto_increment_column,
            _db_id, _table_id, _immutable_tablet_size, _mem_tracker, _max_buffer_size, _schema_id, _partial_update_mode,
            _flexible_partial_update, _column_to_expr_value, _load_id, _profile, _bundle_writable_file_context,
            _global_dicts, _is_multi_statements_txn, _multi_node_write, _tablet_schema,
<<<<<<< HEAD
            _force_build_vector_index_inline, _flat_json_config, _enable_tablet_write_log, _adaptive_load_spill_merge);
=======
            _force_build_vector_index_inline, _flat_json_config, _enable_tablet_write_log, _adaptive_load_spill_merge,
            _allow_separate_sort_key_spill, _position_delete);
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)
    return std::make_unique<DeltaWriter>(impl);
}

} // namespace starrocks::lake
