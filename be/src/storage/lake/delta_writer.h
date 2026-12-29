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
#include <vector>

#include "column/global_dict/types_fwd_decl.h"
#include "common/runtime_profile.h"
#include "common/statusor.h"
#include "gen_cpp/olap_file.pb.h"
#include "gutil/macros.h"
#include "storage/lake/adaptive_load_spill_merge.h"
#include "storage/lake/delta_writer_finish_mode.h"
#include "storage/memtable_flush_executor.h"
#include "storage/rowset/segment_file_info.h"
#include "storage_primitive/flat_json_config.h"

namespace starrocks {
class MemTracker;
class SlotDescriptor;
class Chunk;
class TabletSchema;
class ThreadPool;
struct FileInfo;
class TxnLogPB;
class BundleWritableFileContext;
} // namespace starrocks

namespace starrocks::lake {

class DeltaWriterImpl;
class TabletManager;
class TabletWriter;

// Statistics for DeltaWriter
struct DeltaWriterStat {
    std::atomic_int32_t task_count = 0;
    std::atomic_int64_t pending_time_ns = 0;

    // ====== statistics for write()

    // The number of write()
    std::atomic_int32_t write_count = 0;
    // The number of rows to write
    std::atomic_int32_t row_count = 0;
    // The number of bytes to write (approximate)
    std::atomic_int64_t input_bytes = 0;
    // Accumulated time for write()
    std::atomic_int64_t write_time_ns = 0;
    // The number that memtable is full
    std::atomic_int32_t memtable_full_count = 0;
    // The number that reach memory limit, and each will
    // trigger memtable flush, and wait for it to finish
    std::atomic_int32_t memory_exceed_count = 0;
    // Accumulated time to wait for flush because of reaching memory limit
    std::atomic_int64_t write_wait_flush_time_ns = 0;

    // ====== statistics for finish_with_txnlog()

    std::atomic_int64_t finish_time_ns = 0;
    // Time to wait for memtable flush
    std::atomic_int64_t finish_wait_flush_time_ns = 0;
    // Time to prepare txn log in
    std::atomic_int64_t finish_prepare_txn_log_time_ns = 0;
    // Time to put txn log
    std::atomic_int64_t finish_put_txn_log_time_ns = 0;

    // ====== statistics for close()

    // Time for close()
    std::atomic_int64_t close_time_ns = 0;
};

class DeltaWriter {
    friend class DeltaWriterBuilder;

public:
    using TxnLogPtr = std::shared_ptr<const TxnLogPB>;

    // Return the thread pool used for performing write IO.
    static ThreadPool* io_threads();

    explicit DeltaWriter(DeltaWriterImpl* impl) : _impl(impl) {}

    ~DeltaWriter();

    DISALLOW_COPY_AND_MOVE(DeltaWriter);

    // NOTE: It's ok to invoke this method in a bthread, there is no I/O operation in this method.
    Status open();

    // NOTE: Do NOT invoke this method in a bthread.
    Status write(const Chunk& chunk, const uint32_t* indexes, uint32_t indexes_size);

    // NOTE: Do NOT invoke this method in a bthread.
    StatusOr<TxnLogPtr> finish_with_txnlog(DeltaWriterFinishMode mode = kWriteTxnLog);

    // NOTE: Do NOT invoke this method in a bthread.
    Status finish();

    // Manual flush used by stale memtable flush
    // different from `flush()`, this method will reduce memory usage in `mem_tracker`
    Status manual_flush();

    // Manual flush, mainly used in UT
    // NOTE: Do NOT invoke this method in a bthread.
    Status flush();

    // Manual flush, mainly used in UT
    // NOTE: Do NOT invoke this method in a bthread.
    Status flush_async();

    // NOTE: Do NOT invoke this method in a bthread unless you are sure that `write()` has never been called.
    void close();

    // Cancel the delta writer with the given status.
    // This method can be called concurrently and it is thread-safe.
    // After cancellation, subsequent write/flush operations will fail quickly.
    void cancel(const Status& st);

    // The status passed to the first `cancel()` call, or OK if never cancelled.
    // Callers use it to report why the writer stopped working instead of a generic error.
    [[nodiscard]] Status cancel_status() const;

    [[nodiscard]] int64_t partition_id() const;

    [[nodiscard]] int64_t tablet_id() const;

    [[nodiscard]] int64_t txn_id() const;

    [[nodiscard]] MemTracker* mem_tracker();

    const int64_t queueing_memtable_num() const;

    // Return the list of file infos created by this DeltaWriter.
    // NOTE: Do NOT invoke this function after `close()`, otherwise may get unexpected result.
    const std::vector<SegmentFileInfo>& segments() const;

    const std::vector<FileInfo>& dels() const;

    // The sum of all segment file sizes, in bytes.
    // NOTE: Do NOT invoke this function after `close()`, otherwise may get unexpected result.
    int64_t data_size() const;

    // The total number of rows have been written.
    // NOTE: Do NOT invoke this function after `close()`, otherwise may get unexpected result.
    int64_t num_rows() const;

    bool is_immutable() const;

    Status check_immutable();

    int64_t last_write_ts() const;

    void update_task_stat(int32_t num_tasks, int64_t pending_time_ns);

    const DeltaWriterStat& get_writer_stat() const;

    const FlushStatistic* get_flush_stats() const;

    // Thread-safe accessor: returns a shared_ptr copy of the FlushToken.
    // The caller holds the token alive while reading stats, preventing
    // use-after-free when close() concurrently resets the token.
    std::shared_ptr<FlushToken> get_flush_token() const;

    bool has_spill_block() const;

    const DictColumnsValidMap* global_dict_columns_valid_info() const;
    const GlobalDictByNameMaps* global_dict_map() const;

    // Set the finished state. Called after finish task completes to prevent subsequent write/flush tasks.
    void set_already_finished(bool val);

    // Check if finish() has been called. Used to guard against write/flush tasks after finish.
    bool already_finished() const;

private:
    DeltaWriterImpl* _impl;
};

class DeltaWriterBuilder {
public:
    using DeltaWriterPtr = std::unique_ptr<DeltaWriter>;

    DeltaWriterBuilder() = default;
    ~DeltaWriterBuilder() = default;

    DISALLOW_COPY_AND_MOVE(DeltaWriterBuilder);

    DeltaWriterBuilder& set_tablet_manager(TabletManager* tablet_mgr) {
        _tablet_mgr = tablet_mgr;
        return *this;
    }

    DeltaWriterBuilder& set_txn_id(int64_t txn_id) {
        _txn_id = txn_id;
        return *this;
    }

    DeltaWriterBuilder& set_db_id(int64_t db_id) {
        _db_id = db_id;
        return *this;
    }

    DeltaWriterBuilder& set_table_id(int64_t table_id) {
        _table_id = table_id;
        return *this;
    }

    DeltaWriterBuilder& set_partition_id(int64_t partition_id) {
        _partition_id = partition_id;
        return *this;
    }

    DeltaWriterBuilder& set_tablet_id(int64_t tablet_id) {
        _tablet_id = tablet_id;
        return *this;
    }

    DeltaWriterBuilder& set_slot_descriptors(const std::vector<SlotDescriptor*>* slots) {
        _slots = slots;
        return *this;
    }

    DeltaWriterBuilder& set_merge_condition(std::string merge_condition) {
        _merge_condition = std::move(merge_condition);
        return *this;
    }

    DeltaWriterBuilder& set_immutable_tablet_size(int64_t immutable_tablet_size) {
        _immutable_tablet_size = immutable_tablet_size;
        return *this;
    }

    DeltaWriterBuilder& set_mem_tracker(MemTracker* mem_tracker) {
        _mem_tracker = mem_tracker;
        return *this;
    }

    DeltaWriterBuilder& set_miss_auto_increment_column(bool miss_auto_increment_column) {
        _miss_auto_increment_column = miss_auto_increment_column;
        return *this;
    }

    DeltaWriterBuilder& set_max_buffer_size(int64_t max_buffer_size) {
        _max_buffer_size = max_buffer_size;
        return *this;
    }

    DeltaWriterBuilder& set_schema_id(int64_t schema_id) {
        _schema_id = schema_id;
        return *this;
    }

    // Pre-set the tablet schema. When provided, DeltaWriter skips the schema lookup that
    // would otherwise consult TableSchemaService (cache + tablet metadata + FE RPC). Useful
    // when the caller already holds the exact schema and wants to avoid the dependency on
    // catalog ids and the schema cache, e.g. lake schema-change rewrites.
    DeltaWriterBuilder& set_tablet_schema(std::shared_ptr<const TabletSchema> tablet_schema) {
        _tablet_schema = std::move(tablet_schema);
        return *this;
    }

    DeltaWriterBuilder& set_partial_update_mode(const PartialUpdateMode& partial_update_mode) {
        _partial_update_mode = partial_update_mode;
        return *this;
    }

    // Flexible partial update: the explicit PTabletWriterOpenRequest.flexible_partial_update flag (set by
    // the sink from TOlapTableSink.flexible_partial_update). The writer never infers it from the slot
    // names.
    DeltaWriterBuilder& set_flexible_partial_update(bool flexible_partial_update) {
        _flexible_partial_update = flexible_partial_update;
        return *this;
    }

    DeltaWriterBuilder& set_column_to_expr_value(const std::map<std::string, std::string>* column_to_expr_value) {
        _column_to_expr_value = column_to_expr_value;
        return *this;
    }

    DeltaWriterBuilder& set_load_id(const PUniqueId& load_id) {
        _load_id = load_id;
        return *this;
    }

    DeltaWriterBuilder& set_profile(RuntimeProfile* profile) {
        _profile = profile;
        return *this;
    }

    DeltaWriterBuilder& set_bundle_writable_file_context(BundleWritableFileContext* bundle_writable_file_context) {
        _bundle_writable_file_context = bundle_writable_file_context;
        return *this;
    }

    DeltaWriterBuilder& set_global_dicts(GlobalDictByNameMaps* global_dicts) {
        _global_dicts = global_dicts;
        return *this;
    }

    DeltaWriterBuilder& set_is_multi_statements_txn(bool is_multi_statements_txn) {
        _is_multi_statements_txn = is_multi_statements_txn;
        return *this;
    }

    // See TOlapTableSink.enable_multi_node_write. Marks this writer as holding only part of the tablet's
    // rows for the transaction, which keeps its (partial) txn log out of the metacache.
    DeltaWriterBuilder& set_multi_node_write(bool multi_node_write) {
        _multi_node_write = multi_node_write;
        return *this;
    }

    // Force the internal TabletWriter to build the vector index inline, overriding async
    // index_build_mode. Used by lake schema-change conversions (SortedSchemaChange) so the
    // shadow tablet's existing data is fully indexed within the ALTER, matching DirectSchemaChange.
    DeltaWriterBuilder& set_force_build_vector_index_inline(bool force_build_vector_index_inline) {
        _force_build_vector_index_inline = force_build_vector_index_inline;
        return *this;
    }

    // The destination table's flat_json.* properties carried by the load request. Decides the shape
    // of the JSON columns this writer produces. Without it (a table that sets none, or a request from
    // a sender that predates the field) the writer consults the tablet metadata cache and, on a miss,
    // follows the be.conf globals.
    DeltaWriterBuilder& set_flat_json_config(std::shared_ptr<FlatJsonConfig> flat_json_config) {
        _flat_json_config = std::move(flat_json_config);
        return *this;
    }

    // The destination table's enable_tablet_write_log property carried by the load request. When set,
    // the writer records its write in be_tablet_write_log whatever config::enable_tablet_write_log says.
    DeltaWriterBuilder& set_enable_tablet_write_log(bool enable_tablet_write_log) {
        _enable_tablet_write_log = enable_tablet_write_log;
        return *this;
    }

    DeltaWriterBuilder& set_adaptive_load_spill_merge(std::optional<AdaptiveLoadSpillMerge> adaptive_load_spill_merge) {
        _adaptive_load_spill_merge = adaptive_load_spill_merge;
        return *this;
    }

<<<<<<< HEAD
=======
    // Whether the writer of a primary key table with a separate sort key may spill. The spill merges the rows by the
    // sort key, which leaves the outdated rows of a key in the segment, and TxnLogPB.OpWrite.seg_delvecs tells the
    // publish to delete them. A CN that predates the field publishes such a load wrong: it loses the key, keeps an
    // outdated row, or keeps several rows. Set it only when every node that may publish the load supports the field,
    // or when no key is written twice. Without it every flush writes a segment of its own that holds a key once, and
    // the publish resolves a repeated key by the order of the segments, as all versions do.
    DeltaWriterBuilder& set_allow_separate_sort_key_spill(bool allow_separate_sort_key_spill) {
        _allow_separate_sort_key_spill = allow_separate_sort_key_spill;
        return *this;
    }

    // See PositionDeleteParams. The slots must then hold one slot per primary key column, named as the column, and
    // the `_rss_id_` and `_row_id_` slots.
    DeltaWriterBuilder& set_position_delete(std::optional<PositionDeleteParams> position_delete) {
        _position_delete = position_delete;
        return *this;
    }

>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)
    StatusOr<DeltaWriterPtr> build();

private:
    TabletManager* _tablet_mgr{nullptr};
    int64_t _txn_id{0};
    int64_t _db_id{0};
    int64_t _table_id{0};
    int64_t _partition_id{0};
    int64_t _schema_id{0};
    int64_t _tablet_id{0};
    const std::vector<SlotDescriptor*>* _slots{nullptr};
    std::string _merge_condition{};
    int64_t _immutable_tablet_size{0};
    MemTracker* _mem_tracker{nullptr};
    int64_t _max_buffer_size{0};
    bool _miss_auto_increment_column{false};
    PartialUpdateMode _partial_update_mode{PartialUpdateMode::ROW_MODE};
    bool _flexible_partial_update{false};
    const std::map<std::string, std::string>* _column_to_expr_value{nullptr};
    PUniqueId _load_id;
    RuntimeProfile* _profile{nullptr};
    BundleWritableFileContext* _bundle_writable_file_context{nullptr};
    GlobalDictByNameMaps* _global_dicts = nullptr;
    bool _is_multi_statements_txn = false;
    bool _multi_node_write = false;
    std::shared_ptr<const TabletSchema> _tablet_schema;
    bool _force_build_vector_index_inline = false;
    std::shared_ptr<FlatJsonConfig> _flat_json_config;
    bool _enable_tablet_write_log = false;
    std::optional<AdaptiveLoadSpillMerge> _adaptive_load_spill_merge;
<<<<<<< HEAD
=======
    bool _allow_separate_sort_key_spill = false;
    std::optional<PositionDeleteParams> _position_delete;
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)
};

} // namespace starrocks::lake
