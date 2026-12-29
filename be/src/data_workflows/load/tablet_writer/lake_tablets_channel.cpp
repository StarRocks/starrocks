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

#include <brpc/controller.h>
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <fmt/format.h>

#include <atomic>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "base/compression/block_compression.h"
#include "base/concurrency/bthread_shared_mutex.h"
#include "base/concurrency/countdown_latch.h"
#include "column/chunk.h"
#include "common/compiler_util.h"
#include "common/config_ingest_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/runtime_profile.h"
#include "common/statusor.h"
#include "common/system/backend_options.h"
#include "common/util/debug_util.h"
#include "common/util/stack_trace_mutex.h"
#include "common/util/table_metrics.h"
#include "data_workflows/load/tablet_writer/load_channel.h"
#include "data_workflows/load/tablet_writer/tablets_channel.h"
#include "fs/bundle_file.h"
#include "gen_cpp/internal_service.pb.h"
#include "gutil/macros.h"
#include "runtime/closure_guard.h"
#include "runtime/descriptors.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_metrics.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "storage/lake/async_delta_writer.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/delta_writer_finish_mode.h"
#include "storage/lake/lake_proto_normalizer.h"
#include "storage/lake/tablet_manager.h"
#include "storage/memtable.h"
#include "storage/memtable_flush_executor.h"
#include "storage/storage_engine.h"
#include "storage_primitive/flat_json_config.h"
#include "storage_primitive/tablet_info.h"

namespace starrocks {

namespace lake {
class TabletManager;
}

class LakeTabletsChannel : public TabletsChannel {
    using AsyncDeltaWriter = lake::AsyncDeltaWriter;
    using DeltaWriter = lake::DeltaWriter;
    using TxnLogPtr = AsyncDeltaWriter::TxnLogPtr;

public:
    LakeTabletsChannel(lake::TabletManager* tablet_manager, const TabletsChannelKey& key, MemTracker* mem_tracker,
                       RuntimeProfile* parent_profile, TableMetricsManager* table_metrics_mgr);

    ~LakeTabletsChannel() override;

    DISALLOW_COPY_AND_MOVE(LakeTabletsChannel);

    const TabletsChannelKey& key() const { return _key; }

    Status open(const PTabletWriterOpenRequest& params, PTabletWriterOpenResult* result,
                std::shared_ptr<OlapTableSchemaParam> schema, bool is_incremental) override;

    void add_chunk(Chunk* chunk, const PTabletWriterAddChunkRequest& request, PTabletWriterAddBatchResult* response,
                   bool* close_channel_ptr) override;

    Status incremental_open(const PTabletWriterOpenRequest& params, PTabletWriterOpenResult* result,
                            std::shared_ptr<OlapTableSchemaParam> schema) override;

    // Re-applied non-incremental open: only re-records the per-partition
    // coordinator claim. See base class comment for the rationale and
    // `_record_coordinator_claims` for what is recorded.
    void update_open(const PTabletWriterOpenRequest& params) override { _record_coordinator_claims(params); }

    void cancel(const std::string& reason) override;

    void abort() override;

    // A lake tablet has a single writer, so there is nothing to abort per tablet: the whole channel
    // goes down. Record `reason` first, so requests rejected afterwards report it instead of a
    // generic "writer closed" error.
    void abort(const std::vector<int64_t>& tablet_ids, const std::string& reason) override {
        cancel(reason);
        return abort();
    }

    void update_profile() override;

    MemTracker* mem_tracker() const { return _mem_tracker; }

private:
    using BThreadCountDownLatch = GenericCountDownLatch<bthread::Mutex, bthread::ConditionVariable>;

    struct Sender {
        StackTraceMutex<bthread::Mutex> lock;
        int64_t next_seq = 0;
        bool has_incremental_open = false;
    };

    class WriteContext {
    public:
        explicit WriteContext(PTabletWriterAddBatchResult* response)
                : _mtx(), _response(response), _chunk(), _row_indexes(), _channel_row_idx_start_points() {}

        DISALLOW_COPY_AND_MOVE(WriteContext);

        ~WriteContext() = default;

        void update_status(const Status& status) {
            if (status.ok()) {
                return;
            }
            std::string msg = strings::Substitute("$0: $1", BackendOptions::get_localhost(), status.message());
            std::lock_guard l(_mtx);
            if (_response->status().status_code() == TStatusCode::OK) {
                _response->mutable_status()->set_status_code(status.code());
                _response->mutable_status()->add_error_msgs(msg);
            }
        }

        void add_finished_tablet(int64_t tablet_id, const DeltaWriter* delta_writer) {
            std::lock_guard l(_mtx);
            auto info = _response->add_tablet_vec();
            info->set_tablet_id(tablet_id);
            info->set_schema_hash(0); // required field
            const auto* dict_valid_info = delta_writer->global_dict_columns_valid_info();
            const auto* writer_global_dicts = delta_writer->global_dict_map();
            if (dict_valid_info == nullptr) return;
            for (const auto& item : *dict_valid_info) {
                if (item.second && writer_global_dicts != nullptr &&
                    writer_global_dicts->find(item.first) != writer_global_dicts->end()) {
                    info->add_valid_dict_cache_columns(item.first);
                    info->add_valid_dict_collected_version(writer_global_dicts->at(item.first).version);
                    const auto& identity = writer_global_dicts->at(item.first).content_identity;
                    if (identity.has_value()) {
                        info->add_valid_dict_content_identities(*identity);
                    }
                } else {
                    info->add_invalid_dict_cache_columns(item.first);
                }
            }
        }

        // NOT thread-safe
        void add_txn_logs(const std::vector<TxnLogPtr>& logs) {
            _response->mutable_lake_tablet_data()->mutable_txn_logs()->Reserve(logs.size());
            for (auto& log : logs) {
                // Dual-write the deprecated legacy arrays into the txn log shipped back to the load
                // coordinator, so a coordinator BE that lacks the segment_metas refactor (mixed-version)
                // still persists a combined txn log an old reader can resolve. DeltaWriter emits only the
                // structured segment_metas; before-save adds the legacy dual-write. Mirrors the compaction
                // worker. On the (practically unreachable) normalize failure, fail the load rather than
                // ship a non-dual-written log.
                TxnLogPB normalized(*log);
                if (auto st = starrocks::lake::normalize_txn_log_before_save(&normalized); st.ok()) {
                    _response->mutable_lake_tablet_data()->add_txn_logs()->Swap(&normalized);
                } else {
                    update_status(st);
                }
            }
        }

        // NOT thread-safe
        // Hands the load coordinator shard infos so it writes each partition's combined txn log without
        // a starmgr RPC, even when it owns no tablet of the partition. See TabletManager::borrow_shard_info.
        //
        // Groups |logs| by partition and adds ONE shard info per partition: that of the first tablet in
        // the partition this node owns. One is enough only because all tablets of a partition share the
        // same storage location and access info (the partition directory and its storage volume). The
        // combined txn log already depends on that: it is one file for the whole partition, written under
        // the directory of one of its tablets (the coordinator anchors on the tablet handed over here)
        // and read by publish under the directory of each tablet it publishes.
        void add_shard_infos(lake::TabletManager* tablet_mgr, const std::vector<TxnLogPtr>& logs) {
            std::unordered_set<int64_t> partitions;
            for (const auto& log : logs) {
                if (partitions.count(log->partition_id()) > 0) {
                    continue;
                }
                // Empty when this node only helped write the tablet (multi-node write) without owning it.
                auto info = tablet_mgr->export_shard_info(log->tablet_id());
                if (info.empty()) {
                    continue;
                }
                partitions.insert(log->partition_id());
                _response->mutable_lake_tablet_data()->add_shard_infos(std::move(info));
            }
        }

    private:
        friend class LakeTabletsChannel;

        mutable StackTraceMutex<bthread::Mutex> _mtx;
        PTabletWriterAddBatchResult* _response;

        Chunk _chunk;
        std::unique_ptr<uint32_t[]> _row_indexes;
        std::unique_ptr<uint32_t[]> _channel_row_idx_start_points;
    };

    class TxnLogCollector {
    public:
        void add(TxnLogPtr log) {
            std::lock_guard l(_mtx);
            _logs.emplace_back(std::move(log));
        }

        void update_status(const Status& st) {
            std::lock_guard l(_mtx);
            _st.update(st);
        }

        Status status() const {
            std::lock_guard l(_mtx);
            return _st;
        }

        std::vector<TxnLogPtr> logs() {
            std::lock_guard l(_mtx);
            return _logs;
        }

        // Returns true on notified, false on timeout
        bool wait(int64_t timeout_ms) {
            std::unique_lock l(_mtx);
            while (!_notified) {
                if (_cond.wait_for(l, timeout_ms * 1000L) == ETIMEDOUT) {
                    return false;
                }
            }
            return true;
        }

        void notify() {
            {
                std::lock_guard l(_mtx);
                _notified = true;
            }
            _cond.notify_all();
        }

    private:
        mutable bthread::Mutex _mtx;
        bthread::ConditionVariable _cond;
        std::vector<TxnLogPtr> _logs;
        Status _st;
        bool _notified{false};
    };

    // called by open() or incremental_open to build AsyncDeltaWriter for tablets
    Status _create_delta_writers(const PTabletWriterOpenRequest& params, bool is_incremental);

    StatusOr<std::unique_ptr<WriteContext>> _create_write_context(const Chunk* chunk,
                                                                  const PTabletWriterAddChunkRequest& request,
                                                                  PTabletWriterAddBatchResult* response) const;

    int _close_sender(const int64_t* partitions, size_t partitions_size);

    void _flush_stale_memtables();

    void _update_tablet_profile(const DeltaWriter* writer, RuntimeProfile* profile) const;

    static bool _is_data_file_bundle_enabled(const PTabletWriterOpenRequest& params);

    static bool _is_multi_statements_txn(const PTabletWriterOpenRequest& params);
    // See TOlapTableSink.enable_multi_node_write: this CN receives only part of each tablet's rows.
    static bool _is_multi_node_write(const PTabletWriterOpenRequest& params);

    Status log_and_error_tablet_not_found(int64_t tablet_id, const PUniqueId& id, std::string_view signature) const;

    // Latch the FE-dispatched `enable_per_partition_coordinator` switch on this
    // channel (AND semantics across opens) and, when enabled, record coordinator
    // claims derived from this open's tablet list. Smallest sender_id wins per
    // partition.
    void _record_coordinator_claims(const PTabletWriterOpenRequest& params);

    // Snapshot of `_partition_coordinator` for the close-path collect step.
    // Should be built post-wait, when every sender's eos has been processed and
    // all incremental_open claims are recorded.
    struct PartitionCoordinatorSnapshot {
        bool per_partition_mode = false;
        std::unordered_set<int64_t> my_partitions;
        std::unordered_set<int64_t> all_claimed_partitions;
        int32_t min_coord_sender_id = std::numeric_limits<int32_t>::max();
    };

    // Coarse pre-wait gate: returns true iff this sender should enter the
    // wait/collect path on its eos.
    //   - legacy mode: only sender 0 enters.
    //   - per-partition mode: only senders that currently own at least one
    //     partition enter. Sender X's own incremental_open claims to this BE
    //     are guaranteed to be in the map by eos time (NodeChannel orders X's
    //     RPCs), and other senders' updates can only add new partitions or
    //     lower existing sids — never raise an sid to X. So "no entry with
    //     sid == X" is a sticky-false signal: X can never become coordinator
    //     for any partition and can skip wait+collect entirely.
    bool _should_enter_collect_path(int32_t sender_id) const;

    // Snapshot the coordinator map under `_partition_coordinator_mtx`.
    PartitionCoordinatorSnapshot _snapshot_coordinator(int32_t sender_id) const;

    // write access to the delta writers map
    inline std::unordered_map<int64_t, std::unique_ptr<AsyncDeltaWriter>>* mutable_delta_writers() {
        return _delta_writers_impl.mutable_delta_writers();
    };

private:
    // A nested class to encapsulate the access to _delta_writers.
    class DeltaWritersImpl {
    private:
        // tablet_id -> std::unique_ptr<AsyncDeltaWriter>
        std::unordered_map<int64_t, std::unique_ptr<AsyncDeltaWriter>> _delta_writers;

    public:
        inline std::unordered_map<int64_t, std::unique_ptr<AsyncDeltaWriter>>* mutable_delta_writers() {
            return &_delta_writers;
        }

        inline const std::unordered_map<int64_t, std::unique_ptr<AsyncDeltaWriter>>& delta_writers() {
            return _delta_writers;
        }
    };

    lake::TabletManager* _tablet_manager;
    TableMetricsManager* _table_metrics_mgr = nullptr;

    TabletsChannelKey _key;

    MemTracker* _mem_tracker;

    RuntimeProfile* _profile;

    // initialized in open function
    int64_t _txn_id = -1;
    int64_t _index_id = -1;
    std::shared_ptr<OlapTableSchemaParam> _schema;
    // Flexible partial update: set once this channel received entries of the per-load column-set dictionary
    // and took its registry reference (released in the destructor).
    std::atomic<bool> _cset_dict_retained{false};

    std::vector<Sender> _senders;

    mutable StackTraceMutex<bthread::Mutex> _dirty_partitions_lock;
    std::unordered_set<int64_t> _dirty_partitions;

    mutable StackTraceMutex<bthread::Mutex> _chunk_meta_lock;
    serde::ProtobufChunkMeta _chunk_meta;
    std::atomic<bool> _has_chunk_meta;

    // shared mutex to protect the unordered_map
    // * open/incremental_open needs to modify the map
    // * other interfaces needs to read the map
    mutable bthreads::BThreadSharedMutex _rw_mtx;
    // tablet_id -> sequence id started from 0.
    std::unordered_map<int64_t, uint32_t> _tablet_id_to_sorted_indexes;
    // place holder of the real DeltaWriters definition
    DeltaWritersImpl _delta_writers_impl;
    // read-only access to the delta writer map
    const std::unordered_map<int64_t, std::unique_ptr<AsyncDeltaWriter>>& _delta_writers =
            _delta_writers_impl.delta_writers();
    // Partition id -> BundleWritableFileContext
    std::unordered_map<int64_t, std::unique_ptr<BundleWritableFileContext>> _bundle_wfile_ctx_by_partition;

    GlobalDictByNameMaps _global_dicts;
    std::unique_ptr<MemPool> _mem_pool;
    bool _is_incremental_channel{false};
    lake::DeltaWriterFinishMode _finish_mode{lake::DeltaWriterFinishMode::kWriteTxnLog};
    TxnLogCollector _txn_log_collector;

    // Wakes whoever is parked in `_txn_log_collector.wait()` with |reason|, for the paths that
    // end the load without every sender's eos arriving.
    void _release_txn_log_waiters(const Status& reason);

    // combined_txn_log collection strategy, latched from the open RPC's
    // `lake_tablet_params.enable_per_partition_coordinator` (FE-controlled,
    // uniform per transaction).
    //
    // - false: legacy "sender_id == 0 collects all logs" rule.
    // - true: each partition elects a coordinator (smallest sender_id among
    //   those whose (incremental_)open tablet list covered the partition),
    //   and the coordinator collects only its partitions at close time.
    //
    // `_enable_per_partition_coordinator` defaults to true and is ANDed with
    // every open's flag, so the first open adopts and any disagreement flips
    // the channel to legacy. It's only read on the close path (after at least
    // one open), so the default never leaks. `_partition_coordinator` is
    // populated only while the flag stays true; in legacy mode it is empty.
    mutable StackTraceMutex<bthread::Mutex> _partition_coordinator_mtx;
    std::unordered_map<int64_t, int32_t> _partition_coordinator;
    bool _enable_per_partition_coordinator{true};

    std::map<string, string> _column_to_expr_value;

    // Profile counters
    // Number of times that update_profile() is called
    RuntimeProfile::Counter* _profile_update_counter = nullptr;
    // Accumulated time for update_profile()
    RuntimeProfile::Counter* _profile_update_timer = nullptr;
    // Number of times that open() is called
    RuntimeProfile::Counter* _open_counter = nullptr;
    // Accumulated time of open()
    RuntimeProfile::Counter* _open_timer = nullptr;
    // Number of times that add_chunk() is called
    RuntimeProfile::Counter* _add_chunk_counter = nullptr;
    // Accumulated time of add_chunk()
    RuntimeProfile::Counter* _add_chunk_timer = nullptr;
    // Number of rows added to this channel
    RuntimeProfile::Counter* _add_row_num = nullptr;
    // Accumulated time to wait for memtable flush in add_chunk()
    RuntimeProfile::Counter* _wait_flush_timer = nullptr;
    // Accumulated time to wait for async delta writers in add_chunk()
    RuntimeProfile::Counter* _wait_writer_timer = nullptr;

    std::atomic<bool> _is_updating_profile{false};
    std::unique_ptr<RuntimeProfile> _tablets_profile;
};

LakeTabletsChannel::LakeTabletsChannel(lake::TabletManager* tablet_manager, const TabletsChannelKey& key,
                                       MemTracker* mem_tracker, RuntimeProfile* parent_profile,
                                       TableMetricsManager* table_metrics_mgr)
        : TabletsChannel(),
          _tablet_manager(tablet_manager),
          _table_metrics_mgr(table_metrics_mgr),
          _key(key),
          _mem_tracker(mem_tracker),
          _mem_pool(std::make_unique<MemPool>()) {
    _profile = parent_profile->create_child(fmt::format("Index (id={})", key.index_id));
    _profile_update_counter = ADD_COUNTER(_profile, "ProfileUpdateCount", TUnit::UNIT);
    _profile_update_timer = ADD_TIMER(_profile, "ProfileUpdateTime");
    _open_counter = ADD_COUNTER(_profile, "OpenRpcCount", TUnit::UNIT);
    _open_timer = ADD_TIMER(_profile, "OpenRpcTime");
    _add_chunk_counter = ADD_COUNTER(_profile, "AddChunkRpcCount", TUnit::UNIT);
    _add_chunk_timer = ADD_TIMER(_profile, "AddChunkRpcTime");
    _add_row_num = ADD_COUNTER(_profile, "AddRowNum", TUnit::UNIT);
    _wait_flush_timer = ADD_CHILD_TIMER(_profile, "WaitFlushTime", "AddChunkRpcTime");
    _wait_writer_timer = ADD_CHILD_TIMER(_profile, "WaitWriteTime", "AddChunkRpcTime");
    _tablets_profile = std::make_unique<RuntimeProfile>("TabletsProfile");
}

LakeTabletsChannel::~LakeTabletsChannel() {
    _mem_pool.reset();
    if (_cset_dict_retained.load()) {
        FlexiblePartialUpdateRegistry::instance()->release(_txn_id);
    }
}

Status LakeTabletsChannel::open(const PTabletWriterOpenRequest& params, PTabletWriterOpenResult* result,
                                std::shared_ptr<OlapTableSchemaParam> schema, bool is_incremental) {
    DCHECK_EQ(-1, _txn_id);
    SCOPED_TIMER(_open_timer);
    COUNTER_UPDATE(_open_counter, 1);
    std::unique_lock<bthreads::BThreadSharedMutex> l(_rw_mtx);
    _txn_id = params.txn_id();
    _index_id = params.index_id();
    _schema = schema;
    if (_table_metrics_mgr != nullptr) {
        _table_metrics = _table_metrics_mgr->get_table_metrics(_schema->table_id());
    }
    _is_incremental_channel = is_incremental;
    if (params.has_lake_tablet_params() && params.lake_tablet_params().has_write_txn_log()) {
        _finish_mode = params.lake_tablet_params().write_txn_log() ? lake::DeltaWriterFinishMode::kWriteTxnLog
                                                                   : lake::DeltaWriterFinishMode::kDontWriteTxnLog;
    }

    _senders = std::vector<Sender>(params.num_senders());
    if (_is_incremental_channel) {
        _num_remaining_senders.fetch_add(1, std::memory_order_release);
        _senders[params.sender_id()].has_incremental_open = true;
    } else {
        _num_remaining_senders.store(params.num_senders(), std::memory_order_release);
        _num_initial_senders.store(params.num_senders(), std::memory_order_release);
    }

    _record_coordinator_claims(params);

    for (auto& index_schema : params.schema().indexes()) {
        if (index_schema.id() != _index_id) {
            continue;
        }
        for (auto& entry : index_schema.column_to_expr_value()) {
            _column_to_expr_value.insert({entry.first, entry.second});
        }
    }

    RETURN_IF_ERROR(_create_delta_writers(params, false));

    for (auto& [id, writer] : _delta_writers) {
        auto st = writer->check_immutable();
        if (!st.ok()) {
            LOG(WARNING) << "check immutable failed, tablet " << id << ", txn " << _txn_id << ", status " << st;
        }
        if (writer->is_immutable()) {
            result->add_immutable_tablet_ids(id);
            result->add_immutable_partition_ids(writer->partition_id());
        }
        VLOG(2) << "check tablet writer for tablet " << id << ", partition " << writer->partition_id() << ", txn "
                << _txn_id << ", is_immutable  " << writer->is_immutable();
    }

    return Status::OK();
}

void LakeTabletsChannel::add_chunk(Chunk* chunk, const PTabletWriterAddChunkRequest& request,
                                   PTabletWriterAddBatchResult* response, bool* close_channel_ptr) {
    bool& close_channel = *close_channel_ptr;
    close_channel = false;
    MonotonicStopWatch watch;
    watch.start();
    std::shared_lock<bthreads::BThreadSharedMutex> rolk(_rw_mtx);
    // `watch` starts immediately before acquiring the shared lock, so the elapsed time at this
    // point is the time spent waiting for `_rw_mtx` (e.g. blocked behind an open/incremental_open
    // holding the exclusive lock). Report it back to the sender so lock contention is observable.
    int64_t wait_lock_time_ns = watch.elapsed_time();

    if (UNLIKELY(!request.has_sender_id())) {
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs("no sender_id in PTabletWriterAddChunkRequest");
        return;
    }
    if (UNLIKELY(request.sender_id() < 0)) {
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs("negative sender_id in PTabletWriterAddChunkRequest");
        return;
    }
    if (UNLIKELY(request.sender_id() >= _senders.size())) {
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs(
                fmt::format("invalid sender_id {} in PTabletWriterAddChunkRequest, limit={}", request.sender_id(),
                            _senders.size()));
        return;
    }
    if (UNLIKELY(!request.has_packet_seq())) {
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs("no packet_seq in PTabletWriterAddChunkRequest");
        return;
    }
    if (UNLIKELY(!request.has_timeout_ms())) {
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs("missing timeout_ms in PTabletWriterAddChunkRequest");
        return;
    }
    if (UNLIKELY(request.timeout_ms() < 0)) {
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs(
                fmt::format("negtive timeout_ms {} in PTabletWriterAddChunkRequest", request.timeout_ms()));
        return;
    }

    auto& sender = _senders[request.sender_id()];

    std::lock_guard l(sender.lock);

    if (UNLIKELY(request.packet_seq() < sender.next_seq && request.eos())) { // duplicated eos packet
        LOG(ERROR) << "Duplicated eos packet. txn_id=" << _txn_id;
        response->mutable_status()->set_status_code(TStatusCode::DUPLICATE_RPC_INVOCATION);
        response->mutable_status()->add_error_msgs("duplicated eos packet");
        return;
    } else if (UNLIKELY(request.packet_seq() < sender.next_seq)) { // duplicated packet
        response->mutable_status()->set_status_code(TStatusCode::OK);
        return;
    } else if (UNLIKELY(request.packet_seq() > sender.next_seq)) { // out-of-order packet
        response->mutable_status()->set_status_code(TStatusCode::INVALID_ARGUMENT);
        response->mutable_status()->add_error_msgs("out-of-order packet");
        return;
    }

    // Flexible partial update: the sender ships every entry of the load's per-row column-set dictionary with
    // the first request whose rows use it. Merge the entries into this node's registry (keyed by _txn_id)
    // before the rows are written: the delta writers decode the set-ids when their memtables flush, which
    // can happen during any write. Senders ship overlapping ranges in any order; merge() extends the
    // dictionary and rejects entries that disagree with it.
    if (request.has_column_set_dict() && request.column_set_dict().sets_size() > 0) {
        const auto& dict_pb = request.column_set_dict();
        std::vector<std::vector<std::string>> sets;
        sets.reserve(dict_pb.sets_size());
        for (const auto& set_pb : dict_pb.sets()) {
            sets.emplace_back(set_pb.column_names().begin(), set_pb.column_names().end());
        }
        // Hold a reference for the life of this channel (released in the destructor) so the entry outlives
        // every writer that reads it; requests of several senders may arrive concurrently, so take it once.
        if (!_cset_dict_retained.exchange(true)) {
            FlexiblePartialUpdateRegistry::instance()->retain(_txn_id);
        }
        auto st = dict_pb.first_set_id() < 0
                          ? Status::InvalidArgument("negative first_set_id in the column-set dictionary")
                          : FlexiblePartialUpdateRegistry::instance()->get_or_create(_txn_id)->merge(
                                    static_cast<size_t>(dict_pb.first_set_id()), sets);
        if (!st.ok()) {
            st.to_protobuf(response->mutable_status());
            return;
        }
    }

    auto res = _create_write_context(chunk, request, response);
    if (!res.ok()) {
        res.status().to_protobuf(response->mutable_status());
        return;
    } else {
        // Assuming that most writes will be successful, by setting the status code to OK before submitting
        // `AsyncDeltaWriterRequest`s, there will be no lock contention most of the time in
        // `WriteContext::update_status()`
        response->mutable_status()->set_status_code(TStatusCode::OK);
    }

    auto context = std::move(res).value();
    auto channel_size = chunk != nullptr ? _tablet_id_to_sorted_indexes.size() : 0;
    auto tablet_ids = request.tablet_ids().data();

    // Maybe a nullptr
    auto channel_row_idx_start_points = context->_channel_row_idx_start_points.get();

    // Maybe a nullptr
    auto row_indexes = context->_row_indexes.get();

    // |channel_size| is the max number of tasks invoking `AsyncDeltaWriter::write()`
    // |_delta_writers.size()| is the max number of tasks invoking `AsyncDeltaWriter::finish()`
    auto count_down_latch = BThreadCountDownLatch(channel_size + (request.eos() ? _delta_writers.size() : 0));

    int64_t wait_memtable_flush_time_ns = 0;
    int32_t total_row_num = 0;
    // Open and write AsyncDeltaWriter
    for (int i = 0; i < channel_size; ++i) {
        size_t from = channel_row_idx_start_points[i];
        size_t size = channel_row_idx_start_points[i + 1] - from;
        if (size == 0) {
            count_down_latch.count_down();
            continue;
        }
        total_row_num += size;
        int64_t tablet_id = tablet_ids[row_indexes[from]];
        auto delta_writer_iter = _delta_writers.find(tablet_id);
        // The check is already done in _create_write_context() when chunk != nullptr.
        DCHECK(delta_writer_iter != _delta_writers.end());
        if (UNLIKELY(delta_writer_iter == _delta_writers.end())) {
            auto st = log_and_error_tablet_not_found(tablet_id, request.id(), "add_chunk");
            context->update_status(st);
            count_down_latch.count_down(channel_size - i);
            break;
        }

        // back pressure OlapTableSink since there are too many memtables need to flush
        auto& dw = delta_writer_iter->second;
        while (dw->queueing_memtable_num() >= config::max_queueing_memtable_per_tablet) {
            if (watch.elapsed_time() / 1000000 > request.timeout_ms()) {
                LOG(INFO) << "LakeTabletsChannel txn_id: " << _txn_id << " load_id: " << print_id(request.id())
                          << " wait tablet " << tablet_id << " flush memtable " << request.timeout_ms()
                          << "ms still has queueing num " << dw->queueing_memtable_num();
                break;
            }
            bthread_usleep(10000); // 10ms
            wait_memtable_flush_time_ns += 10000000;
        }

        if (auto st = dw->open(); !st.ok()) { // Fail to `open()` AsyncDeltaWriter
            context->update_status(st);
            count_down_latch.count_down(channel_size - i);
            // Do NOT return
            break;
        }
        dw->write(chunk, row_indexes + from, size, [&](const Status& st) {
            context->update_status(st);
            count_down_latch.count_down();
        });
    }

    // _channel_row_idx_start_points no longer used, free its memory.
    context->_channel_row_idx_start_points.reset();

    // Submit `AsyncDeltaWriter::finish()` tasks if needed
    if (request.eos()) {
        int unfinished_senders = _close_sender(request.partition_ids().data(), request.partition_ids().size());
        if (unfinished_senders > 0) {
            count_down_latch.count_down(_delta_writers.size());
        } else if (unfinished_senders == 0) {
            close_channel = true;
            VLOG(5) << "Closing channel. txn_id=" << _txn_id;
            std::lock_guard l1(_dirty_partitions_lock);
            for (auto& [tablet_id, dw] : _delta_writers) {
                if (_dirty_partitions.count(dw->partition_id()) == 0) {
                    VLOG(5) << "Skip tablet " << tablet_id;
                    // This is a clean AsyncDeltaWriter, skip calling `finish()`
                    count_down_latch.count_down();
                    continue;
                }
                // This AsyncDeltaWriter may have not been `open()`ed
                if (auto st = dw->open(); !st.ok()) {
                    context->update_status(st);
                    count_down_latch.count_down();
                    continue;
                }
                dw->finish(_finish_mode, [&, id = tablet_id, self = dw.get()](StatusOr<TxnLogPtr> res) {
                    if (!res.ok()) {
                        context->update_status(res.status());
                        LOG(ERROR) << "Fail to finish tablet " << id << ": " << res.status();
                    } else {
                        context->add_finished_tablet(id, self->delta_writer());
                        VLOG(5) << "Finished tablet " << id;
                    }
                    if (_finish_mode == lake::DeltaWriterFinishMode::kDontWriteTxnLog) {
                        if (!res.ok()) {
                            _txn_log_collector.update_status(res.status());
                        } else {
                            _txn_log_collector.add(std::move(res).value());
                        }
                    }
                    count_down_latch.count_down();
                });
            }
        } else {
            count_down_latch.count_down(_delta_writers.size());
            context->update_status(Status::InternalError("Unexpected state: unfinished_senders < 0"));
        }
    }

    auto start_wait_writer_ts = watch.elapsed_time();
    // Block the current bthread(not pthread) until all `write()` and `finish()` tasks finished.
    count_down_latch.wait();
    FAIL_POINT_TRIGGER_EXECUTE(tablets_channel_add_chunk_wait_write_block, {
        int32_t timeout_ms = config::load_fp_tablets_channel_add_chunk_block_ms;
        if (timeout_ms > 0) {
            bthread_usleep(timeout_ms * 1000);
        }
    });

    auto finish_wait_writer_ts = watch.elapsed_time();

    if (request.eos() || context->_response->status().status_code() == TStatusCode::OK) {
        // ^^^^^^^^^^ Reject new requests once eos request received.
        sender.next_seq++;
    }

    std::set<long> immutable_tablet_ids;
    for (auto tablet_id : request.tablet_ids()) {
        auto writer_iter = _delta_writers.find(tablet_id);
        if (writer_iter == _delta_writers.end()) {
            auto st = log_and_error_tablet_not_found(tablet_id, request.id(), "add_chunk");
            st.to_protobuf(response->mutable_status());
            return;
        }

        auto& writer = writer_iter->second;
        if (writer->is_immutable() && immutable_tablet_ids.count(tablet_id) == 0) {
            response->add_immutable_tablet_ids(tablet_id);
            response->add_immutable_partition_ids(writer->partition_id());
            immutable_tablet_ids.insert(tablet_id);

            _insert_immutable_partition(writer->partition_id());
        }
    }

    // stale memtable generated by transaction stream load / automatic bucket
    // since there may be a long period without new write requests,
    // which prevents triggering a flush,
    // we need to proactively perform a flush when memory resources are insufficient.
    _flush_stale_memtables();

    // `add_chunks` (repeated-chunk RPC, enable_load_colocate_mv) reuses one response across all
    // indexes, calling add_chunk() once per index. Accumulate every timing field so the reported
    // value covers the whole RPC instead of only the last index. For the common single-chunk path
    // the response starts empty, so this is equivalent to a plain set.
    int64_t last_execution_time_us = 0;
    int64_t last_wait_lock_time_us = 0;
    int64_t last_wait_memtable_flush_time_us = 0;
    int64_t last_wait_writer_time_us = 0;
    if (response->has_execution_time_us()) {
        last_execution_time_us = response->execution_time_us();
        last_wait_lock_time_us = response->wait_lock_time_us();
        last_wait_memtable_flush_time_us = response->wait_memtable_flush_time_us();
        last_wait_writer_time_us = response->wait_writer_time_us();
    }
    response->set_execution_time_us(last_execution_time_us + watch.elapsed_time() / 1000);
    response->set_wait_lock_time_us(last_wait_lock_time_us + wait_lock_time_ns / 1000);
    response->set_wait_memtable_flush_time_us(last_wait_memtable_flush_time_us + wait_memtable_flush_time_ns / 1000);
    // Time blocked in count_down_latch.wait() above, i.e. waiting for the async delta-writer
    // write()/finish() callbacks. Lets the sender separate "waiting for the writer" from the
    // lock wait and the memtable-flush back-pressure wait.
    response->set_wait_writer_time_us(last_wait_writer_time_us + (finish_wait_writer_ts - start_wait_writer_ts) / 1000);

    if (!close_channel && request.wait_all_sender_close()) {
        _num_initial_senders.fetch_sub(1);
        std::string msg = fmt::format("LakeTabletsChannel txn_id: {} load_id: {}", _txn_id, print_id(request.id()));
        // wait for senders to be closed, may be timed out
        auto remain = request.timeout_ms();
        remain -= watch.elapsed_time() / 1000000;
        LOG(INFO) << msg << ", wait for all senders closed ...";

        // unlock write lock so that incremental open can aquire read lock
        rolk.unlock();
        drain_senders(remain * 1000, msg);
    }

    auto wait_writer_ns = finish_wait_writer_ts - start_wait_writer_ts;
    RuntimeMetrics::instance()->load_channel_add_chunks_wait_memtable_duration_us.increment(
            wait_memtable_flush_time_ns / NANOSECS_PER_USEC);
    RuntimeMetrics::instance()->load_channel_add_chunks_wait_writer_duration_us.increment(wait_writer_ns /
                                                                                          NANOSECS_PER_USEC);
#ifndef BE_TEST
    _table_metrics->load_rows.increment(total_row_num);
    size_t chunk_size = chunk != nullptr ? chunk->bytes_usage() : 0;
    _table_metrics->load_bytes.increment(chunk_size);
#endif
    COUNTER_UPDATE(_add_chunk_counter, 1);
    COUNTER_UPDATE(_add_chunk_timer, watch.elapsed_time());
    COUNTER_UPDATE(_add_row_num, total_row_num);
    COUNTER_UPDATE(_wait_flush_timer, wait_memtable_flush_time_ns);
    COUNTER_UPDATE(_wait_writer_timer, wait_writer_ns);

    if (close_channel) {
        if (_finish_mode == lake::DeltaWriterFinishMode::kDontWriteTxnLog) {
            _txn_log_collector.notify();
        }
    }

    // combined_txn_log collection dispatch. See `_enable_per_partition_coordinator`
    // field comment for the two modes and their invariants.
    //
    // Note on snapshot timing: the elected coordinator must be decided AFTER
    // `_txn_log_collector.wait()` returns, NOT before it. `notify()` only fires
    // when close_channel becomes true, i.e. every sender's eos has been
    // processed. Each NodeChannel guarantees in-order processing of its own
    // RPCs (incremental_open precedes add_chunk precedes eos), so by the time
    // every sender's eos is processed, every sender's incremental_open claims
    // are recorded in `_partition_coordinator`. Cross-sender RPC processing
    // is *not* ordered (different brpc workers, different connections), so a
    // pre-wait snapshot can miss late-arriving incremental_open claims from
    // other senders and incorrectly classify their partitions as orphan.
    if (_finish_mode == lake::kDontWriteTxnLog && request.eos() &&
        response->status().status_code() == TStatusCode::OK) {
        const int32_t sender_id = request.sender_id();

        if (_should_enter_collect_path(sender_id)) {
            rolk.unlock();
            int64_t t = request.timeout_ms() - (int64_t)(watch.elapsed_time() / 1000 / 1000);
            // Clamp to non-negative: a budget already exhausted means no wait,
            // and we report the timeout immediately rather than feeding a
            // negative value to ConditionVariable::wait_for.
            if (t < 0) t = 0;
            auto ok = _txn_log_collector.wait(t);
            auto st = ok ? _txn_log_collector.status() : Status::TimedOut(fmt::format("wait txn log timed out: {}", t));

            // Post-wait snapshot: coordinator map is now final (every sender's
            // eos has been processed by the channel, which means every
            // sender's prior incremental_open claims have been recorded).
            const auto snap = _snapshot_coordinator(sender_id);
            const bool i_collect = snap.per_partition_mode ? !snap.my_partitions.empty() : (sender_id == 0);

            if (!st.ok()) {
                // Coordinators (or sender 0 in legacy) report the timeout. In
                // per-partition mode multiple coordinators may call this in
                // parallel, but `WriteContext::update_status` is first-wins
                // (it no-ops once the response status is already non-OK), so
                // the response carries a single error.
                if (i_collect) {
                    context->update_status(st);
                }
            } else if (i_collect) {
                if (snap.per_partition_mode) {
                    RuntimeMetrics::instance()->lake_txn_log_collect_per_partition_total.increment(1);
                } else {
                    RuntimeMetrics::instance()->lake_txn_log_collect_legacy_total.increment(1);
                }
                auto all_logs = _txn_log_collector.logs();
                if (snap.per_partition_mode) {
                    // Filter: collect only the partitions this sender coordinates.
                    // Other partitions are returned by their coordinators' eos.
                    // Any log whose partition is entirely unclaimed (orphan) is
                    // dropped AND loudly reported — this points to an open /
                    // data-arrival race or missing open RPC. The minimum elected
                    // coordinator reports the orphan to avoid duplicate counts
                    // across coordinators. Invariant in healthy clusters:
                    // orphan_count == 0.
                    std::vector<TxnLogPtr> my_logs;
                    my_logs.reserve(all_logs.size());
                    int64_t orphan_count = 0;
                    for (auto& log : all_logs) {
                        const int64_t pid = log->partition_id();
                        if (snap.my_partitions.count(pid) > 0) {
                            my_logs.emplace_back(std::move(log));
                        } else if (snap.all_claimed_partitions.count(pid) == 0 &&
                                   sender_id == snap.min_coord_sender_id) {
                            ++orphan_count;
                            LOG(ERROR) << "combined_txn_log: orphan log for partition " << pid << " on txn " << _txn_id
                                       << " — no sender claimed this partition via "
                                          "(incremental_)open. Log dropped; "
                                          "points to a missing open RPC or an "
                                          "open/data-arrival race.";
                        }
                    }
                    if (orphan_count > 0) {
                        RuntimeMetrics::instance()->lake_txn_log_collect_orphan_partition_total.increment(orphan_count);
                    }
                    context->add_txn_logs(my_logs);
                    if (config::lake_shard_info_cache_ttl_sec > 0) {
                        context->add_shard_infos(_tablet_manager, my_logs);
                    }
                } else {
                    // Legacy path: sender 0 takes every log.
                    context->add_txn_logs(all_logs);
                    if (config::lake_shard_info_cache_ttl_sec > 0) {
                        context->add_shard_infos(_tablet_manager, all_logs);
                    }
                }
            }
            // else: woke up but post-snap shows I'm not the coordinator;
            // silently return — another sender will collect.
        }
    }
}

int LakeTabletsChannel::_close_sender(const int64_t* partitions, size_t partitions_size) {
    // Notice: `_num_remaining_senders` and `_dirty_partitions` should be protected by same lock,
    // so we can make sure the last sender request can get the dirty partitions from `_dirty_partitions`.
    std::lock_guard l(_dirty_partitions_lock);
    int n = _num_remaining_senders.fetch_sub(1);
    // if sender close means data send finished, we need to decrease _num_initial_senders
    _num_initial_senders.fetch_sub(1);
    for (int i = 0; i < partitions_size; i++) {
        _dirty_partitions.insert(partitions[i]);
    }
    return n - 1;
}

static void null_callback(const Status& status) {
    (void)status;
}

void LakeTabletsChannel::_flush_stale_memtables() {
    if (_is_immutable_partition_empty() && config::stale_memtable_flush_time_sec <= 0) {
        return;
    }
    bool high_mem_usage = false;
    if (_mem_tracker->limit_exceeded_by_ratio(70) ||
        (_mem_tracker->parent() != nullptr && _mem_tracker->parent()->limit_exceeded_by_ratio(70))) {
        high_mem_usage = true;
    }

    int64_t now = butil::gettimeofday_s();
    for (auto& [tablet_id, writer] : _delta_writers) {
        bool log_flushed = false;
        auto last_write_ts = writer->last_write_ts();
        if (last_write_ts > 0) {
            if (_has_immutable_partition(writer->partition_id())) {
                if (high_mem_usage) {
                    log_flushed = true;
                    writer->flush(null_callback);
                } else if (now - last_write_ts > 1) {
                    log_flushed = true;
                    writer->flush(null_callback);
                }
            } else if (config::stale_memtable_flush_time_sec > 0) {
                if (high_mem_usage && now - last_write_ts > config::stale_memtable_flush_time_sec) {
                    log_flushed = true;
                    writer->flush(null_callback);
                }
            }
            if (log_flushed) {
                VLOG(2) << "Flush stale memtable tablet_id: " << tablet_id << " txn_id: " << _txn_id
                        << " partition_id: " << writer->partition_id() << " is_immutable: " << writer->is_immutable()
                        << " last_write_ts: " << now - last_write_ts
                        << " job_mem_usage: " << _mem_tracker->consumption()
                        << " job_mem_limit: " << _mem_tracker->limit()
                        << " load_mem_usage: " << _mem_tracker->parent()->consumption()
                        << " load_mem_limit: " << _mem_tracker->parent()->limit();
            }
        }
    }
}

bool LakeTabletsChannel::_is_data_file_bundle_enabled(const PTabletWriterOpenRequest& params) {
    return params.has_lake_tablet_params() && params.lake_tablet_params().has_enable_data_file_bundling() &&
           params.lake_tablet_params().enable_data_file_bundling();
}

bool LakeTabletsChannel::_is_multi_statements_txn(const PTabletWriterOpenRequest& params) {
    return params.has_lake_tablet_params() && params.lake_tablet_params().has_is_multi_statements_txn() &&
           params.lake_tablet_params().is_multi_statements_txn();
}

bool LakeTabletsChannel::_is_multi_node_write(const PTabletWriterOpenRequest& params) {
    return params.has_lake_tablet_params() && params.lake_tablet_params().multi_node_write();
}

Status LakeTabletsChannel::_create_delta_writers(const PTabletWriterOpenRequest& params, bool is_incremental) {
    int64_t schema_id = 0;
    std::vector<SlotDescriptor*>* slots = nullptr;
    for (auto& index : _schema->indexes()) {
        if (index->index_id == _index_id) {
            slots = &index->slots;
            schema_id = index->schema_id;
            break;
        }
    }
    if (slots == nullptr) {
        return Status::InvalidArgument(fmt::format("Unknown index_id: {}", _key.to_string()));
    }
    // init global dict info if needed
    if (!is_incremental) {
        for (auto& slot : params.schema().slot_descs()) {
            GlobalDictMap global_dict;
            if (slot.global_dict_words_size()) {
                for (size_t i = 0; i < slot.global_dict_words_size(); i++) {
                    const std::string& dict_word = slot.global_dict_words(i);
                    auto* data = _mem_pool->allocate(dict_word.size());
                    RETURN_IF_UNLIKELY_NULL(data, Status::MemoryAllocFailed("alloc mem for global dict failed"));
                    memcpy(data, dict_word.data(), dict_word.size());
                    Slice slice(data, dict_word.size());
                    global_dict.emplace(slice, i);
                }
                GlobalDictsWithVersion<GlobalDictMap> dict;
                dict.dict = std::move(global_dict);
                dict.version = slot.has_global_dict_version() ? slot.global_dict_version() : 0;
                if (slot.has_global_dict_content_identity()) {
                    dict.content_identity = slot.global_dict_content_identity();
                }
                _global_dicts.emplace(std::string(slot.col_name()), std::move(dict));
            }
        }
    }

    std::vector<int64_t> tablet_ids;
    tablet_ids.reserve(params.tablets_size());
    bool multi_stmt = _is_multi_statements_txn(params);
    bool multi_node_write = _is_multi_node_write(params);
    // The table's flat_json.* properties travel with the load (see TOlapTableSink.flat_json_config), so
    // the writer does not depend on this node's tablet metadata cache, which holds nothing for a tablet
    // that has never published (light_weight_tablet_creation). Absent when the table sets none.
    std::shared_ptr<FlatJsonConfig> flat_json_config;
    if (params.has_lake_tablet_params() && params.lake_tablet_params().has_flat_json_config()) {
        flat_json_config = std::make_shared<FlatJsonConfig>();
        flat_json_config->update(params.lake_tablet_params().flat_json_config());
    }
    bool enable_tablet_write_log =
            params.has_lake_tablet_params() && params.lake_tablet_params().enable_tablet_write_log();
    std::optional<lake::AdaptiveLoadSpillMerge> adaptive_load_spill_merge;
    if (params.has_lake_tablet_params() && params.lake_tablet_params().has_adaptive_load_spill_merge()) {
        const auto& adaptive_merge = params.lake_tablet_params().adaptive_load_spill_merge();
        adaptive_load_spill_merge =
                lake::AdaptiveLoadSpillMerge{.min_bytes = adaptive_merge.min_bytes(), .tasks = adaptive_merge.tasks()};
    }
    // Any alive node may publish the load, so the writers may only rely on what an older node does not support when all
    // of them run the version of this one. Without the field (a rolling upgrade, or a sender or FE that predates it)
    // the version is empty and never matches.
    const bool all_nodes_run_this_version =
            params.has_lake_tablet_params() && params.lake_tablet_params().common_node_version() == get_short_version();
    if (multi_node_write) {
        // Under multi-node write several CNs write the same tablet in one transaction, so each of them
        // produces a PARTIAL txn log. Two FE-side preconditions make that safe, and both are cheap to
        // re-check here: without combined txn logs (write_txn_log true means THIS node writes its own
        // file) every writer would target the same `{tablet}_{txn}.log` path and silently clobber the
        // others, and without file bundling the folded rowset could mix segments that carry a bundle
        // offset with segments that do not, which publish rejects. Fail the load rather than write
        // data that cannot be published -- or, worse, that publishes short.
        if (params.lake_tablet_params().write_txn_log()) {
            return Status::NotSupported("multi-node write requires combined txn log");
        }
        if (!params.lake_tablet_params().enable_data_file_bundling()) {
            return Status::NotSupported("multi-node write requires file bundling");
        }
    }
    for (const PTabletWithPartition& tablet : params.tablets()) {
        BundleWritableFileContext* bundle_writable_file_context = nullptr;
        // Enable bundle write for both single-statement and multi-statement transactions.
        // Each statement in a multi-statement txn creates its own LoadChannel with an independent
        // BundleWritableFileContext, so segments within each statement's TxnLog maintain the required
        // 1:1 correspondence between 'segments' and 'bundle_file_offsets'. The NonPrimaryKeyTxnLogApplier
        // merges bundle_file_offsets from multiple TxnLogs when creating the combined rowset during publish.
        if (_is_data_file_bundle_enabled(params)) {
            if (_bundle_wfile_ctx_by_partition.count(tablet.partition_id()) == 0) {
                _bundle_wfile_ctx_by_partition[tablet.partition_id()] = std::make_unique<BundleWritableFileContext>();
            }
            bundle_writable_file_context = _bundle_wfile_ctx_by_partition[tablet.partition_id()].get();
        }
        if (_delta_writers.count(tablet.tablet_id()) != 0) {
            // already created for the tablet, usually in incremental open case
            continue;
        }
        ASSIGN_OR_RETURN(auto writer, lake::AsyncDeltaWriterBuilder()
                                              .set_tablet_manager(_tablet_manager)
                                              .set_tablet_id(tablet.tablet_id())
                                              .set_txn_id(_txn_id)
                                              .set_partition_id(tablet.partition_id())
                                              .set_slot_descriptors(slots)
                                              .set_merge_condition(params.merge_condition())
                                              .set_miss_auto_increment_column(params.miss_auto_increment_column())
                                              .set_db_id(_schema->db_id())
                                              .set_table_id(params.table_id())
                                              .set_immutable_tablet_size(params.immutable_tablet_size())
                                              .set_mem_tracker(_mem_tracker)
                                              .set_schema_id(schema_id)
                                              .set_partial_update_mode(params.partial_update_mode())
                                              .set_flexible_partial_update(params.flexible_partial_update())
                                              .set_column_to_expr_value(&_column_to_expr_value)
                                              .set_load_id(params.id())
                                              .set_profile(_profile)
                                              .set_bundle_writable_file_context(bundle_writable_file_context)
                                              .set_global_dicts(&_global_dicts)
                                              .set_is_multi_statements_txn(multi_stmt)
                                              .set_multi_node_write(multi_node_write)
                                              .set_flat_json_config(flat_json_config)
                                              .set_enable_tablet_write_log(enable_tablet_write_log)
                                              .set_adaptive_load_spill_merge(adaptive_load_spill_merge)
<<<<<<< HEAD
=======
                                              .set_allow_separate_sort_key_spill(all_nodes_run_this_version)
                                              .set_position_delete(writer_position_delete)
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)
                                              .build());
        mutable_delta_writers()->emplace(tablet.tablet_id(), std::move(writer));
        tablet_ids.emplace_back(tablet.tablet_id());
    }
    if (!tablet_ids.empty()) { // has new tablets added, need rebuild the sorted index
        tablet_ids.reserve(tablet_ids.size() + _tablet_id_to_sorted_indexes.size());
        for (auto& iter : _tablet_id_to_sorted_indexes) {
            tablet_ids.emplace_back(iter.first);
        }
        // In order to get sorted index for each tablet
        std::sort(tablet_ids.begin(), tablet_ids.end());
        DCHECK_EQ(_delta_writers.size(), tablet_ids.size());
        for (size_t i = 0; i < tablet_ids.size(); ++i) {
            _tablet_id_to_sorted_indexes[tablet_ids[i]] = i;
        }
    }

    return Status::OK();
}

void LakeTabletsChannel::abort() {
    std::shared_lock<bthreads::BThreadSharedMutex> l(_rw_mtx);
    for (auto& it : _delta_writers) {
        it.second->close();
    }
    _release_txn_log_waiters(Status::Cancelled("tablet channel aborted"));
}

void LakeTabletsChannel::cancel(const std::string& reason) {
    std::shared_lock<bthreads::BThreadSharedMutex> l(_rw_mtx);
    auto cancel_status = Status::Cancelled(reason.empty() ? "tablet channel cancelled" : reason);
    for (auto& it : _delta_writers) {
        it.second->cancel(cancel_status);
    }
    _release_txn_log_waiters(cancel_status);
}

// In combined-txn-log mode the elected coordinator parks in `_txn_log_collector.wait()` until
// every sender's eos has been processed, and only that makes `close_channel` -- and with it
// `notify()` -- happen. A cancelled load has no more eos coming, so without this the coordinator
// waits out `request.timeout_ms()`, which is `insert_timeout`: four hours by default. It holds
// the closure of its tablet_writer_add_chunks for all of it, so the connection is never recycled
// and the BE cannot finish brpc's Server::Join() on exit.
void LakeTabletsChannel::_release_txn_log_waiters(const Status& reason) {
    if (_finish_mode != lake::DeltaWriterFinishMode::kDontWriteTxnLog) {
        return;
    }
    _txn_log_collector.update_status(reason);
    _txn_log_collector.notify();
}

StatusOr<std::unique_ptr<LakeTabletsChannel::WriteContext>> LakeTabletsChannel::_create_write_context(
        const Chunk* chunk, const PTabletWriterAddChunkRequest& request, PTabletWriterAddBatchResult* response) const {
    if (chunk == nullptr && !request.eos() && !request.wait_all_sender_close()) {
        return Status::InvalidArgument("PTabletWriterAddChunkRequest has no chunk or eos");
    }

    std::unique_ptr<WriteContext> context(new WriteContext(response));

    if (chunk == nullptr) {
        return std::move(context);
    }

    if (UNLIKELY(request.tablet_ids_size() != chunk->num_rows())) {
        return Status::InvalidArgument("request.tablet_ids_size() != chunk.num_rows()");
    }

    const auto channel_size = _tablet_id_to_sorted_indexes.size();
    context->_row_indexes = std::make_unique<uint32_t[]>(chunk->num_rows());
    context->_channel_row_idx_start_points = std::make_unique<uint32_t[]>(channel_size + 1);

    auto& row_indexes = context->_row_indexes;
    auto& channel_row_idx_start_points = context->_channel_row_idx_start_points;

    auto tablet_ids = request.tablet_ids().data();
    auto tablet_ids_size = request.tablet_ids_size();
    // compute row indexes for each channel
    for (uint32_t i = 0; i < tablet_ids_size; ++i) {
        auto tablet_id = tablet_ids[i];
        auto it = _tablet_id_to_sorted_indexes.find(tablet_id);
        if (UNLIKELY(it == _tablet_id_to_sorted_indexes.end())) {
            return log_and_error_tablet_not_found(tablet_id, request.id(), "create_write_context");
        }
        channel_row_idx_start_points[it->second]++;
    }

    // NOTE: we make the last item equal with number of rows of this chunk
    for (int i = 1; i <= channel_size; ++i) {
        channel_row_idx_start_points[i] += channel_row_idx_start_points[i - 1];
    }

    for (int i = tablet_ids_size - 1; i >= 0; --i) {
        const auto& tablet_id = tablet_ids[i];
        // Already checked in previous loop, so use DCHECK here just in case.
        auto iter = _tablet_id_to_sorted_indexes.find(tablet_id);
        DCHECK(iter != _tablet_id_to_sorted_indexes.end());
        uint32_t channel_index = iter->second;
        row_indexes[channel_row_idx_start_points[channel_index] - 1] = i;
        channel_row_idx_start_points[channel_index]--;
    }
    return std::move(context);
}

Status LakeTabletsChannel::incremental_open(const PTabletWriterOpenRequest& params, PTabletWriterOpenResult* result,
                                            std::shared_ptr<OlapTableSchemaParam> schema) {
    std::unique_lock<bthreads::BThreadSharedMutex> l(_rw_mtx);
    RETURN_IF_ERROR(_create_delta_writers(params, true));
    // properly set incremental flags and counters
    if (_is_incremental_channel && !_senders[params.sender_id()].has_incremental_open) {
        _num_remaining_senders.fetch_add(1, std::memory_order_release);
        _senders[params.sender_id()].has_incremental_open = true;
    }
    _record_coordinator_claims(params);
    return Status::OK();
}

Status LakeTabletsChannel::log_and_error_tablet_not_found(int64_t tablet_id, const PUniqueId& id,
                                                          std::string_view signature) const {
    auto msg = fmt::format(
            "Failed in {} because the channel for the tablet is not found, txn_id: {}, load_id: {}, tablet_id: {}",
            signature, _txn_id, print_id(id), tablet_id);
    LOG(WARNING) << msg;
    return Status::InternalError(msg);
}

void LakeTabletsChannel::_record_coordinator_claims(const PTabletWriterOpenRequest& params) {
    // Latch the FE-dispatched per-partition-coordinator switch. AND across opens
    // defensively: if any open disagrees (shouldn't happen under a single FE per
    // transaction, but an old BE sink wouldn't populate the field at all), fall
    // back to the legacy `sender_id == 0` rule for the whole channel.
    const bool flag_enabled =
            params.has_lake_tablet_params() && params.lake_tablet_params().enable_per_partition_coordinator();

    const int32_t sender_id = params.sender_id();

    // Build the distinct-partition-id set outside the lock to keep the locked
    // region small. `PTabletWithPartition.partition_id` is a required field on
    // the wire, so no has_partition_id() guard is needed.
    std::unordered_set<int64_t> unique_pids;
    unique_pids.reserve(params.tablets_size());
    for (const auto& t : params.tablets()) {
        unique_pids.insert(t.partition_id());
    }

    std::lock_guard l(_partition_coordinator_mtx);
    _enable_per_partition_coordinator = _enable_per_partition_coordinator && flag_enabled;
    if (!_enable_per_partition_coordinator) {
        // Legacy path: coordinator map unused.
        return;
    }
    for (int64_t pid : unique_pids) {
        auto it = _partition_coordinator.find(pid);
        // Smallest sender_id wins (deterministic election across concurrent claimers).
        if (it == _partition_coordinator.end() || sender_id < it->second) {
            _partition_coordinator[pid] = sender_id;
        }
    }
}

bool LakeTabletsChannel::_should_enter_collect_path(int32_t sender_id) const {
    std::lock_guard l(_partition_coordinator_mtx);
    if (!_enable_per_partition_coordinator) {
        return sender_id == 0;
    }
    for (const auto& [_, sid] : _partition_coordinator) {
        if (sid == sender_id) return true;
    }
    return false;
}

LakeTabletsChannel::PartitionCoordinatorSnapshot LakeTabletsChannel::_snapshot_coordinator(int32_t sender_id) const {
    PartitionCoordinatorSnapshot snap;
    std::lock_guard l(_partition_coordinator_mtx);
    snap.per_partition_mode = _enable_per_partition_coordinator;
    if (snap.per_partition_mode) {
        for (const auto& [pid, sid] : _partition_coordinator) {
            snap.all_claimed_partitions.insert(pid);
            if (sid == sender_id) snap.my_partitions.insert(pid);
            snap.min_coord_sender_id = std::min(snap.min_coord_sender_id, sid);
        }
    }
    return snap;
}

void LakeTabletsChannel::update_profile() {
    if (_profile == nullptr) {
        return;
    }

    bool expect = false;
    if (!_is_updating_profile.compare_exchange_strong(expect, true)) {
        // skip concurrent update
        return;
    }
    DeferOp defer([this]() { _is_updating_profile.store(false); });
    _profile->inc_version();
    COUNTER_UPDATE(_profile_update_counter, 1);
    SCOPED_TIMER(_profile_update_timer);

    std::vector<DeltaWriter*> delta_writers;
    {
        std::shared_lock<bthreads::BThreadSharedMutex> lk(_rw_mtx);
        delta_writers.reserve(_delta_writers.size());
        for (auto& [tablet_id, async_writer] : _delta_writers) {
            delta_writers.push_back(async_writer->delta_writer());
        }
    }

    std::vector<RuntimeProfile*> tablets_profile;
    tablets_profile.reserve(delta_writers.size());
    for (auto* writer : delta_writers) {
        RuntimeProfile* profile = _tablets_profile->create_child(fmt::format("{}", writer->tablet_id()));
        _update_tablet_profile(writer, profile);
        tablets_profile.push_back(profile);
    }

    ObjectPool obj_pool;
    if (!tablets_profile.empty()) {
        auto* merged_profile = RuntimeProfile::merge_isomorphic_profiles(&obj_pool, tablets_profile);
        RuntimeProfile* final_profile = _profile->create_child("PeerReplicas");
        COUNTER_SET(ADD_COUNTER(final_profile, "TabletsNum", TUnit::UNIT),
                    static_cast<int64_t>(tablets_profile.size()));
        final_profile->copy_all_info_strings_from(merged_profile);
        final_profile->copy_all_counters_from(merged_profile);
    }
}

#define ADD_AND_SET_COUNTER(profile, name, type, val) \
    COUNTER_SET(ADD_COUNTER(profile, name, type), static_cast<int64_t>(val))
#define ADD_AND_SET_TIMER(profile, name, val) COUNTER_SET(ADD_TIMER(profile, name), static_cast<int64_t>(val))
#define DEFAULT_IF_NULL(ptr, value, default_value) ((ptr) ? (value) : (default_value))

void LakeTabletsChannel::_update_tablet_profile(const DeltaWriter* writer, RuntimeProfile* profile) const {
    const lake::DeltaWriterStat& writer_stat = writer->get_writer_stat();
    ADD_AND_SET_COUNTER(profile, "WriterTaskCount", TUnit::UNIT, writer_stat.task_count.load());
    ADD_AND_SET_TIMER(profile, "WriterTaskPendingTime", writer_stat.pending_time_ns.load());
    ADD_AND_SET_COUNTER(profile, "WriteCount", TUnit::UNIT, writer_stat.write_count.load());
    ADD_AND_SET_COUNTER(profile, "RowCount", TUnit::UNIT, writer_stat.row_count.load());
    ADD_AND_SET_TIMER(profile, "WriteTime", writer_stat.write_time_ns.load());
    ADD_AND_SET_COUNTER(profile, "MemtableFullCount", TUnit::UNIT, writer_stat.memtable_full_count.load());
    ADD_AND_SET_COUNTER(profile, "MemoryExceedCount", TUnit::UNIT, writer_stat.memory_exceed_count.load());
    ADD_AND_SET_TIMER(profile, "WriteWaitFlushTime", writer_stat.write_wait_flush_time_ns.load());
    ADD_AND_SET_TIMER(profile, "CloseTime", writer_stat.close_time_ns.load());
    ADD_AND_SET_TIMER(profile, "FinishTime", writer_stat.finish_time_ns.load());
    ADD_AND_SET_TIMER(profile, "FinishWaitFlushTime", writer_stat.finish_wait_flush_time_ns.load());
    ADD_AND_SET_TIMER(profile, "FinishPrepareTxnLogTime", writer_stat.finish_prepare_txn_log_time_ns.load());
    ADD_AND_SET_TIMER(profile, "FinishPutTxnLogTime", writer_stat.finish_put_txn_log_time_ns.load());

    // Use get_flush_token() to hold a shared_ptr, keeping the FlushToken alive
    // while we read its stats. This prevents use-after-free when close()
    // concurrently resets the token.
    auto flush_token = writer->get_flush_token();
    const FlushStatistic* flush_stat = flush_token ? &flush_token->get_stats() : nullptr;
    ADD_AND_SET_COUNTER(profile, "MemtableFlushedCount", TUnit::UNIT,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->flush_count.load(), 0));
    ADD_AND_SET_COUNTER(profile, "MemtableFlushingCount", TUnit::UNIT,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->cur_flush_count.load(), 0));
    ADD_AND_SET_COUNTER(profile, "MemtableQueueCount", TUnit::UNIT,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->queueing_memtable_num.load(), 0));
    ADD_AND_SET_TIMER(profile, "FlushTaskPendingTime",
                      DEFAULT_IF_NULL(flush_stat, flush_stat->pending_time_ns.load(), 0));
    ADD_AND_SET_COUNTER(profile, "MemtableInsertCount", TUnit::UNIT,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.insert_count.load(), 0));
    ADD_AND_SET_TIMER(profile, "MemtableInsertTime",
                      DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.insert_time_ns.load(), 0));
    ADD_AND_SET_TIMER(profile, "MemtableFinalizeTime",
                      DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.finalize_time_ns.load(), 0));
    ADD_AND_SET_COUNTER(profile, "MemtableSortCount", TUnit::UNIT,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.sort_count.load(), 0));
    ADD_AND_SET_TIMER(profile, "MemtableSortTime",
                      DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.sort_time_ns.load(), 0));
    ADD_AND_SET_COUNTER(profile, "MemtableAggCount", TUnit::UNIT,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.agg_count.load(), 0));
    ADD_AND_SET_TIMER(profile, "MemtableAggTime",
                      DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.agg_time_ns.load(), 0));
    ADD_AND_SET_TIMER(profile, "MemtableFlushTime",
                      DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.flush_time_ns.load(), 0));
    ADD_AND_SET_COUNTER(profile, "MemtableMemorySize", TUnit::BYTES,
                        DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.flush_memory_size.load(), 0));
    auto* memtable_disk_size_counter = ADD_COUNTER(profile, "MemtableDiskSize", TUnit::BYTES);
    COUNTER_SET(memtable_disk_size_counter,
                DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.flush_disk_size.load(), 0));
    auto* memtable_io_time_counter = ADD_TIMER(profile, "MemtableIOTime");
    COUNTER_SET(memtable_io_time_counter, DEFAULT_IF_NULL(flush_stat, flush_stat->memtable_stats.io_time_ns.load(), 0));
    ADD_DERIVED_COUNTER(profile, "MemtableIOSpeed", TUnit::BYTES_PER_SECOND, "",
                        [memtable_disk_size_counter, memtable_io_time_counter] {
                            return RuntimeProfile::units_per_second(memtable_disk_size_counter,
                                                                    memtable_io_time_counter);
                        });
}

std::shared_ptr<TabletsChannel> new_lake_tablets_channel(LoadChannel* load_channel, lake::TabletManager* tablet_manager,
                                                         const TabletsChannelKey& key, MemTracker* mem_tracker,
                                                         RuntimeProfile* parent_profile,
                                                         TableMetricsManager* table_metrics_mgr) {
    // NOTE: `load_channel` is not used for now, just keep it for now so that it could be used later and
    // be consistent with LocalTabletsChannel.
    return std::make_shared<LakeTabletsChannel>(tablet_manager, key, mem_tracker, parent_profile, table_metrics_mgr);
}

} // namespace starrocks
