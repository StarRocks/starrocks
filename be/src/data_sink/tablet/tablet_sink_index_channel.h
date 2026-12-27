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

#include <memory>
#include <queue>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "base/brpc/ref_count_closure.h"
#include "base/brpc/reusable_closure.h"
#include "base/compression/block_compression.h"
#include "base/container/raw_container.h"
#include "common/brpc/internal_service_recoverable_stub.h"
#include "common/status.h"
#include "common/thread/threadpool.h"
#include "common/tracer_fwd.h"
#include "gen_cpp/Types_types.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/mem_tracker.h"
#include "storage_primitive/tablet_info.h"

namespace starrocks {

namespace serde {
class EncodeContext;
} // namespace serde

class MemTracker;
class TupleDescriptor;
class TxnLogPB;

class OlapTableSink;    // forward declaration
class TabletSinkSender; // forward declaration

template <typename T>
void serialize_to_iobuf(T& proto_obj, butil::IOBuf* iobuf);

// The counter of add_batch rpc of a single node
struct AddBatchCounter {
    // total execution time of a add_batch rpc
    int64_t add_batch_execution_time_us = 0;
    // lock waiting time in a add_batch rpc
    int64_t add_batch_wait_lock_time_us = 0;
    // number of add_batch call
    int64_t add_batch_num = 0;
    // total time of client rpc
    int64_t client_prc_time_us = 0;
    // total time of wait memtable flush
    int64_t add_batch_wait_memtable_flush_time_us = 0;
    // total time the server spent waiting for the async delta-writer write()/finish() callbacks
    int64_t add_batch_wait_writer_time_us = 0;

    AddBatchCounter& operator+=(const AddBatchCounter& rhs) {
        add_batch_execution_time_us += rhs.add_batch_execution_time_us;
        add_batch_wait_lock_time_us += rhs.add_batch_wait_lock_time_us;
        add_batch_num += rhs.add_batch_num;
        add_batch_wait_memtable_flush_time_us += rhs.add_batch_wait_memtable_flush_time_us;
        add_batch_wait_writer_time_us += rhs.add_batch_wait_writer_time_us;
        return *this;
    }
    friend AddBatchCounter operator+(const AddBatchCounter& lhs, const AddBatchCounter& rhs) {
        AddBatchCounter sum = lhs;
        sum += rhs;
        return sum;
    }
};

struct TabletSinkProfile {
    RuntimeProfile* runtime_profile;
    RuntimeProfile::Counter* input_rows_counter = nullptr;
    RuntimeProfile::Counter* output_rows_counter = nullptr;
    RuntimeProfile::Counter* filtered_rows_counter = nullptr;
    RuntimeProfile::Counter* prepare_data_timer = nullptr;
    RuntimeProfile::Counter* send_data_timer = nullptr;
    RuntimeProfile::Counter* convert_chunk_timer = nullptr;
    RuntimeProfile::Counter* validate_data_timer = nullptr;
    RuntimeProfile::Counter* open_timer = nullptr;
    RuntimeProfile::Counter* close_timer = nullptr;
    RuntimeProfile::Counter* serialize_chunk_timer = nullptr;
    RuntimeProfile::Counter* raw_input_bytes_counter = nullptr;
    RuntimeProfile::Counter* serialized_bytes_counter = nullptr;
    RuntimeProfile::Counter* compressed_input_bytes_counter = nullptr;
    RuntimeProfile::Counter* compressed_bytes_counter = nullptr;
    RuntimeProfile::Counter* wait_response_timer = nullptr;
    RuntimeProfile::Counter* compress_timer = nullptr;
    RuntimeProfile::Counter* pack_chunk_timer = nullptr;
    RuntimeProfile::Counter* send_rpc_timer = nullptr;
    RuntimeProfile::Counter* client_rpc_timer = nullptr;
    RuntimeProfile::Counter* server_rpc_timer = nullptr;
    RuntimeProfile::Counter* alloc_auto_increment_timer = nullptr;
    RuntimeProfile::Counter* server_wait_flush_timer = nullptr;
    RuntimeProfile::Counter* update_load_channel_profile_timer = nullptr;
};

// map index_id to TabletBEMap(map tablet_id to backend id)
using IndexIdToTabletBEMap = std::unordered_map<int64_t, std::unordered_map<int64_t, std::vector<int64_t>>>;

// ---------------------------------------------------------------------------
// AddChunks RPC request structure, separated into three layers:
//   1. Channel-level immutable spec  (AddChunksChannelSpec)
//   2. Per-batch mutable payload     (AddChunksBatchPayload, queued)
//   3. Per-send mutable options      (AddChunksSendOptions, stack-only)
// The builder owns layer 1 plus the in-progress accumulator for layer 2, and
// builds a fresh PTabletWriterAddChunksRequest on each send.
// ---------------------------------------------------------------------------

// Per-index static fields that are fixed for the channel's lifetime.
struct PerIndexSpec {
    int64_t index_id = 0;
    int64_t txn_id = 0;
    int32_t sender_id = 0;
    int64_t timeout_ms = 0;
    int64_t sink_id = 0;
};

// Channel-wide immutable spec. Pointers are borrowed and must outlive the channel.
struct AddChunksChannelSpec {
    const PUniqueId* load_id = nullptr;
    std::vector<PerIndexSpec> indexes; // order matches proto requests(i) order
    bool enable_colocate_mv_index = false;
    // Looked up at eos time only. Owned by OlapTableSink, borrowed here.
    const std::unordered_map<int64_t, std::set<int64_t>>* index_id_to_partition_ids = nullptr;
    // Flexible partial update (TOlapTableSink.flexible_partial_update): the requests carry the entries of
    // the load's per-row column-set dictionary that their rows use for the first time.
    bool flexible_partial_update = false;
};

// One batched send unit: a chunk plus the tablet_ids it routes to per index.
struct AddChunksBatchPayload {
    ChunkUniquePtr chunk;
    std::vector<std::vector<int64_t>> tablet_ids; // [index_i][row]
};

// Per-RPC mutable options. Lives only on the send-path stack frame.
struct AddChunksSendOptions {
    int64_t packet_seq = 0;
    bool eos = false;
    bool finished = false; // -> set_wait_all_sender_close
};

// Owns the channel spec and produces a fresh proto request on each send.
// Read-only after init(): the send path can safely call build()/index_count()/
// index_id_at() without worrying about per-batch state mutation.
class AddChunksRequestBuilder {
public:
    void init(AddChunksChannelSpec spec);

    size_t index_count() const { return _spec.indexes.size(); }
    int64_t index_id_at(size_t i) const { return _spec.indexes[i].index_id; }

    // Build a fresh request proto from a batch + per-send options. tablet_ids is
    // passed by const-ref on purpose: the proto's RepeatedField copies the ids
    // (RepeatedField has no move-from-vector primitive anyway), and keeping the
    // source vectors owned by the caller means their lifetime stays under the
    // caller's mem-tracker scope, while the proto's buffers live entirely under
    // whatever scope was active at build() time.
    // The caller must serialize the chunk into requests(0)->mutable_chunk()
    // afterwards when chunk->num_rows() > 0.
    // Not const: a flexible partial update ships each dictionary entry once, with the first request built
    // after the entry was interned.
    PTabletWriterAddChunksRequest build(const std::vector<std::vector<int64_t>>& tablet_ids,
                                        const AddChunksSendOptions& opts);

private:
    AddChunksChannelSpec _spec;
    // Flexible partial update: the number of column-set dictionary entries the requests built so far carry.
    size_t _column_sets_sent = 0;
};

// Owns the in-progress per-index tablet_ids for the current (un-enqueued) batch.
// Decoupled from the builder so the send path never has to reach into accumulator
// state — only the input path (add_chunk/add_chunks) and the flush helper touch it.
class AddChunksBatchAccumulator {
public:
    void reset(size_t index_count) { _pending_tablet_ids.assign(index_count, {}); }

    void append_tablet_id(size_t index_i, int64_t tablet_id) { _pending_tablet_ids[index_i].push_back(tablet_id); }

    // Pair the accumulated tablet_ids with the given chunk into a BatchPayload and
    // reset the accumulator so the next batch starts empty.
    AddChunksBatchPayload take_batch(ChunkUniquePtr chunk);

private:
    std::vector<std::vector<int64_t>> _pending_tablet_ids;
};

class NodeChannel {
public:
    NodeChannel(OlapTableSink* parent, int64_t node_id, bool is_incremental, ExprContext* where_clause = nullptr);
    ~NodeChannel() noexcept;

    // called before open, used to add tablet loacted in this backend
    void add_tablet(const int64_t index_id, const PTabletWithPartition& tablet) {
        _index_tablets_map[index_id].emplace_back(tablet);
        _index_tablet_ids_map[index_id].emplace(tablet.tablet_id());
    }

    const std::unordered_set<int64_t>& tablet_ids_of_index(int64_t index_id) const {
        return _index_tablet_ids_map.at(index_id);
    }
    Status init(RuntimeState* state);

    // async open interface: try_open() -> [is_open_done()] -> open_wait()
    // if is_open_done() return true, open_wait() will not block
    // otherwise open_wait() will block
    void try_open();
    void try_incremental_open();
    bool is_open_done();
    Status open_wait();

    // async add chunk interface
    // if is_full() return false, add_chunk() will not block
    bool is_full();

    Status add_chunk(Chunk* input, const std::vector<int64_t>& tablet_ids, const std::vector<uint32_t>& indexes,
                     uint32_t from, uint32_t size);

    Status add_chunks(Chunk* input, const std::vector<std::vector<int64_t>>& tablet_ids,
                      const std::vector<uint32_t>& indexes, uint32_t from, uint32_t size);

    // async close interface: try_close() -> [is_close_done()] -> close_wait()
    // if is_close_done() return true, close_wait() will not block
    // otherwise close_wait() will block
    Status try_close();
    bool is_close_done();
    Status close_wait(RuntimeState* state);

    Status try_finish();
    bool is_finished();
    void cancel(const Status& err_st);
    void cancel();

    void time_report(std::unordered_map<int64_t, AddBatchCounter>* add_batch_counter_map, int64_t* serialize_batch_ns,
                     int64_t* actual_consume_ns) {
        (*add_batch_counter_map)[_node_id] += _add_batch_counter;
        *serialize_batch_ns += _serialize_batch_ns;
        *actual_consume_ns += _actual_consume_ns;
    }

    int64_t node_id() const { return _node_id; }
    const NodeInfo* node_info() const { return _node_info; }
    std::string print_load_info() const { return _load_info; }
    std::string name() const { return _name; }
    bool enable_colocate_mv_index() const { return _enable_colocate_mv_index; }
    std::vector<TxnLogPB>& txn_logs() { return _txn_logs; }

    bool is_incremental() const { return _is_incremental; }

    std::set<int64_t> immutable_partition_ids() { return _immutable_partition_ids; }
    bool has_immutable_partition() { return !_immutable_partition_ids.empty(); }
    void reset_immutable_partition_ids() { _immutable_partition_ids.clear(); }

    bool has_primary_replica() const { return _has_primary_replica; }
    void set_has_primary_replica(bool has_primary_replica) { _has_primary_replica = has_primary_replica; }

private:
    Status _wait_request(ReusableClosure<PTabletWriterAddBatchResult>* closure);
    Status _wait_all_prev_request();
    Status _wait_one_prev_request();
    Status _try_send_eos_and_process_all_response();
    bool _check_prev_request_done();
    bool _check_all_prev_request_done();
    Status _serialize_chunk(const Chunk* src, ChunkPB* dst);
    void _open(int64_t index_id, RefCountClosure<PTabletWriterOpenResult>* open_closure,
               std::vector<PTabletWithPartition>& tablets, bool incrmental_open);
    Status _open_wait(RefCountClosure<PTabletWriterOpenResult>* open_closure);
    Status _send_request(bool eos, bool wait_all_sender_close = false);
    // Push (_cur_chunk, accumulated tablet_ids) into _request_queue as one
    // BatchPayload. Requires _cur_chunk to be non-null. _cur_chunk is moved-from
    // (becomes null) after this call; the caller is responsible for any chunk
    // reset that the surrounding flow needs.
    void _enqueue_current_batch();
    void _cancel(int64_t index_id, const Status& err_st);
    Status _filter_indexes_with_where_expr(Chunk* input, const std::vector<uint32_t>& indexes,
                                           std::vector<uint32_t>& filtered_indexes);

    void _reset_cur_chunk(Chunk* input);
    void _append_data_to_cur_chunk(const Chunk& src, const uint32_t* indexes, uint32_t from, uint32_t size);
    // Flexible partial update: appends the rows indexes[from, from + size) of `src` to _cur_chunk, which holds
    // only the output slots that its rows need (OlapTableSink::_flexible_slots_of_rows) and gains a slot when a
    // row needs it. A row's cell in a slot it does not need is a placeholder.
    void _append_flexible_rows(const Chunk& src, const uint32_t* indexes, uint32_t from, uint32_t size);

    void _try_diagnose(const std::string& error_text);
    bool _is_diagnose_done();
    void _wait_diagnose(RuntimeState* state);
    bool _process_diagnose_profile(RuntimeState* state, PLoadDiagnoseResult& result);
    void _release_diagnose_closure();

    std::unique_ptr<MemTracker> _mem_tracker = nullptr;

    OlapTableSink* _parent = nullptr;
    int64_t _node_id = -1;
    std::string _load_info;
    std::string _name;

    TupleDescriptor* _tuple_desc = nullptr;
    const NodeInfo* _node_info = nullptr;

    CompressionTypePB _compress_type = CompressionTypePB::NO_COMPRESSION;
    const BlockCompressionCodec* _compress_codec = nullptr;
    raw::RawString _compression_scratch;

    // Encode level to serialize outgoing chunks with: the bits this BE wants to use, intersected
    // with what this channel's BE advertised in its open result. 0 means the unencoded layout,
    // byte-for-byte what a BE predating the negotiation emits, and it stays 0 unless an open
    // result says otherwise -- a channel whose open never completed must never encode. Only the
    // send path touches these, like _cur_chunk.
    int _chunk_encode_level = 0;
    std::shared_ptr<serde::EncodeContext> _encode_context;

    // this should be set in init() using config
    int _rpc_timeout_ms = 60000;
    int64_t _next_packet_seq = 0;

    // user cancel or get some errors
    bool _cancelled{false};
    bool _cancel_finished{false};

    // channel is closed
    bool _closed{false};
    bool _all_response_processed{false};

    // data sending is finished
    bool _finished{false};

    std::shared_ptr<PInternalService_RecoverableStub> _stub;
    std::vector<RefCountClosure<PTabletWriterOpenResult>*> _open_closures;

    std::map<int64_t, std::vector<PTabletWithPartition>> _index_tablets_map;
    std::unordered_map<int64_t, std::unordered_set<int64_t>> _index_tablet_ids_map;

    std::vector<TTabletCommitInfo> _tablet_commit_infos;
    std::vector<TTabletFailInfo> _tablet_fail_infos;
    std::vector<TxnLogPB> _txn_logs;
    struct {
        std::unordered_set<std::string> invalid_dict_cache_column_set;
        std::unordered_map<std::string, int64_t> valid_dict_cache_column_set;
        std::unordered_map<std::string, int64_t> content_identities;
    } _valid_dict_cache_info;

    AddBatchCounter _add_batch_counter;
    int64_t _serialize_batch_ns = 0;

    size_t _max_parallel_request_size = 1;
    std::vector<ReusableClosure<PTabletWriterAddBatchResult>*> _add_batch_closures;
    ChunkUniquePtr _cur_chunk;
    int64_t _cur_chunk_mem_usage = 0;
    // Flexible partial update: per output slot, 1 when _cur_chunk holds the slot; and the slots that the rows
    // being appended need.
    std::vector<uint8_t> _cur_chunk_slots;
    std::vector<uint8_t> _appended_rows_slots;

    AddChunksRequestBuilder _builder;
    AddChunksBatchAccumulator _accumulator;
    std::deque<AddChunksBatchPayload> _request_queue;

    size_t _current_request_index = 0;
    size_t _max_request_queue_size = 8;

    int64_t _actual_consume_ns = 0;
    Status _err_st = Status::OK();

    RuntimeState* _runtime_state = nullptr;
    TabletSinkProfile* _ts_profile = nullptr;

    bool _enable_colocate_mv_index = false;

    WriteQuorumTypePB _write_quorum_type = WriteQuorumTypePB::MAJORITY;

    bool _is_incremental;

    std::set<int64_t> _immutable_partition_ids;

    ExprContext* _where_clause = nullptr;

    bool _has_primary_replica = false;
    RefCountClosure<PLoadDiagnoseResult>* _diagnose_closure = nullptr;
};

class IndexChannel {
public:
    IndexChannel(OlapTableSink* parent, int64_t index_id, ExprContext* where_clause)
            : _parent(parent), _index_id(index_id), _where_clause(where_clause) {}
    ~IndexChannel();

    Status init(RuntimeState* state, const std::vector<PTabletWithPartition>& tablets, bool is_incremental);

    void for_each_node_channel(const std::function<void(NodeChannel*)>& func) {
        std::shared_lock<std::shared_mutex> lock(_node_channels_mutex);
        for (auto& it : _node_channels) {
            func(it.second.get());
        }
    }

    void for_each_initial_node_channel(const std::function<void(NodeChannel*)>& func) {
        std::shared_lock<std::shared_mutex> lock(_node_channels_mutex);
        for (auto& it : _node_channels) {
            if (!it.second->is_incremental()) {
                func(it.second.get());
            }
        }
    }

    void for_each_incremental_node_channel(const std::function<void(NodeChannel*)>& func) {
        std::shared_lock<std::shared_mutex> lock(_node_channels_mutex);
        for (auto& it : _node_channels) {
            if (it.second->is_incremental()) {
                func(it.second.get());
            }
        }
    }

    void mark_as_failed(const NodeChannel* ch);

    bool is_failed_channel(const NodeChannel* ch) {
        std::shared_lock<std::shared_mutex> lock(_failure_state_mutex);
        return _failed_channels.count(ch->node_id()) != 0;
    }

    bool has_intolerable_failure();

    bool has_incremental_node_channel() const {
        std::shared_lock<std::shared_mutex> lock(_node_channels_mutex);
        return _has_incremental_node_channel;
    }

    int64_t index_id() const { return _index_id; }

private:
    friend class OlapTableSink;
    friend class TabletSinkSender;
    OlapTableSink* _parent;
    int64_t _index_id;

    // Mutex to protect _node_channels and _has_incremental_node_channel from concurrent access.
    // Read operations (for_each_*_node_channel, has_incremental_node_channel) acquire shared lock.
    // Write operation (init) acquires exclusive lock.
    mutable std::shared_mutex _node_channels_mutex;
    // BeId -> channel
    std::unordered_map<int64_t, std::unique_ptr<NodeChannel>> _node_channels;
    // map be_id to tablet num
    std::unordered_map<int64_t, int64_t> _be_to_tablet_num;

    // Mutex to protect failure state variables (_failed_channels, _has_intolerable_failure,
    // _write_quorum_type) from concurrent access. These variables are used together in
    // has_intolerable_failure() to determine if the failure is intolerable.
    // Read operations (is_failed_channel, has_intolerable_failure) acquire shared lock.
    // Write operations (mark_as_failed, init for _write_quorum_type) acquire exclusive lock.
    mutable std::shared_mutex _failure_state_mutex;
    // BeId
    std::set<int64_t> _failed_channels;

    TWriteQuorumType::type _write_quorum_type = TWriteQuorumType::MAJORITY;

    bool _has_incremental_node_channel = false;
    ExprContext* _where_clause = nullptr;

    bool _has_intolerable_failure = false;
};

} // namespace starrocks
