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

#include "data_sink/tablet/tablet_sink_index_channel.h"

#include <utility>

#include "base/compression/compression_utils.h"
#include "base/failpoint/fail_point.h"
#include "base/testutil/sync_point.h"
#include "column/chunk.h"
#include "column/column_viewer.h"
#include "column/nullable_column.h"
#include "column/serde/column_array_serde.h"
#include "column/serde/encode_level.h"
#include "common/brpc/brpc_stub_cache.h"
#include "common/brpc_helper.h"
#include "common/config_compression_fwd.h"
#include "common/config_exec_flow_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/statusor.h"
#include "common/tracer.h"
#include "common/util/thrift_util.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/query_runtime_state.h"
#include "data_sink/tablet/olap_table_sink.h"
#include "exprs/expr_context.h"
#include "gutil/strings/fastmem.h"
#include "gutil/strings/join.h"
#include "platform/thrift_rpc_helper.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/load_fail_point.h"
#include "runtime/runtime_state.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "runtime/service_contexts.h"
#include "storage/lake/combined_txn_log_writer.h"

namespace starrocks {

DEFINE_FAIL_POINT(node_channel_set_brpc_timeout);

void AddChunksRequestBuilder::init(AddChunksChannelSpec spec) {
    _spec = std::move(spec);
}

AddChunksBatchPayload AddChunksBatchAccumulator::take_batch(ChunkUniquePtr chunk) {
    AddChunksBatchPayload p;
    p.chunk = std::move(chunk);
    p.tablet_ids = std::move(_pending_tablet_ids);
    _pending_tablet_ids.assign(p.tablet_ids.size(), {});
    return p;
}

PTabletWriterAddChunksRequest AddChunksRequestBuilder::build(const std::vector<std::vector<int64_t>>& tablet_ids,
                                                             const AddChunksSendOptions& opts) {
    PTabletWriterAddChunksRequest req;
    // Flexible partial update: the entries of the load's per-row column-set dictionary (column-NAME sets)
    // that no earlier request of this channel carried, read from this process's registry by txn_id. The json
    // scanners of this plan intern a row's set before the row reaches the sink, so the entries up to the
    // dictionary's current size cover every set-id of this request, and the tablet writers need them before
    // their memtables flush. Requests reach a node in order, so every entry arrives before the rows that use
    // it. Names rather than unique ids, because the writer owns the tablet schema and translates them.
    const size_t first_new_set = _column_sets_sent;
    std::vector<std::vector<std::string>> new_sets;
    if (_spec.flexible_partial_update && !_spec.indexes.empty()) {
        if (auto dict = FlexiblePartialUpdateRegistry::instance()->get(_spec.indexes[0].txn_id); dict != nullptr) {
            new_sets = dict->snapshot(first_new_set);
            _column_sets_sent += new_sets.size();
        }
    }
    if (_spec.load_id != nullptr) {
        req.mutable_id()->CopyFrom(*_spec.load_id);
    }
    if (_spec.enable_colocate_mv_index) {
        req.set_is_repeated_chunk(true);
    }
    DCHECK_EQ(tablet_ids.size(), _spec.indexes.size());
    for (size_t i = 0; i < _spec.indexes.size(); ++i) {
        const auto& s = _spec.indexes[i];
        auto* sub = req.add_requests();
        if (_spec.load_id != nullptr) {
            sub->mutable_id()->CopyFrom(*_spec.load_id);
        }
        sub->set_index_id(s.index_id);
        sub->set_txn_id(s.txn_id);
        sub->set_sender_id(s.sender_id);
        sub->set_timeout_ms(s.timeout_ms);
        sub->set_sink_id(s.sink_id);
        sub->set_packet_seq(opts.packet_seq);
        sub->set_eos(opts.eos);
        if (opts.finished) {
            sub->set_wait_all_sender_close(true);
        }
        const auto& ids = tablet_ids[i];
        sub->mutable_tablet_ids()->Add(ids.begin(), ids.end());
        if (opts.eos && _spec.index_id_to_partition_ids != nullptr) {
            auto it = _spec.index_id_to_partition_ids->find(s.index_id);
            if (it != _spec.index_id_to_partition_ids->end()) {
                for (auto pid : it->second) {
                    sub->add_partition_ids(pid);
                }
            }
        }
        // Every index's tablets channel on the node receives the entries: each merges them into the node's
        // registry before it writes the rows, whichever of them processes the request first.
        if (!new_sets.empty()) {
            auto* dict_pb = sub->mutable_column_set_dict();
            dict_pb->set_first_set_id(static_cast<int32_t>(first_new_set));
            for (const auto& names : new_sets) {
                auto* set_pb = dict_pb->add_sets();
                for (const auto& name : names) {
                    set_pb->add_column_names(name);
                }
            }
        }
    }
    return req;
}

class OlapTableSink; // forward declaration
NodeChannel::NodeChannel(OlapTableSink* parent, int64_t node_id, bool is_incremental, ExprContext* where_clause)
        : _parent(parent),
          _node_id(node_id),
          _enable_colocate_mv_index(config::enable_load_colocate_mv),
          _is_incremental(is_incremental),
          _where_clause(where_clause) {
    // restrict the chunk memory usage of send queue & brpc write buffer
    _mem_tracker = std::make_unique<MemTracker>(config::send_channel_buffer_limit, "", nullptr);
    _ts_profile = _parent->ts_profile();
}

NodeChannel::~NodeChannel() noexcept {
    for (auto& _open_closure : _open_closures) {
        if (_open_closure != nullptr) {
            if (_open_closure->unref()) {
                delete _open_closure;
            }
            _open_closure = nullptr;
        }
    }

    for (auto& _add_batch_closure : _add_batch_closures) {
        if (_add_batch_closure != nullptr) {
            if (_add_batch_closure->unref()) {
                delete _add_batch_closure;
            }
            _add_batch_closure = nullptr;
        }
    }

    _release_diagnose_closure();
}

Status NodeChannel::init(RuntimeState* state) {
    // already init success
    if (_runtime_state != nullptr) {
        return Status::OK();
    }

    _tuple_desc = _parent->_output_tuple_desc;
    _node_info = _parent->_nodes_info->find_node(_node_id);
    if (_node_info == nullptr) {
        _cancelled = true;
        _err_st = Status::InvalidArgument(fmt::format("Unknown node_id: {}", _node_id));
        return _err_st;
    }

    auto* query_execution_services = state->query_execution_services();
    _stub = query_execution_services->rpc->brpc_stub_cache->get_stub(_node_info->host, _node_info->brpc_port);
    if (_stub == nullptr) {
        _cancelled = true;
        auto msg = fmt::format("Connect {}:{} failed.", _node_info->host, _node_info->brpc_port);
        LOG(WARNING) << msg;
        _err_st = Status::InternalError(msg);
        return _err_st;
    }

    _rpc_timeout_ms = state->query_options().query_timeout * 1000 / 2;
    FAIL_POINT_TRIGGER_EXECUTE(node_channel_set_brpc_timeout, {
        int32_t timeout_ms = config::load_fp_brpc_timeout_ms;
        if (timeout_ms > 0) {
            _rpc_timeout_ms = timeout_ms;
        }
    });

    // Initialize the AddChunks request builder with the channel-level immutable spec.
    AddChunksChannelSpec spec;
    spec.load_id = &_parent->_load_id;
    spec.enable_colocate_mv_index = _enable_colocate_mv_index;
    spec.index_id_to_partition_ids = &_parent->_index_id_partition_ids;
    spec.flexible_partial_update = _parent->_flexible_partial_update;
    spec.indexes.reserve(_index_tablets_map.size());
    for (const auto& [index_id, tablets] : _index_tablets_map) {
        PerIndexSpec s;
        s.index_id = index_id;
        s.txn_id = _parent->_txn_id;
        s.sender_id = _parent->_sender_id;
        s.timeout_ms = _rpc_timeout_ms;
        s.sink_id = _parent->_sink_id;
        spec.indexes.emplace_back(s);
    }
    _builder.init(std::move(spec));
    _accumulator.reset(_builder.index_count());

    if (state->query_options().__isset.load_transmission_compression_type) {
        _compress_type = CompressionUtils::to_compression_pb(state->query_options().load_transmission_compression_type);
    }
    RETURN_IF_ERROR(get_block_compression_codec(_compress_type, &_compress_codec));

    if (state->query_options().__isset.load_dop) {
        _max_parallel_request_size = state->query_options().load_dop;
        if (_max_parallel_request_size > config::max_load_dop || _max_parallel_request_size < 1) {
            _err_st = Status::InternalError(fmt::format("load_dop should between [1-{}]", config::max_load_dop));
            return _err_st;
        }
    }

    // init add_chunk request closure
    for (size_t i = 0; i < _max_parallel_request_size; i++) {
        auto closure = new ReusableClosure<PTabletWriterAddBatchResult>();
        closure->ref();
        _add_batch_closures.emplace_back(closure);
    }

    if (_parent->_write_quorum_type == TWriteQuorumType::ONE) {
        _write_quorum_type = WriteQuorumTypePB::ONE;
    } else if (_parent->_write_quorum_type == TWriteQuorumType::ALL) {
        _write_quorum_type = WriteQuorumTypePB::ALL;
    }

    // for get global_dict
    _runtime_state = state;

    _load_info = "load_id=" + print_id(_parent->_load_id) + ", txn_id: " + std::to_string(_parent->_txn_id) +
                 ", parallel=" + std::to_string(_max_parallel_request_size) +
                 ", compress_type=" + std::to_string(_compress_type);
    _name = "NodeChannel[" + std::to_string(_node_id) + "]";
    return Status::OK();
}

void NodeChannel::try_open() {
    for (size_t i = 0; i < _builder.index_count(); i++) {
        _open_closures.emplace_back(new RefCountClosure<PTabletWriterOpenResult>());
        _open_closures.back()->ref();
        auto index_id = _builder.index_id_at(i);
        _open(index_id, _open_closures[i], _index_tablets_map[index_id], false);
    }
}

void NodeChannel::_open(int64_t index_id, RefCountClosure<PTabletWriterOpenResult>* open_closure,
                        std::vector<PTabletWithPartition>& tablets, bool incremental_open) {
    PTabletWriterOpenRequest request;
    request.set_merge_condition(_parent->_merge_condition);
    request.set_encryption_meta(_parent->_encryption_meta);
    if (_parent->_partial_update_mode == TPartialUpdateMode::type::ROW_MODE) {
        request.set_partial_update_mode(PartialUpdateMode::ROW_MODE);
    } else if (_parent->_partial_update_mode == TPartialUpdateMode::type::AUTO_MODE) {
        request.set_partial_update_mode(PartialUpdateMode::AUTO_MODE);
    } else if (_parent->_partial_update_mode == TPartialUpdateMode::type::COLUMN_UPSERT_MODE) {
        request.set_partial_update_mode(PartialUpdateMode::COLUMN_UPSERT_MODE);
    } else if (_parent->_partial_update_mode == TPartialUpdateMode::type::COLUMN_UPDATE_MODE) {
        request.set_partial_update_mode(PartialUpdateMode::COLUMN_UPDATE_MODE);
    }
    // Flexible partial update: forward TOlapTableSink.flexible_partial_update to the tablet writer as
    // the explicit PTabletWriterOpenRequest.flexible_partial_update flag; the writer never infers it from the
    // slot names. Left unset for non-flexible loads so the request is byte-identical to before.
    if (_parent->_flexible_partial_update) {
        request.set_flexible_partial_update(true);
    }
    request.set_allocated_id(&_parent->_load_id);
    request.set_index_id(index_id);
    request.set_txn_id(_parent->_txn_id);
    request.set_txn_trace_parent(_parent->_txn_trace_parent);
    request.set_allocated_schema(_parent->_schema->to_protobuf());
    request.set_is_lake_tablet(_parent->_is_lake_table);
    if (_parent->_is_lake_table) {
        // If the OlapTableSink node is responsible for writing the txn log, then the tablet writer
        // does not need to write the txn log again.
        request.mutable_lake_tablet_params()->set_write_txn_log(!_parent->_write_txn_log);
        request.mutable_lake_tablet_params()->set_enable_data_file_bundling(_parent->_enable_data_file_bundling);
        request.mutable_lake_tablet_params()->set_is_multi_statements_txn(_parent->_is_multi_statements_txn);
        // Transaction-level switch, controlled by FE. When true, the target CN
        // elects one coordinator per partition for combined_txn_log collection
        // (claim set derived from per-tablet partition_id in this request). When
        // false/unset, the legacy "sender_id == 0 collects all" rule is used.
        request.mutable_lake_tablet_params()->set_enable_per_partition_coordinator(
                _parent->_enable_lake_per_partition_coordinator_txn_log);
        // Tells the CN its delta writers only see PART of each tablet's rows, so their txn logs must
        // not be cached under the per-tablet metacache key that publish consults first.
        request.mutable_lake_tablet_params()->set_multi_node_write(_parent->_enable_multi_node_write);
        if (_parent->_has_flat_json_config) {
            request.mutable_lake_tablet_params()->mutable_flat_json_config()->CopyFrom(_parent->_flat_json_config);
        }
        if (_parent->_enable_tablet_write_log) {
            request.mutable_lake_tablet_params()->set_enable_tablet_write_log(true);
        }
        if (_parent->_adaptive_load_spill_merge.has_value()) {
            auto* adaptive_merge = request.mutable_lake_tablet_params()->mutable_adaptive_load_spill_merge();
            adaptive_merge->set_min_bytes(_parent->_adaptive_load_spill_merge->min_bytes);
            adaptive_merge->set_tasks(_parent->_adaptive_load_spill_merge->tasks);
        }
<<<<<<< HEAD
=======
        if (!_parent->_common_node_version.empty()) {
            request.mutable_lake_tablet_params()->set_common_node_version(_parent->_common_node_version);
        }
        if (_parent->_position_delete_read_versions.has_value()) {
            auto* read_versions =
                    request.mutable_lake_tablet_params()->mutable_position_delete()->mutable_read_versions();
            for (const auto& [partition_id, version] : *_parent->_position_delete_read_versions) {
                (*read_versions)[partition_id] = version;
            }
        }
>>>>>>> b32e34db1c7... [BugFix][RB-3174] Fix lost and duplicate keys of PK tables with a separate sort key during a rolling upgrade (#75494)
    }
    request.set_is_replicated_storage(_parent->_enable_replicated_storage);
    request.set_node_id(_node_id);
    request.set_write_quorum(_write_quorum_type);
    request.set_miss_auto_increment_column(_parent->_miss_auto_increment_column);
    request.set_table_id(_parent->_schema->table_id());
    request.set_is_incremental(incremental_open);
    request.set_sender_id(_parent->_sender_id);
    request.set_immutable_tablet_size(_parent->_automatic_bucket_size);
    request.set_sink_id(_parent->_sink_id);
    for (auto& tablet : tablets) {
        auto ptablet = request.add_tablets();
        ptablet->CopyFrom(tablet);
    }
    request.set_num_senders(_parent->_num_senders);
    request.set_need_gen_rollup(_parent->_need_gen_rollup);
    // load_mem_limit equal 0 means no limit
    if (_parent->_load_mem_limit != 0) {
        request.set_load_mem_limit(_parent->_load_mem_limit);
    }
    request.set_load_channel_timeout_s(_parent->_load_channel_timeout_s);
    // when load coordinator BE have upgrade to 2.1 but other BE still in 2.0 or previous
    // we need use is_vectorized to make other BE open vectorized delta writer
    request.set_is_vectorized(true);
    request.set_timeout_ms(std::min(_rpc_timeout_ms, config::tablet_writer_open_rpc_timeout_sec * 1000));
    request.mutable_load_channel_profile_config()->CopyFrom(_parent->_load_channel_profile_config);

    // set global dict
    const auto* fragment_dict_state = _runtime_state->fragment_dict_state();
    DCHECK(fragment_dict_state != nullptr);
    const auto& global_dict = fragment_dict_state->load_global_dicts();
    const auto& dict_version = fragment_dict_state->load_dict_versions();
    const auto& dict_identity = fragment_dict_state->load_dict_content_identities();
    for (size_t i = 0; i < request.schema().slot_descs_size(); i++) {
        auto slot = request.mutable_schema()->mutable_slot_descs(i);
        auto it = global_dict.find(slot->id());
        if (it != global_dict.end()) {
            auto dict = it->second.first;
            for (auto& item : dict) {
                slot->add_global_dict_words(item.first.to_string());
            }
        }
        auto it_identity = dict_identity.find(slot->id());
        if (it_identity != dict_identity.end()) {
            slot->set_global_dict_content_identity(it_identity->second);
        }
        auto it_version = dict_version.find(slot->id());
        if (it_version != dict_version.end()) {
            slot->set_global_dict_version(it_version->second);
        }
    }

    // This ref is for RPC's reference
    open_closure->ref();
    open_closure->cntl.set_timeout_ms(std::min(_rpc_timeout_ms, config::tablet_writer_open_rpc_timeout_sec * 1000));
    set_ignore_overcrowded_for_load(open_closure->cntl);

    if (request.ByteSizeLong() > _parent->_rpc_http_min_size) {
        TNetworkAddress brpc_addr;
        brpc_addr.hostname = _node_info->host;
        brpc_addr.port = _node_info->brpc_port;
        open_closure->cntl.http_request().set_content_type("application/proto");
        auto res = HttpBrpcStubCache::getInstance()->get_http_stub(brpc_addr);
        if (!res.ok()) {
            LOG(ERROR) << res.status().message();
            return;
        }
        FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_open,
                                   TABLET_WRITER_OPEN_FP_ACTION(_node_info->host, open_closure, request));
        res.value()->tablet_writer_open(&open_closure->cntl, &request, &open_closure->result, open_closure);
        VLOG(2) << "NodeChannel::_open() issue a http rpc, request size = " << request.ByteSizeLong();
    } else {
#ifndef BE_TEST
        FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_open,
                                   TABLET_WRITER_OPEN_FP_ACTION(_node_info->host, open_closure, request));
        _stub->tablet_writer_open(&open_closure->cntl, &request, &open_closure->result, open_closure);
#else
        std::pair<PTabletWriterOpenRequest*, RefCountClosure<PTabletWriterOpenResult>*> rpc_pair{&request,
                                                                                                 open_closure};
        TEST_SYNC_POINT_CALLBACK("NodeChannel::rpc::open_send", &rpc_pair);
#endif
    }
    request.release_id();
    request.release_schema();

    VLOG(2) << "NodeChannel[" << _load_info << "] send open request [incremental: " << incremental_open << "] to ["
            << _node_info->host << ":" << _node_info->brpc_port << "]";
}

void NodeChannel::try_incremental_open() {
    for (size_t i = 0; i < _builder.index_count(); i++) {
        _open_closures.emplace_back(new RefCountClosure<PTabletWriterOpenResult>());
        _open_closures.back()->ref();

        auto index_id = _builder.index_id_at(i);
        _open(index_id, _open_closures[i], _index_tablets_map[index_id], true);
    }
}

bool NodeChannel::is_open_done() {
    bool open_done = true;
    for (size_t i = 0; i < _builder.index_count(); i++) {
        if (_open_closures[i] != nullptr) {
            // open request already finished
            open_done &= (_open_closures[i]->count() != 2);
        }
    }

    return open_done;
}

Status NodeChannel::open_wait() {
    Status res = Status::OK();
    for (size_t i = 0; i < _builder.index_count(); i++) {
        auto st = _open_wait(_open_closures[i]);
        if (!st.ok()) {
            res = st;
        }
        if (_open_closures[i]->unref()) {
            delete _open_closures[i];
        }
        _open_closures[i] = nullptr;
    }
    _open_closures.clear();

    return res;
}

Status NodeChannel::_open_wait(RefCountClosure<PTabletWriterOpenResult>* open_closure) {
    if (open_closure == nullptr) {
        return _err_st;
    }
#ifndef BE_TEST
    open_closure->join();
#else
    TEST_SYNC_POINT_CALLBACK("NodeChannel::rpc::open_join", open_closure);
#endif
    if (open_closure->cntl.Failed()) {
        _cancelled = true;
        _err_st = Status::InternalError(open_closure->cntl.ErrorText());

        // tablet_id == -1 means add backend to blacklist
        TTabletFailInfo fail_info;
        fail_info.__set_tabletId(-1);
        fail_info.__set_backendId(_node_id);
        _runtime_state->append_tablet_fail_infos(fail_info);

        return _err_st;
    }
    Status status(open_closure->result.status());

    if (!status.ok()) {
        _cancelled = true;
        _err_st = status;

        TTabletFailInfo fail_info;
        fail_info.__set_tabletId(-1);
        fail_info.__set_backendId(_node_id);
        _runtime_state->append_tablet_fail_infos(fail_info);

        return _err_st;
    }

    if (open_closure->result.has_is_repeated_chunk()) {
        _enable_colocate_mv_index &= open_closure->result.is_repeated_chunk();
    } else {
        VLOG(2) << "open colocate index failed";
        _enable_colocate_mv_index = false;
    }

    // Negotiate the chunk encode level with this BE: ask for the bits we want, keep only the ones
    // it said it honors. An unset field reads as 0, so a peer predating the negotiation -- which
    // parses the payload at level 0 unconditionally -- turns this off on its own. Every index of
    // the channel, and every later incremental open, talks to that same BE and so recomputes the
    // same value; each chunk carries the level it was actually serialized with, so even a change
    // here mid-load stays consistent.
    _chunk_encode_level = config::enable_load_chunk_all_null_encoding
                                  ? (serde::ENCODE_ALL_NULL & open_closure->result.supported_chunk_encode_level())
                                  : 0;

    if (open_closure->result.immutable_partition_ids_size() > 0) {
        auto immutable_partition_ids_size = _immutable_partition_ids.size();
        _immutable_partition_ids.insert(open_closure->result.immutable_partition_ids().begin(),
                                        open_closure->result.immutable_partition_ids().end());
        if (_immutable_partition_ids.size() != immutable_partition_ids_size) {
            string partition_ids_str;
            JoinInts(_immutable_partition_ids, ",", &partition_ids_str);
            LOG(INFO) << "NodeChannel[" << _load_info << "] immutable partition ids : " << partition_ids_str;
        }
    }

    VLOG(2) << "open colocate index, enable_colocate_mv_index=" << _enable_colocate_mv_index;

    return status;
}

Status NodeChannel::_serialize_chunk(const Chunk* src, ChunkPB* dst) {
    VLOG_ROW << "serializing " << src->num_rows() << " rows";

    // The byte counters below measure what this channel actually serializes and puts on the wire.
    // _send_request() calls this once per index request that carries a chunk, so with multiple
    // indexes the same source chunk is counted once per index. The exception is
    // _enable_colocate_mv_index: there only requests(0) is serialized and the single payload is
    // reused by every index of the request, so one call still equals one payload on the wire.
    COUNTER_UPDATE(_ts_profile->raw_input_bytes_counter, src->bytes_usage());

    {
        SCOPED_RAW_TIMER(&_serialize_batch_ns);
        // Decide PER CHUNK, not once per channel. The bit only changes the layout of a column
        // whose every row is NULL; for a chunk with no such column it is pure cost -- a tag byte
        // on every nullable column plus a per-column encode_level in ChunkPB -- for no benefit.
        // So probe first, and fall back to the untouched legacy path when there is nothing to
        // gain, which makes an ordinary load byte-for-byte identical to before this change.
        // The probe is cheap and returns on the first qualifying column: a populated column costs
        // one has_null() test, and a wide mostly-NULL schema usually hits a match immediately.
        // The receiver already copes with either form -- an absent encode_level means level 0.
        bool worth_encoding = false;
        if (_chunk_encode_level != 0) {
            for (const auto& column : src->columns()) {
                if (serde::is_all_null_column(*column)) {
                    worth_encoding = true;
                    break;
                }
            }
        }
        if (!worth_encoding) {
            _encode_context.reset();
        } else if (_encode_context == nullptr || _encode_context->get_encode_levels().size() != src->columns().size()) {
            _encode_context = serde::EncodeContext::get_encode_context_shared_ptr(
                    static_cast<int>(src->columns().size()), _chunk_encode_level);
        }
        StatusOr<ChunkPB> res = Status::OK();
        // This lambda is to get the result of TRY_CATCH_ALLOC_SCOPE_END()
        auto st = [&]() {
            TRY_CATCH_ALLOC_SCOPE_START()
            res = serde::ProtobufChunkSerde::serialize(*src, _encode_context, worth_encoding);
            return res.status();
            TRY_CATCH_ALLOC_SCOPE_END()
        }();
        if (!st.ok()) {
            _cancelled = true;
            _err_st = st;
            return _err_st;
        }
        res->Swap(dst);
        if (_encode_context != nullptr) {
            // Tell the receiver which level to parse each column with. Swap() above left |dst|
            // holding the freshly built message, so this cannot accumulate across requests.
            _encode_context->set_encode_levels_in_pb(dst);
        }
    }
    DCHECK(dst->has_uncompressed_size());
    DCHECK_EQ(dst->uncompressed_size(), dst->data().size());

    size_t uncompressed_size = dst->uncompressed_size();
    COUNTER_UPDATE(_ts_profile->serialized_bytes_counter, uncompressed_size);

    if (_compress_codec != nullptr && _compress_codec->exceed_max_input_size(uncompressed_size)) {
        _cancelled = true;
        _err_st = Status::InternalError(fmt::format("The input size for compression should be less than {}",
                                                    _compress_codec->max_input_size()));
        return _err_st;
    }

    // try compress the ChunkPB data
    if (_compress_codec != nullptr && uncompressed_size > 0) {
        SCOPED_TIMER(_ts_profile->compress_timer);
        BlockCompressionOptions compression_options;
        compression_options.lz4_acceleration = config::lz4_acceleration;

        if (use_compression_pool(_compress_codec->type())) {
            Slice compressed_slice;
            Slice input(dst->data());
            RETURN_IF_ERROR(_compress_codec->compress(input, &compressed_slice, true, uncompressed_size, nullptr,
                                                      &_compression_scratch, compression_options));
        } else {
            int max_compressed_size = _compress_codec->max_compressed_len(uncompressed_size);

            if (_compression_scratch.size() < max_compressed_size) {
                _compression_scratch.resize(max_compressed_size);
            }

            Slice compressed_slice{_compression_scratch.data(), _compression_scratch.size()};

            Slice input(dst->data());
            RETURN_IF_ERROR(_compress_codec->compress(input, &compressed_slice, compression_options));
            _compression_scratch.resize(compressed_slice.size);
        }

        // SerializedBytes counts every chunk, including those that skip compression entirely, so it
        // cannot be the numerator of a compression ratio. Record what the compressor was actually
        // fed, as the exchange sink does: CompressedInputBytes / CompressedBytes is the ratio.
        COUNTER_UPDATE(_ts_profile->compressed_input_bytes_counter, uncompressed_size);
        COUNTER_UPDATE(_ts_profile->compressed_bytes_counter, _compression_scratch.size());
        double compress_ratio = (static_cast<double>(uncompressed_size)) / _compression_scratch.size();
        if (LIKELY(compress_ratio > config::rpc_compress_ratio_threshold)) {
            dst->mutable_data()->swap(reinterpret_cast<std::string&>(_compression_scratch));
            dst->set_compress_type(_compress_type);
        }

        VLOG_ROW << "uncompressed size: " << uncompressed_size << ", compressed size: " << _compression_scratch.size();
    }

    return Status::OK();
}

bool NodeChannel::is_full() {
    if (_request_queue.size() >= _max_request_queue_size || _mem_tracker->limit()) {
        if (!_check_prev_request_done()) {
            return true;
        }
    }
    return false;
}

void NodeChannel::_reset_cur_chunk(Chunk* input) {
    int64_t before_consumed_bytes = CurrentThread::current().get_consumed_bytes();
    if (_parent->_flexible_partial_update) {
        // The slots join the chunk as its rows need them (see _append_flexible_rows()).
        _cur_chunk = std::make_unique<Chunk>();
        _cur_chunk_slots.assign(_tuple_desc->slots().size(), 0);
    } else {
        _cur_chunk = input->clone_empty_with_slot();
    }
    int64_t after_consumed_bytes = CurrentThread::current().get_consumed_bytes();
    _cur_chunk_mem_usage += after_consumed_bytes - before_consumed_bytes;
}

void NodeChannel::_append_data_to_cur_chunk(const Chunk& src, const uint32_t* indexes, uint32_t from, uint32_t size) {
    int64_t before_consumed_bytes = CurrentThread::current().get_consumed_bytes();
    if (_parent->_flexible_partial_update) {
        _append_flexible_rows(src, indexes, from, size);
    } else {
        _cur_chunk->append_selective(src, indexes, from, size);
    }
    int64_t after_consumed_bytes = CurrentThread::current().get_consumed_bytes();
    _cur_chunk_mem_usage += after_consumed_bytes - before_consumed_bytes;
}

// Flexible partial update: a row writes only the columns of its set, and the cells of the other columns are
// placeholders that no tablet writer applies, so a chunk need not carry a column that none of its rows declares.
// A wide table's load whose rows each declare a few columns would otherwise copy, serialize, compress, send and
// deserialize a placeholder in every column of every row. The receiver reads the columns of such a chunk from its
// own meta (PTabletWriterAddChunkRequest.flexible_column_subset).
void NodeChannel::_append_flexible_rows(const Chunk& src, const uint32_t* indexes, uint32_t from, uint32_t size) {
    const auto& slots = _tuple_desc->slots();
    _parent->_flexible_slots_of_rows(indexes, from, size, &_appended_rows_slots);
    bool grows = false;
    for (size_t i = 0; i < slots.size(); ++i) {
        if (_appended_rows_slots[i] && !_cur_chunk_slots[i]) {
            grows = true;
            break;
        }
    }
    if (grows) {
        // The chunk keeps the slots in the order of the output tuple, "__op" last, as a chunk with every slot has
        // them. The rows it holds take a placeholder in the slots it gains.
        const size_t num_rows = _cur_chunk->num_rows();
        auto chunk = std::make_unique<Chunk>();
        for (size_t i = 0; i < slots.size(); ++i) {
            const SlotId slot_id = slots[i]->id();
            if (_cur_chunk_slots[i]) {
                chunk->append_column(_cur_chunk->get_column_by_slot_id(slot_id), slot_id);
            } else if (_appended_rows_slots[i]) {
                auto column = src.get_column_by_slot_id(slot_id)->clone_empty();
                column->append_default(num_rows);
                chunk->append_column(std::move(column), slot_id);
                _cur_chunk_slots[i] = 1;
            }
        }
        _cur_chunk = std::move(chunk);
    }
    for (size_t i = 0; i < slots.size(); ++i) {
        if (!_cur_chunk_slots[i]) {
            continue;
        }
        const SlotId slot_id = slots[i]->id();
        Column* dest = _cur_chunk->get_column_raw_ptr_by_slot_id(slot_id);
        if (_appended_rows_slots[i]) {
            dest->append_selective(*src.get_column_by_slot_id(slot_id), indexes, from, size);
        } else {
            dest->append_default(size);
        }
    }
}

Status NodeChannel::add_chunk(Chunk* input, const std::vector<int64_t>& tablet_ids,
                              const std::vector<uint32_t>& indexes, uint32_t from, uint32_t size) {
    if (_cancelled || _closed) {
        return _err_st;
    }

    DCHECK_EQ(_builder.index_count(), 1u);
    if (UNLIKELY(_cur_chunk == nullptr)) {
        _reset_cur_chunk(input);
    }

    if (is_full()) {
        SCOPED_TIMER(_ts_profile->wait_response_timer);
        // wait previous request done then we can pop data from queue to send request
        // and make new space to push data.
        RETURN_IF_ERROR(_wait_one_prev_request());
    }

    SCOPED_TIMER(_ts_profile->pack_chunk_timer);
    // 1. append data
    if (_where_clause == nullptr) {
        _append_data_to_cur_chunk(*input, indexes.data(), from, size);
        for (size_t i = 0; i < size; ++i) {
            _accumulator.append_tablet_id(0, tablet_ids[indexes[from + i]]);
        }
    } else {
        std::vector<uint32_t> filtered_indexes;
        RETURN_IF_ERROR(_filter_indexes_with_where_expr(input, indexes, filtered_indexes));
        size_t filter_size = filtered_indexes.size();
        _append_data_to_cur_chunk(*input, filtered_indexes.data(), from, filter_size);

        for (size_t i = 0; i < filter_size; ++i) {
            _accumulator.append_tablet_id(0, tablet_ids[filtered_indexes[from + i]]);
        }
    }

    if (_cur_chunk->num_rows() <= 0 || (_cur_chunk->num_rows() < _runtime_state->chunk_size() &&
                                        _cur_chunk_mem_usage < config::max_tablet_write_chunk_bytes)) {
        // 2. chunk not full
        if (_request_queue.empty()) {
            return Status::OK();
        }
        // passthrough: try to send data if queue not empty
    } else {
        // 3. chunk full push back to queue
        _enqueue_current_batch();
        _reset_cur_chunk(input);
    }

    // 4. check last request
    if (!_check_prev_request_done()) {
        // 4.1 noblock here so that other node channel can send data
        return Status::OK();
    }

    return _send_request(false);
}

Status NodeChannel::add_chunks(Chunk* input, const std::vector<std::vector<int64_t>>& index_tablet_ids,
                               const std::vector<uint32_t>& indexes, uint32_t from, uint32_t size) {
    if (_cancelled || _closed) {
        return _err_st;
    }

    DCHECK_EQ(index_tablet_ids.size(), _builder.index_count());
    if (UNLIKELY(_cur_chunk == nullptr)) {
        _reset_cur_chunk(input);
    }

    if (is_full()) {
        // wait previous request done then we can pop data from queue to send request
        // and make new space to push data.
        RETURN_IF_ERROR(_wait_one_prev_request());
    }

    SCOPED_TIMER(_ts_profile->pack_chunk_timer);

    // 1. append data
    _append_data_to_cur_chunk(*input, indexes.data(), from, size);

    for (size_t index_i = 0; index_i < index_tablet_ids.size(); ++index_i) {
        for (size_t i = from; i < size; ++i) {
            _accumulator.append_tablet_id(index_i, index_tablet_ids[index_i][indexes[from + i]]);
        }
    }

    if (_cur_chunk->num_rows() <= 0 || (_cur_chunk->num_rows() < _runtime_state->chunk_size() &&
                                        _cur_chunk_mem_usage < config::max_tablet_write_chunk_bytes)) {
        // 2. chunk not full
        if (_request_queue.empty()) {
            return Status::OK();
        }
        // passthrough: try to send data if queue not empty
    } else {
        // 3. chunk full push back to queue
        _enqueue_current_batch();
        _reset_cur_chunk(input);
    }

    // 4. check last request
    if (!_check_prev_request_done()) {
        // 4.1 noblock here so that other node channel can send data
        return Status::OK();
    }

    return _send_request(false);
}

Status NodeChannel::_filter_indexes_with_where_expr(Chunk* input, const std::vector<uint32_t>& indexes,
                                                    std::vector<uint32_t>& filtered_indexes) {
    DCHECK(_where_clause != nullptr);
    // Filter data
    ASSIGN_OR_RETURN(ColumnPtr filter_col, _where_clause->evaluate(input))

    size_t size = filter_col->size();
    Buffer<uint8_t> filter(size, 0);
    ColumnViewer<TYPE_BOOLEAN> col(filter_col);
    for (size_t i = 0; i < size; ++i) {
        filter[i] = !col.is_null(i) && col.value(i);
    }

    for (auto index : indexes) {
        if (filter[index]) {
            filtered_indexes.emplace_back(index);
        }
    }
    return Status::OK();
}

// Seperate chunk from protobuf, so `SerializeToZeroCopyStream` won't fail because of >2GB serialize.
//
// IOBuf format:
// | protobuf len |
// | protobuf (without chunk) |
// | chunk (1) |
// | chunk (2) |
// | chunk (...) |
// | chunk (N) |
template <typename T>
void serialize_to_iobuf(T& proto_obj, butil::IOBuf* iobuf) {
    butil::IOBuf proto_iobuf; // used for store protbuf serialize data
    butil::IOBuf chunk_iobuf; // used for store chunks
    if constexpr (std::is_same<T, PTabletWriterAddChunkRequest>::value) {
        auto chunk = proto_obj.mutable_chunk();
        chunk->set_data_size(chunk->data().size());
        chunk_iobuf.append(chunk->data());
        chunk->clear_data(); // clear data, so protobuf serialize won't return >2GB error.
        chunk->mutable_data()->shrink_to_fit();
    } else if constexpr (std::is_same<T, PTabletWriterAddChunksRequest>::value) {
        for (int i = 0; i < proto_obj.requests_size(); i++) {
            auto request = proto_obj.mutable_requests(i);
            auto chunk = request->mutable_chunk();
            chunk->set_data_size(chunk->data().size());
            chunk_iobuf.append(chunk->data());
            chunk->clear_data(); // clear data, so protobuf serialize won't return >2GB error.
            chunk->mutable_data()->shrink_to_fit();
        }
    }
    butil::IOBufAsZeroCopyOutputStream wrapper(&proto_iobuf);
    proto_obj.SerializeToZeroCopyStream(&wrapper);
    // append protobuf
    size_t proto_iobuf_size = proto_iobuf.size();
    iobuf->append(&proto_iobuf_size, sizeof(proto_iobuf_size));
    iobuf->append(proto_iobuf);
    // append chunk
    iobuf->append(chunk_iobuf);
}

void NodeChannel::_enqueue_current_batch() {
    DCHECK(_cur_chunk != nullptr);
    _mem_tracker->consume(_cur_chunk->memory_usage());
    _request_queue.emplace_back(_accumulator.take_batch(std::move(_cur_chunk)));
}

Status NodeChannel::_send_request(bool eos, bool finished) {
    if (eos || finished) {
        if (_request_queue.empty()) {
            // No queued batch and eos arrived: flush whatever is pending into a
            // final BatchPayload that will carry the eos signal. If no chunk has
            // been built yet, push an empty Chunk as the carrier.
            if (_cur_chunk.get() == nullptr) {
                _cur_chunk = std::make_unique<Chunk>();
            }
            _enqueue_current_batch();
            _cur_chunk_mem_usage = 0;
        }

        // try to send chunk in queue first
        if (_request_queue.size() > 1) {
            eos = false;
            finished = false;
        }
    }

    AddChunksBatchPayload payload = std::move(_request_queue.front());
    _request_queue.pop_front();

    const auto& chunk = payload.chunk;

    // reset mem tracker since we don't want to send the brpc request under query_mem_tracker
    // and the memory usage of the request is recorded by the olap_sink's mem tracker
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);

    _mem_tracker->release(chunk->memory_usage());

    RETURN_IF_ERROR(_wait_one_prev_request());

    SCOPED_RAW_TIMER(&_actual_consume_ns);

    // Build a fresh proto with the per-send options. The proto is created entirely
    // under the nullptr mem-tracker scope above, so it will be destroyed under the
    // same scope at end of function — no Swap trick needed.
    AddChunksSendOptions opts;
    opts.packet_seq = _next_packet_seq;
    opts.eos = eos;
    opts.finished = finished;
    PTabletWriterAddChunksRequest request = _builder.build(payload.tablet_ids, opts);

    // Apply per-send side effects on the channel itself (mirroring the previous in-loop side effects).
    if (UNLIKELY(eos)) {
        // eos request must be the last request
        _closed = true;
        if (VLOG_IS_ON(2)) {
            for (int i = 0; i < request.requests_size(); i++) {
                const auto& pids = request.requests(i).partition_ids();
                if (!pids.empty()) {
                    VLOG(2) << "partition_ids:" << std::string(pids.begin(), pids.end());
                }
            }
        }
    }
    if (UNLIKELY(finished)) {
        // This is added for automatic partition. We need to ensure that
        // all data has been sent before the incremental channel is closed.
        _finished = true;
    }

    // only serialize one chunk if is_repeated_request is true
    for (int i = 0; i < request.requests_size(); i++) {
        if ((!_enable_colocate_mv_index || i == 0) && chunk->num_rows() > 0) {
            auto pchunk = request.mutable_requests(i)->mutable_chunk();
            RETURN_IF_ERROR(_serialize_chunk(chunk.get(), pchunk));
            if (_parent->_flexible_partial_update) {
                // The chunk holds only the slots its rows need (see _append_flexible_rows()), which its ChunkPB
                // lists.
                request.mutable_requests(i)->set_flexible_column_subset(true);
            }
        }
    }

    _add_batch_closures[_current_request_index]->ref();
    _add_batch_closures[_current_request_index]->reset();
    _add_batch_closures[_current_request_index]->cntl.set_timeout_ms(_rpc_timeout_ms);
    set_ignore_overcrowded_for_load(_add_batch_closures[_current_request_index]->cntl);

    _add_batch_closures[_current_request_index]->request_size = request.ByteSizeLong();

    _mem_tracker->consume(_add_batch_closures[_current_request_index]->request_size);

    if (_enable_colocate_mv_index) {
        if (UNLIKELY(request.ByteSizeLong() > _parent->_rpc_http_min_size)) {
            TNetworkAddress brpc_addr;
            brpc_addr.hostname = _node_info->host;
            brpc_addr.port = _node_info->brpc_port;
            _add_batch_closures[_current_request_index]->cntl.http_request().set_content_type("application/proto");
            ASSIGN_OR_RETURN(auto http_stub, HttpBrpcStubCache::getInstance()->get_http_stub(brpc_addr));
            auto closure = _add_batch_closures[_current_request_index];
            serialize_to_iobuf<PTabletWriterAddChunksRequest>(request, &closure->cntl.request_attachment());
            FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_add_chunks,
                                       TABLET_WRITER_ADD_CHUNKS_FP_ACTION(_node_info->host, closure, request));
            http_stub->tablet_writer_add_chunks_via_http(&closure->cntl, nullptr, &closure->result, closure);
            VLOG(2) << "NodeChannel::_send_request() issue a http rpc, request size = "
                    << closure->cntl.request_attachment().size();
        } else {
            FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_add_chunks,
                                       TABLET_WRITER_ADD_CHUNKS_FP_ACTION(
                                               _node_info->host, _add_batch_closures[_current_request_index], request));
            _stub->tablet_writer_add_chunks(&_add_batch_closures[_current_request_index]->cntl, &request,
                                            &_add_batch_closures[_current_request_index]->result,
                                            _add_batch_closures[_current_request_index]);
        }
    } else {
        DCHECK(request.requests_size() == 1);
        if (UNLIKELY(request.ByteSizeLong() > _parent->_rpc_http_min_size)) {
            TNetworkAddress brpc_addr;
            brpc_addr.hostname = _node_info->host;
            brpc_addr.port = _node_info->brpc_port;
            _add_batch_closures[_current_request_index]->cntl.http_request().set_content_type("application/proto");
            ASSIGN_OR_RETURN(auto http_stub, HttpBrpcStubCache::getInstance()->get_http_stub(brpc_addr));
            auto closure = _add_batch_closures[_current_request_index];
            serialize_to_iobuf<PTabletWriterAddChunkRequest>(*request.mutable_requests(0),
                                                             &closure->cntl.request_attachment());
            FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_add_chunks,
                                       TABLET_WRITER_ADD_CHUNKS_FP_ACTION(_node_info->host, closure, request));
            http_stub->tablet_writer_add_chunk_via_http(&closure->cntl, nullptr, &closure->result, closure);
            VLOG(2) << "NodeChannel::_send_request() issue a http rpc, request size = "
                    << closure->cntl.request_attachment().size();
        } else {
#ifndef BE_TEST
            FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_add_chunks,
                                       TABLET_WRITER_ADD_CHUNKS_FP_ACTION(
                                               _node_info->host, _add_batch_closures[_current_request_index], request));
            _stub->tablet_writer_add_chunk(
                    &_add_batch_closures[_current_request_index]->cntl, request.mutable_requests(0),
                    &_add_batch_closures[_current_request_index]->result, _add_batch_closures[_current_request_index]);
#else
            std::tuple<int64_t, PTabletWriterAddChunksRequest*, ReusableClosure<PTabletWriterAddBatchResult>*>
                    rpc_tuple{_node_id, &request, _add_batch_closures[_current_request_index]};
            TEST_SYNC_POINT_CALLBACK("NodeChannel::rpc::add_chunk_send", &rpc_tuple);
#endif
        }
    }
    _next_packet_seq++;

    VLOG(2) << "NodeChannel[" << _load_info << "] send chunk request [rows: " << chunk->num_rows() << " eos: " << eos
            << "] to [" << _node_info->host << ":" << _node_info->brpc_port << "]";

    return Status::OK();
}

Status NodeChannel::_wait_request(ReusableClosure<PTabletWriterAddBatchResult>* closure) {
#ifndef BE_TEST
    if (!closure->join()) {
        return Status::OK();
    }
#else
    bool result;
    std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*> rpc_pair{closure, &result};
    TEST_SYNC_POINT_CALLBACK("NodeChannel::rpc::add_chunk_join", &rpc_pair);
    if (!result) {
        return Status::OK();
    }
#endif
    _mem_tracker->release(closure->request_size);

    COUNTER_UPDATE(_ts_profile->client_rpc_timer, closure->latency());

    if (closure->cntl.Failed()) {
        _cancelled = true;
        auto error_text = closure->cntl.ErrorText();
        _err_st = Status::InternalError(error_text);

        TTabletFailInfo fail_info;
        fail_info.__set_tabletId(-1);
        fail_info.__set_backendId(_node_id);
        _runtime_state->append_tablet_fail_infos(fail_info);
        _try_diagnose(error_text);
        return _err_st;
    }

    if (VLOG_IS_ON(2)) {
        // Printed without the shard infos: they carry storage credentials.
        PTabletWriterAddBatchResult printed = closure->result;
        if (printed.has_lake_tablet_data()) {
            printed.mutable_lake_tablet_data()->clear_shard_infos();
        }
        VLOG(2) << "NodeChannel[" << _load_info << "] recevied response : " << printed.DebugString() << "] from ["
                << _node_info->host << ":" << _node_info->brpc_port << "]";
    }

    Status st(closure->result.status());
    if (!st.ok()) {
        _cancelled = true;
        _err_st = st;

        for (auto& tablet : closure->result.failed_tablet_vec()) {
            TTabletFailInfo fail_info;
            fail_info.__set_tabletId(tablet.tablet_id());
            if (tablet.has_node_id()) {
                fail_info.__set_backendId(tablet.node_id());
            } else {
                fail_info.__set_backendId(_node_id);
            }
            _runtime_state->append_tablet_fail_infos(fail_info);
        }

        return _err_st;
    }

    if (closure->result.has_execution_time_us()) {
        _add_batch_counter.add_batch_execution_time_us += closure->result.execution_time_us();
        _add_batch_counter.add_batch_wait_lock_time_us += closure->result.wait_lock_time_us();
        _add_batch_counter.add_batch_wait_memtable_flush_time_us += closure->result.wait_memtable_flush_time_us();
        _add_batch_counter.add_batch_wait_writer_time_us += closure->result.wait_writer_time_us();
        _add_batch_counter.add_batch_num++;
    }

    if (closure->result.immutable_partition_ids_size() > 0) {
        auto immutable_partition_ids_size = _immutable_partition_ids.size();
        _immutable_partition_ids.insert(closure->result.immutable_partition_ids().begin(),
                                        closure->result.immutable_partition_ids().end());
        if (_immutable_partition_ids.size() != immutable_partition_ids_size) {
            string partition_ids_str;
            JoinInts(_immutable_partition_ids, ",", &partition_ids_str);
            LOG(INFO) << "NodeChannel[" << _load_info << "] immutable partition ids : " << partition_ids_str;
        }
    }

    std::set<int64_t> tablet_ids;
    for (auto& tablet : closure->result.tablet_vec()) {
        TTabletCommitInfo commit_info;
        commit_info.tabletId = tablet.tablet_id();
        if (tablet.has_node_id()) {
            commit_info.backendId = tablet.node_id();
        } else {
            commit_info.backendId = _node_id;
        }

        for (const auto& col_name : tablet.invalid_dict_cache_columns()) {
            _valid_dict_cache_info.invalid_dict_cache_column_set.insert(col_name);
        }

        for (size_t i = 0; i < tablet.valid_dict_cache_columns_size(); ++i) {
            int64_t version = 0;
            // Some BEs don't have this field during grayscale upgrades, and we need to detect this case
            if (tablet.valid_dict_collected_version_size() == tablet.valid_dict_cache_columns_size()) {
                version = tablet.valid_dict_collected_version(i);
            }
            const auto& col_name = tablet.valid_dict_cache_columns(i);
            _valid_dict_cache_info.valid_dict_cache_column_set.emplace(col_name, version);
            if (tablet.valid_dict_content_identities_size() == tablet.valid_dict_cache_columns_size()) {
                _valid_dict_cache_info.content_identities.emplace(col_name, tablet.valid_dict_content_identities(i));
            }
        }

        _tablet_commit_infos.emplace_back(std::move(commit_info));

        if (tablet_ids.size() < 128) {
            tablet_ids.insert(commit_info.tabletId);
        }
    }
    for (auto& log : *(closure->result.mutable_lake_tablet_data()->mutable_txn_logs())) {
        _txn_logs.emplace_back(std::move(log));
    }
    borrow_shard_infos(closure->result.lake_tablet_data().shard_infos());

    if (!tablet_ids.empty()) {
        string commit_tablet_id_list_str;
        JoinInts(tablet_ids, ",", &commit_tablet_id_list_str);
        LOG(INFO) << "OlapTableSink txn_id: " << _parent->_txn_id << " load_id: " << print_id(_parent->_load_id)
                  << " commit " << _tablet_commit_infos.size() << " tablets: " << commit_tablet_id_list_str;
    }

    if (closure->result.has_load_channel_profile()) {
        SCOPED_TIMER(_ts_profile->update_load_channel_profile_timer);
        const auto* buf = (const uint8_t*)(closure->result.load_channel_profile().data());
        uint32_t len = closure->result.load_channel_profile().size();
        TRuntimeProfileTree thrift_profile;
        auto profile_st = deserialize_thrift_msg(buf, &len, TProtocolType::BINARY, &thrift_profile);
        if (!profile_st.ok()) {
            LOG(ERROR) << "Failed to deserialize LoadChannel profile, NodeChannel[" << _load_info << "] from ["
                       << _node_info->host << ":" << _node_info->brpc_port << "], status: " << profile_st;
        } else {
            _runtime_state->load_channel_profile()->update(thrift_profile);
        }
    }

    return Status::OK();
}

Status NodeChannel::_wait_all_prev_request() {
    if (_next_packet_seq == 0) {
        return Status::OK();
    }

    for (auto closure : _add_batch_closures) {
        RETURN_IF_ERROR(_wait_request(closure));
    }

    return Status::OK();
}

bool NodeChannel::_check_prev_request_done() {
    if (UNLIKELY(_next_packet_seq == 0)) {
        return true;
    }

    for (size_t i = 0; i < _max_parallel_request_size; i++) {
        if (_add_batch_closures[i]->count() == 1) {
            _current_request_index = i;
            return true;
        }
    }

    return false;
}

bool NodeChannel::_check_all_prev_request_done() {
    if (UNLIKELY(_next_packet_seq == 0)) {
        return true;
    }

    for (size_t i = 0; i < _max_parallel_request_size; i++) {
        if (_add_batch_closures[i]->count() != 1) {
            return false;
        }
    }

    return true;
}

Status NodeChannel::_wait_one_prev_request() {
    if (_next_packet_seq == 0) {
        return Status::OK();
    }

    // 1. unblocking check last request for short-circuit
    // count() == 1 means request already finish so it wouldn't block
    if (_add_batch_closures[_current_request_index]->count() == 1) {
        RETURN_IF_ERROR(_wait_request(_add_batch_closures[_current_request_index]));
        return Status::OK();
    }

    // 2. unblocking check all other requests
    for (size_t i = 0; i < _max_parallel_request_size; i++) {
        if (_add_batch_closures[i]->count() == 1) {
            _current_request_index = i;
            RETURN_IF_ERROR(_wait_request(_add_batch_closures[i]));
            return Status::OK();
        }
    }

    // 3. waiting one request
    // TODO(meegoo): optimize to wait first finish request
    _current_request_index = 0;
    RETURN_IF_ERROR(_wait_request(_add_batch_closures[_current_request_index]));

    return Status::OK();
}

Status NodeChannel::_try_send_eos_and_process_all_response() {
    if (_cancelled) {
        return _err_st;
    }

    if (!_closed) {
        if (_check_prev_request_done()) {
            auto st = _send_request(true /* eos */, false /* finished */);
            if (!st.ok()) {
                _cancelled = true;
                _err_st = st;
            }
        }
        return _err_st;
    }

    // check the result of requests, and fail the channel if error happens as soon as possible
    if (_check_all_prev_request_done() && !_all_response_processed) {
        _all_response_processed = true;
        auto st = _wait_all_prev_request();
        if (!_cancelled && !st.ok()) {
            _cancelled = true;
            _err_st = st;
        }
    }
    return _err_st;
}

Status NodeChannel::try_close() {
    auto st = _try_send_eos_and_process_all_response();
    // if the error triggers a diagnose, should return the error until the diagnose finishes
    return _is_diagnose_done() ? st : Status::OK();
}

Status NodeChannel::try_finish() {
    if (_cancelled || _finished || _closed) {
        return _err_st;
    }

    if (_check_prev_request_done()) {
        auto st = _send_request(false /* eos */, true /* finished */);
        if (!st.ok()) {
            _cancelled = true;
            _err_st = st;
            return _err_st;
        }
    }

    return Status::OK();
}

bool NodeChannel::is_close_done() {
    return (_all_response_processed || _cancelled) && _is_diagnose_done();
}

bool NodeChannel::is_finished() {
    return (_finished && _check_all_prev_request_done()) || _cancelled;
}

Status NodeChannel::close_wait(RuntimeState* state) {
    DeferOp defer([&]() { _wait_diagnose(state); });
    if (_cancelled) {
        return _err_st;
    }

    // assign tablet dict infos
    if (!_tablet_commit_infos.empty()) {
        std::vector<std::string> invalid_dict_cache_columns;
        invalid_dict_cache_columns.assign(_valid_dict_cache_info.invalid_dict_cache_column_set.begin(),
                                          _valid_dict_cache_info.invalid_dict_cache_column_set.end());
        _tablet_commit_infos[0].__set_invalid_dict_cache_columns(invalid_dict_cache_columns);

        std::vector<std::string> valid_dict_cache_columns;
        std::vector<int64_t> valid_dict_collected_versions;
        std::vector<int64_t> identities;
        for (const auto& [name, version] : _valid_dict_cache_info.valid_dict_cache_column_set) {
            if (_valid_dict_cache_info.invalid_dict_cache_column_set.count(name) == 0) {
                valid_dict_cache_columns.emplace_back(name);
                valid_dict_collected_versions.emplace_back(version);
                if (!_valid_dict_cache_info.content_identities.empty()) {
                    identities.emplace_back(_valid_dict_cache_info.content_identities.at(name));
                }
            }
        }
        _tablet_commit_infos[0].__set_valid_dict_cache_columns(valid_dict_cache_columns);
        _tablet_commit_infos[0].__set_valid_dict_collected_versions(valid_dict_collected_versions);
        _tablet_commit_infos[0].__set_valid_dict_content_identities(identities);
    }

    // 3. commit tablet infos
    state->append_tablet_commit_infos(_tablet_commit_infos);

    return _err_st;
}

void NodeChannel::cancel(const Status& err_st) {
    if (_cancel_finished) return;

    if (_is_diagnose_done()) {
        _wait_diagnose(_runtime_state);
    }

    // cancel rpc request, accelerate the release of related resources
    for (auto closure : _add_batch_closures) {
        closure->cancel();
    }

    for (size_t i = 0; i < _builder.index_count(); i++) {
        _cancel(_builder.index_id_at(i), err_st);
    }

    _cancel_finished = true;
}

void NodeChannel::cancel() {
    cancel(_err_st);
}

void NodeChannel::_cancel(int64_t index_id, const Status& err_st) {
    _cancelled = true;
    _err_st = err_st;

    PTabletWriterCancelRequest request;
    request.set_allocated_id(&_parent->_load_id);
    request.set_index_id(index_id);
    request.set_sender_id(_parent->_sender_id);
    request.set_txn_id(_parent->_txn_id);
    request.set_sink_id(_parent->_sink_id);
    request.set_reason(err_st.to_string());

    auto closure = new RefCountClosure<PTabletWriterCancelResult>();

    closure->ref();
    closure->cntl.set_timeout_ms(_rpc_timeout_ms);
    set_ignore_overcrowded_for_load(closure->cntl);
    FAIL_POINT_TRIGGER_EXECUTE(load_tablet_writer_cancel,
                               TABLET_WRITER_CANCEL_FP_ACTION(_node_info->host, closure, closure->cntl, request));
    _stub->tablet_writer_cancel(&closure->cntl, &request, &closure->result, closure);
    request.release_id();
}

static std::atomic_int64_t s_small_rpc_timeout_profile_count{0};

void NodeChannel::_try_diagnose(const std::string& error_text) {
    if (error_text.find("[E1008]Reached timeout") == std::string::npos) {
        return;
    }
    if (!config::enable_load_diagnose || _diagnose_closure != nullptr) {
        return;
    }
    bool enable_profile = _rpc_timeout_ms > config::load_diagnose_rpc_timeout_profile_threshold_ms ||
                          (s_small_rpc_timeout_profile_count.fetch_add(1) % 20 == 0);
    bool enable_stack_trace = _rpc_timeout_ms > config::load_diagnose_rpc_timeout_stack_trace_threshold_ms;
    if (!enable_profile && !enable_stack_trace) {
        return;
    }
    _diagnose_closure = new RefCountClosure<PLoadDiagnoseResult>();
    _diagnose_closure->ref();
    set_ignore_overcrowded_for_load(_diagnose_closure->cntl);
    _diagnose_closure->cntl.set_timeout_ms(config::load_diagnose_send_rpc_timeout_ms);
    PLoadDiagnoseRequest request;
    request.set_allocated_id(&_parent->_load_id);
    request.set_txn_id(_parent->_txn_id);
    request.set_profile(enable_profile);
    request.set_stack_trace(enable_stack_trace);
    _diagnose_closure->ref();
#ifndef BE_TEST
    _stub->load_diagnose(&_diagnose_closure->cntl, &request, &_diagnose_closure->result, _diagnose_closure);
#else
    std::tuple<int64_t, PLoadDiagnoseRequest*, RefCountClosure<PLoadDiagnoseResult>*> rpc_tuple{_node_id, &request,
                                                                                                _diagnose_closure};
    TEST_SYNC_POINT_CALLBACK("NodeChannel::rpc::load_diagnose_send", &rpc_tuple);
#endif
    request.release_id();
    LOG(INFO) << "NodeChannel[" << _load_info << "] send diagnose request to [" << _node_info->host << ":"
              << _node_info->brpc_port << "], rpc_timeout_ms: " << _rpc_timeout_ms
              << ", enable_profile: " << enable_profile << ", enable_stack_trace: " << enable_stack_trace;
}

bool NodeChannel::_is_diagnose_done() {
    return _diagnose_closure == nullptr || _diagnose_closure->count() == 1;
}

void NodeChannel::_wait_diagnose(RuntimeState* state) {
    if (_diagnose_closure == nullptr) {
        return;
    }
    DeferOp defer([&]() { _release_diagnose_closure(); });
#ifndef BE_TEST
    _diagnose_closure->join();
#else
    TEST_SYNC_POINT_CALLBACK("NodeChannel::rpc::load_diagnose_join", _diagnose_closure);
#endif
    if (_diagnose_closure->cntl.Failed()) {
        LOG(WARNING) << "NodeChannel[" << _load_info << "] diagnose failed, node: [" << _node_info->host << ":"
                     << _node_info->brpc_port << "], error: " << _diagnose_closure->cntl.ErrorText();
        return;
    }
    PLoadDiagnoseResult& result = _diagnose_closure->result;
    bool has_profile = _process_diagnose_profile(state, result);
    bool has_stack_trace = false;
    if (result.has_stack_trace_status()) {
        Status status = Status(result.stack_trace_status());
        if (!status.ok()) {
            LOG(WARNING) << "NodeChannel[" << _load_info << "] diagnose stack trace failed, node: [" << _node_info->host
                         << ":" << _node_info->brpc_port << "], error: " << status;
        } else {
            has_stack_trace = true;
        }
    }
    LOG(INFO) << "NodeChannel[" << _load_info << "] diagnose success, node: [" << _node_info->host << ":"
              << _node_info->brpc_port << "], has_profile: " << has_profile << ", has_stack_trace: " << has_stack_trace;
}

bool NodeChannel::_process_diagnose_profile(RuntimeState* state, PLoadDiagnoseResult& result) {
    if (!result.has_profile_status()) {
        return false;
    }
    Status status = Status(result.profile_status());
    if (!status.ok()) {
        LOG(WARNING) << "NodeChannel[" << _load_info << "] diagnose profile failed, node: [" << _node_info->host << ":"
                     << _node_info->brpc_port << "], error: " << status;
        return false;
    }
    if (!result.has_profile_data()) {
        return false;
    }
    SCOPED_TIMER(_ts_profile->update_load_channel_profile_timer);
    const auto* buf = (const uint8_t*)(result.profile_data().data());
    uint32_t len = result.profile_data().size();
    TRuntimeProfileTree thrift_profile;
    bool has_profile = false;
    auto profile_st = deserialize_thrift_msg(buf, &len, TProtocolType::BINARY, &thrift_profile);
    if (!profile_st.ok()) {
        LOG(WARNING) << "NodeChannel[" << _load_info << "] diagnose profile failed, node: [" << _node_info->host << ":"
                     << _node_info->brpc_port << "], size: " << len << ", error: " << profile_st;
    } else {
        RuntimeProfile* load_channel_profile = state->load_channel_profile();
        load_channel_profile->update(thrift_profile);
        // Query runtime state is only available for pipeline engine
        auto* query_runtime_state = state->query_runtime_state();
        if (query_runtime_state != nullptr) {
            query_runtime_state->set_enable_profile();
        }
        has_profile = true;
    }
    return has_profile;
}

void NodeChannel::_release_diagnose_closure() {
    if (_diagnose_closure) {
        if (_diagnose_closure->unref()) {
            delete _diagnose_closure;
        }
        _diagnose_closure = nullptr;
    }
}

IndexChannel::~IndexChannel() {
    if (_where_clause != nullptr) {
        _where_clause->close(_parent->_state);
    }
}

Status IndexChannel::init(RuntimeState* state, const std::vector<PTabletWithPartition>& tablets, bool is_incremental) {
    {
        TEST_SYNC_POINT("IndexChannel::init::before_lock");
        std::unique_lock<std::shared_mutex> lock(_node_channels_mutex);
        TEST_SYNC_POINT("IndexChannel::init::after_lock");
        for (const auto& tablet : tablets) {
            auto* location = _parent->_location->find_tablet(tablet.tablet_id());
            if (location == nullptr) {
                auto msg = fmt::format("Not found tablet: {}", tablet.tablet_id());
                return Status::NotFound(msg);
            }
            auto node_ids_size = location->node_ids.size();
            for (size_t i = 0; i < node_ids_size; ++i) {
                auto& node_id = location->node_ids[i];
                NodeChannel* channel = nullptr;
                auto it = _node_channels.find(node_id);
                if (it == std::end(_node_channels)) {
                    auto channel_ptr = std::make_unique<NodeChannel>(_parent, node_id, is_incremental, _where_clause);
                    channel = channel_ptr.get();
                    _node_channels.emplace(node_id, std::move(channel_ptr));
                    if (is_incremental) {
                        _has_incremental_node_channel = true;
                    }
                } else {
                    channel = it->second.get();
                }
                channel->add_tablet(_index_id, tablet);
                if (_parent->_enable_replicated_storage && i == 0) {
                    channel->set_has_primary_replica(true);
                }
            }
        }
        for (auto& it : _node_channels) {
            RETURN_IF_ERROR(it.second->init(state));
        }
    }
    if (_where_clause != nullptr) {
        RETURN_IF_ERROR(_where_clause->prepare(_parent->_state));
        RETURN_IF_ERROR(_where_clause->open(_parent->_state));
    }
    {
        std::unique_lock<std::shared_mutex> lock(_failure_state_mutex);
        _write_quorum_type = _parent->_write_quorum_type;
    }
    return Status::OK();
}

void IndexChannel::mark_as_failed(const NodeChannel* ch) {
    std::unique_lock<std::shared_mutex> lock(_failure_state_mutex);
    // primary replica use for replicated storage
    // if primary replica failed, we should mark this index as failed
    if (ch->has_primary_replica()) {
        _has_intolerable_failure = true;
    }
    _failed_channels.insert(ch->node_id());
}

bool IndexChannel::has_intolerable_failure() {
    std::shared_lock<std::shared_mutex> lock(_failure_state_mutex);
    if (_has_intolerable_failure) {
        return _has_intolerable_failure;
    }
    if (_write_quorum_type == TWriteQuorumType::ALL) {
        return _failed_channels.size() > 0;
    } else if (_write_quorum_type == TWriteQuorumType::ONE) {
        return _failed_channels.size() >= _parent->_num_repicas;
    } else {
        return _failed_channels.size() >= ((_parent->_num_repicas + 1) / 2);
    }
}

} // namespace starrocks
