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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/exec/tablet_sink.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exec/tablet_sink.h"

<<<<<<< HEAD:be/src/exec/tablet_sink.cpp
=======
#include <algorithm>
#include <boost/algorithm/string/predicate.hpp>
>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999)):be/src/data_sink/tablet/olap_table_sink.cpp
#include <cstring>
#include <memory>
#include <numeric>
#include <sstream>
#include <utility>

#include "agent/master_info.h"
#include "agent/utils.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "common/config.h"
#include "common/statusor.h"
#include "common/tracer.h"
#include "exec/pipeline/query_context.h"
#include "exec/range_tablet_sink_sender.h"
#include "exec/tablet_sink_colocate_sender.h"
#include "exprs/expr.h"
#include "gutil/strings/fastmem.h"
#include "gutil/strings/join.h"
#include "gutil/strings/substitute.h"
#include "runtime/current_thread.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "serde/protobuf_serde.h"
#include "simd/simd.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "util/brpc_stub_cache.h"
#include "util/compression/compression_utils.h"
#include "util/defer_op.h"
#include "util/stack_util.h"
#include "util/thread.h"
#include "util/thrift_rpc_helper.h"
#include "util/uid_util.h"

static const uint8_t VALID_SEL_FAILED = 0x0;
static const uint8_t VALID_SEL_OK = 0x1;
// it's a valid value and selected, but it's null
// and we don't need following extra check
// make sure the least bit is 1.
static const uint8_t VALID_SEL_OK_AND_NULL = 0x3;

namespace starrocks {

OlapTableSink::OlapTableSink(ObjectPool* pool, const std::vector<TExpr>& texprs, Status* status, RuntimeState* state)
        : _pool(pool), _rpc_http_min_size(state->get_rpc_http_min_size()) {
    if (!texprs.empty()) {
        *status = Expr::create_expr_trees(_pool, texprs, &_output_expr_ctxs, state);
    }
}

Status OlapTableSink::init(const TDataSink& t_sink, RuntimeState* state) {
    DCHECK(t_sink.__isset.olap_table_sink);
    const auto& table_sink = t_sink.olap_table_sink;
    _merge_condition = table_sink.merge_condition;
    _encryption_meta = table_sink.encryption_meta;
    _partial_update_mode = table_sink.partial_update_mode;
    _load_id.set_hi(table_sink.load_id.hi);
    _load_id.set_lo(table_sink.load_id.lo);
    _txn_id = table_sink.txn_id;
    _sink_id = t_sink.__isset.sink_id ? t_sink.sink_id : 0;
    _txn_trace_parent = table_sink.txn_trace_parent;
    _num_repicas = table_sink.num_replicas;
    _need_gen_rollup = table_sink.need_gen_rollup;
    _tuple_desc_id = table_sink.tuple_id;
    _is_lake_table = table_sink.is_lake_table;
    _write_txn_log = table_sink.write_txn_log;
    _enable_data_file_bundling = table_sink.enable_data_file_bundling;
    _is_multi_statements_txn = table_sink.is_multi_statements_txn;
    _enable_lake_per_partition_coordinator_txn_log = table_sink.enable_lake_per_partition_coordinator_txn_log;
    _keys_type = table_sink.keys_type;
    if (table_sink.__isset.null_expr_in_auto_increment) {
        _null_expr_in_auto_increment = table_sink.null_expr_in_auto_increment;
        _miss_auto_increment_column = table_sink.miss_auto_increment_column;
        _auto_increment_slot_id = table_sink.auto_increment_slot_id;
    }
    if (table_sink.__isset.write_quorum_type) {
        _write_quorum_type = table_sink.write_quorum_type;
    }
    if (table_sink.__isset.enable_replicated_storage) {
        _enable_replicated_storage = table_sink.enable_replicated_storage;
    }
    if (table_sink.__isset.db_name) {
        state->set_db(table_sink.db_name);
    }
    state->set_txn_id(table_sink.txn_id);
    if (table_sink.__isset.label) {
        state->set_load_label(table_sink.label);
    }
    if (table_sink.__isset.automatic_bucket_size) {
        _automatic_bucket_size = table_sink.automatic_bucket_size;
    }

    _schema = std::make_shared<OlapTableSchemaParam>();
    RETURN_IF_ERROR(_schema->init(table_sink.schema, state));
    _vectorized_partition = _pool->add(new OlapTablePartitionParam(_schema, table_sink.partition));
    RETURN_IF_ERROR(_vectorized_partition->init(state));
    _location = _pool->add(new OlapTableLocationParam(table_sink.location));
    _nodes_info = _pool->add(new StarRocksNodesInfo(table_sink.nodes_info));

    if (table_sink.__isset.load_channel_timeout_s) {
        _load_channel_timeout_s = table_sink.load_channel_timeout_s;
    } else {
        _load_channel_timeout_s = config::streaming_load_rpc_max_alive_time_sec;
    }

    if (table_sink.__isset.dynamic_overwrite) {
        _dynamic_overwrite = table_sink.dynamic_overwrite;
    }
    if (table_sink.__isset.ignore_out_of_partition) {
        _ignore_out_of_partition = table_sink.ignore_out_of_partition;
    }
    _enable_automatic_partition = _vectorized_partition->enable_automatic_partition();
    if (_enable_automatic_partition) {
        _automatic_partition_token =
                state->exec_env()->automatic_partition_pool()->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    }
    // init _colocate_mv_index: Only use colocate mv when both FE/BE's config are set true.
    if (table_sink.__isset.enable_colocate_mv_index) {
        _colocate_mv_index = table_sink.enable_colocate_mv_index && config::enable_load_colocate_mv;
    }

    if (state->query_ctx()) {
        // Query context is only available for pipeline engine (insert/broker load)
        auto query_ctx = state->query_ctx();
        _load_channel_profile_config.set_enable_profile(query_ctx->get_enable_profile_flag());
        _load_channel_profile_config.set_big_query_profile_threshold_ns(
                query_ctx->get_big_query_profile_threshold_ns());
        _load_channel_profile_config.set_runtime_profile_report_interval_ns(
                query_ctx->get_runtime_profile_report_interval_ns());
    } else {
        // For non-pipeline engine (stream load/routine load), get the profile config from query options
        auto& query_options = state->query_options();
        bool enable_profile = query_options.__isset.enable_profile && query_options.enable_profile;
        int64_t load_profile_collect_second =
                query_options.__isset.load_profile_collect_second ? query_options.load_profile_collect_second : -1;
        // when enable_profile and load_profile_collect_second are set, use big query threshold to control the profile
        if (enable_profile && load_profile_collect_second > 0) {
            _load_channel_profile_config.set_enable_profile(false);
            _load_channel_profile_config.set_big_query_profile_threshold_ns(load_profile_collect_second * 1e9);
        } else if (enable_profile) {
            _load_channel_profile_config.set_enable_profile(true);
            _load_channel_profile_config.set_big_query_profile_threshold_ns(-1);
        } else {
            _load_channel_profile_config.set_enable_profile(false);
            _load_channel_profile_config.set_big_query_profile_threshold_ns(-1);
        }
        _load_channel_profile_config.set_runtime_profile_report_interval_ns(std::numeric_limits<int64_t>::max());
    }
    _span = Tracer::Instance().start_trace_or_add_span("olap_table_sink", _txn_trace_parent);
    _is_initialized = true;
    return Status::OK();
}

void OlapTableSink::_prepare_profile(RuntimeState* state) {
    // For pipeline, the profile will be set in OlapTableSinkOperator::prepare
    // For non-pipeline, the profile should be created and added to state's object pool
    if (_profile == nullptr) {
        _profile = state->obj_pool()->add(new RuntimeProfile("OlapTableSink"));
    }
    _profile->add_info_string("TxnID", fmt::format("{}", _txn_id));
    _profile->add_info_string("IndexNum", fmt::format("{}", _schema->indexes().size()));
    _profile->add_info_string("ReplicatedStorage", fmt::format("{}", _enable_replicated_storage));
    _profile->add_info_string("AutomaticPartition", fmt::format("{}", _enable_automatic_partition));
    _profile->add_info_string("AutomaticBucketSize", fmt::format("{}", _automatic_bucket_size));
    _profile->add_info_string("DynamicOverwrite", fmt::format("{}", _dynamic_overwrite));

    _ts_profile = state->obj_pool()->add(new TabletSinkProfile());
    _ts_profile->runtime_profile = _profile;
    _ts_profile->input_rows_counter = ADD_COUNTER(_profile, "RowsRead", TUnit::UNIT);
    _ts_profile->output_rows_counter = ADD_COUNTER(_profile, "RowsReturned", TUnit::UNIT);
    _ts_profile->filtered_rows_counter = ADD_COUNTER(_profile, "RowsFiltered", TUnit::UNIT);
    _ts_profile->open_timer = ADD_TIMER(_profile, "OpenTime");
    _ts_profile->close_timer = ADD_TIMER(_profile, "CloseWaitTime");
    _ts_profile->prepare_data_timer = ADD_TIMER(_profile, "PrepareDataTime");
    _ts_profile->convert_chunk_timer = ADD_CHILD_TIMER(_profile, "ConvertChunkTime", "PrepareDataTime");
    _ts_profile->validate_data_timer = ADD_CHILD_TIMER(_profile, "ValidateDataTime", "PrepareDataTime");
    _ts_profile->send_data_timer = ADD_TIMER(_profile, "SendDataTime");
    _ts_profile->pack_chunk_timer = ADD_CHILD_TIMER(_profile, "PackChunkTime", "SendDataTime");
    _ts_profile->send_rpc_timer = ADD_CHILD_TIMER(_profile, "SendRpcTime", "SendDataTime");
    _ts_profile->wait_response_timer = ADD_CHILD_TIMER(_profile, "WaitResponseTime", "SendDataTime");
    _ts_profile->serialize_chunk_timer = ADD_CHILD_TIMER(_profile, "SerializeChunkTime", "SendRpcTime");
    _ts_profile->compress_timer = ADD_CHILD_TIMER(_profile, "CompressTime", "SendRpcTime");
    _ts_profile->client_rpc_timer = ADD_TIMER(_profile, "RpcClientSideTime");
    _ts_profile->server_rpc_timer = ADD_TIMER(_profile, "RpcServerSideTime");
    _ts_profile->server_wait_flush_timer = ADD_TIMER(_profile, "RpcServerWaitFlushTime");
    _ts_profile->alloc_auto_increment_timer = ADD_TIMER(_profile, "AllocAutoIncrementTime");
    _ts_profile->update_load_channel_profile_timer = ADD_TIMER(_profile, "UpdateLoadChannelProfileTime");
}

void OlapTableSink::set_profile(RuntimeProfile* profile) {
    if (_profile != nullptr) {
        LOG(WARNING) << "OlapTableSink profile is set duplicated, load_id: " << print_id(_load_id)
                     << ", txn_id: " << _txn_id << ", stack\n"
                     << get_stack_trace();
        return;
    }
    _profile = profile;
}

Status OlapTableSink::prepare(RuntimeState* state) {
    _span->AddEvent("prepare");
    _prepare_profile(state);

    SCOPED_TIMER(_profile->total_time_counter());

    RETURN_IF_ERROR(DataSink::prepare(state));

    _state = state;

    _sender_id = state->per_fragment_instance_idx();
    _num_senders = state->num_per_fragment_instances();

    // Prepare the exprs to run.
    RETURN_IF_ERROR(Expr::prepare(_output_expr_ctxs, state));
    RETURN_IF_ERROR(_vectorized_partition->prepare(state));

    // get table's tuple descriptor
    _output_tuple_desc = state->desc_tbl().get_tuple_descriptor(_tuple_desc_id);
    if (_output_tuple_desc == nullptr) {
        LOG(WARNING) << "unknown destination tuple descriptor, id=" << _tuple_desc_id;
        return Status::InternalError("unknown destination tuple descriptor");
    }
    if (!_output_expr_ctxs.empty()) {
        if (_output_expr_ctxs.size() != _output_tuple_desc->slots().size()) {
            LOG(WARNING) << "number of exprs is not same with slots, num_exprs=" << _output_expr_ctxs.size()
                         << ", num_slots=" << _output_tuple_desc->slots().size();
            return Status::InternalError("number of exprs is not same with slots");
        }
        for (int i = 0; i < _output_expr_ctxs.size(); ++i) {
            if (!is_type_compatible(_output_expr_ctxs[i]->root()->type().type,
                                    _output_tuple_desc->slots()[i]->type().type)) {
                auto msg = fmt::format("type of exprs is not match slot's, expr_type={}, slot_type={}, slot_name={}",
                                       _output_expr_ctxs[i]->root()->type().type,
                                       _output_tuple_desc->slots()[i]->type().type,
                                       _output_tuple_desc->slots()[i]->col_name());
                LOG(WARNING) << msg;
                return Status::InternalError(msg);
            }
        }
    }

    _max_decimalv2_val.resize(_output_tuple_desc->slots().size());
    _min_decimalv2_val.resize(_output_tuple_desc->slots().size());
    // check if need validate batch
    for (int i = 0; i < _output_tuple_desc->slots().size(); ++i) {
        auto* slot = _output_tuple_desc->slots()[i];
        switch (slot->type().type) {
        case TYPE_DECIMALV2:
            _max_decimalv2_val[i].to_max_decimal(slot->type().precision, slot->type().scale);
            _min_decimalv2_val[i].to_min_decimal(slot->type().precision, slot->type().scale);
            break;
        case TYPE_CHAR:
        case TYPE_VARCHAR:
        case TYPE_DATE:
        case TYPE_DATETIME:
        case TYPE_HLL:
        case TYPE_OBJECT:
            break;
        default:
            break;
        }
    }

    _load_mem_limit = state->get_load_mem_limit();

    // map index_id to TabletBEMap(map tablet_id to backend id)
    IndexIdToTabletBEMap index_id_to_tablet_be_map;
    // open all channels
    RETURN_IF_ERROR(_init_node_channels(state, index_id_to_tablet_be_map));

    std::vector<IndexChannel*> index_channels;
    for (const auto& channel : _channels) {
        index_channels.emplace_back(channel.get());
    }
    std::unordered_map<int64_t, NodeChannel*> node_channels;
    for (auto& it : _node_channels) {
        node_channels[it.first] = it.second.get();
    }

    if (_colocate_mv_index) {
        _tablet_sink_sender = std::make_unique<TabletSinkColocateSender>(
                _load_id, _txn_id, std::move(index_id_to_tablet_be_map), _vectorized_partition,
                std::move(index_channels), std::move(node_channels), _output_expr_ctxs, _enable_replicated_storage,
                _write_quorum_type, _num_repicas);
    } else if (_vectorized_partition->is_range_distribution()) {
        _tablet_sink_sender = std::make_unique<RangeTabletSinkSender>(
                _load_id, _txn_id, std::move(index_id_to_tablet_be_map), _vectorized_partition,
                std::move(index_channels), std::move(node_channels), _output_expr_ctxs, _enable_replicated_storage,
                _write_quorum_type, _num_repicas);
    } else {
        _tablet_sink_sender = std::make_unique<TabletSinkSender>(
                _load_id, _txn_id, std::move(index_id_to_tablet_be_map), _vectorized_partition,
                std::move(index_channels), std::move(node_channels), _output_expr_ctxs, _enable_replicated_storage,
                _write_quorum_type, _num_repicas);
    }
    return Status::OK();
}

Status OlapTableSink::_init_node_channels(RuntimeState* state, IndexIdToTabletBEMap& index_id_to_tablet_be_map) {
    const auto& partitions = _vectorized_partition->get_partitions();
    for (int i = 0; i < _schema->indexes().size(); ++i) {
        // collect all tablets belong to this rollup
        std::vector<PTabletWithPartition> tablets;
        auto* index = _schema->indexes()[i];
        auto& tablet_to_be = index_id_to_tablet_be_map[index->index_id];
        for (auto& [id, part] : partitions) {
            for (auto tablet_id : part->indexes[i].tablet_ids) {
                auto& tablet_info = tablets.emplace_back();
                tablet_info.set_tablet_id(tablet_id);
                tablet_info.set_partition_id(part->id);

                // setup replicas
                auto* location = _location->find_tablet(tablet_id);
                if (location == nullptr) {
                    auto msg = fmt::format("Failed to find tablet_id {} location info", tablet_id);
                    return Status::NotFound(msg);
                }
                if (!tablet_to_be.emplace(tablet_id, location->node_ids).second) {
                    return Status::InvalidArgument(fmt::format("Duplicated tablet_id: {}", tablet_id));
                }

                auto node_ids_size = location->node_ids.size();
                for (size_t i = 0; i < node_ids_size; ++i) {
                    auto& node_id = location->node_ids[i];
                    auto node_info = _nodes_info->find_node(node_id);
                    if (node_info == nullptr) {
                        return Status::InvalidArgument(fmt::format("Unknown node_id: {}", node_id));
                    }
                    auto* replica = tablet_info.add_replicas();
                    replica->set_host(node_info->host);
                    replica->set_port(node_info->brpc_port);
                    replica->set_node_id(node_id);
                }

                // colocate mv load doesn't has IndexChannel, initialize NodeChannel here
                if (_colocate_mv_index) {
                    for (size_t i = 0; i < node_ids_size; ++i) {
                        auto& node_id = location->node_ids[i];
                        NodeChannel* node_channel = nullptr;
                        auto it = _node_channels.find(node_id);
                        if (it == std::end(_node_channels)) {
                            auto channel_ptr = std::make_unique<NodeChannel>(this, node_id, false);
                            node_channel = channel_ptr.get();
                            _node_channels.emplace(node_id, std::move(channel_ptr));
                        } else {
                            node_channel = it->second.get();
                        }
                        node_channel->add_tablet(index->index_id, tablet_info);
                        if (_enable_replicated_storage && i == 0) {
                            node_channel->set_has_primary_replica(true);
                        }
                    }
                }
            }
        }

        auto channel = std::make_unique<IndexChannel>(this, index->index_id, index->where_clause);
        RETURN_IF_ERROR(channel->init(state, tablets, false));
        _channels.emplace_back(std::move(channel));
    }
    if (_colocate_mv_index) {
        for (auto& it : _node_channels) {
            RETURN_IF_ERROR(it.second->init(state));
        }
    }
    return Status::OK();
}

Status OlapTableSink::open(RuntimeState* state) {
    if (!_is_initialized) {
        return Status::OK();
    }

    auto open_span = Tracer::Instance().add_span("open", _span);
    SCOPED_TIMER(_profile->total_time_counter());
    SCOPED_TIMER(_ts_profile->open_timer);
    RETURN_IF_ERROR(try_open(state));
    RETURN_IF_ERROR(open_wait());

    return Status::OK();
}

Status OlapTableSink::try_open(RuntimeState* state) {
    if (!_is_initialized) {
        return Status::OK();
    }
    return _tablet_sink_sender->try_open(state);
}

bool OlapTableSink::is_open_done() {
    if (!_is_initialized) {
        return true;
    }
    return _tablet_sink_sender->is_open_done();
}

Status OlapTableSink::open_wait() {
    if (!_is_initialized) {
        return Status::OK();
    }
    return _tablet_sink_sender->open_wait();
}

bool OlapTableSink::is_full() {
    if (!_is_initialized) {
        return false;
    }
    return _is_automatic_partition_running.load(std::memory_order_acquire) || _tablet_sink_sender->is_full();
}

Status OlapTableSink::_automatic_create_partition() {
    TCreatePartitionRequest request;
    TCreatePartitionResult result;
    request.__set_txn_id(_txn_id);
    request.__set_db_id(_vectorized_partition->db_id());
    request.__set_table_id(_vectorized_partition->table_id());
    request.__set_partition_values(_partition_not_exist_row_values);
    if (_dynamic_overwrite) {
        request.__set_is_temp(true);
    }

    LOG(INFO) << "load_id=" << print_id(_load_id) << ", txn_id: " << std::to_string(_txn_id)
              << " automatic partition rpc begin request " << request;
    TNetworkAddress master_addr = get_master_address();
    auto timeout_ms = _runtime_state->query_options().query_timeout * 1000 / 2;
    int retry_times = 0;
    int64_t start_ts = butil::gettimeofday_s();

    do {
        if (retry_times++ > 1) {
            SleepFor(MonoDelta::FromMilliseconds(std::min(5000, timeout_ms)));
            VLOG(2) << "load_id=" << print_id(_load_id) << ", txn_id: " << std::to_string(_txn_id)
                    << " automatic partition rpc retry " << retry_times;
        }
        RETURN_IF_ERROR(ThriftRpcHelper::rpc<FrontendServiceClient>(
                master_addr.hostname, master_addr.port,
                [&request, &result](FrontendServiceConnection& client) { client->createPartition(result, request); },
                timeout_ms));
    } while (result.status.status_code == TStatusCode::SERVICE_UNAVAILABLE &&
             butil::gettimeofday_s() - start_ts < timeout_ms / 1000);

    LOG(INFO) << "load_id=" << print_id(_load_id) << ", txn_id: " << std::to_string(_txn_id)
              << " automatic partition rpc end response " << result;
    if (result.status.status_code == TStatusCode::OK) {
        // add new created partitions
        RETURN_IF_ERROR(_vectorized_partition->add_partitions(result.partitions));

        // add new tablet locations
        _location->add_locations(result.tablets);

        // update new node info
        _nodes_info->add_nodes(result.nodes);

        // incremental open node channel
        RETURN_IF_ERROR(_incremental_open_node_channel(result.partitions));
    }

    return Status(result.status);
}

Status OlapTableSink::_update_immutable_partition(const std::set<int64_t>& partition_ids) {
    std::set<int64_t> partition_ids_to_be_updated;
    for (auto partition_id : partition_ids) {
        if (!_immutable_partition_ids.contains(partition_id)) {
            _immutable_partition_ids.insert(partition_id);
            partition_ids_to_be_updated.insert(partition_id);
        }
    }

    if (partition_ids_to_be_updated.empty()) {
        return Status::OK();
    }

    TImmutablePartitionRequest request;
    TImmutablePartitionResult result;
    request.__set_txn_id(_txn_id);
    request.__set_db_id(_vectorized_partition->db_id());
    request.__set_table_id(_vectorized_partition->table_id());
    request.__isset.partition_ids = true;
    for (auto partition_id : partition_ids_to_be_updated) {
        request.partition_ids.push_back(partition_id);
    }
    auto backend_id = get_backend_id();
    if (backend_id.has_value()) {
        request.__set_backend_id(backend_id.value());
    }

    RETURN_IF_ERROR(_vectorized_partition->remove_partitions(request.partition_ids));

    LOG(INFO) << "immutable partition rpc begin request " << request;
    TNetworkAddress master_addr = get_master_address();
    auto timeout_ms = _runtime_state->query_options().query_timeout * 1000 / 2;
    RETURN_IF_ERROR(ThriftRpcHelper::rpc<FrontendServiceClient>(
            master_addr.hostname, master_addr.port,
            [&request, &result](FrontendServiceConnection& client) {
                client->updateImmutablePartition(result, request);
            },
            timeout_ms));
    LOG(INFO) << "immutable partition rpc end response " << result;
    if (result.status.status_code == TStatusCode::OK) {
        // add new created partitions
        RETURN_IF_ERROR(_vectorized_partition->add_partitions(result.partitions));

        // add new tablet locations
        _location->add_locations(result.tablets);

        // update new node info
        _nodes_info->add_nodes(result.nodes);

        // incremental open node channel
        RETURN_IF_ERROR(_incremental_open_node_channel(result.partitions));
    }

    return Status(result.status);
}

Status OlapTableSink::_incremental_open_node_channel(const std::vector<TOlapTablePartition>& partitions) {
    std::map<int64_t, std::vector<PTabletWithPartition>> index_tablets_map;
    IndexIdToTabletBEMap index_tablet_bes_map;
    for (auto& t_part : partitions) {
        for (auto& index : t_part.indexes) {
            auto& tablets = index_tablets_map[index.index_id];
            auto& tablet_to_be = index_tablet_bes_map[index.index_id];
            // setup new partitions's tablets
            for (auto tablet_id : index.tablet_ids) {
                auto& tablet_info = tablets.emplace_back();
                tablet_info.set_tablet_id(tablet_id);
                // TODO: support logical materialized views;
                tablet_info.set_partition_id(t_part.id);

                auto* location = _location->find_tablet(tablet_id);
                if (location == nullptr) {
                    auto msg = fmt::format("Failed to find tablet_id {} location info in incremental open", tablet_id);
                    return Status::NotFound(msg);
                }
                if (!tablet_to_be.emplace(tablet_id, location->node_ids).second) {
                    return Status::InvalidArgument(fmt::format("Duplicated tablet_id: {}", tablet_id));
                }

                for (auto& node_id : location->node_ids) {
                    auto node_info = _nodes_info->find_node(node_id);
                    if (node_info == nullptr) {
                        return Status::InvalidArgument(fmt::format("Unknown node_id: {}", node_id));
                    }
                    auto* replica = tablet_info.add_replicas();
                    replica->set_host(node_info->host);
                    replica->set_port(node_info->brpc_port);
                    replica->set_node_id(node_id);
                }
            }
        }
    }

    for (auto& channel : _channels) {
        int64_t index_id = channel->index_id();
        // initialize index channel
        RETURN_IF_ERROR(channel->init(_runtime_state, index_tablets_map[index_id], true));

        // add into index_id_to_tablet_be_map
        auto* index_id_to_tablet_be_map = _tablet_sink_sender->index_id_to_tablet_be_map();
        if (index_id_to_tablet_be_map->find(index_id) == index_id_to_tablet_be_map->end()) {
            LOG(WARNING) << "Incremental tablet open failed, index_id=" << index_id
                         << " not found in index_id_to_tablet_be_map";
            return Status::InternalError(
                    "Incremental tablet open failed, index_id not found in index_id_to_tablet_be_map");
        }
        for (auto& [tablet_id, bes] : index_tablet_bes_map[index_id]) {
            (*index_id_to_tablet_be_map)[index_id].emplace(tablet_id, std::move(bes));
        }

        // incremental open new partition's tablet on storage side
        channel->for_each_node_channel([](NodeChannel* ch) { ch->try_incremental_open(); });

        Status err_st = Status::OK();
        channel->for_each_node_channel([&channel, &err_st](NodeChannel* ch) {
            auto st = ch->open_wait();
            if (!st.ok()) {
                LOG(WARNING) << ch->name() << ", tablet open failed, " << ch->print_load_info()
                             << ", node=" << ch->node_info()->host << ":" << ch->node_info()->brpc_port
                             << ", errmsg=" << st.message();
                err_st = st.clone_and_append(string(" be:") + ch->node_info()->host);
                channel->mark_as_failed(ch);
            }
        });

        if (channel->has_intolerable_failure()) {
            LOG(WARNING) << "Open channel failed. load_id: " << print_id(_load_id) << ", error: " << err_st.to_string();
            return err_st;
        }
    }

    return Status::OK();
}

Status OlapTableSink::send_chunk(RuntimeState* state, Chunk* chunk) {
    return _send_chunk(state, chunk, false);
}

Status OlapTableSink::send_chunk_nonblocking(RuntimeState* state, Chunk* chunk) {
    return _send_chunk(state, chunk, true);
}

Status OlapTableSink::_send_chunk(RuntimeState* state, Chunk* chunk, bool nonblocking) {
    SCOPED_TIMER(_profile->total_time_counter());
    DCHECK(chunk->num_rows() > 0);
    size_t num_rows = chunk->num_rows();
    size_t serialize_size = serde::ProtobufChunkSerde::max_serialized_size(*chunk);
    // This call resends the chunk of the last call, which returned EAgain to wait for the partitions it requested.
    // That call already converted and validated the chunk, and the validation rewrote it: _validate_data replaced
    // the nullable column of each NOT NULL slot with its data column, so the chunk no longer shows which rows held a
    // NULL there. Validating it again would let those rows through with whatever value lies under the NULL, and log
    // the errors of the other failed rows twice. Keep the first validation and go on from the partition lookup, as
    // the blocking path does once the partitions exist.
    const bool resend = _has_automatic_partition;

    {
        SCOPED_TIMER(_ts_profile->prepare_data_timer);
        {
            SCOPED_RAW_TIMER(&_convert_batch_ns);
            if (resend) {
                if (!_output_expr_ctxs.empty()) {
                    chunk = _output_chunk.get();
                }
            } else if (_first_sink != nullptr) {
                // The first sink converted the chunk: into its output chunk when the plan has output exprs, else in
                // place, with the same tuple.
                if (!_output_expr_ctxs.empty()) {
                    chunk = _first_sink->_output_chunk.get();
                }
            } else if (!_output_expr_ctxs.empty()) {
                _output_chunk = std::make_unique<Chunk>();
                for (size_t i = 0; i < _output_expr_ctxs.size(); ++i) {
                    ASSIGN_OR_RETURN(ColumnPtr tmp, _output_expr_ctxs[i]->evaluate(chunk));
                    MutableColumnPtr output_column = nullptr;
                    if (tmp->only_null()) {
                        // Only null column maybe lost type info
                        output_column = ColumnHelper::create_column(_output_tuple_desc->slots()[i]->type(), true);
                        output_column->append_nulls(num_rows);
                    } else {
                        // Unpack normal const column
                        output_column = ColumnHelper::unpack_and_duplicate_const_column(num_rows, std::move(tmp));
                    }
                    DCHECK(output_column != nullptr);
                    _output_chunk->append_column(std::move(output_column), _output_tuple_desc->slots()[i]->id());
                }
                chunk = _output_chunk.get();
            } else {
                chunk->reset_slot_id_to_index();
                for (size_t i = 0; i < _output_tuple_desc->slots().size(); ++i) {
                    chunk->set_slot_id_to_index(_output_tuple_desc->slots()[i]->id(), i);
                }
            }
            DCHECK_EQ(chunk->get_slot_id_to_index_map().size(), _output_tuple_desc->slots().size());
        }

        if (!resend) {
            if (_first_sink != nullptr) {
                // The first sink validated this chunk and changed it: it unwrapped the NOT NULL slots, filled the
                // auto-increment ids, and cut and padded the CHAR values. Checking it again would admit rows the first
                // sink rejected. Take the rows the first sink loads instead: the partition this sink writes replaces
                // one of the first sink's, and must not take a row that one does not.
                if (_flexible_partial_update) {
                    // Not a check, and the chunk stays as it is: the node channels and the padding of this sink read
                    // the column sets of the rows (see _flexible_slots_of_rows()). No double write runs a flexible
                    // partial update today.
                    RETURN_IF_ERROR(_resolve_flexible_column_sets(chunk));
                }
                _validate_selection = _first_sink->_validate_selection;
                // Find partitions by the CHAR values the first sink routed by. Its padding has since replaced them in
                // the chunk, and cut each value longer than its column, which passes when the length check is off.
                for (const auto& [slot_id, column] : _first_sink->_routed_char_columns) {
                    DCHECK_EQ(column->size(), num_rows);
                    // By value: the chunk still registers the column's address, maybe at the index of a freed column
                    // that had the same address, which the lvalue overload DCHECKs. The chunk takes its own copy, and
                    // the first sink's column stays as the first sink kept it.
                    chunk->update_column(ColumnPtr(column), slot_id);
                }
            } else {
                {
                    SCOPED_TIMER(_ts_profile->alloc_auto_increment_timer);
                    RETURN_IF_ERROR(_fill_auto_increment_id(chunk));
                }
                SCOPED_RAW_TIMER(&_validate_data_ns);
                if (_flexible_partial_update) {
                    RETURN_IF_ERROR(_resolve_flexible_column_sets(chunk));
                }
                _validate_selection.assign(num_rows, VALID_SEL_OK);
                _validate_data(state, chunk, config::enable_check_char_bytes_after_nul);
                _cut_char_values_at_nul(chunk);
            }
<<<<<<< HEAD:be/src/exec/tablet_sink.cpp
            SCOPED_RAW_TIMER(&_validate_data_ns);
            _validate_selection.assign(num_rows, VALID_SEL_OK);
            // Read once, so that the check and the cut of this chunk agree, and a resend keeps their decision.
            const bool check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
            _validate_data(state, chunk, check_char_bytes_after_nul);
            _cut_char_values_at_nul(chunk, check_char_bytes_after_nul);
=======
>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999)):be/src/data_sink/tablet/olap_table_sink.cpp
        }
        DCHECK_EQ(_validate_selection.size(), num_rows);
        {
            uint32_t num_rows_after_validate = SIMD::count_nonzero(_validate_selection);
            std::vector<int> invalid_row_indexs;

            // automatic bucket
            std::set<int64_t> immutable_partition_ids;
            if (_tablet_sink_sender->get_immutable_partition_ids(&immutable_partition_ids)) {
                RETURN_IF_ERROR(_update_immutable_partition(immutable_partition_ids));
            }

            // _enable_automatic_partition is true means destination table using automatic partition
            // _has_automatic_partition is true means last send_chunk already create partition in nonblocking mode
            // we don't need to create again since it will resend last chunk
            if (_enable_automatic_partition && !_has_automatic_partition) {
                _partition_not_exist_row_values.clear();

                RETURN_IF_ERROR(_vectorized_partition->find_tablets(chunk, &_partitions, &_record_hashes,
                                                                    &_validate_selection, &invalid_row_indexs, _txn_id,
                                                                    &_partition_not_exist_row_values));

                if (_partition_not_exist_row_values.size() > 0 && !_partition_not_exist_row_values[0].empty()) {
                    _is_automatic_partition_running.store(true, std::memory_order_release);
                    RETURN_IF_ERROR(_automatic_partition_token->submit_func([this] {
                        this->_automatic_partition_status = this->_automatic_create_partition();
                        if (!this->_automatic_partition_status.ok()) {
                            LOG(WARNING) << "Failed to automatic create partition, err="
                                         << this->_automatic_partition_status;
                        }
                        _is_automatic_partition_running.store(false, std::memory_order_release);
                    }));

                    if (nonblocking) {
                        _has_automatic_partition = true;
                        return Status::EAgain("");
                    } else {
                        // A shutdown that dropped the task leaves _automatic_partition_status untouched.
                        RETURN_IF_ERROR(_automatic_partition_token->wait());
                        RETURN_IF_ERROR(this->_automatic_partition_status);
                        // after the partition is created, go through the data again
                        RETURN_IF_ERROR(_vectorized_partition->find_tablets(chunk, &_partitions, &_record_hashes,
                                                                            &_validate_selection, &invalid_row_indexs,
                                                                            _txn_id, nullptr));
                    }
                }
            } else {
                RETURN_IF_ERROR(this->_automatic_partition_status);
                RETURN_IF_ERROR(_vectorized_partition->find_tablets(chunk, &_partitions, &_record_hashes,
                                                                    &_validate_selection, &invalid_row_indexs, _txn_id,
                                                                    nullptr));
                _has_automatic_partition = false;
            }
            // Note: must padding char column after find_tablets.
            _padding_char_column(chunk);
            if (_first_sink != nullptr) {
                // Bucket the rows by the stored values (see the declaration).
                _hash_stored_char_values(chunk);
            }

            // Arrange selection_idx by merging _validate_selection
            // If chunk num_rows is 6
            // _validate_selection is [1, 0, 0, 0, 1, 1]
            // selection_idx after arrange will be : [0, 4, 5]
            _validate_select_idx.resize(num_rows);
            size_t selected_size = 0;
            for (uint16_t i = 0; i < num_rows; ++i) {
                _validate_select_idx[selected_size] = i;
                selected_size += (_validate_selection[i] & 0x1);
            }
            _validate_select_idx.resize(selected_size);

            if (!_ignore_out_of_partition) {
                if (num_rows_after_validate - _validate_select_idx.size() > 0) {
                    std::stringstream ss;
                    ss << "The row is out of partition ranges. Please add a new partition.";
                    if (!state->has_reached_max_error_msg_num() && invalid_row_indexs.size() > 0) {
                        std::string debug_row = chunk->debug_row(invalid_row_indexs.back());
                        state->append_error_msg_to_file(debug_row, ss.str());
                    }
                    for (auto i : invalid_row_indexs) {
                        if (state->enable_log_rejected_record()) {
                            state->append_rejected_record_to_file(chunk->rebuild_csv_row(i, ","), ss.str(), "");
                        } else {
                            break;
                        }
                    }
                }

                int64_t num_rows_load_filtered = num_rows - _validate_select_idx.size();
                if (num_rows_load_filtered > 0) {
                    _number_filtered_rows += num_rows_load_filtered;
                    state->update_num_rows_load_filtered(num_rows_load_filtered);
                }
            }
            _number_output_rows += _validate_select_idx.size();
            // The later sinks of a double write load the rows of the first again: only the first counts them.
            if (_first_sink == nullptr) {
                state->update_num_rows_load_sink(_validate_select_idx.size());
            }
        }
    }
    // update incrementally so that FE can get the progress.
    // the real 'num_rows_load_total' will be set when sink being closed.
    _number_input_rows += num_rows;
<<<<<<< HEAD:be/src/exec/tablet_sink.cpp
    state->update_num_bytes_load_sink(serialize_size);
    StarRocksMetrics::instance()->load_rows_total.increment(num_rows);
    StarRocksMetrics::instance()->load_bytes_total.increment(serialize_size);
=======
    if (_first_sink == nullptr) {
        state->update_num_bytes_load_sink(serialize_size);
        auto* metrics = StreamLoadMetrics::instance();
        metrics->load_rows_total.increment(num_rows);
        metrics->load_bytes_total.increment(serialize_size);
    }
>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999)):be/src/data_sink/tablet/olap_table_sink.cpp

    SCOPED_TIMER(_ts_profile->send_data_timer);
    return _tablet_sink_sender->send_chunk(_schema.get(), _partitions, _record_hashes, _validate_select_idx,
                                           _index_id_partition_ids, chunk);
}

Status OlapTableSink::_fill_auto_increment_id(Chunk* chunk) {
    if (_auto_increment_slot_id == -1) {
        return Status::OK();
    }
    _has_auto_increment = true;

    SlotDescriptor* slot = _output_tuple_desc->get_slot_by_id(_auto_increment_slot_id);
    RETURN_IF_ERROR(_fill_auto_increment_id_internal(chunk, slot, _schema->table_id()));

    return Status::OK();
}

Status OlapTableSink::_fill_auto_increment_id_internal(Chunk* chunk, SlotDescriptor* slot, int64_t table_id) {
    ColumnPtr& col = chunk->get_column_by_slot_id(slot->id());
    Status st;

    // For simplicity, we set NULL Literal in auto increment column when planning if the user does not specify a value.
    // We reuse NullableColumn to represent the auto-increment column because NullableColumn
    // has null_column_data to indicate the which row has the null value. It means that we should replace the auto increment
    // column value of this row with a system-generated value.
    if (!col->is_nullable()) {
        return Status::OK();
    }

    auto nullable_col_mut = down_cast<NullableColumn*>(col->as_mutable_raw_ptr());
    auto* data_col_mut = nullable_col_mut->data_column_raw_ptr();
    const auto null_datas = nullable_col_mut->immutable_null_column_data();
    Filter filter(null_datas.begin(), null_datas.end());

    Filter init_filter(chunk->num_rows(), 0);

    if (_keys_type == TKeysType::PRIMARY_KEYS && _output_tuple_desc->slots().back()->col_name() == "__op") {
        size_t op_column_id = chunk->num_columns() - 1;
        const auto& op_col = chunk->get_column_by_index(op_column_id);
        auto* ops = reinterpret_cast<const uint8_t*>(op_col->raw_data());
        size_t row = chunk->num_rows();

        for (size_t i = 0; i < row; ++i) {
            if (ops[i] == TOpType::DELETE) {
                // Just init when user do not specify the column value
                if (filter[i] != 0) {
                    init_filter[i] = 1;
                    filter[i] = 0;
                }
            }
        }
    }

    // In many cases, it is safe if the auto increment column value is un-inited for the deleted row
    // Because, this row will be deleteed any way. We don't care about the value any more.
    // But if auto increment column is the key, the value of increment column will decide which row
    // will be deleteed and it is matter in this case.
    // Here we just set 0 value in this case.
    uint32 del_rows = SIMD::count_nonzero(init_filter);
    auto* int64_col = down_cast<Int64Column*>(data_col_mut);
    if (del_rows != 0) {
        RETURN_IF_ERROR(int64_col->fill_range(std::vector<int64_t>(del_rows, 0), init_filter));
    }

    uint32_t null_rows = SIMD::count_nonzero(filter);

    if (null_rows == 0) {
        return Status::OK();
    }

    switch (slot->type().type) {
    case TYPE_BIGINT: {
        std::vector<int64_t> ids(null_rows);
        if (!_miss_auto_increment_column) {
            RETURN_IF_ERROR(StorageEngine::instance()->get_next_increment_id_interval(table_id, null_rows, ids));
        } else {
            // partial update does not specify an auto-increment column,
            // it will be allocate in DeltaWriter.
            ids.assign(null_rows, 0);
        }
        RETURN_IF_ERROR(int64_col->fill_range(ids, filter));
        break;
    }
    default:
        auto msg = fmt::format("illegal type size for auto-increment column");
        LOG(ERROR) << msg;
        return Status::InternalError(msg);
    }

    return Status::OK();
}

bool OlapTableSink::is_close_done() {
    if (!_is_initialized || _tablet_sink_sender == nullptr) {
        return true;
    }
    return _tablet_sink_sender->is_close_done();
}

Status OlapTableSink::close(RuntimeState* state, Status close_status) {
    if (!_is_initialized) {
        return close_wait(state, close_status);
    }

    if (close_status.ok() && _profile != nullptr && _ts_profile != nullptr && _tablet_sink_sender != nullptr) {
        SCOPED_TIMER(_profile->total_time_counter());
        SCOPED_TIMER(_ts_profile->close_timer);
        do {
            close_status = try_close(state);
            if (!close_status.ok()) break;
            SleepFor(MonoDelta::FromMilliseconds(5));
        } while (!is_close_done());
    }
    return close_wait(state, close_status);
}

Status OlapTableSink::close_wait(RuntimeState* state, Status close_status) {
    // close_wait() may be entered again after cancellation; _span must not be touched after End()
    if (_close_wait_done) {
        return close_status.ok() ? _close_wait_status : close_status;
    }
    _close_wait_done = true;

    if (!_is_initialized) {
        _close_wait_status = close_status;
        return close_status;
    }

    DeferOp end_span([&] { _span->End(); });
    _span->AddEvent("close");
    _span->SetAttribute("input_rows", _number_input_rows);
    _span->SetAttribute("output_rows", _number_output_rows);

    // The sinks of a double write share a profile. Keep the row counts and times of the first: the later ones neither
    // convert nor validate a chunk, and count no filtered row.
    if (_ts_profile != nullptr && _first_sink == nullptr) {
        COUNTER_SET(_ts_profile->input_rows_counter, _number_input_rows);
        COUNTER_SET(_ts_profile->output_rows_counter, _number_output_rows);
        COUNTER_SET(_ts_profile->filtered_rows_counter, _number_filtered_rows);
        COUNTER_SET(_ts_profile->convert_chunk_timer, _convert_batch_ns);
        COUNTER_SET(_ts_profile->validate_data_timer, _validate_data_ns);
    }

    if (_tablet_sink_sender == nullptr || _ts_profile == nullptr) {
        if (!close_status.ok()) {
            _span->SetStatus(trace::StatusCode::kError, std::string(close_status.message()));
        }
        _close_wait_status = close_status;
        return close_status;
    }
    Status status = _tablet_sink_sender->close_wait(state, close_status, _ts_profile, _write_txn_log);
    if (!status.ok()) {
        _span->SetStatus(trace::StatusCode::kError, std::string(status.message()));
    }
    _close_wait_status = status;
    return status;
}

void OlapTableSink::_print_varchar_error_msg(RuntimeState* state, const Slice& str, SlotDescriptor* desc, Chunk* chunk,
                                             int32_t row_index) {
    if (state->has_reached_max_error_msg_num()) {
        return;
    }
    std::string error_str;
    if (str.get_size() > 100) {
        error_str.assign(str.get_data(), 100);
        error_str.append("...");
    } else {
        error_str = str.to_string();
    }
    std::string error_msg = strings::Substitute("String '$0'(length=$1) is too long. The max length of '$2' is $3",
                                                error_str, str.get_size(), desc->col_name(), desc->type().len);
    state->append_error_msg_to_file(chunk->debug_row(row_index), error_msg);
}

void OlapTableSink::_print_decimal_error_msg(RuntimeState* state, const DecimalV2Value& decimal, SlotDescriptor* desc,
                                             Chunk* chunk, int32_t row_index) {
    if (state->has_reached_max_error_msg_num()) {
        return;
    }
    std::string error_msg = strings::Substitute("Decimal '$0' is out of range. The type of '$1' is $2'",
                                                decimal.to_string(), desc->col_name(), desc->type().debug_string());
    state->append_error_msg_to_file(chunk->debug_row(row_index), error_msg);
}

template <LogicalType LT, typename CppType = RunTimeCppType<LT>>
void _print_decimalv3_error_msg(RuntimeState* state, const CppType& decimal, const SlotDescriptor* desc, Chunk* chunk,
                                int32_t row_index) {
    if (state->has_reached_max_error_msg_num()) {
        return;
    }
    auto decimal_str = DecimalV3Cast::to_string<CppType>(decimal, desc->type().precision, desc->type().scale);
    std::string error_msg = strings::Substitute("Decimal '$0' is out of range. The type of '$1' is $2'", decimal_str,
                                                desc->col_name(), desc->type().debug_string());
    state->append_error_msg_to_file(chunk->debug_row(row_index), error_msg);
}

template <LogicalType LT>
void OlapTableSink::_validate_decimal(RuntimeState* state, Chunk* chunk, Column* column, const SlotDescriptor* desc,
                                      std::vector<uint8_t>* validate_selection) {
    using CppType = RunTimeCppType<LT>;
    using ColumnType = RunTimeColumnType<LT>;
    auto* data_column = down_cast<ColumnType*>(ColumnHelper::get_data_column(column));
    const auto num_rows = data_column->get_data().size();
    auto* data = &data_column->get_data().front();

    int precision = desc->type().precision;
    const auto max_decimal = get_max_decimal<CppType>(precision);
    const auto min_decimal = get_min_decimal<CppType>(precision);

    for (auto i = 0; i < num_rows; ++i) {
        if ((*validate_selection)[i] == VALID_SEL_OK) {
            const auto& datum = data[i];
            if (datum > max_decimal || datum < min_decimal) {
                (*validate_selection)[i] = VALID_SEL_FAILED;
                _print_decimalv3_error_msg<LT>(state, datum, desc, chunk, i);
                if (state->enable_log_rejected_record()) {
                    auto decimal_str =
                            DecimalV3Cast::to_string<CppType>(datum, desc->type().precision, desc->type().scale);
                    std::string error_msg =
                            strings::Substitute("Decimal '$0' is out of range. The type of '$1' is $2'", decimal_str,
                                                desc->col_name(), desc->type().debug_string());
                    state->append_rejected_record_to_file(chunk->rebuild_csv_row(i, ","), error_msg, "");
                }
            }
        }
    }
}

/// TODO: recursively validate columns for nested columns, including array, map, struct
void OlapTableSink::_validate_data(RuntimeState* state, Chunk* chunk, bool check_char_bytes_after_nul) {
    size_t num_rows = chunk->num_rows();
    for (int i = 0; i < _output_tuple_desc->slots().size(); ++i) {
        SlotDescriptor* desc = _output_tuple_desc->slots()[i];
        auto& column_ptr = chunk->get_column_by_slot_id(desc->id());

        // change validation selection value back to OK/FAILED
        // because in previous run, some validation selection value could
        // already be changed to VALID_SEL_OK_AND_NULL, and if we don't change back
        // to OK/FAILED, some rows can not be discarded any more.
        for (size_t j = 0; j < num_rows; j++) {
            _validate_selection[j] &= 0x1;
        }

        // update_column for auto increment column.
        if (_has_auto_increment && _auto_increment_slot_id == desc->id() && column_ptr->is_nullable()) {
            auto* nullable = down_cast<NullableColumn*>(column_ptr->as_mutable_raw_ptr());
            // If nullable->has_null() && _null_expr_in_auto_increment == true, it means that user specify a
            // null value in auto increment column, we abort the all rows with null.
            // Because be know nothing about whether this row is specified by the user as null or setted during planning.
            if (nullable->has_null() && _null_expr_in_auto_increment) {
                std::stringstream ss;
                ss << "NULL value in auto increment column '" << desc->col_name() << "'";
                NullData& nulls = nullable->null_column_data();
                for (size_t j = 0; j < num_rows; ++j) {
                    if (nulls[j] && _validate_selection[j] != VALID_SEL_FAILED) {
                        _validate_selection[j] = VALID_SEL_FAILED;
#if BE_TEST
                        LOG(INFO) << ss.str();
#else
                        if (!state->has_reached_max_error_msg_num()) {
                            state->append_error_msg_to_file(chunk->debug_row(j), ss.str());
                        }
#endif
                        // If enable_log_rejected_record is true, we need to log the rejected record.
                        if (state->enable_log_rejected_record()) {
                            state->append_rejected_record_to_file(chunk->rebuild_csv_row(j, ","), ss.str(), "");
                        }
                    }
                }
            }
            chunk->update_column(std::move(nullable->data_column()), desc->id());
        }
        column_ptr = chunk->get_column_by_slot_id(desc->id());

        // Validate column nullable info
        // Column nullable info need to respect slot nullable info
        if (desc->is_nullable() && !column_ptr->is_nullable()) {
            MutableColumnPtr new_column =
                    NullableColumn::create(std::move(column_ptr)->as_mutable_ptr(), NullColumn::create(num_rows, 0));
            chunk->update_column(std::move(new_column), desc->id());
            // Auto increment column is not nullable but use NullableColumn to implement. We should skip the check for it.
        } else if (!desc->is_nullable() && column_ptr->is_nullable() &&
                   (!_has_auto_increment || _auto_increment_slot_id != desc->id())) {
            auto* nullable = down_cast<NullableColumn*>(column_ptr->as_mutable_raw_ptr());
            // Non-nullable column shouldn't have null value,
            // If there is null value, which means expr compute has a error.
            if (nullable->has_null()) {
                NullData& nulls = nullable->null_column_data();
                for (size_t j = 0; j < num_rows; ++j) {
                    if (nulls[j] && _validate_selection[j] != VALID_SEL_FAILED) {
                        _validate_selection[j] = VALID_SEL_FAILED;
                        std::stringstream ss;
                        ss << "NULL value in non-nullable column '" << desc->col_name() << "'";
#if BE_TEST
                        LOG(INFO) << ss.str();
#else
                        if (!state->has_reached_max_error_msg_num()) {
                            state->append_error_msg_to_file(chunk->debug_row(j), ss.str());
                        }
#endif
                        if (state->enable_log_rejected_record()) {
                            state->append_rejected_record_to_file(chunk->rebuild_csv_row(j, ","), ss.str(), "");
                        }
                    }
                }
            }
            chunk->update_column(std::move(nullable->data_column()), desc->id());
        } else if (column_ptr->has_null()) {
            auto* nullable = down_cast<NullableColumn*>(column_ptr->as_mutable_raw_ptr());
            NullData& nulls = nullable->null_column_data();
            for (size_t j = 0; j < num_rows; ++j) {
                if (nulls[j] && _validate_selection[j] != VALID_SEL_FAILED) {
                    // for this column, there are some null values in the row
                    // and we should skip checking of those null values.
                    _validate_selection[j] = VALID_SEL_OK_AND_NULL;
                }
            }
        }

        Column* column = chunk->get_column_raw_ptr_by_slot_id(desc->id());
        switch (desc->type().type) {
        case TYPE_CHAR:
        case TYPE_VARCHAR:
        case TYPE_VARBINARY: {
            if (config::enable_check_string_lengths) {
                uint32_t len = desc->type().len;
                Column* data_column = ColumnHelper::get_data_column(column);
                auto* binary = down_cast<BinaryColumn*>(data_column);
                Offsets& offset = binary->get_offset();
                for (size_t j = 0; j < num_rows; ++j) {
                    if (_validate_selection[j] == VALID_SEL_OK) {
                        if (offset[j + 1] - offset[j] > len) {
                            _validate_selection[j] = VALID_SEL_FAILED;
                            _print_varchar_error_msg(state, binary->get_slice(j), desc, chunk, j);
                            if (state->enable_log_rejected_record()) {
                                std::string error_msg = strings::Substitute(
                                        "String (length=$0) is too long. The max length of '$1' is $2",
                                        binary->get_slice(j).size, desc->col_name(), desc->type().len);
                                state->append_rejected_record_to_file(chunk->rebuild_csv_row(j, ","), error_msg, "");
                            }
                        }
                    }
                }
            }
            // Every reader of a CHAR column returns its value cut at the first NUL. A value with other bytes after
            // that NUL would lose them, so the row fails instead. Runs after the length check, which keeps its
            // message for a value that fails both, and checks only rows still OK: never a NULL cell.
            if (check_char_bytes_after_nul && desc->type().type == TYPE_CHAR) {
                const auto* binary = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(column));
                for (size_t j = 0; j < num_rows; ++j) {
                    if (_validate_selection[j] == VALID_SEL_OK && has_bytes_after_nul(binary->get_slice(j))) {
                        _validate_selection[j] = VALID_SEL_FAILED;
                        std::string error_msg = strings::Substitute(
                                "CHAR value has non-NUL bytes after a NUL byte. Column: '$0'. Set BE config "
                                "enable_check_char_bytes_after_nul to false to keep the bytes before the first NUL "
                                "instead.",
                                desc->col_name());
#if BE_TEST
                        LOG(INFO) << error_msg;
#else
                        if (!state->has_reached_max_error_msg_num()) {
                            state->append_error_msg_to_file(chunk->debug_row(j), error_msg);
                        }
#endif
                        if (state->enable_log_rejected_record()) {
                            state->append_rejected_record_to_file(chunk->rebuild_csv_row(j, ","), error_msg, "");
                        }
                    }
                }
            }
            break;
        }
        case TYPE_DECIMALV2: {
            column = ColumnHelper::get_data_column(column);
            auto* decimal = down_cast<DecimalColumn*>(column);
            Buffer<DecimalV2Value>& datas = decimal->get_data();
            int scale = desc->type().scale;
            for (size_t j = 0; j < num_rows; ++j) {
                if (_validate_selection[j] == VALID_SEL_OK) {
                    if (datas[j].greater_than_scale(scale)) {
                        datas[j].round(&datas[j], scale, HALF_UP);
                    }

                    if (datas[j] > _max_decimalv2_val[i] || datas[j] < _min_decimalv2_val[i]) {
                        _validate_selection[j] = VALID_SEL_FAILED;
                        _print_decimal_error_msg(state, datas[j], desc, chunk, j);
                        if (state->enable_log_rejected_record()) {
                            std::string error_msg = strings::Substitute(
                                    "Decimal '$0' is out of range. The type of '$1' is $2'", datas[j].to_string(),
                                    desc->col_name(), desc->type().debug_string());
                            state->append_rejected_record_to_file(chunk->rebuild_csv_row(j, ","), error_msg, "");
                        }
                    }
                }
            }
            break;
        }
        case TYPE_DECIMAL32:
            _validate_decimal<TYPE_DECIMAL32>(state, chunk, column, desc, &_validate_selection);
            break;
        case TYPE_DECIMAL64:
            _validate_decimal<TYPE_DECIMAL64>(state, chunk, column, desc, &_validate_selection);
            break;
        case TYPE_DECIMAL128:
            _validate_decimal<TYPE_DECIMAL128>(state, chunk, column, desc, &_validate_selection);
            break;
        case TYPE_DECIMAL256:
            _validate_decimal<TYPE_DECIMAL256>(state, chunk, column, desc, &_validate_selection);
            break;
        case TYPE_MAP: {
            column = ColumnHelper::get_data_column(column);
            auto* map = down_cast<MapColumn*>(column);
            map->remove_duplicated_keys(true);
            break;
        }
        default:
            break;
        }
    }
}

size_t first_nul_offset(const Slice& value) {
    // The data pointer of an empty slice may be null.
    if (value.size == 0) {
        return 0;
    }
    const void* nul = memchr(value.data, '\0', value.size);
    return nul == nullptr ? value.size : static_cast<const char*>(nul) - value.data;
}

bool has_bytes_after_nul(const Slice& value) {
    const size_t nul = first_nul_offset(value);
    return nul + 1 < value.size &&
           SIMD::contains_nonzero_bit(reinterpret_cast<const uint8_t*>(value.data) + nul + 1, value.size - nul - 1);
}

ColumnPtr cut_char_values_at_nul(const ColumnPtr& column) {
    DCHECK(!column->is_constant());
    const BinaryColumn* binary = ColumnHelper::get_binary_column(column.get());
    const size_t num_rows = binary->size();
    // The values sit back to back in [offsets[0], offsets[num_rows]), so one scan covers all of them.
    const auto& offsets = binary->get_offset();
    const size_t num_bytes = offsets[num_rows] - offsets[0];
    if (num_bytes == 0 || memchr(binary->get_string_begin() + offsets[0], '\0', num_bytes) == nullptr) {
        return column;
    }

    // Reserve the offsets only: the raw bytes can be far more than the cut ones, and include rejected rows.
    auto cut = BinaryColumn::create();
    cut->reserve(num_rows);
    for (size_t row = 0; row < num_rows; ++row) {
        Slice value = binary->get_slice(row);
        value.size = first_nul_offset(value);
        cut->append(value);
    }
    if (column->is_nullable()) {
        return NullableColumn::create(std::move(cut), down_cast<const NullableColumn*>(column.get())->null_column());
    }
    return cut;
}

<<<<<<< HEAD:be/src/exec/tablet_sink.cpp
void OlapTableSink::_cut_char_values_at_nul(Chunk* chunk, bool check_char_bytes_after_nul) {
    for (SlotDescriptor* desc : _output_tuple_desc->slots()) {
        if (desc->type().type == TYPE_CHAR) {
=======
void OlapTableSink::_cut_char_values_at_nul(Chunk* chunk) {
    const bool all_slots = !_flexible_partial_update || _flexible_chunk_slots.empty();
    const auto& slots = _output_tuple_desc->slots();
    for (size_t slot_index = 0; slot_index < slots.size(); ++slot_index) {
        SlotDescriptor* desc = slots[slot_index];
        if (desc->type().type == TYPE_CHAR && (all_slots || _flexible_chunk_slots[slot_index])) {
>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999)):be/src/data_sink/tablet/olap_table_sink.cpp
            const ColumnPtr& column = chunk->get_column_by_slot_id(desc->id());
            ColumnPtr cut = cut_char_values_at_nul(column);
            if (cut.get() != column.get()) {
                chunk->update_column(std::move(cut), desc->id());
            }
        }
    }
}

void OlapTableSink::_hash_stored_char_values(const Chunk* chunk) {
    // With the length check (fixed at startup), each accepted value fits, so the rows hash as they were routed.
    if (config::enable_check_string_lengths) {
        return;
    }
    if (!_vectorized_partition->is_hash_distribution()) {
        return;
    }
    const auto& slots = _vectorized_partition->distribution_slot_descs();
    if (std::none_of(slots.begin(), slots.end(),
                     [](const SlotDescriptor* slot) { return slot->type().type == TYPE_CHAR; })) {
        return;
    }
    const size_t num_rows = chunk->num_rows();
    _record_hashes.assign(num_rows, 0);
    // In the order of the distribution columns, as OlapTablePartitionParam::_compute_hashes chains them.
    for (const SlotDescriptor* slot : slots) {
        ColumnPtr column = chunk->get_column_by_slot_id(slot->id());
        if (slot->type().type == TYPE_CHAR) {
            column = cut_char_values_at_nul(column);
        }
        column->crc32_hash(_record_hashes.data(), 0, num_rows);
    }
}

void OlapTableSink::_padding_char_column(Chunk* chunk) {
    size_t num_rows = chunk->num_rows();
<<<<<<< HEAD:be/src/exec/tablet_sink.cpp
    for (auto desc : _output_tuple_desc->slots()) {
        if (desc->type().type == TYPE_CHAR) {
=======
    // Flexible partial update: a CHAR column that no row of the chunk declares holds only the placeholders of
    // the rows that omit it, which no node channel sends (see _flexible_chunk_slots), so it needs no padding.
    // Padding allocates num_rows * len bytes for every such column of a wide table.
    const bool all_slots = !_flexible_partial_update || _flexible_chunk_slots.empty();
    if (_keeps_routed_char_columns) {
        _routed_char_columns.clear();
    }
    const auto& slots = _output_tuple_desc->slots();
    for (size_t slot_index = 0; slot_index < slots.size(); ++slot_index) {
        SlotDescriptor* desc = slots[slot_index];
        if (desc->type().type == TYPE_CHAR && (all_slots || _flexible_chunk_slots[slot_index])) {
>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999)):be/src/data_sink/tablet/olap_table_sink.cpp
            Column* column = chunk->get_column_raw_ptr_by_slot_id(desc->id());
            Column* data_column = ColumnHelper::get_data_column(column);
            auto* binary = down_cast<BinaryColumn*>(data_column);
            Offsets& offset = binary->get_offset();
            uint32_t len = desc->type().len;

            Bytes& bytes = binary->get_bytes();

            // Padding 0 to CHAR field, the storage bitmap index and zone map need it.
            // TODO(kks): we could improve this if there are many null values
            auto new_binary = BinaryColumn::create();
            Offsets& new_offset = new_binary->get_offset();
            Bytes& new_bytes = new_binary->get_bytes();
            new_offset.resize(num_rows + 1);
            new_bytes.assign(num_rows * len, 0); // padding 0

            uint32_t from = 0;
            for (size_t j = 0; j < num_rows; ++j) {
                uint32_t copy_data_len = std::min(len, offset[j + 1] - offset[j]);
                strings::memcpy_inlined(new_bytes.data() + from, bytes.data() + offset[j], copy_data_len);
                from += len; // no copy data will be 0
            }

            for (size_t j = 1; j <= num_rows; ++j) {
                new_offset[j] = len * j;
            }

            if (_keeps_routed_char_columns) {
                _routed_char_columns.emplace_back(desc->id(), chunk->get_column_by_slot_id(desc->id()));
            }
            if (desc->is_nullable()) {
                auto* nullable_column = down_cast<NullableColumn*>(column);
                auto new_column = NullableColumn::create(std::move(new_binary), nullable_column->null_column());
                chunk->update_column(std::move(new_column), desc->id());
            } else {
                chunk->update_column(std::move(new_binary), desc->id());
            }
        }
    }
}

Status OlapTableSink::reset_epoch(RuntimeState* state) {
    pipeline::StreamEpochManager* stream_epoch_manager = state->query_ctx()->stream_epoch_manager();
    DCHECK(stream_epoch_manager);
    _txn_id = stream_epoch_manager->epoch_info().txn_id;
    _channels.clear();
    _node_channels.clear();
    _failed_channels.clear();
    return Status::OK();
}

} // namespace starrocks
