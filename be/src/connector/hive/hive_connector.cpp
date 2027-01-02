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

#include "connector/hive/hive_connector.h"

#include <filesystem>

#include "base/failpoint/fail_point.h"
#include "base/time/time.h"
#include "cache/disk_cache/block_cache.h"
#ifdef WITH_STARCACHE
#include "cache/datacache.h"
#endif
#include "common/config_scan_io_fwd.h"
#include "common/util/thrift_client_cache.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "compute_env/query/query_runtime_state.h"
#include "connector/hive/hive_chunk_sink.h"
#include "connector/hive/iceberg_global_late_materialization_context.h"
#include "connector/hive/paimon/paimon_cpp_loader.h"
#include "connector/hive/scanner/cache_select_scanner.h"
#include "connector/hive/scanner/hdfs_scanner_avro.h"
#include "connector/hive/scanner/hdfs_scanner_json.h"
#include "connector/hive/scanner/hdfs_scanner_orc.h"
#include "connector/hive/scanner/hdfs_scanner_parquet.h"
#include "connector/hive/scanner/hdfs_scanner_partition.h"
#include "connector/hive/scanner/hdfs_scanner_text.h"
#include "connector/hive/scanner/jni_scanner.h"
#include "exprs/chunk_predicate_evaluator.h"
#include "exprs/column_access_path_resolver.h"
#include "exprs/expr.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "fs/fs_factory.h"
#include "gen_cpp/FrontendService.h"
#include "platform/thrift_rpc_helper.h"
#include "runtime/chunk_helper.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

static const std::string OPENXJSON_SERDE_LIB = "org.openx.data.jsonserde.JsonSerDe";

// ================================

DataSourceProviderPtr HiveConnector::create_data_source_provider(ConnectorScanNode* /*scan_node*/,
                                                                 const TPlanNode& plan_node) const {
    return std::make_unique<HiveDataSourceProvider>(plan_node);
}

StatusOr<std::unique_ptr<ConnectorSinkProvider>> HiveConnector::create_sink_provider(
        ConnectorSinkProviderType type, std::shared_ptr<ConnectorSinkContext> context) const {
    if (type != ConnectorSinkProviderType::DATA) {
        return Status::NotSupported("Hive connector only supports data sink provider");
    }
    auto ctx = std::dynamic_pointer_cast<HiveChunkSinkContext>(context);
    if (ctx == nullptr) {
        return Status::InternalError("Hive connector requires HiveChunkSinkContext");
    }
    std::unique_ptr<ConnectorSinkProvider> provider = std::make_unique<HiveChunkSinkProvider>(std::move(ctx));
    return provider;
}

// ================================

namespace {
const TCloudConfiguration* cloud_configuration_of(const THdfsScanNode& hdfs_scan_node) {
    return hdfs_scan_node.__isset.cloud_configuration ? &hdfs_scan_node.cloud_configuration : nullptr;
}

// Asks the coordinator for the current configuration of this scan node's vended credentials.
StatusOr<TCloudConfiguration> fetch_scan_credentials(RuntimeState* state, int32_t plan_node_id,
                                                     const TCloudConfiguration& current) {
    auto* fragment_state = state->fragment_runtime_state();
    if (fragment_state == nullptr) {
        return Status::NotSupported("no coordinator address to refresh scan credentials from");
    }
    const int timeout_ms = config::scan_credential_refresh_rpc_timeout_ms;
    if (timeout_ms <= 0) {
        return Status::NotSupported("scan credential refresh is turned off");
    }
    TRefreshScanCredentialsRequest request;
    request.__set_query_id(state->query_id());
    request.__set_plan_node_id(plan_node_id);
    request.__set_refresh_token(current.refresh_token);
    TRefreshScanCredentialsResponse response;
    // The coordinator may have to call the catalog. File opens of this scan node wait meanwhile; reads of files
    // already open do not. Not retried: the current credentials are kept and asked about again later.
    RETURN_IF_ERROR(ThriftRpcHelper::rpc<FrontendServiceClient>(
            fragment_state->fe_addr(),
            [&request, &response](FrontendServiceConnection& client) {
                client->refreshScanCredentials(response, request);
            },
            timeout_ms, 0));
    RETURN_IF_ERROR(Status(response.status));
    if (!response.__isset.cloud_configuration) {
        return Status::InternalError("coordinator returned no cloud configuration");
    }
    return std::move(response.cloud_configuration);
}
} // namespace

HiveDataSourceProvider::HiveDataSourceProvider(const TPlanNode& plan_node)
        : _plan_node_id(plan_node.node_id),
          _hdfs_scan_node(plan_node.hdfs_scan_node),
          _cloud_configuration(cloud_configuration_of(_hdfs_scan_node),
                               config::scan_credential_refresh_rpc_timeout_ms > 0) {
    if (_hdfs_scan_node.__isset.bucket_properties) {
        _bucket_properties = _hdfs_scan_node.bucket_properties;
    }
}

// A short-lived provider per lookup (Iceberg global late materialization): it would lose a renewal and its retry
// backoff with every lookup and ask the coordinator each time, so it keeps the deployed credentials.
HiveDataSourceProvider::HiveDataSourceProvider(int32_t plan_node_id, const THdfsScanNode& hdfs_scan_node)
        : _plan_node_id(plan_node_id),
          _hdfs_scan_node(hdfs_scan_node),
          _cloud_configuration(cloud_configuration_of(_hdfs_scan_node), false) {
    if (_hdfs_scan_node.__isset.bucket_properties) {
        _bucket_properties = _hdfs_scan_node.bucket_properties;
    }
}

DataSourcePtr HiveDataSourceProvider::create_data_source(const TScanRange& scan_range) {
    return std::make_unique<HiveDataSource>(this, scan_range);
}

const TupleDescriptor* HiveDataSourceProvider::tuple_descriptor(RuntimeState* state) const {
    return state->desc_tbl().get_tuple_descriptor(_hdfs_scan_node.tuple_id);
}

// ================================

HiveDataSource::HiveDataSource(const HiveDataSourceProvider* provider, const TScanRange& scan_range)
        : _provider(provider), _scan_range(scan_range.hdfs_scan_range) {}

HiveDataSource::HiveDataSource(const HiveDataSourceProvider* provider, const THdfsScanRange& hdfs_scan_range)
        : _provider(provider), _scan_range(hdfs_scan_range) {}

Status HiveDataSource::_check_all_slots_nullable() {
    for (const auto* slot : _tuple_desc->slots()) {
        if (!slot->is_nullable()) {
            // Check if the non-nullable column has a default value
            // If it has a default value, allow scanning as old data files can be filled with the default
            if (_scanner_ctx.format_scan_context.materialize_slot_default_values.find(slot->id()) ==
                _scanner_ctx.format_scan_context.materialize_slot_default_values.end()) {
                return Status::RuntimeError(fmt::format(
                        "All columns must be nullable for external table. Column '{}' is not nullable, You can rebuild "
                        "the"
                        "external table and We strongly recommend that you use catalog to access external data.",
                        slot->col_name()));
            }
        }
    }
    return Status::OK();
}

std::string HiveDataSource::name() const {
    return "HiveDataSource";
}

Status HiveDataSource::open(RuntimeState* state) {
#if !WITH_CONNECTOR_KUDU
    if (_scan_range.__isset.use_kudu_jni_reader && _scan_range.use_kudu_jni_reader) {
        return Status::NotSupported("Kudu is not included in this build; rebuild with --with-connector-kudu");
    }
#endif
    const auto& hdfs_scan_node = _provider->_hdfs_scan_node;
    if (_split_context != nullptr) {
        auto split_context = down_cast<FileScanSplitContext*>(_split_context);
        _scan_range.offset = split_context->start_offset;
        _scan_range.length = split_context->end_offset - split_context->start_offset;
    }

    if (_scan_range.file_length == 0) {
        _no_more_chunks = true;
        return Status::OK();
    }

    _runtime_state = state;
    _tuple_desc = state->desc_tbl().get_tuple_descriptor(hdfs_scan_node.tuple_id);
    _scanner_ctx.hive_table = dynamic_cast<const HiveTableDescriptor*>(_tuple_desc->table_desc());
    if (_scanner_ctx.hive_table == nullptr) {
        return Status::RuntimeError(
                "Invalid table type. Only hive/iceberg/hudi/delta lake/file/paimon/kudu table are supported");
    }
    RETURN_IF_ERROR(_check_all_slots_nullable());
    RETURN_IF_ERROR(reject_query_global_dicts(state->fragment_dict_state(), _tuple_desc));
    bool enable_cache_select =
            state->query_options().__isset.enable_cache_select && state->query_options().enable_cache_select;

    // Check that the system meets the requirements for enabling DataCache
    if (BlockCache::instance()->available()) {
        // setup priority & ttl seconds
        int8_t datacache_priority = 0;
        int64_t datacache_ttl_seconds = 0;
        if (state->query_options().__isset.datacache_priority) {
            datacache_priority = state->query_options().datacache_priority;
        }
        if (state->query_options().__isset.datacache_ttl_seconds) {
            datacache_ttl_seconds = state->query_options().datacache_ttl_seconds;
        }

        if (enable_cache_select) {
            // set datacache options for cache select
            _scanner_ctx.datacache_options = DataCacheOptions{.enable_datacache = true,
                                                              .enable_cache_select = true,
                                                              .enable_populate_datacache = true,
                                                              .enable_datacache_async_populate_mode = false,
                                                              .enable_datacache_io_adaptor = false,
                                                              .modification_time = _scan_range.modification_time,
                                                              .datacache_evict_probability = 100,
                                                              .datacache_priority = datacache_priority,
                                                              .datacache_ttl_seconds = datacache_ttl_seconds};
        } else if (state->query_options().__isset.enable_scan_datacache &&
                   state->query_options().enable_scan_datacache) {
            // set datacache options for normal query
            bool enable_populate_datacache = false;
            if (hdfs_scan_node.__isset.datacache_options &&
                hdfs_scan_node.datacache_options.__isset.enable_populate_datacache) {
                enable_populate_datacache = hdfs_scan_node.datacache_options.enable_populate_datacache;
            } else if (state->query_options().__isset.enable_populate_datacache) {
                // Compatible with old parameter
                enable_populate_datacache = state->query_options().enable_populate_datacache;
            }

            const bool enable_datacache_async_populate_mode =
                    state->query_options().__isset.enable_datacache_async_populate_mode &&
                    state->query_options().enable_datacache_async_populate_mode;
            const bool enable_datacache_io_adaptor = state->query_options().__isset.enable_datacache_io_adaptor &&
                                                     state->query_options().enable_datacache_io_adaptor;

            int32_t datacache_evict_probability = 100;
            if (state->query_options().__isset.datacache_evict_probability) {
                datacache_evict_probability = state->query_options().datacache_evict_probability;
            }

            _scanner_ctx.datacache_options =
                    DataCacheOptions{.enable_datacache = true,
                                     .enable_cache_select = false,
                                     .enable_populate_datacache = enable_populate_datacache,
                                     .enable_datacache_async_populate_mode = enable_datacache_async_populate_mode,
                                     .enable_datacache_io_adaptor = enable_datacache_io_adaptor,
                                     .modification_time = _scan_range.modification_time,
                                     .datacache_evict_probability = datacache_evict_probability,
                                     .datacache_priority = datacache_priority,
                                     .datacache_ttl_seconds = datacache_ttl_seconds};
        }
    } else if (enable_cache_select) {
        _no_more_chunks = true;
        return Status::OK();
    }

    // Don't use datacache when priority = -1
    // todo: should remove it later
    if (_scan_range.__isset.datacache_options && _scan_range.datacache_options.__isset.priority &&
        _scan_range.datacache_options.priority == -1) {
        _scanner_ctx.datacache_options.enable_datacache = false;
    }

    // Only support file metacache in starcache engine
#ifdef WITH_STARCACHE
    if (state->query_options().__isset.enable_file_metacache) {
        _scanner_ctx.format_scan_context.options.use_file_metacache = state->query_options().enable_file_metacache;
    }
    _scanner_ctx.format_scan_context.options.use_file_metacache &= DataCache::GetInstance()->page_cache_available();

    if (state->query_options().__isset.enable_file_pagecache) {
        _scanner_ctx.format_scan_context.options.use_file_pagecache = state->query_options().enable_file_pagecache;
    }
    _scanner_ctx.format_scan_context.options.use_file_pagecache &= DataCache::GetInstance()->page_cache_available();
#endif

    if (state->query_options().__isset.enable_dynamic_prune_scan_range) {
        _scanner_ctx.format_scan_context.options.enable_dynamic_prune_scan_range =
                state->query_options().enable_dynamic_prune_scan_range;
    }
    if (state->query_options().__isset.enable_connector_split_io_tasks) {
        _scanner_ctx.format_scan_context.options.enable_split_tasks =
                state->query_options().enable_connector_split_io_tasks;
    }

    RETURN_IF_ERROR(_init_conjunct_ctxs(state));
    _init_tuples_and_slots(state);
    _init_counter(state);
    RETURN_IF_ERROR(_init_partition_values());
    RETURN_IF_ERROR(_init_extended_values());
    if (_partition_filter.filter_by_eval) {
        COUNTER_UPDATE(_scan_ranges_pruned_by_partition_value_counter, 1);
        _no_more_chunks = true;
        return Status::OK();
    }
    // Only direct, unfiltered Hive scans receive this hint. A range has one constant ordering key.
    const auto& node = _provider->_hdfs_scan_node;
    if (node.__isset.hive_partition_topn_limit && node.hive_partition_topn_limit > 0 && _conjunct_ctxs.empty() &&
        !node.enable_global_late_materialization &&
        (_scan_range.file_format == THdfsFileFormat::PARQUET || _scan_range.file_format == THdfsFileFormat::ORC)) {
        _partition_topn.reset(node.hive_partition_topn_limit);
    }
    _init_global_late_materialization_context(state);
    RETURN_IF_ERROR(_init_scanner(state));
    return Status::OK();
}

void HiveDataSource::_init_global_late_materialization_context(RuntimeState* state) {
    const auto& hdfs_scan_node = _provider->_hdfs_scan_node;
    bool will_be_lazy_read = hdfs_scan_node.__isset.enable_global_late_materialization &&
                             hdfs_scan_node.enable_global_late_materialization;

    if (will_be_lazy_read) {
        int64_t scan_id = _provider->_plan_node_id;
        auto glm_ctx_mgr = state->query_runtime_state()->global_late_materialization_ctx_mgr();
        IcebergGlobalLateMaterilizationContext* glm_ctx =
                static_cast<IcebergGlobalLateMaterilizationContext*>(glm_ctx_mgr->get_or_create_ctx(scan_id, [&]() {
                    auto ctx = state->query_runtime_state()->object_pool()->add(
                            new IcebergGlobalLateMaterilizationContext());
                    ctx->hdfs_scan_node = hdfs_scan_node;
                    return ctx;
                }));
        _scanner_ctx.format_scan_context.scan_range_id = glm_ctx->assign_scan_range_id(_scan_range);
    }
}

void HiveDataSource::_update_has_any_predicate() {
    auto f = [&]() {
        if (_runtime_filters != nullptr && _runtime_filters->size() > 0) return true;
        return false;
    };
    _has_any_predicate = f();
}

Status HiveDataSource::_init_conjunct_ctxs(RuntimeState* state) {
    const auto& hdfs_scan_node = _provider->_hdfs_scan_node;
    if (hdfs_scan_node.__isset.min_max_conjuncts) {
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(&_pool, hdfs_scan_node.min_max_conjuncts,
                                                       &_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs,
                                                       state));
    }

    if (hdfs_scan_node.__isset.partition_conjuncts) {
        RETURN_IF_ERROR(ExprFactory::create_expr_trees(&_pool, hdfs_scan_node.partition_conjuncts,
                                                       &_partition_filter.conjunct_ctxs, state));
        _partition_filter.has_conjuncts = true;
    }

    if (hdfs_scan_node.__isset.case_sensitive) {
        _scanner_ctx.format_scan_context.options.case_sensitive = hdfs_scan_node.case_sensitive;
    }

    RETURN_IF_ERROR(ExprExecutor::prepare(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_partition_filter.conjunct_ctxs, state));
    RETURN_IF_ERROR(ExprExecutor::open(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, state));
    RETURN_IF_ERROR(ExprExecutor::open(_partition_filter.conjunct_ctxs, state));
    _update_has_any_predicate();

    RETURN_IF_ERROR(_decompose_conjunct_ctxs(state));

    // Build all_ctxs: clone of (min_max_ctxs ∪ scan conjuncts), used to build
    // ScanConjunctsManager / PredicateTree inside each scanner's context.
    std::vector<ExprContext*> cloned;
    RETURN_IF_ERROR(ExprExecutor::clone_if_not_exists(
            state, &_pool, _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, &cloned));
    for (auto* ctx : cloned) _scanner_ctx.format_scan_context.conjuncts.all_ctxs.emplace_back(ctx);
    cloned.clear();
    RETURN_IF_ERROR(ExprExecutor::clone_if_not_exists(state, &_pool, _conjunct_ctxs, &cloned));
    for (auto* ctx : cloned) _scanner_ctx.format_scan_context.conjuncts.all_ctxs.emplace_back(ctx);

    return Status::OK();
}

Status HiveDataSource::_init_partition_values() {
    if (!(_scanner_ctx.hive_table != nullptr && !_scanner_ctx.partition_slots.empty())) return Status::OK();
    auto* partition_desc = _scanner_ctx.hive_table->get_partition(_scan_range.partition_id);
    if (partition_desc == nullptr) {
        const auto& full_path = _scan_range.full_path;
        const auto& relative_path = _scan_range.relative_path;
        const auto& table_name =
                _provider->_hdfs_scan_node.__isset.table_name ? _provider->_hdfs_scan_node.table_name : "unknown";
        return Status::InternalError(
                fmt::format("Plan inconsistency. scan_range.partition_id = {} not found in partition description map. "
                            "full_path = {}, relative_path = {}, table_name = {}.",
                            _scan_range.partition_id, full_path, relative_path, table_name));
    }

    // Build partition_key ExprContexts in the fragment-local pool. ExprContext::prepare
    // captures a fragment RuntimeState in its `_runtime_state` field, so the contexts
    // must live and close within the fragment scope — they cannot be shared from the
    // (query-scoped) HdfsPartitionDescriptor.
    const auto& thrift_partition_key_exprs = partition_desc->thrift_partition_key_exprs();
    RETURN_IF_ERROR(ExprFactory::create_expr_trees(&_pool, thrift_partition_key_exprs,
                                                   &_scanner_ctx.partition_expr_ctxs, _runtime_state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_scanner_ctx.partition_expr_ctxs, _runtime_state));
    RETURN_IF_ERROR(ExprExecutor::open(_scanner_ctx.partition_expr_ctxs, _runtime_state));

    // init partition chunk
    auto partition_chunk = std::make_shared<Chunk>();
    for (int i = 0; i < _scanner_ctx.partition_slots.size(); i++) {
        SlotId slot_id = _scanner_ctx.partition_slots[i]->id();
        int partition_col_idx = _scanner_ctx._partition_index_in_hdfs_partition_columns[i];
        ASSIGN_OR_RETURN(auto partition_value_col,
                         _scanner_ctx.partition_expr_ctxs[partition_col_idx]->evaluate(nullptr));
        DCHECK(partition_value_col->is_constant());
        partition_chunk->append_column(std::move(partition_value_col), slot_id);
    }

    // Prefer per-slot conjuncts for identity partition slots materialised in this tuple
    // (equivalent to the old _has_scan_range_indicate_const_column flag).
    // If none of the identity slots appear in our tuple, ctxs stays empty and we fall
    // back to the ordinary partition conjuncts — same behaviour as the old code.
    std::vector<ExprContext*> ctxs;
    for (SlotId slotId : _scan_range.identity_partition_slot_ids) {
        auto it = _scanner_ctx.format_scan_context.conjuncts.by_slot.find(slotId);
        if (it != _scanner_ctx.format_scan_context.conjuncts.by_slot.end()) {
            ctxs.insert(ctxs.end(), it->second.begin(), it->second.end());
        }
    }
    if (!ctxs.empty()) {
        RETURN_IF_ERROR(ChunkPredicateEvaluator::eval_conjuncts(ctxs, partition_chunk.get()));
    } else if (_partition_filter.has_conjuncts) {
        RETURN_IF_ERROR(
                ChunkPredicateEvaluator::eval_conjuncts(_partition_filter.conjunct_ctxs, partition_chunk.get()));
    }

    if (!partition_chunk->has_rows()) {
        _partition_filter.filter_by_eval = true;
        return Status::OK();
    }

    if (_scanner_ctx.format_scan_context.options.enable_dynamic_prune_scan_range && _runtime_filters) {
        _init_runtime_filter_counters();
        _runtime_filters->evaluate_partial_chunk(partition_chunk.get(), runtime_membership_filter_eval_context);
        if (!partition_chunk->has_rows()) {
            _partition_filter.filter_by_eval = true;
            return Status::OK();
        }
    }

    return Status::OK();
}

Status HiveDataSource::_init_extended_values() {
    if (!(_scanner_ctx.hive_table != nullptr && !_scanner_ctx.extended_col_slots.empty())) return Status::OK();

    DCHECK(_scan_range.__isset.extended_columns);
    auto& id_to_column = _scan_range.extended_columns;
    DCHECK(!id_to_column.empty());
    std::vector<TExpr> extended_column_values;
    for (const auto& id : _provider->_hdfs_scan_node.extended_slot_ids) {
        DCHECK(id_to_column.contains(id));
        extended_column_values.emplace_back(id_to_column[id]);
    }

    RETURN_IF_ERROR(ExprFactory::create_expr_trees(&_pool, extended_column_values, &_scanner_ctx.extended_col_expr_ctxs,
                                                   _runtime_state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_scanner_ctx.extended_col_expr_ctxs, _runtime_state));
    RETURN_IF_ERROR(ExprExecutor::open(_scanner_ctx.extended_col_expr_ctxs, _runtime_state));

    // Extended columns (e.g. Iceberg `_file`, `$spec_id`) are constant per scan range and are
    // appended to the chunk after the file reader runs, so the readers never evaluate the
    // single-slot conjuncts on them. Evaluate those conjuncts here, the same way identity
    // partition conjuncts are, and skip the whole scan range when they reject the values.
    auto extended_chunk = std::make_shared<Chunk>();
    std::vector<ExprContext*> ctxs;
    const auto& by_slot = _scanner_ctx.format_scan_context.conjuncts.by_slot;
    for (size_t i = 0; i < _scanner_ctx.extended_col_slots.size(); i++) {
        SlotId slot_id = _scanner_ctx.extended_col_slots[i]->id();
        auto it = by_slot.find(slot_id);
        if (it == by_slot.end()) continue;
        int extended_col_idx = _scanner_ctx.index_in_extended_columns[i];
        ASSIGN_OR_RETURN(auto value_col, _scanner_ctx.extended_col_expr_ctxs[extended_col_idx]->evaluate(nullptr));
        DCHECK(value_col->is_constant());
        extended_chunk->append_column(std::move(value_col), slot_id);
        ctxs.insert(ctxs.end(), it->second.begin(), it->second.end());
    }
    if (!ctxs.empty()) {
        RETURN_IF_ERROR(ChunkPredicateEvaluator::eval_conjuncts(ctxs, extended_chunk.get()));
        if (!extended_chunk->has_rows()) {
            _partition_filter.filter_by_eval = true;
        }
    }

    return Status::OK();
}

int32_t HiveDataSource::scan_range_indicate_const_column_index(SlotId id) const {
    if (!_scan_range.__isset.identity_partition_slot_ids) {
        return -1;
    }
    auto it = std::find(_scan_range.identity_partition_slot_ids.begin(), _scan_range.identity_partition_slot_ids.end(),
                        id);
    if (it == _scan_range.identity_partition_slot_ids.end()) {
        return -1;
    } else {
        return it - _scan_range.identity_partition_slot_ids.begin();
    }
}

int32_t HiveDataSource::extended_column_index(SlotId id) const {
    if (!_provider->_hdfs_scan_node.__isset.extended_slot_ids) {
        return -1;
    }
    auto extended_column_ids = _provider->_hdfs_scan_node.extended_slot_ids;
    auto it = std::find(extended_column_ids.begin(), extended_column_ids.end(), id);

    if (it == extended_column_ids.end()) {
        return -1;
    }
    return it - extended_column_ids.begin();
}

void HiveDataSource::_init_tuples_and_slots(RuntimeState* state) {
    const auto& hdfs_scan_node = _provider->_hdfs_scan_node;
    if (hdfs_scan_node.__isset.min_max_tuple_id) {
        int min_max_tuple_id = hdfs_scan_node.min_max_tuple_id;
        _scanner_ctx.min_max_tuple_desc = state->desc_tbl().get_tuple_descriptor(min_max_tuple_id);
    }

    const auto& slots = _tuple_desc->slots();
    for (int i = 0; i < slots.size(); i++) {
        if (_scanner_ctx.hive_table != nullptr && _scanner_ctx.hive_table->is_partition_col(slots[i])) {
            _scanner_ctx.partition_slots.push_back(slots[i]);
            _scanner_ctx.partition_index_in_chunk.push_back(i);
            _scanner_ctx._partition_index_in_hdfs_partition_columns.push_back(
                    _scanner_ctx.hive_table->get_partition_col_index(slots[i]));
        } else if (int32_t index = scan_range_indicate_const_column_index(slots[i]->id()); index >= 0) {
            _scanner_ctx.partition_slots.push_back(slots[i]);
            _scanner_ctx.partition_index_in_chunk.push_back(i);
            _scanner_ctx._partition_index_in_hdfs_partition_columns.push_back(index);
        } else if (int32_t extended_col_index = extended_column_index(slots[i]->id()); extended_col_index >= 0) {
            _scanner_ctx.extended_col_slots.push_back(slots[i]);
            _scanner_ctx.extended_col_index_in_chunk.push_back(i);
            _scanner_ctx.index_in_extended_columns.push_back(extended_col_index);
        } else {
            _scanner_ctx.materialize_slots.push_back(slots[i]);
            _scanner_ctx.materialize_index_in_chunk.push_back(i);
            if (_scanner_ctx.hive_table != nullptr) {
                auto default_value = _scanner_ctx.hive_table->get_column_default_value(slots[i]);
                if (default_value.has_value()) {
                    _scanner_ctx.format_scan_context.materialize_slot_default_values.emplace(slots[i]->id(),
                                                                                             *default_value);
                }
            }
        }
    }

    if (hdfs_scan_node.__isset.hive_column_names) {
        _scanner_ctx.hive_column_names = hdfs_scan_node.hive_column_names;
    }
    if (hdfs_scan_node.__isset.case_sensitive) {
        _scanner_ctx.format_scan_context.options.case_sensitive = hdfs_scan_node.case_sensitive;
    }
    if (hdfs_scan_node.__isset.can_use_min_max_opt) {
        _scanner_ctx.format_scan_context.options.use_min_max_opt = hdfs_scan_node.can_use_min_max_opt;
        _scanner_ctx.format_scan_context.options.min_max_values_of_all_slots = hdfs_scan_node.can_use_min_max_opt;
    }
    // can_use_any_column is set by PruneHDFSScanColumnRule when every queried column is
    // a partition column and a placeholder materialized column was injected to satisfy
    // the "at least one materialized column" requirement.  We propagate this flag so that
    // the scanner can avoid reading that placeholder column from the data file when
    // min/max optimization is active.
    if (hdfs_scan_node.__isset.can_use_any_column) {
        _scanner_ctx.format_scan_context.options.can_use_any_column = hdfs_scan_node.can_use_any_column;
    }
    // The placeholder is never a partition column of the FE, so a materialized slot that is the source of an Iceberg
    // partition transform is a column the query reads (a file stores it as data).
    if (_scanner_ctx.format_scan_context.options.can_use_any_column) {
        if (auto* iceberg_table = dynamic_cast<const IcebergTableDescriptor*>(_scanner_ctx.hive_table)) {
            std::unordered_set<std::string> source_names;
            for (const auto& name : iceberg_table->partition_source_column_names()) {
                source_names.insert(_scanner_ctx.formatted_name(name));
            }
            for (auto* slot : _scanner_ctx.materialize_slots) {
                if (source_names.contains(_scanner_ctx.formatted_name(slot->col_name()))) {
                    _scanner_ctx.format_scan_context.options.any_column_queried_slots.insert(slot->id());
                }
            }
        }
    }
    if (hdfs_scan_node.__isset.can_use_count_opt) {
        _scanner_ctx.format_scan_context.options.use_count_opt = hdfs_scan_node.can_use_count_opt;
    }
    if (hdfs_scan_node.__isset.use_partition_column_value_only) {
        _scanner_ctx.format_scan_context.options.use_partition_column_value_only =
                hdfs_scan_node.use_partition_column_value_only;
    }

    // The reason why we need double check here is for iceberg table.
    // for some partitions, partition column maybe is not constant value.
    // If partition column is not constant value, we can not use this optimization,
    // So checks are:
    // 1. only one materialized slot
    // 2. besides that, all slots are partition slots or extended slots, all of them are constant value.
    // 3. scan iceberg data file without delete files.
    auto check_partition_opt = [&]() {
        if ((_scanner_ctx.partition_slots.size() + _scanner_ctx.extended_col_slots.size() + 1) != slots.size()) {
            return false;
        }
        if (_scanner_ctx.materialize_slots.size() != 1) {
            return false;
        }
        if (!_scan_range.delete_files.empty()) {
            return false;
        }
        return true;
    };
    if (!check_partition_opt()) {
        _scanner_ctx.format_scan_context.options.use_partition_column_value_only = false;
        _scanner_ctx.format_scan_context.options.use_count_opt = false;
    }

    // for min/max optimization, we already check that on FE side this iceberg table
    // is unpartitioned, or all partition columns are constant value.
    // so we just need to make sure there is no delete file.
    if (!_scan_range.delete_files.empty()) {
        _scanner_ctx.format_scan_context.options.use_min_max_opt = false;
    }

    // The count and min/max short circuits answer from file metadata without running the scanner, so only the
    // conjuncts applied per scan range in _init_partition_values()/_init_extended_values() take effect. A conjunct
    // left for the scanner (e.g. one over two Iceberg identity partition columns, p1 + p2 = 3) would be dropped
    // and every kept file counted whole, so read the rows instead.
    if (!_scanner_ctx.format_scan_context.conjuncts.scanner_ctxs.empty()) {
        _scanner_ctx.format_scan_context.options.use_count_opt = false;
        _scanner_ctx.format_scan_context.options.use_min_max_opt = false;
    }
}

Status HiveDataSource::_decompose_conjunct_ctxs(RuntimeState* state) {
    if (_conjunct_ctxs.empty()) {
        return Status::OK();
    }

    std::unordered_map<SlotId, SlotDescriptor*> slot_by_id;
    for (SlotDescriptor* slot : _tuple_desc->slots()) {
        slot_by_id[slot->id()] = slot;
    }

    std::vector<ExprContext*> cloned_conjunct_ctxs;
    RETURN_IF_ERROR(ExprExecutor::clone_if_not_exists(state, &_pool, _conjunct_ctxs, &cloned_conjunct_ctxs));

    for (ExprContext* ctx : cloned_conjunct_ctxs) {
        const Expr* root_expr = ctx->root();
        std::vector<SlotId> slot_ids;
        root_expr->get_slot_ids(&slot_ids);
        for (SlotId slot_id : slot_ids) {
            _scanner_ctx.format_scan_context.conjuncts.slots_in_conjunct.insert(slot_id);
        }

        // For some conjunct like (a < 1) or (a > 7)
        // slot_ids = (a, a), but actually there is only one slot.
        bool single_slot = true;
        for (int i = 1; i < slot_ids.size(); i++) {
            if (slot_ids[i] != slot_ids[0]) {
                single_slot = false;
                break;
            }
        }

        bool single_field = true;
        if (!slot_ids.empty() && single_slot) {
            std::vector<std::vector<std::string>> subfields;
            root_expr->get_subfields(&subfields);

            for (int i = 1; i < subfields.size(); i++) {
                if (subfields[i] != subfields[0]) {
                    single_field = false;
                    break;
                }
            }
        }
        // A conjunct calling rand() and the like stays with the scanner, which evaluates it per row: one by slot on a
        // partition or extended column, constant within a scan range, would be evaluated once and keep or drop the
        // whole range (e.g. a row sample rand() <= 0.1 * $sample_weight).
        if (!single_slot || slot_ids.empty() || !single_field || root_expr->contains_random_value()) {
            _scanner_ctx.format_scan_context.conjuncts.scanner_ctxs.emplace_back(ctx);
            for (SlotId slot_id : slot_ids) {
                _scanner_ctx.format_scan_context.conjuncts.slots_of_multi_field.insert(slot_id);
            }
            continue;
        }

        SlotId slot_id = slot_ids[0];
        if (slot_by_id.find(slot_id) != slot_by_id.end()) {
            _scanner_ctx.format_scan_context.conjuncts.by_slot[slot_id].emplace_back(ctx);
        }
    }
    return Status::OK();
}

void HiveDataSource::_init_counter(RuntimeState* state) {
    const auto& hdfs_scan_node = _provider->_hdfs_scan_node;

    _scanner_ctx.profile.runtime_profile = _runtime_profile;
    _scanner_ctx.profile.raw_rows_read_counter = ADD_COUNTER(_runtime_profile, "RawRowsRead", TUnit::UNIT);
    _scanner_ctx.profile.rows_read_counter = ADD_COUNTER(_runtime_profile, "RowsRead", TUnit::UNIT);
    _scanner_ctx.profile.late_materialize_skip_rows_counter =
            ADD_COUNTER(_runtime_profile, "LateMaterializeSkipRows", TUnit::UNIT);
    // Row count: rows filtered out before lazy columns were read.
    _scanner_ctx.profile.parquet_lazy_col_skip_rows_counter =
            ADD_COUNTER(_runtime_profile, "ParquetLazyColSkipRows", TUnit::UNIT);

    // Event count: how many lazy slots were materialized on-demand during
    // predicate evaluation via MissingColumnProvider.
    _scanner_ctx.profile.parquet_lazy_slot_triggered_counter =
            ADD_COUNTER(_runtime_profile, "ParquetLazySlotTriggered", TUnit::UNIT);

    // Operation count: lazy column read_range() calls (includes both
    // on-demand triggers and backfill reads).
    _scanner_ctx.profile.parquet_lazy_read_count_counter =
            ADD_COUNTER(_runtime_profile, "ParquetLazyReadCount", TUnit::UNIT);

    // Time spent reading lazy columns (on-demand + backfill).
    _scanner_ctx.profile.parquet_lazy_read_timer = ADD_TIMER(_runtime_profile, "ParquetLazyReadTime");

    // Row group count: row groups where every classified-lazy column was
    // triggered on-demand (suggests active/lazy classification misprediction).
    _scanner_ctx.profile.parquet_lazy_full_trigger_count_counter =
            ADD_COUNTER(_runtime_profile, "ParquetLazyFullTriggerCount", TUnit::UNIT);

    // Row counts of VARIANT columns by read path: the typed-only fast path, a fast path that found fallback values, and
    // reads that include the metadata and the base payload.
    _scanner_ctx.profile.parquet_variant_typed_only_rows_counter =
            ADD_COUNTER(_runtime_profile, "ParquetVariantTypedOnlyRows", TUnit::UNIT);
    _scanner_ctx.profile.parquet_variant_fast_path_fallback_rows_counter =
            ADD_COUNTER(_runtime_profile, "ParquetVariantFastPathFallbackRows", TUnit::UNIT);
    _scanner_ctx.profile.parquet_variant_base_payload_rows_counter =
            ADD_COUNTER(_runtime_profile, "ParquetVariantBasePayloadRows", TUnit::UNIT);
    _scanner_ctx.profile.scan_ranges_counter = ADD_COUNTER(_runtime_profile, "ScanRanges", TUnit::UNIT);
    _scanner_ctx.profile.scan_ranges_size = ADD_COUNTER(_runtime_profile, "ScanRangesSize", TUnit::BYTES);
    _scan_ranges_pruned_by_partition_value_counter =
            ADD_COUNTER(_runtime_profile, "ScanRangesPrunedByPartitionValue", TUnit::UNIT);
    _scanner_ctx.profile.scan_ranges_pruned_by_file_stats_counter =
            ADD_COUNTER(_runtime_profile, "ScanRangesPrunedByFileStats", TUnit::UNIT);

    _scanner_ctx.profile.reader_init_timer = ADD_TIMER(_runtime_profile, "ReaderInit");
    _scanner_ctx.profile.open_file_timer = ADD_TIMER(_runtime_profile, "OpenFile");
    _scanner_ctx.profile.expr_filter_timer = ADD_TIMER(_runtime_profile, "ExprFilterTime");

    _scanner_ctx.profile.column_read_timer = ADD_TIMER(_runtime_profile, "ColumnReadTime");
    _scanner_ctx.profile.column_convert_timer = ADD_TIMER(_runtime_profile, "ColumnConvertTime");

    {
        static const char* prefix = "SharedBuffered";
        ADD_COUNTER(_runtime_profile, prefix, TUnit::NONE);
        _scanner_ctx.profile.shared_buffered_shared_io_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "SharedIOBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.shared_buffered_shared_align_io_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "SharedAlignIOBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.shared_buffered_shared_io_count =
                ADD_CHILD_COUNTER(_runtime_profile, "SharedIOCount", TUnit::UNIT, prefix);
        _scanner_ctx.profile.shared_buffered_shared_io_timer =
                ADD_CHILD_TIMER(_runtime_profile, "SharedIOTime", prefix);
        _scanner_ctx.profile.shared_buffered_direct_io_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DirectIOBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.shared_buffered_direct_io_count =
                ADD_CHILD_COUNTER(_runtime_profile, "DirectIOCount", TUnit::UNIT, prefix);
        _scanner_ctx.profile.shared_buffered_direct_io_timer =
                ADD_CHILD_TIMER(_runtime_profile, "DirectIOTime", prefix);
    }

    if (_scanner_ctx.datacache_options.enable_datacache) {
        static const char* prefix = "DataCache";
        ADD_COUNTER(_runtime_profile, prefix, TUnit::NONE);
        _scanner_ctx.profile.runtime_profile->add_info_string(
                "DataCachePriority", std::to_string(_scanner_ctx.datacache_options.datacache_priority));
        _scanner_ctx.profile.runtime_profile->add_info_string(
                "DataCacheTTLSeconds", std::to_string(_scanner_ctx.datacache_options.datacache_ttl_seconds));
        _scanner_ctx.profile.datacache_read_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_read_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_read_mem_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadMemBytes", TUnit::BYTES, "DataCacheReadBytes");
        _scanner_ctx.profile.datacache_read_disk_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadDiskBytes", TUnit::BYTES, "DataCacheReadBytes");
        _scanner_ctx.profile.datacache_skip_read_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheSkipReadCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_skip_read_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheSkipReadBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_read_error_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadErrorCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_read_timer = ADD_CHILD_TIMER(_runtime_profile, "DataCacheReadTimer", prefix);
        _scanner_ctx.profile.datacache_read_peer_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadPeerCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_read_peer_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadPeerBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_read_peer_timer =
                ADD_CHILD_TIMER(_runtime_profile, "DataCacheReadPeerTimer", prefix);
        _scanner_ctx.profile.datacache_skip_read_peer_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheSkipReadPeerCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_skip_read_peer_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheSkipReadPeerBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_write_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheWriteCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_write_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheWriteBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_write_timer = ADD_CHILD_TIMER(_runtime_profile, "DataCacheWriteTimer", prefix);
        _scanner_ctx.profile.datacache_write_fail_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheWriteFailCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_write_fail_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheWriteFailBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_skip_write_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheSkipWriteCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_skip_write_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheSkipWriteBytes", TUnit::BYTES, prefix);
        _scanner_ctx.profile.datacache_read_block_buffer_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadBlockBufferCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.datacache_read_block_buffer_bytes =
                ADD_CHILD_COUNTER(_runtime_profile, "DataCacheReadBlockBufferBytes", TUnit::BYTES, prefix);
    }

    {
        static const char* prefix = "InputStream";
        ADD_COUNTER(_runtime_profile, prefix, TUnit::NONE);
        _scanner_ctx.profile.app_io_bytes_read_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "AppIOBytesRead", TUnit::BYTES, prefix);
        _scanner_ctx.profile.app_io_timer = ADD_CHILD_TIMER(_runtime_profile, "AppIOTime", prefix);
        _scanner_ctx.profile.app_io_counter = ADD_CHILD_COUNTER(_runtime_profile, "AppIOCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.fs_bytes_read_counter =
                ADD_CHILD_COUNTER(_runtime_profile, "FSIOBytesRead", TUnit::BYTES, prefix);
        _scanner_ctx.profile.fs_io_counter = ADD_CHILD_COUNTER(_runtime_profile, "FSIOCounter", TUnit::UNIT, prefix);
        _scanner_ctx.profile.fs_io_timer = ADD_CHILD_TIMER(_runtime_profile, "FSIOTime", prefix);
    }

    if (hdfs_scan_node.__isset.table_name) {
        _runtime_profile->add_info_string("Table", hdfs_scan_node.table_name);
    }
    if (hdfs_scan_node.__isset.database_name) {
        _runtime_profile->add_info_string("Database", hdfs_scan_node.database_name);
    }
    if (hdfs_scan_node.__isset.sql_predicates) {
        _runtime_profile->add_info_string("Predicates", hdfs_scan_node.sql_predicates);
    }
    if (hdfs_scan_node.__isset.min_max_sql_predicates) {
        _runtime_profile->add_info_string("PredicatesMinMax", hdfs_scan_node.min_max_sql_predicates);
    }
    if (hdfs_scan_node.__isset.partition_sql_predicates) {
        _runtime_profile->add_info_string("PredicatesPartition", hdfs_scan_node.partition_sql_predicates);
    }
}

void HiveDataSource::_init_runtime_filter_counters() {
    auto* root = _runtime_profile;
    if (runtime_membership_filter_eval_context.join_runtime_filter_timer == nullptr) {
        static const char* prefix = "DynamicPruneScanRange";
        ADD_COUNTER(root, prefix, TUnit::NONE);
        runtime_membership_filter_eval_context.join_runtime_filter_timer =
                ADD_CHILD_TIMER(root, "JoinRuntimeFilterTime", prefix);
        runtime_membership_filter_eval_context.join_runtime_filter_hash_timer =
                ADD_CHILD_TIMER(root, "JoinRuntimeFilterHashTime", prefix);
        runtime_membership_filter_eval_context.join_runtime_filter_input_counter =
                ADD_CHILD_COUNTER(root, "JoinRuntimeFilterInputScanRanges", TUnit::UNIT, prefix);
        runtime_membership_filter_eval_context.join_runtime_filter_output_counter =
                ADD_CHILD_COUNTER(root, "JoinRuntimeFilterOutputScanRanges", TUnit::UNIT, prefix);
        runtime_membership_filter_eval_context.join_runtime_filter_eval_counter =
                ADD_CHILD_COUNTER(root, "JoinRuntimeFilterEvaluate", TUnit::UNIT, prefix);
    }
}

// Global dicts are no longer applied to Hive/Iceberg/... file scans. An older FE may still plan a dict-encoded
// slot for this scan during a rolling upgrade; the scan would then read strings into an INT slot. Return
// GLOBAL_DICT_NOT_MATCH so that FE re-plans the query without the lake dict optimization. The message carries no
// "SlotId:" so the old FE skips its async dict refresh. Only slots of this scan are checked: the fragment may also
// hold dicts for OLAP scans.
Status HiveDataSource::reject_query_global_dicts(const FragmentDictState* fragment_dict_state,
                                                 const TupleDescriptor* tuple_desc) {
    if (fragment_dict_state == nullptr) {
        return Status::OK();
    }
    const auto& global_dicts = fragment_dict_state->query_global_dicts();
    if (global_dicts.empty()) {
        return Status::OK();
    }
    for (const auto* slot : tuple_desc->slots()) {
        if (global_dicts.find(slot->id()) != global_dicts.end()) {
            return Status::GlobalDictNotMatch(
                    "global dict is not supported on external table scan, re-plan without it");
        }
    }
    return Status::OK();
}

Status HiveDataSource::_init_scanner(RuntimeState* state) {
    SCOPED_TIMER(_scanner_ctx.profile.open_file_timer);

    const auto& scan_range = _scan_range;
    std::string native_file_path = scan_range.full_path;
    if (_scanner_ctx.hive_table != nullptr && _scanner_ctx.hive_table->has_partition() &&
        !_scanner_ctx.hive_table->has_base_path()) {
        auto* partition_desc = _scanner_ctx.hive_table->get_partition(scan_range.partition_id);
        if (partition_desc == nullptr) {
            return Status::InternalError(fmt::format(
                    "Plan inconsistency. scan_range.partition_id = {} not found in partition description map",
                    scan_range.partition_id));
        }
        std::filesystem::path file_path(partition_desc->location());
        file_path /= scan_range.relative_path;
        native_file_path = file_path.native();
    }
    if (native_file_path.empty()) {
        bool start_with_slash = !scan_range.relative_path.empty() && scan_range.relative_path.at(0) == '/';
        native_file_path = std::string(_scanner_ctx.hive_table->get_base_path()) +
                           (start_with_slash ? scan_range.relative_path : "/" + scan_range.relative_path);
    }
    if (scan_range.__isset.use_paimon_native_reader && scan_range.use_paimon_native_reader) {
        // Paimon native scan ranges leave full_path unset so that HDFSBackendSelector hashes on the
        // per-split relative_path. Build the FileSystem from the table path in the descriptor instead.
        if (const auto* paimon_desc = dynamic_cast<const PaimonTableDescriptor*>(_scanner_ctx.hive_table);
            paimon_desc != nullptr && !paimon_desc->get_paimon_table_path().empty()) {
            native_file_path = paimon_desc->get_paimon_table_path();
        }
    }

    const auto& hdfs_scan_node = _provider->_hdfs_scan_node;
    const int32_t plan_node_id = _provider->_plan_node_id;
    _cloud_configuration = _provider->_cloud_configuration.get(
            [state, plan_node_id](const TCloudConfiguration& current) {
                return fetch_scan_credentials(state, plan_node_id, current);
            },
            [] { return UnixMillis(); });
    auto fsOptions = FSOptions(_cloud_configuration.get());

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateUniqueFromString(native_file_path, fsOptions));
    if (hdfs_scan_node.__isset.column_access_paths && _scanner_ctx.format_scan_context.column_access_paths.empty()) {
        bool failed = false;
        auto path_resolver = make_column_access_path_resolver(state, &_pool);
        for (const auto& thrift_path : hdfs_scan_node.column_access_paths) {
            auto st = ColumnAccessPath::create(thrift_path, path_resolver);
            if (LIKELY(st.ok())) {
                _scanner_ctx.format_scan_context.column_access_paths.emplace_back(std::move(st.value()));
            } else {
                LOG(WARNING) << "Failed to create column access path: " << st.status();
                failed = true;
                break;
            }
        }
        if (failed) {
            _scanner_ctx.format_scan_context.column_access_paths.clear();
        }
    }
    _scanner_ctx.runtime_filter_collector = _runtime_filters;
    // ConnectorChunkSource calls DataSource::set_driver_sequence() in its constructor,
    // well before open() reaches here, so this value is already final.  See
    // HdfsScannerContext::driver_sequence for why it is carried at all.
    _scanner_ctx.driver_sequence = runtime_membership_filter_eval_context.driver_sequence;
    _scanner_ctx.tuple_desc = _tuple_desc;
    if (const auto* hdfs_desc = dynamic_cast<const HdfsTableDescriptor*>(_scanner_ctx.hive_table)) {
        _scanner_ctx.avro_schema_json = hdfs_desc->get_avro_schema_json();
    }
    _scanner_ctx.format_scan_context.lazy_column_coalesce_counter = &_provider->_lazy_column_coalesce_counter;
    if (state->query_options().__isset.connector_max_split_size) {
        _scanner_ctx.format_scan_context.options.connector_max_split_size =
                state->query_options().connector_max_split_size;
    }
    // Set per-range fields directly on the datasource-level context (no copy).
    _scanner_ctx.obj_pool = &_pool;

    _scanner_ctx.scan_range = &scan_range;
    _scanner_ctx.fs = _pool.add(fs.release());
    _scanner_ctx.file_path = native_file_path;
    _scanner_ctx.file_size = _scan_range.file_length;
    _scanner_ctx.table_location = _scanner_ctx.hive_table->get_base_path();
    _scanner_ctx.format_scan_context.split_context = down_cast<FileScanSplitContext*>(_split_context);

    // Reset per-range table-specific state before populating.
    _scanner_ctx.table_specific = {};
    _scanner_ctx.format_scan_context.lake_schema = nullptr;
    _scanner_ctx.format_scan_context.split = {};
    for (const auto& delete_file : scan_range.delete_files) {
        _scanner_ctx.table_specific.iceberg_delete_files.emplace_back(&delete_file);
    }

    if (scan_range.__isset.deletion_vector_descriptor) {
        _scanner_ctx.table_specific.deletion_vector_descriptor =
                std::make_shared<TDeletionVectorDescriptor>(scan_range.deletion_vector_descriptor);
    }

    if (dynamic_cast<const IcebergTableDescriptor*>(_scanner_ctx.hive_table)) {
        auto tbl = dynamic_cast<const IcebergTableDescriptor*>(_scanner_ctx.hive_table);
        _scanner_ctx.format_scan_context.lake_schema = tbl->get_iceberg_schema();
    }

    if (dynamic_cast<const PaimonTableDescriptor*>(_scanner_ctx.hive_table)) {
        auto tbl = dynamic_cast<const PaimonTableDescriptor*>(_scanner_ctx.hive_table);
        _scanner_ctx.format_scan_context.lake_schema = tbl->get_paimon_schema();
    }

    if (scan_range.__isset.paimon_deletion_file && !scan_range.paimon_deletion_file.path.empty()) {
        _scanner_ctx.table_specific.paimon_deletion_file =
                std::make_shared<TPaimonDeletionFile>(scan_range.paimon_deletion_file);
    }

    HdfsScanner* scanner = nullptr;
    auto format = scan_range.file_format;

    bool use_hudi_jni_reader = false;
    if (scan_range.__isset.use_hudi_jni_reader) {
        use_hudi_jni_reader = scan_range.use_hudi_jni_reader;
    }
    bool use_paimon_jni_reader = false;
    if (scan_range.__isset.use_paimon_jni_reader) {
        use_paimon_jni_reader = scan_range.use_paimon_jni_reader;
    }
    bool use_paimon_native_reader = false;
    if (scan_range.__isset.use_paimon_native_reader) {
        use_paimon_native_reader = scan_range.use_paimon_native_reader;
    }
    bool use_odps_jni_reader = false;
    if (scan_range.__isset.use_odps_jni_reader) {
        use_odps_jni_reader = scan_range.use_odps_jni_reader;
    }

    bool use_iceberg_jni_metadata_reader = false;
    if (scan_range.__isset.use_iceberg_jni_metadata_reader) {
        use_iceberg_jni_metadata_reader = scan_range.use_iceberg_jni_metadata_reader;
    }

    bool use_fluss_jni_reader = false;
    if (scan_range.__isset.use_fluss_jni_reader) {
        use_fluss_jni_reader = scan_range.use_fluss_jni_reader;
    }

    bool use_kudu_jni_reader = false;
    if (scan_range.__isset.use_kudu_jni_reader) {
        use_kudu_jni_reader = scan_range.use_kudu_jni_reader;
    }

    bool use_avro_jni_reader = true;
    if (scan_range.__isset.use_avro_jni_reader) {
        use_avro_jni_reader = scan_range.use_avro_jni_reader;
    }

    JniScanner::CreateOptions jni_scanner_create_options = {.fs_options = &fsOptions,
                                                            .hive_table = _scanner_ctx.hive_table,
                                                            .scan_range = &scan_range,
                                                            .scan_node = &hdfs_scan_node};
    if (_scanner_ctx.datacache_options.enable_cache_select) {
        scanner = new CacheSelectScanner();
    } else if (_scanner_ctx.format_scan_context.options.use_partition_column_value_only) {
        scanner = new HdfsPartitionScanner();
    } else if (scan_range.__isset.paimon_global_index_scan_range) {
        // The virtual index table uses the Paimon descriptor for cloud credentials and
        // table metadata, but has its own result-producing scanner.
        if (hdfs_scan_node.__isset.paimon_global_index_request) {
            _scanner_ctx.table_specific.paimon_global_index_request = &hdfs_scan_node.paimon_global_index_request;
        }
        ASSIGN_OR_RETURN(scanner, create_paimon_global_index_scanner());
    } else if (use_paimon_native_reader) {
        // Loads the paimon-cpp shim on first use; fails the query with an
        // actionable error (suggesting paimon_reader_mode='JNI') when the
        // paimon libraries are absent from be/lib/paimon-cpp-lib.
        ASSIGN_OR_RETURN(scanner, create_paimon_cpp_scanner());
    } else if (use_paimon_jni_reader) {
        scanner = create_paimon_jni_scanner(jni_scanner_create_options).release();
    } else if (use_fluss_jni_reader) {
        scanner = create_fluss_jni_scanner(jni_scanner_create_options).release();
    } else if (use_hudi_jni_reader) {
        scanner = create_hudi_jni_scanner(jni_scanner_create_options).release();
    } else if (use_odps_jni_reader) {
        scanner = create_odps_jni_scanner(jni_scanner_create_options).release();
    } else if (use_iceberg_jni_metadata_reader) {
        scanner = create_iceberg_metadata_jni_scanner(jni_scanner_create_options).release();
    } else if (use_kudu_jni_reader) {
        scanner = create_kudu_jni_scanner(jni_scanner_create_options).release();
    } else if (format == THdfsFileFormat::PARQUET) {
        _scanner_ctx.format_scan_context.options.parquet_page_index_enable =
                config::parquet_page_index_enable ? state->query_options().__isset.enable_parquet_reader_page_index
                                                            ? state->query_options().enable_parquet_reader_page_index
                                                            : true
                                                  : false;
        _scanner_ctx.format_scan_context.options.parquet_bloom_filter_enable =
                config::parquet_reader_bloom_filter_enable
                        ? state->query_options().__isset.enable_parquet_reader_bloom_filter
                                  ? state->query_options().enable_parquet_reader_bloom_filter
                                  : true
                        : false;
        scanner = new HdfsParquetScanner();
    } else if (format == THdfsFileFormat::ORC) {
        _scanner_ctx.format_scan_context.options.orc_use_column_names = state->query_options().orc_use_column_names;
        scanner = new HdfsOrcScanner();
    } else if (format == THdfsFileFormat::TEXT) {
        const auto* hdfs_desc = dynamic_cast<const HdfsTableDescriptor*>(_scanner_ctx.hive_table);
        const auto* file_desc = dynamic_cast<const FileTableDescriptor*>(_scanner_ctx.hive_table);
        if (hdfs_desc != nullptr || file_desc != nullptr) {
            std::string serde_lib;
            if (hdfs_desc != nullptr) {
                serde_lib = hdfs_desc->get_serde_lib();
            } else {
                serde_lib = file_desc->get_serde_lib();
            }
            if (serde_lib == OPENXJSON_SERDE_LIB) {
                // TODO: FileTableDescriptor doesn't carry serde properties from FE yet, so
                // column name mapping ("mapping.<column>") only works for HdfsTableDescriptor.
                scanner = hdfs_desc != nullptr ? new HdfsJsonScanner(hdfs_desc->get_serde_properties())
                                               : new HdfsJsonScanner();
            } else {
                scanner = new HdfsTextScanner();
            }
        } else {
            scanner = new HdfsTextScanner();
        }
    } else if (format == THdfsFileFormat::AVRO &&
               (dynamic_cast<const HdfsTableDescriptor*>(_scanner_ctx.hive_table) != nullptr ||
                dynamic_cast<const FileTableDescriptor*>(_scanner_ctx.hive_table) != nullptr)) {
        if (use_avro_jni_reader) {
            scanner = create_hive_jni_scanner(jni_scanner_create_options).release();
        } else {
            scanner = new HdfsAvroScanner();
        }
    } else if ((format == THdfsFileFormat::RC_FILE || format == THdfsFileFormat::RC_TEXT ||
                format == THdfsFileFormat::SEQUENCE_FILE) &&
               (dynamic_cast<const HdfsTableDescriptor*>(_scanner_ctx.hive_table) != nullptr ||
                dynamic_cast<const FileTableDescriptor*>(_scanner_ctx.hive_table) != nullptr)) {
        // THdfsFileFormat::RC_TEXT is deprecated. RCText and RCBinary are both mapped to RC_FILE in the frontend.
        // The RC_TEXT check is retained here for backward compatibility with older FE versions.
        scanner = create_hive_jni_scanner(jni_scanner_create_options).release();
    } else {
        std::string msg = fmt::format("unsupported hdfs file format: {}", to_string(format));
        LOG(WARNING) << msg;
        return Status::NotSupported(msg);
    }
    if (scanner == nullptr) {
        return Status::InternalError("create hdfs scanner failed");
    }
    _pool.add(scanner);

    RETURN_IF_ERROR(scanner->init(state, &_scanner_ctx));
    Status st = scanner->open(state);
    if (!st.ok()) {
        return scanner->reinterpret_status(st);
    }
    _scanner = scanner;
    return Status::OK();
}

void HiveDataSource::close(RuntimeState* state) {
    if (_scanner != nullptr) {
        if (!_scanner->has_split_tasks()) {
            COUNTER_UPDATE(_scanner_ctx.profile.scan_ranges_counter, 1);
            COUNTER_UPDATE(_scanner_ctx.profile.scan_ranges_size, _scan_range.length);
        }
        _scanner->close();
    }
    // ColumnExprPredicate destructors call ExprContext::close() on cloned
    // ExprContexts whose root() Expr* lives in HiveDataSource::_pool
    // (ExprContext::clone() shares _root, it does NOT deep-copy the tree).
    // Release predicates here while _pool is still alive.
    _scanner_ctx.predicates = {};
    ExprExecutor::close(_scanner_ctx.format_scan_context.conjuncts.min_max_ctxs, state);
    ExprExecutor::close(_partition_filter.conjunct_ctxs, state);
    ExprExecutor::close(_scanner_ctx.partition_expr_ctxs, state);
    ExprExecutor::close(_scanner_ctx.extended_col_expr_ctxs, state);
    ExprExecutor::close(_scanner_ctx.format_scan_context.conjuncts.scanner_ctxs, state);
    for (auto& it : _scanner_ctx.format_scan_context.conjuncts.by_slot) {
        ExprExecutor::close(it.second, state);
    }
}

Status HiveDataSource::get_next(RuntimeState* state, ChunkPtr* chunk) {
    if (_no_more_chunks) {
        return Status::EndOfFile("no data");
    }

    do {
        RETURN_IF_ERROR(_init_chunk_if_needed(chunk, 0));
        Status st = _scanner->get_next(state, chunk);
        if (!st.ok()) {
            return _scanner->reinterpret_status(st);
        }
    } while ((*chunk)->num_rows() == 0);

    // The column order of chunk is required to be invariable. In order to simplify the logic of each scanner,
    // we force to reorder the columns of chunk, so scanner doesn't have to care about the column order anymore.
    // The overhead of reorder is negligible because we only swap columns.
    const size_t count = _partition_topn.take((*chunk)->num_rows());
    if (_partition_topn.exhausted()) {
        if (count < (*chunk)->num_rows()) {
            (*chunk)->set_num_rows(count);
        }
        _no_more_chunks = true;
        auto* stopped = ADD_COUNTER(_runtime_profile, "PartitionTopNEarlyStopRanges", TUnit::UNIT);
        COUNTER_UPDATE(stopped, 1);
    }
    RuntimeChunkHelper::reorder_chunk(*_tuple_desc, chunk->get());

    return Status::OK();
}

Status HiveDataSource::_init_chunk_if_needed(ChunkPtr* chunk, size_t n) {
    if ((*chunk) != nullptr && (*chunk)->num_columns() != 0) {
        return Status::OK();
    }
    ASSIGN_OR_RETURN(*chunk, RuntimeChunkHelper::new_chunk_checked(*_tuple_desc, n));

    return Status::OK();
}

const std::string HiveDataSource::get_custom_coredump_msg() const {
    const std::string path = !_scan_range.relative_path.empty() ? _scan_range.relative_path : _scan_range.full_path;
    return strings::Substitute("Hive file path: $0, partition id: $1, length: $2, offset: $3", path,
                               _scan_range.partition_id, _scan_range.length, _scan_range.offset);
}

int64_t HiveDataSource::raw_rows_read() const {
    if (_scanner == nullptr) return 0;
    return _scanner->raw_rows_read();
}
int64_t HiveDataSource::num_rows_read() const {
    if (_scanner == nullptr) return 0;
    return _scanner->num_rows_read();
}
int64_t HiveDataSource::num_bytes_read() const {
    if (_scanner == nullptr) return 0;
    return _scanner->num_bytes_read();
}
ScanAuditCounters HiveDataSource::scan_audit_counters() const {
    if (_scanner == nullptr) return {};
    return _scanner->scan_audit_counters();
}
int64_t HiveDataSource::cpu_time_spent() const {
    if (_scanner == nullptr) return 0;
    return _scanner->cpu_time_spent();
}

int64_t HiveDataSource::io_time_spent() const {
    if (_scanner == nullptr) return 0;
    return _scanner->io_time_spent();
}

int64_t HiveDataSource::estimated_mem_usage() const {
    if (_scanner == nullptr) return 0;
    return _scanner->estimated_mem_usage();
}

// Keep it in line with the scanner that _init_scanner() creates. The native Parquet and ORC readers know the IO ranges
// of the columns they read, and the native Paimon readers have their own memory pool. The others know nothing (JNI
// readers) or only the size of a read buffer (text formats).
bool HiveDataSource::can_estimate_mem_usage() const {
    const auto& scan_node = _provider->_hdfs_scan_node;
    if (scan_node.__isset.use_partition_column_value_only && scan_node.use_partition_column_value_only) {
        return false;
    }
    const auto& range = _scan_range;
    if (range.__isset.paimon_global_index_scan_range) return true;
    if (range.__isset.use_paimon_native_reader && range.use_paimon_native_reader) return true;
    // These ranges may carry the format of the data files, which the JNI reader reads by itself.
    const bool use_jni_reader =
            (range.__isset.use_paimon_jni_reader && range.use_paimon_jni_reader) ||
            (range.__isset.use_fluss_jni_reader && range.use_fluss_jni_reader) ||
            (range.__isset.use_hudi_jni_reader && range.use_hudi_jni_reader) ||
            (range.__isset.use_odps_jni_reader && range.use_odps_jni_reader) ||
            (range.__isset.use_iceberg_jni_metadata_reader && range.use_iceberg_jni_metadata_reader) ||
            (range.__isset.use_kudu_jni_reader && range.use_kudu_jni_reader);
    if (use_jni_reader) return false;
    return range.file_format == THdfsFileFormat::PARQUET || range.file_format == THdfsFileFormat::ORC;
}

void HiveDataSourceProvider::prepare_scan_ranges(const std::vector<TScanRangeParams>& scan_ranges) {
    for (const auto& sc : scan_ranges) {
        const TScanRange& x = sc.scan_range;
        if (!x.__isset.hdfs_scan_range) continue;
        const THdfsScanRange& y = x.hdfs_scan_range;
        _max_file_length = std::max(_max_file_length, y.file_length);
    }
}

void HiveDataSourceProvider::default_data_source_mem_bytes(int64_t* min_value, int64_t* max_value) {
    DataSourceProvider::default_data_source_mem_bytes(min_value, max_value);
    // Pinning min == max here is deliberate: it makes the largest file this scan will touch the
    // whole initial estimate, and discards the per-field term that
    // ConnectorScanNode::_estimate_data_source_mem_bytes() would otherwise apply.
    //
    // The reasoning is that this path is mainly parquet, where the file length is a real physical
    // ceiling on one reader's footprint -- the coalesced IO buffers, the per-column page buffers and
    // the per-column dictionaries all come out of that file -- whereas `slots.size() *
    // PER_FIELD_MEM_BYTES` is a flat per-column guess that ignores the file entirely. On the many
    // small files that Hive tables usually consist of, the per-field term over-estimates by orders
    // of magnitude and would cut io task concurrency for no reason, so we prefer to stay on the
    // slightly conservative, file-derived bound.
    //
    // The known gap is the opposite direction: a dictionary-encoded column of long strings expands
    // to far more memory than the file it came from, and no file-size prior can see that. The
    // measured estimate takes over once the first chunk source closes; the first one is unprotected.
    // here we compute as default mem bytes = max(MIN_SIZE, min(max_file_length, MAX_SIZE))
    int64_t size = std::max(*min_value, std::min(_max_file_length * 3 / 2, *max_value));
    *min_value = *max_value = size;
}

void HiveDataSource::get_split_tasks(std::vector<pipeline::ScanSplitContextPtr>* split_tasks) {
    if (_scanner == nullptr) return;
    _scanner->move_split_tasks(split_tasks);
}

} // namespace starrocks::connector
