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

#include "connector/lake/lake_connector.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <set>
#include <vector>

#include "base/string/string_parser.hpp"
#include "base/testutil/sync_point.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "common/config_lake_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/config_starlet_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/object_pool.h"
#include "common/thread/threadpool.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/global_dict/parser.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "compute_env/query/partition_scan_range_pruner.h"
#include "compute_env/query/query_remote_read.h"
#include "compute_env/query/query_runtime_state.h"
#include "compute_env/query/query_scan_metrics.h"
#include "compute_env/runtime_range_pruner.hpp"
#include "connector/lake/lake_global_late_materialization_context.h"
#include "exec_primitive/pipeline/scan/dynamic_morsel_queue_builder.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"
#include "exprs/chunk_predicate_evaluator.h"
#include "exprs/column_access_path_resolver.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "exprs/jsonpath.h"
#include "fs/fs.h"
#include "fs/remote_read_context.h"
#include "platform/key_cache.h"
#include "runtime/chunk_helper.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/column_predicate_rewriter.h"
#include "storage/flat_json_metrics.h"
#include "storage/lake/metacache.h"
#include "storage/lake/parallel_task_runner.h"
#include "storage/lake/rowset.h"
#include "storage/lake/table_schema_service.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_reader.h"
#include "storage/predicate_parser.h"
#include "storage/query/olap_dynamic_morsel_queue_builder.h"
#include "storage/query/olap_fixed_morsel_queue_builder.h"
#include "storage/query/range_group_task.h"
#include "storage/query/split_morsel_queue_builder.h"
#include "storage/query/split_scan_morsel.h"
#include "storage/rowset/rowid_range_option.h"
#include "storage/rowset/short_key_range_option.h"
#include "storage/storage_env.h"
#include "storage/virtual_column_utils.h"
#include "storage_primitive/projection_iterator.h"
#include "storage_primitive/vector_search_option.h"

namespace starrocks::connector {

namespace {

lake::TabletManager* lake_tablet_manager() {
    return StorageEnv::GetInstance()->lake_tablet_manager();
}

// The version in a lake scan range is the partition's visible version as captured by FE planning.
// A missing tablet metadata object for that version therefore means the plan is stale -- the version
// was never materialized -- rather than that the tablet is gone. Starlet maps the object-storage 404
// to a generic NOT_FOUND, which no FE retry classifier recognizes, so the query fails outright even
// though re-planning would pick a version that does exist. Report it under a dedicated status instead
// and leave every other failure untouched.
Status as_lake_meta_version_status(const TInternalScanRange& scan_range, int64_t version, const Status& status) {
    if (!status.is_not_found()) {
        return status;
    }
    return Status::LakeMetaVersionNotFound(
            fmt::format("lake tablet metadata version not found, tablet_id={}, partition_id={}, version={}: {}",
                        scan_range.tablet_id, scan_range.__isset.partition_id ? scan_range.partition_id : -1, version,
                        status.message()));
}

RowidRangeOptionPtr trim_coarse_split_by_pruned_range(const pipeline::LakeSplitContext& split_context) {
    if (split_context.rowid_range == nullptr || split_context.prepared_tablet_read_state == nullptr ||
        split_context.prepared_segment_read_state == nullptr ||
        !split_context.prepared_segment_read_state->has_pruned_scan_range() ||
        split_context.rowset_index >= split_context.prepared_tablet_read_state->rowsets.size() ||
        split_context.rowset_index >= split_context.prepared_tablet_read_state->rowset_segments.size() ||
        split_context.segment_index >=
                split_context.prepared_tablet_read_state->rowset_segments[split_context.rowset_index].size()) {
        return split_context.rowid_range;
    }

    const auto& rowset = split_context.prepared_tablet_read_state->rowsets[split_context.rowset_index];
    const auto& segment = split_context.prepared_tablet_read_state
                                  ->rowset_segments[split_context.rowset_index][split_context.segment_index];
    if (rowset == nullptr || segment == nullptr) {
        return split_context.rowid_range;
    }

    auto split = split_context.rowid_range->get_segment_rowid_range(rowset.get(), segment.get());
    if (split.row_id_range == nullptr) {
        return split_context.rowid_range;
    }

    SparseRange<> trimmed_scan_range = *split.row_id_range;
    trimmed_scan_range &= *split_context.prepared_segment_read_state->pruned_scan_range;
    auto trimmed_rowid_range = std::make_shared<RowidRangeOption>();
    if (trimmed_scan_range.span_size() > 0) {
        trimmed_rowid_range->add(rowset.get(), segment.get(),
                                 std::make_shared<SparseRange<>>(std::move(trimmed_scan_range)),
                                 split.is_first_split_of_segment);
    }
    return trimmed_rowid_range;
}

bool is_pre_refinement_coarse_split(const pipeline::LakeSplitContext& split_context) {
    return split_context.rowid_range_source == pipeline::LakeSplitContext::RowidRangeSource::PRE_REFINEMENT_COARSE;
}

bool is_initial_coarse_split(const pipeline::LakeSplitContext& split_context) {
    return split_context.rowid_range_source == pipeline::LakeSplitContext::RowidRangeSource::INITIAL_COARSE;
}

bool has_prepared_segment_context(const pipeline::LakeSplitContext& split_context) {
    return split_context.prepared_tablet_read_state != nullptr && split_context.prepared_segment_read_state != nullptr;
}

bool can_reuse_prepared_segment_for_child_split(const pipeline::LakeSplitContext& split_context) {
    if (!has_prepared_segment_context(split_context)) {
        return false;
    }
    if (!is_pre_refinement_coarse_split(split_context)) {
        return true;
    }
    return split_context.prepared_segment_read_state->has_rowid_bounds_cache();
}

RowidRangeOptionPtr rowid_range_for_child_split(const pipeline::LakeSplitContext& split_context,
                                                bool use_prepared_state) {
    return use_prepared_state && is_pre_refinement_coarse_split(split_context)
                   ? trim_coarse_split_by_pruned_range(split_context)
                   : split_context.rowid_range;
}

void disable_prepared_runtime_filter_dependent_cache(const pipeline::ScanSplitContext* split_context) {
    const auto* lake_split_context = dynamic_cast<const pipeline::LakeSplitContext*>(split_context);
    if (lake_split_context == nullptr || lake_split_context->prepared_tablet_read_state == nullptr) {
        return;
    }
    lake_split_context->prepared_tablet_read_state->disable_runtime_filter_dependent_cache();
}

} // namespace

LakeDataSource::LakeDataSource(const LakeDataSourceProvider* provider, const TScanRange& scan_range)
        : _provider(provider),
          _scan_range(scan_range.internal_scan_range),
          _wire_grouped_range_task(scan_range.__isset.grouped_range_task
                                           ? std::make_optional(scan_range.grouped_range_task)
                                           : std::nullopt) {
    _scan_range_status = provider->validate_scan_range(scan_range);
}

LakeDataSource::~LakeDataSource() {
    _reader.reset();
    _predicate_free_pool.clear();
}

std::string LakeDataSource::name() const {
    return "LakeDataSource";
}

static bool has_gin_index(const TabletSchema& tablet_schema) {
    const auto* indexes = tablet_schema.indexes();
    return std::any_of(indexes->begin(), indexes->end(),
                       [](const TabletIndex& index) { return index.index_type() == IndexType::GIN; });
}

Status LakeDataSource::open(RuntimeState* state) {
    RETURN_IF_ERROR(_scan_range_status);
    if (_provider->is_grouped_scan()) {
        RETURN_IF(!state->enable_pipeline_engine(),
                  Status::InvalidArgument("grouped scan requires pipeline execution"));
        RETURN_IF(
                _morsel != nullptr && (_morsel->from_version() != 0 || _morsel->get_split_context() != _split_context),
                Status::InvalidArgument("grouped scan does not support incremental history or mixed split contexts"));
        if (_split_context != nullptr) {
            const auto* child = dynamic_cast<const pipeline::LakeSplitContext*>(_split_context);
            RETURN_IF(!_provider->could_split() || !_provider->could_split_physically() || child == nullptr ||
                              child->rowid_range == nullptr || child->short_key_range != nullptr ||
                              child->prepared_tablet_read_state != nullptr ||
                              child->prepared_segment_read_state != nullptr ||
                              child->rowid_range_source != pipeline::LakeSplitContext::RowidRangeSource::REGULAR,
                      Status::InvalidArgument("grouped scan requires an enabled ordinary physical rowid child"));
        }
    }
    _runtime_state = state;
    if (_needs_reopen) {
        _needs_reopen = false;
        auto runtime_filter_snapshots = capture_runtime_filter_snapshots();
        if (needs_late_runtime_filter_reinit(runtime_filter_snapshots)) {
            if (_lake_late_rf_reinit_counter != nullptr) {
                COUNTER_UPDATE(_lake_late_rf_reinit_counter, 1);
            }
            return reinit_reader_with_late_runtime_filters(state, std::move(runtime_filter_snapshots));
        }
        return reopen_reader(state);
    }
    const TLakeScanNode& thrift_lake_scan_node = _provider->_t_lake_scan_node;
    TupleDescriptor* tuple_desc = state->desc_tbl().get_tuple_descriptor(thrift_lake_scan_node.tuple_id);
    _slots = &tuple_desc->slots();

    if (thrift_lake_scan_node.__isset.vector_search_options) {
        const auto& vector_search_options = thrift_lake_scan_node.vector_search_options;
        _use_vector_index = vector_search_options.enable_use_ann;
        if (_use_vector_index) {
            // use_ivfpq is the deprecated predecessor of refine_distance (both mean "run the refine
            // path"). Honor it too so an older FE that only sets use_ivfpq picks the right path under
            // a rolling upgrade.
            _refine_distance = vector_search_options.refine_distance || vector_search_options.use_ivfpq;
            _vector_distance_column_name = vector_search_options.vector_distance_column_name;
            _vector_slot_id = vector_search_options.vector_slot_id;
            _params.vector_search_option = std::make_shared<VectorSearchOption>();
        }
    }

    _runtime_profile->add_info_string("Table", tuple_desc->table_desc()->name());
    _runtime_profile->add_info_string("Database", tuple_desc->table_desc()->database());
    if (thrift_lake_scan_node.__isset.rollup_name) {
        _runtime_profile->add_info_string("Rollup", thrift_lake_scan_node.rollup_name);
    }
    if (thrift_lake_scan_node.__isset.sql_predicates) {
        _runtime_profile->add_info_string("Predicates", thrift_lake_scan_node.sql_predicates);
    }

    init_counter(state);

    // init column access paths
    if (thrift_lake_scan_node.__isset.column_access_paths) {
        auto path_resolver = make_column_access_path_resolver(state, state->obj_pool());
        for (int i = 0; i < thrift_lake_scan_node.column_access_paths.size(); ++i) {
            auto st = ColumnAccessPath::create(thrift_lake_scan_node.column_access_paths[i], path_resolver);
            if (LIKELY(st.ok())) {
                _column_access_paths.emplace_back(std::move(st.value()));
            } else {
                LOG(WARNING) << "Failed to create column access path: "
                             << thrift_lake_scan_node.column_access_paths[i].type << "index: " << i
                             << ", error: " << st.status();
            }
        }
    }

    // eval const conjuncts
    RETURN_IF_ERROR(ScanConjunctsManager::eval_const_conjuncts(_conjunct_ctxs, &_status));
    DictOptimizeParser::rewrite_descriptor(state, _conjunct_ctxs, thrift_lake_scan_node.dict_string_id_to_int_ids,
                                           &(tuple_desc->decoded_slots()));

    // Runtime-filter snapshot bookkeeping and the reusable-reader key only feed the prepared-split
    // reuse/reopen path. Skip them when that optimization is off so the flag-off open() stays as
    // cheap as the pre-optimization path.
    const bool prepared_split_enabled = _provider->enable_lake_prepared_physical_split_scan();
    RuntimeFilterSnapshots runtime_filter_snapshots;
    if (prepared_split_enabled) {
        runtime_filter_snapshots = capture_runtime_filter_snapshots();
    }
    RETURN_IF_ERROR(rebuild_scan_conjuncts(state));
    RETURN_IF_ERROR(init_tablet_reader(_runtime_state));
    if (_params.enable_gin_filter && _tablet_schema != nullptr && has_gin_index(*_tablet_schema)) {
        _init_gin_counters();
    }
    if (prepared_split_enabled) {
        refresh_reusable_reader_key();
        remember_runtime_filter_snapshots(std::move(runtime_filter_snapshots));
    }
    if (_params.grouped_range_task != nullptr && _split_context == nullptr && !_range_clip_task_counted) {
        COUNTER_UPDATE(ADD_COUNTER(_runtime_profile, "RangeClipTasks", TUnit::UNIT), 1);
        _range_clip_task_counted = true;
    }
    return Status::OK();
}

void LakeDataSource::close(RuntimeState* state) {
    _needs_reopen = false;
    _reusable_reader_key = {};
    _observed_runtime_filter_snapshots.clear();
    if (_reader) {
        // close reader to update statistics before update counters
        _reader->close();
        update_counter(state);
        const auto& stats = _reader->stats();
        _update_scan_audit_counters(stats.raw_rows_read, stats.rows_del_filtered_after_read,
                                    stats.remote_bytes_read_with_prepare(), stats.compressed_bytes_read_local_disk);
    }
    if (_prj_iter) {
        _prj_iter->close();
    }
    if (_reader) {
        _reader.reset();
    }
    _predicate_free_pool.clear();
}

bool LakeDataSource::has_reusable_state() const {
    return !_provider->is_grouped_scan() && _reader != nullptr &&
           _reusable_reader_key.prepared_tablet_read_state != nullptr;
}

bool LakeDataSource::can_reuse_with(pipeline::ScanMorsel& morsel) const {
    if (_provider->is_grouped_scan() || morsel.get_scan_range()->__isset.grouped_range_task ||
        _reusable_reader_key.prepared_tablet_read_state == nullptr) {
        return false;
    }

    const auto* split_context = reusable_child_context(morsel);
    return split_context != nullptr &&
           split_context->prepared_tablet_read_state == _reusable_reader_key.prepared_tablet_read_state;
}

Status LakeDataSource::reuse(RuntimeState* state, pipeline::ScanMorsel* morsel) {
    if (morsel == nullptr || !can_reuse_with(*morsel)) {
        return Status::NotSupported("lake data source reuse is not supported");
    }

    _runtime_state = state;
    _morsel = morsel;
    _split_context = morsel->get_split_context();
    _needs_reopen = true;
    _scan_audit_counters = ScanAuditCounters{};
    return Status::OK();
}

void LakeDataSource::release_for_reuse(RuntimeState* state) {
    _needs_reopen = false;
    if (_reader == nullptr) {
        return;
    }
    // The reused segment iterators stay open across scans; report what this scan read through them.
    _reader->flush_reusable_iterator_io_stats();
    update_counter(state);
    {
        // Kept until reuse(): the chunk source reads them after this release.
        const auto& stats = _reader->stats();
        _update_scan_audit_counters(stats.raw_rows_read, stats.rows_del_filtered_after_read,
                                    stats.remote_bytes_read_with_prepare(), stats.compressed_bytes_read_local_disk);
    }
    _reader->reset_stats();
    _num_rows_read = 0;
    _raw_rows_read = 0;
    _bytes_read = 0;
    _cpu_time_spent_ns = 0;
    _lake_prerefinement_coarse_splits = 0;
    _lake_initial_coarse_splits = 0;
    _lake_refined_splits = 0;
}

Status LakeDataSource::get_next(RuntimeState* state, ChunkPtr* chunk) {
    ASSIGN_OR_RETURN(auto chunk_ptr, RuntimeChunkHelper::new_chunk_pooled_checked(_prj_iter->output_schema(),
                                                                                  _runtime_state->chunk_size()));
    chunk->reset(chunk_ptr);

    do {
        RETURN_IF_ERROR(state->check_mem_limit("read chunk from storage"));
        Status status = _prj_iter->get_next(chunk_ptr);
        // update counter when eof or error
        if (UNLIKELY(!status.ok())) {
            update_realtime_counter(chunk_ptr);
            return status;
        }

        TRY_CATCH_ALLOC_SCOPE_START()

        for (auto slot : _query_slots) {
            size_t column_index = chunk_ptr->schema()->get_field_index_by_name(slot->col_name());
            chunk_ptr->set_slot_id_to_index(slot->id(), column_index);
        }

        if (!_non_pushdown_pred_tree.empty()) {
            SCOPED_TIMER(_expr_filter_timer);
            size_t nrows = chunk_ptr->num_rows();
            _selection.resize(nrows);
            RETURN_IF_ERROR(_non_pushdown_pred_tree.evaluate(chunk_ptr, _selection.data(), 0, nrows));
            size_t after_rows = chunk_ptr->filter(_selection);
            COUNTER_UPDATE(_expr_filter_counter, nrows - after_rows);
            DCHECK_CHUNK(chunk_ptr);
        }
        if (!_not_push_down_conjuncts.empty()) {
            SCOPED_TIMER(_expr_filter_timer);
            size_t before_rows = chunk_ptr->num_rows();
            RETURN_IF_ERROR(ChunkPredicateEvaluator::eval_conjuncts(_not_push_down_conjuncts, chunk_ptr));
            size_t after_rows = chunk_ptr->num_rows();
            DCHECK_CHUNK(chunk_ptr);
            COUNTER_UPDATE(_expr_filter_counter, before_rows - after_rows);
        }
        TRY_CATCH_ALLOC_SCOPE_END()
    } while (chunk_ptr->num_rows() == 0);
    update_realtime_counter(chunk_ptr);
    return Status::OK();
}

Status LakeDataSource::get_tablet(const TInternalScanRange& scan_range) {
    int64_t tablet_id = scan_range.tablet_id;
    int64_t version = strtoul(scan_range.version.c_str(), nullptr, 10);
    auto* tablet_manager = _provider->tablet_manager();
    auto tablet_or = tablet_manager->get_tablet(tablet_id, version);
    if (!tablet_or.ok()) {
        return as_lake_meta_version_status(scan_range, version, tablet_or.status());
    }
    _tablet = std::move(tablet_or).value();
    auto& lake_scan_node = _provider->_t_lake_scan_node;
    if (lake_scan_node.__isset.schema_key) {
        const auto& t_schema_key = lake_scan_node.schema_key;
        TableSchemaKeyPB schema_key_pb;
        schema_key_pb.set_schema_id(t_schema_key.schema_id);
        schema_key_pb.set_db_id(t_schema_key.db_id);
        schema_key_pb.set_table_id(t_schema_key.table_id);
        ASSIGN_OR_RETURN(_tablet_schema,
                         tablet_manager->table_schema_service()->get_schema_for_scan(
                                 schema_key_pb, tablet_id, _runtime_state->query_id(),
                                 _runtime_state->fragment_runtime_state()->fe_addr(), _tablet.metadata()));
    } else {
        // no table schema meta indicates FE has not been upgraded to use fast schema evolution v2,
        // so fallback to the old way to get schema from tablet metadata
        _tablet_schema = _tablet.get_schema();
    }
    return Status::OK();
}

// mapping a slot-column-id to schema-columnid
Status LakeDataSource::init_global_dicts(TabletReaderParams* params) {
    const TLakeScanNode& thrift_lake_scan_node = _provider->_t_lake_scan_node;
    const auto* fragment_dict_state = _runtime_state->fragment_dict_state();
    DCHECK(fragment_dict_state != nullptr);
    const auto& global_dict_map = fragment_dict_state->query_global_dicts();
    auto global_dict = _obj_pool.add(new ColumnIdToGlobalDictMap());
    // mapping column id to storage column ids
    const TupleDescriptor* tuple_desc = _runtime_state->desc_tbl().get_tuple_descriptor(thrift_lake_scan_node.tuple_id);
    for (auto slot : tuple_desc->slots()) {
        if (!slot->is_materialized()) {
            continue;
        }
        auto iter = global_dict_map.find(slot->id());
        if (iter != global_dict_map.end()) {
            auto& dict_map = iter->second.first;
            int32_t index = _tablet_schema->field_index(slot->col_name());
            DCHECK(index >= 0);
            global_dict->emplace(index, const_cast<GlobalDictMap*>(&dict_map));
        }
    }
    params->global_dictmaps = global_dict;
    return Status::OK();
}

Status LakeDataSource::init_unused_output_columns(const std::vector<std::string>& unused_output_columns) {
    for (const auto& col_name : unused_output_columns) {
        int32_t index = _tablet_schema->field_index(col_name);
        if (index < 0 && !is_virtual_column(col_name)) {
            std::stringstream ss;
            ss << "invalid field name: " << col_name;
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        }
        _unused_output_column_ids.insert(index);
    }
    _params.unused_output_column_ids = &_unused_output_column_ids;
    return Status::OK();
}

Status LakeDataSource::init_scanner_columns(std::vector<uint32_t>& scanner_columns,
                                            std::vector<uint32_t>& reader_columns) {
    // The ANN distance slot is filled in after the storage read, so it cannot carry rows. An FE that marks every
    // real column unused when only the distance is output would leave the storage schema empty; keep one real
    // column then.
    auto is_synthetic = [this](const SlotDescriptor* slot) {
        return _use_vector_index && !_refine_distance && slot->id() == _vector_slot_id;
    };
    if (std::any_of(_slots->begin(), _slots->end(), is_synthetic)) {
        int32_t carrier = -1;
        bool has_real_output = false;
        for (auto slot : *_slots) {
            const int32_t index = is_synthetic(slot) ? -1 : _tablet_schema->field_index(slot->col_name());
            if (index < 0) {
                continue;
            }
            if (!_unused_output_column_ids.count(index)) {
                has_real_output = true;
                break;
            }
            carrier = carrier < 0 ? index : std::min(carrier, index);
        }
        if (!has_real_output && carrier >= 0) {
            _unused_output_column_ids.erase(carrier);
        }
    }

    for (auto slot : *_slots) {
        DCHECK(slot->is_materialized());
        int32_t index;
        if (_use_vector_index && !_refine_distance && slot->id() == _vector_slot_id) {
            index = _tablet_schema->num_columns();
            _params.vector_search_option->vector_column_id = index;
            _params.vector_search_option->vector_slot_id = slot->id();
        } else {
            index = _tablet_schema->field_index(slot->col_name());
        }
        if (index < 0) {
            std::stringstream ss;
            ss << "invalid field name: " << slot->col_name();
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        }
        scanner_columns.push_back(index);
        if (!_unused_output_column_ids.count(index)) {
            _query_slots.push_back(slot);
        }
    }
    // Put key columns before non-key columns, as the `MergeIterator` and `AggregateIterator`
    // required.
    std::sort(scanner_columns.begin(), scanner_columns.end());
    if (scanner_columns.empty()) {
        return Status::InternalError("failed to build storage scanner, no materialized slot!");
    }

    // Return columns
    if (_params.skip_aggregation) {
        reader_columns = scanner_columns;
    } else {
        for (size_t i = 0; i < _tablet_schema->num_key_columns(); i++) {
            reader_columns.push_back(i);
        }
        for (auto index : scanner_columns) {
            if (!_tablet_schema->column(index).is_key()) {
                reader_columns.push_back(index);
            }
        }
    }
    // Actually only the key columns need to be sorted by id, here we check all
    // for simplicity.
    DCHECK(std::is_sorted(reader_columns.begin(), reader_columns.end()));
    return Status::OK();
}

void LakeDataSource::decide_chunk_size(bool has_predicate) {
    if (!has_predicate && _read_limit != -1 && _read_limit < _runtime_state->chunk_size()) {
        // Improve for select * from table limit x, x is small
        _params.chunk_size = _read_limit;
    } else {
        _params.chunk_size = _runtime_state->chunk_size();
    }
}

Status LakeDataSource::init_reader_params(const std::vector<OlapScanRange*>& key_ranges) {
    const TLakeScanNode& thrift_lake_scan_node = _provider->_t_lake_scan_node;
    bool skip_aggregation = thrift_lake_scan_node.is_preaggregation;
    auto parser = _obj_pool.add(new OlapPredicateParser(_tablet_schema));
    _params.is_pipeline = true;
    _params.reader_type = READER_QUERY;
    _params.skip_aggregation = skip_aggregation;
    _params.profile = _runtime_profile;
    _params.runtime_state = _runtime_state;
    _params.use_page_cache =
            _runtime_state->use_page_cache() && _scan_range.fill_data_cache && !_scan_range.skip_page_cache;
    _params.lake_io_opts.fill_data_cache = _scan_range.fill_data_cache;
    _params.lake_io_opts.skip_disk_cache = _scan_range.skip_disk_cache;
    // Set on the files themselves: some are opened on other threads (parallel segment loads).
    _params.lake_io_opts.remote_read = query_remote_read_context(_runtime_state);

    if (thrift_lake_scan_node.__isset.sorted_by_keys_per_tablet) {
        _params.sorted_by_keys_per_tablet = thrift_lake_scan_node.sorted_by_keys_per_tablet;
    }

    _params.runtime_range_pruner = RuntimeScanRangePruner(parser, _conjuncts_manager->unarrived_runtime_filters());
    _params.lake_io_opts.cache_file_only = _runtime_state->query_options().__isset.enable_cache_select &&
                                           _runtime_state->query_options().enable_cache_select &&
                                           config::lake_cache_select_in_physical_way;
    _params.splitted_scan_rows = _provider->get_splitted_scan_rows();
    _params.scan_dop = _provider->get_scan_dop();
    _params.enable_prepared_physical_split_scan = _provider->enable_lake_prepared_physical_split_scan();

    if (thrift_lake_scan_node.__isset.enable_prune_column_after_index_filter) {
        _params.prune_column_after_index_filter = thrift_lake_scan_node.enable_prune_column_after_index_filter;
    }
    if (thrift_lake_scan_node.__isset.enable_gin_filter) {
        _params.enable_gin_filter = thrift_lake_scan_node.enable_gin_filter;
    }
    if (thrift_lake_scan_node.__isset.sample_options) {
        _params.sample_options = thrift_lake_scan_node.sample_options;
    }

    _params.use_vector_index = _use_vector_index;
    if (_use_vector_index) {
        const auto& vector_options = thrift_lake_scan_node.vector_search_options;
        _params.vector_search_option->vector_distance_column_name = _vector_distance_column_name;
        _params.vector_search_option->k = vector_options.vector_limit_k;
        for (const std::string& str : vector_options.query_vector) {
            // std::stof throws std::out_of_range / std::invalid_argument on a value that overflows
            // float or is not a number, and the throw is uncaught here, so a query vector element the
            // planner produced from a wrong-typed or out-of-range literal (e.g. 1e308, which exceeds
            // FLT_MAX) aborts the BE. Parse without throwing and reject the query cleanly instead.
            StringParser::ParseResult parse_result;
            float value = StringParser::string_to_float<float>(str.data(), str.size(), &parse_result);
            if (parse_result != StringParser::PARSE_SUCCESS) {
                return Status::InvalidArgument(
                        fmt::format("invalid query vector element for vector search: '{}'", str));
            }
            _params.vector_search_option->query_vector.push_back(value);
        }
        if (_runtime_state->query_options().__isset.ann_params) {
            _params.vector_search_option->query_params = _runtime_state->query_options().ann_params;
        }
        _params.vector_search_option->vector_range = vector_options.vector_range;
        _params.vector_search_option->has_vector_range = vector_options.__isset.has_vector_range
                                                                 ? vector_options.has_vector_range
                                                                 : vector_options.vector_range >= 0;
        _params.vector_search_option->result_order = vector_options.result_order;
        _params.vector_search_option->refine_distance = _refine_distance;
        _params.vector_search_option->k_factor = _runtime_state->query_options().k_factor;
        _params.vector_search_option->pq_refine_factor = _runtime_state->query_options().pq_refine_factor;
    }

    ASSIGN_OR_RETURN(auto pred_tree, _conjuncts_manager->get_predicate_tree(parser, _predicate_free_pool));
    _params.enable_join_runtime_filter_pushdown = _runtime_state->enable_join_runtime_filter_pushdown();
    if (_params.enable_join_runtime_filter_pushdown) {
        ASSIGN_OR_RETURN(_params.runtime_filter_preds,
                         _conjuncts_manager->get_runtime_filter_predicates(&_obj_pool, parser));
    }
    decide_chunk_size(!pred_tree.empty());
    _has_any_predicate = !pred_tree.empty();

    PredicateAndNode pushdown_pred_root;
    PredicateAndNode non_pushdown_pred_root;
    pred_tree.root().partition_copy([parser](const auto& node) { return parser->can_pushdown(node); },
                                    &pushdown_pred_root, &non_pushdown_pred_root);
    _params.pred_tree = PredicateTree::create(std::move(pushdown_pred_root));
    _non_pushdown_pred_tree = PredicateTree::create(std::move(non_pushdown_pred_root));

    // The FE marks a column unused when only pushed-down conjuncts read it, but normalizing a conjunct can
    // fold it away without a column predicate (`c NOT IN (.., NULL)` under OR never holds, so the OR drops it).
    // Such a column is neither filtered on nor output, and the segment iterator's late-materialization layout
    // has no place for it, so output it instead.
    const auto& pushdown_cids = _params.pred_tree.column_ids();
    std::erase_if(_unused_output_column_ids, [&](uint32_t cid) { return !pushdown_cids.contains(cid); });

    for (const auto& cid : _non_pushdown_pred_tree.column_ids()) {
        _unused_output_column_ids.erase(cid);
    }

    // The delete filter evaluates these on the outgoing chunk, so they must survive into the output schema.
    // An empty unused set makes every erase a no-op, so skip walking the rowset metadata entirely.
    if (!_unused_output_column_ids.empty()) {
        std::set<ColumnId> delete_pred_cids;
        RETURN_IF_ERROR(lake::delete_predicate_column_ids(*_tablet.metadata(), *_tablet_schema, &delete_pred_cids));
        for (ColumnId cid : delete_pred_cids) {
            _unused_output_column_ids.erase(cid);
        }
    }

    std::vector<ExprContext*> not_pushdown_conjuncts;
    _conjuncts_manager->get_not_push_down_conjuncts(&not_pushdown_conjuncts);
    std::unordered_set<SlotId> conjuncts_slot_ids;
    for (auto* expr : not_pushdown_conjuncts) {
        expr->root()->for_each_slot_id([&conjuncts_slot_ids](SlotId id) { conjuncts_slot_ids.insert(id); });
    }
    for (auto& slot : *_slots) {
        if (conjuncts_slot_ids.contains(slot->id())) {
            int32_t fid = _tablet_schema->field_index(slot->col_name());
            _unused_output_column_ids.erase(fid);
        }
    }

    {
        GlobalDictPredicatesRewriter not_pushdown_predicate_rewriter(*_params.global_dictmaps);
        RETURN_IF_ERROR(not_pushdown_predicate_rewriter.rewrite_predicate(&_obj_pool, _non_pushdown_pred_tree));
    }

    // A predicate evaluated above the segment iterator means the iterator cannot fold it into the ANN
    // candidate. Preserve that fact so the vector filter resolver can apply the configured underfill
    // fallback policy. Two sources: (1) this scan's own non-pushdown conjuncts; (2) a row-filtering
    // operator placed ABOVE this scan in the execution tree. ConnectorScanNode forwards the latter signal
    // to the provider during setup; providers constructed directly keep the default false value.
    _params.has_predicate_above_iterator = !not_pushdown_conjuncts.empty() || !_non_pushdown_pred_tree.empty() ||
                                           _provider->is_filtered_above_iterator();

    // Range
    for (const auto& key_range : key_ranges) {
        if (key_range->begin_scan_range.size() == 1 && key_range->begin_scan_range.get_value(0) == NEGATIVE_INFINITY) {
            continue;
        }

        _params.range = key_range->begin_include ? TabletReaderParams::RangeStartOperation::GE
                                                 : TabletReaderParams::RangeStartOperation::GT;
        _params.end_range = key_range->end_include ? TabletReaderParams::RangeEndOperation::LE
                                                   : TabletReaderParams::RangeEndOperation::LT;

        _params.start_key.push_back(key_range->begin_scan_range);
        _params.end_key.push_back(key_range->end_scan_range);
    }

    return Status::OK();
}

Status LakeDataSource::init_tablet_reader(RuntimeState* runtime_state, bool use_prepared_state) {
    const TLakeScanNode& thrift_lake_scan_node = _provider->_t_lake_scan_node;
    // output columns of `this` OlapScanner, i.e, the final output columns of `get_chunk`.
    std::vector<uint32_t> scanner_columns;
    // columns fetched from |_reader|.
    std::vector<uint32_t> reader_columns;

    RETURN_IF_ERROR(get_tablet(_scan_range));
    if (_wire_grouped_range_task.has_value()) {
        // Validate the captured source schema before GLM/access-path/virtual-column augmentation.
        ASSIGN_OR_RETURN(auto task, decode_range_group_task(*_wire_grouped_range_task));
        RETURN_IF_ERROR(validate_range_group_schema(*task, *_tablet_schema));
        _params.grouped_range_task = std::move(task);
    }

    bool enable_glm = thrift_lake_scan_node.__isset.enable_global_late_materialization &&
                      thrift_lake_scan_node.enable_global_late_materialization;
    LakeScanLazyMaterializationContext* glm_ctx = nullptr;
    if (enable_glm) {
        auto* glm_mgr = runtime_state->query_runtime_state()->global_late_materialization_ctx_mgr();
        auto* obj_pool = runtime_state->query_runtime_state()->object_pool();
        auto creator = [&]() {
            auto* ctx = obj_pool->add(new LakeScanLazyMaterializationContext());
            return ctx;
        };
        glm_ctx = (LakeScanLazyMaterializationContext*)glm_mgr->get_or_create_ctx(_provider->_plan_node_id, creator);
        glm_ctx->set_scan_node(thrift_lake_scan_node);
    }

    RETURN_IF_ERROR(_extend_schema_by_access_paths());
    ASSIGN_OR_RETURN(_tablet_schema, extend_schema_by_virtual_columns(_tablet_schema, *_slots));
    RETURN_IF_ERROR(init_global_dicts(&_params));
    // init_global_dicts intersects the FE-level dict map with this scan's
    // materialized tablet schema, so the resulting size counts columns that
    // will actually flow through the encoded path on this scan instance.
    if (_params.global_dictmaps != nullptr && !_params.global_dictmaps->empty() && _runtime_profile != nullptr) {
        _runtime_profile->add_info_string("GlobalDictOptApplied", "true");
        _runtime_profile->add_info_string("GlobalDictAppliedSlots", std::to_string(_params.global_dictmaps->size()));
    }
    RETURN_IF_ERROR(init_unused_output_columns(thrift_lake_scan_node.unused_output_column_name));
    RETURN_IF_ERROR(init_reader_params(_scanner_ranges));
    if (glm_ctx != nullptr) {
        int64_t version = strtoul(_scan_range.version.c_str(), nullptr, 10);
        glm_ctx->capture_rowsets(_scan_range.tablet_id, version, _morsel->rowsets(),
                                 LakeScanCacheOptions{.use_page_cache = _params.use_page_cache,
                                                      .fill_data_cache = _params.lake_io_opts.fill_data_cache,
                                                      .fill_metadata_cache = _params.lake_io_opts.fill_metadata_cache,
                                                      .skip_disk_cache = _params.lake_io_opts.skip_disk_cache});
    }

    // Setup SST warmup callback for CACHE SELECT on PK tables
    if (_params.lake_io_opts.cache_file_only && _slots != nullptr &&
        has_all_pk_columns_selected(_tablet_schema.get(), *_slots)) {
        auto metadata = _tablet.metadata();
        auto* tablet_mgr = _provider->tablet_manager();
        _params.lake_io_opts.sst_warmup_done = std::make_shared<std::atomic<bool>>(false);
        _params.lake_io_opts.sst_warmup_fn = [metadata, tablet_mgr]() -> Status {
            return warmup_pk_index_sst_files(metadata.get(), tablet_mgr);
        };
    }

    RETURN_IF_ERROR(init_scanner_columns(scanner_columns, reader_columns));

    if (_split_context != nullptr) {
        auto split_context = down_cast<const pipeline::LakeSplitContext*>(_split_context);
        apply_child_split_context(*split_context, use_prepared_state);
    }
    starrocks::Schema child_schema = ChunkHelper::convert_schema(_tablet_schema, reader_columns);
    RETURN_IF_ERROR(init_column_access_paths(&child_schema));
    // will modify schema field, need to copy schema
    RETURN_IF_ERROR(prune_schema_by_access_paths(&child_schema));

    // need to split
    bool need_split = _provider->could_split() && _split_context == nullptr;
    if (need_split) {
        // used to construct a new morsel
        _params.plan_node_id = _morsel->get_plan_node_id();
        _params.scan_range = _morsel->get_scan_range();
    }
    ASSIGN_OR_RETURN(_reader,
                     _tablet.new_reader(std::move(child_schema), need_split, _provider->could_split_physically(),
                                        _morsel->rowsets(), _tablet_schema));
    if (reader_columns.size() == scanner_columns.size()) {
        _prj_iter = _reader;
    } else {
        starrocks::Schema output_schema = ChunkHelper::convert_schema(_tablet_schema, scanner_columns);
        _prj_iter = new_projection_iterator(output_schema, _reader);
    }

    if (!_not_push_down_conjuncts.empty() || !_non_pushdown_pred_tree.empty()) {
        if (_expr_filter_timer == nullptr) {
            _expr_filter_timer = ADD_TIMER(_runtime_profile, "ExprFilterTime");
        }
        if (_expr_filter_counter == nullptr) {
            _expr_filter_counter = ADD_COUNTER(_runtime_profile, "ExprFilterRows", TUnit::UNIT);
        }

        if (_non_pushdown_predicates_counter == nullptr) {
            _non_pushdown_predicates_counter = ADD_COUNTER_SKIP_MERGE(_runtime_profile, "NonPushdownPredicates",
                                                                      TUnit::UNIT, TCounterMergeType::SKIP_ALL);
        }
        COUNTER_SET(_non_pushdown_predicates_counter,
                    static_cast<int64_t>(_not_push_down_conjuncts.size() + _non_pushdown_pred_tree.size()));
        if (runtime_state->fragment_runtime_state()->pred_tree_params().enable_show_in_profile) {
            _runtime_profile->add_info_string(
                    "NonPushdownPredicateTree",
                    _non_pushdown_pred_tree.visit([](const auto& node) { return node.debug_string(); }));
        }
    }

    DCHECK(_params.global_dictmaps != nullptr);
    RETURN_IF_ERROR(_prj_iter->init_encoded_schema(*_params.global_dictmaps));
    RETURN_IF_ERROR(_prj_iter->init_output_schema(*_params.unused_output_column_ids));
    _reader->set_is_asc_hint(_provider->is_asc_hint());

    RETURN_IF_ERROR(_reader->prepare());
    RETURN_IF_ERROR(_reader->open(_params));
    return Status::OK();
}

Status LakeDataSource::reopen_reader(RuntimeState* /*state*/) {
    if (_reader == nullptr || _prj_iter == nullptr) {
        return Status::InternalError("lake data source cannot reuse before reader is initialized");
    }
    const auto* split_context = dynamic_cast<const pipeline::LakeSplitContext*>(_split_context);
    if (split_context == nullptr || !split_context->is_prepared_physical_split()) {
        return Status::NotSupported("lake data source reuse requires a prepared physical split");
    }

    apply_child_split_context(*split_context, true /* use_prepared_state */);

    RETURN_IF_ERROR(_reader->open(_params));
    refresh_reusable_reader_key();
    return Status::OK();
}

void LakeDataSource::apply_child_split_context(const pipeline::LakeSplitContext& split_context,
                                               bool use_prepared_state) {
    // This shares immutable segment objects, not predicates or prepared row-range caches. It remains
    // valid when late runtime filters rebuild a CLASSIC reader's query-specific iterators.
    _params.classic_tablet_read_state = split_context.classic_tablet_read_state;
    if (is_pre_refinement_coarse_split(split_context)) {
        ++_lake_prerefinement_coarse_splits;
    } else if (is_initial_coarse_split(split_context)) {
        ++_lake_initial_coarse_splits;
    } else if (split_context.rowid_range_source == pipeline::LakeSplitContext::RowidRangeSource::REFINED) {
        ++_lake_refined_splits;
    }
    _params.refine_initial_coarse_split_and_append_refined_tasks = false;
    if (_provider->could_split_physically()) {
        _params.rowid_range_option = rowid_range_for_child_split(split_context, use_prepared_state);
        _params.short_key_ranges_option = nullptr;
        const bool use_prepared_segment_read =
                use_prepared_state && can_reuse_prepared_segment_for_child_split(split_context);
        if (!use_prepared_segment_read) {
            _params.prepared_tablet_read_state = nullptr;
            _params.prepared_segment_read_state = nullptr;
            _params.prepared_rowset_index = 0;
            _params.prepared_segment_index = 0;
        } else {
            _params.prepared_tablet_read_state = split_context.prepared_tablet_read_state;
            _params.prepared_segment_read_state = split_context.prepared_segment_read_state;
            _params.prepared_rowset_index = split_context.rowset_index;
            _params.prepared_segment_index = split_context.segment_index;
        }
        _params.refine_initial_coarse_split_and_append_refined_tasks =
                use_prepared_segment_read && is_initial_coarse_split(split_context);
    } else {
        _params.rowid_range_option = nullptr;
        _params.short_key_ranges_option = split_context.short_key_range;
        _params.prepared_tablet_read_state = nullptr;
        _params.prepared_segment_read_state = nullptr;
        _params.prepared_rowset_index = 0;
        _params.prepared_segment_index = 0;
    }
}

LakeDataSource::RuntimeFilterSnapshots LakeDataSource::capture_runtime_filter_snapshots() const {
    RuntimeFilterSnapshots snapshots;
    if (_runtime_filters == nullptr || _runtime_filters->size() == 0) {
        return snapshots;
    }

    for (const auto& [filter_id, desc] : _runtime_filters->descriptors()) {
        if (desc == nullptr) {
            snapshots.emplace(filter_id, RuntimeFilterSnapshot{});
            continue;
        }
        const auto* rf = desc->runtime_filter(runtime_membership_filter_eval_context.driver_sequence);
        snapshots.emplace(filter_id, RuntimeFilterSnapshot{true, desc->is_stream_build_filter(), rf != nullptr,
                                                           rf != nullptr ? rf->rf_version() : 0});
    }
    return snapshots;
}

void LakeDataSource::remember_runtime_filter_snapshots(RuntimeFilterSnapshots snapshots) {
    _observed_runtime_filter_snapshots = std::move(snapshots);
}

bool LakeDataSource::needs_late_runtime_filter_reinit(const RuntimeFilterSnapshots& current_snapshots) const {
    if (current_snapshots.empty()) {
        return std::any_of(_observed_runtime_filter_snapshots.begin(), _observed_runtime_filter_snapshots.end(),
                           [](const auto& entry) { return !entry.second.stream_build; });
    }

    for (const auto& [filter_id, current] : current_snapshots) {
        if (!current.has_descriptor) {
            return true;
        }
        auto it = _observed_runtime_filter_snapshots.find(filter_id);
        if (it == _observed_runtime_filter_snapshots.end()) {
            if (current.stream_build) {
                continue;
            }
            return true;
        }
        if (it->second.has_descriptor != current.has_descriptor || it->second.stream_build != current.stream_build) {
            return true;
        }
        if (current.stream_build) {
            continue;
        }
        if (it->second.arrived != current.arrived || (current.arrived && current.version > it->second.version)) {
            return true;
        }
    }
    for (const auto& [filter_id, snapshot] : _observed_runtime_filter_snapshots) {
        if (!snapshot.stream_build && current_snapshots.find(filter_id) == current_snapshots.end()) {
            return true;
        }
    }
    return false;
}

Status LakeDataSource::rebuild_scan_conjuncts(RuntimeState* state) {
    const TLakeScanNode& thrift_lake_scan_node = _provider->_t_lake_scan_node;
    TupleDescriptor* tuple_desc = state->desc_tbl().get_tuple_descriptor(thrift_lake_scan_node.tuple_id);
    if (tuple_desc == nullptr) {
        return Status::InternalError("failed to get tuple descriptor for LakeDataSource");
    }
    _slots = &tuple_desc->slots();
    _key_ranges.clear();
    _scanner_ranges.clear();

    const TQueryOptions& query_options = state->query_options();
    int32_t max_scan_key_num;
    if (query_options.__isset.max_scan_key_num && query_options.max_scan_key_num > 0) {
        max_scan_key_num = query_options.max_scan_key_num;
    } else {
        max_scan_key_num = config::max_scan_key_num;
    }
    bool enable_column_expr_predicate = false;
    if (thrift_lake_scan_node.__isset.enable_column_expr_predicate) {
        enable_column_expr_predicate = thrift_lake_scan_node.enable_column_expr_predicate;
    }

    ScanConjunctsManagerOptions opts;
    opts.conjunct_ctxs_ptr = &_conjunct_ctxs;
    opts.tuple_desc = tuple_desc;
    opts.obj_pool = &_obj_pool;
    opts.key_column_names = &thrift_lake_scan_node.sort_key_column_names;
    opts.runtime_filters = _runtime_filters;
    opts.runtime_state = state;
    opts.scan_keys_unlimited = true;
    opts.max_scan_key_num = max_scan_key_num;
    opts.enable_column_expr_predicate = enable_column_expr_predicate;
    opts.pred_tree_params = state->fragment_runtime_state()->pred_tree_params();
    opts.driver_sequence = runtime_membership_filter_eval_context.driver_sequence;

    _conjuncts_manager = std::make_unique<ScanConjunctsManager>(opts);
    RETURN_IF_ERROR(_conjuncts_manager->parse_conjuncts());
    return build_scan_range(state);
}

void LakeDataSource::reset_reader_before_runtime_filter_reinit(RuntimeState* state) {
    if (_prj_iter != nullptr && _prj_iter.get() != _reader.get()) {
        _prj_iter->close();
    } else if (_reader != nullptr) {
        _reader->close();
    }
    if (_reader != nullptr) {
        update_counter(state);
    }
    _prj_iter.reset();
    if (_reader != nullptr) {
        _reader.reset();
    }

    _params = TabletReaderParams{};
    if (_use_vector_index) {
        _params.vector_search_option = std::make_shared<VectorSearchOption>();
    }
    _tablet_schema.reset();
    _reusable_reader_key = {};
    _observed_runtime_filter_snapshots.clear();
    _query_slots.clear();
    _unused_output_column_ids.clear();
    _not_push_down_conjuncts.clear();
    _non_pushdown_pred_tree = PredicateTree();
    _conjuncts_manager.reset();
    _predicate_free_pool.clear();
}

Status LakeDataSource::reinit_reader_with_late_runtime_filters(RuntimeState* state,
                                                               RuntimeFilterSnapshots runtime_filter_snapshots) {
    disable_prepared_runtime_filter_dependent_cache(_split_context);
    reset_reader_before_runtime_filter_reinit(state);
    RETURN_IF_ERROR(rebuild_scan_conjuncts(state));
    RETURN_IF_ERROR(init_tablet_reader(state, false /* use_prepared_state */));
    remember_runtime_filter_snapshots(std::move(runtime_filter_snapshots));
    return Status::OK();
}

void LakeDataSource::refresh_reusable_reader_key() {
    _reusable_reader_key = {};
    if (_morsel == nullptr) {
        return;
    }

    const auto* split_context = reusable_child_context(*_morsel);
    if (split_context == nullptr) {
        return;
    }

    _reusable_reader_key.prepared_tablet_read_state = split_context->prepared_tablet_read_state;
}

const pipeline::LakeSplitContext* LakeDataSource::reusable_child_context(pipeline::ScanMorsel& morsel) const {
    if (morsel.from_version() != 0) {
        return nullptr;
    }

    const auto* split_context = dynamic_cast<const pipeline::LakeSplitContext*>(morsel.get_split_context());
    if (split_context == nullptr || !split_context->is_prepared_physical_split()) {
        return nullptr;
    }
    if (split_context->rowid_range_source != pipeline::LakeSplitContext::RowidRangeSource::REFINED) {
        return nullptr;
    }
    return split_context;
}

// Inherit default value from JSON parent column for extended subcolumn.
// This method extracts the default value of a JSON subfield based on the access path
// and sets it to the column if extraction succeeds.
void LakeDataSource::_inherit_default_value_from_json(TabletColumn* column, const TabletColumn& root_column,
                                                      const ColumnAccessPath* path) {
    if (!root_column.has_default_value() || root_column.type() != TYPE_JSON) {
        return;
    }

    const std::string& json_default = root_column.default_value();
    auto json_value_or = JsonValue::parse_json_or_string(Slice(json_default));
    if (!json_value_or.ok()) {
        LOG(WARNING) << "Failed to parse JSON default value: " << json_value_or.status();
        return;
    }

    // Extract the sub path from linear path, e.g. "profile.level" -> "$.level"
    const std::string& linear = path->linear_path();
    const std::string& parent = path->path();
    std::string json_path_str;
    if (linear.size() > parent.size() && linear.compare(0, parent.size(), parent) == 0) {
        // linear = "profile.level", parent = "profile" -> sub = ".level" -> "$level"
        json_path_str = "$" + linear.substr(parent.size());
    } else {
        json_path_str = "$";
    }

    auto json_path_or = JsonPath::parse(Slice(json_path_str));
    if (!json_path_or.ok()) {
        LOG(WARNING) << "Failed to parse JSON path: " << json_path_str;
        return;
    }

    vpack::Builder builder;
    vpack::Slice extracted = JsonPath::extract(&json_value_or.value(), json_path_or.value(), &builder);
    if (extracted.isNone() || extracted.isNull()) {
        return;
    }

    const LogicalType value_type = column->type();
    std::string default_value_str;

    if (value_type == TYPE_VARCHAR || value_type == TYPE_CHAR) {
        if (extracted.isString()) {
            default_value_str = extracted.copyString();
        } else {
            vpack::Options options = vpack::Options::Defaults;
            options.singleLinePrettyPrint = true;
            default_value_str = extracted.toJson(&options);
        }
        column->set_default_value(default_value_str);
        return;
    }

    if (value_type == TYPE_BOOLEAN) {
        if (extracted.isString()) {
            vpack::ValueLength len;
            const char* str = extracted.getStringUnchecked(len);
            StringParser::ParseResult parse_result;
            auto as_int = StringParser::string_to_int<int32_t>(str, len, &parse_result);
            if (parse_result == StringParser::PARSE_SUCCESS) {
                default_value_str = (as_int != 0) ? "1" : "0";
            } else {
                bool b = StringParser::string_to_bool(str, len, &parse_result);
                if (parse_result != StringParser::PARSE_SUCCESS) {
                    return;
                }
                default_value_str = b ? "1" : "0";
            }
        } else if (extracted.isBool()) {
            default_value_str = extracted.getBool() ? "1" : "0";
        } else if (extracted.isNumber()) {
            vpack::Options options = vpack::Options::Defaults;
            options.singleLinePrettyPrint = true;
            default_value_str = extracted.toJson(&options);
        } else {
            return;
        }
        column->set_default_value(default_value_str);
        return;
    }

    if (extracted.isString()) {
        default_value_str = extracted.copyString();
    } else if (extracted.isBool()) {
        default_value_str = extracted.getBool() ? "1" : "0";
    } else if (extracted.isNumber()) {
        vpack::Options options = vpack::Options::Defaults;
        options.singleLinePrettyPrint = true;
        default_value_str = extracted.toJson(&options);
    } else {
        return;
    }

    column->set_default_value(default_value_str);
}

// Extend the schema fields based on the column access paths.
// This ensures that only the necessary subfields required by the query are retained in the schema.
Status LakeDataSource::_extend_schema_by_access_paths() {
    auto& access_paths = _column_access_paths;
    bool need_extend =
            std::any_of(access_paths.begin(), access_paths.end(), [](auto& path) { return path->is_extended(); });
    if (!need_extend) {
        return {};
    }

    TabletSchemaSPtr tmp_schema = TabletSchema::copy(*_tablet_schema);
    int field_number = _provider->next_uniq_id();
    for (auto& path : access_paths) {
        if (!path->is_extended()) {
            continue;
        }
        int root_column_index = _tablet_schema->field_index(path->path());
        RETURN_IF(root_column_index < 0, Status::RuntimeError("unknown access path: " + path->path()));

        LogicalType value_type = path->value_type().type;
        TabletColumn column;
        column.set_name(path->linear_path());
        column.set_unique_id(++field_number);
        column.set_type(value_type);
        column.set_length(path->value_type().len);
        column.set_is_nullable(true);
        int32_t root_uid = _tablet_schema->column(static_cast<size_t>(root_column_index)).unique_id();
        column.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), root_uid));

        // Inherit default value from parent column if exists
        const auto& root_column = _tablet_schema->column(static_cast<size_t>(root_column_index));
        _inherit_default_value_from_json(&column, root_column, path.get());

        // For UNIQUE/AGG tables the synthetic subcolumn is a value column, so the merge needs an
        // aggregation for it, and REPLACE is the only one that means the same thing on a subfield as
        // on the JSON it was cut from: the newest row wins whatever it holds. Every UNIQUE value
        // column carries it. It is not a guess about the rest -- FE (JsonPathRewriteRule) declines to
        // build an extended column over any other aggregation, because none of them can be executed
        // one column at a time: REPLACE_IF_NOT_NULL has to tell "the JSON is NULL" apart from "the
        // JSON has no such key", and both reach this column as the same NULL. Refusing here instead
        // is not an option -- the slot FE already planned for would have no field to bind to, and the
        // scan fails with "invalid field name".
        auto keys_type = _tablet_schema->keys_type();
        if (keys_type == KeysType::UNIQUE_KEYS || keys_type == KeysType::AGG_KEYS) {
            column.set_aggregation(StorageAggregateType::STORAGE_AGGREGATE_REPLACE);
        }

        tmp_schema->append_column(column);
        VLOG(2) << "extend the access path column: " << path->linear_path();
    }
    _tablet_schema = tmp_schema;
    return {};
}

Status LakeDataSource::init_column_access_paths(Schema* schema) {
    // column access paths
    int64_t leaf_size = 0;
    std::vector<ColumnAccessPathPtr> new_one;
    for (const auto& path : _column_access_paths) {
        auto& root = path->path();
        int32_t index = _tablet_schema->field_index(root);
        auto field = schema->get_field_by_name(root);
        if (index >= 0 && field != nullptr) {
            auto res = path->convert_by_index(field.get(), index);
            // read whole data, doesn't effect query
            if (LIKELY(res.ok())) {
                new_one.emplace_back(std::move(res.value()));
                leaf_size += path->leaf_size();
            } else {
                LOG(WARNING) << "failed to convert column access path: " << res.status();
            }
        } else if (!path->is_extended()) {
            // The root of an extended path is in the schema only when the query reads the root column itself as well;
            // the extended paths are kept below. Logging each of them for every tablet wrote 100K lines per query.
            LOG(WARNING) << "failed to find column in schema: " << root;
        }
    }
    // Preserve access paths referenced by extended columns even if not selected by pushdown
    {
        std::unordered_set<const ColumnAccessPath*> kept;
        kept.reserve(new_one.size());
        for (const auto& p : new_one) kept.insert(p.get());

        for (size_t i = 0; i < _tablet_schema->num_columns(); ++i) {
            const auto& col = _tablet_schema->column(i);
            if (!col.is_extended() || col.extended_info() == nullptr || col.extended_info()->access_path == nullptr) {
                continue;
            }
            const ColumnAccessPath* needed = col.extended_info()->access_path;
            if (kept.find(needed) != kept.end()) continue;
            for (auto& owned : _column_access_paths) {
                if (owned.get() == needed) {
                    new_one.emplace_back(std::move(owned));
                    kept.insert(needed);
                    break;
                }
            }
        }
    }
    _column_access_paths = std::move(new_one);
    _params.column_access_paths = &_column_access_paths;

    // update counter
    COUNTER_SET(_pushdown_access_paths_counter, leaf_size);
    return Status::OK();
}

Status prune_field_by_access_paths(Field* field, ColumnAccessPath* path) {
    if (path->children().size() < 1) {
        return Status::OK();
    }
    if (field->type()->type() == LogicalType::TYPE_ARRAY) {
        DCHECK_EQ(path->children().size(), 1);
        DCHECK_EQ(field->sub_fields().size(), 1);
        RETURN_IF_ERROR(prune_field_by_access_paths(&field->sub_fields()[0], path->children()[0].get()));
    } else if (field->type()->type() == LogicalType::TYPE_MAP) {
        DCHECK_EQ(path->children().size(), 1);
        auto child_path = path->children()[0].get();
        if (child_path->is_index() || child_path->is_all()) {
            DCHECK_EQ(field->sub_fields().size(), 2);
            RETURN_IF_ERROR(prune_field_by_access_paths(&field->sub_fields()[1], child_path));
        } else {
            return Status::OK();
        }
    } else if (field->type()->type() == LogicalType::TYPE_STRUCT) {
        std::unordered_map<std::string_view, ColumnAccessPath*> path_index;
        for (auto& child_path : path->children()) {
            path_index[child_path->path()] = child_path.get();
        }

        std::vector<Field> new_fields;
        for (auto& child_fields : field->sub_fields()) {
            auto iter = path_index.find(child_fields.name());
            if (iter != path_index.end()) {
                auto child_path = iter->second;
                RETURN_IF_ERROR(prune_field_by_access_paths(&child_fields, child_path));
                new_fields.emplace_back(child_fields);
            }
        }

        field->set_sub_fields(new_fields);
    }
    return Status::OK();
}

Status LakeDataSource::prune_schema_by_access_paths(Schema* schema) {
    if (_column_access_paths.empty()) {
        return Status::OK();
    }

    // schema
    for (auto& path : _column_access_paths) {
        if (path->is_from_predicate()) {
            continue;
        }
        auto& root = path->path();
        auto field = schema->get_field_by_name(root);
        if (field == nullptr) {
            // The root of an extended path is in the schema only when the query reads the root column itself as well.
            LOG_IF(WARNING, !path->is_extended()) << "failed to find column in schema: " << root;
            continue;
        }
        // field maybe modified, so we need to deep copy
        auto new_field = std::make_shared<Field>(*field);
        schema->set_field_by_name(new_field, root);
        RETURN_IF_ERROR(prune_field_by_access_paths(new_field.get(), path.get()));
    }

    return Status::OK();
}

bool has_all_pk_columns_selected(const TabletSchema* tablet_schema, const std::vector<SlotDescriptor*>& slots) {
    if (tablet_schema == nullptr) {
        return false;
    }
    if (tablet_schema->keys_type() != KeysType::PRIMARY_KEYS) {
        return false;
    }
    size_t num_key_columns = tablet_schema->num_key_columns();
    if (num_key_columns == 0) {
        return false;
    }
    std::unordered_set<std::string_view> slot_names;
    slot_names.reserve(slots.size());
    for (const auto* slot : slots) {
        slot_names.emplace(slot->col_name());
    }
    for (size_t i = 0; i < num_key_columns; i++) {
        if (!slot_names.contains(tablet_schema->column(i).name())) {
            return false;
        }
    }
    return true;
}

Status warmup_pk_index_sst_files(const TabletMetadataPB* metadata, lake::TabletManager* tablet_mgr) {
#ifndef USE_STAROS
    return Status::OK();
#else
    if (metadata == nullptr) {
        return Status::OK();
    }

    // Check if the table is a PK table with cloud-native persistent index
    if (!metadata->enable_persistent_index() ||
        metadata->persistent_index_type() != PersistentIndexTypePB::CLOUD_NATIVE) {
        return Status::OK();
    }

    if (!metadata->has_sstable_meta() || metadata->sstable_meta().sstables_size() == 0) {
        return Status::OK();
    }

    int64_t tablet_id = metadata->id();
    size_t buf_size = config::starlet_fs_stream_buffer_size_bytes;
    if (buf_size <= 0) {
        buf_size = 1048576; // 1MB
    }

    const auto& sstable_meta = metadata->sstable_meta();
    VLOG(2) << "Warmup PK index SST files: tablet_id=" << tablet_id << " sst_count=" << sstable_meta.sstables_size();
    for (const auto& sstable_pb : sstable_meta.sstables()) {
        std::string sst_path = tablet_mgr->sst_location(tablet_id, sstable_pb.filename());
        RandomAccessFileOptions opts;
        if (!sstable_pb.encryption_meta().empty()) {
            ASSIGN_OR_RETURN(auto info, KeyCache::instance().unwrap_encryption_meta(sstable_pb.encryption_meta()));
            opts.encryption_info = std::move(info);
        }
        ASSIGN_OR_RETURN(auto rf, fs::new_random_access_file(opts, sst_path));
        int64_t file_size = sstable_pb.filesize();
        if (file_size <= 0) {
            ASSIGN_OR_RETURN(file_size, rf->get_size());
        }
        for (int64_t offset = 0; offset < file_size;) {
            int64_t cur_size = std::min(static_cast<int64_t>(buf_size), file_size - offset);
            RETURN_IF_ERROR(rf->touch_cache(offset, cur_size));
            offset += cur_size;
        }
    }

    return Status::OK();
#endif // USE_STAROS
}

Status LakeDataSource::build_scan_range(RuntimeState* state) {
    // Get key_ranges and not_push_down_conjuncts from _conjuncts_manager.
    RETURN_IF_ERROR(_conjuncts_manager->get_key_ranges(&_key_ranges));
    _conjuncts_manager->get_not_push_down_conjuncts(&_not_push_down_conjuncts);
    auto* fragment_dict_state = state->fragment_dict_state();
    DCHECK(fragment_dict_state != nullptr);
    RETURN_IF_ERROR(
            fragment_dict_state->mutable_dict_optimize_parser()->rewrite_conjuncts(state, &_not_push_down_conjuncts));

    int scanners_per_tablet = 64;
    int num_ranges = _key_ranges.size();
    int ranges_per_scanner = std::max(1, num_ranges / scanners_per_tablet);
    for (int i = 0; i < num_ranges;) {
        _scanner_ranges.push_back(_key_ranges[i].get());
        i++;
        for (int j = 1;
             i < num_ranges && j < ranges_per_scanner && _key_ranges[i]->end_include == _key_ranges[i - 1]->end_include;
             ++j, ++i) {
            _scanner_ranges.push_back(_key_ranges[i].get());
        }
    }
    return Status::OK();
}

void LakeDataSource::init_counter(RuntimeState* state) {
    _bytes_read_counter = ADD_COUNTER(_runtime_profile, "BytesRead", TUnit::BYTES);
    _rows_read_counter = ADD_COUNTER(_runtime_profile, "RowsRead", TUnit::UNIT);

    _create_seg_iter_timer = ADD_TIMER(_runtime_profile, "CreateSegmentIter");
    _segment_zone_map_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "SegmentZoneMapFilter", "CreateSegmentIter");

    _read_compressed_counter = ADD_COUNTER(_runtime_profile, "CompressedBytesRead", TUnit::BYTES);
    _read_uncompressed_counter = ADD_COUNTER(_runtime_profile, "UncompressedBytesRead", TUnit::BYTES);

    _raw_rows_counter = ADD_COUNTER(_runtime_profile, "RawRowsRead", TUnit::UNIT);
    _pushdown_predicates_counter =
            ADD_COUNTER_SKIP_MERGE(_runtime_profile, "PushdownPredicates", TUnit::UNIT, TCounterMergeType::SKIP_ALL);
    _pushdown_access_paths_counter =
            ADD_COUNTER_SKIP_MERGE(_runtime_profile, "PushdownAccessPaths", TUnit::UNIT, TCounterMergeType::SKIP_ALL);

    _get_delvec_timer = ADD_TIMER(_runtime_profile, "GetDelVec");
    _get_delta_column_group_timer = ADD_TIMER(_runtime_profile, "GetDeltaColumnGroup");
    _read_pk_index_timer = ADD_TIMER(_runtime_profile, "ReadPKIndex");

    // SegmentInit
    const std::string segment_init_name = "SegmentInit";
    _seg_init_timer = ADD_TIMER(_runtime_profile, segment_init_name);
    _bi_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "BitmapIndexFilter", segment_init_name);
    _bi_filtered_counter = ADD_CHILD_COUNTER(_runtime_profile, "BitmapIndexFilterRows", TUnit::UNIT, segment_init_name);
    // lake_scan_warm_index: the bitmap index pages the lookups asked for all at once ahead of reading them.
    _bi_prefetch_pages_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "BitmapIndexPrefetchPages", TUnit::UNIT, "BitmapIndexFilter");
    _bi_prefetch_blocks_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "BitmapIndexPrefetchBlocks", TUnit::UNIT, "BitmapIndexFilter");
    _bf_filtered_counter = ADD_CHILD_COUNTER(_runtime_profile, "BloomFilterFilterRows", TUnit::UNIT, segment_init_name);
    _seg_zm_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SegmentZoneMapFilterRows", TUnit::UNIT, segment_init_name);
    _seg_metadata_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SegmentMetadataFilterRows", TUnit::UNIT, segment_init_name);
    _segs_metadata_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SegmentsMetadataFiltered", TUnit::UNIT, segment_init_name);
    _seg_rt_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SegmentRuntimeZoneMapFilterRows", TUnit::UNIT, segment_init_name);
    _zm_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "ZoneMapIndexFilterRows", TUnit::UNIT, segment_init_name);
    _sk_filtered_counter = ADD_CHILD_COUNTER(_runtime_profile, "ShortKeyFilterRows", TUnit::UNIT, segment_init_name);
    _rows_after_sk_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemainingRowsAfterShortKeyFilter", TUnit::UNIT, segment_init_name);
    _rows_key_range_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "ShortKeyRangeNumber", TUnit::UNIT, segment_init_name);
    _column_iterator_init_timer = ADD_CHILD_TIMER(_runtime_profile, "ColumnIteratorInit", segment_init_name);
    _bitmap_index_iterator_init_timer = ADD_CHILD_TIMER(_runtime_profile, "BitmapIndexIteratorInit", segment_init_name);
    _segment_init_prepare_timer = ADD_CHILD_TIMER(_runtime_profile, "SegmentInitPrepare", segment_init_name);
    _rowid_range_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "RowidRangeFilter", segment_init_name);
    _precomputed_range_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "PrecomputedRangeFilter", segment_init_name);
    _tablet_range_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "TabletRangeFilter", segment_init_name);
    _del_vector_apply_timer = ADD_CHILD_TIMER(_runtime_profile, "DelVectorApply", segment_init_name);
    _segment_init_finalize_timer = ADD_CHILD_TIMER(_runtime_profile, "SegmentInitFinalize", segment_init_name);
    _rewrite_predicates_timer = ADD_CHILD_TIMER(_runtime_profile, "RewritePredicates", segment_init_name);
    _init_context_timer = ADD_CHILD_TIMER(_runtime_profile, "InitContext", segment_init_name);
    _zone_map_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "ZoneMapIndexFilter", segment_init_name);
    _rows_key_range_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "ShortKeyFilter", segment_init_name);
    _bf_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "BloomFilterFilter", segment_init_name);

    if (_use_vector_index) {
        _init_vector_index_counters();
    }

    // SegmentRead
    const std::string segment_read_name = "SegmentRead";
    _block_load_timer = ADD_TIMER(_runtime_profile, segment_read_name);
    _block_fetch_timer = ADD_CHILD_TIMER(_runtime_profile, "BlockFetch", segment_read_name);
    _block_load_counter = ADD_CHILD_COUNTER(_runtime_profile, "BlockFetchCount", TUnit::UNIT, segment_read_name);
    _block_seek_timer = ADD_CHILD_TIMER(_runtime_profile, "BlockSeek", segment_read_name);
    _block_seek_counter = ADD_CHILD_COUNTER(_runtime_profile, "BlockSeekCount", TUnit::UNIT, segment_read_name);
    _pred_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "PredFilter", segment_read_name);
    _pred_filter_counter = ADD_CHILD_COUNTER(_runtime_profile, "PredFilterRows", TUnit::UNIT, segment_read_name);
    _rf_pred_filter_timer = ADD_TIMER(_runtime_profile, "RuntimeFilterEvalTime");
    _rf_pred_input_rows = ADD_COUNTER(_runtime_profile, "RuntimeFilterInputRows", TUnit::UNIT);
    _rf_pred_output_rows = ADD_COUNTER(_runtime_profile, "RuntimeFilterOutputRows", TUnit::UNIT);
    _del_vec_filter_counter = ADD_CHILD_COUNTER(_runtime_profile, "DelVecFilterRows", TUnit::UNIT, segment_read_name);
    _chunk_copy_timer = ADD_CHILD_TIMER(_runtime_profile, "ChunkCopy", segment_read_name);
    _decompress_timer = ADD_CHILD_TIMER(_runtime_profile, "DecompressT", segment_read_name);
    _page_decode_timer = ADD_CHILD_TIMER(_runtime_profile, "PageDecodeTime", segment_read_name);
    _rowsets_read_count = ADD_CHILD_COUNTER(_runtime_profile, "RowsetsReadCount", TUnit::UNIT, segment_read_name);
    _segments_read_count = ADD_CHILD_COUNTER(_runtime_profile, "SegmentsReadCount", TUnit::UNIT, segment_read_name);
    _phy_rowsets_count = ADD_CHILD_COUNTER(_runtime_profile, "PhyRowsetsCount", TUnit::UNIT, segment_read_name);
    _phy_segments_count = ADD_CHILD_COUNTER(_runtime_profile, "PhySegmentsCount", TUnit::UNIT, segment_read_name);
    _total_columns_data_page_count =
            ADD_CHILD_COUNTER(_runtime_profile, "TotalColumnsDataPageCount", TUnit::UNIT, segment_read_name);

    if (_provider->enable_lake_prepared_physical_split_scan()) {
        _init_prepared_split_counters();
    } else if (remote_io_scheduler_enabled() || config::enable_lake_segment_metadata_filter) {
        // A scan without the prepared split still opens a tablet's segments ahead of its splits for
        // lake_scan_parallel_segment_open, lake_scan_warm_index and the segment metadata filter.
        _init_tablet_prepare_counters();
    }

    // IO statistics
    // IOTime
    _io_timer = ADD_TIMER(_runtime_profile, "IOTime");
    const std::string io_statistics_name = "IOStatistics";
    ADD_COUNTER(_runtime_profile, io_statistics_name, TUnit::NONE);
    // Page count
    _pages_count_memory_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PagesCountMemory", TUnit::UNIT, io_statistics_name);
    _pages_count_local_disk_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PagesCountLocalDisk", TUnit::UNIT, io_statistics_name);
    _pages_count_remote_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PagesCountRemote", TUnit::UNIT, io_statistics_name);
    _pages_count_total_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PagesCountTotal", TUnit::UNIT, io_statistics_name);
    // Compressed bytes read
    _compressed_bytes_read_local_disk_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "CompressedBytesReadLocalDisk", TUnit::BYTES, io_statistics_name);
    _compressed_bytes_read_remote_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "CompressedBytesReadRemote", TUnit::BYTES, io_statistics_name);
    _compressed_bytes_read_total_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "CompressedBytesReadTotal", TUnit::BYTES, io_statistics_name);
    _compressed_bytes_read_request_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "CompressedBytesReadRequest", TUnit::BYTES, io_statistics_name);
    // IO count
    _io_count_local_disk_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "IOCountLocalDisk", TUnit::UNIT, io_statistics_name);
    _io_count_remote_counter = ADD_CHILD_COUNTER(_runtime_profile, "IOCountRemote", TUnit::UNIT, io_statistics_name);
    _io_count_total_counter = ADD_CHILD_COUNTER(_runtime_profile, "IOCountTotal", TUnit::UNIT, io_statistics_name);
    _io_count_request_counter = ADD_CHILD_COUNTER(_runtime_profile, "IOCountRequest", TUnit::UNIT, io_statistics_name);
    // IO time
    _io_ns_local_disk_timer = ADD_CHILD_TIMER(_runtime_profile, "IOTimeLocalDisk", io_statistics_name);
    _io_ns_remote_timer = ADD_CHILD_TIMER(_runtime_profile, "IOTimeRemote", io_statistics_name);
    _io_ns_total_timer = ADD_CHILD_TIMER(_runtime_profile, "IOTimeTotal", io_statistics_name);
    // Prefetch
    _prefetch_hit_counter = ADD_CHILD_COUNTER(_runtime_profile, "PrefetchHitCount", TUnit::UNIT, io_statistics_name);
    _prefetch_wait_finish_timer = ADD_CHILD_TIMER(_runtime_profile, "PrefetchWaitFinishTime", io_statistics_name);
    _prefetch_pending_timer = ADD_CHILD_TIMER(_runtime_profile, "PrefetchPendingTime", io_statistics_name);
    _remote_io_queue_wait_timer = ADD_CHILD_TIMER(_runtime_profile, "RemoteIOQueueWaitTime", io_statistics_name);
    _remote_io_fill_wait_timer = ADD_CHILD_TIMER(_runtime_profile, "RemoteIOFillWaitTime", io_statistics_name);
    _remote_io_fill_join_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemoteIOFillJoinCount", TUnit::UNIT, io_statistics_name);
    _segment_first_chunk_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SegmentFirstChunks", TUnit::UNIT, io_statistics_name);
    _segment_first_chunk_timer = ADD_CHILD_TIMER(_runtime_profile, "SegmentFirstChunkTime", io_statistics_name);
    _segment_read_ahead_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SegmentReadAheadStarted", TUnit::UNIT, io_statistics_name);
    _remote_prefetch_block_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemotePrefetchBlocks", TUnit::UNIT, io_statistics_name);
    _remote_prefetch_rejected_block_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemotePrefetchRejectedBlocks", TUnit::UNIT, io_statistics_name);
    _remote_prefetch_range_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemotePrefetchRanges", TUnit::UNIT, io_statistics_name);
    _remote_prefetch_cached_page_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemotePrefetchCachedPages", TUnit::UNIT, io_statistics_name);
    _remote_prefetch_idle_window_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemotePrefetchIdleWindows", TUnit::UNIT, io_statistics_name);
    _remote_prefetch_late_read_ahead_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "RemotePrefetchLateReadAhead", TUnit::UNIT, io_statistics_name);
}

// The counters of an optional feature are added only when a scan can use the feature: every scan range opens its
// own LakeDataSource, so each counter is created, merged and destroyed once per scan range of a query. The
// decision depends only on the query, the table and the configuration, never on what one scan range recorded:
// time counters merge as an average, and a counter missing from some profiles would leave out their zeros.
void LakeDataSource::_init_vector_index_counters() {
    const std::string segment_init_name = "SegmentInit";
    const std::string vector_index_name = "VectorIndex";
    const std::string vector_index_load_name = "VectorIndexLoad";
    const std::string vector_index_cache_lookup_name = "VectorIndexCacheLookup";
    const std::string vector_index_search_name = "VectorIndexSearch";
    _vector_index_timer = ADD_CHILD_TIMER(_runtime_profile, vector_index_name, segment_init_name);
    _vector_index_load_timer = ADD_CHILD_TIMER(_runtime_profile, vector_index_load_name, vector_index_name);
    _get_row_ranges_by_vector_index_timer =
            ADD_CHILD_TIMER(_runtime_profile, vector_index_search_name, vector_index_name);
    _vector_index_cache_lookup_timer =
            ADD_CHILD_TIMER(_runtime_profile, vector_index_cache_lookup_name, vector_index_load_name);
    _vector_index_file_open_timer =
            ADD_CHILD_TIMER(_runtime_profile, "VectorIndexFileOpenAndGetSize", vector_index_load_name);
    _vector_index_read_file_timer = ADD_CHILD_TIMER(_runtime_profile, "VectorIndexFileRead", vector_index_load_name);
    _vector_index_init_index_timer =
            ADD_CHILD_TIMER(_runtime_profile, "VectorIndexDeserialize", vector_index_load_name);
    _vector_index_searcher_init_timer =
            ADD_CHILD_TIMER(_runtime_profile, "VectorIndexSearcherCreate", vector_index_load_name);
    _vector_index_cache_hit_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "VectorIndexCacheHit", TUnit::UNIT, vector_index_cache_lookup_name);
    _vector_index_cache_miss_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "VectorIndexCacheMiss", TUnit::UNIT, vector_index_cache_lookup_name);
    _vector_search_timer = ADD_CHILD_TIMER(_runtime_profile, "VectorANNSearch", vector_index_search_name);
    _process_vector_distance_and_id_timer =
            ADD_CHILD_TIMER(_runtime_profile, "VectorResultProcess", vector_index_search_name);
    _vector_index_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "VectorIndexFilterRows", TUnit::UNIT, vector_index_search_name);
}

// Added by open() once the tablet schema is known: only a column with a GIN index is filtered by one.
void LakeDataSource::_init_gin_counters() {
    const std::string segment_init_name = "SegmentInit";
    const std::string gin_filter_name = "GinFilter";
    _gin_filtered_timer = ADD_CHILD_TIMER(_runtime_profile, gin_filter_name, segment_init_name);
    _gin_filtered_counter = ADD_CHILD_COUNTER(_runtime_profile, "GinFilterRows", TUnit::UNIT, gin_filter_name);
    _gin_prefix_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "GinPrefixFilter", gin_filter_name);
    _gin_ngram_dict_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "GinNgramDictFilter", gin_filter_name);
    _gin_predicate_dict_filter_timer = ADD_CHILD_TIMER(_runtime_profile, "GinDictFilter", gin_filter_name);
    _gin_dict_counter = ADD_CHILD_COUNTER(_runtime_profile, "GinDictNum", TUnit::UNIT, gin_filter_name);
    _gin_ngram_dict_counter = ADD_CHILD_COUNTER(_runtime_profile, "GinNGramDictNum", TUnit::UNIT, gin_filter_name);
    _gin_ngram_dict_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "GinNGramFilteredDictNum", TUnit::UNIT, gin_filter_name);
    _gin_predicate_dict_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "GinPredicateFilteredDictNum", TUnit::UNIT, gin_filter_name);
}

void LakeDataSource::_init_prepared_split_counters() {
    const std::string prepared_split_name = "LakePreparedSplit";
    ADD_COUNTER(_runtime_profile, prepared_split_name, TUnit::NONE);
    _lake_prepared_rowsets_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PreparedRowsets", TUnit::UNIT, prepared_split_name);
    _lake_prepared_segments_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PreparedSegments", TUnit::UNIT, prepared_split_name);
    _lake_prepared_scan_rows_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PreparedScanRows", TUnit::UNIT, prepared_split_name);
    _lake_prepared_scan_ranges_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PreparedScanRanges", TUnit::UNIT, prepared_split_name);
    _lake_prerefinement_coarse_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "PreRefinementCoarseMorsels", TUnit::UNIT, prepared_split_name);
    _lake_reusable_segment_iter_created_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "ReusableSegmentIterCreated", TUnit::UNIT, prepared_split_name);
    _lake_reusable_segment_iter_reused_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "ReusableSegmentIterReused", TUnit::UNIT, prepared_split_name);
    _lake_late_rf_reinit_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "LateRuntimeFilterReinit", TUnit::UNIT, prepared_split_name);
    _lake_prepared_seed_timer = ADD_CHILD_TIMER(_runtime_profile, "SeedPrepareTime", prepared_split_name);
    _lake_initial_coarse_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "InitialCoarseMorsels", TUnit::UNIT, prepared_split_name);
    _lake_refined_counter = ADD_CHILD_COUNTER(_runtime_profile, "RefinedMorsels", TUnit::UNIT, prepared_split_name);
    // Breakdown of SeedPrepareTime: where the seed's one-time per-segment prune spends its time / IO.
    _lake_seed_io_timer = ADD_CHILD_TIMER(_runtime_profile, "SeedIOTime", "SeedPrepareTime");
    _lake_seed_io_count_counter = ADD_CHILD_COUNTER(_runtime_profile, "SeedIOCount", TUnit::UNIT, "SeedPrepareTime");
    _lake_seed_io_remote_timer = ADD_CHILD_TIMER(_runtime_profile, "SeedIOTimeRemote", "SeedPrepareTime");
    _lake_seed_io_count_remote_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SeedIOCountRemote", TUnit::UNIT, "SeedPrepareTime");
    _lake_seed_bytes_read_remote_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SeedBytesReadRemote", TUnit::BYTES, "SeedPrepareTime");
    _lake_seed_segment_init_timer = ADD_CHILD_TIMER(_runtime_profile, "SeedSegmentInitTime", "SeedPrepareTime");
    _lake_seed_zonemap_timer = ADD_CHILD_TIMER(_runtime_profile, "SeedZoneMapFilterTime", "SeedPrepareTime");
    _lake_seed_zonemap_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SeedZoneMapFilteredRows", TUnit::UNIT, "SeedPrepareTime");
    _lake_seed_bf_timer = ADD_CHILD_TIMER(_runtime_profile, "SeedBloomFilterTime", "SeedPrepareTime");
    _lake_seed_bf_filtered_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "SeedBloomFilteredRows", TUnit::UNIT, "SeedPrepareTime");
    _init_tablet_prepare_counters();
    if (_use_vector_index) {
        _init_seed_vector_index_counters();
    }
}

void LakeDataSource::_init_seed_vector_index_counters() {
    const std::string seed_vector_index_name = "SeedVectorIndex";
    const std::string seed_vector_index_load_name = "SeedVectorIndexLoad";
    const std::string seed_vector_index_cache_lookup_name = "SeedVectorIndexCacheLookup";
    const std::string seed_vector_index_search_name = "SeedVectorIndexSearch";
    _lake_seed_vector_index_timer = ADD_CHILD_TIMER(_runtime_profile, seed_vector_index_name, "SeedSegmentInitTime");
    _lake_seed_vector_index_load_timer =
            ADD_CHILD_TIMER(_runtime_profile, seed_vector_index_load_name, seed_vector_index_name);
    _lake_seed_get_row_ranges_by_vector_index_timer =
            ADD_CHILD_TIMER(_runtime_profile, seed_vector_index_search_name, seed_vector_index_name);
    _lake_seed_vector_index_cache_lookup_timer =
            ADD_CHILD_TIMER(_runtime_profile, seed_vector_index_cache_lookup_name, seed_vector_index_load_name);
    _lake_seed_vector_index_file_open_timer =
            ADD_CHILD_TIMER(_runtime_profile, "SeedVectorIndexFileOpenAndGetSize", seed_vector_index_load_name);
    _lake_seed_vector_index_read_file_timer =
            ADD_CHILD_TIMER(_runtime_profile, "SeedVectorIndexFileRead", seed_vector_index_load_name);
    _lake_seed_vector_index_init_index_timer =
            ADD_CHILD_TIMER(_runtime_profile, "SeedVectorIndexDeserialize", seed_vector_index_load_name);
    _lake_seed_vector_index_searcher_init_timer =
            ADD_CHILD_TIMER(_runtime_profile, "SeedVectorIndexSearcherCreate", seed_vector_index_load_name);
    _lake_seed_vector_index_cache_hit_counter = ADD_CHILD_COUNTER(_runtime_profile, "SeedVectorIndexCacheHit",
                                                                  TUnit::UNIT, seed_vector_index_cache_lookup_name);
    _lake_seed_vector_index_cache_miss_counter = ADD_CHILD_COUNTER(_runtime_profile, "SeedVectorIndexCacheMiss",
                                                                   TUnit::UNIT, seed_vector_index_cache_lookup_name);
    _lake_seed_vector_search_timer =
            ADD_CHILD_TIMER(_runtime_profile, "SeedVectorANNSearch", seed_vector_index_search_name);
    _lake_seed_process_vector_distance_and_id_timer =
            ADD_CHILD_TIMER(_runtime_profile, "SeedVectorResultProcess", seed_vector_index_search_name);
    _lake_seed_vector_index_filtered_counter = ADD_CHILD_COUNTER(_runtime_profile, "SeedVectorIndexFilterRows",
                                                                 TUnit::UNIT, seed_vector_index_search_name);
}

void LakeDataSource::_init_tablet_prepare_counters() {
    const std::string prepared_split_name = "LakePreparedSplit";
    ADD_COUNTER(_runtime_profile, prepared_split_name, TUnit::NONE);
    _lake_prepared_tablet_timer = ADD_CHILD_TIMER(_runtime_profile, "TabletPrepareTime", prepared_split_name);
    // Breakdown of TabletPrepareTime: opening the segments of every rowset and loading their short key indexes.
    const std::string tablet_prepare_name = "TabletPrepareTime";
    _lake_tablet_prepare_segment_open_timer =
            ADD_CHILD_TIMER(_runtime_profile, "TabletPrepareSegmentOpenTime", tablet_prepare_name);
    _lake_tablet_prepare_segments_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareSegments", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_segments_opened_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareSegmentsOpened", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_io_timer = ADD_CHILD_TIMER(_runtime_profile, "TabletPrepareIOTime", tablet_prepare_name);
    _lake_tablet_prepare_io_count_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareIOCount", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_io_remote_timer =
            ADD_CHILD_TIMER(_runtime_profile, "TabletPrepareIOTimeRemote", tablet_prepare_name);
    _lake_tablet_prepare_io_count_remote_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareIOCountRemote", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_bytes_read_remote_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareBytesReadRemote", TUnit::BYTES, tablet_prepare_name);
    _lake_tablet_prepare_cached_segments_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareCachedSegments", TUnit::UNIT, tablet_prepare_name);
    // lake_scan_warm_index: the index pages a query scan started warming once it opened the tablet's segments.
    _lake_tablet_prepare_warm_index_segments_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareIndexWarmSegments", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_warm_index_ranges_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareIndexWarmRanges", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_warm_index_blocks_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareIndexWarmBlocks", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_warm_index_skipped_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareIndexWarmSkipped", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_warm_index_pruned_segments_counter = ADD_CHILD_COUNTER(
            _runtime_profile, "TabletPrepareIndexWarmPrunedSegments", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_warm_index_zone_map_pruned_segments_counter = ADD_CHILD_COUNTER(
            _runtime_profile, "TabletPrepareIndexWarmZoneMapPrunedSegments", TUnit::UNIT, tablet_prepare_name);
    _lake_tablet_prepare_inline_rowsets_counter =
            ADD_CHILD_COUNTER(_runtime_profile, "TabletPrepareInlineRowsets", TUnit::UNIT, tablet_prepare_name);
}

void LakeDataSource::update_realtime_counter(Chunk* chunk) {
    _num_rows_read += chunk->num_rows();
    const auto stats = _reader->realtime_stats();
    _raw_rows_read = stats.raw_rows_read;
    _bytes_read = stats.bytes_read;
    _update_scan_audit_counters(stats.raw_rows_read, stats.rows_del_filtered_after_read, stats.remote_bytes_read,
                                stats.compressed_bytes_read_local_disk);
    _cpu_time_spent_ns = stats.decompress_ns + stats.vec_cond_ns + stats.del_filter_ns;
}

// The IO bytes of a segment file reach the reader statistics only when its iterator is closed or flushed, so they
// are complete once the reader is closed or released. Local disk is the datacache of shared-data.
void LakeDataSource::_update_scan_audit_counters(int64_t raw_rows_read, int64_t rows_del_filtered_after_read,
                                                 int64_t remote_bytes, int64_t local_disk_bytes) {
    _scan_audit_counters.mask = ScanAuditCounters::ROWS_AND_BYTES;
    _scan_audit_counters.physical_rows = raw_rows_read;
    _scan_audit_counters.logical_rows = raw_rows_read - rows_del_filtered_after_read;
    _scan_audit_counters.remote_bytes = remote_bytes;
    _scan_audit_counters.cache_bytes = local_disk_bytes;
}

void LakeDataSource::update_counter(RuntimeState* state) {
    const auto& reader_stats = _reader->stats();
    COUNTER_UPDATE(_create_seg_iter_timer, reader_stats.create_segment_iter_ns);
    COUNTER_UPDATE(_segment_zone_map_filter_timer, reader_stats.segment_zone_map_filter_ns);
    COUNTER_UPDATE(_rows_read_counter, _num_rows_read);

    COUNTER_UPDATE(_io_timer, reader_stats.io_ns);
    COUNTER_UPDATE(_read_compressed_counter, reader_stats.compressed_bytes_read);
    COUNTER_UPDATE(_decompress_timer, reader_stats.decompress_ns);
    COUNTER_UPDATE(_page_decode_timer, reader_stats.page_decode_ns);
    COUNTER_UPDATE(_read_uncompressed_counter, reader_stats.uncompressed_bytes_read);
    COUNTER_UPDATE(_bytes_read_counter, reader_stats.bytes_read);

    COUNTER_UPDATE(_block_load_timer, reader_stats.block_load_ns);
    COUNTER_UPDATE(_block_load_counter, reader_stats.blocks_load);
    COUNTER_UPDATE(_block_fetch_timer, reader_stats.block_fetch_ns);
    COUNTER_UPDATE(_block_seek_timer, reader_stats.block_seek_ns);

    COUNTER_UPDATE(_chunk_copy_timer, reader_stats.vec_cond_chunk_copy_ns);
    COUNTER_UPDATE(_get_delvec_timer, reader_stats.get_delvec_ns);
    COUNTER_UPDATE(_get_delta_column_group_timer, reader_stats.get_delta_column_group_ns);
    COUNTER_UPDATE(_seg_init_timer, reader_stats.segment_init_ns);
    COUNTER_UPDATE(_column_iterator_init_timer, reader_stats.column_iterator_init_ns);
    COUNTER_UPDATE(_bitmap_index_iterator_init_timer, reader_stats.bitmap_index_iterator_init_ns);
    COUNTER_UPDATE(_segment_init_prepare_timer, reader_stats.segment_init_prepare_ns);
    COUNTER_UPDATE(_rowid_range_filter_timer, reader_stats.rowid_range_filter_ns);
    COUNTER_UPDATE(_precomputed_range_filter_timer, reader_stats.precomputed_range_filter_ns);
    COUNTER_UPDATE(_tablet_range_filter_timer, reader_stats.tablet_range_filter_ns);
    COUNTER_UPDATE(_del_vector_apply_timer, reader_stats.del_vector_apply_ns);
    COUNTER_UPDATE(_segment_init_finalize_timer, reader_stats.segment_init_finalize_ns);
    COUNTER_UPDATE(_rewrite_predicates_timer, reader_stats.rewrite_predicates_ns);
    COUNTER_UPDATE(_init_context_timer, reader_stats.init_context_ns);
    COUNTER_UPDATE(_zone_map_filter_timer, reader_stats.zone_map_filter_ns);
    COUNTER_UPDATE(_rows_key_range_filter_timer, reader_stats.rows_key_range_filter_ns);
    COUNTER_UPDATE(_bf_filter_timer, reader_stats.bf_filter_ns);
    COUNTER_UPDATE(_read_pk_index_timer, reader_stats.read_pk_index_ns);

    COUNTER_UPDATE(_raw_rows_counter, reader_stats.raw_rows_read);

    int64_t cond_evaluate_ns = 0;
    cond_evaluate_ns += reader_stats.vec_cond_evaluate_ns;
    cond_evaluate_ns += reader_stats.branchless_cond_evaluate_ns;
    cond_evaluate_ns += reader_stats.expr_cond_evaluate_ns;

    // In order to avoid exposing too detailed metrics, we still record these infos on `_pred_filter_timer`
    // When we support metric classification, we can disassemble it again.
    COUNTER_UPDATE(_rf_pred_filter_timer, reader_stats.rf_cond_evaluate_ns);
    COUNTER_UPDATE(_rf_pred_input_rows, reader_stats.rf_cond_input_rows);
    COUNTER_UPDATE(_rf_pred_output_rows, reader_stats.rf_cond_output_rows);

    COUNTER_UPDATE(_pred_filter_timer, cond_evaluate_ns);
    COUNTER_UPDATE(_pred_filter_counter, reader_stats.rows_vec_cond_filtered);
    COUNTER_UPDATE(_del_vec_filter_counter, reader_stats.rows_del_vec_filtered);

    COUNTER_UPDATE(_seg_zm_filtered_counter, reader_stats.segment_stats_filtered);
    COUNTER_UPDATE(_seg_metadata_filtered_counter, reader_stats.segment_metadata_filtered);
    COUNTER_UPDATE(_segs_metadata_filtered_counter, reader_stats.segments_metadata_filtered);
    COUNTER_UPDATE(_seg_rt_filtered_counter, reader_stats.runtime_stats_filtered);
    COUNTER_UPDATE(_zm_filtered_counter, reader_stats.rows_stats_filtered);
    COUNTER_UPDATE(_bf_filtered_counter, reader_stats.rows_bf_filtered);
    COUNTER_UPDATE(_sk_filtered_counter, reader_stats.rows_key_range_filtered);
    COUNTER_UPDATE(_rows_after_sk_filtered_counter, reader_stats.rows_after_key_range);
    COUNTER_UPDATE(_rows_key_range_counter, reader_stats.rows_key_range_num);

    COUNTER_UPDATE(_bi_filtered_counter, reader_stats.rows_bitmap_index_filtered);
    COUNTER_UPDATE(_bi_filter_timer, reader_stats.bitmap_index_filter_timer);
    COUNTER_UPDATE(_bi_prefetch_pages_counter, reader_stats.bitmap_index_prefetch_pages);
    COUNTER_UPDATE(_bi_prefetch_blocks_counter, reader_stats.bitmap_index_prefetch_blocks);
    _update_vector_index_counters(reader_stats);
    COUNTER_UPDATE(_block_seek_counter, reader_stats.block_seek_num);
    _update_prepared_split_counters(reader_stats);
    _update_tablet_prepare_counters(reader_stats);
    _update_gin_counters(reader_stats);

    COUNTER_UPDATE(_rowsets_read_count, reader_stats.rowsets_read_count);
    COUNTER_UPDATE(_segments_read_count, reader_stats.segments_read_count);
    COUNTER_UPDATE(_phy_rowsets_count, reader_stats.phy_rowsets_count);
    COUNTER_UPDATE(_phy_segments_count, reader_stats.phy_segments_count);
    COUNTER_UPDATE(_total_columns_data_page_count, reader_stats.total_columns_data_page_count);

    COUNTER_SET(_pushdown_predicates_counter, (int64_t)_params.pred_tree.size());

    if (_runtime_state->fragment_runtime_state()->pred_tree_params().enable_show_in_profile) {
        _runtime_profile->add_info_string(
                "PushdownPredicateTree", _params.pred_tree.visit([](const auto& node) { return node.debug_string(); }));
    }

    QueryScanMetrics::instance()->query_scan_bytes.increment(_bytes_read);
    QueryScanMetrics::instance()->query_scan_rows.increment(_raw_rows_read);

    if (reader_stats.decode_dict_ns > 0) {
        RuntimeProfile::Counter* c = ADD_TIMER(_runtime_profile, "DictDecode");
        COUNTER_UPDATE(c, reader_stats.decode_dict_ns);
        RuntimeProfile::Counter* count = ADD_COUNTER(_runtime_profile, "DictDecodeCount", TUnit::UNIT);
        COUNTER_UPDATE(count, reader_stats.decode_dict_count);
    }
    if (reader_stats.late_materialize_ns > 0) {
        RuntimeProfile::Counter* c = ADD_TIMER(_runtime_profile, "LateMaterialize");
        COUNTER_UPDATE(c, reader_stats.late_materialize_ns);
        RuntimeProfile::Counter* rows = ADD_COUNTER(_runtime_profile, "LateMaterializeRows", TUnit::UNIT);
        COUNTER_UPDATE(rows, reader_stats.late_materialize_rows);
    }
    if (reader_stats.del_filter_ns > 0) {
        RuntimeProfile::Counter* c1 = ADD_TIMER(_runtime_profile, "DeleteFilter");
        RuntimeProfile::Counter* c2 = ADD_COUNTER(_runtime_profile, "DeleteFilterRows", TUnit::UNIT);
        RuntimeProfile::Counter* c3 = ADD_COUNTER(_runtime_profile, "DeleteZoneMapPrunedRows", TUnit::UNIT);
        COUNTER_UPDATE(c1, reader_stats.del_filter_ns);
        COUNTER_UPDATE(c2, reader_stats.rows_del_filtered);
        COUNTER_UPDATE(c3, reader_stats.rows_del_predicate_zone_map_pruned);
    }

    int64_t pages_total = reader_stats.total_pages_num;
    int64_t pages_from_memory = reader_stats.cached_pages_num;
    int64_t pages_from_local_disk = reader_stats.pages_from_local_disk;
    COUNTER_UPDATE(_pages_count_memory_counter, pages_from_memory);
    COUNTER_UPDATE(_pages_count_local_disk_counter, pages_from_local_disk);
    COUNTER_UPDATE(_pages_count_remote_counter, pages_total - pages_from_memory - pages_from_local_disk);
    COUNTER_UPDATE(_pages_count_total_counter, pages_total);

    COUNTER_UPDATE(_compressed_bytes_read_local_disk_counter, reader_stats.compressed_bytes_read_local_disk);
    COUNTER_UPDATE(_compressed_bytes_read_remote_counter, reader_stats.compressed_bytes_read_remote);
    COUNTER_UPDATE(_compressed_bytes_read_total_counter, reader_stats.compressed_bytes_read);
    COUNTER_UPDATE(_compressed_bytes_read_request_counter, reader_stats.compressed_bytes_read_request);

    COUNTER_UPDATE(_io_count_local_disk_counter, reader_stats.io_count_local_disk);
    COUNTER_UPDATE(_io_count_remote_counter, reader_stats.io_count_remote);
    COUNTER_UPDATE(_io_count_total_counter, reader_stats.io_count);
    COUNTER_UPDATE(_io_count_request_counter, reader_stats.io_count_request);

    COUNTER_UPDATE(_io_ns_local_disk_timer, reader_stats.io_ns_read_local_disk);
    COUNTER_UPDATE(_io_ns_remote_timer, reader_stats.io_ns_remote);
    COUNTER_UPDATE(_io_ns_total_timer, reader_stats.io_ns);

    COUNTER_UPDATE(_prefetch_hit_counter, reader_stats.prefetch_hit_count);
    COUNTER_UPDATE(_prefetch_wait_finish_timer, reader_stats.prefetch_wait_finish_ns);
    COUNTER_UPDATE(_prefetch_pending_timer, reader_stats.prefetch_pending_ns);
    COUNTER_UPDATE(_remote_io_queue_wait_timer, reader_stats.remote_io_queue_wait_ns);
    COUNTER_UPDATE(_remote_io_fill_wait_timer, reader_stats.remote_io_fill_wait_ns);
    COUNTER_UPDATE(_remote_io_fill_join_counter, reader_stats.remote_io_fill_joins);
    COUNTER_UPDATE(_segment_first_chunk_counter, reader_stats.segment_first_chunks);
    COUNTER_UPDATE(_segment_first_chunk_timer, reader_stats.segment_first_chunk_ns);
    COUNTER_UPDATE(_segment_read_ahead_counter, reader_stats.segment_read_ahead_started);
    COUNTER_UPDATE(_remote_prefetch_block_counter, reader_stats.remote_prefetch_blocks);
    COUNTER_UPDATE(_remote_prefetch_rejected_block_counter, reader_stats.remote_prefetch_rejected_blocks);
    COUNTER_UPDATE(_remote_prefetch_range_counter, reader_stats.remote_prefetch_ranges);
    COUNTER_UPDATE(_remote_prefetch_cached_page_counter, reader_stats.remote_prefetch_cached_pages);
    COUNTER_UPDATE(_remote_prefetch_idle_window_counter, reader_stats.remote_prefetch_idle_windows);
    COUNTER_UPDATE(_remote_prefetch_late_read_ahead_counter, reader_stats.remote_prefetch_late_read_ahead);

    // update cache related info for CACHE SELECT
    if (_runtime_state->query_options().__isset.query_type &&
        _runtime_state->query_options().query_type == TQueryType::LOAD) {
        _runtime_state->update_num_datacache_read_bytes(reader_stats.compressed_bytes_read_local_disk);
        _runtime_state->update_num_datacache_read_time_ns(reader_stats.io_ns_read_local_disk);
        _runtime_state->update_num_datacache_write_bytes(reader_stats.compressed_bytes_write_local_disk);
        _runtime_state->update_num_datacache_write_time_ns(reader_stats.io_ns_write_local_disk);
        _runtime_state->update_num_datacache_count(1);
    }

    if (reader_stats.flat_json_hits.size() > 0 || reader_stats.merge_json_hits.size() > 0) {
        RuntimeProfile::Counter* _access_path_hits_counter =
                ADD_COUNTER(_runtime_profile, "AccessPathHits", TUnit::UNIT);
        std::string access_path_hits = "AccessPathHits";
        int64_t total = 0;
        for (auto& [k, v] : reader_stats.flat_json_hits) {
            std::string path = fmt::format("[Hit]{}", k);
            auto* path_counter = _runtime_profile->get_counter(path);
            if (path_counter == nullptr) {
                path_counter = ADD_CHILD_COUNTER(_runtime_profile, path, TUnit::UNIT, access_path_hits);
            }
            total += v;
            COUNTER_UPDATE(path_counter, v);
        }
        for (auto& [k, v] : reader_stats.merge_json_hits) {
            std::string merge_path = fmt::format("[HitMerge]{}", k);
            auto* path_counter = _runtime_profile->get_counter(merge_path);
            if (path_counter == nullptr) {
                path_counter = ADD_CHILD_COUNTER(_runtime_profile, merge_path, TUnit::UNIT, access_path_hits);
            }
            total += v;
            COUNTER_UPDATE(path_counter, v);
        }
        COUNTER_UPDATE(_access_path_hits_counter, total);
        FlatJsonMetrics::instance()->flat_json_access_hit_total.increment(total);
    }
    if (reader_stats.dynamic_json_hits.size() > 0) {
        RuntimeProfile::Counter* _access_path_unhits_counter =
                ADD_COUNTER(_runtime_profile, "AccessPathUnhits", TUnit::UNIT);
        std::string access_path_unhits = "AccessPathUnhits";
        int64_t total = 0;
        for (auto& [k, v] : reader_stats.dynamic_json_hits) {
            std::string path = fmt::format("[Unhit]{}", k);
            auto* path_counter = _runtime_profile->get_counter(path);
            if (path_counter == nullptr) {
                path_counter = ADD_CHILD_COUNTER(_runtime_profile, path, TUnit::UNIT, access_path_unhits);
            }
            total += v;
            COUNTER_UPDATE(path_counter, v);
        }
        COUNTER_UPDATE(_access_path_unhits_counter, total);
        FlatJsonMetrics::instance()->flat_json_access_miss_total.increment(total);
    }
    if (reader_stats.extract_json_hits.size() > 0) {
        const std::string counter_name = "AccessPathExtract";
        RuntimeProfile::Counter* counter = ADD_COUNTER(_runtime_profile, counter_name, TUnit::UNIT);
        int64_t total = 0;
        for (auto& [k, v] : reader_stats.extract_json_hits) {
            std::string path = fmt::format("[Extract]{}", k);
            auto* path_counter = _runtime_profile->get_counter(path);
            if (path_counter == nullptr) {
                path_counter = ADD_CHILD_COUNTER(_runtime_profile, path, TUnit::UNIT, counter_name);
            }
            total += v;
            COUNTER_UPDATE(path_counter, v);
        }
        COUNTER_UPDATE(counter, total);
    }

    std::string parent_name = "SegmentRead";
    if (reader_stats.json_init_ns > 0) {
        RuntimeProfile::Counter* c = ADD_CHILD_TIMER(_runtime_profile, "FlatJsonInit", parent_name);
        COUNTER_UPDATE(c, reader_stats.json_init_ns);
    }
    if (reader_stats.json_cast_ns > 0) {
        RuntimeProfile::Counter* c = ADD_CHILD_TIMER(_runtime_profile, "FlatJsonCast", parent_name);
        COUNTER_UPDATE(c, reader_stats.json_cast_ns);
        FlatJsonMetrics::instance()->flat_json_cast_duration_ns_total.increment(reader_stats.json_cast_ns);
    }
    if (reader_stats.json_merge_ns > 0) {
        RuntimeProfile::Counter* c = ADD_CHILD_TIMER(_runtime_profile, "FlatJsonMerge", parent_name);
        COUNTER_UPDATE(c, reader_stats.json_merge_ns);
        FlatJsonMetrics::instance()->flat_json_merge_duration_ns_total.increment(reader_stats.json_merge_ns);
    }
    if (reader_stats.json_flatten_ns > 0) {
        RuntimeProfile::Counter* c = ADD_CHILD_TIMER(_runtime_profile, "FlatJsonFlatten", parent_name);
        COUNTER_UPDATE(c, reader_stats.json_flatten_ns);
        FlatJsonMetrics::instance()->flat_json_flatten_duration_ns_total.increment(reader_stats.json_flatten_ns);
    }
    // Data sampling. The lake path reported none of these, so on a shared-data cluster the whole cost of
    // sampling was invisible. SampleTime takes sample_time_ns, the elapsed time, not the population count.
    //
    // Parented on SegmentInit rather than SegmentRead: _apply_data_sampling() runs from
    // _init_scan_range_and_context(), inside segment_init_ns, so SegmentRead is a sibling subtree the time
    // is not part of -- SampleTime there could exceed its own parent. The shared-nothing block in
    // OlapChunkSource::_update_counter still uses SegmentRead; that counter already ships, so moving it
    // belongs with the counter re-parenting work rather than here.
    //
    // Not covered: with enable_lake_prepared_physical_split_scan on (default off), sampling runs once in
    // the seed against its own prepare statistics and the precomputed children skip it, so these read
    // zero. TabletReader::refine_initial_coarse_split_and_append_refined_tasks folds only selected seed
    // fields into lake_prepared_seed_*, and carries no sampling breakdown; adding one is part of the
    // seed-parity work, not of this change.
    const std::string sample_parent_name = "SegmentInit";
    if (_params.sample_options.enable_sampling) {
        double sample_percent = _params.sample_options.__isset.probability_percent_v2
                                        ? _params.sample_options.probability_percent_v2
                                        : static_cast<double>(_params.sample_options.probability_percent);
        _runtime_profile->add_info_string("SampleMethod", to_string(_params.sample_options.sample_method));
        _runtime_profile->add_info_string("SamplePercent", std::to_string(sample_percent) + "%");
        COUNTER_UPDATE(ADD_CHILD_TIMER(_runtime_profile, "SampleTime", sample_parent_name),
                       reader_stats.sample_time_ns);
        COUNTER_UPDATE(ADD_CHILD_TIMER(_runtime_profile, "SampleBuildHistogramTime", sample_parent_name),
                       reader_stats.sample_build_histogram_time_ns);
        COUNTER_UPDATE(ADD_CHILD_COUNTER(_runtime_profile, "SampleSize", TUnit::UNIT, sample_parent_name),
                       reader_stats.sample_size);
        COUNTER_UPDATE(ADD_CHILD_COUNTER(_runtime_profile, "SamplePopulationSize", TUnit::UNIT, sample_parent_name),
                       reader_stats.sample_population_size);
        COUNTER_UPDATE(
                ADD_CHILD_COUNTER(_runtime_profile, "SampleBuildHistogramCount", TUnit::UNIT, sample_parent_name),
                reader_stats.sample_build_histogram_count);
    }

    if (state != nullptr && state->query_runtime_state() != nullptr) {
        state->query_runtime_state()->incr_read_stats(reader_stats.io_count_local_disk, reader_stats.io_count_remote);
    }
}

void LakeDataSource::_update_vector_index_counters(const OlapReaderStatistics& reader_stats) {
    if (_vector_index_timer == nullptr) {
        return;
    }
    COUNTER_UPDATE(_vector_index_timer,
                   reader_stats.vector_index_load_ns + reader_stats.get_row_ranges_by_vector_index_timer);
    COUNTER_UPDATE(_vector_index_load_timer, reader_stats.vector_index_load_ns);
    COUNTER_UPDATE(_get_row_ranges_by_vector_index_timer, reader_stats.get_row_ranges_by_vector_index_timer);
    COUNTER_UPDATE(_vector_index_cache_lookup_timer, reader_stats.vector_index_cache_lookup_ns);
    COUNTER_UPDATE(_vector_index_file_open_timer, reader_stats.vector_index_file_open_ns);
    COUNTER_UPDATE(_vector_index_read_file_timer, reader_stats.vector_index_read_file_ns);
    COUNTER_UPDATE(_vector_index_init_index_timer, reader_stats.vector_index_init_index_ns);
    COUNTER_UPDATE(_vector_index_searcher_init_timer, reader_stats.vector_index_searcher_init_ns);
    COUNTER_UPDATE(_vector_index_cache_hit_counter, reader_stats.vector_index_cache_hit_count);
    COUNTER_UPDATE(_vector_index_cache_miss_counter, reader_stats.vector_index_cache_miss_count);
    COUNTER_UPDATE(_vector_search_timer, reader_stats.vector_search_timer);
    COUNTER_UPDATE(_process_vector_distance_and_id_timer, reader_stats.process_vector_distance_and_id_timer);
    COUNTER_UPDATE(_vector_index_filtered_counter, reader_stats.rows_vector_index_filtered);
}

void LakeDataSource::_update_prepared_split_counters(const OlapReaderStatistics& reader_stats) {
    if (_lake_prepared_rowsets_counter == nullptr) {
        return;
    }
    COUNTER_UPDATE(_lake_prepared_rowsets_counter, reader_stats.lake_prepared_rowsets);
    COUNTER_UPDATE(_lake_prepared_segments_counter, reader_stats.lake_prepared_segments);
    COUNTER_UPDATE(_lake_prepared_scan_rows_counter, reader_stats.lake_prepared_scan_rows);
    COUNTER_UPDATE(_lake_prepared_scan_ranges_counter, reader_stats.lake_prepared_scan_ranges);
    COUNTER_UPDATE(_lake_prerefinement_coarse_counter, _lake_prerefinement_coarse_splits);
    COUNTER_UPDATE(_lake_initial_coarse_counter, _lake_initial_coarse_splits);
    COUNTER_UPDATE(_lake_refined_counter, _lake_refined_splits);
    COUNTER_UPDATE(_lake_reusable_segment_iter_created_counter, reader_stats.lake_reusable_segment_iter_created);
    COUNTER_UPDATE(_lake_reusable_segment_iter_reused_counter, reader_stats.lake_reusable_segment_iter_reused);
    COUNTER_UPDATE(_lake_prepared_seed_timer, reader_stats.lake_prepared_seed_ns);
    COUNTER_UPDATE(_lake_seed_io_timer, reader_stats.lake_prepared_seed_io_ns);
    COUNTER_UPDATE(_lake_seed_io_count_counter, reader_stats.lake_prepared_seed_io_count);
    COUNTER_UPDATE(_lake_seed_io_remote_timer, reader_stats.lake_prepared_seed_io_remote_ns);
    COUNTER_UPDATE(_lake_seed_io_count_remote_counter, reader_stats.lake_prepared_seed_io_count_remote);
    COUNTER_UPDATE(_lake_seed_bytes_read_remote_counter, reader_stats.lake_prepared_seed_bytes_read_remote);
    COUNTER_UPDATE(_lake_seed_segment_init_timer, reader_stats.lake_prepared_seed_segment_init_ns);
    COUNTER_UPDATE(_lake_seed_zonemap_timer, reader_stats.lake_prepared_seed_zonemap_ns);
    COUNTER_UPDATE(_lake_seed_zonemap_filtered_counter, reader_stats.lake_prepared_seed_zonemap_filtered_rows);
    COUNTER_UPDATE(_lake_seed_bf_timer, reader_stats.lake_prepared_seed_bf_ns);
    COUNTER_UPDATE(_lake_seed_bf_filtered_counter, reader_stats.lake_prepared_seed_bf_filtered_rows);
    if (_lake_seed_vector_index_timer != nullptr) {
        _update_seed_vector_index_counters(reader_stats);
    }
}

void LakeDataSource::_update_seed_vector_index_counters(const OlapReaderStatistics& reader_stats) {
    COUNTER_UPDATE(_lake_seed_vector_index_timer,
                   reader_stats.lake_prepared_seed_vector_index_load_ns +
                           reader_stats.lake_prepared_seed_get_row_ranges_by_vector_index_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_load_timer, reader_stats.lake_prepared_seed_vector_index_load_ns);
    COUNTER_UPDATE(_lake_seed_get_row_ranges_by_vector_index_timer,
                   reader_stats.lake_prepared_seed_get_row_ranges_by_vector_index_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_cache_lookup_timer,
                   reader_stats.lake_prepared_seed_vector_index_cache_lookup_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_file_open_timer, reader_stats.lake_prepared_seed_vector_index_file_open_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_read_file_timer, reader_stats.lake_prepared_seed_vector_index_read_file_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_init_index_timer,
                   reader_stats.lake_prepared_seed_vector_index_init_index_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_searcher_init_timer,
                   reader_stats.lake_prepared_seed_vector_index_searcher_init_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_cache_hit_counter,
                   reader_stats.lake_prepared_seed_vector_index_cache_hit_count);
    COUNTER_UPDATE(_lake_seed_vector_index_cache_miss_counter,
                   reader_stats.lake_prepared_seed_vector_index_cache_miss_count);
    COUNTER_UPDATE(_lake_seed_vector_search_timer, reader_stats.lake_prepared_seed_vector_search_ns);
    COUNTER_UPDATE(_lake_seed_process_vector_distance_and_id_timer,
                   reader_stats.lake_prepared_seed_process_vector_distance_and_id_ns);
    COUNTER_UPDATE(_lake_seed_vector_index_filtered_counter,
                   reader_stats.lake_prepared_seed_rows_vector_index_filtered);
}

void LakeDataSource::_update_tablet_prepare_counters(const OlapReaderStatistics& reader_stats) {
    if (_lake_prepared_tablet_timer == nullptr) {
        return;
    }
    COUNTER_UPDATE(_lake_prepared_tablet_timer, reader_stats.lake_prepared_tablet_prepare_ns);
    COUNTER_UPDATE(_lake_tablet_prepare_segment_open_timer, reader_stats.lake_prepared_tablet_segment_open_ns);
    COUNTER_UPDATE(_lake_tablet_prepare_segments_counter, reader_stats.lake_prepared_tablet_segments);
    COUNTER_UPDATE(_lake_tablet_prepare_segments_opened_counter, reader_stats.lake_prepared_tablet_segments_opened);
    COUNTER_UPDATE(_lake_tablet_prepare_io_timer, reader_stats.lake_prepared_tablet_io_ns);
    COUNTER_UPDATE(_lake_tablet_prepare_io_count_counter, reader_stats.lake_prepared_tablet_io_count);
    COUNTER_UPDATE(_lake_tablet_prepare_io_remote_timer, reader_stats.lake_prepared_tablet_io_remote_ns);
    COUNTER_UPDATE(_lake_tablet_prepare_io_count_remote_counter, reader_stats.lake_prepared_tablet_io_count_remote);
    COUNTER_UPDATE(_lake_tablet_prepare_bytes_read_remote_counter, reader_stats.lake_prepared_tablet_bytes_read_remote);
    COUNTER_UPDATE(_lake_tablet_prepare_cached_segments_counter, reader_stats.lake_prepared_tablet_cached_segments);
    COUNTER_UPDATE(_lake_tablet_prepare_warm_index_segments_counter,
                   reader_stats.lake_prepared_tablet_warm_index_segments);
    COUNTER_UPDATE(_lake_tablet_prepare_warm_index_ranges_counter, reader_stats.lake_prepared_tablet_warm_index_ranges);
    COUNTER_UPDATE(_lake_tablet_prepare_warm_index_blocks_counter, reader_stats.lake_prepared_tablet_warm_index_blocks);
    COUNTER_UPDATE(_lake_tablet_prepare_warm_index_skipped_counter,
                   reader_stats.lake_prepared_tablet_warm_index_skipped);
    COUNTER_UPDATE(_lake_tablet_prepare_warm_index_pruned_segments_counter,
                   reader_stats.lake_prepared_tablet_warm_index_pruned_segments);
    COUNTER_UPDATE(_lake_tablet_prepare_warm_index_zone_map_pruned_segments_counter,
                   reader_stats.lake_prepared_tablet_warm_index_zone_map_pruned_segments);
    COUNTER_UPDATE(_lake_tablet_prepare_inline_rowsets_counter, reader_stats.lake_prepared_tablet_inline_rowsets);
}

void LakeDataSource::_update_gin_counters(const OlapReaderStatistics& reader_stats) {
    if (_gin_filtered_timer == nullptr) {
        return;
    }
    COUNTER_UPDATE(_gin_filtered_timer, reader_stats.gin_index_filter_ns);
    COUNTER_UPDATE(_gin_filtered_counter, reader_stats.rows_gin_filtered);
    COUNTER_UPDATE(_gin_prefix_filter_timer, reader_stats.gin_prefix_filter_ns);
    COUNTER_UPDATE(_gin_ngram_dict_filter_timer, reader_stats.gin_ngram_filter_dict_ns);
    COUNTER_UPDATE(_gin_predicate_dict_filter_timer, reader_stats.gin_predicate_filter_dict_ns);
    COUNTER_UPDATE(_gin_dict_counter, reader_stats.gin_dict_count);
    COUNTER_UPDATE(_gin_ngram_dict_counter, reader_stats.gin_ngram_dict_count);
    COUNTER_UPDATE(_gin_ngram_dict_filtered_counter, reader_stats.gin_ngram_dict_filtered);
    COUNTER_UPDATE(_gin_predicate_dict_filtered_counter, reader_stats.gin_predicate_dict_filtered);
}

// ================================

LakeDataSourceProvider::LakeDataSourceProvider(const TPlanNode& plan_node)
        : _plan_node_id(plan_node.node_id),
          _t_lake_scan_node(plan_node.lake_scan_node),
          _is_grouped_scan(plan_node.node_type == TPlanNodeType::LAKE_GROUPED_SCAN_NODE),
          _has_lake_scan_node(plan_node.__isset.lake_scan_node) {}

// _partition_conjunct_ctxs share this provider's ObjectPool and self-close in their destructor.
LakeDataSourceProvider::~LakeDataSourceProvider() = default;

DataSourcePtr LakeDataSourceProvider::create_data_source(const TScanRange& scan_range) {
    return std::make_unique<LakeDataSource>(this, scan_range);
}

Status LakeDataSourceProvider::init(ObjectPool* pool, RuntimeState* state) {
    RETURN_IF_ERROR(validate_grouped_scan());
    RETURN_IF(_is_grouped_scan && !state->enable_pipeline_engine(),
              Status::InvalidArgument("grouped scan requires pipeline execution"));
    if (_tablet_manager == nullptr) {
        _tablet_manager = lake_tablet_manager();
    }
    RETURN_IF(_tablet_manager == nullptr, Status::InternalError("lake tablet manager is not initialized"));
    _runtime_state = state;
    _enable_lake_prepared_physical_split_scan = _t_lake_scan_node.__isset.use_prepared_physical_split_scan &&
                                                _t_lake_scan_node.use_prepared_physical_split_scan;
    if (_t_lake_scan_node.__isset.bucket_exprs) {
        const auto& bucket_exprs = _t_lake_scan_node.bucket_exprs;
        _partition_exprs.resize(bucket_exprs.size());
        for (int i = 0; i < bucket_exprs.size(); ++i) {
            RETURN_IF_ERROR(ExprFactory::create_expr_tree(pool, bucket_exprs[i], &_partition_exprs[i], state));
        }
    }
    if (_t_lake_scan_node.__isset.partition_conjuncts) {
        const auto& partition_conjuncts = _t_lake_scan_node.partition_conjuncts;
        _partition_conjunct_ctxs.resize(partition_conjuncts.size());
        for (int i = 0; i < partition_conjuncts.size(); ++i) {
            RETURN_IF_ERROR(
                    ExprFactory::create_expr_tree(pool, partition_conjuncts[i], &_partition_conjunct_ctxs[i], state));
        }
        // Prepare and open once here. convert_scan_range_to_morsel_queue_builder may run multiple times
        // per fragment (once per driver sequence), and ExprContext::open short-circuits on
        // repeat calls, so re-opening after an inline close would leave function state stale.
        RETURN_IF_ERROR(ExprExecutor::prepare(_partition_conjunct_ctxs, state));
        RETURN_IF_ERROR(ExprExecutor::open(_partition_conjunct_ctxs, state));
    }
    return Status::OK();
}

const TupleDescriptor* LakeDataSourceProvider::tuple_descriptor(RuntimeState* state) const {
    return state->desc_tbl().get_tuple_descriptor(_t_lake_scan_node.tuple_id);
}

// ================================

DataSourceProviderPtr LakeConnector::create_data_source_provider(ConnectorScanNode* /*scan_node*/,
                                                                 const TPlanNode& plan_node) const {
    return std::make_unique<LakeDataSourceProvider>(plan_node);
}

StatusOr<pipeline::MorselQueueBuilderPtr> LakeDataSourceProvider::convert_scan_range_to_morsel_queue_builder(
        const std::vector<TScanRangeParams>& scan_ranges, int node_id, int32_t pipeline_dop,
        bool enable_tablet_internal_parallel, TTabletInternalParallelMode::type tablet_internal_parallel_mode,
        size_t num_total_scan_ranges, size_t scan_parallelism) {
    RETURN_IF_ERROR(validate_grouped_scan());
    for (const auto& range : scan_ranges) {
        if (_is_grouped_scan && range.__isset.has_more && range.has_more) {
            return Status::InvalidArgument("grouped scan requires complete fixed task queues");
        }
        if (range.__isset.empty && range.empty) continue;
        RETURN_IF_ERROR(validate_scan_range(range.scan_range));
    }
    if (_is_grouped_scan) {
        // Logical group DOP and root counts do not describe the available I/O slots. Keep
        // one node-wide physical policy, including when this driver's queue is empty padding.
        _could_split = enable_tablet_internal_parallel;
        _could_split_physically = enable_tablet_internal_parallel;
        if (enable_tablet_internal_parallel) {
            ASSIGN_OR_RETURN(splitted_scan_rows, _compute_splitted_scan_rows());
        }
        pipeline::Morsels morsels;
        bool has_more = false;
        pipeline::ScanMorsel::build_scan_morsels(node_id, scan_ranges, true, &morsels, &has_more);
        if (_could_split) {
            // Children stay on their owning driver; retained active sources guard local EOS.
            return pipeline::make_dynamic_morsel_queue_builder(std::move(morsels), false, 1);
        }
        return pipeline::make_olap_fixed_morsel_queue_builder(std::move(morsels));
    }
    // Dynamic partition pruning. The partition conjunct contexts were prepared and opened once
    // in LakeDataSourceProvider::init and are closed automatically when the owning ObjectPool
    // tears them down (ExprContext::~ExprContext invokes close()).
    std::vector<TScanRangeParams> pruned_scan_ranges;
    const std::vector<TScanRangeParams>* effective_scan_ranges = &scan_ranges;
    if (!_partition_conjunct_ctxs.empty() && _runtime_state != nullptr) {
        const auto* tuple_desc = _runtime_state->desc_tbl().get_tuple_descriptor(_t_lake_scan_node.tuple_id);
        if (prune_scan_ranges_by_partition_conjuncts(_runtime_state, tuple_desc, _partition_conjunct_ctxs, scan_ranges,
                                                     &pruned_scan_ranges)
                    .ok()) {
            effective_scan_ranges = &pruned_scan_ranges;
        }
    }

    int64_t lake_scan_parallelism = 0;
    if (!effective_scan_ranges->empty() && enable_tablet_internal_parallel) {
        ASSIGN_OR_RETURN(_could_split,
                         _could_tablet_internal_parallel(*effective_scan_ranges, pipeline_dop, num_total_scan_ranges,
                                                         tablet_internal_parallel_mode, &lake_scan_parallelism,
                                                         &splitted_scan_rows));
        if (_could_split) {
            ASSIGN_OR_RETURN(_could_split_physically, _could_split_tablet_physically(*effective_scan_ranges));
        }
    }

    ASSIGN_OR_RETURN(auto builder,
                     DataSourceProvider::convert_scan_range_to_morsel_queue_builder(
                             *effective_scan_ranges, node_id, pipeline_dop, enable_tablet_internal_parallel,
                             tablet_internal_parallel_mode, num_total_scan_ranges, (size_t)lake_scan_parallelism));
    if (_could_split && _could_split_physically && _enable_lake_prepared_physical_split_scan) {
        const bool has_more_scan_ranges = builder->has_more_scan_ranges();
        const size_t max_degree_of_parallelism = builder->max_degree_of_parallelism();
        builder = pipeline::make_lake_prepared_physical_split_morsel_queue_builder(
                builder->take_morsels(), has_more_scan_ranges, max_degree_of_parallelism, splitted_scan_rows);
    } else {
        builder = pipeline::make_olap_dynamic_morsel_queue_builder_from(std::move(builder));
    }
    if (_could_split) {
        builder->set_has_more_from_split(true);
    }
    return builder;
}

Status LakeDataSourceProvider::validate_grouped_scan() const {
    if (!_is_grouped_scan) return Status::OK();
    if (!_has_lake_scan_node) {
        return Status::InvalidArgument("grouped scan requires a lake scan node payload");
    }
    if ((_t_lake_scan_node.__isset.use_prepared_physical_split_scan &&
         _t_lake_scan_node.use_prepared_physical_split_scan) ||
        (_t_lake_scan_node.__isset.sorted_by_keys_per_tablet && _t_lake_scan_node.sorted_by_keys_per_tablet) ||
        (_t_lake_scan_node.__isset.output_chunk_by_bucket && _t_lake_scan_node.output_chunk_by_bucket) ||
        (_t_lake_scan_node.__isset.enable_global_late_materialization &&
         _t_lake_scan_node.enable_global_late_materialization)) {
        return Status::InvalidArgument(
                "grouped scan does not support prepared physical split, sorted/bucket output or global late "
                "materialization");
    }
    return Status::OK();
}

Status LakeDataSourceProvider::validate_scan_range(const TScanRange& range) const {
    RETURN_IF_ERROR(validate_grouped_scan());
    if (!_is_grouped_scan) {
        return range.__isset.grouped_range_task
                       ? Status::InvalidArgument("grouped range task requires LAKE_GROUPED_SCAN_NODE")
                       : Status::OK();
    }
    if (!range.__isset.internal_scan_range || !range.__isset.grouped_range_task) {
        return Status::InvalidArgument("grouped scan requires an internal range and grouped task envelope");
    }
    ASSIGN_OR_RETURN(auto task, decode_range_group_task(range.grouped_range_task));
    const auto& internal = range.internal_scan_range;
    if (!internal.__isset.bucket_sequence || internal.bucket_sequence != task->group_id) {
        return Status::InvalidArgument("grouped scan bucket sequence must match its task group ID");
    }
    int64_t version = 0;
    auto [end, error] =
            std::from_chars(internal.version.data(), internal.version.data() + internal.version.size(), version);
    if (internal.tablet_id <= 0 || error != std::errc{} || end != internal.version.data() + internal.version.size() ||
        version <= 0) {
        return Status::InvalidArgument("grouped scan requires a physical tablet and captured positive source version");
    }
    return Status::OK();
}

void LakeDataSourceProvider::prepare_morsel_queues(
        const std::vector<TScanRangeParams>& scan_ranges,
        const std::map<int32_t, std::vector<TScanRangeParams>>& scan_ranges_per_driver_seq,
        bool enable_tablet_internal_parallel) {
    // Without per-driver ranges, the single split decision reads all the tablets at once. A grouped scan reads no
    // metadata to decide. Without prepared split, the decision reads metadata only when the tablets are fewer than
    // pipeline_dop, which the per-driver assignment does not produce.
    _preloaded_tablet_num_rows.clear();
    const int32_t threshold = config::lake_tablet_num_rows_parallel_load_threshold;
    if (scan_ranges_per_driver_seq.empty() || !enable_tablet_internal_parallel || _is_grouped_scan ||
        !_enable_lake_prepared_physical_split_scan || threshold <= 0) {
        return;
    }
    std::vector<TScanRangeParams> all_ranges;
    size_t num_total_scan_ranges = scan_ranges.size();
    auto collect = [&](const std::vector<TScanRangeParams>& ranges) {
        for (const auto& range : ranges) {
            if ((range.__isset.empty && range.empty) || !range.scan_range.__isset.internal_scan_range) {
                continue;
            }
            all_ranges.push_back(range);
        }
    };
    collect(scan_ranges);
    for (const auto& [_, ranges] : scan_ranges_per_driver_seq) {
        num_total_scan_ranges += ranges.size();
        collect(ranges);
    }
    // The split decisions read serially below the threshold anyway: loading here would only read everything twice.
    if (num_total_scan_ranges < static_cast<size_t>(threshold)) {
        return;
    }
    // The same dynamic partition pruning as convert_scan_range_to_morsel_queue_builder(): do not load the metadata of
    // a tablet that no driver scans.
    if (!_partition_conjunct_ctxs.empty() && _runtime_state != nullptr) {
        const auto* tuple_desc = _runtime_state->desc_tbl().get_tuple_descriptor(_t_lake_scan_node.tuple_id);
        std::vector<TScanRangeParams> pruned;
        if (prune_scan_ranges_by_partition_conjuncts(_runtime_state, tuple_desc, _partition_conjunct_ctxs, all_ranges,
                                                     &pruned)
                    .ok()) {
            all_ranges = std::move(pruned);
        }
    }
    // Keep the counts, so that the split decisions of the drivers do not look the metadata up again.
    std::vector<int64_t> num_rows;
    auto st = _get_tablet_num_rows(all_ranges, num_total_scan_ranges, &num_rows);
    if (!st.ok()) {
        // Not reported here: the split decision that needs the metadata reads it again and reports it.
        LOG(WARNING) << "Fail to load the tablet metadata of scan node " << _plan_node_id << ": " << st;
        return;
    }
    for (size_t i = 0; i < all_ranges.size(); ++i) {
        _preloaded_tablet_num_rows[all_ranges[i].scan_range.internal_scan_range.tablet_id] = num_rows[i];
    }
}

StatusOr<bool> LakeDataSourceProvider::_could_tablet_internal_parallel(
        const std::vector<TScanRangeParams>& scan_ranges, int32_t pipeline_dop, size_t num_total_scan_ranges,
        TTabletInternalParallelMode::type tablet_internal_parallel_mode, int64_t* scan_parallelism,
        int64_t* splitted_scan_rows) const {
    bool force_split = tablet_internal_parallel_mode == TTabletInternalParallelMode::type::FORCE_SPLIT;
    // Enough tablets to fill pipeline_dop normally means no split is needed. But that count-based gate is
    // blind to tablet-size skew: a single oversized tablet becomes an un-splittable morsel that one driver
    // scans with a single io task (its sibling io-task slots idle), turning it into a long-tail straggler.
    // Only the lake prepared-physical-split scan can break such a tablet into parallel sub-range morsels,
    // so the skew override is gated on that optimization; with it off we keep the original count-based gate
    // verbatim (and pay no extra tablet-metadata lookups).
    if (!force_split && num_total_scan_ranges >= pipeline_dop && !_enable_lake_prepared_physical_split_scan) {
        return false;
    }

    std::vector<int64_t> tablet_num_rows;
    RETURN_IF_ERROR(_get_tablet_num_rows(scan_ranges, num_total_scan_ranges, &tablet_num_rows));
    int64_t num_table_rows = 0;
    int64_t max_tablet_rows = 0;
    for (int64_t rows : tablet_num_rows) {
        num_table_rows += rows;
        max_tablet_rows = std::max(max_tablet_rows, rows);
    }

    ASSIGN_OR_RETURN(*splitted_scan_rows, _compute_splitted_scan_rows());

    // Skew detection (only meaningful under prepared-physical-split, see the gate above). A tablet is a
    // straggler worth splitting when it is BOTH (a) big enough that TabletReader::open will actually split
    // it -- same lake_tablet_rows_splitted_ratio threshold, so "gate lets it through" matches "reader
    // really splits it", no wasted pass; AND (b) larger than its per-driver ideal share by skew_split_ratio.
    // The ideal-share denominator is scan_ranges.size() -- THIS call's slice -- NOT the fragment-wide
    // num_total_scan_ranges: under group execution / colocate, convert_scan_range_to_morsel_queue_builder
    // runs once per driver sequence with only that driver's slice of ranges (see
    // ScanNode::convert_scan_range_to_morsel_queue_factory), while num_total_scan_ranges stays the global
    // total. num_table_rows/max_tablet_rows above are summed over the slice, so the denominator must share
    // that scope -- otherwise a uniform layout with one big tablet per driver (slice_rows / global_dop) would
    // look skewed and split when it should not. In the non-group path scan_ranges.size() equals
    // num_total_scan_ranges, so this is unchanged there.
    const int64_t effective_dop = std::max<int64_t>(1, std::min<int64_t>(scan_ranges.size(), pipeline_dop));
    const int64_t ideal_share_rows = num_table_rows / effective_dop;
    const bool has_skewed_big_tablet =
            _enable_lake_prepared_physical_split_scan &&
            max_tablet_rows >= *splitted_scan_rows * config::lake_tablet_rows_splitted_ratio &&
            max_tablet_rows > ideal_share_rows * _runtime_state->lake_tablet_internal_parallel_skew_split_ratio();

    // Count-based gate, now overridable by a skewed big tablet.
    if (!force_split && num_total_scan_ranges >= pipeline_dop && !has_skewed_big_tablet) {
        return false;
    }
    *scan_parallelism = num_table_rows / *splitted_scan_rows;

    if (force_split) {
        return true;
    }

    // A skewed big tablet justifies split on its own, even if the row-sum-based scan_parallelism is low
    // (e.g. the straggler plus many tiny tablets); the sum would otherwise average the single peak away.
    bool could = *scan_parallelism >= pipeline_dop ||
                 *scan_parallelism >= config::tablet_internal_parallel_min_scan_dop || has_skewed_big_tablet;
    // if don't use tablet internal parallel scan, we choose the number of tablets as the dop of scan node
    // which is the same as olap scan
    if (!could) {
        *scan_parallelism = scan_ranges.size();
    }

    return could;
}

Status LakeDataSourceProvider::_get_tablet_num_rows(const std::vector<TScanRangeParams>& scan_ranges,
                                                    size_t num_total_scan_ranges,
                                                    std::vector<int64_t>* tablet_num_rows) const {
    tablet_num_rows->assign(scan_ranges.size(), 0);
    auto read_one = [&](size_t i) -> Status {
        const auto& internal_scan_range = scan_ranges[i].scan_range.internal_scan_range;
        int64_t version = std::stoll(internal_scan_range.version);
        auto rows_or = _tablet_manager->get_tablet_num_rows(internal_scan_range.tablet_id, version);
        if (!rows_or.ok()) {
            return as_lake_meta_version_status(internal_scan_range, version, rows_or.status());
        }
        (*tablet_num_rows)[i] = static_cast<int64_t>(rows_or.value());
        return Status::OK();
    };
    // The counts that prepare_morsel_queues() has read for all the drivers.
    std::vector<size_t> to_read;
    for (size_t i = 0; i < scan_ranges.size(); ++i) {
        auto it = _preloaded_tablet_num_rows.find(scan_ranges[i].scan_range.internal_scan_range.tablet_id);
        if (it != _preloaded_tablet_num_rows.end()) {
            (*tablet_num_rows)[i] = it->second;
        } else {
            to_read.push_back(i);
        }
    }
    const int32_t threshold = config::lake_tablet_num_rows_parallel_load_threshold;
    ThreadPool* pool = _metadata_load_pool;
    if (pool == nullptr && RuntimeEnv::GetInstance() != nullptr) {
        pool = RuntimeEnv::GetInstance()->load_segment_thread_pool();
    }
    // The threshold counts the tablets of the whole fragment: when FE assigns the ranges per driver, this runs once
    // per driver sequence with only that driver's slice, one slice after another.
    if (threshold <= 0 || num_total_scan_ranges < static_cast<size_t>(threshold) || pool == nullptr) {
        for (size_t i : to_read) {
            RETURN_IF_ERROR(read_one(i));
        }
        return Status::OK();
    }
    // A tablet whose metadata is cached is read here, without a task, so that a hot query never waits in the pool
    // behind other queries' reads.
    std::vector<size_t> misses;
    for (size_t i : to_read) {
        const auto& range = scan_ranges[i].scan_range.internal_scan_range;
        const auto location = _tablet_manager->tablet_metadata_location(range.tablet_id, std::stoll(range.version));
        auto metadata = _tablet_manager->metacache()->lookup_tablet_metadata(
                lake::MetacacheKey::tablet_metadata(location), /*count_stats=*/false);
        if (metadata != nullptr) {
            // The sum that get_tablet_num_rows() computes, without looking the metadata up again.
            int64_t num_rows = 0;
            for (const auto& rowset : metadata->rowsets()) {
                num_rows += rowset.num_rows();
            }
            (*tablet_num_rows)[i] = num_rows;
        } else {
            misses.push_back(i);
        }
    }
    if (misses.size() <= 1) {
        for (size_t i : misses) {
            RETURN_IF_ERROR(read_one(i));
        }
        return Status::OK();
    }

    // One task per tablet: on a cold node each read is a remote GET. ParallelTaskRunner carries this thread's trace and
    // remote read context, the query's here, into the tasks; they also charge their memory to this thread's tracker.
    //
    // A bundled partition keeps the metadata of all its tablets in one file. The first read of the partition probes
    // for a per-tablet file, finds none, reads the bundle and remembers that the partition is bundled; later reads go
    // to the bundle directly, and concurrent reads of it share one IO. Read the first tablet of every partition before
    // the others, so that the others do not each send that probe to the object store. A range without a partition id
    // counts as a partition of its own.
    std::vector<size_t> first_of_partition;
    std::vector<size_t> others;
    std::set<std::pair<bool, int64_t>> seen_partitions;
    for (size_t i : misses) {
        const auto& range = scan_ranges[i].scan_range.internal_scan_range;
        auto key = range.__isset.partition_id ? std::make_pair(true, range.partition_id)
                                              : std::make_pair(false, range.tablet_id);
        (seen_partitions.insert(key).second ? first_of_partition : others).push_back(i);
    }
    ScopedRemoteReadContext remote_read_scope(query_remote_read_context(_runtime_state));
    MemTracker* mem_tracker = CurrentThread::mem_tracker();
    auto token = pool->new_token(ThreadPool::ExecutionMode::CONCURRENT);
    auto read_in_parallel = [&](const std::vector<size_t>& indexes) -> Status {
        lake::ParallelTaskRunner runner(token.get());
        for (size_t i : indexes) {
            runner.run([&read_one, mem_tracker, i]() {
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(mem_tracker);
                return read_one(i);
            });
        }
        return runner.join();
    };
    RETURN_IF_ERROR(read_in_parallel(first_of_partition));
    return read_in_parallel(others);
}

StatusOr<int64_t> LakeDataSourceProvider::_compute_splitted_scan_rows() const {
    // splitted_scan_rows is restricted in the range [min_splitted_scan_rows, effective max]. Under the
    // prepared physical split scan a child morsel reuses the seed's prepared range (cheap), so cap the
    // upper bound lower to cut big tablets into finer morsels that fill more otherwise-idle drivers.
    // std::min keeps it never coarser than the shared default (an over-large config just degrades to the
    // default); the min_splitted_scan_rows clamp below still guarantees >= one pipeline chunk per morsel.
    int64_t max_splitted_scan_rows = config::tablet_internal_parallel_max_splitted_scan_rows;
    if (_enable_lake_prepared_physical_split_scan) {
        max_splitted_scan_rows = std::min(max_splitted_scan_rows, config::lake_prepared_split_max_splitted_scan_rows);
    }
    const size_t scan_row_bytes = estimated_scan_row_bytes();
    RETURN_IF(scan_row_bytes == 0, Status::InternalError("estimated scan row bytes is not initialized"));
    int64_t split_rows = config::tablet_internal_parallel_max_splitted_scan_bytes / scan_row_bytes;
    split_rows = std::max(config::tablet_internal_parallel_min_splitted_scan_rows,
                          std::min(split_rows, max_splitted_scan_rows));
    return split_rows;
}

StatusOr<bool> LakeDataSourceProvider::_could_split_tablet_physically(
        const std::vector<TScanRangeParams>& scan_ranges) const {
    // Keys type needn't merge or aggregate.
    int64_t version = std::stoll(scan_ranges[0].scan_range.internal_scan_range.version);
    KeysType keys_type;
#ifdef BE_TEST
    ASSIGN_OR_RETURN(
            auto first_tablet_schema,
            _tablet_manager->get_tablet_schema(scan_ranges[0].scan_range.internal_scan_range.tablet_id, &version));
    keys_type = first_tablet_schema->keys_type();
#else
    ASSIGN_OR_RETURN(
            auto first_tablet_schema,
            _tablet_manager->get_tablet_schema(scan_ranges[0].scan_range.internal_scan_range.tablet_id, &version));
    keys_type = first_tablet_schema->keys_type();
#endif

    const auto skip_aggr = _t_lake_scan_node.is_preaggregation;
    bool is_keys_type_matched = keys_type == PRIMARY_KEYS || keys_type == DUP_KEYS ||
                                ((keys_type == UNIQUE_KEYS || keys_type == AGG_KEYS) && skip_aggr);

    return is_keys_type_matched;
}

} // namespace starrocks::connector
