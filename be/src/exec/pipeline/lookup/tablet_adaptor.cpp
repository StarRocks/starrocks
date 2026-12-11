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

#include "exec/pipeline/lookup/tablet_adaptor.h"

#include <algorithm>
#include <limits>
#include <unordered_set>

#include "base/status.h"
#include "base/status_fmt.hpp"
#include "base/statusor.h"
#include "common/config_lake_fwd.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/query_remote_read.h"
#include "connector/lake/lake_global_late_materialization_context.h"
#include "exec/exec_env.h"
#include "exec/olap_scan_node.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/scan/glm_manager.h"
#include "exprs/column_access_path_resolver.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/extends_column_utils.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/rowset.h"
#include "storage/lake/table_schema_service.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/metadata_util.h"
#include "storage/rowset/rowid_range_option.h"
#include "storage/storage_engine.h"
#include "storage/storage_env.h"
#include "storage/tablet_manager.h"
#include "storage/tablet_schema.h"

namespace starrocks {

namespace detail {

StatusOr<std::vector<ColumnAccessPathPtr>> init_access_paths(const std::vector<TColumnAccessPath>& column_access_paths,
                                                             RuntimeState* state, ObjectPool* pool) {
    std::vector<ColumnAccessPathPtr> access_paths;
    auto path_resolver = make_column_access_path_resolver(state, pool);
    for (int i = 0; i < column_access_paths.size(); ++i) {
        auto st = ColumnAccessPath::create(column_access_paths[i], path_resolver);
        if (LIKELY(st.ok())) {
            access_paths.emplace_back(std::move(st.value()));
        } else {
            LOG(WARNING) << "Failed to create column access path: " << column_access_paths[i].type << "index: " << i
                         << ", error: " << st.status();
        }
    }
    return access_paths;
}

Status init_global_dicts_for_scan_node(RuntimeState* state, ObjectPool* pool, const TabletSchemaCSPtr& tablet_schema,
                                       const std::vector<SlotDescriptor*>& slots,
                                       ColumnIdToGlobalDictMap** global_dicts) {
    const auto* fragment_dict_state = state->fragment_dict_state();
    DCHECK(fragment_dict_state != nullptr);
    const auto& global_dict_map = fragment_dict_state->query_global_dicts();

    auto dicts = pool->add(new ColumnIdToGlobalDictMap());
    for (auto* slot : slots) {
        int32_t index = tablet_schema->field_index(slot->col_name());
        if (index < 0) {
            return Status::InternalError(fmt::format("invalid field name: {}", slot->col_name()));
        }
        auto iter = global_dict_map.find(slot->id());
        if (iter != global_dict_map.end()) {
            auto& dict_map = iter->second.first;
            dicts->emplace(index, const_cast<GlobalDictMap*>(&dict_map));
        } else if (slot->type().type == TYPE_INT && is_string_type(tablet_schema->column(index).type())) {
            // The plan typed this slot as the dictionary code while storage holds the string, so the
            // caller is asking to read it dictionary-encoded. Skipping quietly leaves the reader to
            // return the raw string into an int column, which surfaces far away as a decode failure
            // against a "key" that is really string bytes, or as an out-of-bounds access.
            return Status::InternalError(
                    fmt::format("no global dict for slot {} ({}), which the plan reads as a dictionary code; "
                                "query_global_dicts carries {} entries",
                                slot->id(), slot->col_name(), global_dict_map.size()));
        }
    }
    *global_dicts = dicts;
    return Status::OK();
}

Status init_read_schema(const TabletSchemaCSPtr& tablet_schema, const std::vector<SlotDescriptor*>& slots,
                        starrocks::Schema* read_schema) {
    std::vector<uint32_t> scanner_columns;
    for (const auto* slot : slots) {
        int32_t index = tablet_schema->field_index(slot->col_name());
        if (index < 0) {
            return Status::InternalError(fmt::format("invalid field name: {}", slot->col_name()));
        }
        scanner_columns.push_back(static_cast<uint32_t>(index));
    }
    std::sort(scanner_columns.begin(), scanner_columns.end());
    *read_schema = ChunkHelper::convert_schema(tablet_schema, scanner_columns);
    return Status::OK();
}

// Set up the encoded and output schema of a lookup iterator the way TabletReader does for a scan.
// Without it, output_schema() still types a global-dict column as the string. The plain dict path
// gets away with that because it swaps its own code column into the chunk, but the force-encode
// path builds its global-id column from output_schema() and then writes codes into it as a
// LowCardDictColumn. A string column there gets its offsets overwritten, and the corruption only
// surfaces later, e.g. as std::length_error when the fetched chunk is appended.
Status init_iterator_schema(ChunkIterator* iter, ColumnIdToGlobalDictMap* global_dicts) {
    static const std::unordered_set<uint32_t> kNoUnusedOutputColumns;
    DCHECK(global_dicts != nullptr);
    RETURN_IF_ERROR(iter->init_encoded_schema(*global_dicts));
    return iter->init_output_schema(kNoUnusedOutputColumns);
}

} // namespace detail

class OlapScanTabletAdaptor final : public LookUpTabletAdaptor {
public:
    OlapScanTabletAdaptor() = default;
    ~OlapScanTabletAdaptor() override = default;

    Status capture(GlobalLateMaterilizationContext* glm_ctx) override {
        _glm_ctx = (OlapScanLazyMaterializationContext*)glm_ctx;
        return Status::OK();
    }

    Status init(int64_t tablet_id) override;

    Status init_schema(RuntimeState* state) override;

    Status init_access_path(RuntimeState* state, ObjectPool* pool) override;

    Status init_global_dicts(RuntimeState* state, ObjectPool* pool, const std::vector<SlotDescriptor*>& slots) override;

    Status init_read_columns(const std::vector<SlotDescriptor*>& slots) override;

    StatusOr<ChunkIteratorPtr> get_iterator(int64_t rssid, SparseRange<rowid_t> row_id_range) override;

    const OlapReaderStatistics& stats() const override { return _stats; }

private:
    TabletSharedPtr _tablet;
    TabletSchemaCSPtr _tablet_schema;
    starrocks::Schema _read_schema;
    std::vector<RowsetSharedPtr> _captured_rowsets;
    OlapReaderStatistics _stats;
    std::vector<ColumnAccessPathPtr> _column_access_paths;
    ColumnIdToGlobalDictMap* _global_dicts = nullptr;
    OlapScanLazyMaterializationContext* _glm_ctx = nullptr;
    bool _use_page_cache = false;
};

class LakeScanTabletAdaptor final : public LookUpTabletAdaptor {
public:
    LakeScanTabletAdaptor() = default;
    ~LakeScanTabletAdaptor() override = default;

    Status capture(GlobalLateMaterilizationContext* glm_ctx) override {
        _glm_ctx = (LakeScanLazyMaterializationContext*)glm_ctx;
        return Status::OK();
    }

    Status init(int64_t tablet_id) override;

    Status init_schema(RuntimeState* state) override;

    Status init_access_path(RuntimeState* state, ObjectPool* pool) override;

    Status init_global_dicts(RuntimeState* state, ObjectPool* pool, const std::vector<SlotDescriptor*>& slots) override;

    Status init_read_columns(const std::vector<SlotDescriptor*>& slots) override;

    StatusOr<ChunkIteratorPtr> get_iterator(int64_t rssid, SparseRange<rowid_t> row_id_range) override;

    const OlapReaderStatistics& stats() const override { return _stats; }

    // By the rule of the segment opens of a query scan.
    bool should_open_row_locators_in_parallel() const override {
        return lake::should_open_segments_in_parallel(ReaderType::READER_QUERY);
    }

private:
    lake::VersionedTablet _tablet;
    int64_t _tablet_id = 0;
    TabletSchemaCSPtr _tablet_schema;
    starrocks::Schema _read_schema;
    OlapReaderStatistics _stats;
    std::vector<ColumnAccessPathPtr> _column_access_paths;
    ColumnIdToGlobalDictMap* _global_dicts = nullptr;
    LakeScanLazyMaterializationContext* _glm_ctx = nullptr;
    std::vector<lake::RowsetPtr> _rowsets;
    bool _use_page_cache = false;
    LakeIOOptions _lake_io_opts;
};

Status OlapScanTabletAdaptor::init(int64_t tablet_id) {
    TabletManager* tablet_manager = StorageEngine::instance()->tablet_manager();
    ASSIGN_OR_RETURN(_tablet, tablet_manager->get_tablet_by_id(tablet_id, false));
    return Status::OK();
}

Status OlapScanTabletAdaptor::init_schema(RuntimeState* state) {
    _use_page_cache = state->use_page_cache();
    const auto& thrift_olap_scan_node = _glm_ctx->scan_node();

    if (thrift_olap_scan_node.__isset.schema_id && thrift_olap_scan_node.schema_id > 0 &&
        thrift_olap_scan_node.schema_id == _tablet->tablet_schema()->id()) {
        _tablet_schema = _tablet->tablet_schema();
    } else {
        // if column_desc come from fe, reset tablet schema
        if (thrift_olap_scan_node.__isset.columns_desc && !thrift_olap_scan_node.columns_desc.empty() &&
            thrift_olap_scan_node.columns_desc[0].col_unique_id >= 0) {
            auto columns_desc_copy = thrift_olap_scan_node.columns_desc;
            Status preprocess_status = preprocess_default_expr_for_tcolumns(columns_desc_copy);
            WARN_IF_ERROR(preprocess_status, "Failed to preprocess default_expr in olap_scan_tablet_adaptor");
            ASSIGN_OR_RETURN(_tablet_schema, TabletSchema::copy(*_tablet->tablet_schema(), columns_desc_copy));
        } else {
            _tablet_schema = _tablet->tablet_schema();
        }
    }

    return Status::OK();
}

Status OlapScanTabletAdaptor::init_access_path(RuntimeState* state, ObjectPool* pool) {
    using namespace detail;
    const auto& scan_node = _glm_ctx->scan_node();
    size_t next_unique_id = scan_node.next_uniq_id;
    ASSIGN_OR_RETURN(_column_access_paths, init_access_paths(scan_node.column_access_paths, state, pool));
    ASSIGN_OR_RETURN(_tablet_schema,
                     extend_schema_by_access_paths(_tablet_schema, next_unique_id, _column_access_paths));
    return Status::OK();
}

Status OlapScanTabletAdaptor::init_global_dicts(RuntimeState* state, ObjectPool* pool,
                                                const std::vector<SlotDescriptor*>& slots) {
    using namespace detail;
    return init_global_dicts_for_scan_node(state, pool, _tablet_schema, slots, &_global_dicts);
}

Status OlapScanTabletAdaptor::init_read_columns(const std::vector<SlotDescriptor*>& slots) {
    using namespace detail;
    return init_read_schema(_tablet_schema, slots, &_read_schema);
}

auto OlapScanTabletAdaptor::get_iterator(int64_t rssid, SparseRange<rowid_t> row_id_range)
        -> StatusOr<ChunkIteratorPtr> {
    RowsetSharedPtr target;
    int32_t segment_id;

    target = _glm_ctx->get_rowset(_tablet->tablet_id(), rssid, &segment_id);

    if (target == nullptr) {
        return Status::InternalError(fmt::format("not found rssid:{}", rssid));
    }

    auto rowid_range = std::make_shared<SparseRange<>>();
    *rowid_range = std::move(row_id_range);
    RowsetReadOptions rs_opts;
    rs_opts.rowid_range_option = std::make_shared<RowidRangeOption>();
    rs_opts.profile = nullptr;
    // Honor the same page-cache policy as the normal scan (RuntimeState::use_page_cache(),
    // which already respects the disable_storage_page_cache config and the session var).
    // Otherwise the lookup bypasses StoragePageCache and re-decompresses every fetched
    // column page per row locator. See olap_chunk_source.cpp.
    rs_opts.use_page_cache = _use_page_cache;
    rs_opts.stats = &_stats;
    rs_opts.global_dictmaps = _global_dicts;
    rs_opts.column_access_paths = &_column_access_paths;
    rs_opts.tablet_schema = _tablet_schema;
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS) {
        rs_opts.is_primary_keys = true;
        rs_opts.version = _glm_ctx->get_rowsets_version(_tablet->tablet_id());
    }

    const auto* segment = target->segments()[segment_id].get();
    rs_opts.rowid_range_option->add(target.get(), segment, rowid_range, true);

    std::vector<ChunkIteratorPtr> iters;
    RETURN_IF_ERROR(target->get_segment_iterators(_read_schema, rs_opts, &iters));

    DCHECK_EQ(1, iters.size());
    if (iters.size() != 1) {
        return Status::InternalError("unexpected iterators from rowset");
    }
    RETURN_IF_ERROR(detail::init_iterator_schema(iters[0].get(), _global_dicts));

    return iters[0];
}

Status LakeScanTabletAdaptor::init(int64_t tablet_id) {
    _tablet_id = tablet_id;
    return Status::OK();
}

Status LakeScanTabletAdaptor::init_schema(RuntimeState* state) {
    const auto cache_options = _glm_ctx->get_cache_options(_tablet_id);
    _use_page_cache = state->use_page_cache() && cache_options.use_page_cache;
    _lake_io_opts.fill_data_cache = cache_options.fill_data_cache;
    _lake_io_opts.fill_metadata_cache = cache_options.fill_metadata_cache;
    _lake_io_opts.skip_disk_cache = cache_options.skip_disk_cache;
    // The rows are fetched for this query: its remote reads, here and in the lookups that follow, are the query's.
    _lake_io_opts.remote_read = query_remote_read_context(state);
    ScopedRemoteReadContext remote_read_scope(_lake_io_opts.remote_read);
    auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
    const auto& lake_scan_node = _glm_ctx->scan_node();

    auto version = _glm_ctx->get_rowsets_version(_tablet_id);
    ASSIGN_OR_RETURN(_tablet, tablet_mgr->get_tablet(_tablet_id, version));

    if (lake_scan_node.__isset.schema_key) {
        const auto& t_schema_key = lake_scan_node.schema_key;
        TableSchemaKeyPB schema_key_pb;
        schema_key_pb.set_schema_id(t_schema_key.schema_id);
        schema_key_pb.set_db_id(t_schema_key.db_id);
        schema_key_pb.set_table_id(t_schema_key.table_id);
        ASSIGN_OR_RETURN(_tablet_schema, tablet_mgr->table_schema_service()->get_schema_for_scan(
                                                 schema_key_pb, _tablet_id, state->query_id(),
                                                 state->fragment_runtime_state()->fe_addr(), _tablet.metadata()));
    } else {
        _tablet_schema = _tablet.get_schema();
    }

    if (_tablet_schema == nullptr) {
        return Status::InternalError("lake tablet schema is nullptr");
    }
    return Status::OK();
}

Status LakeScanTabletAdaptor::init_access_path(RuntimeState* state, ObjectPool* pool) {
    using namespace detail;

    const auto& scan_node = _glm_ctx->scan_node();
    size_t next_unique_id = scan_node.next_uniq_id;
    ASSIGN_OR_RETURN(_column_access_paths, init_access_paths(scan_node.column_access_paths, state, pool));
    ASSIGN_OR_RETURN(_tablet_schema,
                     extend_schema_by_access_paths(_tablet_schema, next_unique_id, _column_access_paths));
    return Status::OK();
}

Status LakeScanTabletAdaptor::init_global_dicts(RuntimeState* state, ObjectPool* pool,
                                                const std::vector<SlotDescriptor*>& slots) {
    using namespace detail;
    return init_global_dicts_for_scan_node(state, pool, _tablet_schema, slots, &_global_dicts);
}

Status LakeScanTabletAdaptor::init_read_columns(const std::vector<SlotDescriptor*>& slots) {
    using namespace detail;
    return init_read_schema(_tablet_schema, slots, &_read_schema);
}

auto LakeScanTabletAdaptor::get_iterator(int64_t rssid, SparseRange<rowid_t> row_id_range)
        -> StatusOr<ChunkIteratorPtr> {
    if (rssid < 0 || rssid > std::numeric_limits<uint32_t>::max()) {
        return Status::InternalError(fmt::format("invalid lake rssid:{}", rssid));
    }

    lake::RowsetPtr target;
    int32_t target_segment_idx = -1;
    uint32_t lake_rssid = static_cast<uint32_t>(rssid);

    target = _glm_ctx->get_rowset(static_cast<int32_t>(_tablet_id), static_cast<int32_t>(lake_rssid),
                                  &target_segment_idx);

    if (target == nullptr) {
        auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
        _rowsets = lake::Rowset::get_rowsets(tablet_mgr, _tablet.metadata());
        target = _glm_ctx->get_rowset(_rowsets, static_cast<int32_t>(lake_rssid), &target_segment_idx);
    }

    if (target == nullptr) {
        return Status::InternalError(fmt::format("not found lake rssid:{} in tablet_id:{}", rssid, _tablet_id));
    }

    // The rows are in one segment: open just that one. Opening the whole rowset would read the footer of every segment
    // of it, one after another, and reading it would open them again. This takes a rowset whose loaded segments are
    // indexed by their position in segment_metas() (can_hold_segments()): there |target_segment_idx|, a position in
    // segment_metas(), is both what load_segment_at() opens and the slot of the segment in the vector that the
    // prepared read takes, whose other slots stay null and are skipped. A partial-compaction rowset trims the head of
    // that vector and a segment-range rowset starts it at its range, so those keep opening and reading the rowset.
    std::vector<lake::SegmentPtr> segments;
    const bool segments_indexed_by_meta_pos = target->can_hold_segments();
    if (segments_indexed_by_meta_pos) {
        if (target_segment_idx < 0 || target_segment_idx >= target->num_segments()) {
            return Status::InternalError(
                    fmt::format("invalid segment index:{} for lake rssid:{}", target_segment_idx, rssid));
        }
#if !defined(BE_TEST)
        // Rowset::load_segments() checks the memory limit before it opens segments; so does this path.
        RETURN_IF_ERROR(tls_thread_status.mem_tracker()->check_mem_limit("LoadSegments"));
#endif
        segments.resize(target->num_segments());
        ASSIGN_OR_RETURN(segments[target_segment_idx],
                         target->load_segment_at(target_segment_idx, _lake_io_opts, &_stats));
    } else {
        ASSIGN_OR_RETURN(segments, target->segments(_lake_io_opts));
    }
    if (target_segment_idx < 0 || target_segment_idx >= segments.size()) {
        return Status::InternalError(
                fmt::format("invalid segment index:{} for lake rssid:{}", target_segment_idx, rssid));
    }

    auto rowid_range = std::make_shared<SparseRange<>>();
    *rowid_range = std::move(row_id_range);

    RowsetReadOptions rs_opts;
    rs_opts.rowid_range_option = std::make_shared<RowidRangeOption>();
    rs_opts.profile = nullptr;
    // Honor both the query-level page-cache setting and this tablet's scan-range cache policy.
    rs_opts.use_page_cache = _use_page_cache;
    rs_opts.lake_io_opts = _lake_io_opts;
    rs_opts.stats = &_stats;
    rs_opts.global_dictmaps = _global_dicts;
    rs_opts.column_access_paths = &_column_access_paths;
    rs_opts.tablet_schema = _tablet_schema;
    if (_tablet_schema->keys_type() == KeysType::PRIMARY_KEYS) {
        rs_opts.is_primary_keys = true;
        rs_opts.version = _glm_ctx->get_rowsets_version(_tablet_id);
    }

    const auto* segment = segments[target_segment_idx].get();
    // A GLM point-lookup must return exactly the rows at the requested locators: the consumer accumulates
    // the fetched rows and materializes them by a permutation built over the full locator set. Yielding no
    // row would leave the accumulated chunk shorter than the permutation (silent wrong rows, or a
    // null-chunk deref when every locator is lost). So a null segment -- which, unlike a scan, this path
    // cannot tolerate -- must fail cleanly here whether or not experimental_lake_ignore_lost_segment is on.
    if (segment == nullptr) {
        return Status::InternalError(fmt::format(
                "null segment (index:{}) for lake rssid:{}{}", target_segment_idx, rssid,
                config::experimental_lake_ignore_lost_segment
                        ? " (a segment lost + tolerated by experimental_lake_ignore_lost_segment; a point lookup "
                          "cannot locate rows in it)"
                        : " (unexpected: experimental_lake_ignore_lost_segment is off)"));
    }
    rs_opts.rowid_range_option->add(target.get(), segment, rowid_range, true);

    std::vector<ChunkIteratorPtr> iters;
    if (segments_indexed_by_meta_pos) {
        // Reads only the non-null prepared segment, the one opened above.
        ASSIGN_OR_RETURN(iters, target->read(_read_schema, rs_opts, segments));
    } else {
        ASSIGN_OR_RETURN(iters, target->read(_read_schema, rs_opts));
    }
    DCHECK_EQ(1, iters.size());
    if (iters.size() != 1) {
        return Status::InternalError("unexpected iterators from lake rowset");
    }
    RETURN_IF_ERROR(detail::init_iterator_schema(iters[0].get(), _global_dicts));

    return iters[0];
}

StatusOr<LookUpTabletAdaptorPtr> create_look_up_tablet_adaptor(RowPositionDescriptor::Type type) {
    switch (type) {
    case RowPositionDescriptor::Type::OLAP_SCAN:
        return std::make_unique<OlapScanTabletAdaptor>();
    case RowPositionDescriptor::Type::LAKE_SCAN:
        return std::make_unique<LakeScanTabletAdaptor>();
    default:
        return Status::NotSupported("unsupported RowPositionDescriptor type");
    }
}
} // namespace starrocks
