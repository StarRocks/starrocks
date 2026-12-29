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

#include "storage/lake/rowset.h"

#include <algorithm>
#include <future>
#include <set>
#include <unordered_set>

#include "base/debug/trace.h"
#include "base/phmap/phmap.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/datum_convert.h"
#include "column/fixed_length_column.h"
#include "common/config_exec_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/flexible_partial_update.h"
#include "fs/fs_factory.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/delete_predicates.h"
#include "storage/lake/column_mode_partial_update_handler.h"
#include "storage/lake/filenames.h"
#include "storage/lake/index_delta_group_loader.h"
#include "storage/lake/lake_delvec_loader.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/segment_metadata_filter.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/lake/tablet_writer.h"
#include "storage/rowset/rowid_range_option.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/short_key_range_option.h"
#include "storage/seek_range.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema_map.h"
#include "storage_primitive/empty_iterator.h"
#include "storage_primitive/projection_iterator.h"
#include "storage_primitive/schema_helper.h"
#include "storage_primitive/union_iterator.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

// Query-local range task validation.
#include "storage/query/range_group_task.h"

namespace starrocks::lake {

static bool cancel_requested(const std::atomic<bool>* flag) {
    return flag != nullptr && flag->load(std::memory_order_acquire);
}

static SegmentReadStateCache make_segment_read_state_cache(const PreparedSegmentReadState& state) {
    SegmentReadStateCache cache;
    if (state.has_pruned_scan_range()) {
        cache.scan_range = state.pruned_scan_range;
<<<<<<< HEAD
=======
        cache.bm25_match_filtered = state.bm25_match_filtered;
        cache.predicate_cache_index_proof = state.predicate_cache_index_proof;
>>>>>>> approved-change
    }
    if (state.has_rowid_bounds_cache()) {
        cache.seek_range_rowid_ranges = &state.seek_ranges_rowid_bounds;
        cache.tablet_rowid_range = &state.tablet_range_rowid_bounds;
    }
    return cache;
}

// The schema that rowset |rowset_index| of |tablet_metadata| was written with: the historical schema that
// rowset_to_schema maps it to, or else the tablet schema.
static const TabletSchemaPB& rowset_schema_pb(const TabletMetadataPB& tablet_metadata, int rowset_index) {
    const auto& rowset_to_schema = tablet_metadata.rowset_to_schema();
    auto it = rowset_to_schema.find(tablet_metadata.rowsets(rowset_index).id());
    if (it == rowset_to_schema.end()) {
        return tablet_metadata.schema();
    }
    auto schema_it = tablet_metadata.historical_schemas().find(it->second);
    CHECK(schema_it != tablet_metadata.historical_schemas().end());
    return schema_it->second;
}

// Whether get_seek_range() can decode a range for rowset |rowset_index| of |tablet_metadata|, written with
// |rowset_schema|: the rowset or its tablet has a range, and the rowset is not a primary-key one with a separate sort
// key, which get_seek_range() reads without a seek range. Only such a Rowset can need the current schema. The range
// checks come first: they are two field reads, and settle every rowset of a tablet without ranges (every
// hash-distributed tablet) before the sort key is looked at.
static bool may_decode_seek_range(const TabletMetadataPB& tablet_metadata, int rowset_index,
                                  const TabletSchema& rowset_schema) {
    if (!tablet_metadata.has_range() && !tablet_metadata.rowsets(rowset_index).has_range()) {
        return false;
    }
    return !rowset_schema.has_separate_primary_sort_key();
}

std::vector<RowsetPtr> Rowset::get_rowsets(TabletManager* tablet_mgr, const TabletMetadataPtr& tablet_metadata) {
    std::vector<RowsetPtr> rowsets;
    rowsets.reserve(tablet_metadata->rowsets_size());
    // Reuse the lookup result for each exact schema in this metadata snapshot. Key by address to keep different
    // protobufs separate even when they share a schema id.
    phmap::flat_hash_map<const TabletSchemaPB*, TabletSchemaPtr> schemas;
    // The Rowsets that can decode a seek range share one holder, so together they look the current schema up at most
    // once. It is created at the first such rowset and passed on to every later one; the constructor of a Rowset
    // that cannot decode a range drops it.
    std::shared_ptr<CurrentTabletSchemaHolder> current_tablet_schema;
    for (int i = 0, size = tablet_metadata->rowsets_size(); i < size; ++i) {
        const TabletSchemaPB* schema_pb = &rowset_schema_pb(*tablet_metadata, i);
        auto [it, inserted] = schemas.try_emplace(schema_pb);
        if (inserted) {
            it->second = GlobalTabletSchemaMap::Instance()->emplace(*schema_pb).first;
        }
        if (current_tablet_schema == nullptr && may_decode_seek_range(*tablet_metadata, i, *it->second)) {
            current_tablet_schema = std::make_shared<CurrentTabletSchemaHolder>(tablet_metadata);
        }
        rowsets.emplace_back(std::make_shared<Rowset>(tablet_mgr, tablet_metadata, i, 0 /* compaction_segment_limit */,
                                                      it->second, current_tablet_schema));
    }
    return rowsets;
}

Rowset::Rowset(TabletManager* tablet_mgr, int64_t tablet_id, const RowsetMetadataPB* metadata, int index,
               TabletSchemaPtr tablet_schema)
        : _tablet_mgr(tablet_mgr),
          _tablet_id(tablet_id),
          _metadata(metadata),
          _index(index),
          _tablet_schema(std::move(tablet_schema)),
          _parallel_load(config::enable_load_segment_parallel),
          _compaction_segment_limit(0) {}

Rowset::Rowset(TabletManager* tablet_mgr, TabletMetadataPtr tablet_metadata, int rowset_index,
               size_t compaction_segment_limit, TabletSchemaPtr tablet_schema,
               std::shared_ptr<CurrentTabletSchemaHolder> current_tablet_schema)
        : _tablet_mgr(tablet_mgr),
          _tablet_id(tablet_metadata->id()),
          _metadata(&tablet_metadata->rowsets(rowset_index)),
          _index(rowset_index),
          _tablet_schema(std::move(tablet_schema)),
          _tablet_metadata(std::move(tablet_metadata)),
          _current_tablet_schema(std::move(current_tablet_schema)),
          _parallel_load(config::enable_load_segment_parallel),
          _compaction_segment_limit(0) {
    if (_tablet_schema == nullptr) {
        _tablet_schema =
                GlobalTabletSchemaMap::Instance()->emplace(rowset_schema_pb(*_tablet_metadata, rowset_index)).first;
    }
    if (!may_decode_seek_range(*_tablet_metadata, rowset_index, *_tablet_schema)) {
        // get_seek_range() returns before it needs the current schema.
        _current_tablet_schema.reset();
    } else if (_current_tablet_schema == nullptr) {
        _current_tablet_schema = std::make_shared<CurrentTabletSchemaHolder>(_tablet_metadata);
    }
    DCHECK(_current_tablet_schema == nullptr ||
           _current_tablet_schema->tablet_metadata().get() == _tablet_metadata.get());

    // if segments are loaded in parallel, can not perform partial compaction, since
    // loaded segments might not be in the same sequence than that in rowset metadata
    if (is_overlapped() && compaction_segment_limit > 0 && !_parallel_load) {
        // check if ouput schema has `struct` column, if is, do not perform partial compaction
        bool skip_limit = false;
        for (const auto& column : _tablet_schema->columns()) {
            if (column.type() == LogicalType::TYPE_STRUCT) {
                skip_limit = true;
                break;
            }
        }
        _compaction_segment_limit = skip_limit ? 0 : compaction_segment_limit;
    } else {
        // every segment will be used
        _compaction_segment_limit = 0;
    }
}

Rowset::Rowset(TabletManager* tablet_mgr, TabletMetadataPtr tablet_metadata, int rowset_index, int32_t segment_start,
               int32_t segment_end)
        : _tablet_mgr(tablet_mgr),
          _tablet_id(tablet_metadata->id()),
          _metadata(&tablet_metadata->rowsets(rowset_index)),
          _index(rowset_index),
          _tablet_metadata(std::move(tablet_metadata)),
          _parallel_load(false), // Disable parallel load to ensure segment order
          _compaction_segment_limit(0),
          _segment_range_start(segment_start),
          _segment_range_end(segment_end) {
    DCHECK(segment_start >= 0);
    DCHECK(segment_end > segment_start);
    DCHECK(segment_end <= _metadata->segment_metas_size());

    auto rowset_id = _tablet_metadata->rowsets(rowset_index).id();
    if (_tablet_metadata->rowset_to_schema().empty() ||
        _tablet_metadata->rowset_to_schema().find(rowset_id) == _tablet_metadata->rowset_to_schema().end()) {
        _tablet_schema = GlobalTabletSchemaMap::Instance()->emplace(_tablet_metadata->schema()).first;
    } else {
        auto schema_id = _tablet_metadata->rowset_to_schema().at(rowset_id);
        CHECK(_tablet_metadata->historical_schemas().count(schema_id) > 0);
        _tablet_schema =
                GlobalTabletSchemaMap::Instance()->emplace(_tablet_metadata->historical_schemas().at(schema_id)).first;
    }
    if (may_decode_seek_range(*_tablet_metadata, rowset_index, *_tablet_schema)) {
        _current_tablet_schema = std::make_shared<CurrentTabletSchemaHolder>(_tablet_metadata);
    }
}

Rowset::~Rowset() {
    // A task that never fell back still holds its set here; take back exactly what was reported.
    // No lock: destruction means no other thread can still hold a reference to this Rowset.
    if (_held_segments_bytes != 0) {
        StorageMetrics::instance()->lake_compaction_held_segment_bytes.increment(-_held_segments_bytes);
        _held_segments_bytes = 0;
    }
    if (_tablet_metadata) {
        DCHECK_LT(_index, _tablet_metadata->rowsets_size())
                << "tablet metadata been modified before rowset been destroyed";
        DCHECK_EQ(_metadata, &_tablet_metadata->rowsets(_index))
                << "tablet metadata been modified during rowset been destroyed";
    }
}

const TabletSchemaCSPtr& CurrentTabletSchemaHolder::get() {
    TEST_SYNC_POINT_CALLBACK("CurrentTabletSchemaHolder::get::enter", this);
    // The lookup cannot fail, so call_once marking the work done cannot hide a failure.
    std::call_once(_once, [this] {
        TEST_SYNC_POINT_CALLBACK("CurrentTabletSchemaHolder::get::lookup", nullptr);
        _schema = GlobalTabletSchemaMap::Instance()->emplace(_tablet_metadata->schema()).first;
    });
    return _schema;
}

StatusOr<std::optional<SeekRange>> Rowset::get_seek_range(const TabletSchemaCSPtr& decoding_schema) const {
    // Range-distributed PK tablets with ORDER BY != PK persist their tablet/rowset
    // boundaries in PK space while segment pages are ordered by the independent sort key.
    // Such a boundary is not a contiguous segment seek range. Parent-tablet reads therefore
    // read a deduplicated shared segment in full; UNSHARE applies the PK range row-by-row.
    if (_tablet_schema->has_separate_primary_sort_key()) {
        return std::optional<SeekRange>{};
    }

    const TabletRangePB* range_pb = nullptr;
    if (_metadata->has_range()) {
        range_pb = &_metadata->range();
    } else if (_tablet_metadata != nullptr && _tablet_metadata->has_range()) {
        range_pb = &_tablet_metadata->range();
    }

    if (range_pb == nullptr) {
        return std::optional<SeekRange>{};
    }
    // The constructors give every Rowset with tablet metadata that gets here a holder (may_decode_seek_range()).
    DCHECK(_tablet_metadata == nullptr || _current_tablet_schema != nullptr);

    // By default, the SeekRange seeks into THIS rowset's segments, laid out per _tablet_schema
    // (for an old rowset, an archived historical schema with fewer sort-key columns than the current
    // tablet). The SeekRange's field ids are positional in the schema it is decoded with, so we MUST
    // decode with _tablet_schema for the positions to align with the segments. A range can be written at
    // a larger (later) sort-key arity than _tablet_schema -- a tablet-level fallback range is in the
    // current sort key, and a reshard that runs after a metadata-only trailing key add can stamp a
    // per-rowset range at a later arity onto an old rowset. create_seek_range_from projects such a wider
    // bound onto _tablet_schema's sort key, comparing the added columns' defaults (what old rows in this
    // rowset read) -- taken from the current tablet schema -- against the dropped trailing bound values.
    const auto& seek_schema = decoding_schema != nullptr ? decoding_schema : _tablet_schema;
    // This runs once per rowset per read. An exact decode -- every rowset written with the current sort key --
    // never reads the current schema, so it is looked up only for a wider bound, and then once for all the Rowsets
    // of a get_rowsets() call. Without tablet metadata there is no current schema to pass, as before.
    TabletSchemaCSPtr current_schema;
    if (_current_tablet_schema != nullptr && TabletRangeHelper::needs_current_schema(*range_pb, *seek_schema)) {
        current_schema = _current_tablet_schema->get();
    }

    // Do not use mem_pool here. SeekRange will reference the data owned by protobuf metadata,
    // and metadata lifetime is guaranteed to outlive rowset iterators.
    ASSIGN_OR_RETURN(auto range,
                     TabletRangeHelper::create_seek_range_from(*range_pb, seek_schema, nullptr, current_schema));
    return std::optional<SeekRange>(std::move(range));
}

Status Rowset::add_partial_compaction_segments_info(TxnLogPB_OpCompaction* op_compaction, TabletWriter* writer,
                                                    uint64_t& uncompacted_num_rows, uint64_t& uncompacted_data_size) {
    DCHECK(partial_segments_compaction());

    if (metadata().has_range()) {
        op_compaction->mutable_output_rowset()->mutable_range()->CopyFrom(metadata().range());
    }

    std::vector<LoadedSegment> segments;
    LakeIOOptions lake_io_opts{.fill_data_cache = true};
    SegmentReadOptions seg_options;
    seg_options.lake_io_opts = lake_io_opts;
    std::pair<std::vector<LoadedSegment>, std::vector<LoadedSegment>> not_used_segments;
    RETURN_IF_ERROR(load_segments(&segments, seg_options, &not_used_segments));

    bool clear_file_size_info = false;
    auto* output_rowset = op_compaction->mutable_output_rowset();

    // NOTE: segments order must be kept, always already compacted segments, then compacted new segments,
    //       at last uncompacted segments, otherwise it will have data consistency problem for tables like
    //       UNIQUE table

    // 1. add already compacted segments first
    auto& already_compacted_segments = not_used_segments.first;
    for (size_t i = 0; i < metadata().next_compaction_offset(); ++i) {
        auto* segment_meta = output_rowset->add_segment_metas();
        segment_meta->CopyFrom(metadata().segment_metas(i));
        if (already_compacted_segments[i].segment == nullptr) {
            // A null slot here is only expected when a physically-lost segment was tolerated by
            // experimental_lake_ignore_lost_segment; with the flag off it is an unexpected bug, so fail
            // loudly instead of silently mis-accounting.
            RETURN_ERROR_IF_FALSE(config::experimental_lake_ignore_lost_segment,
                                  fmt::format("unexpected null segment when collecting compacted segment info, "
                                              "tablet:{} rowset:{} segidx:{}",
                                              _tablet_id, metadata().id(), i));
            // Its file size is unknown, so drop the file-size info (like the get_data_size failure branch).
            // Still account its metadata row count so the output rowset's num_rows stays consistent with
            // the sum of the segment_metas we copied above.
            clear_file_size_info = true;
            uncompacted_num_rows += metadata().segment_metas(i).num_rows();
            continue;
        }
        StatusOr<int64_t> size_or = already_compacted_segments[i].segment->get_data_size();
        int64_t file_size = 0;
        if (size_or.ok()) {
            file_size = *size_or;
            segment_meta->set_size(file_size);
        } else {
            clear_file_size_info = true;
            LOG(WARNING) << "unable to get file size for segment " << metadata().segment_metas(i).filename()
                         << " for tablet " << _tablet_id
                         << " when collecting uncompacted segment info, error: " << size_or.status();
        }
        uncompacted_num_rows += already_compacted_segments[i].segment->num_rows();
        uncompacted_data_size += file_size;
    }

    // 2. add compacted segments in this round
    op_compaction->set_new_segment_offset(output_rowset->segment_metas_size());
    // For rowsets with sparse segment_idx, new compacted segments must use fresh ids that do not
    // collide with any remaining old segments copied into output_rowset.
    uint32_t next_segment_id = metadata().segment_metas_size() > 0 ? get_max_segment_idx(metadata()) + 1
                                                                   : output_rowset->segment_metas_size();
    for (const auto& file : writer->segments()) {
        file.to_proto(next_segment_id++, output_rowset->add_segment_metas());
    }
    op_compaction->set_new_segment_count(writer->segments().size());

    // 3. set next compaction offset
    output_rowset->set_next_compaction_offset(output_rowset->segment_metas_size());

    // 4. add uncompacted segments
    auto& uncompacted_segments = not_used_segments.second;
    for (size_t i = metadata().next_compaction_offset() + _compaction_segment_limit, idx = 0;
         i < metadata().segment_metas_size(); ++i, ++idx) {
        auto* segment_meta = output_rowset->add_segment_metas();
        segment_meta->CopyFrom(metadata().segment_metas(i));
        if (uncompacted_segments[idx].segment == nullptr) {
            // A null slot here is only expected when a physically-lost segment was tolerated by
            // experimental_lake_ignore_lost_segment; with the flag off it is an unexpected bug, so fail
            // loudly instead of silently mis-accounting.
            RETURN_ERROR_IF_FALSE(config::experimental_lake_ignore_lost_segment,
                                  fmt::format("unexpected null segment when collecting uncompacted segment info, "
                                              "tablet:{} rowset:{} segidx:{}",
                                              _tablet_id, metadata().id(), i));
            // Its file size is unknown, so drop the file-size info (like the get_data_size failure branch).
            // Still account its metadata row count so the output rowset's num_rows stays consistent with
            // the sum of the segment_metas we copied above.
            clear_file_size_info = true;
            uncompacted_num_rows += metadata().segment_metas(i).num_rows();
            continue;
        }
        StatusOr<int64_t> size_or = uncompacted_segments[idx].segment->get_data_size();
        int64_t file_size = 0;
        if (size_or.ok()) {
            file_size = *size_or;
            segment_meta->set_size(file_size);
        } else {
            clear_file_size_info = true;
            LOG(WARNING) << "unable to get file size for segment " << metadata().segment_metas(i).filename()
                         << " for tablet " << _tablet_id
                         << " when collecting uncompacted segment info, error: " << size_or.status();
        }

        uncompacted_num_rows += uncompacted_segments[idx].segment->num_rows();
        uncompacted_data_size += file_size;
    }
    if (clear_file_size_info) {
        for (auto& segment_metadata : *output_rowset->mutable_segment_metas()) {
            segment_metadata.clear_size();
        }
    }
    return Status::OK();
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::read(const Schema& schema, const RowsetReadOptions& options) {
    // With hold_segments, feed the held segments through the prepared-segments path so the
    // per-pass segment loading in do_read() is skipped as well; segments() memoizes, so the
    // first caller pays the load once. The prepared path indexes segments by metadata position:
    // can_hold_segments() rules out the modes whose segment vector is not a full metadata-ordered
    // set, and segments() only holds a set it could put in metadata order.
    if (options.lake_io_opts.hold_segments) {
        if (can_hold_segments() && !hold_disabled()) {
            ASSIGN_OR_RETURN(auto held, segments(options.lake_io_opts));
            // A sibling can disable holding between the check above and segments(). The downgraded
            // load is not necessarily metadata-ordered, so it cannot be used as a prepared set.
            if (held.size() == static_cast<size_t>(num_segments()) && !hold_disabled()) {
                return do_read(schema, options, ReadContext{.prepared_segments = &held});
            }
        }
        // A rowset that cannot hold (partial compaction, segment-range mode) loads its segments on
        // every read, and the compaction tasks turned fill_metadata_cache off in favour of holding.
        // Restore it for this per-read load path -- the same downgrade segments() applies -- or these
        // reads would have neither a held set nor a cache, reloading and reparsing every segment on
        // every column-group pass. hold_segments stays set so the delvec holder still engages.
        RowsetReadOptions cache_options = options;
        cache_options.lake_io_opts.fill_metadata_cache = true;
        return do_read(schema, cache_options, ReadContext{});
    }
    return do_read(schema, options, ReadContext{});
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::read(const Schema& schema, const RowsetReadOptions& options,
                                                     const std::vector<SegmentPtr>& prepared_segments) {
    return do_read(schema, options, ReadContext{.prepared_segments = &prepared_segments});
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::read_prepared_segment(
        const Schema& schema, const RowsetReadOptions& options, const std::vector<SegmentPtr>& prepared_segments,
        size_t segment_idx, const PreparedSegmentReadStatePtr& prepared_segment_state,
        std::vector<ChunkIteratorPtr>* reusable_segment_iterators) {
    return do_read(schema, options,
                   ReadContext{.prepared_segments = &prepared_segments,
                               .target_segment_idx = segment_idx,
                               .prepared_segment_state = prepared_segment_state.get(),
                               .reusable_segment_iterators = reusable_segment_iterators});
}

Status Rowset::init_segment_read_options(const RowsetReadOptions& options, const LakeIOOptions& lake_io_opts,
                                         const DisjunctivePredicates& delete_predicates, OlapReaderStatistics* stats,
                                         SegmentReadOptions* segment_options) const {
    if (segment_options == nullptr) {
        return Status::InvalidArgument("segment read options is null");
    }
    if (lake_io_opts.fs) {
        segment_options->fs = lake_io_opts.fs;
    } else {
        auto root_loc = _tablet_mgr->tablet_root_location(tablet_id());
        ASSIGN_OR_RETURN(segment_options->fs, FileSystemFactory::CreateSharedFromString(root_loc));
    }
    segment_options->lake_io_opts.fs = segment_options->fs;
    segment_options->stats = stats;
    segment_options->ranges = options.ranges;
    segment_options->task_range.reset();
    if (options.grouped_range_task != nullptr) {
        if (options.short_key_ranges_option != nullptr) {
            return Status::NotSupported("grouped range task does not support logical split rowset readers");
        }
        if (_tablet_schema == nullptr) {
            return Status::InvalidArgument("grouped range task requires a captured or archived schema");
        }
        RETURN_IF_ERROR(validate_range_group_schema(*options.grouped_range_task, *_tablet_schema));
        // The iterator resolves field IDs in its reader schema. Stable sort UIDs may have
        // different positions in an archived rowset after fast schema evolution.
        const auto& reader_schema = options.tablet_schema != nullptr ? options.tablet_schema : _tablet_schema;
        ASSIGN_OR_RETURN(segment_options->task_range,
                         decode_range_group_seek(*options.grouped_range_task, reader_schema));
    }
    segment_options->pred_tree = options.pred_tree;
    segment_options->pred_tree_for_zone_map = options.pred_tree_for_zone_map;
    segment_options->runtime_filter_preds = options.runtime_filter_preds;
    segment_options->delete_predicates = delete_predicates;
    segment_options->enable_join_runtime_filter_pushdown = options.enable_join_runtime_filter_pushdown;
    segment_options->has_predicate_above_iterator = options.has_predicate_above_iterator;
    if (options.runtime_state != nullptr) {
        segment_options->is_cancelled = &options.runtime_state->cancelled_ref();
    }
    segment_options->use_page_cache = options.use_page_cache;
    segment_options->profile = options.profile;
    segment_options->reader_type = options.reader_type;
    segment_options->chunk_size = options.chunk_size;
    segment_options->global_dictmaps = options.global_dictmaps;
    segment_options->unused_output_column_ids = options.unused_output_column_ids;
    segment_options->runtime_range_pruner = options.runtime_range_pruner;
    segment_options->tablet_schema = options.tablet_schema;
    segment_options->lake_io_opts = lake_io_opts;
    segment_options->asc_hint = options.asc_hint;
    segment_options->column_access_paths = options.column_access_paths;
    segment_options->use_vector_index = options.use_vector_index;
    segment_options->vector_search_option = options.vector_search_option;
    segment_options->belonged_to_cloud_native = true;
    segment_options->has_preaggregation = options.has_preaggregation;
    segment_options->sample_options = options.sample_options;
    segment_options->enable_predicate_col_late_materialize = options.enable_predicate_col_late_materialize;
    segment_options->tablet_id = tablet_id();
    segment_options->rowset_id = metadata().id();
    segment_options->rowsetid = rowset_id();
    segment_options->dynamic_rss_id_base = options.dynamic_rss_id_base;
    if (options.is_primary_keys) {
        segment_options->is_primary_keys = true;
        std::shared_ptr<CompactionDelvecHolder> delvec_holder;
        if (segment_options->lake_io_opts.hold_segments) {
            std::lock_guard<std::mutex> l(_held_segments_mutex);
            if (_hold_disabled) {
                segment_options->lake_io_opts.hold_segments = false;
                segment_options->lake_io_opts.fill_metadata_cache = true;
            } else {
                if (_held_delvecs == nullptr) {
                    _held_delvecs = std::make_shared<CompactionDelvecHolder>();
                }
                delvec_holder = _held_delvecs;
            }
        }
        // With the task-scoped holder in place, cross-pass reuse no longer needs the shared
        // caches, and the task's inputs are deleted right after compaction -- filling would only
        // push soon-dead delvec and metadata entries into a node-wide cache, same reasoning as
        // fill_metadata_cache for the segment objects.
        const bool delvec_fill_cache = segment_options->lake_io_opts.fill_data_cache && delvec_holder == nullptr;
        // Hand the loader the metadata this Rowset was built from: every delvec load at the read
        // version would otherwise call get_tablet_metadata once per segment, and with fill_cache off
        // (the hold_segments leg) a cold or crowded metacache turns that into one remote read of the
        // same metadata file per segment. The loader only uses it when (tablet_id, version) match.
        segment_options->delvec_loader = std::make_shared<LakeDelvecLoader>(_tablet_mgr, nullptr, delvec_fill_cache,
                                                                            segment_options->lake_io_opts,
                                                                            _tablet_metadata, std::move(delvec_holder));
        segment_options->dcg_loader = std::make_shared<LakeDeltaColumnGroupLoader>(_tablet_metadata);
    }
    // The Index Delta Group (ADD INDEX fast-path) sidecar applies to ALL lake
    // key types, not just PRIMARY_KEYS: CREATE INDEX / SET bloom_filter_columns
    // on DUPLICATE / UNIQUE / AGGREGATE lake tables also writes a standalone
    // .idx file. The loader and query version must therefore be wired outside
    // the is_primary_keys block; otherwise non-PK tables get a null idg_loader
    // (and version 0), the .idx is invisible at query time, and the index is
    // silently never applied. delvec/dcg above stay PK-only.
    segment_options->idg_loader = std::make_shared<LakeIndexDeltaGroupLoader>(_tablet_metadata);
    segment_options->version = options.version;
    if (options.short_key_ranges_option != nullptr) { // logical split.
        segment_options->short_key_ranges = options.short_key_ranges_option->short_key_ranges;
    }
    segment_options->enable_gin_filter = options.enable_gin_filter;
    segment_options->prune_column_after_index_filter = options.prune_column_after_index_filter;
    segment_options->is_first_split_of_segment = true;
    return Status::OK();
}

Status Rowset::set_segment_tablet_range(size_t segment_idx, const std::optional<SeekRange>& shared_segment_range,
                                        SegmentReadOptions* segment_options) const {
    if (segment_options == nullptr) {
        return Status::InvalidArgument("segment read options is null");
    }
    segment_options->tablet_range = std::nullopt;
    // A primary-key tablet routes rows by its range in primary-key space, but lays its segments out in
    // sort-key order. When the two differ, no rowid interval of the segment corresponds to the range, so
    // every consumer that turns the range into one (the coarse scan range, the prepared-split resolution,
    // SegmentIterator::_apply_tablet_range) would either narrow to the wrong rows or throw comparing a
    // primary-key datum against a sort-key column. Withhold the range instead of publishing a value none
    // of them can use.
    //
    // No such tablet exists yet, which is why withholding the range loses nothing today: a
    // range-distributed primary-key table must declare ORDER BY equal to its key columns
    // (CreateTableAnalyzer), and OPTIMIZE -- the only clause that rewrites a sort key -- is rejected on
    // range-distributed tables. Once that restriction is relaxed the range stops being the per-child
    // restriction on a shared segment, and the parent tablet keeps serving reads until the de-share
    // compaction has rewritten each child's data privately. Whatever relaxes the restriction owes that
    // cutover; this guard only makes sure the undefined conversion can never reach a segment meanwhile.
    if (_tablet_schema != nullptr && _tablet_schema->has_separate_primary_sort_key()) {
        if (shared_segment_range.has_value()) {
            LOG(WARNING) << "withhold tablet range from shared segment: primary-key tablet orders its segments by "
                            "a separate sort key, so the range has no rowid interval. tablet="
                         << tablet_id() << ", rowset=" << metadata().id() << ", segment_idx=" << segment_idx;
        }
        return Status::OK();
    }
    if (segment_idx < static_cast<size_t>(_metadata->segment_metas_size()) && shared_segment_range.has_value()) {
        // A segment needs the range when it can hold rows this tablet does not own. `shared` says so
        // directly: the split handed that segment to every child. A rowset carrying its OWN range says
        // so too, and it is not the same set -- convert_txn_log_for_splitting stamps this tablet's range
        // onto a cross-published op_write, and the segment a row-mode partial update rewrites out of one
        // is private to this tablet (MetaFileBuilder clears `shared`, because the file really is not
        // shared) while still holding every row of the source segment, the siblings' rows included.
        // Without this a reader would serve those rows. A rowset this tablet wrote itself carries no
        // range of its own and is in range by construction, so it stays unclipped and pays nothing.
        const bool may_hold_rows_of_other_tablets =
                _metadata->segment_metas(segment_idx).shared() || _metadata->has_range();
        if (may_hold_rows_of_other_tablets) {
            segment_options->tablet_range = *shared_segment_range;
        }
    }
    return Status::OK();
}

Schema Rowset::build_segment_schema(const Schema& schema, const RowsetReadOptions& options,
                                    const DisjunctivePredicates& delete_predicates) const {
    Schema segment_schema = schema;
    std::set<ColumnId> need_added_column;
    delete_predicates.get_column_ids(&need_added_column);
    for (ColumnId cid : need_added_column) {
        const TabletColumn& col = options.tablet_schema->column(cid);
        if (segment_schema.get_field_by_name(std::string(col.name())) != nullptr) {
            continue;
        }
        segment_schema.append(std::make_shared<Field>(StorageSchemaHelper::convert_field(cid, col)));
    }
    return segment_schema;
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::do_read(const Schema& schema, const RowsetReadOptions& options,
                                                        const ReadContext& context) {
    if (options.grouped_range_task != nullptr &&
        (context.target_segment_idx.has_value() || context.prepared_segment_state != nullptr ||
         context.reusable_segment_iterators != nullptr)) {
        return Status::NotSupported("grouped range task does not support prepared rowset readers");
    }
    if (context.target_segment_idx.has_value() && *context.target_segment_idx >= static_cast<size_t>(num_segments())) {
        return Status::InvalidArgument("target segment index exceeds rowset segment count");
    }

    const auto delete_predicates = options.delete_predicates != nullptr
                                           ? options.delete_predicates->get_predicates(_index)
                                           : DisjunctivePredicates{};
    SegmentReadOptions seg_options;
    RETURN_IF_ERROR(
            init_segment_read_options(options, options.lake_io_opts, delete_predicates, options.stats, &seg_options));
    auto segment_schema = build_segment_schema(schema, options, delete_predicates);
    const bool use_projection = segment_schema.num_fields() != schema.num_fields();

    // Expose the fully-populated SegmentReadOptions so unit tests can verify the read-options
    // propagation chain (TabletReaderParams -> RowsetReadOptions -> SegmentReadOptions). No-op
    // outside BE_TEST.
    TEST_SYNC_POINT_CALLBACK("Rowset::read::seg_options", &seg_options);

    std::vector<ChunkIteratorPtr> segment_iterators;
    // Grouped source/current schemas were checked above. Physical ownership is consumed
    // in the same reader ID space as the independent task clip, not archived ordinals.
    ASSIGN_OR_RETURN(auto shared_segment_range,
                     get_seek_range(options.grouped_range_task != nullptr ? options.tablet_schema : nullptr));

    // Check if segment metadata filter can be used.
    // Apply metadata filter BEFORE loading segments to avoid loading unnecessary segment footers.
    bool use_metadata_filter =
            SegmentMetadataFilter::filter_tree(options) != nullptr && metadata().segment_metas_size() > 0;

    std::unordered_set<int> skip_segment_idxs;
    if (use_metadata_filter) {
        for (int i = 0; i < metadata().segment_metas_size() && i < num_segments(); i++) {
            if (context.target_segment_idx.has_value() && static_cast<size_t>(i) != *context.target_segment_idx) {
                continue;
            }
            const auto& segment_meta = metadata().segment_metas(i);
            if (!SegmentMetadataFilter::may_contain(segment_meta, options.pred_tree_for_zone_map,
                                                    *options.tablet_schema)) {
                skip_segment_idxs.insert(i);
                if (options.stats) {
                    // Use num_rows from segment metadata if available, otherwise use 0
                    int64_t filtered_rows = segment_meta.has_num_rows() ? segment_meta.num_rows() : 0;
                    options.stats->segment_metadata_filtered += filtered_rows;
                    options.stats->segments_metadata_filtered++;
                }
                VLOG(2) << "Skipped segment " << i << " by metadata filter, rowset: " << metadata().id();
            }
        }
    }

    std::vector<LoadedSegment> segments;
    const std::unordered_set<int>* skip_ptr = skip_segment_idxs.empty() ? nullptr : &skip_segment_idxs;
    if (context.prepared_segments != nullptr) {
        if (context.prepared_segments->size() != static_cast<size_t>(num_segments())) {
            return Status::InvalidArgument("prepared segment count does not match rowset segment count");
        }
    } else {
        RETURN_IF_ERROR(load_segments(&segments, seg_options, nullptr, skip_ptr));
    }

    const size_t segment_begin = context.target_segment_idx.value_or(0);
    const size_t segment_count =
            context.prepared_segments != nullptr ? context.prepared_segments->size() : segments.size();
    const size_t segment_end = context.target_segment_idx.has_value() ? *context.target_segment_idx + 1 : segment_count;
    for (size_t i = segment_begin; i < segment_end; i++) {
        // Creating an iterator loads the segment's delete vector, which can be a remote read.
        if (cancel_requested(seg_options.is_cancelled)) {
            return Status::Cancelled(
                    fmt::format("cancelled while opening segments, tablet:{} rowset:{}", _tablet_id, metadata().id()));
        }
        // Prepared segments are indexed by metadata position and are not pre-filtered by load_segments(),
        // so apply the metadata filter here; the non-prepared path already carries nullptr placeholders
        // for filtered segments (handled by the nullptr check below).
        if (context.prepared_segments != nullptr && skip_segment_idxs.contains(static_cast<int>(i))) {
            continue;
        }
        auto& seg_ptr = context.prepared_segments != nullptr ? (*context.prepared_segments)[i] : segments[i].segment;
        // Skip segments that were filtered by metadata filter (nullptr placeholders)
        if (seg_ptr == nullptr) {
            continue;
        }
        if (options.grouped_range_task != nullptr) {
            RETURN_IF_ERROR(validate_range_group_schema(*options.grouped_range_task, seg_ptr->tablet_schema()));
        }
        if (seg_ptr->num_rows() == 0) {
            continue;
        }

        // Consult shared() by the segment's true metadata position. The loaded position i is NOT the
        // metadata index in segment-range / partial-compaction modes, so use segment_meta_pos for the
        // non-prepared path; the prepared-segment vector is already indexed by metadata position.
        const int32_t meta_pos =
                context.prepared_segments != nullptr ? static_cast<int32_t>(i) : segments[i].segment_meta_pos;
        RETURN_IF_ERROR(set_segment_tablet_range(meta_pos, shared_segment_range, &seg_options));
        // Owner tablet id for .vi naming: a segment shared across tablets after a split must
        // resolve the same .vi from every reader (see resolve_segment_vector_index_uid). Set only for
        // vector-indexed segments; the read()/read_prepared_segment() family (all funneling through
        // do_read -> init_segment_read_options) sets belonged_to_cloud_native -- unlike
        // get_each_segment_iterator* -- so only their iterators reach the ANN-reader path that consumes this.
        if (meta_pos < _metadata->segment_metas_size() &&
            _metadata->segment_metas(meta_pos).vector_index_ids_size() > 0) {
            seg_options.segment_vector_index_uid = resolve_segment_vector_index_uid(_metadata->segment_metas(meta_pos));
        }

        if (options.rowid_range_option != nullptr) { // physical split.
            auto [rowid_range, is_first_split_of_segment] =
                    options.rowid_range_option->get_segment_rowid_range(this, seg_ptr.get());
            if (rowid_range == nullptr) {
                continue;
            }
            seg_options.rowid_range_option = std::move(rowid_range);
            seg_options.is_first_split_of_segment = is_first_split_of_segment;
            if (context.prepared_segment_state != nullptr) {
                seg_options.read_state_cache = make_segment_read_state_cache(*context.prepared_segment_state);
            }
        } else if (options.short_key_ranges_option != nullptr) { // logical split.
            seg_options.is_first_split_of_segment = options.short_key_ranges_option->is_first_split_of_tablet;
        } else {
            seg_options.is_first_split_of_segment = true;
        }
        // A split tablet hands the same segment to several readers (one per rowid range, or one per
        // short-key range with every segment each). Count every open, and count the segment itself only in
        // the split that owns its segment-level stats.
        if (options.stats != nullptr) {
            options.stats->segments_read_count++;
            if (seg_options.is_first_split_of_segment) {
                options.stats->phy_segments_count++;
            }
        }

        if (context.reusable_segment_iterators != nullptr) {
            if (context.reusable_segment_iterators->size() <= i) {
                context.reusable_segment_iterators->resize(i + 1);
            }
            const bool reuse_segment_iter = (*context.reusable_segment_iterators)[i] != nullptr;
            auto res = seg_ptr->new_reusable_iterator(segment_schema, schema, seg_options,
                                                      &(*context.reusable_segment_iterators)[i]);
            if (res.status().is_end_of_file()) {
                continue;
            }
            if (!res.ok()) {
                return res.status();
            }
            if (options.stats != nullptr) {
                if (reuse_segment_iter) {
                    options.stats->lake_reusable_segment_iter_reused++;
                } else {
                    options.stats->lake_reusable_segment_iter_created++;
                }
            }
            segment_iterators.emplace_back(std::move(res).value());
        } else {
            auto res = seg_ptr->new_iterator(segment_schema, seg_options);
            if (res.status().is_end_of_file()) {
                continue;
            }
            if (!res.ok()) {
                return res.status();
            }
            if (use_projection) {
                segment_iterators.emplace_back(new_projection_iterator(schema, std::move(res).value()));
            } else {
                segment_iterators.emplace_back(std::move(res).value());
            }
        }
    }
    if (segment_iterators.size() > 1 && !is_overlapped() && options.union_segments) {
        // union non-overlapped segment iterators
        auto iter = new_union_iterator(std::move(segment_iterators));
        return std::vector<ChunkIteratorPtr>{iter};
    } else {
        return segment_iterators;
    }
}

StatusOr<size_t> Rowset::get_read_iterator_num() {
    // Count from the rowset metadata when every segment in this rowset's window records num_rows
    // (SegmentFileInfo::to_proto always writes it): choose_compaction_algorithm() calls this before
    // every compaction, and the load below parses every input segment's footer only to throw the
    // result away -- on a wide tablet that full parse was the dominant pre-task cost whenever the
    // metadata cache could not hold the inputs. The window must match what load_segments() would
    // return: the range slice in segment-range mode, the uncompacted window in partial-compaction
    // mode, everything otherwise.
    int32_t seg_start = 0;
    int32_t seg_end = _metadata->segment_metas_size();
    if (is_segment_range_mode()) {
        seg_start = _segment_range_start;
        seg_end = _segment_range_end;
    } else if (partial_segments_compaction()) {
        seg_start = static_cast<int32_t>(metadata().next_compaction_offset());
        seg_end = std::min(seg_end, seg_start + static_cast<int32_t>(_compaction_segment_limit));
    }
    size_t segment_num = 0;
    bool all_have_num_rows = true;
    for (int32_t i = seg_start; i < seg_end && all_have_num_rows; i++) {
        const auto& seg_meta = metadata().segment_metas(i);
        // A physically-lost segment (experimental_lake_ignore_lost_segment) is still counted here --
        // the metadata cannot know the file is gone. That only nudges the horizontal-vs-vertical
        // choice in a disaster-recovery mode, not correctness.
        all_have_num_rows = seg_meta.has_num_rows();
        segment_num += seg_meta.num_rows() > 0 ? 1 : 0;
    }

    if (!all_have_num_rows) {
        // Some writer did not record num_rows (e.g. rowsets created by cross-cluster replication, or
        // metadata predating the field): fall back to loading the segments and consulting footers.
        std::vector<SegmentPtr> segments;
        RETURN_IF_ERROR(load_segments(&segments, false));

        segment_num = 0;
        for (auto& seg_ptr : segments) {
            // This count is position-agnostic, so a null placeholder slot (e.g. a lost segment dropped
            // by experimental_lake_ignore_lost_segment) simply contributes no read iterator -- skip it
            // whatever its cause.
            if (seg_ptr == nullptr) {
                continue;
            }
            if (seg_ptr->num_rows() == 0) {
                continue;
            }
            ++segment_num;
        }
    }

    if (segment_num > 1 && !is_overlapped()) {
        return 1;
    } else {
        return segment_num;
    }
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::get_each_segment_iterator(const Schema& schema, bool file_data_cache,
                                                                          OlapReaderStatistics* stats,
                                                                          size_t chunk_size) {
    TRACE_COUNTER_SCOPE_LATENCY_US("get_each_segment_us");
    std::vector<LoadedSegment> segments;
    RETURN_IF_ERROR(load_segments(&segments, file_data_cache));
    // Size the result up front and write each iterator to its segment's position, so the returned
    // vector stays positionally aligned with `segments` (and its size always equals num_segments).
    // Callers index it by position and assert on the size. Plain reads expose zero-row segments as
    // non-null empty iterators, while lost segments (experimental_lake_ignore_lost_segment) and
    // EndOfFile segments remain null in their own slots. The delvec-aware API intentionally keeps
    // zero-row slots null for its positional contract.
    std::vector<ChunkIteratorPtr> seg_iterators(segments.size());
    auto root_loc = _tablet_mgr->tablet_root_location(tablet_id());
    SegmentReadOptions seg_options;
    ASSIGN_OR_RETURN(seg_options.fs, FileSystemFactory::CreateSharedFromString(root_loc));
    seg_options.stats = stats;
    if (chunk_size > 0) {
        seg_options.chunk_size = chunk_size;
    }

    ASSIGN_OR_RETURN(auto shared_segment_range, get_seek_range());

    // Contract: callers downstream (SegmentPKIterator + LakePersistentIndex
    // publish) require each emitted chunk's physical rowids to form a single
    // contiguous run. The only filter applied below is the optional
    // tablet_range over a PK-sorted segment, which preserves contiguity. Any
    // future change adding delete vector, row predicates, runtime filters,
    // rowid_range_option, or sparse ranges/short_key_ranges would silently
    // break the downstream `base + i` arithmetic. For delvec-aware reads,
    // use get_each_segment_iterator_with_delvec instead.
    DCHECK(seg_options.delvec_loader == nullptr);
    DCHECK(seg_options.delete_predicates.empty());
    DCHECK(seg_options.pred_tree.empty());
    DCHECK(seg_options.pred_tree_for_zone_map.empty());
    DCHECK(seg_options.runtime_filter_preds.empty());
    DCHECK(seg_options.rowid_range_option == nullptr);
    DCHECK(seg_options.ranges.empty());
    DCHECK(seg_options.short_key_ranges.empty());

    for (int i = 0; i < segments.size(); i++) {
        auto& seg_ptr = segments[i].segment;
        if (seg_ptr == nullptr) {
            // This vector must stay positionally aligned, so a null segment can only be tolerated (its
            // slot left as the default null placeholder) when experimental_lake_ignore_lost_segment
            // dropped a physically-lost segment. With the flag off it is an unexpected bug -- fail loudly.
            RETURN_ERROR_IF_FALSE(config::experimental_lake_ignore_lost_segment,
                                  fmt::format("unexpected null segment in get_each_segment_iterator, "
                                              "tablet:{} rowset:{} segidx:{}",
                                              tablet_id(), metadata().id(), i));
            continue;
        }
        // A zero-row segment cannot initialize a tablet-range iterator because it has no last
        // block. Return an explicit empty iterator for plain positional reads; the delvec-aware
        // API below preserves its historical null slot for the same segment.
        if (seg_ptr->num_rows() == 0) {
            seg_iterators[i] = new_empty_iterator(schema, config::vector_chunk_size);
            continue;
        }
        RETURN_IF_ERROR(set_segment_tablet_range(segments[i].segment_meta_pos, shared_segment_range, &seg_options));
        auto res = seg_ptr->new_iterator(schema, seg_options);
        if (res.status().is_end_of_file()) {
            // Leave seg_iterators[i] as the default null placeholder, preserving alignment.
            continue;
        }
        if (!res.ok()) {
            return res.status();
        }
        seg_iterators[i] = std::move(res).value();
    }
    return seg_iterators;
}

StatusOr<ChunkIteratorPtr> Rowset::get_segment_iterator_with_schema(int index, const Schema& schema,
                                                                    const TabletSchemaCSPtr& segment_schema,
                                                                    bool file_data_cache, OlapReaderStatistics* stats) {
    if (index < 0 || index >= metadata().segment_metas_size()) {
        return Status::InvalidArgument(fmt::format("segment index {} out of range, tablet:{} rowset:{} segments:{}",
                                                   index, tablet_id(), metadata().id(),
                                                   metadata().segment_metas_size()));
    }
    auto root_loc = _tablet_mgr->tablet_root_location(tablet_id());
    LakeIOOptions lake_io_opts{.fill_data_cache = file_data_cache, .fill_metadata_cache = file_data_cache};
    SegmentReadOptions seg_options;
    ASSIGN_OR_RETURN(seg_options.fs, FileSystemFactory::CreateSharedFromString(root_loc));
    seg_options.stats = stats;
    seg_options.lake_io_opts = lake_io_opts;
    // |schema| may name a column that only |segment_schema| has (the reserved-uid "__cset__"), so the
    // iterator must resolve column descriptors against |segment_schema|, the schema the segment is
    // opened with.
    seg_options.tablet_schema = segment_schema;

    const auto& segment_meta = metadata().segment_metas(index);
    FileInfo segment_info{.path = _tablet_mgr->segment_location(tablet_id(), segment_meta.filename()),
                          .fs = seg_options.fs};
    if (LIKELY(segment_meta.has_size())) {
        segment_info.size = segment_meta.size();
    }
    if (segment_meta.has_bundle_file_offset()) {
        segment_info.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    if (segment_meta.has_encryption_meta()) {
        segment_info.encryption_meta = segment_meta.encryption_meta();
    }
    // A fresh open bound to |segment_schema| rather than TabletManager::load_segment(): the metacache may
    // already hold this path as a Segment opened with the tablet schema, which has no column reader for a
    // column the tablet schema lacks, and a cache hit ignores the schema passed in. Segment::open() does
    // not publish the Segment in the metacache either, so this narrow Segment never reaches a later reader
    // of the path.
    size_t footer_size_hint = 16 * 1024;
    auto segment_or = Segment::open(seg_options.fs, segment_info, get_segment_idx(metadata(), index), segment_schema,
                                    &footer_size_hint, nullptr, lake_io_opts, _tablet_mgr);
    if (!segment_or.ok()) {
        if (segment_or.status().is_not_found() && config::experimental_lake_ignore_lost_segment) {
            // A null iterator, as get_each_segment_iterator() leaves for a lost segment.
            LOG(WARNING) << "Ignored lost segment " << segment_meta.filename();
            return ChunkIteratorPtr{};
        }
        return segment_or.status().clone_and_prepend(
                fmt::format("get_segment_iterator_with_schema failed tablet:{} rowset:{} segidx:{}", tablet_id(),
                            metadata().id(), index));
    }
    auto seg_ptr = std::move(segment_or).value();
    // Same contract as get_each_segment_iterator(): a zero-row segment gets a non-null empty iterator,
    // and the same tablet range narrows a shared segment, so the rows emitted here line up one to one
    // with a get_each_segment_iterator() read of the same rowset.
    if (seg_ptr->num_rows() == 0) {
        return new_empty_iterator(schema, config::vector_chunk_size);
    }
    ASSIGN_OR_RETURN(auto shared_segment_range, get_seek_range());
    RETURN_IF_ERROR(set_segment_tablet_range(index, shared_segment_range, &seg_options));
    auto res = seg_ptr->new_iterator(schema, seg_options);
    if (res.status().is_end_of_file()) {
        return ChunkIteratorPtr{};
    }
    return res;
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::get_each_segment_iterator_with_schema(
        const Schema& schema, const TabletSchemaCSPtr& segment_schema, bool file_data_cache,
        OlapReaderStatistics* stats) {
    TRACE_COUNTER_SCOPE_LATENCY_US("get_each_segment_with_schema_us");
    std::vector<ChunkIteratorPtr> seg_iterators(metadata().segment_metas_size());
    for (int index = 0; index < metadata().segment_metas_size(); index++) {
        ASSIGN_OR_RETURN(seg_iterators[index],
                         get_segment_iterator_with_schema(index, schema, segment_schema, file_data_cache, stats));
    }
    return seg_iterators;
}

StatusOr<std::vector<int16_t>> Rowset::read_column_set_ids(int index) {
    // The delta writer stores the per-row set-id as a SMALLINT column under a reserved unique id that the
    // tablet schema does not have, so read it through a one-column schema that has it. The schema keeps the
    // tablet schema's properties but none of what names its columns: no other column, no sort key, no short
    // key and no index. TabletSchema::copy(schema, columns) is not usable here: it keeps the sort key, and the
    // sort key of a table with an explicit ORDER BY names its columns by unique id, so resolving it in a
    // schema without them throws std::out_of_range, which aborts the node during the publish.
    TabletColumn cset_col(STORAGE_AGGREGATE_REPLACE, TYPE_SMALLINT, /*is_nullable=*/false, kCsetReservedColumnUid,
                          sizeof(int16_t));
    cset_col.set_name(LOAD_CSET_COLUMN);
    TabletSchemaPB cset_schema_pb;
    tablet_schema()->to_schema_pb(&cset_schema_pb);
    cset_schema_pb.clear_column();
    cset_schema_pb.clear_sort_key_idxes();
    cset_schema_pb.clear_sort_key_unique_ids();
    cset_schema_pb.clear_table_indices();
    cset_schema_pb.clear_dropped_table_indices();
    cset_schema_pb.set_num_short_key_columns(0);
    cset_col.to_schema_pb(cset_schema_pb.add_column());
    auto cset_tschema = TabletSchema::create(cset_schema_pb);
    Schema cset_schema = ChunkHelper::convert_schema(cset_tschema);

    OlapReaderStatistics stats;
    ASSIGN_OR_RETURN(auto iter, get_segment_iterator_with_schema(index, cset_schema, cset_tschema, true, &stats));
    std::vector<int16_t> set_ids;
    if (iter == nullptr) {
        // No rows of this segment belong to this tablet.
        return set_ids;
    }
    DeferOp close_iter([&]() { iter->close(); });
    auto chunk = ChunkFactory::new_chunk(cset_schema, config::vector_chunk_size);
    while (true) {
        chunk->reset();
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        RETURN_IF_ERROR(st);
        const auto* ids = down_cast<const Int16Column*>(chunk->get_column_by_index(0).get())->immutable_data().data();
        set_ids.insert(set_ids.end(), ids, ids + chunk->num_rows());
    }
    return set_ids;
}

StatusOr<std::vector<ChunkIteratorPtr>> Rowset::get_each_segment_iterator_with_delvec(
        const Schema& schema, int64_t version, const MetaFileBuilder* builder, OlapReaderStatistics* stats,
        const std::vector<SparseRangePtr>* rowid_range_per_segment,
        const std::vector<OlapReaderStatistics*>* per_segment_stats, const TabletMetadataPtr& delvec_metadata) {
    TRACE_COUNTER_SCOPE_LATENCY_US("get_each_segment_iterator_with_delvec_us");
    std::vector<LoadedSegment> segments;
    {
        TRACE_COUNTER_SCOPE_LATENCY_US("load_segments_for_iter_with_delvec_us");
        RETURN_IF_ERROR(load_segments(&segments, false));
    }
    auto root_loc = _tablet_mgr->tablet_root_location(tablet_id());
    // Size the result up front so each iterator is written to its segment's position. The returned
    // vector must stay positionally aligned with `segments`: callers index it by segment position to
    // derive the rssid (rowset id + segment idx), skip null entries, and assert the size equals the
    // segment count. A segment that produces no iterator (e.g. fully pruned by zonemap predicate
    // filtering) is left as the default null, never compacting away its slot.
    std::vector<ChunkIteratorPtr> seg_iterators(segments.size());
    SegmentReadOptions seg_options;
    ASSIGN_OR_RETURN(seg_options.fs, FileSystemFactory::CreateSharedFromString(root_loc));
    seg_options.stats = stats;
    seg_options.lake_io_opts.fs = seg_options.fs;
    seg_options.lake_io_opts.location_provider = _tablet_mgr->location_provider();
    seg_options.is_primary_keys = true;
    // Hand the delvec loader the metadata to read the delete vectors from, so that it does not read |version|
    // back from object storage for every segment: the caller's |delvec_metadata|, else the complete tablet
    // metadata this rowset was built from. Aggregate publish needs the latter: query-parent synthesis flushes
    // child PK indexes before the new-version bundle has been persisted, so that version exists only in the
    // RPC response here. The loader reads |version| back only when the metadata it holds is not this tablet at
    // |version|.
    DCHECK(delvec_metadata == nullptr ||
           (delvec_metadata->id() == tablet_id() && delvec_metadata->version() == version));
    seg_options.delvec_loader =
            std::make_shared<LakeDelvecLoader>(_tablet_mgr, builder, true /*fill cache*/, seg_options.lake_io_opts,
                                               delvec_metadata != nullptr ? delvec_metadata : _tablet_metadata);
    seg_options.dcg_loader = std::make_shared<LakeDeltaColumnGroupLoader>(_tablet_metadata);
    seg_options.idg_loader = std::make_shared<LakeIndexDeltaGroupLoader>(_tablet_metadata);
    seg_options.version = version;
    seg_options.tablet_id = tablet_id();
    seg_options.rowset_id = metadata().id();

    ASSIGN_OR_RETURN(auto shared_segment_range, get_seek_range());

    for (int i = 0; i < segments.size(); i++) {
        auto& seg_ptr = segments[i].segment;
        if (seg_ptr == nullptr) {
            // This vector must stay positionally aligned (callers derive the rssid from a segment's
            // position), so a null segment can only be tolerated -- leaving seg_iterators[i] as the
            // default null placeholder, same as the EOF case -- when experimental_lake_ignore_lost_segment
            // dropped a physically-lost segment. With the flag off it is an unexpected bug -- fail loudly.
            RETURN_ERROR_IF_FALSE(config::experimental_lake_ignore_lost_segment,
                                  fmt::format("unexpected null segment in get_each_segment_iterator_with_delvec, "
                                              "tablet:{} rowset:{} segidx:{}",
                                              tablet_id(), metadata().id(), i));
            continue;
        }
        if (seg_ptr->num_rows() == 0) {
            // Delvec-aware positional callers use a null slot to represent a zero-row segment.
            continue;
        }
        // Give the i-th iterator its own stats when requested, so concurrent scans don't race on a
        // shared stats object; otherwise all segments share `stats`.
        if (per_segment_stats != nullptr && i < static_cast<int>(per_segment_stats->size())) {
            seg_options.stats = (*per_segment_stats)[i];
        }
        RETURN_IF_ERROR(set_segment_tablet_range(segments[i].segment_meta_pos, shared_segment_range, &seg_options));
        // Apply per-segment rowid range if provided
        if (rowid_range_per_segment != nullptr && i < rowid_range_per_segment->size()) {
            seg_options.rowid_range_option = (*rowid_range_per_segment)[i];
        } else {
            seg_options.rowid_range_option = nullptr;
        }
        auto res = seg_ptr->new_iterator(schema, seg_options);
        if (res.status().is_end_of_file()) {
            // Leave seg_iterators[i] as the default null placeholder, preserving alignment.
            continue;
        }
        if (!res.ok()) {
            return res.status();
        }
        seg_iterators[i] = std::move(res).value();
    }
    return seg_iterators;
}

RowsetId Rowset::rowset_id() const {
    RowsetId rowset_id;
    rowset_id.init(id());
    return rowset_id;
}

StatusOr<std::vector<SegmentSharedPtr>> Rowset::get_segments_checked() {
    LakeIOOptions lake_io_opts{.fill_data_cache = true, .fill_metadata_cache = true};
    return get_segments_checked(lake_io_opts, nullptr, nullptr);
}

StatusOr<std::vector<SegmentSharedPtr>> Rowset::get_segments_checked(const LakeIOOptions& lake_io_opts,
                                                                     OlapReaderStatistics* stats,
                                                                     const std::atomic<bool>* is_cancelled) {
    // Lazy init guarded by _held_segments_mutex: range-split parallel compaction runs several
    // subtasks over one shared Rowset instance, and each of them reaches here through
    // TabletReader::init_compaction_column_paths. Not std::call_once -- that marks init done even on
    // a transient failure and would defeat the retry (issue #75203). The load itself runs outside
    // the lock, both to keep remote IO off it and because segments() takes the same (non-recursive)
    // mutex.
    {
        std::lock_guard<std::mutex> l(_held_segments_mutex);
        if (cancel_requested(is_cancelled)) {
            return Status::Cancelled(
                    fmt::format("cancelled while opening segments, tablet:{} rowset:{}", _tablet_id, metadata().id()));
        }
        if (_segments_loaded) {
            return _segments;
        }
        // Reuse the task-held input segments when the compaction read path already loaded them.
        // Reuse preserves the held set's ownership and avoids a second copy of every input segment.
        if (!_held_segments.empty()) {
            _segments = _held_segments;
            _segments_loaded = true;
            refresh_held_segments_bytes_locked();
            return _segments;
        }
    }
    // Propagate a transient load failure as its real (retryable) Status instead of swallowing it;
    // _segments_loaded stays false so a later call retries.
    ASSIGN_OR_RETURN(auto segs, segments(lake_io_opts, stats, is_cancelled));
    std::lock_guard<std::mutex> l(_held_segments_mutex);
    // A cancel during the last footer read must not publish a new memo for a later caller.
    if (cancel_requested(is_cancelled)) {
        return Status::Cancelled(
                fmt::format("cancelled while opening segments, tablet:{} rowset:{}", _tablet_id, metadata().id()));
    }
    if (!_segments_loaded) {
        _segments = std::move(segs);
        _segments_loaded = true;
        refresh_held_segments_bytes_locked();
    }
    return _segments;
}

Status Rowset::set_segments_for_split(const std::vector<SegmentPtr>& segments) {
    if (!can_hold_segments() || segments.size() != static_cast<size_t>(num_segments())) {
        return Status::InvalidArgument("CLASSIC split requires a full metadata-ordered segment set");
    }
    std::lock_guard<std::mutex> l(_held_segments_mutex);
    _segments = segments;
    _segments_loaded = true;
    refresh_held_segments_bytes_locked();
    return Status::OK();
}

std::vector<SegmentSharedPtr> Rowset::get_segments() {
    // Best-effort shim for callers that tolerate an empty result on a transient failure; callers
    // that must not proceed on failure use get_segments_checked() and check the Status.
    auto res = get_segments_checked();
    return res.ok() ? std::move(res).value() : std::vector<SegmentSharedPtr>{};
}

int64_t Rowset::held_segments_bytes() const {
    std::lock_guard<std::mutex> l(_held_segments_mutex);
    return refresh_held_segments_bytes_locked();
}

int64_t Rowset::refresh_held_segments_bytes_locked() const {
    int64_t bytes = 0;
    for (const auto& segment : _held_segments) {
        if (segment != nullptr) {
            bytes += static_cast<int64_t>(segment->mem_usage());
        }
    }
    // The JSON memo normally aliases the held vector. If it was loaded independently, count its
    // distinct objects too. Avoid allocations while measuring a task that may be over budget.
    if ((_hold_disabled || !_held_segments.empty()) && _segments != _held_segments) {
        for (const auto& segment : _segments) {
            if (segment != nullptr &&
                std::find(_held_segments.begin(), _held_segments.end(), segment) == _held_segments.end()) {
                bytes += static_cast<int64_t>(segment->mem_usage());
            }
        }
    }
    StorageMetrics::instance()->lake_compaction_held_segment_bytes.increment(bytes - _held_segments_bytes);
    _held_segments_bytes = bytes;
    return bytes;
}

void Rowset::release_held_segments() {
    std::vector<SegmentPtr> released;
    std::shared_ptr<CompactionDelvecHolder> released_delvecs;
    {
        std::lock_guard<std::mutex> l(_held_segments_mutex);
        // Sticky, and set even when there is nothing to release: the Rowset is shared by every
        // range-split subtask, so this is what stops a sibling from re-electing itself and pinning
        // the set again right after this task decided it does not fit.
        _hold_disabled = true;
        released.swap(_held_segments);
        released_delvecs.swap(_held_delvecs);
        // Deliberately NOT clearing the get_segments_checked() memo: TabletReader::
        // init_compaction_column_paths keeps raw ColumnReader pointers into those segments while the
        // shared_ptr vector it read them from is already gone, so the memo is what keeps them alive
        // -- and a range-split sibling subtask may be in exactly that window when this runs. In the
        // normal order the memo is empty here anyway: the chunk-size phase (which calls this) runs
        // before the reader is opened.
        //
        // But when the memo DOES hold the same set (flat-JSON tables open the reader in pass 0, and
        // enable_compaction_flat_json is on by default) this releases nothing, so the charge must
        // stay: zeroing it here would report a gauge of 0 for memory pinned until the Rowset dies,
        // and would let every later pass size its read chunks from the full budget. ~Rowset() settles
        // it instead.
        refresh_held_segments_bytes_locked();
        _held_segments_cv.notify_all();
    }
    // Dropped, not donated to the shared metadata cache. Handing the whole input set over in one
    // burst is worse than the pre-hold behaviour this restores: on the shape that makes a task fall
    // back (an input set large against the budget, typically alongside a small
    // lake_segment_metadata_cache_limit_percent) it evicts every co-resident tablet's entries and then self-evicts,
    // so the read pass re-parses the footers anyway. The read pass now runs with
    // fill_metadata_cache = true and repopulates the cache one segment at a time as it loads them,
    // which is exactly what happened before hold_segments existed.
    released.clear();
}

StatusOr<std::vector<SegmentPtr>> Rowset::segments(bool fill_cache) {
    LakeIOOptions lake_io_opts{.fill_data_cache = fill_cache, .fill_metadata_cache = fill_cache};
    return segments(lake_io_opts);
}

StatusOr<std::vector<SegmentPtr>> Rowset::segments(const LakeIOOptions& lake_io_opts, OlapReaderStatistics* stats,
                                                   const std::atomic<bool>* is_cancelled) {
    LakeIOOptions effective_opts = lake_io_opts;
    // A rowset that cannot use the prepared-segments path (partial compaction, segment-range mode)
    // reloads its segments on every read anyway, so holding would pin a second copy for the whole
    // task and buy nothing. Worse, turning the metadata cache off for it -- as the compaction tasks
    // do whenever hold_segments is set -- would leave those reads with neither a held set nor a
    // cache, reloading and reparsing every segment on every column-group pass. Keep the pre-hold
    // behavior for them.
    if (effective_opts.hold_segments && !can_hold_segments()) {
        effective_opts.hold_segments = false;
        effective_opts.fill_metadata_cache = true;
    }
    // Cleared by the guard below on every exit, unwind included; see the election.
    bool elected_loader = false;
    DeferOp end_election([&]() {
        if (!elected_loader) {
            return;
        }
        std::lock_guard<std::mutex> l(_held_segments_mutex);
        _held_segments_loading = false;
        _held_segments_cv.notify_all();
    });
    if (effective_opts.hold_segments) {
        // Single-flight election: range-split parallel compaction shares this Rowset across
        // concurrent subtasks, and the load below runs outside the lock to keep remote IO off it.
        // Without election, subtasks that miss together each load and parse the complete input set
        // -- full remote IO plus a private copy per loser, with cache filling off -- so peak memory
        // and CPU scale with the subtask count. One caller loads; the rest wait on the condition
        // variable.
        //
        // The election is released by `end_election`, not by hand at each exit: load_segments() can
        // throw (the allocator hook returns nullptr on a mem-tracker overrun, so operator new throws
        // std::bad_alloc -- hence TRY_CATCH_BAD_ALLOC across the codebase), and neither the
        // compaction task nor the scheduler catches it. A hand-written clear would be skipped by the
        // unwind, leaving the flag set with nobody to notify, and every sibling subtask blocked on
        // the condition variable for good.
        TEST_SYNC_POINT_CALLBACK("Rowset::segments::before_hold_election", nullptr);
        std::unique_lock<std::mutex> lk(_held_segments_mutex);
        while (true) {
            if (_hold_disabled) {
                effective_opts.hold_segments = false;
                effective_opts.fill_metadata_cache = true;
                break;
            }
            if (!_held_segments.empty()) {
                return _held_segments;
            }
            if (!_held_segments_loading) {
                _held_segments_loading = true;
                elected_loader = true;
                break;
            }
            _held_segments_cv.wait(lk);
        }
    }
    if (effective_opts.hold_segments) {
        TEST_SYNC_POINT_CALLBACK("Rowset::segments::load_for_hold", nullptr);
    }
    std::vector<LoadedSegment> loaded;
    SegmentReadOptions seg_options;
    seg_options.lake_io_opts = effective_opts;
    seg_options.is_cancelled = is_cancelled;
    // NOTE: the held set is deliberately loaded under the ambient (task) tracker. Charging it to the
    // process-lifetime compaction tracker instead looks tempting -- that tracker outlives every
    // range-split subtask -- but it does not balance: a free is charged to whatever tracker is in TLS
    // when it is flushed (CurrentThread::MemCacheManager::commit), and nothing ever frees these
    // segments with that tracker installed, so its consumption would drift up for good. The task
    // tracker balances instead: ~MemTracker hands its residual back to its ancestors
    // (release_without_root), and the eventual free removes the same bytes from the root.
    RETURN_IF_ERROR(load_segments(&loaded, seg_options, nullptr, nullptr, stats));
    std::vector<SegmentPtr> segments;
    segments.reserve(loaded.size());
    for (auto& ls : loaded) {
        segments.emplace_back(std::move(ls.segment));
    }
    if (!can_hold_segments()) {
        return segments;
    }
    // The prepared-segments path of read() -- a held set, or the segments a tablet reader opened
    // up front -- derives each segment's metadata position from its index in the vector.
    // load_segments() appends in metadata order except when a parallel-load submit falls back to a
    // serial load mid-loop (enable_load_segment_parallel): that segment lands ahead of the futures
    // still pending. can_hold_segments() has ruled out the partial-compaction and segment-range
    // modes, so the loaded positions here are exactly [0, size) and reordering by segment_meta_pos
    // restores the invariant. Anything else is unexpected: hold nothing, so read() keeps loading per
    // read rather than indexing a set whose positions it cannot trust.
    std::vector<SegmentPtr> ordered(segments.size());
    for (size_t i = 0; i < loaded.size(); i++) {
        const int32_t pos = loaded[i].segment_meta_pos;
        if (pos < 0 || static_cast<size_t>(pos) >= ordered.size()) {
            LOG(WARNING) << "loaded segments are not a full metadata-ordered set, not holding them. tablet: "
                         << _tablet_id << ", rowset: " << metadata().id();
            return segments;
        }
        ordered[pos] = segments[i];
    }
    if (!effective_opts.hold_segments) {
        return ordered;
    }
    std::lock_guard<std::mutex> l(_held_segments_mutex);
    // Loading runs outside the lock. A fallback during IO must also prevent publication, while
    // the caller can still finish using the already loaded, metadata-ordered vector.
    if (_hold_disabled) {
        return ordered;
    }
    _held_segments = std::move(ordered);
    refresh_held_segments_bytes_locked();
    // Pinned by a running task and invisible to the metadata cache's LRU, so it needs its own gauge
    // for an operator to see this memory class at all. Inside the critical section on purpose: it is
    // one atomic add, and publishing and returning must stay indivisible -- a range-split sibling
    // that woke on the notify can release the set in between, and this caller would then return an
    // empty vector and size its read chunks as if this rowset were not there.
    return _held_segments;
}

FileInfo Rowset::segment_file_info(int32_t segment_meta_pos, const LakeIOOptions& lake_io_opts,
                                   std::shared_ptr<FileSystem> fs) const {
    const auto& segment_meta = metadata().segment_metas(segment_meta_pos);
    const auto& seg_name = segment_meta.filename();
    std::string segment_path;
    if (lake_io_opts.location_provider) {
        segment_path = lake_io_opts.location_provider->segment_location(tablet_id(), seg_name);
    } else {
        segment_path = _tablet_mgr->segment_location(tablet_id(), seg_name);
    }
    auto segment_info = FileInfo{.path = segment_path, .fs = std::move(fs)};
    // RowsetMetaData upgraded from an old version may not have per-segment size.
    if (LIKELY(segment_meta.has_size())) {
        segment_info.size = segment_meta.size();
    }
    if (segment_meta.has_bundle_file_offset()) {
        segment_info.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    if (segment_meta.has_encryption_meta()) {
        segment_info.encryption_meta = segment_meta.encryption_meta();
    }
    return segment_info;
}

SegmentPtr Rowset::lookup_opened_segment_at(int32_t segment_meta_pos, const LakeIOOptions& lake_io_opts) const {
    if (!can_hold_segments() || lake_io_opts.hold_segments) {
        return nullptr;
    }
    return _tablet_mgr->lookup_opened_segment(segment_file_info(segment_meta_pos, lake_io_opts, nullptr),
                                              _tablet_schema);
}

StatusOr<SegmentPtr> Rowset::load_segment_at(int32_t segment_meta_pos, const LakeIOOptions& lake_io_opts,
                                             OlapReaderStatistics* stats) {
    DCHECK(can_hold_segments());
    auto segment_info = segment_file_info(segment_meta_pos, lake_io_opts, nullptr);
    const uint32_t segment_id = get_segment_idx(metadata(), segment_meta_pos);
    auto segment_or = _tablet_mgr->load_segment(segment_info, segment_id, lake_io_opts,
                                                lake_io_opts.fill_metadata_cache, _tablet_schema, stats);
    if (segment_or.status().is_not_found() && config::experimental_lake_ignore_lost_segment) {
        LOG(WARNING) << "Ignored lost segment " << segment_info.path;
        return SegmentPtr();
    }
    if (!segment_or.ok()) {
        return segment_or.status().clone_and_prepend(fmt::format("load_segment failed tablet:{} rowset:{} segid:{}",
                                                                 _tablet_id, metadata().id(), segment_id));
    }
    return segment_or;
}

// Adds the fields Segment::open fills to |to|.
static void add_segment_open_stats(const OlapReaderStatistics& from, OlapReaderStatistics* to) {
    to->segments_opened += from.segments_opened;
    to->io_ns += from.io_ns;
    to->compressed_bytes_read += from.compressed_bytes_read;
    to->compressed_bytes_read_local_disk += from.compressed_bytes_read_local_disk;
    to->compressed_bytes_read_remote += from.compressed_bytes_read_remote;
    to->io_count += from.io_count;
    to->io_count_local_disk += from.io_count_local_disk;
    to->io_count_remote += from.io_count_remote;
    to->io_ns_read_local_disk += from.io_ns_read_local_disk;
    to->io_ns_remote += from.io_ns_remote;
    to->add_remote_io_waits(from);
}

Status Rowset::load_segments(std::vector<SegmentPtr>* segments, bool fill_cache, int64_t buffer_size) {
    std::vector<LoadedSegment> loaded;
    RETURN_IF_ERROR(load_segments(&loaded, fill_cache, buffer_size));
    segments->reserve(segments->size() + loaded.size());
    for (auto& ls : loaded) {
        segments->emplace_back(std::move(ls.segment));
    }
    return Status::OK();
}

Status Rowset::load_segments(std::vector<LoadedSegment>* segments, bool fill_cache, int64_t buffer_size) {
    SegmentReadOptions seg_options;
    seg_options.lake_io_opts.fill_data_cache = fill_cache;
    seg_options.lake_io_opts.fill_metadata_cache = fill_cache;
    seg_options.lake_io_opts.buffer_size = buffer_size;
    return load_segments(segments, seg_options, nullptr);
}

Status Rowset::load_segments(std::vector<LoadedSegment>* segments, SegmentReadOptions& seg_options,
                             std::pair<std::vector<LoadedSegment>, std::vector<LoadedSegment>>* not_used_segments,
                             const std::unordered_set<int>* skip_segment_idxs, OlapReaderStatistics* open_stats) {
#if !defined BE_TEST && !defined(BUILD_FORMAT_LIB)
    RETURN_IF_ERROR(tls_thread_status.mem_tracker()->check_mem_limit("LoadSegments"));
#endif

    segments->reserve(segments->size() + metadata().segment_metas_size());

    size_t footer_size_hint = 16 * 1024;
    int32_t seg_idx = 0;
    bool ignore_lost_segment = config::experimental_lake_ignore_lost_segment;

    int index = 0;

    // Determine segment range based on mode
    int32_t seg_start = 0;
    int32_t seg_end = metadata().segment_metas_size();
    if (is_segment_range_mode()) {
        seg_start = _segment_range_start;
        seg_end = _segment_range_end;
    }

    // When parallel loading is enabled, we need to preserve the index mapping between
    // segments vector and metadata. We use a vector of (index, future) pairs to track
    // which index each loaded segment should be placed at.
    struct SegmentLoadFuture {
        int target_idx; // destination slot in the output `segments` vector (only the use_index_mapping path)
        uint32_t segment_id;
        int32_t segment_meta_pos; // position in _metadata->segment_metas(); stored into LoadedSegment
        std::future<std::pair<StatusOr<SegmentPtr>, std::string>> future;
        // The task's own footer read statistics, added to |open_stats| once the task is done.
        std::shared_ptr<OlapReaderStatistics> open_stats;
    };
    std::vector<SegmentLoadFuture> segment_futures;
    // The parallel tasks capture |this| pointer. Must wait for all tasks
    // to complete before returning, to prevent use-after-free if the
    // Rowset is destroyed while tasks are still running.
    DeferOp wait_futures([&segment_futures, open_stats]() {
        for (auto& f : segment_futures) {
            if (f.future.valid()) {
                f.future.wait();
            }
            // Every submitted task may have read a footer, including tasks after the first error.
            if (f.open_stats != nullptr) {
                add_segment_open_stats(*f.open_stats, open_stats);
            }
        }
    });

    // Pre-allocate segments vector to maintain correct index mapping.
    // This is necessary because when parallel loading is enabled with skip_segment_idxs,
    // we need to ensure segments[i] corresponds to metadata segment i.
    bool use_index_mapping = _parallel_load && skip_segment_idxs != nullptr && !skip_segment_idxs->empty();
    int base_idx = segments->size();
    if (use_index_mapping) {
        segments->resize(base_idx + metadata().segment_metas_size());
    }

    auto check_status_at_index = [&](StatusOr<SegmentPtr>& segment_or, const std::string& seg_name, int seg_id,
                                     int target_idx, int32_t meta_pos) -> Status {
        if (segment_or.ok()) {
            if (use_index_mapping) {
                (*segments)[target_idx] = LoadedSegment{std::move(segment_or.value()), meta_pos};
            } else {
                segments->emplace_back(LoadedSegment{std::move(segment_or.value()), meta_pos});
            }
        } else if (segment_or.status().is_not_found() && ignore_lost_segment) {
            LOG(WARNING) << "Ignored lost segment " << seg_name;
            // Keep the segment vector positionally aligned with metadata: leave a nullptr placeholder
            // for the lost segment instead of dropping it (mirrors the metadata-filter skip above).
            // Callers index the result by segment position (to derive rssid) and assert
            // size == num_segments; a dropped entry would misalign every later segment and trip those
            // checks. In index-mapping mode the slot is already nullptr from the earlier resize(), so
            // only the sequential path needs to push the placeholder.
            if (!use_index_mapping) {
                segments->emplace_back(LoadedSegment{nullptr, meta_pos});
            }
        } else {
            return segment_or.status().clone_and_prepend(fmt::format(
                    "load_segments failed tablet:{} rowset:{} segid:{}", _tablet_id, metadata().id(), seg_id));
        }
        return Status::OK();
    };

    // For segment range mode, seg_idx should match the original segment index
    seg_idx = seg_start;
    for (index = seg_start; index < seg_end; index++) {
        // A rowset can hold thousands of segments and each one costs a footer read, so a query that
        // was cancelled must stop here instead of opening the rest. Checked before every load: the
        // check after one segment's IO is the check before the next one's.
        if (cancel_requested(seg_options.is_cancelled)) {
            return Status::Cancelled(fmt::format("cancelled while loading segments, tablet:{} rowset:{} segment:{}/{}",
                                                 _tablet_id, metadata().id(), index - seg_start, seg_end - seg_start));
        }
        const auto& segment_meta = metadata().segment_metas(index);
        const auto& seg_name = segment_meta.filename();
        int current_idx = base_idx + seg_idx;
        uint32_t segment_id = get_segment_idx(metadata(), index);

        // Skip segments that are filtered by metadata filter
        if (skip_segment_idxs != nullptr && skip_segment_idxs->count(seg_idx) > 0) {
            if (!use_index_mapping) {
                segments->emplace_back(LoadedSegment{nullptr, index});
            }
            // When use_index_mapping is true, the slot is already default (nullptr) from resize
            seg_idx++;
            continue;
        }

        auto lake_io_opts = seg_options.lake_io_opts;
        // A parallel load opens the segment on the load segment pool, where the caller's scoped remote read context
        // does not reach: take it along explicitly.
        lake_io_opts.remote_read = ScopedRemoteReadContext::or_current(lake_io_opts.remote_read);
        auto segment_info = segment_file_info(index, lake_io_opts, seg_options.fs);

        if (_parallel_load) {
            int captured_idx = current_idx;
            auto task_open_stats = open_stats != nullptr ? std::make_shared<OlapReaderStatistics>() : nullptr;
            // The flag outlives the task: |wait_futures| keeps this call, and so its caller, from
            // returning before every submitted task has finished.
            const std::atomic<bool>* cancel_flag = seg_options.is_cancelled;
            auto task = std::make_shared<std::packaged_task<std::pair<StatusOr<SegmentPtr>, std::string>()>>([=]() {
                // A task still queued when the query is cancelled must not start its IO.
                if (cancel_requested(cancel_flag)) {
                    return std::make_pair(StatusOr<SegmentPtr>(Status::Cancelled("cancelled while loading segments")),
                                          seg_name);
                }
#ifdef BE_TEST
                Status injected_st;
                TEST_SYNC_POINT_CALLBACK("Rowset::load_segments::parallel_load", &injected_st);
                if (!injected_st.ok()) {
                    return std::make_pair(StatusOr<SegmentPtr>(injected_st), seg_name);
                }
#endif
                auto result = _tablet_mgr->load_segment(segment_info, segment_id, lake_io_opts,
                                                        lake_io_opts.fill_metadata_cache, _tablet_schema,
                                                        task_open_stats.get());
                return std::make_pair(std::move(result), seg_name);
            });

            auto packaged_func = [task]() { (*task)(); };
            Status submit_st;
            TEST_SYNC_POINT_CALLBACK("Rowset::load_segments::submit", &submit_st);
            if (submit_st.ok()) {
                submit_st =
                        RuntimeEnv::GetInstance()->load_segment_thread_pool()->submit_func(std::move(packaged_func));
            }
            if (!submit_st.ok()) {
                // try load segment serially
                LOG(WARNING) << "sumbit_func failed: " << submit_st.code_as_string()
                             << ", try to load segment serially, seg_id: " << segment_id;
                auto segment_or =
                        _tablet_mgr->load_segment(segment_info, segment_id, &footer_size_hint, lake_io_opts,
                                                  lake_io_opts.fill_metadata_cache, _tablet_schema, open_stats);
                if (auto status = check_status_at_index(segment_or, seg_name, segment_id, captured_idx, index);
                    !status.ok()) {
                    return status;
                }
            } else {
                segment_futures.push_back({captured_idx, segment_id, index, task->get_future(), task_open_stats});
            }
            seg_idx++;
        } else {
            auto segment_or = _tablet_mgr->load_segment(segment_info, segment_id, &footer_size_hint, lake_io_opts,
                                                        lake_io_opts.fill_metadata_cache, _tablet_schema, open_stats);
            if (auto status = check_status_at_index(segment_or, seg_name, segment_id, current_idx, index);
                !status.ok()) {
                return status;
            }
            TEST_SYNC_POINT_CALLBACK("Rowset::load_segments::serial_loaded", &index);
            seg_idx++;
        }
    }

    for (auto& f : segment_futures) {
        auto result_pair = f.future.get();
        auto segment_or = result_pair.first;
        // In segment range mode, target_idx - base_idx gives the actual segment ID
        if (auto status = check_status_at_index(segment_or, result_pair.second, f.segment_id, f.target_idx,
                                                f.segment_meta_pos);
            !status.ok()) {
            return status;
        }
    }

    // if this is for partial compaction, erase segments that are alreagy compacted and segments
    // that are not compacted but exceeds compaction limit
    if (partial_segments_compaction()) {
        if (not_used_segments) {
            not_used_segments->first.insert(not_used_segments->first.begin(), segments->begin(),
                                            segments->begin() + metadata().next_compaction_offset());
            not_used_segments->second.insert(
                    not_used_segments->second.begin(),
                    segments->begin() + metadata().next_compaction_offset() + _compaction_segment_limit,
                    segments->end());
            LOG(INFO) << "tablet: " << tablet_id() << ", version: " << _tablet_metadata->version()
                      << ", rowset: " << metadata().id() << ", total segments: " << metadata().segment_metas_size()
                      << ", compacted segments: " << not_used_segments->first.size()
                      << ", uncompacted segments: " << not_used_segments->second.size();
        }

        // trim compacted segments
        segments->erase(segments->begin(), segments->begin() + metadata().next_compaction_offset());
        // trim uncompacted segments
        segments->resize(_compaction_segment_limit);
    }

    return Status::OK();
}

int64_t Rowset::data_size_after_deletion() const {
    // get data size after delete vector applied
    if (num_rows() == 0 || data_size() == 0) {
        return 0;
    }
    // data size * (num_rows - num_deleted_rows) / num_rows. Clamp live rows to 0 to
    // guard against callers that observe an inflated num_dels (e.g. pre-fix reshard
    // children that inherited the parent's full delvec cardinality).
    int64_t live_rows = std::max<int64_t>(0, num_rows() - num_dels());
    return (int64_t)(data_size() * ((double)live_rows / num_rows()));
}

} // namespace starrocks::lake
