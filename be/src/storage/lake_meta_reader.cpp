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

#include "storage/lake_meta_reader.h"

#include <algorithm>
#include <vector>

#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/global_dict/config.h"
#include "common/status.h"
#include "storage/extends_column_utils.h"
#include "storage/lake/column_mode_partial_update_handler.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/rowset.h"
#include "storage/lake/table_schema_service.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/segment_iterator.h"
#include "storage/rowset/segment_options.h"
#include "storage/virtual_column_utils.h"

namespace starrocks {

// After a tablet split, a segment can be referenced by several tablets that each own only a key range of it.
// Clips the segment the same way an ordinary scan does, so that both count the same rows. Returns nullopt when the
// tablet owns the whole segment.
static StatusOr<std::optional<uint32_t>> get_owned_num_rows(const lake::Rowset& rowset, size_t segment_pos,
                                                            const std::optional<SeekRange>& range,
                                                            const SegmentSharedPtr& segment) {
    SegmentReadOptions read_options;
    RETURN_IF_ERROR(rowset.set_segment_tablet_range(segment_pos, range, &read_options));
    // An empty segment cannot be seeked.
    if (!read_options.tablet_range.has_value() || segment->num_rows() == 0) {
        return std::nullopt;
    }
    ASSIGN_OR_RETURN(auto rowids, segment_seek_range_to_rowid_range(segment, *read_options.tablet_range,
                                                                    LakeIOOptions{.fill_data_cache = true}));
    return std::optional<uint32_t>(rowids.has_value() ? rowids->span_size() : 0);
}

LakeMetaReader::LakeMetaReader() : MetaReader() {}

LakeMetaReader::~LakeMetaReader() = default;

Status LakeMetaReader::init(const LakeMetaReaderParams& read_params) {
    _params = read_params;

    auto* tablet_manager = read_params.tablet_manager;
    RETURN_IF(tablet_manager == nullptr, Status::InternalError("lake tablet manager is not initialized"));
    ASSIGN_OR_RETURN(auto tablet, tablet_manager->get_tablet(read_params.tablet_id, read_params.version.second));

    TabletSchemaCSPtr base_schema;
    if (read_params.schema_key.has_value()) {
        RETURN_IF(!read_params.schema_scan_context.has_value(),
                  Status::InternalError("schema scan context is not initialized"));
        const auto& schema_scan_context = *read_params.schema_scan_context;
        ASSIGN_OR_RETURN(base_schema,
                         tablet_manager->table_schema_service()->get_schema_for_scan(
                                 *read_params.schema_key, read_params.tablet_id, schema_scan_context.query_id,
                                 schema_scan_context.coordinator_fe, tablet.metadata()));
    } else {
        // no schema key indicates FE has not been upgraded to use fast schema evolution v2,
        // so fallback to the old way to get schema from tablet metadata
        base_schema = tablet.get_schema();
    }

    // Build and possibly extend tablet schema using access paths
    TabletSchemaCSPtr tablet_schema = base_schema;
    if (read_params.column_access_paths != nullptr && !read_params.column_access_paths->empty()) {
        TabletSchemaSPtr tmp_schema = TabletSchema::copy(*base_schema);
        int field_number = read_params.next_uniq_id;
        for (auto& path : *read_params.column_access_paths) {
            // See olap_meta_scanner: only JSONV2 extended (linear) paths become synthetic tablet
            // columns; skip non-extended cbo_prune_subfield multi-child trees, which linear_path()
            // cannot handle and which the reader consumes via its leaf iterator instead.
            if (!path->is_extended()) {
                continue;
            }
            int root_column_index = tmp_schema->field_index(path->path());
            RETURN_IF(root_column_index < 0, Status::RuntimeError("unknown access path: " + path->path()));

            TabletColumn column;
            column.set_name(path->linear_path());
            column.set_unique_id(++field_number);
            column.set_type(path->value_type().type);
            column.set_length(path->value_type().len);
            column.set_is_nullable(true);
            const auto& root_column = tmp_schema->column(static_cast<size_t>(root_column_index));
            column.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), root_column.unique_id()));

            // Same as the scan path (extend_schema_by_access_paths / LakeDataSource): inherit the
            // root JSON column's default value. Segments written before the JSON column was added
            // serve the subfield from a DefaultValueColumnIterator; without the default that
            // iterator reports only_nulls() and dictionary collection skips those rows, so the
            // global dictionary would miss the default value the scan actually returns.
            inherit_default_value_from_json(&column, root_column, path.get());

            tmp_schema->append_column(column);
            VLOG(2) << "extend the tablet-schema: " << column.debug_string();
        }
        tablet_schema = tmp_schema;
    }

    ASSIGN_OR_RETURN(tablet_schema, extend_schema_by_virtual_columns(tablet_schema));
    RETURN_IF_ERROR(_build_collect_context(tablet_schema, read_params));
    RETURN_IF_ERROR(_init_seg_meta_collecters(tablet, read_params));

    _collect_context.cursor_idx = 0;
    _is_init = true;
    _has_more = true;
    return Status::OK();
}

Status LakeMetaReader::_build_collect_context(const TabletSchemaCSPtr& tablet_schema,
                                              const LakeMetaReaderParams& read_params) {
    for (const auto& it : *(read_params.id_to_names)) {
        std::string col_name = "";
        std::string collect_field = "";
        RETURN_IF_ERROR(SegmentMetaCollecter::parse_field_and_colname(it.second, &collect_field, &col_name));

        int32_t index = tablet_schema->field_index(col_name);
        if (index < 0) {
            std::stringstream ss;
            ss << "invalid column name: " << it.second;
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        }

        // get column type
        LogicalType type = tablet_schema->column(index).type();
        _collect_context.seg_collecter_params.field_type.emplace_back(type);

        // get collect field
        _collect_context.seg_collecter_params.fields.emplace_back(collect_field);

        // get column id
        _collect_context.seg_collecter_params.cids.emplace_back(index);

        // low cardinality threshold
        _collect_context.seg_collecter_params.low_cardinality_threshold = read_params.low_card_threshold;

        // get result slot id
        _collect_context.result_slot_ids.emplace_back(it.first);

        // only collect the field of dict need read data page
        // others just depend on footer
        if (collect_field == META_DICT_MERGE || collect_field == META_COUNT_COL ||
            collect_field == META_COLUMN_COMPRESSED_SIZE) {
            _collect_context.seg_collecter_params.read_page.emplace_back(true);
        } else {
            _collect_context.seg_collecter_params.read_page.emplace_back(false);
        }
        _has_count_agg |= (collect_field == META_COUNT_ROWS);
        _has_count_agg |= (collect_field == META_COUNT_COL);
    }
    _collect_context.seg_collecter_params.tablet_schema = tablet_schema;
    return Status::OK();
}

Status LakeMetaReader::_init_seg_meta_collecters(const lake::VersionedTablet& tablet,
                                                 const LakeMetaReaderParams& params) {
    std::vector<SegmentSharedPtr> segments;
    std::vector<SegmentMetaCollectOptions> options_list;
    RETURN_IF_ERROR(_get_segments(tablet, &segments, &options_list));
    for (int i = 0; i < segments.size(); ++i) {
        auto& segment = segments[i];
        // A null placeholder slot means a segment was dropped (e.g. a lost segment via
        // experimental_lake_ignore_lost_segment); skip it whatever the cause. segments and options_list
        // are built index-aligned in _get_segments(), so skipping the pair keeps every other segment at
        // its correct position.
        if (segment == nullptr) {
            continue;
        }
        auto& options = options_list[i];
        auto seg_collecter = std::make_unique<SegmentMetaCollecter>(segment);

        RETURN_IF_ERROR(seg_collecter->init(&_collect_context.seg_collecter_params, options));
        _collect_context.seg_collecters.emplace_back(std::move(seg_collecter));
    }

    return Status::OK();
}

Status LakeMetaReader::_get_segments(const lake::VersionedTablet& tablet, std::vector<SegmentSharedPtr>* segments,
                                     std::vector<SegmentMetaCollectOptions>* options_list) {
    const auto& fields = _collect_context.seg_collecter_params.fields;
    const bool count_rows = std::find(fields.begin(), fields.end(), META_COUNT_ROWS) != fields.end();
    auto rowsets = tablet.get_rowsets();
    for (const auto& rowset : rowsets) {
        ASSIGN_OR_RETURN(auto rowset_segs, rowset->segments(true));
        std::optional<SeekRange> range;
        if (count_rows) {
            ASSIGN_OR_RETURN(range, rowset->get_seek_range());
        }
        for (int seg_id = 0; seg_id < rowset_segs.size(); ++seg_id) {
            SegmentMetaCollectOptions options;
            options.is_primary_keys = tablet.get_schema()->keys_type() == KeysType::PRIMARY_KEYS;
<<<<<<< HEAD
=======
            // Segment identity has to be filled in for every key type, not only PRIMARY_KEYS. A metadata
            // scan answers min/max of the virtual columns _tablet_id_ and _rss_id_ straight out of these
            // fields, so leaving them at their default 0 on a DUPLICATE/UNIQUE/AGGREGATE tablet makes those
            // aggregates silently return 0 instead of the real ids. Only the delta column group loader
            // below is primary-key-only in shared-data for now; the identity fields are unrelated to it,
            // and the shared-nothing OlapMetaReader already sets all four unconditionally.
            options.tablet_id = tablet.metadata()->id();
            options.version = tablet.version();
            // seg_id is only the position in the segment vector. The persisted segment index,
            // SegmentMetadataPB.segment_idx, stops being positional as soon as a rowset keeps a subset of
            // its original segments -- tablet splitting drops the segments a new tablet does not own and
            // leaves the survivors with their original indexes. Segment::id() is that persisted index, and
            // an ordinary scan reports _rss_id_ as rowset id + Segment::id()
            // (SegmentIterator::_init_virtual_column_iterator), so both fields have to be derived through
            // it or a metadata scan would answer min/max(_rss_id_) with a value no ordinary scan of the
            // same segment ever returns.
            options.segment_id = lake::get_segment_idx(rowset->metadata(), seg_id);
            options.rss_id = lake::get_rssid(rowset->metadata(), seg_id);
            if (range.has_value() && rowset_segs[seg_id] != nullptr) {
                ASSIGN_OR_RETURN(options.owned_num_rows,
                                 get_owned_num_rows(*rowset, seg_id, range, rowset_segs[seg_id]));
            }
>>>>>>> f8305ad5a81... [Enhancement][RB-2775] Answer COUNT from segment metadata on range distribution tables (#74844)
            // In shared-data arch, only primary key table support delta column group for now.
            if (options.is_primary_keys) {
                options.tablet_id = tablet.metadata()->id();
                options.version = tablet.version();
                options.segment_id = lake::get_segment_idx(rowset->metadata(), seg_id);
                options.pk_rowsetid = rowset->id();
                options.rss_id = rowset->metadata().id() + seg_id;
                options.dcg_loader = std::make_shared<lake::LakeDeltaColumnGroupLoader>(tablet.metadata());
            }
            options_list->emplace_back(std::move(options));
        }
        segments->insert(segments->end(), rowset_segs.begin(), rowset_segs.end());
    }
    return Status::OK();
}

Status LakeMetaReader::do_get_next(ChunkPtr* result) {
    const uint32_t chunk_capacity = _params.chunk_size;
    uint16_t chunk_start = 0;

    *result = std::make_shared<Chunk>();
    if (nullptr == result->get()) {
        return Status::InternalError("Failed to allocate new chunk.");
    }

    RETURN_IF_ERROR(_fill_result_chunk(result->get()));

    while ((chunk_start < chunk_capacity) && _has_more) {
        RETURN_IF_ERROR(_read((*result).get(), chunk_capacity - chunk_start));
        (*result)->check_or_die();
        size_t next_start = (*result)->num_rows();
        chunk_start = next_start;
    }

    return Status::OK();
}
} // namespace starrocks
