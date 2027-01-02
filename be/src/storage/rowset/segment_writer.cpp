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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/segment_writer.cpp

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

#include "storage/rowset/segment_writer.h"

#include <algorithm>
#include <memory>
#include <utility>

#include "base/hash/crc32c.h"
#include "base/string/faststring.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/datum_tuple.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/logging.h"            // LOG
#include "common/system/master_info.h" // get_master_run_mode
#include "fs/fs.h"                     // FileSystem
#include "gen_cpp/lake_types.pb.h"
#include "gen_cpp/segment.pb.h"
#include "runtime/current_thread.h"
#include "storage/base/short_key_index.h"
#include "storage/chunk_variant_helper.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/inverted/inverted_index_option.h"
#include "storage/row_store_encoder.h"
#include "storage/rowset/column_writer.h" // ColumnWriter
#include "storage/rowset/json_column_writer.h"
#include "storage/rowset/ordinal_page_index.h" // OrdinalIndexWriter::finish
#include "storage/rowset/page_io.h"
#include "storage/rowset/segment_file_info.h"
#include "storage/seek_tuple.h"
#include "types/json_value.h"
#include "types/logical_type.h"

namespace starrocks {

namespace {
// The cluster's run mode, as the FE reports it over the heartbeat.
//
// Neither `#ifdef USE_STAROS` nor the presence of a lake TabletManager will do here, and both are
// tempting: the official artifact is built with `--enable-shared-data`
// (docker/dockerfiles/artifacts/artifact.Dockerfile), and startup then selects the starlet lake
// provider whenever USE_STAROS is defined, regardless of run mode
// (service_be/starrocks_be.cpp). Either check is therefore true on a shared-nothing deployment
// too, which would hand it the tail layout that the config and the documentation promise it will
// not get.
//
// Unknown -- no heartbeat yet -- is treated as shared-nothing, so an early write keeps the
// original layout rather than guessing.
bool is_shared_data_mode() {
    auto run_mode = get_master_run_mode();
    return run_mode.has_value() && run_mode.value() == TRunMode::SHARED_DATA;
}
} // namespace

const char* const k_segment_magic = "D0R1";
const uint32_t k_segment_magic_length = 4;

SegmentWriter::SegmentWriter(std::unique_ptr<WritableFile> wfile, uint32_t segment_id, TabletSchemaCSPtr tablet_schema,
                             SegmentWriterOptions opts)
        : _segment_id(segment_id),
          _tablet_schema(std::move(tablet_schema)),
          _opts(std::move(opts)),
          _wfile(std::move(wfile)),
          // _tail_index_layout_usable is seeded FROM _tail_index_layout, so it has to be
          // initialized after it -- which the declaration order guarantees. Keep the list in
          // declaration order or -Wreorder fires.
          _tail_index_layout(config::lake_enable_segment_tail_index_region && is_shared_data_mode()),
          _tail_index_layout_usable(_tail_index_layout) {
    CHECK_NOTNULL(_wfile.get());
}

SegmentWriter::~SegmentWriter() = default;

const std::string& SegmentWriter::segment_path() const {
    return _wfile->filename();
}

void SegmentWriter::_init_column_meta(ColumnMetaPB* meta, uint32_t column_id, const TabletColumn& column) {
    meta->set_column_id(column_id);
    meta->set_unique_id(column.unique_id());
    meta->set_type(column.type());
    meta->set_length(column.length());
    meta->set_encoding(DEFAULT_ENCODING);
    // For column_writer, data_page_body includes two slices: `encoded values` + `nullmap`.
    // However, LZ4 doesn't support compressing multiple slices. In order to use LZ4, one solution is to
    // copy the contents of the slice `nullmap` into the slice `encoded values`, but the cost of copying is still not small.
    // Here we set the compression from _tablet_schema which given from CREATE TABLE statement.
    meta->set_compression(_tablet_schema->compression_type());
    meta->set_compression_level(_tablet_schema->compression_level());
    // A column listed in zstd_compression_columns carries its own ZSTD codec,
    // overriding the table-level compression. This is the user's request and does
    // NOT depend on enable_zstd_compression_dict: that switch only governs whether
    // the internal shared dictionary is built, never whether the column is ZSTD.
    // The per-column flag lives only on the top-level column, so the subcolumn
    // recursion below never re-triggers this.
    if (column.use_zstd_compression()) {
        meta->set_compression(CompressionTypePB::ZSTD);
    }
    meta->set_is_nullable(column.is_nullable());

    // TODO(mofei) set the format_version from column
    if (column.type() == TYPE_JSON) {
        JsonMetaPB* json_meta = meta->mutable_json_meta();
        json_meta->set_format_version(kJsonMetaDefaultFormatVersion);
        json_meta->set_has_remain(false);
        json_meta->set_is_flat(false);
    }

    for (uint32_t i = 0; i < column.subcolumn_count(); ++i) {
        _init_column_meta(meta->add_children_columns(), column_id, column.subcolumn(i));
    }
}

Status SegmentWriter::init() {
    return init(true);
}

Status SegmentWriter::init(bool has_key) {
    std::vector<uint32_t> all_column_indexes;
    all_column_indexes.reserve(_tablet_schema->num_columns());
    for (uint32_t i = 0; i < _tablet_schema->num_columns(); ++i) {
        all_column_indexes.emplace_back(i);
    }
    return init(all_column_indexes, has_key);
}

Status SegmentWriter::init(const std::vector<uint32_t>& column_indexes, bool has_key, SegmentFooterPB* footer) {
    DCHECK(_column_writers.empty());
    DCHECK(_column_indexes.empty());

    // merge partial segment footer
    // in partial update, key columns and some value columns have been written in partial segment
    // rewrite partial segment into full segment only need to write other value columns into full segment
    // merge partial segment footer to avoid loss of metadata
    if (footer != nullptr) {
        // Continuing a segment someone else started: SegmentRewriter copies the partial segment's
        // prefix byte for byte and this writer only appends the remaining value columns. The
        // copied columns keep the ordinal index pages they were written with, so a tail region
        // gathered from the appended columns would advertise a range covering only some of the
        // segment's indexes. Keep the original layout for the whole rewrite instead.
        _tail_index_layout_usable = false;
        for (uint32_t ordinal = 0; ordinal < footer->columns().size(); ++ordinal) {
            *_footer.add_columns() = footer->columns(ordinal);
        }
        if (footer->has_short_key_index_page()) {
            *_footer.mutable_short_key_index_page() = footer->short_key_index_page();
        }
        // The vector column may be one of the copied columns, and only its writer knew whether a .vi was
        // built. Losing the flag sends readers after a .vi that does not exist.
        if (footer->has_vector_index_storage_type()) {
            _footer.set_vector_index_storage_type(footer->vector_index_storage_type());
        }
        _verify_footer();
        // in partial update, key columns have been written in partial segment
        // set _num_rows as _num_rows in partial segment
        _num_rows = footer->num_rows();
    }

    _column_indexes.insert(_column_indexes.end(), column_indexes.begin(), column_indexes.end());
    _column_writers.reserve(_column_indexes.size());
    size_t num_columns = _tablet_schema->num_columns();
    std::map<uint32_t, uint32_t> sort_column_idx_by_column_index;
    size_t json_columns = 0;
    for (uint32_t column_index : _column_indexes) {
        json_columns += column_index < num_columns && _tablet_schema->column(column_index).type() == TYPE_JSON;
    }
    for (uint32_t i = 0; i < _column_indexes.size(); i++) {
        uint32_t column_index = _column_indexes[i];
        if (column_index >= num_columns) {
            return Status::InternalError(
                    strings::Substitute("column index $0 out of range $1", column_index, num_columns));
        }

        const auto& column = _tablet_schema->column(column_index);
        ColumnWriterOptions opts;
        opts.page_format = 2;
        opts.meta = _footer.add_columns();

        if (!_opts.referenced_column_ids.empty()) {
            DCHECK(_opts.referenced_column_ids.size() == num_columns);
            _init_column_meta(opts.meta, _opts.referenced_column_ids[column_index], column);
        } else {
            _init_column_meta(opts.meta, column_index, column);
        }

        // turn on the compression-dictionary write path for this column. The
        // ScalarColumnWriter samples/builds the dict; for JSON columns the flag
        // is further propagated to the flat-json sub-columns by
        // FlatJsonColumnWriter. Gated on the master switch so it can be disabled
        // at runtime.
        // The dictionary itself IS gated on the switch: with it off the column is
        // still ZSTD, just without a shared dictionary.
        if (config::enable_zstd_compression_dict && column.use_zstd_compression()) {
            opts.use_zstd_compression = true;
        }

        // Per-column data page size. Unset (0) keeps config::data_page_size, so a
        // table that does not ask for one is written exactly as before. The bound
        // mirrors the one the FE validates against; it is repeated here because the
        // value arrives over the wire and the page size decides how much a single
        // point lookup has to decompress.
        if (column.zstd_compression_page_size() > 0) {
            constexpr uint32_t kMinDataPageSize = 4 * 1024;
            constexpr uint32_t kMaxDataPageSize = 1024 * 1024;
            opts.data_page_size = std::clamp(column.zstd_compression_page_size(), kMinDataPageSize, kMaxDataPageSize);
        }

        // now we create zone map for key columns
        // and not support zone map for array type.
        // TODO(mofei) refactor it to type specification
        const bool enable_pk_zone_map = config::enable_pk_value_column_zonemap &&
                                        _tablet_schema->keys_type() == KeysType::PRIMARY_KEYS &&
                                        is_zone_map_key_type(column.type());
        const bool enable_dup_zone_map =
                _tablet_schema->keys_type() == KeysType::DUP_KEYS && is_zone_map_key_type(column.type());
        opts.need_zone_map = column.is_key() || enable_pk_zone_map || enable_dup_zone_map || column.is_sort_key();
        // Create prefix zonemap for string type, but only truncate it for non-key columns
        opts.need_zone_map |= config::enable_string_prefix_zonemap && is_string_type(column.type());
        opts.zone_map_truncate_string =
                config::enable_string_prefix_zonemap && is_string_type(column.type()) && !column.is_key();
        if (column.type() == LogicalType::TYPE_ARRAY) {
            opts.need_zone_map = false;
        }
        opts.need_bloom_filter = column.is_bf_column();
        opts.need_bitmap_index = column.has_bitmap_index();
        opts.need_inverted_index = _tablet_schema->has_index(column.unique_id(), GIN);
        opts.need_vector_index = _tablet_schema->has_index(column.unique_id(), IndexType::VECTOR);
        // Bundle-file segments (shared-data) suppress per-column .vi generation: the
        // segment filename in metadata is the bundle filename, not the per-segment
        // name used to derive .vi paths, so producing per-segment .vi here would
        // generate paths that don't match what readers look up. Disable need_vector_index
        // before the column writers are constructed so ArrayColumnWriter does not try
        // to spin up a VectorIndexWriter and look up a non-existent entry in
        // standalone_index_file_paths. Async mode also skips per-column writer creation;
        // .vi files are produced later by the deferred build task.
        if (opts.need_vector_index && (_opts.skip_vector_index || _opts.defer_vector_index_build)) {
            opts.need_vector_index = false;
        }

        RETURN_IF_ERROR(_tablet_schema->get_indexes_for_column(column.unique_id(), &opts.tablet_index));
        if (opts.need_inverted_index && _opts.segment_file_mark.rowset_path_prefix.empty()) {
            // Writers that produce auxiliary segments without a segment file mark (e.g. the
            // column-mode partial update .cols writer) cannot derive a valid standalone index
            // path: the path built below would be malformed and readers never look it up.
            // Skip standalone (CLucene) index generation there instead of writing it to a
            // bogus location; readers fall back to evaluating predicates on the data.
            // Footer-inlined implementations (builtin) need no path and are kept.
            ASSIGN_OR_RETURN(auto imp_type, get_inverted_imp_type(opts.tablet_index.at(GIN)));
            if (imp_type != InvertedImplementType::BUILTIN) {
                opts.need_inverted_index = false;
            }
        }
        if (opts.need_inverted_index) {
            opts.standalone_index_file_paths.emplace(
                    GIN, IndexDescriptor::inverted_index_file_path(_opts.segment_file_mark.rowset_path_prefix,
                                                                   _opts.segment_file_mark.rowset_id, _segment_id,
                                                                   opts.tablet_index.at(GIN).index_id()));
        } else if (opts.need_vector_index) {
            int64_t index_id = opts.tablet_index.at(IndexType::VECTOR).index_id();
            // Shared-data mode: tablet writer pre-populates vector_index_file_paths with
            // location-provider-resolved paths. Shared-nothing mode: the map is empty and
            // we fall back to the IndexDescriptor-based path.
            auto it = _opts.vector_index_file_paths.find(index_id);
            if (it != _opts.vector_index_file_paths.end()) {
                opts.standalone_index_file_paths.emplace(IndexType::VECTOR, it->second);
            } else if (_opts.segment_file_mark.rowset_path_prefix.empty()) {
                // Same as the GIN case above: a writer given neither a .vi path nor a segment file mark (the
                // column-mode .cols writer, the column-upsert new-row writer) would build "/_0_<id>.vi".
                // Skip the index; the footer then says NONE and readers fall back to brute force.
                opts.need_vector_index = false;
            } else {
                opts.standalone_index_file_paths.emplace(
                        IndexType::VECTOR, IndexDescriptor::vector_index_file_path(
                                                   _opts.segment_file_mark.rowset_path_prefix,
                                                   _opts.segment_file_mark.rowset_id, _segment_id, index_id));
            }
        }

        if (column.type() == LogicalType::TYPE_ARRAY) {
            if (opts.need_bloom_filter) {
                return Status::NotSupported("Do not support bloom filter for array type");
            }
            if (opts.need_bitmap_index) {
                return Status::NotSupported("Do not support bitmap index for array type");
            }
        }

        if (column.type() == LogicalType::TYPE_VARCHAR && _opts.global_dicts != nullptr) {
            auto iter = _opts.global_dicts->find(column.name().data());
            if (iter != _opts.global_dicts->end()) {
                opts.global_dict = &iter->second.dict;
                _global_dict_columns_valid_info[iter->first] = true;
            }
        }
        if (column.type() == LogicalType::TYPE_JSON && _opts.global_dicts != nullptr) {
            opts.field_name = column.name();
            std::string_view col_name = column.name();
            for (auto& [k, dict_v] : *_opts.global_dicts) {
                // k can be a.b.c, we must check the first token matches column.name()
                size_t dot_pos = k.find('.');
                std::string first_token = (dot_pos == std::string::npos) ? k : k.substr(0, dot_pos);
                if (first_token == col_name) {
                    opts.flat_json_dicts.emplace(k, dict_v.dict);
                    _global_dict_columns_valid_info[k] = true;
                    VLOG(2) << "set global dict for json column: " << k;
                }
            }
        }

        opts.need_flat = config::enable_json_flat;
        opts.is_compaction = _opts.is_compaction;
        opts.json_columns_in_segment = std::max<size_t>(1, json_columns);

        if (column.type() == LogicalType::TYPE_JSON && _opts.flat_json_config != nullptr) {
            opts.need_flat = _opts.flat_json_config->is_flat_json_enabled();
            opts.flat_json_config = _opts.flat_json_config.get();
        }

        ASSIGN_OR_RETURN(auto writer, ColumnWriter::create(opts, &column, _wfile.get()));
        RETURN_IF_ERROR(writer->init());
        _column_writers.push_back(std::move(writer));
        if (column.is_sort_key()) {
            sort_column_idx_by_column_index[column_index] = i;
        }
    }
    // Only a key-columns pass builds the short key index out of these positions (see the
    // `if (_has_key)` branch of append_chunk), so only it needs the whole sort key present. A
    // value-only pass -- a partial-update segment rewrite, or a vertical writer's value column group
    // -- never touches _sort_column_indexes, and demanding the full sort key there is a false alarm:
    // fatal once ORDER BY puts value columns into a primary key table's sort key, since the pass then
    // holds SOME sort key columns (map non-empty) but not the key ones.
    if (has_key && !sort_column_idx_by_column_index.empty()) {
        for (auto& column_idx : _tablet_schema->sort_key_idxes()) {
            auto iter = sort_column_idx_by_column_index.find(column_idx);
            if (iter != sort_column_idx_by_column_index.end()) {
                _sort_column_indexes.emplace_back(iter->second);
            } else {
                // Currently we have the following two scenarios：
                //  1. data load or horizontal compaction, we will write the whole row data once a time
                //  2. vertical compaction, we will first write all sort key columns and write value columns by group
                // So the all sort key columns should be found in `_column_indexes` so far.
                std::string err_msg =
                        strings::Substitute("column[$0]: $1 is sort key but not find while init segment writer",
                                            column_idx, _tablet_schema->column(column_idx).name().data());
                return Status::InternalError(err_msg);
            }
        }
    }

    _has_key = has_key;
    if (_has_key) {
        _index_builder = std::make_unique<ShortKeyIndexBuilder>(_segment_id, _opts.num_rows_per_block);
    }

    const auto& column = _tablet_schema->columns().back();
    if (column.name() == Schema::FULL_ROW_COLUMN) {
        std::vector<ColumnId> cids(_tablet_schema->num_columns() - 1);
        for (int i = 0; i < _tablet_schema->num_columns() - 1; i++) {
            cids[i] = i;
        }
        _schema_without_full_row_column = std::make_unique<Schema>(_tablet_schema->schema(), cids);
    }

    _verify_footer();

    return Status::OK();
}

void SegmentWriter::write_sort_key_fields_to(SegmentFileInfo& file_info) {
    file_info.sort_key_min = _sort_key_min;
    file_info.sort_key_max = _sort_key_max;
}

// TODO(lingbin): Currently this function does not include the size of various indexes,
// We should make this more precise.
// NOTE: This function will be called when any row of data is added, so we need to
// make this function efficient.
uint64_t SegmentWriter::estimate_segment_size() {
    // footer_size(4) + checksum(4) + segment_magic(4)
    uint64_t size = 12;
    for (auto& column_writer : _column_writers) {
        size += column_writer->estimate_buffer_size();
    }
    size += _index_builder->size();
    return size;
}

uint64_t SegmentWriter::current_filesz() const {
    return _wfile->size();
}

Status SegmentWriter::finalize(uint64_t* segment_file_size, uint64_t* index_size, uint64_t* footer_position) {
    RETURN_IF_ERROR(finalize_columns(index_size));
    // The deferred region is written by finalize_footer(), so its bytes are added here rather
    // than inside finalize_columns(). (The vertical path discards its per-group index_size
    // already, so nothing is lost there.)
    if (_small_index_region_deferred) {
        RETURN_IF_ERROR(_write_small_index_region(index_size));
        _small_index_region_deferred = false;
    }
    *footer_position = _wfile->size();
    return finalize_footer(segment_file_size);
}

Status SegmentWriter::finalize_columns(uint64_t* index_size) {
    if (_has_key || _num_rows == 0) {
        // _num_rows == 0 && !_has_key means this segment not contains key columns
        _num_rows = _num_rows_written;
    } else if (_num_rows != _num_rows_written) {
        return Status::InternalError(strings::Substitute("num rows written $0 is not equal to segment num rows $1",
                                                         _num_rows_written, _num_rows));
    }
    _num_rows_written = 0;

    size_t num_columns = _tablet_schema->num_columns();

    // Gather the one index a cold scan cannot avoid and cannot get for free -- the ordinal index
    // of every accessed column -- into one contiguous run at the tail, immediately before the
    // footer (see config::lake_enable_segment_tail_index_region).
    //
    // The page zone map deliberately stays inline, right after its own column's data pages. In
    // the legacy layout an index sitting next to its column's data rides in the same cache block
    // as data the query is already reading, so it costs nothing; a zone map is only consulted for
    // a predicate column, whose data the scan is about to read anyway, so it keeps that free ride.
    // The ordinal index does not: it is loaded for every projected column before any data page is
    // touched. Measured over five interleaved cold rounds on two shared-data clusters, counting
    // remote 1 MiB blocks against the legacy layout: -121 on ClickBench (105 columns) and -146 on
    // SSB SF100 with the zone maps left inline, against -72 and -63 with them hoisted too.
    //
    // This works for a vertical writer too, which calls finalize_columns() once per column
    // group: the deferred writers accumulate across groups and finalize_footer() flushes them
    // all at the end, so an early group's indexes still land at the tail rather than under a
    // later group's data pages. That matters far more than it first appears -- compaction picks
    // VERTICAL for any table wider than vertical_compaction_max_columns_per_group (5) with more
    // than one source rowset, so leaving it on the legacy layout would mean the region vanished
    // from essentially every wide table at its first real compaction.
    //
    // The larger optional indexes (bloom filter, bitmap, inverted, vector) stay inline for the
    // same reason as the zone maps, plus their own: they are read only when a predicate needs
    // them, and they are big enough that hoisting them would inflate the region.
    const bool defer_small_index = _tail_index_layout_usable;

    for (size_t i = 0; i < _column_indexes.size(); ++i) {
        uint32_t column_index = _column_indexes[i];
        if (column_index >= num_columns) {
            return Status::InternalError(
                    strings::Substitute("column index $0 out of range $1", column_index, num_columns));
        }

        auto& column_writer = _column_writers[i];
        RETURN_IF_ERROR(column_writer->finish());
        // write data
        RETURN_IF_ERROR(column_writer->write_data());
        // write index
        uint64_t index_offset = _wfile->size();
        if (!defer_small_index) {
            RETURN_IF_ERROR(column_writer->write_ordinal_index());
        }
        RETURN_IF_ERROR(column_writer->write_zone_map());
        RETURN_IF_ERROR(column_writer->write_bitmap_index());
        RETURN_IF_ERROR(column_writer->write_bloom_filter_index());
        RETURN_IF_ERROR(column_writer->write_inverted_index());

        uint64_t standalone_index_size = 0;
        RETURN_IF_ERROR(column_writer->write_vector_index(&standalone_index_size));
        *index_size += _wfile->size() - index_offset + standalone_index_size;
        _standalone_index_size += standalone_index_size;

        // The footer's vector_index_storage_type is a segment-level flag: any column that
        // produced a standalone .vi file makes the whole segment STANDALONE. Only upgrade
        // to STANDALONE here; never reset back to NONE for subsequent non-vector columns.
        if (standalone_index_size > 0) {
            _footer.set_vector_index_storage_type(VECTOR_INDEX_STORAGE_STANDALONE);
            _has_vector_index_written = true;
        } else if (!_has_vector_index_written &&
                   _tablet_schema->has_index(_tablet_schema->column(column_index).unique_id(), IndexType::VECTOR)) {
            // No .vi was produced inline. In async/deferred mode the build task will produce one
            // later iff this segment has enough rows (bundle segments included now -- their .vi is
            // named per-tablet). Mark STANDALONE so the read path looks for the .vi when it lands;
            // otherwise mark NONE so readers fall back to brute-force instead of waiting forever.
            const bool will_build_async =
                    _opts.defer_vector_index_build && _num_rows >= _opts.vector_index_build_threshold;
            _footer.set_vector_index_storage_type(will_build_async ? VECTOR_INDEX_STORAGE_STANDALONE
                                                                   : VECTOR_INDEX_STORAGE_NONE);
        }

        // check global dict valid
        _check_column_global_dict_valid(column_writer.get(), column_index);

        if (defer_small_index) {
            // Take just the ordinal-index builder; everything else this writer holds has been
            // flushed above and is released with it, exactly as before.
            column_writer->take_ordinal_index_builders(&_deferred_ordinal_indexes);
        }
        // reset to release memory
        column_writer.reset();
    }

    _column_writers.clear();
    _column_indexes.clear();

    // The short key index keeps the position it has always had, right here at the end of the
    // column group that carried the keys. Only the ordinal indexes move.
    if (_has_key) {
        uint64_t index_offset = _wfile->size();
        RETURN_IF_ERROR(_write_short_key_index());
        *index_size += _wfile->size() - index_offset;
        _index_builder.reset();
    }

    if (defer_small_index) {
        _small_index_region_deferred = true;
    }
    return Status::OK();
}

// Every column's ordinal index, written back to back immediately before the footer. Called from
// finalize_footer() so that it runs after the LAST column group's data, which is what lets a
// vertical writer produce the layout at all.
//
// Sitting immediately before the footer is the whole point: parsing the footer already fetches the
// file's final cache block, so an ordinal index that lands in it arrives at no extra cost. That is
// worth doing for these and not for the other indexes, because _init_column_iterators() loads one
// for every projected column before any other index and before any data page.
//
// Nothing else moves. The short key index keeps its old position, and every index is still located
// through its own absolute PagePointer, so no reader may assume anything about the layout.
Status SegmentWriter::_write_small_index_region(uint64_t* index_size) {
    const uint64_t region_offset = _wfile->size();

    for (auto& deferred : _deferred_ordinal_indexes) {
        RETURN_IF_ERROR(deferred.builder->finish(_wfile.get(), deferred.meta->add_indexes()));
        // reset to release memory
        deferred.builder.reset();
    }
    _deferred_ordinal_indexes.clear();

    const uint64_t region_size = _wfile->size() - region_offset;
    if (index_size != nullptr) {
        *index_size += region_size;
    } else {
        // finalize_footer() has no index_size out-param, and the vertical rowset writer has
        // already finished accumulating from finalize_columns() by the time it calls us. Without
        // this the region's bytes are counted as data rather than index, understating
        // index_disk_size and inflating data_disk_size, which feeds compaction sizing.
        _unreported_small_index_region_size += region_size;
    }
    _footer.set_small_index_region_offset(region_offset);
    _footer.set_small_index_region_size(region_size);
    return Status::OK();
}

Status SegmentWriter::finalize_footer(uint64_t* segment_file_size, uint64_t* footer_position) {
    if (_small_index_region_deferred) {
        // Before footer_position is taken: the region has to sit between the last data page and
        // the footer, and the caller's footer_position must point at the footer itself.
        RETURN_IF_ERROR(_write_small_index_region(nullptr));
        _small_index_region_deferred = false;
    }
    if (footer_position != nullptr) {
        *footer_position = _wfile->size();
    }
    RETURN_IF_ERROR(_write_footer());
    *segment_file_size = _wfile->size();
    return _wfile->close();
}

Status SegmentWriter::_write_short_key_index() {
    std::vector<Slice> body;
    PageFooterPB footer;
    RETURN_IF_ERROR(_index_builder->finalize(_num_rows, &body, &footer));
    PagePointer pp;
    // short key index page is not compressed right now
    RETURN_IF_ERROR(PageIO::write_page(_wfile.get(), body, footer, &pp));
    pp.to_proto(_footer.mutable_short_key_index_page());
    return Status::OK();
}

Status SegmentWriter::_write_footer() {
    _footer.set_version(2);
    _footer.set_num_rows(_num_rows);

    _verify_footer();

    // Footer := SegmentFooterPB, FooterPBSize(4), FooterPBChecksum(4), MagicNumber(4)
    std::string footer_buf;
    if (!_footer.SerializeToString(&footer_buf)) {
        return Status::InternalError("failed to serialize segment footer");
    }

    faststring fixed_buf;
    // footer's size
    put_fixed32_le(&fixed_buf, footer_buf.size());
    // footer's checksum
    uint32_t checksum = crc32c::Value(footer_buf.data(), footer_buf.size());
    put_fixed32_le(&fixed_buf, checksum);
    // Append magic number. we don't write magic number in the header because
    // that will need an extra seek when reading
    fixed_buf.append(k_segment_magic, k_segment_magic_length);

    std::vector<Slice> slices{footer_buf, fixed_buf};
    return _write_raw_data(slices);
}

Status SegmentWriter::_write_raw_data(const std::vector<Slice>& slices) {
    RETURN_IF_ERROR(_wfile->appendv(&slices[0], slices.size()));
    return Status::OK();
}

// Sort-key positions only: materializing the whole row allocates tens of GB when a value column holds a huge ARRAY.
Status SegmentWriter::_append_sort_key_index_entry(const Chunk& chunk, size_t row) {
    TRY_CATCH_BAD_ALLOC({
        std::vector<Datum> values(chunk.num_columns());
        for (uint32_t idx : _sort_column_indexes) {
            // SeekTuple encodes an out-of-range sort column as NULL; leave the slot unset rather than indexing OOB.
            if (idx < values.size()) {
                values[idx] = chunk.get_column_by_index(idx)->get(row);
            }
        }
        SeekTuple tuple(*chunk.schema(), std::move(values));
        size_t keys = _tablet_schema->num_short_key_columns();
        RETURN_IF_ERROR(_index_builder->add_item(tuple.short_key_encode(keys, _sort_column_indexes, 0)));
    });
    return Status::OK();
}

// Whether a value of the CHAR column |column|, other than a NULL, takes less than |length| bytes.
static bool has_unpadded_value(const Column& column, const BinaryColumn& values, size_t length) {
    const size_t num_rows = column.size();
    const bool has_null = column.has_null();
    if (!has_null && config::enable_check_string_lengths) {
        // The load and the compaction pad their chunks: every value takes |length| bytes, and the total shows it. A
        // longer value could make up for a shorter one, but the column writer rejects it.
        return values.get_offset().back() != num_rows * length;
    }
    // Any bytes may lie under a NULL, and nothing rejects a longer value without the length check: look at the size of
    // each value.
    const uint8_t* nulls =
            has_null ? down_cast<const NullableColumn&>(column).immutable_null_column_data().data() : nullptr;
    return values.get_offset().visit_storage([&](const auto& offsets) {
        bool unpadded = false;
        for (size_t row = 0; row < num_rows; ++row) {
            const bool is_null = nulls != nullptr && nulls[row] != 0;
            unpadded |= !is_null & (offsets[row + 1] - offsets[row] < length);
        }
        return unpadded;
    });
}

// A segment stores a CHAR value zero-padded to the column's length, and a predicate looks up the padded value in the
// dictionary, the zone map and the indexes: it never finds a shorter one. The load and the compaction pad their chunks,
// but values that were read back from a segment or computed by an expression come without the padding. Add it here, on
// the way every value takes to a segment.
static Status append_char_column(ColumnWriter* writer, const Column& column, size_t length) {
    const auto* values = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(&column));
    if (!has_unpadded_value(column, *values, length)) {
        return writer->append(column);
    }

    // Pad in batches: a partial update appends a whole segment as one chunk, and the values of a wide column take far
    // more memory padded than they do in the chunk. The bytes are bounded as well: without the length check, a value
    // that is longer than the column is stored as it is. One that takes more than the bound is a batch of its own.
    constexpr size_t kBatchRows = 4096;
    const size_t num_rows = column.size();
    MutableColumnPtr batch = column.clone_empty();
    size_t batch_bytes = 0;
    std::string padded;
    for (size_t row = 0; row < num_rows; ++row) {
        const bool is_null = column.is_null(row);
        const Slice value = is_null ? Slice() : values->get_slice(row);
        if (value.size > length && config::enable_check_string_lengths) {
            // An expression may return a value that is longer than the column. The column writer checks the lengths
            // before it writes anything: let it reject the column as it is, and do not copy the value.
            return writer->append(column);
        }
        const size_t bytes = is_null ? 0 : std::max(value.size, length);
        if (batch->size() == kBatchRows || (batch_bytes > 0 && batch_bytes + bytes > kBatchRows * length)) {
            RETURN_IF_ERROR(writer->append(*batch));
            batch->reset_column();
            batch_bytes = 0;
        }
        if (is_null) {
            batch->append_nulls(1);
        } else if (value.size < length) {
            padded.assign(value.data, value.size);
            padded.resize(length, '\0');
            batch->append_datum(Datum(Slice(padded)));
        } else {
            batch->append_datum(Datum(value));
        }
        batch_bytes += bytes;
    }
    return writer->append(*batch);
}

Status SegmentWriter::append_chunk(const Chunk& chunk) {
    size_t chunk_num_rows = chunk.num_rows();
    size_t chunk_num_columns = chunk.num_columns();
    for (size_t i = 0; i < chunk_num_columns; ++i) {
        const Column* col = chunk.get_column_raw_ptr_by_index(i);
        const TabletColumn& tablet_column = _tablet_schema->column(_column_indexes[i]);
        if (tablet_column.type() == TYPE_CHAR && tablet_column.length() > 0) {
            RETURN_IF_ERROR(append_char_column(_column_writers[i].get(), *col, tablet_column.length()));
        } else {
            RETURN_IF_ERROR(_column_writers[i]->append(*col));
        }
    }

    // TODO(cbl): put the fill full row column logic here is a bit hacky, this segment writer is used in many other
    //            situations(compaction etc.), so better to put it into somewhere early in the write pipeline
    //            likely in _sink->flush_chunk at MemTable::flush
    if (_column_writers.size() == _tablet_schema->num_columns() &&
        _tablet_schema->columns().back().name() == Schema::FULL_ROW_COLUMN &&
        chunk_num_columns + 1 == _column_writers.size()) {
        // just missing full row column, generate it and write to file
        auto full_row_col = BinaryColumn::create();
        auto row_encoder = RowStoreEncoderFactory::instance()->get_or_create_encoder(SIMPLE);
        RETURN_IF_ERROR(row_encoder->encode_chunk_to_full_row_column(*_schema_without_full_row_column, chunk,
                                                                     full_row_col.get()));
        RETURN_IF_ERROR(_column_writers[chunk_num_columns]->append(*full_row_col));
    } else {
        DCHECK_EQ(_column_writers.size(), chunk_num_columns);
    }

    if (_has_key) {
        if (chunk_num_rows > 0) {
            if (_sort_key_min.empty()) {
                // The append_chunk is ordered, so the first is min
                _sort_key_min = build_variant_tuple_from_chunk_row(chunk, 0, _sort_column_indexes);
            }
            // The append_chunk is ordered, so the last is max
            _sort_key_max = build_variant_tuple_from_chunk_row(chunk, chunk_num_rows - 1, _sort_column_indexes);
        }

        for (size_t i = 0; i < chunk_num_rows; i++) {
            // At the begin of one block, so add a short key index entry
            if ((_num_rows_written % _opts.num_rows_per_block) == 0) {
                RETURN_IF_ERROR(_append_sort_key_index_entry(chunk, i));
            }
            ++_num_rows_written;
        }
    } else {
        _num_rows_written += chunk_num_rows;
    }
    return Status::OK();
}

void SegmentWriter::_verify_footer() {
#if !defined(NDEBUG) || defined(BE_TEST)
    std::set<uint32_t> unique_ids;
    for (auto&& col : _footer.columns()) {
        [[maybe_unused]] auto [iter, ok] = unique_ids.emplace(col.unique_id());
        CHECK(ok) << "Segment footer contains duplicate column id=" << col.unique_id() << ": " << _footer.DebugString();
    }
#endif
}

int64_t SegmentWriter::bundle_file_offset() const {
    return _wfile->bundle_file_offset();
}

StatusOr<std::unique_ptr<io::NumericStatistics>> SegmentWriter::get_numeric_statistics() {
    return _wfile->get_numeric_statistics();
}

void SegmentWriter::_check_column_global_dict_valid(ColumnWriter* column_writer, uint32_t column_index) {
    const auto& column = _tablet_schema->column(column_index);

    // Check global dict valid for string types
    if (!column_writer->is_global_dict_valid() && is_string_type(column.type())) {
        std::string col_name(column.name());
        _global_dict_columns_valid_info[col_name] = false;
    }

    // Check global dict valid for JSON type and collect sub-column dict info
    if (column.type() == LogicalType::TYPE_JSON) {
        auto* flat_json_writer = dynamic_cast<FlatJsonColumnWriter*>(column_writer);
        if (flat_json_writer != nullptr) {
            // Collect dict validity for each sub-column
            const auto& subcolumn_dict_valid = flat_json_writer->get_subcolumn_dict_valid();
            for (const auto& kv : subcolumn_dict_valid) {
                _global_dict_columns_valid_info[kv.first] = kv.second;
            }
        }
    }
}

} // namespace starrocks
