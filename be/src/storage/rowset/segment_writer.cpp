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

#include <memory>
#include <utility>

#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/datum_tuple.h"
#include "column/nullable_column.h"
#include "column/schema.h"
<<<<<<< HEAD
#include "common/config.h"
#include "common/logging.h" // LOG
#include "fs/fs.h"          // FileSystem
=======
#include "common/config_json_flat_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/logging.h"            // LOG
#include "common/system/master_info.h" // get_master_run_mode
#include "fs/fs.h"                     // FileSystem
>>>>>>> f6fbdc4 ([BugFix] Read a CHAR column default without its zero padding (#89369))
#include "gen_cpp/lake_types.pb.h"
#include "gen_cpp/segment.pb.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/inverted/inverted_index_option.h"
#include "storage/row_store_encoder.h"
#include "storage/rowset/column_writer.h" // ColumnWriter
#include "storage/rowset/json_column_writer.h"
#include "storage/rowset/page_io.h"
#include "storage/rowset/segment_file_info.h"
#include "storage/seek_tuple.h"
#include "storage/short_key_index.h"
#include "types/logical_type.h"
#include "util/crc32c.h"
#include "util/faststring.h"
#include "util/json.h"

namespace starrocks {

const char* const k_segment_magic = "D0R1";
const uint32_t k_segment_magic_length = 4;

SegmentWriter::SegmentWriter(std::unique_ptr<WritableFile> wfile, uint32_t segment_id, TabletSchemaCSPtr tablet_schema,
                             SegmentWriterOptions opts)
        : _segment_id(segment_id),
          _tablet_schema(std::move(tablet_schema)),
          _opts(std::move(opts)),
          _wfile(std::move(wfile)) {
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
        for (uint32_t ordinal = 0; ordinal < footer->columns().size(); ++ordinal) {
            *_footer.add_columns() = footer->columns(ordinal);
        }
        if (footer->has_short_key_index_page()) {
            *_footer.mutable_short_key_index_page() = footer->short_key_index_page();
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
            opts.standalone_index_file_paths.emplace(
                    IndexType::VECTOR,
                    IndexDescriptor::vector_index_file_path(_opts.segment_file_mark.rowset_path_prefix,
                                                            _opts.segment_file_mark.rowset_id, _segment_id,
                                                            opts.tablet_index.at(IndexType::VECTOR).index_id()));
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
    // Only a key-columns pass builds the short key / full sort key index out of these positions (see
    // the `if (_has_key)` branch of append_chunk), so only it needs the whole sort key present. A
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
        RETURN_IF_ERROR(column_writer->write_ordinal_index());
        RETURN_IF_ERROR(column_writer->write_zone_map());
        RETURN_IF_ERROR(column_writer->write_bitmap_index());
        RETURN_IF_ERROR(column_writer->write_bloom_filter_index());
        RETURN_IF_ERROR(column_writer->write_inverted_index());

        uint64_t standalone_index_size = 0;
        RETURN_IF_ERROR(column_writer->write_vector_index(&standalone_index_size));
        *index_size += _wfile->size() - index_offset + standalone_index_size;
        _standalone_index_size += standalone_index_size;

        // check global dict valid
        _check_column_global_dict_valid(column_writer.get(), column_index);

        // reset to release memory
        column_writer.reset();
    }
    _column_writers.clear();
    _column_indexes.clear();

    if (_has_key) {
        uint64_t index_offset = _wfile->size();
        RETURN_IF_ERROR(_write_short_key_index());
        *index_size += _wfile->size() - index_offset;
        _index_builder.reset();
    }
    return Status::OK();
}

Status SegmentWriter::finalize_footer(uint64_t* segment_file_size, uint64_t* footer_position) {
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

<<<<<<< HEAD
=======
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

>>>>>>> f6fbdc4 ([BugFix] Read a CHAR column default without its zero padding (#89369))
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
                _sort_key_min = chunk.get(0, _sort_column_indexes);
            }
            // The append_chunk is ordered, so the last is max
            _sort_key_max = chunk.get(chunk_num_rows - 1, _sort_column_indexes);
        }

        for (size_t i = 0; i < chunk_num_rows; i++) {
            // At the begin of one block, so add a short key index entry
            if ((_num_rows_written % _opts.num_rows_per_block) == 0) {
                size_t keys = _tablet_schema->num_short_key_columns();
                SeekTuple tuple(*chunk.schema(), chunk.get(i).datums());
                std::string encoded_key;
                encoded_key = tuple.short_key_encode(keys, _sort_column_indexes, 0);
                RETURN_IF_ERROR(_index_builder->add_item(encoded_key));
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
