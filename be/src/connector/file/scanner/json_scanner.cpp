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

#include "connector/file/scanner/json_scanner.h"

#include <fmt/format.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <sstream>
#include <utility>

#include "base/format.h"
#include "column/adaptive_nullable_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/vectorized_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/runtime_profile.h"
#include "common/simdjson_util.h"
#include "compute_env/load_path/load_path_state_helper.h"
#include "connector/file/scanner/stream_source_meta.h"
#include "exprs/cast_expr.h"
#include "exprs/column_ref.h"
#include "formats/json/json_parser.h"
#include "formats/json/json_utils.h"
#include "formats/json/nullable_column.h"
#include "fs/fs.h"
#include "gutil/casts.h"
#include "gutil/strings/substitute.h"
#include "runtime/runtime_state.h"
#include "types/simple_json_path.h"
#include "types/type_descriptor.h"

namespace starrocks {

const int64_t MAX_ERROR_LOG_LENGTH = 64;

// Constant slices for the binary __op column (0 = upsert, 1 = delete).
// Avoids per-row std::string allocation in CDC load paths.
static const Slice kCdcOpSlices[] = {Slice("0"), Slice("1")};

JsonScanner::JsonScanner(RuntimeState* state, RuntimeProfile* profile, const TBrokerScanRange& scan_range,
                         ScannerCounter* counter)
        : FileScanner(state, profile, scan_range.params, counter),
          _scan_range(scan_range),

          _max_chunk_size(state->chunk_size()),
          _cur_file_reader(nullptr) {
    _file_format_str = "json";
}

JsonScanner::~JsonScanner() = default;

Status JsonScanner::open() {
    RETURN_IF_ERROR(FileScanner::open());
    RETURN_IF_ERROR(_construct_json_types());
    RETURN_IF_ERROR(_construct_cast_exprs());

    if (_scan_range.ranges.empty()) {
        return Status::OK();
    }

    const TBrokerRangeDesc& range = _scan_range.ranges[0];

    // A flexible partial update is signalled ONLY by the explicit
    // TBrokerScanRangeParams.flexible_partial_update flag the FE scan node sets; the slot names are
    // never inspected to infer it. When the flag is set the FE has also injected the hidden "__cset__"
    // set-id slot, which the readers fill per row (see JsonReader).
    const bool is_flexible =
            _scan_range.params.__isset.flexible_partial_update && _scan_range.params.flexible_partial_update;
    if (is_flexible) {
        const bool has_cset_slot =
                std::any_of(_src_slot_descriptors.begin(), _src_slot_descriptors.end(),
                            [](const SlotDescriptor* s) { return s != nullptr && s->col_name() == LOAD_CSET_COLUMN; });
        if (!has_cset_slot) {
            return Status::InternalError(strings::Substitute(
                    "flexible partial update is set on the scan range but the plan carries no hidden '$0' slot",
                    LOAD_CSET_COLUMN));
        }
        // The readers name the columns of a set by the destination slots they are copied into (see
        // JsonReader); without the slot map every set would be empty and the load would update nothing.
        if (!_scan_range.params.__isset.dest_sid_to_src_sid_without_trans ||
            _scan_range.params.dest_sid_to_src_sid_without_trans.empty()) {
            return Status::InternalError(
                    "flexible partial update is set on the scan range but the plan carries no "
                    "dest_sid_to_src_sid_without_trans slot map");
        }
        // A column a `columns` mapping computes is in a row's set when the row carries the source columns its
        // expression reads, which the readers find by slot id: a slot the plan does not have would leave the
        // column out of every set, or in every set.
        if (_scan_range.params.__isset.flexible_dest_sid_to_src_sids) {
            const auto& dest_slots = _dest_tuple_desc->slots();
            for (const auto& [dest_slot_id, src_slot_ids] : _scan_range.params.flexible_dest_sid_to_src_sids) {
                if (std::none_of(dest_slots.begin(), dest_slots.end(),
                                 [&](const SlotDescriptor* s) { return s->id() == dest_slot_id; })) {
                    return Status::InternalError(strings::Substitute(
                            "flexible partial update maps an unknown destination slot $0", dest_slot_id));
                }
                for (const TSlotId src_slot_id : src_slot_ids) {
                    if (std::none_of(_src_slot_descriptors.begin(), _src_slot_descriptors.end(),
                                     [&](const SlotDescriptor* s) { return s != nullptr && s->id() == src_slot_id; })) {
                        return Status::InternalError(strings::Substitute(
                                "flexible partial update maps destination slot $0 from source slot $1, which the "
                                "scan does not read",
                                dest_slot_id, src_slot_id));
                    }
                }
            }
        }
    }

    if (range.__isset.jsonpaths) {
        // Flexible partial update relies on the object-order construction path
        // (_construct_row_without_jsonpath), where _parsed_columns is the per-row presence
        // bitmap that yields the set-id. With explicit jsonpaths every slot is filled by
        // path extraction (missing path => null), so presence-vs-explicit-null cannot be
        // distinguished. Reject the combination with a clear error rather than silently
        // mis-classifying omitted columns as NULL writes.
        if (is_flexible) {
            return Status::NotSupported(
                    "flexible partial update (heterogeneous per-row columns) is not supported together with "
                    "jsonpaths; omit jsonpaths so that per-row column presence can be detected");
        }
        RETURN_IF_ERROR(parse_json_paths(range.jsonpaths, &_json_paths));
    }
    if (range.__isset.json_root) {
        RETURN_IF_ERROR(parse_simple_json_paths(range.json_root, &_root_paths));
    }
    if (range.__isset.strip_outer_array) {
        _strip_outer_array = range.strip_outer_array;
    }

    return Status::OK();
}

StatusOr<ChunkPtr> JsonScanner::get_next() {
    SCOPED_RAW_TIMER(&_counter->total_ns);
    ChunkPtr src_chunk;
    RETURN_IF_ERROR(_create_src_chunk(&src_chunk));

    if (_cur_file_eof) {
        RETURN_IF_ERROR(_open_next_reader());
        _cur_file_eof = false;
    }

    Status status = _cur_file_reader->read_chunk(src_chunk.get(), _max_chunk_size);
    if (!status.ok()) {
        if (status.is_end_of_file()) {
            _cur_file_eof = true;
        } else if (!status.is_time_out()) {
            return status;
        }
    }

    if (src_chunk->num_rows() == 0) {
        if (status.is_end_of_file()) {
            // NOTE: can not stop right here because could be more files to read.
            // return Status::EndOfFile("EOF of reading json file, nothing read");
            return src_chunk;
        } else if (status.is_time_out()) {
            if (src_chunk->is_empty()) {
                _reusable_empty_chunk.swap(src_chunk);
            }
            // if timeout happens at the beginning of reading src_chunk, we return the error state
            // else we will _materialize the lines read before timeout and return ok()
            return status;
        }
    }
    _materialize_src_chunk_adaptive_nullable_column(src_chunk);
    ASSIGN_OR_RETURN(auto cast_chunk, _cast_chunk(src_chunk));
    return materialize(src_chunk, cast_chunk);
}

void JsonScanner::close() {
    FileScanner::close();
}

Status JsonScanner::_construct_json_types() {
    size_t slot_size = _src_slot_descriptors.size();
    _json_types.resize(slot_size);
    for (int column_pos = 0; column_pos < slot_size; ++column_pos) {
        auto slot_desc = _src_slot_descriptors[column_pos];
        if (slot_desc == nullptr) {
            continue;
        }

        _json_types[column_pos] = JsonUtils::construct_json_type(slot_desc->type());
    }
    return Status::OK();
}

Status JsonScanner::_construct_cast_exprs() {
    size_t slot_size = _src_slot_descriptors.size();
    _cast_exprs.resize(slot_size);
    for (int column_pos = 0; column_pos < slot_size; ++column_pos) {
        auto slot_desc = _src_slot_descriptors[column_pos];
        if (slot_desc == nullptr) {
            continue;
        }

        auto& from_type = _json_types[column_pos];
        auto& to_type = slot_desc->type();
        Expr* slot = _pool.add(new ColumnRef(slot_desc));

        if (to_type.is_assignable(from_type)) {
            _cast_exprs[column_pos] = slot;
            continue;
        }

        VLOG(3) << strings::Substitute("The field name($0) cast STARROCKS($1) to STARROCKS($2).", slot_desc->col_name(),
                                       from_type.debug_string(), to_type.debug_string());

        Expr* cast = VectorizedCastExprFactory::from_type(from_type, to_type, slot, &_pool);

        if (cast == nullptr) {
            return Status::InternalError(strings::Substitute("Not support cast $0 to $1.", from_type.debug_string(),
                                                             to_type.debug_string()));
        }

        _cast_exprs[column_pos] = cast;
    }

    return Status::OK();
}

Status JsonScanner::parse_json_paths(const std::string& jsonpath, std::vector<std::vector<SimpleJsonPath>>* path_vecs) {
    try {
        simdjson::dom::parser parser;
        simdjson::dom::element elem = parser.parse(jsonpath.c_str(), jsonpath.length());

        simdjson::dom::array paths = elem.get_array();

        for (const auto& path : paths) {
            if (!path.is_string()) {
                return Status::InvalidArgument(strings::Substitute("Invalid json path: $0", jsonpath));
            }

            std::vector<SimpleJsonPath> parsed_paths;
            const char* cstr = path.get_c_str();

            RETURN_IF_ERROR(parse_simple_json_paths(std::string(cstr), &parsed_paths));
            path_vecs->emplace_back(std::move(parsed_paths));
        }
        return Status::OK();
    } catch (simdjson::simdjson_error& e) {
        auto err_msg =
                strings::Substitute("Invalid json path: $0, error: $1", jsonpath, simdjson::error_message(e.error()));
        return status_from_json_parse_error(err_msg);
    }
}

Status JsonScanner::_create_src_chunk(ChunkPtr* chunk) {
    if (_reusable_empty_chunk) {
        DCHECK(_reusable_empty_chunk->is_empty());
        _reusable_empty_chunk.swap(*chunk);
        return Status::OK();
    }

    SCOPED_RAW_TIMER(&_counter->init_chunk_ns);
    *chunk = std::make_shared<Chunk>();
    size_t slot_size = _src_slot_descriptors.size();
    for (int column_pos = 0; column_pos < slot_size; ++column_pos) {
        auto slot_desc = _src_slot_descriptors[column_pos];

        if (slot_desc == nullptr) {
            continue;
        }

        // The columns in source chunk are all in AdaptiveNullableColumn type;
        auto col = ColumnHelper::create_column(_json_types[column_pos], true, false, 0, true);
        (*chunk)->append_column(std::move(col), slot_desc->id());
    }

    return Status::OK();
}

void JsonScanner::_materialize_src_chunk_adaptive_nullable_column(ChunkPtr& chunk) {
    chunk->materialized_nullable();
    for (int i = 0; i < chunk->num_columns(); i++) {
        AdaptiveNullableColumn* adaptive_column =
                down_cast<AdaptiveNullableColumn*>(chunk->get_column_raw_ptr_by_index(i));
        chunk->update_column_by_index(NullableColumn::create(adaptive_column->materialized_raw_data_column(),
                                                             adaptive_column->materialized_raw_null_column()),
                                      i);
    }
}

Status JsonScanner::_open_next_reader() {
    if (_next_range >= _scan_range.ranges.size()) {
        return Status::EndOfFile("EOF of reading json file");
    }
    std::shared_ptr<SequentialFile> file;
    const TBrokerRangeDesc& range_desc = _scan_range.ranges[_next_range];
    Status st = create_sequential_file(range_desc, _scan_range.broker_addresses[0], _scan_range.params, &file);
    if (!st.ok()) {
        LOG(WARNING) << "Failed to create sequential files: " << st.to_string();
        return st;
    }
    _cur_file_reader = std::make_unique<JsonReader>(_state, _counter, this, file, _strict_mode, _src_slot_descriptors,
                                                    _json_types, range_desc);
    st = _cur_file_reader->open();
    // Timeout can happen when reading data from a TimeBoundedStreamLoadPipe.
    // In this case, open file should be successful, and just need to try to
    // read data next time
    if (!st.ok() && !st.is_time_out()) {
        return st;
    }
    _next_range++;
    ++_counter->num_files_read;
    return Status::OK();
}

StatusOr<ChunkPtr> JsonScanner::_cast_chunk(const starrocks::ChunkPtr& src_chunk) {
    SCOPED_RAW_TIMER(&_counter->cast_chunk_ns);
    ChunkPtr cast_chunk = std::make_shared<Chunk>();

    size_t slot_size = _src_slot_descriptors.size();
    for (int column_pos = 0; column_pos < slot_size; ++column_pos) {
        auto slot = _src_slot_descriptors[column_pos];
        if (slot == nullptr) {
            continue;
        }

        ASSIGN_OR_RETURN(ColumnPtr col, _cast_exprs[column_pos]->evaluate_checked(nullptr, src_chunk.get()));
        col = ColumnHelper::unfold_const_column(slot->type(), src_chunk->num_rows(), col);
        cast_chunk->append_column(std::move(col), slot->id());
    }

    return cast_chunk;
}

JsonReader::JsonReader(RuntimeState* state, ScannerCounter* counter, JsonScanner* scanner,
                       std::shared_ptr<SequentialFile> file, bool strict_mode, std::vector<SlotDescriptor*> slot_descs,
                       std::vector<TypeDescriptor> type_descs, const TBrokerRangeDesc& range_desc)
        : _state(state),
          _counter(counter),
          _scanner(scanner),
          _strict_mode(strict_mode),
          _file(std::move(file)),
          _slot_descs(std::move(slot_descs)),
          _type_descs(std::move(type_descs)),
          _range_desc(range_desc),
          _envelope_type(range_desc.__isset.envelope ? range_desc.envelope : TEnvelopeType::NONE) {
    _meta_col_by_slot_id = build_stream_source_meta_columns(_scanner->_scan_range.params.stream_source_meta_columns);
    // The load is a flexible partial update iff the FE scan node set the explicit
    // TBrokerScanRangeParams.flexible_partial_update flag (distinct from the pre-existing, unrelated
    // flexible_column_mapping used by the parquet/avro/csv scanners). Only then is the hidden "__cset__"
    // set-id slot looked up; a non-flexible load never inspects slot names for it. JsonScanner::open()
    // has already verified that the flag comes with a "__cset__" slot.
    _flexible_partial_update = _scanner->_scan_range.params.__isset.flexible_partial_update &&
                               _scanner->_scan_range.params.flexible_partial_update;
    int index = 0;
    for (size_t i = 0; i < _slot_descs.size(); ++i) {
        const auto& desc = _slot_descs[i];
        if (desc == nullptr) {
            continue;
        }
        if (UNLIKELY(desc->col_name() == "__op")) {
            _op_col_index = index;
        } else if (auto m = _meta_col_by_slot_id.find(desc->id()); m != _meta_col_by_slot_id.end()) {
            _meta_col_by_index.emplace(index, m->second);
        } else if (_flexible_partial_update && UNLIKELY(desc->col_name() == LOAD_CSET_COLUMN)) {
            _cset_col_index = index;
        }
        index++;
        _slot_desc_dict.emplace(desc->col_name(), desc);
        _type_desc_dict.emplace(desc->col_name(), _type_descs[i]);
    }
    // The flag was validated against the slots in JsonScanner::open(); a flexible reader without the
    // "__cset__" slot is a programming error, never a data error.
    DCHECK(!_flexible_partial_update || _cset_col_index >= 0);

    // Build the chunk-column-index -> mask-column-name table (every real column except the
    // synthetic "__op" and "__cset__"), and look up the per-load set-id dictionary by
    // txn_id. Only when flexible; otherwise this path is byte-for-byte the legacy one.
    //
    // A set names each column as the tablet writers know it: by the destination slot it is copied into,
    // which carries the column's FE ColumnId, its name in the tablet schema. The source slot carries the
    // column's name as the load spells it, which RENAME COLUMN changes while the ColumnId stays; a set
    // naming it would match no column of the writer, or the wrong one after a swap, and the row would
    // silently not update it. A column written as is from a source column is a plain copy listed in
    // dest_sid_to_src_sid_without_trans (required by JsonScanner::open()); a column a `columns` mapping
    // computes is listed with the source columns it reads in flexible_dest_sid_to_src_sids. A source column
    // neither kind of destination reads is one the load cannot write (see FE Load.getFlexibleUnwritableColumns):
    // it stays out of every set, and a row that names it is rejected.
    if (_flexible_partial_update) {
        std::unordered_map<SlotId, std::string> dest_col_name_of_src_slot;
        std::unordered_map<SlotId, std::string> dest_col_name_of_dest_slot;
        const auto& dest_of_src = _scanner->_params.dest_sid_to_src_sid_without_trans;
        for (const SlotDescriptor* dest : _scanner->_dest_tuple_desc->slots()) {
            dest_col_name_of_dest_slot.emplace(dest->id(), dest->col_name());
            if (auto it = dest_of_src.find(dest->id()); it != dest_of_src.end()) {
                dest_col_name_of_src_slot.emplace(it->second, dest->col_name());
            }
        }
        _cset_mask_col_names.assign(index, std::string());
        std::unordered_map<SlotId, int> index_of_src_slot;
        int idx = 0;
        for (size_t i = 0; i < _slot_descs.size(); ++i) {
            const auto& desc = _slot_descs[i];
            if (desc == nullptr) {
                continue;
            }
            index_of_src_slot.emplace(desc->id(), idx);
            if (idx != _op_col_index && idx != _cset_col_index) {
                if (auto it = dest_col_name_of_src_slot.find(desc->id()); it != dest_col_name_of_src_slot.end()) {
                    _cset_mask_col_names[idx] = it->second;
                }
            }
            idx++;
        }
        // JsonScanner::open() has checked that every slot of the map is one of the plan's.
        _cset_read_by_mapping.assign(index, 0);
        if (_scanner->_params.__isset.flexible_dest_sid_to_src_sids) {
            for (const auto& [dest_slot_id, src_slot_ids] : _scanner->_params.flexible_dest_sid_to_src_sids) {
                auto dest_it = dest_col_name_of_dest_slot.find(dest_slot_id);
                if (dest_it == dest_col_name_of_dest_slot.end()) {
                    continue;
                }
                FlexibleMappedColumn mapped{dest_it->second, {}};
                for (const TSlotId src_slot_id : src_slot_ids) {
                    if (auto src_it = index_of_src_slot.find(src_slot_id); src_it != index_of_src_slot.end()) {
                        mapped.source_indices.push_back(src_it->second);
                        _cset_read_by_mapping[src_it->second] = 1;
                    }
                }
                // The mapping of "__op" gives the operation of a row, and "__op" is never a column of its set.
                if (mapped.name != "__op") {
                    _cset_mapped_cols.push_back(std::move(mapped));
                }
            }
        }
        // Hold a reference for as long as this reader interns into the dictionary; the sink of this plan
        // holds its own (OlapTableSink::prepare .. close_wait), so the entry survives the readers and is
        // released once every holder is done. Balanced in the destructor.
        _cset_txn_id = _scanner->_params.txn_id;
        _cset_dict = FlexiblePartialUpdateRegistry::instance()->retain(_cset_txn_id);

        // JsonScanner::open() refuses jsonpaths with a flexible partial update, so every row is built by
        // _construct_row_without_jsonpath().
        _lazy_null_fill = _scanner->_json_paths.empty();
        for (int i = 0; i < index; ++i) {
            if (i == _cset_col_index) {
                continue;
            }
            if (i == _op_col_index || _meta_col_by_index.count(i) > 0 ||
                (_default_expr_for_absent_key != nullptr &&
                 _default_expr_for_absent_key->count(_dense_index_to_slot_id[i]) > 0)) {
                _per_row_fill_cols.push_back(i);
            }
        }
    }
}

Status JsonReader::open() {
    RETURN_IF_ERROR(_read_payload());
    Status st = _parse_payload();
    if (!st.ok()) {
        // Timeout can happen when reading from a TimeBoundedStreamLoadPipe (e.g. merge-commit).
        // It's a retryable condition and should not be written into user-facing error logs.
        // Neither is EOF: the input has no data, or no complete document, which is reported already.
        if (!st.is_time_out() && !st.is_end_of_file()) {
            _append_error_msg("", st.to_string());
        }
        return st;
    }
    if (_empty_parser) {
        // The first buffer has no row.
        _report_truncated_tail();
    }
    _closed = false;
    return Status::OK();
}

JsonReader::~JsonReader() {
    (void)close();
    if (_cset_dict != nullptr) {
        _cset_dict.reset();
        FlexiblePartialUpdateRegistry::instance()->release(_cset_txn_id);
    }
}

Status JsonReader::close() {
    if (_closed) {
        return Status::OK();
    }
    _file.reset();
    _closed = true;
    return Status::OK();
}

Status JsonReader::read_chunk(Chunk* chunk, int32_t rows_to_read) {
    if (_lazy_null_fill) {
        _num_rows = chunk->num_rows();
    }
    Status st;
    try {
        st = _read_chunk_with_except(chunk, rows_to_read);
    } catch (simdjson::simdjson_error& e) {
        auto err_msg = fmt::format("Unrecognized json format, error: {}", simdjson::error_message(e.error()));
        _append_error_msg("", err_msg);
        st = status_from_json_parse_error(err_msg);
    }
    if (_lazy_null_fill) {
        _pad_columns(chunk);
    }
    return st;
}

void JsonReader::_pad_columns(Chunk* chunk) {
    for (size_t i = 0; i < chunk->num_columns(); ++i) {
        Column* column = chunk->get_column_raw_ptr_by_index(i);
        DCHECK_LE(column->size(), _num_rows);
        if (column->size() < _num_rows) {
            column->append_nulls(_num_rows - column->size());
        }
    }
}

void JsonReader::_truncate_columns(Chunk* chunk, size_t num_rows) {
    for (size_t i = 0; i < chunk->num_columns(); ++i) {
        Column* column = chunk->get_column_raw_ptr_by_index(i);
        if (column->size() > num_rows) {
            column->resize(num_rows);
        }
    }
}

/**
 * Case 1 : Json without JsonPath
 * For example:
 *  [{"colunm1":"value1", "colunm2":10}, {"colunm1":"value2", "colunm2":30}]
 * Result:
 *      column1    column2
 *      ------------------
 *      value1     10
 *      value2     30
 *
 * Case 2 : Json with JsonPath
 * {
 *   "RECORDS":[
 *      {"column1":"value1","column2":"10"},
 *      {"column1":"value2","column2":"30"},
 *   ]
 * }
 * JsonRoot = "$.RECORDS"
 * JsonPaths = "[$.column1, $.column2]"
 * Result:
 *      column1    column2
 *      ------------------
 *      value1     10
 *      value2     30
 */
Status JsonReader::_read_chunk_with_except(Chunk* chunk, int32_t rows_to_read) {
    int32_t rows_read = 0;
    while (rows_read < rows_to_read) {
        if (_empty_parser) {
            RETURN_IF_ERROR(_read_payload());
            auto st = _parse_payload();
            if (!st.ok()) {
                if (st.is_end_of_file()) {
                    // all data has been exhausted.
                    return st;
                }
                if (st.is_time_out()) {
                    // read time out
                    return st;
                }
                // Parse error.
                _counter->num_rows_filtered++;
                _append_error_msg("", st.to_string());
                return st;
            }
            if (_empty_parser) {
                // The buffer has no row, go on with the next one.
                if (_report_truncated_tail()) {
                    ++rows_read;
                }
                continue;
            }
        }

        Status st;
        // Eliminates virtual function call.
        if (_envelope_type == TEnvelopeType::DEBEZIUM) {
            st = _read_rows<DebeziumJsonDocumentStreamParser>(chunk, rows_to_read, &rows_read);
        } else if (!_scanner->_root_paths.empty()) {
            // With json root set, expand the outer array automatically.
            // The strip_outer_array determines whether to expand the sub-array of json root.
            if (_scanner->_strip_outer_array) {
                // Expand outer array automatically according to _is_ndjson.
                if (_is_ndjson) {
                    st = _read_rows<ExpandedJsonDocumentStreamParserWithRoot>(chunk, rows_to_read, &rows_read);
                } else {
                    st = _read_rows<ExpandedJsonArrayParserWithRoot>(chunk, rows_to_read, &rows_read);
                }
            } else {
                if (_is_ndjson) {
                    st = _read_rows<JsonDocumentStreamParserWithRoot>(chunk, rows_to_read, &rows_read);
                } else {
                    st = _read_rows<JsonArrayParserWithRoot>(chunk, rows_to_read, &rows_read);
                }
            }
        } else {
            // Without json root set, the strip_outer_array determines whether to expand outer array.
            if (_scanner->_strip_outer_array) {
                st = _read_rows<JsonArrayParser>(chunk, rows_to_read, &rows_read);
            } else {
                st = _read_rows<JsonDocumentStreamParser>(chunk, rows_to_read, &rows_read);
            }
        }

        if (st.is_end_of_file()) {
            // the parser is exhausted. A dropped document is an error row of this chunk, like a malformed one.
            if (_report_truncated_tail()) {
                ++rows_read;
            }
            _empty_parser = true;
        } else if (!st.ok()) {
            return st;
        }
    }

    return Status::OK();
}

template <typename ParserType>
Status JsonReader::_read_rows(Chunk* chunk, int32_t rows_to_read, int32_t* rows_read) {
    simdjson::ondemand::object row;
    auto parser = down_cast<ParserType*>(_parser.get());

    while (*rows_read < rows_to_read) {
        // Reset to sentinel so any stale read of _cdc_op is caught by DCHECK.
        _cdc_op = 0xFF;
        auto st = parser->get_current(&row);
        if (!st.ok()) {
            if (st.is_end_of_file()) {
                return st;
            }
            _counter->num_rows_filtered++;
            _append_error_msg(parser->left_bytes_string(MAX_ERROR_LOG_LENGTH), st.to_string());
            return st;
        }
        size_t chunk_row_num = _lazy_null_fill ? _num_rows : chunk->num_rows();
        // For Debezium CDC format, capture the op type before constructing the row,
        // so that _construct_row can use it for the __op column.
        if (UNLIKELY(_envelope_type == TEnvelopeType::DEBEZIUM)) {
            _cdc_op = down_cast<DebeziumJsonDocumentStreamParser*>(_parser.get())->current_op();
        }
        st = _construct_row(&row, chunk);
        if (st.ok() && _lazy_null_fill) {
            ++_num_rows;
        } else if (!st.ok()) {
            if (_counter->num_rows_filtered++ < MAX_ERROR_LINES_IN_FILE) {
                // We would continue to construct row even if error is returned,
                // hence the number of error appended to the file should be limited.
                std::string_view sv;
                (void)!row.raw_json().get(sv);
                _append_error_msg(std::string(sv), st.to_string());
                LOG(WARNING) << "failed to construct row: " << st;
            }
            if (_state->enable_log_rejected_record()) {
                std::string_view sv;
                (void)!row.raw_json().get(sv);
                LoadPathStateHelper::append_rejected_record_to_file(_state, std::string(sv.data(), sv.size()),
                                                                    st.to_string(), _file->filename());
            }
            // Before continuing to process other rows, we need to first clean the fail parsed row. Columns that the
            // lazy fill has not padded yet hold fewer rows, which set_num_rows() would pad with non-NULL defaults.
            if (_lazy_null_fill) {
                _truncate_columns(chunk, chunk_row_num);
            } else {
                chunk->set_num_rows(chunk_row_num);
            }
        }
        ++(*rows_read);

        st = parser->advance();
        if (!st.ok()) {
            if (st.is_end_of_file()) {
                return st;
            }
            _counter->num_rows_filtered++;
            _append_error_msg("", st.to_string());
            return st;
        }
    }
    return Status::OK();
}

Status JsonReader::_construct_row_without_jsonpath(simdjson::ondemand::object* row, Chunk* chunk) {
    if (_lazy_null_fill && _parsed_columns.size() == chunk->num_columns()) {
        // Clears only the keys of the row before, not one flag per column.
        for (const int index : _row_parsed_indices) {
            _parsed_columns[index] = false;
        }
    } else {
        _parsed_columns.assign(chunk->num_columns(), false);
    }
    _row_parsed_indices.clear();

    // Hidden source-metadata columns are filled from the buffer's Kafka/Pulsar metadata (routine load),
    // never from the payload. If a payload field uses the same name as a metadata alias, the by-name
    // resolve below skips it so the metadata value wins.
#if BE_TEST
    const StreamMessageMeta* meta = _scanner->_test_meta;
#else
    const StreamMessageMeta* meta = stream_source_meta_of(_file_stream_buffer);
#endif

    faststring buffer;
    try {
        uint32_t key_index = 0;
        for (auto field : *row) {
            int column_index;
            std::string_view key = field_unescaped_key_safe(field, &buffer);

            // _prev_parsed_position records the chunk column index for each key of previous parsed json object.
            // For example, if previous json object is
            // {
            //      'a':1,
            //      'b':2,
            // }
            // and key 'a' refers to the 1st column of chunk, key 'b' refers to the 2nd column of chunk,
            // then _prev_parsed_position is [ {'a', 1, int}, {'b', 2, int}].
            // At this time, suppose the next parsed json object is
            // {
            //      'a':10,
            //      'b':15,
            //      'c':25
            // }
            // through the _prev_parsed_position, we can know that the column index for 'a' is 1, and the column
            // index for 'b' is 2. Since previous parsed json object doesn't contain 'c', key 'c' 's column index
            // needs to be searched from the _slot_desc_dict, and if the key 'c' refers to the 3rd column of chunk,
            // then we will update the _prev_parsed_position to be [{'a', 1, int}, {'b', 2, int}, {'c', 3, int}].
            if (LIKELY(_prev_parsed_position.size() > key_index && _prev_parsed_position[key_index].key == key)) {
                // obtain column_index from previous parsed position
                column_index = _prev_parsed_position[key_index].column_index;
                if (column_index < 0) {
                    // column_index < 0 means key is not in the slot dict, and we will skip this field
                    key_index++;
                    continue;
                }
            } else {
                // look up key in the slot dict.
                auto itr = _slot_desc_dict.find(key);
                if (itr == _slot_desc_dict.end()) {
                    // parsed key of the json object is not in the slot dict, and we will skip this field
                    if (_prev_parsed_position.size() <= key_index) {
                        _prev_parsed_position.emplace_back(key);
                    } else {
                        _prev_parsed_position[key_index].key = key;
                        _prev_parsed_position[key_index].column_index = -1;
                    }
                    key_index++;
                    continue;
                }

                auto slot_desc = itr->second;
                auto type_desc = _type_desc_dict[key];

                column_index = chunk->get_index_by_slot_id(slot_desc->id());
                // A hidden metadata slot is filled from the message meta in the null-fill pass, never
                // from the payload; if a payload field uses the same name as the metadata alias, skip it
                // (cache as column_index = -1) so the metadata value still wins. The hidden "__cset__"
                // set-id slot of a flexible partial update is filled by this reader from the columns
                // present in the row (below), never from the payload, so a payload field of that name is
                // skipped the same way: parsed into the slot, it would give the column two values for this
                // row, and every later row of the chunk would carry the set-id of the row before it.
                if (_meta_col_by_index.count(column_index) > 0 ||
                    (_flexible_partial_update && column_index == _cset_col_index)) {
                    if (_prev_parsed_position.size() <= key_index) {
                        _prev_parsed_position.emplace_back(key);
                    } else {
                        _prev_parsed_position[key_index].key = key;
                        _prev_parsed_position[key_index].column_index = -1;
                    }
                    key_index++;
                    continue;
                }

                // update the prev parsed position
                if (_prev_parsed_position.size() <= key_index) {
                    _prev_parsed_position.emplace_back(key, column_index, type_desc);
                } else {
                    _prev_parsed_position[key_index].key = key;
                    _prev_parsed_position[key_index].column_index = column_index;
                    _prev_parsed_position[key_index].type = type_desc;
                }
            }

            DCHECK(column_index >= 0);
            if (_parsed_columns[column_index]) {
                // {'a': 1, 'b': 1, 'b': 1}
                // there may be duplicated keys in single json, this will cause inconsistent column rows,
                // so skip the duplicated key
                key_index++;
                continue;
            } else {
                _parsed_columns[column_index] = true;
                if (_lazy_null_fill) {
                    _row_parsed_indices.push_back(column_index);
                }
            }
            auto* column = chunk->get_column_raw_ptr_by_index(column_index);
            if (_lazy_null_fill && column->size() < _num_rows) {
                // The placeholders of the rows before this one that have no key for the column.
                column->append_nulls(_num_rows - column->size());
            }
            simdjson::ondemand::value val = field.value();

            // construct column with value.
            RETURN_IF_ERROR(_construct_column(val, column, _prev_parsed_position[key_index].type,
                                              _prev_parsed_position[key_index].key));

            key_index++;
        }
    } catch (simdjson::simdjson_error& e) {
        auto err_msg = strings::Substitute("construct row in object order failed, error: $0",
                                           simdjson::error_message(e.error()));
        return Status::DataQualityError(err_msg);
    }

    // Flexible partial update: compute this row's set-id from the present columns.
    // _parsed_columns is exactly the per-row presence bitmap (a key being physically
    // present in the JSON object), independent of whether its VALUE is null -- so it
    // distinguishes "omitted" (presence false => not in the set => don't touch) from
    // "explicit JSON null" (presence true, value null => set NULL). The set-id is written
    // into the "__cset__" column below; the omitted columns still get their null-fill
    // placeholder (which the storage layer never applies because presence gates it). In a
    // NOT NULL value column, OlapTableSink::_validate_data lets that placeholder through
    // because the row's set leaves the column out, and still rejects an explicit null; an
    // omitted key fails the row there. A column a `columns` mapping computes is in the set when the row carries
    // every source column its expression reads (always, for a constant); otherwise its value, computed from the
    // NULL placeholders, is likewise left out.
    ColumnSetId set_id = kInvalidColumnSetId;
    if (_flexible_partial_update && _cset_col_index >= 0) {
        _row_present_cols.clear();
        // The lowest index among the columns the row names that this load cannot write, or -1.
        int unwritable_index = -1;
        const auto add_present_column = [&](int i) {
            if (i == _op_col_index || i == _cset_col_index) {
                return;
            }
            const bool copied = i < static_cast<int>(_cset_mask_col_names.size()) && !_cset_mask_col_names[i].empty();
            if (!copied && i < static_cast<int>(_cset_read_by_mapping.size()) && _cset_read_by_mapping[i]) {
                // Read only by a mapping, added below with the column it computes.
                return;
            }
            if (UNLIKELY(!copied)) {
                if (unwritable_index < 0 || i < unwritable_index) {
                    unwritable_index = i;
                }
                return;
            }
            _row_present_cols.push_back(_cset_mask_col_names[i]);
        };
        if (_lazy_null_fill) {
            // In key order: the dictionary sorts the names of a set itself.
            for (const int i : _row_parsed_indices) {
                add_present_column(i);
            }
        } else {
            for (int i = 0; i < chunk->num_columns(); i++) {
                if (_parsed_columns[i]) {
                    add_present_column(i);
                }
            }
        }
        // The row names a column this load cannot write. Ignoring the key would report success with the column
        // unchanged, so the row is rejected like any other row the load cannot apply. The error names the column of
        // the lowest index whatever the order of the keys.
        if (UNLIKELY(unwritable_index >= 0)) {
            std::string_view column_name;
            for (const SlotDescriptor* desc : _slot_descs) {
                if (desc != nullptr && static_cast<int>(chunk->get_index_by_slot_id(desc->id())) == unwritable_index) {
                    column_name = desc->col_name();
                    break;
                }
            }
            return Status::DataQualityError(
                    fmt::format("flexible partial update cannot write column '{}' from a JSON key: a column "
                                "that holds HLL, BITMAP or PERCENTILE values takes a value only through a "
                                "columns mapping, and a column with a vector index cannot be written",
                                column_name));
        }
        for (const FlexibleMappedColumn& mapped : _cset_mapped_cols) {
            if (std::all_of(mapped.source_indices.begin(), mapped.source_indices.end(),
                            [this](int index) { return _parsed_columns[index] != 0; })) {
                _row_present_cols.push_back(mapped.name);
            }
        }
        set_id = _cset_dict->intern(_row_present_cols);
        // Out of set-id space (more than kMaxColumnSets distinct column sets in one load). Reject the row
        // like any other malformed row: no set-id can describe it, and borrowing an existing one would
        // apply that set's columns instead of this row's.
        if (UNLIKELY(set_id == kInvalidColumnSetId)) {
            return Status::NotSupported(strings::Substitute(
                    "flexible partial update exceeded the per-load column-set limit ($0)", kMaxColumnSets));
        }
    }

    // append null (or synthetic metadata) to the columns without data.
    const auto fill_absent_column = [&](int i) -> Status {
        auto* column = chunk->get_column_raw_ptr_by_index(i);
        if (UNLIKELY(i == _op_col_index)) {
            // special treatment for __op column, fill default value rather than null.
            // For Debezium CDC format, use the op from the CDC envelope (0=upsert, 1=delete).
            DCHECK(_envelope_type != TEnvelopeType::DEBEZIUM || _cdc_op != 0xFF);
            uint8_t op_val = _envelope_type != TEnvelopeType::NONE ? _cdc_op : 0;
            if (column->is_binary()) {
                (void)column->append_strings(&kCdcOpSlices[op_val], 1);
            } else {
                column->append_datum(Datum(op_val));
            }
        } else if (auto it = _meta_col_by_index.find(i); it != _meta_col_by_index.end()) {
            // Fill from meta (NULL when the buffer carries none).
            RETURN_IF_ERROR(fill_stream_source_meta_column(it->second.kind, meta, column));
        } else if (i < static_cast<int>(_dense_index_to_slot_id.size())) {
            RETURN_IF_ERROR(_fill_default_or_null(_dense_index_to_slot_id[i], column));
        } else {
            column->append_nulls(1);
        }
        return Status::OK();
    };
    if (_lazy_null_fill) {
        // The other columns the row has no key for get their NULL in a run, when they next take a value or the
        // chunk is done (see _pad_columns()).
        chunk->get_column_raw_ptr_by_index(_cset_col_index)->append_datum(Datum(static_cast<int16_t>(set_id)));
        for (const int i : _per_row_fill_cols) {
            if (!_parsed_columns[i]) {
                RETURN_IF_ERROR(fill_absent_column(i));
            }
        }
        return Status::OK();
    }
    for (int i = 0; i < chunk->num_columns(); i++) {
        if (UNLIKELY(i == _cset_col_index)) {
            // The __cset__ set-id column is always materialized here, regardless of
            // _parsed_columns[i]: a payload field of that name is skipped above, so the row has not
            // put a value into it.
            auto* column = chunk->get_column_raw_ptr_by_index(i);
            column->append_datum(Datum(static_cast<int16_t>(set_id)));
            continue;
        }
        if (!_parsed_columns[i]) {
<<<<<<< HEAD
            auto* column = chunk->get_column_raw_ptr_by_index(i);
            if (UNLIKELY(i == _op_col_index)) {
                // special treatment for __op column, fill default value rather than null.
                // For Debezium CDC format, use the op from the CDC envelope (0=upsert, 1=delete).
                DCHECK(_envelope_type != TEnvelopeType::DEBEZIUM || _cdc_op != 0xFF);
                uint8_t op_val = _envelope_type != TEnvelopeType::NONE ? _cdc_op : 0;
                if (column->is_binary()) {
                    (void)column->append_strings(&kCdcOpSlices[op_val], 1);
                } else {
                    column->append_datum(Datum(op_val));
                }
            } else if (auto it = _meta_col_by_index.find(i); it != _meta_col_by_index.end()) {
                // Fill from meta (NULL when the buffer carries none).
                RETURN_IF_ERROR(fill_stream_source_meta_column(it->second.kind, meta, column));
            } else {
                column->append_nulls(1);
            }
=======
            RETURN_IF_ERROR(fill_absent_column(i));
>>>>>>> 574503c51d2... [Enhancement][RB-101] Take flexible partial update columns from the JSON keys, keep columns for mappings and refuse where (#70978)
        }
    }
    return Status::OK();
}

Status JsonReader::_construct_row_with_jsonpath(simdjson::ondemand::object* row, Chunk* chunk) {
    size_t slot_size = _slot_descs.size();
    size_t jsonpath_size = _scanner->_json_paths.size();
#if BE_TEST
    const StreamMessageMeta* meta = _scanner->_test_meta;
#else
    const StreamMessageMeta* meta = stream_source_meta_of(_file_stream_buffer);
#endif
    // Hidden metadata columns carry no jsonpath, so they are transparent to the positional
    // slot->jsonpath mapping: a jsonpath maps to the i-th non-metadata slot. This keeps payload columns
    // aligned even when a metadata column sits before jsonpath-backed columns.
    size_t meta_count = 0;
    for (size_t i = 0; i < slot_size; i++) {
        if (_slot_descs[i] == nullptr) {
            continue;
        }
        std::string_view column_name = _slot_descs[i]->col_name();

        // The columns in JsonReader's chunk are all in NullableColumn type;
        auto* column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_slot_id(_slot_descs[i]->id()));

        // Hidden source-metadata slots are filled from the message meta, not the payload, before the
        // jsonpath extraction. Fill unconditionally (NULL when the buffer carries no meta) and always
        // advance meta_count, so a metadata slot stays transparent to the positional jsonpath mapping
        // regardless of whether meta is present.
        if (auto it = _meta_col_by_slot_id.find(_slot_descs[i]->id()); UNLIKELY(it != _meta_col_by_slot_id.end())) {
            RETURN_IF_ERROR(fill_stream_source_meta_column(it->second.kind, meta, column));
            meta_count++;
            continue;
        }
        size_t jp = i - meta_count;
        if (jp >= jsonpath_size) {
            if (column_name.compare("__op") == 0) {
                // special treatment for __op column, fill default value rather than null.
                // For Debezium CDC format, use the op from the CDC envelope.
                DCHECK(_envelope_type != TEnvelopeType::DEBEZIUM || _cdc_op != 0xFF);
                uint8_t op_val = _envelope_type != TEnvelopeType::NONE ? _cdc_op : 0;
                if (column->is_binary()) {
                    (void)column->append_strings(&kCdcOpSlices[op_val], 1);
                } else {
                    column->append_datum(Datum(op_val));
                }
            } else {
                column->append_nulls(1);
            }
            continue;
        }

        // NOTE
        // Why not process this syntax in extract_from_object?
        // simdjson's api is limited, which coult not convert ondemand::object to ondemand::value.
        // As a workaround, extract procedure is duplicated, for both ondemand::object and ondemand::value
        // TODO(mofei) make it more elegant
        if (_scanner->_json_paths[jp].size() == 1 && _scanner->_json_paths[jp][0].key == "$") {
            // add_nullable_column may invoke a for-range iterating to the row.
            // If the for-range iterating is invoked after field access, or a second for-range iterating is invoked,
            // it would get an error "Objects and arrays can only be iterated when they are first encountered",
            // Hence, resetting the row object is necessary here.
            row->reset();
            RETURN_IF_ERROR(add_adaptive_nullable_column_by_json_object(
                    column, _slot_descs[i]->type(), _slot_descs[i]->col_name(), row, !_strict_mode));
        } else {
            simdjson::ondemand::value val;
            auto st = extract_from_object(*row, _scanner->_json_paths[jp], &val);
            if (st.ok()) {
                RETURN_IF_ERROR(_construct_column(val, column, _slot_descs[i]->type(), _slot_descs[i]->col_name()));
            } else if (st.is_not_found()) {
                if (column_name.compare("__op") == 0) {
                    // special treatment for __op column, fill default value rather than null.
                    // For Debezium CDC format, use the op from the CDC envelope.
                    DCHECK(_envelope_type != TEnvelopeType::DEBEZIUM || _cdc_op != 0xFF);
                    uint8_t op_val = _envelope_type != TEnvelopeType::NONE ? _cdc_op : 0;
                    if (column->is_binary()) {
                        (void)column->append_strings(&kCdcOpSlices[op_val], 1);
                    } else {
                        column->append_datum(Datum(op_val));
                    }
                } else {
                    column->append_nulls(1);
                }
            } else {
                return st;
            }
        }
    }
    return Status::OK();
}

Status JsonReader::_construct_row(simdjson::ondemand::object* row, Chunk* chunk) {
    if (_scanner->_json_paths.empty()) return _construct_row_without_jsonpath(row, chunk);
    return _construct_row_with_jsonpath(row, chunk);
}

Status JsonReader::_read_file_stream() {
    // TODO: Remove the dynamic_cast, should not rely on the specific implementation.
    // Use dynamic_cast (not down_cast) and check the result: the stream is expected to be a
    // StreamLoadPipeInputStream here, but if it has been wrapped (e.g. in a CompressedInputStream),
    // a blind down_cast would reinterpret the wrong type and crash on the bogus pipe pointer.
    auto* stream = dynamic_cast<StreamLoadPipeInputStream*>(_file->stream().get());
    if (stream == nullptr) {
        return Status::InternalError("JSON stream load expects a StreamLoadPipeInputStream");
    }
    auto pipe = make_shared<StreamLoadPipeReader>(stream->pipe());
    if (_range_desc.compression_type != TCompressionType::NO_COMPRESSION &&
        _range_desc.compression_type != TCompressionType::UNKNOWN_COMPRESSION) {
        pipe = std::make_shared<CompressedStreamLoadPipeReader>(stream->pipe(), _range_desc.compression_type);
    }
    ++_counter->file_read_count;
    SCOPED_RAW_TIMER(&_counter->file_read_ns);
    ASSIGN_OR_RETURN(_file_stream_buffer, pipe->read());
    if (_file_stream_buffer->capacity < _file_stream_buffer->remaining() + simdjson::SIMDJSON_PADDING) {
        // For efficiency reasons, simdjson requires a string with a few bytes (simdjson::SIMDJSON_PADDING) at the end.
        // Hence, a re-allocation is needed if the space is not enough.
        ASSIGN_OR_RETURN(auto buf,
                         ByteBuffer::allocate_with_tracker(_file_stream_buffer->remaining(), simdjson::SIMDJSON_PADDING,
                                                           _file_stream_buffer->meta()->type()));
        buf->put_bytes(_file_stream_buffer->ptr, _file_stream_buffer->remaining());
        buf->flip_to_read();
        // copying meta fail should not affect the scan
        Status copy_st = buf->meta()->copy_from(_file_stream_buffer->meta());
        if (!copy_st.ok()) {
            LOG_EVERY_N(WARNING, 1000) << "failed to copy meta when reading file stream, " << copy_st;
        }
        std::swap(buf, _file_stream_buffer);
    }

    _state->update_num_bytes_scan_from_source(_file_stream_buffer->remaining());

    _payload = _file_stream_buffer->ptr;
    _payload_size = _file_stream_buffer->remaining();
    _payload_capacity = _file_stream_buffer->capacity;

    return Status::OK();
}

// read one json string from file read and parse it to json doc.
Status JsonReader::_read_file_broker() {
    ++_counter->file_read_count;
    SCOPED_RAW_TIMER(&_counter->file_read_ns);

    // Check if the stream is SeekableInputStream
    auto* seekable_stream = dynamic_cast<io::SeekableInputStream*>(_file->stream().get());

    if (seekable_stream != nullptr) {
        return _read_seekable_stream(seekable_stream);
    } else {
        return _read_non_seekable_stream();
    }
}

Status JsonReader::_read_seekable_stream(io::SeekableInputStream* seekable_stream) {
    ASSIGN_OR_RETURN(size_t sz, seekable_stream->get_size());

    RETURN_IF(sz == 0, Status::EndOfFile("EOF of reading file"));

    if (sz >= _scanner->_params.json_file_size_limit) {
        return Status::MemoryLimitExceeded(
                fmt::format("The file size {} exceeds the limit {}, adjust the FE configuration json_file_size_limit "
                            "if you are sure you want to perform the operation",
                            sz, _scanner->_params.json_file_size_limit));
    }

    if (sz + simdjson::SIMDJSON_PADDING > _file_broker_buffer_capacity) {
        // reallocate if needed.
        // For efficiency reasons, simdjson requires a string with a few bytes (simdjson::SIMDJSON_PADDING) at the end.
        // Hence, a re-allocation is needed if the space is not enough.
        auto allocated = sz + simdjson::SIMDJSON_PADDING;
        _file_broker_buffer.reset(new char[allocated]);
        _file_broker_buffer_capacity = allocated;
        _file_broker_buffer_size = 0;
    }

    {
        auto res = _file->read(reinterpret_cast<void*>(_file_broker_buffer.get()), sz);
        if (!res.ok()) {
            return res.status();
        }
        _file_broker_buffer_size = res.value();

        if (res.value() <= 0) {
            return Status::EndOfFile("EOF of reading file");
        }
        _state->update_num_bytes_scan_from_source(_file_broker_buffer_size);
    }
    _payload = _file_broker_buffer.get();
    _payload_size = _file_broker_buffer_size;
    _payload_capacity = _file_broker_buffer_capacity;

    return Status::OK();
}

Status JsonReader::_read_non_seekable_stream() {
    // Handle non-seekable streams by reading data streamingly
    // Initialize buffer for streaming read
    const size_t initial_buffer_size = 1024 * 1024; // 1MB initial buffer
    const size_t max_buffer_size = _scanner->_params.json_file_size_limit;

    if (_file_broker_buffer_size > 0) {
        return Status::EndOfFile("EOF of reading file");
    }

    if (_file_broker_buffer == nullptr || _file_broker_buffer_capacity < initial_buffer_size) {
        _file_broker_buffer.reset(new char[initial_buffer_size]);
        _file_broker_buffer_capacity = initial_buffer_size;
        _file_broker_buffer_size = 0;
    }

    size_t total_read = 0;
    size_t buffer_offset = 0;

    // Read data streamingly while checking size limits
    while (!_state->is_cancelled()) {
        // Check if we've exceeded the size limit
        if (total_read >= max_buffer_size) {
            return Status::MemoryLimitExceeded(fmt::format(
                    "The stream size {} exceeds the limit {}, adjust the FE configuration json_file_size_limit "
                    "if you are sure you want to perform the operation",
                    total_read, max_buffer_size));
        }

        // Ensure we have enough space in the buffer
        if (buffer_offset + 1024 > _file_broker_buffer_capacity) {
            size_t new_capacity = std::min(_file_broker_buffer_capacity * 2, max_buffer_size);
            if (new_capacity <= _file_broker_buffer_capacity) {
                new_capacity = max_buffer_size;
            }

            auto new_buffer = std::make_unique<char[]>(new_capacity);
            std::memcpy(new_buffer.get(), _file_broker_buffer.get(), buffer_offset);
            std::swap(new_buffer, _file_broker_buffer);
            _file_broker_buffer_capacity = new_capacity;
        }

        // Read a chunk of data
        ASSIGN_OR_RETURN(int64_t bytes_read, _file->read(_file_broker_buffer.get() + buffer_offset,
                                                         _file_broker_buffer_capacity - buffer_offset));
        if (bytes_read == 0) {
            // EOF reached
            break;
        }

        buffer_offset += bytes_read;
        total_read += bytes_read;
        _file_broker_buffer_size = buffer_offset;
        _state->update_num_bytes_scan_from_source(_file_broker_buffer_size);
    }

    // Add SIMDJSON padding if needed
    if (_file_broker_buffer_capacity < _file_broker_buffer_size + simdjson::SIMDJSON_PADDING) {
        auto new_capacity = _file_broker_buffer_size + simdjson::SIMDJSON_PADDING;
        auto new_buffer = std::make_unique<char[]>(new_capacity);
        std::memcpy(new_buffer.get(), _file_broker_buffer.get(), _file_broker_buffer_size);
        std::swap(new_buffer, _file_broker_buffer);
        _file_broker_buffer_capacity = new_capacity;
    }

    _payload = _file_broker_buffer.get();
    _payload_size = _file_broker_buffer_size;
    _payload_capacity = _file_broker_buffer_capacity;

    return Status::OK();
}

Status JsonReader::_check_ndjson() {
    // Check the content format according to the first non-space character.
    // Treat json string started with '{' as ndjson.
    // Treat json string started with '[' as json array.
    for (size_t i = 0; i < _payload_size; ++i) {
        // Skip spaces at the string head.
        const auto& c = _payload[i];
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n') continue;

        if (c == '[') {
            break;
        } else if (c == '{') {
            _is_ndjson = true;
            break;
        } else {
            std::string error_msg = fmt::format("illegal json started with [{}]", c);
            LOG(WARNING) << error_msg;
            return status_from_json_parse_error(error_msg);
        }
    }
    return Status::OK();
}

Status JsonReader::_read_payload() {
    const auto& file_type = _scanner->_scan_range.ranges[0].file_type;
    if (file_type == TFileType::FILE_STREAM) {
        RETURN_IF_ERROR(_read_file_stream());
    } else if (file_type == TFileType::FILE_BROKER || file_type == TFileType::FILE_LOCAL) {
        // TFileType::FILE_LOCAL is only used in test.
        RETURN_IF_ERROR(_read_file_broker());
    } else {
        return Status::NotSupported(fmt::format("not support file type: {}", file_type));
    }
    return Status::OK();
}

Status JsonReader::_parse_payload() {
    const auto& file_type = _scanner->_scan_range.ranges[0].file_type;
    RETURN_IF_ERROR(_check_ndjson());

    if (_envelope_type == TEnvelopeType::DEBEZIUM) {
        // Debezium CDC format: each message is a JSON document with envelope structure.
        // The parser handles extracting payload.after/before and op field internally.
        _parser = std::make_unique<DebeziumJsonDocumentStreamParser>(&_simdjson_parser);
    } else if (!_scanner->_root_paths.empty()) {
        // With json root set, expand the outer array automatically.
        // The strip_outer_array determines whether to expand the sub-array of json root.
        if (_scanner->_strip_outer_array) {
            // Expand outer array automatically according to _is_ndjson.
            if (_is_ndjson) {
                _parser = std::make_unique<ExpandedJsonDocumentStreamParserWithRoot>(&_simdjson_parser,
                                                                                     _scanner->_root_paths);
            } else {
                _parser = std::make_unique<ExpandedJsonArrayParserWithRoot>(&_simdjson_parser, _scanner->_root_paths);
            }
        } else {
            if (_is_ndjson) {
                _parser = std::make_unique<JsonDocumentStreamParserWithRoot>(&_simdjson_parser, _scanner->_root_paths);
            } else {
                _parser = std::make_unique<JsonArrayParserWithRoot>(&_simdjson_parser, _scanner->_root_paths);
            }
        }
    } else {
        // Without json root set, the strip_outer_array determines whether to expand outer array.
        if (_scanner->_strip_outer_array) {
            _parser = std::make_unique<JsonArrayParser>(&_simdjson_parser);
        } else {
            _parser = std::make_unique<JsonDocumentStreamParser>(&_simdjson_parser);
        }
    }

    _empty_parser = false;
    Status st = _parser->parse(_payload, _payload_size, _payload_capacity);
    if (st.is_end_of_file()) {
        // The expanded parsers read the first row in parse(), so EOF means that this buffer has no row. A stream (e.g.
        // one buffer per Kafka message) goes on with its next buffer, and the caller reports what was dropped. A file
        // is read as a single buffer.
        if (file_type == TFileType::FILE_STREAM) {
            _empty_parser = true;
            return Status::OK();
        }
        _report_truncated_tail();
    }
    return st;
}

// _construct_column constructs column based on no value.
Status JsonReader::_construct_column(simdjson::ondemand::value& value, Column* column, const TypeDescriptor& type_desc,
                                     std::string_view col_name) {
    return add_adaptive_nullable_column(column, type_desc, col_name, &value, !_strict_mode);
}

// simdjson's iterate_many stops before an incomplete document at the end of the input (e.g. a truncated Kafka
// message, or the cut-off last line of a stream load) and only reports EOF, so the document would be neither a row
// nor an error row. Report it as one error row, like a complete but malformed document. Returns whether it did.
bool JsonReader::_report_truncated_tail() {
    std::string_view tail = _parser->truncated_tail();
    if (tail.empty()) {
        return false;
    }
    auto st = status_from_json_parse_error(
            fmt::format("Incomplete or malformed json document at the end of the input ({} bytes)", tail.size()));
    if (_counter->num_rows_filtered++ < MAX_ERROR_LINES_IN_FILE) {
        _append_error_msg(std::string(tail.substr(0, MAX_ERROR_LOG_LENGTH)), st.to_string());
    }
    if (_state->enable_log_rejected_record()) {
        LoadPathStateHelper::append_rejected_record_to_file(_state, std::string(tail), st.to_string(),
                                                            _file->filename());
    }
    return true;
}

void JsonReader::_append_error_msg(const std::string& row, const std::string& error_msg) {
    if (_file_stream_buffer == nullptr || _file_stream_buffer->meta()->type() == ByteBufferMetaType::NONE) {
        LoadPathStateHelper::append_error_msg_to_file(_state, row, error_msg);
    } else {
        std::string row_with_meta = fmt::format("{} [meta: {}]", row, _file_stream_buffer->meta()->to_string());
        LoadPathStateHelper::append_error_msg_to_file(_state, row_with_meta, error_msg);
    }
}

} // namespace starrocks
