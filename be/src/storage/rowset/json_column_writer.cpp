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

#include "storage/rowset/json_column_writer.h"

#include <sys/types.h>
#include <velocypack/vpack.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "base/failpoint/fail_point.h"
#include "base/testutil/sync_point.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/flat_json/json_flat_path.h"
#include "column/flat_json/json_flattener.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/bloom_filter.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/status.h"
#include "gen_cpp/segment.pb.h"
#include "gutil/casts.h"
#include "storage/flat_json_metrics.h"
#include "storage/json_path_deriver.h"
#include "storage/rowset/column_writer.h"
#include "storage/rowset/json_column_compactor.h"
#include "storage_primitive/rowid_types.h"
#include "types/constexpr.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

namespace starrocks {

DEFINE_FAIL_POINT(flat_json_write_column_fail);

FlatJsonColumnWriter::FlatJsonColumnWriter(const ColumnWriterOptions& opts, TypeInfoPtr type_info, WritableFile* wfile,
                                           std::unique_ptr<ObjectColumnWriter> json_writer)
        : ColumnWriter(std::move(type_info), opts.meta->length(), opts.meta->is_nullable()),
          _json_meta(opts.meta),
          _wfile(wfile),
          _json_writer(std::move(json_writer)),
          _flat_json_config(opts.flat_json_config),
          _json_columns_in_segment(opts.json_columns_in_segment),
          _global_dict(opts.flat_json_dicts),
          _column_name(opts.field_name),
          _use_zstd_compression(opts.use_zstd_compression),
          _data_page_size(opts.data_page_size),
          _zstd_compression_dict_sample_bytes(opts.zstd_compression_dict_sample_bytes),
          _zstd_compression_dict_min_gain(opts.zstd_compression_dict_min_gain) {}

Status FlatJsonColumnWriter::init() {
    _json_meta->mutable_json_meta()->set_format_version(kJsonMetaDefaultFormatVersion);
    _json_meta->mutable_json_meta()->set_has_remain(false);
    _json_meta->mutable_json_meta()->set_is_flat(false);

    return _json_writer->init();
}

Status FlatJsonColumnWriter::append(const Column& column) {
    DCHECK(_flat_paths.empty());
    DCHECK(_flat_types.empty());
    DCHECK(_flat_writers.empty());

    if (column.is_nullable()) {
        auto nullable = down_cast<const NullableColumn*>(&column);
        DCHECK(!down_cast<const JsonColumn*>(nullable->data_column().get())->is_flat_json());
    } else {
        DCHECK(!down_cast<const JsonColumn*>(&column)->is_flat_json());
    }

    // schema change will reuse column, must copy in there.
    _json_datas.emplace_back(column.clone());
    _estimate_size += column.byte_size();
    FlatJsonMetrics::instance()->flat_json_write_rows_total.increment(column.size());
    return Status::OK();
}

Status FlatJsonColumnWriter::_flat_column(MutableColumns& json_datas) {
    FlatJsonMetrics::instance()->flat_json_segment_write_total.increment(1);
    // all json datas must full json
    JsonPathDeriver deriver;
    deriver.init_flat_json_config(_flat_json_config);
    deriver.set_generate_filter(true);

    std::vector<const Column*> vc;
    for (const auto& js : json_datas) {
        vc.emplace_back(js.get());
    }
    deriver.derived(vc);
    FlatJsonMetrics::instance()->flat_json_paths_discovered_total.increment(deriver.flat_paths().size());

    _flat_paths = deriver.flat_paths();
    _flat_types = deriver.flat_types();
    _has_remain = deriver.has_remain_json();
    _remain_filter = deriver.remain_fitler();
    FlatJsonMetrics::instance()->flat_json_paths_extracted_total.increment(_flat_paths.size());

    VLOG(2) << "FlatJsonColumnWriter flat_column flat json: "
            << JsonFlatPath::debug_flat_json(_flat_paths, _flat_types, _has_remain);
    if (_flat_paths.empty()) {
        // Not a failure: the deriver looked and found nothing worth extracting, which is the ordinary
        // outcome for a column of unstructured or highly variable documents. finish() tells this apart
        // from a genuine failure by the status kind, so that ordinary tables do not log a warning.
        //
        // Except when the deriver never looked. It can stop on a rule of its own before reading a
        // single document -- today, when the share of NULL rows is above json_flat_null_factor -- and
        // the empty path list it hands back then says the same thing as the ordinary outcome above.
        // So a user who switched flat_json on for this column got a plain JSON column and no signal
        // at all: the silence below is meant for "nothing to extract", and this is not that.
        const Status& declined = deriver.declined_reason();
        if (!declined.ok()) {
            // NOT flat_json_write_fallback_total: that counter means flattening was attempted and
            // failed. This is a decision with a config knob behind it, not a failure, and counting
            // it there would cost that counter its meaning.
            FlatJsonMetrics::instance()->flat_json_write_declined_total.increment(1);
            size_t num_rows = 0;
            for (const auto& col : json_datas) {
                num_rows += col->size();
            }
            // Not sampled, for the same reason as the fallback line in finish(): one writer is built
            // per column per segment, so this is already one line per affected column per flush, and
            // sampling would make the surviving lines name an arbitrary one of several columns.
            // Unlike a fallback, a decline is a standing property of the data and the configuration
            // rather than a rare failure, so it repeats for as long as that holds -- which is why the
            // deriver keeps quiet about the one case where a decline says nothing an operator could
            // act on (an all-NULL column, see JsonPathDeriver::check_null_factor).
            //
            // The message is printed in full here, unlike the fallback's: a decline reason is built
            // by the deriver out of row counts and a config value only, never out of a customer
            // document. The fallback's can come from any sub-writer, including StringColumnWriter's
            // length check, which embeds the entire offending value.
            LOG(WARNING) << "FlatJsonColumnWriter declined to flatten, column unique_id=" << _json_meta->unique_id()
                         << (_column_name.empty() ? "" : " (" + _column_name + ")") << ", rows: " << num_rows
                         << ", reason: " << declined.message();
        }
        return Status::NotFound("doesn't have flat column.");
    }

    JsonFlattener flattener(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json());

    RETURN_IF_ERROR(_init_flat_writers());
    for (auto& col : json_datas) {
        auto* json_data = col.get();
        flattener.flatten(json_data);
        _flat_columns = flattener.mutable_result();

        // IMPORTANT: Check flattener result integrity to prevent  inconsistency
        for (const auto& flat_col : _flat_columns) {
            flat_col->check_or_die();
        }

        // recode null column in 1st
        if (_json_meta->is_nullable()) {
            auto nulls = NullColumn::create();
            uint8_t IS_NULL = 1;
            uint8_t NOT_NULL = 0;
            if (json_data->only_null()) {
                nulls->append_value_multiple_times(&IS_NULL, json_data->size());
            } else if (json_data->is_nullable()) {
                auto* nullable_column = down_cast<const NullableColumn*>(json_data);
                auto* nl = down_cast<const NullColumn*>(nullable_column->null_column().get());
                nulls->append(*nl, 0, nl->size());
            } else {
                nulls->append_value_multiple_times(&NOT_NULL, json_data->size());
            }

            _flat_columns.insert(_flat_columns.begin(), std::move(nulls));
        }
        RETURN_IF_ERROR(_write_flat_column());
        _flat_columns.clear();
    }
    // fallback when all flat columns written
    for (auto& col : json_datas) {
        col->resize_uninitialized(0);
    }
    return Status::OK();
}

Status FlatJsonColumnWriter::_init_flat_writers() {
    // update json meta
    _json_meta->mutable_json_meta()->set_has_remain(_has_remain);
    _json_meta->mutable_json_meta()->set_is_flat(true);

    if (_has_remain && _remain_filter != nullptr) {
        _json_meta->mutable_json_meta()->set_remain_filter(_remain_filter->data(), _remain_filter->size());
    }

    // recode null column in 1st
    if (_json_meta->is_nullable()) {
        _flat_paths.insert(_flat_paths.begin(), "nulls");
        _flat_types.insert(_flat_types.begin(), LogicalType::TYPE_TINYINT);
    }

    if (_has_remain) {
        _flat_paths.emplace_back("remain");
        _flat_types.emplace_back(LogicalType::TYPE_JSON);
    }

    for (size_t i = 0; i < _flat_paths.size(); i++) {
        ColumnWriterOptions opts;
        opts.meta = _json_meta->add_children_columns();
        opts.meta->set_column_id(i);
        opts.meta->set_unique_id(i);
        opts.meta->set_type(_flat_types[i]);
        if (_flat_types[i] == TYPE_VARCHAR) {
            opts.meta->set_length(config::olap_string_max_length);
        } else {
            DCHECK_NE(_flat_types[i], TYPE_CHAR);
            // set length for non-string type (e.g. int, double, date, etc.
            opts.meta->set_length(get_type_info(_flat_types[i])->size());
        }
        if ((_json_meta->is_nullable() && i == 0) || (i == _flat_paths.size() - 1 && _has_remain)) {
            opts.meta->set_is_nullable(false);
        } else {
            opts.meta->set_is_nullable(true);
        }

        if (config::json_flat_use_dict_encoding && _flat_types[i] == TYPE_JSON &&
            (!_has_remain || i != _flat_paths.size() - 1)) {
            // try to use dict encoding for flat json
            opts.meta->set_encoding(EncodingTypePB::DICT_ENCODING);
        } else {
            opts.meta->set_encoding(EncodingTypePB::DEFAULT_ENCODING);
        }
        // Inherit both the codec and its level from the parent JSON column.
        // ColumnMetaPB.compression_level has no proto default, so a fresh child meta
        // reads back 0; get_block_compression_codec treats that as out of range and
        // falls back to the default-level ZSTD instance. The sub-columns would then
        // silently ignore a table that asked for a specific zstd level, and the
        // compression dictionary built for the `remain` blob would bake the default
        // level into its CDict rather than the requested one.
        opts.meta->set_compression(_json_meta->compression());
        opts.meta->set_compression_level(_json_meta->compression_level());

        if (_flat_types[i] == LogicalType::TYPE_JSON) {
            opts.meta->mutable_json_meta()->set_format_version(kJsonMetaDefaultFormatVersion);
            opts.meta->mutable_json_meta()->set_is_flat(false);
        }

        opts.meta->set_name(_flat_paths[i]);
        opts.need_flat = false;
        // Most rows of a sub-column are often NULL, and flattening leaves their value slots holding whatever the
        // memory held. Zero them when the table turns flat_json.zero.null.slots on.
        opts.zero_null_slots = _flat_json_config != nullptr && _flat_json_config->zero_null_slots();
        opts.need_zone_map = config::json_flat_create_zonemap && is_zone_map_key_type(_flat_types[i]);
        opts.need_zone_map |= config::enable_string_prefix_zonemap && is_string_type(_flat_types[i]);
        opts.zone_map_truncate_string = config::enable_string_prefix_zonemap && is_string_type(_flat_types[i]);

        // Set global dict for sub-columns that support it
        if (is_string_type(_flat_types[i])) {
            std::string sub_column_key = _column_name + "." + _flat_paths[i];
            auto it = _global_dict.find(sub_column_key);
            if (it != _global_dict.end()) {
                const GlobalDictMap& sub_map = it->second;
                opts.global_dict = &sub_map;
                _subcolumn_dict_valid[sub_column_key] = true;
            } else {
                _subcolumn_dict_valid[sub_column_key] = false;
            }
        }

        // propagate the compression-dict flag to string/JSON flat sub-columns. The
        // `remain` blob (TYPE_JSON, DEFAULT/PLAIN encoding) is the primary target.
        // The write-path sampling gate only fires on PLAIN columns whose first
        // page reaches the minimum sample size, so setting this on DICT-encoded or
        // tiny scalar leaves is a harmless no-op.
        if (_use_zstd_compression && (is_string_type(_flat_types[i]) || _flat_types[i] == LogicalType::TYPE_JSON)) {
            opts.use_zstd_compression = true;
            opts.zstd_compression_dict_sample_bytes = _zstd_compression_dict_sample_bytes;
            // A child gets a fresh ColumnWriterOptions, so without this the "is it worth keeping"
            // threshold silently reverts to the config value while every other dictionary knob is
            // inherited from the parent.
            opts.zstd_compression_dict_min_gain = _zstd_compression_dict_min_gain;
        }
        if (_data_page_size > 0) {
            opts.data_page_size = _data_page_size;
        }

        TabletColumn col(StorageAggregateType::STORAGE_AGGREGATE_NONE, _flat_types[i], true);
        ASSIGN_OR_RETURN(auto fw, ColumnWriter::create(opts, &col, _wfile));
        _flat_writers.emplace_back(std::move(fw));

        RETURN_IF_ERROR(_flat_writers[i]->init());
    }
    _value_stats.assign(_flat_paths.size(), std::nullopt);
    for (size_t i = 0; i < _flat_paths.size(); i++) {
        if (_flat_types[i] == LogicalType::TYPE_JSON && !(_has_remain && i == _flat_paths.size() - 1)) {
            _value_stats[i].emplace();
        }
    }
    return Status::OK();
}

void FlatJsonColumnWriter::_update_value_stats(size_t index, const Column& column) {
    if (_value_stats[index].has_value()) {
        _value_stats[index]->update(column);
    }
}

void FlatJsonColumnWriter::_save_value_stats() {
    for (size_t i = 0; i < _value_stats.size() && i < static_cast<size_t>(_json_meta->children_columns_size()); i++) {
        if (!_value_stats[i].has_value()) {
            continue;
        }
        const auto& stats = *_value_stats[i];
        auto* pb = _json_meta->mutable_children_columns(i)->mutable_json_meta()->mutable_value_stats();
        pb->set_json_type(stats.json_type);
        pb->set_values(stats.values);
        pb->set_base_type_count(stats.base_type_count);
        pb->set_max_uint(stats.max_uint);
        pb->set_min_int(stats.min_int);
    }
}

Status FlatJsonColumnWriter::_write_flat_column() {
    DCHECK(!_flat_columns.empty());
    DCHECK_EQ(_flat_columns.size(), _flat_writers.size());

    // Inject failure between _init_flat_writers() and the per-column append loop.
    // Exercises the FlatJsonColumnWriter::finish() fallback path that still iterates
    // _flat_writers[i]->finish() even when no sub-writer has received any append().
    FAIL_POINT_TRIGGER_RETURN_ERROR(flat_json_write_column_fail);
    {
        Status injected_st;
        TEST_SYNC_POINT_CALLBACK("FlatJsonColumnWriter::_write_flat_column:inject_error", &injected_st);
        if (!injected_st.ok()) {
            return injected_st;
        }
    }

    // IMPORTANT: Final integrity check before writing to prevent  inconsistency
    for (const auto& flat_col : _flat_columns) {
        flat_col->check_or_die();
    }

    // flat datas
    for (size_t i = 0; i < _flat_columns.size(); i++) {
        _update_value_stats(i, *_flat_columns[i]);
        RETURN_IF_ERROR(_flat_writers[i]->append(*_flat_columns[i]));
    }

    return Status::OK();
}

const std::map<std::string, bool>& FlatJsonColumnWriter::get_subcolumn_dict_valid() const {
    return _subcolumn_dict_valid;
}

bool FlatJsonColumnWriter::is_global_dict_valid() {
    // If any value in _subcolumn_dict_valid is true, return true
    if (_subcolumn_dict_valid.empty()) {
        return false;
    }
    for (const auto& kv : _subcolumn_dict_valid) {
        if (kv.second) {
            return true;
        }
    }
    return false;
}

Status FlatJsonColumnWriter::finish() {
    auto st = _flat_column(_json_datas);
    _is_flat = st.ok();
    if (!st.ok()) {
        // Do not degrade flat JSON to plain JSON on memory pressure; fail the write instead of
        // holding both writers in memory or committing a plain JSON segment.
        if (st.is_mem_alloc_failed() || st.is_mem_limit_exceeded()) {
            return st;
        }
        // NotFound is the deriver reporting that it found nothing worth extracting, which is the
        // ordinary outcome for a column of unstructured documents and is deliberately silent -- the
        // absence of flat metadata on the segment already says it. Anything else is a failure.
        if (!st.is_not_found()) {
            // Everything below silently undoes the flattening, so without this the column just changes
            // shape with nothing left to see: the segment is written as plain JSON, later reads take the
            // slow path, and no log, metric or piece of metadata records that it was meant to be flat.
            FlatJsonMetrics::instance()->flat_json_write_fallback_total.increment(1);
            size_t num_rows = 0;
            for (const auto& col : _json_datas) {
                num_rows += col->size();
            }
            // Not sampled. One writer is built per column per segment and finish() runs once, so this
            // is already at the finest granularity there is: one line per affected column per flush,
            // and none at all on a healthy table. Sampling here would cost the thing the line exists
            // for -- LOG_EVERY_N counts per call site, so with several columns falling back the
            // surviving lines name an arbitrary one of them, and the counter names none.
            // Only the status code, never its message: StringColumnWriter's length check embeds the
            // entire offending value in it, and that value is a JSON subfield of a customer document.
            // Truncating it bounds the log without changing what it is -- their payload in be.WARNING.
            LOG(WARNING) << "FlatJsonColumnWriter falls back to plain json, column unique_id="
                         << _json_meta->unique_id() << (_column_name.empty() ? "" : " (" + _column_name + ")")
                         << ", rows: " << num_rows << ", reason: " << st.code_as_string();
        }
        for (auto& col : _json_datas) {
            RETURN_IF_ERROR(_json_writer->append(*col));
        }
        // _flat_column() may have run partway: _init_flat_writers() can have
        // created sub-writers and stamped is_flat=true plus per-sub-column
        // children into _json_meta before _write_flat_column() failed. The
        // column data now belongs entirely to _json_writer, so undo the flat
        // metadata and drop the half-populated sub-writers. The invariant
        // checked downstream by get_next_rowid()/write_data()/write_*_index()
        // is _flat_writers.empty() iff !_is_flat, and a stale is_flat=true
        // would also mislead the reader into looking for flat sub-columns
        // that do not exist on disk.
        _flat_writers.clear();
        _flat_paths.clear();
        _flat_types.clear();
        _flat_columns.clear();
        _value_stats.clear();
        _subcolumn_dict_valid.clear();
        _has_remain = false;
        _remain_filter.reset();
        _json_meta->clear_children_columns();
        _json_meta->mutable_json_meta()->set_is_flat(false);
        _json_meta->mutable_json_meta()->set_has_remain(false);
        _json_meta->mutable_json_meta()->clear_remain_filter();
    }
    _json_datas.clear(); // release after write

    RETURN_IF_ERROR(_json_writer->finish());

    for (size_t i = 0; i < _flat_writers.size(); i++) {
        RETURN_IF_ERROR(_flat_writers[i]->finish());
        std::string sub_column_key = _column_name + "." + _flat_paths[i];

        // Record dict validity for each sub-column
        if (_subcolumn_dict_valid[sub_column_key]) {
            bool sub_dict_valid = _flat_writers[i]->is_global_dict_valid();
            _subcolumn_dict_valid[sub_column_key] = sub_dict_valid;
        }
    }
    _save_value_stats();

    _json_meta->set_total_mem_footprint(total_mem_footprint());
    return Status::OK();
}

ordinal_t FlatJsonColumnWriter::get_next_rowid() const {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    if (!_is_flat) {
        return _json_writer->get_next_rowid();
    }
    return _flat_writers[0]->get_next_rowid();
}

uint64_t FlatJsonColumnWriter::estimate_buffer_size() {
    return _estimate_size;
}

uint64_t FlatJsonColumnWriter::total_mem_footprint() const {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    uint64_t size = 0;
    for (auto& w : _flat_writers) {
        size += w->total_mem_footprint();
    }
    size += _json_writer->total_mem_footprint();
    return size;
}

Status FlatJsonColumnWriter::write_data() {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    for (auto& w : _flat_writers) {
        RETURN_IF_ERROR(w->write_data());
    }
    return _json_writer->write_data();
}

Status FlatJsonColumnWriter::write_ordinal_index() {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    for (auto& w : _flat_writers) {
        RETURN_IF_ERROR(w->write_ordinal_index());
    }
    return _json_writer->write_ordinal_index();
}
Status FlatJsonColumnWriter::write_zone_map() {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    for (auto& w : _flat_writers) {
        RETURN_IF_ERROR(w->write_zone_map());
    }
    return _json_writer->write_zone_map();
}

Status FlatJsonColumnWriter::write_bitmap_index() {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    for (auto& w : _flat_writers) {
        RETURN_IF_ERROR(w->write_bitmap_index());
    }
    return _json_writer->write_bitmap_index();
}

Status FlatJsonColumnWriter::write_bloom_filter_index() {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    for (auto& w : _flat_writers) {
        RETURN_IF_ERROR(w->write_bloom_filter_index());
    }
    return _json_writer->write_bloom_filter_index();
}

Status FlatJsonColumnWriter::finish_current_page() {
    DCHECK(_is_flat ? !_flat_writers.empty() : _flat_writers.empty());
    for (auto& w : _flat_writers) {
        RETURN_IF_ERROR(w->finish_current_page());
    }
    return _json_writer->finish_current_page();
}

StatusOr<std::unique_ptr<ColumnWriter>> create_json_column_writer(const ColumnWriterOptions& opts,
                                                                  TypeInfoPtr type_info, WritableFile* wfile,
                                                                  std::unique_ptr<ObjectColumnWriter> json_writer) {
    VLOG(2) << "Create Json Column Writer " << opts.to_string();
    // compaction
    if (opts.is_compaction) {
        if (opts.need_flat) {
            return std::make_unique<FlatJsonColumnCompactor>(opts, std::move(type_info), wfile, std::move(json_writer));
        } else {
            return std::make_unique<JsonColumnCompactor>(opts, std::move(type_info), wfile, std::move(json_writer));
        }
    }

    // load
    if (!opts.need_flat) {
        return std::move(json_writer);
    } else {
        return std::make_unique<FlatJsonColumnWriter>(opts, std::move(type_info), wfile, std::move(json_writer));
    }
}
} // namespace starrocks
