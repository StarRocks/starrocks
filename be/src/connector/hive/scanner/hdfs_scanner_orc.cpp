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

#include "connector/hive/scanner/hdfs_scanner_orc.h"

#include <utility>

#include "base/simd/simd.h"
#include "base/time/timezone_utils.h"
#include "common/config_scan_io_fwd.h"
#include "common/runtime_profile.h"
#include "exprs/chunk_predicate_evaluator.h"
#include "formats/iceberg/iceberg_delete_builder.h"
#include "formats/orc/orc_chunk_reader.h"
#include "formats/orc/orc_input_stream.h"
#include "formats/orc/orc_memory_pool.h"
#include "formats/orc/orc_min_max_decoder.h"
#include "formats/orc/utils.h"
#include "formats/paimon/paimon_delete_file_builder.h"
#include "formats/reserved_columns.h"
#include "gen_cpp/orc_proto.pb.h"
#include "runtime/chunk_helper.h"
#include "runtime/runtime_state.h"

namespace starrocks {

struct SplitContext : public FileScanSplitContext {
    std::shared_ptr<std::string> footer;
    // the file's deletes, built once by the task that splits the file: they are keyed by file-level row numbers
    SkipRowsContextPtr skip_rows_ctx;

    FileScanSplitContextPtr clone() override {
        auto ctx = std::make_unique<SplitContext>();
        ctx->footer = footer;
        ctx->skip_rows_ctx = skip_rows_ctx;
        return ctx;
    }
};

class OrcRowReaderFilter : public orc::RowReaderFilter {
public:
    OrcRowReaderFilter(const HdfsScannerContext& scanner_ctx, OrcChunkReader* reader);
    bool filterOnOpeningStripe(uint64_t stripeIndex, const orc::proto::StripeInformation* stripeInformation) override;
    bool filterOnPickRowGroup(size_t rowGroupIdx, const std::unordered_map<uint64_t, orc::proto::RowIndex>& rowIndexes,
                              const std::map<uint32_t, orc::BloomFilterIndex>& bloomFilters) override;
    bool filterMinMax(size_t rowGroupIdx, const std::unordered_map<uint64_t, orc::proto::RowIndex>& rowIndexes,
                      const std::map<uint32_t, orc::BloomFilterIndex>& bloomFilter);
    bool filterOnPickStringDictionary(const std::unordered_map<uint64_t, orc::StringDictionary*>& sdicts) override;

    bool is_slot_evaluated(SlotId id) { return _dict_filter_eval_cache.find(id) != _dict_filter_eval_cache.end(); }
    void onStartingPickRowGroups() override;
    void onEndingPickRowGroups() override;
    void setWriterTimezone(const std::string& tz) override;

private:
    const HdfsScannerContext& _scanner_ctx;
    uint64_t _current_stripe_index{0};
    bool _init_use_dict_filter_slots{false};
    std::vector<pair<SlotDescriptor*, uint64_t>> _use_dict_filter_slots;
    friend class HdfsOrcScanner;
    std::unordered_map<SlotId, FilterPtr> _dict_filter_eval_cache;
    bool _can_do_filter_on_orc_cvb{true}; // cvb: column vector batch.
    OrcChunkReader* _reader;
    int64_t _writer_tzoffset_in_seconds;
    // Stripes whose rows are all deleted; set by HdfsOrcScanner.
    const std::unordered_set<uint64_t>* _deleted_stripes = nullptr;
};

void OrcRowReaderFilter::onStartingPickRowGroups() {}

void OrcRowReaderFilter::onEndingPickRowGroups() {}

void OrcRowReaderFilter::setWriterTimezone(const std::string& tz) {
    cctz::time_zone writer_tzinfo;
    if (tz == "" || !TimezoneUtils::find_cctz_time_zone(tz, writer_tzinfo)) {
        _writer_tzoffset_in_seconds = _reader->tzoffset_in_seconds();
    } else {
        _writer_tzoffset_in_seconds = TimezoneUtils::to_utc_offset(writer_tzinfo);
    }
}

OrcRowReaderFilter::OrcRowReaderFilter(const HdfsScannerContext& scanner_ctx, OrcChunkReader* reader)
        : _scanner_ctx(scanner_ctx), _reader(reader), _writer_tzoffset_in_seconds(reader->tzoffset_in_seconds()) {
    if (_scanner_ctx.min_max_tuple_desc != nullptr) {
        VLOG_FILE << "OrcRowReaderFilter: min_max_tuple_desc = " << _scanner_ctx.min_max_tuple_desc->debug_string();
        for (ExprContext* ctx : _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs) {
            VLOG_FILE << "OrcRowReaderFilter: min_max_ctx = " << ctx->root()->debug_string();
        }
    }
}

bool OrcRowReaderFilter::filterOnOpeningStripe(uint64_t stripeIndex,
                                               const orc::proto::StripeInformation* stripeInformation) {
    _current_stripe_index = stripeIndex;
    uint64_t offset = stripeInformation->offset();

    const auto* scan_range = _scanner_ctx.scan_range;
    size_t scan_start = scan_range->offset;
    size_t scan_end = scan_range->length + scan_start;

    if (offset >= scan_start && offset < scan_end) {
        return _deleted_stripes != nullptr && _deleted_stripes->contains(stripeIndex);
    }
    return true;
}

bool OrcRowReaderFilter::filterMinMax(size_t rowGroupIdx,
                                      const std::unordered_map<uint64_t, orc::proto::RowIndex>& rowIndexes,
                                      const std::map<uint32_t, orc::BloomFilterIndex>& bloomFilter) {
    const TupleDescriptor* min_max_tuple_desc = _scanner_ctx.min_max_tuple_desc;
    ChunkPtr min_chunk = RuntimeChunkHelper::new_chunk(*min_max_tuple_desc, 0);
    ChunkPtr max_chunk = RuntimeChunkHelper::new_chunk(*min_max_tuple_desc, 0);
    for (size_t i = 0; i < min_max_tuple_desc->slots().size(); i++) {
        SlotDescriptor* slot = min_max_tuple_desc->slots()[i];
        const orc::Type* orc_type = _reader->get_orc_type_by_slot_id(slot->id());
        int32_t column_index = -1;
        if (orc_type != nullptr) {
            column_index = orc_type->getColumnId();
        }
        if (column_index >= 0) {
            const auto& row_idx_iter = rowIndexes.find(column_index);
            // there is no column stats, skip filter process.
            if (row_idx_iter == rowIndexes.end()) {
                return false;
            }
            const orc::proto::ColumnStatistics& stats = row_idx_iter->second.entry(rowGroupIdx).statistics();
            auto* min_col = min_chunk->get_column_raw_ptr_by_index(i);
            auto* max_col = max_chunk->get_column_raw_ptr_by_index(i);
            DCHECK(!min_col->is_constant() && !max_col->is_constant());
            int64_t tz_offset_in_seconds = _reader->tzoffset_in_seconds() - _writer_tzoffset_in_seconds;
            Status st = OrcMinMaxDecoder::decode(slot, orc_type, stats, min_col, max_col, tz_offset_in_seconds,
                                                 &_reader->tzinfo());
            if (!st.ok()) {
                LOG(INFO) << strings::Substitute(
                        "OrcMinMaxDecoder decode failed, may occur performance degradation. Because SR's column($0) "
                        "can't convert to orc file's column($1)",
                        slot->debug_string(), orc_type->toString());
                return false;
            }
        } else {
            // search partition columns.
            int part_idx = 0;
            const int part_size = _scanner_ctx.format_scan_context.partition_columns.size();
            for (part_idx = 0; part_idx < part_size; part_idx++) {
                if (_scanner_ctx.format_scan_context.partition_columns[part_idx].name() == slot->col_name()) {
                    break;
                }
            }
            // not found in partition columns.
            if (part_idx == part_size) {
                min_chunk->get_column_raw_ptr_by_index(i)->append_nulls(1);
                max_chunk->get_column_raw_ptr_by_index(i)->append_nulls(1);
            } else {
                auto* const_column = ColumnHelper::as_raw_column<ConstColumn>(
                        _scanner_ctx.format_scan_context.partition_values[part_idx]);
                ColumnPtr data_column = const_column->data_column();
                if (data_column->is_nullable()) {
                    min_chunk->get_column_raw_ptr_by_index(i)->append_nulls(1);
                    max_chunk->get_column_raw_ptr_by_index(i)->append_nulls(1);
                } else {
                    min_chunk->get_column_raw_ptr_by_index(i)->append(*data_column, 0, 1);
                    max_chunk->get_column_raw_ptr_by_index(i)->append(*data_column, 0, 1);
                }
            }
        }
    }

    VLOG_FILE << "stripe = " << _current_stripe_index << ", row_group = " << rowGroupIdx
              << ", min_chunk = " << min_chunk->debug_row(0) << ", max_chunk = " << max_chunk->debug_row(0);
    for (auto& min_max_conjunct_ctx : _scanner_ctx.format_scan_context.conjuncts.min_max_ctxs) {
        // These chunks hold synthesized statistics values, not real rows, so a failure here does not
        // mean the query is wrong. Skip pruning on this conjunct, exactly like the decode failure
        // above does -- propagating would fail a query that can otherwise be answered.
        auto min_or = min_max_conjunct_ctx->evaluate(min_chunk.get());
        auto max_or = min_max_conjunct_ctx->evaluate(max_chunk.get());
        if (!min_or.ok() || !max_or.ok()) {
            // Rate-limited: this runs per min/max conjunct per row group, and a conjunct that fails
            // once usually fails for every row group in the file.
            LOG_EVERY_N(INFO, 100) << "min/max conjunct evaluation failed, skip row-group pruning. min="
                                   << min_or.status()
                                   << ", max=" << (max_or.ok() ? Status::OK() : max_or.status());
            continue;
        }
        const ColumnPtr& min_col = min_or.value();
        const ColumnPtr& max_col = max_or.value();
        if (min_col->get(0).is_null() || max_col->get(0).is_null()) {
            continue;
        }
        auto min = min_col->get(0).get_int8();
        auto max = max_col->get(0).get_int8();
        if (min == 0 && max == 0) {
            // Means this row group dont stastisfy min-max predicates, we can filter this row group.
            return true;
        }
    }
    return false;
}
bool OrcRowReaderFilter::filterOnPickRowGroup(size_t rowGroupIdx,
                                              const std::unordered_map<uint64_t, orc::proto::RowIndex>& rowIndexes,
                                              const std::map<uint32_t, orc::BloomFilterIndex>& bloomFilters) {
    if (_scanner_ctx.min_max_tuple_desc != nullptr) {
        if (filterMinMax(rowGroupIdx, rowIndexes, bloomFilters)) {
            VLOG_FILE << "OrcRowReaderFilter: skip row group " << rowGroupIdx << ", stripe " << _current_stripe_index;
            return true;
        }
    }
    return false;
}

bool OrcRowReaderFilter::filterOnPickStringDictionary(
        const std::unordered_map<uint64_t, orc::StringDictionary*>& sdicts) {
    _dict_filter_eval_cache.clear();

    if (sdicts.empty()) return false;

    if (!_init_use_dict_filter_slots) {
        for (const auto& col : _scanner_ctx.format_scan_context.materialized_columns) {
            SlotDescriptor* slot = col.slot_desc;
            if (!_scanner_ctx.format_scan_context.can_use_dict_filter_on_slot(slot)) {
                continue;
            }
            const orc::Type* orc_type = _reader->get_orc_type_by_slot_id(slot->id());
            if (orc_type == nullptr) {
                continue;
            }
            uint64_t column_id = orc_type->getColumnId();
            _use_dict_filter_slots.emplace_back(slot, column_id);
        }
        _init_use_dict_filter_slots = true;
    }

    for (const auto& p : _use_dict_filter_slots) {
        SlotDescriptor* slot_desc = p.first;
        SlotId slot_id = slot_desc->id();
        uint64_t column_id = p.second;
        const auto& it = sdicts.find(column_id);
        if (it == sdicts.end()) {
            continue;
        }
        // create chunk
        orc::StringDictionary* dict = it->second;
        if (dict->dictionaryOffset.size() > _reader->runtime_state()->chunk_size()) {
            continue;
        }
        ChunkPtr dict_value_chunk = std::make_shared<Chunk>();
        // always assume there is a possibility of null value in ORC column.
        // and we evaluate with null always.
        ColumnPtr column_ptr = ColumnHelper::create_column(slot_desc->type(), true);
        dict_value_chunk->append_column(column_ptr, slot_id);

        auto* nullable_column = down_cast<NullableColumn*>(column_ptr->as_mutable_raw_ptr());
        auto* dict_value_column = down_cast<BinaryColumn*>(nullable_column->data_column_raw_ptr());

        // copy dict and offset to column.
        Bytes& bytes = dict_value_column->get_bytes();
        Offsets& offsets = dict_value_column->get_offset();

        const char* content_data = dict->dictionaryBlob.data();
        size_t content_size = dict->dictionaryBlob.size();
        bytes.reserve(content_size);
        const auto* start = reinterpret_cast<const uint8_t*>(content_data);
        const auto* end = reinterpret_cast<const uint8_t*>(content_data + content_size);

        size_t offset_size = dict->dictionaryOffset.size();
        size_t dict_size = offset_size - 1;
        const int64_t* offset_data = dict->dictionaryOffset.data();
        offsets.resize_uninitialized(offset_size, content_size);

        if (slot_desc->type().type == TYPE_CHAR) {
            // for char type, dict strings are also padded with spaces.
            // we also have to strip space off. For example
            // | hello      |  world      | yes     |, we have to compact to
            // | hello | world | yes |
            size_t total_size = 0;
            const char* p_start = reinterpret_cast<const char*>(start);
            for (size_t i = 0; i < dict_size; i++) {
                const char* s = p_start + offset_data[i];
                size_t old_size = offset_data[i + 1] - offset_data[i];
                size_t new_size = remove_trailing_spaces(s, old_size);
                bytes.insert(bytes.end(), s, s + new_size);
                offsets.set(i, total_size);
                total_size += new_size;
            }
            offsets.set(dict_size, total_size);
        } else {
            bytes.insert(bytes.end(), start, end);
            // type mismatch, have to use loop to assign.
            for (size_t i = 0; i < offset_size; i++) {
                offsets.set(i, offset_data[i]);
            }
        }

        // first (dict_size) th items are all not-null
        nullable_column->null_column_raw_ptr()->append_default(dict_size);
        // and last one is null.
        nullable_column->append_default();
        DCHECK(nullable_column->size() == (dict_size + 1));

        VLOG_FILE << "OrcRowReaderFilter: stripe = " << _current_stripe_index
                  << ", slot = " << slot_desc->debug_string()
                  << ", dict values = " << dict_value_column->debug_string();

        FilterPtr* filter_ptr = nullptr;
        if (_can_do_filter_on_orc_cvb) {
            // not sure it's best practice.
            FilterPtr tmp;
            _dict_filter_eval_cache[slot_id] = tmp;
            filter_ptr = &_dict_filter_eval_cache[slot_id];
        }

        // do evaluation with dictionary.
        Status status = ChunkPredicateEvaluator::eval_conjuncts(
                _scanner_ctx.format_scan_context.conjunct_ctxs_by_slot.at(slot_id), dict_value_chunk.get(), filter_ptr);
        if (!status.ok()) {
            LOG(WARNING) << "eval conjuncts fails: " << status.message();
            _dict_filter_eval_cache.erase(slot_id);
            return false;
        }

        if (dict_value_chunk->num_rows() == 0) {
            // release memory early.
            _dict_filter_eval_cache.clear();
            VLOG_FILE << "OrcRowReaderFilter: skip stripe by dict filter, stripe " << _current_stripe_index
                      << ", on slot = " << slot_desc->debug_string();
            return true;
        }
        DCHECK(filter_ptr->get() != nullptr);
    }

    return false;
}

Status HdfsOrcScanner::build_iceberg_delete_builder() {
    if (_scanner_ctx->table_specific.iceberg_delete_files.empty()) return Status::OK();
    SCOPED_RAW_TIMER(&_app_stats.iceberg_delete_file_build_ns);
    formats::IcebergDeleteBuilder iceberg_delete_builder(formats::IcebergDeleteBuilderContext{
            .scan_context = &_scanner_ctx->format_scan_context,
            .fs = _scanner_ctx->fs,
            .data_file_path = _scanner_ctx->file_path,
            .datacache_options = _scanner_ctx->datacache_options,
            .runtime_profile = _scanner_ctx->profile.runtime_profile,
            .chunk_size = _runtime_state->chunk_size(),
    });

    for (const auto& delete_file : _scanner_ctx->table_specific.iceberg_delete_files) {
        if (delete_file->file_content == TIcebergFileContent::POSITION_DELETES) {
            RETURN_IF_ERROR(iceberg_delete_builder.build_position_delete(*delete_file, THdfsFileFormat::ORC));
        } else {
            const auto s = strings::Substitute("Unsupported iceberg file content: $0 in the scanner thread",
                                               delete_file->file_content);
            LOG(WARNING) << s;
            return Status::InternalError(s);
        }
    }

    _skip_rows_ctx->deletion_bitmap = iceberg_delete_builder.deletion_bitmap();
    _app_stats.iceberg_delete_files_per_scan += _scanner_ctx->table_specific.iceberg_delete_files.size();
    return Status::OK();
}

Status HdfsOrcScanner::build_paimon_delete_file_builder() {
    if (_scanner_ctx->table_specific.paimon_deletion_file == nullptr) {
        return Status::OK();
    }
    formats::PaimonDeleteFileBuilder paimon_delete_file_builder(_scanner_ctx->fs);
    ASSIGN_OR_RETURN(auto deletion_bitmap,
                     paimon_delete_file_builder.build(*_scanner_ctx->table_specific.paimon_deletion_file));
    _skip_rows_ctx->deletion_bitmap = std::move(deletion_bitmap);
    _app_stats.delete_file_remote_bytes += paimon_delete_file_builder.bytes_read();
    return Status::OK();
}

Status HdfsOrcScanner::build_stripes(orc::Reader* reader, std::vector<DiskRange>* stripes) {
    uint64_t stripe_number = reader->getNumberOfStripes();
    std::vector<DiskRange> stripe_disk_ranges{};

    const auto* scan_range = _scanner_ctx->scan_range;
    size_t scan_start = scan_range->offset;
    size_t scan_end = scan_range->length + scan_start;

    for (uint64_t idx = 0; idx < stripe_number; idx++) {
        const auto& stripeInfo = reader->getStripeInOrcFormat(idx);
        int64_t offset = stripeInfo.offset();

        if (offset >= scan_start && offset < scan_end) {
            int64_t length = stripeInfo.datalength() + stripeInfo.indexlength() + stripeInfo.footerlength();
            stripes->emplace_back(offset, length);
            _app_stats.orc_stripe_sizes.push_back(length);
        }
    }
    return Status::OK();
}

void HdfsOrcScanner::skip_deleted_stripes(orc::Reader* reader, std::vector<DiskRange>* stripes) {
    if (stripes->empty() || _skip_rows_ctx == nullptr || !_skip_rows_ctx->has_skip_rows()) {
        return;
    }
    const auto* scan_range = _scanner_ctx->scan_range;
    const uint64_t scan_start = scan_range->offset;
    const uint64_t scan_end = scan_range->length + scan_start;
    std::unordered_set<int64_t> deleted_offsets;
    // deletes are keyed by file-level row numbers
    uint64_t first_row = 0;
    for (uint64_t idx = 0; idx < reader->getNumberOfStripes(); idx++) {
        const auto& stripe = reader->getStripeInOrcFormat(idx);
        const uint64_t num_rows = stripe.numberofrows();
        if (stripe.offset() >= scan_start && stripe.offset() < scan_end && num_rows > 0 &&
            _skip_rows_ctx->deletion_bitmap->get_range_cardinality(first_row, first_row + num_rows) == num_rows) {
            _deleted_stripes.insert(idx);
            deleted_offsets.insert(stripe.offset());
        }
        first_row += num_rows;
    }
    if (deleted_offsets.empty()) {
        return;
    }
    std::erase_if(*stripes, [&](const DiskRange& range) { return deleted_offsets.contains(range.offset()); });
    _app_stats.deleted_stripes_skipped += deleted_offsets.size();
}

// we need to start tiny stripe optimization if all stripe's size smaller than config::orc_tiny_stripe_threshold_size
static bool all_tiny_stripes(const std::vector<DiskRange>& stripes) {
    for (const DiskRange& disk_range : stripes) {
        if (disk_range.length() > config::orc_tiny_stripe_threshold_size) {
            return false;
        }
    }
    return true;
}

Status HdfsOrcScanner::build_io_ranges(ORCHdfsFileStream* file_stream, const std::vector<DiskRange>& stripes,
                                       bool tiny_stripe_read) {
    if (tiny_stripe_read) {
        std::vector<SharedBufferedInputStream::IORange> io_ranges{};
        std::vector<DiskRange> merged_disk_ranges{};
        DiskRangeHelper::merge_adjacent_disk_ranges(stripes, config::io_coalesce_read_max_distance_size,
                                                    config::orc_tiny_stripe_threshold_size, merged_disk_ranges);
        io_ranges.reserve(merged_disk_ranges.size());
        for (const auto& disk_range : merged_disk_ranges) {
            io_ranges.emplace_back(disk_range.offset(), disk_range.length());
        }
        for (const auto& it : io_ranges) {
            _app_stats.orc_total_tiny_stripe_size += it.size;
        }
        RETURN_IF_ERROR(file_stream->setIORanges(io_ranges));
    }
    return Status::OK();
}

Status HdfsOrcScanner::resolve_columns(orc::Reader* reader) {
    // An Iceberg ORC file with field ids is resolved by id: its columns are named by their current Iceberg names
    // and mapped by position, so a renamed column still reads its data.
    // An Iceberg ORC file without field ids is matched by name; a column renamed after the file was written is found
    // under the older name the table's name mapping keeps for it. Its subfields are still matched by name.
    _iceberg_column_names.clear();
    _iceberg_column_names_by_id = false;
    const TIcebergSchema* lake_schema = _scanner_ctx->format_scan_context.lake_schema;
    if (lake_schema != nullptr) {
        if (auto names = OrcMappingFactory::iceberg_column_names(reader->getType(), *lake_schema)) {
            _iceberg_column_names = std::move(*names);
            _iceberg_column_names_by_id = true;
        } else if (auto mapped = OrcMappingFactory::iceberg_mapped_column_names(
                           reader->getType(), *lake_schema, _scanner_ctx->format_scan_context.options.case_sensitive)) {
            _iceberg_column_names = std::move(*mapped);
        }
    }
    std::unordered_set<std::string> known_column_names;
    OrcChunkReader::build_column_name_set(&known_column_names, column_names(), reader->getType(),
                                          _scanner_ctx->format_scan_context.options.case_sensitive,
                                          use_orc_column_names());
    RETURN_IF_ERROR(_scanner_ctx->format_scan_context.update_materialized_columns(known_column_names));
    ASSIGN_OR_RETURN(auto skip, _scanner_ctx->format_scan_context.should_skip_by_evaluating_not_existed_slots());
    if (skip) {
        LOG(INFO) << "HdfsOrcScanner: do_open. skip file for non existed slot conjuncts.";
        _should_skip_file = true;
        return Status::OK();
    }

    _row_position_slot = nullptr;
    for (const auto* slot : _scanner_ctx->format_scan_context.reserved_field_slots) {
        if (slot->col_name() == formats::kIcebergRowPositionColumnName) {
            _row_position_slot = slot;
            // the scanner fills _pos itself, so it also evaluates the single-slot conjuncts on it
            auto it = _scanner_ctx->format_scan_context.conjuncts.by_slot.find(slot->id());
            if (it != _scanner_ctx->format_scan_context.conjuncts.by_slot.end()) {
                _eval_conjunct_ctxs_by_materialized_slot.emplace(it->first, it->second);
            }
        }
    }

    int src_slot_index = 0;
    for (const auto& column : _scanner_ctx->format_scan_context.materialized_columns) {
        auto col_name = Utils::format_name(column.name(), _scanner_ctx->format_scan_context.options.case_sensitive);
        if (known_column_names.find(col_name) == known_column_names.end()) continue;
        bool is_lazy_slot = _scanner_ctx->format_scan_context.is_lazy_materialization_slot(column.slot_id());
        if (is_lazy_slot) {
            _lazy_load_ctx.lazy_load_slots.emplace_back(column.slot_desc);
            _lazy_load_ctx.lazy_load_indices.emplace_back(src_slot_index);
            // reserve room for later set in `OrcChunkReader`
            _lazy_load_ctx.lazy_load_orc_positions.emplace_back(0);
        } else {
            _lazy_load_ctx.active_load_slots.emplace_back(column.slot_desc);
            _lazy_load_ctx.active_load_indices.emplace_back(src_slot_index);
            // reserve room for later set in `OrcChunkReader`
            _lazy_load_ctx.active_load_orc_positions.emplace_back(0);
        }

        // put materialized columns' conjunctions into _eval_conjunct_ctxs_by_materialized_slot
        // for example, partition column's conjunctions will not put into _eval_conjunct_ctxs_by_materialized_slot
        {
            auto it = _scanner_ctx->format_scan_context.conjuncts.by_slot.find(column.slot_id());
            if (it != _scanner_ctx->format_scan_context.conjuncts.by_slot.end()) {
                _eval_conjunct_ctxs_by_materialized_slot.emplace(it->first, it->second);
            }
        }

        _src_slot_descriptors.emplace_back(column.slot_desc);
        src_slot_index++;
    }
    return Status::OK();
}

Status HdfsOrcScanner::build_split_tasks(orc::Reader* reader, const std::vector<DiskRange>& stripes) {
    // we can split task if we enable split tasks feature and have >= 2 stripes.
    // but if we have splitted tasks before, we don't want to split again, to avoid infinite loop.
    bool enable_split_tasks = (_scanner_ctx->format_scan_context.options.enable_split_tasks && stripes.size() >= 2) &&
                              (_scanner_ctx->format_scan_context.split_context == nullptr);
    if (!enable_split_tasks) return Status::OK();

    auto footer = std::make_shared<std::string>(reader->getSerializedFileTail());
    for (const auto& info : stripes) {
        auto ctx = std::make_unique<SplitContext>();
        ctx->footer = footer;
        ctx->skip_rows_ctx = _skip_rows_ctx;
        ctx->start_offset = info.offset();
        ctx->end_offset = info.offset() + info.length();
        _scanner_ctx->format_scan_context.split.split_tasks.emplace_back(std::move(ctx));
    }
    _scanner_ctx->format_scan_context.merge_split_tasks();
    // if only one split task, clear it, no need to do split work.
    if (_scanner_ctx->format_scan_context.split.split_tasks.size() <= 1) {
        _scanner_ctx->format_scan_context.split.split_tasks.clear();
    }
    VLOG_OPERATOR << "HdfsOrcScanner: do_open. split task for " << _file->filename()
                  << ", split_tasks.size = " << _scanner_ctx->format_scan_context.split.split_tasks.size();

    return Status::OK();
}

Status HdfsOrcScanner::do_open(RuntimeState* runtime_state) {
    // create wrapped input stream.
    RETURN_IF_ERROR(open_random_access_file());
    if (_input_stream == nullptr) {
        ASSIGN_OR_RETURN(const int64_t file_size, _file->get_size());
        _input_stream =
                std::make_unique<ORCHdfsFileStream>(_file.get(), file_size, _shared_buffered_input_stream.get());
        _input_stream->set_lazy_column_coalesce_counter(_scanner_ctx->format_scan_context.lazy_column_coalesce_counter);
        _input_stream->set_app_stats(&_app_stats);
    }
    ORCHdfsFileStream* orc_hdfs_file_stream = _input_stream.get();

    // create orc reader on this input stream.
    SCOPED_RAW_TIMER(&_app_stats.reader_init_ns);
    std::unique_ptr<orc::Reader> reader;
    try {
        errno = 0;
        orc::ReaderOptions options;
        options.setMemoryPool(*getOrcMemoryPool());
        if (_scanner_ctx->format_scan_context.split_context != nullptr) {
            auto* split_context = down_cast<const SplitContext*>(_scanner_ctx->format_scan_context.split_context);
            options.setSerializedFileTail(*(split_context->footer.get()));
        }
        reader = orc::createReader(std::move(_input_stream), options);
    } catch (std::exception& e) {
        bool is_not_found = (errno == ENOENT);
        auto s = strings::Substitute("HdfsOrcScanner::do_open failed. reason = $0", e.what());
        LOG(WARNING) << s;
        if (is_not_found || s.find("404") != std::string::npos) {
            return Status::RemoteFileNotFound(s);
        }
        return Status::InternalError(s);
    }

    // select stripes to read and resolve columns aganist this orc file.
    std::vector<DiskRange> stripes;
    RETURN_IF_ERROR(build_stripes(reader.get(), &stripes));
    // resolved before the deletes are loaded: a conjunct on a column the file lacks may skip the whole file
    RETURN_IF_ERROR(resolve_columns(reader.get()));
    if (_should_skip_file) {
        return Status::OK();
    }
    // a split task reuses the deletes of the task that split the file; the others build them before splitting,
    // unless they read no stripe
    if (_scanner_ctx->format_scan_context.split_context != nullptr) {
        auto* split_context = down_cast<const SplitContext*>(_scanner_ctx->format_scan_context.split_context);
        _skip_rows_ctx = split_context->skip_rows_ctx;
    } else if (!stripes.empty()) {
        RETURN_IF_ERROR(build_iceberg_delete_builder());
        RETURN_IF_ERROR(build_paimon_delete_file_builder());
    }
    const bool tiny_stripe_read = all_tiny_stripes(stripes);
    if (!stripes.empty()) {
        skip_deleted_stripes(reader.get(), &stripes);
        if (stripes.empty()) {
            // every stripe of this scan range is deleted
            _should_skip_file = true;
            return Status::OK();
        }
    }
    RETURN_IF_ERROR(build_split_tasks(reader.get(), stripes));
    if (_scanner_ctx->format_scan_context.split.split_tasks.size() > 0) {
        _scanner_ctx->format_scan_context.split.has_split_tasks = true;
        _should_skip_file = true;
        return Status::OK();
    }

    RETURN_IF_ERROR(build_io_ranges(orc_hdfs_file_stream, stripes, tiny_stripe_read));

    // create orc chunk reader .
    _orc_reader = std::make_unique<OrcChunkReader>(runtime_state->chunk_size(), _src_slot_descriptors);
    _orc_row_reader_filter = std::make_shared<OrcRowReaderFilter>(*_scanner_ctx, _orc_reader.get());
    _orc_row_reader_filter->_deleted_stripes = &_deleted_stripes;
    _orc_reader->disable_broker_load_mode();
    _orc_reader->set_row_reader_filter(_orc_row_reader_filter);
    _orc_reader->set_read_chunk_size(runtime_state->chunk_size());
    _orc_reader->set_runtime_state(runtime_state);
    _orc_reader->set_current_file_name(_file->filename());
    RETURN_IF_ERROR(_orc_reader->set_timezone(_scanner_ctx->format_scan_context.timezone));
    _orc_reader->set_hive_column_names(column_names());
    _orc_reader->set_case_sensitive(_scanner_ctx->format_scan_context.options.case_sensitive);
    _orc_reader->set_use_orc_column_names(use_orc_column_names());
    if (_iceberg_column_names_by_id) {
        _orc_reader->set_iceberg_schema(_scanner_ctx->format_scan_context.lake_schema);
    }
    // for hive table, we set this flag
    _orc_reader->set_invalid_as_null(true);
    if (config::enable_orc_late_materialization && _lazy_load_ctx.lazy_load_slots.size() != 0 &&
        _lazy_load_ctx.active_load_slots.size() != 0) {
        _orc_reader->set_lazy_load_context(&_lazy_load_ctx);
    }

    std::vector<Expr*> conjuncts{};
    if (_use_orc_sargs) {
        for (const auto& it : _scanner_ctx->format_scan_context.conjunct_ctxs_by_slot) {
            for (const auto& it2 : it.second) {
                conjuncts.push_back(it2->root());
            }
        }
        // also fold multi-slot predicates into the search argument; ORC can use them
        // for stripe-level skipping even though the post-read pass in get_next() is
        // still needed for correctness.
        for (const auto& it : _scanner_ctx->format_scan_context.conjuncts.scanner_ctxs) {
            conjuncts.push_back(it->root());
        }
    }
    const OrcPredicates orc_predicates{&conjuncts, _scanner_ctx->runtime_filter_collector};
    RETURN_IF_ERROR(_orc_reader->init(std::move(reader), &orc_predicates));
    return Status::OK();
}

void HdfsOrcScanner::do_close(RuntimeState* runtime_state) noexcept {
    _orc_reader.reset(nullptr);
}

Status HdfsOrcScanner::do_get_next(RuntimeState* runtime_state, ChunkPtr* chunk) {
    CHECK(chunk != nullptr);
    if (_should_skip_file) {
        return Status::EndOfFile("");
    }

    size_t rows_read = 0;

    if (_scanner_ctx->format_scan_context.options.use_count_opt) {
        ASSIGN_OR_RETURN(rows_read, _do_get_next_count(chunk));
    } else {
        ASSIGN_OR_RETURN(rows_read, _do_get_next(chunk));
    }

    _scanner_ctx->format_scan_context.append_or_update_partition_column_to_chunk(chunk, rows_read);
    _scanner_ctx->format_scan_context.append_or_update_extended_column_to_chunk(chunk, rows_read);

    DCHECK_EQ(rows_read, chunk->get()->num_rows());

    // Evaluate multi-slot predicates (e.g. "a + b > 5") after all columns —
    // including partition and extended columns — are present in the chunk.
    // ORC already folded these into search arguments during do_open() for
    // stripe-level skipping, but that is an approximate optimisation only; this
    // row-level pass is still required for correctness.
    if (rows_read > 0 && !_scanner_ctx->format_scan_context.conjuncts.scanner_ctxs.empty()) {
        SCOPED_RAW_TIMER(&_app_stats.expr_filter_ns);
        RETURN_IF_ERROR(ChunkPredicateEvaluator::eval_conjuncts(
                _scanner_ctx->format_scan_context.conjuncts.scanner_ctxs, chunk->get()));
        rows_read = (*chunk)->num_rows();
    }

    return Status::OK();
}

StatusOr<size_t> HdfsOrcScanner::_do_get_next_count(ChunkPtr* chunk) {
    size_t read_num_values = 0;
    Status st = Status::OK();
    while (true) {
        {
            SCOPED_RAW_TIMER(&_app_stats.column_read_ns);
            orc::RowReader::ReadPosition position;
            st = _orc_reader->read_next(&position);
            if (!st.ok()) {
                break;
            }
        }
        read_num_values += _orc_reader->get_cvb_size();
        if (_skip_rows_ctx != nullptr && _skip_rows_ctx->has_skip_rows()) {
            read_num_values -= _orc_reader->get_row_delete_number(_skip_rows_ctx);
        }
    }

    if (!st.is_end_of_file()) return st;
    if (read_num_values == 0) return Status::EndOfFile("No more rows to read");
    _scanner_ctx->format_scan_context.append_or_update_count_column_to_chunk(chunk, 1, read_num_values);
    return 1;
}

StatusOr<size_t> HdfsOrcScanner::_do_get_next(ChunkPtr* chunk) {
    ChunkPtr& ck = *chunk;
    // this infinite for loop is for retry.
    while (true) {
        orc::RowReader::ReadPosition position;
        size_t read_num_values = 0;
        bool has_used_dict_filter = false;
        MutableColumnPtr row_delete_filter = BooleanColumn::create();
        MutableColumnPtr row_positions;
        {
            SCOPED_RAW_TIMER(&_app_stats.column_read_ns);
            RETURN_IF_ERROR(_orc_reader->read_next(&position));
            {
                SCOPED_RAW_TIMER(&_app_stats.build_rowid_filter_ns);
                ASSIGN_OR_RETURN(auto status, _orc_reader->get_row_delete_filter(_skip_rows_ctx));
                row_delete_filter = std::move(status);
            }
            // read num values is how many rows actually read before doing dict filtering.
            read_num_values = position.num_values;
            _app_stats.physical_rows_read += read_num_values;
            if (_skip_rows_ctx != nullptr && _skip_rows_ctx->has_skip_rows()) {
                const auto& kept = down_cast<const BooleanColumn*>(row_delete_filter.get())->get_data();
                _app_stats.logical_rows_read += SIMD::count_nonzero(kept);
            } else {
                _app_stats.logical_rows_read += read_num_values;
            }
            if (_row_position_slot != nullptr) {
                row_positions =
                        ColumnHelper::create_column(_row_position_slot->type(), _row_position_slot->is_nullable());
                int64_t first_row = _orc_reader->current_row_number();
                for (size_t i = 0; i < read_num_values; i++) {
                    row_positions->append_datum(Datum(static_cast<int64_t>(first_row + i)));
                }
            }
            RETURN_IF_ERROR(_orc_reader->apply_dict_filter_eval_cache(_orc_row_reader_filter->_dict_filter_eval_cache,
                                                                      &_dict_filter));
            if (_orc_reader->get_cvb_size() != read_num_values) {
                has_used_dict_filter = true;
                row_delete_filter->filter(_dict_filter);
                if (row_positions != nullptr) {
                    row_positions->filter(_dict_filter);
                }
            }
        }

        size_t rows_read = 0;
        size_t origin_rows_read = 0;
        if (_orc_reader->get_cvb_size() != 0) {
            rows_read = _orc_reader->get_cvb_size();
            origin_rows_read = rows_read;
            {
                StatusOr<ChunkPtr> ret;
                SCOPED_RAW_TIMER(&_app_stats.column_convert_ns);
                if (!_orc_reader->has_lazy_load_context()) {
                    ret = _orc_reader->get_chunk();
                } else {
                    ret = _orc_reader->get_active_chunk();
                }
                RETURN_IF_ERROR(ret);
                *chunk = std::move(ret.value());
            }
            if (row_positions != nullptr) {
                ck->append_column(std::move(row_positions), _row_position_slot->id());
            }

            // we need to append none existed column before do eval, just for count(*) optimization
            RETURN_IF_ERROR(
                    _scanner_ctx->format_scan_context.append_or_update_not_existed_columns_to_chunk(chunk, rows_read));

            // do stats before we filter rows which does not match.
            _app_stats.raw_rows_read += rows_read;
            _chunk_filter.assign(rows_read, 1);
            {
                SCOPED_RAW_TIMER(&_app_stats.expr_filter_ns);
                for (auto& it : _eval_conjunct_ctxs_by_materialized_slot) {
                    // do evaluation.
                    if (_orc_row_reader_filter->is_slot_evaluated(it.first)) {
                        continue;
                    }
                    ASSIGN_OR_RETURN(rows_read, ChunkPredicateEvaluator::eval_conjuncts_into_filter(it.second, ck.get(),
                                                                                                    &_chunk_filter));
                    if (rows_read == 0) {
                        // If rows_read = 0, we need to set chunk size = 0 and bypass filter chunk directly
                        ck->set_num_rows(0);
                        break;
                    }
                }
            }

            if (rows_read != 0) {
                ColumnHelper::merge_two_filters(std::move(row_delete_filter), &_chunk_filter, nullptr);
                rows_read = SIMD::count_nonzero(_chunk_filter);
                if (rows_read == 0) {
                    // If rows_read = 0, we need to set chunk size = 0 and bypass filter chunk directly
                    ck->set_num_rows(0);
                }
            }

            if (rows_read != 0 && rows_read != ck->num_rows()) {
                ck->filter(_chunk_filter);
            }
            if (_scanner_ctx->format_scan_context.has_count_column()) {
                _scanner_ctx->format_scan_context.append_or_update_count_column_to_chunk(chunk, rows_read, 1);
            }
        }

        if (!_orc_reader->has_lazy_load_context()) {
            return rows_read;
        }

        // if has lazy load fields, skip it if chunk_size == 0
        bool require_load_lazy_columns = rows_read > 0;
        if (require_load_lazy_columns) {
            // still need to load lazy column
            _scanner_ctx->format_scan_context.lazy_column_coalesce_counter->fetch_add(1, std::memory_order_relaxed);
        } else {
            // dont need to load lazy column
            _scanner_ctx->format_scan_context.lazy_column_coalesce_counter->fetch_sub(1, std::memory_order_relaxed);
            _app_stats.late_materialize_skip_rows += origin_rows_read;
            continue;
        }

        {
            SCOPED_RAW_TIMER(&_app_stats.column_read_ns);
            RETURN_IF_ERROR(_orc_reader->lazy_seek_to(position.row_in_stripe));
            RETURN_IF_ERROR(_orc_reader->lazy_read_next(read_num_values));
        }
        {
            SCOPED_RAW_TIMER(&_app_stats.column_convert_ns);
            if (has_used_dict_filter) {
                _orc_reader->lazy_filter_on_cvb(&_dict_filter);
            }
            _orc_reader->lazy_filter_on_cvb(&_chunk_filter);
            StatusOr<ChunkPtr> ret = _orc_reader->get_lazy_chunk();
            RETURN_IF_ERROR(ret);
            Chunk& ret_ck = *(ret.value());
            ck->merge(std::move(ret_ck));
        }
        return rows_read;
    }
    return Status::InternalError("Unreachable code");
}

Status HdfsOrcScanner::do_init(RuntimeState* runtime_state, const HdfsScannerContext& scanner_ctx) {
    _should_skip_file = false;
    _use_orc_sargs = true;
    return Status::OK();
}

void HdfsOrcScanner::do_update_counter(HdfsScannerProfile* profile) {
    const std::string orcProfileSectionPrefix = "ORC";
    RuntimeProfile* root_profile = profile->runtime_profile;
    ADD_COUNTER(root_profile, orcProfileSectionPrefix, TUnit::NONE);
    // the deletes are built only by the task that splits the file, not by its split tasks
    do_update_iceberg_v2_counter(root_profile, orcProfileSectionPrefix);
    // deleted stripes are dropped by the task that splits the file, before splitting
    RuntimeProfile::Counter* deleted_stripes_skipped_counter = root_profile->add_child_counter(
            "DeletedStripesSkipped", TUnit::UNIT, RuntimeProfile::Counter::create_strategy(TCounterAggregateType::SUM),
            orcProfileSectionPrefix);
    COUNTER_UPDATE(deleted_stripes_skipped_counter, _app_stats.deleted_stripes_skipped);
    // if we have split tasks, we don't need to update counter
    // and we will update those counters in sub io tasks.
    if (has_split_tasks()) {
        return;
    }

    RuntimeProfile::Counter* total_stripe_size_counter = root_profile->add_child_counter(
            "TotalStripeSize", TUnit::BYTES, RuntimeProfile::Counter::create_strategy(TCounterAggregateType::SUM),
            orcProfileSectionPrefix);
    RuntimeProfile::Counter* total_stripe_number_counter = root_profile->add_child_counter(
            "TotalStripeNumber", TUnit::UNIT, RuntimeProfile::Counter::create_strategy(TCounterAggregateType::SUM),
            orcProfileSectionPrefix);
    RuntimeProfile::Counter* total_tiny_stripe_size_counter = root_profile->add_child_counter(
            "TotalTinyStripeSize", TUnit::BYTES, RuntimeProfile::Counter::create_strategy(TCounterAggregateType::SUM),
            orcProfileSectionPrefix);

    size_t total_stripe_size = 0;
    for (const auto& v : _app_stats.orc_stripe_sizes) {
        total_stripe_size += v;
    }
    COUNTER_UPDATE(total_stripe_size_counter, total_stripe_size);
    COUNTER_UPDATE(total_stripe_number_counter, _app_stats.orc_stripe_sizes.size());

    COUNTER_UPDATE(total_tiny_stripe_size_counter, _app_stats.orc_total_tiny_stripe_size);

    RuntimeProfile::Counter* stripe_active_lazy_coalesce_together_counter = root_profile->add_child_counter(
            "StripeActiveLazyColumnIOCoalesceTogether", TUnit::UNIT,
            RuntimeProfile::Counter::create_strategy(TCounterAggregateType::SUM), orcProfileSectionPrefix);
    RuntimeProfile::Counter* stripe_active_lazy_coalesce_seperately_counter = root_profile->add_child_counter(
            "StripeActiveLazyColumnIOCoalesceSeperately", TUnit::UNIT,
            RuntimeProfile::Counter::create_strategy(TCounterAggregateType::SUM), orcProfileSectionPrefix);
    COUNTER_UPDATE(stripe_active_lazy_coalesce_together_counter, _app_stats.active_lazy_coalesce_together);
    COUNTER_UPDATE(stripe_active_lazy_coalesce_seperately_counter, _app_stats.active_lazy_coalesce_seperately);

    if (_orc_reader != nullptr) {
        // _orc_reader is nullptr for split task
        root_profile->add_info_string("ORCSearchArgument: ", _orc_reader->get_search_argument_string());
    }
}

} // namespace starrocks
