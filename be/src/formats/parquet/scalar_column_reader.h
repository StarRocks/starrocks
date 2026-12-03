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

#pragma once

#include "column/global_dict/types.h"
#include "common/util/thrift_util.h"
#include "formats/parquet/column_converter.h"
#include "formats/parquet/column_reader.h"
#include "formats/parquet/stored_column_reader.h"
#include "formats/parquet/utils.h"

namespace starrocks::parquet {

class FixedValueColumnReader final : public ColumnReader {
public:
    explicit FixedValueColumnReader(Datum fixed_value) : ColumnReader(nullptr), _fixed_value(std::move(fixed_value)) {}

    ~FixedValueColumnReader() override = default;

    Status prepare() override { return Status::OK(); }

    void get_levels(level_t** def_levels, level_t** rep_levels, size_t* num_levels) override {}

    void set_need_parse_levels(bool need_parse_levels) override {}

    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override {}

    void select_offset_index(const SparseRange<uint64_t>& range, const uint64_t rg_first_row) override {}

    Status read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) override;

    StatusOr<bool> row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                             CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                             const uint64_t rg_num_rows) const override;

    StatusOr<bool> page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                              SparseRange<uint64_t>* row_ranges, CompoundNodeType pred_relation,
                                              const uint64_t rg_first_row, const uint64_t rg_num_rows) override;

    StatusOr<bool> row_group_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                          CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                          const uint64_t rg_num_rows) const override {
        //row_group_zone_map_filter should always be effective, bloom filter is not neccessary.
        return Status::NotSupported("Not implemented");
    }

private:
    const Datum _fixed_value;
};

class RawColumnReader : public ColumnReader {
public:
    static const int32_t SBBF_HEADER_SIZE_ESTIMATE = 20;
    explicit RawColumnReader(const ParquetField* parquet_field, const tparquet::ColumnChunk* column_chunk_metadata,
                             const ColumnReaderOptions& opts)
            : ColumnReader(parquet_field), _opts(opts), _chunk_metadata(column_chunk_metadata) {}
    explicit RawColumnReader(const RawColumnReader& reader)
            : ColumnReader(reader.get_column_parquet_field()),
              _opts(reader._opts),
              _chunk_metadata(reader._chunk_metadata) {}
    ~RawColumnReader() override = default;

    LegacyCalendar legacy_calendar() const {
        return _opts.file_meta_data != nullptr ? _opts.file_meta_data->legacy_calendar() : LegacyCalendar{};
    }

    Status prepare() override {
        return StoredColumnReader::create(_opts, get_column_parquet_field(), get_chunk_metadata(), &_reader);
    }

    void get_levels(level_t** def_levels, level_t** rep_levels, size_t* num_levels) override {
        _reader->get_levels(def_levels, rep_levels, num_levels);
    }

    void set_need_parse_levels(bool need_parse_levels) override { _reader->set_need_parse_levels(need_parse_levels); }

    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override;

    const tparquet::ColumnChunk* get_chunk_metadata() const override { return _chunk_metadata; }

    StatusOr<tparquet::OffsetIndex*> get_offset_index(const uint64_t rg_first_row) override {
        if (_offset_index_ctx == nullptr) {
            // Build the context aside and publish it only after the offset index has been read and parsed.
            // Page index filtering is optional, so callers swallow a failure here; a context published
            // before a failed read would leave an empty OffsetIndex behind, and the next caller would index
            // its page_locations with the page count of the ColumnIndex.
            auto ctx = std::make_unique<ColumnOffsetIndexCtx>();
            ctx->rg_first_row = rg_first_row;
            int64_t offset_index_offset = get_chunk_metadata()->offset_index_offset;
            uint32_t offset_index_length = get_chunk_metadata()->offset_index_length;
            std::vector<uint8_t> offset_index_data;
            offset_index_data.resize(offset_index_length);
            RETURN_IF_ERROR(
                    _opts.file->read_at_fully(offset_index_offset, offset_index_data.data(), offset_index_length));

            // PME encrypts the offset index as its own module, so on an encrypted file these bytes
            // are ciphertext and have to be decrypted under that module's AAD before the thrift
            // parser sees them.
            if (_opts.file_meta_data != nullptr && _opts.file_meta_data->is_encrypted()) {
                std::string plaintext;
                RETURN_IF_ERROR(
                        decrypt_metadata_module(*_opts.file_meta_data, _opts.parquet_encryption_info,
                                                kPmeModuleOffsetIndex, _opts.row_group_ordinal,
                                                static_cast<int16_t>(get_column_parquet_field()->physical_column_index),
                                                offset_index_data.data(), offset_index_length, &plaintext));
                auto plaintext_len = static_cast<uint32_t>(plaintext.size());
                RETURN_IF_ERROR(deserialize_thrift_msg(reinterpret_cast<const uint8_t*>(plaintext.data()),
                                                       &plaintext_len, TProtocolType::COMPACT, &ctx->offset_index));
            } else {
                RETURN_IF_ERROR(deserialize_thrift_msg(offset_index_data.data(), &offset_index_length,
                                                       TProtocolType::COMPACT, &ctx->offset_index));
            }
            _offset_index_ctx = std::move(ctx);
        }
        return &_offset_index_ctx->offset_index;
    }

    void select_offset_index(const SparseRange<uint64_t>& range, const uint64_t rg_first_row) override;

    // Returns true if all of the data pages in the column chunk are dict encoded
    bool column_all_pages_dict_encoded() const;

private:
    Status _init_column_bloom_filter(int32_t offset, int32_t length, BloomFilter& bloom_filter) const;
    // PME bloom filters are two separately encrypted modules; see the definition.
    Status _init_encrypted_column_bloom_filter(int offset, BloomFilter& bloom_filter) const;
    char _bloom_filter_has_null_byte() const;

protected:
    StatusOr<bool> _row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                              CompoundNodeType pred_relation, const TypeDescriptor& col_type,
                                              uint64_t rg_first_row, uint64_t rg_num_rows) const;

    StatusOr<bool> _page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                               SparseRange<uint64_t>* row_ranges, CompoundNodeType pred_relation,
                                               const TypeDescriptor& col_type, const uint64_t rg_first_row,
                                               const uint64_t rg_num_rows);

    StatusOr<bool> _row_group_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                           CompoundNodeType pred_relation, const TypeDescriptor& col_type,
                                           const uint64_t rg_first_row, const uint64_t rg_num_rows) const;

    // ── Physical ↔ Logical column swap machinery ──
    //
    // Convention: after read_range(), a slot holds a PHYSICAL column
    // (_code_column / _raw_string_column / _tmp_intermediate_column).
    // The caller's original LOGICAL destination is parked in _logical_dst.
    //
    // finalize_lazy_state() converts PHYSICAL → LOGICAL.
    // fill_dst_column() consumes the PHYSICAL column and restores _logical_dst.
    //
    // If fill_dst_column() is skipped (e.g. the range was filtered out),
    // _restore_physical_column() at the top of the next read_range() detects
    // the leftover via _is_physical_column() and restores _logical_dst.

    // If `column` is a PHYSICAL column owned by this reader, a previous fill
    // was skipped.  Restore the slot to _logical_dst so the reader can install
    // a fresh PHYSICAL column for the next range.
    Status _restore_physical_column(ColumnPtr& column);
    // Whether `column` is a PHYSICAL column owned by this reader
    // (dict codes, intermediate, or raw strings — not yet LOGICAL).
    virtual bool _is_physical_column(const ColumnPtr& column) const { return false; }

    const ColumnReaderOptions& _opts;

    std::unique_ptr<StoredColumnReader> _reader;

    const tparquet::ColumnChunk* _chunk_metadata = nullptr;
    std::unique_ptr<ColumnOffsetIndexCtx> _offset_index_ctx;
    // Set when the OffsetIndex disagrees with the ColumnIndex on the page count. Either may be the broken
    // one, so the OffsetIndex is not trusted for indexed reading either: StoredColumnReaderWithIndex stops
    // after the pages it lists, and a truncated index would drop the remaining pages.
    bool _offset_index_unusable = false;

    // LOGICAL column saved when a PHYSICAL column is swapped into the slot
    // during read_range().  Restored by _restore_physical_column() or at
    // the end of a successful fill_dst_column().
    ColumnPtr _logical_dst = nullptr;
};

class ScalarColumnReader final : public RawColumnReader {
public:
    explicit ScalarColumnReader(const ParquetField* parquet_field, const tparquet::ColumnChunk* column_chunk_metadata,
                                const TypeDescriptor* col_type, const ColumnReaderOptions& opts)
            : RawColumnReader(parquet_field, column_chunk_metadata, opts), _col_type(col_type) {}
    ~ScalarColumnReader() override = default;

    Status prepare() override {
        RETURN_IF_ERROR(ColumnConverterFactory::create_converter(*get_column_parquet_field(), *_col_type,
                                                                 _opts.timezone, &_converter, legacy_calendar()));
        // Adaptive lazy dict-decode (_can_lazy_dict_decode) is disabled when a
        // converter exists, because the automatic decode-on-first-touch path
        // would materialise values directly into dst, bypassing conversion.
        //
        // Dict-filter forced dict-code reads (via _dict_filter_ctx) are NOT
        // affected: finalize_lazy_state() / fill_dst_column() perform a
        // two-step decode → intermediate → convert, so dict-code + converter
        // pairs work correctly for filter-only scenarios.
        if (_can_lazy_dict_decode && _converter->need_convert) {
            _can_lazy_dict_decode = false;
        }
        return RawColumnReader::prepare();
    }

    Status read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) override;

    bool try_to_use_dict_filter(ExprContext* ctx, bool is_decode_needed, const SlotId slotId,
                                const std::vector<std::string>& sub_field_path, const size_t& layer) override;

    Status rewrite_conjunct_ctxs_to_predicate(bool* is_group_filtered, const std::vector<std::string>& sub_field_path,
                                              const size_t& layer) override {
        DCHECK_EQ(sub_field_path.size(), layer);
        // Supply the converter so raw dict bytes (e.g. UUID) are converted to their logical string
        // form before conjuncts are evaluated. _converter is always valid here because prepare()
        // is guaranteed to run before rewrite_conjunct_ctxs_to_predicate().
        _dict_filter_ctx->dict_value_converter = _converter.get();
        return _dict_filter_ctx->rewrite_conjunct_ctxs_to_predicate(_reader.get(), is_group_filtered);
    }

    void set_can_lazy_decode(bool can_lazy_decode) override {
        _can_lazy_convert = can_lazy_decode;
        // _converter may not be initialized yet (called before prepare()), so we cannot check
        // need_convert here. The check is deferred to prepare() which always runs after this call.
        _can_lazy_dict_decode = can_lazy_decode && _col_type->is_string_type() && column_all_pages_dict_encoded();
    }

    Status filter_dict_column(ColumnPtr& column, Filter* filter, const std::vector<std::string>& sub_field_path,
                              const size_t& layer) override {
        DCHECK_EQ(sub_field_path.size(), layer);
        return _dict_filter_ctx->predicate->evaluate_and(column.get(), filter->data());
    }

    Status fill_dst_column(ColumnPtr& dst, ColumnPtr& src) override;

    Status finalize_lazy_state(ColumnPtr& col) override;

    StatusOr<bool> row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                             CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                             const uint64_t rg_num_rows) const override {
        return _row_group_zone_map_filter(predicates, pred_relation, *_col_type, rg_first_row, rg_num_rows);
    }

    StatusOr<bool> page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                              SparseRange<uint64_t>* row_ranges, CompoundNodeType pred_relation,
                                              const uint64_t rg_first_row, const uint64_t rg_num_rows) override {
        return _page_index_zone_map_filter(predicates, row_ranges, pred_relation, *_col_type, rg_first_row,
                                           rg_num_rows);
    }

    StatusOr<bool> row_group_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                          CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                          const uint64_t rg_num_rows) const override {
        return _row_group_bloom_filter(predicates, pred_relation, *_col_type, rg_first_row, rg_num_rows);
    }

    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override;

private:
    template <bool LAZY_DICT_DECODE, bool LAZY_CONVERT>
    Status _read_range_impl(const Range<uint64_t>& range, const Filter* filter, ColumnContentType content_type,
                            ColumnPtr& dst);

    template <bool LAZY_DICT_DECODE, bool LAZY_CONVERT>
    Status _fill_dst_column_impl(ColumnPtr& dst, ColumnPtr& src);

    Status _dict_decode(ColumnPtr& dst, ColumnPtr& src);

    bool _is_dict_code_column(const ColumnPtr& column) const;
    bool _is_intermediate_column(const ColumnPtr& column) const;
    bool _is_physical_column(const ColumnPtr& column) const override {
        return _is_dict_code_column(column) || _is_intermediate_column(column);
    }

    std::unique_ptr<ColumnConverter> _converter;

    std::unique_ptr<ColumnDictFilterContext> _dict_filter_ctx;
    const TypeDescriptor* _col_type = nullptr;

    bool _can_lazy_dict_decode = false;
    bool _can_lazy_convert = false;
    static constexpr double FILTER_RATIO = 0.2;
    // PHYSICAL columns used during lazy-decode / lazy-convert paths.
    // _code_column stores Parquet dict codes (Int32); _tmp_intermediate_column
    // stores decoded-but-unconverted raw values.  At most one is installed
    // in the caller slot at any time — dispatch is by col.get() pointer identity.
    ColumnPtr _code_column = nullptr;
    ColumnPtr _tmp_intermediate_column = nullptr;
};

class LowCardColumnReader final : public RawColumnReader {
public:
    explicit LowCardColumnReader(const RawColumnReader& reader, const GlobalDictMap* dict, SlotId slot_id)
            : RawColumnReader(reader), _dict(dict), _slot_id(slot_id) {}

    Status read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) override;

    bool try_to_use_dict_filter(ExprContext* ctx, bool is_decode_needed, const SlotId slotId,
                                const std::vector<std::string>& sub_field_path, const size_t& layer) override;

    Status rewrite_conjunct_ctxs_to_predicate(bool* is_group_filtered, const std::vector<std::string>& sub_field_path,
                                              const size_t& layer) override {
        DCHECK_EQ(sub_field_path.size(), layer);
        return _dict_filter_ctx->rewrite_conjunct_ctxs_to_predicate(_reader.get(), is_group_filtered);
    }

    Status filter_dict_column(ColumnPtr& column, Filter* filter, const std::vector<std::string>& sub_field_path,
                              const size_t& layer) override {
        DCHECK_EQ(sub_field_path.size(), layer);
        return _dict_filter_ctx->predicate->evaluate_and(column.get(), filter->data());
    }

    Status fill_dst_column(ColumnPtr& dst, ColumnPtr& src) override;

    Status finalize_lazy_state(ColumnPtr& col) override;

    StatusOr<bool> row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                             CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                             const uint64_t rg_num_rows) const override {
        return _row_group_zone_map_filter(predicates, pred_relation, TypeDescriptor(LogicalType::TYPE_VARCHAR),
                                          rg_first_row, rg_num_rows);
    }

    StatusOr<bool> page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                              SparseRange<uint64_t>* row_ranges, CompoundNodeType pred_relation,
                                              const uint64_t rg_first_row, const uint64_t rg_num_rows) override {
        return _page_index_zone_map_filter(predicates, row_ranges, pred_relation,
                                           TypeDescriptor(LogicalType::TYPE_VARCHAR), rg_first_row, rg_num_rows);
    }

    StatusOr<bool> row_group_bloom_filter(const std::vector<const ColumnPredicate*>& predicates,
                                          CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                          const uint64_t rg_num_rows) const override {
        return _row_group_bloom_filter(predicates, pred_relation, TypeDescriptor(LogicalType::TYPE_VARCHAR),
                                       rg_first_row, rg_num_rows);
    }

    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override;

private:
    Status _check_current_dict();
    bool _is_dict_code_column(const ColumnPtr& column) const;

    std::unique_ptr<ColumnDictFilterContext> _dict_filter_ctx;

    const GlobalDictMap* _dict = nullptr;
    const SlotId _slot_id;

    std::optional<std::vector<int16_t>> _code_convert_map;

    bool _is_physical_column(const ColumnPtr& column) const override { return column.get() == _code_column.get(); }
    // PHYSICAL column: Parquet dict codes (Int32).  read_range() swaps this
    // into the slot; fill_dst_column() decodes it to global-dict IDs
    // (LOGICAL LowCardDictColumn).
    ColumnPtr _code_column = nullptr;
};

class LowRowsColumnReader final : public RawColumnReader {
public:
    explicit LowRowsColumnReader(const RawColumnReader& reader, const GlobalDictMap* dict, SlotId slot_id)
            : RawColumnReader(reader), _dict(dict), _slot_id(slot_id) {}

    Status read_range(const Range<uint64_t>& range, const Filter* filter, ColumnPtr& dst) override;

    Status fill_dst_column(ColumnPtr& dst, ColumnPtr& src) override;

    Status finalize_lazy_state(ColumnPtr& col) override;

    StatusOr<bool> row_group_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                             CompoundNodeType pred_relation, const uint64_t rg_first_row,
                                             const uint64_t rg_num_rows) const override {
        return _row_group_zone_map_filter(predicates, pred_relation, TypeDescriptor(LogicalType::TYPE_VARCHAR),
                                          rg_first_row, rg_num_rows);
    }

    StatusOr<bool> page_index_zone_map_filter(const std::vector<const ColumnPredicate*>& predicates,
                                              SparseRange<uint64_t>* row_ranges, CompoundNodeType pred_relation,
                                              const uint64_t rg_first_row, const uint64_t rg_num_rows) override {
        return _page_index_zone_map_filter(predicates, row_ranges, pred_relation,
                                           TypeDescriptor(LogicalType::TYPE_VARCHAR), rg_first_row, rg_num_rows);
    }

    void collect_column_io_range(std::vector<SharedBufferedInputStream::IORange>* ranges, int64_t* end_offset,
                                 ColumnIOTypeFlags types, bool active) override;

private:
    const GlobalDictMap* _dict = nullptr;
    const SlotId _slot_id;

    bool _is_physical_column(const ColumnPtr& column) const override {
        return _raw_string_column != nullptr && column.get() == _raw_string_column.get();
    }
    // PHYSICAL column: raw VARCHAR strings read from non-dict-encoded pages.
    ColumnPtr _raw_string_column = nullptr;
};

} // namespace starrocks::parquet
