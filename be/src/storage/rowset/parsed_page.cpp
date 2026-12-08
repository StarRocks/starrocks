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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/parsed_page.cpp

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

#include "storage/rowset/parsed_page.h"

#include <fmt/format.h>

#include <cstddef>
#include <memory>
#include <optional>

#include "base/bit/rle_encoding.h"
#include "base/compression/block_compression.h"
#include "base/format.h"
#include "base/simd/simd.h"
#include "base/string/faststring.h"
#include "base/utility/alignment.h"
#include "cache/mem_cache/page_handle.h"
#include "cache/mem_cache/page_handle_fwd.h"
#include "column/append_with_mask.h"
#include "column/nullable_column.h"
#include "common/config_rowset_fwd.h"
#include "common/status.h"
#include "gutil/strings/substitute.h"
#include "storage/rowset/binary_dict_page.h"
#include "storage/rowset/bitshuffle_block_decoder.h"
#include "storage/rowset/bitshuffle_page.h"
#include "storage/rowset/encoding_info.h"
#include "storage/rowset/options.h"
#include "storage_primitive/column_predicate_factory.h"

namespace starrocks {

namespace {
class ByteIterator {
public:
    ByteIterator(const uint8_t* bytes, size_t size) : _bytes(bytes), _size(size) {}

    size_t next(uint8_t* value) {
        if (UNLIKELY(_pos == _size)) {
            return 0;
        }
        size_t prev = _pos++;
        while (_pos < _size && _bytes[_pos] == _bytes[prev]) {
            ++_pos;
        }
        *value = _bytes[prev];
        return _pos - prev;
    }

private:
    const uint8_t* _bytes;
    const size_t _size;
    size_t _pos{0};
};

// BITSHUFFLE_NULL flags are compressed in blocks of this many rows.
constexpr size_t kNullFlagsBlockRows = BitShuffleBlockDecoder::kBlockElements;
// A page with more rows than this decodes only the blocks of null flags that a read touches. In practice these are
// the RLE pages written before RlePageBuilder capped its value count, which hold all the rows of a segment.
constexpr size_t kLazyNullFlagsMinRows = 8 * kNullFlagsBlockRows;
} // namespace

class ParsedPageV1 : public ParsedPage {
public:
    ~ParsedPageV1() override = default;

    Status seek(ordinal_t offset) override {
        if (_offset_in_page == offset) {
            return Status::OK();
        }
        ordinal_t pos_in_data = offset;
        if (_has_null) {
            ordinal_t offset_in_data = 0;
            ordinal_t skips = offset;

            if (offset > _offset_in_page) {
                // forward, reuse null bitmap
                skips = offset - _offset_in_page;
                offset_in_data = _data_decoder->current_index();
            } else {
                _null_decoder = RleDecoder<bool>((const uint8_t*)_null_bitmap.data, _null_bitmap.size, 1);
            }

            size_t skip_nulls = 0;
            if (UNLIKELY(!_null_decoder.Skip(skips, &skip_nulls))) {
                return Status::InternalError("ParsedPage V1 seek error");
            }
            pos_in_data = offset_in_data + skips - skip_nulls;
        }

#if BE_TEST
        WARN_IF_ERROR(_data_decoder->seek_to_position_in_page(pos_in_data), "BE_TEST");
#else
        RETURN_IF_ERROR(_data_decoder->seek_to_position_in_page(pos_in_data));
#endif
        _offset_in_page = offset;
        return Status::OK();
    }

    Status read(Column* column, size_t* count) override {
        *count = std::min(*count, remaining());
        size_t nrows_to_read = *count;
        if (_has_null) {
            while (nrows_to_read > 0) {
                bool is_null = false;
                size_t this_run = _null_decoder.GetNextRun(&is_null, nrows_to_read);
                size_t expect = this_run;
                if (!is_null) {
                    RETURN_IF_ERROR(_data_decoder->next_batch(&this_run, column));
                    DCHECK_EQ(expect, this_run);
                } else {
                    CHECK(column->append_nulls(this_run));
                }

                nrows_to_read -= this_run;
                _offset_in_page += this_run;
            }
        } else {
            RETURN_IF_ERROR(_data_decoder->next_batch(&nrows_to_read, column));
            DCHECK_EQ(nrows_to_read, *count);
            _offset_in_page += nrows_to_read;
        }
        return Status::OK();
    }

    Status read(Column* column, const SparseRange<>& range) override {
        DCHECK_LE(range.span_size(), remaining());
        if (_has_null) {
            SparseRangeIterator<> iter = range.new_iterator();
            size_t to_read = range.span_size();
            while (to_read > 0) {
                Range<> r = iter.next(to_read);
                RETURN_IF_ERROR(seek(r.begin()));
                size_t n = r.span_size();
                RETURN_IF_ERROR(read(column, &n));
                to_read -= r.span_size();
            }
        } else {
            RETURN_IF_ERROR(_data_decoder->next_batch(range, column));
            _offset_in_page = range.end();
        }
        return Status::OK();
    }

    Status read_dict_codes(Column* column, size_t* count) override {
        *count = std::min(*count, remaining());
        size_t nrows_to_read = *count;
        if (_has_null) {
            while (nrows_to_read > 0) {
                bool is_null = false;
                size_t this_run = _null_decoder.GetNextRun(&is_null, nrows_to_read);
                size_t expect = this_run;
                if (!is_null) {
                    RETURN_IF_ERROR(_data_decoder->next_dict_codes(&this_run, column));
                    DCHECK_EQ(expect, this_run);
                } else {
                    // cannot use `append_nulls` here, since it will fill the code column with default
                    // values, 0 normally, which can not be distinguished from others.
                    const int32_t invalid_code = -1;
                    const size_t idx = column->size();
                    for (size_t i = 0; i < this_run; i++) {
                        size_t nappend = column->append_numbers(&invalid_code, sizeof(invalid_code));
                        bool ok = column->set_null(idx + i);
                        DCHECK_EQ(1u, nappend);
                        DCHECK(ok);
                    }
                }
                nrows_to_read -= this_run;
                _offset_in_page += this_run;
            }
        } else {
            RETURN_IF_ERROR(_data_decoder->next_dict_codes(&nrows_to_read, column));
            DCHECK_EQ(nrows_to_read, *count);
            _offset_in_page += nrows_to_read;
        }
        return Status::OK();
    }

    Status read_dict_codes(Column* column, const SparseRange<>& range) override {
        DCHECK_LE(range.span_size(), remaining());
        if (_has_null) {
            size_t to_read = range.span_size();
            SparseRangeIterator<> iter = range.new_iterator();
            while (to_read > 0) {
                Range<> r = iter.next(to_read);
                RETURN_IF_ERROR(seek(r.begin()));
                size_t n = r.span_size();
                RETURN_IF_ERROR(read_dict_codes(column, &n));
                to_read -= r.span_size();
            }
        } else {
            RETURN_IF_ERROR(_data_decoder->next_dict_codes(range, column));
            _offset_in_page = range.end();
        }

        return Status::OK();
    }

    StatusOr<size_t> read_null_count() override {
        DCHECK_EQ(_offset_in_page, 0);
        size_t nrows_to_read = _num_rows;
        size_t count = 0;
        if (_has_null) {
            while (nrows_to_read > 0) {
                bool is_null = false;
                size_t this_run = _null_decoder.GetNextRun(&is_null, nrows_to_read);
                if (is_null) {
                    count += this_run;
                }
                nrows_to_read -= this_run;
                _offset_in_page += this_run;
            }
        }
        return count;
    }

    Status read_by_rowids(Column* column, const rowid_t* rowids, size_t* count) override {
        return Status::NotSupported("V1 version don't support read_by_rowds");
    }

    Status read_dict_codes_by_rowids(Column* column, const rowid_t* rowids, size_t* count) override {
        return Status::NotSupported("V1 version don't support read_dict_codes_by_rowids");
    }

    // v1 can't support read_with_filter efficiently, so we read first and then filter
    // since at least 80% rows is null, so it won't hurt performance much
    Status read_with_filter(Column* column, const SparseRange<>& range,
                            const std::vector<const ColumnPredicate*>& compound_and_predicates, uint8_t* selection,
                            uint16_t* selected_idx) override {
        DCHECK_LE(range.span_size(), remaining());

        size_t original_col_size = column->size();
        size_t num_rows = range.span_size();

        // Clone a new column for reading data
        auto temp_column = column->clone_empty();

        // Read data to temp column (read will handle null flags automatically)
        RETURN_IF_ERROR(read(temp_column.get(), range));

        // Evaluate predicates on the temporary column
        RETURN_IF_ERROR(compound_and_predicates_evaluate(compound_and_predicates, temp_column.get(), selection,
                                                         selected_idx, 0, num_rows));

        uint32_t selected_count = SIMD::count_nonzero(selection, num_rows);
        if (selected_count == 0) {
            return Status::OK();
        }

        RETURN_IF_ERROR(append_with_mask</*PositiveSelect=*/true>(column, *temp_column, selection, num_rows));

        size_t added_col_size = column->size() - original_col_size;
        if (selected_count != added_col_size) {
            return Status::InternalError(
                    fmt::format("Selected size:{}, does not match added col size:{}", selected_count, added_col_size));
        }

        return Status::OK();
    }

private:
    friend Status parse_page_v1(std::unique_ptr<ParsedPage>* result, PageHandle handle, const Slice& body,
                                const DataPageFooterPB& footer, const EncodingInfo* encoding,
                                const PagePointer& page_pointer, uint32_t page_index);

    bool _has_null = false;
    Slice _null_bitmap;
    RleDecoder<bool> _null_decoder;
    PageHandle _page_handle;
};

class ParsedPageV2 : public ParsedPage {
public:
    Status seek(ordinal_t offset) override {
        DCHECK_EQ(_offset_in_page, _data_decoder->current_index());
        RETURN_IF_ERROR(_data_decoder->seek_to_position_in_page(offset));
        _offset_in_page = offset;
        return Status::OK();
    }

    Status read(Column* column, size_t* count) override {
        DCHECK_EQ(_offset_in_page, _data_decoder->current_index());
        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->next_batch(count, column));
        } else {
            auto nc = down_cast<NullableColumn*>(column);
            RETURN_IF_ERROR(_data_decoder->next_batch(count, nc->data_column_raw_ptr()));
            ASSIGN_OR_RETURN(const uint8_t* flags, _null_flags_of(_offset_in_page, *count));
            nc->null_column_raw_ptr()->append_numbers(flags, *count);
            nc->update_has_null();
        }
        _offset_in_page += *count;
        return Status::OK();
    }

    Status read(Column* column, const SparseRange<>& range) override {
        DCHECK_EQ(_offset_in_page, range.begin());
        DCHECK_EQ(_offset_in_page, _data_decoder->current_index());
        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->next_batch(range, column));
            _offset_in_page = range.end();
        } else {
            auto nc = down_cast<NullableColumn*>(column);
            RETURN_IF_ERROR(_data_decoder->next_batch(range, nc->data_column_raw_ptr()));
            SparseRangeIterator<> iter = range.new_iterator();
            size_t size = range.span_size();
            while (iter.has_more()) {
                _offset_in_page = iter.begin();
                Range<> r = iter.next(size);
                ASSIGN_OR_RETURN(const uint8_t* flags, _null_flags_of(_offset_in_page, r.span_size()));
                nc->null_column_raw_ptr()->append_numbers(flags, r.span_size());
                _offset_in_page += r.span_size();
                size -= r.span_size();
            }
            nc->update_has_null();
        }
        return Status::OK();
    }

    Status read_with_filter(Column* column, const SparseRange<>& range,
                            const std::vector<const ColumnPredicate*>& compound_and_predicates, uint8_t* selection,
                            uint16_t* selected_idx) override {
        DCHECK_EQ(_offset_in_page, range.begin());
        DCHECK_EQ(_offset_in_page, _data_decoder->current_index());

        size_t original_col_size = column->size();

        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->next_batch_with_filter(column, range, compound_and_predicates, nullptr,
                                                                  selection, selected_idx));
        } else {
            // For ParsedPageV2 with nulls: pass null flags to data_decoder
            // The data_decoder will handle null predicates
            auto nc = down_cast<NullableColumn*>(column);

            // Pass the null flags of the whole page: the decoder indexes them by the in-page ordinal of each row it
            // reads. `range` may be sparse (several sub-ranges of this page merged by the column iterator), so a
            // pointer shifted to range.begin() and walked linearly would misalign the flags after the first gap.
            RETURN_IF_ERROR(_decode_all_null_flags());
            const uint8_t* null_data = _null_flags.data();
            RETURN_IF_ERROR(_data_decoder->next_batch_with_filter(nc, range, compound_and_predicates, null_data,
                                                                  selection, selected_idx));
        }

        size_t selected_size = SIMD::count_nonzero(selection, range.span_size());
        size_t added_col_size = column->size() - original_col_size;
        if (selected_size != added_col_size) {
            return Status::InternalError(
                    fmt::format("Selected size:{}, does not match added col size:{}", selected_size, added_col_size));
        }
        _offset_in_page = range.end();

        return Status::OK();
    }

    Status read_by_rowids(Column* column, const rowid_t* rowids, size_t* count) override {
        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->read_by_rowids(_first_ordinal, rowids, count, column));
        } else {
            auto nc = down_cast<NullableColumn*>(column);
            RETURN_IF_ERROR(_data_decoder->read_by_rowids(_first_ordinal, rowids, count, nc->data_column_raw_ptr()));
<<<<<<< HEAD
            std::vector<uint8_t> null_flags;
            for (size_t i = 0; i < *count; i++) {
                ordinal_t ord = rowids[i] - _first_ordinal;
                DCHECK_LT(ord, _num_rows);
                null_flags.emplace_back(_null_flags[ord]);
            }
            nc->null_column_raw_ptr()->append_numbers(null_flags.data(), null_flags.size());
            nc->update_has_null();
=======
            RETURN_IF_ERROR(_append_null_flags_by_rowids(nc, rowids, *count));
>>>>>>> 2760849 ([Enhancement] Decode only the touched blocks of null flags in large data pages (#85629))
        }
        return Status::OK();
    }

    Status read_dict_codes(Column* column, size_t* count) override {
        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->next_dict_codes(count, column));
        } else {
            auto nc = down_cast<NullableColumn*>(column);
            RETURN_IF_ERROR(_data_decoder->next_dict_codes(count, nc->data_column_raw_ptr()));
            RETURN_IF_ERROR(_decode_all_null_flags());
            (void)nc->null_column_raw_ptr()->append_numbers(_null_flags.data() + _offset_in_page, *count);
            nc->update_has_null();
        }
        _offset_in_page += *count;
        return Status::OK();
    }

    Status read_dict_codes_by_rowids(Column* column, const rowid_t* rowids, size_t* count) override {
        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->read_dict_codes_by_rowids(_first_ordinal, rowids, count, column));
        } else {
            auto nc = down_cast<NullableColumn*>(column);
            RETURN_IF_ERROR(
                    _data_decoder->read_dict_codes_by_rowids(_first_ordinal, rowids, count, nc->data_column_raw_ptr()));
<<<<<<< HEAD
            std::vector<uint8_t> null_flags;
            for (size_t i = 0; i < *count; i++) {
                ordinal_t ord = rowids[i] - _first_ordinal;
                DCHECK_LT(ord, _num_rows);
                null_flags.emplace_back(_null_flags[ord]);
            }
            nc->null_column_raw_ptr()->append_numbers(null_flags.data(), null_flags.size());
            nc->update_has_null();
=======
            RETURN_IF_ERROR(_decode_all_null_flags());
            RETURN_IF_ERROR(_append_null_flags_by_rowids(nc, rowids, *count));
>>>>>>> 2760849 ([Enhancement] Decode only the touched blocks of null flags in large data pages (#85629))
        }
        return Status::OK();
    }

    Status read_dict_codes(Column* column, const SparseRange<>& range) override {
        DCHECK_EQ(_offset_in_page, range.begin());
        DCHECK_EQ(_offset_in_page, _data_decoder->current_index());

        if (!_has_null) {
            RETURN_IF_ERROR(_data_decoder->next_dict_codes(range, column));
            _offset_in_page = range.end();
        } else {
            auto nc = down_cast<NullableColumn*>(column);
            RETURN_IF_ERROR(_data_decoder->next_dict_codes(range, nc->data_column_raw_ptr()));
            RETURN_IF_ERROR(_decode_all_null_flags());
            SparseRangeIterator<> iter = range.new_iterator();
            size_t size = range.span_size();
            while (iter.has_more()) {
                _offset_in_page = iter.begin();
                Range<> r = iter.next(size);
                nc->null_column_raw_ptr()->append_numbers(_null_flags.data() + _offset_in_page, r.span_size());
                _offset_in_page += r.span_size();
            }
            nc->update_has_null();
        }

        return Status::OK();
    }

    StatusOr<size_t> read_null_count() override {
        DCHECK_EQ(_offset_in_page, 0);
        size_t count = 0;
        if (_has_null) {
            RETURN_IF_ERROR(_decode_all_null_flags());
            count = SIMD::count_nonzero(_null_flags.data(), _num_rows);
            _offset_in_page += _num_rows;
        }
        return count;
    }

private:
<<<<<<< HEAD
=======
    // Gather the null flags of |rowids| straight into the null column of |nc|, avoiding a per-row
    // growing temporary vector.
    Status _append_null_flags_by_rowids(NullableColumn* nc, const rowid_t* rowids, size_t count) {
        auto& null_data = nc->null_column_raw_ptr()->get_data();
        const size_t old_size = null_data.size();
        raw::stl_vector_resize_uninitialized(&null_data, old_size + count);
        uint8_t* dst = null_data.data() + old_size;
        if (!_null_block_decoder.has_value()) {
            const uint8_t* src = _null_flags.data();
            for (size_t i = 0; i < count; i++) {
                ordinal_t ord = rowids[i] - _first_ordinal;
                DCHECK_LT(ord, _num_rows);
                dst[i] = src[ord];
            }
        } else {
            // A page that keeps its null flags compressed decodes the blocks of the rows it reads.
            for (size_t i = 0; i < count; i++) {
                ordinal_t ord = rowids[i] - _first_ordinal;
                DCHECK_LT(ord, _num_rows);
                auto flag = _null_flags_of(ord, 1);
                if (!flag.ok()) {
                    null_data.resize(old_size);
                    return flag.status();
                }
                dst[i] = *flag.value();
            }
        }
        nc->update_has_null();
        return Status::OK();
    }

>>>>>>> 2760849 ([Enhancement] Decode only the touched blocks of null flags in large data pages (#85629))
    friend Status parse_page_v2(std::unique_ptr<ParsedPage>* result, PageHandle handle, const Slice& body,
                                const DataPageFooterPB& footer, const EncodingInfo* encoding,
                                const PagePointer& page_pointer, uint32_t page_index);

    // Keeps the BITSHUFFLE_NULL flags compressed if the block headers add up, so that reads decode only the blocks
    // they touch. Returns false if they don't, and the caller decodes all flags as before.
    bool _init_lazy_null_flags(const Slice& compressed) {
        auto decoder = BitShuffleBlockDecoder::create(compressed, ALIGN_UP(_num_rows, 8u));
        if (!decoder.ok()) {
            return false;
        }
        _null_blocks_decoded.assign(decoder->num_blocks(), false);
        _null_block_decoder.emplace(std::move(decoder).value());
        return true;
    }

    // Decodes all null flags of a page that keeps them compressed.
    Status _decode_all_null_flags() {
        if (!_null_block_decoder.has_value()) {
            return Status::OK();
        }
        RETURN_IF_ERROR(_null_block_decoder->decode_all(&_null_flags));
        _null_flags.resize(_num_rows);
        _null_block_decoder.reset();
        _null_blocks_decoded = {};
        _null_window.clear();
        _null_window.shrink_to_fit();
        return Status::OK();
    }

    // Returns the null flags of the rows [begin, begin + count) of this page.
    StatusOr<const uint8_t*> _null_flags_of(size_t begin, size_t count) {
        DCHECK_LE(begin + count, _num_rows);
        if (!_null_block_decoder.has_value()) {
            return _null_flags.data() + begin;
        }
        if (count == 0) {
            return _null_window.data();
        }
        if (begin >= _null_window_begin && begin + count <= _null_window_end) {
            return _null_window.data() + (begin - _null_window_begin);
        }
        size_t first = begin / kNullFlagsBlockRows;
        size_t last = (begin + count - 1) / kNullFlagsBlockRows;
        size_t rows_pad = ALIGN_UP(_num_rows, 8u);
        size_t window_begin = first * kNullFlagsBlockRows;
        size_t window_end = std::min(rows_pad, (last + 1) * kNullFlagsBlockRows);
        // A read that starts inside the last window, e.g. a scan whose chunks cross block boundaries, keeps the
        // blocks it shares with that window.
        size_t kept_rows = 0;
        if (window_begin >= _null_window_begin && window_begin < _null_window_end) {
            kept_rows = std::min(_null_window_end, window_end) - window_begin;
        }
        size_t decode_from = first + (kept_rows + kNullFlagsBlockRows - 1) / kNullFlagsBlockRows;
        // Reads moving forward decode each block once. Once the blocks decoded again add up to a quarter of the
        // blocks, decoding all of them at once is cheaper.
        for (size_t b = decode_from; b <= last; ++b) {
            _null_blocks_redecoded += _null_blocks_decoded[b];
        }
        if (_null_blocks_redecoded * 4 > _null_block_decoder->num_blocks()) {
            RETURN_IF_ERROR(_decode_all_null_flags());
            return _null_flags.data() + begin;
        }
        if (kept_rows > 0) {
            memmove(_null_window.data(), _null_window.data() + (window_begin - _null_window_begin), kept_rows);
        }
        // The window no longer holds the rows of its bounds until all its blocks decode.
        _null_window_begin = 0;
        _null_window_end = 0;
        _null_window.resize(window_end - window_begin);
        for (size_t b = decode_from; b <= last; ++b) {
            Status st = _null_block_decoder->decode_block(b, _null_window.data() + (b - first) * kNullFlagsBlockRows);
            if (!st.ok()) {
                // Fall back to decoding all flags at once, which reports the corruption if the data is bad.
                LOG(WARNING) << "Failed to decode the null flags of page " << _page_index << " block by block (" << st
                             << "), decoding all of them";
                RETURN_IF_ERROR(_decode_all_null_flags());
                return _null_flags.data() + begin;
            }
            _null_blocks_decoded[b] = true;
        }
        _null_window_begin = window_begin;
        _null_window_end = std::min<size_t>(window_end, _num_rows);
        return _null_window.data() + (begin - window_begin);
    }

    bool _has_null = false;
    // All null flags of the page, unless it keeps them compressed.
    faststring _null_flags;
    // A large page keeps its BITSHUFFLE_NULL flags compressed, decodes the blocks a read touches with
    // _null_block_decoder, and holds the blocks decoded for the last read in _null_window, which covers the rows
    // [_null_window_begin, _null_window_end).
    std::optional<BitShuffleBlockDecoder> _null_block_decoder;
    faststring _null_window;
    size_t _null_window_begin = 0;
    size_t _null_window_end = 0;
    // Whether each block has been decoded, and the number of times a block was decoded again.
    std::vector<bool> _null_blocks_decoded;
    size_t _null_blocks_redecoded = 0;
    std::shared_ptr<PageHandle> _page_handle;
};

Status parse_page_v1(std::unique_ptr<ParsedPage>* result, PageHandle handle, const Slice& body,
                     const DataPageFooterPB& footer, const EncodingInfo* encoding, const PagePointer& page_pointer,
                     uint32_t page_index) {
    auto page = std::make_unique<ParsedPageV1>();
    page->_page_handle = std::move(handle);
    page->_version = 1;

    auto null_size = footer.nullmap_size();
    page->_has_null = null_size > 0;
    if (page->_has_null) {
        page->_null_bitmap = Slice(body.data + body.size - null_size, null_size);
        page->_null_decoder = RleDecoder<bool>((const uint8_t*)page->_null_bitmap.data, null_size, 1);
    }

    Slice data_slice(body.data, body.size - null_size);
    PageDecoder* decoder = nullptr;
    RETURN_IF_ERROR(encoding->create_page_decoder(data_slice, &decoder));
    page->_data_decoder.reset(decoder);
    RETURN_IF_ERROR(page->_data_decoder->init());

    page->_first_ordinal = footer.first_ordinal();
    page->_num_rows = footer.num_values();
    page->_page_pointer = page_pointer;
    page->_page_index = page_index;
    page->_corresponding_element_ordinal = footer.corresponding_element_ordinal();

    *result = std::move(page);
    return Status::OK();
}

Status parse_page_v2(std::unique_ptr<ParsedPage>* result, PageHandle handle, const Slice& body,
                     const DataPageFooterPB& footer, const EncodingInfo* encoding, const PagePointer& page_pointer,
                     uint32_t page_index) {
    auto page = std::make_unique<ParsedPageV2>();
    page->_page_handle = std::make_shared<PageHandle>(std::move(handle));
    page->_version = 2;
    page->_num_rows = footer.num_values();

    // TODO: port the nulls decode to null pages
    auto null_size = footer.nullmap_size();
    page->_has_null = null_size > 0;
    if (null_size > 0) {
        Slice null_flags(body.data + body.size - null_size, null_size);
        // The historical segment file do not null_encoding field in page footer, it use BITSHUFFLE to encode null flags.
        // For compatibility, if has_null_encoding returns false, set null_encoding to BITSHUFFLE_NULL
        // for new segments, footer.null_encoding() will be set by config::null_encoding
        NullEncodingPB null_encoding =
                footer.has_null_encoding() ? footer.null_encoding() : NullEncodingPB::BITSHUFFLE_NULL;
        if (null_encoding == NullEncodingPB::BITSHUFFLE_NULL) {
            // bitshuffle format null flags
            size_t elements = footer.num_values();
            if (elements <= kLazyNullFlagsMinRows || !page->_init_lazy_null_flags(null_flags)) {
                // The writer pads the flags to a multiple of 8.
                RETURN_IF_ERROR(
                        BitShuffleBlockDecoder::decode_all(null_flags, ALIGN_UP(elements, 8u), &page->_null_flags));
                page->_null_flags.resize(elements);
            }
        } else if (null_encoding == NullEncodingPB::LZ4_NULL) {
            // decompress null flags by lz4
            size_t elements = footer.num_values();
            page->_null_flags.resize(elements * sizeof(uint8_t));
            const BlockCompressionCodec* codec = nullptr;
            CompressionTypePB type = CompressionTypePB::LZ4;
            RETURN_IF_ERROR(get_block_compression_codec(type, &codec));
            Slice decompressed_slice(page->_null_flags.data(), elements);
            RETURN_IF_ERROR(codec->decompress(null_flags, &decompressed_slice));
        } else {
            return Status::Corruption(fmt::format("invalid null encoding: {}", null_encoding));
        }
    }

    Slice data_slice(body.data, body.size - null_size);
    PageDecoder* decoder = nullptr;
    RETURN_IF_ERROR(encoding->create_page_decoder(data_slice, &decoder));
    page->_data_decoder.reset(decoder);
    page->_data_decoder->set_page_handle(page->_page_handle);
    RETURN_IF_ERROR(page->_data_decoder->init());

    page->_first_ordinal = footer.first_ordinal();
    page->_num_rows = footer.num_values();
    page->_page_pointer = page_pointer;
    page->_page_index = page_index;
    page->_corresponding_element_ordinal = footer.corresponding_element_ordinal();

    *result = std::move(page);
    return Status::OK();
}

Status parse_page(std::unique_ptr<ParsedPage>* result, PageHandle handle, const Slice& body,
                  const DataPageFooterPB& footer, const EncodingInfo* encoding, const PagePointer& page_pointer,
                  uint32_t page_index) {
    uint32_t version = footer.has_format_version() ? footer.format_version() : 1;
    if (version == 1) {
        return parse_page_v1(result, std::move(handle), body, footer, encoding, page_pointer, page_index);
    }
    if (version == 2) {
        return parse_page_v2(result, std::move(handle), body, footer, encoding, page_pointer, page_index);
    }
    return Status::InternalError(strings::Substitute("Unknown page format version $0", version));
}

} // namespace starrocks
