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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/binary_plain_page.h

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

// Simplistic page encoding for strings.
//
// The page consists of:
// Strings:
//   raw strings that were written
// Trailer
//  Offsets:
//    offsets pointing to the beginning of each string
//  num_elems (32-bit fixed)
//

#pragma once

#include <algorithm>
#include <cstdint>
#include <memory>

#include "common/logging.h"
#include "runtime/mem_pool.h"
#include "storage/olap_common.h"
#include "storage/range.h"
#include "storage/rowset/options.h"
#include "storage/rowset/page_builder.h"
#include "storage/rowset/page_decoder.h"
#include "storage/types.h"
#include "util/coding.h"
#include "util/faststring.h"

namespace starrocks {
class Column;
} // namespace starrocks

namespace starrocks {

class BinaryPlainPageBuilder final : public PageBuilder {
public:
    explicit BinaryPlainPageBuilder(const PageBuilderOptions& options) : _options(options) { reset(); }

    void reserve_head(uint8_t head_size) override {
        CHECK_EQ(0, _reserved_head_size);
        _reserved_head_size = head_size;
        _buffer.resize(_reserved_head_size);
    }

    bool is_page_full() override {
        // data_page_size is 0, do not limit the page size
        return (_options.data_page_size != 0) & (_size_estimate > _options.data_page_size);
    }

    uint32_t add(const uint8_t* vals, uint32_t count) override {
        DCHECK(!_finished);
        const auto* slices = reinterpret_cast<const Slice*>(vals);
        const size_t page = _reserved_head_size + _options.data_page_size;
        // Batches are scanned for the room to reserve only while the buffer holds less than a page, as on the first
        // page of a column writer. reset() keeps the capacity, and a page stored uncompressed hands its buffer out and
        // takes the compression buffer in its place, about a page (LZ4 saved 0.8% on pages of 1-2 byte values, short of
        // the 10% to store them compressed), which is grown to the page instead: scanning the batch for those pages
        // added work to every value without saving any copy.
        if (_buffer.capacity() < page / 2) {
            _reserve_for_batch(slices, count);
        } else if (_buffer.capacity() < _options.data_page_size) {
            if (_offsets.empty()) {
                // A page starts in a buffer of half a page or more but less than a page: what a column writer that has
                // filled a page gets back after storing it uncompressed, the compression buffer, the size of the page
                // compressed. Grow it to the page now, while it holds no value, instead of copying the values when they
                // fill the buffer. Not in reset(): after the last page of a column writer no value comes.
                _buffer.reserve(_options.data_page_size);
            } else {
                // The page goes on in a buffer of half a page or more but less than a page, as the first page of a
                // column writer does when its values come in chunks: the batch that fills the page then gets it with
                // its trailer in one allocation, rather than the page now and room past it in finish().
                _reserve_for_batch(slices, count);
            }
        }
        for (auto i = 0; i < count; i++) {
            if (!add_slice(slices[i])) {
                return i;
            }
        }
        return count;
    }

    bool add_slice(const Slice& s) {
        if (is_page_full()) {
            return false;
        }
        DCHECK_EQ(_buffer.size(), _reserved_head_size + _next_offset);
        // Room for the page as finish() writes it if it ends with this value: the values, an offset for each and the
        // count. A page that ends here is then not copied again in finish() for its trailer, unless this value fills
        // the page while the values still fit in it (_reserve_for_value()).
        const size_t page_end = _reserved_head_size + _size_estimate + s.size + sizeof(uint32_t);
        if (page_end > _buffer.capacity()) {
            _reserve_for_value(page_end, s.size);
        }
        _offsets.push_back(_next_offset);
        _buffer.append(s.data, s.size);

        _next_offset += s.size;
        _size_estimate += s.size;
        _size_estimate += sizeof(uint32_t);
        return true;
    }

    faststring* finish() override {
        DCHECK(!_finished);
        DCHECK_EQ(_next_offset + _reserved_head_size, _buffer.size());
<<<<<<< HEAD
        _buffer.reserve(_size_estimate);
        // Set up trailer
        for (uint32_t _offset : _offsets) {
            put_fixed32_le(&_buffer, _offset);
=======
        _reserve(_reserved_head_size + _size_estimate);
        // Set up trailer. With delta encoding we store each value's delta from the previous
        // offset (i.e. its length; the first entry is offsets[0] == 0). The trailer keeps the
        // same size (one uint32 per value) and the count field stays a plain count, but the
        // values are near-constant for fixed-ish strings and compress far better than
        // monotonically increasing absolute offsets. The format is identified by the column's
        // encoding (PLAIN_ENCODING_DELTA_OFFSET), not by any in-trailer flag.
        if (_delta_offset) {
            uint32_t prev = 0;
            for (uint32_t off : _offsets) {
                put_fixed32_le(&_buffer, off - prev);
                prev = off;
            }
        } else {
            for (uint32_t offset : _offsets) {
                put_fixed32_le(&_buffer, offset);
            }
>>>>>>> 9ac1e88 ([BugFix] Grow page builder buffers with the page instead of reserving a full page up front (#85167))
        }
        put_fixed32_le(&_buffer, _offsets.size());
        if (!_offsets.empty()) {
            _copy_value_at(0, &_first_value);
            _copy_value_at(_offsets.size() - 1, &_last_value);
        }
        _finished = true;
        return &_buffer;
    }

    void reset() override {
        _offsets.clear();
        _buffer.reserve(_options.data_page_size == 0 ? config::data_page_size : _options.data_page_size);
        _buffer.resize(_reserved_head_size);
        _next_offset = 0;
        _size_estimate = sizeof(uint32_t);
        _finished = false;
    }

    bool shrinking_saves_a_size_class(const faststring& page) const override;

    // Reserves the buffer for |bytes| of the page's size estimate (values, one offset each and the count), at most a
    // page. A dictionary page whose values are known before they are added is then allocated once.
    void reserve(size_t bytes) {
        if (_options.data_page_size != 0) {
            bytes = std::min<size_t>(bytes, _options.data_page_size);
        }
        _buffer.reserve(_reserved_head_size + bytes);
    }

    uint32_t count() const override { return _offsets.size(); }

    uint64_t size() const override { return _size_estimate; }

    // The capacity of the buffer the values are added to, for tests.
    size_t buffer_capacity() const { return _buffer.capacity(); }

    Status get_first_value(void* value) const override {
        DCHECK(_finished);
        if (_offsets.empty()) {
            return Status::NotFound("page is empty");
        }
        *reinterpret_cast<Slice*>(value) = Slice(_first_value);
        return Status::OK();
    }

    Status get_last_value(void* value) const override {
        DCHECK(_finished);
        if (_offsets.empty()) {
            return Status::NotFound("page is empty");
        }
        *reinterpret_cast<Slice*>(value) = Slice(_last_value);
        return Status::OK();
    }

    Slice get_value(size_t idx) const {
        DCHECK(!_finished);
        DCHECK_LT(idx, _offsets.size());
        size_t end = (idx + 1) < _offsets.size() ? _offsets[idx + 1] : _next_offset;
        size_t off = _offsets[idx];
        return {&_buffer[_reserved_head_size + off], end - off};
    }

private:
    void _copy_value_at(size_t idx, faststring* value) const {
        Slice s = get_value(idx);
        value->assign_copy((const uint8_t*)s.data, s.size);
    }

    // Makes room, in one allocation, for the values of |slices| that fit in the page and for the trailer finish()
    // appends. Appending them one by one lets faststring grow the buffer by half each time, which copies the first
    // page of every column writer several times over before it is full.
    void _reserve_for_batch(const Slice* slices, uint32_t count) {
        size_t estimate = _size_estimate;
        for (uint32_t i = 0; i < count; i++) {
            if (_options.data_page_size != 0 && estimate > _options.data_page_size) {
                break;
            }
            estimate += slices[i].size + sizeof(uint32_t);
        }
        // The estimate already counts the trailer.
        _reserve(_reserved_head_size + estimate);
    }

    // Makes room for |size| bytes; _grow() picks the capacity.
    void _reserve(size_t size) {
        if (size > _buffer.capacity()) {
            _grow(size);
        }
    }

    // Grows the buffer to hold |size| bytes.
    void _grow(size_t size);

    // Makes room for a value of |value_size| bytes, with which the page as finish() writes it ends at |page_end|, past
    // the capacity.
    void _reserve_for_value(size_t page_end, size_t value_size);

    uint8_t _reserved_head_size{0};
    size_t _size_estimate{0};
    size_t _next_offset{0};
    faststring _buffer;
    // Offsets of each entry, relative to the start of the page
    std::vector<uint32_t> _offsets;
    PageBuilderOptions _options;
    faststring _first_value;
    faststring _last_value;
    bool _finished{false};
};

template <LogicalType Type>
class BinaryPlainPageDecoder final : public PageDecoder {
public:
    explicit BinaryPlainPageDecoder(Slice data)
            : _data(data), _parsed(false), _num_elems(0), _offsets_pos(0), _cur_idx(0) {}

    Status init() override {
        RETURN_IF(_parsed, Status::OK());

        if (_data.size < sizeof(uint32_t)) {
            std::stringstream ss;
            ss << "file corruption: not enough bytes for trailer in BinaryPlainPageDecoder ."
                  "invalid data size:"
               << _data.size << ", trailer size:" << sizeof(uint32_t);
            return Status::Corruption(ss.str());
        }

        // Decode trailer
        _num_elems = decode_fixed32_le((const uint8_t*)&_data[_data.get_size() - sizeof(uint32_t)]);
        _offsets_pos =
                static_cast<uint32_t>(_data.get_size()) - (_num_elems + 1) * static_cast<uint32_t>(sizeof(uint32_t));
        _offsets_ptr = reinterpret_cast<uint32_t*>(_data.data + _offsets_pos);
        // TODO: align offset

        if (_data.size < config::small_dictionary_page_size) {
            _parsed_datas = std::vector<Slice>();
            _parsed_datas->reserve(_num_elems);
            for (uint32_t i = 0; i < _num_elems; i++) {
                const uint32_t off1 = offset_uncheck(i);
                const uint32_t off2 = offset(i + 1);
                Slice s(&_data[off1], off2 - off1);
                _parsed_datas->emplace_back(s);
            }
        }

        _parsed = true;

        uint32_t total_bytes = _offsets_pos;
        _estimated_row_size = _num_elems == 0 ? 0 : total_bytes / _num_elems;

        return Status::OK();
    }

    Status seek_to_position_in_page(uint32_t pos) override {
        DCHECK_LE(pos, _num_elems);
        _cur_idx = pos;
        return Status::OK();
    }

    Status next_batch(size_t* count, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    bool append_range(uint32_t idx, uint32_t end, Column* dst) const;

    Status read_by_rowids(const ordinal_t first_ordinal_in_page, const rowid_t* rowids, size_t* count,
                          Column* column) override;

    Status next_batch_with_filter(Column* column, const SparseRange<>& range,
                                  const std::vector<const ColumnPredicate*>& compound_and_predicates,
                                  const uint8_t* null_data, uint8_t* selection, uint16_t* selected_idx) override;

    uint32_t count() const override {
        DCHECK(_parsed);
        return _num_elems;
    }

    uint32_t current_index() const override {
        DCHECK(_parsed);
        return _cur_idx;
    }

    EncodingTypePB encoding_type() const override { return PLAIN_ENCODING; }

    size_t estimate_row_size() const { return _estimated_row_size; }

    Slice string_at_index(uint32_t idx) const {
        const uint32_t start_offset = offset(idx);
        uint32_t len = offset(static_cast<int>(idx) + 1) - start_offset;
        return {&_data[start_offset], len};
    }

    void batch_string_at_index(Slice* dst, const int32_t* idx, size_t size) const;

    int find(const Slice& word) const {
        DCHECK(_parsed);
        for (uint32_t i = 0; i < _num_elems; i++) {
            const uint32_t off1 = offset_uncheck(i);
            const uint32_t off2 = offset(i + 1);
            Slice s(&_data[off1], off2 - off1);
            if (s == word) {
                return i;
            }
        }
        return -1;
    }

    bool supports_read_by_rowids() const override { return Type == TYPE_VARCHAR; }

    uint32_t max_value_length() const {
        uint32_t max_length = 0;
        for (int i = 0; i < _num_elems; ++i) {
            uint32_t length = offset(i + 1) - offset_uncheck(i);
            if (length > max_length) {
                max_length = length;
            }
        }
        return max_length;
    }

    uint32_t dict_size() { return _num_elems; }

    // Zero-copy access methods for dictionary usage
    const void* get_raw_data() const {
        const uint32_t start_offset = offset_uncheck(0);
        return &_data[start_offset];
    }

    size_t get_data_length() const { return _num_elems > 0 ? offset(_num_elems) - offset_uncheck(0) : 0; }

    // Get offsets for zero-copy construction
    void get_offsets_for_zero_copy(BinaryColumn::Offsets& offsets) const {
        offsets.clear();
        offsets.resize(_num_elems + 1);
        offsets[0] = 0; // Start from 0
        if (_num_elems == 0) {
            return;
        }

        uint32_t base_offset = offset_uncheck(0); // Get the base offset
        for (uint32_t i = 0; i < _num_elems - 1; ++i) {
#if __BYTE_ORDER == __LITTLE_ENDIAN
            auto offset = _offsets_ptr[i + 1];
#else
            // direct call offset_uncheck() will break auto-vectorized
            // maybe we can remove this condition compile after we upgrade the toolchain
            auto offset = offset_uncheck(i + 1);
#endif
            // Convert absolute offset to relative offset from base
            uint32_t current_offset = offset - base_offset;
            offsets[i + 1] = current_offset;
        }

        for (uint32_t i = _num_elems - 1; i < _num_elems; i++) {
            uint32_t current_offset = offset(i + 1) - base_offset;
            offsets[i + 1] = current_offset;
        }
    }

    // Dictionary-page predicate cache (used by BinaryDictPageDecoder):
    //
    // For string columns with DICT_ENCODING, there is a single dictionary page (DICTIONARY_PAGE) shared by all
    // data pages in the column. At runtime, ScalarColumnIterator loads that dictionary page into a
    // BinaryPlainPageDecoder (this class). When predicate-late-materialization calls into
    // BinaryDictPageDecoder::next_batch_with_filter(), we can evaluate predicates on the dictionary page once
    // (dict_id -> selected) and reuse the selection across all subsequent data pages.
    //
    // This cache is only meaningful when this decoder instance represents the *dictionary page*.
    // It should not be used for ordinary string data pages.
    Status get_dict_filter_selection(const std::vector<const ColumnPredicate*>& predicates, const uint8_t** selection,
                                     uint32_t* dict_size, uint32_t* selected_count) const;

private:
    // Return the offset within '_data' where the string value with index 'idx' can be found.
    uint32_t offset(int idx) const { return idx < _num_elems ? offset_uncheck(idx) : _offsets_pos; }

    uint32_t offset_uncheck(int idx) const {
#if __BYTE_ORDER == __LITTLE_ENDIAN
        return _offsets_ptr[idx];
#else
        const uint32_t pos = _offsets_pos + idx * static_cast<uint32_t>(sizeof(uint32_t));
        const auto* const p = reinterpret_cast<const uint8_t*>(&_data[pos]);
        return decode_fixed32_le(p);
#endif
    }

    Status next_range_with_filter(uint32_t idx, uint32_t end, Column* dst,
                                  const std::vector<const ColumnPredicate*>& compound_and_predicates,
                                  const uint8_t* null, uint8_t* selection, uint16_t* selected_idx);

    void reserve_col(size_t n, Column* column) override {
        Column* data_col;
        if (column->is_nullable()) {
            // This is NullableColumn, get its data_column
            auto* nullable_col = down_cast<NullableColumn*>(column);
            data_col = nullable_col->data_column_raw_ptr();
        } else {
            data_col = column;
        }

        if (data_col->is_binary() && data_col->capacity() == 0) {
            BinaryColumn* binary_col = down_cast<BinaryColumn*>(data_col);
            binary_col->reserve(n, n * _estimated_row_size);
        }
    }

    Slice _data;
    bool _parsed;

    uint32_t _num_elems;
    uint32_t _offsets_pos;
    uint32_t* _offsets_ptr = nullptr;

    // Index of the currently seeked element in the page.
    uint32_t _cur_idx;

    size_t _estimated_row_size;

    std::optional<std::vector<Slice>> _parsed_datas;

    // Cached result of predicate evaluation on the dictionary page. See get_dict_filter_selection().
    mutable bool _dict_filter_cache_valid{false};
    mutable std::vector<uint8_t> _dict_filter_cache_selection;
    mutable uint32_t _dict_filter_cache_selected_count{0};
};

} // namespace starrocks
