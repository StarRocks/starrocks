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
//   https://github.com/apache/incubator-doris/blob/master/be/src/olap/rowset/segment_v2/bitshuffle_page.h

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

#pragma once

#include <fmt/format.h>
#include <glog/logging.h>
#include <sys/types.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <ostream>

#include "base/bit/bit_util.h"
#include "base/coding.h"
#include "base/string/faststring.h"
#include "base/string/slice.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/storage_column_traits.h"
#include "common/logging.h"
#include "gutil/casts.h"
#include "gutil/port.h"
#include "storage/olap_common.h"
#include "storage/rowset/bitshuffle_wrapper.h"
#include "storage/rowset/common.h"
#include "storage/rowset/options.h"
#include "storage/rowset/page_builder.h"
#include "storage/rowset/page_decoder.h"
#include "storage/types.h"
#include "types/date_value.h"
#include "types/storage_type_traits.h"

namespace starrocks {

std::string bitshuffle_error_msg(int64_t err);

// BitshufflePageBuilder bitshuffles and compresses the bits of fixed
// size type blocks with lz4.
//
// The page format is as follows:
//
// 1. Header: (16 bytes total)
//
//    <num_elements> [32-bit]
//      The number of elements encoded in the page.
//
//    <compressed_size> [32-bit]
//      The post-compression size of the page, including this header.
//
//    <padded_num_elements> [32-bit]
//      Padding is needed to meet the requirements of the bitshuffle
//      library such that the input/output is a multiple of 8. Some
//      ignored elements are appended to the end of the page if necessary
//      to meet this requirement.
//
//      This header field is the post-padding element count.
//
//    <elem_size_bytes> [32-bit]
//      The size of the elements, in bytes, as actually encoded. In the
//      case that all of the data in a page can fit into a smaller
//      integer type, then we may choose to encode that smaller type
//      to save CPU costs.
//
//      This is currently only implemented in the UINT32 page type.
//
//   NOTE: all on-disk ints are encoded little-endian
//
// 2. Element data
//
//    The header is followed by the bitshuffle-compressed element data.
//
template <LogicalType Type>
class BitshufflePageBuilder final : public PageBuilder {
    using CppType = StorageCppType<Type>;

public:
    explicit BitshufflePageBuilder(const PageBuilderOptions& options)
            : _max_count(options.data_page_size / SIZE_OF_TYPE) {
        // The buffer grows with the page (_reserve_for), up to the page size. Reserving the whole page up front cost
        // every column writer a page however few values it wrote: a flush of a flat JSON column split into thousands
        // of sub-columns reserved hundreds of MB for a few hundred rows.
        _data.reserve(_aligned_bytes(kInitialBufferBytes));
    }

    void reserve_head(uint8_t head_size) override {
        CHECK(_reserved_head_size == 0);
        _reserved_head_size = head_size;
    }

    bool is_page_full() override { return _count >= _max_count; }

    uint32_t add(const uint8_t* vals, uint32_t count) override {
        DCHECK(!_finished);
        uint32_t to_add = std::min<uint32_t>(_max_count - _count, count);
        size_t old_sz = _data.size();
        _reserve_for(old_sz + to_add * SIZE_OF_TYPE);
        _data.resize(old_sz + to_add * SIZE_OF_TYPE);
        memcpy(&_data[old_sz], vals, to_add * SIZE_OF_TYPE);
        _count += to_add;
        return to_add;
    }

    size_t add_one(const uint8_t* elem) {
        if (_max_count == _count) {
            return 0;
        }
        size_t old_sz = _data.size();
        _reserve_for(old_sz + SIZE_OF_TYPE);
        _data.resize(old_sz + SIZE_OF_TYPE);
        _count += 1;
        if constexpr (SIZE_OF_TYPE == 1) {
            *reinterpret_cast<uint8_t*>(&_data[old_sz]) = *elem;
            return 1;
        }
        if constexpr (SIZE_OF_TYPE == 2) {
            *reinterpret_cast<uint16_t*>(&_data[old_sz]) = *reinterpret_cast<const uint16_t*>(elem);
            return 1;
        }
        if constexpr (SIZE_OF_TYPE == 4) {
            *reinterpret_cast<uint32_t*>(&_data[old_sz]) = *reinterpret_cast<const uint32_t*>(elem);
            return 1;
        }
        if constexpr (SIZE_OF_TYPE == 8) {
            *reinterpret_cast<uint64_t*>(&_data[old_sz]) = *reinterpret_cast<const uint64_t*>(elem);
            return 1;
        }
        memcpy(&_data[old_sz], elem, SIZE_OF_TYPE);
        return 1;
    }

    faststring* finish() override {
        if (_count > 0) {
            _first_value = cell(0);
            _last_value = cell(_count - 1);
        }
        return _finish();
    }

    void reset() override {
        _count = 0;
        _data.clear();
        _finished = false;
        DCHECK_EQ(reinterpret_cast<uintptr_t>(_data.data()) & (alignof(CppType) - 1), 0)
                << "buffer must be naturally-aligned";
    }

    uint32_t count() const override { return _count; }

    uint64_t size() const override { return _data.size(); }

    // The capacity of the buffer the values are added to, for tests.
    size_t buffer_capacity() const { return _data.capacity(); }

    Status get_first_value(void* value) const override {
        DCHECK(_finished);
        if (_count == 0) {
            return Status::NotFound("page is empty");
        }
        memcpy(value, &_first_value, SIZE_OF_TYPE);
        return Status::OK();
    }

    Status get_last_value(void* value) const override {
        DCHECK(_finished);
        if (_count == 0) {
            return Status::NotFound("page is empty");
        }
        memcpy(value, &_last_value, SIZE_OF_TYPE);
        return Status::OK();
    }

    CppType cell(int idx) const {
        DCHECK_GE(idx, 0);
        CppType ret;
        memcpy(&ret, &_data[idx * SIZE_OF_TYPE], SIZE_OF_TYPE);
        return ret;
    }

private:
    // The bytes of a full page.
    size_t _max_bytes() const { return static_cast<size_t>(ALIGN_UP(_max_count, 8u)) * SIZE_OF_TYPE; }

    // |bytes| rounded up to whole groups of 8 values, at most a full page. _finish() pads the values to a multiple of
    // 8 with push_back(), which grows a buffer that has no room left by half and copies it; a buffer of whole groups
    // always has room for the padding. Rounded by division, not ALIGN_UP, which needs a power of two: a group of 8
    // DATE_V1 values is 24 bytes, of DECIMAL values 96.
    size_t _aligned_bytes(size_t bytes) const {
        const size_t group_bytes = 8 * SIZE_OF_TYPE;
        return std::min((bytes + group_bytes - 1) / group_bytes * group_bytes, _max_bytes());
    }

    // Makes room for |size| bytes: faststring::resize() grows to exactly the size asked, which would copy the page
    // for every value add_one() appends, so grow to twice the size asked, in whole groups of 8 values and never past
    // a full page. A batch the size of the last one then fits without another copy: two 4096-value add() calls of
    // BIGINT fill a page with one allocation and no copy.
    void _reserve_for(size_t size) {
        if (size > _data.capacity()) {
            _data.reserve(_aligned_bytes(std::max(size, std::min(size * 2, _max_bytes()))));
        }
    }

    faststring* _finish() {
        // Do padding so that the input num of element is multiple of 8.
        int num_elems_after_padding = ALIGN_UP(_count, 8U);
        int padding_elems = num_elems_after_padding - _count;
        int padding_bytes = padding_elems * SIZE_OF_TYPE;
        for (int i = 0; i < padding_bytes; i++) {
            _data.push_back(0);
        }

        _compressed_data.resize(_reserved_head_size + BITSHUFFLE_PAGE_HEADER_SIZE +
                                bitshuffle::compress_lz4_bound(num_elems_after_padding, SIZE_OF_TYPE, 0));

        uint8_t* compressed_data = _compressed_data.data() + _reserved_head_size;
        uint8_t* uncompressed_data = _data.data();

        int64_t bytes = bitshuffle::compress_lz4(uncompressed_data, &compressed_data[BITSHUFFLE_PAGE_HEADER_SIZE],
                                                 num_elems_after_padding, SIZE_OF_TYPE, 0);
        CHECK_GE(bytes, 0) << "Fail to bitshuffle compress, " << bitshuffle_error_msg(bytes);
        // update header
        encode_fixed32_le(&compressed_data[0], _count);
        encode_fixed32_le(&compressed_data[4], BITSHUFFLE_PAGE_HEADER_SIZE + bytes);
        encode_fixed32_le(&compressed_data[8], num_elems_after_padding);
        encode_fixed32_le(&compressed_data[12], SIZE_OF_TYPE);
        _finished = true;
        // before build(), update buffer length to the actual compressed size
        _compressed_data.resize(_reserved_head_size + BITSHUFFLE_PAGE_HEADER_SIZE + bytes);
        return &_compressed_data;
    }

    enum { SIZE_OF_TYPE = StorageCppTypeSize<Type> };
    static constexpr size_t kInitialBufferBytes = 1024;
    uint8_t _reserved_head_size{0};
    uint32_t _max_count;
    uint32_t _count{0};
    faststring _data;
    faststring _compressed_data;
    CppType _first_value;
    CppType _last_value;
    bool _finished{false};
};

template <LogicalType Type>
class BitShufflePageDecoder final : public PageDecoder {
    using CppType = StorageCppType<Type>;

public:
    BitShufflePageDecoder(Slice data) : _data(data) {}

    Status init() override {
        CHECK(!_parsed);
        if (_data.size < BITSHUFFLE_PAGE_HEADER_SIZE) {
            std::stringstream ss;
            ss << "file corruption: invalid data size:" << _data.size
               << ", header size:" << BITSHUFFLE_PAGE_HEADER_SIZE;
            return Status::InternalError(ss.str());
        }

        _num_elements = decode_fixed32_le((const uint8_t*)&_data[0]);
        _compressed_size = decode_fixed32_le((const uint8_t*)&_data[4]);
        _num_element_after_padding = decode_fixed32_le((const uint8_t*)&_data[8]);
        // Not ALIGN_UP(): its mask is 32-bit, so ALIGN_UP(0xffffffff, 8U) wraps
        // to 0 and would accept a corrupted page whose padded count is 0.
        // RoundUpToPowerOf2() rounds at full 64-bit width instead.
        if (_num_element_after_padding != static_cast<size_t>(BitUtil::RoundUpToPowerOf2(_num_elements, 8))) {
            std::stringstream ss;
            ss << "num of element information corrupted,"
               << " _num_element_after_padding:" << _num_element_after_padding << ", _num_elements:" << _num_elements;
            return Status::InternalError(ss.str());
        }
        _size_of_element = decode_fixed32_le((const uint8_t*)&_data[12]);
        switch (_size_of_element) {
        case 1:
        case 2:
        case 3:
        case 4:
        case 8:
        case 12:
        case 16:
        case 32:
            break;
        default:
            std::stringstream ss;
            ss << "invalid size_of_elem:" << _size_of_element;
            return Status::InternalError(ss.str());
        }

        // Currently, only the UINT32 block encoder supports expanding size:
        if (UNLIKELY(Type != TYPE_UNSIGNED_INT && _size_of_element != SIZE_OF_TYPE)) {
            std::stringstream ss;
            ss << "invalid size info. size of element:" << _size_of_element << ", SIZE_OF_TYPE:" << SIZE_OF_TYPE
               << ", type:" << Type;
            return Status::InternalError(ss.str());
        }
        if (UNLIKELY(_size_of_element > SIZE_OF_TYPE)) {
            std::stringstream ss;
            ss << "invalid size info. size of element:" << _size_of_element << ", SIZE_OF_TYPE:" << SIZE_OF_TYPE;
            return Status::InternalError(ss.str());
        }

        if (_data.size != _num_element_after_padding * _size_of_element + BITSHUFFLE_PAGE_HEADER_SIZE) {
            std::stringstream ss;
            ss << "Size information unmatched, _data.size:" << _data.size << ", _compressed_size is "
               << _compressed_size << ", _num_elements:" << _num_elements << ", expected size is "
               << _num_element_after_padding * _size_of_element + BITSHUFFLE_PAGE_HEADER_SIZE;
            return Status::InternalError(ss.str());
        }

        _parsed = true;
        return Status::OK();
    }

    Status seek_to_position_in_page(uint32_t pos) override {
        DCHECK(_parsed) << "Must call init()";
        DCHECK_LE(pos, _num_elements);
        if (pos > _num_elements) {
            std::string msg = strings::Substitute("invalid pos:$0, num_elements:$1", pos, _num_elements);
            return Status::InternalError(msg);
        }
        _cur_index = pos;
        return Status::OK();
    }

    Status seek_at_or_after_value(const void* value, bool* exact_match) override {
        DCHECK(_parsed) << "Must call init() firstly";

        if (_num_elements == 0) {
            return Status::NotFound("page is empty");
        }

        size_t left = 0;
        size_t right = _num_elements;

        // find the first value >= target. after loop,
        // - left == index of first value >= target when found
        // - left == _num_elements when not found (all values < target)
        while (left < right) {
            size_t mid = left + (right - left) / 2;
            const void* mid_value = get_data(mid * SIZE_OF_TYPE);
            if (TypeComparator<Type>::cmp(mid_value, value) < 0) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        if (left >= _num_elements) {
            return Status::NotFound("all value small than the value");
        }
        const void* find_value = get_data(left * SIZE_OF_TYPE);
        *exact_match = TypeComparator<Type>::cmp(find_value, value) == 0;

        _cur_index = left;
        return Status::OK();
    }

    void at_index(uint32_t idx, CppType* out) const {
        memcpy(out, &_data[BITSHUFFLE_PAGE_HEADER_SIZE + idx * SIZE_OF_TYPE], SIZE_OF_TYPE);
    }

    inline const void* get_data(size_t pos) {
        return static_cast<const void*>(&_data[pos + BITSHUFFLE_PAGE_HEADER_SIZE]);
    }

    Status next_batch(size_t* count, Column* dst) override;

    Status next_batch(const SparseRange<>& range, Column* dst) override;

    Status read_by_rowids(const ordinal_t first_ordinal_in_page, const rowid_t* rowids, size_t* count,
                          Column* column) override;

    uint32_t count() const override { return _num_elements; }

    uint32_t current_index() const override { return _cur_index; }

    EncodingTypePB encoding_type() const override { return BIT_SHUFFLE; }

    bool supports_read_by_rowids() const override { return true; }

private:
    void _copy_next_values(size_t n, void* data) {
        memcpy(data, get_data(_cur_index * SIZE_OF_TYPE), n * SIZE_OF_TYPE);
    }

    enum { SIZE_OF_TYPE = StorageCppTypeSize<Type> };

    Slice _data;
    uint32_t _num_elements{0};
    size_t _compressed_size{0};
    size_t _num_element_after_padding{0};

    int _size_of_element{0};
    size_t _cur_index{0};
    bool _parsed{false};
};

template <LogicalType Type>
inline Status BitShufflePageDecoder<Type>::next_batch(size_t* count, Column* dst) {
    SparseRange<> read_range;
    uint32_t begin = current_index();
    read_range.add(Range<>(begin, begin + *count));
    RETURN_IF_ERROR(next_batch(read_range, dst));
    *count = current_index() - begin;
    return Status::OK();
}

template <LogicalType Type>
inline Status BitShufflePageDecoder<Type>::next_batch(const SparseRange<>& range, Column* dst) {
    DCHECK(_parsed);
    if (PREDICT_FALSE(_cur_index >= _num_elements)) {
        return Status::OK();
    }

    size_t to_read = std::min(static_cast<size_t>(range.span_size()), static_cast<size_t>(_num_elements - _cur_index));
    SparseRangeIterator<> iter = range.new_iterator();
    while (to_read > 0) {
        _cur_index = iter.begin();
        Range<> r = iter.next(to_read);
        ContainerResource container(_page_handle, get_data(_cur_index * SIZE_OF_TYPE), r.span_size() * SIZE_OF_TYPE);
        int n = dst->append_numbers(container);
        DCHECK_EQ(r.span_size(), n);
        _cur_index += r.span_size();
        to_read -= r.span_size();
    }
    return Status::OK();
}

class BitShuffleRawDataVisitor final : public ColumnVisitorMutable {
public:
    BitShuffleRawDataVisitor(size_t add_count, size_t elem_size) : _add_count(add_count), _elem_size(elem_size) {}

    uint8_t* dst_raw() const { return _dst_raw; }
    size_t orig_size() const { return _orig_size; }

    Status visit(Int8Column* col) override { return visit_fixed(col); }
    Status visit(UInt8Column* col) override { return visit_fixed(col); }
    Status visit(Int16Column* col) override { return visit_fixed(col); }
    Status visit(UInt16Column* col) override { return visit_fixed(col); }
    Status visit(Int32Column* col) override { return visit_fixed(col); }
    Status visit(UInt32Column* col) override { return visit_fixed(col); }
    Status visit(Int64Column* col) override { return visit_fixed(col); }
    Status visit(UInt64Column* col) override { return visit_fixed(col); }
    Status visit(Int128Column* col) override { return visit_fixed(col); }
    Status visit(FloatColumn* col) override { return visit_fixed(col); }
    Status visit(DoubleColumn* col) override { return visit_fixed(col); }
    Status visit(DateColumn* col) override { return visit_fixed(col); }
    Status visit(TimestampColumn* col) override { return visit_fixed(col); }
    Status visit(DecimalColumn* col) override { return visit_fixed(col); }
    Status visit(Decimal32Column* col) override { return visit_fixed(col); }
    Status visit(Decimal64Column* col) override { return visit_fixed(col); }
    Status visit(Decimal128Column* col) override { return visit_fixed(col); }
    Status visit(Decimal256Column* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumn<int96_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumn<uint24_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumn<decimal12_t>* col) override { return visit_fixed(col); }

    Status visit(FixedLengthColumnBase<int8_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<uint8_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<int16_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<uint16_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<int32_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<uint32_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<int64_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<uint64_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<int128_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<int256_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<float>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<double>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<DateValue>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<DecimalV2Value>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<TimestampValue>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<int96_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<uint24_t>* col) override { return visit_fixed(col); }
    Status visit(FixedLengthColumnBase<decimal12_t>* col) override { return visit_fixed(col); }

private:
    template <typename ColType>
    Status visit_fixed(ColType* col) {
        using ValType = typename ColType::ValueType;
        if (UNLIKELY(sizeof(ValType) != _elem_size)) {
            return Status::NotSupported("element size mismatch");
        }
        _orig_size = col->size();
        col->resize_uninitialized(_orig_size + _add_count);
        _dst_raw = col->mutable_raw_data() + _orig_size * sizeof(ValType);
        return Status::OK();
    }

    size_t _add_count;
    size_t _elem_size;
    size_t _orig_size = 0;
    uint8_t* _dst_raw = nullptr;
};

template <LogicalType Type>
inline Status BitShufflePageDecoder<Type>::read_by_rowids(const ordinal_t first_ordinal_in_page, const rowid_t* rowids,
                                                          size_t* count, Column* column) {
    DCHECK(_parsed);
    if (PREDICT_FALSE(*count == 0)) {
        return Status::OK();
    }
    size_t total = *count;
    size_t read_count = 0;

    // rowids are sorted (callers partition them per page with lower_bound), so checking the first
    // element covers all of them. A violation means a caller bug; fail loudly instead of
    // skipping, because callers pair the decoded values with per-rowid null flags.
    if (UNLIKELY(total > 0 && rowids[0] < first_ordinal_in_page)) {
        return Status::Corruption(
                fmt::format("rowid {} precedes page first ordinal {}", rowids[0], first_ordinal_in_page));
    }

    if constexpr (!std::is_same_v<CppType, bool>) {
        if (LIKELY(!column->is_constant())) {
            NullableColumn* nullable_col = nullptr;
            Column* target_col = column;
            if (column->is_nullable()) {
                column->materialized_nullable();
                nullable_col = down_cast<NullableColumn*>(column);
                target_col = nullable_col->data_column_raw_ptr();
                DCHECK_EQ(target_col->size(), nullable_col->null_column()->size());
            }

            if (LIKELY(!target_col->is_nullable() && !target_col->is_constant())) {
                BitShuffleRawDataVisitor visitor(total, sizeof(CppType));
                if (LIKELY(target_col->accept_mutable(&visitor).ok())) {
                    uint8_t* dst_raw = visitor.dst_raw();
                    size_t orig_size = visitor.orig_size();
                    for (size_t i = 0; i < total; i++) {
                        ordinal_t ord = rowids[i] - first_ordinal_in_page;
                        if (UNLIKELY(ord >= _num_elements)) {
                            break;
                        }
                        std::memcpy(dst_raw + read_count * sizeof(CppType), get_data(ord * SIZE_OF_TYPE),
                                    sizeof(CppType));
                        read_count++;
                    }
                    if (read_count < total) {
                        target_col->resize(orig_size + read_count);
                    }
                    if (nullable_col != nullptr) {
                        nullable_col->null_column_data().resize(orig_size + read_count, 0);
                    }
                    *count = read_count;
                    return Status::OK();
                }
            }
        }
    }

    auto data = std::make_unique_for_overwrite<CppType[]>(total);
    for (size_t i = 0; i < total; i++) {
        ordinal_t ord = rowids[i] - first_ordinal_in_page;
        if (UNLIKELY(ord >= _num_elements)) {
            break;
        }
        data[read_count++] = *reinterpret_cast<const CppType*>(get_data(ord * SIZE_OF_TYPE));
    }

    if (read_count > 0) {
        size_t nappend = column->append_numbers(data.get(), SIZE_OF_TYPE * read_count);
        if (UNLIKELY(nappend != read_count)) {
            return Status::InternalError(
                    fmt::format("append_numbers failed, expected rows[{}], actual rows[{}]", read_count, nappend));
        }
    }
    *count = read_count;
    return Status::OK();
}

} // namespace starrocks
