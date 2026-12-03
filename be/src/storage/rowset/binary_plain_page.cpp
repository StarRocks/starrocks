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

#include "storage/rowset/binary_plain_page.h"

#ifdef __SSE4_2__
#include <emmintrin.h>
#endif

#ifndef BUILD_FORMAT_LIB
#include <jemalloc/jemalloc.h>
#endif

#include <algorithm>
#include <cstring>
#include <limits>
#include <sstream>
#include <type_traits>

#include "base/container/raw_container.h"
#include "base/simd/simd.h"
#include "base/testutil/sync_point.h"
#include "column/append_with_mask.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_rowset_fwd.h"
#include "gutil/casts.h"
#include "storage_primitive/column_predicate_factory.h"
#include "types/logical_type.h"

namespace starrocks {

void BinaryPlainPageBuilder::reset() {
    _offsets.clear();
    // The buffer grows as values are added; add() reserves each batch at once. Reserving the whole page up front cost
    // every column writer a page however few values it wrote, and a dictionary page is 1 MB: a flush of a flat JSON
    // column split into thousands of sub-columns reserved about 1 GB for a few hundred rows.
    _buffer.resize(_reserved_head_size);
    _next_offset = 0;
    _size_estimate = sizeof(uint32_t);
    _finished = false;
}

// Below the page the buffer at least doubles, so that values added in small batches (a nullable column adds each run of
// non-null values on its own) or one by one (a dictionary page) do not copy the page every time, and it stops at the
// page, the size main reserves for it. Past the page, for a value that does not fit in the page or for the trailer of
// a full page, it grows 1/16 more than it needs: room for the next pages to grow a little without a copy, and less than
// the tenth of the buffer left free that makes the column writer shrink a page it stores uncompressed, with a copy. A
// page that the column writer hands out uncompressed in a larger size class than its size needs is shrunk there
// (shrinking_saves_a_size_class()).
void BinaryPlainPageBuilder::_grow(size_t size) {
    size_t grown = _buffer.capacity() * 2;
    if (_options.data_page_size != 0) {
        if (size <= _options.data_page_size) {
            grown = std::min<size_t>(grown, _options.data_page_size);
        } else {
            grown = size + size / 16;
        }
    }
    _buffer.reserve(std::max(size, grown));
}

// A value that fills the page while the values still fit in it leaves the trailer to finish(), and the buffer grows at
// most to the page for the values. add() reserves each batch in a buffer below the page, so a data page only gets here
// in a buffer of the page or more, where the values fit and finish() copies the page once, as main does. A dictionary
// page, built one value at a time, stays in the builder until its segment ends: room for its trailer past the page
// would hold the next jemalloc size class, 1.25 MB against main's 1 MB, until then.
void BinaryPlainPageBuilder::_reserve_for_value(size_t page_end, size_t value_size) {
    const size_t values_end = _buffer.size() + value_size;
    if (_options.data_page_size != 0 && page_end - _reserved_head_size > _options.data_page_size &&
        values_end <= _options.data_page_size) {
        _reserve(values_end);
        return;
    }
    _grow(page_end);
}

// A page handed out uncompressed keeps its buffer until the segment is written, and the memory trackers count the
// jemalloc size class of the buffer, not its capacity. The room _grow() leaves past the page, a buffer that a longer
// page left behind, or doubling on a last page that never filled can each take the buffer into a larger class than the
// page needs while less than a tenth of it is free.
bool BinaryPlainPageBuilder::shrinking_saves_a_size_class(const faststring& page) const {
#ifdef BUILD_FORMAT_LIB
    // The Format SDK library links no jemalloc, and no memory tracker counts its allocations.
    return false;
#else
    return page.size() > 0 && je_nallocx(page.size(), 0) < je_nallocx(page.capacity(), 0);
#endif
}

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::init() {
    RETURN_IF(_parsed, Status::OK());

    if (_data.size < sizeof(uint32_t)) {
        std::stringstream ss;
        ss << "file corruption: not enough bytes for trailer in BinaryPlainPageDecoder ."
              "invalid data size:"
           << _data.size << ", trailer size:" << sizeof(uint32_t);
        return Status::Corruption(ss.str());
    }

    // Decode trailer. Whether the offset array is delta-encoded (string lengths) or absolute
    // offsets is determined by the column encoding (PLAIN_ENCODING_DELTA_OFFSET), passed in as
    // `_delta_offset`; the count field is a plain element count.
    _num_elems = decode_fixed32_le((const uint8_t*)&_data[_data.get_size() - sizeof(uint32_t)]);
    _offsets_pos = static_cast<uint32_t>(_data.get_size()) - (_num_elems + 1) * static_cast<uint32_t>(sizeof(uint32_t));
    if (!_delta_offset) {
        // Absolute offsets: alias directly into the page (zero-copy).
        _offsets_ptr = reinterpret_cast<uint32_t*>(_data.data + _offsets_pos);
    } else {
        // Delta-encoded: prefix-sum the on-disk deltas into an owned absolute-offset array so
        // that every other decoder method (which expects absolute offsets) is unchanged.
        const auto* const deltas = reinterpret_cast<const uint8_t*>(_data.data + _offsets_pos);
        _abs_offsets.resize(_num_elems);
        uint32_t acc = 0;
        for (uint32_t i = 0; i < _num_elems; i++) {
            acc += decode_fixed32_le(deltas + i * sizeof(uint32_t));
            _abs_offsets[i] = acc;
        }
        _offsets_ptr = _abs_offsets.data();
        _offsets_materialized = true;
    }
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

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::get_dict_filter_selection(const std::vector<const ColumnPredicate*>& predicates,
                                                               const uint8_t** selection, uint32_t* dict_size,
                                                               uint32_t* selected_count) const {
    DCHECK(_parsed);
    DCHECK(selection != nullptr);
    DCHECK(dict_size != nullptr);
    DCHECK(selected_count != nullptr);

    *dict_size = _num_elems;
    if (UNLIKELY(_num_elems == 0)) {
        *selection = nullptr;
        *selected_count = 0;
        return Status::OK();
    }

    if (!_dict_filter_cache_valid) {
        raw::stl_vector_resize_uninitialized(&_dict_filter_cache_selection, _num_elems);

        // NOTE:
        // compound_and_predicates_evaluate() (and ColumnPredicate::evaluate*) uses uint16_t [from,to) bounds, so we must
        // evaluate the dictionary in chunks when dict_size > 65535. This is correctness critical: otherwise the
        // truncated range would leave part of dict_selection as 0, causing over-filtering.

        constexpr uint32_t kMaxRowsPerEval = std::numeric_limits<uint16_t>::max(); // 65535
        std::vector<uint16_t> selected_idx(std::min(_num_elems, kMaxRowsPerEval));
        uint32_t begin = 0;
        while (begin < _num_elems) {
            const uint32_t end = std::min(_num_elems, begin + kMaxRowsPerEval);
            const uint32_t chunk_elems = end - begin;

            BinaryColumn::Offsets offsets;
            const uint32_t base_abs_off = offset_uncheck(static_cast<int>(begin));
            const uint32_t chunk_bytes = offset(static_cast<int>(end)) - base_abs_off;
            offsets.resize_uninitialized(chunk_elems + 1, chunk_bytes);
            offsets.visit_storage([&](auto& offsets_buf) {
                using OffsetValue = typename std::decay_t<decltype(offsets_buf)>::value_type;
                offsets_buf[0] = 0;
                // Intermediate offsets: i in (begin, end)
                for (uint32_t i = begin + 1; i < end; ++i) {
                    offsets_buf[i - begin] =
                            static_cast<OffsetValue>(offset_uncheck(static_cast<int>(i)) - base_abs_off);
                }
                offsets_buf[chunk_elems] = static_cast<OffsetValue>(chunk_bytes);
            });

            ContainerResource container(_page_handle, &_data[base_abs_off], chunk_bytes);
            auto dict_chunk_column = BinaryColumn::create(std::move(container), std::move(offsets));

            RETURN_IF_ERROR(compound_and_predicates_evaluate(
                    predicates, dict_chunk_column.get(), _dict_filter_cache_selection.data() + begin,
                    selected_idx.data(), 0, static_cast<uint16_t>(chunk_elems)));

            begin = end;
        }

        _dict_filter_cache_selected_count = SIMD::count_nonzero(_dict_filter_cache_selection.data(), _num_elems);
        _dict_filter_cache_valid = true;
    }

    *selection = _dict_filter_cache_selection.data();
    *selected_count = _dict_filter_cache_selected_count;
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::next_batch(size_t* count, Column* dst) {
    SparseRange<> read_range;
    uint32_t begin = current_index();
    read_range.add(Range<>(begin, begin + *count));
    RETURN_IF_ERROR(next_batch(read_range, dst));
    *count = current_index() - begin;
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::next_batch(const SparseRange<>& range, Column* dst) {
    DCHECK(_parsed);
    if (PREDICT_FALSE(_cur_idx >= _num_elems)) {
        return Status::OK();
    }

    size_t to_read = std::min(range.span_size(), _num_elems - _cur_idx);
    std::vector<Slice> strs;
    strs.reserve(to_read);
    SparseRangeIterator<> iter = range.new_iterator();
    if constexpr (Type == TYPE_CHAR) {
        while (to_read > 0) {
            _cur_idx = iter.begin();
            Range<> r = iter.next(to_read);
            size_t end = _cur_idx + r.span_size();
            for (; _cur_idx < end; _cur_idx++) {
                Slice s = string_at_index(_cur_idx);
                s.size = strnlen(s.data, s.size);
                strs.emplace_back(s);
            }
            to_read -= r.span_size();
        }
        if (dst->append_strings(strs)) {
            return Status::OK();
        }
    } else if constexpr (Type == TYPE_VARCHAR) {
        bool append_status = true;
        while (to_read > 0) {
            _cur_idx = iter.begin();
            Range<> r = iter.next(to_read);
            size_t end = _cur_idx + r.span_size();
            append_status &= append_range(_cur_idx, end, dst);
            to_read -= r.span_size();
            _cur_idx = end;
        }
        if (append_status) {
            return Status::OK();
        }
    } else {
        // other types
        while (to_read > 0) {
            _cur_idx = iter.begin();
            Range<> r = iter.next(to_read);
            size_t end = _cur_idx + r.span_size();
            for (; _cur_idx < end; _cur_idx++) {
                strs.emplace_back(string_at_index(_cur_idx));
            }
            to_read -= r.span_size();
        }
        if (range.size() == 1) {
            if (dst->append_continuous_strings(strs)) {
                return Status::OK();
            }
        } else if (dst->append_strings(strs)) {
            return Status::OK();
        }
    }
    return Status::InvalidArgument("Column::append_strings() not supported");
}

template <LogicalType Type>
bool BinaryPlainPageDecoder<Type>::append_range(uint32_t idx, uint32_t end, Column* dst) const {
    if constexpr (Type == TYPE_VARCHAR) {
        auto data_column = ColumnHelper::get_data_column(dst);
        auto& bytes = down_cast<BinaryColumn*>(data_column)->get_bytes();
        auto& offsets = down_cast<BinaryColumn*>(data_column)->get_offset();
        DCHECK_GE(offsets.size(), 1);

        const uint64_t begin_offset = offsets.back();
        size_t current_offset_sz = offsets.size();
        const uint32_t page_data_offset = offset_uncheck(idx);
        const uint32_t append_bytes_length = offset(end) - page_data_offset;
        const uint64_t final_offset = begin_offset + append_bytes_length;
        offsets.resize_uninitialized(current_offset_sz + end - idx, final_offset);
        offsets.visit_storage([&](auto& offsets_buf) {
            using OffsetValue = typename std::decay_t<decltype(offsets_buf)>::value_type;
            auto* dst_offsets = offsets_buf.data() + current_offset_sz;
            // vectorized loop
            for (uint32_t i = idx; i < end - 1; i++) {
#if __BYTE_ORDER == __LITTLE_ENDIAN
                auto offset = _offsets_ptr[i + 1];
#else
                // direct call offset_uncheck() will break auto-vectorized
                // maybe we can remove this condition compile after we upgrade the toolchain
                auto offset = offset_uncheck(i + 1);
#endif
                const uint64_t current_offset = begin_offset + static_cast<uint64_t>(offset - page_data_offset);
                *dst_offsets++ = static_cast<OffsetValue>(current_offset);
            }

            for (uint32_t i = end - 1; i < end; i++) {
                const uint64_t current_offset = begin_offset + static_cast<uint64_t>(offset(i + 1) - page_data_offset);
                *dst_offsets++ = static_cast<OffsetValue>(current_offset);
            }
        });

        size_t old_bytes_size = bytes.size();

        bytes.resize(old_bytes_size + append_bytes_length);
        // TODO: need did some optimize for large memory copy
        memcpy(bytes.data() + old_bytes_size, _data.get_data() + offset(idx), append_bytes_length);

        if (dst->is_nullable()) {
            auto& null_data = down_cast<NullableColumn*>(dst)->null_column_data();
            size_t null_data_size = null_data.size();
            down_cast<NullableColumn*>(dst)->null_column_data().resize(null_data_size + end - idx, 0);
        }

#ifndef NDEBUG
        dst->check_or_die();
#endif
        return true;
    } else {
        DCHECK(false) << "unreachable path";
        return false;
    }
}

template <LogicalType Type>
void BinaryPlainPageDecoder<Type>::batch_string_at_index(Slice* dst, const int32_t* idx, size_t size) const {
    // On macOS ARM64 with ASAN, the _parsed_datas optimization causes issues
    // where cached Slices may point to freed memory. Disable the optimization
    // and always use string_at_index for safety.
#ifdef __APPLE__
    for (int i = 0; i < size; ++i) {
        dst[i] = string_at_index(idx[i]);
    }
#else
    if (_parsed_datas.has_value()) {
        const std::vector<Slice>& parsed_data = *_parsed_datas;
        static_assert(sizeof(Slice) == sizeof(__int128));
#ifdef __SSE4_2__
        const Slice* parsed_data_ptr = parsed_data.data();
#pragma GCC unroll 2
        for (int i = 0; i < size; ++i) {
            DCHECK_LT(idx[i], parsed_data.size());
            __m128i slice = _mm_loadu_si128((__m128i_u*)(parsed_data_ptr + idx[i]));
            _mm_storeu_si128((__m128i_u*)(dst + i), slice);
        }
#else
        for (int i = 0; i < size; ++i) {
            DCHECK_LT(idx[i], parsed_data.size());
            dst[i] = parsed_data[idx[i]];
        }
#endif
    } else {
        for (int i = 0; i < size; ++i) {
            dst[i] = string_at_index(idx[i]);
        }
    }
#endif
}

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::next_batch_with_filter(
        Column* column, const SparseRange<>& range, const std::vector<const ColumnPredicate*>& compound_and_predicates,
        const uint8_t* null_data, uint8_t* selection, uint16_t* selected_idx) {
    DCHECK(null_data == nullptr || column->is_nullable());
    DCHECK(_parsed);
    if (PREDICT_FALSE(_cur_idx >= _num_elems)) {
        return Status::OK();
    }

    size_t to_read = std::min(range.span_size(), _num_elems - _cur_idx);
    SparseRangeIterator<> iter = range.new_iterator();
    size_t index = 0;
    while (to_read > 0) {
        _cur_idx = iter.begin();
        Range<> r = iter.next(to_read);
        size_t length = r.span_size();
        size_t end = _cur_idx + length;
        // null_data is indexed by the in-page ordinal (see PageDecoder::next_batch_with_filter), while selection and
        // selected_idx are packed by the rows read so far. A sparse range makes the two offsets differ.
        RETURN_IF_ERROR(next_range_with_filter(_cur_idx, end, column, compound_and_predicates,
                                               null_data != nullptr ? null_data + _cur_idx : nullptr, selection + index,
                                               selected_idx + index));
        index += length;
        to_read -= length;
        _cur_idx = end;
    }
    return Status::OK();
}

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::next_range_with_filter(
        uint32_t idx, uint32_t end, Column* dst, const std::vector<const ColumnPredicate*>& compound_and_predicates,
        const uint8_t* null, uint8_t* selection, uint16_t* selected_idx) {
    if constexpr (Type == TYPE_VARCHAR) {
        uint32_t num_rows = end - idx;
        if (num_rows == 0) {
            return Status::OK();
        }

        BinaryColumn::Offsets temp_offsets;
        temp_offsets.resize_uninitialized(num_rows + 1);
        auto* __restrict dest_offsets = temp_offsets.small_storage().data();
        dest_offsets[0] = 0;

        const uint32_t page_data_offset = offset_uncheck(idx);
#if __BYTE_ORDER == __LITTLE_ENDIAN
        const uint32_t* __restrict src_offsets = _offsets_ptr + idx + 1;
        uint32_t* __restrict out_offsets = dest_offsets + 1;
        const size_t count = (end - 1) - idx;
        for (size_t k = 0; k < count; ++k) {
            out_offsets[k] = src_offsets[k] - page_data_offset;
        }
#else
        for (uint32_t i = idx; i < end - 1; ++i) {
            dest_offsets[i - idx + 1] = offset_uncheck(i + 1) - page_data_offset;
        }
#endif
        dest_offsets[num_rows] = offset(end) - page_data_offset;

        size_t data_length = temp_offsets.back();
        const void* data_ptr = _data.get_data() + page_data_offset;

        // Create zero-copy BinaryColumn directly from page
        ContainerResource container(_page_handle, data_ptr, data_length);
        auto temp_data_column = BinaryColumn::create(container, std::move(temp_offsets));

        // Create temporary column for predicate evaluation
        ColumnPtr temp_eval_column;
        if (null != nullptr) {
            // If null data is provided, create a NullableColumn for predicate evaluation
            auto temp_null_column = NullColumn::create();
            temp_null_column->append_numbers(null, num_rows);
            temp_eval_column = NullableColumn::create(temp_data_column, temp_null_column);
        } else {
            // No null data, use data column directly
            temp_eval_column = temp_data_column;
        }

        // Evaluate predicates on the temporary column
        RETURN_IF_ERROR(compound_and_predicates_evaluate(compound_and_predicates, temp_eval_column.get(), selection,
                                                         selected_idx, 0, num_rows));

        uint32_t selected_count = SIMD::count_nonzero(selection, num_rows);
        if (selected_count == 0) {
            return Status::OK();
        }

        auto data_column = ColumnHelper::get_data_column(dst);
        RETURN_IF_ERROR(append_with_mask</*PositiveSelect=*/true>(data_column, *temp_data_column, selection, num_rows,
                                                                  selected_count));

        if (dst->is_nullable()) {
            auto* nullable_column = down_cast<NullableColumn*>(dst);
            if (null != nullptr) {
                // Append null flags for selected rows if null_data is provided
                auto* temp_nullable = down_cast<NullableColumn*>(temp_eval_column->as_mutable_raw_ptr());
                RETURN_IF_ERROR(append_with_mask</*PositiveSelect=*/true>(nullable_column->null_column_raw_ptr(),
                                                                          *temp_nullable->null_column(), selection,
                                                                          num_rows, selected_count));
                nullable_column->update_has_null();
            } else {
                // The page has no null flags (all values are not-null), but destination can still be nullable.
                // Keep its null column in sync with selected rows.
                nullable_column->null_column_raw_ptr()->resize(nullable_column->null_column_raw_ptr()->size() +
                                                               selected_count);
            }
        }

#ifndef NDEBUG
        dst->check_or_die();
#endif
        return Status::OK();
    } else {
        DCHECK(false) << "unreachable path";
        return Status::InternalError("BinaryPlainPageDecoder::next_range_with_filter error!");
    }
}

template <LogicalType Type>
Status BinaryPlainPageDecoder<Type>::read_by_rowids(const ordinal_t first_ordinal_in_page, const rowid_t* rowids,
                                                    size_t* count, Column* column) {
    DCHECK(_parsed);
    if (PREDICT_FALSE(*count == 0)) {
        return Status::OK();
    }
    size_t total = *count;
    static_assert(sizeof(Slice) == sizeof(int128_t));
    auto slices_data = std::make_unique_for_overwrite<uint8_t[]>(total * sizeof(Slice));
    Slice* slices = reinterpret_cast<Slice*>(slices_data.get());
    if constexpr (Type == TYPE_CHAR) {
        for (size_t i = 0; i < total; i++) {
            ordinal_t ord = rowids[i] - first_ordinal_in_page;
            if (UNLIKELY(ord >= _num_elems)) {
                total = i;
                break;
            }
            Slice element = string_at_index(ord);
            element.size = strnlen(element.data, element.size);
            slices[i] = element;
        }
    } else {
        for (size_t i = 0; i < total; i++) {
            ordinal_t ord = rowids[i] - first_ordinal_in_page;
            if (UNLIKELY(ord >= _num_elems)) {
                total = i;
                break;
            }
            slices[i] = string_at_index(ord);
        }
    }

    SliceContainerAdaptor adaptor(slices, total);
    if (column->append_strings(adaptor)) {
        *count = total;
        if constexpr (Type == TYPE_GEOGRAPHY || Type == TYPE_GEOMETRY) {
            if (total != 0) {
                TEST_SYNC_POINT_CALLBACK("BinaryPlainPageDecoder::read_by_rowids:geo", count);
            }
        }
        return Status::OK();
    }
    return Status::InvalidArgument("Column::append_strings() not supported");
}

template <LogicalType Type>
bool BinaryPlainPageDecoder<Type>::supports_read_by_rowids() const {
    return Type == TYPE_VARCHAR || Type == TYPE_GEOGRAPHY || Type == TYPE_GEOMETRY;
}

template class BinaryPlainPageDecoder<TYPE_CHAR>;
template class BinaryPlainPageDecoder<TYPE_VARCHAR>;
template class BinaryPlainPageDecoder<TYPE_HLL>;
template class BinaryPlainPageDecoder<TYPE_OBJECT>;
template class BinaryPlainPageDecoder<TYPE_PERCENTILE>;
template class BinaryPlainPageDecoder<TYPE_JSON>;
template class BinaryPlainPageDecoder<TYPE_VARBINARY>;
template class BinaryPlainPageDecoder<TYPE_GEOGRAPHY>;
template class BinaryPlainPageDecoder<TYPE_GEOMETRY>;

} // namespace starrocks
