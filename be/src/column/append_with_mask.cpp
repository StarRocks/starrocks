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

#include "column/append_with_mask.h"

#include <algorithm>
#include <cstring>
#include <optional>
#include <type_traits>

#include "base/simd/filter.h"
#include "base/simd/mask_select.h"
#include "base/simd/simd.h"
#include "column/adaptive_nullable_column.h"
#include "column/array_column.h"
#include "column/column.h"
#include "column/const_column.h"
#include "column/decimalv3_column.h"
#include "column/file_column.h"
#include "column/json_column.h"
#include "column/map_column.h"
#include "column/object_column.h"
#include "column/struct_column.h"
#include "column/variant_column.h"
#include "gutil/strings/fastmem.h"

namespace starrocks {

template <bool PositiveSelect>
AppendWithMaskVisitor<PositiveSelect>::AppendWithMaskVisitor(const Column& src, const uint8_t* mask, size_t count,
                                                             std::optional<size_t> precomputed_selected)
        : Base(this), _src(src), _mask(mask), _count(count), _selected_count(precomputed_selected) {}

template <bool PositiveSelect>
Status AppendWithMaskVisitor<PositiveSelect>::do_visit(NullableColumn* column) {
    if (_mask == nullptr || _count == 0) {
        return Status::OK();
    }

    size_t selected = count_selected();
    if (selected == 0) {
        return Status::OK();
    }

    auto* nullable_column = column;

    if (_src.only_null()) {
        nullable_column->append_nulls(selected);
        return Status::OK();
    }

    const auto* src_column = _src.is_nullable() ? down_cast<const NullableColumn*>(&_src) : nullptr;

    if (selected == _count) {
        nullable_column->append(_src, 0, _count);
        return Status::OK();
    }

    size_t orig_size = nullable_column->null_column()->size();

    if (src_column != nullptr) {
        if (!src_column->has_null()) {
            nullable_column->null_column_raw_ptr()->resize(orig_size + selected);
            RETURN_IF_ERROR(apply(nullable_column->data_column_raw_ptr(), src_column->data_column().get(), selected));
        } else {
            RETURN_IF_ERROR(apply(nullable_column->data_column_raw_ptr(), src_column->data_column().get(), selected));
            RETURN_IF_ERROR(apply(nullable_column->null_column_raw_ptr(), src_column->null_column().get(), selected));
            size_t appended = nullable_column->null_column()->size() - orig_size;
            if (appended != 0) {
                const auto null_data = nullable_column->null_column()->immutable_data();
                bool has_new_null =
                        SIMD::contain_nonzero(null_data, orig_size, appended) || nullable_column->has_null();
                nullable_column->set_has_null(has_new_null);
            }
        }
    } else {
        nullable_column->null_column_raw_ptr()->resize(orig_size + selected);
        RETURN_IF_ERROR(apply(nullable_column->data_column_raw_ptr(), &_src, selected));
    }

    DCHECK_EQ(nullable_column->null_column()->size(), nullable_column->data_column()->size());
    return Status::OK();
}

template <bool PositiveSelect>
Status AppendWithMaskVisitor<PositiveSelect>::do_visit(BinaryColumn* column) {
    return append_binary(column);
}

template <bool PositiveSelect>
bool AppendWithMaskVisitor<PositiveSelect>::is_selected(uint8_t value) const {
    if constexpr (PositiveSelect) {
        return value != 0;
    } else {
        return value == 0;
    }
}

template <bool PositiveSelect>
size_t AppendWithMaskVisitor<PositiveSelect>::count_selected() const {
    if (_mask == nullptr || _count == 0) {
        return 0;
    }
    if (_selected_count.has_value()) {
        DCHECK_EQ(*_selected_count,
                  PositiveSelect ? SIMD::count_nonzero(_mask, _count) : (_count - SIMD::count_nonzero(_mask, _count)));
        return *_selected_count;
    }
    size_t selected = SIMD::count_nonzero(_mask, _count);
    _selected_count = PositiveSelect ? selected : (_count - selected);
    return *_selected_count;
}

template <bool PositiveSelect>
template <typename F>
void AppendWithMaskVisitor<PositiveSelect>::for_each_selected_range(F&& f) const {
    // Look at 8 mask bytes at a time: a fully selected block is one range, and the rows of a mixed block are
    // visited one by one without a branch per row. Searching for longer runs is slower on random masks.
    constexpr uint64_t kLow7Bits = 0x7f7f7f7f7f7f7f7fULL;
    constexpr uint64_t kHighBit = 0x8080808080808080ULL;
    size_t i = 0;
    for (; i + 8 <= _count; i += 8) {
        uint64_t word;
        std::memcpy(&word, _mask + i, sizeof(word));
        // The high bit of each byte tells whether that row is selected.
        uint64_t selected = (((word & kLow7Bits) + kLow7Bits) | word) & kHighBit;
        if constexpr (!PositiveSelect) {
            selected ^= kHighBit;
        }
        if (selected == kHighBit) {
            f(i, i + 8);
            continue;
        }
        for (; selected != 0; selected &= selected - 1) {
            const size_t row = i + (__builtin_ctzll(selected) >> 3);
            f(row, row + 1);
        }
    }
    for (; i < _count; ++i) {
        if (is_selected(_mask[i])) {
            f(i, i + 1);
        }
    }
}

template <bool PositiveSelect>
template <typename T>
Status AppendWithMaskVisitor<PositiveSelect>::append_fixed_length(FixedLengthColumnBase<T>* column) {
    if (_mask == nullptr || _count == 0) {
        return Status::OK();
    }

    auto* src_column = dynamic_cast<const FixedLengthColumnBase<T>*>(&_src);
    if (src_column == nullptr) {
        append_fallback(column);
        return Status::OK();
    }

    size_t selected = count_selected();
    if (selected == 0) {
        return Status::OK();
    }

    auto& data = column->get_data();
    size_t orig_size = data.size();
    const T* __restrict src_data = reinterpret_cast<const T*>(src_column->raw_data());

    if (selected == _count) {
        raw::stl_vector_resize_uninitialized(&data, orig_size + _count);
        auto* __restrict dest = data.data() + orig_size;
        std::memcpy(dest, src_data, _count * sizeof(T));
        return Status::OK();
    }

    const size_t new_size = orig_size + selected;

    if constexpr (PositiveSelect && sizeof(T) <= 32) {
        constexpr size_t kMinSimdBatchSize = 32;
        // Room for everything filter_range may write, which is never past the first _count elements.
        const size_t padded_size = orig_size + std::min(_count, selected + SIMD::Filter::kMaxOverStoreElems<T>);
        // When only the pad does not fit, use sparse_filter, which never over-stores, instead of
        // reallocating the whole column.
        const bool realloc_only_for_pad = data.capacity() >= new_size && data.capacity() < padded_size;
        if (_count >= kMinSimdBatchSize && selected * 20 >= _count && !realloc_only_for_pad) {
            // Make room for the pad with resize() rather than reserve(): reserve() allocates exactly what is
            // asked for, so repeated small appends would reallocate and copy the column every time.
            raw::stl_vector_resize_uninitialized(&data, padded_size);
            SIMD::Filter::filter_range(data.data() + orig_size, src_data, _mask, 0, _count);
            // Drop the pad only after the kernel has run, so that all its stores are within size().
            data.resize(new_size);
            return Status::OK();
        }
    }

    raw::stl_vector_resize_uninitialized(&data, new_size);
    SIMD::sparse_filter<PositiveSelect>(data.data() + orig_size, src_data, _mask, _count);
    return Status::OK();
}

template <bool PositiveSelect>
Status AppendWithMaskVisitor<PositiveSelect>::append_binary(BinaryColumn* column) {
    if (_mask == nullptr || _count == 0) {
        return Status::OK();
    }

    auto* src_column = dynamic_cast<const BinaryColumn*>(&_src);
    if (src_column == nullptr) {
        append_fallback(column);
        return Status::OK();
    }

    size_t selected = count_selected();
    if (selected == 0) {
        return Status::OK();
    }

    if (selected == _count) {
        column->append(*src_column, 0, _count);
        return Status::OK();
    }

    const auto& src_offsets = src_column->get_offset();
    const auto* src_bytes = src_column->raw_bytes();

    size_t total_bytes = 0;
    src_offsets.visit_storage([&](const auto& src_offsets_buf) {
        const auto* __restrict src_offsets_data = src_offsets_buf.data();
        for (size_t i = 0; i < _count; ++i) {
            total_bytes += is_selected(_mask[i]) ? src_offsets_data[i + 1] - src_offsets_data[i] : 0;
        }
    });

    auto& offsets = column->get_offset();
    auto& bytes = column->get_bytes();
    size_t old_rows = offsets.size() - 1;
    size_t old_bytes = bytes.size();
    offsets.resize_uninitialized(old_rows + selected + 1, old_bytes + total_bytes);
    bytes.resize(old_bytes + total_bytes);

    auto* dest_bytes = bytes.data() + old_bytes;

    using Offsets = BinaryColumn::Offsets;
    Offsets::visit_storage_pair(offsets, src_offsets, [&](auto& dst_offsets_buf, const auto& src_offsets_buf) {
        using DstValue = typename std::decay_t<decltype(dst_offsets_buf)>::value_type;
        const auto* __restrict src_offsets_data = src_offsets_buf.data();
        auto* __restrict dest_offsets = dst_offsets_buf.data() + old_rows + 1;

        uint64_t current_offset = old_bytes;
        dst_offsets_buf[old_rows] = static_cast<DstValue>(current_offset);
        for_each_selected_range([&](size_t begin, size_t end) {
            const uint64_t start = src_offsets_data[begin];
            const uint64_t len = src_offsets_data[end] - start;
            strings::memcpy_inlined(dest_bytes + (current_offset - old_bytes), src_bytes + start, len);
            for (size_t i = begin; i < end; ++i) {
                *dest_offsets++ = static_cast<DstValue>(current_offset + (src_offsets_data[i + 1] - start));
            }
            current_offset += len;
        });
    });

    column->invalidate_slice_cache();
    return Status::OK();
}

template <bool PositiveSelect>
Status AppendWithMaskVisitor<PositiveSelect>::apply(Column* dst, const Column* src,
                                                    std::optional<size_t> precomputed_selected) {
    return append_with_mask<PositiveSelect>(dst, *src, _mask, _count, precomputed_selected);
}

template <bool PositiveSelect>
template <typename ColumnType>
void AppendWithMaskVisitor<PositiveSelect>::append_fallback(ColumnType* column) {
    if (_mask == nullptr || _count == 0) {
        return;
    }
    for (size_t i = 0; i < _count; ++i) {
        if (is_selected(_mask[i])) {
            column->append(_src, i, 1);
        }
    }
}

template <bool PositiveSelect>
Status append_with_mask(Column* dst, const Column& src, const uint8_t* mask, size_t count,
                        std::optional<size_t> precomputed_selected) {
    if (dst == nullptr || count == 0) {
        return Status::OK();
    }
    AppendWithMaskVisitor<PositiveSelect> visitor(src, mask, count, precomputed_selected);
    return dst->accept_mutable(&visitor);
}

// Explicit instantiations

template class AppendWithMaskVisitor<true>;
template class AppendWithMaskVisitor<false>;

template Status append_with_mask<true>(Column*, const Column&, const uint8_t*, size_t, std::optional<size_t>);
template Status append_with_mask<false>(Column*, const Column&, const uint8_t*, size_t, std::optional<size_t>);

} // namespace starrocks
