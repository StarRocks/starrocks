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

#include "exprs/string_functions.h"

#include "base/hs_platform.h"
#include "base/utility/defer_op.h"
#include "column/bytes.h"
#include "function_context.h"

#ifdef __x86_64__
#include <immintrin.h>
#include <mmintrin.h>
#endif

#include <unicode/ucasemap.h>
#include <unicode/uchar.h>
#include <unicode/unistr.h>
#include <unicode/urename.h>
#include <unicode/utf8.h>
#include <unicode/utypes.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <iomanip>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>

#include "base/container/raw_container.h"
#include "base/crypto/blake3_hash.h"
#include "base/crypto/sm3.h"
#include "base/string/string_search.hpp"
#include "base/string/utf8.h"
#include "base/string/utf8_encoding.h"
#include "base/types/int128.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/nullable_column.h"
#include "common/compiler_util.h"
#include "common/constexpr.h"
#include "common/status.h"
#include "common/storage_define.h"
#include "exprs/binary_function.h"
#include "exprs/math_functions.h"
#include "exprs/regexp_split.h"
#include "exprs/unary_function.h"
#include "gutil/strings/escaping.h"
#include "gutil/strings/fastmem.h"
#include "gutil/strings/strip.h"
#include "gutil/strings/substitute.h"
#include "runtime/exception.h"
#include "runtime/runtime_state.h"

namespace starrocks {
// A regex to match any regex pattern is equivalent to a substring search.
static const RE2 SUBSTRING_RE(R"((?:\.\*)*([^\.\^\{\[\(\|\)\]\}\+\*\?\$\\]+)(?:\.\*)*)", re2::RE2::Quiet);
// A strict fixed literal regex contains only normal characters without any regex special characters.
static const RE2 FIXED_LITERAL_RE(R"(^[^\.\^\{\[\(\|\)\]\}\+\*\?\$\\]+$)", re2::RE2::Quiet);

#define THROW_RUNTIME_ERROR_IF_EXCEED_LIMIT(col, func_name)                        \
    if (UNLIKELY(!col->capacity_limit_reached().ok())) {                           \
        col->as_mutable_raw_ptr()->reset_column();                                 \
        throw RuntimeException("binary column exceed 4G in function " #func_name); \
    }

#define RETURN_COLUMN(stmt, func_name)                                    \
    auto VARNAME_LINENUM(res) = stmt;                                     \
    THROW_RUNTIME_ERROR_IF_EXCEED_LIMIT(VARNAME_LINENUM(res), func_name); \
    return VARNAME_LINENUM(res);

// 4 GiB cap for speculative initial byte-buffer reservations in string functions.
constexpr size_t STRING_FUNCTION_INITIAL_RESERVE_LIMIT = static_cast<size_t>(UINT32_MAX) + 1;
// 16 MiB threshold for concat/concat_ws small-output fast paths.
constexpr size_t CONCAT_SMALL_OPTIMIZE_THRESHOLD = 16 << 20;

static inline size_t capped_string_function_initial_reserve(size_t size) {
    return std::min(size, STRING_FUNCTION_INITIAL_RESERVE_LIMIT);
}

// ascii_substr_per_slice can compute substr directly via pointer arithmetics
// if s is an ASCII string, so it is faster than its utf8 counterparts significantly.
//
// template parameters
// - off_off_negative: true if off < 0, otherwise false; used for substr_const and right_const
//   optimization in which cases the off is a constant.
// - allow_out_of_left_bound: for substr and left functions, it's always false; for right function,
//   it's always true, because the n > char_length(s) in right(s, n) is legal and return the
//   entire s.
// - EmptyOp, NonEmptyOp: type of empty_op and type of non_empty_op
// - Args: variadic parameter type for empty_op and non_empty_op
//
// function parameters
// - s, off, len: parameters for substr(s, off, len); when off > 0, from left side on, counting from
//   1 till n (inclusive) locates the start of the substr; when off < 0, scan from right side on,
//   counting from 1 till abs(n) (inclusive) locates the start.
//   based 1 from left side; when off < 0,
// - empty_op: invoked when result is a empty string;
// - non_empty_op: invoked when result is non-empty string;
// - args: extra variadic arguments to emtpy_op and non_empty_op;
template <bool off_is_negative, bool allow_out_of_left_bound, typename EmptyOp, typename NonEmptyOp, typename... Args>
static inline void ascii_substr_per_slice(Slice* s, int off, int len, EmptyOp empty_op, NonEmptyOp non_empty_op,
                                          Args&&... args) {
    const char* begin = s->data;
    // Positions are 64-bit: a string may be 2 GiB or longer, past what int off and len can reach.
    const auto size = static_cast<int64_t>(s->size);
    int64_t from_pos = off;
    if constexpr (off_is_negative) {
        // negative offset, count bytes from right side;
        from_pos = from_pos + size;
        if constexpr (allow_out_of_left_bound) {
            from_pos = std::max<int64_t>(0, from_pos);
        }
        if (UNLIKELY(from_pos < 0)) {
            empty_op(std::forward<Args>(args)...);
            return;
        }
    } else {
        from_pos -= 1;
        if (UNLIKELY(from_pos >= size)) {
            empty_op(std::forward<Args>(args)...);
            return;
        }
    }
    // set end to s.size when end exceeds the string tail.
    int64_t to_pos = from_pos + len;
    if (to_pos < 0 || to_pos > size) {
        to_pos = size;
    }
    // In GCC 7.3, inserting uint8_t* iterator into std::vector<uint8_t> is +65% faster than
    // other iterators, such as char*, int8_t* and default(no type casting);
    // but in GCC 10.0.0.2, uint8_t* is very slow.
    non_empty_op((uint8_t*)begin + from_pos, (uint8_t*)begin + to_pos, std::forward<Args>(args)...);
}

// utf8_substr_from_left_per_slice scans utf8 string from left to right to compute the substr in
// case that the origin off argument to substr is positive integer.
//
// template parameters:
// - EmptyOp, NonEmptyOp, Args: type of empty_op, non_empty_op and args.
//
// function parameters:
// - s, off, len: off equals to substract 1 from origin off argument to substr, off = 0 means
//   the first utf8 char of the utf8 string.
// - empty_op: invoked when result is a empty string;
// - non_empty_op: invoked when result is non-empty string;
// - args: extra variadic arguments to emtpy_op and non_empty_op;
template <typename EmptyOp, typename NonEmptyOp, typename... Args>
static inline void utf8_substr_from_left_per_slice(Slice* s, int off, int len, EmptyOp empty_op,
                                                   NonEmptyOp non_empty_op, Args&&... args) {
    const char* begin = s->data;
    const char* end = s->data + s->size;
    const char* from_ptr = skip_leading_utf8(begin, end, off);
    const char* to_ptr = end;
    if (from_ptr >= end) {
        empty_op(std::forward<Args>(args)...);
        return;
    } else {
        to_ptr = skip_leading_utf8(from_ptr, end, len);
    }
    non_empty_op((uint8_t*)from_ptr, (uint8_t*)to_ptr, std::forward<Args>(args)...);
}

// utf8_substr_from_right_per_slice scans utf8 string from right to left to compute the substr in
// case that the origin off argument is negative integer and abs(off) > 32; when abs(off) <= 32,
// a small array on stack is used to compute start pointer in byte string for each utf8 chars, then
// compute substr from this array, for short strings, this optimization has a good performance.
//
// template parameters
// - off_off_negative: true if off < 0, otherwise false; used for substr_const and right_const
//   optimization in which cases the off is a constant.
// - allow_out_of_left_bound: for substr and left functions, it's always false; for right function,
//   it's always true, because the n > char_length(s) in right(s, n) is legal and return the
//   entire s.
// - EmptyOp, NonEmptyOp: type of empty_op and type of non_empty_op
// - Args: variadic parameter type for empty_op and non_empty_op
//
// function parameters
// - s, off, len: off is absolute value of the origin off argument to substr, off = 1 means the
//   last utf8 char of the utf8 string.
// - empty_op: invoked when result is a empty string;
// - non_empty_op: invoked when result is non-empty string;
// - args: extra variadic arguments to emtpy_op and non_empty_op;
template <bool allow_out_of_left_bound, typename EmptyOp, typename NonEmptyOp, typename... Args>
static inline void utf8_substr_from_right_per_slice(Slice* s, int off, int len, EmptyOp empty_op,
                                                    NonEmptyOp non_empty_op, Args&&... args) {
    const char* begin = s->data;
    const char* end = s->data + s->size;
    if (off > s->size) {
        if (allow_out_of_left_bound) {
            non_empty_op((uint8_t*)begin, (uint8_t*)end, std::forward<Args>(args)...);
        } else {
            empty_op(std::forward<Args>(args)...);
        }
        return;
    }

    // if string size is less than SMALL_INDEX_MAX, using small_index is faster than
    // skip_trailing_utf8 significantly; however, in case of string size greater than
    // SMALL_INDEX_MAX, skip_trailing_utf8 is efficient.
    constexpr size_t SMALL_INDEX_MAX = 32;
    uint8_t small_index[SMALL_INDEX_MAX] = {0};
    if (s->size <= SMALL_INDEX_MAX) {
        auto small_index_size = get_utf8_small_index(*s, small_index);
        if (off > small_index_size) {
            if constexpr (allow_out_of_left_bound) {
                non_empty_op((uint8_t*)begin, (uint8_t*)end, std::forward<Args>(args)...);
            } else {
                empty_op(std::forward<Args>(args)...);
            }
            return;
        }
        auto from_idx = small_index_size - off;
        const char* from_ptr = begin + small_index[from_idx];
        const char* to_ptr = end;
        // take the first `len` bytes from the trailing `off` bytes, so if
        // len >= off, at most `off` bytes can be taken.
        auto to_idx = from_idx + len;
        if (len < off) {
            to_ptr = begin + small_index[to_idx];
        }
        non_empty_op((uint8_t*)from_ptr, (uint8_t*)to_ptr, std::forward<Args>(args)...);
    } else {
        const char* from_ptr = skip_trailing_utf8(end, begin, off);
        if (from_ptr < begin) {
            if constexpr (allow_out_of_left_bound) {
                non_empty_op((uint8_t*)begin, (uint8_t*)end, std::forward<Args>(args)...);
            } else {
                empty_op(std::forward<Args>(args)...);
            }
            return;
        }
        const char* to_ptr = end;
        if (len < end - from_ptr) {
            to_ptr = skip_leading_utf8(from_ptr, end, len);
        }
        non_empty_op((uint8_t*)from_ptr, (uint8_t*)to_ptr, std::forward<Args>(args)...);
    }
}

static inline void binary_column_empty_op(Bytes* bytes, Offsets* offsets, size_t i) {
    offsets->set(i + 1, bytes->size());
}

static inline void binary_column_non_empty_op(uint8_t* begin, uint8_t* end, Bytes* bytes, Offsets* offsets, size_t i) {
    bytes->insert(bytes->end(), begin, end);
    offsets->set(i + 1, bytes->size());
}

template <typename OffsetValue>
static inline void binary_column_empty_op_fast(Bytes* bytes, OffsetValue* offsets, size_t i) {
    offsets[i + 1] = static_cast<OffsetValue>(bytes->size());
}

template <typename OffsetValue>
static inline void binary_column_non_empty_op_fast(uint8_t* begin, uint8_t* end, Bytes* bytes, OffsetValue* offsets,
                                                   size_t i) {
    bytes->insert(bytes->end(), begin, end);
    offsets[i + 1] = static_cast<OffsetValue>(bytes->size());
}

// max_bytes bounds the size of the result. When it is within the initial reservation limit, the bytes are sized for it
// once and each result is copied in through a pointer: appending it with bytes->insert() costs a call that is not
// inlined, for every row.
template <bool off_is_negative, bool allow_out_of_left_bound>
static inline void ascii_substr(const BinaryColumn* src, Bytes* bytes, Offsets* offsets, int off, int len,
                                size_t max_bytes) {
    const auto size = src->size();
    if (UNLIKELY(max_bytes > STRING_FUNCTION_INITIAL_RESERVE_LIMIT)) {
        offsets->visit_storage([&](auto& dst_offsets) {
            using DstOffset = typename std::decay_t<decltype(dst_offsets)>::value_type;
            auto* __restrict dst_offset_data = dst_offsets.data();
            for (size_t i = 0; i < size; ++i) {
                auto s = src->get_slice(i);
                ascii_substr_per_slice<off_is_negative, allow_out_of_left_bound>(
                        &s, off, len, binary_column_empty_op_fast<DstOffset>,
                        binary_column_non_empty_op_fast<DstOffset>, bytes, dst_offset_data, i);
            }
        });
        return;
    }
    const size_t start = bytes->size();
    bytes->resize(start + max_bytes);
    uint8_t* const data = bytes->data();
    uint8_t* out = data + start;
    offsets->visit_storage([&](auto& dst_offsets) {
        using DstOffset = typename std::decay_t<decltype(dst_offsets)>::value_type;
        auto* __restrict dst_offset_data = dst_offsets.data();
        for (size_t i = 0; i < size; ++i) {
            auto s = src->get_slice(i);
            ascii_substr_per_slice<off_is_negative, allow_out_of_left_bound>(
                    &s, off, len, [&]() { dst_offset_data[i + 1] = static_cast<DstOffset>(out - data); },
                    [&](uint8_t* begin, uint8_t* end) {
                        const size_t n = end - begin;
                        strings::memcpy_inlined(out, begin, n);
                        out += n;
                        dst_offset_data[i + 1] = static_cast<DstOffset>(out - data);
                    });
        }
    });
    DCHECK_LE(static_cast<size_t>(out - data), start + max_bytes);
    bytes->resize(out - data);
}

static inline void utf8_substr_from_left(const BinaryColumn* src, Bytes* bytes, Offsets* offsets, int off, int len) {
    const auto size = src->size();
    size_t i = 0;
    for (; i < size; ++i) {
        auto s = src->get_slice(i);
        utf8_substr_from_left_per_slice(&s, off, len, binary_column_empty_op, binary_column_non_empty_op, bytes,
                                        offsets, i);
    }
}

template <bool allow_out_of_left_bound>
static inline void utf8_substr_from_right(const BinaryColumn* src, Bytes* bytes, Offsets* offsets, int off, int len) {
    const auto size = src->size();
    size_t i = 0;
    for (; i < size; ++i) {
        auto s = src->get_slice(i);
        utf8_substr_from_right_per_slice<allow_out_of_left_bound>(&s, off, len, binary_column_empty_op,
                                                                  binary_column_non_empty_op, bytes, offsets, i);
    }
}

Status StringFunctions::sub_str_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new SubstrState();
    context->set_function_state(scope, state);

    // Don't improve for const string, which is rare case.
    if (context->is_constant_column(0)) {
        return Status::OK();
    }

    // TODO(kks): improve this case if necessary
    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    // TODO(kks): improve this case if necessary
    if (context->get_num_args() == 3 && !context->is_notnull_constant_column(2)) {
        return Status::OK();
    }

    state->is_const = true;

    ColumnPtr column_pos = context->get_constant_column(1);
    state->pos = ColumnHelper::get_const_value<TYPE_INT>(column_pos);

    if (context->get_num_args() == 3) {
        ColumnPtr column_len = context->get_constant_column(2);
        state->len = ColumnHelper::get_const_value<TYPE_INT>(column_len);
    }

    return Status::OK();
}

Status unregister_substr_state(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<SubstrState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

Status StringFunctions::sub_str_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    return unregister_substr_state(context, scope);
}

Status StringFunctions::left_or_right_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    // Only the length has to be constant: the string may be any column. A constant NULL length is handled by the
    // non_const implementation.
    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    auto len_column = context->get_constant_column(1);
    auto* state = new SubstrState();
    context->set_function_state(scope, state);
    state->is_const = true;
    int len = ColumnHelper::get_const_value<TYPE_INT>(len_column);
    // right_const ignores state->pos, just use state->len
    state->pos = 1;
    state->len = len;
    return Status::OK();
}

Status StringFunctions::left_or_right_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    return unregister_substr_state(context, scope);
}

Status StringFunctions::concat_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    auto* state = new ConcatState();
    state->is_const = true;
    state->is_oversize = false;
    const auto num_args = context->get_num_args();
    for (auto i = 1; i < num_args; ++i) {
        // For code simpleness, we only handle const varchar args in the following code.
        // For only null column, we let concat_not_const function handle
        if (!context->is_notnull_constant_column(i)) {
            state->is_const = false;
        }
    }

    context->set_function_state(scope, state);
    if (!state->is_const) {
        return Status::OK();
    }

    std::string tail;
    // size of concatenation of tail columns(i.e. columns except the 1st one)
    // must not exceeds SIZE_LIMIT, otherwise the result is oversize in which
    // case NULL is returned according to mysql.
    raw::make_room(&tail, get_olap_string_max_length());
    auto* tail_begin = (uint8_t*)tail.data();
    size_t tail_off = 0;

    for (auto i = 1; i < num_args; ++i) {
        auto const_arg = context->get_constant_column(i);
        auto s = ColumnHelper::get_const_value<TYPE_VARCHAR>(const_arg);
        if (tail_off + s.size > get_olap_string_max_length()) {
            //oversize
            state->is_oversize = true;
            break;
        }
        strings::memcpy_inlined(tail_begin + tail_off, s.data, s.size);
        tail_off += s.size;
    }
    if (!state->is_oversize) {
        state->tail.assign(tail_begin, tail_begin + tail_off);
    }
    return Status::OK();
}

Status StringFunctions::concat_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<ConcatState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

static inline void column_builder_null_op(NullableBinaryColumnBuilder* builder, size_t i) {
    builder->set_null(i);
}

static inline void column_builder_empty_op(NullableBinaryColumnBuilder* builder, size_t i) {
    builder->append_empty(i);
}

static inline void column_builder_non_empty_op(uint8_t* begin, uint8_t* end, NullableBinaryColumnBuilder* builder,
                                               size_t i) {
    builder->append(begin, end, i);
}

ColumnPtr substr_const_not_null(const Columns& columns, const BinaryColumn* src, SubstrState* state) {
    auto result = BinaryColumn::create();
    auto* binary = down_cast<BinaryColumn*>(result.get());
    Bytes& bytes = binary->get_bytes();
    Offsets& offsets = binary->get_offset();
    int len = state->len;
    int off = state->pos;

    const size_t size = src->size();
    // return a vector of NULL if off or len is trivial or invalid
    if (off == INT_MIN || off == 0 || len <= 0) {
        offsets.resize(size + 1, 0);
        return result;
    }

    // The size of substr result never exceeds the counterpart of the source column.
    size_t reserved = src->get_immutable_bytes().size();
    if (len > 0) {
        // when start pos is negative, the result of substr take last abs(pos) chars,
        // thus length of the result is less than abs(pos) and len.
        int min_len = len;
        if (off < 0) {
            min_len = std::min(-off, min_len);
        }
        // prevent a big exaggerated or invalid len from causing malfunction.
        if (INT_MAX / min_len > size) {
            reserved = std::min(min_len * size, reserved);
        }
        bytes.reserve(capped_string_function_initial_reserve(reserved));
    }

    offsets.make_room(size + 1, reserved);
    offsets.set(0, 0);

    auto src_bytes = src->get_immutable_bytes();
    auto is_ascii = validate_ascii_fast((const char*)src_bytes.data(), src_bytes.size());
    if (is_ascii) {
        if (off > 0) {
            // off_is_negative=false
            // allow_out_of_left_bound=false
            ascii_substr<false, false>(src, &bytes, &offsets, off, len, reserved);
        } else {
            // off_is_negative=true
            // allow_out_of_left_bound=false
            ascii_substr<true, false>(src, &bytes, &offsets, off, len, reserved);
        }
    } else {
        if (off > 0) {
            utf8_substr_from_left(src, &bytes, &offsets, off - 1, len);
        } else if (off < 0) {
            // allow_out_of_left_bound=false
            utf8_substr_from_right<false>(src, &bytes, &offsets, -off, len);
        }
    }
    return result;
}

ColumnPtr right_const_not_null(const Columns& columns, const BinaryColumn* src, SubstrState* state) {
    auto result = BinaryColumn::create();
    auto* binary = down_cast<BinaryColumn*>(result.get());
    Bytes& bytes = binary->get_bytes();
    Offsets& offsets = binary->get_offset();
    int len = state->len;

    const size_t size = src->size();

    if (len <= 0) {
        offsets.resize(size + 1);
        return result;
    }

    auto src_bytes = src->get_immutable_bytes();
    const size_t src_bytes_size = src_bytes.size();
    auto reserved = src_bytes_size;
    if (INT_MAX / size > len) {
        reserved = std::min(reserved, size * len);
    }

    bytes.reserve(capped_string_function_initial_reserve(reserved));
    offsets.make_room(size + 1, reserved);
    offsets.set(0, 0);
    auto is_ascii = validate_ascii_fast((const char*)src_bytes.data(), src_bytes_size);
    if (is_ascii) {
        // off_is_negative=true, off=-len
        // allow_out_of_left_bound=true
        ascii_substr<true, true>(src, &bytes, &offsets, -len, len, reserved);
    } else {
        // allow_out_of_left_bound=true
        utf8_substr_from_right<true>(src, &bytes, &offsets, len, len);
    }
    return result;
}

template <typename StringConstFuncType, typename... Args>
ColumnPtr string_func_const(StringConstFuncType func, const Columns& columns, Args&&... args) {
    if (columns[0]->is_nullable()) {
        auto* src_nullable = down_cast<const NullableColumn*>(columns[0].get());
        if (src_nullable->has_null()) {
            auto* src_binary = down_cast<const BinaryColumn*>(src_nullable->data_column().get());
            ColumnPtr binary = func(columns, src_binary, std::forward<Args>(args)...);
            NullColumn::MutablePtr src_null = NullColumn::static_pointer_cast(src_nullable->null_column()->clone());

            // - if binary is null ConstColumn, just return it.
            // - if binary is non-null ConstColumn, unfold it and wrap with src_null.
            // - if binary is NullableColumn, then the null column inside the binary should
            //   be merged with the null column inside of columns[0].
            if (binary->only_null()) {
                return binary;
            }
            if (binary->is_constant()) {
                auto* dst_const = down_cast<ConstColumn*>(binary->as_mutable_raw_ptr());
                auto data_mut = std::move(*(dst_const->data_column())).mutate();
                data_mut->assign(dst_const->size(), 0);
                return NullableColumn::create(std::move(data_mut), std::move(src_null));
            }
            if (binary->is_nullable()) {
                auto* binary_nullable = down_cast<NullableColumn*>(binary->as_mutable_raw_ptr());
                if (binary_nullable->has_null()) {
                    // case 2: some rows are nulls and some rows are non-nulls, merge the column
                    // inside original result and the null column inside the columns[0].
                    NullColumnPtr binary_null = binary_nullable->null_column();
                    auto union_null = FunctionHelper::union_null_column(std::move(src_null), binary_null);
                    return NullableColumn::create(binary_nullable->data_column(), std::move(union_null));
                } else {
                    // case 3: any of the result rows is not null, so return the original result.
                    // no merge is needed.
                    return NullableColumn::create(binary_nullable->data_column(), std::move(src_null));
                }
            } else {
                return NullableColumn::create(binary, std::move(src_null));
            }
        } else {
            auto* src = down_cast<const BinaryColumn*>(src_nullable->data_column().get());
            return func(columns, src, std::forward<Args>(args)...);
        }
    } else if (columns[0]->is_constant()) {
        auto* src_constant = down_cast<const ConstColumn*>(columns[0].get());
        auto* src_binary = down_cast<const BinaryColumn*>(src_constant->data_column().get());
        ColumnPtr binary = func(columns, src_binary, std::forward<Args>(args)...);
        if (binary->is_constant()) {
            return binary;
        } else {
            return ConstColumn::create(std::move(binary), src_constant->size());
        }
    } else {
        auto* src = down_cast<const BinaryColumn*>(columns[0].get());
        return func(columns, src, std::forward<Args>(args)...);
    }
}

ColumnPtr substr_const(SubstrState* state, const Columns& columns) {
    return string_func_const(substr_const_not_null, columns, state);
}

ColumnPtr right_const(SubstrState* state, const Columns& columns) {
    return string_func_const(right_const_not_null, columns, state);
}

static inline void ascii_substr_not_const(const size_t row_nums, ColumnViewer<TYPE_VARCHAR>* str_viewer,
                                          ColumnViewer<TYPE_INT>* off_viewer, ColumnViewer<TYPE_INT>* len_viewer,
                                          NullableBinaryColumnBuilder* builder) {
    for (int row = 0; row < row_nums; row++) {
        if (str_viewer->is_null(row) || off_viewer->is_null(row) || len_viewer->is_null(row)) {
            column_builder_null_op(builder, row);
            continue;
        }

        auto s = str_viewer->value(row);
        auto off = off_viewer->value(row);
        auto len = len_viewer->value(row);
        if (off == 0 || len <= 0 || s.size == 0) {
            column_builder_empty_op(builder, row);
            continue;
        }
        if (off > 0) {
            // off_is_negative=false
            // allow_out_of_left_bound=false
            ascii_substr_per_slice<false, false>(&s, off, len, column_builder_empty_op, column_builder_non_empty_op,
                                                 builder, row);
        } else {
            // off_is_negative=true
            // allow_out_of_left_bound=false
            ascii_substr_per_slice<true, false>(&s, off, len, column_builder_empty_op, column_builder_non_empty_op,
                                                builder, row);
        }
    }
}

static inline void ascii_right_not_const(const size_t num_rows, ColumnViewer<TYPE_VARCHAR>* str_viewer,
                                         ColumnViewer<TYPE_INT>* len_viewer, NullableBinaryColumnBuilder* builder) {
    for (int row = 0; row < num_rows; row++) {
        if (str_viewer->is_null(row) || len_viewer->is_null(row)) {
            column_builder_null_op(builder, row);
            continue;
        }

        auto s = str_viewer->value(row);
        auto len = len_viewer->value(row);
        if (len <= 0 || s.size == 0) {
            column_builder_empty_op(builder, row);
            continue;
        }
        // off_is_negative=true, off=-len
        // allow_out_of_left_bound=true
        ascii_substr_per_slice<true, true>(&s, -len, len, column_builder_empty_op, column_builder_non_empty_op, builder,
                                           row);
    }
}
static inline void utf8_substr_not_const(const size_t num_rows, ColumnViewer<TYPE_VARCHAR>* str_viewer,
                                         ColumnViewer<TYPE_INT>* off_viewer, ColumnViewer<TYPE_INT>* len_viewer,
                                         NullableBinaryColumnBuilder* builder) {
    for (int row = 0; row < num_rows; row++) {
        if (str_viewer->is_null(row) || off_viewer->is_null(row) || len_viewer->is_null(row)) {
            column_builder_null_op(builder, row);
            continue;
        }
        auto s = str_viewer->value(row);
        auto off = off_viewer->value(row);
        auto len = len_viewer->value(row);
        if (off == INT_MIN || off == 0 || len <= 0 || s.size == 0) {
            column_builder_empty_op(builder, row);
            continue;
        }
        if (off > 0) {
            utf8_substr_from_left_per_slice(&s, off - 1, len, column_builder_empty_op, column_builder_non_empty_op,
                                            builder, row);
        } else {
            utf8_substr_from_right_per_slice<false>(&s, -off, len, column_builder_empty_op, column_builder_non_empty_op,
                                                    builder, row);
        }
    }
}

static inline void utf8_right_not_const(const size_t row_nums, ColumnViewer<TYPE_VARCHAR>* str_viewer,
                                        ColumnViewer<TYPE_INT>* len_viewer, NullableBinaryColumnBuilder* builder) {
    for (int row = 0; row < row_nums; row++) {
        if (str_viewer->is_null(row) || len_viewer->is_null(row)) {
            column_builder_null_op(builder, row);
            continue;
        }
        auto s = str_viewer->value(row);
        auto len = len_viewer->value(row);
        if (len <= 0 || s.size == 0) {
            column_builder_empty_op(builder, row);
            continue;
        }
        utf8_substr_from_right_per_slice<true>(&s, len, len, column_builder_empty_op, column_builder_non_empty_op,
                                               builder, row);
    }
}

static inline ColumnPtr substr_not_const(FunctionContext* context, const starrocks::Columns& columns) {
    ColumnViewer<TYPE_VARCHAR> str_viewer(columns[0]);
    ColumnViewer<TYPE_INT> off_viewer(columns[1]);

    ColumnPtr len_column = nullptr;
    // has length
    if (columns.size() > 2) {
        len_column = columns[2];
    } else {
        len_column = ColumnHelper::create_const_column<TYPE_INT>(INT32_MAX, columns[0]->size());
    }

    ColumnViewer<TYPE_INT> len_viewer(len_column);

    const auto data_column = ColumnHelper::get_data_column(columns[0].get());
    const auto* src = down_cast<const BinaryColumn*>(data_column);

    const auto rows_num = columns[0]->size();
    NullableBinaryColumnBuilder result;
    result.resize(rows_num, capped_string_function_initial_reserve(src->byte_size()));

    auto src_bytes = src->get_immutable_bytes();
    auto is_ascii = validate_ascii_fast((const char*)src_bytes.data(), src_bytes.size());
    if (is_ascii) {
        ascii_substr_not_const(rows_num, &str_viewer, &off_viewer, &len_viewer, &result);
    } else {
        utf8_substr_not_const(rows_num, &str_viewer, &off_viewer, &len_viewer, &result);
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

static inline ColumnPtr right_not_const(FunctionContext* context, const starrocks::Columns& columns) {
    ColumnViewer<TYPE_VARCHAR> str_viewer(columns[0]);
    ColumnViewer<TYPE_INT> len_viewer(columns[1]);

    const auto data_column = ColumnHelper::get_data_column(columns[0].get());
    auto* src = down_cast<const BinaryColumn*>(data_column);
    const auto rows_num = columns[0]->size();

    NullableBinaryColumnBuilder result;

    auto src_bytes = src->get_immutable_bytes();
    auto is_ascii = validate_ascii_fast((const char*)src_bytes.data(), src_bytes.size());
    result.resize(rows_num, capped_string_function_initial_reserve(src->byte_size()));

    if (is_ascii) {
        ascii_right_not_const(rows_num, &str_viewer, &len_viewer, &result);
    } else {
        utf8_right_not_const(rows_num, &str_viewer, &len_viewer, &result);
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

/**
 * @param: [string_value, position, length]
 * @paramType: [BinaryColumn, IntColumn, IntColumn]
 * @return: BinaryColumn
 */
StatusOr<ColumnPtr> StringFunctions::substring(FunctionContext* context, const starrocks::Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto state = reinterpret_cast<SubstrState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    if (state != nullptr && state->is_const) {
        return substr_const(state, columns);
    }
    return substr_not_const(context, columns);
}

// left
// left(s, n) equals to substr(s, 1, n)
StatusOr<ColumnPtr> StringFunctions::left(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    Columns values;
    values.emplace_back(columns[0]);
    values.emplace_back(ColumnHelper::create_const_column<TYPE_INT>(1, columns[0]->size()));
    values.emplace_back(columns[1]);

    return substring(context, values);
}

// __group_concat_truncate(max_len, s1, ..., sn)
// Used when the optimizer replaces group_concat over a single row by its output expressions: like the aggregate,
// it appends s1..sn and stops once group_concat_max_len bytes (at least 4) are written, never cutting a UTF-8
// character, so the result never grows past max_len. A row with a NULL string is NULL, as group_concat skips it.
StatusOr<ColumnPtr> StringFunctions::group_concat_truncate(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    DCHECK_GE(columns.size(), 2);
    const size_t num_rows = columns[0]->size();
    ColumnViewer<TYPE_BIGINT> len_viewer(columns[0]);
    std::vector<ColumnViewer<TYPE_VARCHAR>> str_viewers;
    str_viewers.reserve(columns.size() - 1);
    for (size_t i = 1; i < columns.size(); ++i) {
        str_viewers.emplace_back(columns[i]);
    }
    ColumnBuilder<TYPE_VARCHAR> builder(num_rows);
    std::string buffer;
    for (size_t row = 0; row < num_rows; ++row) {
        bool has_null = len_viewer.is_null(row);
        for (size_t i = 0; i < str_viewers.size() && !has_null; ++i) {
            has_null = str_viewers[i].is_null(row);
        }
        if (has_null) {
            builder.append_null();
            continue;
        }
        auto limit = static_cast<size_t>(FunctionContext::normalize_group_concat_max_len(len_viewer.value(row)));
        buffer.clear();
        for (auto& viewer : str_viewers) {
            Slice str = viewer.value(row);
            size_t size = utf8_prefix_size_within(str, limit - buffer.size());
            buffer.append(str.data, size);
            if (size < str.size || buffer.size() == limit) {
                break;
            }
        }
        builder.append(Slice(buffer));
    }
    return builder.build(ColumnHelper::is_all_const(columns));
}

// right
// right(s, n) equals to substr(s, -n, n) except the case len(s) < n under which
// right(s, n) return the entire s.
StatusOr<ColumnPtr> StringFunctions::right(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto state = reinterpret_cast<SubstrState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    if (state != nullptr && state->is_const) {
        return right_const(state, columns);
    } else {
        return right_not_const(context, columns);
    }
}

// starts_with
DEFINE_BINARY_FUNCTION_WITH_IMPL(starts_withImpl, str, prefix) {
    re2::StringPiece str_sp(str.data, str.size);
    re2::StringPiece prefix_sp(prefix.data, prefix.size);
    return str_sp.starts_with(prefix_sp);
}

StatusOr<ColumnPtr> StringFunctions::starts_with(FunctionContext* context, const Columns& columns) {
    return VectorizedStrictBinaryFunction<starts_withImpl>::evaluate<TYPE_VARCHAR, TYPE_BOOLEAN>(columns[0],
                                                                                                 columns[1]);
}

// ends_with
DEFINE_BINARY_FUNCTION_WITH_IMPL(ends_withImpl, str, suffix) {
    re2::StringPiece str_sp(str.data, str.size);
    re2::StringPiece suffix_sp(suffix.data, suffix.size);
    return str_sp.ends_with(suffix_sp);
}

StatusOr<ColumnPtr> StringFunctions::ends_with(FunctionContext* context, const Columns& columns) {
    return VectorizedStrictBinaryFunction<ends_withImpl>::evaluate<TYPE_VARCHAR, TYPE_BOOLEAN>(columns[0], columns[1]);
}

struct SpaceFunction {
public:
    template <LogicalType Type, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1) {
        const auto* len_column = down_cast<const Int32Column*>(v1.get());
        const auto len_array = len_column->immutable_data();
        const auto num_rows = len_column->size();
        NullableBinaryColumnBuilder builder;
        auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();
        auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
        auto& nulls = builder.get_null_data();

        dst_offsets.resize(num_rows + 1);
        dst_offsets.set(0, 0);
        nulls.resize(num_rows);
        bool has_null = false;
        size_t dst_off = 0;
        for (auto i = 0; i < num_rows; ++i) {
            auto len = len_array[i];
            if (UNLIKELY((uint32_t)len > get_olap_string_max_length())) {
                dst_offsets.set(i + 1, dst_off);
                has_null = true;
                nulls[i] = 1;
            } else {
                dst_off += len;
                dst_offsets.set(i + 1, dst_off);
            }
        }
        dst_bytes.resize(dst_off, ' ');
        builder.set_has_null(has_null);

        RETURN_COLUMN(builder.build(v1->is_constant()), "space");
    }
};

StatusOr<ColumnPtr> StringFunctions::space(FunctionContext* context, const Columns& columns) {
    return VectorizedUnaryFunction<SpaceFunction>::evaluate<TYPE_INT, TYPE_VARCHAR>(columns[0]);
}

// O(logN) repeat algorithm
// repeat('x', 10) is computed as follows:
//
// repeat_times = 10 in binary format is 0b1010. use
// is_odd to record the last bit of the repeat_times, and
// update repeat_times by sra (shift-right-logical) 1.
//
// initialization: copy 1-repitition to dst
// k = 0, is_odd = 0, repeat_times = 0b101;
// dst = 'x'.
//
// round 1: k = 0, is_odd = 0, repeat_times = 0b101;
// copy 2^k = 1 repetition once, because is_odd == 0;
// dst = 'xx'
//
// round 2: k = 1, is_odd = 1, repeat_times = 0b10;
// copy 2^k = 2 repetitions twice, because is_odd == 1;
// dst = 'xxxxxx'.
//
// round 3: k = 2, is_odd = 0, repeat_times = 0b1;
// copy 2^k = 4 repetitions once, because is_odd == 0;
// dst= 'xxxxxxxxxx'.
//
// round 4: k = 3, is_odd = 1, repeat_times = 0;
// when repeat_times becomes 0, the algorithm finishes
//
// k never exceeds position(from right) of the most signifcant bit of the
// repeat_times, so k = log2(repeat_times), for each round, memcpy is
// called for at most twice.  so total memcpy call count is 2log2(repeat_times),
// time complexity is O(logN), drastically decreased call count implies
// more data will be copy and give memcpy more change to speedup via SIMD optimization.
void fast_repeat(uint8_t* dst, const uint8_t* src, size_t src_size, int32_t repeat_times) {
    if (UNLIKELY(repeat_times <= 0)) {
        return;
    }
    uint8_t* dst_begin = dst;
    uint8_t* dst_curr = dst;
    int32_t k = 0;
    int32_t is_odd = repeat_times & 1;
    repeat_times >>= 1;

    strings::memcpy_inlined(dst_curr, src, src_size);
    dst_curr += src_size;
    for (; repeat_times > 0; k += 1, is_odd = repeat_times & 1, repeat_times >>= 1) {
        int32_t len = src_size * (1 << k);
        strings::memcpy_inlined(dst_curr, dst_begin, len);
        dst_curr += len;
        if (is_odd) {
            strings::memcpy_inlined(dst_curr, dst_begin, len);
            dst_curr += len;
        }
    }
}

static inline ColumnPtr repeat_const_not_null(const Columns& columns, const BinaryColumn* src) {
    auto times = ColumnHelper::get_const_value<TYPE_INT>(columns[1]);

    const auto& src_offsets = src->get_offset();
    const auto num_rows = src->size();

    NullableBinaryColumnBuilder builder;
    auto& dst_nulls = builder.get_null_data();
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();

    dst_nulls.resize(num_rows);
    bool has_null = false;

    if (times <= 0) {
        dst_offsets.resize(num_rows + 1);
        return builder.build(ColumnHelper::is_all_const(columns));
    } else {
        // Size the single allocation below from what the rows actually produce. The estimate used
        // to be `times * total_input_bytes`, corrected by a per-row recount only when it exceeded
        // `max_length * num_rows` - but a row whose repeated length exceeds the string limit is
        // turned into NULL by the loop below and contributes nothing, while the estimate still
        // counts it. A skewed chunk - most rows tiny, a few long enough to be dropped - stays
        // under that guard, so one long row can reserve gigabytes for a result of a few
        // megabytes. That reservation is charged to the query's memory limit like any other
        // allocation, so the query can fail on memory it was never going to use. Counting exactly
        // is one pass over the offsets - O(rows) against the O(bytes) copy that follows - and it
        // also keeps make_room() from widening the offsets to 64 bits for a size that never
        // materializes.
        const size_t max_length = get_olap_string_max_length();
        size_t reserved = 0;
        for (size_t i = 0; i < num_rows; ++i) {
            const size_t repeated_size = (src_offsets[i + 1] - src_offsets[i]) * times;
            if (repeated_size <= max_length) {
                reserved += repeated_size;
            }
        }
        dst_offsets.make_room(num_rows + 1, reserved);
        dst_offsets.set(0, 0);
        dst_bytes.resize(reserved);
    }

    uint8_t* dst_curr = dst_bytes.data();
    size_t dst_off = 0;
    for (auto i = 0; i < num_rows; ++i) {
        auto s = src->get_slice(i);
        if (s.size == 0) {
            dst_offsets.set(i + 1, dst_off);
            continue;
        }
        // if result exceed STRING_MAX_LENGTH
        // return null
        if (s.size * times > get_olap_string_max_length()) {
            dst_nulls[i] = 1;
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }
        fast_repeat(dst_curr, (uint8_t*)s.data, s.size, times);
        const size_t dst_slice_size = s.size * times;
        dst_curr += dst_slice_size;
        dst_off += dst_slice_size;
        dst_offsets.set(i + 1, dst_off);
    }

    dst_bytes.resize(dst_off);
    builder.set_has_null(has_null);
    RETURN_COLUMN(builder.build(ColumnHelper::is_all_const(columns)), "repeat");
}

static inline ColumnPtr repeat_const(const Columns& columns) {
    return string_func_const(repeat_const_not_null, columns);
}

static inline ColumnPtr repeat_not_const(const Columns& columns) {
    ColumnViewer<TYPE_VARCHAR> str_viewer(columns[0]);
    ColumnViewer<TYPE_INT> times_viewer(columns[1]);

    const size_t num_rows = columns[0]->size();
    NullableBinaryColumnBuilder builder;
    auto& dst_nulls = builder.get_null_data();
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();
    dst_nulls.resize(num_rows);
    dst_offsets.resize(num_rows + 1);
    dst_offsets.set(0, 0);

    bool has_null = false;
    size_t dst_off = 0;

    for (int i = 0; i < num_rows; ++i) {
        if (str_viewer.is_null(i) || times_viewer.is_null(i)) {
            dst_nulls[i] = 1;
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }

        if (str_viewer.value(i).size == 0 || times_viewer.value(i) <= 0) {
            dst_offsets.set(i + 1, dst_off);
            continue;
        }

        auto s = str_viewer.value(i);
        int32_t n = times_viewer.value(i);

        if (s.size * n > get_olap_string_max_length()) {
            dst_nulls[i] = 1;
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }

        dst_off += n * s.size;
        dst_offsets.set(i + 1, dst_off);
    }

    dst_bytes.resize(dst_off);
    uint8_t* dst_begin = dst_bytes.data();
    for (auto i = 0; i < num_rows; ++i) {
        auto dst_slice_size = dst_offsets[i + 1] - dst_offsets[i];
        if (dst_slice_size == 0) {
            continue;
        }
        auto s = str_viewer.value(i);
        fast_repeat(dst_begin + dst_offsets[i], (uint8_t*)s.data, s.size, dst_slice_size / s.size);
    }
    builder.set_has_null(has_null);
    RETURN_COLUMN(builder.build(ColumnHelper::is_all_const(columns)), "repeat");
}

// repeat
StatusOr<ColumnPtr> StringFunctions::repeat(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    if (columns[1]->is_constant()) {
        return repeat_const(columns);
    } else {
        return repeat_not_const(columns);
    }
}

// ------------------------------------------------------------------------------------
// Methods for TRANSLATE.
// ------------------------------------------------------------------------------------

struct TranslateState {
    using ASCII_MAP = char[0xff];
    using UTF8_MAP = phmap::flat_hash_map<EncodedUtf8Char, EncodedUtf8Char, EncodedUtf8CharHash>;

    static constexpr int SRC_STR_INDEX = 0;
    static constexpr int FROM_STR_INDEX = 1;
    static constexpr int TO_STR_INDEX = 2;

    // The bytes not less than 0b1111'1000 will never occur in a UTF-8 character.
    static constexpr char UNINIT_ASCII = 0b1111'1001;
    static constexpr char DELETED_ASCII = 0b1111'1111;

    bool is_from_and_to_const = false;

    bool is_ascii_map = false;
    ASCII_MAP ascii_map; // effective when is_ascii_map is true.
    UTF8_MAP utf8_map;   // effective when is_ascii_map is false.

    void clear_ascii_map() { std::memset(ascii_map, UNINIT_ASCII, sizeof(ascii_map)); }

    void clear_utf8_map() { utf8_map.clear(); }
};

/**
 * Build the translate map.
 * - If all the characters in `from_str` and `to_str`, it will set `dst_state.is_ascii_map` to true and store the map
 *   to `dst_state.ascii_map`.
 * - Otherwise, it will set `dst_state.is_ascii_map` to false and store the map to `dst_state.utf8_map`.
 * @param from_str the from string.
 * @param to_str the to string.
 * @param dst_state the destination state to store map.
 */
static inline void build_translate_map(const Slice& from_str, const Slice& to_str, TranslateState* dst_state) {
    std::vector<EncodedUtf8Char> encoded_from_values;
    encode_utf8_chars(from_str, &encoded_from_values);

    std::vector<EncodedUtf8Char> encoded_to_values;
    encode_utf8_chars(to_str, &encoded_to_values);

    const bool is_ascii_map = encoded_from_values.size() == from_str.size && encoded_to_values.size() == to_str.size;
    dst_state->is_ascii_map = is_ascii_map;
    if (is_ascii_map) {
        dst_state->clear_ascii_map();

        size_t common_size = std::min(to_str.size, from_str.size);
        int i = 0;
        for (; i < common_size; i++) {
            auto& v = dst_state->ascii_map[static_cast<uint8_t>(from_str[i])];
            if (v == TranslateState::UNINIT_ASCII) {
                v = to_str[i];
            }
        }
        for (; i < from_str.size; i++) {
            auto& v = dst_state->ascii_map[static_cast<uint8_t>(from_str[i])];
            if (v == TranslateState::UNINIT_ASCII) {
                v = TranslateState::DELETED_ASCII;
            }
        }
    } else {
        dst_state->clear_utf8_map();

        size_t common_size = std::min(encoded_to_values.size(), encoded_from_values.size());
        int i = 0;
        for (; i < common_size; i++) {
            dst_state->utf8_map.emplace(encoded_from_values[i], encoded_to_values[i]);
        }
        for (; i < encoded_from_values.size(); i++) {
            dst_state->utf8_map.emplace(encoded_from_values[i], EncodedUtf8Char{});
        }
    }
}

/**
 * Translate a string by the UTF-8 map.
 *
 * @param src_encoded_values the string to translate, which has already been encoded.
 * @param utf8_map the UTF-8 map.
 * @param dst the destination to store the translated chars. The caller must guarantee there is enough room.
 * @return [is_null, num_bytes].
 * - `is_null` will be true, if the number of translated chars exceeds `get_olap_string_max_length()`.
 * - `num_bytes`: the number of translated chars.
 */
static inline std::pair<bool, size_t> translate_string_with_utf8_map(
        const std::vector<EncodedUtf8Char>& src_encoded_values, const TranslateState::UTF8_MAP& utf8_map,
        uint8_t* dst) {
    size_t num_bytes = 0;
    Slice dst_utf_char;
    for (const auto& src_encoded_value : src_encoded_values) {
        auto it = utf8_map.find(src_encoded_value);
        if (it == utf8_map.end()) {
            dst_utf_char = Slice(src_encoded_value);
        } else if (!it->second.is_empty()) {
            dst_utf_char = Slice(it->second);
        } else {
            continue;
        }

        if (num_bytes + dst_utf_char.size > get_olap_string_max_length()) {
            return {true, 0};
        }
        strings::memcpy_inlined(dst + num_bytes, dst_utf_char.data, dst_utf_char.size);
        num_bytes += dst_utf_char.size;
    }

    return {false, num_bytes};
}

/**
 * Translate a string by the ASCII map.
 *
 * @param src the string to translate.
 * @param ascii_map the ASCII map.
 * @param dst the destination to store the translated chars. The caller must guarantee there is enough room.
 * @return the number of translated chars.
 */
static inline size_t translate_string_with_ascii_map(const Slice& src, const TranslateState::ASCII_MAP& ascii_map,
                                                     uint8_t* dst) {
    uint8_t* const dst_begin = dst;
    for (int i = 0; i < src.size; i++) {
        char v = ascii_map[static_cast<uint8_t>(src[i])];
        if (v == TranslateState::UNINIT_ASCII) {
            *(dst++) = src[i];
        } else if (v != TranslateState::DELETED_ASCII) {
            *(dst++) = v;
        }
    }

    return dst - dst_begin;
}

Status StringFunctions::translate_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new TranslateState();
    context->set_function_state(FunctionContext::FRAGMENT_LOCAL, state);

    // const null case is handled by non_const implementation.
    if (!context->is_notnull_constant_column(TranslateState::FROM_STR_INDEX) ||
        !context->is_notnull_constant_column(TranslateState::TO_STR_INDEX)) {
        return Status::OK();
    }
    state->is_from_and_to_const = true;

    const auto from_str_col = context->get_constant_column(TranslateState::FROM_STR_INDEX);
    const Slice from_str = ColumnHelper::get_const_value<TYPE_CHAR>(from_str_col);

    const auto to_str_col = context->get_constant_column(TranslateState::TO_STR_INDEX);
    const Slice to_str = ColumnHelper::get_const_value<TYPE_CHAR>(to_str_col);

    build_translate_map(from_str, to_str, state);

    return Status::OK();
}

Status StringFunctions::translate_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto state = (TranslateState*)(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

/**
 * Translate strings of `src_column` with the constant ASCII map.
 *
 * The `src_column` can be a non-constant column.
 * The `from_string` and `to_string` column must be constant columns and only contain ASCII characters,
 * to make all the rows able to use the same ASCII map, which is stored in `state`.
 *
 * @param columns the input columns, including `SRC_STR_INDEX`, `FROM_STR_INDEX`, `TO_STR_INDEX`.
 * @param src the source column, which may be de-wrapped from NullableColumn.
 * @param state stores the ASCII map.
 * @return The translated column, which is a non-nullable BinaryColumn.
 */
static inline ColumnPtr translate_with_ascii_const_nonnull_from_and_to(const Columns& columns, const BinaryColumn* src,
                                                                       const TranslateState* state) {
    DCHECK(state->is_from_and_to_const);
    DCHECK(state->is_ascii_map);

    auto dst = BinaryColumn::create();
    auto& dst_offsets = dst->get_offset();
    auto& dst_bytes = dst->get_bytes();
    const auto& src_offsets = src->get_offset();

    const size_t num_rows = src->size();
    if (num_rows == 0) {
        return dst;
    }

    const size_t num_src_bytes = src_offsets.back();
    dst_bytes.resize(num_src_bytes);
    dst_offsets.make_room(num_rows + 1, num_src_bytes);
    dst_offsets.set(0, 0);

    uint8_t* dst_begin = dst_bytes.data();
    size_t dst_offset = 0;

    const auto& ascii_map = state->ascii_map;
    for (int i = 0; i < num_rows; i++) {
        const Slice s = src->get_slice(i);
        size_t num_row_bytes = translate_string_with_ascii_map(s, ascii_map, dst_begin + dst_offset);
        dst_offset += num_row_bytes;
        dst_offsets.set(i + 1, dst_offset);
    }

    dst_bytes.resize(dst_offset);

    return dst;
}

/**
 * Translate strings of `src_column` with the constant UTF-8 map.
 *
 * The `src_column` can be a non-constant column.
 * The `from_string` and `to_string` column must be constant columns and contain non-ASCII characters,
 * to make all the rows able to use the same UTF-8 map, which is stored in `state`.
 *
 * @param columns the input columns, including `SRC_STR_INDEX`, `FROM_STR_INDEX`, `TO_STR_INDEX`.
 * @param src the source column, which may be de-wrapped from NullableColumn.
 * @param state stores the UTF-8 map.
 * @return the translated column, which may be a nullable BinaryColumn.
 *  The row will be null, if it exceeds get_olap_string_max_length() after translated.
 */
static inline ColumnPtr translate_with_utf8_const_nonnull_from_and_to(const Columns& columns, const BinaryColumn* src,
                                                                      const TranslateState* state) {
    DCHECK(state->is_from_and_to_const);
    DCHECK(!state->is_ascii_map);

    NullableBinaryColumnBuilder builder;
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();
    auto& dst_nulls = builder.get_null_data();

    const size_t num_rows = src->size();
    if (num_rows == 0) {
        return builder.build(ColumnHelper::is_all_const(columns));
    }

    const auto& src_offsets = src->get_offset();
    const size_t num_src_bytes = src_offsets.back();
    // The `dst_bytes` can be at most four times larger than `src_bytes`, as in the worst-case scenario, each
    // `src_bytes` corresponds to a one-byte UTF-8 character, while each dst_bytes is replaced by a four-byte
    // UTF-8 character.
    dst_bytes.reserve(std::min<size_t>(16ULL, num_src_bytes * 4));
    dst_offsets.resize(num_rows + 1);
    dst_offsets.set(0, 0);
    dst_nulls.resize(num_rows);

    bool has_null = false;
    size_t dst_offset = 0;
    std::vector<EncodedUtf8Char> src_encoded_values;

    const auto& utf8_map = state->utf8_map;
    for (int i = 0; i < num_rows; i++) {
        const Slice s = src->get_slice(i);

        src_encoded_values.clear();
        src_encoded_values.reserve(s.size);
        encode_utf8_chars(s, &src_encoded_values);

        dst_bytes.resize(dst_offset + std::min<size_t>(s.size * 4, get_olap_string_max_length()));
        uint8_t* dst_begin = dst_bytes.data() + dst_offset;

        const auto [is_null, num_row_bytes] = translate_string_with_utf8_map(src_encoded_values, utf8_map, dst_begin);
        if (is_null) {
            has_null = true;
            dst_offsets.set(i + 1, dst_offset);
            dst_nulls[i] = 1;
        } else {
            dst_offset += num_row_bytes;
            dst_offsets.set(i + 1, dst_offset);
        }
    }

    dst_bytes.resize(dst_offset);
    builder.set_has_null(has_null);

    RETURN_COLUMN(builder.build(ColumnHelper::is_all_const(columns)), "translate");
}

/**
 * Translate strings of `src_column` with the maps different between the source strings.
 *
 * The `src_column`, `from_string`, `to_string` can be non-constant columns.
 *
 * @param columns the input columns, including `SRC_STR_INDEX`, `FROM_STR_INDEX`, `TO_STR_INDEX`.
 * @param state useless, `state` is useful only for the constant `from_string`, `to_string` for now.
 * @return the translated column, which may be a nullable BinaryColumn.
 *  The row will be null, if it exceeds get_olap_string_max_length() after translated.
 */
ColumnPtr translate_with_non_const_from_or_to(const Columns& columns, const TranslateState* state) {
    DCHECK(state == nullptr || !state->is_from_and_to_const);

    ColumnViewer<TYPE_VARCHAR> src_viewer(columns[TranslateState::SRC_STR_INDEX]);
    ColumnViewer<TYPE_VARCHAR> from_viewer(columns[TranslateState::FROM_STR_INDEX]);
    ColumnViewer<TYPE_VARCHAR> to_viewer(columns[TranslateState::TO_STR_INDEX]);

    NullableBinaryColumnBuilder builder;
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();
    auto& dst_nulls = builder.get_null_data();

    const size_t num_rows = columns[TranslateState::SRC_STR_INDEX]->size();
    if (num_rows == 0) {
        return builder.build(ColumnHelper::is_all_const(columns));
    }

    const auto& src_offsets = src_viewer.column()->get_offset();
    const size_t num_src_bytes = src_offsets.back();
    dst_bytes.reserve(std::min<size_t>(16ULL, num_src_bytes * 4));
    dst_offsets.resize(num_rows + 1);
    dst_offsets.set(0, 0);
    dst_nulls.resize(num_rows);

    bool has_null = false;
    size_t dst_offset = 0;
    std::vector<EncodedUtf8Char> src_encoded_values;
    TranslateState local_state;

    for (int i = 0; i < num_rows; i++) {
        if (src_viewer.is_null(i) || from_viewer.is_null(i) || to_viewer.is_null(i)) {
            has_null = true;
            dst_offsets.set(i + 1, dst_offset);
            dst_nulls[i] = 1;
            continue;
        }

        const Slice src = src_viewer.value(i);
        const Slice from_str = from_viewer.value(i);
        const Slice to_str = to_viewer.value(i);

        build_translate_map(from_str, to_str, &local_state);
        if (local_state.is_ascii_map) {
            dst_bytes.resize(dst_offset + src.size);
            size_t num_row_bytes =
                    translate_string_with_ascii_map(src, local_state.ascii_map, dst_bytes.data() + dst_offset);
            dst_offset += num_row_bytes;
            dst_offsets.set(i + 1, dst_offset);
        } else {
            src_encoded_values.clear();
            src_encoded_values.reserve(src.size);
            encode_utf8_chars(src, &src_encoded_values);

            dst_bytes.resize(dst_offset + std::min<size_t>(src.size * 4, get_olap_string_max_length()));
            uint8_t* dst_begin = dst_bytes.data() + dst_offset;

            const auto [is_null, num_row_bytes] =
                    translate_string_with_utf8_map(src_encoded_values, local_state.utf8_map, dst_begin);
            if (is_null) {
                has_null = true;
                dst_offsets.set(i + 1, dst_offset);
                dst_nulls[i] = 1;
            } else {
                dst_offset += num_row_bytes;
                dst_offsets.set(i + 1, dst_offset);
            }
        }
    }

    dst_bytes.resize(dst_offset);
    builder.set_has_null(has_null);

    RETURN_COLUMN(builder.build(ColumnHelper::is_all_const(columns)), "translate");
}

StatusOr<ColumnPtr> StringFunctions::translate(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto state = (TranslateState*)context->get_function_state(FunctionContext::FRAGMENT_LOCAL);
    if (state != nullptr) {
        if (state->is_from_and_to_const) {
            if (state->is_ascii_map) {
                return string_func_const(translate_with_ascii_const_nonnull_from_and_to, columns, state);
            } else {
                return string_func_const(translate_with_utf8_const_nonnull_from_and_to, columns, state);
            }
        } else {
            return translate_with_non_const_from_or_to(columns, state);
        }
    } else {
        return translate_with_non_const_from_or_to(columns, nullptr);
    }
}

// ------------------------------------------------------------------------------------
// Methods for PAD.
// ------------------------------------------------------------------------------------

Status StringFunctions::pad_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    auto* state = new PadState();
    state->is_const = false;
    state->fill_is_const = false;
    context->set_function_state(FunctionContext::FRAGMENT_LOCAL, state);

    // const null case is handled by non_const implementation.
    if (!context->is_notnull_constant_column(2)) {
        return Status::OK();
    }

    auto pad_column = context->get_constant_column(2);

    state->fill_is_const = true;
    state->fill = ColumnHelper::get_const_value<TYPE_VARCHAR>(pad_column);
    state->fill_is_utf8 = state->fill.size > get_utf8_index(state->fill, &state->fill_utf8_index);

    // const null case is handled by non_const implementation.
    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    state->is_const = true;
    return Status::OK();
}

Status StringFunctions::pad_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto state = (PadState*)(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

enum PadType { PAD_TYPE_LEFT, PAD_TYPE_RIGHT };
template <PadType pad_type>
static inline ColumnPtr ascii_pad_ascii_const(Columns const& columns, const BinaryColumn* src, const uint8_t* fill,
                                              const size_t fill_size, const size_t len) {
    DCHECK(0 < len && len <= get_olap_string_max_length());
    DCHECK(fill_size > 0);

    const auto num_rows = src->size();
    auto result = BinaryColumn::create();
    auto& dst_offsets = result->get_offset();
    auto& dst_bytes = result->get_bytes();

    dst_bytes.resize(num_rows * len);
    dst_offsets.make_room(num_rows + 1, static_cast<uint64_t>(num_rows) * len);
    dst_offsets.set(0, 0);

    uint8_t* dst_begin = dst_bytes.data();
    size_t dst_off = 0;

    for (auto i = 0; i < num_rows; ++i) {
        auto s = src->get_slice(i);
        // src slice is ascii, and slice's size is longer than expect len, so truncate it
        if (s.size >= len) {
            strings::memcpy_inlined(dst_begin + dst_off, s.data, len);
            dst_off += len;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }
        const size_t fill_len = len - s.size;

        const size_t fill_times = fill_len / fill_size;
        const size_t fill_rest = fill_len % fill_size;
        // for PAD_TYPE_RIGHT, put src slice leftmost
        if constexpr (pad_type == PAD_TYPE_RIGHT) {
            strings::memcpy_inlined(dst_begin + dst_off, s.data, s.size);
            dst_off += s.size;
        }
        // memcpy paddings.
        fast_repeat(dst_begin + dst_off, fill, fill_size, fill_times);
        dst_off += fill_size * fill_times;
        strings::memcpy_inlined(dst_begin + dst_off, fill, fill_rest);
        dst_off += fill_rest;
        // for PAD_TYPE_LEFT, put src slice rightmost
        if constexpr (pad_type == PAD_TYPE_LEFT) {
            strings::memcpy_inlined(dst_begin + dst_off, s.data, s.size);
            dst_off += s.size;
        }

        dst_offsets.set(i + 1, dst_off);
    }
    dst_bytes.resize(dst_off);
    return result;
}

template <bool src_is_utf8, bool fill_is_utf8, PadType pad_type>
static inline ColumnPtr pad_utf8_const(Columns const& columns, const BinaryColumn* src, const uint8_t* fill,
                                       const size_t fill_size, const size_t len,
                                       std::vector<size_t> const& fill_utf8_index) {
    static_assert(src_is_utf8 || fill_is_utf8);

    const auto num_rows = src->size();
    NullableBinaryColumnBuilder builder;

    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_nulls = builder.get_null_data();

    dst_offsets.resize(num_rows + 1);
    dst_offsets.set(0, 0);

    Bytes dst_bytes;
    dst_bytes.reserve(16ULL << 20);
    size_t dst_off = 0;
    bool has_null = false;
    const size_t fill_utf8_length = fill_utf8_index.size();
    for (auto i = 0; i < num_rows; ++i) {
        auto s = src->get_slice(i);
        size_t fill_len = 0;
        if constexpr (src_is_utf8) {
            // src slice is utf8, and slice's utf8_length is longer than expect len, so truncate it.
            size_t skipped_chars;
            const char* end = skip_leading_utf8<true>(s.data, s.data + s.size, len, &skipped_chars);
            if (skipped_chars >= len) {
                size_t real_len = end - s.data;
                dst_bytes.resize(dst_off + real_len);
                strings::memcpy_inlined(dst_bytes.data() + dst_off, s.data, real_len);
                dst_off += real_len;
                dst_offsets.set(i + 1, dst_off);
                continue;
            }
            fill_len = len - skipped_chars;
        } else {
            // src slice is ascii, and slice's size is longer than expect len, so truncate it
            if (s.size >= len) {
                dst_bytes.resize(dst_off + len);
                strings::memcpy_inlined(dst_bytes.data() + dst_off, s.data, len);
                dst_off += len;
                dst_offsets.set(i + 1, dst_off);
                continue;
            }
            fill_len = len - s.size;
        }

        size_t fill_times = 0;
        size_t fill_rest = 0;
        if constexpr (fill_is_utf8) {
            fill_times = fill_len / fill_utf8_length;
            fill_rest = fill_utf8_index[fill_len % fill_utf8_length];
        } else {
            fill_times = fill_len / fill_size;
            fill_rest = fill_len % fill_size;
        }

        size_t dst_slice_size = s.size + fill_times * fill_size + fill_rest;
        // oversize
        if (dst_slice_size > get_olap_string_max_length()) {
            dst_nulls[i] = 1;
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }

        dst_bytes.resize(dst_off + dst_slice_size);
        const auto dst_begin = dst_bytes.data();
        // for PAD_TYPE_RIGHT, put src slice leftmost
        if constexpr (pad_type == PAD_TYPE_RIGHT) {
            strings::memcpy_inlined(dst_begin + dst_off, s.data, s.size);
            dst_off += s.size;
        }
        // memcpy paddings.
        fast_repeat(dst_begin + dst_off, fill, fill_size, fill_times);
        dst_off += fill_size * fill_times;
        strings::memcpy_inlined(dst_begin + dst_off, fill, fill_rest);
        dst_off += fill_rest;
        // for PAD_TYPE_LEFT, put src slice rightmost
        if constexpr (pad_type == PAD_TYPE_LEFT) {
            strings::memcpy_inlined(dst_begin + dst_off, s.data, s.size);
            dst_off += s.size;
        }
        dst_offsets.set(i + 1, dst_off);
    }
    dst_bytes.resize(dst_off);
    builder.data_column_raw_ptr()->get_bytes().swap(reinterpret_cast<Bytes&>(dst_bytes));
    builder.set_has_null(has_null);
    return builder.build(ColumnHelper::is_all_const(columns));
}

template <PadType pad_type>
static inline ColumnPtr pad_const_not_null(const Columns& columns, const BinaryColumn* src, const PadState* pad_state) {
    auto len = ColumnHelper::get_const_value<TYPE_INT>(columns[1]);
    auto fill = ColumnHelper::get_const_value<TYPE_VARCHAR>(columns[2]);

    // illegal length  or too-big length, return NULL
    if (len < 0 || len > get_olap_string_max_length()) {
        return ColumnHelper::create_const_null_column(columns[1]->size());
    }
    // len == 0, return empty string
    if (len == 0) {
        return ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(), columns[1]->size());
    }
    // pad.size == 0, return substr(s, 1, len) according to Snowflake
    if (fill.size == 0) {
        SubstrState state = {.is_const = true, .pos = 1, .len = len};
        return substr_const_not_null(columns, src, &state);
    }
    auto src_bytes = src->get_immutable_bytes();
    auto src_is_utf8 = !validate_ascii_fast((const char*)src_bytes.data(), src_bytes.size());
    if (src_is_utf8 && pad_state->fill_is_utf8) {
        return pad_utf8_const<true, true, pad_type>(columns, src, (uint8_t*)fill.data, fill.size, len,
                                                    pad_state->fill_utf8_index);
    } else if (src_is_utf8) {
        return pad_utf8_const<true, false, pad_type>(columns, src, (uint8_t*)fill.data, fill.size, len,
                                                     pad_state->fill_utf8_index);
    } else if (pad_state->fill_is_utf8) {
        return pad_utf8_const<false, true, pad_type>(columns, src, (uint8_t*)fill.data, fill.size, len,
                                                     pad_state->fill_utf8_index);
    } else {
        return ascii_pad_ascii_const<pad_type>(columns, src, (uint8_t*)fill.data, fill.size, len);
    }
}

template <PadType pad_type>
ColumnPtr pad_const(const Columns& columns, const PadState* state) {
    return string_func_const(pad_const_not_null<pad_type>, columns, state);
}

template <bool src_is_ascii, bool pad_is_const, PadType pad_type>
ColumnPtr pad_not_const(const Columns& columns, [[maybe_unused]] const PadState* state) {
    ColumnViewer<TYPE_VARCHAR> str_viewer(columns[0]);
    ColumnViewer<TYPE_INT> len_viewer(columns[1]);
    ColumnViewer<TYPE_VARCHAR> fill_viewer(columns[2]);

    std::vector<size_t> non_const_fill_index;
    const std::vector<size_t>* fill_index = nullptr;
    Slice non_const_fill;
    const Slice* fill = nullptr;
    // pad_is_const, compute pad_utf8_index once in pad_prepare
    if constexpr (pad_is_const) {
        fill_index = &state->fill_utf8_index;
        fill = &state->fill;
    } else {
        fill_index = &non_const_fill_index;
        fill = &non_const_fill;
    }

    const auto num_rows = columns[0]->size();
    NullableBinaryColumnBuilder builder;
    builder.resize(num_rows, 0);
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_nulls = builder.get_null_data();
    Bytes dst_bytes;
    dst_bytes.reserve(16ULL << 20);

    size_t dst_off = 0;
    bool has_null = false;
    for (int i = 0; i < num_rows; ++i) {
        // NULL if any [str, len, pad] is NULL
        if (str_viewer.is_null(i) || len_viewer.is_null(i) || fill_viewer.is_null(i)) {
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            dst_nulls[i] = 1;
            continue;
        }

        int len = len_viewer.value(i);
        // NULL if len < 0 || len > get_olap_string_max_length()
        if ((uint32)len > get_olap_string_max_length()) {
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            dst_nulls[i] = 1;
            continue;
        }
        // empty string if len = 0
        if (len == 0) {
            dst_offsets.set(i + 1, dst_off);
            continue;
        }
        auto str = str_viewer.value(i);
        // compute utf8 index per slice if pad_is_const is false
        if constexpr (!pad_is_const) {
            non_const_fill = fill_viewer.value(i);
            non_const_fill_index.clear();
            get_utf8_index(*fill, &non_const_fill_index);
        }

        size_t fill_len = 0;
        if constexpr (src_is_ascii) {
            // ASCII case: len is less than str.size
            if (str.size >= len) {
                dst_bytes.resize(dst_off + len);
                strings::memcpy_inlined(dst_bytes.data() + dst_off, str.data, len);
                dst_off += len;
                dst_offsets.set(i + 1, dst_off);
                continue;
            }
            fill_len = len - str.size;
        } else {
            // UTF8 case: len is less than utf8_length(str)
            size_t skipped_chars = 0;
            const auto end = skip_leading_utf8<true>(str.data, str.data + str.size, len, &skipped_chars);
            if (skipped_chars >= len) {
                const auto real_len = end - str.data;
                dst_bytes.resize(dst_off + real_len);
                strings::memcpy_inlined(dst_bytes.data() + dst_off, str.data, real_len);
                dst_off += real_len;
                dst_offsets.set(i + 1, dst_off);
                continue;
            }
            fill_len = len - skipped_chars;
        }

        const size_t fill_size = fill_index->size();
        // if pad_size = 0, return left(str, len);
        if (fill_size == 0) {
            dst_bytes.resize(dst_off + str.size);
            strings::memcpy_inlined(dst_bytes.data() + dst_off, str.data, str.size);
            dst_off += str.size;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }

        const size_t fill_times = fill_len / fill_size;
        const size_t fill_rest = (*fill_index)[fill_len % fill_size];
        const size_t dst_slice_size = str.size + fill->size * fill_times + fill_rest;

        // result is oversize, return NULL
        if (dst_slice_size > get_olap_string_max_length()) {
            has_null = true;
            dst_offsets.set(i + 1, dst_off);
            dst_nulls[i] = 1;
            continue;
        }

        DCHECK(dst_bytes.size() == dst_off);
        dst_bytes.resize(dst_off + dst_slice_size);
        const auto dst_begin = dst_bytes.data();
        // put str to leftmost if pad_type is PAD_TYPE_RIGHT
        if constexpr (pad_type == PAD_TYPE_RIGHT) {
            strings::memcpy_inlined(dst_begin + dst_off, str.data, str.size);
            dst_off += str.size;
        }
        // copy the entire pad for the pad_times rounds
        fast_repeat((uint8_t*)dst_begin + dst_off, (uint8_t*)fill->data, fill->size, fill_times);
        dst_off += fill->size * fill_times;
        // copy the prefix of pad string for the last round
        strings::memcpy_inlined((uint8_t*)dst_begin + dst_off, (uint8_t*)fill->data, fill_rest);
        dst_off += fill_rest;
        // put str to rightmost if pad_type if PAD_TYPE_LEFT
        if constexpr (pad_type == PAD_TYPE_LEFT) {
            strings::memcpy_inlined(dst_begin + dst_off, str.data, str.size);
            dst_off += str.size;
        }
        dst_offsets.set(i + 1, dst_off);
    }
    DCHECK(dst_bytes.size() == dst_off);
    builder.data_column_raw_ptr()->get_bytes().swap(reinterpret_cast<Bytes&>(dst_bytes));
    builder.set_has_null(has_null);
    return builder.build(ColumnHelper::is_all_const(columns));
}

template <bool pad_is_const, PadType pad_type>
ColumnPtr pad_not_const_check_ascii(const Columns& columns, [[maybe_unused]] const PadState* state) {
    auto src = ColumnHelper::get_binary_column(columns[0].get());
    auto bytes = src->get_immutable_bytes();
    auto is_ascii = validate_ascii_fast((const char*)bytes.data(), bytes.size());
    if (is_ascii) {
        return pad_not_const<true, pad_is_const, pad_type>(columns, state);
    } else {
        return pad_not_const<false, pad_is_const, pad_type>(columns, state);
    }
}
// pad
template <PadType pad_type>
static ColumnPtr pad(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto state = (PadState*)context->get_function_state(FunctionContext::FRAGMENT_LOCAL);
    if (state != nullptr) {
        if (state->is_const) {
            return pad_const<pad_type>(columns, state);
        } else if (state->fill_is_const) {
            return pad_not_const_check_ascii<true, pad_type>(columns, state);
        } else {
            return pad_not_const_check_ascii<false, pad_type>(columns, nullptr);
        }
    } else {
        return pad_not_const_check_ascii<false, pad_type>(columns, nullptr);
    }
}

// lpad
StatusOr<ColumnPtr> StringFunctions::lpad(FunctionContext* context, const Columns& columns) {
    RETURN_COLUMN(pad<PAD_TYPE_LEFT>(context, columns), "lpad");
}

// rpad
StatusOr<ColumnPtr> StringFunctions::rpad(FunctionContext* context, const Columns& columns) {
    RETURN_COLUMN(pad<PAD_TYPE_RIGHT>(context, columns), "rpad");
}

// append_trailing_char_if_absent
StatusOr<ColumnPtr> StringFunctions::append_trailing_char_if_absent(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    size_t row_num = columns[0]->size();
    bool is_src_col_nullable = columns[0]->is_nullable();
    bool is_tailing_col_nullable = columns[1]->is_nullable();
    if (is_src_col_nullable) {
        if (columns[0]->size() == ColumnHelper::count_nulls(columns[0])) {
            return ColumnHelper::create_const_null_column(columns[0]->size());
        }
    } else if (is_tailing_col_nullable) {
        if (columns[1]->size() == ColumnHelper::count_nulls(columns[1])) {
            return ColumnHelper::create_const_null_column(columns[0]->size());
        }
    }

    bool is_src_col_const = columns[0]->is_constant();
    bool is_tailing_col_const = columns[1]->is_constant();
    if (!is_src_col_const && is_tailing_col_const) {
        // The most common scene for append_trailing_char_if_absent is
        // src_col(not constant), tailing_col(constant).
        // So I optimize this scene for memory copy.
        //   First allocate enough dst memory for dest column.
        //   Second memcpy tailing char to dest memory when conditions match.
        // The kernel is to optimized small memory copy using strings::memcpy_inlined
        // and eliminate the extra one memory copy.

        auto* const_tailing = ColumnHelper::as_raw_column<ConstColumn>(columns[1]);
        auto tailing_col = ColumnHelper::cast_to<TYPE_VARCHAR>(const_tailing->data_column());
        const Slice& slice = tailing_col->get_slice(0);
        if (slice.size != 1) {
            return ColumnHelper::create_const_null_column(columns[0]->size());
        }

        const BinaryColumn* src = nullptr;
        MutableColumnPtr dst = nullptr;
        BinaryColumn* binary_dst = nullptr;
        if (columns[0]->is_nullable()) {
            auto* src_null = ColumnHelper::as_raw_column<NullableColumn>(columns[0]);
            src = ColumnHelper::as_raw_column<BinaryColumn>(src_null->data_column());

            MutableColumnPtr data = RunTimeColumnType<TYPE_VARCHAR>::create();
            binary_dst = ColumnHelper::as_raw_column<BinaryColumn>(data.get());
            dst = NullableColumn::create(std::move(data), Column::mutate(src_null->null_column()));
        } else {
            src = ColumnHelper::as_raw_column<BinaryColumn>(columns[0]);
            MutableColumnPtr data = RunTimeColumnType<TYPE_VARCHAR>::create();
            binary_dst = ColumnHelper::as_raw_column<BinaryColumn>(data.get());
            dst = std::move(data);
        }
        auto src_data = src->get_immutable_bytes();
        const auto& src_offsets = src->get_offset();

        auto& dst_data = binary_dst->get_bytes();
        auto& dst_offsets = binary_dst->get_offset();

        dst_data.resize(src_data.size() + row_num);
        dst_offsets.resize(row_num + 1);
        dst_offsets.set(0, 0);

        size_t src_offset = 0;
        size_t dst_offset = 0;

        for (int row = 0; row < row_num; ++row) {
            size_t src_length = src_offsets[row + 1] - src_offsets[row];
            // memcpy_inlined is better to copy small memory
            // it can inlines the optimal realization for sizes 1 to 16.
            // In my test, when string is less than 20 bytes, it can
            // improve performance by 20% in one thousand million rows.
            strings::memcpy_inlined(&dst_data[dst_offset], &src_data[src_offset], src_length);

            src_offset = src_offsets[row + 1];
            dst_offset += src_length;
            // Slice size must be 1, because has checked before
            if (src_length > 0 && memcmp(&dst_data[dst_offset - 1], slice.data, 1) != 0) {
                memcpy(&dst_data[dst_offset], slice.data, 1);
                ++dst_offset;
            }

            dst_offsets.set(row + 1, dst_offset);
        }
        if (!dst_data.empty()) {
            dst_data.resize(dst_offsets.back());
        }

        RETURN_COLUMN(std::move(dst), "append_trailing_char_if_absent");
    } else {
        ColumnViewer<TYPE_VARCHAR> src_viewer(columns[0]);
        ColumnViewer<TYPE_VARCHAR> tailing_viewer(columns[1]);

        ColumnBuilder<TYPE_VARCHAR> dst_builder(row_num);

        for (int row = 0; row < row_num; ++row) {
            if (src_viewer.is_null(row) || tailing_viewer.is_null(row) || tailing_viewer.value(row).size != 1) {
                dst_builder.append_null();
                continue;
            }

            auto str = src_viewer.value(row);
            auto tailing_char = tailing_viewer.value(row);

            if (str.size == 0 || str.data[str.size - 1] == tailing_char.data[0]) {
                dst_builder.append(str);
                continue;
            }

            std::string s(str.data, str.size);
            s.append(tailing_char.data, 1);
            dst_builder.append(Slice(s));
        }

        RETURN_COLUMN(dst_builder.build(ColumnHelper::is_all_const(columns)), "append_trailing_char_if_absent");
    }
}

// length
DEFINE_UNARY_FN_WITH_IMPL(lengthImpl, str) {
    return str.size;
}

StatusOr<ColumnPtr> StringFunctions::length(FunctionContext* context, const Columns& columns) {
    return VectorizedStrictUnaryFunction<lengthImpl>::evaluate<TYPE_VARCHAR, TYPE_INT>(columns[0]);
}

DEFINE_UNARY_FN_WITH_IMPL(utf8LengthImpl, str) {
    return utf8_len(str.data, str.data + str.size);
}

StatusOr<ColumnPtr> StringFunctions::utf8_length(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStrictUnaryFunction<utf8LengthImpl>::evaluate<TYPE_VARCHAR, TYPE_INT>(columns[0]);
}

template <char CA, char CZ>
static inline void vectorized_toggle_case(const ImmBytes src, Bytes* dst) {
    const size_t size = src.size();
    // resize of raw::RawVectorPad16 is faster than std::vector because of
    // no initialization
    static_assert(sizeof(Bytes::value_type) == 1, "Underlying element type must be 8-bit width");
    static_assert(std::is_trivially_destructible_v<Bytes::value_type>,
                  "Underlying element type must have a trivial destructor");
    Bytes buffer;
    buffer.resize(size);
    uint8_t* dst_ptr = buffer.data();
    char* begin = (char*)(src.data());
    char* end = (char*)(begin + size);
    char* src_ptr = begin;
#if defined(__SSE2__)
    static constexpr int SSE2_BYTES = sizeof(__m128i);
    const char* sse2_end = begin + (size & ~(SSE2_BYTES - 1));
    const auto a_minus1 = _mm_set1_epi8(CA - 1);
    const auto z_plus1 = _mm_set1_epi8(CZ + 1);
    const auto flips = _mm_set1_epi8(32);

    for (; src_ptr > sse2_end; src_ptr += SSE2_BYTES, dst_ptr += SSE2_BYTES) {
        auto bytes = _mm_loadu_si128((const __m128i*)src_ptr);
        // the i-th byte of masks is set to 0xff if the corresponding byte is
        // between a..z when computing upper function (A..Z when computing lower function),
        // otherwise set to 0;
        auto masks = _mm_and_si128(_mm_cmpgt_epi8(bytes, a_minus1), _mm_cmpgt_epi8(z_plus1, bytes));
        // only flip 5th bit of lowcase(uppercase) byte, other bytes keep verbatim.
        _mm_storeu_si128((__m128i*)dst_ptr, _mm_xor_si128(bytes, _mm_and_si128(masks, flips)));
    }
#endif
    // only flip 5th bit of lowcase(uppercase) byte, other bytes keep verbatim.
    // i.e.  'a' and 'A' are 0b0110'0001 and 0b'0100'0001 respectively in binary form,
    // whether 'a' to 'A' or 'A' to 'a' conversion, just flip 5th bit(xor 32).
    for (; src_ptr < end; src_ptr += 1, dst_ptr += 1) {
        *dst_ptr = *src_ptr ^ (((CA <= *src_ptr) & (*src_ptr <= CZ)) << 5);
    }
    // move semantics
    *dst = std::move(buffer);
}

template <bool to_upper>
void utf8_case_toggle(ImmBytes src_bytes, const Offsets& src_offsets, Bytes* dst_bytes, Offsets* dst_offsets) {
    UErrorCode err_code = U_ZERO_ERROR;
    UCaseMap* case_map = ucasemap_open("", U_FOLD_CASE_DEFAULT, &err_code);
    if (U_FAILURE(err_code)) {
        throw std::runtime_error(fmt::format("Failed to open case map: {}", u_errorName(err_code)));
    }
    DeferOp defer([&]() { ucasemap_close(case_map); });
    size_t num_rows = src_offsets.size() - 1;
    size_t current_dst_size = dst_bytes->size();

    size_t current_offset = 0;
    dst_offsets->set(0, 0);
    for (size_t i = 0; i < num_rows; i++) {
        const auto* src_data = reinterpret_cast<const char*>(src_bytes.data() + src_offsets[i]);
        size_t src_len = src_offsets[i + 1] - src_offsets[i];

        auto* dst_data = dst_bytes->data() + current_offset;
        int32_t dst_size;
        if constexpr (to_upper) {
            dst_size = ucasemap_utf8ToUpper(case_map, reinterpret_cast<char*>(dst_data),
                                            dst_bytes->size() - current_offset, src_data, src_len, &err_code);
        } else {
            dst_size = ucasemap_utf8ToLower(case_map, reinterpret_cast<char*>(dst_data),
                                            dst_bytes->size() - current_offset, src_data, src_len, &err_code);
        }
        if (err_code == U_BUFFER_OVERFLOW_ERROR || err_code == U_STRING_NOT_TERMINATED_WARNING) {
            // Some unicode characters occupy different numbers of bytes after case conversion.
            // When this happens, we need to expand the capacity.
            // Considering that there are not many such characters, we will not reserve additional memory during resize.
            // If necessary, we can make some strategies for reserving memory in the future.
            current_dst_size = current_offset + dst_size + 1;
            dst_bytes->resize(current_dst_size);
            dst_data = dst_bytes->data() + current_offset;

            err_code = U_ZERO_ERROR;
            if constexpr (to_upper) {
                dst_size = ucasemap_utf8ToUpper(case_map, reinterpret_cast<char*>(dst_data),
                                                dst_bytes->size() - current_offset, src_data, src_len, &err_code);
            } else {
                dst_size = ucasemap_utf8ToLower(case_map, reinterpret_cast<char*>(dst_data),
                                                dst_bytes->size() - current_offset, src_data, src_len, &err_code);
            }
        }
        if (err_code != U_ZERO_ERROR) {
            throw std::runtime_error(fmt::format("Failed to convert case: {}", u_errorName(err_code)));
        }
        current_offset += dst_size;
        dst_offsets->set(i + 1, current_offset);
    };
    dst_bytes->resize(current_offset);
}

template <bool to_upper>
template <LogicalType Type, LogicalType ResultType>
ColumnPtr StringCaseToggleFunction<to_upper>::evaluate(const ColumnPtr& v1) {
    const auto* src = down_cast<const BinaryColumn*>(v1.get());
    auto src_bytes = src->get_immutable_bytes();
    const auto& src_offsets = src->get_offset();
    auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
    auto& dst_offsets = dst->get_offset();
    auto& dst_bytes = dst->get_bytes();
    dst_offsets = src_offsets;
    if constexpr (to_upper) {
        vectorized_toggle_case<'a', 'z'>(src_bytes, &dst_bytes);
    } else {
        vectorized_toggle_case<'A', 'Z'>(src_bytes, &dst_bytes);
    }
    return dst;
}

template struct StringCaseToggleFunction<true>;
template ColumnPtr StringCaseToggleFunction<true>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(const ColumnPtr& v1);

template struct StringCaseToggleFunction<false>;
template ColumnPtr StringCaseToggleFunction<false>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(const ColumnPtr& v1);

template <bool to_upper>
struct UTF8StringCaseToggleFunction {
public:
    template <LogicalType Type, LogicalType ResultType>
    static ColumnPtr evaluate(const ColumnPtr& v1) {
        const auto* src = down_cast<const BinaryColumn*>(v1.get());
        auto src_bytes = src->get_immutable_bytes();
        const auto& src_offsets = src->get_offset();
        auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
        auto& dst_offsets = dst->get_offset();
        auto& dst_bytes = dst->get_bytes();
        if (validate_ascii_fast(reinterpret_cast<const char*>(src_bytes.data()), src_bytes.size())) {
            dst_offsets = src_offsets;
            // if all characters are ascii, we process them with the fast path
            if constexpr (to_upper) {
                vectorized_toggle_case<'a', 'z'>(src_bytes, &dst_bytes);
            } else {
                vectorized_toggle_case<'A', 'Z'>(src_bytes, &dst_bytes);
            }
        } else {
            dst_bytes.resize(src_offsets.back());
            dst_offsets.resize(src_offsets.size());
            utf8_case_toggle<to_upper>(src_bytes, src_offsets, &dst_bytes, &dst_offsets);
        }

        return dst;
    }
};

// lower
DEFINE_STRING_UNARY_FN_WITH_IMPL(lowerImpl, str) {
    std::string v = str.to_string();
    std::transform(v.begin(), v.end(), v.begin(), [](unsigned char c) { return std::tolower(c); });
    return v;
}

Status StringFunctions::lower_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    auto state = new LowerUpperState();
    if (context->state()->lower_upper_support_utf8()) {
        state->impl_func = VectorizedUnaryFunction<UTF8StringCaseToggleFunction<false>>::evaluate<TYPE_VARCHAR>;
    } else {
        state->impl_func = VectorizedUnaryFunction<StringCaseToggleFunction<false>>::evaluate<TYPE_VARCHAR>;
    }
    context->set_function_state(scope, state);
    return Status::OK();
}

Status StringFunctions::lower_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<LowerUpperState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

StatusOr<ColumnPtr> StringFunctions::lower(FunctionContext* context, const Columns& columns) {
    auto* state = reinterpret_cast<LowerUpperState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    return state->impl_func(columns[0]);
}

// upper
DEFINE_STRING_UNARY_FN_WITH_IMPL(upperImpl, str) {
    std::string v = str.to_string();
    std::transform(v.begin(), v.end(), v.begin(), [](unsigned char c) { return std::toupper(c); });
    return v;
}

Status StringFunctions::upper_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    auto state = new LowerUpperState();
    if (context->state()->lower_upper_support_utf8()) {
        state->impl_func = VectorizedUnaryFunction<UTF8StringCaseToggleFunction<true>>::evaluate<TYPE_VARCHAR>;
    } else {
        state->impl_func = VectorizedUnaryFunction<StringCaseToggleFunction<true>>::evaluate<TYPE_VARCHAR>;
    }
    context->set_function_state(scope, state);
    return Status::OK();
}

Status StringFunctions::upper_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<LowerUpperState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

StatusOr<ColumnPtr> StringFunctions::upper(FunctionContext* context, const Columns& columns) {
    auto* state = reinterpret_cast<LowerUpperState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    return state->impl_func(columns[0]);
}

static inline void ascii_reverse_per_slice(const char* src_begin, const char* src_end, char* dst_curr) {
    auto src_curr = src_begin;
#if defined(__SSSE3__) && defined(__SSE2__)
    auto const size = src_end - src_begin;
    constexpr auto SSE2_SIZE = sizeof(__m128i);
    const auto ctrl_masks = _mm_set_epi64((__m64)0x00'01'02'03'04'05'06'07ull, (__m64)0x08'09'0a'0b'0c'0d'0e'0full);
    const auto sse2_end = src_begin + (size & ~(SSE2_SIZE - 1));
    for (; src_curr < sse2_end; src_curr += SSE2_SIZE) {
        dst_curr -= SSE2_SIZE;
        _mm_storeu_si128((__m128i*)dst_curr, _mm_shuffle_epi8(_mm_loadu_si128((__m128i*)src_curr), ctrl_masks));
    }
#endif
    for (; src_curr < src_end; ++src_curr) {
        --dst_curr;
        *dst_curr = *src_curr;
    }
}

static inline void utf8_reverse_per_slice(const char* src_begin, const char* src_end, char* dst_curr) {
    auto src_curr = src_begin;
    for (auto char_size = 0; src_curr < src_end; src_curr += char_size) {
        char_size = UTF8_BYTE_LENGTH_TABLE[(uint8_t)*src_curr];
        // utf8 chars are copied from src_curr to  dst_curr one by one reversely, an illegal utf8 char
        // would give a larger char_size than expected, which would cause dst_curr advance to exceed its lower,
        // so protect char_size to not exceeds src_end-src_curr.
        char_size = std::min<size_t>(src_end - src_curr, char_size);
        dst_curr -= char_size;
        strings::memcpy_inlined(dst_curr, src_curr, char_size);
    }
}

template <bool is_ascii>
static inline void reverse(const BinaryColumn* src, Bytes* dst_bytes) {
    const auto num_rows = src->size();
    char* dst_curr = (char*)dst_bytes->data();
    for (auto i = 0; i < num_rows; ++i) {
        auto s = src->get_slice(i);
        auto begin = s.data;
        auto end = s.data + s.size;
        dst_curr += s.size;
        if constexpr (is_ascii) {
            ascii_reverse_per_slice(begin, end, dst_curr);
        } else {
            utf8_reverse_per_slice(begin, end, dst_curr);
        }
    }
}

struct ReverseFunction {
    template <LogicalType Type, LogicalType ResultType>
    static inline ColumnPtr evaluate(const ColumnPtr& column) {
        const auto* src = down_cast<const BinaryColumn*>(column.get());
        auto src_bytes = src->get_immutable_bytes();
        const auto& src_offsets = src->get_offset();

        auto result = BinaryColumn::create();
        auto& dst_bytes = result->get_bytes();
        auto& dst_offsets = result->get_offset();

        dst_offsets = src_offsets;
        dst_bytes.resize(src_bytes.size());

        const auto is_ascii = validate_ascii_fast((const char*)src_bytes.data(), src_bytes.size());
        if (is_ascii) {
            reverse<true>(src, &dst_bytes);
        } else {
            reverse<false>(src, &dst_bytes);
        }
        return result;
    }
};

StatusOr<ColumnPtr> StringFunctions::reverse(FunctionContext* context, const Columns& columns) {
    return VectorizedUnaryFunction<ReverseFunction>::evaluate<TYPE_VARCHAR>(columns[0]);
}

// strings with little spaces can not benefit from simd optimization,
// simd_optimization = false, turn off SIMD optimization
template <bool simd_optimization, bool trim_single, bool trim_utf8>
static inline const char* skip_leading_spaces(const char* begin, const char* end, const std::string& remove,
                                              const std::vector<size_t>& utf8_index) {
    auto p = begin;
#if defined(__SSE2__)
    if constexpr (simd_optimization && trim_single) {
        const auto size = end - begin;
        const auto SSE2_BYTES = sizeof(__m128i);
        const auto sse2_end = begin + (size & ~(SSE2_BYTES - 1));
        const auto spaces = _mm_set1_epi8(remove[0]);
        for (; p < sse2_end; p += SSE2_BYTES) {
            uint32_t masks = _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128((__m128i*)p), spaces));
            int pos = __builtin_ctz((1u << SSE2_BYTES) | ~masks);
            if (pos < SSE2_BYTES) {
                return p + pos;
            }
        }
    }
#endif
    if constexpr (trim_single) {
        if (remove[0] == ' ') {
            for (; p < end && *p == ' '; ++p) {
            }
        } else {
            for (; p < end && *p == remove[0]; ++p) {
            }
        }
    } else if constexpr (!trim_utf8) {
        for (; p < end && remove.find(*p) != remove.npos; ++p) {
        }
    } else {
        size_t char_size = UTF8_BYTE_LENGTH_TABLE[(uint8_t)*p];
        while (p < end && utf8_contains(remove, utf8_index, {p, char_size})) {
            char_size = UTF8_BYTE_LENGTH_TABLE[(uint8_t)*p];
            p += char_size;
        }
    }
    return p;
}

// strings with little spaces can not benefit from simd optimization,
// simd_optimization = false, turn off SIMD optimization
template <bool simd_optimization, bool trim_single, bool trim_utf8>
static const char* skip_trailing_spaces(const char* begin, const char* end, const std::string& remove,
                                        const std::vector<size_t>& utf8_index) {
    if (UNLIKELY(begin == nullptr)) {
        return begin;
    }
    // Nothing to trim when the slice is empty. Avoids walking backwards from
    // end - 1, which would underflow when begin == end.
    if (begin == end) {
        return end;
    }
    auto p = end;
#if defined(__SSE2__)
    if constexpr (simd_optimization && trim_single && !trim_utf8) {
        const auto size = end - begin;
        const auto SSE2_BYTES = sizeof(__m128i);
        const auto sse2_begin = end - (size & ~(SSE2_BYTES - 1));
        const auto spaces = _mm_set1_epi8(remove[0]);
        for (p = end - SSE2_BYTES; p >= sse2_begin; p -= SSE2_BYTES) {
            uint32_t masks = _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128((__m128i*)p), spaces));
            int pos = __builtin_clz(~(masks << SSE2_BYTES));
            if (pos < SSE2_BYTES) {
                return p + SSE2_BYTES - pos;
            }
        }
        p += SSE2_BYTES;
    }
#endif
    if constexpr (trim_single) {
        if (remove[0] == ' ') {
            for (--p; p >= begin && *p == ' '; --p) {
            }
        } else {
            for (--p; p >= begin && *p == remove[0]; --p) {
            }
        }
    } else if constexpr (!trim_utf8) {
        for (--p; p >= begin && remove.find(*p) != remove.npos; --p) {
        }
    } else {
        p--;
        while (true) {
            // TODO: Maybe we could also match the charcters in reverse order instead of find the start of utf-8 char
            Slice utf8_char = utf8_char_start(p);
            if (!utf8_contains(remove, utf8_index, utf8_char)) {
                break;
            }
            p = utf8_char.data - 1;
            if (p < begin) {
                break;
            }
        }
    }
    return p + 1;
}

enum TrimType { TRIM_LEFT, TRIM_RIGHT, TRIM_BOTH };
enum TrimSimdOptimization { TRIM_SIMD_NONE, TRIM_SIMD_LEFT, TRIM_SIMD_RIGHT, TRIM_SIMD_BOTH };

template <TrimType trim_type, TrimSimdOptimization trim_simd_optimization, bool compute_spaces_num, bool trim_single,
          bool trim_utf8>
static inline void trim_per_slice(const BinaryColumn* src, const size_t i, Bytes* bytes, Offsets* offsets,
                                  const std::string& remove, const std::vector<size_t>& utf8_index,
                                  [[maybe_unused]] size_t* leading_spaces_num,
                                  [[maybe_unused]] size_t* trailing_spaces_num) {
    auto s = src->get_slice(i);
    if (UNLIKELY(s.size == 0)) {
        offsets->set(i + 1, bytes->size());
        return;
    }

    const auto begin = s.data;
    const auto end = s.data + s.size;

    const char* from_ptr = begin;
    if constexpr (trim_type == TRIM_LEFT || trim_type == TRIM_BOTH) {
        constexpr auto simd_enable =
                trim_simd_optimization == TRIM_SIMD_LEFT || trim_simd_optimization == TRIM_SIMD_BOTH;
        from_ptr = skip_leading_spaces<simd_enable, trim_single, trim_utf8>(from_ptr, end, remove, utf8_index);
        if constexpr (compute_spaces_num) {
            *leading_spaces_num += from_ptr - begin;
        }
    }

    const char* to_ptr = end;
    if constexpr (trim_type == TRIM_RIGHT || trim_type == TRIM_BOTH) {
        constexpr auto simd_enable =
                trim_simd_optimization == TRIM_SIMD_RIGHT || trim_simd_optimization == TRIM_SIMD_BOTH;
        to_ptr = skip_trailing_spaces<simd_enable, trim_single, trim_utf8>(from_ptr, to_ptr, remove, utf8_index);
        if constexpr (compute_spaces_num) {
            *trailing_spaces_num += end - to_ptr;
        }
    }

    bytes->insert(bytes->end(), (uint8*)from_ptr, (uint8*)to_ptr);
    offsets->set(i + 1, bytes->size());
}

template <TrimType trim_type, size_t simd_threshold, bool trim_single, bool trim_utf8>
struct AdaptiveTrimFunction {
    template <LogicalType Type, LogicalType ResultType, class RemoveArg, class Utf8Index>
    static ColumnPtr evaluate(const ColumnPtr& column, RemoveArg&& remove, Utf8Index&& utf8_index) {
        const auto* src = down_cast<const BinaryColumn*>(column.get());

        auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
        auto& dst_offsets = dst->get_offset();
        auto& dst_bytes = dst->get_bytes();

        const auto num_rows = src->size();
        const auto src_bytes_size = src->get_immutable_bytes().size();
        dst_offsets.make_room(num_rows + 1, src_bytes_size);
        dst_offsets.set(0, 0);
        dst_bytes.reserve(capped_string_function_initial_reserve(src_bytes_size));

        size_t i = 0;
        const auto sample_num = std::min(num_rows, 100ul);
        size_t leading_spaces_num = 0;
        size_t trailing_spaces_num = 0;

        for (; i < sample_num; ++i) {
            trim_per_slice<trim_type, TRIM_SIMD_NONE, true, trim_single, trim_utf8>(
                    src, i, &dst_bytes, &dst_offsets, remove, utf8_index, &leading_spaces_num, &trailing_spaces_num);
        }
        // when the average number of leading/trailing spaces in the sample is greater than
        // simd_threshold, SIMD optimization is enabled.
        bool leading_simd = leading_spaces_num > simd_threshold * sample_num;
        bool trailing_simd = trailing_spaces_num > simd_threshold * sample_num;
        if (leading_simd && trailing_simd) {
            for (; i < num_rows; ++i) {
                trim_per_slice<trim_type, TRIM_SIMD_BOTH, false, trim_single, trim_utf8>(
                        src, i, &dst_bytes, &dst_offsets, remove, utf8_index, &leading_spaces_num,
                        &trailing_spaces_num);
            }
        } else if (leading_simd) {
            for (; i < num_rows; ++i) {
                trim_per_slice<trim_type, TRIM_SIMD_LEFT, false, trim_single, trim_utf8>(
                        src, i, &dst_bytes, &dst_offsets, remove, utf8_index, &leading_spaces_num,
                        &trailing_spaces_num);
            }
        } else if (trailing_simd) {
            for (; i < num_rows; ++i) {
                trim_per_slice<trim_type, TRIM_SIMD_RIGHT, false, trim_single, trim_utf8>(
                        src, i, &dst_bytes, &dst_offsets, remove, utf8_index, &leading_spaces_num,
                        &trailing_spaces_num);
            }
        } else {
            for (; i < num_rows; ++i) {
                trim_per_slice<trim_type, TRIM_SIMD_NONE, false, trim_single, trim_utf8>(
                        src, i, &dst_bytes, &dst_offsets, remove, utf8_index, &leading_spaces_num,
                        &trailing_spaces_num);
            }
        }
        return dst;
    }
};

struct TrimState {
    std::string remove_chars;
    bool is_utf8;
    std::vector<size_t> utf8_index;
};

template <TrimType trim_type>
static StatusOr<ColumnPtr> trim_impl(FunctionContext* context, const starrocks::Columns& columns) {
    auto* state = reinterpret_cast<TrimState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    DCHECK(!!state);
    auto& remove_chars = state->remove_chars;
    DCHECK(remove_chars.size() > 0);
    if (!state->is_utf8) {
        if (remove_chars.size() == 1) {
            return VectorizedUnaryFunction<AdaptiveTrimFunction<trim_type, 8, true, false>>::template evaluate<
                    TYPE_VARCHAR, const std::string&>(columns[0], remove_chars, state->utf8_index);
        } else {
            return VectorizedUnaryFunction<AdaptiveTrimFunction<trim_type, 8, false, false>>::template evaluate<
                    TYPE_VARCHAR, const std::string&>(columns[0], remove_chars, state->utf8_index);
        }
    } else {
        return VectorizedUnaryFunction<AdaptiveTrimFunction<trim_type, 8, false, true>>::template evaluate<
                TYPE_VARCHAR, const std::string&>(columns[0], remove_chars, state->utf8_index);
    }
}

Status StringFunctions::trim_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    if (context->get_num_constant_columns() == 1) {
        auto* state = new TrimState();
        context->set_function_state(scope, state);
        state->remove_chars = " ";
        return Status::OK();
    }
    if (!context->is_constant_column(1)) {
        return Status::InvalidArgument("The second parameter of trim only accept literal value");
    }
    if (!context->is_notnull_constant_column(1)) {
        return Status::InvalidArgument("The second parameter should not be null");
    }
    auto remove_col = context->get_constant_column(1);
    const Slice chars = ColumnHelper::get_const_value<TYPE_VARCHAR>(remove_col);
    std::string remove(chars.get_data(), chars.get_size());
    if (remove.empty()) {
        return Status::InvalidArgument("The second parameter should not be empty string");
    }

    auto* state = new TrimState();
    context->set_function_state(scope, state);
    state->remove_chars = std::move(remove);
    size_t utf8_len = get_utf8_index(state->remove_chars, &state->utf8_index);
    state->is_utf8 = state->remove_chars.length() > utf8_len;

    return Status::OK();
}

Status StringFunctions::trim_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<TrimState*>(context->get_function_state(scope));
        delete state;
    }

    return Status::OK();
}

StatusOr<ColumnPtr> StringFunctions::trim(FunctionContext* context, const starrocks::Columns& columns) {
    return trim_impl<TRIM_BOTH>(context, columns);
}

StatusOr<ColumnPtr> StringFunctions::ltrim(FunctionContext* context, const starrocks::Columns& columns) {
    return trim_impl<TRIM_LEFT>(context, columns);
}

StatusOr<ColumnPtr> StringFunctions::rtrim(FunctionContext* context, const starrocks::Columns& columns) {
    return trim_impl<TRIM_RIGHT>(context, columns);
}

// MySQL TRIM(... FROM ...): remove the whole `remstr` byte sequence repeatedly (UTF-8 safe; empty remstr = no-op).
template <TrimType trim_type>
struct SubstrTrimFunction {
    template <LogicalType Type, LogicalType ResultType, class RemoveArg, class Utf8Index>
    static ColumnPtr evaluate(const ColumnPtr& column, RemoveArg&& remstr, Utf8Index&& /*utf8_index*/) {
        const auto* src = down_cast<const BinaryColumn*>(column.get());

        auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
        auto& dst_offsets = dst->get_offset();
        auto& dst_bytes = dst->get_bytes();

        const auto num_rows = src->size();
        dst_offsets.make_room(num_rows + 1, src->get_immutable_bytes().size());
        dst_offsets.set(0, 0);
        dst_bytes.reserve(src->get_immutable_bytes().size());

        const char* rdata = remstr.data();
        const size_t rlen = remstr.size();

        for (size_t i = 0; i < num_rows; ++i) {
            auto s = src->get_slice(i);
            const char* from = s.data;
            const char* to = s.data + s.size;
            if (rlen > 0) {
                // Compare remaining length against rlen (instead of forming
                // `from + rlen` / `to - rlen` first) to avoid constructing a
                // pointer outside the buffer when rlen exceeds what is left.
                if constexpr (trim_type == TRIM_LEFT || trim_type == TRIM_BOTH) {
                    while (static_cast<size_t>(to - from) >= rlen && memcmp(from, rdata, rlen) == 0) {
                        from += rlen;
                    }
                }
                if constexpr (trim_type == TRIM_RIGHT || trim_type == TRIM_BOTH) {
                    while (static_cast<size_t>(to - from) >= rlen && memcmp(to - rlen, rdata, rlen) == 0) {
                        to -= rlen;
                    }
                }
            }
            dst_bytes.insert(dst_bytes.end(), (uint8_t*)from, (uint8_t*)to);
            dst_offsets.set(i + 1, dst_bytes.size());
        }
        return dst;
    }
};

template <TrimType trim_type>
static StatusOr<ColumnPtr> substr_trim_impl(FunctionContext* context, const starrocks::Columns& columns) {
    auto* state = reinterpret_cast<TrimState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    DCHECK(!!state);
    return VectorizedUnaryFunction<SubstrTrimFunction<trim_type>>::template evaluate<TYPE_VARCHAR, const std::string&>(
            columns[0], state->remove_chars, state->utf8_index);
}

Status StringFunctions::trim_string_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    if (!context->is_constant_column(1)) {
        return Status::InvalidArgument(
                "The second parameter of trim_string/ltrim_string/rtrim_string only accepts a literal value");
    }
    if (!context->is_notnull_constant_column(1)) {
        return Status::InvalidArgument("The second parameter should not be null");
    }
    auto remove_col = context->get_constant_column(1);
    const Slice chars = ColumnHelper::get_const_value<TYPE_VARCHAR>(remove_col);

    auto* state = new TrimState();
    context->set_function_state(scope, state);
    state->remove_chars.assign(chars.get_data(), chars.get_size()); // empty allowed -> no-op
    state->is_utf8 = false;
    return Status::OK();
}

StatusOr<ColumnPtr> StringFunctions::trim_string(FunctionContext* context, const starrocks::Columns& columns) {
    return substr_trim_impl<TRIM_BOTH>(context, columns);
}

StatusOr<ColumnPtr> StringFunctions::ltrim_string(FunctionContext* context, const starrocks::Columns& columns) {
    return substr_trim_impl<TRIM_LEFT>(context, columns);
}

StatusOr<ColumnPtr> StringFunctions::rtrim_string(FunctionContext* context, const starrocks::Columns& columns) {
    return substr_trim_impl<TRIM_RIGHT>(context, columns);
}

DEFINE_STRING_UNARY_FN_WITH_IMPL(hex_intImpl, v) {
    // TODO: this is probably unreasonably slow
    std::stringstream ss;
    ss << std::hex << std::uppercase << v;
    return ss.str();
}

StatusOr<ColumnPtr> StringFunctions::hex_int(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<hex_intImpl>::evaluate<TYPE_BIGINT, TYPE_VARCHAR>(columns[0]);
}

static constexpr char const* alphabet = "0123456789ABCDEF";
DEFINE_STRING_UNARY_FN_WITH_IMPL(hex_stringImpl, str) {
    std::string s;
    raw::stl_string_resize_uninitialized(&s, str.size << 1);
    auto* p = s.data();
    const auto* q = str.data;
    const auto* end = str.data + str.size;
    while (q != end) {
        int ci = static_cast<unsigned char>(*q++);
        *p++ = alphabet[ci >> 4];
        *p++ = alphabet[ci & 0xf];
    }
    return s;
}

StatusOr<ColumnPtr> StringFunctions::hex_string(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<hex_stringImpl>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(columns[0]);
}

#ifdef __AVX2__
static inline bool hexdigit_4chars(char ch0, char ch1, char ch2, char ch3, char* ret0, char* ret1) {
    const auto bs = _mm256_set_epi64x(0x6660'4640'392f'0000, 0x6660'4640'392f'0000, 0x6660'4640'392f'0000,
                                      0x6660'4640'392f'0000);
    auto chs = _mm256_set_epi8(ch3, ch3, ch3, ch3, ch3, ch3, '\1', '\1', ch2, ch2, ch2, ch2, ch2, ch2, '\1', '\1', ch1,
                               ch1, ch1, ch1, ch1, ch1, '\1', '\1', ch0, ch0, ch0, ch0, ch0, ch0, '\1', '\1');

    auto x = _mm256_sub_epi8(bs, chs);
    // mask         legal  bits  range
    // 11111111   N  6    'z' < ch
    // 01111111   Y  5    'a' <= ch <= 'z'
    // 00111111   N  4    'a' < ch < 'Z'
    // 00011111   Y  3    'Z' <= ch <= 'A'
    // 00001111   N  2    '9' < ch < 'A'
    // 00000111   Y  1    '0' <= ch <= '9'
    // 00000011   N  0     ch < '0'
    auto mask = _mm256_movemask_epi8(x);
    // if bits == 0x1; then t = -1;otherwise t = 9;
    // ch in 0..9; 1st byte is ('0' - 1 - ch), so obtain (ch - '0') from -1 - ('0' - 1 - ch)
    // ch in A..F; 3st byte is ('A' - 1 - ch), so obtain (ch - 'A' + 10) from -9 - ('A' - 1 - ch)
    // ch in a..f; 5st byte is ('a' - 1 - ch), so obtain (ch - 'a' + 10) from -9 - ('a' - 1 - ch)

    // process ch0
#define PROCESS_CHAR(i, stmt)                                                                           \
    do {                                                                                                \
        auto mask0 = mask & 0xff;                                                                       \
        auto bits = 30 - __builtin_clz(mask0);                                                          \
        if ((bits & 0x1) == 0) {                                                                        \
            return false;                                                                               \
        }                                                                                               \
        auto t = (10 & (0xff << ((bits == 0b1) << 3))) - 1;                                             \
        auto bytes_vec = (__v32qi)_mm256_srli_epi64(_mm256_permute4x64_epi64(x, (i)), (bits + 1) << 3); \
        auto delta = bytes_vec[0];                                                                      \
        stmt;                                                                                           \
    } while (0);

    // process ch0
    PROCESS_CHAR(0, *ret0 = static_cast<char>((t - delta) << 4));
    // process ch1
    mask >>= 8;
    PROCESS_CHAR(1, *ret0 += static_cast<char>(t - delta));
    // process ch2
    mask >>= 8;
    PROCESS_CHAR(2, *ret1 = static_cast<char>((t - delta) << 4));
    // process ch3
    mask >>= 8;
    PROCESS_CHAR(3, *ret1 += static_cast<char>(t - delta));
    return true;
}

static inline std::string unhex_4chars(Slice s) {
    const auto sz = s.size;
    if (sz == 0 || (sz & 0x1)) {
        return {};
    }
    std::string ret;
    raw::stl_string_resize_uninitialized(&ret, sz >> 1);
    const auto* q = s.data;
    const auto* end = s.data + sz;
    auto* p = ret.data();
    for (; q + 3 < end; q += 4, p += 2) {
        if (!hexdigit_4chars(q[0], q[1], q[2], q[3], &p[0], &p[1])) {
            return {};
        }
    }
    if (q == end) {
        return ret;
    }
    char dummy;
    if (!hexdigit_4chars(q[0], q[1], '0', '0', &p[0], &dummy)) {
        return {};
    }
    return ret;
}
#else
static inline char hexdigit_1char(char ch) {
    if (int value = ch - '0'; value >= 0 && value <= ('9' - '0')) {
        return value;
    } else if (int value = ch - 'A'; value >= 0 && value <= ('F' - 'A')) {
        return value + 10;
    } else if (int value = ch - 'a'; value >= 0 && value <= ('f' - 'a')) {
        return value + 10;
    } else {
        return 0xff;
    }
}

static inline std::string unhex_1char(Slice str) {
    // For uneven number of chars return empty string like Hive does.
    if (str.size == 0 || (str.size & 0x1)) {
        return {};
    }

    std::string ret;
    raw::stl_string_resize_uninitialized(&ret, str.size >> 1);
    const auto* q = str.data;
    const auto* end = str.data + str.size;
    char* p = ret.data();
    while (q < end) {
        // first half of byte
        char ch0 = hexdigit_1char(*q++);
        if ((ch0 & 0xff) == 0xff) {
            return {};
        }
        char ch1 = hexdigit_1char(*q++);
        if ((ch1 & 0xff) == 0xff) {
            return {};
        }
        *p++ = static_cast<char>((ch0 << 4) + ch1);
    }
    return ret;
}
#endif

DEFINE_STRING_UNARY_FN_WITH_IMPL(unhexImpl, str) {
#ifdef __AVX2__
    return unhex_4chars(str);
#else
    return unhex_1char(str);
#endif
}

StatusOr<ColumnPtr> StringFunctions::unhex(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<unhexImpl>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(columns[0]);
}

DEFINE_STRING_UNARY_FN_WITH_IMPL(url_encodeImpl, str) {
    return StringFunctions::url_encode_func(str.to_string());
}

std::string StringFunctions::url_encode_func(const std::string& value) {
    std::string escaped;
    raw::stl_string_resize_uninitialized(&escaped, value.size() * 3);
    char* p = escaped.data();
    for (auto c : value) {
        if (isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            *p++ = c;
            continue;
        }
        int ci = static_cast<unsigned char>(c);
        *p++ = '%';
        *p++ = alphabet[ci >> 4];
        *p++ = alphabet[ci & 0xf];
    }
    escaped.resize(p - escaped.data());
    return escaped;
}

StatusOr<ColumnPtr> StringFunctions::url_encode(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<url_encodeImpl>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(columns[0]);
}

DEFINE_STRING_UNARY_FN_WITH_IMPL(url_decodeImpl, str) {
    return StringFunctions::url_decode_func(str.to_string());
}

enum class UrlDecodeResult { OK, INCOMPLETE_ENCODING, ILLEGAL_HEX };

// Keep expected TRY failures free of exception and Status construction overhead.
static UrlDecodeResult try_url_decode_slice(const char* value, size_t len, std::string* to,
                                            size_t* error_pos = nullptr) {
    to->clear();
    to->reserve(len);
    for (size_t i = 0; i < len; i++) {
        if (value[i] == '%') {
            // A '%' must be followed by two hex digits. Without this bound check, a truncated
            // escape ("...%" or "...%X") at the end of the slice reads 1-2 bytes past it. The
            // slice is not NUL-terminated for column input (e.g. url_extract_parameter), so this
            // is an out-of-bounds read of adjacent memory whose result depends on neighbouring data.
            if (i + 2 >= len) {
                return UrlDecodeResult::INCOMPLETE_ENCODING;
            }
            char l = value[i + 1];
            char r = value[i + 2];
            if (!ascii_isxdigit(l) || !ascii_isxdigit(r)) {
                if (error_pos != nullptr) {
                    *error_pos = i;
                }
                return UrlDecodeResult::ILLEGAL_HEX;
            }
            to->push_back(static_cast<char>((strings::hex_digit_to_int(l) << 4) | strings::hex_digit_to_int(r)));
            i = i + 2;
        } else {
            to->push_back(value[i]);
        }
    }
    return UrlDecodeResult::OK;
}

static Status url_decode_slice(const char* value, size_t len, std::string* to) {
    size_t error_pos = 0;
    switch (try_url_decode_slice(value, len, to, &error_pos)) {
    case UrlDecodeResult::OK:
        return Status::OK();
    case UrlDecodeResult::INCOMPLETE_ENCODING:
        return Status::RuntimeError("decode string contains an incomplete percent-encoding");
    case UrlDecodeResult::ILLEGAL_HEX:
        return Status::RuntimeError(strings::Substitute("decode string contains illegal hex chars: $0$1",
                                                        value[error_pos + 1], value[error_pos + 2]));
    }
    __builtin_unreachable();
}

std::string StringFunctions::url_decode_func(const std::string& value) {
    std::string ret;
    auto status = url_decode_slice(value.data(), value.size(), &ret);
    if (status.ok()) {
        return ret;
    } else {
        throw std::runtime_error(std::string(status.message()));
    }
}

StatusOr<ColumnPtr> StringFunctions::url_decode(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<url_decodeImpl>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(columns[0]);
}

StatusOr<ColumnPtr> StringFunctions::try_url_decode(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    const size_t num_rows = columns[0]->size();
    const bool is_const = columns[0]->is_constant();
    const size_t size = is_const ? 1 : num_rows;
    ColumnViewer<TYPE_VARCHAR> viewer(columns[0]);
    ColumnBuilder<TYPE_VARCHAR> builder(size);
    std::string decoded;
    for (size_t row = 0; row < size; ++row) {
        if (viewer.is_null(row)) {
            builder.append_null();
            continue;
        }
        const Slice value = viewer.value(row);
        if (try_url_decode_slice(value.data, value.size, &decoded) == UrlDecodeResult::OK) {
            builder.append(Slice(decoded));
        } else {
            builder.append_null();
        }
    }
    auto result = builder.build(is_const);
    if (is_const) {
        result->resize(num_rows);
    }
    RETURN_COLUMN(std::move(result), "try_url_decode");
}

DEFINE_STRING_UNARY_FN_WITH_IMPL(sm3Impl, str) {
    const Slice& input_str = str;
    std::stringstream result;

    const unsigned char* message = (unsigned char*)input_str.data;
    unsigned long message_len = input_str.size;
    if (message_len > 0) {
        unsigned char output[32];

        // output as 256 bits(32 bytes) result.
        Sm3::sm3_compute(message, message_len, output);
        result << std::hex << std::setfill('0');

        // first 4 bytes;
        for (int i = 0; i < 4; ++i) {
            result << std::setw(2) << (output[i] & 0xFF);
        }

        // remaining 4 bytes start with " ";
        for (int i = 4; i < 32; ++i) {
            if ((i % 4) == 0) {
                result << " ";
            }
            result << std::setw(2) << (output[i] & 0xFF);
        }
    }

    return result.str();
}

StatusOr<ColumnPtr> StringFunctions::sm3(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<sm3Impl>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(columns[0]);
}

DEFINE_STRING_UNARY_FN_WITH_IMPL(blake3Impl, str) {
    const Slice& input_str = str;
    const auto* message = reinterpret_cast<const unsigned char*>(input_str.data);
    size_t message_len = input_str.size;

    uint8_t output[Blake3Hash::BLAKE3_HASH_BYTES];
    Blake3Hash::blake3_compute(message, message_len, output);

    // Format as a continuous lowercase hex string.
    static constexpr char kHex[] = "0123456789abcdef";
    std::string result;
    result.resize(Blake3Hash::BLAKE3_HASH_BYTES * 2);
    size_t pos = 0;
    for (int i = 0; i < Blake3Hash::BLAKE3_HASH_BYTES; ++i) {
        result[pos++] = kHex[(output[i] >> 4) & 0xF];
        result[pos++] = kHex[output[i] & 0xF];
    }

    return result;
}

StatusOr<ColumnPtr> StringFunctions::blake3(FunctionContext* context, const starrocks::Columns& columns) {
    return VectorizedStringStrictUnaryFunction<blake3Impl>::evaluate<TYPE_VARCHAR, TYPE_VARCHAR>(columns[0]);
}

// ascii
DEFINE_UNARY_FN_WITH_IMPL(asciiImpl, str) {
    return str.size == 0 ? 0 : static_cast<uint8_t>(str.data[0]);
}

StatusOr<ColumnPtr> StringFunctions::ascii(FunctionContext* context, const Columns& columns) {
    return VectorizedStrictUnaryFunction<asciiImpl>::evaluate<TYPE_CHAR, TYPE_INT>(columns[0]);
}

DEFINE_UNARY_FN_WITH_IMPL(get_charImpl, value) {
    char* p = (char*)&value;
    return std::string(p, 1);
}

StatusOr<ColumnPtr> StringFunctions::get_char(FunctionContext* context, const Columns& columns) {
    return VectorizedStringStrictUnaryFunction<get_charImpl>::evaluate<TYPE_INT, TYPE_CHAR>(columns[0]);
}

// strcmp
DEFINE_BINARY_FUNCTION_WITH_IMPL(strcmpImpl, lhs, rhs) {
    int ret = lhs.compare(rhs);
    if (ret == 0) {
        return 0;
    }
    return ret > 0 ? 1 : -1;
}

StatusOr<ColumnPtr> StringFunctions::strcmp(FunctionContext* context, const Columns& columns) {
    return VectorizedStrictBinaryFunction<strcmpImpl>::evaluate<TYPE_VARCHAR, TYPE_INT>(columns[0], columns[1]);
}

// strpos without instance parameter
StatusOr<ColumnPtr> StringFunctions::strpos(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    const ColumnPtr& haystack = columns[0];
    const ColumnPtr& needle = columns[1];
    ColumnPtr instance = ColumnHelper::create_const_column<TYPE_INT>(1, columns[0]->size());
    return strpos_instance(context, {haystack, needle, instance});
}

// strpos with instance parameter
StatusOr<ColumnPtr> StringFunctions::strpos_instance(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    const ColumnPtr& haystack = columns[0];
    const ColumnPtr& needle = columns[1];
    const ColumnPtr& instance = columns[2];

    ColumnViewer<TYPE_VARCHAR> haystack_viewer(haystack);
    ColumnViewer<TYPE_VARCHAR> needle_viewer(needle);
    ColumnViewer<TYPE_INT> instance_viewer(instance);

    size_t size = haystack->size();
    ColumnBuilder<TYPE_BIGINT> builder(size);

    for (size_t i = 0; i < size; ++i) {
        if (haystack_viewer.is_null(i) || needle_viewer.is_null(i) || instance_viewer.is_null(i)) {
            builder.append_null();
            continue;
        }

        const Slice& haystack_slice = haystack_viewer.value(i);
        const Slice& needle_slice = needle_viewer.value(i);
        int32_t instance_value = instance_viewer.value(i);

        // instance is 0, return 0
        if (instance_value == 0) {
            builder.append(0);
            continue;
        }

        // needle is empty, return 1
        if (needle_slice.size == 0) {
            builder.append(1);
            continue;
        }

        if (instance_value > 0) {
            int pos = -1;
            int count = 0;
            int from_index = 0;

            while (count < instance_value) {
                pos = StringFunctions::index_of(haystack_slice.data, haystack_slice.size, needle_slice.data,
                                                needle_slice.size, from_index);
                if (pos == -1) {
                    break;
                }
                count++;
                from_index = pos + 1;
            }
            builder.append(count == instance_value ? pos + 1 : 0);
        } else {
            // instance is negative, search from end
            std::vector<int> positions;
            int pos = -1;
            int from_index = 0;

            while (true) {
                pos = StringFunctions::index_of(haystack_slice.data, haystack_slice.size, needle_slice.data,
                                                needle_slice.size, from_index);
                if (pos == -1) {
                    break;
                }
                positions.push_back(pos);
                from_index = pos + 1;
            }

            // Widened on purpose. instance_value is int32_t, so std::abs(INT32_MIN) is undefined and
            // in practice yields INT32_MIN again -- still negative, because +2147483648 does not fit
            // in an int32. The bounds check below then passes for a negative value, and
            // positions.size() - abs_instance converts it to size_t, ADDING 2^31 instead of
            // subtracting. With 4-byte elements that indexes 2^33 bytes past the vector, which is
            // exactly the SIGSEGV @0x200000000 this was first reported as.
            int64_t abs_instance = std::abs(static_cast<int64_t>(instance_value));
            if (abs_instance <= static_cast<int64_t>(positions.size())) {
                builder.append(positions[positions.size() - abs_instance] + 1);
            } else {
                builder.append(0);
            }
        }
    }

    return builder.build(ColumnHelper::is_all_const({haystack, needle, instance}));
}

static inline ColumnPtr concat_const_not_null(Columns const& columns, const BinaryColumn* src,
                                              const ConcatState* state) {
    NullableBinaryColumnBuilder builder;
    auto* binary = down_cast<BinaryColumn*>(builder.data_column_raw_ptr());
    auto& nulls = builder.get_null_data();
    auto& dst_offsets = binary->get_offset();
    auto& dst_bytes = binary->get_bytes();
    auto is_null = false;

    const auto num_rows = src->size();
    dst_offsets.resize(num_rows + 1);
    dst_offsets.set(0, 0);
    nulls.resize(num_rows);

    auto& tail = state->tail;
    const auto tail_begin = (uint8_t*)tail.data();
    const auto tail_size = tail.size();
    const size_t max_length = get_olap_string_max_length();
    size_t dst_off = 0;
    // first pass: compute offsets and nulls
    for (int i = 0; i < num_rows; ++i) {
        auto s = src->get_slice(i);
        const auto dst_slice_size = s.size + tail_size;
        if (LIKELY(dst_slice_size <= max_length)) {
            dst_off += dst_slice_size;
            dst_offsets.set(i + 1, dst_off);
        } else {
            // return NULL for an oversize result
            nulls[i] = 1;
            is_null = true;
            dst_offsets.set(i + 1, dst_off);
        }
    }

    // second pass: reserve proper memory room for concatenation
    dst_bytes.resize(dst_off);
    auto dst_begin = dst_bytes.data();
    dst_off = 0;
    for (int i = 0; i < num_rows; ++i) {
        auto s = src->get_slice(i);
        const auto dst_slice_size = s.size + tail_size;
        if (LIKELY(dst_slice_size <= max_length)) {
            strings::memcpy_inlined(dst_begin + dst_off, s.data, s.size);
            dst_off += s.size;
            strings::memcpy_inlined(dst_begin + dst_off, tail_begin, tail_size);
            dst_off += tail_size;
        }
    }
    builder.set_has_null(is_null);
    return builder.build(ColumnHelper::is_all_const(columns));
}

static inline ColumnPtr concat_const(Columns const& columns, const ConcatState* state) {
    return string_func_const(concat_const_not_null, columns, state);
}

static inline ColumnPtr concat_not_const_small(std::vector<ColumnViewer<TYPE_VARCHAR>> const& list,
                                               const size_t num_rows, const size_t dst_bytes_max_size,
                                               const bool is_const) {
    NullableBinaryColumnBuilder builder;
    auto& dst_nulls = builder.get_null_data();
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();
    dst_nulls.resize(num_rows);
    dst_offsets.make_room(num_rows + 1, dst_bytes_max_size);
    dst_offsets.set(0, 0);
    dst_bytes.resize(dst_bytes_max_size);

    auto* dst_begin = (uint8_t*)dst_bytes.data();
    size_t dst_off = 0;
    bool has_null = false;

    for (int i = 0; i < num_rows; i++) {
        bool is_null = false;
        for (auto& view : list) {
            if (view.is_null(i)) {
                is_null = true;
                break;
            }
        }
        if (is_null) {
            has_null = true;
            dst_nulls[i] = 1;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }
        size_t dst_slice_len = 0;
        bool oversize = false;
        for (auto& view : list) {
            auto v = view.value(i);
            if (UNLIKELY(dst_slice_len + v.size > get_olap_string_max_length())) {
                oversize = true;
                break;
            }
            strings::memcpy_inlined(dst_begin + dst_off, v.data, v.size);
            dst_slice_len += v.size;
            dst_off += v.size;
        }

        if (UNLIKELY(oversize)) {
            has_null = true;
            dst_nulls[i] = 1;
            dst_off -= dst_slice_len;
        }
        dst_offsets.set(i + 1, dst_off);
    }
    dst_bytes.resize(dst_off);
    builder.set_has_null(has_null);
    return builder.build(is_const);
}

static inline ColumnPtr concat_not_const(Columns const& columns) {
    std::vector<ColumnViewer<TYPE_VARCHAR>> list;
    list.reserve(columns.size());
    for (const ColumnPtr& col : columns) {
        list.emplace_back(col);
    }
    const auto num_rows = columns[0]->size();
    auto dst_bytes_max_size = ColumnHelper::compute_bytes_size(columns.begin(), columns.end());
    const bool is_const = ColumnHelper::is_all_const(columns);

    // small concatenation optimization
    if (dst_bytes_max_size <= CONCAT_SMALL_OPTIMIZE_THRESHOLD) {
        return concat_not_const_small(list, num_rows, dst_bytes_max_size, is_const);
    }

    NullableBinaryColumnBuilder builder;
    builder.resize(num_rows, std::min(dst_bytes_max_size, CONCAT_SMALL_OPTIMIZE_THRESHOLD));
    for (int i = 0; i < num_rows; i++) {
        bool is_null = false;
        for (auto& view : list) {
            if (view.is_null(i)) {
                is_null = true;
                builder.set_null(i);
                break;
            }
        }
        if (is_null) {
            continue;
        }
        size_t dst_slice_len = 0;
        bool oversize = false;
        for (auto& view : list) {
            auto v = view.value(i);
            if (UNLIKELY(dst_slice_len + v.size > get_olap_string_max_length())) {
                oversize = true;
                break;
            }
            builder.append_partial((uint8_t*)v.data, (uint8_t*)v.data + v.size);
            dst_slice_len += v.size;
        }

        if (UNLIKELY(oversize)) {
            builder.rewind(dst_slice_len);
            builder.set_null(i);
        } else {
            builder.append_complete(i);
        }
    }
    return builder.build(is_const);
}
/**
 * @param: [string_value, ......]
 * @paramType: [BinaryColumn, ......]`
 * @return: BinaryColumn
 */
StatusOr<ColumnPtr> StringFunctions::concat(FunctionContext* context, const Columns& columns) {
    if (columns.size() == 1) {
        return std::move(*columns[0]).mutate();
    }

    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto state = reinterpret_cast<ConcatState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    if (state != nullptr && state->is_const) {
        if (state->is_oversize) {
            return ColumnHelper::create_const_null_column(columns[0]->size());
        } else {
            return concat_const(columns, state);
        }
    } else {
        return concat_not_const(columns);
    }
}

ColumnPtr concat_ws_small(ColumnViewer<TYPE_VARCHAR>& sep_viewer, std::vector<ColumnViewer<TYPE_VARCHAR>> const& list,
                          const size_t num_rows, const size_t dst_bytes_max_size, const bool is_const) {
    NullableBinaryColumnBuilder builder;
    auto& dst_nulls = builder.get_null_data();
    auto& dst_offsets = builder.data_column_raw_ptr()->get_offset();
    auto& dst_bytes = builder.data_column_raw_ptr()->get_bytes();
    dst_nulls.resize(num_rows);
    dst_offsets.make_room(num_rows + 1, dst_bytes_max_size);
    dst_offsets.set(0, 0);
    dst_bytes.resize(dst_bytes_max_size);
    auto* dst_begin = (uint8_t*)dst_bytes.data();
    size_t dst_off = 0;
    bool has_null = false;
    for (auto i = 0; i < num_rows; i++) {
        if (sep_viewer.is_null(i)) {
            has_null = true;
            dst_nulls[i] = 1;
            dst_offsets.set(i + 1, dst_off);
            continue;
        }

        auto sep = sep_viewer.value(i);

        bool oversize = false;
        size_t dst_slice_size = 0;
        for (auto& view : list) {
            if (view.is_null(i)) {
                continue;
            }
            auto v = view.value(i);
            if (UNLIKELY(dst_slice_size + v.size > get_olap_string_max_length())) {
                oversize = true;
                break;
            }
            strings::memcpy_inlined(dst_begin + dst_off, v.data, v.size);
            dst_off += v.size;
            dst_slice_size += v.size;

            strings::memcpy_inlined(dst_begin + dst_off, sep.data, sep.size);
            dst_off += sep.size;
            dst_slice_size += sep.size;
        }

        if (UNLIKELY(oversize)) {
            // rewind all appended bytes if oversize.
            dst_off -= dst_slice_size;
            has_null = true;
            dst_nulls[i] = 1;
            dst_offsets.set(i + 1, dst_off);
        } else if (LIKELY(dst_slice_size > 0)) {
            // just rewind last sep
            dst_off -= sep.size;
            dst_offsets.set(i + 1, dst_off);
        } else {
            // empty result, no need to rewind
            dst_offsets.set(i + 1, dst_off);
        }
    }
    dst_bytes.resize(dst_off);
    builder.set_has_null(has_null);
    return builder.build(is_const);
}
// concat_ws
StatusOr<ColumnPtr> StringFunctions::concat_ws(FunctionContext* context, const Columns& columns) {
    const auto column_num = columns.size();
    if (column_num <= 1 || columns[0]->only_null()) {
        return ColumnHelper::create_const_null_column(columns[0]->size());
    }

    if (columns.size() == 2) {
        return std::move(*columns[1]).mutate();
    }

    const auto sep_size = ColumnHelper::compute_bytes_size(columns.begin(), columns.begin() + 1);
    const auto rest_size = ColumnHelper::compute_bytes_size(columns.begin() + 1, columns.end());
    // need extra SIZE_LIMIT bytes of space for rewinding the appended separator.
    const auto dst_bytes_max_size = rest_size + sep_size * (column_num - 2) + get_olap_string_max_length();

    ColumnViewer<TYPE_VARCHAR> sep_viewer(columns[0]);
    std::vector<ColumnViewer<TYPE_VARCHAR>> list;
    list.reserve(columns.size());
    // skip only null
    for (int i = 1; i < columns.size(); ++i) {
        if (!columns[i]->only_null()) {
            list.emplace_back(columns[i]);
        }
    }

    const auto num_rows = columns[0]->size();
    const auto is_const = ColumnHelper::is_all_const(columns);

    if (dst_bytes_max_size <= CONCAT_SMALL_OPTIMIZE_THRESHOLD) {
        return concat_ws_small(sep_viewer, list, num_rows, dst_bytes_max_size, is_const);
    }

    NullableBinaryColumnBuilder builder;
    // reserved extra max_sep_size bytes for interpolation of the last separator for each row.
    builder.resize(num_rows, std::min(dst_bytes_max_size, CONCAT_SMALL_OPTIMIZE_THRESHOLD));
    for (auto i = 0; i < num_rows; i++) {
        if (sep_viewer.is_null(i)) {
            builder.set_null(i);
            continue;
        }

        auto sep = sep_viewer.value(i);

        size_t dst_slice_size = 0;
        for (auto& view : list) {
            if (view.is_null(i)) {
                continue;
            }
            auto v = view.value(i);
            builder.append_partial((uint8_t*)v.data, (uint8_t*)v.data + v.size);
            dst_slice_size += v.size;
            builder.append_partial((uint8_t*)sep.data, (uint8_t*)sep.data + sep.size);
            dst_slice_size += sep.size;
        }
        // return NULL for oversize
        if (UNLIKELY(dst_slice_size > get_olap_string_max_length() + sep.size)) {
            builder.rewind(dst_slice_size);
            builder.set_null(i);
        } else if (LIKELY(dst_slice_size > 0)) {
            // remove last separator
            builder.rewind(sep.size);
            builder.append_complete(i);
        } else {
            builder.append_complete(i);
        }
    }
    return builder.build(is_const);
}

/**
 * @param: [string_value]
 * @paramType: [BinaryColumn]
 * @return: BooleanColumn
 */
StatusOr<ColumnPtr> StringFunctions::null_or_empty(FunctionContext* context, const starrocks::Columns& columns) {
    DCHECK_EQ(columns.size(), 1);
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_BOOLEAN> result(size);
    for (int row = 0; row < size; row++) {
        if (str_viewer.is_null(row)) {
            result.append(true);
            continue;
        }

        auto str_value = str_viewer.value(row);
        if (str_value.empty()) {
            result.append(true);
            continue;
        }

        result.append(false);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

int StringFunctions::index_of(const char* source, int source_count, const char* target, int target_count,
                              int from_index) {
    if (from_index >= source_count) {
        return (target_count == 0 ? source_count : -1);
    }
    if (from_index < 0) {
        from_index = 0;
    }
    if (target_count == 0) {
        return from_index;
    }

    const char first = *target;
    int max = source_count - target_count;
    for (int i = from_index; i <= max; i++) {
        while (i <= max && source[i] != first) {
            i++; // Look for first character
        }
        if (i <= max) { // Found first character, now look at the rest of v2
            int j = i + 1;
            int end = j + target_count - 1;
            for (int k = 1; j < end && source[j] == target[k]; j++, k++) {
                ;
            }
            if (j == end) {
                return i; // Found whole string.
            }
        }
    }
    return -1;
}

Status StringFunctions::hs_compile_and_alloc_scratch(const std::string& pattern, StringFunctionsState* state,
                                                     FunctionContext* context, const Slice& slice) {
    if (hs_compile(pattern.c_str(), HS_FLAG_ALLOWEMPTY | HS_FLAG_DOTALL | HS_FLAG_UTF8 | HS_FLAG_SOM_LEFTMOST,
                   HS_MODE_BLOCK, hs_per_row_platform(), &state->database, &state->compile_err) != HS_SUCCESS) {
        std::stringstream error;
        error << "Invalid regex expression: " << slice << ": " << state->compile_err->message;
        context->set_error(error.str().c_str());
        hs_free_compile_error(state->compile_err);
        return Status::InvalidArgument(error.str());
    }

    if (hs_alloc_scratch(state->database, &state->scratch) != HS_SUCCESS) {
        std::stringstream error;
        error << "ERROR: Unable to allocate scratch space.";
        context->set_error(error.str().c_str());
        hs_free_database(state->database);
        return Status::InvalidArgument(error.str());
    }

    return Status::OK();
}

// Return the current worker thread's compiled RE2 for the (constant) pattern in `state`,
// compiling it on first use per (FunctionContext, worker). Each worker matches on its own RE2
// instance to avoid contention on RE2's internal DFA cache_mutex. Called once per chunk.
static re2::RE2* get_thread_local_regex(FunctionContext* context, StringFunctionsState* state) {
    auto* ts = context->get_or_create_thread_state<StringRe2ThreadState>([&]() {
        auto s = std::make_unique<StringRe2ThreadState>();
        s->re2 = std::make_unique<re2::RE2>(state->pattern, *state->options);
        return s;
    });
    return ts->re2.get();
}

Status StringFunctions::regexp_extract_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new StringFunctionsState();
    context->set_function_state(scope, state);

    state->options = std::make_unique<re2::RE2::Options>();
    state->options->set_log_errors(false);
    state->options->set_longest_match(false);
    state->options->set_dot_nl(true);

    // go row regex
    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    state->const_pattern = true;
    auto column = context->get_constant_column(1);
    auto pattern = ColumnHelper::get_const_value<TYPE_VARCHAR>(column);
    state->pattern = pattern.to_string();
    state->regex = std::make_unique<re2::RE2>(state->pattern, *(state->options));

    if (!state->regex->ok()) {
        std::stringstream error;
        error << "Invalid regex expression: " << pattern.to_string();
        context->set_error(error.str().c_str());
        return Status::InvalidArgument(error.str());
    }

    return Status::OK();
}

Status StringFunctions::regexp_replace_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new StringFunctionsState();
    context->set_function_state(scope, state);

    state->options = std::make_unique<re2::RE2::Options>();
    state->options->set_log_errors(false);
    state->options->set_longest_match(true);
    state->options->set_dot_nl(true);

    // go row regex
    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    state->const_pattern = true;
    auto column = context->get_constant_column(1);
    auto pattern = ColumnHelper::get_const_value<TYPE_VARCHAR>(column);
    std::string pattern_str = pattern.to_string();
    state->pattern = pattern_str;

    std::string search_string;

    if (pattern_str.size() && RE2::FullMatch(pattern_str, SUBSTRING_RE, &search_string)) {
        state->use_hyperscan = true;
        state->use_hyperscan_vec = RE2::FullMatch(pattern_str, FIXED_LITERAL_RE, &search_string);
        state->size_of_pattern = pattern.size;
        std::string re_pattern(pattern.data, pattern.size);
        RETURN_IF_ERROR(hs_compile_and_alloc_scratch(re_pattern, state, context, pattern));
    } else {
        state->use_hyperscan = false;
        state->regex = std::make_unique<re2::RE2>(state->pattern, *(state->options));

        if (!state->regex->ok()) {
            std::stringstream error;
            error << "Invalid regex expression: " << pattern.to_string();
            context->set_error(error.str().c_str());
            return Status::InvalidArgument(error.str());
        }
    }

    state->global_mode = pattern_str.empty() || (!pattern_str.starts_with("^") && !pattern_str.ends_with("$"));
    if (context->is_notnull_constant_column(2)) {
        const auto rpl_column = context->get_constant_column(2);
        const auto rpl_slice = ColumnHelper::get_const_value<TYPE_VARCHAR>(rpl_column);
        state->opt_const_rpl = rpl_slice.to_string();
        state->opt_const_rpl_template.emplace();
        state->opt_const_rpl_template->parse(rpl_slice);
    }
    return Status::OK();
}

Status StringFunctions::regexp_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state =
                reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
        delete state;
    }
    return Status::OK();
}

static ColumnPtr regexp_extract_general(FunctionContext* context, re2::RE2::Options* options, const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto ptn_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    auto field_viewer = ColumnViewer<TYPE_BIGINT>(columns[2]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row) || ptn_viewer.is_null(row) || field_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto field_value = field_viewer.value(row);
        if (field_value < 0) {
            result.append(Slice("", 0));
            continue;
        }

        std::string ptn_value = ptn_viewer.value(row).to_string();
        re2::RE2 local_re(ptn_value, *options);
        if (!local_re.ok()) {
            context->set_error(strings::Substitute("Invalid regex: $0", ptn_value).c_str());
            result.append_null();
            continue;
        }

        int max_matches = 1 + local_re.NumberOfCapturingGroups();
        if (field_value >= max_matches) {
            result.append(Slice("", 0));
            continue;
        }

        auto str_value = content_viewer.value(row);
        re2::StringPiece str_sp(str_value.get_data(), str_value.get_size());
        std::vector<re2::StringPiece> matches(max_matches);
        bool success = local_re.Match(str_sp, 0, str_value.get_size(), re2::RE2::UNANCHORED, &matches[0], max_matches);
        if (!success) {
            result.append(Slice("", 0));
            continue;
        }

        const re2::StringPiece& match = matches[field_value];
        result.append(Slice(match.data(), match.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

static ColumnPtr regexp_extract_const(re2::RE2* const_re, const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto field_viewer = ColumnViewer<TYPE_BIGINT>(columns[2]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row) || field_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto field_value = field_viewer.value(row);
        if (field_value < 0) {
            result.append(Slice("", 0));
            continue;
        }

        int max_matches = 1 + const_re->NumberOfCapturingGroups();
        if (field_value >= max_matches) {
            result.append(Slice("", 0));
            continue;
        }

        auto str_value = content_viewer.value(row);
        re2::StringPiece str_sp(str_value.get_data(), str_value.get_size());
        std::vector<re2::StringPiece> matches(max_matches);
        bool success = const_re->Match(str_sp, 0, str_value.get_size(), re2::RE2::UNANCHORED, &matches[0], max_matches);
        if (!success) {
            result.append(Slice("", 0));
            continue;
        }

        const re2::StringPiece& match = matches[field_value];
        result.append(Slice(match.data(), match.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::regexp_extract(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto state = reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));

    if (state->const_pattern) {
        re2::RE2* const_re = get_thread_local_regex(context, state);
        return regexp_extract_const(const_re, columns);
    }

    re2::RE2::Options* options = state->options.get();
    return regexp_extract_general(context, options, columns);
}

// Helper function to extract whole match (group 0) using RE2::Match
// Shared by both overloaded extract_regex_matches functions.
// Appends capture group `group` (0 = the whole match) of every non-overlapping match of
// `regex` in `str_sp` to `str_col`. `matches` is a caller-provided buffer of at least
// `max_matches` StringPieces used for RE2 submatches (index 0 = whole match).
//
// Advancing the cursor by the WHOLE match span (matches[0]) -- with a one-byte step after
// any zero-length match -- is what keeps every capture group in lock-step with the group-0
// path. Using RE2::FindAndConsumeN here instead would only expose the post-match cursor,
// which cannot distinguish "skipped N bytes then matched 0" from a genuine advance, so a
// zero-length match found past the cursor (e.g. "($)" against "abc") would be emitted twice
// and zero-length matches at the cursor (e.g. "(a*)") would loop forever.
template <typename IndexType>
static void extract_group_matches(const re2::StringPiece& str_sp, const re2::RE2& regex, int group,
                                  BinaryColumn* str_col, IndexType& index, re2::StringPiece* matches, int max_matches) {
    re2::StringPiece input = str_sp;
    size_t pos = 0;

    while (pos <= input.size()) {
        // Match on the whole input from `pos`, so that `^`, `\A` and `\b` still see the text before it.
        if (regex.Match(input, pos, input.size(), RE2::UNANCHORED, matches, max_matches)) {
            str_col->append(Slice(matches[group].data(), matches[group].size()));
            index += 1;
            // Move past the whole match; step one byte after a zero-length match.
            pos = matches[0].data() - input.data() + matches[0].size();
            if (matches[0].size() == 0) {
                pos++;
            }
        } else {
            break;
        }
    }
}

// Helper function to extract regex matches and append to column
// This reduces code duplication across regexp_extract_all_* functions
static void extract_regex_matches(const Slice& str_value, const re2::RE2& regex, int group, BinaryColumn* str_col,
                                  uint32_t& index, int max_matches) {
    re2::StringPiece str_sp(str_value.get_data(), str_value.get_size());
    std::vector<re2::StringPiece> matches(max_matches);
    extract_group_matches(str_sp, regex, group, str_col, index, matches.data(), max_matches);
}

// Overloaded version for a pre-allocated submatch buffer (used by regexp_extract_all_const)
static void extract_regex_matches(const Slice& str_value, const re2::RE2& regex, int group, BinaryColumn* str_col,
                                  uint64_t& index, const std::unique_ptr<re2::StringPiece[]>& matches,
                                  int max_matches) {
    re2::StringPiece str_sp(str_value.get_data(), str_value.get_size());
    extract_group_matches(str_sp, regex, group, str_col, index, matches.get(), max_matches);
}

static ColumnPtr regexp_extract_all_general(FunctionContext* context, re2::RE2::Options* options,
                                            const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto ptn_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    auto group_viewer = ColumnViewer<TYPE_BIGINT>(columns[2]);

    auto size = columns[0]->size();

    auto str_col = BinaryColumn::create();
    auto offset_col = UInt32Column::create();
    auto nl_col = NullColumn::create();
    offset_col->append(0);
    uint32_t index = 0;

    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row) || ptn_viewer.is_null(row) || group_viewer.is_null(row)) {
            offset_col->append(index);
            nl_col->append(1);
            continue;
        }

        std::string ptn_value = ptn_viewer.value(row).to_string();
        re2::RE2 local_re(ptn_value, *options);
        if (!local_re.ok()) {
            context->set_error(strings::Substitute("Invalid regex: $0", ptn_value).c_str());
            offset_col->append(index);
            nl_col->append(1);
            continue;
        }

        nl_col->append(0);
        auto group = group_viewer.value(row);
        if (group < 0) {
            offset_col->append(index);
            continue;
        }

        int max_matches = 1 + local_re.NumberOfCapturingGroups();
        if (group >= max_matches) {
            offset_col->append(index);
            continue;
        }

        extract_regex_matches(content_viewer.value(row), local_re, group, str_col.get(), index, max_matches);
        offset_col->append(index);
    }

    auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(str_col->size(), 0)),
                                     std::move(offset_col));
    return NullableColumn::create(std::move(array), std::move(nl_col));
}

static ColumnPtr regexp_extract_all_const_pattern(re2::RE2* const_re, const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto group_viewer = ColumnViewer<TYPE_BIGINT>(columns[2]);

    auto size = ColumnHelper::is_all_const(columns) ? 1 : columns[0]->size();

    auto str_col = BinaryColumn::create();
    auto offset_col = UInt32Column::create();
    auto nl_col = NullColumn::create();
    offset_col->append(0);
    uint32_t index = 0;

    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row) || group_viewer.is_null(row)) {
            offset_col->append(index);
            nl_col->append(1);
            continue;
        }

        nl_col->append(0);
        auto group = group_viewer.value(row);
        if (group < 0) {
            offset_col->append(index);
            continue;
        }

        int max_matches = 1 + const_re->NumberOfCapturingGroups();
        if (group >= max_matches) {
            offset_col->append(index);
            continue;
        }

        extract_regex_matches(content_viewer.value(row), *const_re, group, str_col.get(), index, max_matches);
        offset_col->append(index);
    }

    auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(str_col->size(), 0)),
                                     std::move(offset_col));
    if (ColumnHelper::is_all_const(columns)) {
        return ConstColumn::create(std::move(array), columns[0]->size());
    }
    return NullableColumn::create(std::move(array), std::move(nl_col));
}

static ColumnPtr regexp_extract_all_const(re2::RE2* const_re, const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto group = ColumnHelper::get_const_value<TYPE_BIGINT>(columns[2]);

    auto size = ColumnHelper::is_all_const(columns) ? 1 : columns[0]->size();

    auto str_col = BinaryColumn::create();
    auto offset_col = UInt32Column::create();
    offset_col->append(0);

    NullColumn::MutablePtr nl_col;
    if (columns[0]->is_nullable()) {
        auto x = down_cast<const NullableColumn*>(columns[0].get())->null_column();
        nl_col = NullColumn::static_pointer_cast(std::move(*x).mutate());
    } else {
        nl_col = NullColumn::create(size, 0);
    }

    uint64_t index = 0;
    int max_matches = 1 + const_re->NumberOfCapturingGroups();
    if (group < 0 || group >= max_matches) {
        offset_col->append_value_multiple_times(&index, size);
        auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(0, 0)),
                                         std::move(offset_col));

        if (ColumnHelper::is_all_const(columns)) {
            return ConstColumn::create(std::move(array), columns[0]->size());
        }
        return NullableColumn::create(std::move(array), std::move(nl_col));
    }

    // Pre-allocate the RE2 submatch buffer once and reuse it across rows.
    // max_matches >= 1 here (group has passed the [0, max_matches) range check above).
    auto matches = std::make_unique<re2::StringPiece[]>(max_matches);

    // focuses only on iteration and offset management
    for (int row = 0; row < size; ++row) {
        if (!content_viewer.is_null(row)) {
            extract_regex_matches(content_viewer.value(row), *const_re, group, str_col.get(), index, matches,
                                  max_matches);
        }
        offset_col->append(index);
    }

    auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(str_col->size(), 0)),
                                     std::move(offset_col));

    if (ColumnHelper::is_all_const(columns)) {
        return ConstColumn::create(std::move(array), columns[0]->size());
    }
    return NullableColumn::create(std::move(array), std::move(nl_col));
}

StatusOr<ColumnPtr> StringFunctions::regexp_extract_all(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto state = reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));

    if (state->const_pattern) {
        re2::RE2* const_re = get_thread_local_regex(context, state);
        if (columns[2]->is_constant()) {
            return regexp_extract_all_const(const_re, columns);
        } else {
            return regexp_extract_all_const_pattern(const_re, columns);
        }
    }

    re2::RE2::Options* options = state->options.get();
    return regexp_extract_all_general(context, options, columns);
}

void RegexpReplaceTemplate::parse(const Slice& rpl) {
    literal_bytes.clear();
    segments.clear();
    nsubmatch = 1;
    max_submatch = 0;
    has_invalid_escape = false;

    literal_bytes.reserve(rpl.size);
    const char* const begin = rpl.data;
    const char* const end = begin + rpl.size;
    uint32_t lit_start = 0;

    auto flush_literal = [&]() {
        const auto lit_len = static_cast<uint32_t>(literal_bytes.size()) - lit_start;
        if (lit_len > 0) {
            segments.push_back(Segment{-1, lit_start, lit_len});
            lit_start = static_cast<uint32_t>(literal_bytes.size());
        }
    };

    for (const char* s = begin; s < end; ++s) {
        if (*s != '\\') {
            if (!has_invalid_escape) {
                literal_bytes.push_back(*s);
            }
            continue;
        }
        ++s;
        if (s == end) {
            // Trailing '\': RE2::Rewrite treats this as an invalid escape and stops.
            // Break here so the loop increment does not advance `s` past `end`.
            if (!has_invalid_escape) {
                flush_literal();
                has_invalid_escape = true;
            }
            break;
        }
        const auto c = static_cast<unsigned char>(*s);
        if (c >= '0' && c <= '9') {
            const int grp = c - '0';
            if (grp > max_submatch) {
                max_submatch = grp;
            }
            if (!has_invalid_escape) {
                flush_literal();
                segments.push_back(Segment{grp, 0, 0});
            }
        } else if (c == '\\') {
            if (!has_invalid_escape) {
                literal_bytes.push_back('\\');
            }
        } else {
            // Invalid escape: RE2::Rewrite stops emitting further tokens here,
            // while RE2::MaxSubmatch continues scanning the rest of `rpl` for `\d`.
            if (!has_invalid_escape) {
                flush_literal();
                has_invalid_escape = true;
            }
        }
    }
    if (!has_invalid_escape) {
        flush_literal();
    }
    nsubmatch = 1 + max_submatch;
}

static ALWAYS_INLINE uint8_t* copy_bytes_to_ptr(uint8_t* dst, const char* data, size_t size) {
    if (size > 0) {
        strings::memcpy_inlined(dst, data, size);
        return dst + size;
    }
    return dst;
}

static ALWAYS_INLINE void append_bytes(BinaryColumn::Bytes& dst_bytes, const char* data, size_t size) {
    if (size > 0) {
        const size_t old_size = dst_bytes.size();
        dst_bytes.resize(old_size + size);
        strings::memcpy_inlined(dst_bytes.data() + old_size, data, size);
    }
}

static ALWAYS_INLINE uint8_t* copy_rewrite_template_to_ptr(uint8_t* dst, const RegexpReplaceTemplate& tmpl,
                                                           const re2::StringPiece* vec) {
    const char* const lit_base = tmpl.literal_bytes.data();
    for (const auto& seg : tmpl.segments) {
        if (seg.group_idx < 0) {
            dst = copy_bytes_to_ptr(dst, lit_base + seg.offset, seg.length);
        } else {
            const re2::StringPiece& snip = vec[seg.group_idx];
            dst = copy_bytes_to_ptr(dst, snip.data(), snip.size());
        }
    }
    return dst;
}

static ALWAYS_INLINE void append_rewrite_template(BinaryColumn::Bytes& dst_bytes, const RegexpReplaceTemplate& tmpl,
                                                  const re2::StringPiece* vec) {
    const size_t add_len = tmpl.rendered_size(vec);
    if (add_len > 0) {
        const size_t old_size = dst_bytes.size();
        dst_bytes.resize(old_size + add_len);
        copy_rewrite_template_to_ptr(dst_bytes.data() + old_size, tmpl, vec);
    }
}

// Matches RE2::_GlobalReplace (re2.cc:508-537) + fullrune/chartorune (util/rune.cc)
// when stepping past a disallowed empty match at `lastend`.
static inline size_t re2_utf8_empty_match_step(const re2::RE2* re, const char* p, const char* ep) {
    const ptrdiff_t avail = ep - p;
    if (avail <= 0) {
        return 0;
    }
    if (re->options().encoding() != re2::RE2::Options::EncodingUTF8) {
        return 1;
    }
    const auto c0 = static_cast<uint8_t>(p[0]);
    if (c0 < 0x80) {
        return 1;
    }
    // Check fullrune(p, min(4, avail)) and chartorune validity (non-overlong, <= 0x10FFFF).
    // Note: RE2's chartorune does NOT reject UTF-16 surrogates (0xD800..0xDFFF); it only
    // checks continuation bits (0x80..0xBF), non-overlong bounds (> 0x7F, > 0x7FF, > 0xFFFF),
    // and r <= 0x10FFFF.
    if (c0 < 0xE0) {
        if (avail >= 2 && c0 >= 0xC2 && (static_cast<uint8_t>(p[1]) & 0xC0) == 0x80) {
            return 2;
        }
        return 1;
    }
    if (c0 < 0xF0) {
        if (avail >= 3) {
            const auto c1 = static_cast<uint8_t>(p[1]);
            const auto c2 = static_cast<uint8_t>(p[2]);
            if ((c1 & 0xC0) == 0x80 && (c2 & 0xC0) == 0x80) {
                const uint32_t rune = ((c0 & 0x0Fu) << 12) | ((c1 & 0x3Fu) << 6) | (c2 & 0x3Fu);
                if (rune > 0x7FFu) {
                    return 3;
                }
            }
        }
        return 1;
    }
    if (c0 < 0xF8) {
        if (avail >= 4) {
            const auto c1 = static_cast<uint8_t>(p[1]);
            const auto c2 = static_cast<uint8_t>(p[2]);
            const auto c3 = static_cast<uint8_t>(p[3]);
            if ((c1 & 0xC0) == 0x80 && (c2 & 0xC0) == 0x80 && (c3 & 0xC0) == 0x80) {
                const uint32_t rune = ((c0 & 0x07u) << 18) | ((c1 & 0x3Fu) << 12) | ((c2 & 0x3Fu) << 6) | (c3 & 0x3Fu);
                if (rune > 0xFFFFu && rune <= 0x10FFFFu) {
                    return 4;
                }
            }
        }
        return 1;
    }
    return 1;
}

// Cap speculative byte reservation beyond known prefix bytes at 1 MiB so replacements
// over large multi-megabyte string chunks do not over-reserve memory up front.
constexpr size_t REGEXP_REPLACE_SPECULATIVE_RESERVE_LIMIT = 1 << 20;

static inline size_t regexp_replace_initial_reserve(size_t prefix_bytes, size_t remaining_src_bytes,
                                                    size_t matched_row_in_bytes, size_t matched_row_out_hint,
                                                    size_t remaining_rows) {
    size_t speculative_remaining = std::min(remaining_src_bytes, REGEXP_REPLACE_SPECULATIVE_RESERVE_LIMIT);
    if (matched_row_out_hint < matched_row_in_bytes) {
        const size_t scaled_by_rows =
                (remaining_rows > 0 && matched_row_out_hint > REGEXP_REPLACE_SPECULATIVE_RESERVE_LIMIT / remaining_rows)
                        ? REGEXP_REPLACE_SPECULATIVE_RESERVE_LIMIT
                        : remaining_rows * matched_row_out_hint;
        speculative_remaining = std::min(speculative_remaining, scaled_by_rows);
    }
    return capped_string_function_initial_reserve(prefix_bytes + speculative_remaining);
}

template <bool global_mode, typename EnsureDstFn>
static ALWAYS_INLINE bool regexp_replace_match_and_append(const re2::RE2* re, const char* data, size_t size,
                                                          const RegexpReplaceTemplate& tmpl, re2::StringPiece* vec,
                                                          EnsureDstFn&& ensure_dst) {
    const re2::StringPiece str_sp(data, size);
    if constexpr (!global_mode) {
        if (UNLIKELY(tmpl.has_invalid_escape || tmpl.exceeds_groups(*re))) {
            return false;
        }
        if (!re->Match(str_sp, 0, size, re2::RE2::UNANCHORED, vec, tmpl.nsubmatch)) {
            return false;
        }
        const size_t prefix_len = static_cast<size_t>(vec[0].data() - data);
        const char* const match_end = vec[0].data() + vec[0].size();
        const size_t suffix_len = static_cast<size_t>((data + size) - match_end);
        const size_t rpl_len = tmpl.rendered_size(vec);
        const size_t out_row_len = prefix_len + rpl_len + suffix_len;
        BinaryColumn::Bytes& dst_bytes = ensure_dst(out_row_len);
        const size_t old_size = dst_bytes.size();
        dst_bytes.resize(old_size + out_row_len);
        uint8_t* out = dst_bytes.data() + old_size;
        out = copy_bytes_to_ptr(out, data, prefix_len);
        out = copy_rewrite_template_to_ptr(out, tmpl, vec);
        copy_bytes_to_ptr(out, match_end, suffix_len);
        return true;
    } else {
        // Note: Unlike RE2::Replace (which checks the bool return of RE2::Rewrite and aborts on
        // invalid escapes), RE2::GlobalReplace ignores RE2::Rewrite's return value and retains the
        // partial rewrite prefix emitted before the invalid escape.
        if (UNLIKELY(tmpl.exceeds_groups(*re))) {
            return false;
        }
        const char* p = data;
        const char* const ep = data + size;
        const char* lastend = nullptr;
        int count = 0;
        BinaryColumn::Bytes* dst_bytes_ptr = nullptr;
        while (p <= ep) {
            if (!re->Match(str_sp, static_cast<size_t>(p - data), size, re2::RE2::UNANCHORED, vec, tmpl.nsubmatch)) {
                break;
            }
            if (vec[0].data() == lastend && vec[0].empty()) {
                const size_t step = re2_utf8_empty_match_step(re, p, ep);
                if (step > 0) {
                    append_bytes(*dst_bytes_ptr, p, step);
                    p += step;
                } else {
                    break;
                }
                continue;
            }
            if (count == 0) {
                const size_t first_out_row_hint = (size - vec[0].size()) + tmpl.rendered_size(vec);
                dst_bytes_ptr = &ensure_dst(first_out_row_hint);
            }
            if (p < vec[0].data()) {
                append_bytes(*dst_bytes_ptr, p, static_cast<size_t>(vec[0].data() - p));
            }
            append_rewrite_template(*dst_bytes_ptr, tmpl, vec);
            p = vec[0].data() + vec[0].size();
            lastend = p;
            count++;
        }
        if (count == 0) {
            return false;
        }
        if (p < ep) {
            append_bytes(*dst_bytes_ptr, p, static_cast<size_t>(ep - p));
        }
        return true;
    }
}

static StatusOr<ColumnPtr> regexp_replace_general(FunctionContext* context, re2::RE2::Options* options,
                                                  const Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto ptn_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    auto rpl_viewer = ColumnViewer<TYPE_VARCHAR>(columns[2]);

    const size_t num_rows = columns[0]->size();
    const bool all_const = ColumnHelper::is_all_const(columns);
    const size_t eval_rows = all_const ? 1 : num_rows;

    auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
    const BinaryColumn* src_binary = ColumnHelper::get_binary_column(columns[0].get());
    const size_t initial_bytes =
            columns[0]->is_constant() ? src_binary->get_slice(0).size * eval_rows : src_binary->get_offset().back();
    auto& dst_bytes = dst->get_bytes();
    auto& dst_offsets = dst->get_offset();
    dst_offsets.reserve(eval_rows + 1);
    bool bytes_reserved = false;

    NullColumn::MutablePtr null_col = nullptr;
    RegexpReplaceTemplate tmpl;
    re2::StringPiece vec[10];

    for (size_t row = 0; row < eval_rows; ++row) {
        if (str_viewer.is_null(row) || ptn_viewer.is_null(row) || rpl_viewer.is_null(row)) {
            if (null_col == nullptr) {
                null_col = NullColumn::create(row, 0);
                null_col->reserve(eval_rows);
            }
            null_col->append(1);
            dst_offsets.push_back(dst_bytes.size());
            continue;
        }

        const auto ptn_slice = ptn_viewer.value(row);
        re2::RE2 local_re(re2::StringPiece(ptn_slice.data, ptn_slice.size), *options);
        if (UNLIKELY(!local_re.ok())) {
            context->set_error(strings::Substitute("Invalid regex: $0", ptn_slice.to_string()).c_str());
            if (null_col == nullptr) {
                null_col = NullColumn::create(row, 0);
                null_col->reserve(eval_rows);
            }
            null_col->append(1);
            dst_offsets.push_back(dst_bytes.size());
            continue;
        }

        if (null_col != nullptr) {
            null_col->append(0);
        }

        const auto rpl_value = rpl_viewer.value(row);
        tmpl.parse(rpl_value);
        const auto str_value = str_viewer.value(row);
        const char* const str_data = str_value.data != nullptr ? str_value.data : "";
        auto ensure_dst = [&](size_t first_out_row_hint) -> BinaryColumn::Bytes& {
            if (!bytes_reserved) {
                dst_bytes.reserve(regexp_replace_initial_reserve(0, initial_bytes, str_value.size, first_out_row_hint,
                                                                 eval_rows - row));
                bytes_reserved = true;
            }
            return dst_bytes;
        };
        if (!regexp_replace_match_and_append<true>(&local_re, str_data, str_value.size, tmpl, vec, ensure_dst)) {
            if (!bytes_reserved) {
                dst_bytes.reserve(regexp_replace_initial_reserve(0, initial_bytes, str_value.size, str_value.size,
                                                                 eval_rows - row));
                bytes_reserved = true;
            }
            append_bytes(dst_bytes, str_data, str_value.size);
        }
        dst_offsets.push_back(dst_bytes.size());
    }

    dst->invalidate_slice_cache();
    THROW_RUNTIME_ERROR_IF_EXCEED_LIMIT(dst, regexp_replace);

    if (null_col != nullptr) {
        ColumnPtr res = NullableColumn::create(std::move(dst), std::move(null_col));
        return all_const ? ConstColumn::create(std::move(res), num_rows) : res;
    }
    if (all_const) {
        return ConstColumn::create(std::move(dst), num_rows);
    }
    return dst;
}

template <bool global_mode>
static StatusOr<ColumnPtr> regexp_replace_const_pattern_and_rpl(re2::RE2* const_re, const Columns& columns,
                                                                const RegexpReplaceTemplate& tmpl) {
    const size_t num_rows = columns[0]->size();
    if (num_rows == 0) {
        return ColumnHelper::create_column(TypeDescriptor(TYPE_VARCHAR), columns[0]->is_nullable());
    }

    const bool is_src_const = columns[0]->is_constant();
    DCHECK(!is_src_const || ColumnHelper::is_all_const(columns));

    if (UNLIKELY(tmpl.exceeds_groups(*const_re) || (!global_mode && tmpl.has_invalid_escape))) {
        return columns[0];
    }

    const size_t eval_rows = is_src_const ? 1 : num_rows;
    const BinaryColumn* src_binary = ColumnHelper::get_binary_column(columns[0].get());
    const uint8_t* null_data =
            (!is_src_const && columns[0]->is_nullable() && columns[0]->has_null())
                    ? down_cast<const NullableColumn*>(columns[0].get())->immutable_null_column_data().data()
                    : nullptr;

    const char* const src_base = src_binary->get_string_begin();
    re2::StringPiece vec[10];
    bool any_match = false;
    BinaryColumn::MutablePtr dst;

    src_binary->get_offset().visit_storage([&](const auto& src_offsets) {
        const size_t src_total_bytes = static_cast<size_t>(src_offsets[eval_rows]);
        size_t non_null_prefix_bytes = 0;
        for (size_t row = 0; row < eval_rows; ++row) {
            if (null_data != nullptr && null_data[row]) {
                if (any_match) {
                    dst->get_offset().push_back(dst->get_bytes().size());
                }
                continue;
            }
            const size_t row_start = static_cast<size_t>(src_offsets[row]);
            const size_t row_size = static_cast<size_t>(src_offsets[row + 1]) - row_start;
            const char* const row_data = src_base + row_start;

            auto ensure_dst = [&](size_t first_out_row_hint) -> BinaryColumn::Bytes& {
                if (!any_match) {
                    dst = RunTimeColumnType<TYPE_VARCHAR>::create();
                    const size_t remaining_src_bytes = src_total_bytes - row_start;
                    const size_t reserve_bytes = regexp_replace_initial_reserve(
                            non_null_prefix_bytes, remaining_src_bytes, row_size, first_out_row_hint, eval_rows - row);
                    dst->reserve(eval_rows, reserve_bytes);
                    if (row > 0) {
                        if (null_data == nullptr) {
                            dst->append(*src_binary, 0, row);
                        } else {
                            auto& dst_bytes = dst->get_bytes();
                            auto& dst_offsets = dst->get_offset();
                            for (size_t prev = 0; prev < row; ++prev) {
                                if (!null_data[prev]) {
                                    const size_t p_start = static_cast<size_t>(src_offsets[prev]);
                                    const size_t p_size = static_cast<size_t>(src_offsets[prev + 1]) - p_start;
                                    append_bytes(dst_bytes, src_base + p_start, p_size);
                                }
                                dst_offsets.push_back(dst_bytes.size());
                            }
                        }
                    }
                    any_match = true;
                }
                return dst->get_bytes();
            };

            const bool matched =
                    regexp_replace_match_and_append<global_mode>(const_re, row_data, row_size, tmpl, vec, ensure_dst);
            if (matched) {
                dst->get_offset().push_back(dst->get_bytes().size());
            } else if (any_match) {
                append_bytes(dst->get_bytes(), row_data, row_size);
                dst->get_offset().push_back(dst->get_bytes().size());
            } else {
                non_null_prefix_bytes += row_size;
            }
        }
    });

    if (!any_match) {
        return columns[0];
    }

    dst->invalidate_slice_cache();
    THROW_RUNTIME_ERROR_IF_EXCEED_LIMIT(dst, regexp_replace);

    if (is_src_const) {
        return ConstColumn::create(std::move(dst), num_rows);
    }

    if (null_data != nullptr) {
        const auto* src_nullable = down_cast<const NullableColumn*>(columns[0].get());
        return NullableColumn::create(
                std::move(dst), NullColumn::static_pointer_cast(std::move(*src_nullable->null_column()).mutate()));
    }
    return dst;
}

template <bool global_mode>
static StatusOr<ColumnPtr> regexp_replace_const(re2::RE2* const_re, const Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto rpl_viewer = ColumnViewer<TYPE_VARCHAR>(columns[2]);

    const size_t num_rows = columns[0]->size();
    const bool all_const = ColumnHelper::is_all_const(columns);
    const size_t eval_rows = all_const ? 1 : num_rows;

    auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
    const BinaryColumn* src_binary = ColumnHelper::get_binary_column(columns[0].get());
    const size_t initial_bytes =
            columns[0]->is_constant() ? src_binary->get_slice(0).size * eval_rows : src_binary->get_offset().back();
    auto& dst_bytes = dst->get_bytes();
    auto& dst_offsets = dst->get_offset();
    dst_offsets.reserve(eval_rows + 1);
    bool bytes_reserved = false;

    NullColumn::MutablePtr null_col = nullptr;
    RegexpReplaceTemplate tmpl;
    re2::StringPiece vec[10];

    for (size_t row = 0; row < eval_rows; ++row) {
        if (str_viewer.is_null(row) || rpl_viewer.is_null(row)) {
            if (null_col == nullptr) {
                null_col = NullColumn::create(row, 0);
                null_col->reserve(eval_rows);
            }
            null_col->append(1);
            dst_offsets.push_back(dst_bytes.size());
            continue;
        }

        if (null_col != nullptr) {
            null_col->append(0);
        }

        const auto rpl_value = rpl_viewer.value(row);
        tmpl.parse(rpl_value);
        const auto str_value = str_viewer.value(row);
        auto ensure_dst = [&](size_t first_out_row_hint) -> BinaryColumn::Bytes& {
            if (!bytes_reserved) {
                dst_bytes.reserve(regexp_replace_initial_reserve(0, initial_bytes, str_value.size, first_out_row_hint,
                                                                 eval_rows - row));
                bytes_reserved = true;
            }
            return dst_bytes;
        };
        if (!regexp_replace_match_and_append<global_mode>(const_re, str_value.data, str_value.size, tmpl, vec,
                                                          ensure_dst)) {
            if (!bytes_reserved) {
                dst_bytes.reserve(regexp_replace_initial_reserve(0, initial_bytes, str_value.size, str_value.size,
                                                                 eval_rows - row));
                bytes_reserved = true;
            }
            append_bytes(dst_bytes, str_value.data, str_value.size);
        }
        dst_offsets.push_back(dst_bytes.size());
    }

    dst->invalidate_slice_cache();
    THROW_RUNTIME_ERROR_IF_EXCEED_LIMIT(dst, regexp_replace);

    if (null_col != nullptr) {
        return NullableColumn::create(std::move(dst), std::move(null_col));
    }
    if (all_const) {
        return ConstColumn::create(std::move(dst), num_rows);
    }
    return dst;
}

static StatusOr<ColumnPtr> hyperscan_vec_evaluate(const BinaryColumn* src, StringFunctionsState* state,
                                                  const std::string& rpl_value) {
    hs_scratch_t* scratch = nullptr;
    hs_error_t status;
    if ((status = hs_clone_scratch(state->scratch, &scratch) != HS_SUCCESS)) {
        return Status::InternalError(strings::Substitute("Unable to clone scratch space. status: $0", status));
    }

    DeferOp op([&] {
        if (scratch != nullptr) {
            hs_error_t st;
            if ((st = hs_free_scratch(scratch)) != HS_SUCCESS) {
                LOG(ERROR) << "free scratch space failure. status: " << st;
            }
        }
    });

    MatchInfoChain match_info_chain;
    match_info_chain.info_chain.reserve(src->size());

    auto src_bytes = src->get_immutable_bytes();
    auto src_value_size = src_bytes.size();
    const char* data = (src_value_size) ? reinterpret_cast<const char*>(src_bytes.data())
                                        : &StringFunctions::_DUMMY_STRING_FOR_EMPTY_PATTERN;

    auto st = hs_scan(
            // Use &_DUMMY_STRING_FOR_EMPTY_PATTERN instead of nullptr to avoid crash.
            state->database, data, src_value_size, 0, scratch,
            [](unsigned int id, unsigned long long from, unsigned long long to, unsigned int flags, void* ctx) -> int {
                auto* value = (MatchInfoChain*)ctx;
                if (value->info_chain.empty()) {
                    value->info_chain.emplace_back(MatchInfo{.from = from, .to = to});
                } else if (value->info_chain.back().from == from) {
                    value->info_chain.back().to = to;
                } else if (value->info_chain.back().to <= from) {
                    value->info_chain.emplace_back(MatchInfo{.from = from, .to = to});
                }
                return 0;
            },
            &match_info_chain);
    DCHECK(st == HS_SUCCESS || st == HS_SCAN_TERMINATED) << " status: " << st;

    // filter those match that cross rows
    const auto num_rows = src->size();
    const auto& src_offsets = src->get_offset();
    size_t row_index = 0;

    MatchInfoChain match_info_chain_in_one_row;
    for (const auto& info : match_info_chain.info_chain) {
        while (row_index < num_rows && src_offsets[row_index + 1] <= info.from) {
            row_index++;
        }
        if (row_index < num_rows && src_offsets[row_index + 1] >= info.to) {
            match_info_chain_in_one_row.info_chain.emplace_back(info);
        }
    }

    // no match in row
    if (match_info_chain_in_one_row.info_chain.empty()) {
        return (std::move(*src)).mutate();
    }

    auto data_count = [&]() {
        size_t res = 0;
        size_t last_to = 0;
        for (const auto& info : match_info_chain_in_one_row.info_chain) {
            res += info.from - last_to;
            last_to = info.to;
        }
        res += match_info_chain_in_one_row.info_chain.size() * rpl_value.size();
        res += src_value_size - last_to;
        return res;
    };

    auto dst = RunTimeColumnType<TYPE_VARCHAR>::create();
    auto& dst_offsets = dst->get_offset();
    auto& dst_bytes = dst->get_bytes();

    dst_offsets.make_room(num_rows + 1, data_count());
    dst_bytes.reserve(data_count());

    // copy data row by row with replacements applied
    char* cursor = reinterpret_cast<char*>(dst_bytes.data());
    size_t match_index = 0;
    size_t match_size = match_info_chain_in_one_row.info_chain.size();
    dst_offsets.set(0, 0);

    for (size_t i = 0; i < num_rows; i++) {
        size_t row_start = src_offsets[i];
        size_t row_end = src_offsets[i + 1];
        size_t last_to = row_start;

        // Process all matches in this row
        while (match_index < match_size && match_info_chain_in_one_row.info_chain[match_index].from >= row_start &&
               match_info_chain_in_one_row.info_chain[match_index].to <= row_end) {
            const auto& info = match_info_chain_in_one_row.info_chain[match_index];
            // Copy data before the match
            strings::memcpy_inlined(cursor, data + last_to, info.from - last_to);
            cursor += info.from - last_to;
            // Copy replacement
            strings::memcpy_inlined(cursor, rpl_value.data(), rpl_value.size());
            cursor += rpl_value.size();
            last_to = info.to;
            match_index++;
        }
        // Copy remaining data in this row
        strings::memcpy_inlined(cursor, data + last_to, row_end - last_to);
        cursor += row_end - last_to;

        // Calculate offset for this row
        dst_offsets.set(i + 1, cursor - reinterpret_cast<char*>(dst_bytes.data()));
    }
    DCHECK(match_index == match_size);
    DCHECK(dst_offsets.back() == data_count());

    // resize dst_bytes
    dst_bytes.resize(dst_offsets.back());

    return dst;
}

StatusOr<ColumnPtr> StringFunctions::regexp_replace_use_hyperscan_vec(StringFunctionsState* state,
                                                                      const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    if (columns[0]->size() == 0) {
        return ColumnHelper::create_const_null_column(0);
    }
    const auto binary = ColumnHelper::get_binary_column(columns[0].get());
    auto rpl_viewer = ColumnViewer<TYPE_VARCHAR>(columns[2]);
    std::string rpl_value = rpl_viewer.value(0).to_string();
    ASSIGN_OR_RETURN(auto res, hyperscan_vec_evaluate(binary, state, rpl_value));
    if (columns[0]->is_nullable()) {
        return NullableColumn::create(
                res, NullColumn::static_pointer_cast(
                             std::move(*down_cast<const NullableColumn*>(columns[0].get())->null_column()).mutate()));
    } else if (columns[0]->is_constant()) {
        return ConstColumn::create(std::move(res), columns[0]->size());
    }
    return res;
}

StatusOr<ColumnPtr> StringFunctions::regexp_replace_use_hyperscan(StringFunctionsState* state, const Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto rpl_viewer = ColumnViewer<TYPE_VARCHAR>(columns[2]);

    hs_scratch_t* scratch = nullptr;
    hs_error_t status;
    if ((status = hs_clone_scratch(state->scratch, &scratch)) != HS_SUCCESS) {
        return Status::InternalError(strings::Substitute("Unable to clone scratch space. status: $0", status));
    }
    DeferOp op([&] {
        if (scratch != nullptr) {
            hs_error_t st;
            if ((st = hs_free_scratch(scratch)) != HS_SUCCESS) {
                LOG(ERROR) << "free scratch space failure. status: " << st;
            }
        }
    });

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);

    MatchInfoChain match_info_chain;
    match_info_chain.info_chain.reserve(64);

    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row) || rpl_viewer.is_null(row)) {
            result.append_null();
            continue;
        }
        match_info_chain.info_chain.clear();

        auto rpl_value = rpl_viewer.value(row);

        auto value_size = str_viewer.value(row).size;
        const char* data =
                (value_size) ? str_viewer.value(row).data : &StringFunctions::_DUMMY_STRING_FOR_EMPTY_PATTERN;

        auto st = hs_scan(
                // Use &_DUMMY_STRING_FOR_EMPTY_PATTERN instead of nullptr to avoid crash.
                state->database, data, value_size, 0, scratch,
                [](unsigned int id, unsigned long long from, unsigned long long to, unsigned int flags,
                   void* ctx) -> int {
                    auto* value = (MatchInfoChain*)ctx;
                    if (value->info_chain.empty()) {
                        value->info_chain.emplace_back(MatchInfo{.from = from, .to = to});
                    } else if (value->info_chain.back().from == from) {
                        value->info_chain.back().to = to;
                    } else if (value->info_chain.back().to <= from) {
                        value->info_chain.emplace_back(MatchInfo{.from = from, .to = to});
                    }
                    return 0;
                },
                &match_info_chain);
        DCHECK(st == HS_SUCCESS || st == HS_SCAN_TERMINATED) << " status: " << st;

        std::string result_str;
        result_str.reserve(value_size);

        const char* start = str_viewer.value(row).data;
        size_t last_to = 0;
        for (const auto& info : match_info_chain.info_chain) {
            result_str.append(start + last_to, info.from - last_to);
            result_str.append(rpl_value.data, rpl_value.size);
            last_to = info.to;
        }
        result_str.append(start + last_to, value_size - last_to);

        result.append(Slice(result_str.data(), result_str.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::regexp_replace(FunctionContext* context, const Columns& columns) {
    for (const auto& col : columns) {
        if (col->only_null()) {
            return ColumnHelper::create_const_null_column(columns[0]->size());
        }
    }
    auto state = reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));

    if (state->const_pattern) {
        if (state->use_hyperscan) {
            if (columns[2]->is_constant() && context->state()->enable_hyperscan_vec() && state->use_hyperscan_vec) {
                return regexp_replace_use_hyperscan_vec(state, columns);
            } else {
                return regexp_replace_use_hyperscan(state, columns);
            }
        } else {
            re2::RE2* const_re = get_thread_local_regex(context, state);
            if (state->opt_const_rpl_template.has_value()) {
                const RegexpReplaceTemplate& tmpl = state->opt_const_rpl_template.value();
                if (state->global_mode) {
                    return regexp_replace_const_pattern_and_rpl<true>(const_re, columns, tmpl);
                } else {
                    return regexp_replace_const_pattern_and_rpl<false>(const_re, columns, tmpl);
                }
            } else {
                if (state->global_mode) {
                    return regexp_replace_const<true>(const_re, columns);
                } else {
                    return regexp_replace_const<false>(const_re, columns);
                }
            }
        }
    }

    re2::RE2::Options* options = state->options.get();
    return regexp_replace_general(context, options, columns);
}

static StatusOr<ColumnPtr> regexp_split_const(re2::RE2* const_re, const Columns& columns, int32_t max_split = -1) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);

    auto size = ColumnHelper::is_all_const(columns) ? 1 : columns[0]->size();

    auto str_col = BinaryColumn::create();
    auto offset_col = UInt32Column::create();
    offset_col->append(0);

    NullColumn::MutablePtr nl_col;
    if (columns[0]->is_nullable()) {
        auto x = down_cast<const NullableColumn*>(columns[0].get())->null_column();
        nl_col = NullColumn::static_pointer_cast((std::move(*x)).mutate());
    } else {
        nl_col = NullColumn::create(size, 0);
    }

    const char* token_begin = nullptr;
    const char* token_end = nullptr;

    uint32_t index = 0;

    RegexpSplit regexpSplit;
    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row)) {
            offset_col->append(index);
            continue;
        }

        auto str_value = content_viewer.value(row);

        regexpSplit.init(const_re, max_split);
        regexpSplit.set(str_value.get_data(), str_value.get_data() + str_value.get_size());

        while (regexpSplit.get(token_begin, token_end)) {
            size_t token_size = token_end - token_begin;
            str_col->append(Slice(token_begin, token_size));
            index += 1;
        }
        offset_col->append(index);
    }

    auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(str_col->size(), 0)),
                                     std::move(offset_col));

    if (ColumnHelper::is_all_const(columns)) {
        return ConstColumn::create(std::move(array), columns[0]->size());
    }
    return NullableColumn::create(std::move(array), std::move(nl_col));
}

static StatusOr<ColumnPtr> regexp_split_const_pattern(re2::RE2* const_re, const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    ColumnPtr max_split_column;
    if (columns.size() > 2) {
        max_split_column = columns[2];
    } else {
        max_split_column = ColumnHelper::create_const_column<TYPE_INT>(-1, columns[0]->size());
    }
    ColumnViewer<TYPE_INT> max_split_viewer(max_split_column);

    auto size = ColumnHelper::is_all_const(columns) ? 1 : columns[0]->size();

    auto str_col = BinaryColumn::create();
    auto offset_col = UInt32Column::create();
    offset_col->append(0);

    NullColumn::MutablePtr nl_col;
    if (columns[0]->is_nullable()) {
        auto x = down_cast<const NullableColumn*>(columns[0].get())->null_column();
        nl_col = NullColumn::static_pointer_cast(std::move(*x).mutate());
    } else {
        nl_col = NullColumn::create(size, 0);
    }

    const char* token_begin = nullptr;
    const char* token_end = nullptr;

    uint32_t index = 0;

    RegexpSplit RegexpSplit;

    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row)) {
            offset_col->append(index);
            continue;
        }

        auto max_split = max_split_viewer.value(row);
        auto str_value = content_viewer.value(row);

        RegexpSplit.init(const_re, max_split);
        RegexpSplit.set(str_value.get_data(), str_value.get_data() + str_value.get_size());

        while (RegexpSplit.get(token_begin, token_end)) {
            size_t token_size = token_end - token_begin;
            str_col->append(Slice(token_begin, token_size));
            index += 1;
        }
        offset_col->append(index);
    }

    auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(str_col->size(), 0)),
                                     std::move(offset_col));

    if (ColumnHelper::is_all_const(columns)) {
        return ConstColumn::create(std::move(array), columns[0]->size());
    }
    return NullableColumn::create(std::move(array), std::move(nl_col));
}

static StatusOr<ColumnPtr> regexp_split_general(FunctionContext* context, re2::RE2::Options* options,
                                                const Columns& columns) {
    auto content_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto ptn_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    ColumnPtr max_split_column;
    if (columns.size() > 2) {
        max_split_column = columns[2];
    } else {
        max_split_column = ColumnHelper::create_const_column<TYPE_INT>(-1, columns[0]->size());
    }
    ColumnViewer<TYPE_INT> max_split_viewer(max_split_column);
    auto size = columns[0]->size();

    auto str_col = BinaryColumn::create();
    auto offset_col = UInt32Column::create();
    auto nl_col = NullColumn::create();
    offset_col->append(0);
    uint32_t index = 0;

    const char* token_begin = nullptr;
    const char* token_end = nullptr;

    RegexpSplit regexpSplit;

    for (int row = 0; row < size; ++row) {
        if (content_viewer.is_null(row) || ptn_viewer.is_null(row)) {
            offset_col->append(index);
            nl_col->append(1);
            continue;
        }

        std::string ptn_value = ptn_viewer.value(row).to_string();
        std::unique_ptr<re2::RE2> local_re;

        if (ptn_value.size()) {
            local_re = std::make_unique<re2::RE2>(ptn_value, *options);
            if (!local_re.get()->ok()) {
                context->set_error(strings::Substitute("Invalid regex: $0", ptn_value).c_str());
                offset_col->append(index);
                nl_col->append(1);
                continue;
            }
        }

        nl_col->append(0);
        auto max_split = max_split_viewer.value(row);
        auto str_value = content_viewer.value(row);

        regexpSplit.init(local_re.get(), max_split);
        regexpSplit.set(str_value.get_data(), str_value.get_data() + str_value.get_size());

        while (regexpSplit.get(token_begin, token_end)) {
            size_t token_size = token_end - token_begin;
            str_col->append(Slice(token_begin, token_size));
            index += 1;
        }
        offset_col->append(index);
    }

    auto array = ArrayColumn::create(NullableColumn::create(std::move(str_col), NullColumn::create(str_col->size(), 0)),
                                     std::move(offset_col));
    return NullableColumn::create(std::move(array), std::move(nl_col));
}

StatusOr<ColumnPtr> StringFunctions::regexp_split(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto state = reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    if (state->const_pattern) {
        re2::RE2* const_re = nullptr;
        if (!state->pattern.empty()) {
            const_re = get_thread_local_regex(context, state);
        }
        if (columns.size() > 2) {
            if (columns[2]->is_constant()) {
                return regexp_split_const(const_re, columns, ColumnHelper::get_const_value<TYPE_INT>(columns[2]));
            } else {
                return regexp_split_const_pattern(const_re, columns);
            }
        } else {
            return regexp_split_const(const_re, columns);
        }
    }

    re2::RE2::Options* options = state->options.get();
    return regexp_split_general(context, options, columns);
}

Status StringFunctions::regexp_count_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    if (context->get_num_args() != 2) {
        return Status::InvalidArgument("regexp_count requires 2 arguments");
    }

    StringFunctionsState* state = new StringFunctionsState();
    context->set_function_state(scope, state);

    if (context->is_constant_column(1)) {
        const auto pattern_col = context->get_constant_column(1);
        if (!pattern_col->only_null()) {
            Slice pattern = ColumnHelper::get_const_value<TYPE_VARCHAR>(pattern_col);
            state->pattern = std::string(pattern.data, pattern.size);
            state->const_pattern = true;

            state->options = std::make_unique<re2::RE2::Options>();
            state->options->set_log_errors(false);
            state->regex = std::make_unique<re2::RE2>(state->pattern, *state->options);
            if (!state->regex->ok()) {
                std::stringstream error;
                error << "Invalid regex expression: " << state->pattern;
                context->set_error(error.str().c_str());
                return Status::InvalidArgument(error.str());
            }
        }
    }

    return Status::OK();
}

static ColumnPtr regexp_count_const_pattern(re2::RE2* const_re, const Columns& columns) {
    auto size = columns[0]->size();

    // return NULL if patern empty
    if (const_re->pattern().empty()) {
        return ColumnHelper::create_const_null_column(size);
    }

    ColumnBuilder<TYPE_BIGINT> result(size);
    ColumnViewer<TYPE_VARCHAR> str_viewer(columns[0]);

    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto value = str_viewer.value(row);
        re2::StringPiece input(value.data, value.size);

        int count = 0;
        re2::StringPiece match;
        size_t start_pos = 0;

        // count
        while (start_pos <= input.size() &&
               const_re->Match(input, start_pos, input.size(), re2::RE2::UNANCHORED, &match, 1)) {
            count++;
            if (match.size() == 0) {
                start_pos++;
            } else {
                start_pos = match.data() - input.data() + match.size();
            }
        }

        result.append(count);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

static ColumnPtr regexp_count_general(FunctionContext* context, re2::RE2::Options* options, const Columns& columns) {
    auto size = columns[0]->size();
    ColumnBuilder<TYPE_BIGINT> result(size);

    ColumnViewer<TYPE_VARCHAR> str_viewer(columns[0]);
    ColumnViewer<TYPE_VARCHAR> pattern_viewer(columns[1]);

    bool all_patterns_empty = true;
    for (int row = 0; row < size; ++row) {
        if (pattern_viewer.is_null(row)) continue;
        if (pattern_viewer.value(row).size > 0) {
            all_patterns_empty = false;
            break;
        }
    }

    if (all_patterns_empty) {
        return ColumnHelper::create_const_null_column(size);
    }

    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row) || pattern_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto value = str_viewer.value(row);
        auto pattern = pattern_viewer.value(row);

        // return null if pattern empty
        if (pattern.size == 0) {
            result.append_null();
            continue;
        }

        std::string pattern_str(pattern.data, pattern.size);
        re2::RE2 re(pattern_str, *options);

        // return null invalid pattern
        if (!re.ok()) {
            result.append_null();
            continue;
        }

        re2::StringPiece input(value.data, value.size);

        int count = 0;
        re2::StringPiece match;
        size_t start_pos = 0;

        // count
        while (start_pos <= input.size() && re.Match(input, start_pos, input.size(), re2::RE2::UNANCHORED, &match, 1)) {
            count++;
            if (match.size() == 0) {
                start_pos++;
            } else {
                start_pos = match.data() - input.data() + match.size();
            }
        }

        result.append(count);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::regexp_count(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto* state = reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));

    if (state != nullptr && state->const_pattern && state->regex != nullptr) {
        // Const col
        return regexp_count_const_pattern(get_thread_local_regex(context, state), columns);
    } else {
        // Multi
        re2::RE2::Options options;
        options.set_log_errors(false);
        return regexp_count_general(context, &options, columns);
    }
}

Status StringFunctions::regexp_position_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new StringFunctionsState();
    context->set_function_state(scope, state);

    if (!context->is_constant_column(1)) {
        return Status::OK();
    }

    const auto pattern_col = context->get_constant_column(1);
    if (!pattern_col->only_null()) {
        Slice pattern = ColumnHelper::get_const_value<TYPE_VARCHAR>(pattern_col);
        state->pattern = std::string(pattern.data, pattern.size);
        state->const_pattern = true;

        state->options = std::make_unique<re2::RE2::Options>();
        state->options->set_log_errors(false);

        state->regex = std::make_unique<re2::RE2>(state->pattern, *state->options);
        if (!state->regex->ok()) {
            std::stringstream error;
            error << "Invalid regex expression: " << state->pattern;
            context->set_error(error.str().c_str());
            return Status::InvalidArgument(error.str());
        }
    }

    return Status::OK();
}

Status StringFunctions::regexp_position_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state =
                reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
        delete state;
    }
    return Status::OK();
}

static ColumnPtr regexp_position_const_pattern(re2::RE2* const_re, const Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto start_viewer = ColumnViewer<TYPE_INT>(columns[2]);
    auto occurrence_viewer = ColumnViewer<TYPE_INT>(columns[3]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_INT> result(size);

    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row) || start_viewer.is_null(row) || occurrence_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        int start_pos = start_viewer.value(row);
        int occurrence = occurrence_viewer.value(row);

        if (start_pos < 1 || occurrence < 1) {
            result.append(-1);
            continue;
        }

        auto str_value = str_viewer.value(row);
        // get the number of code points in the string
        int utf8_length = utf8_len(str_value.data, str_value.data + str_value.size);

        if (start_pos > utf8_length) {
            result.append(-1);
            continue;
        }

        const char* search_start = skip_leading_utf8(str_value.data, str_value.data + str_value.size, start_pos - 1);
        int byte_offset = search_start - str_value.data;

        int count = 0;
        re2::StringPiece str_sp(str_value.data, str_value.size);
        re2::StringPiece match;

        bool found = false;
        while (byte_offset <= str_value.size) {
            if (const_re->Match(str_sp, byte_offset, str_value.size, re2::RE2::UNANCHORED, &match, 1)) {
                count++;
                if (count == occurrence) {
                    // convert back to one-based index
                    int code_point_pos = utf8_len(str_value.data, match.data()) + 1;
                    result.append(code_point_pos);
                    found = true;
                    break;
                }

                byte_offset = match.data() - str_value.data + match.size();
                if (match.size() == 0) {
                    byte_offset++;
                }
            } else {
                break;
            }
        }

        if (!found) {
            result.append(-1);
        }
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

static StatusOr<ColumnPtr> regexp_position_general(FunctionContext* context, re2::RE2::Options* options,
                                                   const Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto pattern_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    auto start_viewer = ColumnViewer<TYPE_INT>(columns[2]);
    auto occurrence_viewer = ColumnViewer<TYPE_INT>(columns[3]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_INT> result(size);

    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row) || pattern_viewer.is_null(row) || start_viewer.is_null(row) ||
            occurrence_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        int start_pos = start_viewer.value(row);
        int occurrence = occurrence_viewer.value(row);

        if (start_pos < 1 || occurrence < 1) {
            result.append(-1);
            continue;
        }

        auto str_value = str_viewer.value(row);
        auto pattern_value = pattern_viewer.value(row);

        std::string pattern_str = pattern_value.to_string();
        // compile the pattern for each new row, keep in stack memory
        re2::RE2 local_re(pattern_str, *options);
        if (!local_re.ok()) {
            return Status::InvalidArgument(strings::Substitute("Invalid regex expression: $0", pattern_str));
        }

        int utf8_length = utf8_len(str_value.data, str_value.data + str_value.size);

        if (start_pos > utf8_length) {
            result.append(-1);
            continue;
        }

        const char* search_start = skip_leading_utf8(str_value.data, str_value.data + str_value.size, start_pos - 1);
        int byte_offset = search_start - str_value.data;

        int count = 0;
        re2::StringPiece str_sp(str_value.data, str_value.size);
        re2::StringPiece match;

        bool found = false;
        while (byte_offset <= str_value.size) {
            if (local_re.Match(str_sp, byte_offset, str_value.size, re2::RE2::UNANCHORED, &match, 1)) {
                count++;
                if (count == occurrence) {
                    int code_point_pos = utf8_len(str_value.data, match.data()) + 1;
                    result.append(code_point_pos);
                    found = true;
                    break;
                }

                byte_offset = match.data() - str_value.data + match.size();
                if (match.size() == 0) {
                    byte_offset++;
                }
            } else {
                break;
            }
        }

        if (!found) {
            result.append(-1);
        }
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::regexp_position(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto* state = reinterpret_cast<StringFunctionsState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));

    if (state && state->const_pattern && state->regex) {
        // Const col
        return regexp_position_const_pattern(get_thread_local_regex(context, state), columns);
    } else {
        re2::RE2::Options options;
        options.set_log_errors(false);
        return regexp_position_general(context, &options, columns);
    }
}

struct ReplaceState {
    bool only_null{false};

    bool const_pattern{false};
    bool const_repl{false};

    std::string pattern;
    std::string repl;
};

Status StringFunctions::replace_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new ReplaceState();
    context->set_function_state(scope, state);

    if (!context->is_constant_column(1)) {
        return Status::OK();
    }

    const auto pattern_col = context->get_constant_column(1);
    if (pattern_col->only_null()) {
        state->only_null = true;
        return Status::OK();
    }

    state->const_pattern = true;
    const auto pattern = ColumnHelper::get_const_value<TYPE_VARCHAR>(pattern_col);
    state->pattern = pattern.to_string();

    if (!context->is_constant_column(2)) {
        return Status::OK();
    }

    const auto replace_col = context->get_constant_column(2);
    if (replace_col->only_null()) {
        state->only_null = true;
        return Status::OK();
    }

    state->const_repl = true;
    const auto repl = ColumnHelper::get_const_value<TYPE_VARCHAR>(replace_col);
    state->repl = repl.to_string();

    return Status::OK();
}

Status StringFunctions::replace_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = reinterpret_cast<ReplaceState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    delete state;

    return Status::OK();
}

// Appends `str` to `dst`, replacing every occurrence of `ptn` with `rpl`. `first` is the
// offset of the first occurrence, which the caller has already located.
//
// The scan runs left to right over the source and never looks back into what it has
// emitted, which matches the semantics of an in-place replace loop that skips over each
// text it just inserted. Building the result instead of editing it in place keeps the
// cost linear in the input length: an in-place std::string::replace has to shift the
// whole unmatched tail on every match whenever `rpl` and `ptn` differ in length, so a
// string with many matches used to cost O(length * matches).
static void append_replaced(std::string* dst, std::string_view str, size_t first, std::string_view ptn,
                            std::string_view rpl) {
    size_t pos = 0;
    for (size_t found = first; found != std::string_view::npos; found = str.find(ptn, pos)) {
        dst->append(str, pos, found - pos);
        dst->append(rpl);
        pos = found + ptn.size();
    }
    dst->append(str, pos, str.size() - pos);
}

StatusOr<ColumnPtr> StringFunctions::replace(FunctionContext* context, const Columns& columns) {
    // The early returns below hand back a copy of arg0, never arg0 itself: arg0 may be a column of the input chunk,
    // and callers wrap the result in a NullableColumn or filter it in place, which would change that column too.
    const ColumnPtr& arg0 = columns[0];
    if (arg0->only_null()) {
        return arg0->clone();
    }

    const auto state =
            reinterpret_cast<const ReplaceState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    // NOTE: ColumnView's size is not equal to input column's size, use input column instead.
    const auto num_rows = arg0->size();
    if (state->only_null) {
        return ColumnHelper::create_const_null_column(num_rows);
    }

    // An empty constant pattern matches nothing, so the input is the result as long as no replacement is NULL:
    // a NULL replacement makes its row NULL, which the loop below handles.
    if (state->const_pattern && state->pattern.empty() && !columns[2]->has_null()) {
        return arg0->clone();
    }

    const auto str_viewer = ColumnViewer<TYPE_VARCHAR>(arg0);

    const auto ptn_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    const auto rpl_viewer = ColumnViewer<TYPE_VARCHAR>(columns[2]);

    ColumnBuilder<TYPE_VARCHAR> result(num_rows);
    // Reused across rows so that rows containing a match do not each allocate a buffer.
    std::string buffer;
    for (int row = 0; row < num_rows; ++row) {
        if (str_viewer.is_null(row) || (!state->const_pattern && ptn_viewer.is_null(row)) ||
            (!state->const_repl && rpl_viewer.is_null(row))) {
            result.append_null();
            continue;
        }

        const auto str_slice = str_viewer.value(row);
        const auto ptn_slice = state->const_pattern ? Slice(state->pattern) : ptn_viewer.value(row);
        const std::string_view str(str_slice.data, str_slice.size);
        const std::string_view ptn(ptn_slice.data, ptn_slice.size);

        // An empty pattern matches nothing, mirroring the constant-pattern short circuit above.
        const size_t first = ptn.empty() ? std::string_view::npos : str.find(ptn);
        if (first == std::string_view::npos) {
            result.append(str_slice);
            continue;
        }

        const auto rpl_slice = state->const_repl ? Slice(state->repl) : rpl_viewer.value(row);
        buffer.clear();
        append_replaced(&buffer, str, first, ptn, std::string_view(rpl_slice.data, rpl_slice.size));
        result.append(Slice(buffer.data(), buffer.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::money_format_double(FunctionContext* context, const starrocks::Columns& columns) {
    auto money_viewer = ColumnViewer<TYPE_DOUBLE>(columns[0]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (money_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        double cent_money = MathFunctions::double_round(money_viewer.value(row), 2, false, false) * 100;
        std::string concurr_format = transform_currency_format(context, std::to_string(cent_money));
        result.append(Slice(concurr_format.data(), concurr_format.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::money_format_bigint(FunctionContext* context, const starrocks::Columns& columns) {
    auto money_viewer = ColumnViewer<TYPE_BIGINT>(columns[0]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (money_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        std::string cent_money = std::to_string(money_viewer.value(row)).append("00");
        std::string concurr_format = transform_currency_format(context, cent_money);
        result.append(Slice(concurr_format.data(), concurr_format.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::money_format_largeint(FunctionContext* context,
                                                           const starrocks::Columns& columns) {
    auto money_viewer = ColumnViewer<TYPE_LARGEINT>(columns[0]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (money_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        std::stringstream cent_money;
        auto money_value = money_viewer.value(row);
        starrocks::operator<<(cent_money, money_value) << "00";
        std::string concurr_format = transform_currency_format(context, cent_money.str());
        result.append(Slice(concurr_format.data(), concurr_format.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::money_format_decimalv2val(FunctionContext* context,
                                                               const starrocks::Columns& columns) {
    auto money_viewer = ColumnViewer<TYPE_DECIMALV2>(columns[0]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (money_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto money_value = money_viewer.value(row);
        DecimalV2Value rounded;
        money_value.round(&rounded, 2, HALF_UP);
        DecimalV2Value tmp(std::string("100"));
        DecimalV2Value cent_money = rounded * tmp;

        std::string concurr_format = transform_currency_format(context, cent_money.to_string());
        result.append(Slice(concurr_format.data(), concurr_format.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

// regex method
Status StringFunctions::parse_url_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new ParseUrlState();
    context->set_function_state(scope, state);

    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    state->const_pattern = true;
    auto column = context->get_constant_column(1);
    auto part = ColumnHelper::get_const_value<TYPE_VARCHAR>(column);
    state->url_part = std::make_unique<UrlParser::UrlPart>();
    *(state->url_part) = UrlParser::get_url_part(part);

    if (*(state->url_part) == UrlParser::INVALID) {
        std::stringstream error;
        error << "Invalid URL part: " << part.to_string() << std::endl
              << "(Valid URL parts are 'PROTOCOL', 'HOST', 'PATH', 'REF', 'AUTHORITY', 'FILE', "
              << "'USERINFO', and 'QUERY')";
        context->set_error(error.str().c_str());
        return Status::InvalidArgument(error.str());
    }

    return Status::OK();
}

Status StringFunctions::parse_url_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<ParseUrlState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}

StatusOr<ColumnPtr> StringFunctions::parse_url_general(FunctionContext* context, const starrocks::Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto part_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row) || part_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto part = part_viewer.value(row);
        UrlParser::UrlPart url_part = UrlParser::get_url_part(part);

        if (url_part == UrlParser::INVALID) {
            std::stringstream ss;
            ss << "Invalid URL part: " << part.to_string();
            context->add_warning(ss.str().c_str());
            result.append_null();
            continue;
        }
        auto str_value = str_viewer.value(row);
        Slice value;
        auto status = UrlParser::parse_url(str_value, url_part, &value);
        if (status == UrlParser::ParseStatus::INVALID) {
            std::stringstream ss;
            ss << "Could not parse URL: " << str_value.to_string();
            context->add_warning(ss.str().c_str());
            result.append_null();
            continue;
        }
        if (status == UrlParser::ParseStatus::NOT_FOUND) {
            result.append_null();
            continue;
        }
        result.append(value);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::parse_const_urlpart(UrlParser::UrlPart* url_part, FunctionContext* context,
                                                         const starrocks::Columns& columns) {
    auto str_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);

    auto size = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    for (int row = 0; row < size; ++row) {
        if (str_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        auto str_value = str_viewer.value(row);
        Slice value;
        auto status = UrlParser::parse_url(str_value, *url_part, &value);
        if (status == UrlParser::ParseStatus::INVALID) {
            std::stringstream ss;
            ss << "Could not parse URL: " << str_value.to_string();
            context->add_warning(ss.str().c_str());
            result.append_null();
            continue;
        }
        if (status == UrlParser::ParseStatus::NOT_FOUND) {
            result.append_null();
            continue;
        }

        result.append(value);
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

StatusOr<ColumnPtr> StringFunctions::parse_url(FunctionContext* context, const starrocks::Columns& columns) {
    DCHECK_EQ(columns.size(), 2);
    auto* state = reinterpret_cast<ParseUrlState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));

    if (state->const_pattern) {
        UrlParser::UrlPart* url_part = state->url_part.get();
        return parse_const_urlpart(url_part, context, columns);
    }

    return parse_url_general(context, columns);
}

StatusOr<ColumnPtr> StringFunctions::url_extract_host(FunctionContext* context, const starrocks::Columns& columns) {
    UrlParser::UrlPart url_part_enum = UrlParser::HOST;
    UrlParser::UrlPart* url_part = &url_part_enum;
    return parse_const_urlpart(url_part, context, columns);
}

static bool seek_param_key_in_query_params(const Slice& query_params, const Slice& param_key,
                                           std::string* param_value) {
    const StringSearch param_search(&param_key);
    auto pos = param_search.search(query_params);
    auto* begin = query_params.data;
    auto* end = query_params.data + query_params.size;
    auto* p_prev_char = begin + pos - 1;
    auto* p_next_char = begin + pos + param_key.size;
    // NOT FOUND
    // case 1: just not found
    // case 2: suffix found, seek "k1" in "abck1=2", prev char must be '&' if it exists
    // case 3: prefix found, seek "k1" in "k1abc=2", next char must be '=' or '&' if it exists
    if (pos < 0 || (p_prev_char >= begin && *p_prev_char != '&') ||
        (p_next_char < end && *p_next_char != '=' && *p_next_char != '&')) {
        return false;
    }
    // no value; return empty string
    if (p_next_char >= end || *p_next_char == '&') {
        *param_value = "";
        return true;
    }
    // skip '='
    ++p_next_char;
    auto* p = p_next_char;
    // seek '&', the value is string between '=' and '&' if '&' exists, otherwise is remaining string following '='
    while (p < end && *p != '&') ++p;
    auto status = url_decode_slice(p_next_char, p - p_next_char, param_value);
    return status.ok();
}

static bool seek_param_key_in_url(const Slice& url, const Slice& param_key, std::string* param_value) {
    Slice query_params;
    auto status = UrlParser::parse_url(url, UrlParser::UrlPart::QUERY, &query_params);
    if (status != UrlParser::ParseStatus::OK) {
        return false;
    }
    return seek_param_key_in_query_params(query_params, param_key, param_value);
}

static StatusOr<ColumnPtr> url_extract_parameter_const_param_key(const starrocks::Columns& columns,
                                                                 const std::string& param_key) {
    auto url_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto num_rows = columns[0]->size();
    Slice param_key_str(param_key);
    ColumnBuilder<TYPE_VARCHAR> result(num_rows);
    std::string param_value;
    for (auto i = 0; i < num_rows; ++i) {
        if (url_viewer.is_null(i)) {
            result.append_null();
            continue;
        }
        auto url = url_viewer.value(i);
        auto found = seek_param_key_in_url(url, param_key_str, &param_value);
        if (!found) {
            result.append_null();
        } else {
            result.append(param_value);
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

static StatusOr<ColumnPtr> url_extract_parameter_general(const starrocks::Columns& columns) {
    auto url_viewer = ColumnViewer<TYPE_VARCHAR>(columns[0]);
    auto param_key_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    auto num_rows = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(num_rows);
    std::string param_value;
    for (auto i = 0; i < num_rows; ++i) {
        if (url_viewer.is_null(i) || param_key_viewer.is_null(i)) {
            result.append_null();
            continue;
        }
        auto url = url_viewer.value(i);
        auto param_key = param_key_viewer.value(i);
        bool ill_formed = param_key.size == 0 || std::any_of(param_key.data, param_key.data + param_key.size,
                                                             [](int c) { return std::isspace(c); });
        if (ill_formed) {
            result.append_null();
            continue;
        }
        auto found = seek_param_key_in_url(url, param_key, &param_value);
        if (!found) {
            result.append_null();
        } else {
            result.append(param_value);
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

static StatusOr<ColumnPtr> url_extract_parameter_const_query_params(const starrocks::Columns& columns,
                                                                    const std::string& query_params) {
    auto param_key_viewer = ColumnViewer<TYPE_VARCHAR>(columns[1]);
    auto num_rows = columns[1]->size();
    Slice query_params_str(query_params);
    ColumnBuilder<TYPE_VARCHAR> result(num_rows);
    std::string param_value;
    for (auto i = 0; i < num_rows; ++i) {
        if (param_key_viewer.is_null(i)) {
            result.append_null();
            continue;
        }
        auto param_key = param_key_viewer.value(i);
        bool ill_formed = param_key.size == 0 || std::any_of(param_key.data, param_key.data + param_key.size,
                                                             [](int c) { return std::isspace(c); });
        if (ill_formed) {
            result.append_null();
            continue;
        }
        auto found = seek_param_key_in_query_params(query_params_str, param_key, &param_value);
        if (!found) {
            result.append_null();
        } else {
            result.append(param_value);
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

Status StringFunctions::url_extract_parameter_prepare(starrocks::FunctionContext* context,
                                                      FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }

    auto* state = new UrlExtractParameterState();
    context->set_function_state(scope, state);
    auto url_is_const = context->is_constant_column(0);
    auto param_is_const = context->is_constant_column(1);
    auto url_is_null = url_is_const && !context->is_notnull_constant_column(0);
    auto param_is_null = param_is_const && !context->is_notnull_constant_column(1);

    if (url_is_null || param_is_null) {
        state->opt_const_result = "";
        state->result_is_null = true;
        return Status::OK();
    }

    if (!url_is_const && !param_is_const) {
        return Status::OK();
    }

    bool ill_formed = false;
    if (param_is_const) {
        auto param_key_column = context->get_constant_column(1);
        auto param_key = ColumnHelper::get_const_value<TYPE_VARCHAR>(param_key_column);
        state->opt_const_param_key = param_key.to_string();
        ill_formed |= param_key.empty() || std::any_of(param_key.data, param_key.data + param_key.size,
                                                       [](int c) { return std::isspace(c); });
    }

    if (url_is_const) {
        auto url_column = context->get_constant_column(0);
        auto url = ColumnHelper::get_const_value<TYPE_VARCHAR>(url_column);
        Slice query_params;
        auto status = UrlParser::parse_url(url, UrlParser::UrlPart::QUERY, &query_params);
        state->opt_const_query_params = query_params.to_string();
        ill_formed |= status != UrlParser::ParseStatus::OK || query_params.size == 0;
    }

    // result is const null is either url or param_key is ill-formed
    if (ill_formed) {
        state->opt_const_result = "";
        state->result_is_null = true;
        return Status::OK();
    }

    if (state->opt_const_query_params.has_value() && state->opt_const_param_key.has_value()) {
        Slice query_params(state->opt_const_query_params.value());
        Slice param_key(state->opt_const_param_key.value());
        std::string result;
        state->result_is_null = !seek_param_key_in_query_params(query_params, param_key, &result);
        state->opt_const_result = std::move(result);
    }
    return Status::OK();
}

Status StringFunctions::url_extract_parameter_close(starrocks::FunctionContext* context,
                                                    FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state = reinterpret_cast<UrlExtractParameterState*>(context->get_function_state(scope));
        delete state;
    }
    return Status::OK();
}
StatusOr<ColumnPtr> StringFunctions::url_extract_parameter(starrocks::FunctionContext* context,
                                                           const starrocks::Columns& columns) {
    DCHECK_EQ(columns.size(), 2);
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    auto* state =
            reinterpret_cast<UrlExtractParameterState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    auto num_rows = columns[0]->size();
    if (state->opt_const_result.has_value()) {
        if (state->result_is_null) {
            return ColumnHelper::create_const_null_column(num_rows);
        } else {
            return ColumnHelper::create_const_column<TYPE_VARCHAR>(state->opt_const_result.value(), num_rows);
        }
    } else if (state->opt_const_param_key.has_value()) {
        return url_extract_parameter_const_param_key(columns, state->opt_const_param_key.value());
    } else if (state->opt_const_query_params.has_value()) {
        return url_extract_parameter_const_query_params(columns, state->opt_const_query_params.value());
    } else {
        return url_extract_parameter_general(columns);
    }
}
// crc32
DEFINE_UNARY_FN_WITH_IMPL(crc32Impl, str) {
    return static_cast<uint32_t>(crc32_z(0L, (const unsigned char*)str.data, str.size));
}

StatusOr<ColumnPtr> StringFunctions::crc32(FunctionContext* context, const Columns& columns) {
    return VectorizedStrictUnaryFunction<crc32Impl>::evaluate<TYPE_VARCHAR, TYPE_BIGINT>(columns[0]);
}

// format_bytes
StatusOr<ColumnPtr> StringFunctions::format_bytes(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    auto num_rows = columns[0]->size();
    ColumnBuilder<TYPE_VARCHAR> result(num_rows);
    ColumnViewer<TYPE_BIGINT> bytes_viewer(columns[0]);

    // Unit constants (1024-based)
    static const int64_t KB = 1024L;
    static const int64_t MB = KB * 1024L;
    static const int64_t GB = MB * 1024L;
    static const int64_t TB = GB * 1024L;
    static const int64_t PB = TB * 1024L;
    static const int64_t EB = PB * 1024L;

    static const char* units[] = {"B", "KB", "MB", "GB", "TB", "PB", "EB"};
    static const int64_t thresholds[] = {1, KB, MB, GB, TB, PB, EB};

    for (int row = 0; row < num_rows; ++row) {
        if (bytes_viewer.is_null(row)) {
            result.append_null();
            continue;
        }

        int64_t bytes = bytes_viewer.value(row);

        // Handle edge cases
        if (bytes < 0) {
            result.append_null();
            continue;
        }

        if (bytes == 0) {
            result.append("0 B");
            continue;
        }

        // Find appropriate unit
        int unit_index = 0;
        for (int i = 6; i >= 0; --i) {
            if (bytes >= thresholds[i]) {
                unit_index = i;
                break;
            }
        }

        std::string formatted;
        if (unit_index == 0) {
            // Bytes - no decimal places
            formatted = std::to_string(bytes) + " B";
        } else {
            // Higher units - 2 decimal places
            double value = static_cast<double>(bytes) / thresholds[unit_index];
            std::ostringstream oss;
            oss << std::fixed << std::setprecision(2) << value << " " << units[unit_index];
            formatted = oss.str();
        }

        result.append(Slice(formatted.data(), formatted.size()));
    }

    return result.build(ColumnHelper::is_all_const(columns));
}

// raise_error
StatusOr<ColumnPtr> StringFunctions::raise_error(FunctionContext* context, const Columns& columns) {
    ColumnViewer<TYPE_VARCHAR> viewer(columns[0]);
    auto size = columns[0]->size();
    for (int row = 0; row < size; ++row) {
        if (viewer.is_null(row)) {
            continue;
        }
        auto msg = viewer.value(row);
        throw RuntimeException(std::string(msg.data, msg.size));
    }
    return ColumnHelper::create_const_null_column(size);
}

static Status initcap_impl(const Slice& str, std::string* result) {
    if (str.empty()) {
        return Status::OK();
    }

    if (validate_ascii_fast(str.data, str.size)) {
        result->resize(str.size);
        const char* src = str.data;
        char* dst = result->data();
        bool word_start = true;

        for (size_t i = 0; i < str.size; ++i) {
            unsigned char c = static_cast<unsigned char>(src[i]);
            if (std::isalnum(c)) {
                if (word_start) {
                    dst[i] = std::toupper(c);
                    word_start = false;
                } else {
                    dst[i] = std::tolower(c);
                }
            } else {
                dst[i] = c;
                word_start = true;
            }
        }
        return Status::OK();
    }

    result->reserve(str.size);
    int32_t len = static_cast<int32_t>(str.size);
    int32_t i = 0;
    bool word_start = true;

    while (i < len) {
        UChar32 c;
        int32_t old_i = i;
        U8_NEXT(str.data, i, len, c);

        if (c < 0) {
            unsigned char bad_byte = static_cast<unsigned char>(str.data[old_i]);
            std::stringstream ss;
            ss << "0x" << std::hex << std::uppercase << std::setw(2) << std::setfill('0') << static_cast<int>(bad_byte);
            return Status::InvalidArgument(
                    strings::Substitute("Invalid UTF-8 sequence at index $0, byte: $1", old_i, ss.str()));
        }

        if (u_isalnum(c)) {
            if (word_start) {
                c = u_toupper(c);
                word_start = false;
            } else {
                c = u_tolower(c);
            }
        } else {
            word_start = true;
        }

        char temp[4];
        int32_t offset = 0;
        UBool is_error = false;
        U8_APPEND(temp, offset, 4, c, is_error);

        if (is_error) {
            return Status::InvalidArgument("Invalid UTF-8 sequence during encoding");
        }
        result->append(temp, offset);
    }
    return Status::OK();
}

StatusOr<ColumnPtr> StringFunctions::initcap(FunctionContext* context, const Columns& columns) {
    ColumnViewer<TYPE_VARCHAR> viewer(columns[0]);
    size_t num_rows = columns[0]->size();

    ColumnBuilder<TYPE_VARCHAR> builder(num_rows);

    std::string result_buffer;

    for (size_t i = 0; i < num_rows; ++i) {
        if (viewer.is_null(i)) {
            builder.append_null();
            continue;
        }

        Slice str = viewer.value(i);
        result_buffer.clear();

        Status st = initcap_impl(str, &result_buffer);

        if (!st.ok()) {
            return st;
        }

        builder.append(Slice(result_buffer));
    }

    return builder.build(ColumnHelper::is_all_const(columns));
}
} // namespace starrocks

#include "gen_cpp/opcode/StringFunctions.inc"
