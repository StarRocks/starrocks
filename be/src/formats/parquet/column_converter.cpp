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

#include "formats/parquet/column_converter.h"

#include <cctz/time_zone.h>
#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <sstream>
#include <type_traits>
#include <utility>
#include <vector>

#include "base/bit/bit_util.h"
#include "base/decimal_types.h"
#include "base/time/timezone_utils.h"
#include "base/time/tz_offset_cache.h"
#include "base/types/int96.h"
#include "column/binary_column.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "common/compiler_util.h"
#include "formats/parquet/datetime_range.h"
#include "formats/parquet/schema.h"
#include "formats/parquet/types.h"
#include "gutil/casts.h"
#include "gutil/integral_types.h"
#include "gutil/strings/substitute.h"
#include "types/date_value.h"
#include "types/logical_type.h"
#include "types/time_types.h"
#include "types/timestamp_value.h"
#include "types/type_descriptor.h"

namespace starrocks::parquet {

// When doing decimal convert, source scale may not equal with destination scale,
// when destination scale is greater than source, source unscaled data will be scaled up
// to match destination scale.
enum class DecimalScaleType { kNoScale, kScaleUp, kScaleDown };

class Int32ToDateConverter final : public ColumnConverter {
public:
    Int32ToDateConverter() = default;
    ~Int32ToDateConverter() override = default;

    Status convert(const Column* src, Column* dst) override;
};

class Int32ToTimeConverter final : public ColumnConverter {
public:
    Int32ToTimeConverter() = default;
    ~Int32ToTimeConverter() override = default;

    Status convert(const Column* src, Column* dst) override;
};

class Int32ToDateTimeConverter final : public ColumnConverter {
public:
    Int32ToDateTimeConverter() = default;
    ~Int32ToDateTimeConverter() override = default;

    Status convert(const Column* src, Column* dst) override;
};

class Int64ToTimeConverter final : public ColumnConverter {
public:
    Int64ToTimeConverter() = default;
    ~Int64ToTimeConverter() override = default;

    Status convert(const Column* src, Column* dst) override;
};

class Int96ToDateTimeConverter final : public ColumnConverter {
public:
    Int96ToDateTimeConverter() = default;
    ~Int96ToDateTimeConverter() override = default;

    Status init(const std::string& timezone, bool as_timestamp_ntz);
    // convert column from int96 to timestamp
    Status convert(const Column* src, Column* dst) override;

private:
    int _offset = 0;
    cctz::time_zone _ctz;
    std::string _timezone;
    bool _as_timestamp_ntz = false;
    TzOffsetCache _offset_cache;
    std::vector<int64_t> _seconds;
    std::vector<int64_t> _offsets;
};

class FixedLenByteArrayToUUIDConverter final : public ColumnConverter {
public:
    FixedLenByteArrayToUUIDConverter() = default;
    ~FixedLenByteArrayToUUIDConverter() override = default;

    Status convert(const Column* src, Column* dst) override;
};

class Int64ToDateTimeConverter final : public ColumnConverter {
public:
    Int64ToDateTimeConverter() = default;
    ~Int64ToDateTimeConverter() override = default;

    Status init(const std::string& timezone, const tparquet::SchemaElement& schema_element);
    Status convert(const Column* src, Column* dst) override;
    Status convert_min_max(const Column* min_src, const Column* max_src, Column* min_dst, Column* max_dst) override;

private:
    bool _is_adjusted_to_utc = false;
    int _offset = 0;
    cctz::time_zone _ctz;
    std::string _timezone;
    int64_t _second_mask = 0;
    TzOffsetCache _offset_cache;
    std::vector<int64_t> _seconds;
    std::vector<int64_t> _offsets;
};

template <typename SourceType, typename DestType, bool kSourceUnsigned = false>
void convert_int_to_int(const SourceType* __restrict__ src, DestType* __restrict__ dst, size_t size) {
    for (size_t i = 0; i < size; i++) {
        if constexpr (kSourceUnsigned && std::is_integral_v<SourceType>) {
            // Reinterpret the source through its unsigned bit pattern before widening so a
            // high-bit unsigned value is zero-extended instead of sign-extended.
            dst[i] = DestType(static_cast<std::make_unsigned_t<SourceType>>(src[i]));
        } else {
            dst[i] = DestType(src[i]);
        }
    }
}

// Support int => int and float => double
template <typename SourceType, typename DestType, bool kSourceUnsigned = false>
class NumericToNumericConverter final : public ColumnConverter {
public:
    NumericToNumericConverter() = default;
    ~NumericToNumericConverter() override = default;

    Status convert(const Column* src, Column* dst) override {
        auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
        // hive only support null column
        // TODO: support not null
        auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
        dst_nullable_column->resize_uninitialized(src_nullable_column->size());

        auto* src_column =
                ColumnHelper::as_raw_column<FixedLengthColumn<SourceType>>(src_nullable_column->data_column());
        auto* dst_column =
                ColumnHelper::as_raw_column<FixedLengthColumn<DestType>>(dst_nullable_column->data_column_raw_ptr());

        auto& src_data = src_column->get_data();
        auto& dst_data = dst_column->get_data();
        auto& src_null_data = src_nullable_column->null_column()->get_data();
        auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

        size_t size = dst_null_data.size();
        memcpy(dst_null_data.data(), src_null_data.data(), size);
        convert_int_to_int<SourceType, DestType, kSourceUnsigned>(src_data.data(), dst_data.data(), size);
        dst_nullable_column->set_has_null(src_nullable_column->has_null());
        return Status::OK();
    }
};

template <typename SourceType, LogicalType DestType, bool kSourceUnsigned = false>
class PrimitiveToDecimalConverter final : public ColumnConverter {
public:
    using DestDecimalType = typename RunTimeTypeTraits<DestType>::CppType;
    using DestColumnType = typename RunTimeTypeTraits<DestType>::ColumnType;
    // Valid decimal data always fits DestDecimalType, so the scaled intermediate only needs to be as
    // wide as DestDecimalType itself (min int64, since decimal32/64 arithmetic on a plain int64 is much
    // cheaper than always widening to int128: multiply/divide compile to native instructions instead of
    // calls to __multi3/__divti3, and the loop is far more friendly to the compiler/CPU pipeline).
    using DestPrimitiveType = std::conditional_t<(sizeof(DestDecimalType) <= sizeof(int64_t)), int64_t, int128_t>;

    PrimitiveToDecimalConverter(int32_t src_scale, int32_t dst_scale) {
        if (src_scale < dst_scale) {
            _scale_type = DecimalScaleType::kScaleUp;
            _scale_factor = get_scale_factor<DestPrimitiveType>(dst_scale - src_scale);
        } else if (src_scale > dst_scale) {
            _scale_type = DecimalScaleType::kScaleDown;
            _scale_factor = get_scale_factor<DestPrimitiveType>(src_scale - dst_scale);
        }
    }

    // _scale_type is loop-invariant but was previously re-checked on every element, which both adds a
    // per-row branch and defeats vectorization/ILP. Dispatch on it once via a template parameter instead,
    // matching the pattern already used by BinaryToDecimalConverter::t_convert below.
    template <DecimalScaleType ST>
    void t_convert(size_t size, DestDecimalType* dst_data, const SourceType* src_data) {
        for (size_t i = 0; i < size; i++) {
            DestPrimitiveType value;
            if constexpr (kSourceUnsigned && std::is_integral_v<SourceType>) {
                // Reinterpret the source through its unsigned bit pattern so a high-bit
                // unsigned value is zero-extended instead of sign-extended.
                value = static_cast<std::make_unsigned_t<SourceType>>(src_data[i]);
            } else {
                value = src_data[i];
            }
            if constexpr (ST == DecimalScaleType::kScaleUp) {
                value *= _scale_factor;
            } else if constexpr (ST == DecimalScaleType::kScaleDown) {
                value /= _scale_factor;
            }
            dst_data[i] = DestDecimalType(value);
        }
    }

    Status convert(const Column* src, Column* dst) override {
        auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
        // hive only support null column
        // TODO: support not null
        auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
        dst_nullable_column->resize_uninitialized(src_nullable_column->size());

        auto* src_column =
                ColumnHelper::as_raw_column<FixedLengthColumn<SourceType>>(src_nullable_column->data_column());
        auto* dst_column = ColumnHelper::as_raw_column<DestColumnType>(dst_nullable_column->data_column_raw_ptr());

        auto& src_data = src_column->get_data();
        auto& dst_data = dst_column->get_data();
        auto& src_null_data = src_nullable_column->null_column()->get_data();
        auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

        size_t size = src_column->size();
        memcpy(dst_null_data.data(), src_null_data.data(), size);

        // Computing the scaled value for null rows is harmless (the row is masked out by the null flag
        // regardless), so we no longer branch per-row on nullness either — same tradeoff already made by
        // NumericToNumericConverter::convert above.
        switch (_scale_type) {
        case DecimalScaleType::kScaleUp:
            t_convert<DecimalScaleType::kScaleUp>(size, dst_data.data(), src_data.data());
            break;
        case DecimalScaleType::kScaleDown:
            t_convert<DecimalScaleType::kScaleDown>(size, dst_data.data(), src_data.data());
            break;
        default:
            t_convert<DecimalScaleType::kNoScale>(size, dst_data.data(), src_data.data());
            break;
        }

        dst_nullable_column->set_has_null(src_nullable_column->has_null());
        return Status::OK();
    }

private:
    DecimalScaleType _scale_type = DecimalScaleType::kNoScale;
    DestPrimitiveType _scale_factor = 1;
};

// This class is to convert *fixed length* binary to decimal
// and for fixed length binary in parquet, string data is contiguous,
// and that's why we can do memcpy 8 bytes without accessing invalid address.
template <LogicalType DestType>
class BinaryToDecimalConverter final : public ColumnConverter {
public:
    using DecimalType = typename RunTimeTypeTraits<DestType>::CppType;
    using ColumnType = typename RunTimeTypeTraits<DestType>::ColumnType;
    using DestPrimitiveType = typename RunTimeTypeTraits<TYPE_DECIMAL128>::CppType;
    BinaryToDecimalConverter(int32_t src_scale, int32_t dst_scale, int32_t type_length) {
        if (src_scale < dst_scale) {
            _scale_type = DecimalScaleType::kScaleUp;
            _scale_factor = get_scale_factor<DestPrimitiveType>(dst_scale - src_scale);
        } else if (src_scale > dst_scale) {
            _scale_type = DecimalScaleType::kScaleDown;
            _scale_factor = get_scale_factor<DestPrimitiveType>(src_scale - dst_scale);
        }
        _type_length = type_length;
    }

    template <int BINSZ, DecimalScaleType scale_type, typename T, bool has_null>
    void t_convert(size_t size, uint8_t* dst_null_data, uint8_t* src_null_data, DecimalType* dst_data,
                   const uint8* src_data) {
        if constexpr (!has_null) {
            memset(dst_null_data, 0x0, size);
        } else {
            memcpy(dst_null_data, src_null_data, size);
        }

        for (size_t i = 0; i < size; i++) {
            if constexpr (has_null) {
                if (dst_null_data[i]) continue;
            }
            // When Decimal in parquet is stored in byte arrays, binary and fixed,
            // the unscaled number must be encoded as two's complement using big-endian byte order.

            DestPrimitiveType unscale = 0;
            T value = 0;
            static_assert(BINSZ <= sizeof(value));

            // NOTE(yan): since fixed length binary data is contiguous, with condition check (i+8) < size
            // we can assure that there is no illegal memory access
            // UPDATE: bytes are allocated by `RawVectorPad16`, so there will be extra bytes at tail.

            // mempcy 8 bytes to compiler, it's instruction to move 8 bytes from memory to register
            // and follow actions are all in-register instructions.
            memcpy(reinterpret_cast<char*>(&value), src_data, sizeof(value));
            value = BitUtil::big_endian_to_host(value);
            value = value >> ((sizeof(value) - BINSZ) * 8);
            unscale = value;

            src_data += BINSZ;
            // hardware branch predicator works well here.
            if constexpr (scale_type == DecimalScaleType::kScaleUp) {
                unscale *= _scale_factor;
            }
            if constexpr (scale_type == DecimalScaleType::kScaleDown) {
                unscale /= _scale_factor;
            }
            dst_data[i] = DecimalType(unscale);
        }
    }

    Status convert(const Column* src, Column* dst) override {
        auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
        // hive only support null column
        // TODO: support not null
        auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
        dst_nullable_column->resize_uninitialized(src_nullable_column->size());

        auto* src_column = ColumnHelper::as_raw_column<BinaryColumn>(src_nullable_column->data_column());
        auto* dst_column = ColumnHelper::as_raw_column<ColumnType>(dst_nullable_column->data_column_raw_ptr());

        auto src_data = src_column->get_immutable_bytes();
        auto& dst_data = dst_column->get_data();
        auto& src_null_data = src_nullable_column->null_column()->get_data();
        auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

        size_t size = src_column->size();
        if (_type_length > sizeof(DestPrimitiveType)) {
            memset(dst_null_data.data(), 0x1, size);
            dst_nullable_column->set_has_null(true);
            return Status::OK();
        }

        bool has_null = src_nullable_column->has_null();

        // For calling `src_data.get_bytes().data()` , we don't need to call `build_slices` underneath.
        // And notice bytes are allocated by `RawVectorPad16`, there will be extra 16 bytes.
#define M(SZ, K, T)                                                                                            \
    case SZ:                                                                                                   \
        if (has_null) {                                                                                        \
            t_convert<SZ, K, T, true>(size, dst_null_data.data(), const_cast<uint8_t*>(src_null_data.data()),  \
                                      dst_data.data(), src_data.data());                                       \
        } else {                                                                                               \
            t_convert<SZ, K, T, false>(size, dst_null_data.data(), const_cast<uint8_t*>(src_null_data.data()), \
                                       dst_data.data(), src_data.data());                                      \
        }                                                                                                      \
        break;

#define MX(T)          \
    M(1, T, int64_t)   \
    M(2, T, int64_t)   \
    M(3, T, int64_t)   \
    M(4, T, int64_t)   \
    M(5, T, int64_t)   \
    M(6, T, int64_t)   \
    M(7, T, int64_t)   \
    M(8, T, int64_t)   \
    M(9, T, int128_t)  \
    M(10, T, int128_t) \
    M(11, T, int128_t) M(12, T, int128_t) M(13, T, int128_t) M(14, T, int128_t) M(15, T, int128_t) M(16, T, int128_t)

        if (_scale_type == DecimalScaleType::kScaleUp) {
            switch (_type_length) {
                MX(DecimalScaleType::kScaleUp);
            default:
                __builtin_unreachable();
            }
        } else if (_scale_type == DecimalScaleType::kScaleDown) {
            switch (_type_length) {
                MX(DecimalScaleType::kScaleDown);
            default:
                __builtin_unreachable();
            }
        } else {
            switch (_type_length) {
                MX(DecimalScaleType::kNoScale);
            default:
                __builtin_unreachable();
            }
        }
        dst_nullable_column->set_has_null(has_null);
        return Status::OK();
    }

private:
    DecimalScaleType _scale_type = DecimalScaleType::kNoScale;
    DestPrimitiveType _scale_factor = 1;
    int32_t _type_length = 0;
};

// This class is to convert *variable length* binary (parquet BYTE_ARRAY) to decimal.
// Unlike FIXED_LEN_BYTE_ARRAY, each value may have its own length, so values are
// located through the binary column's offsets instead of a fixed stride.
template <LogicalType DestType>
class VarBinaryToDecimalConverter final : public ColumnConverter {
public:
    using DecimalType = typename RunTimeTypeTraits<DestType>::CppType;
    using ColumnType = typename RunTimeTypeTraits<DestType>::ColumnType;
    using DestPrimitiveType = typename RunTimeTypeTraits<TYPE_DECIMAL128>::CppType;
    VarBinaryToDecimalConverter(int32_t src_scale, int32_t dst_scale) {
        if (src_scale < dst_scale) {
            _scale_type = DecimalScaleType::kScaleUp;
            _scale_factor = get_scale_factor<DestPrimitiveType>(dst_scale - src_scale);
        } else if (src_scale > dst_scale) {
            _scale_type = DecimalScaleType::kScaleDown;
            // get_scale_factor() saturates at 10^38. Every 128-bit value is below 10^39, so a larger
            // reduction truncates any value to zero.
            _scale_down_to_zero = src_scale - dst_scale > decimal_precision_limit<DestPrimitiveType>;
            if (!_scale_down_to_zero) {
                _scale_factor = get_scale_factor<DestPrimitiveType>(src_scale - dst_scale);
            }
        }
    }

    // Decodes a big-endian two's complement unscaled value of any length. An empty value is zero.
    // Returns false if the value does not fit into 128 bits.
    static bool decode_unscaled(const Slice& value, DestPrimitiveType* unscaled) {
        const auto* data = reinterpret_cast<const uint8_t*>(value.data);
        size_t len = value.size;
        if (len == 0) {
            *unscaled = 0;
            return true;
        }
        const bool negative = (data[0] & 0x80) != 0;
        // Leading bytes that only repeat the sign carry no value, so a value longer than 16 bytes
        // still fits as long as every byte above the lowest 16 is sign extension.
        if (len > sizeof(DestPrimitiveType)) {
            const uint8_t sign_byte = negative ? 0xFF : 0x00;
            const size_t extra = len - sizeof(DestPrimitiveType);
            for (size_t i = 0; i < extra; i++) {
                if (data[i] != sign_byte) {
                    return false;
                }
            }
            if (((data[extra] & 0x80) != 0) != negative) {
                return false;
            }
            data += extra;
            len = sizeof(DestPrimitiveType);
        }
        uint128_t bits = 0;
        for (size_t i = 0; i < len; i++) {
            bits = (bits << 8) | data[i];
        }
        if (negative && len < sizeof(DestPrimitiveType)) {
            bits |= ~uint128_t(0) << (len * 8);
        }
        *unscaled = static_cast<DestPrimitiveType>(bits);
        return true;
    }

    template <DecimalScaleType scale_type, bool has_null>
    void t_convert(size_t size, uint8_t* dst_null_data, const uint8_t* src_null_data, DecimalType* dst_data,
                   const BinaryColumn* src_column) {
        for (size_t i = 0; i < size; i++) {
            if constexpr (has_null) {
                if (src_null_data[i]) {
                    dst_null_data[i] = 1;
                    continue;
                }
            }
            DestPrimitiveType unscale = 0;
            if (!decode_unscaled(src_column->get_slice(i), &unscale)) {
                // Same as FIXED_LEN_BYTE_ARRAY wider than 16 bytes: a value that does not fit is null.
                dst_null_data[i] = 1;
                continue;
            }
            dst_null_data[i] = 0;
            if constexpr (scale_type == DecimalScaleType::kScaleUp) {
                unscale *= _scale_factor;
            }
            if constexpr (scale_type == DecimalScaleType::kScaleDown) {
                unscale = _scale_down_to_zero ? 0 : unscale / _scale_factor;
            }
            dst_data[i] = DecimalType(unscale);
        }
    }

    template <DecimalScaleType scale_type>
    void t_convert(size_t size, bool has_null, uint8_t* dst_null_data, const uint8_t* src_null_data,
                   DecimalType* dst_data, const BinaryColumn* src_column) {
        if (has_null) {
            t_convert<scale_type, true>(size, dst_null_data, src_null_data, dst_data, src_column);
        } else {
            t_convert<scale_type, false>(size, dst_null_data, src_null_data, dst_data, src_column);
        }
    }

    Status convert(const Column* src, Column* dst) override {
        auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
        // hive only support null column
        // TODO: support not null
        auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
        dst_nullable_column->resize_uninitialized(src_nullable_column->size());

        auto* src_column = ColumnHelper::as_raw_column<BinaryColumn>(src_nullable_column->data_column());
        auto* dst_column = ColumnHelper::as_raw_column<ColumnType>(dst_nullable_column->data_column_raw_ptr());

        auto* dst_data = dst_column->get_data().data();
        const auto* src_null_data = src_nullable_column->null_column()->get_data().data();
        auto* dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data().data();

        size_t size = src_column->size();
        bool has_null = src_nullable_column->has_null();

        switch (_scale_type) {
        case DecimalScaleType::kScaleUp:
            t_convert<DecimalScaleType::kScaleUp>(size, has_null, dst_null_data, src_null_data, dst_data, src_column);
            break;
        case DecimalScaleType::kScaleDown:
            t_convert<DecimalScaleType::kScaleDown>(size, has_null, dst_null_data, src_null_data, dst_data, src_column);
            break;
        default:
            t_convert<DecimalScaleType::kNoScale>(size, has_null, dst_null_data, src_null_data, dst_data, src_column);
            break;
        }

        // A value that does not fit is converted to null, so has_null is recomputed.
        dst_nullable_column->update_has_null();
        return Status::OK();
    }

private:
    DecimalScaleType _scale_type = DecimalScaleType::kNoScale;
    DestPrimitiveType _scale_factor = 1;
    bool _scale_down_to_zero = false;
};

// UUID is stored as 16 raw bytes; the canonical string form is 36 characters:
// xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
static constexpr int kUUIDByteLength = 16;
static constexpr int kUUIDStringLength = 36;

Status FixedLenByteArrayToUUIDConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable = ColumnHelper::as_raw_column<NullableColumn>(src);
    auto* dst_nullable = down_cast<NullableColumn*>(dst);
    auto* src_col = ColumnHelper::as_raw_column<BinaryColumn>(src_nullable->data_column());
    auto* dst_col = ColumnHelper::as_raw_column<BinaryColumn>(dst_nullable->data_column_raw_ptr());

    const auto& src_null = src_nullable->null_column()->get_data();
    auto& dst_null = dst_nullable->null_column_raw_ptr()->get_data();

    size_t n = src_col->size();
    dst_null.resize(n);
    memcpy(dst_null.data(), src_null.data(), n);

    static constexpr char HEX[] = "0123456789abcdef";
    char buf[kUUIDStringLength];

    for (size_t i = 0; i < n; i++) {
        if (src_null[i]) {
            dst_col->append_default();
            continue;
        }
        Slice s = src_col->get_slice(i);
        if (UNLIKELY(s.size != kUUIDByteLength)) {
            return Status::Corruption(strings::Substitute(
                    "parquet UUID column has unexpected byte length $0, expected $1", s.size, kUUIDByteLength));
        }
        const auto* bytes = reinterpret_cast<const uint8_t*>(s.data);
        int pos = 0;
        for (int j = 0; j < 4; j++) {
            buf[pos++] = HEX[bytes[j] >> 4];
            buf[pos++] = HEX[bytes[j] & 0xf];
        }
        buf[pos++] = '-';
        for (int j = 4; j < 6; j++) {
            buf[pos++] = HEX[bytes[j] >> 4];
            buf[pos++] = HEX[bytes[j] & 0xf];
        }
        buf[pos++] = '-';
        for (int j = 6; j < 8; j++) {
            buf[pos++] = HEX[bytes[j] >> 4];
            buf[pos++] = HEX[bytes[j] & 0xf];
        }
        buf[pos++] = '-';
        for (int j = 8; j < 10; j++) {
            buf[pos++] = HEX[bytes[j] >> 4];
            buf[pos++] = HEX[bytes[j] & 0xf];
        }
        buf[pos++] = '-';
        for (int j = 10; j < kUUIDByteLength; j++) {
            buf[pos++] = HEX[bytes[j] >> 4];
            buf[pos++] = HEX[bytes[j] & 0xf];
        }
        dst_col->append(Slice(buf, kUUIDStringLength));
    }
    dst_nullable->set_has_null(src_nullable->has_null());
    return Status::OK();
}

template <typename DestType>
static std::unique_ptr<ColumnConverter> make_int32_numeric_converter(bool src_unsigned) {
    if (src_unsigned) {
        return std::make_unique<NumericToNumericConverter<int32_t, DestType, true>>();
    }
    return std::make_unique<NumericToNumericConverter<int32_t, DestType, false>>();
}

template <LogicalType DestType>
static std::unique_ptr<ColumnConverter> make_int32_decimal_converter(bool src_unsigned, int32_t src_scale,
                                                                     int32_t dst_scale) {
    if (src_unsigned) {
        return std::make_unique<PrimitiveToDecimalConverter<int32_t, DestType, true>>(src_scale, dst_scale);
    }
    return std::make_unique<PrimitiveToDecimalConverter<int32_t, DestType, false>>(src_scale, dst_scale);
}

class BinaryToGeoConverter final : public ColumnConverter {
public:
    Status convert(const Column* src, Column* dst) override;
};

Status ColumnConverterFactory::create_converter(const ParquetField& field, const TypeDescriptor& typeDescriptor,
                                                const std::string& timezone,
                                                std::unique_ptr<ColumnConverter>* converter) {
    LogicalType col_type = typeDescriptor.type;
    bool need_convert = false;
    tparquet::Type::type parquet_type = field.physical_type;
    const auto& schema_element = field.schema_element;

    // the reason why there is down conversion of integer type is
    // assume we create a hive column called `col0` whose type is `tinyint`
    // but when we insert value into `col0`, the physical type in parquet file is actually `INT32`
    // so when we read `col0` from parquet file, we have to do a type conversion from int32_t to int8_t.
    switch (parquet_type) {
    case tparquet::Type::type::BOOLEAN: {
        if (col_type != LogicalType::TYPE_BOOLEAN) {
            need_convert = true;
        }
        break;
    }
    case tparquet::Type::type::INT32: {
        const bool src_unsigned = is_unsigned_integer(schema_element);
        if (col_type != LogicalType::TYPE_INT) {
            need_convert = true;
        }
        switch (col_type) {
        case LogicalType::TYPE_TINYINT:
            *converter = make_int32_numeric_converter<int8_t>(src_unsigned);
            break;
        case LogicalType::TYPE_SMALLINT:
            *converter = make_int32_numeric_converter<int16_t>(src_unsigned);
            break;
        case LogicalType::TYPE_BIGINT:
            *converter = make_int32_numeric_converter<int64_t>(src_unsigned);
            break;
        case LogicalType::TYPE_DOUBLE:
            *converter = make_int32_numeric_converter<double>(src_unsigned);
            break;
        case LogicalType::TYPE_TIME:
            *converter = std::make_unique<Int32ToTimeConverter>();
            break;
        case LogicalType::TYPE_DATE:
            *converter = std::make_unique<Int32ToDateConverter>();
            break;
        case LogicalType::TYPE_DATETIME:
            *converter = std::make_unique<Int32ToDateTimeConverter>();
            break;
            // when decimal precision is greater than 27, precision may be lost in the following
            // process. However to handle most enviroment, we also make progress other than
            // rejection
        case LogicalType::TYPE_DECIMALV2:
            // All DecimalV2 use scale 9 as scale
            *converter = make_int32_decimal_converter<TYPE_DECIMALV2>(src_unsigned, field.scale, 9);
            break;
        case LogicalType::TYPE_DECIMAL32:
            *converter = make_int32_decimal_converter<TYPE_DECIMAL32>(src_unsigned, field.scale, typeDescriptor.scale);
            break;
        case LogicalType::TYPE_DECIMAL64:
            *converter = make_int32_decimal_converter<TYPE_DECIMAL64>(src_unsigned, field.scale, typeDescriptor.scale);
            break;
        case LogicalType::TYPE_DECIMAL128:
            *converter = make_int32_decimal_converter<TYPE_DECIMAL128>(src_unsigned, field.scale, typeDescriptor.scale);
            break;
        default:
            break;
        }
        break;
    }
    case tparquet::Type::type::INT64: {
        if (col_type != LogicalType::TYPE_BIGINT) {
            need_convert = true;
        }
        switch (col_type) {
        case LogicalType::TYPE_TINYINT:
            *converter = std::make_unique<NumericToNumericConverter<int64_t, int8_t>>();
            break;
        case LogicalType::TYPE_SMALLINT:
            *converter = std::make_unique<NumericToNumericConverter<int64_t, int16_t>>();
            break;
        case LogicalType::TYPE_INT:
            *converter = std::make_unique<NumericToNumericConverter<int64_t, int32_t>>();
            break;
            // when decimal precision is greater than 27, precision may be lost in the following
            // process. However to handle most enviroment, we also make progress other than
            // rejection
        case LogicalType::TYPE_DECIMALV2:
            // All DecimalV2 use scale 9 as scale
            *converter = std::make_unique<PrimitiveToDecimalConverter<int64_t, TYPE_DECIMALV2>>(field.scale, 9);
            break;
        case LogicalType::TYPE_DECIMAL32:
            *converter = std::make_unique<PrimitiveToDecimalConverter<int64_t, TYPE_DECIMAL32>>(field.scale,
                                                                                                typeDescriptor.scale);
            break;
        case LogicalType::TYPE_DECIMAL64:
            *converter = std::make_unique<PrimitiveToDecimalConverter<int64_t, TYPE_DECIMAL64>>(field.scale,
                                                                                                typeDescriptor.scale);
            break;
        case LogicalType::TYPE_DECIMAL128:
            *converter = std::make_unique<PrimitiveToDecimalConverter<int64_t, TYPE_DECIMAL128>>(field.scale,
                                                                                                 typeDescriptor.scale);
            break;

        case LogicalType::TYPE_DATETIME: {
            auto _converter = std::make_unique<Int64ToDateTimeConverter>();
            RETURN_IF_ERROR(_converter->init(timezone, schema_element));
            *converter = std::move(_converter);
            break;
        }
        case LogicalType::TYPE_TIME: {
            auto _converter = std::make_unique<Int64ToTimeConverter>();
            *converter = std::move(_converter);
            break;
        }
        default:
            break;
        }
        break;
    }
    case tparquet::Type::type::BYTE_ARRAY: {
        if (col_type != LogicalType::TYPE_VARCHAR && col_type != LogicalType::TYPE_CHAR &&
            col_type != LogicalType::TYPE_VARBINARY) {
            need_convert = true;
        }
        switch (col_type) {
        case LogicalType::TYPE_DECIMALV2:
            // All DecimalV2 use scale 9 as scale
            *converter = std::make_unique<VarBinaryToDecimalConverter<TYPE_DECIMALV2>>(field.scale, 9);
            break;
        case LogicalType::TYPE_DECIMAL32:
            *converter =
                    std::make_unique<VarBinaryToDecimalConverter<TYPE_DECIMAL32>>(field.scale, typeDescriptor.scale);
            break;
        case LogicalType::TYPE_DECIMAL64:
            *converter =
                    std::make_unique<VarBinaryToDecimalConverter<TYPE_DECIMAL64>>(field.scale, typeDescriptor.scale);
            break;
        case LogicalType::TYPE_DECIMAL128:
            *converter =
                    std::make_unique<VarBinaryToDecimalConverter<TYPE_DECIMAL128>>(field.scale, typeDescriptor.scale);
            break;
        case LogicalType::TYPE_GEOGRAPHY:
        case LogicalType::TYPE_GEOMETRY:
            *converter = std::make_unique<BinaryToGeoConverter>();
            break;
        default:
            break;
        }
        break;
    }
    case tparquet::Type::type::FIXED_LEN_BYTE_ARRAY: {
        int32_t type_length = field.type_length;
        bool is_uuid = schema_element.__isset.logicalType && schema_element.logicalType.__isset.UUID;
        if (col_type != LogicalType::TYPE_VARCHAR && col_type != LogicalType::TYPE_CHAR &&
            col_type != LogicalType::TYPE_VARBINARY) {
            need_convert = true;
        }
        switch (col_type) {
        case LogicalType::TYPE_DECIMALV2:
            // All DecimalV2 use scale 9 as scale
            *converter = std::make_unique<BinaryToDecimalConverter<TYPE_DECIMALV2>>(field.scale, 9, type_length);
            break;
        case LogicalType::TYPE_DECIMAL32:
            *converter = std::make_unique<BinaryToDecimalConverter<TYPE_DECIMAL32>>(field.scale, typeDescriptor.scale,
                                                                                    type_length);
            break;
        case LogicalType::TYPE_DECIMAL64:
            *converter = std::make_unique<BinaryToDecimalConverter<TYPE_DECIMAL64>>(field.scale, typeDescriptor.scale,
                                                                                    type_length);
            break;
        case LogicalType::TYPE_DECIMAL128:
            *converter = std::make_unique<BinaryToDecimalConverter<TYPE_DECIMAL128>>(field.scale, typeDescriptor.scale,
                                                                                     type_length);
            break;
        case LogicalType::TYPE_VARCHAR:
        case LogicalType::TYPE_CHAR:
            if (is_uuid) {
                need_convert = true;
                *converter = std::make_unique<FixedLenByteArrayToUUIDConverter>();
            }
            break;
        default:
            break;
        }
        break;
    }
    case tparquet::Type::type::INT96: {
        need_convert = true;
        if (col_type == LogicalType::TYPE_DATETIME) {
            auto _converter = std::make_unique<Int96ToDateTimeConverter>();
            RETURN_IF_ERROR(_converter->init(timezone, typeDescriptor.datetime_is_ntz));
            *converter = std::move(_converter);
        }
        break;
    }
    case tparquet::Type::FLOAT: {
        if (col_type != LogicalType::TYPE_FLOAT) {
            need_convert = true;
        }
        if (col_type == LogicalType::TYPE_DOUBLE) {
            auto _converter = std::make_unique<NumericToNumericConverter<float, double>>();
            *converter = std::move(_converter);
            break;
        }
        break;
    }
    case tparquet::Type::DOUBLE: {
        if (col_type != LogicalType::TYPE_DOUBLE) {
            need_convert = true;
        }
        break;
    }
    default:
        need_convert = true;
        break;
    }

    if (need_convert && *converter == nullptr) {
        return Status::NotSupported(strings::Substitute(
                "parquet column reader: not supported convert from parquet `$0` to `$1`, field=$2",
                ::tparquet::to_string(parquet_type), type_to_string(col_type), field.debug_string()));
    }

    if (!need_convert) {
        *converter = std::make_unique<ColumnConverter>();
    }
    (*converter)->init_info(need_convert, parquet_type);
    return Status::OK();
}

MutableColumnPtr ColumnConverter::create_src_column() {
    MutableColumnPtr data_column = nullptr;
    switch (parquet_type) {
    case tparquet::Type::type::BOOLEAN:
        data_column = FixedLengthColumn<uint8_t>::create();
        break;
    case tparquet::Type::type::INT32:
        data_column = FixedLengthColumn<PhysicalTypeTraits<tparquet::Type::INT32>::CppType>::create();
        break;
    case tparquet::Type::type::INT64:
        data_column = FixedLengthColumn<PhysicalTypeTraits<tparquet::Type::INT64>::CppType>::create();
        break;
    case tparquet::Type::type::INT96:
        data_column = FixedLengthColumn<PhysicalTypeTraits<tparquet::Type::INT96>::CppType>::create();
        break;
    case tparquet::Type::type::FLOAT:
        data_column = FixedLengthColumn<PhysicalTypeTraits<tparquet::Type::FLOAT>::CppType>::create();
        break;
    case tparquet::Type::type::DOUBLE:
        data_column = FixedLengthColumn<PhysicalTypeTraits<tparquet::Type::DOUBLE>::CppType>::create();
        break;
    case tparquet::Type::type::BYTE_ARRAY:
    case tparquet::Type::type::FIXED_LEN_BYTE_ARRAY:
        data_column = BinaryColumn::create();
        break;
    }
    return NullableColumn::create(std::move(data_column), NullColumn::create());
}

// The index of the first non-null value outside [lo, hi], or -1. The first pass has no branch and vectorizes, so
// a batch whose values are all in range costs one compare per value.
template <typename T>
static int64_t first_out_of_range(const T* values, const uint8_t* nulls, size_t size, int64_t lo, int64_t hi) {
    uint8_t any = 0;
    for (size_t i = 0; i < size; i++) {
        any |= static_cast<uint8_t>(nulls[i] == 0) &
               (static_cast<uint8_t>(values[i] < lo) | static_cast<uint8_t>(values[i] > hi));
    }
    if (LIKELY(!any)) {
        return -1;
    }
    for (size_t i = 0; i < size; i++) {
        if (nulls[i] == 0 && (values[i] < lo || values[i] > hi)) {
            return static_cast<int64_t>(i);
        }
    }
    return -1;
}

Status parquet::Int32ToDateConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
    // hive only support null column
    // TODO: support not null
    auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
    dst_nullable_column->resize_uninitialized(src_nullable_column->size());

    auto* src_column = ColumnHelper::as_raw_column<FixedLengthColumn<int32_t>>(src_nullable_column->data_column());
    auto* dst_column = ColumnHelper::as_raw_column<DateColumn>(dst_nullable_column->data_column_raw_ptr());

    auto& src_data = src_column->get_data();
    auto& dst_data = dst_column->get_data();
    auto& src_null_data = src_nullable_column->null_column()->get_data();
    auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

    size_t size = dst_null_data.size();
    memcpy(dst_null_data.data(), src_null_data.data(), size);
    // DateValue's storage is a single int32_t (_julian), so we can stride through
    // dst_data as raw int32 and add the epoch with SIMD.
    const int32_t* src_ptr = src_data.data();
    int32_t* dst_ptr = reinterpret_cast<int32_t*>(dst_data.data());
    const int32_t epoch = date::UNIX_EPOCH_JULIAN;
    // Compiler auto-vectorises the broadcast-add.
    for (size_t i = 0; i < size; i++) {
        dst_ptr[i] = src_ptr[i] + epoch;
    }
    if (int64_t i = first_out_of_range(src_ptr, src_null_data.data(), size, DATE_MIN_EPOCH_DAYS, DATE_MAX_EPOCH_DAYS);
        UNLIKELY(i >= 0)) {
        return date_out_of_range_error(src_ptr[i], false);
    }
    dst_nullable_column->set_has_null(src_nullable_column->has_null());
    return Status::OK();
}

Status Int32ToTimeConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
    // hive only support null column
    // TODO: support not null
    auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
    dst_nullable_column->resize_uninitialized(src_nullable_column->size());

    auto* src_column = ColumnHelper::as_raw_column<FixedLengthColumn<int32_t>>(src_nullable_column->data_column());
    auto* dst_column = ColumnHelper::as_raw_column<DoubleColumn>(dst_nullable_column->data_column_raw_ptr());

    auto& src_data = src_column->get_data();
    auto& dst_data = dst_column->get_data();
    auto& src_null_data = src_nullable_column->null_column()->get_data();
    auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

    size_t size = dst_null_data.size();

    for (size_t i = 0; i < size; i++) {
        dst_null_data[i] = src_null_data[i];
        if (!src_null_data[i]) {
            dst_data.data()[i] = src_data.data()[i] / 1000;
        }
    }
    dst_nullable_column->set_has_null(src_nullable_column->has_null());
    return Status::OK();
}

Status parquet::Int32ToDateTimeConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
    // hive only support null column
    // TODO: support not null
    auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
    dst_nullable_column->resize_uninitialized(src_nullable_column->size());

    auto* src_column = ColumnHelper::as_raw_column<FixedLengthColumn<int32_t>>(src_nullable_column->data_column());
    auto* dst_column = ColumnHelper::as_raw_column<TimestampColumn>(dst_nullable_column->data_column_raw_ptr());

    auto& src_data = src_column->get_data();
    auto& dst_data = dst_column->get_data();
    auto& src_null_data = src_nullable_column->null_column()->get_data();
    auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

    size_t size = dst_null_data.size();
    memcpy(dst_null_data.data(), src_null_data.data(), size);
    // from_unix_second(day * SECS_PER_DAY) divides the seconds back into a Julian day with no remainder
    // (UNIX_EPOCH_SECONDS is UNIX_EPOCH_JULIAN whole days), so build the midnight timestamp from the day
    // directly. Null rows hold arbitrary bytes, so they convert day 0 instead (the value is unused); the
    // loop has no division or branch and vectorizes.
    for (size_t i = 0; i < size; i++) {
        int64_t day = src_null_data[i] ? 0 : src_data[i];
        dst_data[i].set_timestamp(timestamp::from_julian_and_time(day + date::UNIX_EPOCH_JULIAN, 0));
    }
    if (int64_t i = first_out_of_range(src_data.data(), src_null_data.data(), size, DATE_MIN_EPOCH_DAYS,
                                       DATE_MAX_EPOCH_DAYS);
        UNLIKELY(i >= 0)) {
        return date_out_of_range_error(src_data[i], true);
    }
    dst_nullable_column->set_has_null(src_nullable_column->has_null());
    return Status::OK();
}

Status Int96ToDateTimeConverter::init(const std::string& timezone, bool as_timestamp_ntz) {
    _as_timestamp_ntz = as_timestamp_ntz;
    _timezone = timezone;
    if (!TimezoneUtils::find_cctz_time_zone(timezone, _ctz)) {
        return Status::InternalError(strings::Substitute("can not find cctz time zone $0", timezone));
    }
    const auto tp = std::chrono::system_clock::now();
    const cctz::time_zone::absolute_lookup al = _ctz.lookup(tp);
    _offset = al.offset;
    return Status::OK();
}

Status Int96ToDateTimeConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
    // hive only support null column
    // TODO: support not null
    auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
    dst_nullable_column->resize_uninitialized(src_nullable_column->size());

    auto* src_column = ColumnHelper::as_raw_column<FixedLengthColumn<int96_t>>(src_nullable_column->data_column());
    auto* dst_column = down_cast<TimestampColumn*>(dst_nullable_column->data_column_raw_ptr());

    auto& src_data = src_column->get_data();
    auto& dst_data = dst_column->get_data();
    auto& src_null_data = src_nullable_column->null_column()->get_data();
    auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

    size_t size = dst_null_data.size();

    // The offset of a value is the one in force at 00:00 UTC of its day.
    auto day_seconds = [](Timestamp timestamp) -> int64_t {
        return (static_cast<int64_t>(timestamp::to_julian(timestamp)) - date::UNIX_EPOCH_JULIAN) * SECS_PER_DAY;
    };
    auto to_timestamp = [&](size_t i) -> Timestamp {
        // Arrow may encode pre-epoch INT96 with negative nanoseconds of day. Normalize
        // the day and its remainder before packing, including sub-microsecond values.
        constexpr int64_t nanos_per_day = SECS_PER_DAY * NANOSECS_PER_SEC;
        int64_t nanos = static_cast<int64_t>(src_data[i].lo);
        int64_t julian = static_cast<int64_t>(src_data[i].hi) + nanos / nanos_per_day;
        nanos %= nanos_per_day;
        if (nanos < 0) {
            --julian;
            nanos += nanos_per_day;
        }
        return timestamp::from_julian_and_time(static_cast<JulianDate>(julian), nanos / NANOSECS_PER_USEC);
    };
    int64_t fixed_offset = _offset;
    const int64_t* offsets = nullptr;
    auto fill_dst_fn = [&]<bool FAST_TZ>() {
        for (size_t i = 0; i < size; i++) {
            dst_null_data[i] = src_null_data[i];
            if (!src_null_data[i]) {
                Timestamp timestamp = to_timestamp(i);
                if (_as_timestamp_ntz) {
                    // Paimon TIMESTAMP (NTZ): the INT96 stores the wall clock, so keep it as-is
                    // instead of shifting by the session timezone the way Hive/Spark INT96 needs.
                    dst_data[i].set_timestamp(timestamp);
                    continue;
                }
                int64_t offset = FAST_TZ ? fixed_offset : offsets[i];
                dst_data[i].set_timestamp(timestamp::add<TimeUnit::SECOND>(timestamp, offset));
            }
        }
    };
    // a TIMESTAMP (NTZ) keeps its wall clock, so no offset is needed
    if (_as_timestamp_ntz) {
        fill_dst_fn.operator()<true>();
    } else {
        // One offset for the whole batch when its days lie within one offset window, else one per value.
        int64_t lo = std::numeric_limits<int64_t>::max();
        int64_t hi = std::numeric_limits<int64_t>::min();
        _seconds.resize(size);
        for (size_t i = 0; i < size; i++) {
            if (!src_null_data[i]) {
                _seconds[i] = day_seconds(to_timestamp(i));
                lo = std::min(lo, _seconds[i]);
                hi = std::max(hi, _seconds[i]);
            }
        }
        if (lo > hi || _offset_cache.uniform_offset_for_unix(lo, hi, _ctz, &fixed_offset)) {
            fill_dst_fn.operator()<true>();
        } else {
            _offsets.resize(size);
            _offset_cache.offsets_for_unix(_seconds.data(), src_null_data.data(), size, _ctz, _offsets.data());
            offsets = _offsets.data();
            fill_dst_fn.operator()<false>();
        }
    }
    // Fail on a value outside the years 0000-9999, with the offset it was converted with. A day at least one day
    // inside the range, with a normalized time of day, is in range at any offset (all are under a day), so only a
    // batch with another value needs the exact check.
    constexpr int64_t first_safe_day = date::UNIX_EPOCH_JULIAN + DATE_MIN_EPOCH_DAYS + 1;
    constexpr int64_t last_safe_day = date::UNIX_EPOCH_JULIAN + DATE_MAX_EPOCH_DAYS - 1;
    constexpr uint64_t nanos_per_day = SECS_PER_DAY * NANOSECS_PER_SEC;
    uint8_t maybe_out_of_range = 0;
    for (size_t i = 0; i < size; i++) {
        int64_t day = src_data[i].hi;
        maybe_out_of_range |= static_cast<uint8_t>(src_null_data[i] == 0) &
                              (static_cast<uint8_t>(day < first_safe_day) | static_cast<uint8_t>(day > last_safe_day) |
                               static_cast<uint8_t>(src_data[i].lo >= nanos_per_day));
    }
    if (UNLIKELY(maybe_out_of_range)) {
        for (size_t i = 0; i < size; i++) {
            if (src_null_data[i]) {
                continue;
            }
            // normalized as to_timestamp() does
            constexpr int64_t day_nanos = SECS_PER_DAY * NANOSECS_PER_SEC;
            int64_t nanos = static_cast<int64_t>(src_data[i].lo);
            int64_t julian = static_cast<int64_t>(src_data[i].hi) + nanos / day_nanos;
            nanos %= day_nanos;
            if (nanos < 0) {
                --julian;
                nanos += day_nanos;
            }
            int64_t seconds = (julian - date::UNIX_EPOCH_JULIAN) * SECS_PER_DAY + nanos / NANOSECS_PER_SEC;
            int64_t offset = _as_timestamp_ntz ? 0 : (offsets != nullptr ? offsets[i] : fixed_offset);
            if (UNLIKELY(datetime_out_of_range(seconds + offset))) {
                return datetime_out_of_range_error(seconds, !_as_timestamp_ntz, _timezone);
            }
        }
    }
    dst_nullable_column->set_has_null(src_nullable_column->has_null());
    return Status::OK();
}

Status Int64ToDateTimeConverter::init(const std::string& timezone, const tparquet::SchemaElement& schema_element) {
    DCHECK_EQ(schema_element.type, tparquet::Type::INT64);
    _timezone = timezone;
    if (schema_element.__isset.logicalType) {
        if (!schema_element.logicalType.__isset.TIMESTAMP) {
            std::stringstream ss;
            schema_element.logicalType.printTo(ss);
            return Status::InternalError(
                    strings::Substitute("expect parquet logical type is TIMESTAMP, actual is $0", ss.str()));
        }

        _is_adjusted_to_utc = schema_element.logicalType.TIMESTAMP.isAdjustedToUTC;

        const auto& time_unit = schema_element.logicalType.TIMESTAMP.unit;

        if (time_unit.__isset.MILLIS) {
            _second_mask = 1000;
        } else if (time_unit.__isset.MICROS) {
            _second_mask = 1000000;
        } else if (time_unit.__isset.NANOS) {
            _second_mask = 1000000000;
        } else {
            std::stringstream ss;
            time_unit.printTo(ss);
            return Status::InternalError(strings::Substitute("unexpected time unit $0", ss.str()));
        }
    } else if (schema_element.__isset.converted_type) {
        _is_adjusted_to_utc = true;

        const auto& converted_type = schema_element.converted_type;
        if (converted_type == tparquet::ConvertedType::TIMESTAMP_MILLIS) {
            _second_mask = 1000;
        } else if (converted_type == tparquet::ConvertedType::TIMESTAMP_MICROS) {
            _second_mask = 1000000;
        } else {
            return Status::InternalError(
                    strings::Substitute("unexpected converted type $0", tparquet::to_string(converted_type)));
        }
    } else {
        return Status::InternalError(strings::Substitute("can not convert parquet type $0 to date time",
                                                         tparquet::to_string(schema_element.type)));
    }

    if (_is_adjusted_to_utc) {
        if (!TimezoneUtils::find_cctz_time_zone(timezone, _ctz)) {
            return Status::InternalError(strings::Substitute("can not find cctz time zone $0", timezone));
        }
        const auto tp = std::chrono::system_clock::now();
        const cctz::time_zone::absolute_lookup al = _ctz.lookup(tp);
        _offset = al.offset;
    }

    return Status::OK();
}

Status Int64ToDateTimeConverter::convert_min_max(const Column* min_src, const Column* max_src, Column* min_dst,
                                                 Column* max_dst) {
    RETURN_IF_ERROR(convert(min_src, min_dst));
    RETURN_IF_ERROR(convert(max_src, max_dst));
    // A fixed offset (or none) keeps the order; offsets at each instant do not across a backward shift, so widen
    // each pair by the least and greatest offsets in force between its bounds.
    if (!_is_adjusted_to_utc) {
        return Status::OK();
    }
    const auto* min_nullable = ColumnHelper::as_raw_column<NullableColumn>(min_src);
    const auto* max_nullable = ColumnHelper::as_raw_column<NullableColumn>(max_src);
    const auto& min_ticks =
            ColumnHelper::as_raw_column<FixedLengthColumn<int64_t>>(min_nullable->data_column())->get_data();
    const auto& max_ticks =
            ColumnHelper::as_raw_column<FixedLengthColumn<int64_t>>(max_nullable->data_column())->get_data();
    auto& min_values =
            ColumnHelper::as_raw_column<TimestampColumn>(down_cast<NullableColumn*>(min_dst)->data_column_raw_ptr())
                    ->get_data();
    auto& max_values =
            ColumnHelper::as_raw_column<TimestampColumn>(down_cast<NullableColumn*>(max_dst)->data_column_raw_ptr())
                    ->get_data();
    // Seconds (floored) and nanoseconds of a tick, as convert() splits it.
    auto split = [&](int64_t ticks, int64_t* seconds, int64_t* nanoseconds) {
        *seconds = ticks / _second_mask;
        *nanoseconds = (ticks % _second_mask) * (NANOSECS_PER_SEC / _second_mask);
        if (*nanoseconds < 0) {
            *seconds -= 1;
            *nanoseconds += NANOSECS_PER_SEC;
        }
    };
    for (size_t i = 0; i < min_ticks.size(); i++) {
        if (min_nullable->is_null(i) || max_nullable->is_null(i)) {
            continue;
        }
        int64_t lo, lo_nanos, hi, hi_nanos;
        split(min_ticks[i], &lo, &lo_nanos);
        split(max_ticks[i], &hi, &hi_nanos);
        int64_t min_offset, max_offset;
        if (!_offset_cache.offset_range_for_unix(lo, hi, _ctz, &min_offset, &max_offset)) {
            return Status::NotSupported("no time zone offset bounds for the min/max statistics");
        }
        min_values[i].set_timestamp(timestamp::of_epoch_second(lo + min_offset, lo_nanos));
        max_values[i].set_timestamp(timestamp::of_epoch_second(hi + max_offset, hi_nanos));
    }
    return Status::OK();
}

Status Int64ToDateTimeConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
    // hive only support null column
    // TODO: support not null
    auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
    dst_nullable_column->resize_uninitialized(src_nullable_column->size());

    auto* src_column = ColumnHelper::as_raw_column<FixedLengthColumn<int64_t>>(src_nullable_column->data_column());
    auto* dst_column = ColumnHelper::as_raw_column<TimestampColumn>(dst_nullable_column->data_column_raw_ptr());

    auto& src_data = src_column->get_data();
    auto& dst_data = dst_column->get_data();
    auto& src_null_data = src_nullable_column->null_column()->get_data();
    auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

    size_t size = dst_null_data.size();
    memcpy(dst_null_data.data(), src_null_data.data(), size);
    int64_t fixed_offset = _offset;
    const int64_t* offsets = nullptr;
    // SECOND_MASK is the tick count per second (1e3 / 1e6 / 1e9), known from the schema; as a template
    // argument the division and modulo below compile to multiplications instead of idiv.
    auto fill_dst_fn = [&]<int64_t SECOND_MASK, bool UTC_TO_TZ, bool FAST_TZ>() {
        constexpr int64_t kScaleToNano = NANOSECS_PER_SEC / SECOND_MASK;
        for (size_t i = 0; i < size; i++) {
            // With a fixed offset every row costs the same, so null rows are converted too, from tick 0 since
            // they hold arbitrary bytes (the value is unused), and the loop has no branch; a null row has no
            // per-row offset.
            int64_t ticks;
            if constexpr (FAST_TZ) {
                ticks = src_null_data[i] ? 0 : src_data[i];
            } else {
                if (src_null_data[i]) {
                    continue;
                }
                ticks = src_data[i];
            }
            int64_t seconds = ticks / SECOND_MASK;
            int64_t nanoseconds = (ticks % SECOND_MASK) * kScaleToNano;
            // Truncating division leaves a negative sub-second remainder for a pre-1970 tick;
            // borrow a whole second so nanoseconds stays in [0, NANOSECS_PER_SEC), matching the
            // floor split the FE boundary computation uses. Without this, of_epoch_second packs
            // a negative microsecond into the timestamp and corrupts the value.
            if (nanoseconds < 0) {
                seconds -= 1;
                nanoseconds += NANOSECS_PER_SEC;
            }

            if constexpr (UTC_TO_TZ) {
                seconds += FAST_TZ ? fixed_offset : offsets[i];
            }

            dst_data[i].set_timestamp(timestamp::of_epoch_second(seconds, nanoseconds));
        }
    };
    auto fill_dst_by_unit = [&]<bool UTC_TO_TZ, bool FAST_TZ>() {
        switch (_second_mask) {
        case 1000:
            fill_dst_fn.operator()<1000, UTC_TO_TZ, FAST_TZ>();
            break;
        case 1000000:
            fill_dst_fn.operator()<1000000, UTC_TO_TZ, FAST_TZ>();
            break;
        default:
            DCHECK_EQ(_second_mask, 1000000000);
            fill_dst_fn.operator()<1000000000, UTC_TO_TZ, FAST_TZ>();
            break;
        }
    };

    if (_is_adjusted_to_utc) {
        // One offset for the whole batch when it lies within one offset window (always for a zone without
        // daylight saving time), else one per value. Floor division keeps the order, so the seconds of the
        // min and max ticks bound the seconds of every value.
        auto floor_seconds = [&](int64_t ticks) { return ticks / _second_mask - (ticks % _second_mask < 0 ? 1 : 0); };
        int64_t lo = std::numeric_limits<int64_t>::max();
        int64_t hi = std::numeric_limits<int64_t>::min();
        for (size_t i = 0; i < size; i++) {
            if (!src_null_data[i]) {
                lo = std::min(lo, src_data[i]);
                hi = std::max(hi, src_data[i]);
            }
        }
        if (lo > hi ||
            _offset_cache.uniform_offset_for_unix(floor_seconds(lo), floor_seconds(hi), _ctz, &fixed_offset)) {
            fill_dst_by_unit.operator()<true, true>();
        } else {
            _seconds.resize(size);
            for (size_t i = 0; i < size; i++) {
                _seconds[i] = src_null_data[i] ? 0 : floor_seconds(src_data[i]);
            }
            _offsets.resize(size);
            _offset_cache.offsets_for_unix(_seconds.data(), src_null_data.data(), size, _ctz, _offsets.data());
            offsets = _offsets.data();
            fill_dst_by_unit.operator()<true, false>();
        }
    } else {
        fill_dst_by_unit.operator()<false, true>();
    }

    // Fail on a value outside the years 0000-9999 in the zone it was converted to. Nanosecond ticks only span the
    // years 1677-2262, so they are always in range.
    if (_second_mask != NANOSECS_PER_SEC) {
        auto floor_seconds = [&](int64_t ticks) { return ticks / _second_mask - (ticks % _second_mask < 0 ? 1 : 0); };
        if (offsets == nullptr) {
            // One offset for the batch: compare the ticks with the first and last in range.
            int64_t offset = _is_adjusted_to_utc ? fixed_offset : 0;
            int64_t min_ticks = (DATETIME_MIN_EPOCH_SECONDS - offset) * _second_mask;
            int64_t max_ticks = (DATETIME_MAX_EPOCH_SECONDS - offset + 1) * _second_mask - 1;
            if (int64_t i = first_out_of_range(src_data.data(), src_null_data.data(), size, min_ticks, max_ticks);
                UNLIKELY(i >= 0)) {
                return datetime_out_of_range_error(floor_seconds(src_data[i]), _is_adjusted_to_utc, _timezone);
            }
        } else {
            for (size_t i = 0; i < size; i++) {
                if (!src_null_data[i] && UNLIKELY(datetime_out_of_range(floor_seconds(src_data[i]) + offsets[i]))) {
                    return datetime_out_of_range_error(floor_seconds(src_data[i]), true, _timezone);
                }
            }
        }
    }

    dst_nullable_column->set_has_null(src_nullable_column->has_null());
    return Status::OK();
}

Status Int64ToTimeConverter::convert(const Column* src, Column* dst) {
    auto* src_nullable_column = ColumnHelper::as_raw_column<NullableColumn>(src);
    // hive only support null column
    // TODO: support not null
    auto* dst_nullable_column = down_cast<NullableColumn*>(dst);
    dst_nullable_column->resize_uninitialized(src_nullable_column->size());

    auto* src_column = ColumnHelper::as_raw_column<FixedLengthColumn<int64_t>>(src_nullable_column->data_column());
    auto* dst_column = ColumnHelper::as_raw_column<DoubleColumn>(dst_nullable_column->data_column_raw_ptr());

    auto& src_data = src_column->get_data();
    auto& dst_data = dst_column->get_data();
    auto& src_null_data = src_nullable_column->null_column()->get_data();
    auto& dst_null_data = dst_nullable_column->null_column_raw_ptr()->get_data();

    size_t size = dst_null_data.size();

    for (size_t i = 0; i < size; i++) {
        dst_null_data[i] = src_null_data[i];
        if (!src_null_data[i]) {
            dst_data.data()[i] = src_data.data()[i] / 1000000;
        }
    }
    dst_nullable_column->set_has_null(src_nullable_column->has_null());
    return Status::OK();
}

Status BinaryToGeoConverter::convert(const Column* src, Column* dst) {
    const auto* input = down_cast<const NullableColumn*>(src);
    const auto* binary = down_cast<const BinaryColumn*>(input->data_column().get());
    auto* geo = down_cast<GeoColumn*>(ColumnHelper::get_data_column(dst));
    if (!dst->is_nullable() && input->has_null()) {
        const auto* kind = geo->descriptor().type.logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? "GEOGRAPHY" : "GEOMETRY";
        return Status::InvalidArgument(
                strings::Substitute("Cannot write NULL Parquet $0 values to a non-nullable column", kind));
    }
    geo->reset_column();
    geo->append_wkb_column(*binary);
    if (!dst->is_nullable()) {
        return Status::OK();
    }
    auto* output = down_cast<NullableColumn*>(dst);
    auto* nulls = output->null_column_raw_ptr();
    nulls->reset_column();
    nulls->append(*input->null_column(), 0, input->size());
    output->set_has_null(input->has_null());
    return Status::OK();
}

} // namespace starrocks::parquet
