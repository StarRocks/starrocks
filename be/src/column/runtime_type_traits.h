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

#include <limits>

#include "base/types/int256.h"
#include "column/binary_column.h"
#include "column/decimalv3_column.h"
#include "column/file_column.h"
#include "column/geo_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/object_column.h"
#include "column/struct_column.h"
#include "column/variant_column.h"
#include "column/vectorized_fwd.h"
#include "types/constexpr.h"
#include "types/json_value.h"
#include "types/logical_type.h"
#include "types/timestamp_tz_value.h"
#include "types/variant_value.h"

namespace starrocks {

template <bool B, typename T>
struct cond {
    static constexpr bool value = B;
    using type = T;
};

template <typename T>
constexpr bool IsInt128 = false;
template <>
inline constexpr bool IsInt128<int128_t> = true;

template <typename T>
constexpr bool IsInt256 = false;
template <>
inline constexpr bool IsInt256<int256_t> = true;

template <typename T>
constexpr bool IsSlice = false;
template <>
inline constexpr bool IsSlice<Slice> = true;

template <typename T>
constexpr bool IsDateTime = false;
template <>
inline constexpr bool IsDateTime<TimestampValue> = true;
template <>
inline constexpr bool IsDateTime<DateValue> = true;

template <typename T>
using is_starrocks_arithmetic =
        std::integral_constant<bool, std::is_arithmetic_v<T> || IsDecimal<T> || std::is_same_v<T, int256_t>>;

// If isArithmeticLT is true, means this type support +,-,*,/
template <LogicalType logical_type>
constexpr bool isArithmeticLT = true;

template <>
inline constexpr bool isArithmeticLT<TYPE_CHAR> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_VARCHAR> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_DATE> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_DATETIME> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_HLL> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_OBJECT> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_PERCENTILE> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_JSON> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_VARBINARY> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_VARIANT> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_FILE> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_TIMESTAMPTZ> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_GEOGRAPHY> = false;
template <>
inline constexpr bool isArithmeticLT<TYPE_GEOMETRY> = false;

template <LogicalType logical_type>
constexpr bool isSliceLT = false;

template <>
inline constexpr bool isSliceLT<TYPE_CHAR> = true;

template <>
inline constexpr bool isSliceLT<TYPE_VARCHAR> = true;

template <>
inline constexpr bool isSliceLT<TYPE_VARBINARY> = true;
template <>
inline constexpr bool isSliceLT<TYPE_GEOGRAPHY> = true;
template <>
inline constexpr bool isSliceLT<TYPE_GEOMETRY> = true;

template <LogicalType logical_type>
struct RunTimeTypeTraits {};

template <>
struct RunTimeTypeTraits<TYPE_BOOLEAN> {
    using CppType = uint8_t;
    using ColumnType = BooleanColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_TINYINT> {
    using CppType = int8_t;
    using ColumnType = Int8Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_UNSIGNED_TINYINT> {
    using CppType = uint8_t;
    using ColumnType = UInt8Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_SMALLINT> {
    using CppType = int16_t;
    using ColumnType = Int16Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_UNSIGNED_SMALLINT> {
    using CppType = uint16_t;
    using ColumnType = UInt16Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_INT> {
    using CppType = int32_t;
    using ColumnType = Int32Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_UNSIGNED_INT> {
    using CppType = uint32_t;
    using ColumnType = UInt32Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_BIGINT> {
    using CppType = int64_t;
    using ColumnType = Int64Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_UNSIGNED_BIGINT> {
    using CppType = uint64_t;
    using ColumnType = UInt64Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_LARGEINT> {
    using CppType = int128_t;
    using ColumnType = Int128Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_FLOAT> {
    using CppType = float;
    using ColumnType = FloatColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DOUBLE> {
    using CppType = double;
    using ColumnType = DoubleColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DECIMALV2> {
    using CppType = DecimalV2Value;
    using ColumnType = DecimalColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DECIMAL32> {
    using CppType = int32_t;
    using ColumnType = Decimal32Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DECIMAL64> {
    using CppType = int64_t;
    using ColumnType = Decimal64Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DECIMAL128> {
    using CppType = int128_t;
    using ColumnType = Decimal128Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DECIMAL256> {
    using CppType = int256_t;
    using ColumnType = Decimal256Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_INT256> {
    using CppType = int256_t;
    using ColumnType = Int256Column;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_NULL> {
    using CppType = uint8_t;
    using ColumnType = NullColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_CHAR> {
    using CppType = Slice;
    using ColumnType = BinaryColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_VARCHAR> {
    using CppType = Slice;
    using ColumnType = BinaryColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DATE> {
    using CppType = DateValue;
    using ColumnType = DateColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_DATETIME> {
    using CppType = TimestampValue;
    using ColumnType = TimestampColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_TIME> {
    using CppType = double;
    using ColumnType = DoubleColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_TIMESTAMPTZ> {
    using CppType = TimestampTzValue;
    using ColumnType = TimestampTzColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_HLL> {
    using CppType = HyperLogLog*;
    using ColumnType = HyperLogLogColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_OBJECT> {
    using CppType = BitmapValue*;
    using ColumnType = BitmapColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_PERCENTILE> {
    using CppType = PercentileValue*;
    using ColumnType = PercentileColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_JSON> {
    using CppType = JsonValue*;
    using ColumnType = JsonColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_VARIANT> {
    using CppType = VariantRowValue*;
    using ColumnType = VariantColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_BINARY> {
    using CppType = Slice;
    using ColumnType = BinaryColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_VARBINARY> {
    using CppType = Slice;
    using ColumnType = BinaryColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_STRUCT> {
    using CppType = DatumStruct;
    using ColumnType = StructColumn;
    using ImmContainerType = ColumnType::Container;
};

template <>
struct RunTimeTypeTraits<TYPE_FILE> {
    using CppType = DatumStruct;
    using ColumnType = FileColumn;
};

template <>
struct RunTimeTypeTraits<TYPE_GEOGRAPHY> {
    using CppType = Slice;
    using ColumnType = GeoColumn;
    using ImmContainerType = ColumnType::ImmContainer;
};

template <>
struct RunTimeTypeTraits<TYPE_GEOMETRY> : RunTimeTypeTraits<TYPE_GEOGRAPHY> {};

template <>
struct RunTimeTypeTraits<TYPE_MAP> {
    using CppType = DatumMap;
    using ColumnType = MapColumn;
    using ImmContainerType = void;
};

template <>
struct RunTimeTypeTraits<TYPE_ARRAY> {
    using CppType = DatumArray;
    using ColumnType = ArrayColumn;
    using ImmContainerType = void;
};

template <LogicalType Type>
using RunTimeCppType = typename RunTimeTypeTraits<Type>::CppType;

template <LogicalType Type>
using RunTimeColumnType = typename RunTimeTypeTraits<Type>::ColumnType;

template <LogicalType Type>
using RunTimeImmContainerType = typename RunTimeTypeTraits<Type>::ImmContainerType;

// Movable: rvalue reference type
template <LogicalType Type>
using RunTimeCppMovableType = std::add_rvalue_reference_t<std::remove_pointer_t<RunTimeCppType<Type>>>;

template <LogicalType Type>
using RunTimeCppValueType = std::remove_pointer_t<RunTimeCppType<Type>>;

// Value type instead of pointer type

template <typename T>
struct ColumnTraits {};

template <>
struct ColumnTraits<bool> {
    using ColumnType = BooleanColumn;
};

template <>
struct ColumnTraits<int8_t> {
    using ColumnType = Int8Column;
};

template <>
struct ColumnTraits<uint8_t> {
    using ColumnType = UInt8Column;
};

template <>
struct ColumnTraits<int16_t> {
    using ColumnType = Int16Column;
};

template <>
struct ColumnTraits<uint16_t> {
    using ColumnType = UInt16Column;
};

template <>
struct ColumnTraits<int32_t> {
    using ColumnType = Int32Column;
};

template <>
struct ColumnTraits<uint32_t> {
    using ColumnType = UInt32Column;
};

template <>
struct ColumnTraits<int64_t> {
    using ColumnType = Int64Column;
};

template <>
struct ColumnTraits<int128_t> {
    using ColumnType = Int128Column;
};

template <>
struct ColumnTraits<float> {
    using ColumnType = FloatColumn;
};

template <>
struct ColumnTraits<double> {
    using ColumnType = DoubleColumn;
};

template <>
struct ColumnTraits<DecimalV2Value> {
    using ColumnType = DecimalColumn;
};

template <>
struct ColumnTraits<Slice> {
    using ColumnType = BinaryColumn;
};

template <>
struct ColumnTraits<DateValue> {
    using ColumnType = DateColumn;
};

template <>
struct ColumnTraits<TimestampValue> {
    using ColumnType = TimestampColumn;
};

template <>
struct ColumnTraits<TimestampTzValue> {
    using ColumnType = TimestampTzColumn;
};

template <>
struct ColumnTraits<int256_t> {
    using ColumnType = Int256Column;
};

// Length of fixed-length type, 0 for dynamic-length type
template <LogicalType ltype, typename = guard::Guard>
struct RunTimeFixedTypeLength {
    static constexpr size_t value = 0;
};

template <LogicalType ltype>
struct RunTimeFixedTypeLength<ltype, FixedLengthLTGuard<ltype>> {
    static constexpr size_t value = sizeof(RunTimeCppType<ltype>);
};

// TIMESTAMPTZ is fixed-length but stays out of FixedLengthLTGuard: the templates behind it hash and compare
// the raw bytes, which include the zone, while TIMESTAMPTZ values compare by instant only.
template <>
struct RunTimeFixedTypeLength<TYPE_TIMESTAMPTZ> {
    static constexpr size_t value = sizeof(TimestampTzValue);
};

template <LogicalType ltype, typename = guard::Guard>
struct RunTimeTypeLimits {};

template <LogicalType ltype>
struct RunTimeTypeLimits<ltype, ArithmeticLTGuard<ltype>> {
    // Cpp type of this logical type
    using value_type = RunTimeCppType<ltype>;

    static constexpr value_type min_value() { return std::numeric_limits<value_type>::lowest(); }
    static constexpr value_type max_value() { return std::numeric_limits<value_type>::max(); }
};

template <>
struct RunTimeTypeLimits<TYPE_LARGEINT> {
    using value_type = RunTimeCppType<TYPE_LARGEINT>;

    static constexpr value_type min_value() { return MIN_INT128; }
    static constexpr value_type max_value() { return MAX_INT128; }
};

template <LogicalType ltype>
struct RunTimeTypeLimits<ltype, StringLTGuard<ltype>> {
    using value_type = RunTimeCppType<ltype>;

    static constexpr value_type min_value() { return Slice(&_min, 0); }
    static constexpr value_type max_value() { return Slice(&_max, 1); }

private:
    static inline char _min = 0x00;
    static inline char _max = 0xff;
};

template <>
struct RunTimeTypeLimits<TYPE_DATE> {
    using value_type = RunTimeCppType<TYPE_DATE>;

    static value_type min_value() { return DateValue::MIN_DATE_VALUE; }
    static value_type max_value() { return DateValue::MAX_DATE_VALUE; }
};

template <>
struct RunTimeTypeLimits<TYPE_DATETIME> {
    using value_type = RunTimeCppType<TYPE_DATETIME>;

    static value_type min_value() { return TimestampValue::MIN_TIMESTAMP_VALUE; }
    static value_type max_value() { return TimestampValue::MAX_TIMESTAMP_VALUE; }
};

template <>
struct RunTimeTypeLimits<TYPE_DECIMALV2> {
    using value_type = RunTimeCppType<TYPE_DECIMALV2>;

    static value_type min_value() { return DecimalV2Value::get_min_decimal(); }
    static value_type max_value() { return DecimalV2Value::get_max_decimal(); }
};

template <LogicalType ltype>
struct RunTimeTypeLimits<ltype, DecimalLTGuard<ltype>> {
    using value_type = RunTimeCppType<ltype>;

    static constexpr value_type min_value() { return get_min_decimal<value_type>(); }
    static constexpr value_type max_value() { return get_max_decimal<value_type>(); }
};

template <>
struct RunTimeTypeLimits<TYPE_JSON> {
    using value_type = JsonValue;

    static value_type min_value();
    static value_type max_value();
};

template <>
struct RunTimeTypeLimits<TYPE_GEOGRAPHY> {
    using value_type = RunTimeCppType<TYPE_GEOGRAPHY>;
    static value_type min_value() { return GeoColumn::min_value(); }
    static value_type max_value() { return GeoColumn::max_value(); }
};

template <>
struct RunTimeTypeLimits<TYPE_GEOMETRY> : RunTimeTypeLimits<TYPE_GEOGRAPHY> {};

template <>
struct RunTimeTypeLimits<TYPE_VARIANT> {
    using value_type = VariantRowValue;

    static value_type min_value() { return VariantRowValue::from_null(); }
    static value_type max_value() { return VariantRowValue::create(Slice::max_value()).value(); }
};

} // namespace starrocks
