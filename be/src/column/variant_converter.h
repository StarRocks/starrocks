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

#include <cmath>
#include <utility>

#include "base/statusor.h"
#include "base/string/string_parser.hpp"
#include "base/time/tz_offset_cache.h"
#include "base/types/numeric_types.h"
#include "column/column_builder.h"
#include "column/runtime_type_traits.h"
#include "types/date_value.h"
#include "types/logical_type.h"
#include "types/time_types.h"
#include "types/timestamp_value.h"
#include "types/variant.h"
#include "types/variant_value.h"

namespace starrocks {

#define VARIANT_CAST_NOT_SUPPORT(variant_type, logical_type)                            \
    Status::NotSupported(fmt::format("Cannot cast variant({}) to type: {}",             \
                                     VariantUtil::variant_type_to_string(variant_type), \
                                     logical_type_to_string(logical_type)))

// Numeric variant sources go through append_number(), which rejects values the target type cannot hold.
#define VARIANT_CAST_CASE(VARIANT_TYPE_ENUM, GETTER_METHOD)          \
    case VariantType::VARIANT_TYPE_ENUM: {                           \
        ASSIGN_OR_RETURN(const auto value, variant.GETTER_METHOD()); \
        return append_number<ResultType>(value, result);             \
    }

class VariantRowConverter {
public:
    VariantRowConverter() = delete;

    static Status cast_to_bool(const VariantRowRef& row, ColumnBuilder<TYPE_BOOLEAN>& result);

    static Status cast_to_string(const VariantRowRef& row, const cctz::time_zone& zone,
                                 ColumnBuilder<TYPE_VARCHAR>& result);

    // offset_cache, when given, is bound to `zone` (TzOffsetCache::bind) by the caller and converts TIMESTAMP_TZ
    // values without a cctz conversion per row.
    static Status cast_to_date(const VariantRowRef& row, const cctz::time_zone& zone, ColumnBuilder<TYPE_DATE>& result,
                               TzOffsetCache* offset_cache = nullptr);

    static Status cast_to_time(const VariantRowRef& row, const cctz::time_zone& zone, ColumnBuilder<TYPE_TIME>& result,
                               TzOffsetCache* offset_cache = nullptr);

    static Status cast_to_datetime(const VariantRowRef& row, const cctz::time_zone& zone,
                                   ColumnBuilder<TYPE_DATETIME>& result, TzOffsetCache* offset_cache = nullptr);

    // Appends a numeric variant value, applying the same range check as an ordinary CAST between numeric types
    // (NumberCheck -> check_signed_number_overflow). An out-of-range value, or a NaN/infinity cast to an integer,
    // is a cast failure instead of a wrapped value: cast_to() turns it into NULL, or into an error when the caller
    // allows throwing. A decimal is truncated towards zero first, like CAST(DECIMAL AS <integer>).
    template <LogicalType ResultType, typename FromType>
    static Status append_number(const FromType& value, ColumnBuilder<ResultType>& result) {
        using ToType = RunTimeCppType<ResultType>;
        if constexpr (std::is_same_v<FromType, bool> || !(lt_is_integer<ResultType> || lt_is_float<ResultType>)) {
            result.append(static_cast<ToType>(value));
        } else if constexpr (std::is_arithmetic_v<FromType> || std::is_same_v<FromType, int128_t>) {
            if (check_signed_number_overflow<FromType, ToType>(value)) {
                return Status::VariantError(
                        fmt::format("Variant number is out of range of {}", logical_type_to_string(ResultType)));
            }
            result.append(static_cast<ToType>(value));
        } else if constexpr (lt_is_float<ResultType>) {
            // VariantDecimalValue: a decimal (at most 38 digits) always fits in FLOAT/DOUBLE.
            result.append(static_cast<ToType>(value));
        } else {
            // VariantDecimalValue cast to an integer: truncate in the decimal's own width, then range-check.
            using DecimalNative = std::decay_t<decltype(value.value)>;
            return append_number<ResultType>(value.template to_int<DecimalNative>(), result);
        }
        return Status::OK();
    }

    template <LogicalType ResultType>
    static Status cast_to_arithmetic(const VariantRowRef& row, ColumnBuilder<ResultType>& result) {
        const VariantValue& variant = row.get_value();
        switch (const VariantType type = variant.type()) {
        case VariantType::NULL_TYPE: {
            result.append_null();
            return Status::OK();
        }
            VARIANT_CAST_CASE(BOOLEAN_TRUE, get_bool)
            VARIANT_CAST_CASE(BOOLEAN_FALSE, get_bool)
            VARIANT_CAST_CASE(INT8, get_int8)
            VARIANT_CAST_CASE(INT16, get_int16)
            VARIANT_CAST_CASE(INT32, get_int32)
            VARIANT_CAST_CASE(INT64, get_int64)
            VARIANT_CAST_CASE(FLOAT, get_float)
            VARIANT_CAST_CASE(DOUBLE, get_double)
            VARIANT_CAST_CASE(DECIMAL4, get_decimal4)
            VARIANT_CAST_CASE(DECIMAL8, get_decimal8)
            VARIANT_CAST_CASE(DECIMAL16, get_decimal16)
        case VariantType::STRING: {
            ASSIGN_OR_RETURN(const auto text, variant.get_string());
            StringParser::ParseResult parsed;
            RunTimeCppType<ResultType> value;
            if constexpr (lt_is_integer<ResultType>) {
                value = StringParser::string_to_int<RunTimeCppType<ResultType>>(text.data(), text.size(), &parsed);
            } else if constexpr (lt_is_float<ResultType>) {
                value = StringParser::string_to_float<RunTimeCppType<ResultType>>(text.data(), text.size(), &parsed);
                // Match VARCHAR casts: a parsed NaN or infinity is still a cast failure.
                if (!std::isfinite(value)) {
                    parsed = StringParser::PARSE_FAILURE;
                }
            } else {
                return VARIANT_CAST_NOT_SUPPORT(type, ResultType);
            }
            if (parsed != StringParser::PARSE_SUCCESS) {
                return Status::VariantError(
                        fmt::format("Failed to parse variant string as {}", logical_type_to_string(ResultType)));
            }
            result.append(value);
            return Status::OK();
        }
        default:
            return VARIANT_CAST_NOT_SUPPORT(type, ResultType);
        }
    }

    // Cast a variant row value to the target logical type.
    // If AllowThrowException is true, returns an error Status on cast failure.
    // If AllowThrowException is false, appends null on cast failure and returns OK.
    template <LogicalType ResultType, bool AllowThrowException>
    static Status cast_to(const VariantRowRef& row, const cctz::time_zone& zone, ColumnBuilder<ResultType>& result,
                          TzOffsetCache* offset_cache = nullptr) {
        const VariantType variant_type = row.get_value().type();
        // Supported types: arithmetic, string, variant
        // Some casting require more information like target type within ARRAY/MAP/STRUCT which is not available here:
        // VARIANT -> ARRAY<ANY>: CastVariantToArray
        // VARIANT -> MAP<VARCHAR, ANY>: CastVariantToMap
        // VARIANT -> STRUCT<...>: CastVariantToStruct
        // VARIANT -> Decimal types: DecimalNonDecimalCast
        if constexpr (!lt_is_arithmetic<ResultType> && !lt_is_string<ResultType> && !lt_is_time<ResultType> &&
                      !lt_is_date_or_datetime<ResultType> && ResultType != TYPE_VARIANT) {
            if constexpr (AllowThrowException) {
                return VARIANT_CAST_NOT_SUPPORT(variant_type, ResultType);
            }

            result.append_null();
            return Status::OK();
        }

        if (variant_type == VariantType::NULL_TYPE) {
            result.append_null();
            return Status::OK();
        }

        if constexpr (ResultType == TYPE_VARIANT) {
            result.append(row.to_owned());
            return Status::OK();
        }

        Status status;
        if constexpr (ResultType == TYPE_BOOLEAN) {
            status = cast_to_bool(row, result);
        } else if constexpr (lt_is_arithmetic<ResultType>) {
            status = cast_to_arithmetic<ResultType>(row, result);
        } else if constexpr (lt_is_string<ResultType>) {
            status = cast_to_string(row, zone, result);
        } else if constexpr (ResultType == TYPE_DATE) {
            status = cast_to_date(row, zone, result, offset_cache);
        } else if constexpr (ResultType == TYPE_DATETIME) {
            status = cast_to_datetime(row, zone, result, offset_cache);
        } else if constexpr (ResultType == TYPE_TIME) {
            status = cast_to_time(row, zone, result, offset_cache);
        }

        if (!status.ok()) {
            if constexpr (AllowThrowException) {
                return Status::InternalError(fmt::format("Fail to cast variant: {}, error: {}",
                                                         logical_type_to_string(ResultType), status.to_string()));
            } else {
                result.append_null();
            }
        }

        return Status::OK();
    }
};

} // namespace starrocks
