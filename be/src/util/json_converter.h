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

#include <velocypack/Slice.h>

#include "column/column_builder.h"
#include "column/type_traits.h"
#include "common/compiler_util.h"
#include "common/statusor.h"
#include "runtime/decimalv3.h"
#include "types/timestamp_value.h"
#ifdef __APPLE__
#include "simdjson.h"
#else
#include "simdjson/ondemand.h"
#endif
#include "util/json.h"

namespace starrocks {

using SimdJsonValue = simdjson::ondemand::value;
using SimdJsonObject = simdjson::ondemand::object;

// Convert SIMD-JSON object/value to a JsonValue
StatusOr<JsonValue> convert_from_simdjson(SimdJsonValue value);
StatusOr<JsonValue> convert_from_simdjson(SimdJsonObject value);

// like getNumber, but don't check
template <LogicalType ResultType>
static StatusOr<RunTimeCppType<ResultType>> get_number_from_vpjson(const vpack::Slice& slice) {
    constexpr auto min = RunTimeTypeLimits<ResultType>::min_value();
    constexpr auto max = RunTimeTypeLimits<ResultType>::max_value();

    // signed interger type
    if constexpr (lt_is_integer<ResultType>) {
        // signed integral type
        if (LIKELY(slice.isInt() || slice.isSmallInt())) {
            auto v = slice.getIntUnchecked();
            if constexpr (ResultType != TYPE_BIGINT && ResultType != TYPE_LARGEINT) {
                // small to big, don't need check
                if (v < static_cast<int64_t>(min) || v > static_cast<int64_t>(max)) {
                    return Status::JsonFormatError("cast number overflow");
                }
            }
            return static_cast<RunTimeCppType<ResultType>>(v);
        } else if (slice.isDouble()) {
            auto v = slice.getDouble();
            // Accept the interval a double represents exactly, which is also the interval an
            // ordinary CAST(double AS <integer>) accepts: check_signed_number_overflow() in
            // base/types/numeric_types.h tests `v >= -2^(N-1) && v < 2^(N-1)`, for the same reason.
            // -2^(N-1) and 2^(N-1) are powers of two and exact at every width, while
            // static_cast<double>(max) is not: a double has a 53-bit mantissa, so INT64_MAX rounds
            // up to 2^63 and INT128_MAX to 2^127. Testing `v > static_cast<double>(max)` on top of
            // the exact bounds decided nothing at 64 and 128 bits, where the rounded bound is
            // 2^(N-1) itself, and at the three narrower widths it rejected a double the type does
            // hold once truncated -- 127.5 for TINYINT -- which an ordinary cast answers with 127.
            // Every value in the interval truncates towards zero to something the type holds, so the
            // conversion below is defined: below 2^(N-1) an integral value is at most 2^(N-1)-1.
            constexpr double lower_bound = static_cast<double>(min);
            constexpr double upper_bound_exclusive = -lower_bound;
            // v != v is a NaN, which compares false against every bound.
            if (v != v || v < lower_bound || v >= upper_bound_exclusive) {
                return Status::JsonFormatError("cast number overflow");
            }
            return static_cast<RunTimeCppType<ResultType>>(v);
        } else if (slice.isUInt()) {
            auto v = slice.getUIntUnchecked();
            if constexpr (ResultType != TYPE_LARGEINT) {
                // uint must be positive
                if (v > static_cast<uint64_t>(max)) {
                    return Status::JsonFormatError("cast number overflow");
                }
            }
            return static_cast<RunTimeCppType<ResultType>>(v);
        } else if (slice.isString()) {
            // keep same as cast(string as int)
            vpack::ValueLength len;
            const char* str = slice.getStringUnchecked(len);
            StringParser::ParseResult parseResult;
            auto r = StringParser::string_to_int<RunTimeCppType<ResultType>>(str, len, &parseResult);
            if (parseResult != StringParser::PARSE_SUCCESS) {
                return Status::JsonFormatError("cast number from string failed");
            }
            return r;
        }
    } else if (lt_is_float<ResultType>) {
        // floating point type
        if (LIKELY(slice.isDouble())) {
            return static_cast<RunTimeCppType<ResultType>>(slice.getDouble());
        } else if (slice.isInt() || slice.isSmallInt()) {
            return static_cast<RunTimeCppType<ResultType>>(slice.getIntUnchecked());
        } else if (slice.isUInt()) {
            return static_cast<RunTimeCppType<ResultType>>(slice.getUIntUnchecked());
        } else if (slice.isString()) {
            // keep same as cast(string as double)
            vpack::ValueLength len;
            const char* str = slice.getStringUnchecked(len);
            StringParser::ParseResult parseResult;
            auto r = StringParser::string_to_float<RunTimeCppType<ResultType>>(str, len, &parseResult);
            if (parseResult != StringParser::PARSE_SUCCESS || std::isnan(r) || std::isinf(r)) {
                return Status::JsonFormatError("cast float from string failed");
            }
            return r;
        }
    }
    return Status::JsonFormatError("not a number");
}

// Converts a JSON value to the specified type and appends it to the result column.
// Performs type conversion as needed to match the target type.
// TODO(murphy): it's duplicated with extract_number/extract_bool/extract_string in json_flattener.cpp
template <LogicalType ResultType, bool AllowThrowException>
static Status cast_vpjson_to(const vpack::Slice& slice, ColumnBuilder<ResultType>& result) {
    if constexpr (!lt_is_arithmetic<ResultType> && !lt_is_string<ResultType> && ResultType != TYPE_JSON) {
        if constexpr (AllowThrowException) {
            return Status::NotSupported(fmt::format("not supported type {}", type_to_string(ResultType)));
        }
        result.append_null();
        return Status::OK();
    }

    if (slice.isNone()) {
        result.append_null();
        return Status::OK();
    }

    if constexpr (ResultType == TYPE_JSON) {
        JsonValue jv(slice);
        result.append(std::move(jv));
        return Status::OK();
    }
    if (slice.isNull()) {
        result.append_null();
        return Status::OK();
    }
    try {
        if constexpr (ResultType == TYPE_BOOLEAN) {
            if (LIKELY(slice.isBoolean())) {
                result.append(slice.getBool());
            } else if (slice.isString()) {
                // keep same as cast(string as boolean)
                vpack::ValueLength len;
                const char* str = slice.getStringUnchecked(len);
                StringParser::ParseResult parseResult;
                auto r = StringParser::string_to_int<int32_t>(str, len, &parseResult);
                if (parseResult != StringParser::PARSE_SUCCESS || std::isnan(r) || std::isinf(r)) {
                    bool b = StringParser::string_to_bool(str, len, &parseResult);
                    if (parseResult != StringParser::PARSE_SUCCESS) {
                        if constexpr (AllowThrowException) {
                            return Status::JsonFormatError(
                                    fmt::format("cast from JSON({}) to BOOLEAN failed", std::string(str, len)));
                        }
                        result.append_null();
                        return Status::OK();
                    }
                    result.append(b);
                } else {
                    result.append(r != 0);
                }
            } else {
                auto res = get_number_from_vpjson<TYPE_DOUBLE>(slice);
                res.ok() ? result.append(res.value() != 0) : result.append_null();
            }
            return Status::OK();
        }
        if constexpr (lt_is_arithmetic<ResultType>) {
            if (slice.isBool()) {
                result.append(slice.getBool());
            } else {
                auto res = get_number_from_vpjson<ResultType>(slice);
                if (res.ok()) {
                    result.append(res.value());
                } else {
                    if constexpr (AllowThrowException) {
                        return res.status();
                    }
                    result.append_null();
                }
            }
            return Status::OK();
        }
        if constexpr (lt_is_string<ResultType>) {
            if (LIKELY(slice.isString())) {
                vpack::ValueLength len;
                const char* str = slice.getStringUnchecked(len);
                result.append(Slice(str, len));
            } else {
                vpack::Options options = vpack::Options::Defaults;
                options.singleLinePrettyPrint = true;
                std::string str = slice.toJson(&options);

                result.append(Slice(str));
            }
        }
        if constexpr (ResultType == TYPE_DATE) {
            if (LIKELY(slice.isString())) {
                vpack::ValueLength len;
                const char* str = slice.getStringUnchecked(len);
                DateValue dv;
                if (dv.from_string(str, len)) {
                    result.append(dv);
                } else {
                    if constexpr (AllowThrowException) {
                        return Status::JsonFormatError(
                                fmt::format("cast from JSON({}) to DATE failed", std::string(str, len)));
                    }
                    result.append_null();
                }
            } else {
                if constexpr (AllowThrowException) {
                    return Status::JsonFormatError("cast from JSON to DATE failed: not a string");
                }
                result.append_null();
            }
            return Status::OK();
        }
        if constexpr (ResultType == TYPE_DATETIME) {
            if (LIKELY(slice.isString())) {
                vpack::ValueLength len;
                const char* str = slice.getStringUnchecked(len);
                TimestampValue tv;
                if (tv.from_string(str, len)) {
                    result.append(tv);
                } else {
                    if constexpr (AllowThrowException) {
                        return Status::JsonFormatError(
                                fmt::format("cast from JSON({}) to DATETIME failed", std::string(str, len)));
                    }
                    result.append_null();
                }
            } else {
                if constexpr (AllowThrowException) {
                    return Status::JsonFormatError("cast from JSON to DATETIME failed: not a string");
                }
                result.append_null();
            }
            return Status::OK();
        }
    } catch (const vpack::Exception& e) {
        if constexpr (AllowThrowException) {
            return Status::JsonFormatError(fmt::format("cast from JSON to {} failed", type_to_string(ResultType)));
        }
        LOG(INFO) << "vpack::Exception in cast_vpjson_to: " << e.what();
        result.append_null();
    }
    return Status::OK();
}
} // namespace starrocks
