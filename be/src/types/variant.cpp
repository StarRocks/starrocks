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

#include "types/variant.h"

#include <arrow/util/endian.h>
#include <fmt/format.h>
#include <glog/logging.h>

#include <algorithm>
#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <iomanip>
#include <limits>
#include <string_view>

#include "absl/container/inlined_vector.h"
#include "base/statusor.h"
#include "base/url_coding.h"
#include "types/decimalv3.h"
#include "types/timestamp_value.h"

namespace starrocks {

using KeyIndexVector = absl::InlinedVector<uint32_t, 4>;

static std::string basic_type_to_string(VariantValue::BasicType type) {
    switch (type) {
    case VariantValue::BasicType::PRIMITIVE:
        return "Primitive";
    case VariantValue::BasicType::SHORT_STRING:
        return "ShortString";
    case VariantValue::BasicType::OBJECT:
        return "Object";
    case VariantValue::BasicType::ARRAY:
        return "Array";
    default:
        return "Unknown";
    }
}

std::string VariantUtil::variant_type_to_string(VariantType type) {
    switch (type) {
    case VariantType::NULL_TYPE:
        return "Null";
    case VariantType::BOOLEAN_TRUE:
        return "Boolean(true)";
    case VariantType::BOOLEAN_FALSE:
        return "Boolean(false)";
    case VariantType::INT8:
        return "Int8";
    case VariantType::INT16:
        return "Int16";
    case VariantType::INT32:
        return "Int32";
    case VariantType::INT64:
        return "Int64";
    case VariantType::FLOAT:
        return "Float";
    case VariantType::DOUBLE:
        return "Double";
    case VariantType::DECIMAL4:
        return "Decimal4";
    case VariantType::DECIMAL8:
        return "Decimal8";
    case VariantType::DECIMAL16:
        return "Decimal16";

    case VariantType::DATE:
        return "Date";
    case VariantType::TIMESTAMP_TZ:
        return "TimestampTz";
    case VariantType::TIMESTAMP_NTZ:
        return "TimestampNtz";
    case VariantType::TIME_NTZ:
        return "TimeNtz";
    case VariantType::TIMESTAMP_TZ_NANOS:
        return "TimestampTzNanos";
    case VariantType::TIMESTAMP_NTZ_NANOS:
        return "TimestampNtzNanos";
    case VariantType::BINARY:
        return "Binary";
    case VariantType::STRING:
        return "String";
    case VariantType::UUID:
        return "Uuid";
    case VariantType::OBJECT:
        return "Object";
    case VariantType::ARRAY:
        return "Array";
    }
    return "Unknown";
}

template <int size>
static inline uint32_t inline_read_little_endian_unsigned32_fixed_size(const char* data) {
    if constexpr (size == 1) {
        return static_cast<uint32_t>(static_cast<uint8_t>(data[0]));
    }
    uint32_t value = 0;
    __builtin_memcpy(&value, data, size);
    return arrow::bit_util::FromLittleEndian(value);
}

static inline uint32_t inline_read_little_endian_unsigned32(const char* data, size_t size) {
    if (size == 1) {
        return static_cast<uint32_t>(static_cast<uint8_t>(data[0]));
    }
    uint32_t value = 0;
    __builtin_memcpy(&value, data, size);
    return arrow::bit_util::FromLittleEndian(value);
}

Status VariantMetadata::_build_lookup_index() const {
    if (_lookup_index.has_built) {
        return Status::OK();
    }
    if (_metadata.empty()) {
        return Status::VariantError("Variant metadata is empty");
    }
    const uint8_t offset_sz = offset_size();
    if (_metadata.size() < kHeaderSizeBytes + offset_sz) {
        return Status::VariantError("Variant metadata is shorter than its header");
    }
    const uint32_t dict_sz = dict_size();
    if (dict_sz == 0) {
        return Status::OK();
    }

    // The offset table has one entry per dictionary entry plus the terminator. Validate the table and the string
    // region before reading any entry: this metadata can come from an external file that was not checked on read.
    const uint64_t table_size = static_cast<uint64_t>(offset_sz) * (static_cast<uint64_t>(dict_sz) + 2);
    if (kHeaderSizeBytes + table_size > _metadata.size()) {
        return Status::VariantError("Variant metadata is shorter than its offset table");
    }
    const uint64_t string_region_size = _metadata.size() - kHeaderSizeBytes - table_size;

    auto dict_strings = std::make_shared<std::vector<std::string_view>>();
    dict_strings->reserve(dict_sz);

    const char* offset_base = _metadata.data() + kHeaderSizeBytes + offset_sz;
    const char* string_base = _metadata.data() + kHeaderSizeBytes + table_size;

#define DECODE_VALUE_OFFSET(sz)                                                                                    \
    case sz: {                                                                                                     \
        uint32_t offset = inline_read_little_endian_unsigned32_fixed_size<sz>(offset_base);                        \
        for (uint32_t i = 0; i < dict_sz; i++) {                                                                   \
            uint32_t next_offset = inline_read_little_endian_unsigned32_fixed_size<sz>(offset_base + i * sz + sz); \
            if (next_offset < offset || static_cast<uint64_t>(next_offset) > string_region_size) {                 \
                return Status::VariantError("Variant string out of range");                                        \
            }                                                                                                      \
            dict_strings->emplace_back(std::string_view(string_base + offset, next_offset - offset));              \
            offset = next_offset;                                                                                  \
        }                                                                                                          \
        break;                                                                                                     \
    }

    switch (offset_sz) {
        DECODE_VALUE_OFFSET(1);
        DECODE_VALUE_OFFSET(2);
        DECODE_VALUE_OFFSET(3);
        DECODE_VALUE_OFFSET(4);
    }
    // Publish the decoded dictionary and the flag together: copies of the metadata made afterwards share it.
    _lookup_index.dict_strings = std::move(dict_strings);
    _lookup_index.has_built = true;
    return Status::OK();
}

StatusOr<std::string_view> VariantMetadata::get_key(uint32_t index) const {
    uint8_t offset_sz = offset_size();
    uint32_t dict_sz = dict_size();
    if (index >= dict_sz) {
        return Status::VariantError("Variant index out of range: " + std::to_string(index) +
                                    " >= " + std::to_string(dict_sz));
    }

    // The offset table has dict_sz + 1 entries after the dictionary size field; a truncated metadata must not be read past.
    if (kHeaderSizeBytes + static_cast<size_t>(offset_sz) * (static_cast<size_t>(dict_sz) + 2) > _metadata.size()) {
        return Status::VariantError("Variant metadata is shorter than its offset table");
    }
    size_t offset_start_pos = kHeaderSizeBytes + offset_sz + (index * offset_sz);
    uint32_t value_offset = inline_read_little_endian_unsigned32(_metadata.data() + offset_start_pos, offset_sz);
    uint32_t value_next_offset =
            inline_read_little_endian_unsigned32(_metadata.data() + offset_start_pos + offset_sz, offset_sz);
    uint32_t key_size = value_next_offset - value_offset;
    size_t string_start = kHeaderSizeBytes + offset_sz * (dict_sz + 2) + value_offset;
    if (string_start + key_size > _metadata.size()) {
        return Status::VariantError("Variant string out of range");
    }

    std::string_view field_key(_metadata.data() + string_start, key_size);
    return field_key;
}

static constexpr uint8_t kBinarySearchThreshold = 32;

Status VariantMetadata::_get_index(std::string_view key, void* _indexes, int hint) const {
    uint32_t dict_sz = dict_size();
    if (dict_sz == 0) {
        return Status::OK();
    }

    KeyIndexVector& indexes = *static_cast<KeyIndexVector*>(_indexes);
    bool is_sorted_unique = is_sorted_and_unique();
    RETURN_IF_ERROR(_build_lookup_index());
    const std::vector<std::string_view>& dict_strings = *_lookup_index.dict_strings;

    if (is_sorted_unique) {
        if (dict_sz > kBinarySearchThreshold) {
            auto it = std::lower_bound(dict_strings.begin(), dict_strings.end(), key);
            if (it != dict_strings.end() && *it == key) {
                indexes.push_back(std::distance(dict_strings.begin(), it));
            }
        } else {
            auto it = std::find(dict_strings.begin(), dict_strings.end(), key);
            if (it != dict_strings.end()) {
                indexes.push_back(std::distance(dict_strings.begin(), it));
            }
        }
    } else if (hint == 0) {
        for (uint32_t i = 0; i < dict_sz; i++) {
            if (dict_strings[i] == key) {
                indexes.push_back(i);
                break;
            }
        }
    } else {
        for (uint32_t i = hint; i < dict_sz; i++) {
            if (dict_strings[i] == key) {
                indexes.push_back(i);
            }
        }
    }
    return Status::OK();
}

// Variant value class

StatusOr<VariantObjectInfo> VariantValue::get_object_info() const {
    const std::string_view& value = _value;
    VariantValue::BasicType btype = basic_type();
    if (UNLIKELY(btype != VariantValue::BasicType::OBJECT)) {
        return Status::VariantError("Cannot parse object info: basic_type is not OBJECT, basic_type=" +
                                    basic_type_to_string(btype));
    }

    uint8_t vheader = value_header();
    uint8_t field_offset_size = (vheader & 0b11) + 1;
    uint8_t field_id_size = ((vheader >> 2) & 0b11) + 1;
    // Indicates how many bytes are used to encode the number of elements
    bool is_large = ((vheader >> 4) & 0b1);
    // If is_large is 0, 1 byte is used, and if is_large is 1, 4 bytes are used.
    uint8_t num_elements_size = is_large ? 4 : 1;
    if (UNLIKELY(value.size() < static_cast<size_t>(1 + num_elements_size))) {
        return Status::VariantError("Too short object value: " + std::to_string(value.size()) + " for at least " +
                                    std::to_string(1 + num_elements_size));
    }
    uint32_t num_elements =
            inline_read_little_endian_unsigned32(value.data() + VariantValue::kHeaderSizeBytes, num_elements_size);

    VariantObjectInfo object_info{};
    object_info.num_elements = num_elements;
    object_info.id_size = field_id_size;
    object_info.offset_size = field_offset_size;
    object_info.id_start_offset = 1 + num_elements_size;

    // Check for potential overflow in offset calculation
    if (num_elements > 0 && field_id_size > 0) {
        uint64_t id_list_size = static_cast<uint64_t>(num_elements) * static_cast<uint64_t>(field_id_size);
        if (UNLIKELY(id_list_size > UINT32_MAX || object_info.id_start_offset > UINT32_MAX - id_list_size)) {
            return Status::VariantError("Object metadata overflow: num_elements=" + std::to_string(num_elements) +
                                        ", field_id_size=" + std::to_string(field_id_size));
        }
        object_info.offset_start_offset = object_info.id_start_offset + static_cast<uint32_t>(id_list_size);
    } else {
        object_info.offset_start_offset = object_info.id_start_offset;
    }

    // Check for overflow in data offset calculation
    uint64_t offset_list_size = (static_cast<uint64_t>(num_elements) + 1) * field_offset_size;
    if (UNLIKELY(offset_list_size > UINT32_MAX || object_info.offset_start_offset > UINT32_MAX - offset_list_size)) {
        return Status::VariantError("Object offset list overflow: num_elements=" + std::to_string(num_elements) +
                                    ", field_offset_size=" + std::to_string(field_offset_size));
    }
    object_info.data_start_offset = object_info.offset_start_offset + static_cast<uint32_t>(offset_list_size);

    // Check the boundary with the final offset
    if (UNLIKELY(object_info.data_start_offset > value.size())) {
        return Status::VariantError(
                "Invalid object value: data_start_offset=" + std::to_string(object_info.data_start_offset) +
                ", value_size=" + std::to_string(value.size()));
    }

    {
        const uint32_t final_offset = inline_read_little_endian_unsigned32(
                value.data() + object_info.offset_start_offset + num_elements * field_offset_size, field_offset_size);
        // It could be less than value size since it could be a sub-object.
        if (UNLIKELY(final_offset > UINT32_MAX - object_info.data_start_offset ||
                     final_offset + object_info.data_start_offset > value.size())) {
            return Status::VariantError("Invalid object value: final_offset=" + std::to_string(final_offset) +
                                        ", data_start_offset=" + std::to_string(object_info.data_start_offset) +
                                        ", value_size=" + std::to_string(value.size()));
        }
    }

    return StatusOr<VariantObjectInfo>(object_info);
}

StatusOr<VariantArrayInfo> VariantValue::get_array_info() const {
    const std::string_view& value = _value;
    VariantValue::BasicType basic_type =
            static_cast<VariantValue::BasicType>(static_cast<uint8_t>(value[0]) & VariantValue::kBasicTypeMask);
    if (UNLIKELY(basic_type != VariantValue::BasicType::ARRAY)) {
        return Status::VariantError("Cannot parse array info: basic_type is not ARRAY, basic_type=" +
                                    basic_type_to_string(basic_type));
    }

    uint8_t vheader = value_header();
    // represents the number of bytes used to encode the field offset.
    uint8_t field_offset_size = (vheader & 0b11) + 1;
    // is_large is a 1-bit value that indicates how many bytes are used to encode the number of elements.
    bool is_large = ((vheader >> 2) & 0b1);
    uint8_t num_elements_size = is_large ? 4 : 1;
    if (UNLIKELY(value.size() < static_cast<size_t>(1 + num_elements_size))) {
        return Status::VariantError("Too short array value: " + std::to_string(value.size()) + " for at least " +
                                    std::to_string(1 + num_elements_size));
    }
    uint32_t num_elements =
            inline_read_little_endian_unsigned32(value.data() + VariantValue::kHeaderSizeBytes, num_elements_size);

    VariantArrayInfo array_info{};
    array_info.num_elements = num_elements;
    array_info.offset_size = field_offset_size;
    array_info.offset_start_offset = VariantValue::kHeaderSizeBytes + num_elements_size;

    // Check for potential overflow in offset calculation
    uint64_t offset_list_size = (static_cast<uint64_t>(num_elements) + 1) * field_offset_size;
    if (UNLIKELY(offset_list_size > UINT32_MAX || array_info.offset_start_offset > UINT32_MAX - offset_list_size)) {
        return Status::VariantError("Array offset list overflow: num_elements=" + std::to_string(num_elements) +
                                    ", field_offset_size=" + std::to_string(field_offset_size));
    }
    array_info.data_start_offset = array_info.offset_start_offset + static_cast<uint32_t>(offset_list_size);

    if (UNLIKELY(array_info.data_start_offset > value.size())) {
        return Status::VariantError(
                "Invalid array value: data_start_offset=" + std::to_string(array_info.data_start_offset) +
                ", value_size=" + std::to_string(value.size()));
    }

    return StatusOr<VariantArrayInfo>(array_info);
}

Status VariantValue::validate_primitive_type(VariantType type, size_t size_required) const {
    if (basic_type() != VariantValue::BasicType::PRIMITIVE) {
        return Status::VariantError("Expected basic type: " + basic_type_to_string(VariantValue::BasicType::PRIMITIVE) +
                                    ", but got: " + basic_type_to_string(basic_type()));
    }
    auto primitive_type = static_cast<VariantType>(value_header());
    if (primitive_type != type) {
        return Status::VariantError("Expected primitive type: " + VariantUtil::variant_type_to_string(type) +
                                    ", but got: " + VariantUtil::variant_type_to_string(primitive_type));
    }

    if (_value.size() < size_required) {
        return Status::VariantError("Value is too short, expected at least " + std::to_string(size_required) +
                                    " bytes for type " + VariantUtil::variant_type_to_string(type) +
                                    ", but got: " + std::to_string(_value.size()) + " bytes");
    }

    return Status::OK();
}

template <typename PrimitiveType>
StatusOr<PrimitiveType> VariantValue::get_primitive(VariantType type) const {
    RETURN_IF_ERROR(validate_primitive_type(type, sizeof(PrimitiveType) + kHeaderSizeBytes));

    PrimitiveType primitive_value{};
    memcpy(&primitive_value, _value.data() + kHeaderSizeBytes, sizeof(PrimitiveType));
    primitive_value = arrow::bit_util::FromLittleEndian(primitive_value);

    return primitive_value;
}

StatusOr<bool> VariantValue::get_bool() const {
    // extract the primitive type from the header
    VariantType primitive_type = static_cast<VariantType>(value_header());
    if (primitive_type == VariantType::BOOLEAN_TRUE) {
        return true;
    }
    if (primitive_type == VariantType::BOOLEAN_FALSE) {
        return false;
    }

    return Status::VariantError("Not a variant primitive boolean type with primitive type: " +
                                VariantUtil::variant_type_to_string(primitive_type));
}

StatusOr<int8_t> VariantValue::get_int8() const {
    return get_primitive<int8_t>(VariantType::INT8);
}

StatusOr<int16_t> VariantValue::get_int16() const {
    return get_primitive<int16_t>(VariantType::INT16);
}

StatusOr<int32_t> VariantValue::get_int32() const {
    return get_primitive<int32_t>(VariantType::INT32);
}

StatusOr<int64_t> VariantValue::get_int64() const {
    return get_primitive<int64_t>(VariantType::INT64);
}

StatusOr<float> VariantValue::get_float() const {
    return get_primitive<float>(VariantType::FLOAT);
}

StatusOr<double> VariantValue::get_double() const {
    return get_primitive<double>(VariantType::DOUBLE);
}

template <typename DecimalType>
StatusOr<VariantDecimalValue<DecimalType>> VariantValue::get_primitive_decimal(VariantType type) const {
    RETURN_IF_ERROR(validate_primitive_type(type, sizeof(DecimalType) + kHeaderSizeBytes + kDecimalScaleSizeBytes));

    uint8_t scale = _value[kHeaderSizeBytes];
    DecimalType decimal_value = 0;

    if constexpr (std::is_same_v<DecimalType, int128_t>) {
        // Handle int128_t using an array of two int64_t values
        std::array<int64_t, 2> low_high_bits;
        memcpy(&low_high_bits[0], _value.data() + 2, sizeof(int64_t));
        memcpy(&low_high_bits[1], _value.data() + 10, sizeof(int64_t));
        arrow::bit_util::little_endian::ToNative(low_high_bits);

        // Combine into int128_t
        memcpy(&decimal_value, low_high_bits.data(), sizeof(int128_t));
    } else {
        // For smaller types, use direct conversion
        memcpy(&decimal_value, _value.data() + kHeaderSizeBytes + kDecimalScaleSizeBytes, sizeof(DecimalType));
        decimal_value = arrow::bit_util::FromLittleEndian(decimal_value);
    }

    return VariantDecimalValue<DecimalType>{scale, decimal_value};
}

StatusOr<VariantDecimalValue<int32_t>> VariantValue::get_decimal4() const {
    return get_primitive_decimal<int32_t>(VariantType::DECIMAL4);
}

StatusOr<VariantDecimalValue<int64_t>> VariantValue::get_decimal8() const {
    return get_primitive_decimal<int64_t>(VariantType::DECIMAL8);
}

StatusOr<VariantDecimalValue<int128_t>> VariantValue::get_decimal16() const {
    return get_primitive_decimal<int128_t>(VariantType::DECIMAL16);
}

template <>
std::string VariantDecimalValue<int32_t>::to_string() const {
    return DecimalV3Cast::to_string<int32_t>(value, decimal_precision_limit<int32_t>, scale);
}
template <>
std::string VariantDecimalValue<int64_t>::to_string() const {
    return DecimalV3Cast::to_string<int64_t>(value, decimal_precision_limit<int64_t>, scale);
}
template <>
std::string VariantDecimalValue<int128_t>::to_string() const {
    return DecimalV3Cast::to_string<int128_t>(value, decimal_precision_limit<int128_t>, scale);
}

StatusOr<std::string_view> VariantValue::get_primitive_string_or_binary(VariantType type) const {
    // BINARY and STRING are both 4 byte little-endian size
    RETURN_IF_ERROR(validate_primitive_type(type, kHeaderSizeBytes + 4));

    uint32_t length = inline_read_little_endian_unsigned32(_value.data() + kHeaderSizeBytes, sizeof(uint32_t));
    if (_value.size() < length + kHeaderSizeBytes + 4) {
        return Status::VariantError("Invalid string value: too short for specified length");
    }

    return std::string_view(_value.data() + kHeaderSizeBytes + 4, length);
}

StatusOr<std::string_view> VariantValue::get_string() const {
    VariantValue::BasicType btype = basic_type();
    if (btype == VariantValue::BasicType::SHORT_STRING) {
        // The short string header value is the length of the string.
        uint8_t short_string_length = value_header();
        if (_value.size() < static_cast<size_t>(short_string_length + kHeaderSizeBytes)) {
            return Status::VariantError("Invalid short string: too short: " + std::to_string(_value.size()) +
                                        " for at least " + std::to_string(short_string_length + kHeaderSizeBytes));
        }

        return std::string_view(_value.data() + kHeaderSizeBytes, short_string_length);
    }

    if (btype == VariantValue::BasicType::PRIMITIVE) {
        return get_primitive_string_or_binary(VariantType::STRING);
    }

    return Status::VariantError("Required a string or a short string, but got: " + basic_type_to_string(btype));
}

StatusOr<std::string_view> VariantValue::get_binary() const {
    return get_primitive_string_or_binary(VariantType::BINARY);
}

StatusOr<int32_t> VariantValue::get_date() const {
    return get_primitive<int32_t>(VariantType::DATE);
}

StatusOr<int64_t> VariantValue::get_time_micros_ntz() const {
    return get_primitive<int64_t>(VariantType::TIME_NTZ);
}

StatusOr<int64_t> VariantValue::get_timestamp_micros() const {
    return get_primitive<int64_t>(VariantType::TIMESTAMP_TZ);
}

StatusOr<int64_t> VariantValue::get_timestamp_micros_ntz() const {
    return get_primitive<int64_t>(VariantType::TIMESTAMP_NTZ);
}

StatusOr<int64_t> VariantValue::get_timestamp_nanos_tz() const {
    return get_primitive<int64_t>(VariantType::TIMESTAMP_TZ_NANOS);
}

StatusOr<int64_t> VariantValue::get_timestamp_nanos_ntz() const {
    return get_primitive<int64_t>(VariantType::TIMESTAMP_NTZ_NANOS);
}

StatusOr<std::array<uint8_t, 16>> VariantValue::get_uuid() const {
    RETURN_IF_ERROR(validate_primitive_type(VariantType::UUID, 16 + kHeaderSizeBytes));

    std::array<uint8_t, 16> uuid_value;
    memcpy(uuid_value.data(), _value.data() + kHeaderSizeBytes, sizeof(uuid_value));
    return uuid_value;
}

StatusOr<uint32_t> VariantValue::num_elements() const {
    switch (VariantValue::BasicType btype = basic_type()) {
    case VariantValue::BasicType::OBJECT: {
        auto status = get_object_info();
        if (!status.ok()) {
            return status.status();
        }
        return status.value().num_elements;
    }
    case VariantValue::BasicType::ARRAY: {
        auto status = get_array_info();
        if (!status.ok()) {
            return status.status();
        }
        return status.value().num_elements;
    }
    default:
        return Status::VariantError("Cannot get number of elements for basic type: " + basic_type_to_string(btype));
    }
}

StatusOr<size_t> VariantValue::_encoded_size() const {
    size_t size = kHeaderSizeBytes;
    switch (basic_type()) {
    case BasicType::SHORT_STRING:
        size += value_header();
        break;
    case BasicType::OBJECT: {
        ASSIGN_OR_RETURN(const auto info, get_object_info());
        size = static_cast<size_t>(info.data_start_offset) +
               inline_read_little_endian_unsigned32(
                       _value.data() + info.offset_start_offset + info.num_elements * info.offset_size,
                       info.offset_size);
        break;
    }
    case BasicType::ARRAY: {
        ASSIGN_OR_RETURN(const auto info, get_array_info());
        size = static_cast<size_t>(info.data_start_offset) +
               inline_read_little_endian_unsigned32(
                       _value.data() + info.offset_start_offset + info.num_elements * info.offset_size,
                       info.offset_size);
        break;
    }
    case BasicType::PRIMITIVE:
        switch (type()) {
        case VariantType::NULL_TYPE:
        case VariantType::BOOLEAN_TRUE:
        case VariantType::BOOLEAN_FALSE:
            break;
        case VariantType::INT8:
            size += sizeof(int8_t);
            break;
        case VariantType::INT16:
            size += sizeof(int16_t);
            break;
        case VariantType::INT32:
        case VariantType::DATE:
        case VariantType::FLOAT:
            size += sizeof(int32_t);
            break;
        case VariantType::INT64:
        case VariantType::DOUBLE:
        case VariantType::TIMESTAMP_TZ:
        case VariantType::TIMESTAMP_NTZ:
        case VariantType::TIME_NTZ:
        case VariantType::TIMESTAMP_TZ_NANOS:
        case VariantType::TIMESTAMP_NTZ_NANOS:
            size += sizeof(int64_t);
            break;
        case VariantType::DECIMAL4:
            size += kDecimalScaleSizeBytes + sizeof(int32_t);
            break;
        case VariantType::DECIMAL8:
            size += kDecimalScaleSizeBytes + sizeof(int64_t);
            break;
        case VariantType::DECIMAL16:
            size += kDecimalScaleSizeBytes + sizeof(int128_t);
            break;
        case VariantType::UUID:
            size += 16;
            break;
        case VariantType::BINARY:
        case VariantType::STRING: {
            ASSIGN_OR_RETURN(auto payload, get_primitive_string_or_binary(type()));
            size += sizeof(uint32_t) + payload.size();
            break;
        }
        default:
            return Status::VariantError("Unknown variant primitive type");
        }
        break;
    }
    if (UNLIKELY(size > _value.size())) {
        return Status::VariantError("Truncated variant value");
    }
    return size;
}

StatusOr<VariantValue> VariantValue::get_object_by_key(const VariantMetadata& metadata, std::string_view key) const {
    ASSIGN_OR_RETURN(const VariantObjectInfo& info, get_object_info());
    // hint: used to speed up the lookup for non-unique dictionary
    // even if the flag is non-unique, the dictionary may still be unique in most cases
    // so we try hint=0 first, which means just return the first matched index
    // if failed, we try hint=(last matched index), which means return all matched indexes.

    KeyIndexVector dict_indexes;
    int32_t field_index = -1;

    auto search = [&](int from_index) {
        RETURN_IF_ERROR(metadata._get_index(key, (void*)&dict_indexes, from_index));
        if (dict_indexes.empty()) {
            return Status::OK();
        }
#define SEARCH_DICT_INDEX_SZ(sz)                                                                       \
    case sz: {                                                                                         \
        const char* id_base = _value.data() + info.id_start_offset;                                    \
        for (uint32_t i = 0; i < info.num_elements; i++) {                                             \
            uint32_t field_id = inline_read_little_endian_unsigned32_fixed_size<sz>(id_base + i * sz); \
            for (uint32_t dict_index : dict_indexes) {                                                 \
                if (field_id == dict_index) {                                                          \
                    field_index = i;                                                                   \
                    break;                                                                             \
                }                                                                                      \
            }                                                                                          \
            if (field_index != -1) {                                                                   \
                break;                                                                                 \
            }                                                                                          \
        }                                                                                              \
        break;                                                                                         \
    }

        switch (info.id_size) {
            SEARCH_DICT_INDEX_SZ(1);
            SEARCH_DICT_INDEX_SZ(2);
            SEARCH_DICT_INDEX_SZ(3);
            SEARCH_DICT_INDEX_SZ(4);
        }

        return Status::OK();
    };

    RETURN_IF_ERROR(search(0));

    // don't find key in the dict, then return null value.
    if (dict_indexes.empty()) {
        return VariantValue();
    }

    // but if not find field_index, and the dict is non-unique, we need to search again
    if (field_index == -1 && !metadata.is_sorted_and_unique()) {
        int from_index = dict_indexes[0] + 1;
        dict_indexes.clear();
        RETURN_IF_ERROR(search(from_index));
    }

    if (field_index == -1) {
        return VariantValue();
    }

    return get_object_field_at_index(static_cast<uint32_t>(field_index));
}

// Objects with at most this many fields are cheaper to look up key by key than to index against the dictionary.
static constexpr uint32_t kSmallObjectScanLimit = 4;

bool VariantValue::get_object_field_values(const VariantMetadata& metadata, const std::vector<std::string_view>& keys,
                                           std::vector<VariantValue>* values) const {
    const size_t num_keys = keys.size();
    values->assign(num_keys, VariantValue());

    auto info_status = get_object_info();
    if (!info_status.ok()) {
        return false;
    }
    const VariantObjectInfo& info = info_status.value();
    if (info.num_elements == 0) {
        // No fields at all: every key is absent.
        return true;
    }
    if (info.num_elements <= kSmallObjectScanLimit) {
        // A tiny object: its field-id list is shorter than the dictionary-sized position table, so reuse the
        // per-key lookup. It maps missing keys and lookup errors to the same empty value as the batched path.
        for (size_t k = 0; k < num_keys; k++) {
            auto value = get_object_by_key(metadata, keys[k]);
            if (value.ok()) {
                (*values)[k] = std::move(value).value();
            }
        }
        return true;
    }
    const uint32_t dict_sz = metadata.dict_size();

    // Map a dictionary index to the first object field that carries it. Scanning the field ids once here replaces a
    // full field-id scan for every key.
    constexpr uint32_t kNoPosition = std::numeric_limits<uint32_t>::max();
    // A small object (the common case) indexes its field ids on the stack: this runs once per row and a heap
    // allocation here would dominate narrow struct casts.
    constexpr size_t kMaxStackDictionary = 256;
    uint32_t stack_positions[kMaxStackDictionary];
    std::vector<uint32_t> heap_positions;
    uint32_t* id_to_position;
    if (dict_sz <= kMaxStackDictionary) {
        id_to_position = stack_positions;
        std::fill(id_to_position, id_to_position + dict_sz, kNoPosition);
    } else {
        heap_positions.assign(dict_sz, kNoPosition);
        id_to_position = heap_positions.data();
    }
    {
        const char* id_base = _value.data() + info.id_start_offset;
#define INDEX_FIELD_IDS(sz)                                                                            \
    case sz: {                                                                                         \
        for (uint32_t i = 0; i < info.num_elements; i++) {                                             \
            uint32_t field_id = inline_read_little_endian_unsigned32_fixed_size<sz>(id_base + i * sz); \
            if (field_id < dict_sz && id_to_position[field_id] == kNoPosition) {                       \
                id_to_position[field_id] = i;                                                          \
            }                                                                                          \
        }                                                                                              \
        break;                                                                                         \
    }
        switch (info.id_size) {
            INDEX_FIELD_IDS(1);
            INDEX_FIELD_IDS(2);
            INDEX_FIELD_IDS(3);
            INDEX_FIELD_IDS(4);
        }
#undef INDEX_FIELD_IDS
    }

    const bool sorted_unique = metadata.is_sorted_and_unique();
    KeyIndexVector indexes;
    KeyIndexVector more_indexes;
    for (size_t k = 0; k < num_keys; k++) {
        indexes.clear();
        if (!metadata._get_index(keys[k], &indexes, 0).ok() || indexes.empty()) {
            continue;
        }
        uint32_t position = indexes[0] < dict_sz ? id_to_position[indexes[0]] : kNoPosition;
        if (position == kNoPosition && !sorted_unique) {
            // A non-unique dictionary can hold the same key under several indexes; the field may be carried by any
            // of the later ones. The original per-key lookup retried from the next index when the first one missed.
            more_indexes.clear();
            if (metadata._get_index(keys[k], &more_indexes, indexes[0] + 1).ok()) {
                for (uint32_t index : more_indexes) {
                    if (index >= dict_sz || id_to_position[index] == kNoPosition) {
                        continue;
                    }
                    position = std::min(position, id_to_position[index]);
                }
            }
        }
        if (position == kNoPosition) {
            continue;
        }

        const uint32_t offset = inline_read_little_endian_unsigned32(
                _value.data() + info.offset_start_offset + position * info.offset_size, info.offset_size);
        const uint32_t final_offset = inline_read_little_endian_unsigned32(
                _value.data() + info.offset_start_offset + info.num_elements * info.offset_size, info.offset_size);
        if (offset >= final_offset) {
            continue;
        }
        // Object offsets follow field-name order, not necessarily physical value order: read the value's own
        // encoded size instead of subtracting the next field's offset.
        VariantValue field(_value.substr(info.data_start_offset + offset, final_offset - offset));
        auto size_status = field._encoded_size();
        if (!size_status.ok()) {
            continue;
        }
        (*values)[k] = VariantValue(field.raw().substr(0, size_status.value()));
    }
    return true;
}

StatusOr<VariantValue> VariantValue::get_object_field_at_index(uint32_t index) const {
    ASSIGN_OR_RETURN(const auto info, get_object_info());
    if (index >= info.num_elements) {
        return Status::VariantError("Variant object field index is out of bounds");
    }
    const uint32_t offset = inline_read_little_endian_unsigned32(
            _value.data() + info.offset_start_offset + index * info.offset_size, info.offset_size);
    const uint32_t final_offset = inline_read_little_endian_unsigned32(
            _value.data() + info.offset_start_offset + info.num_elements * info.offset_size, info.offset_size);
    if (offset >= final_offset) {
        return Status::VariantError("Offset is out of bounds: " + std::to_string(offset) +
                                    ", data_start_offset: " + std::to_string(info.data_start_offset) +
                                    ", value_size: " + std::to_string(_value.size()));
    }

    // Object offsets follow field-name order, not necessarily physical value order.
    // Read the value's own encoded size instead of subtracting the next field's offset.
    VariantValue field(_value.substr(info.data_start_offset + offset, final_offset - offset));
    ASSIGN_OR_RETURN(size_t size, field._encoded_size());
    return VariantValue(field.raw().substr(0, size));
}

StatusOr<VariantValue> VariantValue::get_element_at_index(const VariantMetadata& metadata, uint32_t index) const {
    auto array_info_status = get_array_info();
    if (!array_info_status.ok()) {
        return array_info_status.status();
    }

    const auto& info = array_info_status.value();
    if (index >= info.num_elements) {
        // if you access out-of-bounds index, just return a null variant value
        // it does not mean error, and usually it is the normal case.
        return VariantValue();
    }

    uint32_t offset = inline_read_little_endian_unsigned32(
            _value.data() + info.offset_start_offset + index * info.offset_size, info.offset_size);
    const uint32_t end_offset = inline_read_little_endian_unsigned32(
            _value.data() + info.offset_start_offset + (index + 1) * info.offset_size, info.offset_size);
    if (offset >= end_offset || end_offset > _value.size() - info.data_start_offset) {
        return Status::VariantError("Offset is out of bounds: " + std::to_string(offset) +
                                    ", data_start_offset: " + std::to_string(info.data_start_offset) +
                                    ", value_size: " + std::to_string(_value.size()));
    }

    const std::string_view element_value = _value.substr(info.data_start_offset + offset, end_offset - offset);
    return VariantValue{element_value};
}

static std::string epoch_day_to_date(int32_t epoch_days) {
    std::time_t raw_time = static_cast<std::time_t>(epoch_days) * 86400; // to seconds
    std::tm tm_buf{};
    if (gmtime_r(&raw_time, &tm_buf) == nullptr) {
        return {};
    }
    char buffer[11];
    std::strftime(buffer, sizeof(buffer), "%Y-%m-%d", &tm_buf);
    return buffer;
}

// Escape a string according to JSON specification (RFC 8259)
static std::string escape_json_string(const std::string_view str) {
    std::stringstream ss;
    for (unsigned char c : str) {
        switch (c) {
        case '"':
            ss << "\\\"";
            break;
        case '\\':
            ss << "\\\\";
            break;
        case '\b':
            ss << "\\b";
            break;
        case '\f':
            ss << "\\f";
            break;
        case '\n':
            ss << "\\n";
            break;
        case '\r':
            ss << "\\r";
            break;
        case '\t':
            ss << "\\t";
            break;
        default:
            // Control characters (U+0000 through U+001F) must be escaped
            if (c < 0x20) {
                ss << "\\u" << std::hex << std::setw(4) << std::setfill('0') << static_cast<int>(c);
            } else {
                ss << c;
            }
            break;
        }
    }
    return ss.str();
}

void append_quoted_string(std::stringstream& ss, const std::string_view str) {
    ss << '"' << escape_json_string(str) << '"';
}

std::string remove_trailing_zeros(const std::string& str) {
    const size_t dot_pos = str.find('.');
    if (dot_pos == std::string::npos) {
        return str;
    }

    const size_t last_nonzero = str.find_last_not_of('0');
    if (last_nonzero == dot_pos) {
        return str.substr(0, dot_pos + 2); // Keep ".0"
    }
    if (last_nonzero != std::string::npos && last_nonzero > dot_pos) {
        return str.substr(0, last_nonzero + 1);
    }

    return str;
}

template <typename FloatType>
static std::string float_to_json_string_impl(FloatType value) {
    if (!std::isfinite(value)) {
        return "null";
    }

    // Print the shortest digits that parse back to the same value: a fixed max_digits10 precision prints digits the
    // value never had, such as 1.0000000000000001e+300 for 1e300. Choose between fixed and scientific notation as
    // "%.{max_digits10}g" does, so 2^64 stays 1.8446744073709552e+19 and 100 stays 100.0.
    constexpr int kMaxDigits = std::is_same_v<FloatType, float> ? std::numeric_limits<float>::max_digits10
                                                                : std::numeric_limits<double>::max_digits10;
    char buffer[64];
    auto [sci_end, sci_ec] = std::to_chars(buffer, buffer + sizeof(buffer), value, std::chars_format::scientific);
    if (sci_ec != std::errc()) {
        return "null";
    }
    std::string result(buffer, sci_end - buffer);
    const size_t e_pos = result.find('e');
    const int exponent = e_pos == std::string::npos ? 0 : std::atoi(result.c_str() + e_pos + 1);
    if (exponent >= -4 && exponent < kMaxDigits) {
        auto [fixed_end, fixed_ec] = std::to_chars(buffer, buffer + sizeof(buffer), value, std::chars_format::fixed);
        if (fixed_ec != std::errc()) {
            return "null";
        }
        result.assign(buffer, fixed_end - buffer);
    }
    if (result.find('.') == std::string::npos && result.find('e') == std::string::npos &&
        result.find('E') == std::string::npos) {
        result += ".0";
    }

    return result;
}

// Splits microseconds since the epoch into whole seconds and a non-negative microsecond part, so that instants
// before 1970 keep their value: -1 us is (-1 s, 999999 us), not (0 s, -1 us).
static TimestampValue timestamp_from_epoch_micros(int64_t micros) {
    int64_t seconds = micros / 1000000;
    int64_t microseconds = micros % 1000000;
    if (microseconds < 0) {
        seconds -= 1;
        microseconds += 1000000;
    }
    TimestampValue tsv{};
    tsv.from_unix_second(seconds, microseconds);
    return tsv;
}

// Formats an instant given in nanoseconds since the epoch; the fraction keeps up to nine digits, without trailing zeros.
static std::string format_timestamp_nanos(int64_t nanos, const char* format, const cctz::time_zone& zone) {
    const std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds> instant{
            std::chrono::nanoseconds(nanos)};
    return cctz::format(format, instant, zone);
}

Status VariantUtil::variant_to_json(const VariantMetadata& metadata, const VariantValue& variant,
                                    std::stringstream& json_str, cctz::time_zone timezone) {
    switch (variant.type()) {
    case VariantType::NULL_TYPE:
        json_str << "null";
        break;
    case VariantType::BOOLEAN_TRUE:
    case VariantType::BOOLEAN_FALSE: {
        ASSIGN_OR_RETURN(bool res, variant.get_bool());
        json_str << (res ? "true" : "false");
        break;
    }
    case VariantType::INT8: {
        ASSIGN_OR_RETURN(int8_t value, variant.get_int8());
        json_str << std::to_string(value);
        break;
    }
    case VariantType::INT16: {
        ASSIGN_OR_RETURN(int16_t value, variant.get_int16());
        json_str << std::to_string(value);
        break;
    }
    case VariantType::INT32: {
        ASSIGN_OR_RETURN(int32_t value, variant.get_int32());
        json_str << std::to_string(value);
        break;
    }
    case VariantType::INT64: {
        ASSIGN_OR_RETURN(int64_t value, variant.get_int64());
        json_str << std::to_string(value);
        break;
    }
    case VariantType::FLOAT: {
        ASSIGN_OR_RETURN(float f, variant.get_float());
        json_str << float_to_json_string_impl(f);
        break;
    }
    case VariantType::DOUBLE: {
        ASSIGN_OR_RETURN(double d, variant.get_double());
        json_str << float_to_json_string_impl(d);
        break;
    }
    case VariantType::DECIMAL4: {
        ASSIGN_OR_RETURN(VariantDecimalValue<int32_t> decimal, variant.get_decimal4());
        json_str << remove_trailing_zeros(decimal.to_string());
        break;
    }
    case VariantType::DECIMAL8: {
        ASSIGN_OR_RETURN(VariantDecimalValue<int64_t> decimal, variant.get_decimal8());
        json_str << remove_trailing_zeros(decimal.to_string());
        break;
    }
    case VariantType::DECIMAL16: {
        ASSIGN_OR_RETURN(VariantDecimalValue<int128_t> decimal, variant.get_decimal16());
        json_str << remove_trailing_zeros(decimal.to_string());
        break;
    }
    case VariantType::STRING: {
        ASSIGN_OR_RETURN(const std::string_view str_view, variant.get_string());
        append_quoted_string(json_str, str_view);
        break;
    }
    case VariantType::BINARY: {
        ASSIGN_OR_RETURN(const std::string_view binary, variant.get_binary());
        const std::string binary_str(binary.data(), binary.size());
        std::string encoded;
        base64_encode(binary_str, &encoded);
        append_quoted_string(json_str, encoded);
        break;
    }
    case VariantType::UUID: {
        ASSIGN_OR_RETURN(const auto uuid_arr, variant.get_uuid());
        boost::uuids::uuid uuid{};
        for (size_t i = 0; i < uuid.size(); ++i) {
            uuid.data[i] = uuid_arr[i];
        }
        append_quoted_string(json_str, boost::uuids::to_string(uuid));
        break;
    }
    case VariantType::DATE: {
        ASSIGN_OR_RETURN(int32_t date, variant.get_date());
        std::string date_str = epoch_day_to_date(date);
        append_quoted_string(json_str, date_str);
        break;
    }
    case VariantType::TIMESTAMP_TZ: {
        ASSIGN_OR_RETURN(const int64_t timestamp_micros, variant.get_timestamp_micros());
        const TimestampValue tsv = timestamp_from_epoch_micros(timestamp_micros);
        std::string timestamp_str = timestamp::to_string_with_timezone<false, false>(tsv.timestamp(), timezone);
        append_quoted_string(json_str, timestamp_str);
        break;
    }
    case VariantType::TIMESTAMP_NTZ: {
        ASSIGN_OR_RETURN(const int64_t timestamp_micros, variant.get_timestamp_micros_ntz());
        const TimestampValue tsv = timestamp_from_epoch_micros(timestamp_micros);
        std::string timestamp_str = tsv.to_string(false);
        append_quoted_string(json_str, timestamp_str);
        break;
    }
    case VariantType::TIMESTAMP_TZ_NANOS: {
        ASSIGN_OR_RETURN(const int64_t timestamp_nanos, variant.get_timestamp_nanos_tz());
        append_quoted_string(json_str, format_timestamp_nanos(timestamp_nanos, "%Y-%m-%d %H:%M:%E*S%Ez", timezone));
        break;
    }
    case VariantType::TIMESTAMP_NTZ_NANOS: {
        ASSIGN_OR_RETURN(const int64_t timestamp_nanos, variant.get_timestamp_nanos_ntz());
        append_quoted_string(json_str,
                             format_timestamp_nanos(timestamp_nanos, "%Y-%m-%d %H:%M:%E*S", cctz::utc_time_zone()));
        break;
    }
    case VariantType::TIME_NTZ: {
        ASSIGN_OR_RETURN(const int64_t time_micros, variant.get_time_micros_ntz());
        if (time_micros < 0 || time_micros >= 86400LL * 1000000) {
            return Status::VariantError("Variant TIME is out of range: " + std::to_string(time_micros));
        }
        const int64_t seconds = time_micros / 1000000;
        std::string time_str = fmt::format("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
        if (const int64_t micros = time_micros % 1000000; micros != 0) {
            // the fraction keeps up to six digits, without trailing zeros
            std::string fraction = fmt::format("{:06}", micros);
            fraction.erase(fraction.find_last_not_of('0') + 1);
            time_str += "." + fraction;
        }
        append_quoted_string(json_str, time_str);
        break;
    }
    case VariantType::OBJECT: {
        auto info = variant.get_object_info();
        if (!info.ok()) {
            return info.status();
        }
        const std::string_view& value = variant.raw();
        const auto& [num_elements, id_start_offset, id_size, offset_start_offset, offset_size, data_start_offset] =
                info.value();
        json_str << "{";
        for (size_t i = 0; i < num_elements; ++i) {
            if (i > 0) {
                json_str << ",";
            }

            uint32_t id = inline_read_little_endian_unsigned32(value.data() + id_start_offset + i * id_size, id_size);
            uint32_t offset = inline_read_little_endian_unsigned32(value.data() + offset_start_offset + i * offset_size,
                                                                   offset_size);
            auto key = metadata.get_key(id);
            if (!key.ok()) {
                return key.status();
            }

            json_str << "\"" << escape_json_string(*key) << "\":";

            if (uint32_t next_pos = data_start_offset + offset; next_pos < value.size()) {
                std::string_view next_value = value.substr(next_pos, value.size() - next_pos);
                // Recursively convert the next value to JSON
                auto status = variant_to_json(metadata, VariantValue{next_value}, json_str, timezone);
                if (!status.ok()) {
                    return status;
                }
            } else {
                return Status::InternalError("Invalid offset in object: " + std::to_string(offset));
            }
        }
        json_str << "}";
        break;
    }
    case VariantType::ARRAY: {
        auto info = variant.get_array_info();
        if (!info.ok()) {
            return info.status();
        }
        const std::string_view& value = variant.raw();
        const auto& [num_elements, offset_size, offset_start_offset, data_start_offset] = info.value();
        json_str << "[";
        for (size_t i = 0; i < num_elements; ++i) {
            if (i > 0) {
                json_str << ",";
            }

            uint32_t offset = inline_read_little_endian_unsigned32(value.data() + offset_start_offset + i * offset_size,
                                                                   offset_size);
            if (uint32_t next_pos = data_start_offset + offset; next_pos < value.size()) {
                std::string_view next_value = value.substr(next_pos, value.size() - next_pos);
                // Recursively convert the next value to JSON
                auto status = variant_to_json(metadata, VariantValue{next_value}, json_str, timezone);
                if (!status.ok()) {
                    return status;
                }
            } else {
                return Status::InternalError("Invalid offset in array: " + std::to_string(offset));
            }
        }
        json_str << "]";
        break;
    }
    default:
        return Status::NotSupported("Unsupported variant type: " + VariantUtil::variant_type_to_string(variant.type()));
    }

    return Status::OK();
}

} // namespace starrocks
