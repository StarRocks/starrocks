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

#include "util/variant_converter.h"

#include <gtest/gtest.h>

#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>

#include "cctz/time_zone.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "types/logical_type.h"
#include "types/variant.h"
#include "types/variant_value.h"

namespace starrocks {
namespace {

uint8_t primitive_header(VariantType type) {
    return static_cast<uint8_t>(type) << 2;
}

template <typename T>
std::string encode_primitive(VariantType type, T value) {
    std::string bytes(1 + sizeof(T), '\0');
    bytes[0] = static_cast<char>(primitive_header(type));
    memcpy(bytes.data() + 1, &value, sizeof(T)); // little-endian host
    return bytes;
}

template <typename T>
std::string encode_decimal(VariantType type, uint8_t scale, T value) {
    std::string bytes(2 + sizeof(T), '\0');
    bytes[0] = static_cast<char>(primitive_header(type));
    bytes[1] = static_cast<char>(scale);
    // Little-endian two's complement; int128 is written low 64 bits first.
    for (size_t i = 0; i < sizeof(T); ++i) {
        bytes[2 + i] = static_cast<char>(static_cast<uint8_t>(value >> (8 * i)));
    }
    return bytes;
}

VariantRowValue make_variant_row(std::string value_bytes) {
    return VariantRowValue(VariantMetadata::kEmptyMetadata, std::string_view(value_bytes));
}

// Casts one encoded variant value both strictly and leniently. nullopt means the cast must fail: an error
// when strict, NULL otherwise.
template <LogicalType Type>
void check_value_cast(const std::string& encoding, std::optional<RunTimeCppType<Type>> expected) {
    auto value = make_variant_row(encoding);
    ColumnBuilder<Type> strict_builder(1);
    auto strict_status = cast_variant_value_to<Type, true>(value, cctz::utc_time_zone(), strict_builder);
    ASSERT_EQ(expected.has_value(), strict_status.ok()) << strict_status;
    if (expected.has_value()) {
        auto strict_column = strict_builder.build(false);
        ASSERT_EQ(1, strict_column->size());
        ASSERT_FALSE(strict_column->is_null(0));
        EXPECT_EQ(expected.value(), ColumnHelper::cast_to_raw<Type>(strict_column.get())->get_data()[0]);
    }

    ColumnBuilder<Type> nullable_builder(1);
    auto status = cast_variant_value_to<Type, false>(value, cctz::utc_time_zone(), nullable_builder);
    ASSERT_TRUE(status.ok()) << status;
    auto column = nullable_builder.build(false);
    ASSERT_EQ(1, column->size());
    ASSERT_EQ(!expected.has_value(), column->is_null(0));
    if (expected.has_value()) {
        EXPECT_EQ(expected.value(), ColumnHelper::cast_to_raw<Type>(column.get())->get_data()[0]);
    }
}

TEST(VariantConverterTest, CastIntegerNumbersInRange) {
    check_value_cast<TYPE_TINYINT>(encode_primitive<int64_t>(VariantType::INT64, 127), 127);
    check_value_cast<TYPE_TINYINT>(encode_primitive<int64_t>(VariantType::INT64, -128), -128);
    check_value_cast<TYPE_SMALLINT>(encode_primitive<int32_t>(VariantType::INT32, 32767), 32767);
    check_value_cast<TYPE_SMALLINT>(encode_primitive<int16_t>(VariantType::INT16, -32768), -32768);
    check_value_cast<TYPE_INT>(encode_primitive<int64_t>(VariantType::INT64, std::numeric_limits<int32_t>::max()),
                               std::numeric_limits<int32_t>::max());
    check_value_cast<TYPE_INT>(encode_primitive<int64_t>(VariantType::INT64, std::numeric_limits<int32_t>::min()),
                               std::numeric_limits<int32_t>::min());
    check_value_cast<TYPE_BIGINT>(encode_primitive<int64_t>(VariantType::INT64, std::numeric_limits<int64_t>::max()),
                                  std::numeric_limits<int64_t>::max());
    check_value_cast<TYPE_LARGEINT>(encode_primitive<int64_t>(VariantType::INT64, std::numeric_limits<int64_t>::min()),
                                    std::numeric_limits<int64_t>::min());
    check_value_cast<TYPE_INT>(encode_primitive<int8_t>(VariantType::INT8, -5), -5);
    check_value_cast<TYPE_DOUBLE>(encode_primitive<int64_t>(VariantType::INT64, 4294967297LL), 4294967297.0);
}

TEST(VariantConverterTest, RejectOverflowIntegerNumbers) {
    check_value_cast<TYPE_INT>(encode_primitive<int64_t>(VariantType::INT64, 4294967297LL), std::nullopt);
    check_value_cast<TYPE_INT>(encode_primitive<int64_t>(VariantType::INT64, 2147483648LL), std::nullopt);
    check_value_cast<TYPE_INT>(encode_primitive<int64_t>(VariantType::INT64, -2147483649LL), std::nullopt);
    check_value_cast<TYPE_INT>(encode_primitive<int64_t>(VariantType::INT64, std::numeric_limits<int64_t>::max()),
                               std::nullopt);
    check_value_cast<TYPE_SMALLINT>(encode_primitive<int32_t>(VariantType::INT32, 65537), std::nullopt);
    check_value_cast<TYPE_SMALLINT>(encode_primitive<int32_t>(VariantType::INT32, -32769), std::nullopt);
    check_value_cast<TYPE_TINYINT>(encode_primitive<int16_t>(VariantType::INT16, 257), std::nullopt);
    check_value_cast<TYPE_TINYINT>(encode_primitive<int16_t>(VariantType::INT16, 128), std::nullopt);
    check_value_cast<TYPE_TINYINT>(encode_primitive<int32_t>(VariantType::INT32, -129), std::nullopt);
}

TEST(VariantConverterTest, CastFloatingPointNumbers) {
    check_value_cast<TYPE_INT>(encode_primitive<double>(VariantType::DOUBLE, 3.9), 3);
    check_value_cast<TYPE_INT>(encode_primitive<double>(VariantType::DOUBLE, -3.9), -3);
    check_value_cast<TYPE_TINYINT>(encode_primitive<double>(VariantType::DOUBLE, 127.5), 127);
    check_value_cast<TYPE_TINYINT>(encode_primitive<double>(VariantType::DOUBLE, -128.0), -128);
    check_value_cast<TYPE_BIGINT>(encode_primitive<double>(VariantType::DOUBLE, -9223372036854775808.0),
                                  std::numeric_limits<int64_t>::min());
    check_value_cast<TYPE_INT>(encode_primitive<float>(VariantType::FLOAT, 2.5f), 2);
    check_value_cast<TYPE_FLOAT>(encode_primitive<double>(VariantType::DOUBLE, 2.5), 2.5f);
    check_value_cast<TYPE_DOUBLE>(encode_primitive<float>(VariantType::FLOAT, 2.5f), 2.5);
}

TEST(VariantConverterTest, RejectOverflowAndNonFiniteFloatingPointNumbers) {
    constexpr double nan = std::numeric_limits<double>::quiet_NaN();
    constexpr double inf = std::numeric_limits<double>::infinity();
    check_value_cast<TYPE_INT>(encode_primitive<double>(VariantType::DOUBLE, 1e20), std::nullopt);
    check_value_cast<TYPE_INT>(encode_primitive<double>(VariantType::DOUBLE, 2147483648.0), std::nullopt);
    check_value_cast<TYPE_TINYINT>(encode_primitive<double>(VariantType::DOUBLE, 128.0), std::nullopt);
    check_value_cast<TYPE_TINYINT>(encode_primitive<double>(VariantType::DOUBLE, -128.5), std::nullopt);
    // 2^63 rounds from INT64_MAX in double; it must not slip through as in range.
    check_value_cast<TYPE_BIGINT>(encode_primitive<double>(VariantType::DOUBLE, 9223372036854775808.0), std::nullopt);
    check_value_cast<TYPE_BIGINT>(encode_primitive<float>(VariantType::FLOAT, 1e30f), std::nullopt);
    for (double v : {nan, inf, -inf}) {
        check_value_cast<TYPE_INT>(encode_primitive<double>(VariantType::DOUBLE, v), std::nullopt);
        check_value_cast<TYPE_BIGINT>(encode_primitive<double>(VariantType::DOUBLE, v), std::nullopt);
        check_value_cast<TYPE_LARGEINT>(encode_primitive<double>(VariantType::DOUBLE, v), std::nullopt);
    }
    // Like CAST(DOUBLE AS FLOAT): out of FLOAT's range is a failure.
    check_value_cast<TYPE_FLOAT>(encode_primitive<double>(VariantType::DOUBLE, 1e300), std::nullopt);
    check_value_cast<TYPE_FLOAT>(encode_primitive<double>(VariantType::DOUBLE, -inf), std::nullopt);
}

TEST(VariantConverterTest, CastDecimalNumbers) {
    // DECIMAL4 12.34 -> truncated to 12
    check_value_cast<TYPE_TINYINT>(encode_decimal<int32_t>(VariantType::DECIMAL4, 2, 1234), 12);
    check_value_cast<TYPE_INT>(encode_decimal<int32_t>(VariantType::DECIMAL4, 2, -1299), -12);
    check_value_cast<TYPE_TINYINT>(encode_decimal<int32_t>(VariantType::DECIMAL4, 0, 127), 127);
    // 128.99 truncates to 128, which does not fit TINYINT; 127.99 truncates to 127, which does.
    check_value_cast<TYPE_TINYINT>(encode_decimal<int32_t>(VariantType::DECIMAL4, 2, 12899), std::nullopt);
    check_value_cast<TYPE_TINYINT>(encode_decimal<int32_t>(VariantType::DECIMAL4, 2, 12799), 127);
    check_value_cast<TYPE_TINYINT>(encode_decimal<int32_t>(VariantType::DECIMAL4, 0, 300), std::nullopt);
    check_value_cast<TYPE_INT>(encode_decimal<int64_t>(VariantType::DECIMAL8, 0, 4294967297LL), std::nullopt);
    check_value_cast<TYPE_BIGINT>(encode_decimal<int64_t>(VariantType::DECIMAL8, 1, 42949672970LL), 4294967297LL);

    int128_t big = static_cast<int128_t>(std::numeric_limits<int64_t>::max()) + 1;
    check_value_cast<TYPE_BIGINT>(encode_decimal<int128_t>(VariantType::DECIMAL16, 0, big), std::nullopt);
    check_value_cast<TYPE_LARGEINT>(encode_decimal<int128_t>(VariantType::DECIMAL16, 0, big), big);
    check_value_cast<TYPE_BIGINT>(encode_decimal<int128_t>(VariantType::DECIMAL16, 1, big), big / 10);
    check_value_cast<TYPE_SMALLINT>(encode_decimal<int128_t>(VariantType::DECIMAL16, 0, -32769), std::nullopt);

    check_value_cast<TYPE_DOUBLE>(encode_decimal<int32_t>(VariantType::DECIMAL4, 2, 1234), 12.34);
}

TEST(VariantConverterTest, CastBooleanNumbers) {
    check_value_cast<TYPE_TINYINT>(std::string(1, static_cast<char>(primitive_header(VariantType::BOOLEAN_TRUE))), 1);
    check_value_cast<TYPE_INT>(std::string(1, static_cast<char>(primitive_header(VariantType::BOOLEAN_FALSE))), 0);
}

} // namespace
} // namespace starrocks
