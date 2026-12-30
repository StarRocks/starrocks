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

#include "connector/common/decimal_range_checker.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "types/datum.h"

namespace starrocks::connector {

namespace {

TypeDescriptor decimal(LogicalType type, int precision, int scale) {
    return TypeDescriptor::create_decimalv3_type(type, precision, scale);
}

// Checks a column "c" of `type`, which is declared as `declared_type`
Status check(ColumnPtr column, const TypeDescriptor& type, const TypeDescriptor& declared_type) {
    auto checkers = DecimalRangeChecker::create({"id", "c"}, ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC, type}),
                                                {{"c", declared_type.to_thrift()}});
    EXPECT_EQ(1, checkers.size());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_const_column<TYPE_INT>(1, column->size()), 0);
    chunk.append_column(std::move(column), 1);
    RETURN_IF_ERROR(checkers[0].init());
    return checkers[0].check(&chunk);
}

ColumnPtr create_column(const TypeDescriptor& type, const std::vector<Datum>& values) {
    auto column = ColumnHelper::create_column(type, true);
    for (const auto& value : values) {
        column->append_datum(value);
    }
    return column;
}

template <typename CppType>
void test_scalar(LogicalType type) {
    const int limit = decimal_precision_limit<CppType>;
    const auto source_type = decimal(type, limit, 2);
    const auto declared_type = decimal(type, 7, 2);
    const auto check_value = [&](CppType value) {
        return check(create_column(source_type, {Datum(CppType(1)), Datum(), Datum(value)}), source_type,
                     declared_type);
    };
    EXPECT_OK(check_value(9999999));
    EXPECT_OK(check_value(-9999999));
    auto status = check_value(10000000);
    ASSERT_TRUE(status.is_invalid_argument()) << status;
    EXPECT_EQ("Decimal '100000.00' is out of range. The type of 'c' is DECIMAL(7,2)", status.message());
    EXPECT_EQ("Decimal '-123456.78' is out of range. The type of 'c' is DECIMAL(7,2)",
              check_value(-12345678).message());

    // What a cast that overflows the storage type gives
    const CppType past_limit = get_scale_factor<CppType>(limit);
    const std::string digits = "1" + std::string(limit - 2, '0') + ".00";
    EXPECT_EQ("Decimal '" + digits + "' or greater is out of range. The type of 'c' is DECIMAL(7,2)",
              check_value(past_limit).message());
    EXPECT_EQ("Decimal '-" + digits + "' or less is out of range. The type of 'c' is DECIMAL(7,2)",
              check_value(-past_limit).message());
}

} // namespace

TEST(DecimalRangeCheckerTest, Scalar) {
    test_scalar<int32_t>(TYPE_DECIMAL32);
    test_scalar<int64_t>(TYPE_DECIMAL64);
    test_scalar<int128_t>(TYPE_DECIMAL128);
    test_scalar<int256_t>(TYPE_DECIMAL256);
}

TEST(DecimalRangeCheckerTest, ConstantAndNotNullable) {
    const auto type = decimal(TYPE_DECIMAL32, 7, 2);
    auto column = ColumnHelper::create_column(type, false);
    column->append_datum(Datum(int32_t(12345678)));
    EXPECT_FALSE(check(column->clone(), type, type).ok());
    EXPECT_FALSE(check(ConstColumn::create(std::move(column), 3), type, type).ok());
    EXPECT_OK(check(ColumnHelper::create_const_null_column(3), type, type));
    EXPECT_OK(check(ColumnHelper::create_column(type, true), type, type));
}

TEST(DecimalRangeCheckerTest, ValueOfNullRowIsIgnored) {
    const auto type = decimal(TYPE_DECIMAL32, 7, 2);
    auto data = ColumnHelper::create_column(type, false);
    data->append_datum(Datum(int32_t(12345678)));
    data->append_datum(Datum(int32_t(1)));
    auto nulls = NullColumn::create();
    nulls->append(1);
    nulls->append(0);
    ColumnPtr decimals = NullableColumn::create(std::move(data), std::move(nulls));
    EXPECT_OK(check(decimals, type, type));

    // Nor are the fields of a NULL STRUCT checked, which may not be NULL
    auto field = ColumnHelper::create_column(type, true);
    field->append_datum(Datum(int32_t(12345678)));
    field->append_datum(Datum(int32_t(1)));
    MutableColumns fields;
    fields.emplace_back(std::move(field));
    auto struct_nulls = NullColumn::create();
    struct_nulls->append(1);
    struct_nulls->append(0);
    const auto struct_type = TypeDescriptor::create_struct_type({"f"}, {type});
    ColumnPtr structs = NullableColumn::create(StructColumn::create(std::move(fields), std::vector<std::string>{"f"}),
                                               std::move(struct_nulls));
    EXPECT_OK(check(structs, struct_type, struct_type));
}

TEST(DecimalRangeCheckerTest, Nested) {
    const auto type = decimal(TYPE_DECIMAL32, 9, 2);
    const auto declared_type = decimal(TYPE_DECIMAL32, 7, 2);
    const std::string message = "Decimal '123456.78' is out of range. The type of 'c' is DECIMAL(7,2)";
    const Datum good(int32_t(1));
    const Datum bad(int32_t(12345678));

    const auto array = [](const TypeDescriptor& item) { return TypeDescriptor::create_array_type(item); };
    EXPECT_OK(check(create_column(array(type), {Datum(DatumArray{good}), Datum()}), array(type), array(declared_type)));
    EXPECT_EQ(message, check(create_column(array(type), {Datum(DatumArray{good, Datum()}), Datum(DatumArray{}),
                                                         Datum(DatumArray{good, bad})}),
                             array(type), array(declared_type))
                               .message());

    const auto map = [](const TypeDescriptor& key, const TypeDescriptor& value) {
        return TypeDescriptor::create_map_type(key, value);
    };
    DatumMap bad_value;
    bad_value[int32_t(1)] = bad;
    EXPECT_EQ(message, check(create_column(map(TYPE_INT_DESC, type), {Datum(DatumMap{}), Datum(bad_value)}),
                             map(TYPE_INT_DESC, type), map(TYPE_INT_DESC, declared_type))
                               .message());
    DatumMap bad_key;
    bad_key[int32_t(12345678)] = Datum(int32_t(1));
    EXPECT_EQ(message, check(create_column(map(type, TYPE_INT_DESC), {Datum(bad_key)}), map(type, TYPE_INT_DESC),
                             map(declared_type, TYPE_INT_DESC))
                               .message());

    const auto nested = [&](const TypeDescriptor& leaf) {
        return array(TypeDescriptor::create_struct_type({"i", "d"}, {TYPE_INT_DESC, leaf}));
    };
    const Datum good_struct(DatumStruct{Datum(int32_t(12345678)), good});
    const Datum bad_struct(DatumStruct{Datum(int32_t(1)), bad});
    EXPECT_OK(
            check(create_column(nested(type), {Datum(DatumArray{good_struct})}), nested(type), nested(declared_type)));
    EXPECT_EQ(message, check(create_column(nested(type), {Datum(DatumArray{good_struct, bad_struct})}), nested(type),
                             nested(declared_type))
                               .message());
}

} // namespace starrocks::connector
