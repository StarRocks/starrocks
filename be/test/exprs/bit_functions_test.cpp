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

#include "exprs/bit_functions.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <limits>

#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/vectorized_fwd.h"
#include "exprs/function_context.h"
#include "types/logical_type.h"

namespace starrocks {

class BitFunctionsTest : public ::testing::Test {
public:
    template <LogicalType Type>
    static ColumnPtr bit_count(const std::vector<RunTimeCppType<Type>>& values) {
        auto column = RunTimeColumnType<Type>::create();
        for (const auto& value : values) {
            column->append(value);
        }
        Columns columns{std::move(column)};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        return BitFunctions::bitCount<Type>(ctx.get(), columns).value();
    }

    template <LogicalType Type>
    static void expect_bit_count(const std::vector<RunTimeCppType<Type>>& values,
                                 const std::vector<int32_t>& expected) {
        ColumnPtr result = bit_count<Type>(values);
        ASSERT_EQ(values.size(), result->size());
        auto counts = ColumnHelper::cast_to<TYPE_INT>(result);
        for (size_t i = 0; i < expected.size(); i++) {
            EXPECT_EQ(expected[i], counts->immutable_data()[i]) << "row " << i;
        }
    }
};

TEST_F(BitFunctionsTest, bitCountTinyInt) {
    expect_bit_count<TYPE_TINYINT>({0, 1, 2, 3, 127, -1, -128}, {0, 1, 1, 2, 7, 8, 1});
}

TEST_F(BitFunctionsTest, bitCountSmallInt) {
    expect_bit_count<TYPE_SMALLINT>({0, 1, 255, std::numeric_limits<int16_t>::max(), -1,
                                     std::numeric_limits<int16_t>::min()},
                                    {0, 1, 8, 15, 16, 1});
}

TEST_F(BitFunctionsTest, bitCountInt) {
    expect_bit_count<TYPE_INT>({0, 1, 0x0F0F0F0F, std::numeric_limits<int32_t>::max(), -1,
                                std::numeric_limits<int32_t>::min()},
                               {0, 1, 16, 31, 32, 1});
}

TEST_F(BitFunctionsTest, bitCountBigInt) {
    expect_bit_count<TYPE_BIGINT>({0, 1, 0x0F0F0F0F0F0F0F0FL, std::numeric_limits<int64_t>::max(), -1,
                                   std::numeric_limits<int64_t>::min()},
                                  {0, 1, 32, 63, 64, 1});
}

TEST_F(BitFunctionsTest, bitCountLargeInt) {
    const __int128_t all_ones = ~static_cast<__int128_t>(0);
    const __int128_t high_bit = static_cast<__int128_t>(1) << 100;
    const __int128_t int64_max = std::numeric_limits<int64_t>::max();
    expect_bit_count<TYPE_LARGEINT>({0, 1, int64_max, high_bit, high_bit + 1, all_ones}, {0, 1, 63, 1, 2, 128});
}

TEST_F(BitFunctionsTest, bitCountNullable) {
    auto data = RunTimeColumnType<TYPE_INT>::create();
    data->append(7);
    data->append(0);
    data->append(-1);
    auto nulls = NullColumn::create();
    nulls->append(0);
    nulls->append(1);
    nulls->append(0);

    Columns columns{NullableColumn::create(std::move(data), std::move(nulls))};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = BitFunctions::bitCount<TYPE_INT>(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_nullable());
    ASSERT_EQ(3, result->size());
    EXPECT_FALSE(result->is_null(0));
    EXPECT_TRUE(result->is_null(1));
    EXPECT_FALSE(result->is_null(2));

    auto counts = ColumnHelper::cast_to<TYPE_INT>(ColumnHelper::get_data_column(result.get()));
    EXPECT_EQ(3, counts->immutable_data()[0]);
    EXPECT_EQ(32, counts->immutable_data()[2]);
}

TEST_F(BitFunctionsTest, bitCountConst) {
    auto data = RunTimeColumnType<TYPE_BIGINT>::create();
    data->append(0x0F0F0F0F0F0F0F0FL);
    Columns columns{ConstColumn::create(std::move(data), 4)};

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = BitFunctions::bitCount<TYPE_BIGINT>(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_EQ(4, result->size());
    EXPECT_EQ(32, ColumnHelper::cast_to<TYPE_INT>(ColumnHelper::get_data_column(result.get()))->immutable_data()[0]);
}

} // namespace starrocks
