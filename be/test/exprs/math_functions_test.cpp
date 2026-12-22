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

#include "exprs/math_functions.h"

#include <fmt/format.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cmath>

#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "exprs/binary_functions.h"
#include "exprs/builtin_functions.h"
#include "exprs/mock_vectorized_expr.h"
#include "exprs/time_functions.h"
#include "gen_cpp/InternalService_types.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"

#define PI acos(-1)

namespace starrocks {
class VecMathFunctionsTest : public ::testing::Test {
public:
    void SetUp() override {}
};

TEST_F(VecMathFunctionsTest, truncateTest) {
    {
        Columns columns;

        auto c0 = DoubleColumn::create();
        auto c1 = Int32Column::create();

        double dous[] = {2341.2341111, 4999.90134, 2144.2855, 934.12439};
        int ints[] = {2, 3, 1, 4};

        double expected_res[] = {2341.23, 4999.901, 2144.2, 934.1243};

        for (int i = 0; i < std::size(dous); ++i) {
            c0->append(dous[i]);
            c1->append(ints[i]);
        }

        columns.emplace_back(std::move(c0));
        columns.emplace_back(std::move(c1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr res = MathFunctions::truncate(ctx.get(), columns).value();

        auto* raw_res = ColumnHelper::cast_to<TYPE_DOUBLE>(res)->immutable_data().data();

        for (int i = 0; i < std::size(expected_res); ++i) {
            ASSERT_EQ(expected_res[i], raw_res[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, truncateNanTest) {
    {
        Columns columns;

        auto c0 = DoubleColumn::create();
        auto c1 = Int32Column::create();

        c0->append(0);
        c1->append(1591994755);

        columns.emplace_back(std::move(c0));
        columns.emplace_back(std::move(c1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr res = MathFunctions::truncate(ctx.get(), columns).value();

        ASSERT_EQ(true, res->is_null(0));
    }
}

static constexpr uint8_t TYPE_ROUND = 0;
static constexpr uint8_t TYPE_ROUND_UP_TO = 1;
static constexpr uint8_t TYPE_TRUNCATE = 2;

template <uint8_t type>
static void testRoundDecimal(const std::vector<std::string>& arg0_values, const std::vector<uint8_t>& arg0_null_flags,
                             const int32_t precision, const int32_t scale, const std::vector<int32_t>& arg1_values,
                             const std::vector<uint8_t>& arg1_null_flags, const std::vector<std::string>& res_values,
                             const std::vector<uint8_t>& res_null_flags) {
    ASSERT_GE(precision, 0);
    ASSERT_LE(precision, decimal_precision_limit<int128_t>);
    ASSERT_GE(scale, 0);
    ASSERT_LE(scale, decimal_precision_limit<int128_t>);
    ASSERT_TRUE(arg0_null_flags.empty() || arg0_null_flags.size() == arg0_values.size());
    ASSERT_TRUE(arg1_null_flags.empty() || arg1_null_flags.size() == arg1_values.size());
    ASSERT_TRUE(res_null_flags.empty() || res_null_flags.size() == res_values.size());

    Columns columns;

    auto arg0_data_column = DecimalV3Column<int128_t>::create(precision, scale);
    auto arg1_data_column = Int32Column::create();

    ASSERT_EQ(arg0_values.size(), arg1_values.size());
    std::set<std::string> arg0_distinct_values;
    bool arg0_has_null = false;
    bool arg0_all_null = true;
    for (auto i = 0; i < arg0_values.size(); i++) {
        if (!arg0_null_flags.empty() && arg0_null_flags[i] == 1) {
            arg0_has_null = true;
            arg0_data_column->append_default(1);
            continue;
        }
        arg0_all_null = false;
        int128_t value;
        DecimalV3Cast::from_string<int128_t>(&value, precision, scale, arg0_values[i].c_str(), arg0_values[i].length());
        arg0_data_column->append(value);
        arg0_distinct_values.insert(arg0_values[i]);
    }
    std::set<int32_t> arg1_distinct_values;
    bool arg1_has_null = false;
    bool arg1_all_null = true;
    for (auto i = 0; i < arg1_values.size(); i++) {
        if (!arg1_null_flags.empty() && arg1_null_flags[i] == 1) {
            arg1_has_null = true;
            arg1_data_column->append_default(1);
            continue;
        }
        arg1_all_null = false;
        arg1_data_column->append(arg1_values[i]);
        arg1_distinct_values.insert(arg1_values[i]);
    }

    ColumnPtr c0;
    bool c0_const = false;
    bool c0_nullable = false;
    if (arg0_all_null) {
        // ConstNullColumn
        c0_const = true;
        c0_nullable = true;
        c0 = ColumnHelper::create_const_null_column(arg0_data_column->size());
    } else if (!arg0_has_null && arg0_distinct_values.size() == 1) {
        // ConstColumn
        c0_const = true;
        arg0_data_column->resize(1);
        c0 = ConstColumn::create(std::move(arg0_data_column), arg0_values.size());
    } else {
        if (arg0_null_flags.empty()) {
            // normal Column
            c0 = std::move(arg0_data_column);
        } else {
            // NullableColumn
            c0_nullable = true;
            auto null_flags = NullColumn::create();
            for (int i = 0; i < arg0_values.size(); i++) {
                null_flags->append(arg0_null_flags[i]);
            }
            c0 = NullableColumn::create(std::move(arg0_data_column), std::move(null_flags));
        }
    }

    ColumnPtr c1;
    bool c1_const = false;
    bool c1_nullable = false;
    if (arg1_all_null) {
        // ConstNullColumn
        c1_const = true;
        c1_nullable = true;
        c1 = ColumnHelper::create_const_null_column(arg1_data_column->size());
    } else if (!arg1_has_null && arg1_distinct_values.size() == 1) {
        // ConstColumn
        c1_const = true;
        arg1_data_column->resize(1);
        c1 = ConstColumn::create(std::move(arg1_data_column), arg1_values.size());
    } else {
        if (arg1_null_flags.empty()) {
            // normal Column
            c1 = std::move(arg1_data_column);
        } else {
            // NullableColumn
            c1_nullable = true;
            auto null_flags = NullColumn::create();
            for (int i = 0; i < arg1_values.size(); i++) {
                null_flags->append(arg1_null_flags[i]);
            }
            c1 = NullableColumn::create(std::move(arg1_data_column), std::move(null_flags));
        }
    }

    columns.emplace_back(std::move(c0));
    if (type == TYPE_ROUND) {
        c1_const = true;
        c1_nullable = false;
    } else {
        columns.emplace_back(std::move(c1));
    }

    FunctionContext::TypeDesc return_type;
    return_type.precision = decimal_precision_limit<int128_t>;
    if (arg1_values.size() == 1 || c1_const) {
        if (arg1_values[0] < 0) {
            return_type.scale = 0;
        } else if (arg1_values[0] > decimal_precision_limit<int128_t>) {
            return_type.scale = decimal_precision_limit<int128_t>;
        } else {
            return_type.scale = arg1_values[0];
        }
    } else {
        return_type.scale = scale;
    }
    std::unique_ptr<FunctionContext> ctx(
            FunctionContext::create_test_context(std::vector<FunctionContext::TypeDesc>(), return_type));
    ColumnPtr res_column;
    bool res_const = false;
    if (type == TYPE_ROUND) {
        res_column = MathFunctions::round_decimal128(ctx.get(), columns).value();
    } else if (type == TYPE_ROUND_UP_TO) {
        res_column = MathFunctions::round_up_to_decimal128(ctx.get(), columns).value();
    } else {
        ASSERT_EQ(type, TYPE_TRUNCATE);
        res_column = MathFunctions::truncate_decimal128(ctx.get(), columns).value();
    }
    const DecimalV3Column<int128_t>* decimal_res_column;
    const NullColumn* null_fags_res_column = nullptr;

    if ((c0_const && c0_nullable) || (c1_const && c1_nullable)) {
        ASSERT_TRUE(res_column->only_null());
        res_const = true;
        return;
    } else if (c0_const && c1_const) {
        ASSERT_TRUE(res_column->is_constant());
        res_const = true;
        auto maybe_nullable_res_column = FunctionHelper::get_data_column_of_const(res_column);
        if (maybe_nullable_res_column->is_nullable()) {
            decimal_res_column = nullptr;
            null_fags_res_column =
                    down_cast<const NullableColumn*>(maybe_nullable_res_column.get())->null_column().get();
        } else {
            decimal_res_column = ColumnHelper::cast_to<TYPE_DECIMAL128>(maybe_nullable_res_column).get();
        }
    } else if (c0_nullable || c1_nullable) {
        ASSERT_TRUE(res_column->is_nullable());
        decimal_res_column =
                ColumnHelper::cast_to<TYPE_DECIMAL128>(FunctionHelper::get_data_column_of_nullable(res_column)).get();
        null_fags_res_column = down_cast<const NullableColumn*>(res_column.get())->null_column().get();
    } else {
        ASSERT_FALSE(res_column->is_constant());
        auto maybe_nullable_res_column = FunctionHelper::get_data_column_of_const(res_column);
        if (maybe_nullable_res_column->is_nullable()) {
            decimal_res_column = ColumnHelper::cast_to<TYPE_DECIMAL128>(FunctionHelper::get_data_column_of_nullable(
                                                                                std::move(maybe_nullable_res_column)))
                                         .get();
            null_fags_res_column =
                    down_cast<const NullableColumn*>(maybe_nullable_res_column.get())->null_column().get();
        } else {
            decimal_res_column = ColumnHelper::cast_to<TYPE_DECIMAL128>(maybe_nullable_res_column).get();
        }
    }

    if (decimal_res_column != nullptr) {
        ASSERT_EQ(decimal_precision_limit<int128_t>, decimal_res_column->precision());
        ASSERT_EQ(return_type.scale, decimal_res_column->scale());
    }
    if (res_null_flags.size() == res_values.size()) {
        ASSERT_TRUE(null_fags_res_column != nullptr);
        const auto end = res_const ? 0 : res_values.size();
        for (auto i = 0; i < end; i++) {
            if (res_null_flags[i] > 0) {
                ASSERT_EQ(res_null_flags[i], null_fags_res_column->get_data()[i]);
            } else {
                ASSERT_EQ(res_values[i], DecimalV3Cast::to_string<int128_t>(decimal_res_column->get_data()[i],
                                                                            return_type.precision, return_type.scale));
            }
        }
    } else {
        const auto end = res_const ? 0 : res_values.size();
        for (auto i = 0; i < end; i++) {
            ASSERT_EQ(res_values[i], DecimalV3Cast::to_string<int128_t>(decimal_res_column->get_data()[i],
                                                                        return_type.precision, return_type.scale));
        }
    }
}

TEST_F(VecMathFunctionsTest, DecimalRoundTest) {
    testRoundDecimal<TYPE_ROUND>({"18450.76"}, {}, 10, 2, {0}, {}, {"18451"}, {});
    testRoundDecimal<TYPE_ROUND>({"0.1"}, {}, 10, 1, {0}, {}, {"0"}, {});
    testRoundDecimal<TYPE_ROUND>({"0.499"}, {}, 10, 3, {0}, {}, {"0"}, {});
    testRoundDecimal<TYPE_ROUND>({"0.5"}, {}, 10, 1, {0}, {}, {"1"}, {});
    testRoundDecimal<TYPE_ROUND>({"0.50"}, {}, 10, 2, {0}, {}, {"1"}, {});
    testRoundDecimal<TYPE_ROUND>({"-0.1"}, {}, 10, 1, {0}, {}, {"0"}, {});
    testRoundDecimal<TYPE_ROUND>({"-0.5"}, {}, 10, 1, {0}, {}, {"-1"}, {});
    testRoundDecimal<TYPE_ROUND>({"-0.50"}, {}, 10, 2, {0}, {}, {"-1"}, {});
    testRoundDecimal<TYPE_ROUND>({"-0.91"}, {}, 10, 2, {0}, {}, {"-1"}, {});
}

TEST_F(VecMathFunctionsTest, DecimalRoundNullTest) {
    testRoundDecimal<TYPE_ROUND>({"INVALID"}, {1}, 10, 2, {0}, {}, {"INVALID"}, {1});

    testRoundDecimal<TYPE_ROUND>({"INVALID", "INVALID"}, {1, 1}, 10, 2, {0, 0}, {}, {"INVALID", "INVALID"}, {1, 1});
}

TEST_F(VecMathFunctionsTest, DecimalRoundUpToTest) {
    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76"}, {}, 10, 2, {-1}, {}, {"18450"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76"}, {}, 10, 2, {0}, {}, {"18451"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76"}, {}, 10, 2, {1}, {}, {"18450.8"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76"}, {}, 10, 2, {2}, {}, {"18450.76"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76"}, {}, 10, 2, {5}, {}, {"18450.76000"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"0.1"}, {}, 10, 2, {38}, {}, {"0.10000000000000000000000000000000000000"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"0.1"}, {}, 10, 2, {1000}, {}, {"0.10000000000000000000000000000000000000"},
                                       {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"13.14"}, {}, 10, 2, {-1}, {}, {"10"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"13.14"}, {}, 10, 2, {-2}, {}, {"0"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"13.14"}, {}, 10, 2, {-100}, {}, {"0"}, {});

    testRoundDecimal<TYPE_ROUND_UP_TO>({"12345.67899", "12345.67899", "12345.67899", "12345.67899", "12345.67899"}, {},
                                       15, 5, {2, 2, 2, 2, 2}, {},
                                       {"12345.68", "12345.68", "12345.68", "12345.68", "12345.68"}, {});
}

TEST_F(VecMathFunctionsTest, DecimalRoundUpToNullTest) {
    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76"}, {}, 10, 2, {0}, {1}, {"INVALID"}, {1});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"INVALID"}, {1}, 10, 2, {2}, {}, {"INVALID"}, {1});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"INVALID"}, {1}, 10, 2, {0}, {1}, {"INVALID"}, {1});

    testRoundDecimal<TYPE_ROUND_UP_TO>({"18450.76", "18450.76"}, {}, 10, 2, {0, 0}, {1, 1}, {"INVALID", "INVALID"},
                                       {1, 1});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"INVALID", "INVALID"}, {1, 1}, 10, 2, {2, 2}, {}, {"INVALID", "INVALID"},
                                       {1, 1});
    testRoundDecimal<TYPE_ROUND_UP_TO>({"INVALID", "INVALID"}, {1, 1}, 10, 2, {0, 0}, {1, 1}, {"INVALID", "INVALID"},
                                       {1, 1});

    testRoundDecimal<TYPE_ROUND_UP_TO>({"123456789.11"}, {}, 15, 2, {38}, {}, {"INVALID"}, {1});
}

TEST_F(VecMathFunctionsTest, DecimalRoundUpToByColTest) {
    testRoundDecimal<TYPE_ROUND_UP_TO>(
            {"123.45678", "123.45678", "123.45678", "123.45678", "123.45678", "123.45678", "123.45678"}, {}, 15, 5,
            {0, 1, 2, 3, 4, 5, 6}, {},
            {"123.00000", "123.50000", "123.46000", "123.45700", "123.45680", "123.45678", "123.45678"}, {});
    testRoundDecimal<TYPE_ROUND_UP_TO>(
            {"123.45678", "INVALID", "123.45678", "123.45678", "123.45678", "123.45678", "123.45678"},
            {0, 1, 0, 0, 0, 0, 0}, 15, 5, {0, 1, 2, 3, 4, 5, 6}, {0, 0, 0, 0, 0, 0, 1},
            {"123.00000", "INVALID", "123.46000", "123.45700", "123.45680", "123.45678", "INVALID"},
            {0, 1, 0, 0, 0, 0, 1});
    testRoundDecimal<TYPE_ROUND_UP_TO>(
            {"13.14", "13.14", "13.14", "13.14", "13.14", "13.14", "13.14", "13.14", "13.14"}, {}, 10, 2,
            {-100, -3, -2, -1, 0, 1, 2, 3, 100}, {},
            {"INVALID", "0.00", "0.00", "10.00", "13.00", "13.10", "13.14", "13.14", "13.14"},
            {1, 0, 0, 0, 0, 0, 0, 0, 0});
}

TEST_F(VecMathFunctionsTest, DecimalTruncateTest) {
    testRoundDecimal<TYPE_TRUNCATE>({"18450.76"}, {}, 10, 2, {-1}, {}, {"18450"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"18450.76"}, {}, 10, 2, {0}, {}, {"18450"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"18450.76"}, {}, 10, 2, {1}, {}, {"18450.7"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"18450.76"}, {}, 10, 2, {2}, {}, {"18450.76"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"18450.76"}, {}, 10, 2, {5}, {}, {"18450.76000"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"0.1"}, {}, 10, 2, {38}, {}, {"0.10000000000000000000000000000000000000"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"0.1"}, {}, 10, 2, {1000}, {}, {"0.10000000000000000000000000000000000000"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"13.14"}, {}, 10, 2, {-1}, {}, {"10"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"13.14"}, {}, 10, 2, {-2}, {}, {"0"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"13.14"}, {}, 10, 2, {-100}, {}, {"0"}, {});

    testRoundDecimal<TYPE_TRUNCATE>({"12345.67899", "12345.67899", "12345.67899", "12345.67899", "12345.67899"}, {}, 15,
                                    5, {2, 2, 2, 2, 2}, {},
                                    {"12345.67", "12345.67", "12345.67", "12345.67", "12345.67"}, {});
}

TEST_F(VecMathFunctionsTest, DecimalTruncateNullTest) {
    testRoundDecimal<TYPE_TRUNCATE>({"18450.76"}, {}, 10, 2, {0}, {1}, {"INVALID"}, {1});
    testRoundDecimal<TYPE_TRUNCATE>({"INVALID"}, {1}, 10, 2, {2}, {}, {"INVALID"}, {1});
    testRoundDecimal<TYPE_TRUNCATE>({"INVALID"}, {1}, 10, 2, {0}, {1}, {"INVALID"}, {1});

    testRoundDecimal<TYPE_TRUNCATE>({"18450.76", "18450.76"}, {}, 10, 2, {0, 0}, {1, 1}, {"INVALID", "INVALID"},
                                    {1, 1});
    testRoundDecimal<TYPE_TRUNCATE>({"INVALID", "INVALID"}, {1, 1}, 10, 2, {2, 2}, {}, {"INVALID", "INVALID"}, {1, 1});
    testRoundDecimal<TYPE_TRUNCATE>({"INVALID", "INVALID"}, {1, 1}, 10, 2, {0, 0}, {1, 1}, {"INVALID", "INVALID"},
                                    {1, 1});

    testRoundDecimal<TYPE_TRUNCATE>({"123456789.11"}, {}, 15, 2, {38}, {}, {"INVALID"}, {1});
}

TEST_F(VecMathFunctionsTest, DecimalTruncateByColTest) {
    testRoundDecimal<TYPE_TRUNCATE>(
            {"123.45678", "123.45678", "123.45678", "123.45678", "123.45678", "123.45678", "123.45678"}, {}, 15, 5,
            {0, 1, 2, 3, 4, 5, 6}, {},
            {"123.00000", "123.40000", "123.45000", "123.45600", "123.45670", "123.45678", "123.45678"}, {});
    testRoundDecimal<TYPE_TRUNCATE>(
            {"123.45678", "INVALID", "123.45678", "123.45678", "123.45678", "123.45678", "123.45678"},
            {0, 1, 0, 0, 0, 0, 0}, 15, 5, {0, 1, 2, 3, 4, 5, 6}, {0, 0, 0, 0, 0, 0, 1},
            {"123.00000", "INVALID", "123.45000", "123.45600", "123.45670", "123.45678", "INVALID"},
            {0, 1, 0, 0, 0, 0, 1});
    // truncate(v,d), v is const column
    testRoundDecimal<TYPE_TRUNCATE>({"12345.6789", "12345.6789", "12345.6789", "12345.6789"}, {}, 15, 5, {1, 2, 3, 4},
                                    {}, {"12345.60000", "12345.67000", "12345.67800", "12345.67890"}, {});
    testRoundDecimal<TYPE_TRUNCATE>({"13.14", "13.14", "13.14", "13.14", "13.14", "13.14", "13.14", "13.14", "13.14"},
                                    {}, 10, 2, {-100, -3, -2, -1, 0, 1, 2, 3, 100}, {},
                                    {"INVALID", "0.00", "0.00", "10.00", "13.00", "13.10", "13.14", "13.14", "13.14"},
                                    {1, 0, 0, 0, 0, 0, 0, 0, 0});
}

TEST_F(VecMathFunctionsTest, RoundUpToTest) {
    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        auto tc2 = Int32Column::create();

        double dous[] = {2341.2341111, 4999.90134, 2144.2855, 934.12439};
        int ints[] = {2, 3, 1, 4};

        double res[] = {2341.23, 4999.901, 2144.3, 934.1244};

        for (int i = 0; i < std::size(dous); ++i) {
            tc1->append(dous[i]);
            tc2->append(ints[i]);
        }

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::round_up_to(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);

        for (int i = 0; i < std::size(res); ++i) {
            ASSERT_EQ(res[i], v->immutable_data()[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, RoundUpToHalfwayCasesWithPositiveTest) {
    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        auto tc2 = Int32Column::create();

        double dous[] = {7.845, 7.855};
        int ints[] = {2, 2};

        double res[] = {7.85, 7.86};

        for (int i = 0; i < std::size(dous); ++i) {
            tc1->append(dous[i]);
            tc2->append(ints[i]);
        }

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::round_up_to(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);

        for (int i = 0; i < std::size(res); ++i) {
            ASSERT_EQ(res[i], v->immutable_data()[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, RoundUpToHalfwayCasesWithNegativeTest) {
    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        auto tc2 = Int32Column::create();

        double dous[] = {45.0, 44.0};
        int ints[] = {-1, -1};

        double res[] = {50, 40};

        for (int i = 0; i < std::size(dous); ++i) {
            tc1->append(dous[i]);
            tc2->append(ints[i]);
        }

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::round_up_to(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);

        for (int i = 0; i < std::size(res); ++i) {
            ASSERT_EQ(res[i], v->immutable_data()[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, BinTest) {
    {
        Columns columns;

        auto tc1 = Int64Column::create();

        int64_t ints[] = {1, 2, 256};

        std::string res[] = {"1", "10", "100000000"};

        for (long i : ints) {
            tc1->append(i);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::bin(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

        for (int i = 0; i < std::size(res); ++i) {
            ASSERT_EQ(res[i], v->get_slice(i).to_string());
        }
    }
}

TEST_F(VecMathFunctionsTest, LeastDecimalTest) {
    Columns columns;

    auto tc1 = DecimalColumn::create();
    {
        std::string str[] = {"3333333333.2222222222", "-740740740.716049"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc1->append(dec_value);
        }
    }

    auto tc2 = DecimalColumn::create();
    {
        std::string str[] = {"2342.111", "9866.9011"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc2->append(dec_value);
        }
    }

    columns.emplace_back(std::move(tc1));
    columns.emplace_back(std::move(tc2));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = MathFunctions::template least<TYPE_DECIMALV2>(ctx.get(), columns).value();

    auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);

    std::string result_str[] = {"2342.111", "-740740740.716049"};
    DecimalV2Value results[std::size(result_str)];
    for (int i = 0; i < std::size(result_str); ++i) {
        results[i] = DecimalV2Value(result_str[i]);
    }

    for (int i = 0; i < std::size(results); ++i) {
        ASSERT_EQ(results[i], v->immutable_data()[i]);
    }
}

TEST_F(VecMathFunctionsTest, GreatestDecimalTest) {
    Columns columns;

    auto tc1 = DecimalColumn::create();
    {
        std::string str[] = {"3333333333.2222222222", "-740740740.716049"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc1->append(dec_value);
        }
    }

    auto tc2 = DecimalColumn::create();
    {
        std::string str[] = {"2342.111", "9866.9011"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc2->append(dec_value);
        }
    }

    columns.emplace_back(std::move(tc1));
    columns.emplace_back(std::move(tc2));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = MathFunctions::template greatest<TYPE_DECIMALV2>(ctx.get(), columns).value();

    auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);

    std::string result_str[] = {"3333333333.2222222222", "9866.9011"};
    DecimalV2Value results[std::size(result_str)];
    for (int i = 0; i < std::size(result_str); ++i) {
        results[i] = DecimalV2Value(result_str[i]);
    }

    for (int i = 0; i < std::size(results); ++i) {
        ASSERT_EQ(results[i], v->immutable_data()[i]);
    }
}

TEST_F(VecMathFunctionsTest, PositiveDecimalTest) {
    Columns columns;

    auto tc1 = DecimalColumn::create();
    {
        std::string str[] = {"-3333333333.2222222222", "-740740740.716049"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc1->append(dec_value);
        }
    }

    columns.emplace_back(std::move(tc1));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = MathFunctions::template positive<TYPE_DECIMALV2>(ctx.get(), columns).value();

    auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);

    std::string result_str[] = {"-3333333333.2222222222", "-740740740.716049"};
    DecimalV2Value results[std::size(result_str)];
    for (int i = 0; i < std::size(result_str); ++i) {
        results[i] = DecimalV2Value(result_str[i]);
    }

    for (int i = 0; i < std::size(results); ++i) {
        ASSERT_EQ(results[i], v->immutable_data()[i]);
    }
}

TEST_F(VecMathFunctionsTest, NegativeDecimalTest) {
    Columns columns;

    auto tc1 = DecimalColumn::create();
    {
        std::string str[] = {"3333333333.2222222222", "740740740.716049"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc1->append(dec_value);
        }
    }

    columns.emplace_back(std::move(tc1));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = MathFunctions::template negative<TYPE_DECIMALV2>(ctx.get(), columns).value();

    auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);

    std::string result_str[] = {"-3333333333.2222222222", "-740740740.716049"};
    DecimalV2Value results[std::size(result_str)];
    for (int i = 0; i < std::size(result_str); ++i) {
        results[i] = DecimalV2Value(result_str[i]);
    }

    for (int i = 0; i < std::size(results); ++i) {
        ASSERT_EQ(results[i], v->immutable_data()[i]);
    }
}

TEST_F(VecMathFunctionsTest, ModDecimalGeneralTest) {
    Columns columns;

    auto tc1 = DecimalColumn::create();
    {
        std::string str[] = {"3333333333.3222222222", "2342414342.132", "32413241.12342", "999234812.222"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc1->append(dec_value);
        }
    }

    auto tc2 = DecimalColumn::create();
    {
        std::string str[] = {"4", "3", "0", "1"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc2->append(dec_value);
        }
    }

    columns.emplace_back(std::move(tc1));
    columns.emplace_back(std::move(tc2));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = MathFunctions::template mod<TYPE_DECIMALV2>(ctx.get(), columns).value();

    //auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);
    auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    std::string str[] = {"1.3222222222", "2.132", "0.12342", "0.222"};
    DecimalV2Value results[std::size(str)];
    for (int i = 0; i < std::size(str); ++i) {
        results[i] = DecimalV2Value(str[i]);
    }

    for (int i = 0; i < std::size(results); ++i) {
        ASSERT_EQ(results[i], v->immutable_data()[i]);
    }
}

TEST_F(VecMathFunctionsTest, ModDecimalBigTest) {
    Columns columns;

    auto tc1 = DecimalColumn::create();
    {
        std::string str[] = {
                "333333099873333.322222222", "23112133142414342.132", "413241.12342", "999234812.222", "68482.48227",
                "2413424287348.24221"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc1->append(dec_value);
        }
    }

    auto tc2 = DecimalColumn::create();
    {
        std::string str[] = {"4535.3452", "7.34535", "2.91", "71.234", "34241.24114", "777982341.234234"};
        DecimalV2Value dec_values[std::size(str)];
        for (int i = 0; i < std::size(str); ++i) {
            dec_values[i] = DecimalV2Value(str[i]);
        }
        for (auto dec_value : dec_values) {
            tc2->append(dec_value);
        }
    }

    columns.emplace_back(std::move(tc1));
    columns.emplace_back(std::move(tc2));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr result = MathFunctions::template mod<TYPE_DECIMALV2>(ctx.get(), columns).value();

    //auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);
    auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    std::string str[] = {"163.573422222", "4.4786", "0.75342", "19.69", "34241.24113", "123064839.648342"};
    DecimalV2Value results[std::size(str)];
    for (int i = 0; i < std::size(str); ++i) {
        results[i] = DecimalV2Value(str[i]);
    }

    for (int i = 0; i < std::size(results); ++i) {
        ASSERT_EQ(results[i], v->immutable_data()[i]);
    }
}

TEST_F(VecMathFunctionsTest, Conv_intTest) {
    {
        Columns columns;

        auto tc1 = Int64Column::create();
        auto tc2 = Int8Column::create();
        auto tc3 = Int8Column::create();

        int64_t bigints[] = {1,           2,           35,          10,         10,         10,         10,
                             3,           3,           99999999,    99999999,   99999999,   99999999,   -99999999,
                             -99999999,   -99999999,   -99999999,   4294967296, 4294967296, 4294967296, 4294967296,
                             -4294967296, -4294967296, -4294967296, -4294967296};
        int8_t baseints[] = {10,  10,  10, 2,  2,   -2,  -2, -2, -2,  -16, -16, 16, 16,
                             -16, -16, 16, 16, -16, -16, 16, 16, -16, -16, -16, -16};
        int8_t destints[] = {10, 16,  36, 10,  -10, 10,  -10, 10,  10, 10,  -10, 10, -10,
                             10, -10, 10, -10, 10,  -10, 10,  -10, 10, -10, 10,  -10};

        std::string results[] = {"1",
                                 "2",
                                 "Z",
                                 "2",
                                 "2",
                                 "2",
                                 "2",
                                 "0",
                                 "0",
                                 "2576980377",
                                 "2576980377",
                                 "2576980377",
                                 "2576980377",
                                 "18446744071132571239",
                                 "-2576980377",
                                 "18446744071132571239",
                                 "-2576980377",
                                 "285960729238",
                                 "285960729238",
                                 "285960729238",
                                 "285960729238",
                                 "18446743787748822378",
                                 "-285960729238",
                                 "18446743787748822378",
                                 "-285960729238"};

        for (int i = 0; i < std::size(bigints); ++i) {
            tc1->append(bigints[i]);
            tc2->append(baseints[i]);
            tc3->append(destints[i]);
        }

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::conv_int(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

        for (int i = 0; i < std::size(results); ++i) {
            ASSERT_EQ(results[i], v->get_slice(i).to_string());
        }
    }
}

TEST_F(VecMathFunctionsTest, Conv_stringTest) {
    {
        Columns columns;

        auto tc1 = BinaryColumn::create();
        auto tc2 = Int8Column::create();
        auto tc3 = Int8Column::create();

        std::string bigints[] = {"1",
                                 "2",
                                 "35",
                                 "1000",
                                 "103",
                                 "114",
                                 "18446744073709551617",
                                 "10",
                                 "10",
                                 "10",
                                 "10",
                                 "-9223372036854775808",
                                 "-9223372036854775808",
                                 "-9223372036854775808",
                                 "-9223372036854775808",
                                 "9223372036854775808",
                                 "9223372036854775808",
                                 "9223372036854775808",
                                 "9223372036854775808",
                                 "-9223372036854775809",
                                 "-9223372036854775809",
                                 "-9223372036854775809",
                                 "-9223372036854775809",
                                 "18446744073709551616",
                                 "18446744073709551616",
                                 "18446744073709551616",
                                 "18446744073709551616",
                                 "-18446744073709551616",
                                 "-18446744073709551616",
                                 "-18446744073709551616",
                                 "-18446744073709551616",
                                 "de0b6b3a7640000",
                                 "8ac7230489e80000",
                                 "a"};
        int8_t baseints[] = {10, 10, 10,  8,   35, 35, 10,  -2,  -2, 2,  2,   -10, -10, 10, 10, -10, -10,
                             10, 10, -10, -10, 10, 10, -10, -10, 10, 10, -10, -10, 10,  10, 16, 16,  10};
        int8_t destints[] = {10, 16,  36, 10,  10, 10,  10, 10,  -10, 10,  -10, 10,  -10, 10,  -10, 10, -10,
                             10, -10, 10, -10, 10, -10, 10, -10, 10,  -10, 10,  -10, 10,  -10, 10,  10, 10};

        std::string results[] = {"1",
                                 "2",
                                 "Z",
                                 "512",
                                 "1228",
                                 "1264",
                                 "18446744073709551615",
                                 "2",
                                 "2",
                                 "2",
                                 "2",
                                 "9223372036854775808",
                                 "-9223372036854775808",
                                 "9223372036854775808",
                                 "-9223372036854775808",
                                 "9223372036854775807",
                                 "9223372036854775807",
                                 "9223372036854775808",
                                 "-9223372036854775808",
                                 "9223372036854775808",
                                 "-9223372036854775808",
                                 "9223372036854775807",
                                 "9223372036854775807",
                                 "9223372036854775807",
                                 "9223372036854775807",
                                 "18446744073709551615",
                                 "-1",
                                 "9223372036854775808",
                                 "-9223372036854775808",
                                 "0",
                                 "0",
                                 "1000000000000000000",
                                 "10000000000000000000",
                                 "0"};

        for (int i = 0; i < std::size(bigints); ++i) {
            tc1->append(bigints[i]);
            tc2->append(baseints[i]);
            tc3->append(destints[i]);
        }

        columns.emplace_back(std::move(tc1));
        columns.emplace_back(std::move(tc2));
        columns.emplace_back(std::move(tc3));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::conv_string(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

        for (int i = 0; i < std::size(results); ++i) {
            ASSERT_EQ(results[i], v->get_slice(i).to_string());
        }
    }
}

TEST_F(VecMathFunctionsTest, LnTest) {
    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        tc1->append(0);
        tc1->append(2.0);
        tc1->append(-1);
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result_log10 = MathFunctions::log10(ctx.get(), columns).value();
        ColumnPtr result_ln = MathFunctions::ln(ctx.get(), columns).value();

        ASSERT_EQ(true, result_log10->is_null(0));
        ASSERT_EQ(std::log10(2), result_log10->get(1).get_double());
        ASSERT_EQ(true, result_log10->is_null(2));

        ASSERT_EQ(true, result_ln->is_null(0));
        ASSERT_EQ(std::log(2), result_ln->get(1).get_double());
        ASSERT_EQ(true, result_ln->is_null(2));
    }
}

TEST_F(VecMathFunctionsTest, ExpTest) {
    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        tc1->append(0);
        tc1->append(2.0);
        tc1->append(709.0);

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result_exp = MathFunctions::exp(ctx.get(), columns).value();

        ASSERT_EQ(false, result_exp->is_null(0));
        ASSERT_EQ(std::exp(0), result_exp->get(0).get_double());
        ASSERT_EQ(std::exp(2), result_exp->get(1).get_double());
        ASSERT_EQ(std::exp(709), result_exp->get(2).get_double());
    }
}

TEST_F(VecMathFunctionsTest, InfNanTest) {
    {
        Columns columns;

        auto tc1 = ColumnTestHelper::build_column<double>({710.0, 2.47498282E8, 2.47498282E3});
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result_exp = MathFunctions::exp(ctx.get(), columns).value();

        ASSERT_EQ(true, result_exp->is_null(0));
        ASSERT_EQ(true, result_exp->is_null(1));
        ASSERT_EQ(true, result_exp->is_null(2));
    }

    {
        Columns binary_columns;
        auto tc1 = DoubleColumn::create();
        tc1->append(-0.9);
        tc1->append(2);
        tc1->append(2);
        tc1->append(2);
        tc1->append(2);
        tc1->append(0.2);
        tc1->append(0.3);
        tc1->append(4.0);
        binary_columns.emplace_back(std::move(tc1));

        auto tc2 = DoubleColumn::create();
        tc2->append(0.8);
        tc2->append(1);
        tc2->append(2);
        tc2->append(-1);
        tc2->append(0);
        tc2->append(0.2);
        tc2->append(0.3);
        tc2->append(1024.0);
        binary_columns.emplace_back(std::move(tc2));

        std::vector<bool> null_expect = {true, false, false, false, false, false, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::pow(ctx.get(), binary_columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, CbrtTest) {
    Columns columns;

    auto tc1 = DoubleColumn::create();
    tc1->append(0);
    tc1->append(-8);
    tc1->append(8);
    tc1->append(3.1415);
    tc1->append(-3.1415);
    columns.emplace_back(std::move(tc1));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ColumnPtr results = MathFunctions::cbrt(ctx.get(), columns).value();
    std::vector<double> expects = {0, -8, 8, 3.1415, -3.1415};

    ASSERT_EQ(results->size(), expects.size());
    for (int i = 0; i < results->size(); ++i) {
        ASSERT_EQ(results->get(i).get_double(), std::cbrt(expects[i]));
    }
}

TEST_F(VecMathFunctionsTest, squareTest) {
    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        tc1->append(0);
        tc1->append(2.0);
        tc1->append(-1);
        tc1->append(std::nan("not a double number"));
        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result_square = MathFunctions::square(ctx.get(), columns).value();

        ASSERT_EQ(0, result_square->get(0).get_double());
        ASSERT_EQ(4, result_square->get(1).get_double());
        ASSERT_EQ(1, result_square->get(2).get_double());
        ASSERT_EQ(true, result_square->is_null(3));
    }
}

TEST_F(VecMathFunctionsTest, AbsTest) {
    {
        Columns columns;

        auto tc1 = Int8Column::create();
        int8_t inputs[] = {10, 10, 10, 8, -35, 35, -128};
        int16_t results[] = {10, 10, 10, 8, 35, 35, 128};

        for (signed char input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_tinyint(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_SMALLINT>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = Int16Column::create();
        int16_t inputs[] = {1000, 1000, 1000, -500, -35, 35, -32768};

        for (short input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_smallint(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            int32_t results[] = {1000, 1000, 1000, 500, 35, 35, 32768};
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = Int32Column::create();
        int32_t inputs[] = {23424242, -1111188324, 909877, -4353525, -39879711, 35, -2147483648};
        int64_t results[] = {23424242, 1111188324, 909877, 4353525, 39879711, 35, 2147483648};

        for (int input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_int(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = Int64Column::create();
        int64_t inputs[] = {2342423422442, -11111883200004,         90987700000, -435352241435, -398797110000,
                            3523411,       -9223372036854775807 - 1};
        int128_t results[] = {2342423422442, 11111883200004, 90987700000,         435352241435,
                              398797110000,  3523411,        9223372036854775808U};

        for (long input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_bigint(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_LARGEINT>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = Int128Column::create();
        int128_t inputs[] = {2342423422442, -1111188320000004,   -90987700000241,
                             -435352241435, -390241238797110000, -3523411};
        int128_t results[] = {2342423422442, 1111188320000004,   90987700000241,
                              435352241435,  390241238797110000, 3523411};

        for (__int128 input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_largeint(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_LARGEINT>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = DoubleColumn::create();
        double inputs[] = {23424222.124, -34123412.24311, -23412487.1111, -97241.8761, -2349723, -3523411};
        double results[] = {23424222.124, 34123412.24311, 23412487.1111, 97241.8761, 2349723, 3523411};

        for (double input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_double(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = FloatColumn::create();
        float inputs[] = {23424222.124, -34123412.24311, -23412487.1111, -97241.8761, -2349723, -3523411};
        float results[] = {23424222.124, 34123412.24311, 23412487.1111, 97241.8761, 2349723, 3523411};

        for (float input : inputs) {
            tc1->append(input);
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_float(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_FLOAT>(result);

        for (int i = 0; i < std::size(inputs); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }

    {
        Columns columns;

        auto tc1 = DecimalColumn::create();
        {
            std::string str[] = {"3333333333.2222222222", "-740740740.716049"};
            DecimalV2Value dec_values[std::size(str)];
            for (int i = 0; i < std::size(str); ++i) {
                dec_values[i] = DecimalV2Value(str[i]);
            }
            for (auto dec_value : dec_values) {
                tc1->append(dec_value);
            }
        }

        columns.emplace_back(std::move(tc1));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::abs_decimalv2val(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_DECIMALV2>(result);

        std::string result_str[] = {"3333333333.2222222222", "740740740.716049"};
        DecimalV2Value results[std::size(result_str)];
        for (int i = 0; i < std::size(result_str); ++i) {
            results[i] = DecimalV2Value(result_str[i]);
        }

        for (int i = 0; i < std::size(results); ++i) {
            ASSERT_EQ(results[i], v->immutable_data()[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, AbsDecimalNullableAllNullPreservesScale) {
    constexpr int precision = 38;
    constexpr int input_scale = 8;
    constexpr int result_scale = 12;

    auto data_column = DecimalV3Column<int128_t>::create(precision, input_scale);
    data_column->append_default(2);

    auto null_column = NullColumn::create();
    null_column->append(1);
    null_column->append(1);

    Columns columns;
    columns.emplace_back(NullableColumn::create(std::move(data_column), std::move(null_column)));

    FunctionContext::TypeDesc return_type;
    return_type.type = TYPE_DECIMAL128;
    return_type.precision = precision;
    return_type.scale = result_scale;
    std::unique_ptr<FunctionContext> ctx(
            FunctionContext::create_test_context(std::vector<FunctionContext::TypeDesc>(), return_type));

    ColumnPtr result = MathFunctions::abs_decimal128(ctx.get(), columns).value();
    ASSERT_TRUE(result->is_nullable());
    ASSERT_EQ("[NULL, NULL]", result->debug_string());

    auto result_data =
            ColumnHelper::cast_to<TYPE_DECIMAL128>(FunctionHelper::get_data_column_of_nullable(result)).get();
    EXPECT_EQ(precision, result_data->precision());
    EXPECT_EQ(result_scale, result_data->scale());
}

TEST_F(VecMathFunctionsTest, CotTest) {
    {
        Columns columns;
        auto tc1 = DoubleColumn::create();
        tc1->append(0);
        tc1->append(0.1);
        tc1->append(0.2);
        tc1->append(0.3);
        columns.emplace_back(std::move(tc1));

        Columns columns2;
        auto tc2 = DoubleColumn::create();
        tc2->append(0);
        tc2->append(0.1);
        tc2->append(0.2);
        tc2->append(0.3);
        columns2.emplace_back(std::move((tc2)));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::cot(ctx.get(), columns).value();
        ColumnPtr result2 = MathFunctions::tan(ctx.get(), columns2).value();

        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(nullable->data_column());
        auto v2 = ColumnHelper::cast_to<TYPE_DOUBLE>(result2);

        ASSERT_TRUE(nullable->is_null(0));
        for (int i = 1; i < 4; ++i) {
            LOG(INFO) << "v->immutable_data()[i]: " << v->immutable_data()[i]
                      << " v2->immutable_data()[i]: " << v2->immutable_data()[i];
            ASSERT_TRUE((1 - v->immutable_data()[i] * v2->immutable_data()[i]) < 0.1);
        }
    }
}

TEST_F(VecMathFunctionsTest, Atan2Test) {
    {
        Columns columns;
        auto tc1 = ColumnTestHelper::build_column<double>({0.1, 0.2, 0.3});
        columns.emplace_back(std::move(tc1));

        auto tc2 = ColumnTestHelper::build_column<double>({0.1, 0.2, 0.3});
        columns.emplace_back(std::move(tc2));

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::atan2(ctx.get(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);

        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE((v->immutable_data()[i] - (PI / 4)) < 0.1);
        }
    }
}

TEST_F(VecMathFunctionsTest, TrigonometricFunctionTest) {
    Columns columns;
    auto tc1 = DoubleColumn::create();
    tc1->append(-1);
    tc1->append(0);
    tc1->append(1);
    tc1->append(3.1415926);
    tc1->append(30);
    columns.emplace_back(std::move(tc1));

    {
        std::vector<double> result_expect = {std::sinh(-1), std::sinh(0), std::sinh(1), std::sinh(3.1415926),
                                             std::sinh(30)};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::sinh(ctx.get(), columns).value();
        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);
        ASSERT_EQ(v->size(), result_expect.size());
        for (size_t i = 0; i < v->size(); i++) {
            ASSERT_EQ(v->immutable_data()[i], result_expect[i]);
        }
    }

    {
        std::vector<double> result_expect = {std::cosh(-1), std::cosh(0), std::cosh(1), std::cosh(3.1415926),
                                             std::cosh(30)};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::cosh(ctx.get(), columns).value();
        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);
        ASSERT_EQ(v->size(), result_expect.size());
        for (size_t i = 0; i < v->size(); i++) {
            ASSERT_EQ(v->get_data()[i], result_expect[i]);
        }
    }

    {
        std::vector<double> result_expect = {std::tanh(-1), std::tanh(0), std::tanh(1), std::tanh(3.1415926),
                                             std::tanh(30)};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::tanh(ctx.get(), columns).value();
        auto v = ColumnHelper::cast_to<TYPE_DOUBLE>(result);
        ASSERT_EQ(v->size(), result_expect.size());
        for (size_t i = 0; i < v->size(); i++) {
            ASSERT_EQ(v->get_data()[i], result_expect[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, OutputNanTest) {
    Columns columns;
    auto tc1 = DoubleColumn::create();
    tc1->append(-10);
    tc1->append(1.0);
    tc1->append(std::nan("not a double number"));
    columns.emplace_back(std::move(tc1));

    {
        std::vector<bool> null_expect = {true, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::acos(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {false, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::sin(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {true, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::asin(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {false, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::sinh(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {false, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::cosh(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {false, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::tanh(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {true, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::log2(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        std::vector<bool> null_expect = {false, false, true};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::cbrt(ctx.get(), columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }

    {
        Columns binary_columns;
        auto tc1 = DoubleColumn::create();
        tc1->append(std::nan("not a double number"));
        tc1->append(0.2);
        tc1->append(0.3);
        binary_columns.emplace_back(std::move(tc1));

        auto tc2 = ColumnTestHelper::build_column<double>({0.8, 0.2, 0.3});
        binary_columns.emplace_back(std::move(tc2));

        std::vector<bool> null_expect = {true, false, false};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ColumnPtr result = MathFunctions::atan2(ctx.get(), binary_columns).value();
        auto nullable = ColumnHelper::as_raw_column<NullableColumn>(result);
        ASSERT_EQ(nullable->size(), null_expect.size());
        for (size_t i = 0; i < nullable->size(); i++) {
            ASSERT_EQ(nullable->is_null(i), null_expect[i]);
        }
    }
}

TEST_F(VecMathFunctionsTest, IcbergTransTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    {
        Columns columns;
        auto col1 = ColumnTestHelper::build_column<int32_t>({123});
        auto col2 = ColumnTestHelper::build_column<int32_t>({33});
        columns.emplace_back(std::move(col1));
        columns.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_truncate_int<TYPE_INT>(ctx.get(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(99, v->get_data()[0]);
    }
    {
        Columns columns;
        auto col1 = ColumnTestHelper::build_column<int32_t>({123});
        auto col2 = Int32Column::create();
        auto col3 = NullableColumn::create(std::move(col1), NullColumn::create(col1->size(), DATUM_NOT_NULL));
        col3->append_nulls(1);
        col2->append(33);
        columns.emplace_back(std::move(col3));
        columns.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_truncate_int<TYPE_INT>(ctx.get(), columns).value();
        ASSERT_TRUE(result->is_nullable());
        auto v = ColumnHelper::as_column<NullableColumn>(result);
        auto vv = ColumnHelper::as_column<Int32Column>(v->data_column());
        ASSERT_EQ(99, vv->get_data()[0]);
    }
    {
        Columns columns_const;
        auto col1 = ColumnTestHelper::build_column<int32_t>({123});
        auto col2 = ColumnTestHelper::build_column<int32_t>({15});
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));
        auto result = MathFunctions::iceberg_truncate_int<TYPE_INT>(ctx.get(), columns_const).value();

        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(120, v->get_data()[0]);
    }

    {
        Columns columns;
        auto col1 = Decimal64Column::create();
        auto col2 = Int32Column::create();
        col1->set_scale(2);
        col1->set_precision(10);
        col1->append(1565);
        col2->append(50);
        columns.emplace_back(std::move(col1));
        columns.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_truncate_decimal<TYPE_DECIMAL64>(ctx.get(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Decimal64Column>(result);
        ASSERT_EQ(1550, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = Decimal64Column::create();
        auto col2 = Int32Column::create();
        col1->set_scale(2);
        col1->set_precision(10);
        col1->append(-1565);
        col2->append(13);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_truncate_decimal<TYPE_DECIMAL64>(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Decimal64Column>(result);
        ASSERT_EQ(-1573, v->get_data()[0]);
    }

    {
        Columns columns;
        auto col1 = Decimal128Column::create();
        auto col2 = Int32Column::create();
        col1->set_scale(2);
        col1->set_precision(20);
        col1->append(12313);
        col2->append(333);
        columns.emplace_back(std::move(col1));
        columns.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_truncate_decimal<TYPE_DECIMAL128>(ctx.get(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Decimal128Column>(result);
        ASSERT_EQ(11988, v->get_data()[0]);
    }
    {
        Columns columns;
        auto col1 = ColumnTestHelper::build_column<Slice>({"我是"});
        auto col2 = ColumnTestHelper::build_column<int32_t>({1});
        columns.emplace_back(std::move(col1));
        columns.emplace_back(std::move(col2));

        ColumnPtr result = BinaryFunctions::iceberg_truncate_binary(ctx.get(), columns).value();
        ASSERT_TRUE(result->is_binary());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<BinaryColumn>(result);
        char c = 0xE6;
        ASSERT_EQ(Slice(&c, 1), v->get_slice(0));
    }

    {
        Columns columns;
        auto col1 = ColumnTestHelper::build_column<int32_t>({123});
        auto col2 = ColumnTestHelper::build_column<int32_t>({10});
        columns.emplace_back(std::move(col1));
        columns.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_bucket_int<TYPE_INT>(ctx.get(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(4, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = Decimal64Column::create();
        auto col2 = Int32Column::create();
        col1->set_scale(2);
        col1->set_precision(10);
        col1->append(-1565);
        col2->append(10);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_bucket_decimal<TYPE_DECIMAL64>(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(9, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = DateColumn::create();
        col1->append(DateValue::create(2022, 2, 2));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_years_since_epoch_date(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(2022 - 1970, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = DateColumn::create();
        col1->append(DateValue::create(1970, 2, 28));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_months_since_epoch_date(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(2022, 2, 2, 12, 22, 22));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_years_since_epoch_datetime(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(2022 - 1970, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 2, 2, 12, 22, 22));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_months_since_epoch_datetime(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 2, 23, 22, 22));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_days_since_epoch_datetime(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = BinaryColumn::create();
        auto col2 = Int32Column::create();
        col1->append("abcd");
        col1->append_nulls(1);
        col2->append(10);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_bucket_string(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(8, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = DateColumn::create();
        auto col2 = Int32Column::create();
        col1->append(DateValue::create(2000, 1, 1));
        col2->append(10);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_bucket_date(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(3, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        auto col2 = Int32Column::create();
        col1->append(TimestampValue::create(2000, 1, 1, 12, 12, 12));
        col2->append(10);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result = MathFunctions::iceberg_bucket_datetime(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(0, v->get_data()[0]);
    }

    {
        TQueryGlobals globals;
        globals.__set_time_zone("UTC");
        auto state = std::make_unique<RuntimeState>(globals);
        std::unique_ptr<FunctionContext> ctx_with_state(FunctionContext::create_test_context());
        ctx_with_state->set_runtime_state(state.get());

        Columns columns_const;
        auto col1 = TimestampColumn::create();
        auto col2 = Int32Column::create();
        col1->append(TimestampValue::create(2000, 1, 1, 12, 12, 12));
        col2->append(10);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result =
                MathFunctions::iceberg_bucket_timestamptz_datetime(ctx_with_state.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int32Column>(result);
        ASSERT_EQ(0, v->get_data()[0]);
    }

    {
        TQueryGlobals globals;
        globals.__set_time_zone("Asia/Shanghai");
        auto state = std::make_unique<RuntimeState>(globals);
        std::unique_ptr<FunctionContext> ctx_with_state(FunctionContext::create_test_context());
        ctx_with_state->set_runtime_state(state.get());

        Columns columns_const;
        auto col1 = TimestampColumn::create();
        auto col2 = Int32Column::create();
        col1->append(TimestampValue::create(1970, 1, 1, 1, 0, 0));
        col2->append(10);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        ColumnPtr result =
                MathFunctions::iceberg_bucket_timestamptz_datetime(ctx_with_state.get(), columns_const).value();

        Columns normalized_columns_const;
        auto normalized_col1 = TimestampColumn::create();
        auto normalized_col2 = Int32Column::create();
        normalized_col1->append(TimestampValue::create(1969, 12, 31, 17, 0, 0));
        normalized_col2->append(10);
        auto normalized_const_col1 = ConstColumn::create(std::move(normalized_col1), 1);
        normalized_columns_const.emplace_back(std::move(normalized_const_col1));
        normalized_columns_const.emplace_back(std::move(normalized_col2));

        std::unique_ptr<FunctionContext> utc_ctx(FunctionContext::create_test_context());
        ColumnPtr expected = MathFunctions::iceberg_bucket_datetime(utc_ctx.get(), normalized_columns_const).value();

        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        ASSERT_EQ(ColumnHelper::as_column<Int32Column>(expected)->get_data()[0],
                  ColumnHelper::as_column<Int32Column>(result)->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = Decimal64Column::create();
        auto col2 = Int32Column::create();
        col1->set_scale(2);
        col1->set_precision(4);
        col1->append(-9999);
        col2->append(50);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));

        auto result = MathFunctions::iceberg_truncate_decimal<TYPE_DECIMAL64>(ctx.get(), columns_const);
        ASSERT_EQ(result.status().message(), "Truncate to decimal(4, 2) failed, because the result is overflow.");
    }

    {
        Columns columns_const;
        auto col1 = Int32Column::create();
        auto col2 = Int32Column::create();
        col1->append(INT32_MIN);
        col2->append(INT32_MAX);
        auto const_col1 = ConstColumn::create(std::move(col1), 1);
        columns_const.emplace_back(std::move(const_col1));
        columns_const.emplace_back(std::move(col2));
        auto result = MathFunctions::iceberg_truncate_int<TYPE_INT>(ctx.get(), columns_const);
        ASSERT_EQ(result.status().message(), "Truncate to integer failed, because the result is overflow.");
    }
}

// Iceberg year/month ordinals are floor(units since epoch), i.e. calendar fields only.
TEST_F(VecMathFunctionsTest, icebergYearMonthTransformBeforeEpoch) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    struct Case {
        int y, m, d;
        int64_t year, month;
    };
    const std::vector<Case> cases = {
            {1, 1, 1, -1969, -23628},   {999, 1, 1, -971, -11652}, {999, 12, 31, -971, -11641},
            {1000, 1, 1, -970, -11640}, {1969, 1, 1, -1, -12},     {1969, 6, 15, -1, -7},
            {1969, 11, 15, -1, -2},     {1969, 12, 15, -1, -1},    {1969, 12, 31, -1, -1},
            {1970, 1, 1, 0, 0},         {1970, 6, 15, 0, 5},       {2026, 12, 31, 56, 683},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(fmt::format("{:04d}-{:02d}-{:02d}", c.y, c.m, c.d));
        auto date_col = DateColumn::create();
        date_col->append(DateValue::create(c.y, c.m, c.d));
        Columns dates{std::move(date_col)};
        auto ts_col = TimestampColumn::create();
        ts_col->append(TimestampValue::create(c.y, c.m, c.d, 23, 59, 59, 999999));
        Columns timestamps{std::move(ts_col)};

        auto value = [](const StatusOr<ColumnPtr>& r) {
            return ColumnHelper::as_column<Int64Column>(r.value())->get_data()[0];
        };
        EXPECT_EQ(c.year, value(TimeFunctions::iceberg_years_since_epoch_date(ctx.get(), dates)));
        EXPECT_EQ(c.month, value(TimeFunctions::iceberg_months_since_epoch_date(ctx.get(), dates)));
        EXPECT_EQ(c.year, value(TimeFunctions::iceberg_years_since_epoch_datetime(ctx.get(), timestamps)));
        EXPECT_EQ(c.month, value(TimeFunctions::iceberg_months_since_epoch_datetime(ctx.get(), timestamps)));
        EXPECT_EQ(c.year, value(TimeFunctions::iceberg_timestamptz_years_since_epoch_datetime(ctx.get(), timestamps)));
        EXPECT_EQ(c.month,
                  value(TimeFunctions::iceberg_timestamptz_months_since_epoch_datetime(ctx.get(), timestamps)));
    }
}

// Helper: build an ArrayColumn<float> from a vector of float vectors.
static ColumnPtr build_float_array_column(const std::vector<std::vector<float>>& rows) {
    auto elements = NullableColumn::create(FloatColumn::create(), NullColumn::create());
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (const auto& row : rows) {
        for (float v : row) {
            elements->append_datum(Datum(v));
        }
        offsets->append(static_cast<uint32_t>(elements->size()));
    }
    return ArrayColumn::create(std::move(elements), std::move(offsets));
}

// cosine_similarity: both non-const columns
TEST_F(VecMathFunctionsTest, cosineSimilarityBasic) {
    // base = [[1, 0, 0], [0, 1, 0]], target = [[1, 0, 0], [0, 0, 1]]
    auto base_col = build_float_array_column({{1, 0, 0}, {0, 1, 0}});
    auto target_col = build_float_array_column({{1, 0, 0}, {0, 0, 1}});

    Columns columns{base_col, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], 1.0f); // identical vectors
    ASSERT_FLOAT_EQ(res[1], 0.0f); // orthogonal vectors
}

// cosine_similarity: const base, non-const target
TEST_F(VecMathFunctionsTest, cosineSimilarityConstBase) {
    auto base_arr = build_float_array_column({{1, 0, 0}});
    auto base_const = ConstColumn::create(std::move(base_arr), 3);
    auto target_col = build_float_array_column({{1, 0, 0}, {0, 1, 0}, {1, 1, 0}});

    Columns columns{base_const, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], 1.0f);
    ASSERT_FLOAT_EQ(res[1], 0.0f);
    ASSERT_NEAR(res[2], 1.0f / std::sqrt(2.0f), 1e-5f);
}

// cosine_similarity: non-const base, const target
TEST_F(VecMathFunctionsTest, cosineSimilarityConstTarget) {
    auto base_col = build_float_array_column({{1, 0, 0}, {0, 1, 0}, {1, 1, 0}});
    auto target_arr = build_float_array_column({{1, 0, 0}});
    auto target_const = ConstColumn::create(std::move(target_arr), 3);

    Columns columns{base_col, target_const};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], 1.0f);
    ASSERT_FLOAT_EQ(res[1], 0.0f);
    ASSERT_NEAR(res[2], 1.0f / std::sqrt(2.0f), 1e-5f);
}

// cosine_similarity: both const columns
TEST_F(VecMathFunctionsTest, cosineSimilarityBothConst) {
    auto base_arr = build_float_array_column({{1, 0, 0}});
    auto base_const = ConstColumn::create(std::move(base_arr), 2);
    auto target_arr = build_float_array_column({{0, 1, 0}});
    auto target_const = ConstColumn::create(std::move(target_arr), 2);

    Columns columns{base_const, target_const};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], 0.0f);
    ASSERT_FLOAT_EQ(res[1], 0.0f);
}

// cosine_similarity with isNorm=true (pre-normalized vectors)
TEST_F(VecMathFunctionsTest, cosineSimilarityNorm) {
    float inv_sqrt2 = 1.0f / std::sqrt(2.0f);
    auto base_col = build_float_array_column({{1, 0, 0}, {inv_sqrt2, inv_sqrt2, 0}});
    auto target_col = build_float_array_column({{1, 0, 0}, {inv_sqrt2, 0, inv_sqrt2}});

    Columns columns{base_col, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, true>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], 1.0f);
    ASSERT_NEAR(res[1], 0.5f, 1e-5f);
}

TEST_F(VecMathFunctionsTest, innerProduct) {
    auto base_col = build_float_array_column({{2, 3, -1}, {1, 2, 3}});
    auto target_col = build_float_array_column({{4, -2, 5}, {2, 0, 1}});

    Columns columns{base_col, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], -3.0f);
    ASSERT_FLOAT_EQ(res[1], 5.0f);
}

TEST_F(VecMathFunctionsTest, innerProductConstColumns) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    {
        auto base = ConstColumn::create(build_float_array_column({{2, 3}}), 2);
        auto target = build_float_array_column({{4, 5}, {1, -1}});
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_TRUE(result.ok());
        auto* data = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
        EXPECT_FLOAT_EQ(data[0], 23.0f);
        EXPECT_FLOAT_EQ(data[1], -1.0f);
    }

    {
        auto base = build_float_array_column({{4, 5}, {1, -1}});
        auto target = ConstColumn::create(build_float_array_column({{2, 3}}), 2);
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_TRUE(result.ok());
        auto* data = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
        EXPECT_FLOAT_EQ(data[0], 23.0f);
        EXPECT_FLOAT_EQ(data[1], -1.0f);
    }
}

TEST_F(VecMathFunctionsTest, innerProductInvalidArguments) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    {
        auto base = build_float_array_column({{1, 2}});
        auto target = build_float_array_column({{1, 2}, {3, 4}});
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_FALSE(result.ok());
        EXPECT_EQ(result.status().message(),
                  "inner_product requires equal length arrays. base array size is 1 and target array size is 2.");
    }

    {
        auto base = NullableColumn::create(build_float_array_column({{1}}), NullColumn::create(1, 1));
        auto target = build_float_array_column({{1}});
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_FALSE(result.ok());
        EXPECT_EQ(result.status().message(), "inner_product does not support null values. base array has null value.");
    }

    {
        auto elements = NullableColumn::create(FloatColumn::create(), NullColumn::create());
        elements->append_nulls(1);
        auto offsets = UInt32Column::create();
        offsets->append(0);
        offsets->append(1);
        auto base = ArrayColumn::create(std::move(elements), std::move(offsets));
        auto target = build_float_array_column({{1}});
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_FALSE(result.ok());
        EXPECT_EQ(result.status().message(), "inner_product does not support null values");
    }

    {
        auto base = ConstColumn::create(build_float_array_column({{1, 2}}), 2);
        auto target = build_float_array_column({{1, 2, 3}, {4, 5, 6}});
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_FALSE(result.ok());
        EXPECT_EQ(result.status().message(),
                  "inner_product requires equal length arrays in each row. base array dimension size is 2, target "
                  "array dimension size is 3.");
    }

    {
        auto base = build_float_array_column({{1, 2, 3}, {4, 5, 6}});
        auto target = ConstColumn::create(build_float_array_column({{1, 2}}), 2);
        auto result = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), {base, target});
        ASSERT_FALSE(result.ok());
        EXPECT_EQ(result.status().message(),
                  "inner_product requires equal length arrays in each row. base array dimension size is 3, target "
                  "array dimension size is 2.");
    }
}

TEST_F(VecMathFunctionsTest, innerProductDiffersFromCosineForUnnormalizedVectors) {
    auto base_col = build_float_array_column({{2, 0}});
    auto target_col = build_float_array_column({{3, 0}});
    Columns columns{base_col, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto inner_product = MathFunctions::inner_product<TYPE_FLOAT>(ctx.get(), columns);
    ASSERT_TRUE(inner_product.ok());
    auto cosine_similarity = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(cosine_similarity.ok());

    ASSERT_FLOAT_EQ(ColumnHelper::cast_to<TYPE_FLOAT>(inner_product.value())->get_data()[0], 6.0f);
    ASSERT_FLOAT_EQ(ColumnHelper::cast_to<TYPE_FLOAT>(cosine_similarity.value())->get_data()[0], 1.0f);
}

// cosine_similarity: zero vector returns 0 (not NaN/inf)
TEST_F(VecMathFunctionsTest, cosineSimilarityZeroVector) {
    auto base_col = build_float_array_column({{0, 0, 0}});
    auto target_col = build_float_array_column({{1, 0, 0}});

    Columns columns{base_col, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_FLOAT_EQ(res[0], 0.0f);
}

// cosine_similarity: tiny magnitude vectors should not produce inf/nan
TEST_F(VecMathFunctionsTest, cosineSimilarityTinyMagnitude) {
    float tiny = 1e-20f;
    auto base_arr = build_float_array_column({{tiny, tiny, tiny}});
    auto base_const = ConstColumn::create(std::move(base_arr), 2);
    auto target_col = build_float_array_column({{tiny, tiny, tiny}, {tiny, 0, 0}});

    Columns columns{base_const, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_TRUE(result.ok());
    auto* res = ColumnHelper::cast_to<TYPE_FLOAT>(result.value())->immutable_data().data();
    ASSERT_TRUE(std::isfinite(res[0]));
    ASSERT_TRUE(std::isfinite(res[1]));
    ASSERT_NEAR(res[0], 1.0f, 1e-3f); // same direction
}

// cosine_similarity: dimension mismatch should return error
TEST_F(VecMathFunctionsTest, cosineSimilarityDimMismatch) {
    auto base_col = build_float_array_column({{1, 0}});
    auto target_col = build_float_array_column({{1, 0, 0}});

    Columns columns{base_col, target_col};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = MathFunctions::cosine_similarity<TYPE_FLOAT, false>(ctx.get(), columns);
    ASSERT_FALSE(result.ok());
}

TEST_F(VecMathFunctionsTest, intToByteArray) {
    using Bytes = std::vector<uint8_t>;
    // Minimal two's-complement big-endian bytes, matching Java BigInteger.toByteArray().
    ASSERT_EQ(Bytes({0x00}), MathFunctions::int_to_byte_array<int32_t>(0));
    ASSERT_EQ(Bytes({0x01}), MathFunctions::int_to_byte_array<int32_t>(1));
    ASSERT_EQ(Bytes({0xFF}), MathFunctions::int_to_byte_array<int32_t>(-1));
    ASSERT_EQ(Bytes({0x7F}), MathFunctions::int_to_byte_array<int32_t>(127));
    ASSERT_EQ(Bytes({0x00, 0x80}), MathFunctions::int_to_byte_array<int32_t>(128));
    ASSERT_EQ(Bytes({0x80}), MathFunctions::int_to_byte_array<int32_t>(-128));
    ASSERT_EQ(Bytes({0xFF, 0x7F}), MathFunctions::int_to_byte_array<int32_t>(-129));
    ASSERT_EQ(Bytes({0x7F, 0xFF, 0xFF, 0xFF}),
              MathFunctions::int_to_byte_array<int32_t>(std::numeric_limits<int32_t>::max()));
    ASSERT_EQ(Bytes({0x80, 0x00, 0x00, 0x00}),
              MathFunctions::int_to_byte_array<int32_t>(std::numeric_limits<int32_t>::min()));

    ASSERT_EQ(Bytes({0xF9, 0xE3}), MathFunctions::int_to_byte_array<int64_t>(-1565));
    ASSERT_EQ(Bytes({0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}),
              MathFunctions::int_to_byte_array<int64_t>(std::numeric_limits<int64_t>::min()));
    ASSERT_EQ(Bytes({0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}),
              MathFunctions::int_to_byte_array<int64_t>(std::numeric_limits<int64_t>::max()));

    ASSERT_EQ(Bytes({0x01, 0x00}), MathFunctions::int_to_byte_array<int128_t>(256));
    Bytes int128_min(16, 0x00);
    int128_min[0] = 0x80;
    ASSERT_EQ(int128_min, MathFunctions::int_to_byte_array<int128_t>(std::numeric_limits<int128_t>::min()));
    Bytes int128_max(16, 0xFF);
    int128_max[0] = 0x7F;
    ASSERT_EQ(int128_max, MathFunctions::int_to_byte_array<int128_t>(std::numeric_limits<int128_t>::max()));
}

// DECIMAL256 has its own round / round_up_to / truncate, which keep the 256-bit width of the argument.
static ColumnPtr decimal256_column(const std::vector<std::string>& values, int scale) {
    auto column = DecimalV3Column<int256_t>::create(decimal_precision_limit<int256_t>, scale);
    for (const auto& value : values) {
        int256_t v;
        CHECK(!DecimalV3Cast::from_string<int256_t>(&v, decimal_precision_limit<int256_t>, scale, value.data(),
                                                    value.size()))
                << value;
        column->append(v);
    }
    return column;
}

static std::vector<std::string> decimal256_strings(const ColumnPtr& column, int scale) {
    std::vector<std::string> res;
    ColumnPtr data = FunctionHelper::get_data_column_of_const(column);
    const NullColumn* nulls = nullptr;
    if (data->is_nullable()) {
        nulls = down_cast<const NullableColumn*>(data.get())->null_column().get();
        data = FunctionHelper::get_data_column_of_nullable(data);
    }
    const auto& values = ColumnHelper::cast_to_raw<TYPE_DECIMAL256>(data)->get_data();
    for (size_t i = 0; i < column->size(); i++) {
        size_t row = column->is_constant() ? 0 : i;
        if (nulls != nullptr && nulls->get_data()[row]) {
            res.emplace_back("NULL");
        } else {
            res.emplace_back(DecimalV3Cast::to_string<int256_t>(values[row], decimal_precision_limit<int256_t>, scale));
        }
    }
    return res;
}

static std::unique_ptr<FunctionContext> decimal256_context(int scale) {
    FunctionContext::TypeDesc return_type;
    return_type.type = TYPE_DECIMAL256;
    return_type.precision = decimal_precision_limit<int256_t>;
    return_type.scale = scale;
    return std::unique_ptr<FunctionContext>(
            FunctionContext::create_test_context(std::vector<FunctionContext::TypeDesc>(), return_type));
}

TEST_F(VecMathFunctionsTest, Decimal256RoundUpToTest) {
    // 60 integer digits, more than DECIMAL128 can hold
    const std::string big = "123456789012345678901234567890123456789012345678901234567890";
    Columns columns{
            decimal256_column({big + ".1250000000", "-" + big + ".1250000000", "0.0049999999", "-1.0050000000"}, 10),
            ColumnHelper::create_const_column<TYPE_INT>(2, 4)};
    auto ctx = decimal256_context(2);
    auto res = MathFunctions::round_up_to_decimal256(ctx.get(), columns).value();
    ASSERT_EQ((std::vector<std::string>{big + ".13", "-" + big + ".13", "0.00", "-1.01"}), decimal256_strings(res, 2));
}

TEST_F(VecMathFunctionsTest, Decimal256RoundTest) {
    Columns columns{decimal256_column({"2.5", "-2.5", "2.4", "99999999999999999999999999999999999999999999.5"}, 1)};
    auto ctx = decimal256_context(0);
    auto res = MathFunctions::round_decimal256(ctx.get(), columns).value();
    ASSERT_EQ((std::vector<std::string>{"3", "-3", "2", "100000000000000000000000000000000000000000000"}),
              decimal256_strings(res, 0));
}

TEST_F(VecMathFunctionsTest, Decimal256TruncateTest) {
    // a negative scale truncates digits left of the point
    Columns columns{decimal256_column({"12345.6789", "-12399.9999"}, 4),
                    ColumnHelper::create_const_column<TYPE_INT>(-2, 2)};
    auto ctx = decimal256_context(0);
    auto res = MathFunctions::truncate_decimal256(ctx.get(), columns).value();
    ASSERT_EQ((std::vector<std::string>{"12300", "-12300"}), decimal256_strings(res, 0));
}

TEST_F(VecMathFunctionsTest, Decimal256TruncateByColTest) {
    // a non-constant scale keeps the scale of the argument
    auto scales = Int32Column::create();
    scales->append(1);
    scales->append(3);
    Columns columns{decimal256_column({"1.2345678900", "-1.2345678900"}, 10), std::move(scales)};
    auto ctx = decimal256_context(10);
    auto res = MathFunctions::truncate_decimal256(ctx.get(), columns).value();
    ASSERT_EQ((std::vector<std::string>{"1.2000000000", "-1.2340000000"}), decimal256_strings(res, 10));
}

TEST_F(VecMathFunctionsTest, Decimal256RoundUpToOverflowTest) {
    // scaling a 60-digit value up by 10^66 does not fit in 256 bits, the row becomes NULL
    const std::string big = "123456789012345678901234567890123456789012345678901234567890";
    auto c0 = decimal256_column({big + ".0000000000", "1.5000000000"}, 10);
    Columns columns{c0, ColumnHelper::create_const_column<TYPE_INT>(76, 2)};
    auto ctx = decimal256_context(76);
    auto res = MathFunctions::round_up_to_decimal256(ctx.get(), columns).value();
    ASSERT_TRUE(res->is_nullable());
    ASSERT_TRUE(res->is_null(0));
    ASSERT_FALSE(res->is_null(1));
}

TEST_F(VecMathFunctionsTest, Decimal256RoundRegistryTest) {
    // the ids the FE resolves round / dround / truncate on a DECIMAL256 argument to
    using FnPtr = StatusOr<ColumnPtr> (*)(FunctionContext*, const Columns&);
    const std::vector<std::tuple<uint64_t, uint8_t, FnPtr>> expected{
            {101253, 1, &MathFunctions::round_decimal256},    {101263, 2, &MathFunctions::round_up_to_decimal256},
            {101273, 1, &MathFunctions::round_decimal256},    {101283, 2, &MathFunctions::round_up_to_decimal256},
            {101293, 2, &MathFunctions::truncate_decimal256},
    };
    for (const auto& [id, args, fn] : expected) {
        const auto* descriptor = BuiltinFunctions::find_builtin_function(id);
        ASSERT_NE(nullptr, descriptor) << id;
        EXPECT_EQ(args, descriptor->args_nums) << id;
        const auto* target = descriptor->scalar_function.target<FnPtr>();
        ASSERT_NE(nullptr, target) << id;
        EXPECT_EQ(fn, *target) << id;
    }
}

} // namespace starrocks
