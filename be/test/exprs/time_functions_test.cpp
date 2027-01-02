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

#include "exprs/time_functions.h"

#include <cctz/civil_time.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <array>
#include <cstring>
#include <limits>
#include <optional>
#include <random>
#include <utility>
#include <vector>

#include "base/testutil/assert.h"
#include "base/time/timezone_utils.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/vectorized_fwd.h"
#include "exprs/function_context.h"
#include "exprs/mock_vectorized_expr.h"
#include "gen_cpp/InternalService_types.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "testutil/function_utils.h"
#include "types/date_value.h"
#include "types/datetime_value.h"
#include "types/logical_type.h"
#include "types/time_types.h"

namespace starrocks {

class TimeFunctionsTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::INT;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);

        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone("America/Los_Angeles");
        _state = std::make_shared<RuntimeState>(globals);
        _utils = std::make_shared<FunctionUtils>(_state.get());
    }

    TExprNode expr_node;

protected:
    std::shared_ptr<RuntimeState> _state;
    std::shared_ptr<FunctionUtils> _utils;
};

TEST_F(TimeFunctionsTest, yearTest) {
    Columns columns;

    auto tc = TimestampColumn::create();
    for (int j = 0; j < 20; ++j) {
        tc->append(TimestampValue::create(2000 + j, 1, 1, 0, 30, 30));
    }

    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::year(_utils->get_fn_ctx(), columns).value();

    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ(2000 + k, v->immutable_data()[k]);
    }
}

TEST_F(TimeFunctionsTest, quarterNullTest) {
    Columns columns;

    auto null = NullColumn::create();
    auto tc = TimestampColumn::create();
    for (int j = 0; j < 10; ++j) {
        tc->append(TimestampValue::create(2000, j + 1, 1, 0, 30, 30));
        null->append(j % 2 == 0);
    }

    columns.emplace_back(NullableColumn::create(tc, null));

    ColumnPtr result = TimeFunctions::quarter(_utils->get_fn_ctx(), columns).value();

    ASSERT_TRUE(result->is_nullable());
    ASSERT_FALSE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_INT>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

    for (int k = 0; k < 10; ++k) {
        if (k % 2 != 0) {
            result->is_null(k);
        }

        ASSERT_EQ((k) / 3 + 1, v->immutable_data()[k]);
    }
}

TEST_F(TimeFunctionsTest, yearAddTest) {
    Columns columns;

    auto tc = TimestampColumn::create();
    auto year = Int32Column::create();
    for (int j = 0; j < 20; ++j) {
        tc->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
        year->append(j);
    }

    columns.emplace_back(tc);
    columns.emplace_back(year);

    ColumnPtr result = TimeFunctions::years_add(_utils->get_fn_ctx(), columns).value();

    ASSERT_FALSE(result->is_timestamp());
    ASSERT_TRUE(result->is_nullable());

    auto v = ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ(TimestampValue::create(2000 + k, 1, 1, 0, 30, 30), v->immutable_data()[k]);
        ASSERT_FALSE(result->is_null(k));
    }
}

// An offset that leaves [0000-01-01, 9999-12-31] returns NULL. It used to come back as a plausible but
// wrong date, e.g. months_add('2020-01-01', 141206412) = 9999-12-13.
TEST_F(TimeFunctionsTest, addOutOfRangeReturnsNull) {
    using Fn = StatusOr<ColumnPtr> (*)(FunctionContext*, const Columns&);
    auto call = [this](Fn fn, const TimestampValue& ts, int32_t count) -> std::optional<TimestampValue> {
        Columns columns;
        auto tc = TimestampColumn::create();
        tc->append(ts);
        auto ic = Int32Column::create();
        ic->append(count);
        columns.emplace_back(std::move(tc));
        columns.emplace_back(std::move(ic));
        ColumnPtr result = fn(_utils->get_fn_ctx(), columns).value();
        if (result->is_null(0)) {
            return std::nullopt;
        }
        const Column* data = result->is_nullable()
                                     ? ColumnHelper::as_raw_column<NullableColumn>(result)->data_column().get()
                                     : result.get();
        return ColumnHelper::cast_to_raw<TYPE_DATETIME>(data)->immutable_data()[0];
    };
    const TimestampValue base = TimestampValue::create(2020, 1, 1, 0, 0, 0);
    const int32_t int_min = std::numeric_limits<int32_t>::min();

    ASSERT_EQ(std::nullopt, call(&TimeFunctions::months_add, base, 141206412));
    ASSERT_EQ(std::nullopt, call(&TimeFunctions::quarters_add, base, 47068804));
    ASSERT_EQ(std::nullopt, call(&TimeFunctions::weeks_add, base, 613566757));
    ASSERT_EQ(std::nullopt, call(&TimeFunctions::months_sub, base, int_min));
    ASSERT_EQ(std::nullopt, call(&TimeFunctions::months_add, TimestampValue::create(9999, 12, 1, 0, 0, 0), 1));
    ASSERT_EQ(TimestampValue::create(9999, 12, 31, 0, 0, 0),
              call(&TimeFunctions::months_add, TimestampValue::create(9999, 1, 31, 0, 0, 0), 11));
    // seconds_sub(ts, INT_MIN) adds 2^31 seconds; negating INT_MIN in 32 bits used to subtract them.
    ASSERT_EQ(TimestampValue::create(2088, 1, 19, 3, 14, 8), call(&TimeFunctions::seconds_sub, base, int_min));
}

TEST_F(TimeFunctionsTest, quarterAddTest) {
    Columns columns;

    auto tc = TimestampColumn::create();
    auto quarter = Int32Column::create();

    tc->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
    quarter->append(2);

    columns.emplace_back(tc);
    columns.emplace_back(quarter);

    ColumnPtr result = TimeFunctions::quarters_add(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_nullable());
    auto v = ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

    ASSERT_EQ(TimestampValue::create(2000, 7, 1, 0, 30, 30), v->immutable_data()[0]);
    ASSERT_FALSE(result->is_null(0));
}

TEST_F(TimeFunctionsTest, millisAddTest) {
    Columns columns;

    auto tc = TimestampColumn::create();
    auto millis = Int32Column::create();

    tc->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
    millis->append(200);

    columns.emplace_back(tc);
    columns.emplace_back(millis);

    ColumnPtr result = TimeFunctions::millis_add(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_nullable());
    auto v = ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

    TimestampValue check_ts;
    check_ts.from_timestamp(2000, 1, 1, 0, 30, 30, 200 * 1000);

    ASSERT_EQ(check_ts, v->immutable_data()[0]);
    ASSERT_FALSE(result->is_null(0));
}

TEST_F(TimeFunctionsTest, yearOverflowTest) {
    Columns columns;

    auto tc = TimestampColumn::create();
    auto year = Int32Column::create();
    tc->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
    year->append(8000);

    tc->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
    year->append(7999);

    columns.emplace_back(tc);
    columns.emplace_back(year);

    ColumnPtr result = TimeFunctions::years_add(_utils->get_fn_ctx(), columns).value();

    ASSERT_FALSE(result->is_timestamp());
    ASSERT_TRUE(result->is_nullable());

    auto v = ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

    ASSERT_TRUE(result->is_null(0));

    ASSERT_EQ(TimestampValue::create(9999, 1, 1, 0, 30, 30), v->get_data()[1]);
    ASSERT_FALSE(result->is_null(1));
}

TEST_F(TimeFunctionsTest, monthTest) {
    Columns columns;
    auto tc = TimestampColumn::create();
    for (int j = 0; j < 20; ++j) {
        tc->append(TimestampValue::create(2000, j + 1, 1, 0, 1, 1));
    }
    columns.emplace_back(tc);

    ColumnPtr years = TimeFunctions::year(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(years->is_numeric());
    ASSERT_FALSE(years->is_nullable());
    ColumnPtr result = TimeFunctions::month(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto year_values = ColumnHelper::cast_to<TYPE_INT>(years);
    auto month_values = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t j = 0; j < tc->size(); ++j) {
        ASSERT_EQ(2000 + (j / 12), year_values->get_data()[j]);
        ASSERT_EQ((j + 1) % 13 + (j + 1) / 13, month_values->get_data()[j]);
    }
}

TEST_F(TimeFunctionsTest, dayOfWeekTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 7, 5, 0, 1, 1));  // Sunday
    tc->append(TimestampValue::create(2020, 7, 6, 0, 1, 1));  // Monday
    tc->append(TimestampValue::create(2020, 7, 7, 0, 1, 1));  // Tuesday
    tc->append(TimestampValue::create(2020, 7, 8, 0, 1, 1));  // Wednesday
    tc->append(TimestampValue::create(2020, 7, 9, 0, 1, 1));  // Thursday
    tc->append(TimestampValue::create(2020, 7, 10, 0, 1, 1)); // Friday
    tc->append(TimestampValue::create(2020, 7, 11, 0, 1, 1)); // Saturday
    tc->append(TimestampValue::create(2020, 7, 12, 0, 1, 1)); // Sunday
    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::day_of_week(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto week_days = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t i = 0; i < tc->size(); ++i) {
        ASSERT_EQ((i + 1) == 7 ? 7 : (i + 1) % 7, week_days->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, dayOfYearTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 0, 1, 1));
    tc->append(TimestampValue::create(2020, 2, 2, 0, 0, 1));
    tc->append(TimestampValue::create(2020, 3, 6, 0, 1, 1));
    tc->append(TimestampValue::create(2020, 4, 8, 0, 1, 1));
    tc->append(TimestampValue::create(2020, 5, 9, 0, 1, 1));
    tc->append(TimestampValue::create(2020, 11, 3, 0, 1, 1));

    int days[] = {1, 33, 66, 99, 130, 308};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::day_of_year(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto year_days = ColumnHelper::cast_to<TYPE_INT>(result);

    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], year_days->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, weekOfYearTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 0, 1, 1));
    tc->append(TimestampValue::create(2020, 7, 5, 3, 0, 1));
    tc->append(TimestampValue::create(2020, 3, 28, 7, 12, 1));
    tc->append(TimestampValue::create(2020, 4, 8, 2, 3, 34));
    tc->append(TimestampValue::create(2020, 8, 9, 5, 1, 1));
    tc->append(TimestampValue::create(2020, 12, 31, 8, 8, 13));

    int weeks[] = {1, 27, 13, 15, 32, 53};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::week_of_year(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto year_weeks = ColumnHelper::cast_to<TYPE_INT>(result);

    for (size_t i = 0; i < std::size(weeks); ++i) {
        ASSERT_EQ(weeks[i], year_weeks->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, weekOfYearIsoTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2023, 1, 5, 0, 5, 0));
    tc->append(TimestampValue::create(2023, 1, 9, 0, 9, 0));
    tc->append(TimestampValue::create(2023, 1, 2, 0, 2, 0));
    tc->append(TimestampValue::create(2023, 1, 6, 0, 6, 0));
    tc->append(TimestampValue::create(2023, 1, 3, 0, 3, 0));
    tc->append(TimestampValue::create(2023, 1, 7, 0, 7, 0));
    tc->append(TimestampValue::create(2023, 1, 10, 0, 10, 0));
    tc->append(TimestampValue::create(2023, 1, 1, 0, 1, 0));
    tc->append(TimestampValue::create(2023, 1, 4, 0, 4, 0));
    tc->append(TimestampValue::create(2023, 1, 8, 0, 8, 0));

    int weeks[] = {1, 2, 1, 1, 1, 1, 2, 52, 1, 1};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::week_of_year_iso(_utils->get_fn_ctx(), columns).value();

    auto year_weeks = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t i = 0; i < std::size(weeks); ++i) {
        ASSERT_EQ(weeks[i], year_weeks->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, weekWithDefaultModeTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2007, 1, 1, 0, 0, 0));
    tc->append(TimestampValue::create(2017, 5, 1, 0, 0, 0));
    tc->append(TimestampValue::create(2020, 9, 23, 0, 0, 0));
    tc->append(TimestampValue::create(2015, 10, 11, 0, 0, 0));

    int weeks[] = {0, 18, 38, 41};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::week_of_year_with_default_mode(_utils->get_fn_ctx(), columns).value();

    auto year_weeks = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t i = 0; i < std::size(weeks); ++i) {
        ASSERT_EQ(weeks[i], year_weeks->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, dayofweekisoTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2023, 1, 1, 0, 5, 0));
    tc->append(TimestampValue::create(2023, 1, 2, 0, 9, 0));
    tc->append(TimestampValue::create(2023, 1, 3, 0, 2, 0));

    int days[] = {7, 1, 2};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::day_of_week_iso(_utils->get_fn_ctx(), columns).value();

    auto ret = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], ret->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, weekdayTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2023, 1, 1, 0, 5, 0));
    tc->append(TimestampValue::create(2023, 1, 2, 0, 9, 0));
    tc->append(TimestampValue::create(2023, 1, 3, 0, 2, 0));

    int days[] = {6, 0, 1};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::week_day(_utils->get_fn_ctx(), columns).value();

    auto ret = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], ret->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, weekWithModeTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2007, 1, 1, 0, 0, 0));
    tc->append(TimestampValue::create(2017, 5, 1, 0, 0, 0));
    tc->append(TimestampValue::create(2020, 9, 23, 0, 0, 0));
    tc->append(TimestampValue::create(2015, 10, 11, 0, 0, 0));
    tc->append(TimestampValue::create(2014, 12, 11, 0, 0, 0));
    tc->append(TimestampValue::create(2001, 5, 3, 0, 0, 0));
    tc->append(TimestampValue::create(2005, 2, 3, 0, 0, 0));
    tc->append(TimestampValue::create(2003, 9, 3, 0, 0, 0));

    auto mode_column = ColumnTestHelper::build_column<int32_t>({3, 2, 1, 0, 5, 7, 4, 6});

    int weeks[] = {1, 18, 39, 41, 49, 18, 5, 36};

    Columns columns;
    columns.emplace_back(tc);
    columns.emplace_back(mode_column);

    ColumnPtr result = TimeFunctions::week_of_year_with_mode(_utils->get_fn_ctx(), columns).value();

    auto year_weeks = ColumnHelper::cast_to<TYPE_INT>(result);
    for (size_t i = 0; i < std::size(weeks); ++i) {
        ASSERT_EQ(weeks[i], year_weeks->get_data()[i]);
    }
}

// A datetime before 0000-01-01 (e.g. str_to_date('0000-01-00', '%Y-%m-%d')) used to hit a DCHECK in compute_daynr().
TEST_F(TimeFunctionsTest, weekFunctionsYearBeforeZeroTest) {
    TimestampValue ts;
    ts._timestamp = timestamp::from_julian_and_time(date::from_date(0, 1, 1) - 1, 0);
    ASSERT_FALSE(ts.is_valid());

    auto tc = TimestampColumn::create();
    tc->append(ts);
    Columns columns;
    columns.emplace_back(std::move(tc));
    Columns columns_with_mode = columns;
    columns_with_mode.emplace_back(ColumnHelper::create_const_column<TYPE_INT>(3, 1));

    ASSERT_TRUE(TimeFunctions::year_week_with_default_mode(_utils->get_fn_ctx(), columns).ok());
    ASSERT_TRUE(TimeFunctions::year_week_with_mode(_utils->get_fn_ctx(), columns_with_mode).ok());
    ASSERT_TRUE(TimeFunctions::week_of_year_with_default_mode(_utils->get_fn_ctx(), columns).ok());
    ASSERT_TRUE(TimeFunctions::week_of_year_iso(_utils->get_fn_ctx(), columns).ok());
    ASSERT_TRUE(TimeFunctions::week_of_year_with_mode(_utils->get_fn_ctx(), columns_with_mode).ok());
}

TEST_F(TimeFunctionsTest, toDateTest) {
    const int year = 2020, month = 6, day = 18;
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(year, month, day, 19, 21, 21));
    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::to_date(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_date());
    ASSERT_FALSE(result->is_nullable());

    DateValue date = DateValue::create(year, month, day);
    auto dates = ColumnHelper::cast_to<TYPE_DATE>(result);
    ASSERT_TRUE(date == dates->get_data()[0]);
}

using TestTeradataForamtParam = std::tuple<std::string, std::string, std::string>;

class ToTeraDateTestFixture : public ::testing::TestWithParam<TestTeradataForamtParam> {};

TEST_P(ToTeraDateTestFixture, to_tera_date) {
    auto& [datetime_str, format_str, expect_str] = GetParam();

    TQueryGlobals globals;
    globals.__set_now_string("2019-08-06 01:38:57");
    globals.__set_timestamp_ms(1565080737805);
    globals.__set_time_zone("America/Los_Angeles");
    auto state = std::make_shared<RuntimeState>(globals);
    auto utils = std::make_shared<FunctionUtils>(state.get());

    Columns columns;
    auto data = BinaryColumn::create();
    data->append(datetime_str);
    auto format_data = BinaryColumn::create();
    format_data->append(format_str);
    auto format = ConstColumn::create(format_data, 1);

    columns.emplace_back(data);
    columns.emplace_back(format);

    utils->get_fn_ctx()->set_constant_columns(columns);

    // prepare
    ASSERT_TRUE(TimeFunctions::to_tera_date_prepare(utils->get_fn_ctx(),
                                                    FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    // execute
    ColumnPtr result = TimeFunctions::to_tera_date(utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_date());
    ASSERT_FALSE(result->is_nullable());

    auto dates = ColumnHelper::cast_to<TYPE_DATE>(result);
    std::cout << " real   : " << dates->get_data()[0].to_string() << std::endl;
    std::cout << " expect : " << expect_str << std::endl;
    std::cout << std::endl;
    ASSERT_TRUE(expect_str == dates->get_data()[0].to_string());

    // close
    ASSERT_TRUE(
            TimeFunctions::to_tera_date_close(utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

INSTANTIATE_TEST_SUITE_P(ToDateV2Test, ToTeraDateTestFixture,
                         ::testing::Values(
                                 // clang-format: off
                                 TestTeradataForamtParam("1994-09-09", "yyyy-mm-dd", "1994-09-09"),
                                 TestTeradataForamtParam("04-08-1988", "mm-dd-yyyy", "1988-04-08"),
                                 TestTeradataForamtParam("04.1988,08", "mm.yyyy,dd", "1988-04-08"),
                                 TestTeradataForamtParam("1994", "yyyy", "1994-01-01"),
                                 TestTeradataForamtParam(";198804:08", ";yyyymm:dd", "1988-04-08")
                                 // clang-format: on
                                 ));

using TestToTimestampParam = std::tuple<std::string, std::string, std::string>;

class ToTimestampTestFixture : public ::testing::TestWithParam<TestToTimestampParam> {};

TEST_P(ToTimestampTestFixture, to_tera_timestamp) {
    auto& [datetime_str, format_str, expect_str] = GetParam();

    TQueryGlobals globals;
    globals.__set_now_string("2019-08-06 01:38:57");
    globals.__set_timestamp_ms(1565080737805);
    globals.__set_time_zone("America/Los_Angeles");
    auto state = std::make_shared<RuntimeState>(globals);
    auto utils = std::make_shared<FunctionUtils>(state.get());

    Columns columns;
    auto data = BinaryColumn::create();
    data->append(datetime_str);
    auto format_data = BinaryColumn::create();
    format_data->append(format_str);
    auto format = ConstColumn::create(format_data, 1);

    columns.emplace_back(data);
    columns.emplace_back(format);

    utils->get_fn_ctx()->set_constant_columns(columns);

    // prepare
    ASSERT_TRUE(TimeFunctions::to_tera_timestamp_prepare(utils->get_fn_ctx(),
                                                         FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    // execute
    ColumnPtr result = TimeFunctions::to_tera_timestamp(utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_timestamp());
    ASSERT_FALSE(result->is_nullable());

    auto dates = ColumnHelper::cast_to<TYPE_DATETIME>(result);
    std::cout << " real   : " << dates->get_data()[0].to_string() << std::endl;
    std::cout << " expect : " << expect_str << std::endl;
    std::cout << std::endl;
    ASSERT_TRUE(expect_str == dates->get_data()[0].to_string());

    // close
    ASSERT_TRUE(TimeFunctions::to_tera_timestamp_close(utils->get_fn_ctx(),
                                                       FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

INSTANTIATE_TEST_SUITE_P(
        ToTimestampTest, ToTimestampTestFixture,
        ::testing::Values(
                // clang-format: off
                TestTeradataForamtParam("1994-09-09", "yyyy-mm-dd", "1994-09-09 00:00:00"),
                TestTeradataForamtParam("04-08-1988", "mm-dd-yyyy", "1988-04-08 00:00:00"),
                TestTeradataForamtParam("04.1988,08", "mm.yyyy,dd", "1988-04-08 00:00:00"),
                TestTeradataForamtParam(";198804:08", ";yyyymm:dd", "1988-04-08 00:00:00"),
                TestTeradataForamtParam("1988/04/08 2", "yyyy/mm/dd hh", "1988-04-08 02:00:00"),
                TestTeradataForamtParam("1988/04/08 14", "yyyy/mm/dd hh24", "1988-04-08 14:00:00"),
                TestTeradataForamtParam("1988/04/08 14:15", "yyyy/mm/dd hh24:mi", "1988-04-08 14:15:00"),
                TestTeradataForamtParam("1988/04/08 14:15:16", "yyyy/mm/dd hh24:mi:ss", "1988-04-08 14:15:16"),
                TestTeradataForamtParam("1988/04/08 2:3:4", "yyyy/mm/dd hh24:mi:ss", "1988-04-08 02:03:04"),
                TestTeradataForamtParam("1988/04/08 2 am:3:4", "yyyy/mm/dd hh am:mi:ss", "1988-04-08 02:03:04"),
                TestTeradataForamtParam("1988/04/08 2 pm:3:4", "yyyy/mm/dd hh pm:mi:ss", "1988-04-08 14:03:04"),
                TestTeradataForamtParam("1988/04/08 02:03:04", "yyyy/mm/dd hh24:mi:ss", "1988-04-08 02:03:04")

                // clang-format: on
                ));

TEST_F(TimeFunctionsTest, dateAndDaysDiffTest) {
    auto tc1 = TimestampColumn::create();
    auto tc2 = TimestampColumn::create();
    // group 1
    tc1->append(TimestampValue::create(2012, 8, 30, 0, 0, 0));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // group 2
    tc1->append(TimestampValue::create(2012, 8, 30, 0, 0, 1));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // group 3
    tc1->append(TimestampValue::create(2012, 9, 1, 0, 0, 1));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // group 4
    tc1->append(TimestampValue::create(2012, 8, 23, 0, 0, 5));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // group 5
    tc1->append(TimestampValue::create(2020, 6, 20, 13, 48, 25));
    tc2->append(TimestampValue::create(2020, 6, 20, 13, 48, 30));
    // group 6
    tc1->append(TimestampValue::create(2020, 6, 20, 13, 48, 30));
    tc2->append(TimestampValue::create(2020, 6, 20, 13, 48, 25));

    Columns columns;
    columns.emplace_back(tc1);
    columns.emplace_back(tc2);

    // date_diff
    {
        ColumnPtr result = TimeFunctions::date_diff(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);
        ASSERT_EQ("[6, 6, 8, -1, 0, 0]", result->debug_string());
    }

    // days_diff
    {
        ColumnPtr result = TimeFunctions::days_diff(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ("[5, 6, 8, 0, 0, 0]", result->debug_string());
    }
}

// The time of day decides whether the last month or year is a full one. It has a microsecond part.
TEST_F(TimeFunctionsTest, monthAndYearDiffWithMicroseconds) {
    auto to = TimestampColumn::create();
    auto from = TimestampColumn::create();
    // one full month and year: 1 second is more than 0.5 second
    to->append(TimestampValue::create(2024, 3, 15, 0, 0, 1, 0));
    from->append(TimestampValue::create(2024, 2, 15, 0, 0, 0, 500000));
    to->append(TimestampValue::create(2025, 2, 15, 23, 0, 0, 0));
    from->append(TimestampValue::create(2024, 2, 15, 22, 59, 59, 999999));
    // 1 microsecond short of it
    to->append(TimestampValue::create(2025, 2, 15, 22, 59, 59, 999998));
    from->append(TimestampValue::create(2024, 2, 15, 22, 59, 59, 999999));
    // the same, the other way round
    to->append(TimestampValue::create(2024, 2, 15, 22, 59, 59, 999999));
    from->append(TimestampValue::create(2025, 2, 15, 23, 0, 0, 0));

    Columns columns{to, from};
    EXPECT_EQ("[1, 12, 11, -12]", TimeFunctions::months_diff_v2(_utils->get_fn_ctx(), columns).value()->debug_string());
    EXPECT_EQ("[0, 1, 0, -1]", TimeFunctions::years_diff_v2(_utils->get_fn_ctx(), columns).value()->debug_string());
}

TEST_F(TimeFunctionsTest, dateDiffTest) {
    // constant type and non-constant lhs and rhs.
    {
        using CaseType = std::tuple<std::string, std::vector<TimestampValue>, std::vector<TimestampValue>, std::string>;
        std::vector<CaseType> cases{
                {"day",
                 {TimestampValue::create(2012, 8, 30, 0, 0, 0), TimestampValue::create(2012, 8, 30, 0, 0, 1),
                  TimestampValue::create(2012, 9, 1, 0, 0, 1), TimestampValue::create(2012, 8, 23, 0, 0, 5),
                  TimestampValue::create(2020, 6, 20, 13, 48, 25), TimestampValue::create(2020, 6, 20, 13, 48, 30)},
                 {TimestampValue::create(2012, 8, 24, 0, 0, 1), TimestampValue::create(2012, 8, 24, 0, 0, 1),
                  TimestampValue::create(2012, 8, 24, 0, 0, 1), TimestampValue::create(2012, 8, 24, 0, 0, 1),
                  TimestampValue::create(2020, 6, 20, 13, 48, 30), TimestampValue::create(2020, 6, 20, 13, 48, 25)},
                 "[5, 6, 8, 0, 0, 0]"},
                {"month",
                 {TimestampValue::create(2012, 8, 30, 0, 0, 0), TimestampValue::create(2012, 8, 30, 0, 0, 1),
                  TimestampValue::create(2012, 9, 1, 0, 0, 1), TimestampValue::create(2012, 8, 23, 0, 0, 5),
                  TimestampValue::create(2020, 6, 20, 13, 48, 25), TimestampValue::create(2020, 6, 20, 13, 48, 30)},
                 {TimestampValue::create(2012, 8, 24, 0, 0, 1), TimestampValue::create(2012, 8, 24, 0, 0, 1),
                  TimestampValue::create(2012, 8, 24, 0, 0, 1), TimestampValue::create(2012, 8, 24, 0, 0, 1),
                  TimestampValue::create(2020, 6, 20, 13, 48, 30), TimestampValue::create(2020, 6, 20, 13, 48, 25)},
                 "[0, 0, 0, 0, 0, 0]"},
        };

        for (const auto& [type_value, lhs_values, rhs_values, expected_out] : cases) {
            std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
            Columns columns;

            auto type_col = ConstColumn::create(BinaryColumn::create());
            auto lhs_col = TimestampColumn::create();
            auto rhs_col = TimestampColumn::create();

            type_col->append_datum(Slice(type_value));
            for (const auto& v : lhs_values) {
                lhs_col->append_datum(v);
            }
            for (const auto& v : rhs_values) {
                rhs_col->append_datum(v);
            }

            columns.clear();
            columns.emplace_back(type_col);
            columns.emplace_back(lhs_col);
            columns.emplace_back(rhs_col);
            ctx->set_constant_columns(columns);

            ASSERT_TRUE(TimeFunctions::datediff_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                                .ok());
            ColumnPtr result = TimeFunctions::datediff(ctx.get(), columns).value();
            ASSERT_TRUE(
                    TimeFunctions::datediff_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

            ASSERT_EQ(expected_out, result->debug_string());
        }
    }

    // non-constant type, lhs and rhs.
    {
        using CaseType = std::tuple<std::vector<std::string>, std::vector<TimestampValue>, std::vector<TimestampValue>,
                                    std::string>;
        std::vector<CaseType> cases{
                {{"day", "day", "month", "day", "month", "month"},
                 {TimestampValue::create(2012, 8, 30, 0, 0, 0), TimestampValue::create(2012, 8, 30, 0, 0, 1),
                  TimestampValue::create(2012, 9, 1, 0, 0, 1), TimestampValue::create(2012, 8, 23, 0, 0, 5),
                  TimestampValue::create(2020, 6, 20, 13, 48, 25), TimestampValue::create(2020, 6, 20, 13, 48, 30)},
                 {TimestampValue::create(2012, 8, 24, 0, 0, 1), TimestampValue::create(2012, 8, 24, 0, 0, 1),
                  TimestampValue::create(2012, 8, 24, 0, 0, 1), TimestampValue::create(2012, 8, 24, 0, 0, 1),
                  TimestampValue::create(2020, 6, 20, 13, 48, 30), TimestampValue::create(2020, 6, 20, 13, 48, 25)},
                 "[5, 6, 0, 0, 0, 0]"}};

        for (const auto& [type_values, lhs_values, rhs_values, expected_out] : cases) {
            std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
            Columns columns;

            auto type_col = BinaryColumn::create();
            auto lhs_col = TimestampColumn::create();
            auto rhs_col = TimestampColumn::create();

            for (const auto& v : type_values) {
                type_col->append_datum(Slice(v));
            }
            for (const auto& v : lhs_values) {
                lhs_col->append_datum(v);
            }
            for (const auto& v : rhs_values) {
                rhs_col->append_datum(v);
            }

            columns.clear();
            columns.emplace_back(type_col);
            columns.emplace_back(lhs_col);
            columns.emplace_back(rhs_col);
            ctx->set_constant_columns(columns);

            ASSERT_TRUE(TimeFunctions::datediff_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                                .ok());
            ColumnPtr result = TimeFunctions::datediff(ctx.get(), columns).value();
            ASSERT_TRUE(
                    TimeFunctions::datediff_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

            ASSERT_EQ(expected_out, result->debug_string());
        }
    }
}

TEST_F(TimeFunctionsTest, timeDiffTest) {
    auto tc1 = TimestampColumn::create();
    auto tc2 = TimestampColumn::create();
    // group 1: from TimestampFunctionsTest.time_diff_test
    tc1->append(TimestampValue::create(2019, 7, 18, 12, 0, 0));
    tc2->append(TimestampValue::create(2019, 7, 18, 13, 1, 2));
    // group 2
    auto t1 = TimestampValue::create(2020, 6, 20, 0, 1, 1);
    auto t2 = TimestampValue::create(2019, 5, 10, 13, 12, 11);

    cctz::civil_second s1(2020, 6, 20, 0, 1, 1);
    cctz::civil_second s2(2019, 5, 10, 13, 12, 11);

    tc1->append(t1);
    tc2->append(t2);

    Columns columns;
    columns.emplace_back(tc1);
    columns.emplace_back(tc2);

    ColumnPtr result = TimeFunctions::time_diff(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_TIME>(result);
    ASSERT_EQ(-3662, v->get_data()[0]);
    ASSERT_EQ(s1 - s2, v->get_data()[1]);
}

TEST_F(TimeFunctionsTest, yearsDiffTest) {
    {
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        for (int j = 0; j < 20; ++j) {
            tc1->append(TimestampValue::create(2001, 11, 1, 0, 30, 30));
            tc2->append(TimestampValue::create(2000, 12, 1, 0, 30, 30));
        }

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::years_diff(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        for (int k = 0; k < 20; ++k) {
            ASSERT_EQ(0, v->get_data()[k]);
        }
    }

    {
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        for (int j = 0; j < 20; ++j) {
            tc1->append(TimestampValue::create(2002, 12, 1, 0, 30, 30));
            tc2->append(TimestampValue::create(2000, 11, 1, 0, 30, 30));
        }

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::years_diff(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        for (int k = 0; k < 20; ++k) {
            ASSERT_EQ(2, v->get_data()[k]);
        }
    }

    {
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        for (int j = 0; j < 20; ++j) {
            tc1->append(TimestampValue::create(2000, 11, 1, 0, 30, 30));
            tc2->append(TimestampValue::create(2001, 12, 1, 0, 30, 30));
        }

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::years_diff(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        for (int k = 0; k < 20; ++k) {
            ASSERT_EQ(-1, v->get_data()[k]);
        }
    }

    {
        // timestamps that share a year are less than one year apart in either direction
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        tc1->append(TimestampValue::create(2021, 1, 1, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 3, 2, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 3, 2, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 1, 1, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 1, 1, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 12, 31, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 1, 31, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 1, 31, 23, 59, 59));
        // a partial year is still truncated toward zero
        tc1->append(TimestampValue::create(2023, 1, 1, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 3, 2, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 3, 2, 0, 0, 0));
        tc2->append(TimestampValue::create(2023, 1, 1, 0, 0, 0));

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::years_diff(_utils->get_fn_ctx(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(0, v->get_data()[0]);
        ASSERT_EQ(0, v->get_data()[1]);
        ASSERT_EQ(0, v->get_data()[2]);
        ASSERT_EQ(0, v->get_data()[3]);
        ASSERT_EQ(1, v->get_data()[4]);
        ASSERT_EQ(-1, v->get_data()[5]);
    }
}

TEST_F(TimeFunctionsTest, monthsDiffTest) {
    {
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        for (int j = 0; j < 20; ++j) {
            tc1->append(TimestampValue::create(2000, 1, 1, 0, 30, 30));
            tc2->append(TimestampValue::create(2000, 12, 1, 0, 30, 30));
        }

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::months_diff(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        for (int k = 0; k < 20; ++k) {
            ASSERT_EQ(-11, v->get_data()[k]);
        }
    }

    {
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        for (int j = 0; j < 20; ++j) {
            tc1->append(TimestampValue::create(2002, 1, 1, 0, 30, 30));
            tc2->append(TimestampValue::create(2000, 12, 1, 0, 30, 30));
        }

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::months_diff(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        for (int k = 0; k < 20; ++k) {
            ASSERT_EQ(13, v->get_data()[k]);
        }
    }

    {
        // timestamps that share a month are less than one month apart in either direction
        Columns columns;

        auto tc1 = TimestampColumn::create();
        auto tc2 = TimestampColumn::create();
        tc1->append(TimestampValue::create(2021, 1, 1, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 1, 2, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 1, 2, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 1, 1, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 1, 31, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 1, 31, 23, 59, 59));
        tc1->append(TimestampValue::create(2021, 1, 31, 23, 59, 59));
        tc2->append(TimestampValue::create(2021, 1, 31, 0, 0, 0));
        // a partial month is still truncated toward zero
        tc1->append(TimestampValue::create(2021, 3, 1, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 1, 15, 0, 0, 0));
        tc1->append(TimestampValue::create(2021, 1, 15, 0, 0, 0));
        tc2->append(TimestampValue::create(2021, 3, 1, 0, 0, 0));

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::months_diff(_utils->get_fn_ctx(), columns).value();

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(0, v->get_data()[0]);
        ASSERT_EQ(0, v->get_data()[1]);
        ASSERT_EQ(0, v->get_data()[2]);
        ASSERT_EQ(0, v->get_data()[3]);
        ASSERT_EQ(1, v->get_data()[4]);
        ASSERT_EQ(-1, v->get_data()[5]);
    }
}

TEST_F(TimeFunctionsTest, now) {
    {
        ColumnPtr ptr = TimeFunctions::now(_utils->get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_timestamp());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ("2019-08-06 01:38:57", v->get(0).get_timestamp().to_string());
    }

    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        FunctionContext* ctx = futils.get_fn_ctx();
        ColumnPtr ptr = TimeFunctions::now(ctx, Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_timestamp());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 0), v->get(0).get_timestamp());
    }
    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_timestamp_us(1565080737805123L);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        FunctionContext* ctx = futils.get_fn_ctx();
        Columns args;
        auto precisions = ColumnHelper::create_const_column<TYPE_INT>(7, 1);
        args.emplace_back(precisions);
        ASSERT_FALSE(TimeFunctions::now(ctx, args).ok());

        precisions = ColumnHelper::create_const_column<TYPE_INT>(6, 1);
        args.clear();
        args.emplace_back(precisions);
        ASSERT_TRUE(TimeFunctions::now(ctx, args).ok());
        ColumnPtr ptr = TimeFunctions::now(ctx, args).value();
        ASSERT_TRUE(ptr->is_constant());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 805123), v->get(0).get_timestamp());
    }
    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_timestamp_us(1565080737805123L);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        FunctionContext* ctx = futils.get_fn_ctx();
        Columns args;
        auto precisions = Int32Column::create();
        for (int i = 0; i <= 6; i++) {
            precisions->append(i);
        }
        args.emplace_back(precisions);
        ColumnPtr ptr = TimeFunctions::now(ctx, args).value();
        ASSERT_EQ(7, ptr->size());
        auto v = ColumnHelper::cast_to<TYPE_DATETIME>(ptr);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 0), v->get_data()[0]);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 800000), v->get_data()[1]);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 800000), v->get_data()[2]);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 805000), v->get_data()[3]);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 805100), v->get_data()[4]);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 805120), v->get_data()[5]);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 1, 38, 57, 805123), v->get_data()[6]);
    }
}

TEST_F(TimeFunctionsTest, curtime) {
    // without RuntimeState
    {
        ColumnPtr now = TimeFunctions::now(_utils->get_fn_ctx(), Columns()).value();
        ColumnPtr ptr = TimeFunctions::curtime(_utils->get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_numeric());
        TimestampValue ts = ColumnHelper::as_column<ConstColumn>(now)->get(0).get_timestamp();
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);

        int h, m, s, us;
        ts.to_time(&h, &m, &s, &us);
        ASSERT_EQ(h * 3600 + m * 60 + s, v->get(0).get_double());
    }
    // with RuntimeState
    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        ColumnPtr ptr = TimeFunctions::curtime(futils.get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_numeric());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ(1 * 3600 + 38 * 60 + 57, v->get(0).get_double());
    }
}

TEST_F(TimeFunctionsTest, curdate) {
    // without RuntimeState
    {
        ColumnPtr now = TimeFunctions::now(_utils->get_fn_ctx(), Columns()).value();
        ColumnPtr cur_date = TimeFunctions::curdate(_utils->get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(cur_date->is_constant());
        ASSERT_FALSE(cur_date->is_date());
        TimestampValue ts = ColumnHelper::as_column<ConstColumn>(now)->get(0).get_timestamp();
        auto v = ColumnHelper::as_column<ConstColumn>(cur_date);
        ASSERT_EQ((DateValue)ts, v->get(0).get_date());
    }
    // with RuntimeState
    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        ColumnPtr cur_date = TimeFunctions::curdate(futils.get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(cur_date->is_constant());
        ASSERT_FALSE(cur_date->is_date());
        auto v = ColumnHelper::as_column<ConstColumn>(cur_date);
        ASSERT_EQ(DateValue::create(2019, 8, 6), v->get(0).get_date());
    }
}

TEST_F(TimeFunctionsTest, weeks_diff) {
    auto tc1 = TimestampColumn::create();
    auto tc2 = TimestampColumn::create();
    // case 1: 0 week, from TimestampFunctionsTest.time_diff_test
    tc1->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    tc2->append(TimestampValue::create(2012, 8, 30, 0, 0, 0));
    // case 2: 0 week
    tc1->append(TimestampValue::create(2012, 8, 31, 0, 0, 0));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // case 3: -1 week
    tc1->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    tc2->append(TimestampValue::create(2012, 8, 31, 0, 0, 1));
    // case 4: 1 week
    tc1->append(TimestampValue::create(2012, 8, 31, 0, 0, 1));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // case 5: 1 week
    tc1->append(TimestampValue::create(2020, 6, 23, 16, 55, 25));
    tc2->append(TimestampValue::create(2020, 6, 13, 16, 55, 26));
    // case 6: 1 week
    tc1->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    tc2->append(TimestampValue::create(2019, 12, 23, 10, 10, 10));
    // case 7: 2 week
    tc1->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    tc2->append(TimestampValue::create(2019, 12, 19, 3, 4, 5));
    // case 8: -14 week
    tc1->append(TimestampValue::create(2020, 1, 1, 3, 4, 5));
    tc2->append(TimestampValue::create(2020, 4, 8, 3, 4, 5));

    Columns columns;
    columns.emplace_back(tc1);
    columns.emplace_back(tc2);

    ColumnPtr result = TimeFunctions::weeks_diff(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_EQ(8, result->size());

    auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
    ASSERT_EQ(0, v->get_data()[0]);
    ASSERT_EQ(0, v->get_data()[1]);
    ASSERT_EQ(-1, v->get_data()[2]);
    ASSERT_EQ(1, v->get_data()[3]);
    ASSERT_EQ(1, v->get_data()[4]);
    ASSERT_EQ(1, v->get_data()[5]);
    ASSERT_EQ(2, v->get_data()[6]);
    ASSERT_EQ(-14, v->get_data()[7]);
}

TEST_F(TimeFunctionsTest, quarters_diff) {
    auto tc1 = TimestampColumn::create();
    auto tc2 = TimestampColumn::create();
    // case 1: 0 quarter
    tc1->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    tc2->append(TimestampValue::create(2020, 4, 2, 3, 4, 4));
    // case 2: 0 quarter
    tc1->append(TimestampValue::create(2020, 4, 2, 3, 4, 4));
    tc2->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    // case 3: -1 quarter
    tc1->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    tc2->append(TimestampValue::create(2020, 4, 2, 3, 4, 5));
    // case 4: 1 quarter
    tc1->append(TimestampValue::create(2020, 4, 2, 3, 4, 5));
    tc2->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    // case 5: 1 quarter
    tc1->append(TimestampValue::create(2020, 7, 2, 3, 4, 4));
    tc2->append(TimestampValue::create(2020, 1, 2, 3, 4, 5));
    // case 6: 4 quarters
    tc1->append(TimestampValue::create(2020, 6, 23, 17, 44, 23));
    tc2->append(TimestampValue::create(2019, 6, 23, 17, 44, 23));

    Columns columns;
    columns.emplace_back(tc1);
    columns.emplace_back(tc2);

    ColumnPtr result = TimeFunctions::quarters_diff(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_EQ(6, result->size());

    auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
    ASSERT_EQ(0, v->get_data()[0]);
    ASSERT_EQ(0, v->get_data()[1]);
    ASSERT_EQ(-1, v->get_data()[2]);
    ASSERT_EQ(1, v->get_data()[3]);
    ASSERT_EQ(1, v->get_data()[4]);
    ASSERT_EQ(4, v->get_data()[5]);
}

TEST_F(TimeFunctionsTest, hours_minutes_seconds_diff) {
    auto tc1 = TimestampColumn::create();
    auto tc2 = TimestampColumn::create();
    // case 1: from TimestampFunctionsTest.timestampdiff_test
    tc1->append(TimestampValue::create(2012, 8, 30, 0, 0, 0));
    tc2->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    // case 2
    tc1->append(TimestampValue::create(2012, 8, 24, 0, 0, 1));
    tc2->append(TimestampValue::create(2012, 8, 30, 0, 0, 0));
    // case 3
    tc1->append(TimestampValue::create(2020, 3, 1, 0, 0, 1));
    tc2->append(TimestampValue::create(2020, 2, 28, 22, 0, 2));
    // case 4
    tc1->append(TimestampValue::create(2019, 3, 1, 0, 0, 1));
    tc2->append(TimestampValue::create(2019, 2, 28, 22, 0, 2));
    // case 5
    tc1->append(TimestampValue::create(2020, 1, 1, 12, 30, 30));
    tc2->append(TimestampValue::create(2019, 12, 31, 12, 30, 30));

    Columns columns;
    columns.emplace_back(tc1);
    columns.emplace_back(tc2);

    // hours_diff
    {
        ColumnPtr result = TimeFunctions::hours_diff(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_EQ(5, result->size());
        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(143, v->get_data()[0]);
        ASSERT_EQ(-143, v->get_data()[1]);
        ASSERT_EQ(25, v->get_data()[2]);
        ASSERT_EQ(1, v->get_data()[3]);
        ASSERT_EQ(24, v->get_data()[4]);
    }
    // minutes_diff
    {
        ColumnPtr result = TimeFunctions::minutes_diff(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_EQ(5, result->size());
        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(8639, v->get_data()[0]);
        ASSERT_EQ(-8639, v->get_data()[1]);
        ASSERT_EQ(1559, v->get_data()[2]);
        ASSERT_EQ(119, v->get_data()[3]);
        ASSERT_EQ(1440, v->get_data()[4]);
    }
    // seconds_diff
    {
        ColumnPtr result = TimeFunctions::seconds_diff(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_EQ(5, result->size());
        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(518399, v->get_data()[0]);
        ASSERT_EQ(-518399, v->get_data()[1]);
        ASSERT_EQ(93599, v->get_data()[2]);
        ASSERT_EQ(7199, v->get_data()[3]);
        ASSERT_EQ(86400, v->get_data()[4]);
    }
}

TEST_F(TimeFunctionsTest, toUnixForNow) {
    {
        Columns columns;

        ColumnPtr result = TimeFunctions::to_unix_for_now_32(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_constant());

        auto v = ConstColumn::static_pointer_cast(result)->data_column();
        //auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
        ASSERT_EQ(1565080737, Int32Column::static_pointer_cast(v)->get_data()[0]);
    }
}

TEST_F(TimeFunctionsTest, toUnixFromDatetime) {
    {
        Columns columns;

        auto tc1 = TimestampColumn::create();
        tc1->append(TimestampValue::create(1970, 1, 1, 16, 0, 0));
        tc1->append(TimestampValue::create(2019, 8, 6, 1, 38, 57));

        columns.emplace_back(tc1);

        ColumnPtr result = TimeFunctions::to_unix_from_datetime_32(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);
        ASSERT_EQ(24 * 60 * 60, v->get_data()[0]);
        ASSERT_EQ(1565080737, v->get_data()[1]);
    }
}

TEST_F(TimeFunctionsTest, toUnixFromDate) {
    {
        Columns columns;

        auto tc1 = DateColumn::create();
        tc1->append(DateValue::create(1970, 1, 1));
        tc1->append(DateValue::create(1970, 1, 2));

        columns.emplace_back(tc1);

        ColumnPtr result = TimeFunctions::to_unix_from_date_32(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);
        ASSERT_EQ(8 * 60 * 60, v->get_data()[0]);
        ASSERT_EQ(32 * 60 * 60, v->get_data()[1]);
    }
}

TEST_F(TimeFunctionsTest, toUnixFromDatetimeWithFormat) {
    {
        Columns columns;
        //     ASSERT_EQ(1565080737, TimestampFunctions::to_unix(ctx, StringVal("2019-08-06 01:38:57"), "%Y-%m-%d %H:%i:%S").val);
        auto tc1 = ColumnTestHelper::build_column<Slice>({"2019-08-06 01:38:57", "2019-08-06 01:38:58"});
        auto tc2 = ColumnTestHelper::build_column<Slice>({"%Y-%m-%d %H:%i:%S", "%Y-%m-%d %H:%i:%S"});

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        ColumnPtr result = TimeFunctions::to_unix_from_datetime_with_format_32(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_INT>(result);
        ASSERT_EQ(1565080737, v->get_data()[0]);
        ASSERT_EQ(1565080738, v->get_data()[1]);
    }
}

TEST_F(TimeFunctionsTest, fromUnixToDatetime) {
    {
        Columns columns;
        //     ASSERT_EQ(1565080737, TimestampFunctions::to_unix(ctx, StringVal("2019-08-06 01:38:57"), "%Y-%m-%d %H:%i:%S").val);
        auto tc1 = ColumnTestHelper::build_column<int32_t>({1565080737, 1565080797, 1565084337});

        columns.emplace_back(tc1);

        ColumnPtr result = TimeFunctions::from_unix_to_datetime_32(_utils->get_fn_ctx(), columns).value();

        //ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ("['2019-08-06 01:38:57', '2019-08-06 01:39:57', '2019-08-06 02:38:57']", result->debug_string());
    }
}

// from_unixtime with a constant numeric pattern formats each row without DateTimeValue::to_format_string; with the
// pattern in a column it formats each row with to_format_string. Both must give the same strings.
TEST_F(TimeFunctionsTest, from_unixtime_constant_pattern_matches_per_row_pattern) {
    std::mt19937_64 rng(20261224);
    const int kRows = 512;
    auto seconds = Int64Column::create();
    for (int i = 0; i < kRows; ++i) {
        int64_t value = static_cast<int64_t>(rng() % (TimeFunctions::MAX_UNIX_TIMESTAMP + 1));
        if (i % 50 == 0) value = -1;
        if (i % 50 == 1) value = TimeFunctions::MAX_UNIX_TIMESTAMP;
        if (i % 50 == 2) value = TimeFunctions::MAX_UNIX_TIMESTAMP + 1;
        if (i % 50 == 3) value = rng() % 100000;
        seconds->append(value);
    }
    const ColumnPtr second_values = std::move(seconds);
    static const char* pieces[] = {"%Y", "%y", "%m", "%c", "%d",   "%e", "%H", "%k", "%h", "%I", "%l", "%i",
                                   "%s", "%S", "%f", "%p", "%T",   "%%", "%q", "%",  "-",  ":",  " ",  "x",
                                   "%a", "%M", "%j", "%W", "yyyy", "MM", "dd", "HH", "mm", "ss"};
    std::vector<std::string> patterns = {"%Y-%m-%d %H:%i:%s", "%Y-%m-%d %H:00:00", "%Y%m%d%H", "yyyy-MM-dd HH:mm:ss",
                                         "yyyyMMdd", "yyyy-MM-dd", "%H:%i", std::string(95, 'a') + "%H%i",
                                         // At most 100 characters, but formatted beyond the 127-byte limit.
                                         [] {
                                             std::string p;
                                             for (int i = 0; i < 25; ++i) p += "%f";
                                             return p;
                                         }()};
    for (int i = 0; i < 300; ++i) {
        std::string pattern;
        const int n = rng() % 8 + 1;
        for (int j = 0; j < n; ++j) {
            pattern += pieces[rng() % std::size(pieces)];
        }
        patterns.push_back(pattern);
    }
    for (const auto& pattern : patterns) {
        ColumnPtr results[2];
        for (bool constant : {true, false}) {
            ColumnPtr pattern_column;
            if (constant) {
                pattern_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(pattern), kRows);
            } else {
                auto c = BinaryColumn::create();
                for (int i = 0; i < kRows; ++i) c->append(Slice(pattern));
                pattern_column = std::move(c);
            }
            Columns columns{second_values, pattern_column};
            FunctionContext* ctx = _utils->get_fn_ctx();
            ctx->set_constant_columns(columns);
            ASSERT_OK(TimeFunctions::from_unix_prepare(ctx, FunctionContext::FRAGMENT_LOCAL));
            results[constant] = TimeFunctions::from_unix_to_datetime_with_format_64(ctx, columns).value();
            ASSERT_OK(TimeFunctions::from_unix_close(ctx, FunctionContext::FRAGMENT_LOCAL));
        }
        ASSERT_EQ(kRows, results[true]->size());
        for (int i = 0; i < kRows; ++i) {
            ASSERT_EQ(results[false]->debug_item(i), results[true]->debug_item(i))
                    << "pattern '" << pattern << "' row " << i << " " << second_values->debug_item(i);
        }
    }
}

TEST_F(TimeFunctionsTest, fromUnixToDatetimeWithFormat) {
    {
        Columns columns;
        //     ASSERT_EQ(1565080737, TimestampFunctions::to_unix(ctx, StringVal("2019-08-06 01:38:57"), "%Y-%m-%d %H:%i:%S").val);
        auto tc1 = Int32Column::create();
        tc1->append(24 * 60 * 60);
        tc1->append(61 + 24 * 60 * 60);
        tc1->append(3789 + 24 * 60 * 60);
        auto tc2 =
                ColumnTestHelper::build_column<Slice>({"%Y-%m-%d %H:%i:%S", "%Y-%m-%d %H:%i:%S", "%Y-%m-%d %H:%i:%S"});

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::from_unix_prepare(_utils->get_fn_ctx(),
                                                     FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::from_unix_to_datetime_with_format_32(_utils->get_fn_ctx(), columns).value();

        //ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ("['1970-01-01 16:00:00', '1970-01-01 16:01:01', '1970-01-01 17:03:09']", result->debug_string());

        ASSERT_TRUE(TimeFunctions::from_unix_close(_utils->get_fn_ctx(),
                                                   FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }
}

TEST_F(TimeFunctionsTest, fromUnixToDatetimeWithConstFormat) {
    {
        Columns columns;
        //     ASSERT_EQ(1565080737, TimestampFunctions::to_unix(ctx, StringVal("2019-08-06 01:38:57"), "%Y-%m-%d %H:%i:%S").val);
        auto tc1 = Int32Column::create();
        tc1->append(24 * 60 * 60);
        tc1->append(61 + 24 * 60 * 60);
        tc1->append(3789 + 24 * 60 * 60);
        auto tc2 = ColumnHelper::create_const_column<TYPE_VARCHAR>("%Y-%m-%d %H:%i:%S", 1);

        columns.emplace_back(tc1);
        columns.emplace_back(tc2);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::from_unix_prepare(_utils->get_fn_ctx(),
                                                     FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::from_unix_to_datetime_with_format_32(_utils->get_fn_ctx(), columns).value();

        //ASSERT_TRUE(result->is_numeric());

        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ("['1970-01-01 16:00:00', '1970-01-01 16:01:01', '1970-01-01 17:03:09']", result->debug_string());

        ASSERT_TRUE(TimeFunctions::from_unix_close(_utils->get_fn_ctx(),
                                                   FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

    // Test empty string
    {
        auto tc1 = ColumnHelper::create_const_column<TYPE_INT>(24 * 60 * 60, 1);
        auto tc2 = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 1);

        Columns columns = {tc1, tc2};
        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::from_unix_prepare(_utils->get_fn_ctx(),
                                                     FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::from_unix_to_datetime_with_format_32(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->only_null());
        ASSERT_TRUE(TimeFunctions::from_unix_close(_utils->get_fn_ctx(),
                                                   FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }
}

// from_unixtime and friends show each instant in the session (or given) zone with the offset at that instant, the
// same as the per-row cctz conversion they used before, across DST changes, out-of-range and null inputs, in zones
// with and without daylight saving time.
TEST_F(TimeFunctionsTest, unixtimeFunctionsMatchCctzInDstZones) {
    constexpr int64_t kMaxUnix = 253402243199L; // TimeFunctions::MAX_UNIX_TIMESTAMP
    std::mt19937_64 rng(13);
    std::vector<int64_t> seconds = {
            0, 1, -1, kMaxUnix, kMaxUnix + 1, 1711846800 - 1, 1711846800, 1729990800 - 1, 1729990800};
    for (int i = 0; i < 3000; i++) {
        seconds.push_back(static_cast<int64_t>(rng() % (i % 2 ? 4000000000ULL : static_cast<uint64_t>(kMaxUnix))));
    }
    auto make_input = [&](auto scale) {
        auto data = Int64Column::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < seconds.size(); i++) {
            data->append(scale(seconds[i], i));
            nulls->append(i % 11 == 5);
        }
        return NullableColumn::create(std::move(data), std::move(nulls));
    };
    auto expect_strings = [&](const ColumnPtr& result, auto want) {
        ASSERT_EQ(seconds.size(), result->size());
        for (size_t i = 0; i < seconds.size(); i++) {
            std::optional<std::string> w = i % 11 == 5 ? std::nullopt : want(i);
            if (!w.has_value()) {
                ASSERT_TRUE(result->is_null(i)) << i << " " << seconds[i];
            } else {
                ASSERT_FALSE(result->is_null(i)) << i << " " << seconds[i];
                ASSERT_EQ("'" + w.value() + "'", result->debug_item(i)) << seconds[i];
            }
        }
    };

    RuntimeState* state = _utils->get_fn_ctx()->state();
    const std::string prev_timezone = state->timezone();
    DeferOp defer([&]() { state->set_timezone(prev_timezone); });
    for (const std::string zone : {"America/Los_Angeles", "Europe/London", "Asia/Shanghai", "+05:30"}) {
        SCOPED_TRACE(zone);
        ASSERT_TRUE(state->set_timezone(zone));
        cctz::time_zone ctz;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(zone, ctz));
        auto reference = [&](int64_t second) {
            DateTimeValue dtv;
            dtv.from_unixtime(second, ctz);
            return dtv;
        };
        auto in_range = [&](int64_t second) { return second >= 0 && second <= kMaxUnix; };

        // from_unixtime(BIGINT)
        Columns columns{make_input([](int64_t s, size_t) { return s; })};
        expect_strings(TimeFunctions::from_unix_to_datetime_64(_utils->get_fn_ctx(), columns).value(),
                       [&](size_t i) -> std::optional<std::string> {
                           if (!in_range(seconds[i])) return std::nullopt;
                           char buf[64];
                           reference(seconds[i]).to_string(buf);
                           return std::string(buf);
                       });

        // from_unixtime_ms(BIGINT): milliseconds truncated to seconds
        auto millis = [](int64_t s, size_t i) { return s * 1000 + static_cast<int64_t>(i % 1000); };
        Columns ms_columns{make_input(millis)};
        expect_strings(TimeFunctions::from_unix_to_datetime_ms_64(_utils->get_fn_ctx(), ms_columns).value(),
                       [&](size_t i) -> std::optional<std::string> {
                           const int64_t second = millis(seconds[i], i) / 1000;
                           if (!in_range(second)) return std::nullopt;
                           char buf[64];
                           reference(second).to_string(buf);
                           return std::string(buf);
                       });

        // from_unixtime(BIGINT, format) with a constant format, and with a format column
        const std::string format = "%Y-%m-%d %H:%i:%s %W";
        auto expected_formatted = [&](size_t i) -> std::optional<std::string> {
            if (!in_range(seconds[i])) return std::nullopt;
            std::string converted = TimeFunctions::convert_format(Slice(format));
            char buf[128];
            reference(seconds[i]).to_format_string(converted.c_str(), converted.size(), buf);
            return std::string(buf);
        };
        for (bool const_format : {true, false}) {
            ColumnPtr format_column =
                    const_format ? ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(format), seconds.size())
                                 : [&]() {
                                       auto c = BinaryColumn::create();
                                       for (size_t i = 0; i < seconds.size(); i++) c->append(format);
                                       return ColumnPtr(std::move(c));
                                   }();
            Columns format_columns{columns[0], format_column};
            _utils->get_fn_ctx()->set_constant_columns(format_columns);
            ASSERT_OK(TimeFunctions::from_unix_prepare(_utils->get_fn_ctx(),
                                                       FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            expect_strings(
                    TimeFunctions::from_unix_to_datetime_with_format_64(_utils->get_fn_ctx(), format_columns).value(),
                    expected_formatted);
            ASSERT_OK(TimeFunctions::from_unix_close(_utils->get_fn_ctx(),
                                                     FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        }

        // from_unixtime(BIGINT, format, timezone) with a constant zone, in another zone than the session's
        {
            const std::string other = zone == "Europe/London" ? "America/Los_Angeles" : "Europe/London";
            cctz::time_zone other_ctz;
            ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(other, other_ctz));
            Columns tz_columns{columns[0], ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(format), 1),
                               ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(other), 1)};
            _utils->get_fn_ctx()->set_constant_columns(tz_columns);
            ASSERT_OK(TimeFunctions::from_unix_timezone_prepare(_utils->get_fn_ctx(),
                                                                FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            expect_strings(
                    TimeFunctions::from_unix_to_datetime_with_format_timezone(_utils->get_fn_ctx(), tz_columns).value(),
                    [&](size_t i) -> std::optional<std::string> {
                        if (!in_range(seconds[i])) return std::nullopt;
                        std::string converted = TimeFunctions::convert_format(Slice(format));
                        DateTimeValue dtv;
                        dtv.from_unixtime(seconds[i], other_ctz);
                        char buf[128];
                        dtv.to_format_string(converted.c_str(), converted.size(), buf);
                        return std::string(buf);
                    });
            ASSERT_OK(TimeFunctions::from_unix_close(_utils->get_fn_ctx(),
                                                     FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        }

        // hour_from_unixtime(BIGINT)
        {
            ColumnPtr result = TimeFunctions::hour_from_unixtime(_utils->get_fn_ctx(), columns).value();
            ASSERT_EQ(seconds.size(), result->size());
            for (size_t i = 0; i < seconds.size(); i++) {
                if (i % 11 == 5 || !in_range(seconds[i])) {
                    ASSERT_TRUE(result->is_null(i)) << seconds[i];
                } else {
                    ASSERT_EQ(std::to_string(reference(seconds[i]).hour()), result->debug_item(i)) << seconds[i];
                }
            }
        }

        // unixtime_to_datetime(BIGINT, scale), constant and per-row scale, including values beyond year 9999
        for (bool const_scale : {true, false}) {
            for (int scale : {0, 3, 6}) {
                const int64_t factor = scale == 0 ? 1 : (scale == 3 ? 1000 : 1000000);
                std::vector<int64_t> raw;
                auto data = Int64Column::create();
                for (size_t i = 0; i < seconds.size(); i++) {
                    int64_t sub = factor > 1 ? static_cast<int64_t>(i % factor) : 0;
                    int64_t v = i % 97 == 0 ? (i % 2 ? std::numeric_limits<int64_t>::max() / factor
                                                     : std::numeric_limits<int64_t>::min() / factor)
                                            : seconds[i] * factor + (i % 3 == 0 ? -sub : sub);
                    raw.push_back(v);
                    data->append(v);
                }
                ColumnPtr scale_column;
                if (const_scale) {
                    scale_column = ColumnHelper::create_const_column<TYPE_INT>(scale, seconds.size());
                } else {
                    auto c = Int32Column::create();
                    for (size_t i = 0; i < seconds.size(); i++) c->append(scale);
                    scale_column = std::move(c);
                }
                FunctionContext::TypeDesc return_type;
                return_type.type = TYPE_DATETIME;
                FunctionContext::TypeDesc bigint_type;
                bigint_type.type = TYPE_BIGINT;
                FunctionContext::TypeDesc int_type;
                int_type.type = TYPE_INT;
                std::unique_ptr<FunctionContext> fn_ctx(
                        FunctionContext::create_context(state, nullptr, return_type, {bigint_type, int_type}));
                Columns unix_columns{std::move(data), scale_column};
                fn_ctx->set_constant_columns(unix_columns);
                ASSERT_OK(TimeFunctions::unixtime_to_datetime_prepare(
                        fn_ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
                ColumnPtr result = TimeFunctions::unixtime_to_datetime(fn_ctx.get(), unix_columns).value();
                ASSERT_EQ(raw.size(), result->size());
                for (size_t i = 0; i < raw.size(); i++) {
                    int64_t second = raw[i] / factor;
                    int64_t micro = raw[i] % factor * (1000000 / factor);
                    if (micro < 0) {
                        second -= 1;
                        micro += 1000000;
                    }
                    TimestampValue want;
                    want.from_unixtime(second, micro, ctz);
                    if (!want.is_valid()) {
                        ASSERT_TRUE(result->is_null(i)) << "scale=" << scale << " raw=" << raw[i];
                    } else {
                        ASSERT_FALSE(result->is_null(i)) << "scale=" << scale << " raw=" << raw[i];
                        ASSERT_EQ(want.to_string(), result->debug_item(i)) << "scale=" << scale << " raw=" << raw[i];
                    }
                }
                ASSERT_OK(TimeFunctions::unixtime_to_datetime_close(
                        fn_ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            }
        }
    }
}

TEST_F(TimeFunctionsTest, from_days) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> x(ctx);

    const int Year = 2020, Month = 6, Day = 24;
    DateTimeValue dtv(TIME_DATE, Year, Month, Day, 0, 0, 0, 0);
    DateValue date = DateValue::create(Year, Month, Day);
    // nullable
    {
        auto tc = ColumnHelper::create_column(TYPE_INT_DESC, true);
        tc->append_datum((RunTimeTypeTraits<TYPE_INT>::CppType)dtv.daynr());
        (void)tc->append_nulls(1);

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::from_days(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(2, nullable_col->size());
        ASSERT_EQ(date, nullable_col->get(0).get_date());
        ASSERT_FALSE(nullable_col->is_null(0));
    }
    // const
    {
        auto tc = ColumnHelper::create_const_column<TYPE_INT>((RunTimeTypeTraits<TYPE_INT>::CppType)dtv.daynr(), 1);
        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::from_days(ctx, columns).value();
        ASSERT_TRUE(result->is_constant());

        auto const_col = ColumnHelper::as_column<ConstColumn>(result);
        ASSERT_EQ(1, const_col->size());
        ASSERT_FALSE(const_col->is_date());
        ASSERT_EQ(date, const_col->get(0).get_date());
    }
    // null
    {
        ColumnPtr tc = ColumnHelper::create_const_null_column(1);
        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::from_days(ctx, columns).value();
        ASSERT_TRUE(result->only_null());
    }
    // normal
    {
        auto col = ColumnTestHelper::build_column<int32_t>({730850});

        Columns columns;
        columns.emplace_back(col);
        ColumnPtr result = TimeFunctions::from_days(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(1, nullable_col->size());
        ASSERT_EQ(DateValue::create(2000, 12, 31), nullable_col->get(0).get_date());
        ASSERT_FALSE(nullable_col->is_null(0));
    }
    // overflow
    {
        auto tc = ColumnTestHelper::build_column<int32_t>({3652425});

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::from_days(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());
        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(1, nullable_col->size());
        ASSERT_FALSE(nullable_col->is_null(0));
        ASSERT_EQ(nullable_col->get(0).get_date().to_string(), "0000-00-00");
    }
    // from_days(negative) return "0000-00-00"
    {
        auto tc = ColumnTestHelper::build_column<int32_t>({-1, -2, -2147483648});
        Columns columns;
        columns.emplace_back(tc);

        ColumnPtr result = TimeFunctions::from_days(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(3, nullable_col->size());
        for (auto i = 0; i < 3; ++i) {
            ASSERT_FALSE(nullable_col->is_null(i));
            ASSERT_EQ(nullable_col->get(i).get_date().to_string(), "0000-00-00");
        }
    }
}

TEST_F(TimeFunctionsTest, to_days) {
    const int Year = 2020, Month = 6, Day = 24;
    auto tc = RunTimeTypeTraits<TYPE_DATE>::ColumnType::create();
    tc->append(DateValue::create(Year, Month, Day));

    Columns columns;
    columns.emplace_back(std::move(tc));

    ColumnPtr result = TimeFunctions::to_days(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_EQ(1, result->size());
    auto v = ColumnHelper::cast_to<TYPE_INT>(result);
    DateTimeValue dtv(TIME_DATE, Year, Month, Day, 0, 0, 0, 0);
    ASSERT_EQ(dtv.daynr(), v->get_data()[0]);
}

TEST_F(TimeFunctionsTest, str_to_date) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* str1 = "01,5,2013";
    const char* str2 = "2020-06-24 17:10:25";
    const char* fmt1 = "%d,%m,%Y";
    const char* fmt2 = "%Y-%m-%d %H:%i:%s";
    TimestampValue ts1 = TimestampValue::create(2013, 5, 1, 0, 0, 0);
    TimestampValue ts2 = TimestampValue::create(2020, 6, 24, 17, 10, 25);

    // nullable
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        str_col->append_datum(Slice(str1)); // str1 <=> fmt1
        fmt_col->append_datum(Slice(fmt1));
        str_col->append_datum(Slice(str2)); // str2 <=> fmt2
        fmt_col->append_datum(Slice(fmt2));
        (void)str_col->append_nulls(1); // null <=> fmt1
        fmt_col->append_datum(Slice(fmt1));
        str_col->append_datum(Slice(str1)); // str1 <=> null
        (void)fmt_col->append_nulls(1);
        (void)str_col->append_nulls(1); // null <=> null
        (void)fmt_col->append_nulls(1);

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);
        ColumnPtr result = TimeFunctions::str_to_date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(5, nullable_col->size());
        ASSERT_EQ(ts1, nullable_col->get(0).get_timestamp());
        ASSERT_EQ(ts2, nullable_col->get(1).get_timestamp());
        for (int i = 2; i < 5; ++i) {
            ASSERT_TRUE(nullable_col->is_null(i));
        }
    }
    // const
    {
        auto str_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(str1, 1);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);
        ColumnPtr result = TimeFunctions::str_to_date(ctx, columns).value();
        ASSERT_TRUE(result->is_constant());

        auto const_col = ColumnHelper::as_column<ConstColumn>(result);
        ASSERT_FALSE(const_col->is_timestamp());
        ASSERT_EQ(1, const_col->size());
        ASSERT_EQ(ts1, const_col->get(0).get_timestamp());
    }
    // const <=> non-const
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        str_col->append_datum(Slice(str1));
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("25,06,2020"));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str_to_date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(3, nullable_col->size());
        ASSERT_EQ(ts1, nullable_col->get(0).get_timestamp());
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_EQ(TimestampValue::create(2020, 6, 25, 0, 0, 0), nullable_col->get(2).get_timestamp());
    }
}

TEST_F(TimeFunctionsTest, str_to_date_of_dateformat) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* str1 = "2013-05-01";
    const char* fmt1 = "%Y-%m-%d";
    TimestampValue ts1 = TimestampValue::create(2013, 5, 1, 0, 0, 0);
    // const <=> non-const
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        str_col->append_datum(Slice(str1));
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("2020-06-25"));
        str_col->append_datum(Slice("     2020-03-12"));
        str_col->append_datum(Slice("   2020-03-12    11:35:23  "));
        str_col->append_datum(Slice("   2020-0  "));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str_to_date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

        ASSERT_EQ(ts1, nullable_col->get(0).get_timestamp());
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_EQ(TimestampValue::create(2020, 6, 25, 0, 0, 0), nullable_col->get(2).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2020, 3, 12, 0, 0, 0), nullable_col->get(3).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2020, 3, 12, 0, 0, 0), nullable_col->get(4).get_timestamp());
        ASSERT_TRUE(nullable_col->is_null(5));
    }
}

TEST_F(TimeFunctionsTest, yearweek_invalid_str_to_date) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* fmt = "%Y-%m-%d";
    const char* invalid_date = "0000-01-00";

    Columns const_cols;
    const_cols.emplace_back(nullptr);
    const_cols.emplace_back(ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt, 1));
    ctx->set_constant_columns(std::move(const_cols));
    ASSERT_OK(TimeFunctions::str_to_date_prepare(ctx, FunctionContext::FRAGMENT_LOCAL));
    DeferOp defer_close([&] { (void)TimeFunctions::str_to_date_close(ctx, FunctionContext::FRAGMENT_LOCAL); });

    auto str_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(invalid_date, 1);
    auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt, 1);
    Columns columns;
    columns.emplace_back(str_col);
    columns.emplace_back(fmt_col);

    ColumnPtr date_result = TimeFunctions::str_to_date(ctx, columns).value();
    if (date_result->is_constant()) {
        date_result = ColumnHelper::as_column<ConstColumn>(date_result)->data_column();
    }
    ASSERT_TRUE(date_result->is_nullable());
    auto nullable_date = ColumnHelper::as_column<NullableColumn>(date_result);
    ASSERT_EQ(1, nullable_date->size());
    ASSERT_TRUE(nullable_date->is_null(0));

    Columns yearweek_columns;
    yearweek_columns.emplace_back(nullable_date);
    ColumnPtr yearweek_result = TimeFunctions::year_week_with_default_mode(ctx, yearweek_columns).value();
    if (yearweek_result->is_constant()) {
        yearweek_result = ColumnHelper::as_column<ConstColumn>(yearweek_result)->data_column();
    }
    ASSERT_TRUE(yearweek_result->is_nullable());
    auto nullable_yearweek = ColumnHelper::as_column<NullableColumn>(yearweek_result);
    ASSERT_EQ(1, nullable_yearweek->size());
    ASSERT_TRUE(nullable_yearweek->is_null(0));
}

TEST_F(TimeFunctionsTest, str_to_date_of_datetimeformat) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* str1 = "2013-05-01 11:12:13";
    const char* fmt1 = "%Y-%m-%d %H:%i:%s";
    TimestampValue ts1 = TimestampValue::create(2013, 5, 1, 11, 12, 13);
    [[maybe_unused]] TimestampValue ts2 = TimestampValue::create(2020, 6, 24, 17, 10, 25);
    // const <=> non-const
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        str_col->append_datum(Slice(str1));
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("2020-06-25 12:05:39"));
        str_col->append_datum(Slice("     2020-03-12 08:19:39"));
        str_col->append_datum(Slice("   2020-03-12    11:35:23  "));
        str_col->append_datum(Slice("   2020-03-12    11:  "));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str_to_date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

        ASSERT_EQ(ts1, nullable_col->get(0).get_timestamp());
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_EQ(TimestampValue::create(2020, 6, 25, 12, 5, 39), nullable_col->get(2).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2020, 3, 12, 8, 19, 39), nullable_col->get(3).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2020, 3, 12, 11, 35, 23), nullable_col->get(4).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2020, 3, 12, 11, 0, 0), nullable_col->get(5).get_timestamp());
    }
}

TEST_F(TimeFunctionsTest, str_to_date_microsecond) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* fmt = "%Y-%m-%dT%H:%i:%s.%f";
    // const fmt <=> non-const input (simulates Routine Load / Stream Load column mapping)
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt, 1);
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("2026-02-09T00:15:01.535569"));
        str_col->append_datum(Slice("2026-02-09T12:30:45.123"));
        str_col->append_datum(Slice("2026-02-09T12:30:45.000000"));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str_to_date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(4, nullable_col->size());
        ASSERT_TRUE(nullable_col->is_null(0));
        ASSERT_EQ(TimestampValue::create(2026, 2, 9, 0, 15, 1, 535569), nullable_col->get(1).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2026, 2, 9, 12, 30, 45, 123000), nullable_col->get(2).get_timestamp());
        ASSERT_EQ(TimestampValue::create(2026, 2, 9, 12, 30, 45, 0), nullable_col->get(3).get_timestamp());
    }
}

// date_format and datetime_format with a constant pattern format numeric patterns without DateTimeValue; with the
// pattern in a column they format each row with DateTimeValue::to_format_string. Both must give the same strings.
TEST_F(TimeFunctionsTest, date_format_constant_pattern_matches_per_row_pattern) {
    std::mt19937_64 rng(20261224);
    auto datetimes = TimestampColumn::create();
    auto dates = DateColumn::create();
    const int kRows = 512;
    for (int i = 0; i < kRows; ++i) {
        const int year = i % 7 == 0 ? static_cast<int>(rng() % 30) : static_cast<int>(rng() % 9999 + 1);
        const int month = rng() % 12 + 1;
        const int day = rng() % 28 + 1;
        datetimes->append(TimestampValue::create(year, month, day, rng() % 24, rng() % 60, rng() % 60,
                                                 i % 3 == 0 ? 0 : rng() % 1000000));
        dates->append(DateValue::create(year, month, day));
    }
    const ColumnPtr datetime_values = std::move(datetimes);
    const ColumnPtr date_values = std::move(dates);
    static const char* pieces[] = {"%Y", "%y", "%m", "%c", "%d", "%e", "%H", "%k", "%h", "%I", "%l", "%i", "%s",
                                   "%S", "%f", "%p", "%T", "%%", "%q", "%",  "-",  ":",  " ",  "x",  "%a", "%M",
                                   "%j", "%W", "%U", "%x", "00", "T",  "%D", "%r", "%w", "%b", "%v", "%X"};
    std::vector<std::string> patterns = {"%Y-%m-%d %H:%i:%s",
                                         "yyyy-MM-dd HH:mm:ss",
                                         "%Y-%m-%d %H:00:00",
                                         "%Y%m%d%H",
                                         "%H:%i",
                                         "%Y-%m-%d %H:%i:%s.%f",
                                         "%y/%c/%e %l %p",
                                         "%T",
                                         "%",
                                         "%%",
                                         std::string(60, 'a') + "%Y%m%d%H%i%s%f",
                                         std::string(110, 'a') + "%Y%m%d%f",
                                         std::string(121, 'a') + "%f",
                                         std::string(126, 'a') + "%H",
                                         std::string(127, 'a'),
                                         std::string("a%\0b", 4),
                                         std::string("%\0", 2)};
    for (int i = 0; i < 400; ++i) {
        std::string pattern;
        const int n = rng() % 8 + 1;
        for (int j = 0; j < n; ++j) {
            pattern += pieces[rng() % std::size(pieces)];
        }
        patterns.push_back(pattern);
    }
    for (const auto& pattern : patterns) {
        for (bool is_date : {false, true}) {
            const ColumnPtr& values = is_date ? date_values : datetime_values;
            ColumnPtr results[2];
            for (bool constant : {true, false}) {
                std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
                ColumnPtr pattern_column;
                if (constant) {
                    pattern_column = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(pattern), kRows);
                } else {
                    auto c = BinaryColumn::create();
                    for (int i = 0; i < kRows; ++i) c->append(Slice(pattern));
                    pattern_column = std::move(c);
                }
                Columns columns{values, pattern_column};
                ctx->set_constant_columns(columns);
                ASSERT_OK(TimeFunctions::format_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
                results[constant] = is_date ? TimeFunctions::date_format(ctx.get(), columns).value()
                                            : TimeFunctions::datetime_format(ctx.get(), columns).value();
                ASSERT_OK(TimeFunctions::format_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
            }
            ASSERT_EQ(kRows, results[true]->size());
            for (int i = 0; i < kRows; ++i) {
                ASSERT_EQ(results[false]->debug_item(i), results[true]->debug_item(i))
                        << "pattern '" << pattern << "' row " << i << " " << values->debug_item(i);
            }
        }
    }
}

TEST_F(TimeFunctionsTest, date_format) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    auto date_col = DateColumn::create();
    date_col->append(DateValue::create(2013, 5, 1));
    auto dt_col = TimestampColumn::create();
    dt_col->append(TimestampValue::create(2020, 6, 25, 15, 58, 21));
    // date_format
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%d,%m,%Y"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("01,05,2013"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%Y-%m-%d %H:%i:%s"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01 00:00:00"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyyMMdd"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("20130501"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd HH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01 00:00:00"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%Y-%m-%dT%H:%i:%s"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01T00:00:00"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("abcdef"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("abcdef"), v->get_slice(0));
    }

    // datetime_format
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%d,%m,%Y"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("25,06,2020"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%Y-%m-%d %H:%i:%s"), 1);

        auto dts_col = TimestampColumn::create();
        dts_col->append(TimestampValue::create(2020, 6, 25, 15, 58, 21, 111000));
        Columns columns;
        columns.emplace_back(std::move(dts_col));
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25 15:58:21"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%Y-%m-%d %H:%i:%s"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25 15:58:21"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyyMMdd"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("20200625"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd HH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25 15:58:21"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("%Y-%m-%dT%H:%i:%s"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25T15:58:21"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("abcdef"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("abcdef"), v->get_slice(0));
    }
    {
        // stack-buffer-overflow test
        std::string test_string;
        for (int i = 0; i < 10000; ++i) {
            test_string.append("x");
        }
        auto fmt_col =
                ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(test_string.c_str(), test_string.size()), 1);
        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(std::move(fmt_col));

        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_EQ(true, result->is_null(0));
    }
    {
        // Test(const,var)
        auto datetime_col =
                ColumnHelper::create_const_column<TYPE_DATETIME>(TimestampValue::create(2020, 12, 18, 10, 9, 8), 2);
        auto string_col = BinaryColumn::create();
        string_col->append_string(std::string("a"));
        string_col->append_string(std::string("b"));

        Columns columns;
        columns.emplace_back(datetime_col);
        columns.emplace_back(string_col);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

        ASSERT_FALSE(result->is_constant());
        auto binary_col = down_cast<const BinaryColumn*>(result.get());
        ASSERT_EQ(Slice("a"), binary_col->get_slice(0));
        ASSERT_EQ(Slice("b"), binary_col->get_slice(1));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("", 0), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->only_null());
    }
    {
        auto fmt_col = BinaryColumn::create();
        fmt_col->append_string(std::string(""));

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::date_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_nullable());
        ASSERT_EQ(1, result->size());
        ASSERT_TRUE(result->is_null(0));
    }
    {
        auto string_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("", 0), 1);
        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(string_col);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->only_null());
    }
    {
        auto string_col = BinaryColumn::create();
        string_col->append_string(std::string(""));

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(string_col);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::datetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_nullable());
        ASSERT_EQ(1, result->size());
        ASSERT_TRUE(result->is_null(0));
    }
}

TEST_F(TimeFunctionsTest, jodatime_format) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    auto date_col = DateColumn::create();
    date_col->append(DateValue::create(2013, 5, 1));
    auto dt_col = TimestampColumn::create();
    dt_col->append(TimestampValue::create(2020, 6, 25, 15, 58, 21));
    // jodadate_format
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("dd,MM,yy"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("01,05,13"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyyMMdd"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("20130501"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd HH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01 00:00:00"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-ddTHH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013-05-01T00:00:00"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("bcfbcf"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("bcfbcf"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("", 0), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->only_null());
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("G C Y x w e E y D M d"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("AD 20 2013 2013 18 3 Wed 2013 121 5 1"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy MMM dd EEEE ee"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013 May 01 Wednesday 03"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy MMM 'abcd'"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2013 May abcd"), v->get_slice(0));
    }

    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("'abcd' yyyyMM"), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadate_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("abcd 201305"), v->get_slice(0));
    }

    // datetime_format
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("dd,MM,yy"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("25,06,20"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyyMMdd"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("20200625"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd HH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25 15:58:21"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-ddTHH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("2020-06-25T15:58:21"), v->get_slice(0));
    }
    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("bcfbcf"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("bcfbcf"), v->get_slice(0));
    }
    {
        // stack-buffer-overflow test
        std::string test_string;
        for (int i = 0; i < 10000; ++i) {
            test_string.append("x");
        }
        auto fmt_col =
                ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(test_string.c_str(), test_string.size()), 1);
        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);

        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_EQ(true, result->is_null(0));
    }

    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("", 0), 1);

        Columns columns;
        columns.emplace_back(date_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->only_null());
    }

    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("a K h H k m s S"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("PM 3 3 15 15 58 21 0"), v->get_slice(0));
    }

    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("a K 'abcd'"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("PM 3 abcd"), v->get_slice(0));
    }

    {
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("'abcd' yyyyMM"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::format_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::jodadatetime_format(ctx, columns).value();
        TimeFunctions::format_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result->is_binary());
        ASSERT_EQ(1, result->size());
        auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
        ASSERT_EQ(Slice("abcd 202006"), v->get_slice(0));
    }
}

TEST_F(TimeFunctionsTest, trino_str_to_jodatime) {
    TQueryOptions query_option;
    query_option.__set_sql_dialect("trino");
    RuntimeState state(TUniqueId(), query_option, TQueryGlobals(), nullptr);
    FunctionContext* ctx = FunctionContext::create_test_context();
    ctx->set_runtime_state(&state);
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    {
        auto dt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("2024-01-01 12:34:56"), 1);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd HH:mm:ss.S"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::parse_joda_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        StatusOr<ColumnPtr> result = TimeFunctions::parse_jodatime(ctx, columns);
        TimeFunctions::parse_joda_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_FALSE(result.ok());
        ASSERT_EQ(result.status().message(), "Invalid format 'yyyy-MM-dd HH:mm:ss.S' for '2024-01-01 12:34:56'");
    }

    {
        auto expect = TimestampValue::create(2023, 12, 21, 12, 34, 56);
        auto dt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("2023-12-21 12:34:56"), 1);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("yyyy-MM-dd HH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::parse_joda_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        StatusOr<ColumnPtr> result = TimeFunctions::parse_jodatime(ctx, columns);
        TimeFunctions::parse_joda_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result.ok());
        auto v = ColumnHelper::as_column<ConstColumn>(result.value());
        auto datetime_value = v->get(0).get_timestamp();
        ASSERT_EQ(expect, datetime_value);
    }

    {
        auto expect = TimestampValue::create(2023, 12, 21, 12, 34, 56);
        auto dt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("21/December/23 12:34:56"), 1);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("dd/MMMM/yy HH:mm:ss"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::parse_joda_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        StatusOr<ColumnPtr> result = TimeFunctions::parse_jodatime(ctx, columns);
        TimeFunctions::parse_joda_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result.ok());
        auto v = ColumnHelper::as_column<ConstColumn>(result.value());
        auto datetime_value = v->get(0).get_timestamp();
        ASSERT_EQ(expect, datetime_value);
    }

    {
        auto expect = TimestampValue::create(2023, 12, 21, 12, 34, 56, 123);
        auto dt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("21/December/23 12:34:56.000123"), 1);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("dd/MMMM/yy HH:mm:ss.SSSSSS"), 1);

        Columns columns;
        columns.emplace_back(dt_col);
        columns.emplace_back(fmt_col);
        ctx->set_constant_columns(columns);
        TimeFunctions::parse_joda_prepare(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        StatusOr<ColumnPtr> result = TimeFunctions::parse_jodatime(ctx, columns);
        TimeFunctions::parse_joda_close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(result.ok());
        auto v = ColumnHelper::as_column<ConstColumn>(result.value());
        auto datetime_value = v->get(0).get_timestamp();
        ASSERT_EQ(expect, datetime_value);
    }
}

TEST_F(TimeFunctionsTest, daynameTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 22, 1));
    tc->append(TimestampValue::create(2020, 2, 2, 14, 17, 1));
    tc->append(TimestampValue::create(2020, 3, 6, 11, 54, 1));
    tc->append(TimestampValue::create(2020, 4, 8, 9, 13, 1));
    tc->append(TimestampValue::create(2020, 5, 9, 8, 8, 1));
    tc->append(TimestampValue::create(2020, 11, 3, 23, 41, 1));

    std::string days[] = {"Wednesday", "Sunday", "Friday", "Wednesday", "Saturday", "Tuesday"};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::day_name(_utils->get_fn_ctx(), columns).value();
    auto day_names = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], day_names->get_slice(i).to_string());
    }
}

TEST_F(TimeFunctionsTest, monthnameTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 22, 1));
    tc->append(TimestampValue::create(2020, 2, 2, 14, 17, 1));
    tc->append(TimestampValue::create(2020, 3, 6, 11, 54, 1));
    tc->append(TimestampValue::create(2020, 4, 8, 9, 13, 1));
    tc->append(TimestampValue::create(2020, 5, 9, 8, 8, 1));
    tc->append(TimestampValue::create(2020, 11, 3, 23, 41, 1));

    std::string months[] = {"January", "February", "March", "April", "May", "November"};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::month_name(_utils->get_fn_ctx(), columns).value();
    auto day_names = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (size_t i = 0; i < std::size(months); ++i) {
        ASSERT_EQ(months[i], day_names->get_slice(i).to_string());
    }
}

TEST_F(TimeFunctionsTest, convertTzGeneralTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2019, 8, 1, 13, 21, 3));
    tc->append(TimestampValue::create(2019, 8, 1, 13, 21, 3));
    tc->append(TimestampValue::create(2019, 8, 1, 13, 21, 3));
    tc->append(TimestampValue::create(2019, 8, 1, 8, 21, 3));
    tc->append(TimestampValue::create(2019, 8, 1, 8, 21, 3));

    auto tc_from = ColumnTestHelper::build_column<Slice>(
            {"Asia/Shanghai", "Asia/Urumqi", "America/Los_Angeles", "Asia/Shanghai", "Asia/Shanghai"});
    auto tc_to = ColumnTestHelper::build_column<Slice>(
            {"America/Los_Angeles", "America/Los_Angeles", "Asia/Urumqi", "UTC", "+08:00"});

    TimestampValue res[] = {TimestampValue::create(2019, 7, 31, 22, 21, 3),
                            TimestampValue::create(2019, 8, 1, 0, 21, 3), TimestampValue::create(2019, 8, 2, 2, 21, 3),
                            TimestampValue::create(2019, 8, 1, 0, 21, 3), TimestampValue::create(2019, 8, 1, 8, 21, 3)};
    Columns columns;
    columns.emplace_back(tc);
    columns.emplace_back(tc_from);
    columns.emplace_back(tc_to);

    _utils->get_fn_ctx()->set_constant_columns(columns);

    ASSERT_TRUE(
            TimeFunctions::convert_tz_prepare(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    ColumnPtr result = TimeFunctions::convert_tz(_utils->get_fn_ctx(), columns).value();

    auto day_names = ColumnHelper::cast_to<TYPE_DATETIME>(result);
    for (int i = 0; i < std::size(res); ++i) ASSERT_EQ(res[i], day_names->get_data()[i]);

    ASSERT_TRUE(
            TimeFunctions::convert_tz_close(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

TEST_F(TimeFunctionsTest, convertTzConstTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2019, 4, 7, 21, 21, 3));
    tc->append(TimestampValue::create(2019, 8, 1, 13, 8, 7));
    tc->append(TimestampValue::create(2019, 6, 18, 9, 13, 27));

    auto tc_from = ColumnHelper::create_const_column<TYPE_VARCHAR>("Asia/Urumqi", 1);

    const char* literal = "America/Los_Angeles";
    auto to_col = BinaryColumn::create();
    to_col->append(Slice(literal));
    to_col->get_bytes().emplace_back('X');
    to_col->get_bytes().resize(to_col->get_offset().back());
    auto tc_to = ConstColumn::create(std::move(to_col));

    TimestampValue res[] = {TimestampValue::create(2019, 4, 7, 8, 21, 3), TimestampValue::create(2019, 8, 1, 0, 8, 7),
                            TimestampValue::create(2019, 6, 17, 20, 13, 27)};
    Columns columns;
    columns.emplace_back(tc);
    columns.emplace_back(tc_from);
    columns.emplace_back(tc_to);

    _utils->get_fn_ctx()->set_constant_columns(columns);
    _utils->get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
    _utils->get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
    _utils->get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);

    ASSERT_TRUE(
            TimeFunctions::convert_tz_prepare(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    ColumnPtr result = TimeFunctions::convert_tz(_utils->get_fn_ctx(), columns).value();

    auto day_names = ColumnHelper::cast_to<TYPE_DATETIME>(result);
    for (int i = 0; i < std::size(res); ++i) ASSERT_EQ(res[i], day_names->get_data()[i]);

    ASSERT_TRUE(
            TimeFunctions::convert_tz_close(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

// An offset written as a time zone converts the same whether the zone is a constant or comes from a column.
TEST_F(TimeFunctionsTest, convertTzOffsetZonesConstAndPerRow) {
    // the zone and the time 2024-01-01 00:00:00 UTC shows in it, or no time when the zone is not valid
    const std::vector<std::pair<std::string, std::optional<TimestampValue>>> cases{
            {"+08:00", TimestampValue::create(2024, 1, 1, 8, 0, 0)},
            {"+8:00", TimestampValue::create(2024, 1, 1, 8, 0, 0)},
            {"-5:30", TimestampValue::create(2023, 12, 31, 18, 30, 0)},
            {"GMT+08:00", TimestampValue::create(2024, 1, 1, 8, 0, 0)},
            {"GMT+7", TimestampValue::create(2024, 1, 1, 7, 0, 0)},
            {"UTC-12", TimestampValue::create(2023, 12, 31, 12, 0, 0)},
            {"UTC+14", TimestampValue::create(2024, 1, 1, 14, 0, 0)},
            {"UTC+5:45", TimestampValue::create(2024, 1, 1, 5, 45, 0)},
            {"GMT+15", std::nullopt},
            {"UTC-13", std::nullopt},
            {"GMT+8:0", std::nullopt},
    };
    auto run = [](const std::string& zone, bool const_zones) {
        auto tc = TimestampColumn::create();
        tc->append(TimestampValue::create(2024, 1, 1, 0, 0, 0));
        ColumnPtr from = ColumnHelper::create_const_column<TYPE_VARCHAR>("UTC", 1);
        ColumnPtr to;
        if (const_zones) {
            to = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(zone), 1);
        } else {
            auto from_col = BinaryColumn::create();
            from_col->append(Slice("UTC"));
            from = std::move(from_col);
            auto to_col = BinaryColumn::create();
            to_col->append(Slice(zone));
            to = std::move(to_col);
        }
        Columns columns{std::move(tc), from, to};
        FunctionUtils utils;
        utils.get_fn_ctx()->set_constant_columns(columns);
        if (const_zones) {
            utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
            utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
            utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
        }
        EXPECT_TRUE(TimeFunctions::convert_tz_prepare(utils.get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::convert_tz(utils.get_fn_ctx(), columns).value();
        EXPECT_TRUE(
                TimeFunctions::convert_tz_close(utils.get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        return result;
    };
    for (const auto& [zone, expected] : cases) {
        for (bool const_zones : {true, false}) {
            ColumnPtr result = run(zone, const_zones);
            ASSERT_EQ(1, result->size()) << zone;
            if (!expected.has_value()) {
                EXPECT_TRUE(result->is_null(0)) << zone << " const=" << const_zones;
                continue;
            }
            ASSERT_FALSE(result->is_null(0)) << zone << " const=" << const_zones;
            auto datum = result->get(0);
            EXPECT_EQ(*expected, datum.get_timestamp()) << zone << " const=" << const_zones;
        }
    }
}

// A conversion that leaves the DATETIME range (0000..9999) returns NULL instead of an invalid value.
TEST_F(TimeFunctionsTest, convertTzOutOfRangeReturnsNull) {
    auto run = [](const Columns& columns, bool const_zones) {
        FunctionUtils utils;
        utils.get_fn_ctx()->set_constant_columns(columns);
        if (const_zones) {
            utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
            utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
            utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
        }
        EXPECT_TRUE(TimeFunctions::convert_tz_prepare(utils.get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::convert_tz(utils.get_fn_ctx(), columns).value();
        EXPECT_TRUE(
                TimeFunctions::convert_tz_close(utils.get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        return result;
    };
    {
        // per-row zones: both the fixed-offset fast path and the cctz path
        auto tc = TimestampColumn::create();
        tc->append(TimestampValue::create(9999, 12, 31, 23, 0, 0));
        tc->append(TimestampValue::create(0, 1, 1, 1, 0, 0));
        tc->append(TimestampValue::create(9999, 12, 31, 20, 0, 0));
        tc->append(TimestampValue::create(2024, 1, 1, 0, 0, 0));
        tc->append(TimestampValue::create(9999, 12, 31, 23, 0, 0));
        auto tc_from = BinaryColumn::create();
        auto tc_to = BinaryColumn::create();
        for (auto [from, to] : std::vector<std::pair<const char*, const char*>>{{"-05:00", "UTC"},
                                                                                {"+08:00", "UTC"},
                                                                                {"America/New_York", "UTC"},
                                                                                {"-05:00", "UTC"},
                                                                                {"UTC", "-05:00"}}) {
            tc_from->append(Slice(from));
            tc_to->append(Slice(to));
        }
        ColumnPtr result = run(Columns{tc, tc_from, tc_to}, false);
        ASSERT_TRUE(result->is_null(0));
        ASSERT_TRUE(result->is_null(1));
        ASSERT_TRUE(result->is_null(2));
        auto data = ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::get_data_column(result.get()));
        ASSERT_FALSE(result->is_null(3));
        ASSERT_EQ(TimestampValue::create(2024, 1, 1, 5, 0, 0), data->get_data()[3]);
        ASSERT_FALSE(result->is_null(4));
        ASSERT_EQ(TimestampValue::create(9999, 12, 31, 18, 0, 0), data->get_data()[4]);
    }
    {
        // constant zones
        auto tc = TimestampColumn::create();
        tc->append(TimestampValue::create(9999, 12, 31, 20, 0, 0));
        tc->append(TimestampValue::create(2024, 1, 1, 0, 0, 0));
        auto tc_from = ColumnHelper::create_const_column<TYPE_VARCHAR>("America/New_York", 1);
        auto tc_to = ColumnHelper::create_const_column<TYPE_VARCHAR>("UTC", 1);
        ColumnPtr result = run(Columns{tc, tc_from, tc_to}, true);
        ASSERT_TRUE(result->is_null(0));
        ASSERT_FALSE(result->is_null(1));
        auto data = ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::get_data_column(result.get()));
        ASSERT_EQ(TimestampValue::create(2024, 1, 1, 5, 0, 0), data->get_data()[1]);
    }
}

// Regression test for the thread-local DST-offset-window cache in convert_tz_const (see
// TzOffsetCache in base/time/tz_offset_cache.h). Rows are deliberately ordered out of
// chronological order (jumping between years and across both a spring-forward gap and a
// fall-back repeat) so a buggy cache window would surface as a wrong value on whichever row
// lands just after a stale window is (incorrectly) reused, not just as a slow path.
TEST_F(TimeFunctionsTest, convertTzConstDstBoundaryTest) {
    {
        // UTC -> America/Los_Angeles: exercises the absolute-time (`to`) window cache.
        auto tc = TimestampColumn::create();
        tc->append(TimestampValue::create(2021, 7, 4, 12, 0, 0));   // ordinary summer (PDT)
        tc->append(TimestampValue::create(2021, 11, 7, 9, 0, 0));   // exactly at fall-back instant
        tc->append(TimestampValue::create(2021, 3, 14, 9, 59, 59)); // 1s before spring-forward
        tc->append(TimestampValue::create(2021, 1, 4, 12, 0, 0));   // ordinary winter (PST)
        tc->append(TimestampValue::create(2021, 3, 14, 10, 0, 0));  // exactly at spring-forward instant
        tc->append(TimestampValue::create(2021, 11, 7, 8, 59, 59)); // 1s before fall-back
        tc->append(TimestampValue::create(2021, 7, 4, 12, 0, 0));   // ordinary summer again

        auto tc_from = ColumnHelper::create_const_column<TYPE_VARCHAR>("UTC", 1);
        auto tc_to = ColumnHelper::create_const_column<TYPE_VARCHAR>("America/Los_Angeles", 1);

        TimestampValue res[] = {
                TimestampValue::create(2021, 7, 4, 5, 0, 0),    TimestampValue::create(2021, 11, 7, 1, 0, 0),
                TimestampValue::create(2021, 3, 14, 1, 59, 59), TimestampValue::create(2021, 1, 4, 4, 0, 0),
                TimestampValue::create(2021, 3, 14, 3, 0, 0),   TimestampValue::create(2021, 11, 7, 1, 59, 59),
                TimestampValue::create(2021, 7, 4, 5, 0, 0),
        };
        Columns columns{tc, tc_from, tc_to};

        FunctionUtils utils;
        utils.get_fn_ctx()->set_constant_columns(columns);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);

        ASSERT_TRUE(TimeFunctions::convert_tz_prepare(utils.get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::convert_tz(utils.get_fn_ctx(), columns).value();
        auto data = ColumnHelper::cast_to<TYPE_DATETIME>(result);
        for (int i = 0; i < std::size(res); ++i) ASSERT_EQ(res[i], data->get_data()[i]) << "row " << i;
        ASSERT_TRUE(
                TimeFunctions::convert_tz_close(utils.get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    }
    {
        // America/Los_Angeles -> UTC: exercises the civil-time (`from`) window cache, including
        // a SKIPPED (nonexistent) civil time and a REPEATED (ambiguous) one -- cctz::convert()'s
        // documented tie-break is: SKIPPED -> the transition instant, REPEATED -> the earlier
        // ("pre") instant. Both must match exactly, cache or no cache.
        auto tc = TimestampColumn::create();
        tc->append(TimestampValue::create(2021, 7, 4, 12, 0, 0));   // ordinary summer (local)
        tc->append(TimestampValue::create(2021, 11, 7, 1, 30, 0));  // REPEATED civil time (pre)
        tc->append(TimestampValue::create(2021, 3, 14, 1, 59, 59)); // 1s before spring-forward
        tc->append(TimestampValue::create(2021, 3, 14, 2, 30, 0));  // SKIPPED civil time
        tc->append(TimestampValue::create(2021, 11, 7, 2, 0, 0));   // just after the repeated hour, unique
        tc->append(TimestampValue::create(2021, 3, 14, 3, 0, 0));   // just after spring-forward, unique
        tc->append(TimestampValue::create(2021, 11, 7, 1, 59, 59)); // last second of the repeated hour (pre)
        tc->append(TimestampValue::create(2021, 1, 4, 12, 0, 0));   // ordinary winter (local)
        tc->append(TimestampValue::create(2021, 7, 4, 12, 0, 0));   // ordinary summer again

        auto tc_from = ColumnHelper::create_const_column<TYPE_VARCHAR>("America/Los_Angeles", 1);
        auto tc_to = ColumnHelper::create_const_column<TYPE_VARCHAR>("UTC", 1);

        TimestampValue res[] = {
                TimestampValue::create(2021, 7, 4, 19, 0, 0),   TimestampValue::create(2021, 11, 7, 8, 30, 0),
                TimestampValue::create(2021, 3, 14, 9, 59, 59), TimestampValue::create(2021, 3, 14, 10, 0, 0),
                TimestampValue::create(2021, 11, 7, 10, 0, 0),  TimestampValue::create(2021, 3, 14, 10, 0, 0),
                TimestampValue::create(2021, 11, 7, 8, 59, 59), TimestampValue::create(2021, 1, 4, 20, 0, 0),
                TimestampValue::create(2021, 7, 4, 19, 0, 0),
        };
        Columns columns{tc, tc_from, tc_to};

        FunctionUtils utils;
        utils.get_fn_ctx()->set_constant_columns(columns);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);

        ASSERT_TRUE(TimeFunctions::convert_tz_prepare(utils.get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::convert_tz(utils.get_fn_ctx(), columns).value();
        auto data = ColumnHelper::cast_to<TYPE_DATETIME>(result);
        for (int i = 0; i < std::size(res); ++i) ASSERT_EQ(res[i], data->get_data()[i]) << "row " << i;
        ASSERT_TRUE(
                TimeFunctions::convert_tz_close(utils.get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    }
}

// convert_tz_const computes "civil fields <-> literal-UTC seconds" via
// TimestampValue::to_unix_second()/from_unix_second() (StarRocks' own Julian-day arithmetic)
// instead of cctz::civil_second, specifically to avoid cctz::detail::impl::n_min -- the civil_time
// normalization routine that a `perf` profile of this exact code showed dominating runtime,
// unrelated to DST vs fixed-offset. That swap is only correct if StarRocks' calendar arithmetic
// and cctz's agree on every date; this cross-checks exactly that; across ~2000 random dates per
// zone pair (spanning 1902-2098) against an independent, pure-cctz reference computation, rather
// than assuming the two implementations of the Gregorian calendar never disagree.
TEST_F(TimeFunctionsTest, convertTzConstMatchesCctzAcrossRandomDates) {
    struct Pair {
        std::string from, to;
    };
    std::vector<Pair> pairs = {
            {"UTC", "America/Los_Angeles"},
            {"America/Los_Angeles", "UTC"},
            {"+00:00", "-05:00"},
            {"-05:00", "+00:00"},
    };

    std::mt19937_64 rng(2024);
    std::uniform_int_distribution<int> yd(1902, 2098), md(1, 12), dd(1, 28), hd(0, 23), mnd(0, 59), sd(0, 59);
    constexpr int kSamples = 2000;

    for (auto& p : pairs) {
        cctz::time_zone from_tz, to_tz;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(p.from, from_tz)) << p.from;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(p.to, to_tz)) << p.to;

        auto tc = TimestampColumn::create();
        std::vector<TimestampValue> expected;
        for (int i = 0; i < kSamples; ++i) {
            int year = yd(rng), month = md(rng), day = dd(rng), hour = hd(rng), minute = mnd(rng), second = sd(rng);
            tc->append(TimestampValue::create(year, month, day, hour, minute, second));

            cctz::civil_second cs(year, month, day, hour, minute, second);
            cctz::time_point<cctz::seconds> abs_tp = cctz::convert(cs, from_tz);
            cctz::time_zone::absolute_lookup al = to_tz.lookup(abs_tp);
            expected.push_back(TimestampValue::create(al.cs.year(), al.cs.month(), al.cs.day(), al.cs.hour(),
                                                      al.cs.minute(), al.cs.second()));
        }

        auto tc_from = ColumnHelper::create_const_column<TYPE_VARCHAR>(p.from, 1);
        auto tc_to = ColumnHelper::create_const_column<TYPE_VARCHAR>(p.to, 1);
        Columns columns{tc, tc_from, tc_to};

        FunctionUtils utils;
        utils.get_fn_ctx()->set_constant_columns(columns);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);

        ASSERT_TRUE(TimeFunctions::convert_tz_prepare(utils.get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::convert_tz(utils.get_fn_ctx(), columns).value();
        auto data = ColumnHelper::cast_to<TYPE_DATETIME>(result);
        for (int i = 0; i < kSamples; ++i) {
            ASSERT_EQ(expected[i], data->get_data()[i]) << p.from << "->" << p.to << " row " << i;
        }
        ASSERT_TRUE(
                TimeFunctions::convert_tz_close(utils.get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    }
}

// Regression test for a real bug (see TzOffsetCacheTest.offset_for_unix_past_explicit_table_does_not_poison_cache
// in tz_offset_cache_test.cpp for the underlying mechanism): converting a date past the zone's
// explicit transition table (~year 2437 in this build) used to cache an unbounded offset window,
// silently reusing whichever DST season was computed first for any later far-future date --
// including one in the opposite season. Exercised end-to-end through convert_tz here, in both
// row orderings, since the bug depended on which row happened to populate the cache first.
TEST_F(TimeFunctionsTest, convertTzConstPastExplicitTableDoesNotPoisonCache) {
    // Both are far beyond the explicit table and in opposite DST seasons for America/Los_Angeles;
    // same UTC wall-clock time so the 1-hour PDT/PST offset difference shows up directly in the
    // converted local hour instead of being masked by also varying the UTC time-of-day.
    TimestampValue summer_utc = TimestampValue::create(5468, 8, 10, 12, 0, 0);
    TimestampValue winter_utc = TimestampValue::create(5469, 1, 15, 12, 0, 0);

    cctz::time_zone la;
    ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("America/Los_Angeles", la));
    auto want = [&](const TimestampValue& utc_ts) {
        int year, month, day, hour, minute, second, usec;
        utc_ts.to_timestamp(&year, &month, &day, &hour, &minute, &second, &usec);
        cctz::civil_second cs(year, month, day, hour, minute, second);
        cctz::time_zone::absolute_lookup al = la.lookup(cctz::convert(cs, cctz::utc_time_zone()));
        return TimestampValue::create(al.cs.year(), al.cs.month(), al.cs.day(), al.cs.hour(), al.cs.minute(),
                                      al.cs.second());
    };
    TimestampValue want_summer = want(summer_utc);
    TimestampValue want_winter = want(winter_utc);
    ASSERT_NE(want_summer.to_string().substr(11, 2), want_winter.to_string().substr(11, 2))
            << "test fixture assumption broken: these two instants must land on different local hours";

    for (bool summer_row_first : {true, false}) {
        auto tc = TimestampColumn::create();
        std::vector<TimestampValue> expected;
        if (summer_row_first) {
            tc->append(summer_utc);
            tc->append(winter_utc);
            expected = {want_summer, want_winter};
        } else {
            tc->append(winter_utc);
            tc->append(summer_utc);
            expected = {want_winter, want_summer};
        }

        auto tc_from = ColumnHelper::create_const_column<TYPE_VARCHAR>("UTC", 1);
        auto tc_to = ColumnHelper::create_const_column<TYPE_VARCHAR>("America/Los_Angeles", 1);
        Columns columns{tc, tc_from, tc_to};

        FunctionUtils utils;
        utils.get_fn_ctx()->set_constant_columns(columns);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_DATETIME);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);
        utils.get_fn_ctx()->_arg_types.emplace_back(TYPE_VARCHAR);

        ASSERT_TRUE(TimeFunctions::convert_tz_prepare(utils.get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
        ColumnPtr result = TimeFunctions::convert_tz(utils.get_fn_ctx(), columns).value();
        auto data = ColumnHelper::cast_to<TYPE_DATETIME>(result);
        ASSERT_EQ(expected[0], data->get_data()[0]) << "summer_row_first=" << summer_row_first << " row 0";
        ASSERT_EQ(expected[1], data->get_data()[1]) << "summer_row_first=" << summer_row_first << " row 1";
        ASSERT_TRUE(
                TimeFunctions::convert_tz_close(utils.get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    }
}

TEST_F(TimeFunctionsTest, utctimestampTest) {
    {
        ColumnPtr ptr = TimeFunctions::utc_timestamp(_utils->get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_timestamp());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ("2019-08-06 08:38:57", v->get(0).get_timestamp().to_string());
    }

    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        FunctionContext* ctx = futils.get_fn_ctx();
        ColumnPtr ptr = TimeFunctions::utc_timestamp(ctx, Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_timestamp());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ(TimestampValue::create(2019, 8, 6, 8, 38, 57), v->get(0).get_timestamp());
    }
}

TEST_F(TimeFunctionsTest, utctimeTest) {
    // without RuntimeState
    {
        ColumnPtr utc_timestamp = TimeFunctions::utc_timestamp(_utils->get_fn_ctx(), Columns()).value();
        ColumnPtr ptr = TimeFunctions::utc_time(_utils->get_fn_ctx(), Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_numeric());
        TimestampValue ts = ColumnHelper::as_column<ConstColumn>(utc_timestamp)->get(0).get_timestamp();
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);

        int h, m, s, us;
        ts.to_time(&h, &m, &s, &us);
        ASSERT_EQ(h * 3600 + m * 60 + s, v->get(0).get_double());
    }
    // with RuntimeState
    {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone("America/Los_Angeles");
        starrocks::RuntimeState state(globals);
        starrocks::FunctionUtils futils(&state);
        FunctionContext* ctx = futils.get_fn_ctx();
        ColumnPtr ptr = TimeFunctions::utc_time(ctx, Columns()).value();
        ASSERT_TRUE(ptr->is_constant());
        ASSERT_FALSE(ptr->is_numeric());
        auto v = ColumnHelper::as_column<ConstColumn>(ptr);
        ASSERT_EQ(8 * 3600 + 38 * 60 + 57, v->get(0).get_double());
    }
}

TEST_F(TimeFunctionsTest, hourTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 1, 1));
    tc->append(TimestampValue::create(2020, 2, 2, 14, 0, 1));
    tc->append(TimestampValue::create(2020, 3, 6, 11, 1, 1));
    tc->append(TimestampValue::create(2020, 4, 8, 9, 1, 1));
    tc->append(TimestampValue::create(2020, 5, 9, 8, 1, 1));
    tc->append(TimestampValue::create(2020, 11, 3, 23, 1, 1));

    int days[] = {21, 14, 11, 9, 8, 23};

    Columns columns;
    columns.emplace_back(tc);
    ColumnPtr result = TimeFunctions::hour(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto year_days = ColumnHelper::cast_to<TYPE_INT>(result);

    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], year_days->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, minuteTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 22, 1));
    tc->append(TimestampValue::create(2020, 2, 2, 14, 17, 1));
    tc->append(TimestampValue::create(2020, 3, 6, 11, 54, 1));
    tc->append(TimestampValue::create(2020, 4, 8, 9, 13, 1));
    tc->append(TimestampValue::create(2020, 5, 9, 8, 8, 1));
    tc->append(TimestampValue::create(2020, 11, 3, 23, 41, 1));

    int days[] = {22, 17, 54, 13, 8, 41};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::minute(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto year_days = ColumnHelper::cast_to<TYPE_INT>(result);

    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], year_days->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, secondTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 22, 51));
    tc->append(TimestampValue::create(2020, 2, 2, 14, 17, 28));
    tc->append(TimestampValue::create(2020, 3, 6, 11, 54, 23));
    tc->append(TimestampValue::create(2020, 4, 8, 9, 13, 19));
    tc->append(TimestampValue::create(2020, 5, 9, 8, 8, 16));
    tc->append(TimestampValue::create(2020, 11, 3, 23, 41, 37));

    int days[] = {51, 28, 23, 19, 16, 37};

    Columns columns;
    columns.emplace_back(tc);

    ColumnPtr result = TimeFunctions::second(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_FALSE(result->is_nullable());

    auto year_days = ColumnHelper::cast_to<TYPE_INT>(result);

    for (size_t i = 0; i < std::size(days); ++i) {
        ASSERT_EQ(days[i], year_days->get_data()[i]);
    }
}

TEST_F(TimeFunctionsTest, timestampTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 22, 51));

    //second
    {
        Columns columns;
        columns.emplace_back(tc);

        ColumnPtr result = TimeFunctions::timestamp(_utils->get_fn_ctx(), columns).value();

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[] = {TimestampValue::create(2020, 1, 1, 21, 22, 51)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, datetimeTruncTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(2020, 1, 1, 21, 22, 51));
    tc->append(TimestampValue::create(2020, 2, 2, 14, 17, 28));
    tc->append(TimestampValue::create(2020, 3, 6, 11, 54, 23));
    tc->append(TimestampValue::create(2020, 4, 8, 9, 13, 19));
    tc->append(TimestampValue::create(2020, 5, 9, 8, 8, 16));
    tc->append(TimestampValue::create(2020, 11, 3, 23, 41, 37));

    //second
    {
        auto text = ColumnTestHelper::build_column<Slice>({"second"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 21, 22, 51), TimestampValue::create(2020, 2, 2, 14, 17, 28),
                TimestampValue::create(2020, 3, 6, 11, 54, 23), TimestampValue::create(2020, 4, 8, 9, 13, 19),
                TimestampValue::create(2020, 5, 9, 8, 8, 16),   TimestampValue::create(2020, 11, 3, 23, 41, 37)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //minute
    {
        auto text = ColumnTestHelper::build_column<Slice>({"minute"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 21, 22, 0), TimestampValue::create(2020, 2, 2, 14, 17, 0),
                TimestampValue::create(2020, 3, 6, 11, 54, 0), TimestampValue::create(2020, 4, 8, 9, 13, 0),
                TimestampValue::create(2020, 5, 9, 8, 8, 0),   TimestampValue::create(2020, 11, 3, 23, 41, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //hour
    {
        auto text = ColumnTestHelper::build_column<Slice>({"hour"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 21, 0, 0), TimestampValue::create(2020, 2, 2, 14, 0, 0),
                TimestampValue::create(2020, 3, 6, 11, 0, 0), TimestampValue::create(2020, 4, 8, 9, 0, 0),
                TimestampValue::create(2020, 5, 9, 8, 0, 0),  TimestampValue::create(2020, 11, 3, 23, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //day
    {
        auto text = ColumnTestHelper::build_column<Slice>({"day"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 2, 2, 0, 0, 0),
                TimestampValue::create(2020, 3, 6, 0, 0, 0), TimestampValue::create(2020, 4, 8, 0, 0, 0),
                TimestampValue::create(2020, 5, 9, 0, 0, 0), TimestampValue::create(2020, 11, 3, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //month
    {
        auto text = ColumnTestHelper::build_column<Slice>({"month"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 2, 1, 0, 0, 0),
                TimestampValue::create(2020, 3, 1, 0, 0, 0), TimestampValue::create(2020, 4, 1, 0, 0, 0),
                TimestampValue::create(2020, 5, 1, 0, 0, 0), TimestampValue::create(2020, 11, 1, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //year
    {
        auto text = ColumnTestHelper::build_column<Slice>({"year"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 1, 1, 0, 0, 0),
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 1, 1, 0, 0, 0),
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 1, 1, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //week
    {
        auto text = ColumnTestHelper::build_column<Slice>({"week"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2019, 12, 30, 0, 0, 0), TimestampValue::create(2020, 1, 27, 0, 0, 0),
                TimestampValue::create(2020, 3, 2, 0, 0, 0),   TimestampValue::create(2020, 4, 6, 0, 0, 0),
                TimestampValue::create(2020, 5, 4, 0, 0, 0),   TimestampValue::create(2020, 11, 2, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //quarter
    {
        auto text = ColumnTestHelper::build_column<Slice>({"quarter"});
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::datetime_trunc_prepare(_utils->get_fn_ctx(),
                                                          FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::datetime_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::datetime_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        TimestampValue check_result[6] = {
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 1, 1, 0, 0, 0),
                TimestampValue::create(2020, 1, 1, 0, 0, 0), TimestampValue::create(2020, 4, 1, 0, 0, 0),
                TimestampValue::create(2020, 4, 1, 0, 0, 0), TimestampValue::create(2020, 10, 1, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, dateTruncTest) {
    auto tc = DateColumn::create();
    tc->append(DateValue::create(2020, 1, 1));
    tc->append(DateValue::create(2020, 2, 2));
    tc->append(DateValue::create(2020, 3, 6));
    tc->append(DateValue::create(2020, 4, 8));
    tc->append(DateValue::create(2020, 5, 9));
    tc->append(DateValue::create(2020, 11, 3));

    std::vector<std::pair<std::string, std::vector<DateValue>>> test_cases = {
            {/*fmt*/ "day",
             /*expected_date */ {DateValue::create(2020, 1, 1), DateValue::create(2020, 2, 2),
                                 DateValue::create(2020, 3, 6), DateValue::create(2020, 4, 8),
                                 DateValue::create(2020, 5, 9), DateValue::create(2020, 11, 3)}},
            {"DAY",
             {DateValue::create(2020, 1, 1), DateValue::create(2020, 2, 2), DateValue::create(2020, 3, 6),
              DateValue::create(2020, 4, 8), DateValue::create(2020, 5, 9), DateValue::create(2020, 11, 3)}},
            {"month",
             {DateValue::create(2020, 1, 1), DateValue::create(2020, 2, 1), DateValue::create(2020, 3, 1),
              DateValue::create(2020, 4, 1), DateValue::create(2020, 5, 1), DateValue::create(2020, 11, 1)}},
            {"MONTH",
             {DateValue::create(2020, 1, 1), DateValue::create(2020, 2, 1), DateValue::create(2020, 3, 1),
              DateValue::create(2020, 4, 1), DateValue::create(2020, 5, 1), DateValue::create(2020, 11, 1)}},
            {"year",
             {DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1),
              DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1)}},
            {"YEAR",
             {DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1),
              DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1), DateValue::create(2020, 1, 1)}},
            {"week",
             {DateValue::create(2019, 12, 30), DateValue::create(2020, 1, 27), DateValue::create(2020, 3, 2),
              DateValue::create(2020, 4, 6), DateValue::create(2020, 5, 4), DateValue::create(2020, 11, 2)}},
            {"WEEK",
             {DateValue::create(2019, 12, 30), DateValue::create(2020, 1, 27), DateValue::create(2020, 3, 2),
              DateValue::create(2020, 4, 6), DateValue::create(2020, 5, 4), DateValue::create(2020, 11, 2)}}};

    for (const auto& test_case : test_cases) {
        auto text = BinaryColumn::create();
        text->append(test_case.first);
        auto format = ConstColumn::create(text, 1);

        Columns columns;
        columns.emplace_back(format);
        columns.emplace_back(tc);

        _utils->get_fn_ctx()->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::date_trunc_prepare(_utils->get_fn_ctx(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::date_trunc(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(TimeFunctions::date_trunc_close(
                            _utils->get_fn_ctx(), FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        auto datetimes = ColumnHelper::cast_to<TYPE_DATE>(result);

        auto check_result = test_case.second;

        for (size_t i = 0; i < sizeof(check_result) / sizeof(check_result[0]); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, str2date) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* str1 = "01,5,2013";
    const char* str2 = "2020-06-24 17:10:25";
    const char* fmt1 = "%d,%m,%Y";
    const char* fmt2 = "%Y-%m-%d %H:%i:%s";
    DateValue ts1 = DateValue::create(2013, 5, 1);
    DateValue ts2 = DateValue::create(2020, 6, 24);

    // nullable
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        str_col->append_datum(Slice(str1)); // str1 <=> fmt1
        fmt_col->append_datum(Slice(fmt1));
        str_col->append_datum(Slice(str2)); // str2 <=> fmt2
        fmt_col->append_datum(Slice(fmt2));
        (void)str_col->append_nulls(1); // null <=> fmt1
        fmt_col->append_datum(Slice(fmt1));
        str_col->append_datum(Slice(str1)); // str1 <=> null
        (void)fmt_col->append_nulls(1);
        (void)str_col->append_nulls(1); // null <=> null
        (void)fmt_col->append_nulls(1);

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);
        ColumnPtr result = TimeFunctions::str2date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(5, nullable_col->size());
        ASSERT_EQ(ts1, nullable_col->get(0).get_date());
        ASSERT_EQ(ts2, nullable_col->get(1).get_date());
        for (int i = 2; i < 5; ++i) {
            ASSERT_TRUE(nullable_col->is_null(i));
        }
    }
    // const
    {
        auto str_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(str1, 1);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);
        ColumnPtr result = TimeFunctions::str2date(ctx, columns).value();
        ASSERT_TRUE(result->is_constant());

        auto const_col = ColumnHelper::as_column<ConstColumn>(result);
        ASSERT_FALSE(const_col->is_date());
        ASSERT_EQ(1, const_col->size());
        ASSERT_EQ(ts1, const_col->get(0).get_date());
    }
    // const <=> non-const
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        str_col->append_datum(Slice(str1));
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("25,06,2020"));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str2date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(3, nullable_col->size());
        ASSERT_EQ(ts1, nullable_col->get(0).get_date());
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_EQ(DateValue::create(2020, 6, 25), nullable_col->get(2).get_date());
    }
}

TEST_F(TimeFunctionsTest, str2date_of_dateformat) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* str1 = "2013-05-01";
    const char* fmt1 = "%Y-%m-%d";
    DateValue ts1 = DateValue::create(2013, 5, 1);
    // const <=> non-const
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        str_col->append_datum(Slice(str1));
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("2020-06-25"));
        str_col->append_datum(Slice("     2020-03-12"));
        str_col->append_datum(Slice("   2020-03-12    11:35:23  "));
        str_col->append_datum(Slice("   2020-0  "));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str2date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

        ASSERT_EQ(ts1, nullable_col->get(0).get_date());
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_EQ(DateValue::create(2020, 6, 25), nullable_col->get(2).get_date());
        ASSERT_EQ(DateValue::create(2020, 3, 12), nullable_col->get(3).get_date());
        ASSERT_EQ(DateValue::create(2020, 3, 12), nullable_col->get(4).get_date());
        ASSERT_TRUE(nullable_col->is_null(5));
    }
}

TEST_F(TimeFunctionsTest, str2date_of_datetimeformat) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    const char* str1 = "2013-05-01 11:12:13";
    const char* fmt1 = "%Y-%m-%d %H:%i:%s";
    DateValue ts1 = DateValue::create(2013, 5, 1);
    [[maybe_unused]] DateValue ts2 = DateValue::create(2020, 6, 24);
    // const <=> non-const
    {
        auto str_col = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        auto fmt_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(fmt1, 1);
        str_col->append_datum(Slice(str1));
        (void)str_col->append_nulls(1);
        str_col->append_datum(Slice("2020-06-25 12:05:39"));
        str_col->append_datum(Slice("     2020-03-12 08:19:39"));
        str_col->append_datum(Slice("   2020-03-12    11:35:23  "));
        str_col->append_datum(Slice("   2020-03-12    11:  "));

        Columns columns;
        columns.emplace_back(str_col);
        columns.emplace_back(fmt_col);

        ColumnPtr result = TimeFunctions::str2date(ctx, columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

        ASSERT_EQ(ts1, nullable_col->get(0).get_date());
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_EQ(DateValue::create(2020, 6, 25), nullable_col->get(2).get_date());
        ASSERT_EQ(DateValue::create(2020, 3, 12), nullable_col->get(3).get_date());
        ASSERT_EQ(DateValue::create(2020, 3, 12), nullable_col->get(4).get_date());
        ASSERT_EQ(DateValue::create(2020, 3, 12), nullable_col->get(5).get_date());
    }
}

TEST_F(TimeFunctionsTest, timeSliceFloorTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(0001, 1, 1, 21, 22, 51));
    tc->append(TimestampValue::create(0001, 3, 2, 14, 17, 28));
    tc->append(TimestampValue::create(0001, 5, 6, 11, 54, 23));
    tc->append(TimestampValue::create(2022, 7, 8, 9, 13, 19));
    tc->append(TimestampValue::create(2022, 9, 9, 8, 8, 16));
    tc->append(TimestampValue::create(2022, 11, 3, 23, 41, 37));

    std::vector<FunctionContext::TypeDesc> arg_types = {TYPE_DATETIME_DESC};
    auto return_type = TYPE_DATETIME_DESC;
    std::unique_ptr<FunctionContext> time_slice_context(
            FunctionContext::create_test_context(std::move(arg_types), return_type));

    //second
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"second"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 21, 22, 50), TimestampValue::create(0001, 3, 2, 14, 17, 25),
                TimestampValue::create(0001, 5, 6, 11, 54, 20), TimestampValue::create(2022, 7, 8, 9, 13, 15),
                TimestampValue::create(2022, 9, 9, 8, 8, 15),   TimestampValue::create(2022, 11, 3, 23, 41, 35)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //minute
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"minute"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 21, 20, 0), TimestampValue::create(0001, 3, 2, 14, 15, 0),
                TimestampValue::create(0001, 5, 6, 11, 50, 0), TimestampValue::create(2022, 7, 8, 9, 10, 0),
                TimestampValue::create(2022, 9, 9, 8, 5, 0),   TimestampValue::create(2022, 11, 3, 23, 40, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //hour
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"hour"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 20, 0, 0), TimestampValue::create(0001, 3, 2, 10, 0, 0),
                TimestampValue::create(0001, 5, 6, 10, 0, 0), TimestampValue::create(2022, 7, 8, 8, 0, 0),
                TimestampValue::create(2022, 9, 9, 6, 0, 0),  TimestampValue::create(2022, 11, 3, 21, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //day
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"day"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(0001, 3, 2, 0, 0, 0),
                TimestampValue::create(0001, 5, 6, 0, 0, 0), TimestampValue::create(2022, 7, 5, 0, 0, 0),
                TimestampValue::create(2022, 9, 8, 0, 0, 0), TimestampValue::create(2022, 11, 2, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //month
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"month"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(0001, 1, 1, 0, 0, 0),
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(2022, 4, 1, 0, 0, 0),
                TimestampValue::create(2022, 9, 1, 0, 0, 0), TimestampValue::create(2022, 9, 1, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //year
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"year"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(0001, 1, 1, 0, 0, 0),
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(2021, 1, 1, 0, 0, 0),
                TimestampValue::create(2021, 1, 1, 0, 0, 0), TimestampValue::create(2021, 1, 1, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //week
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"week"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 0, 0, 0),  TimestampValue::create(0001, 2, 5, 0, 0, 0),
                TimestampValue::create(0001, 4, 16, 0, 0, 0), TimestampValue::create(2022, 6, 20, 0, 0, 0),
                TimestampValue::create(2022, 8, 29, 0, 0, 0), TimestampValue::create(2022, 10, 3, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //quarter
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"quarter"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(0001, 1, 1, 0, 0, 0),
                TimestampValue::create(0001, 1, 1, 0, 0, 0), TimestampValue::create(2022, 4, 1, 0, 0, 0),
                TimestampValue::create(2022, 4, 1, 0, 0, 0), TimestampValue::create(2022, 4, 1, 0, 0, 0)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, timeSliceCeilTest) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(0001, 1, 1, 21, 22, 51));
    tc->append(TimestampValue::create(0001, 3, 2, 14, 17, 28));
    tc->append(TimestampValue::create(0001, 5, 6, 11, 54, 23));
    tc->append(TimestampValue::create(2022, 7, 8, 9, 13, 19));
    tc->append(TimestampValue::create(2022, 9, 9, 8, 8, 16));
    tc->append(TimestampValue::create(2022, 11, 3, 23, 41, 37));

    std::vector<FunctionContext::TypeDesc> arg_types = {TYPE_DATETIME_DESC};
    auto return_type = TYPE_DATETIME_DESC;
    std::unique_ptr<FunctionContext> time_slice_context(
            FunctionContext::create_test_context(std::move(arg_types), return_type));

    //second
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"second"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"ceil"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATETIME>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        TimestampValue check_result[6] = {
                TimestampValue::create(0001, 1, 1, 21, 22, 55), TimestampValue::create(0001, 3, 2, 14, 17, 30),
                TimestampValue::create(0001, 5, 6, 11, 54, 25), TimestampValue::create(2022, 7, 8, 9, 13, 20),
                TimestampValue::create(2022, 9, 9, 8, 8, 20),   TimestampValue::create(2022, 11, 3, 23, 41, 40)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, timeSliceTestWithThrowExceptions) {
    auto tc = TimestampColumn::create();
    tc->append(TimestampValue::create(0000, 1, 1, 0, 0, 0));

    std::vector<FunctionContext::TypeDesc> arg_types = {TYPE_DATETIME_DESC};
    auto return_type = TYPE_DATETIME_DESC;
    std::unique_ptr<FunctionContext> time_slice_context(
            FunctionContext::create_test_context(std::move(arg_types), return_type));

    //second
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"second"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        StatusOr<ColumnPtr> result = TimeFunctions::time_slice(time_slice_context.get(), columns);
        ASSERT_TRUE(result.status().is_invalid_argument());
        ASSERT_EQ(result.status().message(), "time used with time_slice can't before 0001-01-01 00:00:00");

        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
    }
}

TEST_F(TimeFunctionsTest, DateSliceFloorTest) {
    auto tc = DateColumn::create();
    tc->append(DateValue::create(0001, 1, 1));
    tc->append(DateValue::create(0001, 3, 2));
    tc->append(DateValue::create(0001, 5, 6));
    tc->append(DateValue::create(2022, 7, 8));
    tc->append(DateValue::create(2022, 9, 9));
    tc->append(DateValue::create(2022, 11, 3));

    std::vector<FunctionContext::TypeDesc> arg_types = {TYPE_DATE_DESC};
    auto return_type = TYPE_DATE_DESC;
    std::unique_ptr<FunctionContext> time_slice_context(
            FunctionContext::create_test_context(std::move(arg_types), return_type));

    //day
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"day"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATE>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        DateValue check_result[6] = {DateValue::create(0001, 1, 1), DateValue::create(0001, 3, 2),
                                     DateValue::create(0001, 5, 6), DateValue::create(2022, 7, 5),
                                     DateValue::create(2022, 9, 8), DateValue::create(2022, 11, 2)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //month
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"month"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATE>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        DateValue check_result[6] = {DateValue::create(0001, 1, 1), DateValue::create(0001, 1, 1),
                                     DateValue::create(0001, 1, 1), DateValue::create(2022, 4, 1),
                                     DateValue::create(2022, 9, 1), DateValue::create(2022, 9, 1)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //year
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"year"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATE>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        DateValue check_result[6] = {DateValue::create(0001, 1, 1), DateValue::create(0001, 1, 1),
                                     DateValue::create(0001, 1, 1), DateValue::create(2021, 1, 1),
                                     DateValue::create(2021, 1, 1), DateValue::create(2021, 1, 1)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //week
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"week"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATE>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        DateValue check_result[6] = {DateValue::create(0001, 1, 1),  DateValue::create(0001, 2, 5),
                                     DateValue::create(0001, 4, 16), DateValue::create(2022, 6, 20),
                                     DateValue::create(2022, 8, 29), DateValue::create(2022, 10, 3)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }

    //quarter
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"quarter"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"floor"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATE>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        DateValue check_result[6] = {DateValue::create(0001, 1, 1), DateValue::create(0001, 1, 1),
                                     DateValue::create(0001, 1, 1), DateValue::create(2022, 4, 1),
                                     DateValue::create(2022, 4, 1), DateValue::create(2022, 4, 1)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, DateSliceCeilTest) {
    auto tc = DateColumn::create();
    tc->append(DateValue::create(0001, 1, 1));
    tc->append(DateValue::create(0001, 3, 2));
    tc->append(DateValue::create(0001, 5, 6));
    tc->append(DateValue::create(2022, 7, 8));
    tc->append(DateValue::create(2022, 9, 9));
    tc->append(DateValue::create(2022, 11, 3));

    std::vector<FunctionContext::TypeDesc> arg_types = {TYPE_DATE_DESC};
    auto return_type = TYPE_DATE_DESC;
    std::unique_ptr<FunctionContext> time_slice_context(
            FunctionContext::create_test_context(std::move(arg_types), return_type));

    //day
    {
        auto period_value = ColumnTestHelper::build_column<int32_t>({5});
        auto period_column = ConstColumn::create(period_value, 1);

        auto unit_text = ColumnTestHelper::build_column<Slice>({"day"});
        auto unit_column = ConstColumn::create(unit_text, 1);

        auto boundary_text = ColumnTestHelper::build_column<Slice>({"ceil"});
        auto boundary_column = ConstColumn::create(boundary_text, 1);

        Columns columns;
        columns.emplace_back(tc);
        columns.emplace_back(period_column);
        columns.emplace_back(unit_column);
        columns.emplace_back(boundary_column);

        time_slice_context->set_constant_columns(columns);

        ASSERT_TRUE(TimeFunctions::time_slice_prepare(time_slice_context.get(),
                                                      FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        ColumnPtr result = TimeFunctions::time_slice(time_slice_context.get(), columns).value();
        ASSERT_TRUE(
                TimeFunctions::time_slice_close(time_slice_context.get(),
                                                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        auto datetimes =
                ColumnHelper::cast_to<TYPE_DATE>(ColumnHelper::as_column<NullableColumn>(result)->data_column());

        DateValue check_result[6] = {DateValue::create(0001, 1, 6),  DateValue::create(0001, 3, 7),
                                     DateValue::create(0001, 5, 11), DateValue::create(2022, 7, 10),
                                     DateValue::create(2022, 9, 13), DateValue::create(2022, 11, 7)};

        for (size_t i = 0; i < std::size(check_result); ++i) {
            ASSERT_EQ(check_result[i], datetimes->get_data()[i]);
        }
    }
}

TEST_F(TimeFunctionsTest, MakeDateTest) {
    auto year_value = ColumnTestHelper::build_column<int32_t>({0, 2023, 2023, 2023, 2023, 9999, 9999, 9999, 10000, 1});
    auto day_of_year_value = ColumnTestHelper::build_column<int32_t>({1, 0, 32, 365, 366, 1, 365, 366, 1, -1});

    Columns columns;
    columns.emplace_back(year_value);
    columns.emplace_back(day_of_year_value);

    ColumnPtr result = TimeFunctions::make_date(_utils->get_fn_ctx(), columns).value();
    ASSERT_TRUE(result->is_nullable());

    auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

    ASSERT_EQ(DateValue::create(0000, 1, 1), nullable_col->get(0).get_date());
    ASSERT_TRUE(nullable_col->is_null(1));
    ASSERT_EQ(DateValue::create(2023, 2, 1), nullable_col->get(2).get_date());
    ASSERT_EQ(DateValue::create(2023, 12, 31), nullable_col->get(3).get_date());
    ASSERT_TRUE(nullable_col->is_null(4));
    ASSERT_EQ(DateValue::create(9999, 1, 1), nullable_col->get(5).get_date());
    ASSERT_EQ(DateValue::create(9999, 12, 31), nullable_col->get(6).get_date());
    ASSERT_TRUE(nullable_col->is_null(7));
    ASSERT_TRUE(nullable_col->is_null(8));
    ASSERT_TRUE(nullable_col->is_null(9));
}

// Tests for format_time function
TEST_F(TimeFunctionsTest, formatTimeTest) {
    // Basic format test
    {
        // Create time column
        auto time_builder = ColumnBuilder<TYPE_TIME>(1);
        TimestampValue ts = TimestampValue::create(0, 0, 0, 14, 30, 40);
        time_builder.append(ts.timestamp());
        auto time_column = time_builder.build(false);

        // Create format column with basic format string
        auto format_builder = ColumnBuilder<TYPE_VARCHAR>(1);
        format_builder.append("%H:%i:%S");
        auto format_column = format_builder.build(false);

        // Set up columns and function context
        Columns columns;
        columns.emplace_back(std::move(time_column));
        columns.emplace_back(std::move(format_column));

        // Execute format_time function
        TimeFunctions::format_prepare(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::time_format(_utils->get_fn_ctx(), columns).value();
        TimeFunctions::format_close(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

        // Verify result
        ASSERT_TRUE(result->is_binary());
        auto result_viewer = ColumnViewer<TYPE_VARCHAR>(result);
        EXPECT_EQ("14:30:40", std::string(result_viewer.value(0)));
    }

    // Multiple format strings test
    {
        // Create time column with multiple rows
        auto time_builder = ColumnBuilder<TYPE_TIME>(4);
        TimestampValue ts = TimestampValue::create(0, 0, 0, 14, 30, 40);
        for (int i = 0; i < 4; i++) {
            time_builder.append(ts.timestamp());
        }
        auto time_column = time_builder.build(false);

        // Create format column with different format strings
        auto format_builder = ColumnBuilder<TYPE_VARCHAR>(4);
        format_builder.append("%H:%i:%S");
        format_builder.append("%H:%i");
        format_builder.append("Time: %H:%i");
        format_builder.append("%H");
        auto format_column = format_builder.build(false);

        // Set up columns and function context
        Columns columns;
        columns.emplace_back(std::move(time_column));
        columns.emplace_back(std::move(format_column));

        // Execute format_time function
        TimeFunctions::format_prepare(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ColumnPtr result = TimeFunctions::time_format(_utils->get_fn_ctx(), columns).value();
        TimeFunctions::format_close(_utils->get_fn_ctx(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);

        // Verify results
        ASSERT_TRUE(result->is_binary());
        auto result_viewer = ColumnViewer<TYPE_VARCHAR>(result);
        EXPECT_EQ("14:30:40", std::string(result_viewer.value(0)));
        EXPECT_EQ("14:30", std::string(result_viewer.value(1)));
        EXPECT_EQ("Time: 14:30", std::string(result_viewer.value(2)));
        EXPECT_EQ("14", std::string(result_viewer.value(3)));
    }
}

TEST_F(TimeFunctionsTest, IcbergTransTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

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
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 1, 23, 22, 22));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_hours_since_epoch_datetime(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(23, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = DateColumn::create();
        col1->append(DateValue::create(1970, 1, 2));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result = TimeFunctions::iceberg_days_since_epoch_date(ctx.get(), columns_const).value();
        ASSERT_TRUE(result->is_numeric());
        ASSERT_FALSE(result->is_nullable());
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }
}

TEST_F(TimeFunctionsTest, IcebergTimestamptzTransTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(2022, 2, 2, 12, 22, 22, 345678));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_timestamptz_years_since_epoch_datetime(ctx.get(), columns_const).value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(2022 - 1970, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 2, 2, 12, 22, 22, 1));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_timestamptz_months_since_epoch_datetime(ctx.get(), columns_const).value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 2, 0, 0, 0, 999999));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_timestamptz_days_since_epoch_datetime(ctx.get(), columns_const).value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 1, 23, 59, 59, 999999));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_timestamptz_hours_since_epoch_datetime(ctx.get(), columns_const).value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(23, v->get_data()[0]);
    }

    {
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("UTC"));
        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 1, 1, 0, 0));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_timestamptz_hours_since_epoch_datetime(_utils->get_fn_ctx(), columns_const)
                        .value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(1, v->get_data()[0]);
    }

    {
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("Etc/UTC"));
        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 1, 23, 0, 0, 654321));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_timestamptz_hours_since_epoch_datetime(_utils->get_fn_ctx(), columns_const)
                        .value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(23, v->get_data()[0]);
    }

    {
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("Asia/Shanghai"));
        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1970, 1, 1, 1, 0, 0, 123456));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr day_result =
                TimeFunctions::iceberg_timestamptz_days_since_epoch_datetime(_utils->get_fn_ctx(), columns_const)
                        .value();
        auto days = ColumnHelper::as_column<Int64Column>(day_result);
        ASSERT_EQ(-1, days->get_data()[0]);

        ColumnPtr hour_result =
                TimeFunctions::iceberg_timestamptz_hours_since_epoch_datetime(_utils->get_fn_ctx(), columns_const)
                        .value();
        auto hours = ColumnHelper::as_column<Int64Column>(hour_result);
        ASSERT_EQ(-7, hours->get_data()[0]);

        Columns identity_cols;
        auto ts_col = TimestampColumn::create();
        ts_col->append(TimestampValue::create(2026, 3, 1, 2, 0, 0, 123456));
        ts_col->append(TimestampValue::create(2026, 3, 1, 2, 0, 0, 123456));
        auto nulls = NullColumn::create();
        nulls->append(0);
        nulls->append(1);
        identity_cols.emplace_back(NullableColumn::create(std::move(ts_col), std::move(nulls)));

        ColumnPtr id_result =
                TimeFunctions::iceberg_timestamptz_identity_datetime(_utils->get_fn_ctx(), identity_cols).value();
        ColumnViewer<TYPE_DATETIME> id_viewer(id_result);
        ASSERT_FALSE(id_viewer.is_null(0));
        ASSERT_EQ(TimestampValue::create(2026, 2, 28, 18, 0, 0, 123456), id_viewer.value(0));
        ASSERT_TRUE(id_viewer.is_null(1));
    }

    {
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("-05:00"));
        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        // 9999-12-31 23:59:59 in -05:00 overflows DATETIME upper bound (10000-01-01 04:59:59 UTC);
        // reject instead of silently routing a non-null value into the NULL partition.
        Columns overflow_cols;
        auto ts_col = TimestampColumn::create();
        ts_col->append(TimestampValue::create(9999, 12, 31, 23, 59, 59, 0));
        overflow_cols.emplace_back(std::move(ts_col));

        auto overflow_st = TimeFunctions::iceberg_timestamptz_identity_datetime(_utils->get_fn_ctx(), overflow_cols);
        ASSERT_FALSE(overflow_st.ok());
    }
}

TEST_F(TimeFunctionsTest, IcebergPreEpochDayHourTransformTest) {
    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1969, 12, 31, 23, 0, 0));
        col1->append(TimestampValue::create(1969, 12, 31, 0, 0, 0));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_days_since_epoch_datetime(_utils->get_fn_ctx(), columns_const).value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(-1, v->get_data()[0]);
        ASSERT_EQ(-1, v->get_data()[1]);
    }

    {
        Columns columns_const;
        auto col1 = TimestampColumn::create();
        col1->append(TimestampValue::create(1969, 12, 31, 23, 0, 0));
        col1->append(TimestampValue::create(1969, 12, 31, 22, 59, 59, 999999));
        columns_const.emplace_back(std::move(col1));

        ColumnPtr result =
                TimeFunctions::iceberg_hours_since_epoch_datetime(_utils->get_fn_ctx(), columns_const).value();
        auto v = ColumnHelper::as_column<Int64Column>(result);
        ASSERT_EQ(-1, v->get_data()[0]);
        ASSERT_EQ(-2, v->get_data()[1]);
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeInvalidArgCount) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);
        FunctionContext::TypeDesc int_type;
        int_type.type = TYPE_INT;
        arg_types.emplace_back(int_type);
        arg_types.emplace_back(int_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_FALSE(prepare_status.ok());
        ASSERT_TRUE(prepare_status.message().find("expects 1 or 2 arguments") != std::string::npos);

        TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        delete fn_ctx;
    }

    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_FALSE(prepare_status.ok());
        ASSERT_TRUE(prepare_status.message().find("expects 1 or 2 arguments") != std::string::npos);

        TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeNonConstantScale) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);
        FunctionContext::TypeDesc int_type;
        int_type.type = TYPE_INT;
        arg_types.emplace_back(int_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({1598306400, 1598306401000, 1598306402000000});
        auto scale_col = ColumnTestHelper::build_column<int32_t>({0, 3, 6});

        Columns columns;
        columns.emplace_back(timestamp_col);
        columns.emplace_back(scale_col);

        fn_ctx->set_constant_columns(columns);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepare_status.ok());

        ColumnPtr result = TimeFunctions::unixtime_to_datetime(fn_ctx, columns).value();
        auto datetime_col = ColumnHelper::cast_to<TYPE_DATETIME>(result);

        ASSERT_EQ(3, datetime_col->size());

        TimestampValue expected1 = TimestampValue::create(2020, 8, 24, 15, 0, 0);
        TimestampValue expected2 = TimestampValue::create(2020, 8, 24, 15, 0, 1);
        TimestampValue expected3 = TimestampValue::create(2020, 8, 24, 15, 0, 2);

        ASSERT_EQ(expected1, datetime_col->get_data()[0]);
        ASSERT_EQ(expected2, datetime_col->get_data()[1]);
        ASSERT_EQ(expected3, datetime_col->get_data()[2]);

        ASSERT_TRUE(
                TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeRuntimeInvalidScale) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);
        FunctionContext::TypeDesc int_type;
        int_type.type = TYPE_INT;
        arg_types.emplace_back(int_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({1598306400, 1598306401, 1598306402});
        auto scale_col = ColumnTestHelper::build_column<int32_t>({0, 5, 6});

        Columns columns;
        columns.emplace_back(timestamp_col);
        columns.emplace_back(scale_col);

        fn_ctx->set_constant_columns(columns);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepare_status.ok());

        ColumnPtr result = TimeFunctions::unixtime_to_datetime(fn_ctx, columns).value();

        ASSERT_TRUE(result->is_nullable());
        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

        ASSERT_FALSE(nullable_col->is_null(0));
        ASSERT_TRUE(nullable_col->is_null(1));
        ASSERT_FALSE(nullable_col->is_null(2));

        ASSERT_TRUE(
                TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeNullContext) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({1598306400});

        Columns columns;
        columns.emplace_back(timestamp_col);

        auto result = TimeFunctions::unixtime_to_datetime(fn_ctx, columns);
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().message().find("Function context not properly initialized") != std::string::npos);

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeNonFragmentLocalScope) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepare_status.ok());

        Status close_status =
                TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(close_status.ok());

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeInvalidTimestamp) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({253402300800});

        Columns columns;
        columns.emplace_back(timestamp_col);

        fn_ctx->set_constant_columns(columns);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepare_status.ok());

        ColumnPtr result = TimeFunctions::unixtime_to_datetime(fn_ctx, columns).value();

        if (result->is_nullable()) {
            auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);
        }

        ASSERT_TRUE(
                TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeNullScale) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);
        FunctionContext::TypeDesc int_type;
        int_type.type = TYPE_INT;
        arg_types.emplace_back(int_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({1598306400, 1598306401});

        auto scale_null_col = NullColumn::create();
        scale_null_col->append(0);
        scale_null_col->append(1);

        auto scale_data_col = ColumnTestHelper::build_column<int32_t>({3, 6});

        auto scale_col = NullableColumn::create(scale_data_col, scale_null_col);

        Columns columns;
        columns.emplace_back(timestamp_col);
        columns.emplace_back(scale_col);

        fn_ctx->set_constant_columns(columns);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepare_status.ok());

        ColumnPtr result = TimeFunctions::unixtime_to_datetime(fn_ctx, columns).value();

        ASSERT_TRUE(result->is_nullable());
        auto nullable_col = ColumnHelper::as_column<NullableColumn>(result);

        ASSERT_FALSE(nullable_col->is_null(0));
        ASSERT_TRUE(nullable_col->is_null(1));

        ASSERT_TRUE(
                TimeFunctions::unixtime_to_datetime_close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeNtzAdditionalCases) {
    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);
        FunctionContext::TypeDesc int_type;
        int_type.type = TYPE_INT;
        arg_types.emplace_back(int_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({1598306400, 1598306401000});
        auto scale_col = ColumnTestHelper::build_column<int32_t>({0, 3});

        Columns columns;
        columns.emplace_back(timestamp_col);
        columns.emplace_back(scale_col);

        fn_ctx->set_constant_columns(columns);

        Status prepare_status = TimeFunctions::unixtime_to_datetime_ntz_prepare(
                fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
        ASSERT_TRUE(prepare_status.ok());

        ColumnPtr result = TimeFunctions::unixtime_to_datetime_ntz(fn_ctx, columns).value();
        auto datetime_col = ColumnHelper::cast_to<TYPE_DATETIME>(result);
        TimestampValue expected1 = TimestampValue::create(2020, 8, 24, 22, 0, 0);
        TimestampValue expected2 = TimestampValue::create(2020, 8, 24, 22, 0, 1);

        ASSERT_EQ(expected1, datetime_col->get_data()[0]);
        ASSERT_EQ(expected2, datetime_col->get_data()[1]);

        ASSERT_TRUE(TimeFunctions::unixtime_to_datetime_ntz_close(fn_ctx,
                                                                  FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        delete fn_ctx;
    }

    {
        TQueryGlobals globals;
        globals.__set_time_zone("America/Los_Angeles");
        auto state = std::make_shared<RuntimeState>(globals);

        FunctionContext::TypeDesc return_type;
        return_type.type = TYPE_DATETIME;

        std::vector<FunctionContext::TypeDesc> arg_types;
        FunctionContext::TypeDesc bigint_type;
        bigint_type.type = TYPE_BIGINT;
        arg_types.emplace_back(bigint_type);

        auto* fn_ctx = FunctionContext::create_context(state.get(), nullptr, return_type, arg_types);

        auto timestamp_col = ColumnTestHelper::build_column<int64_t>({1598306400});

        Columns columns;
        columns.emplace_back(timestamp_col);

        auto result = TimeFunctions::unixtime_to_datetime_ntz(fn_ctx, columns);
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().message().find("Function context not properly initialized") != std::string::npos);

        delete fn_ctx;
    }
}

TEST_F(TimeFunctionsTest, hourFromUnixTime) {
    // Change timezone to UTC for consistent testing
    RuntimeState* state = _utils->get_fn_ctx()->state();
    std::string prev_timezone = state->timezone();
    ASSERT_TRUE(state->set_timezone("UTC"));
    DeferOp defer([&]() { state->set_timezone(prev_timezone); });

    // Test 1: Basic positive unixtime values
    {
        auto tc = Int64Column::create();
        // 1970-01-01 00:00:00 UTC
        tc->append(0); // hour = 0
        // 1970-01-01 01:00:00 UTC
        tc->append(3600); // hour = 1
        // 1970-01-01 12:34:56 UTC
        tc->append(45296); // hour = 12
        // 1970-01-01 23:59:59 UTC
        tc->append(86399); // hour = 23
        // 1970-01-02 00:00:00 UTC
        tc->append(86400); // hour = 0
        // 2000-01-01 08:00:00 UTC (946713600)
        tc->append(946713600); // hour = 8

        int expected[] = {0, 1, 12, 23, 0, 8};

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::hour_from_unixtime(_utils->get_fn_ctx(), columns).value();

        auto hours = ColumnHelper::cast_to<TYPE_TINYINT>(result);
        for (size_t i = 0; i < std::size(expected); ++i) {
            EXPECT_EQ(expected[i], hours->get_data()[i]) << "Failed for basic positive at index " << i;
        }
    }

    // Test 2: Timezone offset to simulate "negative" hour results
    {
        // Set timezone to UTC-1 to simulate "negative" hour results for small positive unixtime values
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("Etc/GMT+1")); // UTC-1

        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        auto tc = Int64Column::create();
        // 1970-01-01 00:00:00 UTC, in UTC-1, it's 1969-12-31 23:00:00, so hour = 23
        tc->append(0);
        // 1970-01-01 01:00:00 UTC, in UTC-1, it's 00:00:00, so hour = 0
        tc->append(3600);
        // 1970-01-01 23:00:00 UTC, in UTC-1, it's 22:00:00, so hour = 22
        tc->append(23 * 3600);
        // 1970-01-01 23:59:59 UTC, in UTC-1, it's 22:59:59, so hour = 22
        tc->append(23 * 3600 + 3599);
        // 1970-01-02 00:00:00 UTC, in UTC-1, it's 23:00:00, so hour = 23
        tc->append(24 * 3600);

        int expected_negative[] = {23, 0, 22, 22, 23};

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::hour_from_unixtime(_utils->get_fn_ctx(), columns).value();

        auto hours = ColumnHelper::cast_to<TYPE_TINYINT>(result);
        for (size_t i = 0; i < std::size(expected_negative); ++i) {
            EXPECT_EQ(expected_negative[i], hours->get_data()[i])
                    << "Failed for timezone offset at index " << i << " with value " << tc->get_data()[i];
        }
    }

    // Test 3: Mixed positive and boundary values with timezone offset
    {
        // Set timezone to UTC+2 to simulate hour shifting
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("Etc/GMT-2")); // UTC+2

        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        auto tc = Int64Column::create();

        // 1970-01-01 00:00:00 UTC, in UTC+2, it's 02:00:00, so hour = 2
        tc->append(0);
        // 1970-01-01 01:00:00 UTC, in UTC+2, it's 03:00:00, so hour = 3
        tc->append(3600);
        // 1970-01-01 22:00:00 UTC, in UTC+2, it's 00:00:00 next day, so hour = 0
        tc->append(22 * 3600);
        // 1970-01-01 23:59:59 UTC, in UTC+2, it's 01:59:59 next day, so hour = 1
        tc->append(23 * 3600 + 3599);
        // 1970-01-02 00:00:00 UTC, in UTC+2, it's 02:00:00, so hour = 2
        tc->append(24 * 3600);

        int expected_mixed[] = {2, 3, 0, 1, 2};

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::hour_from_unixtime(_utils->get_fn_ctx(), columns).value();

        auto hours = ColumnHelper::cast_to<TYPE_TINYINT>(result);
        for (size_t i = 0; i < std::size(expected_mixed); ++i) {
            EXPECT_EQ(expected_mixed[i], hours->get_data()[i])
                    << "Failed for mixed timezone offset at index " << i << " with value " << tc->get_data()[i];
        }
    }

    // Test 4: Null value handling to ensure correct order (with timezone offset)
    {
        // Set timezone to UTC+3
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("Etc/GMT-3")); // UTC+3

        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        // Create a nullable column with nulls interspersed
        auto tc = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

        tc->append_datum((int64_t)0);     // hour 3
        tc->append_nulls(1);              // null
        tc->append_datum((int64_t)3600);  // hour 4
        tc->append_nulls(1);              // null
        tc->append_datum((int64_t)7200);  // hour 5
        tc->append_datum((int64_t)82800); // 23:00:00 UTC, hour 2 (next day)
        tc->append_nulls(1);              // null
        tc->append_datum((int64_t)10800); // hour 6

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::hour_from_unixtime(_utils->get_fn_ctx(), columns).value();
        ASSERT_TRUE(result->is_nullable());

        auto nullable_result = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(8, nullable_result->size());

        // Check that results are in correct order
        EXPECT_EQ(3, nullable_result->get(0).get_int8()); // 0 -> hour 3
        EXPECT_TRUE(nullable_result->is_null(1));         // null
        EXPECT_EQ(4, nullable_result->get(2).get_int8()); // 3600 -> hour 4
        EXPECT_TRUE(nullable_result->is_null(3));         // null
        EXPECT_EQ(5, nullable_result->get(4).get_int8()); // 7200 -> hour 5
        EXPECT_EQ(2, nullable_result->get(5).get_int8()); // 82800 -> hour 2 (next day)
        EXPECT_TRUE(nullable_result->is_null(6));         // null
        EXPECT_EQ(6, nullable_result->get(7).get_int8()); // 10800 -> hour 6
    }

    // Test 5: Edge cases for hour wrapping with timezone offset and negative input (should return null)
    {
        // Set timezone to UTC-2 to test hour wrapping
        RuntimeState* state = _utils->get_fn_ctx()->state();
        std::string prev_timezone = state->timezone();
        ASSERT_TRUE(state->set_timezone("Etc/GMT+2")); // UTC-2

        DeferOp defer([&]() { state->set_timezone(prev_timezone); });

        // Use a nullable column to allow negative input
        auto tc = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

        // 1970-01-01 00:00:00 UTC, in UTC-2, it's 22:00:00 previous day, so hour = 22
        tc->append_datum((int64_t)0);
        // 1970-01-01 01:00:00 UTC, in UTC-2, it's 23:00:00 previous day, so hour = 23
        tc->append_datum((int64_t)3600);
        // 1970-01-01 02:00:00 UTC, in UTC-2, it's 00:00:00, so hour = 0
        tc->append_datum((int64_t)7200);
        // 1970-01-01 03:00:00 UTC, in UTC-2, it's 01:00:00, so hour = 1
        tc->append_datum((int64_t)10800);

        // Negative input cases (should return null)
        tc->append_datum((int64_t)-1);
        tc->append_datum((int64_t)-10000);
        tc->append_datum((int64_t)-3600);

        // Expected: 22, 23, 0, 1, [null, null, null]
        int expected_edge[] = {22, 23, 0, 1};

        Columns columns;
        columns.emplace_back(tc);
        ColumnPtr result = TimeFunctions::hour_from_unixtime(_utils->get_fn_ctx(), columns).value();

        ASSERT_TRUE(result->is_nullable());
        auto nullable_result = ColumnHelper::as_column<NullableColumn>(result);
        ASSERT_EQ(7, nullable_result->size());

        // Check non-negative cases
        for (size_t i = 0; i < 4; ++i) {
            EXPECT_FALSE(nullable_result->is_null(i)) << "Unexpected null at index " << i;
            EXPECT_EQ(expected_edge[i], nullable_result->get(i).get_int8())
                    << "Failed for edge case with timezone offset at index " << i << " with value "
                    << tc->get(i).get_int64();
        }
        // Check negative input returns null
        for (size_t i = 4; i < 7; ++i) {
            EXPECT_TRUE(nullable_result->is_null(i))
                    << "Expected null for negative input at index " << i << " with value " << tc->get(i).get_int64();
        }
    }
}

// Tests for sec_to_time function
TEST_F(TimeFunctionsTest, secToTimeTest) {
    {
        auto int_value = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);

        int_value->append_datum(Datum(int64_t(0)));
        int_value->append_datum(Datum(int64_t(1)));
        int_value->append_datum(Datum(int64_t(60)));
        int_value->append_datum(Datum(int64_t(3600)));
        int_value->append_datum(Datum(int64_t(36000)));
        int_value->append_datum(Datum(int64_t(86399)));
        int_value->append_datum(Datum(int64_t(3024000)));
        int_value->append_datum(Datum(int64_t(4000000)));

        Columns columns;
        columns.emplace_back(int_value);

        ColumnPtr result = TimeFunctions::sec_to_time(_utils->get_fn_ctx(), columns).value();
        auto v = ColumnHelper::cast_to<TYPE_TIME>(result);

        EXPECT_EQ(8, result->size());
        EXPECT_EQ(0, v->get_data()[0]);
        EXPECT_EQ(1, v->get_data()[1]);
        EXPECT_EQ(60, v->get_data()[2]);
        EXPECT_EQ(3600, v->get_data()[3]);
        EXPECT_EQ(36000, v->get_data()[4]);
        EXPECT_EQ(86399, v->get_data()[5]);
        EXPECT_EQ(3023999, v->get_data()[6]);
        EXPECT_EQ(3023999, v->get_data()[7]);
    }
    {
        auto int_value = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);

        int_value->append_datum(Datum(int64_t(0)));
        int_value->append_datum(Datum(int64_t(-1)));
        int_value->append_datum(Datum(int64_t(-60)));
        int_value->append_datum(Datum(int64_t(-3600)));
        int_value->append_datum(Datum(int64_t(-36000)));
        int_value->append_datum(Datum(int64_t(-86399)));
        int_value->append_datum(Datum(int64_t(-3024000)));
        int_value->append_datum(Datum(int64_t(-4000000)));

        Columns columns;
        columns.emplace_back(int_value);

        ColumnPtr result = TimeFunctions::sec_to_time(_utils->get_fn_ctx(), columns).value();
        auto v = ColumnHelper::cast_to<TYPE_TIME>(result);

        EXPECT_EQ(8, result->size());
        EXPECT_EQ(0, v->get_data()[0]);
        EXPECT_EQ(-1, v->get_data()[1]);
        EXPECT_EQ(-60, v->get_data()[2]);
        EXPECT_EQ(-3600, v->get_data()[3]);
        EXPECT_EQ(-36000, v->get_data()[4]);
        EXPECT_EQ(-86399, v->get_data()[5]);
        EXPECT_EQ(-3023999, v->get_data()[6]);
        EXPECT_EQ(-3023999, v->get_data()[7]);
    }

    {
        // Create null column
        auto null_value = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);

        (void)null_value->append_nulls(1);

        Columns columns;
        columns.emplace_back(null_value);

        ColumnPtr result = TimeFunctions::sec_to_time(_utils->get_fn_ctx(), columns).value();

        EXPECT_EQ(1, result->size());
        ASSERT_TRUE(result->is_nullable());
    }
}

TEST_F(TimeFunctionsTest, currentTimezoneTest) {
    ColumnPtr result = TimeFunctions::current_timezone(_utils->get_fn_ctx(), Columns()).value();
    ASSERT_TRUE(result->is_constant());
    auto v = ColumnHelper::get_const_value<TYPE_VARCHAR>(result);
    ASSERT_EQ("America/Los_Angeles", v);
}

TEST_F(TimeFunctionsTest, unixtimeToDatetimeConstScaleMatchesPerRowScale) {
    std::mt19937_64 rng(20261216);
    const int64_t min_civil_second = -62135596800LL;
    const int64_t max_civil_second = 253402300799LL;
    // 2024-03-10 10:00 UTC and 2024-11-03 09:00 UTC: Los Angeles daylight saving changes.
    const std::vector<int64_t> pivot_seconds = {
            0, 1700000000, 1710064800, 1730624400, min_civil_second, max_civil_second, -2208988800LL, 4102444800LL};

    for (const char* zone : {"America/Los_Angeles", "Asia/Shanghai", "UTC"}) {
        TQueryGlobals globals;
        globals.__set_now_string("2019-08-06 01:38:57");
        globals.__set_timestamp_ms(1565080737805);
        globals.__set_time_zone(zone);
        auto state = std::make_shared<RuntimeState>(globals);

        for (bool timezone_aware : {true, false}) {
            for (int scale : {0, 3, 6}) {
                const int64_t factor = scale == 0 ? 1 : (scale == 3 ? 1000 : 1000000);
                for (bool nullable : {false, true}) {
                    auto data = Int64Column::create();
                    for (int64_t v : {int64_t(0), int64_t(1), int64_t(-1), std::numeric_limits<int64_t>::min(),
                                      std::numeric_limits<int64_t>::max(), std::numeric_limits<int64_t>::min() / factor,
                                      std::numeric_limits<int64_t>::max() / factor}) {
                        data->append(v);
                    }
                    for (int64_t second : pivot_seconds) {
                        for (int64_t delta_seconds : {int64_t(-2 * 86400 - 1), int64_t(-3601), int64_t(-1), int64_t(0),
                                                      int64_t(1), int64_t(3601), int64_t(2 * 86400 + 1)}) {
                            const int64_t base = (second + delta_seconds) * factor;
                            for (int64_t sub : {int64_t(0), int64_t(1), factor - 1, int64_t(-1), 1 - factor}) {
                                data->append(base + sub);
                            }
                        }
                    }
                    std::uniform_int_distribution<int64_t> civil(min_civil_second - 10 * 86400,
                                                                 max_civil_second + 10 * 86400);
                    std::uniform_int_distribution<int64_t> sub_second(-factor + 1, factor - 1);
                    std::uniform_int_distribution<int64_t> any(std::numeric_limits<int64_t>::min(),
                                                               std::numeric_limits<int64_t>::max());
                    for (int i = 0; i < 3000; i++) {
                        data->append(i % 10 == 0 ? any(rng) : civil(rng) * factor + sub_second(rng));
                    }
                    const size_t size = data->size();

                    ColumnPtr timestamps;
                    if (nullable) {
                        auto nulls = NullColumn::create();
                        std::bernoulli_distribution is_null(0.15);
                        for (size_t i = 0; i < size; i++) {
                            nulls->append(is_null(rng));
                        }
                        timestamps = NullableColumn::create(std::move(data), std::move(nulls));
                    } else {
                        timestamps = std::move(data);
                    }

                    auto run = [&](const Columns& columns) {
                        FunctionContext::TypeDesc return_type;
                        return_type.type = TYPE_DATETIME;
                        FunctionContext::TypeDesc bigint_type;
                        bigint_type.type = TYPE_BIGINT;
                        FunctionContext::TypeDesc int_type;
                        int_type.type = TYPE_INT;
                        std::vector<FunctionContext::TypeDesc> arg_types{bigint_type};
                        if (columns.size() == 2) {
                            arg_types.push_back(int_type);
                        }
                        std::unique_ptr<FunctionContext> fn_ctx(
                                FunctionContext::create_context(state.get(), nullptr, return_type, arg_types));
                        fn_ctx->set_constant_columns(columns);
                        const auto scope = FunctionContext::FunctionStateScope::FRAGMENT_LOCAL;
                        ColumnPtr result;
                        if (timezone_aware) {
                            EXPECT_OK(TimeFunctions::unixtime_to_datetime_prepare(fn_ctx.get(), scope));
                            result = TimeFunctions::unixtime_to_datetime(fn_ctx.get(), columns).value();
                            EXPECT_OK(TimeFunctions::unixtime_to_datetime_close(fn_ctx.get(), scope));
                        } else {
                            EXPECT_OK(TimeFunctions::unixtime_to_datetime_ntz_prepare(fn_ctx.get(), scope));
                            result = TimeFunctions::unixtime_to_datetime_ntz(fn_ctx.get(), columns).value();
                            EXPECT_OK(TimeFunctions::unixtime_to_datetime_ntz_close(fn_ctx.get(), scope));
                        }
                        return result;
                    };

                    auto per_row_scale = Int32Column::create();
                    for (size_t i = 0; i < size; i++) {
                        per_row_scale->append(scale);
                    }
                    ColumnPtr expected = run({timestamps, std::move(per_row_scale)});

                    std::vector<ColumnPtr> actuals;
                    actuals.push_back(run({timestamps, ColumnHelper::create_const_column<TYPE_INT>(scale, size)}));
                    if (scale == 0) {
                        actuals.push_back(run({timestamps}));
                    }

                    for (const ColumnPtr& actual : actuals) {
                        ASSERT_EQ(expected->size(), actual->size());
                        ASSERT_EQ(expected->is_nullable(), actual->is_nullable())
                                << zone << " tz_aware=" << timezone_aware << " scale=" << scale;
                        const auto& expected_values =
                                ColumnHelper::cast_to_raw<TYPE_DATETIME>(ColumnHelper::get_data_column(expected.get()))
                                        ->immutable_data();
                        const auto& actual_values =
                                ColumnHelper::cast_to_raw<TYPE_DATETIME>(ColumnHelper::get_data_column(actual.get()))
                                        ->immutable_data();
                        for (size_t i = 0; i < size; i++) {
                            ASSERT_EQ(expected->is_null(i), actual->is_null(i))
                                    << zone << " tz_aware=" << timezone_aware << " scale=" << scale << " row=" << i;
                            ASSERT_EQ(expected_values[i], actual_values[i])
                                    << zone << " tz_aware=" << timezone_aware << " scale=" << scale << " row=" << i;
                        }
                    }
                }
            }
        }
    }
}

// The date part of last_day is case-insensitive, but the per-row path must match it without rewriting the
// argument column: the same column can be projected, filtered or grouped on after last_day has read it.
TEST_F(TimeFunctionsTest, lastDayWithFormatKeepsFormatColumn) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto date_col = TimestampColumn::create();
    auto format_col = BinaryColumn::create();
    const std::vector<std::string> formats{"YEAR", "Month", "QUARTER", "month"};
    for (const auto& format : formats) {
        date_col->append(TimestampValue::create(2024, 5, 10, 0, 0, 0));
        format_col->append(Slice(format));
    }
    Columns columns{std::move(date_col), std::move(format_col)};
    ctx->set_constant_columns(columns);

    ASSERT_OK(TimeFunctions::last_day_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    DeferOp close([&] {
        (void)TimeFunctions::last_day_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    });
    ASSIGN_OR_ABORT(auto result, TimeFunctions::last_day_with_format(ctx.get(), columns));
    ASSERT_EQ("[2024-12-31, 2024-05-31, 2024-06-30, 2024-05-31]", result->debug_string());

    auto* format_data = down_cast<const BinaryColumn*>(columns[1].get());
    for (size_t i = 0; i < formats.size(); ++i) {
        ASSERT_EQ(formats[i], format_data->get_slice(i).to_string());
    }

    // An unknown date part is still rejected.
    auto bad_dates = TimestampColumn::create();
    bad_dates->append(TimestampValue::create(2024, 5, 10, 0, 0, 0));
    auto bad_formats = BinaryColumn::create();
    bad_formats->append(Slice("week"));
    ASSERT_FALSE(TimeFunctions::last_day_with_format(ctx.get(), {std::move(bad_dates), std::move(bad_formats)}).ok());
}

// A constant date part is lower-cased once in prepare, on a copy, and matched case-insensitively.
TEST_F(TimeFunctionsTest, lastDayWithConstFormat) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto date_col = DateColumn::create();
    date_col->append(DateValue::create(2024, 5, 10));
    auto format_data = BinaryColumn::create();
    format_data->append(Slice("Quarter"));
    ColumnPtr format_col = ConstColumn::create(std::move(format_data), 1);
    Columns columns{std::move(date_col), format_col};
    ctx->set_constant_columns(columns);

    ASSERT_OK(TimeFunctions::last_day_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    DeferOp close([&] {
        (void)TimeFunctions::last_day_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
    });
    ASSIGN_OR_ABORT(auto result, TimeFunctions::last_day_date_with_format(ctx.get(), columns));
    ASSERT_EQ("[2024-06-30]", result->debug_string());
    ASSERT_EQ("Quarter", ColumnHelper::get_const_value<TYPE_VARCHAR>(format_col).to_string());
}

} // namespace starrocks
