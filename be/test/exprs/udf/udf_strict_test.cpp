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

#include "exprs/udf/udf_strict.h"

#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "types/type_descriptor.h"

namespace starrocks {

namespace {

// The value under a NULL: a UDF of a strict function must never see it.
constexpr int64_t kUnderNull = -999;

ColumnPtr bigints(const std::vector<std::optional<int64_t>>& values) {
    auto data = Int64Column::create();
    auto nulls = NullColumn::create();
    for (const auto& value : values) {
        data->append(value.value_or(kUnderNull));
        nulls->append(value.has_value() ? 0 : 1);
    }
    return NullableColumn::create(std::move(data), std::move(nulls));
}

ColumnPtr strings(const std::vector<std::optional<std::string>>& values) {
    auto data = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (const auto& value : values) {
        data->append(Slice(value.value_or("under-null")));
        nulls->append(value.has_value() ? 0 : 1);
    }
    return NullableColumn::create(std::move(data), std::move(nulls));
}

std::vector<std::optional<int64_t>> values_of(const ColumnPtr& column) {
    std::vector<std::optional<int64_t>> values;
    for (size_t i = 0; i < column->size(); ++i) {
        Datum datum = column->get(i);
        values.emplace_back(datum.is_null() ? std::nullopt : std::optional<int64_t>(datum.get_int64()));
    }
    return values;
}

// A fake UDF: the sum of its BIGINT arguments. Records what it was given.
struct SumUdf {
    int calls = 0;
    size_t rows = 0;
    Columns args;

    UdfBatchCall call() {
        return [this](const Columns& columns, size_t num_rows) -> StatusOr<ColumnPtr> {
            ++calls;
            rows = num_rows;
            args = columns;
            auto result = Int64Column::create();
            for (size_t i = 0; i < num_rows; ++i) {
                int64_t sum = 0;
                for (const auto& column : columns) {
                    Datum datum = column->get(i);
                    if (datum.is_null()) {
                        return Status::InternalError("the UDF got a NULL");
                    }
                    if (datum.get_int64() == kUnderNull) {
                        return Status::InternalError("the UDF got the value under a NULL");
                    }
                    sum += datum.get_int64();
                }
                result->append(sum);
            }
            return result;
        };
    }
};

const TypeDescriptor kBigint(TYPE_BIGINT);

} // namespace

TEST(StrictUdfTest, ColumnsWithoutNullsArePassedUnchanged) {
    ColumnPtr not_nullable = Int64Column::create();
    down_cast<Int64Column*>(not_nullable->as_mutable_raw_ptr())->append(1);
    down_cast<Int64Column*>(not_nullable->as_mutable_raw_ptr())->append(2);
    Columns columns{not_nullable, bigints({10, 20})};
    SumUdf udf;
    ASSIGN_OR_ABORT(auto result, call_strict_udf(kBigint, columns, 2, udf.call()));
    EXPECT_EQ(1, udf.calls);
    ASSERT_EQ(2, udf.args.size());
    EXPECT_EQ(columns[0].get(), udf.args[0].get());
    EXPECT_EQ(columns[1].get(), udf.args[1].get());
    EXPECT_EQ((std::vector<std::optional<int64_t>>{11, 22}), values_of(result));
}

TEST(StrictUdfTest, RowsWithANullArgumentAreNullAndNotPassed) {
    Columns columns{bigints({1, std::nullopt, 3, std::nullopt, 5, 6}), bigints({10, 20, std::nullopt, 40, 50, 60})};
    SumUdf udf;
    ASSIGN_OR_ABORT(auto result, call_strict_udf(kBigint, columns, 6, udf.call()));
    EXPECT_EQ(1, udf.calls);
    EXPECT_EQ(3, udf.rows);
    for (const auto& arg : udf.args) {
        EXPECT_FALSE(arg->is_nullable());
        EXPECT_EQ(3, arg->size());
    }
    EXPECT_EQ((std::vector<std::optional<int64_t>>{11, std::nullopt, std::nullopt, std::nullopt, 55, 66}),
              values_of(result));
    EXPECT_TRUE(result->is_nullable());
}

TEST(StrictUdfTest, ConstantArgumentsStayConstant) {
    Columns columns{bigints({1, std::nullopt, 3}), ConstColumn::create(bigints({100}), 3)};
    SumUdf udf;
    ASSIGN_OR_ABORT(auto result, call_strict_udf(kBigint, columns, 3, udf.call()));
    ASSERT_EQ(2, udf.args.size());
    EXPECT_TRUE(udf.args[1]->is_constant());
    EXPECT_FALSE(udf.args[1]->is_nullable());
    EXPECT_EQ(2, udf.args[1]->size());
    EXPECT_EQ((std::vector<std::optional<int64_t>>{101, std::nullopt, 103}), values_of(result));
}

TEST(StrictUdfTest, NullInEveryRowDoesNotCallTheUdf) {
    SumUdf udf;
    Columns columns{bigints({1, std::nullopt}), bigints({std::nullopt, 2})};
    ASSIGN_OR_ABORT(auto result, call_strict_udf(kBigint, columns, 2, udf.call()));
    EXPECT_EQ(0, udf.calls);
    EXPECT_EQ(2, result->size());
    EXPECT_TRUE(result->only_null());

    Columns with_null_literal{bigints({1, 2}), ColumnHelper::create_const_null_column(2)};
    ASSIGN_OR_ABORT(result, call_strict_udf(kBigint, with_null_literal, 2, udf.call()));
    EXPECT_EQ(0, udf.calls);
    EXPECT_EQ(2, result->size());
    EXPECT_TRUE(result->only_null());
}

TEST(StrictUdfTest, StringArguments) {
    Columns columns{strings({"a", std::nullopt, "ccc"})};
    std::vector<std::string> seen;
    auto length = [&](const Columns& args, size_t num_rows) -> StatusOr<ColumnPtr> {
        EXPECT_FALSE(args[0]->is_nullable());
        auto result = Int64Column::create();
        for (size_t i = 0; i < num_rows; ++i) {
            seen.emplace_back(args[0]->get(i).get_slice().to_string());
            result->append(args[0]->get(i).get_slice().size);
        }
        return result;
    };
    ASSIGN_OR_ABORT(auto result, call_strict_udf(kBigint, columns, 3, length));
    EXPECT_EQ((std::vector<std::string>{"a", "ccc"}), seen);
    EXPECT_EQ((std::vector<std::optional<int64_t>>{1, std::nullopt, 3}), values_of(result));
}

TEST(StrictUdfTest, TheUdfMayStillReturnNull) {
    Columns columns{bigints({1, std::nullopt, 3, 4})};
    // NULL for odd numbers.
    auto even = [](const Columns& args, size_t num_rows) -> StatusOr<ColumnPtr> {
        std::vector<std::optional<int64_t>> values;
        for (size_t i = 0; i < num_rows; ++i) {
            int64_t value = args[0]->get(i).get_int64();
            values.emplace_back(value % 2 == 0 ? std::optional<int64_t>(value) : std::nullopt);
        }
        return bigints(values);
    };
    ASSIGN_OR_ABORT(auto result, call_strict_udf(kBigint, columns, 4, even));
    EXPECT_EQ((std::vector<std::optional<int64_t>>{std::nullopt, std::nullopt, std::nullopt, 4}), values_of(result));

    // A constant result, NULL or not, is expanded to the rows it was computed for.
    auto constant = [](const Columns& args, size_t num_rows) -> StatusOr<ColumnPtr> {
        return ConstColumn::create(bigints({7}), num_rows);
    };
    ASSIGN_OR_ABORT(result, call_strict_udf(kBigint, columns, 4, constant));
    EXPECT_EQ((std::vector<std::optional<int64_t>>{7, std::nullopt, 7, 7}), values_of(result));
    auto null_constant = [](const Columns& args, size_t num_rows) -> StatusOr<ColumnPtr> {
        return ColumnHelper::create_const_null_column(num_rows);
    };
    ASSIGN_OR_ABORT(result, call_strict_udf(kBigint, columns, 4, null_constant));
    EXPECT_EQ((std::vector<std::optional<int64_t>>{std::nullopt, std::nullopt, std::nullopt, std::nullopt}),
              values_of(result));
}

TEST(StrictUdfTest, ErrorsAreReturned) {
    Columns columns{bigints({1, std::nullopt, 3})};
    auto failing = [](const Columns&, size_t) -> StatusOr<ColumnPtr> { return Status::InternalError("udf failed"); };
    auto status = call_strict_udf(kBigint, columns, 3, failing).status();
    EXPECT_TRUE(status.is_internal_error());
    EXPECT_EQ("udf failed", status.message());

    auto too_short = [](const Columns&, size_t) -> StatusOr<ColumnPtr> { return bigints({1}); };
    status = call_strict_udf(kBigint, columns, 3, too_short).status();
    EXPECT_TRUE(status.is_internal_error());
    EXPECT_NE(std::string::npos, status.message().find("UDF returned 1 rows for 2 rows without NULL arguments"));
}

} // namespace starrocks
