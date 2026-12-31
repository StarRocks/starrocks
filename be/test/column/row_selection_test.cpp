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

#include "column/row_selection.h"

#include <gtest/gtest.h>

#include <optional>
#include <vector>

#include "base/testutil/assert.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"

namespace starrocks {

namespace {

ColumnPtr bigints(const std::vector<std::optional<int64_t>>& values) {
    auto data = Int64Column::create();
    auto nulls = NullColumn::create();
    for (const auto& value : values) {
        data->append(value.value_or(0));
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

const TypeDescriptor kBigint(TYPE_BIGINT);

} // namespace

TEST(RowSelectionTest, Every) {
    RowSelection all(3);
    EXPECT_TRUE(all.is_all());
    EXPECT_EQ(3, all.num_rows());
    EXPECT_EQ(3, all.size());
    EXPECT_TRUE(all.contains(2));
    EXPECT_TRUE(all.left_out().empty());
    EXPECT_EQ((Filter{0, 1, 0}), all.left_out_with(Filter{0, 1, 0}));

    Columns columns{bigints({1, std::nullopt, 3})};
    EXPECT_EQ(columns[0].get(), all.select(columns)[0].get());

    ASSIGN_OR_ABORT(auto scattered, all.scatter(kBigint, bigints({4, 5, std::nullopt})));
    EXPECT_EQ((std::vector<std::optional<int64_t>>{4, 5, std::nullopt}), values_of(scattered));

    EXPECT_TRUE(RowSelection::excluding(Filter{0, 0}).is_all());
}

TEST(RowSelectionTest, Excluding) {
    RowSelection rows = RowSelection::excluding(Filter{1, 0, 0, 1, 0});
    EXPECT_FALSE(rows.is_all());
    EXPECT_EQ(5, rows.num_rows());
    EXPECT_EQ(3, rows.size());
    EXPECT_FALSE(rows.contains(0));
    EXPECT_TRUE(rows.contains(1));
    EXPECT_EQ((Filter{1, 0, 1, 1, 0}), rows.left_out_with(Filter{0, 0, 1, 0, 0}));
}

TEST(RowSelectionTest, Select) {
    RowSelection rows = RowSelection::excluding(Filter{0, 1, 0});
    Columns columns{bigints({1, std::nullopt, std::nullopt}), ConstColumn::create(bigints({7}), 3)};
    Columns selected = rows.select(columns);
    ASSERT_EQ(2, selected.size());
    EXPECT_TRUE(selected[0]->is_nullable());
    EXPECT_EQ((std::vector<std::optional<int64_t>>{1, std::nullopt}), values_of(selected[0]));
    EXPECT_TRUE(selected[1]->is_constant());
    EXPECT_EQ((std::vector<std::optional<int64_t>>{7, 7}), values_of(selected[1]));
}

TEST(RowSelectionTest, Scatter) {
    RowSelection rows = RowSelection::excluding(Filter{1, 0, 0, 1, 0});
    ASSIGN_OR_ABORT(auto scattered, rows.scatter(kBigint, bigints({10, std::nullopt, 30})));
    EXPECT_TRUE(scattered->is_nullable());
    EXPECT_EQ((std::vector<std::optional<int64_t>>{std::nullopt, 10, std::nullopt, std::nullopt, 30}),
              values_of(scattered));

    // A constant is expanded to the selected rows.
    ASSIGN_OR_ABORT(scattered, rows.scatter(kBigint, ConstColumn::create(bigints({7}), 3)));
    EXPECT_EQ((std::vector<std::optional<int64_t>>{std::nullopt, 7, 7, std::nullopt, 7}), values_of(scattered));

    auto status = rows.scatter(kBigint, bigints({1})).status();
    EXPECT_TRUE(status.is_internal_error());
    EXPECT_EQ("1 values for 3 selected rows", status.message());

    ASSIGN_OR_ABORT(scattered, RowSelection::excluding(Filter{1, 1}).scatter(kBigint, bigints({})));
    EXPECT_EQ(2, scattered->size());
    EXPECT_TRUE(scattered->only_null());
}

} // namespace starrocks
