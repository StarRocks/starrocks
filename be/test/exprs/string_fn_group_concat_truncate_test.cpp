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

#include <gtest/gtest.h>

#include "base/string/utf8.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/nullable_column.h"
#include "exprs/string_functions.h"

namespace starrocks {

class StringFunctionGroupConcatTruncateTest : public ::testing::Test {
protected:
    // one row per element of `rows`; each row's strings go to the function as separate arguments
    static ColumnPtr run(const std::vector<std::vector<std::string>>& rows, int64_t max_len) {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;
        columns.emplace_back(ColumnHelper::create_const_column<TYPE_BIGINT>(max_len, rows.size()));
        for (size_t arg = 0; arg < rows[0].size(); ++arg) {
            auto str = BinaryColumn::create();
            for (const auto& row : rows) {
                str->append(row[arg]);
            }
            columns.emplace_back(std::move(str));
        }
        return StringFunctions::group_concat_truncate(ctx.get(), columns).value();
    }

    static ColumnPtr run(const std::vector<std::string>& values, int64_t max_len) {
        std::vector<std::vector<std::string>> rows;
        for (const auto& v : values) {
            rows.push_back({v});
        }
        return run(rows, max_len);
    }

    static std::string at(const ColumnPtr& column, size_t row) {
        ColumnViewer<TYPE_VARCHAR> viewer(column);
        return viewer.value(row).to_string();
    }
};

TEST_F(StringFunctionGroupConcatTruncateTest, prefixSizeWithin) {
    // "a你b" = a(1) + 你(3) + b(1)
    Slice s("a\xE4\xBD\xA0"
            "b");
    ASSERT_EQ(5, utf8_prefix_size_within(s, 10));
    ASSERT_EQ(5, utf8_prefix_size_within(s, 5));
    ASSERT_EQ(4, utf8_prefix_size_within(s, 4));
    // never cut 你
    ASSERT_EQ(1, utf8_prefix_size_within(s, 3));
    ASSERT_EQ(1, utf8_prefix_size_within(s, 2));
    ASSERT_EQ(1, utf8_prefix_size_within(s, 1));
    ASSERT_EQ(0, utf8_prefix_size_within(s, 0));
    ASSERT_EQ(0, utf8_prefix_size_within(Slice(), 0));
}

TEST_F(StringFunctionGroupConcatTruncateTest, ascii) {
    auto result = run({"", "abc", "abcdefgh", "abcdefghij"}, 8);
    ASSERT_EQ(4, result->size());
    ASSERT_EQ("", at(result, 0));
    ASSERT_EQ("abc", at(result, 1));
    ASSERT_EQ("abcdefgh", at(result, 2));
    ASSERT_EQ("abcdefgh", at(result, 3));
}

TEST_F(StringFunctionGroupConcatTruncateTest, maxLenAtLeastFour) {
    // like group_concat_max_len, a limit below 4 counts as 4
    for (int64_t max_len : {-1, 0, 1, 3, 4}) {
        auto result = run({"abcdefgh"}, max_len);
        ASSERT_EQ("abcd", at(result, 0)) << max_len;
    }
}

TEST_F(StringFunctionGroupConcatTruncateTest, utf8Boundary) {
    // "你好世界" is 12 bytes; a cut never splits a character
    const std::string s = "\xE4\xBD\xA0\xE5\xA5\xBD\xE4\xB8\x96\xE7\x95\x8C";
    ASSERT_EQ(s.substr(0, 6), at(run({s}, 6), 0));
    ASSERT_EQ(s.substr(0, 6), at(run({s}, 7), 0));
    ASSERT_EQ(s.substr(0, 6), at(run({s}, 8), 0));
    ASSERT_EQ(s.substr(0, 9), at(run({s}, 9), 0));
    ASSERT_EQ(s, at(run({s}, 12), 0));
    ASSERT_EQ(s.substr(0, 3), at(run({s}, 4), 0));
}

TEST_F(StringFunctionGroupConcatTruncateTest, severalStrings) {
    const std::string ni_hao = "\xE4\xBD\xA0\xE5\xA5\xBD"; // 你好, 6 bytes
    std::vector<std::vector<std::string>> rows = {
            {"ab", "cd", "ef"}, {"abcd", "efgh", "ij"}, {"a", ni_hao, "b"}, {"", "", ""}, {"abcdef", "", "x"}};
    auto result = run(rows, 5);
    ASSERT_EQ(5, result->size());
    ASSERT_EQ("abcde", at(result, 0));
    ASSERT_EQ("abcde", at(result, 1));
    // the cut falls inside 好: keep a and 你 only
    ASSERT_EQ("a" + ni_hao.substr(0, 3), at(result, 2));
    ASSERT_EQ("", at(result, 3));
    ASSERT_EQ("abcde", at(result, 4));

    result = run(rows, 100);
    ASSERT_EQ("abcdef", at(result, 0));
    ASSERT_EQ("abcdefghij", at(result, 1));
    ASSERT_EQ("a" + ni_hao + "b", at(result, 2));
    ASSERT_EQ("", at(result, 3));
    ASSERT_EQ("abcdefx", at(result, 4));
}

TEST_F(StringFunctionGroupConcatTruncateTest, boundaryPerString) {
    // like the aggregate, the boundary is found within the string being cut: a string ending in half a
    // character does not shift where the next string is cut
    const std::string half = "a\xE4\xBD"; // a + the first 2 bytes of 你
    auto result = run(std::vector<std::vector<std::string>>{{half, "bcdef"}}, 5);
    ASSERT_EQ(half + "bc", at(result, 0));
}

TEST_F(StringFunctionGroupConcatTruncateTest, nulls) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    // row i is NULL in the first string when i % 2 == 1, in the second when i % 3 == 2
    auto str1 = BinaryColumn::create();
    auto null1 = NullColumn::create();
    auto str2 = BinaryColumn::create();
    auto null2 = NullColumn::create();
    for (int i = 0; i < 6; ++i) {
        str1->append("abc");
        null1->append(i % 2 == 1);
        str2->append("def");
        null2->append(i % 3 == 2);
    }
    Columns columns;
    columns.emplace_back(ColumnHelper::create_const_column<TYPE_BIGINT>(5, 6));
    columns.emplace_back(NullableColumn::create(std::move(str1), std::move(null1)));
    columns.emplace_back(NullableColumn::create(std::move(str2), std::move(null2)));
    auto result = StringFunctions::group_concat_truncate(ctx.get(), columns).value();
    ASSERT_EQ(6, result->size());
    ColumnViewer<TYPE_VARCHAR> viewer(result);
    for (int i = 0; i < 6; ++i) {
        if (i % 2 == 1 || i % 3 == 2) {
            ASSERT_TRUE(viewer.is_null(i)) << i;
        } else {
            ASSERT_FALSE(viewer.is_null(i)) << i;
            ASSERT_EQ("abcde", viewer.value(i).to_string()) << i;
        }
    }

    Columns only_null;
    only_null.emplace_back(ColumnHelper::create_const_column<TYPE_BIGINT>(5, 3));
    only_null.emplace_back(ColumnHelper::create_const_null_column(3));
    result = StringFunctions::group_concat_truncate(ctx.get(), only_null).value();
    ASSERT_EQ(3, result->size());
    ASSERT_TRUE(result->only_null());
}

} // namespace starrocks
