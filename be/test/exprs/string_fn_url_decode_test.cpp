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

#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "exprs/string_functions.h"

namespace starrocks {

TEST(UrlDecodeTest, HexDigitsAreCaseInsensitive) {
    constexpr char upper[] = "0123456789ABCDEF";
    constexpr char lower[] = "0123456789abcdef";
    for (int byte = 0; byte < 256; ++byte) {
        for (const char* high_digits : {upper, lower}) {
            for (const char* low_digits : {upper, lower}) {
                std::string encoded{'%', high_digits[byte >> 4], low_digits[byte & 0xf]};
                SCOPED_TRACE(encoded);
                EXPECT_EQ(std::string(1, static_cast<char>(byte)), StringFunctions::url_decode_func(encoded));
            }
        }
    }
}

TEST(UrlDecodeTest, NonConstantAndNullableColumns) {
    const std::vector<std::pair<std::string, std::string>> cases{
            {"%2f", "/"},
            {"%3a", ":"},
            {"%5b", "["},
            {"%c3%a9", "\xc3\xa9"},
            {"%C3%a9", "\xc3\xa9"},
            {"%f0%9f%98%80", "\xf0\x9f\x98\x80"},
            {"report%2c2026.csv", "report,2026.csv"},
            {"a+b%20c", "a+b c"},
            {"plain", "plain"},
            {"", ""},
            {std::string("a\0%2fb", 6), std::string("a\0/b", 4)},
    };
    auto data = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (const auto& [encoded, decoded] : cases) {
        data->append(encoded);
        nulls->append(0);
    }
    data->append_default();
    nulls->append(1);
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = StringFunctions::url_decode(ctx.get(), {NullableColumn::create(std::move(data), std::move(nulls))});
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_FALSE(result.value()->is_constant());
    ASSERT_EQ(cases.size() + 1, result.value()->size());
    for (size_t i = 0; i < cases.size(); ++i) {
        SCOPED_TRACE(cases[i].first);
        ASSERT_FALSE(result.value()->is_null(i));
        EXPECT_EQ(cases[i].second, result.value()->get(i).get_slice().to_string());
    }
    EXPECT_TRUE(result.value()->is_null(cases.size()));
}

TEST(UrlDecodeTest, ConstantAndNullColumns) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto input = ColumnHelper::create_const_column<TYPE_VARCHAR>("%2f%3a%5b", 3);
    auto result = StringFunctions::url_decode(ctx.get(), {input});
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_TRUE(result.value()->is_constant());
    ASSERT_EQ(3, result.value()->size());
    EXPECT_EQ("/:[", result.value()->get(0).get_slice().to_string());

    auto null_result = StringFunctions::url_decode(ctx.get(), {ColumnHelper::create_const_null_column(3)});
    ASSERT_TRUE(null_result.ok()) << null_result.status();
    ASSERT_EQ(3, null_result.value()->size());
    EXPECT_TRUE(null_result.value()->only_null());
}

TEST(UrlDecodeTest, InvalidAndIncompleteEncodingsStillFail) {
    for (const std::string encoded : {"%gg", "%2g", "%g2", "%aG", "%Gf", "%/0",
                                      "%\x80"
                                      "0"}) {
        SCOPED_TRACE(encoded);
        try {
            StringFunctions::url_decode_func(encoded);
            FAIL() << "Expected invalid percent-encoding to fail";
        } catch (const std::runtime_error& error) {
            EXPECT_EQ("decode string contains illegal hex chars: " + encoded.substr(1, 2), error.what());
        }
    }
    for (const std::string encoded : {"%", "%2", "abc%", "abc%a"}) {
        SCOPED_TRACE(encoded);
        try {
            StringFunctions::url_decode_func(encoded);
            FAIL() << "Expected incomplete percent-encoding to fail";
        } catch (const std::runtime_error& error) {
            EXPECT_STREQ("decode string contains an incomplete percent-encoding", error.what());
        }
    }
}

} // namespace starrocks
