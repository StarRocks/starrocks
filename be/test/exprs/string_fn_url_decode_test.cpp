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

#include <optional>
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
    for (const std::string encoded : {"%gg", "%2g", "%g2", "%aG", "%Gf", "%/0", "% P", "%_n",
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

TEST(UrlDecodeTest, TryDecodeMixedRows) {
    const std::vector<std::pair<std::string, std::optional<std::string>>> cases{
            {"ok%2f", "ok/"},
            {"bad% P", std::nullopt},
            {"%C3%a9", "\xc3\xa9"},
            {"bad%_n", std::nullopt},
            {"%", std::nullopt},
            {"%2", std::nullopt},
            {"decoded%2Fthen%gg", std::nullopt},
            {"a+b%20c", "a+b c"},
            {"", ""},
            {std::string("a\0%2fb", 6), std::string("a\0/b", 4)},
            {"plain", "plain"},
    };
    auto data = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (const auto& [encoded, decoded] : cases) {
        data->append(encoded);
        nulls->append(0);
    }
    // A NULL row must not evaluate its malformed underlying bytes.
    data->append("%gg");
    nulls->append(1);
    auto input = NullableColumn::create(std::move(data), std::move(nulls));
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = StringFunctions::try_url_decode(ctx.get(), {input});
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_FALSE(result.value()->is_constant());
    ASSERT_EQ(cases.size() + 1, result.value()->size());
    for (size_t row = 0; row < cases.size(); ++row) {
        SCOPED_TRACE(cases[row].first);
        EXPECT_EQ(!cases[row].second.has_value(), result.value()->is_null(row));
        if (cases[row].second.has_value()) {
            EXPECT_EQ(*cases[row].second, result.value()->get(row).get_slice().to_string());
        }
    }
    EXPECT_TRUE(result.value()->is_null(cases.size()));
    // The tolerant call must not change the strict decoder or poison its context.
    EXPECT_THROW(StringFunctions::url_decode(ctx.get(), {input}), std::runtime_error);
    EXPECT_FALSE(ctx->has_error());
}

TEST(UrlDecodeTest, TryDecodeConstantAndNullColumns) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    for (const std::string encoded : {"%gg", "% P", "%_n", "%", "%2"}) {
        SCOPED_TRACE(encoded);
        auto input = ColumnHelper::create_const_column<TYPE_VARCHAR>(encoded, 5);
        auto result = StringFunctions::try_url_decode(ctx.get(), {input});
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_TRUE(result.value()->is_constant());
        EXPECT_EQ(5, result.value()->size());
        EXPECT_TRUE(result.value()->only_null());
        EXPECT_THROW(StringFunctions::url_decode(ctx.get(), {input}), std::runtime_error);
    }
    auto input = ColumnHelper::create_const_column<TYPE_VARCHAR>("a+b%2f%2F", 5);
    auto result = StringFunctions::try_url_decode(ctx.get(), {input});
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result.value()->is_constant());
    ASSERT_EQ(5, result.value()->size());
    EXPECT_EQ("a+b//", result.value()->get(0).get_slice().to_string());

    auto null_result = StringFunctions::try_url_decode(ctx.get(), {ColumnHelper::create_const_null_column(5)});
    ASSERT_TRUE(null_result.ok()) << null_result.status();
    EXPECT_EQ(5, null_result.value()->size());
    EXPECT_TRUE(null_result.value()->only_null());

    auto data = BinaryColumn::create();
    data->append("%gg");
    data->append("% P");
    auto nulls = NullColumn::create();
    nulls->append(1);
    nulls->append(1);
    auto all_null =
            StringFunctions::try_url_decode(ctx.get(), {NullableColumn::create(std::move(data), std::move(nulls))});
    ASSERT_TRUE(all_null.ok()) << all_null.status();
    ASSERT_EQ(2, all_null.value()->size());
    EXPECT_TRUE(all_null.value()->is_null(0));
    EXPECT_TRUE(all_null.value()->is_null(1));

    auto empty = StringFunctions::try_url_decode(ctx.get(), {BinaryColumn::create()});
    ASSERT_TRUE(empty.ok()) << empty.status();
    EXPECT_EQ(0, empty.value()->size());
}

TEST(UrlDecodeTest, TryDecodeAllHexCases) {
    constexpr char upper[] = "0123456789ABCDEF";
    constexpr char lower[] = "0123456789abcdef";
    auto input = BinaryColumn::create();
    for (int byte = 0; byte < 256; ++byte) {
        for (const char* high_digits : {upper, lower}) {
            for (const char* low_digits : {upper, lower}) {
                input->append(std::string{'%', high_digits[byte >> 4], low_digits[byte & 0xf]});
            }
        }
    }
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto result = StringFunctions::try_url_decode(ctx.get(), {input});
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(1024, result.value()->size());
    for (size_t row = 0; row < result.value()->size(); ++row) {
        ASSERT_FALSE(result.value()->is_null(row));
        EXPECT_EQ(std::string(1, static_cast<char>(row / 4)), result.value()->get(row).get_slice().to_string());
    }
}

} // namespace starrocks
