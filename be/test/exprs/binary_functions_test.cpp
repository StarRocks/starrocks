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

#include "exprs/binary_functions.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "column/column_viewer.h"
#include "exprs/math_functions.h"
#include "exprs/mock_vectorized_expr.h"

namespace starrocks {

class BinaryFunctionsTest : public ::testing::Test {
public:
    BinaryFunctionsTest() {
        auto ctx_ptr = FunctionContext::create_test_context();
        ctx = std::unique_ptr<FunctionContext>(ctx_ptr);
        state = std::make_unique<BinaryFormatState>();
        ctx->set_function_state(FunctionContext::FRAGMENT_LOCAL, state.get());
    }

    StatusOr<ColumnPtr> test_to_binary(const std::string& input, BinaryFormatType type) {
        Columns columns;
        columns.emplace_back(BinaryColumn::create());
        auto* arg1 = ColumnHelper::as_raw_column<BinaryColumn>(columns[0]->as_mutable_raw_ptr());
        arg1->append(input);
        state->to_binary_type = type;
        return BinaryFunctions::to_binary(ctx.get(), columns);
    }

    StatusOr<ColumnPtr> test_from_binary(const Slice& input, BinaryFormatType type) {
        Columns columns;
        columns.emplace_back(BinaryColumn::create());
        auto* arg1 = ColumnHelper::as_raw_column<BinaryColumn>(columns[0]->as_mutable_raw_ptr());
        arg1->append(input);
        state->to_binary_type = type;
        return BinaryFunctions::from_binary(ctx.get(), columns);
    }

    std::string hex_binary(const Slice& str) {
        std::stringstream ss;
        ss << std::hex << std::uppercase << std::setfill('0');
        for (int i = 0; i < str.size; ++i) {
            ss << std::setw(2) << (static_cast<int32_t>(str.data[i]) & 0xFF);
        }
        return ss.str();
    }

protected:
    std::unique_ptr<FunctionContext> ctx;
    std::unique_ptr<BinaryFormatState> state;
};

TEST_F(BinaryFunctionsTest, TestToBinaryNormal) {
    std::vector<std::tuple<BinaryFormatType, std::string, std::string>> good_cases = {
            {BinaryFormatType::HEX, "abab", "ABAB"},
            {BinaryFormatType::HEX, "00", "00"},
            {BinaryFormatType::ENCODE64, "QUJBQg==", "ABAB"},
            {BinaryFormatType::ENCODE64, "MDA=", "00"},
            {BinaryFormatType::UTF8, "abab", "abab"},
            {BinaryFormatType::UTF8, "abab", "abab"},
            {BinaryFormatType::UTF8, "0", "0"},
            {BinaryFormatType::UTF8, "0Xx", "0Xx"},
    };

    for (auto& c : good_cases) {
        auto [binary_type, arg, expect] = c;
        auto result = test_to_binary(arg, binary_type);
        ASSERT_TRUE(result.ok());

        // const auto cv = ColumnHelper::as_column<ConstColumn>(result.value());
        auto v = ColumnHelper::as_column<BinaryColumn>(result.value());
        ASSERT_TRUE(!v->is_null(0));
        ASSERT_EQ(v->size(), 1);
        if (binary_type == BinaryFormatType::HEX) {
            ASSERT_EQ(Slice(expect).to_string(), hex_binary(v->get_slice(0)));
        } else {
            ASSERT_EQ(Slice(expect), v->get_slice(0));
        }
    }

    std::vector<std::tuple<BinaryFormatType, std::string>> bad_cases = {
            {BinaryFormatType::HEX, "0"},
            {BinaryFormatType::HEX, "AX"},
    };
    for (auto& c : bad_cases) {
        auto [binary_type, arg] = c;
        auto result = test_to_binary(arg, binary_type);
        ASSERT_TRUE(result.ok());
        auto v = ColumnHelper::as_column<BinaryColumn>(result.value());
        // TODO: Return null if input is invalid.
        ASSERT_FALSE(v->is_null(0));
        ASSERT_EQ(Slice(""), v->get_slice(0));
    }
}

TEST_F(BinaryFunctionsTest, TestToBinaryNull) {
    auto arg = ColumnHelper::create_const_null_column(2);
    state->to_binary_type = BinaryFormatType::HEX;
    auto result = BinaryFunctions::to_binary(ctx.get(), {std::move(arg)});
    ASSERT_TRUE(result.ok());
    const auto v = ColumnHelper::as_column<ConstColumn>(result.value());
    ASSERT_EQ(v->size(), 2);
    ASSERT_TRUE(v->is_null(0));
    ASSERT_TRUE(v->is_null(1));
}

TEST_F(BinaryFunctionsTest, TestFromToBinaryNormal) {
    std::vector<std::tuple<BinaryFormatType, std::string, std::string>> good_cases = {
            {BinaryFormatType::HEX, "abab", "ABAB"},
            {BinaryFormatType::HEX, "00", "00"},
            {BinaryFormatType::ENCODE64, "QUJBQg==", "QUJBQg=="},
            {BinaryFormatType::ENCODE64, "MDA=", "MDA="},
            {BinaryFormatType::UTF8, "abab", "abab"},
            {BinaryFormatType::UTF8, "abab", "abab"},
            {BinaryFormatType::UTF8, "0", "0"},
            {BinaryFormatType::UTF8, "0Xx", "0Xx"},
    };

    for (auto& c : good_cases) {
        auto [binary_type, arg, expect] = c;
        auto result = test_to_binary(arg, binary_type);
        ASSERT_TRUE(result.ok());

        auto v = ColumnHelper::as_column<BinaryColumn>(result.value());
        ASSERT_TRUE(!v->is_null(0));
        ASSERT_EQ(v->size(), 1);

        auto result_vv = test_from_binary(v->get_slice(0), binary_type);
        auto vv = ColumnHelper::as_column<BinaryColumn>(result_vv.value());
        ASSERT_TRUE(!vv->is_null(0));
        ASSERT_EQ(vv->size(), 1);
        ASSERT_EQ(Slice(expect), vv->get_slice(0));
    }
}

TEST_F(BinaryFunctionsTest, FromUtf8MalformedSequences) {
    // Expected grouping is independently verified against Trino 484 / Slice 2.9.
    std::vector<std::pair<std::string, std::string>> cases = {{"", ""},
                                                              {"plain", "plain"},
                                                              {"\xc3\xa9", "\xc3\xa9"},
                                                              {"\xf0\x9f\x98\x80", "\xf0\x9f\x98\x80"},
                                                              {"\x80\x81", "??"},
                                                              {"\xc0\xaf", "?"},
                                                              {"\xe0\x80\xaf", "?"},
                                                              {"\xed\xa0\x80", "?"},
                                                              {"\xf4\x90\x80\x80", "?"},
                                                              {"\xf8\x88\x80\x80\x80", "?"},
                                                              {"\xfc\x80\x80\x80\x80\x80", "?"},
                                                              {"\xe2\x82", "?"},
                                                              {"\xe2\x82"
                                                               "A",
                                                               "?A"},
                                                              {"\xc2"
                                                               "A",
                                                               "?A"},
                                                              {"\xfe\xff", "??"},
                                                              {std::string("a\0\xff", 3), std::string("a\0?", 3)}};
    auto input = BinaryColumn::create();
    auto codepoint = Int64Column::create();
    auto replacement = BinaryColumn::create();
    for (const auto& [bytes, expected] : cases) {
        input->append(bytes);
        codepoint->append(63);
        replacement->append("?");
    }
    auto numeric = BinaryFunctions::from_utf8_codepoint(ctx.get(), {input, codepoint});
    auto text = BinaryFunctions::from_utf8_string(ctx.get(), {input, replacement});
    ASSERT_TRUE(numeric.ok()) << numeric.status();
    ASSERT_TRUE(text.ok()) << text.status();
    ColumnViewer<TYPE_VARCHAR> n(numeric.value());
    ColumnViewer<TYPE_VARCHAR> t(text.value());
    for (size_t i = 0; i < cases.size(); ++i) {
        EXPECT_EQ(cases[i].second, n.value(i).to_string()) << i;
        EXPECT_EQ(cases[i].second, t.value(i).to_string()) << i;
    }
}

TEST_F(BinaryFunctionsTest, FromUtf8DynamicCodepoints) {
    auto input = BinaryColumn::create();
    auto replacements = Int64Column::create();
    std::vector<int64_t> values{0, 0x7f, 0x80, 0x7ff, 0x800, 0xd7ff, 0xe000, 0xffff, 0x10000, 0x1f600, 0x10ffff};
    std::vector<std::string> expected{
            std::string(1, '\0'), "\x7f",         "\xc2\x80",     "\xdf\xbf",         "\xe0\xa0\x80",
            "\xed\x9f\xbf",       "\xee\x80\x80", "\xef\xbf\xbf", "\xf0\x90\x80\x80", "\xf0\x9f\x98\x80",
            "\xf4\x8f\xbf\xbf"};
    for (auto value : values) {
        input->append("\xff");
        replacements->append(value);
    }
    auto result = BinaryFunctions::from_utf8_codepoint(ctx.get(), {input, replacements});
    ASSERT_TRUE(result.ok()) << result.status();
    ColumnViewer<TYPE_VARCHAR> viewer(result.value());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(expected[i], viewer.value(i).to_string());
    }
}

TEST_F(BinaryFunctionsTest, FromUtf8DynamicStringAndEmptyReplacement) {
    auto input = BinaryColumn::create();
    auto replacement = BinaryColumn::create();
    for (const std::string& value : {std::string(""), std::string("?"), std::string("\xf0\x9f\x98\x80")}) {
        input->append(
                "\xff"
                "a\xe2\x82");
        replacement->append(value);
    }
    auto result = BinaryFunctions::from_utf8_string(ctx.get(), {input, replacement});
    ASSERT_TRUE(result.ok()) << result.status();
    ColumnViewer<TYPE_VARCHAR> viewer(result.value());
    EXPECT_EQ("a", viewer.value(0).to_string());
    EXPECT_EQ("?a?", viewer.value(1).to_string());
    EXPECT_EQ(
            "\xf0\x9f\x98\x80"
            "a\xf0\x9f\x98\x80",
            viewer.value(2).to_string());
}

TEST_F(BinaryFunctionsTest, FromUtf8InvalidReplacementWithValidInput) {
    auto input = BinaryColumn::create();
    input->append("a");
    for (int64_t invalid : std::vector<int64_t>{-1, 0xd800, 0xdfff, 0x110000, INT64_MIN, INT64_MAX}) {
        auto replacement = Int64Column::create();
        replacement->append(invalid);
        auto result = BinaryFunctions::from_utf8_codepoint(ctx.get(), {input, replacement});
        EXPECT_FALSE(result.ok()) << invalid;
    }
    for (const auto& invalid : {"??", "\xff", "\xc0\xaf", "\xed\xa0\x80", "\xe2\x82"}) {
        auto replacement = BinaryColumn::create();
        replacement->append(invalid);
        EXPECT_FALSE(BinaryFunctions::from_utf8_string(ctx.get(), {input, replacement}).ok());
    }
}

TEST_F(BinaryFunctionsTest, FromUtf8NullInputDoesNotValidateReplacement) {
    auto input = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    input->append_nulls(3);
    auto invalid_number = ColumnHelper::create_const_column<TYPE_BIGINT>(0x110000, 3);
    auto invalid_string = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("??"), 3);
    auto numeric = BinaryFunctions::from_utf8_codepoint(ctx.get(), {input, invalid_number});
    auto text = BinaryFunctions::from_utf8_string(ctx.get(), {input, invalid_string});
    ASSERT_TRUE(numeric.ok());
    ASSERT_TRUE(text.ok());
    EXPECT_TRUE(numeric.value()->is_null(0));
    EXPECT_TRUE(text.value()->is_null(2));
}

TEST_F(BinaryFunctionsTest, FromUtf8NullableArguments) {
    auto input = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    input->append_datum(Datum(Slice("\xff")));
    input->append_nulls(1);
    input->append_datum(Datum(Slice("a")));
    auto replacement = NullableColumn::create(Int64Column::create(), NullColumn::create());
    replacement->append_datum(Datum(int64_t(63)));
    replacement->append_datum(Datum(int64_t(0x110000)));
    replacement->append_nulls(1);
    auto result = BinaryFunctions::from_utf8_codepoint(ctx.get(), {input, replacement});
    ASSERT_TRUE(result.ok()) << result.status();
    ColumnViewer<TYPE_VARCHAR> viewer(result.value());
    EXPECT_EQ("?", viewer.value(0).to_string());
    EXPECT_TRUE(viewer.is_null(1));
    EXPECT_TRUE(viewer.is_null(2));
}

TEST_F(BinaryFunctionsTest, FromUtf8ConstantArguments) {
    auto input = ColumnHelper::create_const_column<TYPE_VARBINARY>(Slice("\xff"), 4);
    auto replacement = ColumnHelper::create_const_column<TYPE_BIGINT>(63, 4);
    auto result = BinaryFunctions::from_utf8_codepoint(ctx.get(), {input, replacement});
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result.value()->is_constant());
    EXPECT_EQ(4, result.value()->size());
    ColumnViewer<TYPE_VARCHAR> viewer(result.value());
    EXPECT_EQ("?", viewer.value(3).to_string());
}

} // namespace starrocks
