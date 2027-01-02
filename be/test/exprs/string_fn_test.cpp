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

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <limits>
#include <memory>
#include <random>

#include "base/testutil/assert.h"
#include "base/testutil/parallel_test.h"
#include "base/types/int128.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/vectorized_fwd.h"
#include "common/config_exec_fwd.h"
#include "exprs/function_helper.h"
#include "exprs/mock_vectorized_expr.h"
#include "exprs/string_functions.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "types/type_descriptor.h"

namespace starrocks {

PARALLEL_TEST(VecStringFunctionsTest, sliceTest) {
    Slice a("abc");
    Slice b("abd");

    ASSERT_FALSE(a == b);
    ASSERT_FALSE(a > b);
    ASSERT_FALSE(a >= b);

    ASSERT_TRUE(a != b);
    ASSERT_TRUE(a <= b);
    ASSERT_TRUE(a < b);
}

PARALLEL_TEST(VecStringFunctionsTest, substringNormalTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto pos = Int32Column::create();
    auto len = Int32Column::create();
    for (int j = 0; j < 20; ++j) {
        str->append("test" + std::to_string(j));
        pos->append(5);
        len->append(2);
    }

    columns.emplace_back(str);
    columns.emplace_back(pos);
    columns.emplace_back(len);

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ(std::to_string(k), v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substringChineseTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto pos = Int32Column::create();
    auto len = Int32Column::create();
    for (int j = 0; j < 20; ++j) {
        str->append("我是中文字符串！！！" + std::to_string(j));
        pos->append(3);
        len->append(2);
    }

    columns.emplace_back(str);
    columns.emplace_back(pos);
    columns.emplace_back(len);

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ(Slice("中文"), v->get_slice(k));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substringleftTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto pos = Int32Column::create();
    auto len = Int32Column::create();
    for (int j = 0; j < 10; ++j) {
        str->append("我是中文字符串" + std::to_string(j));
        pos->append(-2);
        len->append(2);
    }

    columns.emplace_back(str);
    columns.emplace_back(pos);
    columns.emplace_back(len);

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 10; ++k) {
        ASSERT_EQ(Slice(std::string("串") + std::to_string(k)), v->get_slice(k));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substrConstASCIITest) {
    auto str = ColumnTestHelper::build_column<Slice>({"123456789", ""});
    std::vector<std::tuple<int, int, std::string>> cases = {
            {1, 2, "12"},          {1, 0, ""},   {2, 100, "23456789"}, {9, 1, "9"},
            {9, 100, "9"},         {10, 1, ""},  {-9, 1, "1"},         {-9, 9, "123456789"},
            {-9, 10, "123456789"}, {-4, 1, "6"}, {-4, 4, "6789"},      {-4, 5, "6789"},
            {-1, 1, "9"},          {-1, 2, "9"}, {0, 1, ""},           {1, INT_MAX, "123456789"},
            {1, -2, ""},           {-3, -2, ""}, {-3, INT_MIN, ""},    {1, INT_MIN, ""},
    };

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto state = std::make_unique<SubstrState>();
    ctx->set_function_state(FunctionContext::FRAGMENT_LOCAL, state.get());
    starrocks::Columns columns;
    columns.emplace_back(str);
    for (auto& e : cases) {
        auto [offset, len, expect] = e;
        state->is_const = true;
        state->pos = offset;
        state->len = len;
        ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();
        auto* binary = down_cast<const BinaryColumn*>(result.get());
        ASSERT_EQ(binary->size(), 2);
        ASSERT_EQ(binary->get_slice(0).to_string(), expect);
        ASSERT_EQ(binary->get_slice(1).to_string(), "");
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substrTruncatedUtf8TailTest) {
    // a lead byte at the tail that claims more bytes than remain must not extend the result past the input
    auto str = BinaryColumn::create();
    str->append(Slice("A\xF0", 2));
    str->append(Slice("\xE4\xBD", 2));
    str->append("壹贰");

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto state = std::make_unique<SubstrState>();
    ctx->set_function_state(FunctionContext::FRAGMENT_LOCAL, state.get());
    state->is_const = true;
    state->pos = 1;
    state->len = 2;
    starrocks::Columns columns;
    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();
    auto* binary = down_cast<const BinaryColumn*>(result.get());
    ASSERT_EQ(3, binary->size());
    ASSERT_EQ(Slice("A\xF0", 2), binary->get_slice(0));
    ASSERT_EQ(Slice("\xE4\xBD", 2), binary->get_slice(1));
    ASSERT_EQ("壹贰", binary->get_slice(2).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, substrConstZhTest) {
    auto str = ColumnTestHelper::build_column<Slice>({"壹贰叁肆伍陆柒捌玖", ""});

    std::vector<std::tuple<int, int, std::string>> cases = {
            {1, 2, "壹贰"},
            {1, 0, ""},
            {2, 100, "贰叁肆伍陆柒捌玖"},
            {9, 1, "玖"},
            {9, 100, "玖"},
            {10, 1, ""},
            {-9, 1, "壹"},
            {-9, 9, "壹贰叁肆伍陆柒捌玖"},
            {-9, 10, "壹贰叁肆伍陆柒捌玖"},
            {-4, 1, "陆"},
            {-4, 4, "陆柒捌玖"},
            {-4, 5, "陆柒捌玖"},
            {-1, 1, "玖"},
            {-1, 2, "玖"},
            {0, 1, ""},
            {INT_MIN, 1, ""},
            {1, -1, ""},
            {1, -10, ""},
            {-2, -1, ""},
            {-2, -10, ""},
            {-2, INT_MIN, ""},
            {1, INT_MAX, "壹贰叁肆伍陆柒捌玖"},
            {1, INT_MIN, ""},
    };
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto state = std::make_unique<SubstrState>();
    ctx->set_function_state(FunctionContext::FRAGMENT_LOCAL, state.get());
    starrocks::Columns columns;
    columns.emplace_back(str);
    for (auto& e : cases) {
        auto [offset, len, expect] = e;
        state->is_const = true;
        state->pos = offset;
        state->len = len;
        ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();
        auto* binary = down_cast<const BinaryColumn*>(result.get());
        ASSERT_EQ(binary->get_slice(0).to_string(), expect);
        ASSERT_EQ(binary->get_slice(1).to_string(), "");
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substrConstUtf8Test) {
    auto str = BinaryColumn::create();
    std::string s;
    s.append("\x7f");
    s.append("\xdf\xbf");
    s.append("\xe0\xbf\xbf");
    s.append("\xf3\xbf\xbf\xbf");
    s.append("\x7f");
    s.append("\xdf\xbf");
    s.append("\xe0\xbf\xbf");
    s.append("\xf3\xbf\xbf\xbf");
    s.append("\x7f");
    s.append("\xdf\xbf");
    s.append("\xe0\xbf\xbf");
    s.append("\xf3\xbf\xbf\xbf");

    str->append(s);
    str->append("");

    std::vector<std::tuple<int, int, std::string>> cases = {
            {1, 1, "\x7f"},
            {1, 2, "\x7f\xdf\xbf"},
            {1, 3, "\x7f\xdf\xbf\xe0\xbf\xbf"},
            {1, 4, "\x7f\xdf\xbf\xe0\xbf\xbf\xf3\xbf\xbf\xbf"},
            {1, 100, s},
            {2, 1, "\xdf\xbf"},
            {2, 2, "\xdf\xbf\xe0\xbf\xbf"},
            {2, 3, "\xdf\xbf\xe0\xbf\xbf\xf3\xbf\xbf\xbf"},
            {2, 4, "\xdf\xbf\xe0\xbf\xbf\xf3\xbf\xbf\xbf\x7f"},
            {2, 100, s.substr(1)},
            {3, 1, "\xe0\xbf\xbf"},
            {3, 2, "\xe0\xbf\xbf\xf3\xbf\xbf\xbf"},
            {3, 3, "\xe0\xbf\xbf\xf3\xbf\xbf\xbf\x7f"},
            {3, 4, "\xe0\xbf\xbf\xf3\xbf\xbf\xbf\x7f\xdf\xbf"},
            {3, 100, s.substr(3)},
            {4, 2, "\xf3\xbf\xbf\xbf\x7f"},
            {4, 3, "\xf3\xbf\xbf\xbf\x7f\xdf\xbf"},
            {4, 4, "\xf3\xbf\xbf\xbf\x7f\xdf\xbf\xe0\xbf\xbf"},
            {4, 100, s.substr(6)},
            {5, 1, "\x7f"},
            {5, 2, "\x7f\xdf\xbf"},
            {5, 3, "\x7f\xdf\xbf\xe0\xbf\xbf"},
            {5, 4, "\x7f\xdf\xbf\xe0\xbf\xbf\xf3\xbf\xbf\xbf"},
            {5, 100, s.substr(10)},
            {-12, 2, s.substr(0, 3)},
            {-11, 3, s.substr(1, 9)},
            {-10, 4, s.substr(3, 10)},
            {-9, 5, s.substr(6, 14)},
            {-8, 6, s.substr(10, 13)},
            {-7, 7, s.substr(11, 19)},
            {-6, 8, s.substr(13, 17)},
            {-5, 9, s.substr(16, 14)},
            {-4, 10, s.substr(20, 10)},
            {-3, 11, s.substr(21, 9)},
            {-2, 12, s.substr(23, 7)},
            {-1, 13, s.substr(26, 4)},
            {0, 1, ""},
            {1, -1, ""},
            {-1, -1, ""},
            {1, -100, ""},
            {-1, -100, ""},
            {-1, INT_MIN, ""},
            {1, INT_MAX, s},
            {1, INT_MIN, ""},
    };

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto state = std::make_unique<SubstrState>();
    ctx->set_function_state(FunctionContext::FRAGMENT_LOCAL, state.get());
    starrocks::Columns columns;
    columns.emplace_back(str);
    for (auto& e : cases) {
        auto [offset, len, expect] = e;
        state->is_const = true;
        state->pos = offset;
        state->len = len;
        ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();
        auto* binary = down_cast<const BinaryColumn*>(result.get());
        ASSERT_EQ(binary->get_slice(0).to_string(), expect);
        ASSERT_EQ(binary->get_slice(1).to_string(), "");
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substringOverleftTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto pos = Int32Column::create();
    auto len = Int32Column::create();
    for (int j = 0; j < 20; ++j) {
        str->append("我是中文字符串" + std::to_string(j));
        pos->append(-100);
        len->append(2);
    }

    columns.emplace_back(str);
    columns.emplace_back(pos);
    columns.emplace_back(len);

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ("", v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substringConstTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto pos = ColumnTestHelper::build_column<int32_t>({5});
    auto len = ColumnTestHelper::build_column<int32_t>({2});

    for (int j = 0; j < 20; ++j) {
        str->append("test" + std::to_string(j));
    }

    columns.emplace_back(str);
    columns.emplace_back(ConstColumn::create(pos, 1));
    columns.emplace_back(ConstColumn::create(len, 1));

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ(std::to_string(k), v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substringNullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto pos = ColumnTestHelper::build_column<int32_t>({5});
    auto len = ColumnTestHelper::build_column<int32_t>({2});

    ColumnBuilder<TYPE_VARCHAR> b(config::vector_chunk_size);

    for (int j = 0; j < 20; ++j) {
        b.append("test" + std::to_string(j), j % 2 == 0);
    }

    columns.emplace_back(b.build(false));
    columns.emplace_back(ConstColumn::create(pos, 1));
    columns.emplace_back(ConstColumn::create(len, 1));

    ColumnPtr result = StringFunctions::substring(ctx.get(), columns).value();

    ASSERT_FALSE(result->is_binary());
    ASSERT_TRUE(result->is_nullable());

    auto nv = ColumnHelper::as_column<NullableColumn>(result);
    auto v = ColumnHelper::as_column<BinaryColumn>(nv->data_column());

    for (int k = 0; k < 20; ++k) {
        if (k % 2 == 0) {
            ASSERT_TRUE(nv->is_null(k));
        } else {
            ASSERT_EQ(std::to_string(k), v->get_slice(k).to_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, concatNormalTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str1 = BinaryColumn::create();
    auto str2 = BinaryColumn::create();
    auto str3 = BinaryColumn::create();
    auto str4 = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str1->append("test");
        str2->append(std::to_string(j));
        str3->append("hello");
        str4->append(std::to_string(j));
    }

    columns.emplace_back(str1);
    columns.emplace_back(str2);
    columns.emplace_back(str3);
    columns.emplace_back(str4);

    ColumnPtr result = StringFunctions::concat(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ("test" + std::to_string(k) + "hello" + std::to_string(k), v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, concatConstTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str1 = BinaryColumn::create();
    auto str2 = BinaryColumn::create();
    auto str3 = BinaryColumn::create();
    auto str4 = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str1->append("test" + std::to_string(j));
    }
    str2->append("_abcd");
    str3->append("_1234");
    str4->append("_道可道,非常道");

    columns.emplace_back(str1);
    columns.emplace_back(ConstColumn::create(str2, 1));
    columns.emplace_back(ConstColumn::create(str3, 1));
    columns.emplace_back(ConstColumn::create(str4, 1));

    ColumnPtr result = StringFunctions::concat(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ("test" + std::to_string(k) + "_abcd_1234_道可道,非常道", v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, concatNullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str1 = BinaryColumn::create();
    auto str2 = BinaryColumn::create();
    auto str3 = BinaryColumn::create();
    auto str4 = BinaryColumn::create();
    auto null = NullColumn::create();
    for (int j = 0; j < 20; ++j) {
        str1->append("test");
        str2->append(std::to_string(j));
        str3->append("hello");
        str4->append(std::to_string(j));
        null->append(j % 2 == 0);
    }

    columns.emplace_back(str1);
    columns.emplace_back(str2);
    columns.emplace_back(str3);
    columns.emplace_back(NullableColumn::create(str4, null));

    ColumnPtr result = StringFunctions::concat(ctx.get(), columns).value();

    ASSERT_FALSE(result->is_binary());
    ASSERT_TRUE(result->is_nullable());

    auto nv = ColumnHelper::as_column<NullableColumn>(result);
    auto v = ColumnHelper::as_column<BinaryColumn>(nv->data_column());

    for (int k = 0; k < 20; ++k) {
        if (k % 2 == 0) {
            ASSERT_TRUE(nv->is_null(k));
        } else {
            ASSERT_EQ("test" + std::to_string(k) + "hello" + std::to_string(k), v->get_slice(k).to_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, lowerNormalTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    std::unique_ptr<RuntimeState> runtime_state(new RuntimeState());
    ctx->set_runtime_state(runtime_state.get());
    Columns columns;

    auto str = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append("TEST" + std::to_string(j));
    }

    columns.emplace_back(str);

    ASSERT_TRUE(StringFunctions::lower_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ColumnPtr result = StringFunctions::lower(ctx.get(), columns).value();
    ASSERT_TRUE(StringFunctions::lower_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    ASSERT_TRUE(result->is_binary());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);
    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ("test" + std::to_string(k), v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, nullOrEmpty) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = ColumnTestHelper::build_column<Slice>({"", " ", "hello", "starrocks", "111", "."});
    str->append_default();

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::null_or_empty(ctx.get(), columns).value();

    auto v = ColumnHelper::as_column<BooleanColumn>(result);
    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_FALSE(v->get_data()[1]);
    ASSERT_FALSE(v->get_data()[2]);
    ASSERT_FALSE(v->get_data()[3]);
    ASSERT_FALSE(v->get_data()[4]);
    ASSERT_FALSE(v->get_data()[5]);
    ASSERT_TRUE(v->get_data()[6]);
}

PARALLEL_TEST(VecStringFunctionsTest, split) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto delim = BinaryColumn::create();
    auto null = NullColumn::create();

    str->append("1,2,3");
    delim->append(",");
    null->append(0);

    str->append("aa.bb.cc");
    delim->append(".");
    null->append(0);

    str->append("a b c");
    delim->append(" ");
    null->append(0);

    str->append("aaa");
    delim->append("aaa");
    null->append(0);

    columns.emplace_back(str);
    columns.emplace_back(delim);
    ColumnPtr result = StringFunctions::split(ctx.get(), columns).value();
    auto* col_array = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.get()));
    ASSERT_EQ("[['1','2','3'], ['aa','bb','cc'], ['a','b','c'], ['','']]", col_array->debug_string());

    columns.clear();
    str->append("");
    delim->append(",");
    null->append(1);

    auto null_column = NullableColumn::create(str, null);
    columns.emplace_back(null_column);
    columns.emplace_back(delim);
    result = StringFunctions::split(ctx.get(), columns).value();
    ASSERT_EQ("[['1','2','3'], ['aa','bb','cc'], ['a','b','c'], ['',''], NULL]", result->debug_string());

    //two const param
    auto str_const = ConstColumn::create(BinaryColumn::create());
    auto delim_const = ConstColumn::create(BinaryColumn::create());
    str_const->append_datum("a,bc,d,eeee,f");
    delim_const->append_datum(",");
    columns.clear();
    columns.emplace_back(str_const);
    columns.emplace_back(delim_const);
    ctx->set_constant_columns(columns);
    ASSERT_TRUE(StringFunctions::split_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    result = StringFunctions::split(ctx.get(), columns).value();
    ASSERT_TRUE(StringFunctions::split_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_EQ("[['a','bc','d','eeee','f']]", result->debug_string());
}

PARALLEL_TEST(VecStringFunctionsTest, splitConst1) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str_const = ConstColumn::create(BinaryColumn::create());
    auto delim_const = ConstColumn::create(BinaryColumn::create());
    str_const->append_datum("a,bc,d,eeee,f");
    delim_const->append_datum(",d,");
    columns.clear();
    columns.emplace_back(str_const);
    columns.emplace_back(delim_const);
    ctx->set_constant_columns(columns);
    ASSERT_TRUE(StringFunctions::split_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ColumnPtr result = StringFunctions::split(ctx.get(), columns).value();
    ASSERT_TRUE(StringFunctions::split_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_EQ("[['a,bc','eeee,f']]", result->debug_string());
}

PARALLEL_TEST(VecStringFunctionsTest, splitConst2) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto delim_const = ConstColumn::create(BinaryColumn::create());
    auto str_binary_column = ColumnTestHelper::build_column<Slice>({"a,b,c", "aa,bb,cc", "eeeeeeeeee", ","});

    delim_const->append_datum(",");
    columns.clear();
    columns.emplace_back(str_binary_column);
    columns.emplace_back(delim_const);
    ctx->set_constant_columns(columns);
    ASSERT_TRUE(StringFunctions::split_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ColumnPtr result = StringFunctions::split(ctx.get(), columns).value();
    ASSERT_EQ("[['a','b','c'], ['aa','bb','cc'], ['eeeeeeeeee'], ['','']]", result->debug_string());
    ASSERT_TRUE(StringFunctions::split_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

PARALLEL_TEST(VecStringFunctionsTest, splitChinese) {
    /// non-constant source and delimiter.
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;

        auto str = BinaryColumn::create();
        auto delim = BinaryColumn::create();
        auto null = NullColumn::create();

        str->append("1上海,北,京");
        delim->append(",");
        null->append(0);

        str->append("北京.南京.东京");
        delim->append("");
        null->append(0);

        str->append("北 京南京*东……京");
        delim->append("京");
        null->append(0);

        str->append("北京市北京区北京街道");
        delim->append("北京");
        null->append(0);

        columns.emplace_back(str);
        columns.emplace_back(delim);
        ColumnPtr result = StringFunctions::split(ctx.get(), columns).value();
        auto* col_array = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.get()));
        ASSERT_EQ(
                "[['1上海','北','京'], ['北','京','.','南','京','.','东','京'], ['北 ','南','*东……',''], "
                "['','市','区','街道']]",
                col_array->debug_string());
    }
    /// non-constant source and constant delimiter.
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        Columns columns;

        auto delim_const = ConstColumn::create(BinaryColumn::create());
        auto str_binary_column = ColumnTestHelper::build_column<Slice>({"a地 区b", "", "地sh北j 京 g", ","});

        delim_const->append_datum("");
        columns.clear();
        columns.emplace_back(str_binary_column);
        columns.emplace_back(delim_const);
        ctx->set_constant_columns(columns);
        ASSERT_TRUE(
                StringFunctions::split_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        ColumnPtr result = StringFunctions::split(ctx.get(), columns).value();
        ASSERT_TRUE(StringFunctions::split_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        ASSERT_EQ("[['a','地',' ','区','b'], [], ['地','s','h','北','j',' ','京',' ','g'], [',']]",
                  result->debug_string());
    }

    /// constant source and delimiter
    {
        using CaseType = std::tuple<std::string, std::string, std::string>;
        std::vector<CaseType> cases{
                {"测隔试隔试", "", "[['测','隔','试','隔','试']]"},
                {"测隔试隔试", "隔", "[['测','试','试']]"},
                {"测隔试隔试", "a", "[['测隔试隔试']]"},
                {"测abc隔试隔试", "", "[['测','a','b','c','隔','试','隔','试']]"},
                {"测abc隔试隔试", "隔", "[['测abc','试','试']]"},
                {"测abc隔试abc隔试", "a", "[['测','bc隔试','bc隔试']]"},
                {"a|b|c|d", "", "[['a','|','b','|','c','|','d']]"},
                {"a|b|c|d", "|", "[['a','b','c','d']]"},
                {"a|b|c|d", "隔", "[['a|b|c|d']]"},
        };

        for (const auto& [src, delimiter, expected_out] : cases) {
            std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
            Columns columns;

            auto src_const = ConstColumn::create(BinaryColumn::create());
            auto delim_const = ConstColumn::create(BinaryColumn::create());

            src_const->append_datum(Slice(src));
            delim_const->append_datum(Slice(delimiter));

            columns.clear();
            columns.emplace_back(src_const);
            columns.emplace_back(delim_const);

            ctx->set_constant_columns(columns);
            ASSERT_TRUE(StringFunctions::split_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                                .ok());
            ColumnPtr result = StringFunctions::split(ctx.get(), columns).value();
            ASSERT_TRUE(
                    StringFunctions::split_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

            ASSERT_EQ(expected_out, result->debug_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, str_to_map_v1) {
    // input array<string>
    int chunk_size = 7;
    auto array_str_null = ColumnHelper::create_column(TYPE_ARRAY_VARCHAR_DESC, true);
    // []
    // NULL
    // ['NULL']
    array_str_null->append_datum(Datum(DatumArray{}));
    array_str_null->append_datum(Datum());
    array_str_null->append_datum(Datum(DatumArray{Datum("NULL")}));
    array_str_null->append_datum(Datum(DatumArray{Datum("ab:b"), Datum("ab:b"), Datum("")}));
    array_str_null->append_datum(Datum(DatumArray{Datum("a:b"), Datum("a:b中囸"), Datum("道c:d过’")}));
    array_str_null->append_datum(Datum(DatumArray{Datum("a:c:b:d"), Datum(""), Datum("")}));
    array_str_null->append_datum(Datum(DatumArray{Datum("ab:b"), Datum("ab:b"), Datum("")}));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto string_column = ColumnTestHelper::build_nullable_column<Slice>({"a:b,c:d", "a:1,b:2"});

    auto array_str_notnull = ColumnTestHelper::build_array_column<Slice>(TYPE_ARRAY_VARCHAR_DESC, false,
                                                                         {{},
                                                                          {"中国:shang海"},
                                                                          {std::nullopt},
                                                                          {"ab:b", "ab:b", ""},
                                                                          {"a:b", "a:b中囸", "道c:d过’", "道c:d过"},
                                                                          {"a:c:b:d", "", ""},
                                                                          {"ab:b", "ab:b", ""}});

    ColumnPtr only_null = ColumnHelper::create_const_null_column(chunk_size);

    // delimiters

    auto map_delimiter_builder_nullable = ColumnBuilder<TYPE_VARCHAR>(chunk_size);
    map_delimiter_builder_nullable.append(":");
    map_delimiter_builder_nullable.append(":");
    map_delimiter_builder_nullable.append("ab");
    map_delimiter_builder_nullable.append(":");
    map_delimiter_builder_nullable.append(":b");
    map_delimiter_builder_nullable.append("");
    map_delimiter_builder_nullable.append_null();
    ColumnPtr map_delimiter_nullable = map_delimiter_builder_nullable.build_nullable_column();
    auto delimiter_column = ColumnTestHelper::build_nullable_column<Slice>({",", ","});

    auto map_delimiter_builder_notnull = ColumnBuilder<TYPE_VARCHAR>(chunk_size);
    map_delimiter_builder_notnull.append(":");
    map_delimiter_builder_notnull.append("国");
    map_delimiter_builder_notnull.append("ab");
    map_delimiter_builder_notnull.append(":");
    map_delimiter_builder_notnull.append(":b");
    map_delimiter_builder_notnull.append("");
    map_delimiter_builder_notnull.append("");
    ColumnPtr map_delimiter_notnull = map_delimiter_builder_notnull.build(false);

    auto empty_col = ColumnTestHelper::build_column<Slice>({""});
    auto delim_const_empty = ConstColumn::create(empty_col, chunk_size);

    auto ch_col = ColumnTestHelper::build_column<Slice>({"中"});
    auto delim_const_ch = ConstColumn::create(ch_col, chunk_size);

    auto const_col = ColumnTestHelper::build_column<Slice>({":"});
    auto delim_const = ConstColumn::create(const_col, chunk_size);

    {
        Columns columns{string_column, delimiter_column, map_delimiter_nullable};
        ctx->set_constant_columns(columns);
        auto res = StringFunctions::str_to_map(ctx.get(), columns).value();
        ASSERT_EQ(res->debug_string(), "[{'a':'b','c':'d'}, {'a':'1','b':'2'}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_null, only_null}).value();
        ASSERT_EQ(res->debug_string(), "CONST: NULL Size : 7");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_null, map_delimiter_nullable}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, NULL, {'NULL':NULL}, {'ab':'b','':NULL}, {'a':'中囸','道c:d过’':NULL}, "
                  "{'a':':c:b:d','':NULL}, NULL]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_null, map_delimiter_notnull}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, NULL, {'NULL':NULL}, {'ab':'b','':NULL}, {'a':'中囸','道c:d过’':NULL}, "
                  "{'a':':c:b:d','':NULL}, {'a':'b:b','':NULL}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_null, delim_const_empty}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, NULL, {'N':'ULL'}, {'a':'b:b','':NULL}, {'a':':b中囸','道':'c:d过’'}, "
                  "{'a':':c:b:d','':NULL}, {'a':'b:b','':NULL}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_null, delim_const_ch}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, NULL, {'NULL':NULL}, {'ab:b':NULL,'':NULL}, {'a:b':'囸','道c:d过’':NULL}, "
                  "{'a:c:b:d':NULL,'':NULL}, {'ab:b':NULL,'':NULL}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_null, delim_const}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, NULL, {'NULL':NULL}, {'ab':'b','':NULL}, {'a':'b中囸','道c':'d过’'}, "
                  "{'a':'c:b:d','':NULL}, {'ab':'b','':NULL}]");
    }
    ///
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_notnull, only_null}).value();
        ASSERT_EQ(res->debug_string(), "CONST: NULL Size : 7");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_notnull, map_delimiter_nullable}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, {'中国':'shang海'}, {'':NULL}, {'ab':'b','':NULL}, "
                  "{'a':'中囸','道c:d过’':NULL,'道c:d过':NULL}, {'a':':c:b:d','':NULL}, NULL]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_notnull, map_delimiter_notnull}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, {'中':':shang海'}, {'':NULL}, {'ab':'b','':NULL}, "
                  "{'a':'中囸','道c:d过’':NULL,'道c:d过':NULL}, {'a':':c:b:d','':NULL}, {'a':'b:b','':NULL}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_notnull, delim_const_empty}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, {'中':'国:shang海'}, {'':NULL}, {'a':'b:b','':NULL}, {'a':':b中囸','道':'c:d过'}, "
                  "{'a':':c:b:d','':NULL}, {'a':'b:b','':NULL}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_notnull, delim_const_ch}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, {'':'国:shang海'}, {'':NULL}, {'ab:b':NULL,'':NULL}, "
                  "{'a:b':'囸','道c:d过’':NULL,'道c:d过':NULL}, {'a:c:b:d':NULL,'':NULL}, {'ab:b':NULL,'':NULL}]");
    }
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {array_str_notnull, delim_const}).value();
        ASSERT_EQ(res->debug_string(),
                  "[{'':NULL}, {'中国':'shang海'}, {'':NULL}, {'ab':'b','':NULL}, {'a':'b中囸','道c':'d过'}, "
                  "{'a':'c:b:d','':NULL}, {'ab':'b','':NULL}]");
    }
    ///
    {
        auto res = StringFunctions::str_to_map_v1(nullptr, {only_null, only_null}).value();
        ASSERT_EQ(res->debug_string(), "CONST: NULL Size : 7");
    }
}

PARALLEL_TEST(VecStringFunctionsTest, splitPart) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto delim = BinaryColumn::create();
    auto field = Int32Column::create();

    // 0
    str->append("hello word");
    delim->append(" ");
    field->append(1);

    // 1
    str->append("hello word");
    delim->append(" ");
    field->append(2);

    // 2
    str->append("hello word");
    delim->append(" ");
    field->append(3);

    // 3
    str->append("hello word");
    delim->append("hello");
    field->append(1);

    // 4
    str->append("hello word");
    delim->append("hello");
    field->append(2);

    // 5
    str->append("abcdabda");
    delim->append("a");
    field->append(1);

    // 6
    str->append("abcdabda");
    delim->append("a");
    field->append(2);

    // 7
    str->append("abcdabda");
    delim->append("a");
    field->append(3);

    // 8
    str->append("abcdabda");
    delim->append("a");
    field->append(4);

    // 9
    str->append("2019年9月8日");
    delim->append("月");
    field->append(1);

    // 10
    str->append("abcdabda");
    delim->append("");
    field->append(1);

    // 11
    str->append("abc###123###234");
    delim->append("##");
    field->append(2);

    // 12
    str->append("abc###123###234");
    delim->append("##");
    field->append(3);

    // 13
    str->append("abcde");
    delim->append("");
    field->append(2);

    // 14
    str->append("abcde");
    delim->append("");
    field->append(10);

    // 15
    str->append("abcde");
    delim->append("abcdef");
    field->append(10);

    // 16
    str->append("abcde");
    delim->append("abcdef");
    field->append(2);

    // 17
    str->append("");
    delim->append("abcdef");
    field->append(2);

    // 18
    str->append("");
    delim->append("");
    field->append(2);

    // 19
    str->append("abcd");
    delim->append("");
    field->append(5);

    // 20
    str->append("2019年9月8日");
    delim->append("");
    field->append(4);

    // 21
    str->append("2019年9月8日");
    delim->append("");
    field->append(5);

    // 22
    str->append("2019年9月8日");
    delim->append("");
    field->append(6);

    // 23
    str->append("2019年9月8日");
    delim->append("");
    field->append(9);

    // 24
    str->append("2019年9月8日");
    delim->append("");
    field->append(10);

    // 25
    str->append("hello word");
    delim->append(" ");
    field->append(-1);

    // 26
    str->append("hello word");
    delim->append(" ");
    field->append(-2);

    // 27
    str->append("hello word");
    delim->append(" ");
    field->append(-3);

    // 28
    str->append("2019年9月8日");
    delim->append("月");
    field->append(-1);

    columns.emplace_back(str);
    columns.emplace_back(delim);
    columns.emplace_back(field);

    ColumnPtr result = StringFunctions::split_part(ctx.get(), columns).value();
    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    ASSERT_EQ("hello", v->get(0).get<Slice>().to_string());
    ASSERT_EQ("word", v->get(1).get<Slice>().to_string());
    ASSERT_TRUE(v->get(2).get<Slice>().empty());
    ASSERT_EQ("", v->get(3).get<Slice>().to_string());
    ASSERT_EQ(" word", v->get(4).get<Slice>().to_string());
    ASSERT_EQ("", v->get(5).get<Slice>().to_string());
    ASSERT_EQ("bcd", v->get(6).get<Slice>().to_string());
    ASSERT_EQ("bd", v->get(7).get<Slice>().to_string());
    ASSERT_EQ("", v->get(8).get<Slice>().to_string());
    ASSERT_EQ("2019年9", v->get(9).get<Slice>().to_string());
    ASSERT_EQ("a", v->get(10).get<Slice>().to_string());
    ASSERT_EQ("#123", v->get(11).get<Slice>().to_string());
    ASSERT_EQ("#234", v->get(12).get<Slice>().to_string());
    ASSERT_EQ("b", v->get(13).get<Slice>().to_string());
    ASSERT_TRUE(v->get(14).get<Slice>().empty());
    ASSERT_TRUE(v->get(15).get<Slice>().empty());
    ASSERT_TRUE(v->get(16).get<Slice>().empty());
    ASSERT_TRUE(v->get(17).get<Slice>().empty());
    ASSERT_TRUE(v->get(18).get<Slice>().empty());
    ASSERT_TRUE(v->get(19).get<Slice>().empty());
    ASSERT_EQ("9", v->get(20).get<Slice>().to_string());
    ASSERT_EQ("年", v->get(21).get<Slice>().to_string());
    ASSERT_EQ("9", v->get(22).get<Slice>().to_string());
    ASSERT_EQ("日", v->get(23).get<Slice>().to_string());
    ASSERT_TRUE(v->get(24).get<Slice>().empty());
    ASSERT_EQ("word", v->get(25).get<Slice>().to_string());
    ASSERT_EQ("hello", v->get(26).get<Slice>().to_string());
    ASSERT_TRUE(v->get(24).get<Slice>().empty());
    ASSERT_EQ("8日", v->get(28).get<Slice>().to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, leftTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto inx = Int32Column::create();
    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "TEST");
        inx->append(j);
    }

    columns.emplace_back(str);
    columns.emplace_back(inx);

    ColumnPtr result = StringFunctions::left(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int k = 0; k < 20; ++k) {
        std::string s = std::to_string(k) + "TEST";
        if (k < s.size()) {
            ASSERT_EQ(0, strncmp(s.c_str(), v->get_slice(k).to_string().c_str(), k));
        } else {
            ASSERT_EQ(s, v->get_slice(k).to_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, rightTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto str = BinaryColumn::create();
    auto inx = Int32Column::create();
    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "TEST");
        inx->append(j);
    }

    columns.emplace_back(str);
    columns.emplace_back(inx);

    ColumnPtr result = StringFunctions::right(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int k = 0; k < 20; ++k) {
        std::string s = std::to_string(k) + "TEST";
        if (k < s.size()) {
            ASSERT_EQ(0, strncmp(s.c_str() + s.size() - k, v->get_slice(k).to_string().c_str(), k));
        } else {
            ASSERT_EQ(s, v->get_slice(k).to_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, startsWithTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto prefix = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "TEST");
        prefix->append(std::to_string(j % 10) + "T");
    }

    columns.emplace_back(str);
    columns.emplace_back(prefix);

    ColumnPtr result = StringFunctions::starts_with(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int k = 0; k < 20; ++k) {
        if (k < 10) {
            ASSERT_TRUE(v->get_data()[k]);
        } else {
            ASSERT_FALSE(v->get_data()[k]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, startsWithNullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto prefix = BinaryColumn::create();
    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "TEST");
        if (j > 10) {
            prefix->append(std::to_string(j));
            null->append(false);
        } else {
            prefix->append(std::to_string(j));
            null->append(true);
        }
    }

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(prefix, null));

    ColumnPtr result = StringFunctions::starts_with(ctx.get(), columns).value();

    ASSERT_EQ(20, result->size());
    ASSERT_TRUE(result->is_nullable());
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int k = 0; k < 20; ++k) {
        if (k > 10) {
            ASSERT_TRUE(v->get_data()[k]);
        } else {
            ASSERT_TRUE(result->is_null(k));
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, endsWithNullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto suffix = BinaryColumn::create();
    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append("TEST" + std::to_string(j));
        if (j > 10) {
            suffix->append(std::to_string(j));
            null->append(false);
        } else {
            suffix->append(std::to_string(j));
            null->append(true);
        }
    }

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(suffix, null));

    ColumnPtr result = StringFunctions::ends_with(ctx.get(), columns).value();

    ASSERT_EQ(20, result->size());
    ASSERT_TRUE(result->is_nullable());
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int k = 0; k < 20; ++k) {
        if (k > 10) {
            ASSERT_TRUE(v->get_data()[k]);
        } else {
            ASSERT_TRUE(result->is_null(k));
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, appendTrailingCharIfAbsentTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"qwer", "qwe", ""});
    auto pad = ColumnTestHelper::build_column<Slice>({"r", "r", "r"});

    columns.emplace_back(str);
    columns.emplace_back(pad);

    ColumnPtr result = StringFunctions::append_trailing_char_if_absent(ctx.get(), columns).value();
    ASSERT_EQ(3, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
    ASSERT_EQ("qwer", v->get_slice(0).to_string());
    ASSERT_EQ("qwer", v->get_slice(1).to_string());
    ASSERT_EQ("", v->get_slice(2).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, appendTrailingCharIfAbsentNullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"qwer", "qwe"});
    auto pad = ColumnTestHelper::build_column<Slice>({"rw", "er"});

    columns.emplace_back(str);
    columns.emplace_back(pad);

    ColumnPtr result = StringFunctions::append_trailing_char_if_absent(ctx.get(), columns).value();
    ASSERT_EQ(2, result->size());

    ASSERT_TRUE(result->is_nullable());
    ASSERT_TRUE(result->is_null(0));
    ASSERT_TRUE(result->is_null(1));
}

PARALLEL_TEST(VecStringFunctionsTest, appendTrailingCharIfAbsentUTF8Test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"中国", "北京"});
    auto pad = ColumnTestHelper::build_column<Slice>({"a", "b"});

    columns.emplace_back(str);
    columns.emplace_back(pad);

    ColumnPtr result = StringFunctions::append_trailing_char_if_absent(ctx.get(), columns).value();
    ASSERT_EQ(2, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    ASSERT_EQ("中国a", v->get_slice(0).to_string());
    ASSERT_EQ("北京b", v->get_slice(1).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, appendTrailingCharIfAbsentUTF8NullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"中国", "北京"});
    auto pad = ColumnTestHelper::build_column<Slice>({"国", "京"});

    columns.emplace_back(str);
    columns.emplace_back(pad);

    ColumnPtr result = StringFunctions::append_trailing_char_if_absent(ctx.get(), columns).value();
    ASSERT_EQ(2, result->size());

    ASSERT_TRUE(result->is_nullable());
    ASSERT_TRUE(result->is_null(0));
    ASSERT_TRUE(result->is_null(1));
}

PARALLEL_TEST(VecStringFunctionsTest, lengthTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j));
    }

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::length(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int k = 0; k < 20; ++k) {
        if (k < 10) {
            ASSERT_EQ(1, v->get_data()[k]);
        } else {
            ASSERT_EQ(2, v->get_data()[k]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, lengthChineseTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append("中文" + std::to_string(j));
    }

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::length(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int k = 0; k < 20; ++k) {
        if (k < 10) {
            ASSERT_EQ(7, v->get_data()[k]);
        } else {
            ASSERT_EQ(8, v->get_data()[k]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, utf8LengthTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j));
    }

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::utf8_length(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int k = 0; k < 20; ++k) {
        if (k < 10) {
            ASSERT_EQ(1, v->get_data()[k]);
        } else {
            ASSERT_EQ(2, v->get_data()[k]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, utf8LengthChineseTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append("中文" + std::to_string(j));
    }

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::utf8_length(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int k = 0; k < 20; ++k) {
        if (k < 10) {
            ASSERT_EQ(3, v->get_data()[k]);
        } else {
            ASSERT_EQ(4, v->get_data()[k]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, LengthVectorisedTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // 1. Error handling: empty columns and nullptr column
    {
        Columns empty_cols;
        auto st = StringFunctions::length(ctx.get(), empty_cols);
        ASSERT_FALSE(st.ok());

        Columns null_cols{nullptr};
        st = StringFunctions::length(ctx.get(), null_cols);
        ASSERT_FALSE(st.ok());
    }

    // 2. Empty BinaryColumn (0 rows)
    {
        auto str = BinaryColumn::create();
        Columns cols{str};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(0, res->size());
        ASSERT_FALSE(res->is_nullable());
    }

    // 3. BinaryColumn with various lengths: empty string, single char, medium, long
    {
        std::vector<std::string> test_strings = {
                "", "a",           "bc", "def", "hello", "world123", std::string(100, 'x'), std::string(1024, 'y'),
                "", "final_string"};
        auto str = BinaryColumn::create();
        for (const auto& s : test_strings) {
            str->append(s);
        }
        Columns cols{str};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(test_strings.size(), res->size());
        ASSERT_FALSE(res->is_nullable());

        auto v = ColumnHelper::cast_to<TYPE_INT>(res);
        for (size_t i = 0; i < test_strings.size(); ++i) {
            ASSERT_EQ(static_cast<int32_t>(test_strings[i].size()), v->get_data()[i]);
        }
    }

    // 4. NullableColumn: mix of nulls and values
    {
        std::vector<std::string> test_strings = {"alpha", "", "bravo_charlie", "delta", "echo"};
        auto data = BinaryColumn::create();
        auto null_col = NullColumn::create();
        for (size_t i = 0; i < test_strings.size(); ++i) {
            data->append(test_strings[i]);
            null_col->append(i % 2 == 1); // rows 1, 3 are null
        }
        auto nullable = NullableColumn::create(data, null_col);
        Columns cols{nullable};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(test_strings.size(), res->size());
        ASSERT_TRUE(res->is_nullable());

        auto nullable_res = down_cast<const NullableColumn*>(res.get());
        auto v = ColumnHelper::cast_to<TYPE_INT>(nullable_res->data_column());
        for (size_t i = 0; i < test_strings.size(); ++i) {
            if (i % 2 == 1) {
                ASSERT_TRUE(nullable_res->is_null(i));
            } else {
                ASSERT_FALSE(nullable_res->is_null(i));
                ASSERT_EQ(static_cast<int32_t>(test_strings[i].size()), v->get_data()[i]);
            }
        }
    }

    // 5. NullableColumn: all nulls
    {
        auto data = BinaryColumn::create();
        auto null_col = NullColumn::create();
        for (int i = 0; i < 10; ++i) {
            data->append("");
            null_col->append(1);
        }
        auto nullable = NullableColumn::create(data, null_col);
        Columns cols{nullable};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(10, res->size());
        ASSERT_TRUE(res->is_nullable());
        for (int i = 0; i < 10; ++i) {
            ASSERT_TRUE(res->is_null(i));
        }
    }

    // 6. ConstColumn non-null
    {
        auto data = BinaryColumn::create();
        data->append("constant_string");
        auto const_col = ConstColumn::create(data, 7);
        Columns cols{const_col};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(7, res->size());
        ASSERT_TRUE(res->is_constant());
        auto const_res = down_cast<const ConstColumn*>(res.get());
        auto v = ColumnHelper::cast_to<TYPE_INT>(const_res->data_column());
        ASSERT_EQ(static_cast<int32_t>(std::string("constant_string").size()), v->get_data()[0]);
    }

    // 7. ConstColumn null
    {
        auto data = BinaryColumn::create();
        data->append("");
        auto null_col = NullColumn::create();
        null_col->append(1);
        auto nullable = NullableColumn::create(data, null_col);
        auto const_col = ConstColumn::create(nullable, 5);
        Columns cols{const_col};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(5, res->size());
        ASSERT_TRUE(res->is_constant());
        ASSERT_TRUE(res->is_null(0));
    }

    // 8. NullableColumn null column detachment: ensure null bitmap is not shared with input column
    // to prevent double-compaction and corruption under Chunk::filter()
    {
        auto data = BinaryColumn::create();
        data->append("apple");
        data->append("");
        data->append("banana");
        data->append("");
        data->append("cherry");

        auto null_col = NullColumn::create();
        null_col->append(0);
        null_col->append(1);
        null_col->append(0);
        null_col->append(1);
        null_col->append(0);

        auto nullable_input = NullableColumn::create(data, null_col);
        Columns cols{nullable_input};
        auto res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_TRUE(res->is_nullable());

        auto nullable_res = down_cast<const NullableColumn*>(res.get());
        ASSERT_NE(nullable_input->null_column().get(), nullable_res->null_column().get())
                << "Null column must be detached/cloned to prevent aliasing with input";

        // Place both into a chunk and filter to verify no double-compaction corruption
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(nullable_input, 0);
        chunk->append_column(res, 1);

        Filter filter = {1, 0, 1, 0, 1}; // Keep non-null rows (apple, banana, cherry)
        chunk->filter(filter);

        ASSERT_EQ(3, chunk->num_rows());
        auto col0 = chunk->get_column_by_slot_id(0);
        auto col1 = chunk->get_column_by_slot_id(1);

        EXPECT_FALSE(col0->is_null(0));
        EXPECT_FALSE(col0->is_null(1));
        EXPECT_FALSE(col0->is_null(2));

        EXPECT_FALSE(col1->is_null(0));
        EXPECT_FALSE(col1->is_null(1));
        EXPECT_FALSE(col1->is_null(2));

        auto v = ColumnHelper::cast_to<TYPE_INT>(down_cast<const NullableColumn*>(col1.get())->data_column());
        EXPECT_EQ(5, v->get_data()[0]);
        EXPECT_EQ(6, v->get_data()[1]);
        EXPECT_EQ(6, v->get_data()[2]);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, Utf8LengthAsciiFastPathTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // 1. Error handling: empty columns and nullptr column
    {
        Columns empty_cols;
        auto st = StringFunctions::utf8_length(ctx.get(), empty_cols);
        ASSERT_FALSE(st.ok());

        Columns null_cols{nullptr};
        st = StringFunctions::utf8_length(ctx.get(), null_cols);
        ASSERT_FALSE(st.ok());
    }

    // 2. Pure ASCII column: verify fast path output matches length() exactly
    {
        std::vector<std::string> ascii_strings = {
                "", "hello", "world", "StarRocks", "FastPath123!@#", std::string(256, 'a'), "testing ascii length"};
        auto str = BinaryColumn::create();
        for (const auto& s : ascii_strings) {
            str->append(s);
        }
        Columns cols{str};
        auto utf8_res = StringFunctions::utf8_length(ctx.get(), cols).value();
        auto byte_res = StringFunctions::length(ctx.get(), cols).value();
        ASSERT_EQ(ascii_strings.size(), utf8_res->size());
        ASSERT_FALSE(utf8_res->is_nullable());

        auto v_utf8 = ColumnHelper::cast_to<TYPE_INT>(utf8_res);
        auto v_byte = ColumnHelper::cast_to<TYPE_INT>(byte_res);
        for (size_t i = 0; i < ascii_strings.size(); ++i) {
            ASSERT_EQ(static_cast<int32_t>(ascii_strings[i].size()), v_utf8->get_data()[i]);
            ASSERT_EQ(v_byte->get_data()[i], v_utf8->get_data()[i]);
        }
    }

    // 3. Multi-byte UTF-8 column (Chinese, emoji, accented Cyrillic, 2/3/4 byte chars)
    {
        struct TestCase {
            std::string text;
            int32_t expected_char_count;
        };
        std::vector<TestCase> test_cases = {
                {"", 0},
                {"Привет", 6},             // Cyrillic (2-byte each, 12 bytes total)
                {"αβγδε", 5},              // Greek (2-byte each, 10 bytes total)
                {"你好世界", 4},           // Chinese (3-byte each, 12 bytes total)
                {"こんにちは", 5},         // Japanese (3-byte each, 15 bytes total)
                {"🚀🎉🦀💻", 4},   // Emojis (4-byte each, 16 bytes total)
                {"StarRocks 🚀 数据库", 15} // Mixed: 10 ascii + 1 emoji + 1 space + 3 cjk = 15
        };
        auto str = BinaryColumn::create();
        for (const auto& tc : test_cases) {
            str->append(tc.text);
        }
        Columns cols{str};
        auto res = StringFunctions::utf8_length(ctx.get(), cols).value();
        ASSERT_EQ(test_cases.size(), res->size());
        ASSERT_FALSE(res->is_nullable());

        auto v = ColumnHelper::cast_to<TYPE_INT>(res);
        for (size_t i = 0; i < test_cases.size(); ++i) {
            ASSERT_EQ(test_cases[i].expected_char_count, v->get_data()[i])
                    << "Failed for string: " << test_cases[i].text;
        }
    }

    // 4. NullableColumn with ASCII vs Multi-byte UTF-8
    {
        auto data = BinaryColumn::create();
        auto null_col = NullColumn::create();
        data->append("ascii");
        null_col->append(0);
        data->append("");
        null_col->append(1); // null
        data->append("StarRocks 🚀");
        null_col->append(0);
        data->append("");
        null_col->append(1); // null

        auto nullable = NullableColumn::create(data, null_col);
        Columns cols{nullable};
        auto res = StringFunctions::utf8_length(ctx.get(), cols).value();
        ASSERT_EQ(4, res->size());
        ASSERT_TRUE(res->is_nullable());

        auto nullable_res = down_cast<const NullableColumn*>(res.get());
        auto v = ColumnHelper::cast_to<TYPE_INT>(nullable_res->data_column());
        ASSERT_FALSE(nullable_res->is_null(0));
        ASSERT_EQ(5, v->get_data()[0]);

        ASSERT_TRUE(nullable_res->is_null(1));

        ASSERT_FALSE(nullable_res->is_null(2));
        ASSERT_EQ(11, v->get_data()[2]); // "StarRocks 🚀": 10 ascii + 1 emoji = 11

        ASSERT_TRUE(nullable_res->is_null(3));
    }

    // 5. ConstColumn ASCII and UTF-8
    {
        // Const ASCII
        auto data_ascii = BinaryColumn::create();
        data_ascii->append("ascii_const");
        auto const_ascii = ConstColumn::create(data_ascii, 6);
        Columns cols_ascii{const_ascii};
        auto res_ascii = StringFunctions::utf8_length(ctx.get(), cols_ascii).value();
        ASSERT_EQ(6, res_ascii->size());
        ASSERT_TRUE(res_ascii->is_constant());
        auto v_ascii = ColumnHelper::cast_to<TYPE_INT>(down_cast<const ConstColumn*>(res_ascii.get())->data_column());
        ASSERT_EQ(11, v_ascii->get_data()[0]);

        // Const UTF-8 multi-byte
        auto data_utf8 = BinaryColumn::create();
        data_utf8->append("你好世界");
        auto const_utf8 = ConstColumn::create(data_utf8, 4);
        Columns cols_utf8{const_utf8};
        auto res_utf8 = StringFunctions::utf8_length(ctx.get(), cols_utf8).value();
        ASSERT_EQ(4, res_utf8->size());
        ASSERT_TRUE(res_utf8->is_constant());
        auto v_utf8 = ColumnHelper::cast_to<TYPE_INT>(down_cast<const ConstColumn*>(res_utf8.get())->data_column());
        ASSERT_EQ(4, v_utf8->get_data()[0]);
    }

    // 6. Large buffer (> 4096 bytes) probing: all-ASCII, midpoint non-ASCII, tail non-ASCII, and interior non-ASCII
    {
        constexpr size_t kNumRows = 100;
        const std::string ascii_row(64, 'x');                          // 6400 bytes total (> 4096)
        const std::string utf8_row = std::string(60, 'x') + "é" + "🚀"; // 60 + 2 + 4 = 66 bytes, 62 chars

        for (size_t non_ascii_idx : {size_t(0), kNumRows / 2, kNumRows - 1, size_t(10), kNumRows}) {
            auto col = BinaryColumn::create();
            for (size_t i = 0; i < kNumRows; ++i) {
                col->append(i == non_ascii_idx ? utf8_row : ascii_row);
            }
            Columns cols{col};
            auto res = StringFunctions::utf8_length(ctx.get(), cols).value();
            ASSERT_EQ(kNumRows, res->size());
            auto v = ColumnHelper::cast_to<TYPE_INT>(res);
            for (size_t i = 0; i < kNumRows; ++i) {
                int32_t expected_len = (i == non_ascii_idx) ? 62 : 64;
                EXPECT_EQ(expected_len, v->get_data()[i]) << "Mismatch at row " << i << " for case " << non_ascii_idx;
            }
        }
    }

    // 7. All-null NullableColumn with large nonempty ASCII/UTF-8 payloads (e.g., ArrayElementExpr output):
    // must hit DealNullableColumnUnaryFunction's all-null short circuit before ASCII validation or offset subtraction.
    {
        constexpr size_t kNumRows = 100;
        const std::string large_ascii(64, 'a'); // 6400 bytes total (> 4096)
        const std::string large_utf8 = std::string(60, 'a') + "🚀";
        for (const std::string& payload : {large_ascii, large_utf8}) {
            auto data = BinaryColumn::create();
            auto null_col = NullColumn::create();
            for (size_t i = 0; i < kNumRows; ++i) {
                data->append(payload);
                null_col->append(1);
            }
            auto nullable = NullableColumn::create(data, null_col);
            Columns cols{nullable};

            auto utf8_res = StringFunctions::utf8_length(ctx.get(), cols).value();
            auto byte_res = StringFunctions::length(ctx.get(), cols).value();
            for (const auto& res : {utf8_res, byte_res}) {
                ASSERT_EQ(kNumRows, res->size());
                ASSERT_TRUE(res->is_nullable());
                auto nullable_res = down_cast<const NullableColumn*>(res.get());
                ASSERT_NE(nullable->null_column().get(), nullable_res->null_column().get());
                auto v = ColumnHelper::cast_to<TYPE_INT>(nullable_res->data_column());
                for (size_t i = 0; i < kNumRows; ++i) {
                    ASSERT_TRUE(nullable_res->is_null(i));
                    EXPECT_EQ(0, v->get_data()[i]);
                }
            }
        }
    }

    // 8. Const-null (only_null) columns with nonempty payload or generic const-null column
    {
        auto data = BinaryColumn::create();
        data->append(std::string(8192, 'z'));
        auto null_col = NullColumn::create();
        null_col->append(1);
        auto nullable = NullableColumn::create(data, null_col);
        auto const_null_with_payload = ConstColumn::create(nullable, 5);
        auto generic_const_null = ColumnHelper::create_const_null_column(5);

        for (const ColumnPtr& col : {ColumnPtr(const_null_with_payload), ColumnPtr(generic_const_null)}) {
            Columns cols{col};
            auto utf8_res = StringFunctions::utf8_length(ctx.get(), cols).value();
            auto byte_res = StringFunctions::length(ctx.get(), cols).value();
            for (const auto& res : {utf8_res, byte_res}) {
                ASSERT_EQ(5, res->size());
                ASSERT_TRUE(res->is_constant());
                ASSERT_TRUE(res->only_null());
                ASSERT_TRUE(res->is_null(0));
                EXPECT_EQ(col.get(), res.get());
            }
        }
    }

    // 9. Partially-null NullableColumn where null rows hold non-ASCII payloads and non-null rows are ASCII
    {
        auto data = BinaryColumn::create();
        auto null_col = NullColumn::create();
        data->append("hello");
        null_col->append(0);
        data->append("你好🚀");
        null_col->append(1);
        data->append("world!");
        null_col->append(0);

        auto nullable = NullableColumn::create(data, null_col);
        Columns cols{nullable};
        auto res = StringFunctions::utf8_length(ctx.get(), cols).value();
        ASSERT_EQ(3, res->size());
        ASSERT_TRUE(res->is_nullable());
        auto nullable_res = down_cast<const NullableColumn*>(res.get());
        auto v = ColumnHelper::cast_to<TYPE_INT>(nullable_res->data_column());
        ASSERT_FALSE(nullable_res->is_null(0));
        EXPECT_EQ(5, v->get_data()[0]);
        ASSERT_TRUE(nullable_res->is_null(1));
        ASSERT_FALSE(nullable_res->is_null(2));
        EXPECT_EQ(6, v->get_data()[2]);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, upperTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    std::unique_ptr<RuntimeState> runtime_state(new RuntimeState());
    ctx->set_runtime_state(runtime_state.get());

    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 20; ++j) {
        str->append("abcd" + std::to_string(j));
    }

    columns.emplace_back(str);

    ASSERT_TRUE(StringFunctions::upper_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ColumnPtr result = StringFunctions::upper(ctx.get(), columns).value();
    ASSERT_TRUE(StringFunctions::upper_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int k = 0; k < 20; ++k) {
        ASSERT_EQ("ABCD" + std::to_string(k), v->get_slice(k).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, caseToggleTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    std::unique_ptr<RuntimeState> runtime_state(new RuntimeState());
    ctx->set_runtime_state(runtime_state.get());
    Columns columns;
    auto src = BinaryColumn::create();
    src->append("");
    src->append("a");
    src->append("1");
    src->append("abcd_efg_higk_lmn_opq_rst_uvw_xyz");
    src->append("ABCD_EFG_HIGK_LMN_OPQ_RST_UVW_XYZ");
    src->append("AbCd_EfG_HiGk_LmN_oPq_RsT_UvW_xYz");
    std::string s;
    s.resize(255);
    for (int i = 0; i < 255; ++i) {
        s[i] = (char)i;
    }
    src->append(s);
    src->append("三aBcD十eFg年HiGk众生LmN牛马oPq六十年RsT诸uVw佛XyZ龙象");
    src->append(
            "φημὶγὰρἐγὼεἶναιτὸABCD_EFG_HIGK_LMNδίκαιονοὐκἄλλοτιOPQRST_"
            "UVWἢτὸτοῦκρείττονοςσυμφέρονXYZ");
    columns.emplace_back(src);

    ASSERT_TRUE(StringFunctions::upper_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    auto upper_dst = StringFunctions::upper(ctx.get(), columns).value();
    ASSERT_TRUE(StringFunctions::upper_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(StringFunctions::lower_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    auto lower_dst = StringFunctions::lower(ctx.get(), columns).value();
    ASSERT_TRUE(StringFunctions::lower_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    auto binary_upper_dst = down_cast<const BinaryColumn*>(upper_dst.get());
    auto binary_lower_dst = down_cast<const BinaryColumn*>(lower_dst.get());
    ASSERT_TRUE(binary_upper_dst != nullptr);
    ASSERT_TRUE(binary_lower_dst != nullptr);
    auto size = src->size();
    ASSERT_EQ(binary_upper_dst->size(), size);
    ASSERT_EQ(binary_lower_dst->size(), size);
    for (auto i = 0; i < size; ++i) {
        Slice origin = src->get_slice(i);
        Slice uc = binary_upper_dst->get_slice(i);
        Slice lc = binary_lower_dst->get_slice(i);
        std::string uc1 = origin.to_string();
        std::string lc1 = origin.to_string();
        std::transform(uc1.begin(), uc1.end(), uc1.begin(), [](char c) -> char { return std::toupper(c); });
        std::transform(lc1.begin(), lc1.end(), lc1.begin(), [](char c) -> char { return std::tolower(c); });
        ASSERT_EQ(uc.to_string(), uc1);
        ASSERT_EQ(lc.to_string(), lc1);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, asciiTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"qwer", "qwe", ""});

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::ascii(ctx.get(), columns).value();
    ASSERT_EQ(3, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    ASSERT_EQ(static_cast<int32_t>('q'), v->get_data()[0]);
    ASSERT_EQ(static_cast<int32_t>('q'), v->get_data()[1]);
    ASSERT_EQ(0, v->get_data()[2]);
}

PARALLEL_TEST(VecStringFunctionsTest, charTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<int32_t>({65, 66, 97, 98, 33, 126});

    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::get_char(ctx.get(), columns).value();
    ASSERT_EQ(6, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
    ASSERT_EQ("['A', 'B', 'a', 'b', '!', '~']", v->debug_string());
}

PARALLEL_TEST(VecStringFunctionsTest, inetAtonInvalidIPv4Test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    Columns columns;
    auto input_column = ColumnTestHelper::build_column<Slice>(
            {"999.999.999.999", "abc.def.ghi.jkl", "192.168.1.1.1", "192.168.1", ""});
    columns.emplace_back(input_column);

    auto result = StringFunctions::inet_aton(ctx.get(), columns).value();

    ASSERT_TRUE(result->is_null(0));
    ASSERT_TRUE(result->is_null(1));
    ASSERT_TRUE(result->is_null(2));
    ASSERT_TRUE(result->is_null(3));
    ASSERT_TRUE(result->is_null(4));
}

PARALLEL_TEST(VecStringFunctionsTest, inetAtonValidIPv4Test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    Columns columns;
    auto input_column = ColumnTestHelper::build_column<Slice>({"192.168.1.1", "0.0.0.0", "255.255.255.255"});
    columns.emplace_back(input_column);

    auto result = StringFunctions::inet_aton(ctx.get(), columns).value();

    auto res_column = ColumnHelper::cast_to<TYPE_BIGINT>(result);
    ASSERT_EQ(3232235777, res_column->get_data()[0]);
    ASSERT_EQ(0, res_column->get_data()[1]);
    ASSERT_EQ(4294967295, res_column->get_data()[2]);
}

PARALLEL_TEST(VecStringFunctionsTest, instrTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto sub = BinaryColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append("abcd" + std::to_string(j));
        sub->append(std::to_string(j));
    }

    columns.emplace_back(str);
    columns.emplace_back(sub);

    ColumnPtr result = StringFunctions::instr(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int j = 0; j < 20; ++j) {
        ASSERT_EQ(5, v->get_data()[j]);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, instrChineseTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto sub = BinaryColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append("中文字符" + std::to_string(j));
        sub->append(std::to_string(j));
    }

    columns.emplace_back(str);
    columns.emplace_back(sub);

    ColumnPtr result = StringFunctions::instr(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int j = 0; j < 20; ++j) {
        ASSERT_EQ(5, v->get_data()[j]);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, locateNullTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto sub = BinaryColumn::create();
    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append("abcd" + std::to_string(j));
        sub->append(std::to_string(j));
        null->append(j % 2);
    }

    columns.emplace_back(NullableColumn::create(sub, null));
    columns.emplace_back(str);

    ColumnPtr result = StringFunctions::locate(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());
    ASSERT_TRUE(result->is_nullable());

    auto v = ColumnHelper::cast_to<TYPE_INT>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int j = 0; j < 20; ++j) {
        if (j % 2) {
            ASSERT_TRUE(result->is_null(j));
        } else {
            ASSERT_EQ(5, v->get_data()[j]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, locatePosTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto sub = BinaryColumn::create();
    auto pos = Int32Column::create();

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "abcd" + std::to_string(j));
        sub->append(std::to_string(j));
        pos->append(4);
    }

    columns.emplace_back(sub);
    columns.emplace_back(str);
    columns.emplace_back(pos);

    ColumnPtr result = StringFunctions::locate_pos(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int j = 0; j < 20; ++j) {
        if (j < 10) {
            ASSERT_EQ(6, v->get_data()[j]);
        } else {
            ASSERT_EQ(7, v->get_data()[j]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, locatePosChineseTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto sub = BinaryColumn::create();
    auto pos = Int32Column::create();

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "中文字符" + std::to_string(j));
        sub->append(std::to_string(j));
        pos->append(4);
    }

    columns.emplace_back(sub);
    columns.emplace_back(str);
    columns.emplace_back(pos);

    ColumnPtr result = StringFunctions::locate_pos(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    for (int j = 0; j < 20; ++j) {
        if (j < 10) {
            ASSERT_EQ(6, v->get_data()[j]);
        } else {
            ASSERT_EQ(7, v->get_data()[j]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, concatWsTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto step = BinaryColumn::create();
    auto str1 = BinaryColumn::create();
    auto str2 = BinaryColumn::create();
    auto str3 = BinaryColumn::create();

    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        step->append("|");
        str1->append("a");
        str2->append(std::to_string(j));
        str3->append("b");
        null->append(j % 2);
    }

    columns.emplace_back(step);
    columns.emplace_back(str1);
    columns.emplace_back(str2);
    columns.emplace_back(NullableColumn::create(str3, null));

    ColumnPtr result = StringFunctions::concat_ws(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < 20; ++j) {
        if (j % 2) {
            ASSERT_EQ("a|" + std::to_string(j), v->get_slice(j).to_string());
        } else {
            ASSERT_EQ("a|" + std::to_string(j) + "|b", v->get_slice(j).to_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, concatWs1Test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;

    auto step = BinaryColumn::create();
    auto str1 = BinaryColumn::create();
    auto str2 = BinaryColumn::create();
    auto str3 = BinaryColumn::create();

    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        step->append("-----");
        str1->append("a");
        str2->append(std::to_string(j));
        str3->append("b");
        null->append(j % 2);
    }

    columns.emplace_back(step);
    columns.emplace_back(str1);
    columns.emplace_back(str2);
    columns.emplace_back(NullableColumn::create(str3, null));

    ColumnPtr result = StringFunctions::concat_ws(ctx.get(), columns).value();
    ASSERT_EQ(20, result->size());
    ASSERT_FALSE(result->is_nullable());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < 20; ++j) {
        if (j % 2) {
            ASSERT_EQ("a-----" + std::to_string(j), v->get_slice(j).to_string());
        } else {
            ASSERT_EQ("a-----" + std::to_string(j) + "-----b", v->get_slice(j).to_string());
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, findInSetTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"b", "bc", "bc", "abc,", "", "", "abc", "bc", "bc"});
    auto strlist = ColumnTestHelper::build_column<Slice>(
            {"a,b,c", "ab,cd,bc", "abc,bcd,efg", "abc,bcd,efg", "abc", ",abc", "abc", "abc", "abc"});

    columns.emplace_back(str);
    columns.emplace_back(strlist);

    ColumnPtr result = StringFunctions::find_in_set(ctx.get(), columns).value();
    ASSERT_EQ(9, result->size());

    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    ASSERT_EQ(2, v->get_data()[0]);
    ASSERT_EQ(3, v->get_data()[1]);
    ASSERT_EQ(0, v->get_data()[2]);
    ASSERT_EQ(0, v->get_data()[3]);
    ASSERT_EQ(0, v->get_data()[4]);
    ASSERT_EQ(1, v->get_data()[5]);
    ASSERT_EQ(1, v->get_data()[6]);
    ASSERT_EQ(0, v->get_data()[7]);
    ASSERT_EQ(0, v->get_data()[8]);
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractNullablePattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto null = NullColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitdecCisiondlist"};
    int indexs[] = {1, 2, 1, 2};

    std::string res[] = {"", "drrry", "", "td"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append(i < 2 ? "([[:lower:]]+)C([[:lower:]]+)" : "(i)(.*?)(e)");
        null->append(i % 2 == 0);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(pattern, null));
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract(context, columns).value();

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        if (i % 2 == 0) {
            ASSERT_TRUE(result->is_null(i));
        } else {
            ASSERT_FALSE(result->is_null(i));
        }

        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractOnlyNullPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    ColumnPtr pattern = ColumnHelper::create_const_null_column(1);
    auto index = Int64Column::create();

    int length = 4;

    for (int i = 0; i < length; ++i) {
        str->append("test" + std::to_string(i));
        index->append(1);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract(context, columns).value();
    for (int i = 0; i < length; ++i) {
        ASSERT_TRUE(result->is_null(i));
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractConstPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("([[:lower:]]+)C([[:lower:]]+)", 1);
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitdecCisiondlist"};
    int indexs[] = {1, 2, 1, 2};

    std::string res[] = {"b", "drrry", "hitdeci", "isiondlist"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtract) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCDdrrryE", "hitdecisiondlist", "hitdecisiondlist"};
    std::string ptns[] = {"([[:lower:]]+)C([[:lower:]]+)", "([[:lower:]]+)CD([[:lower:]]+)", "(i)(.*?)(e)",
                          "(i)(.*?)(s)"};
    int indexs[] = {1, 2, 1, 2};

    std::string res[] = {"b", "drrry", "i", "tdeci"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append(ptns[i]);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpReplaceNullablePattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto null = NullColumn::create();
    auto replace = BinaryColumn::create();

    std::string strs[] = {"a b c", "a sdfwe b c"};
    std::string replaces[] = {"-", "<\\1>"};

    std::string res[] = {"a-b-c", "a< >sdfwe< >b< >c"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    pattern->append("( )");
    pattern->append("dsdfsf");
    null->append(0);
    null->append(1);

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(pattern, null));
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_replace(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    ASSERT_EQ(res[0], v->get_slice(0).to_string());
    ASSERT_TRUE(result->is_null(1));

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpReplaceOnlyNullPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    ColumnPtr pattern = ColumnHelper::create_const_null_column(1);
    auto replace = BinaryColumn::create();

    std::string strs[] = {"a b c", "a sdfwe b c"};
    std::string replaces[] = {"-", "<\\1>"};

    std::string res[] = {"a-b-c", "a< >sdfwe< >b< >c"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_replace(context, columns).value();

    ASSERT_TRUE(result->is_null(0));
    ASSERT_TRUE(result->is_null(1));

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpReplaceConstPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto ptn = ColumnHelper::create_const_column<TYPE_VARCHAR>("( )", 1);
    auto replace = BinaryColumn::create();

    std::string strs[] = {"a b c", "a sdfwe b c"};
    std::string replaces[] = {"-", "<\\1>"};

    std::string res[] = {"a-b-c", "a< >sdfwe< >b< >c"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(ptn);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_replace(context, columns).value();
    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    // Test Binary input data
    {
        FunctionContext::FunctionStateScope scope =
                FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL;
        std::unique_ptr<FunctionContext> ctx0(FunctionContext::create_test_context());
        int binary_size = 10;
        std::unique_ptr<char[]> binary_datas = std::make_unique<char[]>(binary_size);
        memset(binary_datas.get(), 0xff, binary_size);

        auto par0 = BinaryColumn::create();
        auto par1 = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(binary_datas.get(), binary_size), 1);

        ctx0->set_constant_columns({par0, par1});

        ASSERT_ERROR(StringFunctions::regexp_replace_prepare(ctx0.get(), scope));
        ASSERT_OK(StringFunctions::regexp_close(ctx0.get(), scope));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpReplace) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto ptn = BinaryColumn::create();
    auto replace = BinaryColumn::create();

    std::string strs[] = {"a b c", "a b c"};
    std::string ptns[] = {" ", "(b)"};
    std::string replaces[] = {"-", "<\\1>"};

    std::string res[] = {"a-b-c", "a <b> c"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        ptn->append(ptns[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(ptn);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_replace(context, columns).value();
    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpReplaceWithEmptyPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto ptn = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 1);
    auto replace = BinaryColumn::create();

    std::string strs[] = {"yyyy-mm-dd", "yyyy-mm-dd"};
    std::string replaces[] = {"CHINA", "CHINA"};

    std::string res[] = {"CHINAyCHINAyCHINAyCHINAyCHINA-CHINAmCHINAmCHINA-CHINAdCHINAdCHINA",
                         "CHINAyCHINAyCHINAyCHINAyCHINA-CHINAmCHINAmCHINA-CHINAdCHINAdCHINA"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(ptn);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_replace(context, columns).value();
    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replaceNullablePattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto null = NullColumn::create();
    auto replace = BinaryColumn::create();

    const std::string strs[] = {"a u z", "a sdfwe b c", "a equals c"};
    const std::string replaces[] = {"Ü", " ", ""};

    const std::string res[] = {"a Ü z", "a sdfwe b c", "ac"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    pattern->append("u");
    pattern->append("dsdfsf");
    pattern->append(" equals ");
    null->append(0);
    null->append(1);
    null->append(0);

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(pattern, null));
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();
    const auto v =
            ColumnHelper::cast_to<TYPE_VARCHAR>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    EXPECT_EQ(res[0], v->get_slice(0).to_string());
    EXPECT_TRUE(result->is_null(1));
    EXPECT_EQ(res[2], v->get_slice(2).to_string());

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replaceOnlyNullPattern1) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    ColumnPtr pattern = ColumnHelper::create_const_null_column(1);
    auto replace = BinaryColumn::create();

    const std::string strs[] = {"a b c", "a sdfwe b c"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(strs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        EXPECT_TRUE(result->is_null(i));
    }

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// Test replace when input is only_null column.
PARALLEL_TEST(VecStringFunctionsTest, replaceOnlyNullPattern2) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    ColumnPtr str = ColumnHelper::create_const_null_column(2);
    ColumnPtr pattern = ColumnHelper::create_const_null_column(1);
    ColumnPtr replace = ColumnHelper::create_const_null_column(1);

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();

    EXPECT_EQ(result->size(), 2);
    EXPECT_TRUE(result->only_null());
    EXPECT_TRUE(result->is_constant());

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// Test replace when input is not only_null column but pattern/replace is only_null
PARALLEL_TEST(VecStringFunctionsTest, replaceOnlyNullPattern2) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = ColumnHelper::create_const_column<TYPE_VARCHAR>("a b c", 2);
    ColumnPtr pattern = ColumnHelper::create_const_null_column(1);
    ColumnPtr replace = ColumnHelper::create_const_null_column(1);

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();

    EXPECT_EQ(result->size(), 2);
    EXPECT_TRUE(result->only_null());
    EXPECT_TRUE(result->is_constant());

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replaceConstPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto ptn = ColumnHelper::create_const_column<TYPE_VARCHAR>(" ", 1);
    auto replace = BinaryColumn::create();

    const std::string strs[] = {"a b c", "a sdfwe b c"};
    const std::string replaces[] = {"-", "< > "};

    const std::string res[] = {"a-b-c", "a< > sdfwe< > b< > c"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(ptn);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();
    const auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// Test replace when input is const column and pattern/replace is not const column
PARALLEL_TEST(VecStringFunctionsTest, replaceConstColumn1) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = ColumnHelper::create_const_column<TYPE_VARCHAR>("a b c", 2);
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>(" ", 1);
    auto replace = BinaryColumn::create();
    const std::string replaces[] = {"-", "+"};
    for (int i = 0; i < sizeof(replaces) / sizeof(replaces[0]); ++i) {
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();
    ASSERT_TRUE(!result->is_constant());
    ASSERT_EQ(result->size(), 2);

    const std::string res[] = {"a-b-c", "a+b+c"};
    const auto vv = ColumnHelper::as_column<BinaryColumn>(result);
    for (int i = 0; i < vv->size(); i++) {
        ASSERT_EQ(res[i], vv->get_slice(i).to_string());
    }

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// Test replace when input/pattern/replace are all const columns
PARALLEL_TEST(VecStringFunctionsTest, replaceConstColumn2) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = ColumnHelper::create_const_column<TYPE_VARCHAR>("a b c", 2);
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>(" ", 1);
    auto replace = ColumnHelper::create_const_column<TYPE_VARCHAR>("+", 1);

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();
    ASSERT_TRUE(result->is_constant());
    ASSERT_EQ(result->size(), 2);
    const auto v = ColumnHelper::as_column<ConstColumn>(result);
    const auto vv = ColumnHelper::as_column<BinaryColumn>(v->data_column());
    ASSERT_EQ("a+b+c", vv->get_slice(0).to_string());

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replace) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto ptn = BinaryColumn::create();
    auto replace = BinaryColumn::create();

    const std::string strs[] = {"a b c", "a . c", "a b c", "abc?", "xyz"};
    const std::string ptns[] = {" ", ".", "^a", "abc?", "z$"};
    const std::string replaces[] = {"-", "*\\*", " ", "xyz", " "};

    const std::string res[] = {"a-b-c", "a *\\* c", "a b c", "xyz", "xyz"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        ptn->append(ptns[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(ptn);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();
    const auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replaceWithEmptyPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto ptn = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 1);
    auto replace = BinaryColumn::create();

    const std::string strs[] = {"yyyy-mm-dd", "*starrocks."};
    const std::string replaces[] = {"CHINA", "CHINA"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        replace->append(replaces[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(ptn);
    columns.emplace_back(replace);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    const auto result = StringFunctions::replace(context, columns).value();
    // The result must not share the input column, which belongs to the input chunk.
    ASSERT_NE(str.get(), result.get());
    const auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(strs[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(StringFunctions::replace_close(context,
                                               FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

// An empty constant pattern leaves the string as it is, but a NULL replacement still makes the row NULL.
PARALLEL_TEST(VecStringFunctionsTest, replaceWithEmptyPatternAndNullReplacement) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    auto str = BinaryColumn::create();
    str->append("abc");
    str->append("abc");
    auto repl_data = BinaryColumn::create();
    repl_data->append("");
    repl_data->append("x");
    auto repl_null = NullColumn::create();
    repl_null->append(1);
    repl_null->append(0);

    Columns columns{str, ColumnHelper::create_const_column<TYPE_VARCHAR>("", 2),
                    NullableColumn::create(repl_data, repl_null)};
    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    const auto result = StringFunctions::replace(context, columns).value();
    ASSERT_EQ(2, result->size());
    EXPECT_TRUE(result->is_null(0));
    EXPECT_FALSE(result->is_null(1));
    EXPECT_EQ("abc", ColumnHelper::get_data_column(result.get())->get(1).get_slice().to_string());
    ASSERT_TRUE(StringFunctions::replace_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

// An empty constant pattern with a constant NULL replacement makes every row NULL.
PARALLEL_TEST(VecStringFunctionsTest, replaceWithEmptyPatternAndConstNullReplacement) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    auto str = BinaryColumn::create();
    str->append("abc");
    str->append("def");

    Columns columns{str, ColumnHelper::create_const_column<TYPE_VARCHAR>("", 2),
                    ColumnHelper::create_const_null_column(2)};
    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::replace_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    const auto result = StringFunctions::replace(context, columns).value();
    ASSERT_EQ(2, result->size());
    EXPECT_TRUE(result->only_null());
    ASSERT_TRUE(StringFunctions::replace_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

PARALLEL_TEST(VecStringFunctionsTest, moneyFormatDouble) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    double moneys[] = {1234.456, 1234.45, 1234.4, 1234.454};
    std::string results[] = {"1,234.46", "1,234.45", "1,234.40", "1,234.45"};

    Columns columns;
    auto money = DoubleColumn::create();

    for (double i : moneys) money->append(i);

    columns.emplace_back(money);
    ColumnPtr result = StringFunctions::money_format_double(ctx.get(), columns).value();
    auto v = ColumnHelper::as_raw_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(moneys) / sizeof(moneys[0]); ++i) ASSERT_EQ(results[i], v->get_slice(i).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, moneyFormatBigInt) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    int64_t moneys[] = {123456, -123456, 9223372036854775807};
    std::string results[] = {"123,456.00", "-123,456.00", "9,223,372,036,854,775,807.00"};

    Columns columns;
    auto money = Int64Column::create();

    for (long i : moneys) money->append(i);

    columns.emplace_back(money);
    ColumnPtr result = StringFunctions::money_format_bigint(ctx.get(), columns).value();
    auto v = ColumnHelper::as_raw_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(moneys) / sizeof(moneys[0]); ++i) ASSERT_EQ(results[i], v->get_slice(i).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, moneyFormatLargeInt) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    std::string str[] = {"170141183460469231731617303715884105727", "170141183460469231731687303715884105727",
                         "170141183460469231731687303715884105723"};
    __int128 moneys[sizeof(str) / sizeof(str[0])];
    for (int i = 0; i < sizeof(str) / sizeof(str[0]); ++i) {
        std::stringstream ss;
        ss << str[i];
        ss >> moneys[i];
    }
    std::string results[] = {"170,141,183,460,469,231,731,617,303,715,884,105,727.00",
                             "170,141,183,460,469,231,731,687,303,715,884,105,727.00",
                             "170,141,183,460,469,231,731,687,303,715,884,105,723.00"};

    Columns columns;
    auto money = Int128Column::create();

    for (__int128 i : moneys) {
        money->append(i);
    }

    columns.emplace_back(money);
    ColumnPtr result = StringFunctions::money_format_largeint(ctx.get(), columns).value();
    auto v = ColumnHelper::as_raw_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(moneys) / sizeof(moneys[0]); ++i) ASSERT_EQ(results[i], v->get_slice(i).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, moneyFormatDecimalV2Value) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    std::string str[] = {"3333333333.2222222222", "-740740740.71604938271975308642"};
    DecimalV2Value moneys[sizeof(str) / sizeof(str[0])];
    for (int i = 0; i < sizeof(str) / sizeof(str[0]); ++i) {
        moneys[i] = DecimalV2Value(str[i]);
    }
    std::string results[] = {"3,333,333,333.22", "-740,740,740.72"};

    Columns columns;
    auto money = DecimalColumn::create();

    for (auto i : moneys) {
        money->append(i);
    }

    columns.emplace_back(money);
    ColumnPtr result = StringFunctions::money_format_decimalv2val(ctx.get(), columns).value();
    auto v = ColumnHelper::as_raw_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(moneys) / sizeof(moneys[0]); ++i) ASSERT_EQ(results[i], v->get_slice(i).to_string());
}

PARALLEL_TEST(VecStringFunctionsTest, parseUrlNullable) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto data = BinaryColumn::create();
    auto null = NullColumn::create();

    std::string strs[] = {"http://cccccc:password@hostname/dsfsf?vdv=value#xcvxv",
                          "http://werwrw:sdf@sdfsceesvdsdvs/ccvwfewf?cvx=value#sdfs",
                          "http://vdvsv:df23@hostname/path?cvxvv=value#dsfs"};

    for (auto& i : strs) {
        str->append(i);
    }

    data->append("PATH");
    data->append("HOST");
    data->append("PROTOCOL");
    null->append(0);
    null->append(0);
    null->append(1);

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(data, null));

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::parse_url_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::parse_url(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    ASSERT_EQ("/dsfsf", v->get_slice(0).to_string());
    ASSERT_EQ("sdfsceesvdsdvs", v->get_slice(1).to_string());
    ASSERT_TRUE(result->is_null(2));

    ASSERT_TRUE(StringFunctions::parse_url_close(context,
                                                 FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, parseUrlOnlyNull) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    ColumnPtr part = ColumnHelper::create_const_null_column(1);

    std::string strs[] = {"http://cccccc:password@hostname/dsfsf?vdv=value#xcvxv",
                          "http://werwrw:sdf@hostname/path?cvx=value#sdfs",
                          "http://vdvsv:df23@hostname/path?cvxvv=value#dsfs"};

    for (auto& i : strs) {
        str->append(i);
    }

    columns.emplace_back(str);
    columns.emplace_back(part);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::parse_url_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::parse_url(context, columns).value();

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_TRUE(result->is_null(i));
    }

    ASSERT_TRUE(StringFunctions::parse_url_close(context,
                                                 FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, parseUrlForConst) {
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto part = ColumnHelper::create_const_column<TYPE_VARCHAR>("AUTHORITY", 1);

        std::string strs[] = {"http://username:password@hostname/path?arg=value#anchor",
                              "http://starrockssss:apache/csdwwww?arg=value#anchor",
                              "http://wobushinidehao:kjkljq/wfefefe?arg=value#anchor"};

        std::string res[] = {"username:password@hostname", "starrockssss:apache", "wobushinidehao:kjkljq"};

        for (auto& i : strs) {
            str->append(i);
        }

        columns.emplace_back(str);
        columns.emplace_back(part);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::parse_url_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

        auto result = StringFunctions::parse_url(context, columns).value();
        auto v = ColumnHelper::as_column<BinaryColumn>(result);

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], v->get_slice(i).to_string());
        }

        ASSERT_TRUE(StringFunctions::parse_url_close(
                            context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }

    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto part = ColumnHelper::create_const_column<TYPE_VARCHAR>("PATH", 1);

        std::string strs[] = {"http://useraadfname:password@hostname/path?arg=value#anchor",
                              "http://starrockssxxxss:apache/csdwwww?arg=value#anchor",
                              "http://wobushxinidehao:kjksljq/wfefefe?arg=value#anchor"};

        std::string res[] = {"/path", "/csdwwww", "/wfefefe"};

        for (auto& i : strs) {
            str->append(i);
        }

        columns.emplace_back(str);
        columns.emplace_back(part);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::parse_url_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

        auto result = StringFunctions::parse_url(context, columns).value();
        auto v = ColumnHelper::as_column<BinaryColumn>(result);

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], v->get_slice(i).to_string());
        }

        ASSERT_TRUE(StringFunctions::parse_url_close(
                            context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, parseUrl) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto part = BinaryColumn::create();

    std::string strs[] = {"http://username:password@hostname/path?arg=value#anchor"};

    std::string parts[] = {"AUTHORITY", "FILE", "HOST", "PATH", "QUERY", "REF", "USERINFO", "PROTOCOL"};

    std::string res[] = {"username:password@hostname",
                         "/path?arg=value",
                         "hostname",
                         "/path",
                         "arg=value",
                         "anchor",
                         "username:password",
                         "http"};

    for (auto& i : parts) {
        str->append(strs[0]);
        part->append(i);
    }

    columns.emplace_back(str);
    columns.emplace_back(part);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::parse_url_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::parse_url(context, columns).value();
    auto v = ColumnHelper::as_column<BinaryColumn>(result);

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], v->get_slice(i).to_string());
    }

    ASSERT_TRUE(StringFunctions::parse_url_close(context,
                                                 FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, hex_intTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto ints = Int64Column::create();

    int64_t values[] = {21, 16, 256, 514};
    std::string strs[] = {"15", "10", "100", "202"};

    for (long value : values) {
        ints->append(value);
    }

    columns.emplace_back(ints);

    ColumnPtr result = StringFunctions::hex_int(ctx.get(), columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < sizeof(values) / sizeof(values[0]); ++j) {
        ASSERT_EQ(strs[j], v->get_slice(j).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, hex_stringTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto ints = BinaryColumn::create();

    std::string values[] = {"21", "16", "256", "514"};
    std::string strs[] = {"3231", "3136", "323536", "353134"};

    for (auto& value : values) {
        ints->append(value);
    }

    columns.emplace_back(ints);

    ColumnPtr result = StringFunctions::hex_string(ctx.get(), columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < sizeof(values) / sizeof(values[0]); ++j) {
        ASSERT_EQ(strs[j], v->get_slice(j).to_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, unhexTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    Columns columns;
    auto ints = BinaryColumn::create();

    std::string strs[] = {"21", "16", "256", "514"};
    std::string values[] = {"3231", "3136", "323536", "353134"};

    for (auto& value : values) {
        ints->append(value);
    }

    columns.emplace_back(ints);

    ColumnPtr result = StringFunctions::unhex(ctx.get(), columns).value();
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int j = 0; j < sizeof(values) / sizeof(values[0]); ++j) {
        ASSERT_EQ(strs[j], v->get_slice(j).to_string());
    }
}

static void test_left_and_right_not_const(
        std::vector<std::tuple<std::string, int, std::string, std::string>> const& cases) {
    // left_not_const and right_not_const
    std::unique_ptr<FunctionContext> context(FunctionContext::create_test_context());
    Columns columns;
    auto str_col = BinaryColumn::create();
    auto len_col = Int32Column::create();
    for (auto& c : cases) {
        auto s = std::get<0>(c);
        auto len = std::get<1>(c);
        str_col->append(Slice(s));
        len_col->append(len);
    }
    columns.emplace_back(str_col);
    columns.emplace_back(len_col);
    ColumnPtr left_result = StringFunctions::left(context.get(), columns).value();
    ColumnPtr right_result = StringFunctions::right(context.get(), columns).value();
    auto* binary_left_result = down_cast<const BinaryColumn*>(left_result.get());
    auto* binary_right_result = down_cast<const BinaryColumn*>(right_result.get());
    ASSERT_TRUE(binary_left_result != nullptr);
    ASSERT_TRUE(binary_right_result != nullptr);
    const auto size = cases.size();
    ASSERT_TRUE(binary_right_result != nullptr);
    ASSERT_EQ(binary_left_result->size(), size);
    ASSERT_EQ(binary_right_result->size(), size);
    auto state = std::make_unique<SubstrState>();
    for (auto i = 0; i < size; ++i) {
        auto left_expect = std::get<2>(cases[i]);
        auto right_expect = std::get<3>(cases[i]);
        auto left_actual = binary_left_result->get_slice(i).to_string();
        auto right_actual = binary_right_result->get_slice(i).to_string();
        ASSERT_EQ(left_actual, left_expect);
        ASSERT_EQ(right_actual, right_expect);
    }

    // left_const and right_const
    for (auto i = 0; i < size; ++i) {
        auto [s, len, left_expect, right_expect] = cases[i];
        str_col->resize(0);
        len_col->resize(0);
        str_col->append(Slice(s));
        len_col->append(len);
        columns.resize(0);
        columns.emplace_back(str_col);
        columns.emplace_back(ConstColumn::create(len_col, 1));

        auto substr_state = std::make_unique<SubstrState>();
        context->set_function_state(FunctionContext::FRAGMENT_LOCAL, substr_state.get());
        substr_state->is_const = true;
        substr_state->pos = 1;
        substr_state->len = len;
        left_result = StringFunctions::left(context.get(), columns).value();
        substr_state->pos = -len;
        right_result = StringFunctions::right(context.get(), columns).value();
        binary_left_result = down_cast<const BinaryColumn*>(left_result.get());
        binary_right_result = down_cast<const BinaryColumn*>(right_result.get());
        ASSERT_TRUE(binary_left_result != nullptr);
        ASSERT_TRUE(binary_right_result != nullptr);
        ASSERT_EQ(binary_left_result->size(), 1);
        ASSERT_EQ(binary_right_result->size(), 1);
        ASSERT_EQ(binary_left_result->get_slice(0).to_string(), left_expect);
        ASSERT_EQ(binary_right_result->get_slice(0).to_string(), right_expect);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, leftAndRightNotConstASCIITest) {
    std::vector<std::tuple<std::string, int, std::string, std::string>> cases{
            {"", 0, "", ""},
            {"", 1, "", ""},
            {"", -1, "", ""},
            {"", INT_MAX, "", ""},
            {"", INT_MIN, "", ""},
            {"a", 0, "", ""},
            {"a", 1, "a", "a"},
            {"a", 10, "a", "a"},
            {"a", INT_MAX, "a", "a"},
            {"a", -1, "", ""},
            {"a", INT_MIN, "", ""},
            {"All fingers are thumbs", 0, "", ""},
            {"All fingers are thumbs", 1, "A", "s"},
            {"All fingers are thumbs", 10, "All finger", "are thumbs"},
            {"All fingers are thumbs", 22, "All fingers are thumbs", "All fingers are thumbs"},
            {"All fingers are thumbs", 23, "All fingers are thumbs", "All fingers are thumbs"},
            {"All fingers are thumbs", 100, "All fingers are thumbs", "All fingers are thumbs"},
            {"All fingers are thumbs", INT_MAX, "All fingers are thumbs", "All fingers are thumbs"},
            {"All fingers are thumbs", -1, "", ""},
            {"All fingers are thumbs", -7, "", ""},
            {"All fingers are thumbs", INT_MIN, "", ""},
    };
    test_left_and_right_not_const(cases);
}
PARALLEL_TEST(VecStringFunctionsTest, leftAndRightNotConstUtf8Test) {
    std::vector<std::tuple<std::string, int, std::string, std::string>> cases{
            {"", 0, "", ""},
            {"", 1, "", ""},
            {"", -1, "", ""},
            {"", INT_MAX, "", ""},
            {"", INT_MIN, "", ""},
            {"a", 0, "", ""},
            {"a", 1, "a", "a"},
            {"a", 10, "a", "a"},
            {"a", INT_MAX, "a", "a"},
            {"a", -1, "", ""},
            {"a", INT_MIN, "", ""},
            {"三十年众生牛马，六十年诸佛龙象", 0, "", ""},
            {"三十年众生牛马，六十年诸佛龙象", 1, "三", "象"},
            {"三十年众生牛马，六十年诸佛龙象", 2, "三十", "龙象"},
            {"三十年众生牛马，六十年诸佛龙象", 7, "三十年众生牛马", "六十年诸佛龙象"},
            {"三十年众生牛马，六十年诸佛龙象", 16, "三十年众生牛马，六十年诸佛龙象", "三十年众生牛马，六十年诸佛龙象"},
            {"三十年众生牛马，六十年诸佛龙象", 20, "三十年众生牛马，六十年诸佛龙象", "三十年众生牛马，六十年诸佛龙象"},
            {"三十年众生牛马，六十年诸佛龙象", INT_MAX, "三十年众生牛马，六十年诸佛龙象",
             "三十年众生牛马，六十年诸佛龙象"},
            {"三十年众生牛马，六十年诸佛龙象", -1, "", ""},
            {"三十年众生牛马，六十年诸佛龙象", INT_MIN, "", ""},
            {"a三b十c年d众e生f牛g马", 0, "", ""},
            {"a三b十c年d众e生f牛g马", 1, "a", "马"},
            {"a三b十c年d众e生f牛g马", 7, "a三b十c年d", "众e生f牛g马"},
            {"a三b十c年d众e生f牛g马", 14, "a三b十c年d众e生f牛g马", "a三b十c年d众e生f牛g马"},
            {"a三b十c年d众e生f牛g马", 100, "a三b十c年d众e生f牛g马", "a三b十c年d众e生f牛g马"},
            {"a三b十c年d众e生f牛g马", -1, "", ""},
            {"a三b十c年d众e生f牛g马", -111, "", ""},
            {"a三b十c年d众e生f牛g马", INT_MAX, "a三b十c年d众e生f牛g马", "a三b十c年d众e生f牛g马"},
    };
    test_left_and_right_not_const(cases);
}

static void test_left_and_right_const(
        const ColumnPtr& str_col,
        std::vector<std::tuple<int, std::vector<std::string>, std::vector<std::string>>> const& cases) {
    for (auto& c : cases) {
        auto [len, left_expect, right_expect] = c;
        Columns columns;
        auto len_col = ColumnTestHelper::build_column<int32_t>({len});
        columns.emplace_back(str_col);
        columns.emplace_back(ConstColumn::create(len_col, 1));
        auto substr_state = std::make_unique<SubstrState>();
        std::unique_ptr<FunctionContext> context(FunctionContext::create_test_context());
        context->set_function_state(FunctionContext::FRAGMENT_LOCAL, substr_state.get());
        substr_state->is_const = true;
        substr_state->pos = 1;
        substr_state->len = len;
        auto left_result = StringFunctions::left(context.get(), columns).value();
        auto right_result = StringFunctions::right(context.get(), columns).value();
        auto binary_left_result = down_cast<const BinaryColumn*>(left_result.get());
        auto binary_right_result = down_cast<const BinaryColumn*>(right_result.get());
        ASSERT_TRUE(binary_left_result != nullptr);
        ASSERT_TRUE(binary_right_result != nullptr);
        const auto size = str_col->size();
        ASSERT_EQ(binary_left_result->size(), size);
        ASSERT_EQ(binary_right_result->size(), size);
        for (auto i = 0; i < size; ++i) {
            ASSERT_EQ(binary_left_result->get_slice(i).to_string(), left_expect[i]);
            ASSERT_EQ(binary_right_result->get_slice(i).to_string(), right_expect[i]);
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, leftAndRightConstASCIITest) {
    auto str_col = ColumnTestHelper::build_column<Slice>({"", "a", "ABCDEFG_HIJKLMN"});

    std::vector<std::tuple<int, std::vector<std::string>, std::vector<std::string>>> cases = {
            {0, {"", "", ""}, {"", "", ""}},
            {1, {"", "a", "A"}, {"", "a", "N"}},
            {2, {"", "a", "AB"}, {"", "a", "MN"}},
            {15, {"", "a", "ABCDEFG_HIJKLMN"}, {"", "a", "ABCDEFG_HIJKLMN"}},
            {16, {"", "a", "ABCDEFG_HIJKLMN"}, {"", "a", "ABCDEFG_HIJKLMN"}},
            {INT_MAX, {"", "a", "ABCDEFG_HIJKLMN"}, {"", "a", "ABCDEFG_HIJKLMN"}},
            {-1, {"", "", ""}, {"", "", ""}},
            {-11, {"", "", ""}, {"", "", ""}},
            {-111, {"", "", ""}, {"", "", ""}},
            {INT_MIN, {"", "", ""}, {"", "", ""}},
    };
    test_left_and_right_const(str_col, cases);
}

PARALLEL_TEST(VecStringFunctionsTest, leftAndRightConstUtf8Test) {
    auto str_col =
            ColumnTestHelper::build_column<Slice>({"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"});

    std::vector<std::tuple<int, std::vector<std::string>, std::vector<std::string>>> cases = {
            {0, {"", "", "", ""}, {"", "", "", ""}},
            {1, {"", "a", "三", "a"}, {"", "a", "象", "马"}},
            {2, {"", "a", "三十", "a三"}, {"", "a", "龙象", "g马"}},
            {14,
             {"", "a", "三十年众生牛马，六十年诸佛龙", "a三b十c年d众e生f牛g马"},
             {"", "a", "十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"}},
            {15,
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"},
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"}},
            {16,
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"},
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"}},
            {100,
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"},
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"}},
            {INT_MAX,
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"},
             {"", "a", "三十年众生牛马，六十年诸佛龙象", "a三b十c年d众e生f牛g马"}},
            {-1, {"", "", "", ""}, {"", "", "", ""}},
            {-11, {"", "", "", ""}, {"", "", "", ""}},
            {-111, {"", "", "", ""}, {"", "", "", ""}},
            {INT_MIN, {"", "", "", ""}, {"", "", "", ""}},
    };
    test_left_and_right_const(str_col, cases);
}

static void test_substr_not_const(std::vector<std::tuple<std::string, int, int, std::string>>& cases) {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::shuffle(cases.begin(), cases.end(), gen);
    std::unique_ptr<FunctionContext> context(FunctionContext::create_test_context());
    auto str_col = BinaryColumn::create();
    auto off_col = Int32Column::create();
    auto len_col = Int32Column::create();
    for (auto& c : cases) {
        str_col->append(Slice(std::get<0>(c)));
        off_col->append(std::get<1>(c));
        len_col->append(std::get<2>(c));
    }
    Columns columns{str_col, off_col, len_col};
    auto result = StringFunctions::substring(context.get(), columns).value();
    auto* binary_result = down_cast<const BinaryColumn*>(result.get());
    const auto size = cases.size();
    ASSERT_TRUE(binary_result != nullptr);
    ASSERT_EQ(binary_result->size(), size);
    for (auto i = 0; i < size; ++i) {
        ASSERT_EQ(binary_result->get_slice(i).to_string(), std::get<3>(cases[i]));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, substrNotConstASCIITest) {
    ColumnPtr str_col = BinaryColumn::create();
    std::string ascii_1_9 = "123456789";
    std::vector<std::tuple<std::string, int, int, std::string>> cases = {
            {"", 0, 1, ""},
            {"", 1, 1, ""},
            {"", -1, 1, ""},
            {"", 1, -1, ""},
            {"", INT_MAX, INT_MIN, ""},
            {"", INT_MIN, INT_MAX, ""},
            {"", INT_MAX, INT_MAX, ""},
            {"", INT_MIN, INT_MIN, ""},
            {"a", 0, 1, ""},
            {"a", 1, 1, "a"},
            {"a", 1, 2, "a"},
            {"a", 1, INT_MAX, "a"},
            {"a", 1, INT_MIN, ""},
            {"a", -1, 0, ""},
            {"a", -1, 1, "a"},
            {"a", -1, 2, "a"},
            {"a", -1, -1, ""},
            {"a", -1, INT_MIN, ""},
            {"a", -1, INT_MAX, "a"},
            {ascii_1_9, -1, INT_MIN, ""},
            {ascii_1_9, -1, -1, ""},
            {ascii_1_9, -1, 0, ""},
            {ascii_1_9, -1, 1, "9"},
            {ascii_1_9, -1, INT_MAX, "9"},
            {ascii_1_9, 0, INT_MIN, ""},
            {ascii_1_9, 0, -1, ""},
            {ascii_1_9, 0, 0, ""},
            {ascii_1_9, 0, 1, ""},
            {ascii_1_9, 0, INT_MAX, ""},
            {ascii_1_9, 1, INT_MIN, ""},
            {ascii_1_9, 1, -1, ""},
            {ascii_1_9, 1, 0, ""},
            {ascii_1_9, 1, 1, "1"},
            {ascii_1_9, 1, INT_MAX, ascii_1_9},
            {ascii_1_9, 5, 1, "5"},
            {ascii_1_9, 5, 5, "56789"},
            {ascii_1_9, 5, 6, "56789"},
            {ascii_1_9, 5, INT_MAX, "56789"},
            {ascii_1_9, -4, 1, "6"},
            {ascii_1_9, -4, 3, "678"},
            {ascii_1_9, -4, 4, "6789"},
            {ascii_1_9, -4, 5, "6789"},
            {ascii_1_9, -4, INT_MAX, "6789"},
            {ascii_1_9, -4, INT_MAX, "6789"},
            {ascii_1_9, -9, INT_MIN, ""},
            {ascii_1_9, -9, -1, ""},
            {ascii_1_9, -9, 0, ""},
            {ascii_1_9, -9, 1, "1"},
            {ascii_1_9, -9, 9, ascii_1_9},
            {ascii_1_9, -9, INT_MAX, ascii_1_9},
            {ascii_1_9, -10, INT_MIN, ""},
            {ascii_1_9, -10, -1, ""},
            {ascii_1_9, -10, 0, ""},
            {ascii_1_9, -10, 1, ""},
            {ascii_1_9, -10, 9, ""},
            {ascii_1_9, -10, INT_MAX, ""},
            {ascii_1_9, 9, INT_MIN, ""},
            {ascii_1_9, 9, -1, ""},
            {ascii_1_9, 9, 0, ""},
            {ascii_1_9, 9, 1, "9"},
            {ascii_1_9, 9, 9, "9"},
            {ascii_1_9, 9, INT_MAX, "9"},
            {ascii_1_9, 10, INT_MIN, ""},
            {ascii_1_9, 10, -1, ""},
            {ascii_1_9, 10, 0, ""},
            {ascii_1_9, 10, 1, ""},
            {ascii_1_9, 10, 9, ""},
            {ascii_1_9, 10, INT_MAX, ""},
    };
    test_substr_not_const(cases);
}

PARALLEL_TEST(VecStringFunctionsTest, substrNotConstUtf8Test) {
    ColumnPtr str_col = BinaryColumn::create();
    std::string zh_1_9 = "壹贰叁肆伍陆柒捌玖";
    std::vector<std::tuple<std::string, int, int, std::string>> cases = {
            {"", 0, 1, ""},
            {"", 1, 1, ""},
            {"", -1, 1, ""},
            {"", 1, -1, ""},
            {"", INT_MAX, INT_MIN, ""},
            {"", INT_MIN, INT_MAX, ""},
            {"", INT_MAX, INT_MAX, ""},
            {"", INT_MIN, INT_MIN, ""},
            {"a", 0, 1, ""},
            {"a", 1, 1, "a"},
            {"a", 1, 2, "a"},
            {"a", 1, INT_MAX, "a"},
            {"a", 1, INT_MIN, ""},
            {"a", -1, 0, ""},
            {"a", -1, 1, "a"},
            {"a", -1, 2, "a"},
            {"a", -1, -1, ""},
            {"a", -1, INT_MIN, ""},
            {"a", -1, INT_MAX, "a"},
            {zh_1_9, -1, INT_MIN, ""},
            {zh_1_9, -1, -1, ""},
            {zh_1_9, -1, 0, ""},
            {zh_1_9, -1, 1, "玖"},
            {zh_1_9, -1, INT_MAX, "玖"},
            {zh_1_9, 0, INT_MIN, ""},
            {zh_1_9, 0, -1, ""},
            {zh_1_9, 0, 0, ""},
            {zh_1_9, 0, 1, ""},
            {zh_1_9, 0, INT_MAX, ""},
            {zh_1_9, 1, INT_MIN, ""},
            {zh_1_9, 1, -1, ""},
            {zh_1_9, 1, 0, ""},
            {zh_1_9, 1, 1, "壹"},
            {zh_1_9, 1, INT_MAX, zh_1_9},
            {zh_1_9, 5, 1, "伍"},
            {zh_1_9, 5, 5, "伍陆柒捌玖"},
            {zh_1_9, 5, 6, "伍陆柒捌玖"},
            {zh_1_9, 5, INT_MAX, "伍陆柒捌玖"},
            {zh_1_9, -4, 1, "陆"},
            {zh_1_9, -4, 3, "陆柒捌"},
            {zh_1_9, -4, 4, "陆柒捌玖"},
            {zh_1_9, -4, 5, "陆柒捌玖"},
            {zh_1_9, -4, INT_MAX, "陆柒捌玖"},
            {zh_1_9, -4, INT_MAX, "陆柒捌玖"},
            {zh_1_9, -9, INT_MIN, ""},
            {zh_1_9, -9, -1, ""},
            {zh_1_9, -9, 0, ""},
            {zh_1_9, -9, 1, "壹"},
            {zh_1_9, -9, 9, zh_1_9},
            {zh_1_9, -9, INT_MAX, zh_1_9},
            {zh_1_9, -10, INT_MIN, ""},
            {zh_1_9, -10, -1, ""},
            {zh_1_9, -10, 0, ""},
            {zh_1_9, -10, 1, ""},
            {zh_1_9, -10, 9, ""},
            {zh_1_9, -10, INT_MAX, ""},
            {zh_1_9, 9, INT_MIN, ""},
            {zh_1_9, 9, -1, ""},
            {zh_1_9, 9, 0, ""},
            {zh_1_9, 9, 1, "玖"},
            {zh_1_9, 9, 9, "玖"},
            {zh_1_9, 9, INT_MAX, "玖"},
            {zh_1_9, 10, INT_MIN, ""},
            {zh_1_9, 10, -1, ""},
            {zh_1_9, 10, 0, ""},
            {zh_1_9, 10, 1, ""},
            {zh_1_9, 10, 9, ""},
            {zh_1_9, 10, INT_MAX, ""},
    };
    test_substr_not_const(cases);
}

PARALLEL_TEST(VecStringFunctionsTest, strcmpTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto lhs = ColumnTestHelper::build_column<Slice>({"", "", "text2", "text1", "text1", "text2"});
    auto rhs = ColumnTestHelper::build_column<Slice>({"", "text1", "", "text1", "text2", "text1"});

    columns.emplace_back(lhs);
    columns.emplace_back(rhs);

    ColumnPtr result = StringFunctions::strcmp(ctx.get(), columns).value();
    auto v = ColumnHelper::cast_to<TYPE_INT>(result);

    ASSERT_EQ(6, result->size());
    ASSERT_EQ(0, v->get_data()[0]);
    ASSERT_EQ(-1, v->get_data()[1]);
    ASSERT_EQ(1, v->get_data()[2]);
    ASSERT_EQ(0, v->get_data()[3]);
    ASSERT_EQ(-1, v->get_data()[4]);
    ASSERT_EQ(1, v->get_data()[5]);
}

PARALLEL_TEST(VecStringFunctionsTest, strposTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto haystack = BinaryColumn::create();
    auto needle = BinaryColumn::create();

    std::vector<std::string> haystacks = {"abc", "abcabc", "", "hello", "hello world", "hello", ""};
    std::vector<std::string> needles = {"b", "abc", "something", "world", "", "xyz", "anything"};

    std::vector<int64_t> expected = {2, 1, 0, 0, 1, 0, 0};

    for (size_t i = 0; i < haystacks.size(); ++i) {
        haystack->append(haystacks[i]);
        needle->append(needles[i]);
    }

    columns.emplace_back(haystack);
    columns.emplace_back(needle);

    ColumnPtr result = StringFunctions::strpos(ctx.get(), columns).value();
    ASSERT_EQ(haystacks.size(), result->size());

    auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);

    for (size_t i = 0; i < haystacks.size(); ++i) {
        ASSERT_EQ(expected[i], v->get_data()[i]) << "Failed for input: " << haystacks[i] << ", " << needles[i];
    }
}

PARALLEL_TEST(VecStringFunctionsTest, strposInstanceIntMinTest) {
    // std::abs(INT32_MIN) is undefined and returns INT32_MIN again, so the old
    // `int abs_instance = std::abs(instance_value)` stayed negative, passed the
    // `abs_instance <= positions.size()` bounds check, and then indexed
    // positions[positions.size() - abs_instance] -- a size_t subtraction that ADDS 2^31.
    // With 4-byte elements that reads 2^33 bytes past the vector.
    //
    // The boundary either side of the occurrence count is asserted too: a fix that merely
    // stops the crash but shifts the comparison by one would still pass on INT32_MIN alone.
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    Columns columns;
    auto haystack = BinaryColumn::create();
    auto needle = BinaryColumn::create();
    auto instance = Int32Column::create();

    // "aaa" contains "a" at 1, 2 and 3.
    std::vector<int32_t> instances = {std::numeric_limits<int32_t>::min(), -4, -3, -1, 1, 3,
                                      std::numeric_limits<int32_t>::max()};
    std::vector<int64_t> expected = {0, 0, 1, 3, 1, 3, 0};

    for (int32_t inst : instances) {
        haystack->append("aaa");
        needle->append("a");
        instance->append(inst);
    }
    columns.emplace_back(haystack);
    columns.emplace_back(needle);
    columns.emplace_back(instance);

    ColumnPtr result = StringFunctions::strpos_instance(ctx.get(), columns).value();
    ASSERT_EQ(instances.size(), result->size());
    auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
    for (size_t i = 0; i < instances.size(); ++i) {
        ASSERT_EQ(expected[i], v->get_data()[i]) << "Failed for instance " << instances[i];
    }
}

PARALLEL_TEST(VecStringFunctionsTest, strposInstanceTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // Test positive instance
    {
        Columns columns;
        auto haystack = BinaryColumn::create();
        auto needle = BinaryColumn::create();
        auto instance = Int32Column::create();

        std::vector<std::string> haystacks = {"abcabc", "abcabc", "hello hello world", "hello hello world"};
        std::vector<std::string> needles = {"abc", "abc", "hello", "hello"};
        std::vector<int32_t> instances = {1, 2, 1, 2};

        std::vector<int64_t> expected = {1, 4, 1, 7};

        for (size_t i = 0; i < haystacks.size(); ++i) {
            haystack->append(haystacks[i]);
            needle->append(needles[i]);
            instance->append(instances[i]);
        }

        columns.emplace_back(haystack);
        columns.emplace_back(needle);
        columns.emplace_back(instance);

        ColumnPtr result = StringFunctions::strpos_instance(ctx.get(), columns).value();
        ASSERT_EQ(haystacks.size(), result->size());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);

        for (size_t i = 0; i < haystacks.size(); ++i) {
            ASSERT_EQ(expected[i], v->get_data()[i])
                    << "Failed for input: " << haystacks[i] << ", " << needles[i] << ", " << instances[i];
        }
    }

    // Test negative instance (search from end)
    {
        Columns columns;
        auto haystack = BinaryColumn::create();
        auto needle = BinaryColumn::create();
        auto instance = Int32Column::create();

        std::vector<std::string> haystacks = {"abcabc", "abcabc", "hello hello world"};
        std::vector<std::string> needles = {"abc", "abc", "hello"};
        std::vector<int32_t> instances = {-1, -2, -1};

        std::vector<int64_t> expected = {4, 1, 7};

        for (size_t i = 0; i < haystacks.size(); ++i) {
            haystack->append(haystacks[i]);
            needle->append(needles[i]);
            instance->append(instances[i]);
        }

        columns.emplace_back(haystack);
        columns.emplace_back(needle);
        columns.emplace_back(instance);

        ColumnPtr result = StringFunctions::strpos_instance(ctx.get(), columns).value();
        ASSERT_EQ(haystacks.size(), result->size());

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);

        for (size_t i = 0; i < haystacks.size(); ++i) {
            ASSERT_EQ(expected[i], v->get_data()[i])
                    << "Failed for input: " << haystacks[i] << ", " << needles[i] << ", " << instances[i];
        }
    }

    // Test NULL values
    {
        Columns columns;
        auto haystack = BinaryColumn::create();
        auto needle = BinaryColumn::create();
        auto instance = Int32Column::create();
        auto nulls = NullColumn::create();

        haystack->append("test");
        needle->append("e");
        instance->append(1);
        nulls->append(0);

        haystack->append("test");
        needle->append("e");
        instance->append(1);
        nulls->append(1);

        auto haystack_nullable = NullableColumn::create(haystack, NullColumn::static_pointer_cast(nulls->clone()));
        auto needle_nullable = NullableColumn::create(needle->clone(), NullColumn::static_pointer_cast(nulls->clone()));
        auto instance_nullable =
                NullableColumn::create(instance->clone(), NullColumn::static_pointer_cast(nulls->clone()));

        columns.emplace_back(haystack_nullable);
        columns.emplace_back(needle_nullable);
        columns.emplace_back(instance_nullable);

        ColumnPtr result = StringFunctions::strpos_instance(ctx.get(), columns).value();
        ASSERT_EQ(2, result->size());
        ASSERT_TRUE(result->is_nullable());

        auto nullable_result = down_cast<const NullableColumn*>(result.get());
        ASSERT_FALSE(nullable_result->is_null(0));
        ASSERT_TRUE(nullable_result->is_null(1));

        auto v = ColumnHelper::cast_to<TYPE_BIGINT>(nullable_result->data_column());
        ASSERT_EQ(2, v->get_data()[0]);
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllPatternZero) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrCryE", "hitCdeciCsionCdlist", "hitCdecCisiCondlCist", "12342356"};
    std::string res[] = {"['bCd']", "['bCdrr']", "['hitCdeci','sionCdlist']", "['hitCdec','isiCondl']", "[]"};
    int indexs[] = {0, 0, 0, 0, 0};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append("([[:lower:]]+)C([[:lower:]]+)");
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

// Every match after the first must still see the text before it, or `^` and `\b` match in the middle of the input.
PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllKeepsContext) {
    struct Case {
        std::string str;
        std::string pattern;
        std::string expected;
    };
    std::vector<Case> cases = {{"abc", "^.", "['a']"},
                               {"abc", "\\A.", "['a']"},
                               {"abc de", "\\b.", "['a',' ','d']"},
                               {"ab\ncd", "(?m)^.", "['a','c']"},
                               {"abc", "^", "['']"},
                               {"bab", "a*", "['','a','','']"}};
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto index = Int64Column::create();
    for (const auto& c : cases) {
        str->append(c.str);
        pattern->append(c.pattern);
        index->append(0);
    }
    Columns columns{str, pattern, index};
    ctx->set_constant_columns(columns);

    ASSERT_OK(StringFunctions::regexp_extract_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    auto result = StringFunctions::regexp_extract_all(ctx.get(), columns).value();
    ASSERT_OK(StringFunctions::regexp_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    for (size_t i = 0; i < cases.size(); ++i) {
        EXPECT_EQ(cases[i].expected, result->debug_item(i)) << cases[i].pattern;
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllConstPatternZero) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("([[:lower:]]+)C([[:lower:]]+)", 1);
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitdecCisiondlist"};
    int indexs[] = {0, 0, 0, 1};

    std::string res[] = {"['bCd']", "['bCdrrry']", "['hitdeciCsiondlist']", "['hitdec']"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllConstZero) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("([[:lower:]]+)C([[:lower:]]+)", 5);
    auto index = ColumnHelper::create_const_column<TYPE_BIGINT>(0, 5);

    std::string strs[] = {"AbCdE", "AbCdrrCryE", "hitCdeciCsionCdlist", "hitCdecCisiCondlCist", "12342356"};
    std::string res[] = {"['bCd']", "['bCdrr']", "['hitCdeci','sionCdlist']", "['hitCdec','isiCondl']", "[]"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllNullableGroupPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto null = NullColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitCdecCisiCondlCist"};
    int indexs[] = {1, 2, 1, 0};

    std::string res[] = {"NULL", "['drrry']", "NULL", "['hitCdec','isiCondl']"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append("([[:lower:]]+)C([[:lower:]]+)");
        null->append(i % 2 == 0);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(NullableColumn::create(index, null));

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrCryE", "hitCdeciCsionCdlist", "hitCdecCisiCondlCist", "12342356"};
    std::string res[] = {"['b']", "['b']", "['hit','sion']", "['hit','isi']", "[]"};
    int indexs[] = {1, 1, 1, 1, 1};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append("([[:lower:]]+)C([[:lower:]]+)");
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllNullablePattern1) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitdecCisiondlist"};
    int indexs[] = {1, 2, 1, 2};

    std::string res[] = {"['b']", "['drrry']", "['hitdeci']", "['isiondlist']"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append("([[:lower:]]+)C([[:lower:]]+)");
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    auto result = StringFunctions::regexp_extract_all(context, columns).value();
    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllNullablePattern2) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();
    auto null = NullColumn::create();
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitdecCisioedlise"};
    int indexs[] = {1, 2, 1, 2};

    std::string res[] = {"NULL", "['drrry']", "NULL", "['td','sio','s']"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        pattern->append(i < 2 ? "([[:lower:]]+)C([[:lower:]]+)" : "(i)(.*?)(e)");
        null->append(i % 2 == 0);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(NullableColumn::create(pattern, null));
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllOnlyNullPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    ColumnPtr pattern = ColumnHelper::create_const_null_column(1);
    auto index = Int64Column::create();

    int length = 4;

    for (int i = 0; i < length; ++i) {
        str->append("test" + std::to_string(i));
        index->append(1);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();
    for (int i = 0; i < length; ++i) {
        ASSERT_TRUE(result->is_null(i));
    }

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllConstPattern) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("([[:lower:]]+)C([[:lower:]]+)", 1);
    auto index = Int64Column::create();

    std::string strs[] = {"AbCdE", "AbCdrrryE", "hitdeciCsiondlist", "hitdecCisiondlist"};
    int indexs[] = {1, 2, 1, 2};

    std::string res[] = {"['b']", "['drrry']", "['hitdeci']", "['isiondlist']"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
        index->append(indexs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpExtractAllConst) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("([[:lower:]]+)C([[:lower:]]+)", 5);
    auto index = ColumnHelper::create_const_column<TYPE_BIGINT>(2, 5);

    std::string strs[] = {"AbCdE", "AbCdrrCryE", "hitCdeciCsionCdlist", "hitCdecCisiCondlCist", "12342356"};
    std::string res[] = {"['d']", "['drr']", "['deci','dlist']", "['dec','ondl']", "[]"};

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        str->append(strs[i]);
    }

    columns.emplace_back(str);
    columns.emplace_back(pattern);
    columns.emplace_back(index);

    context->set_constant_columns(columns);

    ASSERT_TRUE(
            StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = StringFunctions::regexp_extract_all(context, columns).value();

    ASSERT_TRUE(
            StringFunctions::regexp_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());

    for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
        ASSERT_EQ(res[i], result->debug_item(i));
    }
}

PARALLEL_TEST(VecStringFunctionsTest, crc32Test) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"starrocks", "STARROCKS"});
    columns.emplace_back(str);

    ASSERT_TRUE(StringFunctions::crc32(ctx.get(), columns).ok());
    ColumnPtr result = StringFunctions::crc32(ctx.get(), columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BIGINT>(result);
    ASSERT_EQ(static_cast<uint32_t>(2312449062), v->get_data()[0]);
    ASSERT_EQ(static_cast<uint32_t>(3440849609), v->get_data()[1]);
}

PARALLEL_TEST(VecStringFunctionsTest, regexpSplitTest) {
    // const pattern, const max_split - default_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("[ABC]", 1);

        std::string strs[] = {"oneAtwoBthreeC", "1A2B3C", "AABBCC"};
        std::string res[] = {"['one','two','three','']", "['1','2','3','']", "['','','','','','','']"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
        }

        columns.emplace_back(str);
        columns.emplace_back(pattern);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // const pattern, const max_split - customized_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto null = NullColumn::create();
        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("[ABC]", 1);
        auto max_split = ColumnHelper::create_const_column<TYPE_INT>(2, 1);

        std::string strs[] = {"oneAtwoBthreeC", "1A2B3C", "AABBCC", "AABBCC"};
        std::string res[] = {"['one','twoBthreeC']", "['1','2B3C']", "['','ABBCC']", "NULL"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
            null->append(i == 3 ? 1 : 0);
        }

        columns.emplace_back(NullableColumn::create(str, null));
        columns.emplace_back(pattern);
        columns.emplace_back(max_split);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // const pattern - default_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("[ABC]", 1);

        std::string strs[] = {"oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC",
                              "oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC"};

        std::string res[] = {"['one','two','three','']", "['one','two','three','']", "['one','two','three','']",
                             "['one','two','three','']", "['one','two','three','']", "['one','two','three','']"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
        }

        columns.emplace_back(str);
        columns.emplace_back(pattern);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // const pattern - customized_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto null = NullColumn::create();
        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("[ABC]", 1);
        auto max_split = Int32Column::create();

        std::string strs[] = {"oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC",
                              "oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC"};
        int max_splits[] = {-1, 0, 1, 2, 3, 4, 5};

        std::string res[] = {"['one','two','three','']",
                             "['one','two','three','']",
                             "['oneAtwoBthreeC']",
                             "['one','twoBthreeC']",
                             "['one','two','threeC']",
                             "['one','two','three','']",
                             "NULL"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
            null->append(i == 6 ? 1 : 0);
            max_split->append(max_splits[i]);
        }

        columns.emplace_back(NullableColumn::create(str, null));
        columns.emplace_back(pattern);
        columns.emplace_back(max_split);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // const max_split - default_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto pattern = BinaryColumn::create();

        std::string strs[] = {"oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC"};
        std::string patterns[] = {"[nwe]", "[ne]", "[123]"};
        std::string res[] = {"['o','','At','oBthr','','C']", "['o','','AtwoBthr','','C']", "['oneAtwoBthreeC']"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
            pattern->append(patterns[i]);
        }

        columns.emplace_back(str);
        columns.emplace_back(pattern);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // const max_split - customized_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto pattern = BinaryColumn::create();
        auto null = NullColumn::create();
        auto max_split = ColumnHelper::create_const_column<TYPE_INT>(4, 1);

        std::string strs[] = {"oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC"};
        std::string patterns[] = {"[nwe]", "[ne]", "[123]", "[123]"};
        std::string res[] = {"['o','','At','oBthreeC']", "['o','','AtwoBthr','eC']", "['oneAtwoBthreeC']", "NULL"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
            pattern->append(patterns[i]);
            null->append(i == 3 ? 1 : 0);
        }

        columns.emplace_back(str);
        columns.emplace_back(NullableColumn::create(pattern, null));
        columns.emplace_back(max_split);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // none const - default_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto pattern = BinaryColumn::create();

        std::string strs[] = {"oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC"};
        std::string patterns[] = {"[nwe]", "[ne]", "[123]"};

        std::string res[] = {"['o','','At','oBthr','','C']", "['o','','AtwoBthr','','C']", "['oneAtwoBthreeC']"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
            pattern->append(patterns[i]);
        }

        columns.emplace_back(str);
        columns.emplace_back(pattern);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }

    // none const - customized_max_split
    {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto context = ctx.get();

        Columns columns;

        auto str = BinaryColumn::create();
        auto pattern = BinaryColumn::create();
        auto null = NullColumn::create();
        auto max_split = Int32Column::create();

        std::string strs[] = {"oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC", "oneAtwoBthreeC"};
        std::string patterns[] = {"[nwe]", "[ne]", "[123]", "[123]"};
        int max_splits[] = {1, 2, 3, 4};

        std::string res[] = {"['oneAtwoBthreeC']", "['o','eAtwoBthreeC']", "['oneAtwoBthreeC']", "NULL"};

        for (int i = 0; i < sizeof(strs) / sizeof(strs[0]); ++i) {
            str->append(strs[i]);
            pattern->append(patterns[i]);
            null->append(i == 3 ? 1 : 0);
            max_split->append(max_splits[i]);
        }

        columns.emplace_back(str);
        columns.emplace_back(NullableColumn::create(pattern, null));
        columns.emplace_back(max_split);

        context->set_constant_columns(columns);

        ASSERT_TRUE(
                StringFunctions::regexp_extract_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        auto result = StringFunctions::regexp_split(context, columns).value();

        ASSERT_TRUE(StringFunctions::regexp_close(context,
                                                  FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                            .ok());

        for (int i = 0; i < sizeof(res) / sizeof(res[0]); ++i) {
            ASSERT_EQ(res[i], result->debug_item(i));
        }
    }
}

PARALLEL_TEST(VecStringFunctionsTest, regexpPositionTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;

    auto str = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto pattern = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto pos = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto occurrence = NullableColumn::create(Int32Column::create(), NullColumn::create());

    struct TestCase {
        std::optional<std::string> str;
        std::optional<std::string> pattern;
        std::optional<int> pos;
        std::optional<int> occurrence;
        int expected;
        bool expect_null;
    };

    std::vector<TestCase> test_cases = {
            // Basic matching
            {"a,b,c", ",", 1, 1, 2, false},
            {"a1b2c3d", "[0-9]", 1, 1, 2, false},
            {"test:data", ":", 1, 1, 5, false},

            // Multiple occurrences
            {"a1b2c3d", "[0-9]", 1, 2, 4, false},
            {"a1b2c3d", "[0-9]", 1, 3, 6, false},
            {"a1b2c3", "[0-9]", 1, 4, -1, false},

            // Start position
            {"a,b,c", ",", 3, 1, 4, false},
            {"a1b2c3d", "[0-9]", 5, 1, 6, false},

            // Empty pattern (zero-width)
            {"abc", "", 1, 1, 1, false},
            {"abc", "", 1, 2, 2, false},
            {"abc", "", 1, 4, 4, false},
            {"abc", "", 1, 5, -1, false},
            {"", "", 1, 1, -1, false},

            // Empty string
            {"", ",", 1, 1, -1, false},

            // Out of bounds
            {"abc", ",", 10, 1, -1, false},
            {"abc", "b", 5, 1, -1, false},

            // Invalid pos/occurrence
            {"abc", "b", 0, 1, -1, false},
            {"abc", "b", -1, 1, -1, false},
            {"abc", "b", 1, 0, -1, false},
            {"abc", "b", 1, -1, -1, false},

            // NULL inputs
            {std::nullopt, "x", 1, 1, 0, true},
            {"hello", std::nullopt, 1, 1, 0, true},
            {"hello", "l", std::nullopt, 1, 0, true},
            {"hello", "l", 1, std::nullopt, 0, true},

            {"你好世界", "世", 1, 1, 3, false},
    };

    for (const auto& tc : test_cases) {
        // Append str
        if (tc.str.has_value()) {
            str->append_datum(Slice(tc.str.value()));
        } else {
            str->append_nulls(1);
        }

        // Append pattern
        if (tc.pattern.has_value()) {
            pattern->append_datum(Slice(tc.pattern.value()));
        } else {
            pattern->append_nulls(1);
        }

        // Append pos
        if (tc.pos.has_value()) {
            pos->append_datum(tc.pos.value());
        } else {
            pos->append_nulls(1);
        }

        // Append occurrence
        if (tc.occurrence.has_value()) {
            occurrence->append_datum(tc.occurrence.value());
        } else {
            occurrence->append_nulls(1);
        }
    }

    columns.push_back(str);
    columns.push_back(pattern);
    columns.push_back(pos);
    columns.push_back(occurrence);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::regexp_position_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto result = StringFunctions::regexp_position(context, columns).value();
    ASSERT_TRUE(result->is_nullable());
    auto nullable_result = ColumnHelper::as_column<NullableColumn>(result);
    auto data_col = ColumnHelper::cast_to<TYPE_INT>(nullable_result->data_column());

    for (size_t i = 0; i < test_cases.size(); ++i) {
        if (test_cases[i].expect_null) {
            ASSERT_TRUE(nullable_result->is_null(i)) << "Test case " << i << " should return NULL";
        } else {
            ASSERT_FALSE(nullable_result->is_null(i)) << "Test case " << i << " should not be NULL";
            ASSERT_EQ(test_cases[i].expected, data_col->get_data()[i])
                    << "Test case " << i << " failed: expected " << test_cases[i].expected << " but got "
                    << data_col->get_data()[i];
        }
    }

    ASSERT_TRUE(
            StringFunctions::regexp_position_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

PARALLEL_TEST(VecStringFunctionsTest, regexpPositionInvalidRegex) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto context = ctx.get();

    Columns columns;
    auto str = ColumnTestHelper::build_column<Slice>({"hello", "world"});
    auto pattern = ColumnTestHelper::build_column<Slice>({"[", "("});
    auto pos = ColumnTestHelper::build_column<int32_t>({1, 1});
    auto occurrence = ColumnTestHelper::build_column<int32_t>({1, 1});

    columns.push_back(str);
    columns.push_back(pattern);
    columns.push_back(pos);
    columns.push_back(occurrence);

    context->set_constant_columns(columns);

    ASSERT_TRUE(StringFunctions::regexp_position_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());

    auto result = StringFunctions::regexp_position(context, columns);

    ASSERT_FALSE(result.ok()) << "Expected error for invalid regex";
    ASSERT_TRUE(result.status().to_string().find("Invalid regex") != std::string::npos);

    StringFunctions::regexp_position_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL);
}

PARALLEL_TEST(VecStringFunctionsTest, regexpCountTest) {
    // regexp_count_prepare runs under FRAGMENT_LOCAL and validates get_num_args() == 2, so the
    // test context must carry the two (str, pattern) argument types.
    std::unique_ptr<FunctionContext> ctx(
            FunctionContext::create_test_context({TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC}, TYPE_BIGINT_DESC));
    auto context = ctx.get();

    {
        auto str_col = ColumnTestHelper::build_column<Slice>(
                {"abc123def456", "test.com test.net test.org", "a b  c   d", "ababababab", ""});

        // Create nullable column for testing NULL input
        auto null_col = NullColumn::create();
        for (int i = 0; i < 4; ++i) {
            null_col->append(0);
        }
        null_col->append(1);
        auto nullable_str_col = NullableColumn::create(str_col, null_col);

        // Test with constant regex pattern number regex
        auto pattern_col = ColumnHelper::create_const_column<TYPE_VARCHAR>("[0-9]", 5);

        Columns columns = {nullable_str_col, pattern_col};
        context->set_constant_columns(columns);

        auto result = StringFunctions::regexp_count(context, columns).value();

        ASSERT_EQ("[6, 0, 0, 0, NULL]", result->debug_string());
    }

    // Dynamic regex pattern test
    {
        auto str_col = ColumnTestHelper::build_column<Slice>({"abc123def456", "abc", "ABC"});
        auto pattern_col = BinaryColumn::create();
        pattern_col->append("[a-z]"); // checks lowercase
        pattern_col->append("[A-Z]"); // checks uppercase
        pattern_col->append("[0-9]"); // checks number

        Columns columns = {str_col, pattern_col};

        auto result = StringFunctions::regexp_count(context, columns).value();

        ASSERT_EQ("[6, 0, 0]", result->debug_string());
    }

    // Special characters test
    {
        auto str_col = ColumnTestHelper::build_column<Slice>({"a,b,c,d,e", "a.b.c.d.e"});
        auto pattern_col = BinaryColumn::create();
        pattern_col->append(",");   // checks comma
        pattern_col->append("\\."); // checks dot

        Columns columns = {str_col, pattern_col};

        auto result = StringFunctions::regexp_count(context, columns).value();

        ASSERT_EQ("[4, 4]", result->debug_string());
    }

    // Empty and invalid pattern test
    {
        auto str_col = ColumnTestHelper::build_column<Slice>({"abc", "abc", "abc"});
        auto pattern_col = ColumnTestHelper::build_column<Slice>({"", "(a", "a"});

        auto null_col = NullColumn::create();
        null_col->append(0);
        null_col->append(0);
        null_col->append(1);
        auto nullable_pattern = NullableColumn::create(pattern_col, null_col);

        Columns columns = {str_col, nullable_pattern};

        auto result = StringFunctions::regexp_count(context, columns).value();
        ASSERT_EQ("[NULL, NULL, NULL]", result->debug_string());
    }

    {
        auto str_col = ColumnTestHelper::build_column<Slice>({"ababababab", "aaaaaaaaaa", "abababa"});
        auto pattern_col = ColumnTestHelper::build_column<Slice>({"ab", "a", "aba"});

        Columns columns = {str_col, pattern_col};

        auto result = StringFunctions::regexp_count(context, columns).value();

        ASSERT_EQ("[5, 10, 2]", result->debug_string());
    }

    // Unicode characters test
    {
        auto str_col = ColumnTestHelper::build_column<Slice>({"AbCdExCeF", "1a 2b 14m"});
        auto pattern_col = ColumnTestHelper::build_column<Slice>({"C", "\\d+"});

        Columns columns = {str_col, pattern_col};

        auto result = StringFunctions::regexp_count(context, columns).value();

        ASSERT_EQ("[2, 3]", result->debug_string());
    }
}

PARALLEL_TEST(VecStringFunctionsTest, initcapTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();

    // --- Fast Path (ASCII) Tests ---
    str->append("hello world");
    str->append("HELLO WORLD");
    str->append("hElLo wOrLd");
    str->append("Starrocks Database");
    str->append("1st place, in-the-world!");
    str->append("   hello   world   ");
    str->append("abc_def.ghi+jkl");
    str->append("a");
    str->append("");

    // --- Slow Path (UTF-8/ICU) Tests ---
    str->append("héllo");
    str->append("école");
    str->append("ÇA VA");
    str->append("café resumé");
    str->append("привет мир");
    str->append("hello-wörld_123");

    columns.emplace_back(str);

    // Check Happy Path (Valid Inputs)
    auto result_status = StringFunctions::initcap(ctx.get(), columns);
    ASSERT_TRUE(result_status.ok());

    ColumnPtr result = result_status.value();
    ASSERT_EQ(15, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    // Fast Path Assertions
    ASSERT_EQ("Hello World", v->immutable_data()[0].to_string());
    ASSERT_EQ("Hello World", v->immutable_data()[1].to_string());
    ASSERT_EQ("Hello World", v->immutable_data()[2].to_string());
    ASSERT_EQ("Starrocks Database", v->immutable_data()[3].to_string());
    ASSERT_EQ("1st Place, In-The-World!", v->immutable_data()[4].to_string());
    ASSERT_EQ("   Hello   World   ", v->immutable_data()[5].to_string());
    ASSERT_EQ("Abc_Def.Ghi+Jkl", v->immutable_data()[6].to_string());
    ASSERT_EQ("A", v->immutable_data()[7].to_string());
    ASSERT_EQ("", v->immutable_data()[8].to_string());

    // Slow Path Assertions
    ASSERT_EQ("Héllo", v->immutable_data()[9].to_string());
    ASSERT_EQ("École", v->immutable_data()[10].to_string());
    ASSERT_EQ("Ça Va", v->immutable_data()[11].to_string());
    ASSERT_EQ("Café Resumé", v->immutable_data()[12].to_string());
    ASSERT_EQ("Привет Мир", v->immutable_data()[13].to_string());
    ASSERT_EQ("Hello-Wörld_123", v->immutable_data()[14].to_string());

    // --- Error Path (Invalid UTF-8) ---
    Columns invalid_columns;
    auto invalid_str = BinaryColumn::create();
    // 0xFF is an invalid byte in UTF-8
    invalid_str->append(std::string(1, (char)0xFF));
    invalid_columns.emplace_back(invalid_str);

    auto error_result = StringFunctions::initcap(ctx.get(), invalid_columns);

    // Should return Status::InvalidArgument, NOT throw exception
    ASSERT_FALSE(error_result.ok());
    ASSERT_TRUE(error_result.status().is_invalid_argument());
    // Verify specific error message logic (covers Substitute and ToHex lines)
    ASSERT_NE(std::string(error_result.status().message()).find("Invalid UTF-8 sequence"), std::string::npos);
}

namespace {

// Evaluates replace(str, ptn, rpl) with a constant pattern and replacement, the shape a
// literal `replace(col, 'a', 'b')` produces.
std::vector<std::string> eval_replace_const(const std::vector<std::string>& strs, const std::string& ptn,
                                            const std::string& rpl) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto str = BinaryColumn::create();
    for (const auto& s : strs) {
        str->append(s);
    }
    auto ptn_data = BinaryColumn::create();
    ptn_data->append(ptn);
    auto rpl_data = BinaryColumn::create();
    rpl_data->append(rpl);

    Columns columns{std::move(str), ConstColumn::create(std::move(ptn_data), strs.size()),
                    ConstColumn::create(std::move(rpl_data), strs.size())};
    ctx->set_constant_columns(columns);
    CHECK(StringFunctions::replace_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    ColumnPtr result = StringFunctions::replace(ctx.get(), columns).value();
    const auto* data = ColumnHelper::get_data_column(result.get());
    const auto* values = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(
            result->is_constant() ? ColumnHelper::as_raw_column<ConstColumn>(result)->data_column().get() : data));

    std::vector<std::string> out;
    for (size_t i = 0; i < strs.size(); i++) {
        out.emplace_back(values->get_slice(result->is_constant() ? 0 : i).to_string());
    }
    CHECK(StringFunctions::replace_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    return out;
}

} // namespace

PARALLEL_TEST(VecStringFunctionsTest, replaceRewriteShapes) {
    using Strings = std::vector<std::string>;
    // no match, equal-length, longer and shorter replacements, deletion, a replacement that
    // contains the pattern (which must not be rescanned), and overlapping matches
    EXPECT_EQ(Strings({"hello"}), eval_replace_const({"hello"}, "xyz", "!"));
    EXPECT_EQ(Strings({"heXXo"}), eval_replace_const({"hello"}, "l", "X"));
    EXPECT_EQ(Strings({"heLLLLo"}), eval_replace_const({"hello"}, "l", "LL"));
    EXPECT_EQ(Strings({"heo"}), eval_replace_const({"hello"}, "l", ""));
    EXPECT_EQ(Strings({"aaaaaa"}), eval_replace_const({"aaa"}, "a", "aa"));
    EXPECT_EQ(Strings({"ba"}), eval_replace_const({"aaa"}, "aa", "b"));
    EXPECT_EQ(Strings({"abb"}), eval_replace_const({"ab"}, "b", "bb"));
    EXPECT_EQ(Strings({""}), eval_replace_const({""}, "a", "b"));
    EXPECT_EQ(Strings({"xb", "bx", "bb"}), eval_replace_const({"ab", "ba", "bb"}, "a", "x"));
}

PARALLEL_TEST(VecStringFunctionsTest, replacePerRowEmptyPattern) {
    // an empty pattern matches nothing, whether it arrives as a constant or per row
    EXPECT_EQ(std::vector<std::string>({"hello"}), eval_replace_const({"hello"}, "", "-"));

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    auto str = BinaryColumn::create();
    str->append("hello");
    str->append("world");
    auto ptn = BinaryColumn::create();
    ptn->append("");
    ptn->append("o");
    auto rpl = BinaryColumn::create();
    rpl->append("-");
    rpl->append("0");

    Columns columns{std::move(str), std::move(ptn), std::move(rpl)};
    ctx->set_constant_columns(columns);
    ASSERT_TRUE(StringFunctions::replace_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    ColumnPtr result = StringFunctions::replace(ctx.get(), columns).value();
    const auto* v = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(result.get()));
    EXPECT_EQ("hello", v->get_slice(0).to_string());
    EXPECT_EQ("w0rld", v->get_slice(1).to_string());
    ASSERT_TRUE(StringFunctions::replace_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replaceNullableInput) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto str = BinaryColumn::create();
    for (const auto* s : {"aXa", "bXb", "cXc"}) {
        str->append(s);
    }
    auto null = NullColumn::create();
    null->append(0);
    null->append(1);
    null->append(0);

    auto ptn = BinaryColumn::create();
    ptn->append("X");
    auto rpl = BinaryColumn::create();
    rpl->append("--");

    Columns columns{NullableColumn::create(std::move(str), std::move(null)), ConstColumn::create(std::move(ptn), 3),
                    ConstColumn::create(std::move(rpl), 3)};
    ctx->set_constant_columns(columns);
    ASSERT_TRUE(StringFunctions::replace_prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    ColumnPtr result = StringFunctions::replace(ctx.get(), columns).value();
    ASSERT_TRUE(result->is_nullable());
    EXPECT_TRUE(result->is_null(1));
    const auto* v = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(result.get()));
    EXPECT_EQ("a--a", v->get_slice(0).to_string());
    EXPECT_EQ("c--c", v->get_slice(2).to_string());
    ASSERT_TRUE(StringFunctions::replace_close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

PARALLEL_TEST(VecStringFunctionsTest, replaceManyMatches) {
    // Every character matches and the replacement is longer: the in-place variant of this
    // loop shifted the whole remaining tail once per match.
    EXPECT_EQ(std::vector<std::string>({std::string(8192, 'b')}),
              eval_replace_const({std::string(4096, 'a')}, "a", "bb"));
}

} // namespace starrocks
