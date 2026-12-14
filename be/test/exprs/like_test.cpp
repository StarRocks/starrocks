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

#include <optional>

#include "butil/time.h"
#include "column/chunk.h"
#include "common/bloom_filter.h"
#include "exprs/function_call_expr.h"
#include "exprs/like_predicate.h"
#include "exprs/mock_vectorized_expr.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

class LikeTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::INT;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    }

public:
    TExprNode expr_node;
};

TEST_F(LikeTest, startConstPatternLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("test1%", 1);

    for (int j = 0; j < 20; ++j) {
        str->append("test" + std::to_string(j));
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        if (l >= 10 || l == 1) {
            ASSERT_TRUE(v->immutable_data()[l]);
        } else {
            ASSERT_FALSE(v->immutable_data()[l]);
        }
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, endConstPatternLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto null = NullColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%9test", 1);

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "test");
        null->append(j % 2 == 0);
    }

    columns.emplace_back(NullableColumn::create(std::move(str), std::move(null)));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_nullable());
    ASSERT_FALSE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int l = 0; l < 20; ++l) {
        if (l % 2 == 0) {
            ASSERT_TRUE(result->is_null(l));
        } else {
            ASSERT_FALSE(result->is_null(l));
        }

        if (l == 19 || l == 9) {
            ASSERT_TRUE(v->immutable_data()[l]);
        } else {
            ASSERT_FALSE(v->immutable_data()[l]);
        }
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, substringConstPatternLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%2test1%", 1);

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "test" + std::to_string(j));
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        if (l == 12) {
            ASSERT_TRUE(v->immutable_data()[l]);
        } else {
            ASSERT_FALSE(v->immutable_data()[l]);
        }
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, haystackConstantLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto haystack = ColumnHelper::create_const_column<TYPE_VARCHAR>("CHINA", 1);
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%IN%", 1);

    columns.emplace_back(std::move(haystack));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_TRUE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, haystackConstantLikeLargerThanHyperscan) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto haystack = ColumnHelper::create_const_column<TYPE_VARCHAR>("CHINA", 1);

#define LONG_PATTERN_LEN 16384
    char large_pattern[LONG_PATTERN_LEN];
    memset(large_pattern, 'a', LONG_PATTERN_LEN);
    large_pattern[LONG_PATTERN_LEN - 1] = 0;
    large_pattern[0] = 'N';
    large_pattern[1] = '%';
    large_pattern[2] = 'I';
    large_pattern[3] = '%';
#undef LONG_PATTERN_LEN

    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>(large_pattern, 1);

    columns.emplace_back(std::move(haystack));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_FALSE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, haystackNullableLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto haystack = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%es%", 1);

    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        if (j % 2 == 0) {
            null->append(0);
            haystack->append("test");
        } else {
            null->append(1);
            haystack->append("test");
        }
    }

    columns.emplace_back(NullableColumn::create(std::move(haystack), std::move(null)));
    columns.emplace_back(std::move(pattern));
    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_nullable());
    ASSERT_FALSE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int l = 0; l < 20; ++l) {
        if (l % 2 == 0) {
            ASSERT_FALSE(result->is_null(l));
            ASSERT_TRUE(v->immutable_data()[l]);
        } else {
            ASSERT_TRUE(result->is_null(l));
        }
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, substringLikeOwnsItsNullColumn) {
    // LIKE '%es%' runs the substring matcher. Its result must not share the haystack's NULL column: when both
    // are in one chunk and the chunk is filtered, a shared NULL column is filtered twice and the haystack's
    // NULL flags shift (RB-1182).
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    const size_t num_rows = 20;
    auto haystack = BinaryColumn::create();
    auto null = NullColumn::create();
    for (size_t i = 0; i < num_rows; ++i) {
        // rows 2, 5, 8, ... are NULL
        null->append(i % 3 == 2);
        haystack->append(i % 2 == 0 ? "test" : "other");
    }
    ColumnPtr haystack_column = NullableColumn::create(std::move(haystack), std::move(null));
    columns.emplace_back(haystack_column);
    columns.emplace_back(ColumnHelper::create_const_column<TYPE_VARCHAR>("%es%", 1));
    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    ColumnPtr result = LikePredicate::like(context, columns).value();
    ASSERT_TRUE(result->is_nullable());
    ASSERT_NE(down_cast<const NullableColumn*>(result.get())->null_column().get(),
              down_cast<const NullableColumn*>(haystack_column.get())->null_column().get());

    // filter both columns of one chunk: drop row 0 and every fourth row
    Chunk chunk;
    chunk.append_column(haystack_column, 0);
    chunk.append_column(result, 1);
    Filter filter(num_rows, 1);
    for (size_t i = 0; i < num_rows; i += 4) {
        filter[i] = 0;
    }
    chunk.filter(filter);

    const auto& kept_haystack = chunk.get_column_by_slot_id(0);
    const auto& kept_result = chunk.get_column_by_slot_id(1);
    size_t row = 0;
    for (size_t i = 0; i < num_rows; ++i) {
        if (!filter[i]) {
            continue;
        }
        ASSERT_EQ(i % 3 == 2, kept_haystack->is_null(row)) << "row " << i;
        ASSERT_EQ(i % 3 == 2, kept_result->is_null(row)) << "row " << i;
        if (i % 3 != 2) {
            ASSERT_EQ(i % 2 == 0 ? "test" : "other", kept_haystack->get(row).get_slice().to_string()) << "row " << i;
            ASSERT_EQ(i % 2 == 0, kept_result->get(row).get_uint8()) << "row " << i;
        }
        ++row;
    }
    ASSERT_EQ(row, chunk.num_rows());

    // a nullable haystack without NULLs gives a non-nullable result
    auto no_null_haystack = BinaryColumn::create();
    for (size_t i = 0; i < num_rows; ++i) {
        no_null_haystack->append("test");
    }
    Columns no_null_columns;
    no_null_columns.emplace_back(NullableColumn::create(std::move(no_null_haystack), NullColumn::create(num_rows, 0)));
    no_null_columns.emplace_back(columns[1]);
    ColumnPtr no_null_result = LikePredicate::like(context, no_null_columns).value();
    ASSERT_FALSE(no_null_result->is_nullable());
    ASSERT_EQ(num_rows, no_null_result->size());

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, patternEmptyLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%%", 1);

    for (int j = 0; j < 20; ++j) {
        str->append("test");
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        ASSERT_TRUE(v->immutable_data()[l]);
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, patternStrAndPatternBothEmptyLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 1);

    for (int j = 0; j < 20; ++j) {
        str->append("");
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        ASSERT_TRUE(v->immutable_data()[l]);
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, patternStrAndPatternBothEmptyExplicitNullPtrLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 1);

    const char* null_ptr = nullptr;
    for (int j = 0; j < 20; ++j) {
        str->append(Slice(null_ptr, 0));
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        ASSERT_TRUE(v->immutable_data()[l]);
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, patternOnlyNullLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = ColumnHelper::create_const_null_column(1);
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%Test%", 1);

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_TRUE(result->is_nullable());

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, rowsPatternLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "test" + std::to_string(j));

        if (j % 2 == 0) {
            pattern->append("%test" + std::to_string(j) + "%");
        } else {
            pattern->append("????%");
        }
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        if (l % 2 == 0) {
            ASSERT_TRUE(v->immutable_data()[l]);
        } else {
            ASSERT_FALSE(v->immutable_data()[l]);
        }
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, rowsNullablePatternLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();

    auto null = NullColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "test" + std::to_string(j));

        if (j % 2 == 0) {
            pattern->append("%test" + std::to_string(j) + "%");
            null->append(0);
        } else {
            pattern->append("????%");
            null->append(1);
        }
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(NullableColumn::create(std::move(pattern), std::move(null)));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();

    ASSERT_TRUE(result->is_nullable());
    ASSERT_FALSE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(ColumnHelper::as_raw_column<NullableColumn>(result)->data_column());

    for (int l = 0; l < 20; ++l) {
        if (l % 2 == 0) {
            ASSERT_TRUE(v->immutable_data()[l]);
            ASSERT_FALSE(result->is_null(l));
        } else {
            ASSERT_FALSE(v->immutable_data()[l]);
            ASSERT_TRUE(result->is_null(l));
        }
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, rowsPatternRegex) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pattern = BinaryColumn::create();

    for (int j = 0; j < 20; ++j) {
        str->append(std::to_string(j) + "test" + std::to_string(j));
        pattern->append(".+\\d\\d");
    }

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::regex_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::regex(context, columns).value();

    ASSERT_TRUE(result->is_numeric());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    for (int l = 0; l < 20; ++l) {
        if (l > 9) {
            ASSERT_TRUE(v->immutable_data()[l]);
        } else {
            ASSERT_FALSE(v->immutable_data()[l]);
        }
    }

    ASSERT_TRUE(
            LikePredicate::regex_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

TEST_F(LikeTest, constValueLike) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);

    const int num_rows = 10;

    auto value_col = ColumnHelper::create_const_column<TYPE_VARCHAR>("abcd", num_rows);
    auto pattern_col = ColumnTestHelper::build_column<Slice>(
            {"abc", "ab%", "abc_", "%cd", "_bcd", "a%d", "ab_d", "abcd", "abcm", "abcd_"});

    bool expected[num_rows] = {false, true, true, true, true, true, true, true, false, false};

    Columns columns;
    columns.emplace_back(std::move(value_col));
    columns.emplace_back(std::move(pattern_col));
    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_EQ(num_rows, result->size());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);
    for (int i = 0; i < num_rows; ++i) {
        ASSERT_EQ(expected[i], v->immutable_data()[i]);
    }

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, constValueRegexp) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);

    const int num_rows = 4;

    auto value_col = ColumnHelper::create_const_column<TYPE_VARCHAR>("abcd", num_rows);
    auto pattern_col = ColumnTestHelper::build_column<Slice>({"abc", "ab.*", "abcd", "abcm"});

    bool expected[num_rows] = {true, true, true, false};

    Columns columns;
    columns.emplace_back(std::move(value_col));
    columns.emplace_back(std::move(pattern_col));
    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::regex_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::regex(context, columns).value();
    ASSERT_TRUE(result->is_numeric());
    ASSERT_EQ(num_rows, result->size());

    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);
    for (int i = 0; i < num_rows; ++i) {
        ASSERT_EQ(expected[i], v->immutable_data()[i]);
    }

    ASSERT_TRUE(
            LikePredicate::regex_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

TEST_F(LikeTest, constValueRegexpLargerThanHyperscan) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto haystack = ColumnHelper::create_const_column<TYPE_VARCHAR>("CHINA", 1);

#define LONG_PATTERN_LEN 16384
    char large_pattern[LONG_PATTERN_LEN];
    memset(large_pattern, 'a', LONG_PATTERN_LEN);
    large_pattern[LONG_PATTERN_LEN - 1] = 0;
    large_pattern[2] = '.';
#undef LONG_PATTERN_LEN

    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>(large_pattern, 1);

    columns.emplace_back(std::move(haystack));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::regex_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::regex(context, columns).value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_FALSE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));

    ASSERT_TRUE(
            LikePredicate::regex_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

TEST_F(LikeTest, constValueLikeComplicateForHyperscan) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto haystack = ColumnHelper::create_const_column<TYPE_VARCHAR>("CHINA", 1);

    std::string large_pattern =
            "(肉|便|便|胃|补钙|不喝奶|心|胖|服|食|不.{0,3}(想|要|愿|喜欢|爱|肯|好好|怎么).{0,3}(吃|喝)|擦鼻涕|肠梗阻|("
            "肠|胃).{0,2}(敏感|弱|好|适应|舒服|难受|差|问题|炎)|吃不下饭|吃撑了|吃(的|得).{0,2}(少|多|饱|吐)|吃奶|打嗝|"
            "低血糖|肚子饿|肚子疼|断奶|断食|饿肚子|饿坏了|发胖|发腮|肥胖|疯狂吃|腹泻|感冒|干呕|过敏|咳嗽|没吃饱|(好|很|"
            "太|有点|有些)胖|(好|很|太|有点|有些)瘦|怀孕|换口味|减肥|焦虑|戒奶|拉肚子|拉稀|精神不好|拒绝吃|口臭|口炎|"
            "狂吃|拉屎|cccccccccc|细小|毛囊炎|没精神|磨牙|奶.{0,2}不(够|足)|没有奶|奶癣|呕吐|胖不起来|皮肤病|偏瘦|缺钙|"
            "缺维耐|便|火|好|竭|生|振|了|病|吃|病|(吃|喝)奶|不(好|了|良)|牙.{0,2}不好|牙(疼|痛)|腺|抑|(好|够|足|良)|越|"
            "增|毛|胖|牙|奶|肉|毒|暑|总).{0,5}(永)";
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>(large_pattern, 1);

    columns.emplace_back(std::move(haystack));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);

    ASSERT_TRUE(LikePredicate::regex_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::regex(context, columns).value();

    ASSERT_TRUE(result->is_constant());
    ASSERT_FALSE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));

    ASSERT_TRUE(
            LikePredicate::regex_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                    .ok());
}

TEST_F(LikeTest, backslashEscapeConstSubstring) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    // pattern: %\\%  => LIKE substring match for literal backslash
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%\\\\%", 1);

    str->append("abc\\def");
    str->append("abcdef");
    str->append("star\\");
    str->append("\\start");

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    ASSERT_TRUE(v->get_data()[0]);  // abc\def matches %\\%
    ASSERT_FALSE(v->get_data()[1]); // abcdef does not match
    ASSERT_TRUE(v->get_data()[2]);  // star\ matches
    ASSERT_TRUE(v->get_data()[3]);  // \start matches

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, backslashEscapeConstEndsWith) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    // pattern: %\\asdf  => LIKE ends-with match for literal "\asdf"
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%\\\\asdf", 1);

    str->append("test\\asdf");
    str->append("\\asdf");
    str->append("testasdf");
    str->append("test\\asdx");

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_TRUE(v->get_data()[1]);
    ASSERT_FALSE(v->get_data()[2]);
    ASSERT_FALSE(v->get_data()[3]);

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, backslashEscapeConstStartsWith) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    // pattern: star\\%  => LIKE starts-with match for literal "star\"
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("star\\\\%", 1);

    str->append("star\\test");
    str->append("star\\");
    str->append("startest");
    str->append("xstar\\");

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_TRUE(v->get_data()[1]);
    ASSERT_FALSE(v->get_data()[2]);
    ASSERT_FALSE(v->get_data()[3]);

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, backslashEscapeConstEquals) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    // pattern: star\\  => LIKE equals match for literal "star\"
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("star\\\\", 1);

    str->append("star\\");
    str->append("star\\\\");
    str->append("star");
    str->append("star\\x");

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_FALSE(v->get_data()[1]);
    ASSERT_FALSE(v->get_data()[2]);
    ASSERT_FALSE(v->get_data()[3]);

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, backslashEscapeConstEqualsEscapedPercent) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    // pattern: star\%  => LIKE equals match for literal "star%"
    auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("star\\%", 1);

    str->append("star%");
    str->append("starrocks");
    str->append("star\\%");

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pattern));

    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_FALSE(v->get_data()[1]);
    ASSERT_FALSE(v->get_data()[2]);

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, backslashEscapeRowPattern) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);
    Columns columns;

    auto str = BinaryColumn::create();
    auto pat = BinaryColumn::create();

    // row 0: "abc\def" LIKE "%\\%" -> true (substring backslash)
    str->append("abc\\def");
    pat->append("%\\\\%");

    // row 1: "star\" LIKE "star\\" -> true (equals backslash)
    str->append("star\\");
    pat->append("star\\\\");

    // row 2: "star%" LIKE "star\%" -> true (equals literal %)
    str->append("star%");
    pat->append("star\\%");

    // row 3: "test\asdf" LIKE "%\\asdf" -> true (ends-with)
    str->append("test\\asdf");
    pat->append("%\\\\asdf");

    // row 4: "starrocks" LIKE "star%" -> true (starts-with)
    str->append("starrocks");
    pat->append("star%");

    // row 5: "abcdef" LIKE "%\\%" -> false (no backslash)
    str->append("abcdef");
    pat->append("%\\\\%");

    // row 6: "ab" LIKE "a\b" -> true (non-wildcard escape: \b unescapes to b)
    str->append("ab");
    pat->append("a\\b");

    // row 7: "a\\b" LIKE "a\b" -> false (\b means literal b, not backslash+b)
    str->append("a\\b");
    pat->append("a\\b");

    columns.emplace_back(std::move(str));
    columns.emplace_back(std::move(pat));

    context->set_constant_columns(columns);
    ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());

    auto result = LikePredicate::like_fn(context, columns).value();
    auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);

    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_TRUE(v->get_data()[1]);
    ASSERT_TRUE(v->get_data()[2]);
    ASSERT_TRUE(v->get_data()[3]);
    ASSERT_TRUE(v->get_data()[4]);
    ASSERT_FALSE(v->get_data()[5]);
    ASSERT_TRUE(v->get_data()[6]);  // "ab" matches "a\b"
    ASSERT_FALSE(v->get_data()[7]); // "a\b" does not match "a\b" pattern

    ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
}

TEST_F(LikeTest, splitLikePatternIntoNgramSet) {
    // pattern contains special characters
    std::string pattern = "abc%_abccc\\%e\\\\\\\\";
    std::vector<std::string> ngram_set;
    NgramBloomFilterReaderOptions options{4, false};
    VectorizedFunctionCallExpr::split_like_string_to_ngram(pattern, options, ngram_set);
    ASSERT_EQ(6, ngram_set.size());
    ASSERT_EQ("abcc", ngram_set[0]);
    ASSERT_EQ("bccc", ngram_set[1]);
    ASSERT_EQ("ccc%", ngram_set[2]);
    ASSERT_EQ("cc%e", ngram_set[3]);
    ASSERT_EQ("c%e\\", ngram_set[4]);
    ASSERT_EQ("%e\\\\", ngram_set[5]);

    // normal case
    pattern = "abccd";
    ngram_set.clear();
    VectorizedFunctionCallExpr::split_like_string_to_ngram(pattern, options, ngram_set);
    ASSERT_EQ(2, ngram_set.size());
    ASSERT_EQ("abcc", ngram_set[0]);
    ASSERT_EQ("bccd", ngram_set[1]);

    // pattern is empty
    pattern = "";
    ngram_set.clear();
    VectorizedFunctionCallExpr::split_like_string_to_ngram(pattern, options, ngram_set);
    ASSERT_EQ(0, ngram_set.size());

    // pattern is too short
    pattern = "abc";
    ngram_set.clear();
    VectorizedFunctionCallExpr::split_like_string_to_ngram(pattern, options, ngram_set);
    ASSERT_EQ(0, ngram_set.size());
}

TEST_F(LikeTest, issue76417LikeMultiline) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);

    std::string test_str =
            "-- --------------------------------------------------------------------------------\n"
            "-- @Time     : 2026-05-07 17:02\n"
            "    ,track_path                 ARRAY<STRING> COMMENT";

    // Test with BinaryColumn
    {
        auto str = BinaryColumn::create();
        str->append(test_str);
        str->append("another row without matching keyword");

        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%track_path%", 2);
        Columns columns;
        columns.emplace_back(std::move(str));
        columns.emplace_back(std::move(pattern));
        context->set_constant_columns(columns);

        ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        auto result = LikePredicate::like(context, columns).value();
        ASSERT_TRUE(result->is_numeric());
        auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);
        ASSERT_TRUE(v->immutable_data()[0]);
        ASSERT_FALSE(v->immutable_data()[1]);

        ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }

    // Test with ConstColumn
    {
        auto haystack = ColumnHelper::create_const_column<TYPE_VARCHAR>(test_str, 1);
        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("%track_path%", 1);
        Columns columns;
        columns.emplace_back(std::move(haystack));
        columns.emplace_back(std::move(pattern));
        context->set_constant_columns(columns);

        ASSERT_TRUE(LikePredicate::like_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        auto result = LikePredicate::like(context, columns).value();
        ASSERT_TRUE(result->is_constant());
        ASSERT_TRUE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));

        ASSERT_TRUE(LikePredicate::like_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }
}

TEST_F(LikeTest, issue76417RegexpAlternation) {
    auto context = FunctionContext::create_test_context();
    std::unique_ptr<FunctionContext> ctx(context);

    std::string test_str = "gk|abc_0.054523_psc2.8.225|cba_0.060057";

    // Test with BinaryColumn
    {
        auto str = BinaryColumn::create();
        str->append(test_str);
        str->append("gk|xyz_dummy|cba_dummy");

        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("abc_[0-9]+[.][0-9]+", 2);
        Columns columns;
        columns.emplace_back(std::move(str));
        columns.emplace_back(std::move(pattern));
        context->set_constant_columns(columns);

        ASSERT_TRUE(LikePredicate::regex_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        auto result = LikePredicate::regex(context, columns).value();
        ASSERT_TRUE(result->is_numeric());
        auto v = ColumnHelper::cast_to<TYPE_BOOLEAN>(result);
        ASSERT_TRUE(v->immutable_data()[0]);
        ASSERT_FALSE(v->immutable_data()[1]);

        ASSERT_TRUE(LikePredicate::regex_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }

    // Test with ConstColumn
    {
        auto haystack = ColumnHelper::create_const_column<TYPE_VARCHAR>(test_str, 1);
        auto pattern = ColumnHelper::create_const_column<TYPE_VARCHAR>("abc_[0-9]+[.][0-9]+", 1);
        Columns columns;
        columns.emplace_back(std::move(haystack));
        columns.emplace_back(std::move(pattern));
        context->set_constant_columns(columns);

        ASSERT_TRUE(LikePredicate::regex_prepare(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        auto result = LikePredicate::regex(context, columns).value();
        ASSERT_TRUE(result->is_constant());
        ASSERT_TRUE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));

        ASSERT_TRUE(LikePredicate::regex_close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }
}

namespace {

using LikeFn = StatusOr<ColumnPtr> (*)(FunctionContext*, const Columns&);
using LikeStateFn = Status (*)(FunctionContext*, FunctionContext::FunctionStateScope);

ColumnPtr call_like_fn(LikeFn fn, LikeStateFn prepare, LikeStateFn close, const Columns& columns) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ctx->set_constant_columns(columns);
    EXPECT_TRUE(prepare(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    auto result = fn(ctx.get(), columns);
    EXPECT_TRUE(close(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    EXPECT_TRUE(result.ok()) << result.status();
    return result.ok() ? std::move(result).value() : nullptr;
}

// Evaluates `fn` over all rows in one call and over each row on its own, and checks that they agree.
// A non-constant pattern on the regex path is compiled only when it differs from the previous row's,
// so a stale regex would show up as a batched result that differs from the row evaluated alone.
void expect_like_batch_matches_rows(LikeFn fn, LikeStateFn prepare, LikeStateFn close,
                                    const std::vector<std::string>& values,
                                    const std::vector<std::optional<std::string>>& patterns) {
    auto make_columns = [&](size_t begin, size_t end) {
        auto value_column = BinaryColumn::create();
        auto pattern_column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        for (size_t i = begin; i < end; ++i) {
            value_column->append(values[i]);
            if (patterns[i].has_value()) {
                pattern_column->append_datum(Datum(Slice(*patterns[i])));
            } else {
                pattern_column->append_nulls(1);
            }
        }
        return Columns{std::move(value_column), std::move(pattern_column)};
    };
    auto batched = call_like_fn(fn, prepare, close, make_columns(0, values.size()));
    ASSERT_NE(nullptr, batched);
    for (size_t row = 0; row < values.size(); ++row) {
        auto single = call_like_fn(fn, prepare, close, make_columns(row, row + 1));
        ASSERT_NE(nullptr, single);
        ASSERT_EQ(single->debug_item(0), batched->debug_item(row)) << "row " << row;
    }
}

} // namespace

TEST_F(LikeTest, rowsPatternLikeRegexPathRepeated) {
    // '_' inside the pattern sends these rows down the regex path rather than a substring fast path.
    expect_like_batch_matches_rows(&LikePredicate::like, &LikePredicate::like_prepare, &LikePredicate::like_close,
                                   {"abc", "axc", "abd", "abc", "xbyd", "abc", "abc", "abbc", "abc"},
                                   {"a_c", "a_c", "%b_d", "a_c", "%b_d", std::nullopt, "a_c", "a__c", "a_c"});
}

TEST_F(LikeTest, rowsPatternRegexRepeated) {
    expect_like_batch_matches_rows(&LikePredicate::regex, &LikePredicate::regex_prepare, &LikePredicate::regex_close,
                                   {"abc", "xbc", "abc", "a(b", "(((", "xbz", "abc", "abc"},
                                   {"b.", "b.", "^a", "(", "(", "b.", std::nullopt, "b."});
}

} // namespace starrocks
