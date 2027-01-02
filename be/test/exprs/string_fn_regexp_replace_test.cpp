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

#include <base/testutil/assert.h>
#include <gtest/gtest.h>
#include <hs/hs.h>

#include <memory>
#include <random>
#include <string>
#include <vector>

#include "base/utility/defer_op.h"
#include "bench/bench_util.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_cow_fwd.h"
#include "common/statusor.h"
#include "exprs/function_context.h"
#include "exprs/string_functions.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

class StringFunctionRegexpReplaceTest : public ::testing::Test {
public:
    void init(size_t ratio) {
        _columns.clear();
        _ratio = ratio;
        auto column = BenchUtil::create_random_string_column(_num_rows, 20);
        auto binary = down_cast<BinaryColumn*>(column.get());
        Bytes& data = binary->get_bytes();
        std::random_device rd;
        std::mt19937 rng(rd());
        std::uniform_int_distribution<int> dist(0, 99);
        for (size_t i = 0; i < data.size(); i++) {
            int random_number = dist(rng);
            if (random_number < 100 / _ratio) {
                data[i] = '-';
            }
        }
        _columns.push_back(std::move(column));
        MutableColumnPtr pattern_data = ColumnHelper::create_column(type_desc, false);
        pattern_data->append_datum(Datum(Slice("-")));
        auto pattern_column = ConstColumn::create(std::move(pattern_data), _num_rows);
        _columns.push_back(std::move(pattern_column));
        MutableColumnPtr rpl_data = ColumnHelper::create_column(type_desc, false);
        rpl_data->append_datum(Datum(Slice("")));
        auto rpl_column = ConstColumn::create(std::move(rpl_data), _num_rows);
        _columns.push_back(std::move(rpl_column));
        _state = std::make_shared<StringFunctionsState>();
        _state->options = std::make_unique<re2::RE2::Options>();
        _state->options->set_log_errors(false);
        _state->options->set_longest_match(true);
        _state->options->set_dot_nl(true);
        _state->const_pattern = true;
        std::string pattern = "-";
        _state->pattern = pattern;
        _state->use_hyperscan = true;
        _state->use_hyperscan_vec = true;
        _state->size_of_pattern = int(pattern.size());
        if (hs_compile(pattern.c_str(), HS_FLAG_ALLOWEMPTY | HS_FLAG_DOTALL | HS_FLAG_UTF8 | HS_FLAG_SOM_LEFTMOST,
                       HS_MODE_BLOCK, nullptr, &_state->database, &_state->compile_err) != HS_SUCCESS) {
            std::stringstream error;
            error << "Invalid regex expression: "
                  << "-"
                  << ": " << _state->compile_err->message;
            hs_free_compile_error(_state->compile_err);
            std::cout << error.str();
            return;
        }

        if (hs_alloc_scratch(_state->database, &_state->scratch) != HS_SUCCESS) {
            std::stringstream error;
            error << "ERROR: Unable to allocate scratch space.";
            hs_free_database(_state->database);
            std::cout << error.str();
            return;
        }
    }

protected:
    // Calls regexp_replace() the way an expression with a constant pattern and a constant replacement does.
    static StatusOr<ColumnPtr> regexp_replace(const ColumnPtr& input, const std::string& pattern,
                                              const std::string& rpl, bool enable_hyperscan_vec) {
        TQueryOptions query_options;
        query_options.__set_enable_hyperscan_vec(enable_hyperscan_vec);
        RuntimeState state(TUniqueId(), query_options, TQueryGlobals(), nullptr);
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_context(&state, nullptr, TYPE_VARCHAR_DESC, {}));

        Columns columns{input, ColumnHelper::create_const_column<TYPE_VARCHAR>(pattern, input->size()),
                        ColumnHelper::create_const_column<TYPE_VARCHAR>(rpl, input->size())};
        ctx->set_constant_columns(columns);
        DeferOp close([&] { CHECK_OK(StringFunctions::regexp_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL)); });
        RETURN_IF_ERROR(StringFunctions::regexp_replace_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
        return StringFunctions::regexp_replace(ctx.get(), columns);
    }

private:
    const TypeDescriptor type_desc = TYPE_VARCHAR_DESC;
    size_t _ratio = 0;
    Columns _columns{};
    std::shared_ptr<StringFunctionsState> _state;
    std::string _rpl_value = "";
    size_t _num_rows = 4096;
};

TEST_F(StringFunctionRegexpReplaceTest, testHyperscanVec) {
    std::vector<size_t> ratio_cases = {5, 10, 20, 50, 100};
    for (size_t r : ratio_cases) {
        init(r);
        auto r_vec = StringFunctions::regexp_replace_use_hyperscan_vec(_state.get(), _columns);
        ASSERT_TRUE(r_vec.ok());
        auto r_ori = StringFunctions::regexp_replace_use_hyperscan(_state.get(), _columns);
        ASSERT_TRUE(r_ori.ok());
        auto ori = r_ori.value();
        auto vec = r_vec.value();
        for (size_t i = 0; i < _num_rows; i++) {
            ASSERT_EQ(vec->debug_item(i), ori->debug_item(i));
        }
    }
}

TEST_F(StringFunctionRegexpReplaceTest, testMultipleRowsWithPackagePattern) {
    // Test case for the reported issue with '_package_.*' pattern
    Columns columns;

    // Create input column with two rows
    auto str_column = ColumnTestHelper::build_column<Slice>({"activity_60_package_2", "activity_50_package_7"});
    columns.push_back(std::move(str_column));

    // Create pattern column (constant)
    auto pattern_data = ColumnTestHelper::build_column<Slice>({"_package_.*"});
    auto pattern_column = ConstColumn::create(std::move(pattern_data), 2);
    columns.push_back(std::move(pattern_column));

    // Create replacement column (constant empty string)
    auto rpl_data = ColumnTestHelper::build_column<Slice>({""});
    auto rpl_column = ConstColumn::create(std::move(rpl_data), 2);
    columns.push_back(std::move(rpl_column));

    // Setup state with hyperscan
    auto state = std::make_shared<StringFunctionsState>();
    state->options = std::make_unique<re2::RE2::Options>();
    state->options->set_log_errors(false);
    state->options->set_longest_match(true);
    state->options->set_dot_nl(true);
    state->const_pattern = true;
    std::string pattern = "_package_.*";
    state->pattern = pattern;
    state->use_hyperscan = false;
    state->global_mode = true; // Pattern doesn't start with ^ or end with $
    state->size_of_pattern = int(pattern.size());

    if (hs_compile(pattern.c_str(), HS_FLAG_ALLOWEMPTY | HS_FLAG_DOTALL | HS_FLAG_UTF8 | HS_FLAG_SOM_LEFTMOST,
                   HS_MODE_BLOCK, nullptr, &state->database, &state->compile_err) != HS_SUCCESS) {
        std::stringstream error;
        error << "Invalid regex expression: " << pattern << ": " << state->compile_err->message;
        hs_free_compile_error(state->compile_err);
        LOG(FATAL) << error.str();
    }

    if (hs_alloc_scratch(state->database, &state->scratch) != HS_SUCCESS) {
        hs_free_database(state->database);
        LOG(FATAL) << "ERROR: Unable to allocate scratch space.";
    }

    // Ensure cleanup happens even if assertions fail
    DeferOp cleanup([&] {
        if (state->scratch != nullptr) {
            hs_free_scratch(state->scratch);
            state->scratch = nullptr;
        }
        if (state->database != nullptr) {
            hs_free_database(state->database);
            state->database = nullptr;
        }
    });

    // Test non-vectorized version (expected to be correct)
    auto r_ori = StringFunctions::regexp_replace_use_hyperscan(state.get(), columns);
    ASSERT_TRUE(r_ori.ok());
    auto ori_result = r_ori.value();

    // Both should produce "activity_60" and "activity_50"
    ASSERT_EQ(ori_result->debug_item(0), "'activity_60'");
    ASSERT_EQ(ori_result->debug_item(1), "'activity_50'");
}

// The tests above set use_hyperscan_vec by hand. This one checks that prepare() sets it for a fixed literal only.
TEST_F(StringFunctionRegexpReplaceTest, testPrepareUsesHyperscanVecForFixedLiteral) {
    auto use_hyperscan_vec = [](const std::string& pattern) {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns({nullptr, ColumnHelper::create_const_column<TYPE_VARCHAR>(pattern, 1), nullptr});
        EXPECT_OK(StringFunctions::regexp_replace_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
        const auto* state =
                reinterpret_cast<const StringFunctionsState*>(ctx->get_function_state(FunctionContext::FRAGMENT_LOCAL));
        const bool result = state->use_hyperscan_vec;
        EXPECT_OK(StringFunctions::regexp_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
        return result;
    };

    for (const std::string pattern : {"-", " ", "abc", "_package_", "a,b/c:d", "\u4e2d\u6587"}) {
        EXPECT_TRUE(use_hyperscan_vec(pattern)) << pattern;
    }
    for (const std::string pattern : {"", "_package_.*", ".*abc", "a.c", "a|b", "[0-9]", "a+", "^a", "a$", "\\d"}) {
        EXPECT_FALSE(use_hyperscan_vec(pattern)) << pattern;
    }
}

// All rows are scanned as one string, so the end of a row and the beginning of the next one can match together. Such a
// match must be ignored, and it must not hide the match at the beginning of the next row.
TEST_F(StringFunctionRegexpReplaceTest, testHyperscanVecMatchAcrossRows) {
    const ColumnPtr input = ColumnTestHelper::build_column<Slice>({"a", "aa", "", "a", "aa", "aaa", "b", "aaaa", "a"});
    const std::vector<std::string> expected{"'a'", "'X'", "''", "'a'", "'X'", "'Xa'", "'b'", "'XX'", "'a'"};
    for (bool enable_hyperscan_vec : {true, false}) {
        ASSIGN_OR_ABORT(auto result, regexp_replace(input, "aa", "X", enable_hyperscan_vec));
        ASSERT_EQ(expected.size(), result->size());
        for (size_t i = 0; i < expected.size(); i++) {
            ASSERT_EQ(expected[i], result->debug_item(i)) << "row " << i << ", vec " << enable_hyperscan_vec;
        }
    }
}

TEST_F(StringFunctionRegexpReplaceTest, testHyperscanVecSameAsRowByRow) {
    // Short rows of a few distinct characters give many matches that overlap, touch each other or cross rows.
    const std::vector<std::string> characters{"a", "b", "\u00e9", "\u4e2d"};
    constexpr size_t num_rows = 1000;
    std::mt19937 rng(0);
    std::vector<std::string> rows(num_rows);
    std::vector<uint8_t> nulls(num_rows);
    for (size_t i = 0; i < num_rows; i++) {
        for (size_t length = rng() % 7; length > 0; length--) {
            rows[i] += characters[rng() % characters.size()];
        }
        nulls[i] = rng() % 10 == 0;
    }
    const std::vector<Slice> slices(rows.begin(), rows.end());
    // NULL rows are usually empty, but they may still hold bytes. Only the first kind of column uses the vectorized path.
    std::vector<Slice> slices_with_empty_nulls = slices;
    for (size_t i = 0; i < num_rows; i++) {
        if (nulls[i]) {
            slices_with_empty_nulls[i] = Slice();
        }
    }
    const Columns inputs{ColumnTestHelper::build_column<Slice>(slices),
                         ColumnTestHelper::build_nullable_column<Slice>(slices_with_empty_nulls, nulls),
                         ColumnTestHelper::build_nullable_column<Slice>(slices, nulls),
                         ColumnHelper::create_const_column<TYPE_VARCHAR>("abaab", num_rows)};

    for (const std::string pattern : {"a", "aa", "aba", "abab", "\u4e2d", "\u00e9\u4e2d", "zzz"}) {
        for (const std::string rpl : {"", "x", "aa", "longer than sixteen bytes"}) {
            for (size_t k = 0; k < inputs.size(); k++) {
                ASSIGN_OR_ABORT(auto vec, regexp_replace(inputs[k], pattern, rpl, true));
                ASSIGN_OR_ABORT(auto row_by_row, regexp_replace(inputs[k], pattern, rpl, false));
                ASSERT_EQ(num_rows, vec->size());
                ASSERT_EQ(num_rows, row_by_row->size());
                for (size_t i = 0; i < num_rows; i++) {
                    ASSERT_EQ(row_by_row->debug_item(i), vec->debug_item(i))
                            << "input " << k << ", row " << i << ", pattern '" << pattern << "', rpl '" << rpl << "'";
                }
            }
        }
    }
}

// The bytes of a NULL row must not be replaced.
TEST_F(StringFunctionRegexpReplaceTest, testHyperscanVecSkipsNullPayload) {
    const ColumnPtr input = ColumnTestHelper::build_nullable_column<Slice>({"b", "aaaa", "a"}, {0, 1, 0});
    for (bool enable_hyperscan_vec : {true, false}) {
        ASSIGN_OR_ABORT(auto result, regexp_replace(input, "a", "XX", enable_hyperscan_vec));
        EXPECT_EQ("['b', NULL, 'XX']", result->debug_string());
        EXPECT_EQ(3, ColumnHelper::get_binary_column(result.get())->get_immutable_bytes().size());
    }
}

// hs_compile() takes a NUL-terminated string, so RE2 must handle a pattern with a NUL byte.
TEST_F(StringFunctionRegexpReplaceTest, testLiteralWithEmbeddedNul) {
    const std::string pattern("a\0b", 3);
    const ColumnPtr input = ColumnTestHelper::build_column<Slice>({"a", pattern, "ab"});
    for (bool enable_hyperscan_vec : {true, false}) {
        ASSIGN_OR_ABORT(auto result, regexp_replace(input, pattern, "X", enable_hyperscan_vec));
        EXPECT_EQ("['a', 'X', 'ab']", result->debug_string());
    }
}

// A nullable column can be shared while its data and null columns have only one owner. mutate() would return those two
// as they are when enable_cow_optimization is on, and a later change of the result would also change the input.
TEST_F(StringFunctionRegexpReplaceTest, testHyperscanVecResultDoesNotShareInput) {
    const bool saved = config::enable_cow_optimization;
    DeferOp restore([saved] { config::enable_cow_optimization = saved; });

    const ColumnPtr input = ColumnTestHelper::build_nullable_column<Slice>({"abc", "", "b"}, {0, 1, 0});
    const auto* nullable_input = down_cast<const NullableColumn*>(input.get());
    for (bool enable_cow_optimization : {true, false}) {
        config::enable_cow_optimization = enable_cow_optimization;
        for (const std::string pattern : {"zzz", "b"}) {
            ASSIGN_OR_ABORT(auto result, regexp_replace(input, pattern, "X", true));
            ASSERT_TRUE(result->is_nullable());
            const auto* nullable_result = down_cast<const NullableColumn*>(result.get());
            EXPECT_NE(nullable_input->data_column().get(), nullable_result->data_column().get()) << pattern;
            EXPECT_NE(nullable_input->null_column().get(), nullable_result->null_column().get()) << pattern;
            EXPECT_EQ(pattern == "b" ? "'aXc'" : "'abc'", result->debug_item(0));
            EXPECT_EQ("NULL", result->debug_item(1));
            EXPECT_EQ(pattern == "b" ? "'X'" : "'b'", result->debug_item(2));
        }
    }
}

} // namespace starrocks
