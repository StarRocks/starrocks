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

#include "exprs/agg/helpers/math_helpers.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <string>
#include <vector>

namespace starrocks {

namespace {

ublas::matrix<double> make_matrix(const std::vector<std::vector<double>>& rows) {
    ublas::matrix<double> m(rows.size(), rows.empty() ? 0 : rows[0].size());
    for (size_t i = 0; i < rows.size(); ++i) {
        for (size_t j = 0; j < rows[i].size(); ++j) {
            m(i, j) = rows[i][j];
        }
    }
    return m;
}

} // namespace

TEST(MathHelpersTest, invertsANonSingularMatrix) {
    auto input = make_matrix({{4, 7}, {2, 6}});
    ublas::matrix<double> inverse;
    std::vector<size_t> nan_index;
    ASSERT_TRUE(MathHelpers::invert_matrix(input, inverse, nan_index));
    EXPECT_TRUE(nan_index.empty());
    auto expected = make_matrix({{0.6, -0.7}, {-0.2, 0.4}});
    ASSERT_EQ(2, inverse.size1());
    ASSERT_EQ(2, inverse.size2());
    for (size_t i = 0; i < 2; ++i) {
        for (size_t j = 0; j < 2; ++j) {
            EXPECT_NEAR(expected(i, j), inverse(i, j), 1e-12) << i << "," << j;
        }
    }
}

// The second row and column are twice the first: that variable is dropped, its row and column of the inverse are
// NaN, and the rest is the inverse of what remains.
TEST(MathHelpersTest, dropsACollinearColumn) {
    auto input = make_matrix({{1, 2, 0}, {2, 4, 0}, {0, 0, 4}});
    ublas::matrix<double> inverse;
    std::vector<size_t> nan_index;
    ASSERT_TRUE(MathHelpers::invert_matrix(input, inverse, nan_index));
    ASSERT_EQ(std::vector<size_t>{1}, nan_index);
    ASSERT_EQ(3, inverse.size1());
    ASSERT_EQ(3, inverse.size2());
    EXPECT_DOUBLE_EQ(1, inverse(0, 0));
    EXPECT_DOUBLE_EQ(0, inverse(0, 2));
    EXPECT_DOUBLE_EQ(0, inverse(2, 0));
    EXPECT_DOUBLE_EQ(0.25, inverse(2, 2));
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_TRUE(std::isnan(inverse(1, i))) << i;
        EXPECT_TRUE(std::isnan(inverse(i, 1))) << i;
    }

    // The overload without nan_index gives the same inverse.
    ublas::matrix<double> same;
    ASSERT_TRUE(MathHelpers::invert_matrix(input, same));
    EXPECT_DOUBLE_EQ(0.25, same(2, 2));
}

TEST(MathHelpersTest, zeroMatrixHasNoInvertiblePart) {
    auto input = make_matrix({{0}});
    ublas::matrix<double> inverse;
    std::vector<size_t> nan_index;
    ASSERT_TRUE(MathHelpers::invert_matrix(input, inverse, nan_index));
    EXPECT_EQ(std::vector<size_t>{0}, nan_index);
    ASSERT_EQ(1, inverse.size1());
    EXPECT_TRUE(std::isnan(inverse(0, 0)));
}

TEST(MathHelpersTest, debugMatrix) {
    EXPECT_EQ("[[1.00,2.50],[-3.00,4.00]]", MathHelpers::debug_matrix(make_matrix({{1, 2.5}, {-3, 4}})));
    EXPECT_EQ("[[7.00]]", MathHelpers::debug_matrix(make_matrix({{7}})));
}

TEST(MathHelpersTest, toStringWithPrecision) {
    // Padded to 12 characters and always ends with a separating space.
    EXPECT_EQ("1.500000    ", MathHelpers::to_string_with_precision(1.5));
    EXPECT_EQ("42          ", MathHelpers::to_string_with_precision(42));
    // Too long for the column: scientific notation with 4 digits.
    EXPECT_EQ("1.2346e+08  ", MathHelpers::to_string_with_precision(123456789.0));
    // Without scientific notation the long value is kept, followed by a space.
    EXPECT_EQ("123456789.000000 ", MathHelpers::to_string_with_precision<false>(123456789.0));
    // Trailing fractional zeros, and then the decimal point, are removed.
    EXPECT_EQ("2.5         ", (MathHelpers::to_string_with_precision<false, true>(2.5)));
    EXPECT_EQ("3           ", (MathHelpers::to_string_with_precision<false, true>(3.0)));
    // A non-positive precision keeps the stream's default format.
    EXPECT_EQ("0.25 ", MathHelpers::to_string_with_precision(0.25, 4, 0));
}

} // namespace starrocks
