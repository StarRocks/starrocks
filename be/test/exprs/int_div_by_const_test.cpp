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

#include "exprs/int_div_by_const.h"

#include <gtest/gtest.h>

#include <limits>
#include <random>
#include <type_traits>
#include <vector>

#include "base/testutil/assert.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exprs/arithmetic_expr.h"
#include "exprs/arithmetic_operation.h"
#include "exprs/binary_function.h"
#include "exprs/math_functions.h"
#include "exprs/mock_vectorized_expr.h"

namespace starrocks {

namespace {

template <LogicalType Type>
using CppT = RunTimeCppType<Type>;

template <LogicalType Type, bool IsMod>
ColumnPtr generic_div_mod(const ColumnPtr& lhs, const ColumnPtr& rhs) {
    using Op = std::conditional_t<IsMod, ModOp, DivOp>;
    using Fn = VectorizedUnstrictBinaryFunction<ArithmeticRightZeroCheck<Type>, ArithmeticBinaryOperator<Op, Type>>;
    return Fn::template evaluate<Type>(lhs, rhs);
}

template <LogicalType Type>
ColumnPtr make_const(CppT<Type> value, size_t size) {
    return ColumnHelper::create_const_column<Type>(value, size);
}

// Two's-complement wrap without signed-overflow UB, for building dividends around MIN/MAX divisors.
template <typename T>
T wrapping_add(T a, int64_t b) {
    using U = std::make_unsigned_t<T>;
    return static_cast<T>(static_cast<U>(a) + static_cast<U>(b));
}

template <LogicalType Type>
std::vector<CppT<Type>> edge_values() {
    using T = CppT<Type>;
    constexpr T min = std::numeric_limits<T>::min();
    constexpr T max = std::numeric_limits<T>::max();
    std::vector<T> values = {0, 1, -1, 2, -2, 3, -3, 7, -7, 10, -10, 100, -100, min, T(min + 1), max, T(max - 1)};
    for (int shift = 1; shift < static_cast<int>(sizeof(T) * 8) - 1; ++shift) {
        values.push_back(T(T(1) << shift));
        values.push_back(T(-(T(1) << shift)));
        values.push_back(T((T(1) << shift) - 1));
        values.push_back(T((T(1) << shift) + 1));
    }
    if constexpr (sizeof(T) >= 4) {
        for (T v : {T(1000), T(3600), T(86400), T(3600000), T(86400000)}) {
            values.push_back(v);
            values.push_back(T(-v));
        }
    }
    return values;
}

template <LogicalType Type>
ColumnPtr make_dividends(std::mt19937_64& rng, const std::vector<CppT<Type>>& edges, CppT<Type> divisor,
                         bool nullable) {
    using T = CppT<Type>;
    auto data = RunTimeColumnType<Type>::create();
    for (T v : edges) {
        data->append(v);
    }
    const T twice = wrapping_add<T>(divisor, divisor);
    for (T v : {divisor, wrapping_add<T>(divisor, 1), wrapping_add<T>(divisor, -1),
                static_cast<T>(std::make_unsigned_t<T>(0) - static_cast<std::make_unsigned_t<T>>(divisor)), twice,
                wrapping_add<T>(twice, -1)}) {
        data->append(v);
    }
    std::uniform_int_distribution<int64_t> full(std::numeric_limits<T>::min(), std::numeric_limits<T>::max());
    std::uniform_int_distribution<int64_t> small(-1000000, 1000000);
    for (int i = 0; i < 2000; ++i) {
        data->append(static_cast<T>(i % 2 == 0 ? full(rng) : small(rng)));
    }
    if (!nullable) {
        return data;
    }
    auto nulls = NullColumn::create();
    std::bernoulli_distribution is_null(0.2);
    for (size_t i = 0; i < data->size(); ++i) {
        nulls->append(is_null(rng));
    }
    return NullableColumn::create(std::move(data), std::move(nulls));
}

template <LogicalType Type>
void assert_same_result(const ColumnPtr& expected, const ColumnPtr& actual, CppT<Type> divisor) {
    ASSERT_EQ(expected->size(), actual->size());
    ASSERT_EQ(expected->is_nullable(), actual->is_nullable());
    const auto* expected_data = ColumnHelper::cast_to_raw<Type>(ColumnHelper::get_data_column(expected.get()));
    const auto* actual_data = ColumnHelper::cast_to_raw<Type>(ColumnHelper::get_data_column(actual.get()));
    for (size_t i = 0; i < expected->size(); ++i) {
        ASSERT_EQ(expected->is_null(i), actual->is_null(i)) << "row " << i << " divisor " << int64_t(divisor);
        if (!expected->is_null(i)) {
            ASSERT_EQ(expected_data->immutable_data()[i], actual_data->immutable_data()[i])
                    << "row " << i << " divisor " << int64_t(divisor);
        }
    }
}

template <LogicalType Type>
void check_matches_generic_path() {
    using T = CppT<Type>;
    std::mt19937_64 rng(20261216 + Type);
    std::vector<T> divisors = edge_values<Type>();
    std::uniform_int_distribution<int64_t> full(std::numeric_limits<T>::min(), std::numeric_limits<T>::max());
    for (int i = 0; i < 200; ++i) {
        divisors.push_back(static_cast<T>(full(rng)));
    }
    const std::vector<T> edges = edge_values<Type>();
    for (T divisor : divisors) {
        if (divisor == 0 || divisor == -1) {
            continue;
        }
        for (bool nullable : {false, true}) {
            ColumnPtr lhs = make_dividends<Type>(rng, edges, divisor, nullable);
            ColumnPtr rhs = make_const<Type>(divisor, lhs->size());

            ColumnPtr quotient = int_div_mod_by_const<Type, false>(lhs, rhs);
            ASSERT_NE(nullptr, quotient);
            assert_same_result<Type>(generic_div_mod<Type, false>(lhs, rhs), quotient, divisor);

            ColumnPtr remainder = int_div_mod_by_const<Type, true>(lhs, rhs);
            ASSERT_NE(nullptr, remainder);
            assert_same_result<Type>(generic_div_mod<Type, true>(lhs, rhs), remainder, divisor);
        }
    }
}

} // namespace

TEST(IntDivByConstTest, matchesGenericPathTinyInt) {
    check_matches_generic_path<TYPE_TINYINT>();
}

TEST(IntDivByConstTest, matchesGenericPathSmallInt) {
    check_matches_generic_path<TYPE_SMALLINT>();
}

TEST(IntDivByConstTest, matchesGenericPathInt) {
    check_matches_generic_path<TYPE_INT>();
}

TEST(IntDivByConstTest, matchesGenericPathBigInt) {
    check_matches_generic_path<TYPE_BIGINT>();
}

TEST(IntDivByConstTest, keepsDividendNulls) {
    auto data = Int64Column::create();
    data->append_numbers(std::vector<int64_t>{7, 8, 9}.data(), 3 * sizeof(int64_t));
    auto nulls = NullColumn::create();
    nulls->append_numbers(std::vector<uint8_t>{0, 1, 0}.data(), 3);
    ColumnPtr lhs = NullableColumn::create(std::move(data), std::move(nulls));

    ColumnPtr quotient = int_div_mod_by_const<TYPE_BIGINT, false>(lhs, make_const<TYPE_BIGINT>(2, 3));
    ASSERT_NE(nullptr, quotient);
    ASSERT_FALSE(quotient->is_null(0));
    ASSERT_TRUE(quotient->is_null(1));
    ASSERT_FALSE(quotient->is_null(2));
    ASSERT_EQ(3, ColumnHelper::get_data_column(quotient.get())->get(0).get_int64());
    ASSERT_EQ(4, ColumnHelper::get_data_column(quotient.get())->get(2).get_int64());
}

TEST(IntDivByConstTest, fallsBackWhenNotApplicable) {
    auto lhs_data = Int64Column::create();
    lhs_data->append(std::numeric_limits<int64_t>::min());
    lhs_data->append(5);
    ColumnPtr lhs = std::move(lhs_data);

    ASSERT_EQ(nullptr, (int_div_mod_by_const<TYPE_BIGINT, false>(lhs, make_const<TYPE_BIGINT>(0, 2))));
    ASSERT_EQ(nullptr, (int_div_mod_by_const<TYPE_BIGINT, true>(lhs, make_const<TYPE_BIGINT>(-1, 2))));
    ASSERT_EQ(nullptr, (int_div_mod_by_const<TYPE_BIGINT, false>(lhs, ColumnHelper::create_const_null_column(2))));
    ASSERT_EQ(nullptr, (int_div_mod_by_const<TYPE_BIGINT, false>(make_const<TYPE_BIGINT>(10, 2),
                                                                 make_const<TYPE_BIGINT>(3, 2))));
    auto rhs_data = Int64Column::create();
    rhs_data->append(3);
    rhs_data->append(3);
    ASSERT_EQ(nullptr, (int_div_mod_by_const<TYPE_BIGINT, false>(lhs, std::move(rhs_data))));

    auto large_lhs = Int128Column::create();
    large_lhs->append(100);
    auto large_rhs = Int128Column::create();
    large_rhs->append(7);
    ASSERT_EQ(nullptr, (int_div_mod_by_const<TYPE_LARGEINT, false>(std::move(large_lhs),
                                                                   ConstColumn::create(std::move(large_rhs), 1))));
}

TEST(IntDivByConstTest, operatorsAndModFunctionUseFastPath) {
    std::mt19937_64 rng(7);
    const std::vector<int64_t> edges = edge_values<TYPE_BIGINT>();
    for (int64_t divisor : {int64_t(3600000), int64_t(-7), int64_t(1), std::numeric_limits<int64_t>::min()}) {
        ColumnPtr lhs = make_dividends<TYPE_BIGINT>(rng, edges, divisor, true);
        const size_t size = lhs->size();
        ColumnPtr const_rhs = make_const<TYPE_BIGINT>(divisor, size);
        ColumnPtr full_rhs = ColumnHelper::unpack_and_duplicate_const_column(size, const_rhs);

        for (auto opcode : {TExprOpcode::INT_DIVIDE, TExprOpcode::MOD}) {
            TExprNode node;
            node.opcode = opcode;
            node.child_type = TPrimitiveType::BIGINT;
            node.node_type = TExprNodeType::ARITHMETIC_EXPR;
            node.num_children = 2;
            node.__isset.opcode = true;
            node.__isset.child_type = true;
            node.type = gen_type_desc(TPrimitiveType::BIGINT);
            node.is_nullable = true;

            std::unique_ptr<Expr> fast_expr(VectorizedArithmeticExprFactory::from_thrift(node));
            MockExpr fast_lhs(node, lhs);
            MockExpr fast_rhs(node, const_rhs);
            fast_expr->add_child(&fast_lhs);
            fast_expr->add_child(&fast_rhs);

            std::unique_ptr<Expr> generic_expr(VectorizedArithmeticExprFactory::from_thrift(node));
            MockExpr generic_lhs(node, lhs);
            MockExpr generic_rhs(node, full_rhs);
            generic_expr->add_child(&generic_lhs);
            generic_expr->add_child(&generic_rhs);

            ASSIGN_OR_ABORT(ColumnPtr fast, fast_expr->evaluate_checked(nullptr, nullptr));
            ASSIGN_OR_ABORT(ColumnPtr generic, generic_expr->evaluate_checked(nullptr, nullptr));
            assert_same_result<TYPE_BIGINT>(generic, fast, divisor);
        }

        ASSIGN_OR_ABORT(ColumnPtr fast_mod, MathFunctions::mod<TYPE_BIGINT>(nullptr, {lhs, const_rhs}));
        ASSIGN_OR_ABORT(ColumnPtr generic_mod, MathFunctions::mod<TYPE_BIGINT>(nullptr, {lhs, full_rhs}));
        assert_same_result<TYPE_BIGINT>(generic_mod, fast_mod, divisor);
    }
}

} // namespace starrocks
