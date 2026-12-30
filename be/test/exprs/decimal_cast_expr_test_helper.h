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

#pragma once
#include <gtest/gtest.h>

#include <cmath>

#include "base/testutil/parallel_test.h"
#include "butil/time.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exprs/cast_expr.h"
#include "exprs/mock_vectorized_expr.h"
#include "types/logical_type.h"
#include "types/time_types.h"

namespace starrocks {

template <LogicalType Type>
class VerbatimVectorizedExpr : public MockCostExpr {
public:
    VerbatimVectorizedExpr(const TExprNode& t, ColumnPtr column) : MockCostExpr(t), column(column) {}
    StatusOr<ColumnPtr> evaluate_checked(ExprContext* context, Chunk* ptr) override { return column; }

private:
    ColumnPtr column;
};

static void compare_decimal_string(const std::string& expect, const std::string& actual, int scale) {
    if (actual.size() == expect.size()) {
        ASSERT_EQ(actual, expect);
    } else {
        std::cout << "expect=" << expect << ", actual=" << actual << std::endl;
        ASSERT_EQ(actual.size() - scale - 1, expect.size());
        ASSERT_EQ(actual.substr(0, actual.size() - scale - 1), expect);
        ASSERT_EQ(actual[expect.size()], '.');
        ASSERT_EQ(actual.substr(expect.size() + 1), std::string(scale, '0'));
    }
}
// CastTestCase:
// item 0-2: input precision, scale and value in string format
// item 3-5: output precision, scale and value in string format
// item 6: nullable
using CastTestCase = std::tuple<int, int, std::string, int, int, std::string, bool>;
using CastTestCaseArray = std::vector<CastTestCase>;

enum ColumnPackedType {
    SIMPLE,
    CONST_NULL,
    CONST,
    NULLABLE,
};
// create a packed column
template <LogicalType Type, ColumnPackedType PackedType, typename... Args>
ColumnPtr create_column(RunTimeCppType<Type> value, size_t front_fill_size, size_t rear_fill_size, Args&&... args) {
    MutableColumnPtr column;
    auto rows_num = front_fill_size + 1 + rear_fill_size;
    if constexpr (ColumnPackedType::CONST_NULL == PackedType) {
        column = ColumnHelper::create_const_null_column(rows_num);
    } else if constexpr (ColumnPackedType::CONST == PackedType) {
        auto data_column = RunTimeColumnType<Type>::create(std::forward<Args>(args)...);
        data_column->reserve(1);
        data_column->append_datum(Datum(value));
        column = ConstColumn::create(std::move(data_column), rows_num);
    } else if constexpr (ColumnPackedType::NULLABLE == PackedType) {
        auto data_column = RunTimeColumnType<Type>::create(std::forward<Args>(args)...);
        auto nulls = NullColumn::create();
        column = NullableColumn::create(std::move(data_column), std::move(nulls));
        column->reserve(rows_num);
        column->append_nulls(front_fill_size);
        column->append_datum(Datum(value));
        column->append_nulls(rear_fill_size);
    } else {
        column = RunTimeColumnType<Type>::create(std::forward<Args>(args)...);
        column->reserve(rows_num);
        for (auto i = 0; i < rows_num; ++i) {
            column->append_datum(Datum(value));
        }
    }
    return std::move(column);
}

<<<<<<< HEAD
// vectorized cast
template <LogicalType FromType>
ColumnPtr cast(ColumnPtr from_column, TypeDescriptor const& from_type, TypeDescriptor const& to_type) {
=======
// vectorized cast; check_decimal_precision: an explicit cast, which the FE marks to check the precision of a DECIMAL;
// keep_decimal_overflow: a cast to the type of a column whose sink checks its DECIMAL values
template <LogicalType FromType>
ColumnPtr cast(ColumnPtr from_column, TypeDescriptor const& from_type, TypeDescriptor const& to_type,
               bool check_decimal_precision = false, bool keep_decimal_overflow = false) {
>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
    TExprNode from_node;
    from_node.node_type = TExprNodeType::CAST_EXPR;
    from_type.to_thrift(&from_node.type);
    VerbatimVectorizedExpr<FromType> from_expr(from_node, from_column);
    TExprNode cast_node;
    cast_node.node_type = TExprNodeType::CAST_EXPR;
    to_type.to_thrift(&cast_node.type);
    cast_node.child_type = to_thrift(FromType);
<<<<<<< HEAD
=======
    if (check_decimal_precision) {
        cast_node.__set_cast_decimal_check_precision(true);
    }
    if (keep_decimal_overflow) {
        cast_node.__set_cast_keep_decimal_overflow(true);
    }
>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
    auto cast_expr = std::unique_ptr<Expr>(VectorizedCastExprFactory::from_thrift(cast_node));
    cast_expr->add_child(&from_expr);
    return cast_expr->evaluate(nullptr, nullptr);
}

template <LogicalType FromType, LogicalType ToType, ColumnPackedType PackedType>
ColumnPtr cast(RunTimeCppType<FromType> const& value, TypeDescriptor const& from_type, TypeDescriptor const& to_type,
               [[maybe_unused]] int front_fill_size, [[maybe_unused]] int rear_fill_size) {
    TExprNode from_node;
    from_node.node_type = TExprNodeType::CAST_EXPR;
    from_type.to_thrift(&from_node.type);
    ColumnPtr from_column;
    if constexpr (lt_is_decimal<FromType>) {
        from_column = create_column<FromType, PackedType>(value, front_fill_size, rear_fill_size, from_type.precision,
                                                          from_type.scale);
    } else {
        from_column = create_column<FromType, PackedType>(value, front_fill_size, rear_fill_size);
    }
    return cast<FromType>(from_column, from_type, to_type);
}

template <LogicalType FromType, LogicalType ToType, ColumnPackedType PackedType>
ColumnPtr cast_single_test_case(CastTestCase const& test_case, size_t front_fill_size, size_t rear_fill_size) {
    [[maybe_unused]] auto input_precision = std::get<0>(test_case);
    [[maybe_unused]] auto input_scale = std::get<1>(test_case);
    auto input_value = std::get<2>(test_case);

    [[maybe_unused]] auto output_precision = std::get<3>(test_case);
    [[maybe_unused]] auto output_scale = std::get<4>(test_case);
    TypeDescriptor from_type = TypeDescriptor::from_logical_type(FromType, input_precision, input_scale);
    TypeDescriptor to_type = TypeDescriptor::from_logical_type(ToType, output_precision, output_scale);

    auto s = Slice{input_value.c_str(), input_value.size()};
    auto from_column =
            cast<TYPE_VARCHAR, FromType, PackedType>(s, TYPE_VARCHAR_DESC, from_type, front_fill_size, rear_fill_size);
    auto to_column = cast<FromType>(from_column, from_type, to_type);
    auto str_column = cast<ToType>(to_column, to_type, TYPE_VARCHAR_DESC);
    return str_column;
}

template <LogicalType FromType, LogicalType ToType>
void test_cast_const_null(CastTestCase const& tc, size_t front_fill_size, size_t rear_fill_size) {
    auto column =
            cast_single_test_case<FromType, ToType, ColumnPackedType::CONST_NULL>(tc, front_fill_size, rear_fill_size);
    ASSERT_TRUE(column->is_constant() && column->only_null());
}

template <LogicalType Type, typename = guard::Guard>
struct CastParamCppTypeTrait {
    using type = RunTimeCppType<Type>;
};
template <LogicalType Type>
struct CastParamCppTypeTrait<Type, StringLTGuard<Type>> {
    using type = std::string;
};

template <LogicalType Type>
struct CastParamCppTypeTrait<Type, DecimalV2LTGuard<Type>> {
    using type = int128_t;
};

template <LogicalType Type>
using CastParamCppType = typename CastParamCppTypeTrait<Type>::type;

template <LogicalType FromType, LogicalType ToType>
CastParamCppType<ToType> cast_value(CastParamCppType<FromType> const& value, int from_precision, int from_scale,
                                    int to_precision, int to_scale) {
    TypeDescriptor from_type = TypeDescriptor::from_logical_type(FromType, from_precision, from_scale);
    TypeDescriptor to_type = TypeDescriptor::from_logical_type(ToType, to_precision, to_scale);
    ColumnPtr column = cast<FromType, ToType, CONST>(RunTimeCppType<FromType>(value), from_type, to_type, 0, 0);
    DCHECK(column->is_constant() && !column->only_null());
    RunTimeCppType<ToType> result = ColumnHelper::get_const_value<ToType>(column);
    if constexpr (lt_is_string<ToType>) {
        return result.to_string();
    } else if constexpr (lt_is_decimalv2<ToType>) {
        return result.value();
    } else {
        return result;
    }
}

VALUE_GUARD(LogicalType, RelativeErrorLTGuard, lt_is_relative_error, TYPE_DECIMAL128, TYPE_FLOAT, TYPE_DOUBLE,
            TYPE_DECIMALV2)
template <LogicalType Type>
void assert_equal(std::string const& expect, std::string const& actual, [[maybe_unused]] int precision,
                  [[maybe_unused]] int scale) {
    if constexpr (lt_is_boolean<Type>) {
        std::string actual0 = std::string(actual == "1" ? "true" : "false");
        ASSERT_EQ(expect, actual0);
    } else if constexpr (lt_is_relative_error<Type>) {
        using CppType = CastParamCppType<Type>;
        auto expect_value = cast_value<TYPE_VARCHAR, Type>(expect, -1, -1, precision, scale);
        auto actual_value = cast_value<TYPE_VARCHAR, Type>(actual, -1, -1, precision, scale);
        auto delta = (expect_value - actual_value);
        double epsilon = std::abs(double(delta)) / double(expect_value + (expect_value == CppType(0)));
        ASSERT_TRUE(epsilon < 0.0000001);
    } else {
        compare_decimal_string(expect, actual, scale);
    }
}
template <LogicalType FromType, LogicalType ToType>
void test_cast_const(CastTestCase const& tc, size_t front_fill_size, size_t rear_fill_size) {
    auto column = cast_single_test_case<FromType, ToType, ColumnPackedType::CONST>(tc, front_fill_size, rear_fill_size);
    ASSERT_TRUE(column->is_constant() && !column->only_null());
    auto actual = ColumnHelper::get_const_value<TYPE_VARCHAR>(column).to_string();
    int precision = std::get<3>(tc);
    int scale = std::get<4>(tc);
    std::string expect = std::get<5>(tc);
    assert_equal<ToType>(expect, actual, precision, scale);
}

template <LogicalType FromType, LogicalType ToType>
void test_cast_nullable(CastTestCase const& tc, size_t front_fill_size, size_t rear_fill_size) {
    auto column =
            cast_single_test_case<FromType, ToType, ColumnPackedType::NULLABLE>(tc, front_fill_size, rear_fill_size);
    ASSERT_TRUE(column->is_nullable());
    auto data_column = ColumnHelper::get_data_column(column.get());
    auto binary_column = down_cast<const BinaryColumn*>(data_column);
    auto actual = binary_column->get_slice(front_fill_size).to_string();
    int precision = std::get<3>(tc);
    int scale = std::get<4>(tc);
    std::string expect = std::get<5>(tc);
    assert_equal<ToType>(expect, actual, precision, scale);
}

template <LogicalType FromType, LogicalType ToType>
void test_cast_simple(CastTestCase const& tc, size_t front_fill_size, size_t rear_fill_size) {
    auto column =
            cast_single_test_case<FromType, ToType, ColumnPackedType::SIMPLE>(tc, front_fill_size, rear_fill_size);
    ASSERT_TRUE(column->is_binary() && !column->is_constant() && !column->only_null() && !column->is_nullable());
    auto binary_column = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(column);
    auto actual = binary_column->get_slice(front_fill_size).to_string();
    int precision = std::get<3>(tc);
    int scale = std::get<4>(tc);
    std::string expect = std::get<5>(tc);
    assert_equal<ToType>(expect, actual, precision, scale);
}
template <LogicalType FromType, LogicalType ToType, ColumnPackedType PackedType>
void test_cast_fail(CastTestCase const& tc, size_t front_fill_size, size_t rear_fill_size) {
    auto column = cast_single_test_case<FromType, ToType, PackedType>(tc, front_fill_size, rear_fill_size);
    ASSERT_TRUE((column->is_constant() && column->only_null()) ||
                (column->is_nullable() && ColumnHelper::count_nulls(column) == column->size()));
}

template <LogicalType FromType, LogicalType ToType>
void test_cast_all(CastTestCaseArray const& test_cases) {
    size_t front_fill_size = 19;
    size_t rear_fill_size = 37;
    int i = -1;
    for (auto& tc : test_cases) {
        ++i;
        VLOG(10) << "test#" << i << ": input_precision=" << std::get<0>(tc) << ", input_scale=" << std::get<1>(tc)
                 << ", input_value=" << std::get<2>(tc) << ", output_precision=" << std::get<3>(tc)
                 << ", output_scale=" << std::get<4>(tc) << ", output_value=" << std::get<5>(tc) << std::endl;

        test_cast_const_null<FromType, ToType>(tc, front_fill_size, rear_fill_size);
        test_cast_simple<FromType, ToType>(tc, front_fill_size, rear_fill_size);
        test_cast_const<FromType, ToType>(tc, front_fill_size, rear_fill_size);
        test_cast_nullable<FromType, ToType>(tc, front_fill_size, rear_fill_size);
    }
}

template <LogicalType FromType, LogicalType ToType>
void test_cast_all_fail(CastTestCaseArray const& test_cases) {
    size_t front_fill_size = 19;
    size_t rear_fill_size = 37;
    int i = -1;
    for (auto& tc : test_cases) {
        ++i;
        VLOG(10) << "fail_test#" << i << ": input_precision=" << std::get<0>(tc) << ", input_scale=" << std::get<1>(tc)
                 << ", input_value=" << std::get<2>(tc) << ", output_precision=" << std::get<3>(tc)
                 << ", output_scale=" << std::get<4>(tc) << ", output_value=" << std::get<5>(tc) << std::endl;

        test_cast_fail<FromType, ToType, ColumnPackedType::SIMPLE>(tc, front_fill_size, rear_fill_size);
        test_cast_fail<FromType, ToType, ColumnPackedType::CONST_NULL>(tc, front_fill_size, rear_fill_size);
        test_cast_fail<FromType, ToType, ColumnPackedType::CONST>(tc, front_fill_size, rear_fill_size);
        test_cast_fail<FromType, ToType, ColumnPackedType::NULLABLE>(tc, front_fill_size, rear_fill_size);
    }
}

} // namespace starrocks
