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

#include <fmt/format.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <vector>

#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "exprs/condition_expr.h"
#include "exprs/expr_factory.h"
#include "exprs/mock_vectorized_expr.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

using OptString = std::optional<std::string>;

// A VARCHAR column of |values|; nullable when |nullable|, else none of them may be NULL.
static ColumnPtr strings_column(const std::vector<OptString>& values, bool nullable) {
    auto data = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (const auto& v : values) {
        data->append(Slice(v.value_or("")));
        nulls->append(v.has_value() ? 0 : 1);
    }
    if (!nullable) {
        return data;
    }
    return NullableColumn::create(std::move(data), std::move(nulls));
}

// |rows| strings of varied lengths, NULL on the rows that null_every > 0 divides.
static std::vector<OptString> strings_of(size_t rows, size_t seed, size_t null_every) {
    std::vector<OptString> values;
    for (size_t i = 0; i < rows; ++i) {
        if (null_every > 0 && i % null_every == 0) {
            values.emplace_back(std::nullopt);
        } else {
            values.emplace_back(std::string((i * seed) % 23, static_cast<char>('a' + (i + seed) % 26)) +
                                std::to_string(i % 7));
        }
    }
    return values;
}

static ColumnPtr const_string_column(const std::string& value, size_t rows) {
    auto data = BinaryColumn::create();
    data->append(Slice(value));
    return ConstColumn::create(std::move(data), rows);
}

static void assert_strings_eq(const std::vector<OptString>& expected, const ColumnPtr& actual) {
    ASSERT_EQ(expected.size(), actual->size());
    for (size_t i = 0; i < expected.size(); ++i) {
        OptString value;
        if (!actual->is_null(i)) {
            value = actual->get(i).get_slice().to_string();
        }
        ASSERT_EQ(expected[i], value) << "row " << i;
    }
}

class VectorizedIfExprTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::INT;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BIGINT);
        tttype_desc.emplace_back(expr_node.type);

        TTypeDesc ttype_desc;
        ttype_desc.__isset.types = true;
        ttype_desc.types.emplace_back();
        ttype_desc.types.back().__set_type(TTypeNodeType::ARRAY);
        ttype_desc.types.emplace_back();
        ttype_desc.types.back().__set_type(TTypeNodeType::SCALAR);
        ttype_desc.types.back().__set_scalar_type(TScalarType());
        ttype_desc.types.back().scalar_type.__set_type(TPrimitiveType::INT);
        ttype_desc.types.back().scalar_type.__set_len(10);
        tttype_desc.emplace_back(ttype_desc);
    }

private:
    std::vector<TTypeDesc> tttype_desc;
    TExprNode expr_node;
};

TEST_F(VectorizedIfExprTest, ifArray) {
    expr_node.type = tttype_desc[1];
    auto expr = VectorizedConditionExprFactory::create_if_expr(expr_node);
    std::unique_ptr<Expr> expr_ptr(expr);

    auto target = ColumnTestHelper::build_column<uint8_t>({0, 1, 0});
    auto cond = MockExpr(TYPE_BOOLEAN_DESC, target);

    auto array0 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    array0->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)12)});          // [NULL, 12]
    auto array_expr0 = MockExpr(TYPE_ARRAY_INT_DESC, array0);

    auto array1 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
    array1->append_datum(DatumArray{Datum((int32_t)11), Datum((int32_t)41)}); // [11,41]
    array1->append_datum(DatumArray{Datum(), Datum()});                       // [NULL, NULL]
    array1->append_datum(DatumArray{Datum(), Datum((int32_t)1)});             // [NULL, 1]
    auto array_expr1 = MockExpr(TYPE_ARRAY_INT_DESC, array1);

    expr->_children.emplace_back(&cond);
    expr->_children.emplace_back(&array_expr0);
    expr->_children.emplace_back(&array_expr1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        if (ptr->is_nullable()) {
            ptr = down_cast<const NullableColumn*>(ptr.get())->data_column();
        }
        ASSERT_TRUE(ptr->is_array());
        ASSERT_TRUE(array1->equals(0, *ptr, 0));
        ASSERT_TRUE(array0->equals(1, *ptr, 1));
        ASSERT_TRUE(array1->equals(2, *ptr, 2));
    }
}

TEST_F(VectorizedIfExprTest, ifConstTrue) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TYPE_BIGINT_DESC);

        MockConstVectorizedExpr<TYPE_BOOLEAN> bol(expr_node, true);
        MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        expr->_children.emplace_back(&bol);
        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
            ASSERT_TRUE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_BIGINT>(ptr);
            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(10, v->get_data()[j]);
            }
        }
    }
}

TEST_F(VectorizedIfExprTest, ifAllFalse) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TYPE_BIGINT_DESC);

        MockVectorizedExpr<TYPE_BOOLEAN> bol(expr_node, 10, false);
        MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        expr->_children.emplace_back(&bol);
        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
            ASSERT_TRUE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_BIGINT>(ptr);
            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(20, v->get_data()[j]);
            }
        }
    }
}

TEST_F(VectorizedIfExprTest, ifNull) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TYPE_BIGINT_DESC);

        MockMultiVectorizedExpr<TYPE_BOOLEAN> bol(expr_node, 10, true, false);
        MockNullVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockNullVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        expr->_children.emplace_back(&bol);
        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
            ASSERT_TRUE(ptr->is_nullable());
            ASSERT_FALSE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_BIGINT>(
                    ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
            for (int j = 0; j < ptr->size(); ++j) {
                if (j % 2 == 0) {
                    ASSERT_FALSE(ptr->is_null(j));
                    ASSERT_EQ(10, v->get_data()[j]);
                } else {
                    ASSERT_TRUE(ptr->is_null(j));
                }
            }
        }
    }
}

TEST_F(VectorizedIfExprTest, ifNullRightConst) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TYPE_BIGINT_DESC);

        MockMultiVectorizedExpr<TYPE_BOOLEAN> bol(expr_node, 10, true, false);
        MockNullVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockConstVectorizedExpr<TYPE_BIGINT> col2(expr_node, 20);

        expr->_children.emplace_back(&bol);
        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
            ASSERT_TRUE(ptr->is_nullable());
            ASSERT_FALSE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_BIGINT>(
                    ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
            for (int j = 0; j < ptr->size(); ++j) {
                if (j % 2 == 0) {
                    ASSERT_FALSE(ptr->is_null(j));
                    ASSERT_EQ(10, v->get_data()[j]);
                } else {
                    ASSERT_FALSE(ptr->is_null(j));
                    ASSERT_EQ(20, v->get_data()[j]);
                }
            }
        }
    }
}

// if, ifnull and nullif collect a string result as slices of their inputs and append it at once: check them row by
// row over nullable and constant inputs.
TEST_F(VectorizedIfExprTest, stringResultsMatchRowByRow) {
    constexpr size_t kRows = 4096;
    TExprNode node = expr_node;
    node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    const auto with_nulls = strings_of(kRows, 3, 5);
    const auto without_nulls = strings_of(kRows, 7, 0);
    const auto other_with_nulls = strings_of(kRows, 13, 4);
    // Equal to with_nulls on every third row, for nullif.
    auto partly_equal = strings_of(kRows, 11, 9);
    for (size_t i = 0; i < kRows; i += 3) {
        partly_equal[i] = with_nulls[i];
    }

    auto cond_value = [](bool nullable, size_t i) -> std::optional<bool> {
        if (nullable && i % 11 == 0) {
            return std::nullopt;
        }
        return i % 3 == 1;
    };
    auto cond_column = [&](bool nullable) -> ColumnPtr {
        auto data = BooleanColumn::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < kRows; ++i) {
            auto v = cond_value(nullable, i);
            data->append(v.value_or(false));
            nulls->append(v.has_value() ? 0 : 1);
        }
        if (!nullable) {
            return data;
        }
        return NullableColumn::create(std::move(data), std::move(nulls));
    };
    auto evaluate = [&](Expr* expr, std::vector<ColumnPtr> inputs, const std::vector<TypeDescriptor>& types) {
        std::vector<std::unique_ptr<MockExpr>> children;
        for (size_t i = 0; i < inputs.size(); ++i) {
            children.emplace_back(std::make_unique<MockExpr>(types[i], inputs[i]));
            expr->_children.emplace_back(children.back().get());
        }
        return expr->evaluate(nullptr, nullptr);
    };

    for (bool cond_nullable : {false, true}) {
        for (bool lhs_nullable : {false, true}) {
            for (bool rhs_const : {false, true}) {
                SCOPED_TRACE(fmt::format("if: cond_nullable={} lhs_nullable={} rhs_const={}", cond_nullable,
                                         lhs_nullable, rhs_const));
                const auto& lhs = lhs_nullable ? with_nulls : without_nulls;
                std::vector<OptString> expected;
                for (size_t i = 0; i < kRows; ++i) {
                    auto cond = cond_value(cond_nullable, i);
                    expected.emplace_back(cond.value_or(false) ? lhs[i]
                                                               : (rhs_const ? OptString("else") : other_with_nulls[i]));
                }
                std::unique_ptr<Expr> expr(VectorizedConditionExprFactory::create_if_expr(node));
                auto result = evaluate(
                        expr.get(),
                        {cond_column(cond_nullable), strings_column(lhs, lhs_nullable),
                         rhs_const ? const_string_column("else", kRows) : strings_column(other_with_nulls, true)},
                        {TYPE_BOOLEAN_DESC, TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
                assert_strings_eq(expected, result);
            }
        }
    }

    for (bool rhs_const : {false, true}) {
        SCOPED_TRACE(fmt::format("ifnull: rhs_const={}", rhs_const));
        std::vector<OptString> expected;
        for (size_t i = 0; i < kRows; ++i) {
            expected.emplace_back(with_nulls[i].has_value() ? with_nulls[i]
                                                            : (rhs_const ? OptString("dflt") : other_with_nulls[i]));
        }
        std::unique_ptr<Expr> expr(VectorizedConditionExprFactory::create_if_null_expr(node));
        auto result = evaluate(expr.get(),
                               {strings_column(with_nulls, true), rhs_const ? const_string_column("dflt", kRows)
                                                                            : strings_column(other_with_nulls, true)},
                               {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
        assert_strings_eq(expected, result);
    }

    {
        SCOPED_TRACE("nullif");
        std::vector<OptString> expected;
        for (size_t i = 0; i < kRows; ++i) {
            const bool equal =
                    with_nulls[i].has_value() && partly_equal[i].has_value() && *with_nulls[i] == *partly_equal[i];
            expected.emplace_back(equal ? std::nullopt : with_nulls[i]);
        }
        std::unique_ptr<Expr> expr(VectorizedConditionExprFactory::create_null_if_expr(node));
        auto result = evaluate(expr.get(), {strings_column(with_nulls, true), strings_column(partly_equal, true)},
                               {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC});
        assert_strings_eq(expected, result);
    }
}

} // namespace starrocks
