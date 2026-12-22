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

#include <memory>
#include <vector>

#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "column/container_resource.h"
#include "column/fixed_length_column.h"
#include "common/config_local_io_fwd.h"
#include "exprs/condition_expr.h"
#include "exprs/expr_factory.h"
#include "exprs/mock_vectorized_expr.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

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

// An INT column that views the values |owner| keeps, as a column read from the page cache does.
static Int32Column::MutablePtr viewed_int_column(const std::shared_ptr<std::vector<int32_t>>& owner) {
    auto column = Int32Column::create();
    column->append_numbers(ContainerResource(owner, owner->data(), owner->size() * sizeof(int32_t)));
    return column;
}

// if() reads the values of its inputs where they are: it neither copies the values of a column that views them nor
// changes the column.
TEST_F(VectorizedIfExprTest, ifReadsViewedColumnsInPlace) {
    const bool old_zero_copy = config::enable_zero_copy_from_page_cache;
    config::enable_zero_copy_from_page_cache = true;
    DeferOp restore_zero_copy([old_zero_copy] { config::enable_zero_copy_from_page_cache = old_zero_copy; });

    constexpr size_t kRows = 4096;
    auto values0 = std::make_shared<std::vector<int32_t>>(kRows);
    auto values1 = std::make_shared<std::vector<int32_t>>(kRows);
    std::vector<uint8_t> conds(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        (*values0)[i] = static_cast<int32_t>(i);
        (*values1)[i] = -static_cast<int32_t>(i) - 1;
        conds[i] = (i * 7) % 3 == 0;
    }
    constexpr int32_t kConst = 7;

    // 0: if(cond, col0, col1), 1: if(cond, col0, 7), 2: if(cond, 7, col1)
    for (int shape = 0; shape < 3; ++shape) {
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        std::unique_ptr<Expr> expr(VectorizedConditionExprFactory::create_if_expr(expr_node));

        ColumnPtr col0 = viewed_int_column(values0);
        ColumnPtr col1 = viewed_int_column(values1);
        ASSERT_EQ(values0->data(), down_cast<const Int32Column*>(col0.get())->immutable_data().data());

        auto cond = MockExpr(TYPE_BOOLEAN_DESC, ColumnTestHelper::build_column<uint8_t>(conds));
        auto lhs =
                MockExpr(TYPE_INT_DESC, shape == 2 ? ColumnHelper::create_const_column<TYPE_INT>(kConst, kRows) : col0);
        auto rhs =
                MockExpr(TYPE_INT_DESC, shape == 1 ? ColumnHelper::create_const_column<TYPE_INT>(kConst, kRows) : col1);
        expr->_children.emplace_back(&cond);
        expr->_children.emplace_back(&lhs);
        expr->_children.emplace_back(&rhs);

        ColumnPtr result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kRows, result->size());
        const auto data = down_cast<const Int32Column*>(ColumnHelper::get_data_column(result.get()))->immutable_data();
        for (size_t i = 0; i < kRows; ++i) {
            const int32_t when_true = shape == 2 ? kConst : (*values0)[i];
            const int32_t when_false = shape == 1 ? kConst : (*values1)[i];
            ASSERT_EQ(conds[i] ? when_true : when_false, data[i]) << "shape " << shape << " row " << i;
        }
        ASSERT_EQ(values0->data(), down_cast<const Int32Column*>(col0.get())->immutable_data().data());
        ASSERT_EQ(values1->data(), down_cast<const Int32Column*>(col1.get())->immutable_data().data());
        expr->_children.clear();
    }
}

// if(b, b, c) over a BOOLEAN column b that views its values: the selector is written through get_data() before the
// inputs are read, so reading b as an input sees the values the selector holds after that.
TEST_F(VectorizedIfExprTest, ifReadsViewedSelectorAsInput) {
    const bool old_zero_copy = config::enable_zero_copy_from_page_cache;
    config::enable_zero_copy_from_page_cache = true;
    DeferOp restore_zero_copy([old_zero_copy] { config::enable_zero_copy_from_page_cache = old_zero_copy; });

    constexpr size_t kRows = 4096;
    auto b_values = std::make_shared<std::vector<uint8_t>>(kRows);
    auto c_values = std::make_shared<std::vector<uint8_t>>(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        (*b_values)[i] = (i * 7) % 3 == 0;
        (*c_values)[i] = i % 5 == 0;
    }
    // The column holds the only reference to b's values, so dropping its view frees them: a view of them taken
    // before that is a use after free under ASAN.
    const std::vector<uint8_t> expected_b = *b_values;
    auto b = BooleanColumn::create();
    b->append_numbers(ContainerResource(b_values, b_values->data(), kRows));
    b_values.reset();
    auto c = BooleanColumn::create();
    c->append_numbers(ContainerResource(c_values, c_values->data(), kRows));
    ColumnPtr b_column = std::move(b);
    ColumnPtr c_column = std::move(c);

    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    std::unique_ptr<Expr> expr(VectorizedConditionExprFactory::create_if_expr(expr_node));
    auto cond = MockExpr(TYPE_BOOLEAN_DESC, b_column);
    auto lhs = MockExpr(TYPE_BOOLEAN_DESC, b_column);
    auto rhs = MockExpr(TYPE_BOOLEAN_DESC, c_column);
    expr->_children.emplace_back(&cond);
    expr->_children.emplace_back(&lhs);
    expr->_children.emplace_back(&rhs);

    ColumnPtr result = expr->evaluate(nullptr, nullptr);
    ASSERT_EQ(kRows, result->size());
    const auto data = down_cast<const BooleanColumn*>(ColumnHelper::get_data_column(result.get()))->immutable_data();
    for (size_t i = 0; i < kRows; ++i) {
        ASSERT_EQ(expected_b[i] ? expected_b[i] : (*c_values)[i], data[i]) << "row " << i;
    }
    expr->_children.clear();
}

} // namespace starrocks
