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

#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "exprs/column_ref.h"
#include "exprs/condition_expr.h"
#include "exprs/mock_vectorized_expr.h"
#include "types/json_value.h"

namespace starrocks {

class VectorizedNullIfExprTest : public ::testing::Test {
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

TEST_F(VectorizedNullIfExprTest, nullIfArray) {
    expr_node.type = tttype_desc[1];
    auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
    std::unique_ptr<Expr> expr_ptr(expr);

    TypeDescriptor type_arr_int = array_type(TYPE_INT);

    auto array0 = ColumnHelper::create_column(type_arr_int, true);
    array0->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)12)});          // [NULL, 12]
    auto array_expr0 = MockExpr(type_arr_int, std::move(array0));

    auto array1 = ColumnHelper::create_column(type_arr_int, false);
    array1->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array1->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array1->append_datum(DatumArray{Datum(), Datum((int32_t)1)});           // [NULL, 1]
    auto array_expr1 = MockExpr(type_arr_int, std::move(array1));

    expr->_children.emplace_back(&array_expr0);
    expr->_children.emplace_back(&array_expr1);

    {
        Chunk chunk;
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
        ASSERT_TRUE(ptr->is_nullable());

        ASSERT_TRUE(ptr->is_null(0));
        ASSERT_TRUE(!ptr->is_null(1));
        ASSERT_TRUE(!ptr->is_null(2));
    }
}

TEST_F(VectorizedNullIfExprTest, nullIfJson) {
    const TypeDescriptor desc(TYPE_JSON);
    expr_node.type = desc.to_thrift();
    auto make = [&](const std::vector<const char*>& docs) {
        auto column = ColumnHelper::create_column(desc, true);
        for (const char* doc : docs) {
            if (doc == nullptr) {
                column->append_nulls(1);
            } else {
                JsonValue value = JsonValue::parse(doc).value();
                column->append_datum(Datum(&value));
            }
        }
        return column;
    };
    std::unique_ptr<Expr> expr(VectorizedConditionExprFactory::create_null_if_expr(expr_node));
    MockExpr lhs(desc, make({"1", R"({"x": 1})", R"("a")", nullptr, R"({"y": 2})"}));
    MockExpr rhs(desc, make({"1", R"({"x": 1})", R"("b")", "1", nullptr}));
    expr->_children.emplace_back(&lhs);
    expr->_children.emplace_back(&rhs);

    ColumnPtr result = expr->evaluate(nullptr, nullptr);
    ASSERT_EQ(5, result->size());
    EXPECT_TRUE(result->is_null(0));
    EXPECT_TRUE(result->is_null(1));
    ASSERT_FALSE(result->is_null(2));
    EXPECT_EQ(R"("a")", result->get(2).get_json()->to_string().value());
    EXPECT_TRUE(result->is_null(3));
    ASSERT_FALSE(result->is_null(4));
    EXPECT_EQ(R"({"y": 2})", result->get(4).get_json()->to_string().value());
}

TEST_F(VectorizedNullIfExprTest, nullIfEquals) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TypeDescriptor(TYPE_BIGINT));

        MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 10);

        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ASSERT_TRUE(ptr->is_nullable());

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_TRUE(ptr->is_null(j));
            }
        }
    }
}

TEST_F(VectorizedNullIfExprTest, nullIfAllFalse) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TypeDescriptor(TYPE_BIGINT));

        MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            if (ptr->is_nullable()) {
                ptr = down_cast<const NullableColumn*>(ptr.get())->data_column();
            }
            ASSERT_TRUE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_BIGINT>(ptr);
            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(10, v->get_data()[j]);
            }
        }
    }
}

TEST_F(VectorizedNullIfExprTest, nullIfLeftAllNull) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TypeDescriptor(TYPE_BIGINT));

        MockNullVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockNullVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        col1.all_null = true;
        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ASSERT_TRUE(ptr->is_nullable());
            ASSERT_TRUE(ptr->only_null());
            ASSERT_FALSE(ptr->is_numeric());
        }
    }
}

TEST_F(VectorizedNullIfExprTest, nullIfLeftAllNullConstNULL) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TypeDescriptor(TYPE_BIGINT));

        MockNullVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10, true); // only null
        MockNullVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        col1.all_null = true;
        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ASSERT_TRUE(ptr->is_nullable());
            ASSERT_TRUE(ptr->only_null());
            ASSERT_FALSE(ptr->is_numeric());
        }
    }
}

TEST_F(VectorizedNullIfExprTest, nullIfLeftConst) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TypeDescriptor(TYPE_BIGINT));

        MockConstVectorizedExpr<TYPE_BIGINT> col1(expr_node, 20); // only const
        MockNullVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ASSERT_TRUE(ptr->is_nullable());
            ASSERT_FALSE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_BIGINT>(
                    ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
            for (int j = 0; j < ptr->size(); ++j) {
                if (j % 2 == 1) {
                    ASSERT_FALSE(ptr->is_null(j));
                    ASSERT_EQ(20, v->get_data()[j]);
                } else {
                    ASSERT_TRUE(ptr->is_null(j));
                }
            }
        }
    }
}

TEST_F(VectorizedNullIfExprTest, nullIfLeftNullRightNull) {
    for (const auto& desc : tttype_desc) {
        expr_node.type = desc;
        auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
        std::unique_ptr<Expr> expr_ptr(expr);
        expr->set_type(TypeDescriptor(TYPE_BIGINT));

        MockNullVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);
        MockNullVectorizedExpr<TYPE_BIGINT> col2(expr_node, 10, 20);

        expr->_children.emplace_back(&col1);
        expr->_children.emplace_back(&col2);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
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

// With an all-null rhs NULLIF returns lhs unchanged. The result must still be a column of its own: callers wrap or
// filter it in place, and lhs may be a column of the input chunk.
TEST_F(VectorizedNullIfExprTest, nullIfRightAllNullDoesNotShareLhs) {
    expr_node.type = tttype_desc[0];
    auto expr = VectorizedConditionExprFactory::create_null_if_expr(expr_node);
    std::unique_ptr<Expr> expr_ptr(expr);
    expr->set_type(TYPE_BIGINT_DESC);

    ColumnRef lhs(TYPE_BIGINT_DESC, 1);
    MockNullVectorizedExpr<TYPE_BIGINT> rhs(expr_node, 10, 20, true);
    expr->_children.emplace_back(&lhs);
    expr->_children.emplace_back(&rhs);

    Chunk chunk;
    auto input = Int64Column::create();
    for (int64_t i = 0; i < 10; ++i) {
        input->append(i);
    }
    chunk.append_column(std::move(input), 1);

    ColumnPtr result = expr->evaluate(nullptr, &chunk);
    ASSERT_NE(chunk.get_column_by_slot_id(1).get(), result.get());
    ASSERT_EQ(10, result->size());
    for (int64_t i = 0; i < 10; ++i) {
        ASSERT_EQ(i, result->get(i).get_int64());
    }

    result->as_mutable_raw_ptr()->resize(0);
    const auto& kept = chunk.get_column_by_slot_id(1);
    ASSERT_EQ(10, kept->size());
    for (int64_t i = 0; i < 10; ++i) {
        ASSERT_EQ(i, kept->get(i).get_int64());
    }
}

} // namespace starrocks
