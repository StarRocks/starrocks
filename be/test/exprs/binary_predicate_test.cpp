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

#include "exprs/binary_predicate.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "exprs/binary_function.h"
#include "exprs/exprs_test_helper.h"
#include "exprs/mock_vectorized_expr.h"
#include "runtime/runtime_state.h"
#include "types/json_value.h"

namespace starrocks {

class VectorizedBinaryPredicateTest : public ::testing::Test {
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
    RuntimeState runtime_state;
    TExprNode expr_node;
};

TEST_F(VectorizedBinaryPredicateTest, eqExpr) {
    expr_node.opcode = TExprOpcode::EQ;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 1);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 10, 0);
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    // normal int8
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                ptr, expr.get(), &runtime_state,
                [](ColumnPtr const& ptr) {
                    ASSERT_FALSE(ptr->is_nullable());
                    ASSERT_TRUE(ptr->is_numeric());

                    auto v = BooleanColumn::static_pointer_cast(ptr);
                    ASSERT_EQ(10, v->size());

                    for (int j = 0; j < v->size(); ++j) {
                        ASSERT_EQ(0, (int)v->get_data()[j]);
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, neExpr) {
    expr_node.opcode = TExprOpcode::NE;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 1);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 10, 0);

    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

#ifdef STARROCKS_JIT_ENABLE
    // normal int8
    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                ptr, expr.get(), &runtime_state,
                [](ColumnPtr const& ptr) {
                    ASSERT_FALSE(ptr->is_nullable());
                    ASSERT_TRUE(ptr->is_numeric());

                    auto v = BooleanColumn::static_pointer_cast(ptr);
                    ASSERT_EQ(10, v->size());

                    for (int j = 0; j < v->size(); ++j) {
                        ASSERT_EQ(1, (int)v->get_data()[j]);
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, geExpr) {
    expr_node.opcode = TExprOpcode::GE;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 1);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 10, 0);

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    // normal int8
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                ptr, expr.get(), &runtime_state,
                [](ColumnPtr const& ptr) {
                    ASSERT_FALSE(ptr->is_nullable());
                    ASSERT_TRUE(ptr->is_numeric());

                    auto v = BooleanColumn::static_pointer_cast(ptr);
                    ASSERT_EQ(10, v->size());

                    for (int j = 0; j < v->size(); ++j) {
                        ASSERT_EQ(1, v->get_data()[j]);
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, nullLtExpr) {
    expr_node.opcode = TExprOpcode::LT;
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));

    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 1);
    ++col2.flag;

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = col1.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());
        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_TRUE(v->is_null(j));
            } else {
                ASSERT_FALSE(v->is_null(j));
            }
        }

        auto ptr = NullableColumn::static_pointer_cast(v)->data_column();
        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(1, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
        }
    }

    {
        ColumnPtr v = col2.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_FALSE(v->is_null(j));
            } else {
                ASSERT_TRUE(v->is_null(j));
            }
        }
    }
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                v, expr.get(), &runtime_state,
                [](ColumnPtr const& v) {
                    ColumnPtr ptr = NullableColumn::static_pointer_cast(v)->data_column();

                    ASSERT_TRUE(v->is_nullable());
                    ASSERT_FALSE(v->is_numeric());

                    for (int j = 0; j < ptr->size(); ++j) {
                        ASSERT_EQ(0, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
                    }

                    for (int j = 0; j < ptr->size(); ++j) {
                        ASSERT_TRUE(v->is_null(j));
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, mergeNullLtExpr) {
    expr_node.opcode = TExprOpcode::LT;
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));

    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 0);
    expr_node.is_nullable = true;
    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 1);
    ++col2.flag;

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = col1.evaluate(nullptr, nullptr);
        ASSERT_FALSE(v->is_nullable());

        for (int j = 0; j < v->size(); ++j) {
            for (int j = 0; j < v->size(); ++j) {
                ASSERT_FALSE(v->is_null(j));
            }
        }
    }

    {
        ColumnPtr v = col2.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        for (int j = 0; j < v->size(); ++j) {
            for (int j = 0; j < v->size(); ++j) {
                if (j % 2) {
                    ASSERT_FALSE(v->is_null(j));
                } else {
                    ASSERT_TRUE(v->is_null(j));
                }
            }
        }
    }

    col2.flag = 1;
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                v, expr.get(), &runtime_state,
                [](ColumnPtr const& v) {
                    ColumnPtr ptr = NullableColumn::static_pointer_cast(v)->data_column();

                    ASSERT_TRUE(v->is_nullable());
                    ASSERT_FALSE(v->is_numeric());

                    for (int j = 0; j < ptr->size(); ++j) {
                        ASSERT_EQ(1, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
                    }

                    for (int j = 0; j < ptr->size(); ++j) {
                        if (j % 2) {
                            ASSERT_FALSE(v->is_null(j));
                        } else {
                            ASSERT_TRUE(v->is_null(j));
                        }
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, eqForNullExpr) {
    expr_node.opcode = TExprOpcode::EQ_FOR_NULL;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    expr_node.is_nullable = false;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 1);
    MockVectorizedExpr<TYPE_INT> col2(expr_node, 10, 1);

    expr->_children.clear();
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    // normal int8
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                ptr, expr.get(), &runtime_state,
                [](ColumnPtr const& ptr) {
                    ASSERT_FALSE(ptr->is_nullable());
                    ASSERT_TRUE(ptr->is_numeric());

                    auto v = BooleanColumn::static_pointer_cast(ptr);
                    ASSERT_EQ(10, v->size());

                    for (int j = 0; j < v->size(); ++j) {
                        ASSERT_EQ(1, v->get_data()[j]);
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, nullEqForNullExpr) {
    expr_node.opcode = TExprOpcode::EQ_FOR_NULL;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.is_nullable = false;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    expr_node.is_nullable = true;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 0);
    expr_node.is_nullable = true;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 1);

    expr->_children.clear();
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = col1.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_TRUE(v->is_null(j));
            } else {
                ASSERT_FALSE(v->is_null(j));
            }
        }

        auto ptr = NullableColumn::static_pointer_cast(v)->data_column();
        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(0, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
        }
    }

    {
        ColumnPtr v = col2.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_TRUE(v->is_null(j));
            } else {
                ASSERT_FALSE(v->is_null(j));
            }
        }
    }
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                v, expr.get(), &runtime_state,
                [](ColumnPtr const& v) {
                    auto ptr = BooleanColumn::static_pointer_cast(v);

                    ASSERT_FALSE(v->is_nullable());
                    ASSERT_TRUE(v->is_numeric());

                    for (int j = 0; j < ptr->size(); ++j) {
                        if (j % 2) {
                            ASSERT_EQ(1, (int)ptr->get_data()[j]);
                        } else {
                            ASSERT_EQ(0, (int)ptr->get_data()[j]);
                        }
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, nullAndNotNullEqForNullExpr) {
    expr_node.opcode = TExprOpcode::EQ_FOR_NULL;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.is_nullable = false;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    expr_node.is_nullable = true;
    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 1);

    expr->_children.clear();
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = col1.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_TRUE(v->is_null(j));
            } else {
                ASSERT_FALSE(v->is_null(j));
            }
        }

        auto ptr = NullableColumn::static_pointer_cast(v)->data_column();
        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(1, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
        }
    }
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                v, expr.get(), &runtime_state,
                [](ColumnPtr const& v) {
                    auto ptr = BooleanColumn::static_pointer_cast(v);

                    ASSERT_FALSE(v->is_nullable());
                    ASSERT_TRUE(v->is_numeric());

                    for (int j = 0; j < ptr->size(); ++j) {
                        if (j % 2) {
                            ASSERT_EQ(0, (int)ptr->get_data()[j]);
                        } else {
                            ASSERT_EQ(1, (int)ptr->get_data()[j]);
                        }
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

TEST_F(VectorizedBinaryPredicateTest, diffNullEqForNullExpr) {
    expr_node.opcode = TExprOpcode::EQ_FOR_NULL;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    expr_node.is_nullable = false;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.is_nullable = true;
    MockNullVectorizedExpr<TYPE_INT> col1(expr_node, 10, 1);
    MockNullVectorizedExpr<TYPE_INT> col2(expr_node, 10, 1);
    col2.flag++;
    expr->_children.clear();
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = col1.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_TRUE(v->is_null(j));
            } else {
                ASSERT_FALSE(v->is_null(j));
            }
        }
    }
    {
        ColumnPtr v = col2.evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(10, v->size());
        for (int j = 0; j < v->size(); ++j) {
            if (j % 2) {
                ASSERT_FALSE(v->is_null(j));
            } else {
                ASSERT_TRUE(v->is_null(j));
            }
        }
    }
#ifdef STARROCKS_JIT_ENABLE
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(
                v, expr.get(), &runtime_state,
                [](ColumnPtr const& v) {
                    auto ptr = BooleanColumn::static_pointer_cast(v);

                    ASSERT_FALSE(v->is_nullable());
                    ASSERT_TRUE(v->is_numeric());

                    for (int j = 0; j < ptr->size(); ++j) {
                        ASSERT_EQ(0, (int)ptr->get_data()[j]);
                    }
                },
                expr->is_compilable(&runtime_state));
    }
#endif
}

// Unit test cases for string predicates.
// Since TYPE_CHAR and TYPE_VARCHAR are both mapping to Slice objects, we only offer cases of TYPE_VARCHAR.
class VectorizedBinaryPredicateStringTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::INVALID_OPCODE;
        expr_node.child_type = TPrimitiveType::VARCHAR;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    }

public:
    TExprNode expr_node;
};

TEST_F(VectorizedBinaryPredicateStringTest, eqExpr) {
    expr_node.opcode = TExprOpcode::EQ;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    const int size = 10;
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, size, "dorisDB");
    MockVectorizedExpr<TYPE_VARCHAR> col2(expr_node, size, "dorisDB");
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());
    ASSERT_TRUE(ptr->is_numeric());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    ASSERT_EQ(size, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_TRUE(v->get_data()[j]);
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, neExpr) {
    expr_node.opcode = TExprOpcode::NE;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    const int size = 10;
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, size, "dorisDB");
    MockVectorizedExpr<TYPE_VARCHAR> col2(expr_node, size, "DorisDB");
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());
    ASSERT_TRUE(ptr->is_numeric());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    ASSERT_EQ(size, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_TRUE(v->get_data()[j]);
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, gtExpr) {
    expr_node.opcode = TExprOpcode::GT;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    const int size = 10;
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, size, "bbbbb");
    MockVectorizedExpr<TYPE_VARCHAR> col2(expr_node, size, "aaaaa");
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());
    ASSERT_TRUE(ptr->is_numeric());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    ASSERT_EQ(size, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_TRUE(v->get_data()[j]);
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, ltExpr) {
    expr_node.opcode = TExprOpcode::LT;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    const int size = 10;
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, size, "aaaaa");
    MockVectorizedExpr<TYPE_VARCHAR> col2(expr_node, size, "bbbbb");
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());
    ASSERT_TRUE(ptr->is_numeric());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    ASSERT_EQ(size, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_TRUE(v->get_data()[j]);
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, nullEqExpr) {
    expr_node.opcode = TExprOpcode::EQ;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    const int size = 10;
    MockNullVectorizedExpr<TYPE_VARCHAR> col1(expr_node, size, "");
    MockNullVectorizedExpr<TYPE_VARCHAR> col2(expr_node, size, "");
    col1.all_null = true;
    col2.all_null = true;
    col1.evaluate(nullptr, nullptr);
    col2.evaluate(nullptr, nullptr);

    expr->add_child(&col1);
    expr->add_child(&col2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_TRUE(ptr->is_nullable());
    ASSERT_FALSE(ptr->is_numeric());

    ASSERT_EQ(size, ptr->size());
    for (int j = 0; j < ptr->size(); ++j) {
        ASSERT_TRUE(ptr->is_null(j));
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, kernelDirectAndLargeOffsets) {
    auto col = BinaryColumn::create();
    col->append("");
    col->append("a");
    col->append("abcd");
    col->append("abcdefgh");
    col->append("0123456789abcdef");
    col->append("0123456789abcdef_tail");
    // Promote AdaptiveOffsets to 64-bit large_storage() without 4GiB allocation
    col->get_offset().ensure_width_for_value(static_cast<uint64_t>(UINT32_MAX) + 1ULL);
    ASSERT_TRUE(col->get_offset().is_large());

    ColumnPtr v_col = col;
    ColumnPtr c_empty = ColumnHelper::create_const_column<TYPE_VARCHAR>("", v_col->size());
    ColumnPtr c_16 = ColumnHelper::create_const_column<TYPE_VARCHAR>("0123456789abcdef", v_col->size());

    auto eq_empty = VectorizedStrictBinaryFunction<BinaryStringEqNeKernel<false>>::evaluate<TYPE_VARCHAR, TYPE_BOOLEAN>(
            v_col, c_empty);
    auto ne_empty = VectorizedStrictBinaryFunction<BinaryStringEqNeKernel<true>>::evaluate<TYPE_VARCHAR, TYPE_BOOLEAN>(
            v_col, c_empty);
    auto eq_16 = VectorizedStrictBinaryFunction<BinaryStringEqNeKernel<false>>::evaluate<TYPE_VARCHAR, TYPE_BOOLEAN>(
            c_16, v_col);

    const auto* d_eq_empty = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(eq_empty)->immutable_data().data();
    const auto* d_ne_empty = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(ne_empty)->immutable_data().data();
    const auto* d_eq_16 = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(eq_16)->immutable_data().data();

    EXPECT_EQ(1, d_eq_empty[0]);
    EXPECT_EQ(0, d_ne_empty[0]);
    for (int i = 1; i < 6; ++i) {
        EXPECT_EQ(0, d_eq_empty[i]);
        EXPECT_EQ(1, d_ne_empty[i]);
    }
    EXPECT_EQ(1, d_eq_16[4]);
    EXPECT_EQ(0, d_eq_16[5]);
}

TEST_F(VectorizedBinaryPredicateStringTest, allLengthTiersNearMissMatrix) {
    const std::vector<size_t> lengths = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 16, 17, 24, 25, 32, 48, 128};
    const std::vector<TExprOpcode::type> opcodes = {TExprOpcode::EQ, TExprOpcode::NE, TExprOpcode::EQ_FOR_NULL};

    auto eval_pred = [&](TExprOpcode::type op, const ColumnPtr& lhs, const ColumnPtr& rhs) -> ColumnPtr {
        expr_node.opcode = op;
        std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
        MockExpr e_lhs(expr_node, lhs);
        MockExpr e_rhs(expr_node, rhs);
        expr->add_child(&e_lhs);
        expr->add_child(&e_rhs);
        return expr->evaluate(nullptr, nullptr);
    };

    for (size_t target_len : lengths) {
        std::string target(target_len, 'a');
        for (size_t i = 0; i < target_len; ++i) {
            target[i] = static_cast<char>('a' + (i % 26));
        }

        std::vector<std::string> candidates;
        std::vector<bool> expected_eq;

        // 0: exact match
        candidates.push_back(target);
        expected_eq.push_back(true);

        if (target_len > 0) {
            // byte-0 mismatch
            std::string m0 = target;
            m0[0] ^= 0x01;
            candidates.push_back(m0);
            expected_eq.push_back(false);

            // middle-byte mismatch
            std::string mmid = target;
            mmid[target_len / 2] ^= 0x01;
            candidates.push_back(mmid);
            expected_eq.push_back(false);

            // last-byte (target_len - 1) mismatch
            std::string mlast = target;
            mlast[target_len - 1] ^= 0x01;
            candidates.push_back(mlast);
            expected_eq.push_back(false);

            // length target_len - 1
            candidates.push_back(target.substr(0, target_len - 1));
            expected_eq.push_back(false);
        }

        // length target_len + 1
        candidates.push_back(target + "z");
        expected_eq.push_back(false);

        // empty string candidate when target_len > 0
        if (target_len > 0) {
            candidates.emplace_back("");
            expected_eq.push_back(false);
        }

        auto vec_col = BinaryColumn::create();
        auto rhs_vec_col = BinaryColumn::create();
        for (const auto& s : candidates) {
            vec_col->append(s);
            rhs_vec_col->append(target);
        }
        const size_t n = candidates.size();
        ColumnPtr const_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(target), n);

        for (auto op : opcodes) {
            const bool is_ne = (op == TExprOpcode::NE);
            auto res_vc = eval_pred(op, vec_col, const_col);
            auto res_cv = eval_pred(op, const_col, vec_col);
            auto res_vv = eval_pred(op, vec_col, rhs_vec_col);

            const auto* d_vc = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_vc)->immutable_data().data();
            const auto* d_cv = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_cv)->immutable_data().data();
            const auto* d_vv = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_vv)->immutable_data().data();

            for (size_t i = 0; i < n; ++i) {
                uint8_t exp = static_cast<uint8_t>(expected_eq[i] ^ is_ne);
                EXPECT_EQ(exp, d_vc[i]) << "len=" << target_len << " op=" << op << " row=" << i;
                EXPECT_EQ(exp, d_cv[i]) << "len=" << target_len << " op=" << op << " row=" << i;
                EXPECT_EQ(exp, d_vv[i]) << "len=" << target_len << " op=" << op << " row=" << i;
            }
        }
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, containerResourceNonZeroBaseOffsetAndAsanBounds) {
    const std::vector<size_t> const_lengths = {0, 1, 4, 7, 8, 13, 16, 23, 29, 48};
    std::vector<std::string> row_strings;
    for (size_t len : const_lengths) {
        std::string s(len, 'x');
        for (size_t i = 0; i < len; ++i) {
            s[i] = static_cast<char>('A' + ((len + i) % 26));
        }
        row_strings.push_back(s);
    }

    // Build an exact-sized std::vector<uint8_t> (no 16-byte tail padding) with a 5-byte prefix before row 0
    BinaryColumn::Offsets offsets;
    uint32_t cur_offset = 5;
    offsets.emplace_back(cur_offset);
    for (const auto& s : row_strings) {
        cur_offset += static_cast<uint32_t>(s.size());
        offsets.emplace_back(cur_offset);
    }

    auto raw_buf = std::make_shared<std::vector<uint8_t>>(cur_offset, 0x7F);
    uint32_t write_pos = 5;
    for (const auto& s : row_strings) {
        if (!s.empty()) {
            memcpy(raw_buf->data() + write_pos, s.data(), s.size());
        }
        write_pos += static_cast<uint32_t>(s.size());
    }
    ASSERT_EQ(raw_buf->size(), static_cast<size_t>(cur_offset));

    ContainerResource resource(raw_buf, raw_buf->data(), raw_buf->size());
    ColumnPtr col = BinaryColumn::create(std::move(resource), std::move(offsets));
    ASSERT_EQ(row_strings.size(), col->size());

    auto eval_pred = [&](TExprOpcode::type op, const ColumnPtr& lhs, const ColumnPtr& rhs) -> ColumnPtr {
        expr_node.opcode = op;
        std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
        MockExpr e_lhs(expr_node, lhs);
        MockExpr e_rhs(expr_node, rhs);
        expr->add_child(&e_lhs);
        expr->add_child(&e_rhs);
        return expr->evaluate(nullptr, nullptr);
    };

    for (size_t idx = 0; idx < const_lengths.size(); ++idx) {
        const std::string& target = row_strings[idx];
        ColumnPtr c_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(target), col->size());

        for (auto op : {TExprOpcode::EQ, TExprOpcode::NE, TExprOpcode::EQ_FOR_NULL}) {
            const bool is_ne = (op == TExprOpcode::NE);
            auto res = eval_pred(op, col, c_col);
            const auto* d = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res)->immutable_data().data();
            for (size_t row = 0; row < row_strings.size(); ++row) {
                uint8_t exp = static_cast<uint8_t>((row == idx) ^ is_ne);
                EXPECT_EQ(exp, d[row]) << "target_idx=" << idx << " row=" << row << " op=" << op;
            }
        }
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, nullSafeEqShortCircuitAndUnderlyingBytesUnderNull) {
    expr_node.opcode = TExprOpcode::EQ_FOR_NULL;
    auto eval_eq_for_null = [&](const ColumnPtr& lhs, const ColumnPtr& rhs) -> ColumnPtr {
        std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
        MockExpr e_lhs(expr_node, lhs);
        MockExpr e_rhs(expr_node, rhs);
        expr->add_child(&e_lhs);
        expr->add_child(&e_rhs);
        return expr->evaluate(nullptr, nullptr);
    };

    const size_t n = 4;
    auto non_null_bin = BinaryColumn::create();
    non_null_bin->append("alpha");
    non_null_bin->append("target_str");
    non_null_bin->append("gamma");
    non_null_bin->append("delta");
    ColumnPtr non_nullable_col = non_null_bin;
    ColumnPtr only_null_col = ColumnHelper::create_const_null_column(n);

    // 1a. only_null() <=> only_null() -> ConstColumn(true, n)
    {
        ColumnPtr res = eval_eq_for_null(only_null_col, only_null_col);
        ASSERT_TRUE(res->is_constant());
        ASSERT_TRUE(res->get(0).get_uint8());
    }

    // 1b. only_null() <=> non_nullable_col and non_nullable_col <=> only_null() -> ConstColumn(false, n)
    {
        ColumnPtr res1 = eval_eq_for_null(only_null_col, non_nullable_col);
        ASSERT_TRUE(res1->is_constant());
        ASSERT_FALSE(res1->get(0).get_uint8());

        ColumnPtr res2 = eval_eq_for_null(non_nullable_col, only_null_col);
        ASSERT_TRUE(res2->is_constant());
        ASSERT_FALSE(res2->get(0).get_uint8());
    }

    // 2. NullableColumn <=> ConstColumn("target_str") where row 1 has null_data[1] = 1
    // AND its underlying BinaryColumn at row 1 contains "target_str".
    auto data1 = BinaryColumn::create();
    data1->append("target_str"); // row 0: non-null, matches -> 1
    data1->append("target_str"); // row 1: NULL, underlying bytes match -> must be 0!
    data1->append("other_str");  // row 2: NULL, underlying bytes differ -> 0
    data1->append("other_str");  // row 3: non-null, differs -> 0

    auto null1 = NullColumn::create();
    null1->append(0);
    null1->append(1);
    null1->append(1);
    null1->append(0);
    ColumnPtr nullable1 = NullableColumn::create(data1, null1);
    ColumnPtr const_target = ColumnHelper::create_const_column<TYPE_VARCHAR>("target_str", n);

    // 1c. only_null() <=> nullable1 and nullable1 <=> only_null()
    {
        ColumnPtr res1 = eval_eq_for_null(only_null_col, nullable1);
        ASSERT_FALSE(res1->is_nullable());
        const auto& d1 = BooleanColumn::static_pointer_cast(res1)->get_data();
        EXPECT_EQ(0, d1[0]);
        EXPECT_EQ(1, d1[1]);
        EXPECT_EQ(1, d1[2]);
        EXPECT_EQ(0, d1[3]);

        ColumnPtr res2 = eval_eq_for_null(nullable1, only_null_col);
        ASSERT_FALSE(res2->is_nullable());
        const auto& d2 = BooleanColumn::static_pointer_cast(res2)->get_data();
        EXPECT_EQ(0, d2[0]);
        EXPECT_EQ(1, d2[1]);
        EXPECT_EQ(1, d2[2]);
        EXPECT_EQ(0, d2[3]);
    }

    {
        ColumnPtr res = eval_eq_for_null(nullable1, const_target);
        ASSERT_FALSE(res->is_nullable());
        const auto& res_data = BooleanColumn::static_pointer_cast(res)->get_data();
        EXPECT_EQ(1, res_data[0]);
        EXPECT_EQ(0, res_data[1]);
        EXPECT_EQ(0, res_data[2]);
        EXPECT_EQ(0, res_data[3]);

        ColumnPtr res_rev = eval_eq_for_null(const_target, nullable1);
        ASSERT_FALSE(res_rev->is_nullable());
        const auto& res_rev_data = BooleanColumn::static_pointer_cast(res_rev)->get_data();
        EXPECT_EQ(1, res_rev_data[0]);
        EXPECT_EQ(0, res_rev_data[1]);
        EXPECT_EQ(0, res_rev_data[2]);
        EXPECT_EQ(0, res_rev_data[3]);
    }

    // 3. NullableColumn <=> NullableColumn where both have null_data[2] = 1 with different underlying strings
    auto data2 = BinaryColumn::create();
    data2->append("target_str");      // row 0: both non-null, equal -> 1
    data2->append("target_str");      // row 1: lhs null, rhs non-null (even though bytes match) -> 0
    data2->append("completely_diff"); // row 2: both NULL (even though bytes differ) -> 1
    data2->append("target_str");      // row 3: lhs non-null, rhs null -> 0

    auto null2 = NullColumn::create();
    null2->append(0);
    null2->append(0);
    null2->append(1);
    null2->append(1);
    ColumnPtr nullable2 = NullableColumn::create(data2, null2);

    {
        ColumnPtr res = eval_eq_for_null(nullable1, nullable2);
        ASSERT_FALSE(res->is_nullable());
        const auto& res_data = BooleanColumn::static_pointer_cast(res)->get_data();
        EXPECT_EQ(1, res_data[0]);
        EXPECT_EQ(0, res_data[1]);
        EXPECT_EQ(1, res_data[2]);
        EXPECT_EQ(0, res_data[3]);
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, nullSafeEqOneRowConstLhsWithMultiRowNullableRhsAndNonVarcharTypes) {
    auto eval_eq_for_null = [&](TPrimitiveType::type child_type, const ColumnPtr& lhs,
                                const ColumnPtr& rhs) -> ColumnPtr {
        TExprNode node = expr_node;
        node.opcode = TExprOpcode::EQ_FOR_NULL;
        node.child_type = child_type;
        std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(node));
        MockExpr e_lhs(node, lhs);
        MockExpr e_rhs(node, rhs);
        expr->add_child(&e_lhs);
        expr->add_child(&e_rhs);
        return expr->evaluate(nullptr, nullptr);
    };

    // 1. VARCHAR: 1-row ConstColumn LHS <=> 5-row NullableColumn RHS where NULL rows hold matching bytes.
    {
        auto rhs_data = BinaryColumn::create();
        rhs_data->append("target_str"); // row 0: non-null, match -> 1
        rhs_data->append("target_str"); // row 1: NULL, underlying bytes match -> 0
        rhs_data->append("target_str"); // row 2: NULL, underlying bytes match -> 0
        rhs_data->append("target_str"); // row 3: non-null, match -> 1
        rhs_data->append("other_str");  // row 4: NULL, differs -> 0
        auto rhs_null = NullColumn::create();
        rhs_null->append(0);
        rhs_null->append(1);
        rhs_null->append(1);
        rhs_null->append(0);
        rhs_null->append(1);
        ColumnPtr rhs_nullable = NullableColumn::create(std::move(rhs_data), std::move(rhs_null));

        ColumnPtr lhs_const_1 = ColumnHelper::create_const_column<TYPE_VARCHAR>("target_str", 1);
        ColumnPtr res = eval_eq_for_null(TPrimitiveType::VARCHAR, lhs_const_1, rhs_nullable);
        ASSERT_FALSE(res->is_nullable());
        ASSERT_EQ(5, res->size());
        const auto& d = BooleanColumn::static_pointer_cast(res)->get_data();
        EXPECT_EQ(1, d[0]);
        EXPECT_EQ(0, d[1]);
        EXPECT_EQ(0, d[2]);
        EXPECT_EQ(1, d[3]);
        EXPECT_EQ(0, d[4]);

        // Symmetric: 5-row NullableColumn LHS <=> 1-row ConstColumn RHS.
        ColumnPtr res_rev = eval_eq_for_null(TPrimitiveType::VARCHAR, rhs_nullable, lhs_const_1);
        ASSERT_FALSE(res_rev->is_nullable());
        ASSERT_EQ(5, res_rev->size());
        const auto& d_rev = BooleanColumn::static_pointer_cast(res_rev)->get_data();
        EXPECT_EQ(1, d_rev[0]);
        EXPECT_EQ(0, d_rev[1]);
        EXPECT_EQ(0, d_rev[2]);
        EXPECT_EQ(1, d_rev[3]);
        EXPECT_EQ(0, d_rev[4]);

        // 1-row only_null() <=> 5-row only_null() and 1-row ConstColumn <=> 5-row only_null() preserve max size.
        ColumnPtr only_null_1 = ColumnHelper::create_const_null_column(1);
        ColumnPtr only_null_5 = ColumnHelper::create_const_null_column(5);
        ColumnPtr res_nn = eval_eq_for_null(TPrimitiveType::VARCHAR, only_null_1, only_null_5);
        ASSERT_TRUE(res_nn->is_constant());
        ASSERT_EQ(5, res_nn->size());
        EXPECT_TRUE(res_nn->get(0).get_uint8());

        ColumnPtr res_cn = eval_eq_for_null(TPrimitiveType::VARCHAR, lhs_const_1, only_null_5);
        ASSERT_TRUE(res_cn->is_constant());
        ASSERT_EQ(5, res_cn->size());
        EXPECT_FALSE(res_cn->get(0).get_uint8());

        ColumnPtr res_nc = eval_eq_for_null(TPrimitiveType::VARCHAR, only_null_5, lhs_const_1);
        ASSERT_TRUE(res_nc->is_constant());
        ASSERT_EQ(5, res_nc->size());
        EXPECT_FALSE(res_nc->get(0).get_uint8());
    }

    // 2. VARBINARY with embedded NUL bytes: 1-row ConstColumn LHS <=> 4-row NullableColumn RHS + Nullable <=> Nullable.
    {
        const std::string bin_target("ab\0cd", 5);
        const std::string bin_other("ab\0cx", 5);
        auto rhs_data = BinaryColumn::create();
        rhs_data->append(Slice(bin_target)); // row 0: non-null, match -> 1
        rhs_data->append(Slice(bin_target)); // row 1: NULL, underlying bytes match -> 0
        rhs_data->append(Slice(bin_other));  // row 2: NULL, differs after NUL -> 0
        rhs_data->append(Slice(bin_other));  // row 3: non-null, differs after NUL -> 0
        auto rhs_null = NullColumn::create();
        rhs_null->append(0);
        rhs_null->append(1);
        rhs_null->append(1);
        rhs_null->append(0);
        ColumnPtr rhs_nullable = NullableColumn::create(std::move(rhs_data), std::move(rhs_null));

        ColumnPtr lhs_const_1 = ColumnHelper::create_const_column<TYPE_VARBINARY>(Slice(bin_target), 1);
        ColumnPtr res = eval_eq_for_null(TPrimitiveType::VARBINARY, lhs_const_1, rhs_nullable);
        ASSERT_FALSE(res->is_nullable());
        ASSERT_EQ(4, res->size());
        const auto& d = BooleanColumn::static_pointer_cast(res)->get_data();
        EXPECT_EQ(1, d[0]);
        EXPECT_EQ(0, d[1]);
        EXPECT_EQ(0, d[2]);
        EXPECT_EQ(0, d[3]);

        // Nullable VARBINARY <=> Nullable VARBINARY
        auto lhs_data = BinaryColumn::create();
        lhs_data->append(Slice(bin_target)); // row 0: both non-null, equal -> 1
        lhs_data->append(Slice(bin_target)); // row 1: lhs non-null, rhs NULL -> 0
        lhs_data->append(Slice(bin_target)); // row 2: both NULL (different underlying bytes) -> 1
        lhs_data->append(Slice(bin_other));  // row 3: both non-null, equal -> 1
        auto lhs_null = NullColumn::create();
        lhs_null->append(0);
        lhs_null->append(0);
        lhs_null->append(1);
        lhs_null->append(0);
        ColumnPtr lhs_nullable = NullableColumn::create(std::move(lhs_data), std::move(lhs_null));

        ColumnPtr res_vv = eval_eq_for_null(TPrimitiveType::VARBINARY, lhs_nullable, rhs_nullable);
        ASSERT_FALSE(res_vv->is_nullable());
        ASSERT_EQ(4, res_vv->size());
        const auto& d_vv = BooleanColumn::static_pointer_cast(res_vv)->get_data();
        EXPECT_EQ(1, d_vv[0]);
        EXPECT_EQ(0, d_vv[1]);
        EXPECT_EQ(1, d_vv[2]);
        EXPECT_EQ(1, d_vv[3]);
    }

    // 3. TYPE_JSON: 1-row ConstColumn LHS <=> 4-row NullableColumn RHS (including default-constructed JsonValue under NULL).
    {
        JsonValue j1;
        JsonValue j2;
        JsonValue j_default;
        ASSERT_TRUE(JsonValue::parse(R"({"a": 1})", &j1).ok());
        ASSERT_TRUE(JsonValue::parse(R"({"a": 2})", &j2).ok());

        auto rhs_data = JsonColumn::create();
        rhs_data->append(&j1);        // row 0: non-null, match -> 1
        rhs_data->append(&j1);        // row 1: NULL, underlying JSON matches -> 0
        rhs_data->append(&j_default); // row 2: NULL, default-constructed JsonValue -> 0
        rhs_data->append(&j2);        // row 3: non-null, differs -> 0
        auto rhs_null = NullColumn::create();
        rhs_null->append(0);
        rhs_null->append(1);
        rhs_null->append(1);
        rhs_null->append(0);
        ColumnPtr rhs_nullable = NullableColumn::create(std::move(rhs_data), std::move(rhs_null));

        auto const_data = JsonColumn::create();
        const_data->append(&j1);
        ColumnPtr lhs_const_1 = ConstColumn::create(std::move(const_data), 1);

        ColumnPtr res = eval_eq_for_null(TPrimitiveType::JSON, lhs_const_1, rhs_nullable);
        ASSERT_FALSE(res->is_nullable());
        ASSERT_EQ(4, res->size());
        const auto& d = BooleanColumn::static_pointer_cast(res)->get_data();
        EXPECT_EQ(1, d[0]);
        EXPECT_EQ(0, d[1]);
        EXPECT_EQ(0, d[2]);
        EXPECT_EQ(0, d[3]);

        // Nullable JSON <=> Nullable JSON with default-constructed JsonValue under NULL
        auto lhs_data = JsonColumn::create();
        lhs_data->append(&j1);        // row 0: both non-null, equal -> 1
        lhs_data->append(&j1);        // row 1: lhs non-null, rhs NULL -> 0
        lhs_data->append(&j2);        // row 2: both NULL (different underlying JsonValues) -> 1
        lhs_data->append(&j_default); // row 3: lhs NULL, rhs non-null -> 0
        auto lhs_null = NullColumn::create();
        lhs_null->append(0);
        lhs_null->append(0);
        lhs_null->append(1);
        lhs_null->append(1);
        ColumnPtr lhs_nullable = NullableColumn::create(std::move(lhs_data), std::move(lhs_null));

        ColumnPtr res_vv = eval_eq_for_null(TPrimitiveType::JSON, lhs_nullable, rhs_nullable);
        ASSERT_FALSE(res_vv->is_nullable());
        ASSERT_EQ(4, res_vv->size());
        const auto& d_vv = BooleanColumn::static_pointer_cast(res_vv)->get_data();
        EXPECT_EQ(1, d_vv[0]);
        EXPECT_EQ(0, d_vv[1]);
        EXPECT_EQ(1, d_vv[2]);
        EXPECT_EQ(0, d_vv[3]);
    }
}

TEST_F(VectorizedBinaryPredicateStringTest, allEmptyBinaryColumnNullRawBytes) {
    // All-empty BinaryColumns have raw_bytes() == nullptr; neither EQ/NE/EQ_FOR_NULL nor const-const
    // evaluation may pass nullptr to memcmp.
    auto empty1 = BinaryColumn::create();
    auto empty2 = BinaryColumn::create();
    const size_t n = 16;
    for (size_t i = 0; i < n; ++i) {
        empty1->append("");
        empty2->append("");
    }
    ASSERT_EQ(nullptr, empty1->raw_bytes());
    ASSERT_EQ(nullptr, empty2->raw_bytes());

    auto eval_pred = [&](TExprOpcode::type op, const ColumnPtr& lhs, const ColumnPtr& rhs) -> ColumnPtr {
        TExprNode node = expr_node;
        node.opcode = op;
        std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(node));
        MockExpr e_lhs(node, lhs);
        MockExpr e_rhs(node, rhs);
        expr->add_child(&e_lhs);
        expr->add_child(&e_rhs);
        return expr->evaluate(nullptr, nullptr);
    };

    ColumnPtr const_empty = ColumnHelper::create_const_column<TYPE_VARCHAR>("", n);
    ColumnPtr const_nonempty = ColumnHelper::create_const_column<TYPE_VARCHAR>("x", n);

    for (auto op : {TExprOpcode::EQ, TExprOpcode::NE, TExprOpcode::EQ_FOR_NULL}) {
        const uint8_t exp_same = (op == TExprOpcode::NE) ? 0 : 1;
        const uint8_t exp_diff = (op == TExprOpcode::NE) ? 1 : 0;

        auto res_vv = eval_pred(op, empty1, empty2);
        auto res_vc = eval_pred(op, empty1, const_empty);
        auto res_cv = eval_pred(op, const_empty, empty1);
        auto res_vx = eval_pred(op, empty1, const_nonempty);
        auto res_cc = eval_pred(op, const_empty, const_empty);

        const auto* d_vv = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_vv)->immutable_data().data();
        const auto* d_vc = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_vc)->immutable_data().data();
        const auto* d_cv = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_cv)->immutable_data().data();
        const auto* d_vx = ColumnHelper::cast_to_raw<TYPE_BOOLEAN>(res_vx)->immutable_data().data();
        for (size_t i = 0; i < n; ++i) {
            EXPECT_EQ(exp_same, d_vv[i]) << "vv op=" << op << " row=" << i;
            EXPECT_EQ(exp_same, d_vc[i]) << "vc op=" << op << " row=" << i;
            EXPECT_EQ(exp_same, d_cv[i]) << "cv op=" << op << " row=" << i;
            EXPECT_EQ(exp_diff, d_vx[i]) << "vx op=" << op << " row=" << i;
        }
        ASSERT_TRUE(res_cc->is_constant());
        EXPECT_EQ(exp_same != 0, ColumnHelper::get_const_value<TYPE_BOOLEAN>(res_cc));
    }
}

class VectorizedBinaryPredicateArrayTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::INVALID_OPCODE;
        expr_node.child_type = TPrimitiveType::VARCHAR;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);

        std::vector<TTypeNode> types_list;

        TTypeNode type_array;
        type_array.type = TTypeNodeType::ARRAY;
        types_list.push_back(type_array);

        TTypeNode type_scalar;
        TScalarType scalar_type;
        scalar_type.__set_type(TPrimitiveType::INT);
        type_scalar.__set_scalar_type(scalar_type);
        types_list.push_back(type_scalar);

        TTypeDesc type_desc;
        type_desc.__set_types(types_list);

        expr_node.__set_child_type_desc(type_desc);
    }

    FakeConstExpr* new_fake_const_expr(MutableColumnPtr&& value, const TypeDescriptor& type) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_num_children(0);
        node.__set_type(type.to_thrift());
        FakeConstExpr* e = _objpool.add(new FakeConstExpr(node));
        e->_column = std::move(value);
        return e;
    }

public:
    TExprNode expr_node;
    ObjectPool _objpool;
};

TEST_F(VectorizedBinaryPredicateArrayTest, arrayGT) {
    expr_node.opcode = TExprOpcode::GT;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    auto array0 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    array0->append_datum(DatumArray{Datum((int32_t)11), Datum((int32_t)4)}); // [11,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                      // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)1)});            // [NULL, 1]
    auto array_expr0 = MockExpr(TYPE_ARRAY_INT_DESC, std::move(array0));

    auto array1 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
    array1->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array1->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array1->append_datum(DatumArray{Datum(), Datum((int32_t)1)});           // [NULL, 1]
    auto array_expr1 = MockExpr(TYPE_ARRAY_INT_DESC, std::move(array1));
    expr->add_child(&array_expr0);
    expr->add_child(&array_expr1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_FALSE(v->get_data()[1]); // TODO: should be null
    ASSERT_FALSE(v->get_data()[2]); // TODO: should be null
}

TEST_F(VectorizedBinaryPredicateArrayTest, arrayConstGT) {
    expr_node.opcode = TExprOpcode::GT;
    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    auto array0 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    array0->append_datum(DatumArray{Datum((int32_t)11), Datum((int32_t)4)}); // [11,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                      // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)1)});            // [NULL, 1]
    auto array_expr0 = MockExpr(TYPE_ARRAY_INT_DESC, std::move(array0));

    auto array = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
    array->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    auto const_col = ConstColumn::create(std::move(array), 3);
    auto* const_array = new_fake_const_expr(std::move(const_col), TYPE_ARRAY_INT_DESC);
    expr->add_child(&array_expr0);
    expr->add_child(const_array);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    ASSERT_TRUE(v->get_data()[0]);
    ASSERT_TRUE(v->get_data()[1]); // TODO: should be null
    ASSERT_TRUE(v->get_data()[2]); // TODO: should be null
}

class VectorizedBinaryPredicateMapTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::INVALID_OPCODE;
        expr_node.child_type = TPrimitiveType::VARCHAR;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);

        std::vector<TTypeNode> types_list;

        TTypeNode type_map;
        type_map.type = TTypeNodeType::MAP;
        types_list.push_back(type_map);

        TTypeNode type_scalar;
        TScalarType scalar_type;
        scalar_type.__set_type(TPrimitiveType::INT);
        type_scalar.__set_scalar_type(scalar_type);
        types_list.push_back(type_scalar);
        types_list.push_back(type_scalar);

        TTypeDesc type_desc;
        type_desc.__set_types(types_list);

        expr_node.__set_child_type_desc(type_desc);
    }

public:
    TExprNode expr_node;
};

TEST_F(VectorizedBinaryPredicateMapTest, mapEqExpr1) {
    expr_node.opcode = TExprOpcode::EQ;

    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    auto col1 = ColumnHelper::create_column(map_type(LogicalType::TYPE_INT, LogicalType::TYPE_INT), true);
    DatumMap map1;
    map1[(int32_t)1] = (int32_t)1;
    map1[(int32_t)2] = (int32_t)2;
    col1->append_datum(map1);

    MockColumnExpr expr1(expr_node, std::move(col1));
    expr->add_child(&expr1);

    auto col2 = ColumnHelper::create_column(map_type(LogicalType::TYPE_INT, LogicalType::TYPE_INT), true);
    DatumMap map2;
    map2[(int32_t)1] = (int32_t)1;
    map2[(int32_t)2] = (int32_t)2;
    col2->append_datum(map2);

    MockColumnExpr expr2(expr_node, std::move(col2));
    expr->add_child(&expr2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());
    ASSERT_TRUE(ptr->is_numeric());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_TRUE(v->get_data()[j]);
    }
}

TEST_F(VectorizedBinaryPredicateMapTest, mapEqExpr2) {
    expr_node.opcode = TExprOpcode::EQ;

    std::unique_ptr<Expr> expr(VectorizedBinaryPredicateFactory::from_thrift(expr_node));
    auto col1 = ColumnHelper::create_column(map_type(LogicalType::TYPE_INT, LogicalType::TYPE_INT), true);
    DatumMap map1;
    map1[(int32_t)1] = (int32_t)1;
    map1[(int32_t)2] = (int32_t)2;
    col1->append_datum(map1);

    MockColumnExpr expr1(expr_node, std::move(col1));
    expr->add_child(&expr1);

    auto col2 = ColumnHelper::create_column(map_type(LogicalType::TYPE_INT, LogicalType::TYPE_INT), true);
    DatumMap map2;
    map2[(int32_t)3] = (int32_t)1;
    map2[(int32_t)4] = (int32_t)2;
    col2->append_datum(map2);

    MockColumnExpr expr2(expr_node, std::move(col2));
    expr->add_child(&expr2);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_FALSE(ptr->is_nullable());
    ASSERT_TRUE(ptr->is_numeric());

    auto v = BooleanColumn::static_pointer_cast(ptr);
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_FALSE(v->get_data()[j]);
    }
}

} // namespace starrocks
