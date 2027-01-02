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

#include "exprs/compound_predicate.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_builder.h"
#include "column/column_viewer.h"
#include "column/fixed_length_column.h"
#include "common/bloom_filter.h"
#include "exprs/binary_predicate.h"
#include "exprs/expr_context.h"
#include "exprs/exprs_test_helper.h"
#include "exprs/function_call_expr.h"
#include "exprs/mock_vectorized_expr.h"
#include "runtime/runtime_state.h"

namespace starrocks {

class VectorizedCompoundPredicateTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::BIGINT;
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

TEST_F(VectorizedCompoundPredicateTest, andExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_AND;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    MockVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 0);

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    // normal int8
    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_FALSE(ptr->is_nullable());
            ASSERT_TRUE(ptr->is_numeric());

            auto v = BooleanColumn::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(0, (int)v->get_data()[j]);
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, orExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_OR;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    MockVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 0);

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    // normal int8
    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_FALSE(ptr->is_nullable());
            ASSERT_TRUE(ptr->is_numeric());

            auto v = BooleanColumn::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(1, v->get_data()[j]);
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, nullAndExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_AND;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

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
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [](ColumnPtr const& v) {
            auto ptr = ColumnHelper::cast_to<TYPE_BOOLEAN>(NullableColumn::static_pointer_cast(v)->data_column());

            ASSERT_TRUE(v->is_nullable());
            ASSERT_FALSE(v->is_numeric());

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(1, (int)ptr->get_data()[j]);
            }

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_TRUE(v->is_null(j));
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, nullAndTrueExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_AND;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 1);

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ColumnPtr colv1 = col1.evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [&colv1](ColumnPtr const& v) {
            ColumnPtr ptr = NullableColumn::static_pointer_cast(v)->data_column();

            ASSERT_TRUE(v->is_nullable());
            ASSERT_FALSE(v->is_numeric());

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(1, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
            }

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(v->is_null(j), colv1->is_null(j));
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, constAndExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_AND;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    expr_node.is_nullable = false;
    MockConstVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 0);

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [](ColumnPtr const& v) {
            ColumnPtr ptr = NullableColumn::static_pointer_cast(v)->data_column();

            ASSERT_TRUE(v->is_nullable());
            ASSERT_FALSE(v->is_numeric());

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(0, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
            }

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_FALSE(v->is_null(j));
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, nullAndFalseExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_AND;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 0);

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [](ColumnPtr const& v) {
            ColumnPtr ptr = NullableColumn::static_pointer_cast(v)->data_column();

            ASSERT_TRUE(v->is_nullable());
            ASSERT_FALSE(v->is_numeric());

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(0, (int)BooleanColumn::static_pointer_cast(ptr)->get_data()[j]);
            }

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_FALSE(v->is_null(j));
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, mergeNullOrExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_OR;
    expr_node.is_nullable = false;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
    expr_node.is_nullable = true;
    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 0);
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
            if (j % 2) {
                ASSERT_FALSE(v->is_null(j));
            } else {
                ASSERT_TRUE(v->is_null(j));
            }
        }
    }

    col2.flag = 1;
    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [](ColumnPtr const& v) {
            ASSERT_TRUE(v->is_numeric());
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(1, (int)BooleanColumn::static_pointer_cast(v)->get_data()[j]);
            }

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_FALSE(v->is_null(j));
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, FalseNullOrExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_OR;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 0);
    expr_node.is_nullable = true;
    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 1);
    ++col2.flag;

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [](ColumnPtr const& v) {
            ASSERT_FALSE(v->is_numeric());
            ASSERT_EQ(10, v->size());

            auto p = BooleanColumn::static_pointer_cast(ColumnHelper::as_raw_column<NullableColumn>(v)->data_column());

            for (int j = 0; j < v->size(); ++j) {
                if (j % 2) {
                    ASSERT_FALSE(v->is_null(j));
                    ASSERT_TRUE(p->get_data()[j]);
                } else {
                    ASSERT_TRUE(v->is_null(j));
                }
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, OnlyNullOrExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_OR;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockConstVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 0);
    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 10, 0);
    col2.only_null = true;

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ASSERT_TRUE(v->only_null());
        ASSERT_EQ(1, v->size());

        ASSERT_TRUE(nullptr != ConstColumn::dynamic_pointer_cast(v));
        ASSERT_TRUE(nullptr == NullableColumn::dynamic_pointer_cast(v));
        ASSERT_TRUE(nullptr !=
                    NullableColumn::dynamic_pointer_cast(ConstColumn::dynamic_pointer_cast(v)->data_column()));
    }
}

// The value under a NULL row is undefined (producers such as IN or append_nulls leave it uninitialized).
// TRUE OR NULL must still come out as exactly 1, not 1 | <byte under the NULL>.
TEST_F(VectorizedCompoundPredicateTest, orIgnoresValueUnderNull) {
    expr_node.opcode = TExprOpcode::COMPOUND_OR;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    // row:                       0     1     2     3     4     5  6  7
    std::vector<uint8_t> l_data = {17, 0xFE, 1, 0, 0x11, 0, 1, 0x80};
    std::vector<uint8_t> l_null = {1, 1, 0, 0, 1, 0, 0, 1};
    std::vector<uint8_t> r_data = {1, 1, 0x55, 0xAA, 0x22, 0, 0, 0};
    std::vector<uint8_t> r_null = {0, 0, 1, 1, 1, 0, 0, 0};
    std::vector<int> expected = {1, 1, 1, -1, -1, 0, 1, -1}; // -1 is NULL

    auto make_column = [](const std::vector<uint8_t>& data, const std::vector<uint8_t>& nulls) {
        auto data_column = BooleanColumn::create();
        data_column->get_data().assign(data.begin(), data.end());
        auto null_column = NullColumn::create();
        null_column->get_data().assign(nulls.begin(), nulls.end());
        return NullableColumn::create(std::move(data_column), std::move(null_column));
    };
    MockColumnExpr col1(expr_node, make_column(l_data, l_null));
    MockColumnExpr col2(expr_node, make_column(r_data, r_null));
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    ColumnPtr v = expr->evaluate(nullptr, nullptr);
    ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [&expected](ColumnPtr const& v) {
        ASSERT_TRUE(v->is_nullable());
        ASSERT_EQ(expected.size(), v->size());
        auto data = BooleanColumn::static_pointer_cast(NullableColumn::static_pointer_cast(v)->data_column());
        for (size_t j = 0; j < expected.size(); ++j) {
            if (expected[j] < 0) {
                ASSERT_TRUE(v->is_null(j)) << "row " << j;
            } else {
                ASSERT_FALSE(v->is_null(j)) << "row " << j;
                ASSERT_EQ(expected[j], (int)data->get_data()[j]) << "row " << j;
            }
        }
    });
}

TEST_F(VectorizedCompoundPredicateTest, orWithConstTrueIgnoresValueUnderNull) {
    expr_node.opcode = TExprOpcode::COMPOUND_OR;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    auto data_column = BooleanColumn::create();
    data_column->get_data() = {17, 0, 0xFE, 1};
    auto null_column = NullColumn::create();
    null_column->get_data() = {1, 0, 1, 0};
    MockColumnExpr col1(expr_node, NullableColumn::create(std::move(data_column), std::move(null_column)));
    expr_node.is_nullable = false;
    MockConstVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 1);
    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    ColumnPtr v = expr->evaluate(nullptr, nullptr);
    ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state, [](ColumnPtr const& v) {
        ASSERT_EQ(4, v->size());
        ColumnViewer<TYPE_BOOLEAN> viewer(v);
        for (size_t j = 0; j < v->size(); ++j) {
            ASSERT_FALSE(viewer.is_null(j)) << "row " << j;
            ASSERT_EQ(1, (int)viewer.value(j)) << "row " << j;
        }
    });
}

TEST_F(VectorizedCompoundPredicateTest, notExpr) {
    expr_node.opcode = TExprOpcode::COMPOUND_NOT;
    expr_node.is_nullable = false;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));
    {
        MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 1);
        expr->_children.push_back(&col1);

        // normal int8
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_FALSE(ptr->is_nullable());
            ASSERT_TRUE(ptr->is_numeric());

            auto v = BooleanColumn::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(0, v->get_data()[j]);
            }
        });
    }

    {
        MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, 0);
        expr->_children.clear();
        expr->_children.push_back(&col1);

        // normal int8
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_FALSE(ptr->is_nullable());
            ASSERT_TRUE(ptr->is_numeric());

            auto v = BooleanColumn::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(1, v->get_data()[j]);
            }
        });
    }
}

TEST_F(VectorizedCompoundPredicateTest, testOnlyNullAndZeroRow) {
    expr_node.opcode = TExprOpcode::COMPOUND_AND;
    expr_node.is_nullable = true;
    std::unique_ptr<Expr> expr(VectorizedCompoundPredicateFactory::from_thrift(expr_node));

    MockNullVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 0, 0);
    col1.only_null = true;
    ASSERT_EQ(0, col1.evaluate(nullptr, nullptr)->size());

    MockNullVectorizedExpr<TYPE_BOOLEAN> col2(expr_node, 0, 0);
    ASSERT_EQ(0, col2.evaluate(nullptr, nullptr)->size());

    expr->_children.push_back(&col1);
    expr->_children.push_back(&col2);

    {
        ColumnPtr v = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(v, expr.get(), &runtime_state,
                                         [](ColumnPtr const& v) { ASSERT_EQ(0, v->size()); });
    }
}

class NgramBloomFilterNotPredicateTest : public ::testing::Test {
protected:
    void SetUp() override {
        ASSERT_OK(BloomFilter::create(BLOCK_BLOOM_FILTER, &_bf));
        ASSERT_OK(_bf->init(64, 0.01, HashStrategyPB::HASH_MURMUR3_X64_64));
        _options.index_gram_num = 4;
        _options.index_case_sensitive = true;
    }

    void TearDown() override {
        if (_context != nullptr) {
            _context->close(&_state);
        }
    }

    ColumnPtr make_input(std::initializer_list<const char*> values) {
        ColumnBuilder<TYPE_VARCHAR> builder(values.size());
        for (const char* value : values) {
            if (value == nullptr) {
                builder.append_null();
                continue;
            }
            builder.append(Slice(value));
            add_grams(value);
        }
        _input = builder.build(false);
        return _input;
    }

    void add_grams(const std::string& value) {
        // These test inputs are ASCII, so each four-byte window is a gram.
        for (size_t i = 0; i + _options.index_gram_num <= value.size(); ++i) {
            _bf->add_bytes(value.data() + i, _options.index_gram_num);
        }
    }

    Expr* make_column(const ColumnPtr& input) {
        TExprNode argument;
        argument.node_type = TExprNodeType::SLOT_REF;
        argument.type = gen_type_desc(TPrimitiveType::VARCHAR);
        return _pool.add(new MockColumnExpr(argument, input));
    }

    Expr* make_lower(Expr* argument) {
        TFunction function;
        TFunctionName name;
        name.__set_function_name("lower");
        function.__set_name(name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_fid(30140);
        function.__set_has_var_args(false);
        function.__set_arg_types({gen_type_desc(TPrimitiveType::VARCHAR)});
        function.__set_ret_type(gen_type_desc(TPrimitiveType::VARCHAR));

        TExprNode node;
        node.node_type = TExprNodeType::FUNCTION_CALL;
        node.num_children = 1;
        node.type = gen_type_desc(TPrimitiveType::VARCHAR);
        node.__set_fn(function);
        auto* lower = _pool.add(new VectorizedFunctionCallExpr(node));
        lower->add_child(argument);
        return lower;
    }

    Expr* make_like(const ColumnPtr& input, const std::string& pattern) {
        return make_like(make_column(input), pattern);
    }

    Expr* make_like(Expr* haystack, const std::string& pattern) {
        TFunction function;
        TFunctionName name;
        name.__set_function_name("LIKE");
        function.__set_name(name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_fid(60010);
        function.__set_has_var_args(false);
        function.__set_arg_types({gen_type_desc(TPrimitiveType::VARCHAR), gen_type_desc(TPrimitiveType::VARCHAR)});
        function.__set_ret_type(gen_type_desc(TPrimitiveType::BOOLEAN));

        TExprNode node;
        node.node_type = TExprNodeType::FUNCTION_CALL;
        node.num_children = 2;
        node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        node.__set_fn(function);
        auto* like = _pool.add(new VectorizedFunctionCallExpr(node));

        TExprNode argument;
        argument.node_type = TExprNodeType::SLOT_REF;
        argument.type = gen_type_desc(TPrimitiveType::VARCHAR);
        like->add_child(haystack);
        like->add_child(_pool.add(new MockConstVectorizedExpr<TYPE_VARCHAR>(argument, pattern)));
        return like;
    }

    Expr* make_compound(TExprOpcode::type opcode, std::initializer_list<Expr*> children) {
        TExprNode node;
        node.node_type = TExprNodeType::COMPOUND_PRED;
        node.__set_opcode(opcode);
        node.num_children = children.size();
        node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        auto* expr = _pool.add(VectorizedCompoundPredicateFactory::from_thrift(node));
        for (Expr* child : children) {
            expr->add_child(child);
        }
        return expr;
    }

    void prepare(Expr* root) {
        _context = std::make_unique<ExprContext>(root);
        ASSERT_OK(_context->prepare(&_state));
        ASSERT_OK(_context->open(&_state));
    }

    void check_rows(std::initializer_list<int> expected) {
        Chunk chunk;
        chunk.append_column(_input, 0);
        auto result = _context->evaluate(&chunk);
        ASSERT_OK(result);
        ASSERT_EQ(expected.size(), result.value()->size());
        ColumnViewer<TYPE_BOOLEAN> viewer(result.value());
        size_t row = 0;
        for (int value : expected) {
            EXPECT_EQ(value < 0, viewer.is_null(row)) << "row " << row;
            if (value >= 0) {
                EXPECT_EQ(value, viewer.value(row)) << "row " << row;
            }
            ++row;
        }
    }

    RuntimeState _state;
    ObjectPool _pool;
    std::unique_ptr<ExprContext> _context;
    std::unique_ptr<BloomFilter> _bf;
    ColumnPtr _input;
    NgramBloomFilterReaderOptions _options;
};

TEST_F(NgramBloomFilterNotPredicateTest, MissingGramsKeepNonmatchingRows) {
    auto* like = make_like(make_input({"alpha", "", nullptr}), "%30:30%");
    auto* not_like = make_compound(TExprOpcode::COMPOUND_NOT, {like});
    ASSERT_NO_FATAL_FAILURE(prepare(not_like));

    ASSERT_TRUE(like->support_ngram_bloom_filter(_context.get()));
    ASSERT_FALSE(like->ngram_bloom_filter(_context.get(), _bf.get(), _options));
    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1, 1, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, MatchingGramsKeepMixedPage) {
    auto* like = make_like(make_input({"prefix30:30suffix", "alpha", "", nullptr}), "%30:30%");
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_NOT, {like})));

    ASSERT_TRUE(like->ngram_bloom_filter(_context.get(), _bf.get(), _options));
    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    // A positive bloom-filter probe cannot be inverted: some rows still match NOT LIKE.
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({0, 1, 1, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, AllMatchingRowsAreRejectedByRowEvaluation) {
    auto* like = make_like(make_input({"30:30", "prefix30:30suffix"}), "%30:30%");
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_NOT, {like})));

    ASSERT_TRUE(like->ngram_bloom_filter(_context.get(), _bf.get(), _options));
    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({0, 0});
}

TEST_F(NgramBloomFilterNotPredicateTest, NullOnlyPagePreservesNullSemantics) {
    auto* like = make_like(make_input({nullptr, nullptr}), "%30:30%");
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_NOT, {like})));

    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({-1, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, NestedNegationsKeepPage) {
    Expr* root = make_like(make_input({"alpha", nullptr}), "%30:30%");
    for (int i = 0; i < 3; ++i) {
        root = make_compound(TExprOpcode::COMPOUND_NOT, {root});
    }
    ASSERT_NO_FATAL_FAILURE(prepare(root));

    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, NegatedDisjunctionKeepsPage) {
    auto input = make_input({"alpha", "", nullptr});
    auto* either_like =
            make_compound(TExprOpcode::COMPOUND_OR, {make_like(input, "%30:30%"), make_like(input, "%missing%")});
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_NOT, {either_like})));

    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1, 1, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, ConjunctionDoesNotPruneUsingNegatedChild) {
    auto input = make_input({"keep", "skip", nullptr});
    auto* not_like = make_compound(TExprOpcode::COMPOUND_NOT, {make_like(input, "%30:30%")});
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_AND, {not_like, make_like(input, "%keep%")})));

    // The positive LIKE enables bloom-filter evaluation of the parent. Its
    // recursive evaluation must still leave the NOT child's page unpruned.
    EXPECT_TRUE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1, 0, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, ConjunctionStillPrunesUsingPositiveChild) {
    auto input = make_input({"alpha", "", nullptr});
    auto* not_like = make_compound(TExprOpcode::COMPOUND_NOT, {make_like(input, "%30:30%")});
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_AND, {not_like, make_like(input, "%keep%")})));

    EXPECT_TRUE(_context->support_ngram_bloom_filter());
    EXPECT_FALSE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({0, 0, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, DisjunctionPrunesOnlyIfEveryBranchIsMissing) {
    auto input = make_input({"keep", "skip", nullptr});
    auto* missing = make_like(input, "%absent%");
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_OR, {missing, make_like(input, "%keep%")})));
    EXPECT_TRUE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1, 0, -1});
}

TEST_F(NgramBloomFilterNotPredicateTest, DisjunctionOfMissingBranchesPrunes) {
    auto input = make_input({"alpha"});
    ASSERT_NO_FATAL_FAILURE(prepare(
            make_compound(TExprOpcode::COMPOUND_OR, {make_like(input, "%absent%"), make_like(input, "%keep%")})));
    EXPECT_TRUE(_context->support_ngram_bloom_filter());
    EXPECT_FALSE(_context->ngram_bloom_filter(_bf.get(), _options));
}

TEST_F(NgramBloomFilterNotPredicateTest, DisjunctionWithUnsupportedBranchKeepsPage) {
    auto input = make_input({"alpha"});
    auto* not_like = make_compound(TExprOpcode::COMPOUND_NOT, {make_like(input, "%absent%")});
    ASSERT_NO_FATAL_FAILURE(prepare(make_compound(TExprOpcode::COMPOUND_OR, {not_like, make_like(input, "%keep%")})));
    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1});
}

// "x = false" is true for the rows that do not match.
TEST_F(NgramBloomFilterNotPredicateTest, ComparisonOfLikeKeepsPage) {
    auto input = make_input({"alpha"});
    TExprNode node;
    node.node_type = TExprNodeType::BINARY_PRED;
    node.__set_opcode(TExprOpcode::EQ);
    node.num_children = 2;
    node.__set_child_type(TPrimitiveType::BOOLEAN);
    node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    auto* eq = _pool.add(VectorizedBinaryPredicateFactory::from_thrift(node));
    TExprNode literal;
    literal.node_type = TExprNodeType::BOOL_LITERAL;
    literal.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    eq->add_child(make_like(input, "%absent%"));
    eq->add_child(_pool.add(new MockConstVectorizedExpr<TYPE_BOOLEAN>(literal, false)));
    ASSERT_NO_FATAL_FAILURE(prepare(eq));
    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1});
}

// A case-insensitive index holds the lowered ngrams, so LIKE on lower(column) can prune by it, but not by a
// case-sensitive one.
TEST_F(NgramBloomFilterNotPredicateTest, LikeOnLowerPrunesOnlyCaseInsensitiveIndex) {
    auto input = make_input({"STARROCKS"});
    // A case-insensitive index holds the grams of the lowered value.
    add_grams("starrocks");
    ASSERT_NO_FATAL_FAILURE(prepare(make_like(make_lower(make_column(input)), "%absent%")));
    EXPECT_TRUE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    _options.index_case_sensitive = false;
    EXPECT_FALSE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({0});
}

TEST_F(NgramBloomFilterNotPredicateTest, LikeOnLowerKeepsMatchingPage) {
    auto input = make_input({"STARROCKS"});
    add_grams("starrocks");
    _options.index_case_sensitive = false;
    ASSERT_NO_FATAL_FAILURE(prepare(make_like(make_lower(make_column(input)), "%Rocks%")));
    EXPECT_TRUE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    _context->close(&_state);
    _context.reset();

    ASSERT_NO_FATAL_FAILURE(prepare(make_like(make_lower(make_column(input)), "%rocks%")));
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
    check_rows({1});
}

// lower() with UTF-8 support does not lower every character as the index does.
TEST_F(NgramBloomFilterNotPredicateTest, LikeOnUtf8LowerKeepsPage) {
    _state._query_options.__set_lower_upper_support_utf8(true);
    auto input = make_input({"starrocks"});
    _options.index_case_sensitive = false;
    ASSERT_NO_FATAL_FAILURE(prepare(make_like(make_lower(make_column(input)), "%absent%")));
    EXPECT_FALSE(_context->support_ngram_bloom_filter());
    EXPECT_TRUE(_context->ngram_bloom_filter(_bf.get(), _options));
}

} // namespace starrocks
