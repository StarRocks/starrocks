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

#include "exprs/cast_expr.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <vector>

#include "butil/time.h"
#include "column/column_builder.h"
#include "column/column_viewer.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/type_traits.h"
#include "column/variant_column.h"
#include "column/vectorized_fwd.h"
#include "exprs/expr_context.h"
#include "exprs/exprs_test_helper.h"
#include "exprs/mock_vectorized_expr.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/datetime_value.h"
#include "runtime/runtime_state.h"
#include "runtime/time_types.h"
#include "types/date_value.h"
#include "types/logical_type.h"
#include "types/timestamp_value.h"
#include "util/json.h"
#include "util/slice.h"
#include "util/variant_encoder.h"

namespace starrocks {

class VectorizedCastExprTest : public ::testing::Test {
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

TEST_F(VectorizedCastExprTest, IntCastToDate) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::DATE);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 20111101);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_date());

        auto v = ColumnHelper::cast_to_raw<TYPE_DATE>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(DateValue::create(2011, 11, 01), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, BigIntCastToTimestamp) {
    expr_node.child_type = TPrimitiveType::BIGINT;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 20220203112345);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->immutable_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, BigIntCastToTimestampError) {
    expr_node.child_type = TPrimitiveType::BIGINT;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 20220003112345);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ASSERT_TRUE(ptr->is_nullable());

        ASSERT_FALSE(ptr->is_timestamp());

        ASSERT_TRUE(ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column()->is_timestamp());

        for (int j = 0; j < ptr->size(); ++j) {
            ASSERT_TRUE(ptr->is_null(j));
        }

        // error cast
        ASSERT_EQ(nullptr, TimestampColumn::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, dateCastToBoolean) {
    expr_node.child_type = TPrimitiveType::DATE;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATE> col1(expr_node, 10, DateValue::create(123123, 1, 1));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = BooleanColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(true, v->immutable_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, timestampCastToBoolean) {
    expr_node.child_type = TPrimitiveType::DATETIME;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATETIME> col1(expr_node, 10, TimestampValue::create(12, 1, 1, 25, 1, 1));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = BooleanColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(true, v->immutable_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringLiteralTrueCastToBoolean) {
    expr_node.child_type = TPrimitiveType::CHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string s = "true";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_CHAR> col1(expr_node, 10, Slice(s));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = BooleanColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(true, v->immutable_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringLiteralFalseCastToBoolean) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string s = "false";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_CHAR> col1(expr_node, 10, Slice(s));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = BooleanColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(false, v->immutable_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringLiteralIntCastToBoolean) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string s = "1";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_CHAR> col1(expr_node, 10, Slice(s));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = BooleanColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(true, v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

template <LogicalType FromType, LogicalType ToType>
static void numeric_cast_with_jit(RuntimeState* runtime_state, TExprNode& cast_expr) {
    ObjectPool pool;
    typedef RunTimeCppType<FromType> FromCppType;
    typedef RunTimeCppType<ToType> ToCppType;
    auto max = std::numeric_limits<FromCppType>::max();
    auto min = std::numeric_limits<FromCppType>::min();
    FromCppType data[] = {0,
                          1,
                          -1,
                          max,
                          min,
                          static_cast<FromCppType>(max - 1),
                          static_cast<FromCppType>(min + 1),
                          static_cast<FromCppType>(max / 2),
                          static_cast<FromCppType>(min / 2),
                          static_cast<FromCppType>(max / 2 + 1),
                          static_cast<FromCppType>(min / 2 - 1)};
    cast_expr.child_type = to_thrift(FromType);
    cast_expr.type = gen_type_desc(to_thrift(ToType));
    if constexpr (static_cast<ToCppType>(std::numeric_limits<ToCppType>::max()) <
                  static_cast<FromCppType>(std::numeric_limits<FromCppType>::max())) {
        cast_expr.is_nullable = true;
    } else {
        cast_expr.is_nullable = false;
    }
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));

    for (auto& d : data) {
        MockVectorizedExpr<FromType> col1(cast_expr, 1, d);
        expr->_children.clear();
        expr->_children.push_back(&col1);

        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_result_with_jit(ptr, expr.get(), runtime_state);
    }
}

TEST_F(VectorizedCastExprTest, numericJITCast) {
    numeric_cast_with_jit<TYPE_TINYINT, TYPE_TINYINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_TINYINT, TYPE_SMALLINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_TINYINT, TYPE_INT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_TINYINT, TYPE_BIGINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_TINYINT, TYPE_FLOAT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_TINYINT, TYPE_DOUBLE>(&runtime_state, expr_node);

    numeric_cast_with_jit<TYPE_SMALLINT, TYPE_TINYINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_SMALLINT, TYPE_SMALLINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_SMALLINT, TYPE_INT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_SMALLINT, TYPE_BIGINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_SMALLINT, TYPE_FLOAT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_SMALLINT, TYPE_DOUBLE>(&runtime_state, expr_node);

    numeric_cast_with_jit<TYPE_INT, TYPE_TINYINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_INT, TYPE_SMALLINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_INT, TYPE_INT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_INT, TYPE_BIGINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_INT, TYPE_FLOAT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_INT, TYPE_DOUBLE>(&runtime_state, expr_node);

    numeric_cast_with_jit<TYPE_BIGINT, TYPE_TINYINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_BIGINT, TYPE_SMALLINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_BIGINT, TYPE_INT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_BIGINT, TYPE_BIGINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_BIGINT, TYPE_FLOAT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_BIGINT, TYPE_DOUBLE>(&runtime_state, expr_node);

    numeric_cast_with_jit<TYPE_FLOAT, TYPE_TINYINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_FLOAT, TYPE_SMALLINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_FLOAT, TYPE_INT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_FLOAT, TYPE_BIGINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_FLOAT, TYPE_FLOAT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_FLOAT, TYPE_DOUBLE>(&runtime_state, expr_node);

    numeric_cast_with_jit<TYPE_DOUBLE, TYPE_TINYINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_DOUBLE, TYPE_SMALLINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_DOUBLE, TYPE_INT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_DOUBLE, TYPE_BIGINT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_DOUBLE, TYPE_FLOAT>(&runtime_state, expr_node);
    numeric_cast_with_jit<TYPE_DOUBLE, TYPE_DOUBLE>(&runtime_state, expr_node);
}

TEST_F(VectorizedCastExprTest, intCastSelfExpr) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 10);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_TRUE(ptr->is_numeric());

            // right cast
            auto v = Int32Column::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(10, v->immutable_data()[j]);
            }

            // error cast
            ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
        });
    }
}

TEST_F(VectorizedCastExprTest, intToFloatCastExpr) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::FLOAT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 10);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_TRUE(ptr->is_numeric());

            // right cast
            auto v = FloatColumn::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(10, v->immutable_data()[j]);
            }

            // error cast
            ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
        });
    }
}

TEST_F(VectorizedCastExprTest, intToInt8CastExpr) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::TINYINT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 10);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_TRUE(ptr->is_numeric());

            // right cast
            auto v = Int8Column::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(10, v->immutable_data()[j]);
            }

            // error cast
            ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
        });
    }
}

TEST_F(VectorizedCastExprTest, intToBigIntCastExpr) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::BIGINT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 10);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_TRUE(ptr->is_numeric());

            // right cast
            auto v = Int64Column::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(10, v->immutable_data()[j]);
            }

            // error cast
            ASSERT_EQ(nullptr, Int8Column::dynamic_pointer_cast(ptr));
        });
    }
}

TEST_F(VectorizedCastExprTest, NullableBooleanCastExpr) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    expr_node.is_nullable = true;

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    MockNullVectorizedExpr<TYPE_INT> col1(expr_node, 10, -1);
    expr_node.is_nullable = false;

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_FALSE(ptr->is_numeric());
            ASSERT_TRUE(ptr->is_nullable());

            // right cast
            auto v = BooleanColumn::static_pointer_cast(NullableColumn::static_pointer_cast(ptr)->data_column());
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(1, (v->immutable_data()[j]));
            }

            // error cast
            ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
        });
    }
}

TEST_F(VectorizedCastExprTest, dateCastToDecimalV2) {
    expr_node.child_type = TPrimitiveType::DATE;
    expr_node.type = gen_type_desc(TPrimitiveType::DECIMALV2);
    expr_node.type.types[0].scalar_type.__set_precision(10);
    expr_node.type.types[0].scalar_type.__set_scale(2);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATE> col1(expr_node, 10, DateValue::create(2000, 12, 31));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_decimal());

        // right cast
        auto v = DecimalColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(DecimalV2Value(20001231, 0), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, decimalV2CastToTimestamp) {
    expr_node.child_type = TPrimitiveType::DECIMALV2;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DECIMALV2> col1(expr_node, 10, DecimalV2Value("20010129123000"));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2001, 01, 29, 12, 30, 00), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, dateCastToTimestamp) {
    expr_node.child_type = TPrimitiveType::DATE;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATE> col1(expr_node, 10, DateValue::create(2010, 10, 20));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2010, 10, 20, 0, 0, 0), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, decimalCastString) {
    expr_node.child_type = TPrimitiveType::DECIMALV2;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(10);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DECIMALV2> col1(expr_node, 10, DecimalV2Value(123, 0));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_binary());

        // right cast
        auto v = BinaryColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(std::string("123"), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, intCastString) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(10);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, 12345);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_binary());

        // right cast
        auto v = BinaryColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(std::string("12345"), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, bigintCastCharTruncate) {
    expr_node.child_type = TPrimitiveType::BIGINT;
    expr_node.type = gen_type_desc(TPrimitiveType::CHAR);
    expr_node.__set_cast_char_truncate(true);
    expr_node.type.types[0].scalar_type.__set_len(10);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 4, (int64_t)1775580223839LL);
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_TRUE(ptr->is_binary());
    auto v = BinaryColumn::static_pointer_cast(ptr);
    ASSERT_EQ(4, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_EQ(std::string("1775580223"), v->get_slice(j));
    }
}

TEST_F(VectorizedCastExprTest, stringCastCharTruncate) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::CHAR);
    expr_node.__set_cast_char_truncate(true);
    expr_node.type.types[0].scalar_type.__set_len(5);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string s = "hello world";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 4, Slice(s));
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_TRUE(ptr->is_binary());
    auto v = BinaryColumn::static_pointer_cast(ptr);
    ASSERT_EQ(4, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_EQ(std::string("hello"), v->get_slice(j));
    }
}

TEST_F(VectorizedCastExprTest, stringCastVarcharNoTruncate) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(5);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string s = "hello world";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 4, Slice(s));
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_TRUE(ptr->is_binary());
    auto v = BinaryColumn::static_pointer_cast(ptr);
    ASSERT_EQ(4, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_EQ(std::string("hello world"), v->get_slice(j));
    }
}

TEST_F(VectorizedCastExprTest, stringCastWildcardCharNoTruncate) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::CHAR);
    expr_node.__set_cast_char_truncate(true);
    expr_node.type.types[0].scalar_type.__set_len(-1); // wildcard CHAR: no truncation

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string s = "hello world";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 4, Slice(s));
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_TRUE(ptr->is_binary());
    auto v = BinaryColumn::static_pointer_cast(ptr);
    ASSERT_EQ(4, v->size());
    for (int j = 0; j < v->size(); ++j) {
        ASSERT_EQ(std::string("hello world"), v->get_slice(j));
    }
}

TEST_F(VectorizedCastExprTest, charTruncateHandlesInvalidUtf8WithoutOverrun) {
    // Truncating invalid UTF-8 / raw VARBINARY bytes to CHAR(N) must not read past the slice end.
    // 0xE4 advertises a 3-byte UTF-8 char, but only 2 bytes are present.
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::CHAR);
    expr_node.__set_cast_char_truncate(true);
    expr_node.type.types[0].scalar_type.__set_len(1);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string bytes = "\xE4\xB8";
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 2, Slice(bytes));
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    ASSERT_TRUE(ptr->is_binary());
    auto v = BinaryColumn::static_pointer_cast(ptr);
    ASSERT_EQ(2, v->size());
    for (int j = 0; j < v->size(); ++j) {
        // Clamped to the slice end: never longer than the available bytes.
        ASSERT_LE(v->get_slice(j).size, bytes.size());
    }
}

TEST_F(VectorizedCastExprTest, implicitCharCastPreservesOversizedValues) {
    // Missing flags from older FEs and explicit false both keep values for sink validation.
    for (bool set_flag : {false, true}) {
        expr_node.child_type = TPrimitiveType::BIGINT;
        expr_node.type = gen_type_desc(TPrimitiveType::CHAR);
        expr_node.type.types[0].scalar_type.__set_len(10);
        if (set_flag) {
            expr_node.__set_cast_char_truncate(false);
        }
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
        TExprNode child_node = expr_node;
        child_node.type = gen_type_desc(TPrimitiveType::BIGINT);
        MockVectorizedExpr<TYPE_BIGINT> child(child_node, 4, 1775580223839LL);
        expr->_children.push_back(&child);
        ColumnPtr result = expr->evaluate(nullptr, nullptr);
        auto* strings = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(result.get());
        ASSERT_EQ(4, strings->size());
        for (size_t row = 0; row < strings->size(); ++row) {
            ASSERT_EQ(std::string("1775580223839"), strings->get_slice(row));
        }
    }
}

TEST_F(VectorizedCastExprTest, explicitCharCastPreservesUnicodeNullsAndConstants) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::CHAR);
    expr_node.type.types[0].scalar_type.__set_len(2);
    expr_node.__set_cast_char_truncate(true);
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    ColumnBuilder<TYPE_VARCHAR> builder(3);
    builder.append(Slice("中😀文"));
    builder.append_null();
    builder.append(Slice("hi"));
    TExprNode child_node = expr_node;
    child_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    MockExpr child(child_node, builder.build(false));
    expr->_children.push_back(&child);
    ColumnPtr result = expr->evaluate(nullptr, nullptr);
    ColumnViewer<TYPE_VARCHAR> viewer(result);
    ASSERT_EQ(3, viewer.size());
    ASSERT_EQ(std::string("中😀"), viewer.value(0).to_string());
    ASSERT_TRUE(viewer.is_null(1));
    ASSERT_EQ(std::string("hi"), viewer.value(2).to_string());

    ColumnBuilder<TYPE_VARCHAR> const_builder(1);
    const_builder.append(Slice("中😀文"));
    MockExpr constant(child_node, const_builder.build(true));
    expr->_children[0] = &constant;
    ObjectPool pool;
    Expr* cloned = Expr::copy(&pool, expr.get());
    result = cloned->evaluate(nullptr, nullptr);
    ASSERT_TRUE(result->is_constant());
    ColumnViewer<TYPE_VARCHAR> const_viewer(result);
    ASSERT_EQ(std::string("中😀"), const_viewer.value(0).to_string());

    MockExpr nulls(child_node, ColumnHelper::create_const_null_column(3));
    expr->_children[0] = &nulls;
    ASSERT_TRUE(expr->evaluate(nullptr, nullptr)->only_null());
}

TEST_F(VectorizedCastExprTest, booleanCastString) {
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(10);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_BOOLEAN> col1(expr_node, 10, true);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_binary());

        // right cast
        auto v = BinaryColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(std::string("1"), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, timestmapCastString) {
    expr_node.child_type = TPrimitiveType::DATETIME;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(10);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATETIME> col1(expr_node, 10, TimestampValue::create(2020, 02, 03, 1, 23, 45));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_binary());

        // right cast
        auto v = BinaryColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(std::string("2020-02-03 01:23:45"), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

// Exercises DEFINE_TEMPORAL_CAST_TO_STRING(TYPE_DATETIME, ...) with non-zero microseconds,
// i.e. the 26-char branch of timestamp::to_string(_, buf, n).
TEST_F(VectorizedCastExprTest, timestampCastStringWithMicros) {
    expr_node.child_type = TPrimitiveType::DATETIME;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(26);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATETIME> col1(expr_node, 5, TimestampValue::create(2020, 2, 3, 1, 23, 45, 123456));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_binary());

        auto v = BinaryColumn::static_pointer_cast(ptr);
        ASSERT_EQ(5, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(std::string("2020-02-03 01:23:45.123456"), v->get_slice(j));
        }
    }
}

// Exercises DEFINE_TEMPORAL_CAST_TO_STRING(TYPE_DATE, ...).
TEST_F(VectorizedCastExprTest, dateCastString) {
    expr_node.child_type = TPrimitiveType::DATE;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.type.types[0].scalar_type.__set_len(10);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATE> col1(expr_node, 10, DateValue::create(2020, 2, 3));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_binary());

        auto v = BinaryColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(std::string("2020-02-03"), v->get_slice(j));
        }

        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastInt) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("1234");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(1234, v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastIntError) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("123ad4");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_nullable());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(ptr->is_null(j));
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDouble) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DOUBLE);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("1234.1234");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_numeric());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DOUBLE>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(1234.1234, v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDoubleError) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DOUBLE);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("123ad4.123123");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_nullable());

        // right cast
        auto v =
                ColumnHelper::cast_to_raw<TYPE_DOUBLE>(ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(ptr->is_null(j));
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDecimal) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DECIMALV2);
    expr_node.type.types[0].scalar_type.__set_precision(10);
    expr_node.type.types[0].scalar_type.__set_scale(2);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    DecimalV2Value d(1794546454654654);
    std::string p = d.to_string();

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_decimal());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DECIMALV2>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(d, v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDecimalError) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DECIMALV2);
    expr_node.type.types[0].scalar_type.__set_precision(10);
    expr_node.type.types[0].scalar_type.__set_scale(2);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("asdfadsf");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_nullable());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DECIMALV2>(
                ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(ptr->is_null(j));
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDate) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATE);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("2023-12-02");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_date());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DATE>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(DateValue::create(2023, 12, 02), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDate2) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATE);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("   2023-12-02    ");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_date());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DATE>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(DateValue::create(2023, 12, 02), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastDateError) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATE);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("2023-12-asdf");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_nullable());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DATE>(ColumnHelper::as_raw_column<NullableColumn>(ptr)->data_column());
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(ptr->is_null(j));
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastTimestmap) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("2022-02-03 11:23:45");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapFailed0) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    // readable string
    std::string p("1, 342, 2222");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        // right cast
        auto v = NullableColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapFailed1) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::vector<uint64_t> bits;
    bits.push_back(1);
    bits.push_back(342);
    bits.push_back(2222);
    BitmapValue bitmap_value(bits);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());
    // non-exist type bitmap.
    *((uint8_t*)(buf.c_str())) = (uint8_t)14;

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = NullableColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapSingle) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    BitmapValue bitmap_value;
    bitmap_value.add(1);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = BitmapColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        Buffer<int64_t> expect_array;
        expect_array.push_back(1);

        for (int j = 0; j < v->size(); ++j) {
            Buffer<int64_t> array;
            v->get_data()[j]->to_array(&array);
            ASSERT_EQ(expect_array, array);
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapSingleFailed) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    BitmapValue bitmap_value;
    bitmap_value.add(1);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());

    size_t half_length = buf.size() / 2;

    // set smaller length.
    buf.resize(half_length);

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = NullableColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapSet) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    BitmapValue bitmap_value;
    bitmap_value.add(1);
    bitmap_value.add(2);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = BitmapColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        Buffer<int64_t> expect_array;
        expect_array.push_back(1);
        expect_array.push_back(2);

        for (int j = 0; j < v->size(); ++j) {
            Buffer<int64_t> array;
            v->get_data()[j]->to_array(&array);
            ASSERT_EQ(expect_array, array);
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapSetFailed) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    BitmapValue bitmap_value;
    bitmap_value.add(1);
    bitmap_value.add(2);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());

    size_t half_length = buf.size() / 2;

    // set smaller length.
    buf.resize(half_length);

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = NullableColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapMap) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::vector<uint64_t> bits;
    bits.push_back(1);
    bits.push_back(342);
    bits.push_back(2222);
    BitmapValue bitmap_value(bits);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = BitmapColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        Buffer<int64_t> expect_array;
        expect_array.push_back(1);
        expect_array.push_back(342);
        expect_array.push_back(2222);

        for (int j = 0; j < v->size(); ++j) {
            Buffer<int64_t> array;
            v->get_data()[j]->to_array(&array);
            ASSERT_EQ(expect_array, array);
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastBitmapMapFailed) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::OBJECT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::vector<uint64_t> bits;
    bits.push_back(1);
    bits.push_back(342);
    bits.push_back(2222);
    BitmapValue bitmap_value(bits);

    std::string buf;
    buf.resize(bitmap_value.get_size_in_bytes());
    bitmap_value.write((char*)buf.c_str());
    size_t half_length = buf.size() / 2;

    // set smaller length.
    buf.resize(half_length);

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(buf));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = NullableColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastTimestmap2) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("    2022-02-03 11:23:45 ");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastTimestmap3) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("2022-02-03     11:23:45");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastTimestmap4) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("2022-02-03T11:23:45");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = TimestampColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->get_data()[j]);
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, stringCastTimestmapError) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("2022-02-03 asdfa");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ASSERT_TRUE(ptr->is_timestamp());

        // right cast
        auto v = ColumnHelper::cast_to_raw<TYPE_DATETIME>(ptr);
        ASSERT_EQ(10, v->size());

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

TEST_F(VectorizedCastExprTest, BigIntCastToInt) {
    expr_node.child_type = TPrimitiveType::BIGINT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.is_nullable = true;

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    expr_node.is_nullable = false;
    MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, INT64_MAX);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_TRUE(ptr->is_nullable());

            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_TRUE(ptr->is_null(j));
            }
        });
    }
}

TEST_F(VectorizedCastExprTest, BigIntCastToInt2) {
    expr_node.child_type = TPrimitiveType::BIGINT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_BIGINT> col1(expr_node, 10, 10);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_TRUE(ptr->is_numeric());

            // right cast
            auto v = Int32Column::static_pointer_cast(ptr);
            ASSERT_EQ(10, v->size());

            for (int j = 0; j < v->size(); ++j) {
                ASSERT_EQ(10, v->get_data()[j]);
            }
        });
    }
}

// The conversion goes through __wrap___floattidf, which the linker must pull out of the Runtime archive.
TEST_F(VectorizedCastExprTest, largeintCastToDouble) {
    const __int128 wide = static_cast<__int128>(1) << 100;
    const std::vector<std::pair<__int128, double>> cases = {
            {0, 0.0}, {10, 10.0}, {-10, -10.0}, {wide, 0x1p100}, {-wide, -0x1p100}};
    for (const auto& [input, expected] : cases) {
        expr_node.child_type = TPrimitiveType::LARGEINT;
        expr_node.type = gen_type_desc(TPrimitiveType::DOUBLE);
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

        expr_node.type = gen_type_desc(expr_node.child_type);
        MockVectorizedExpr<TYPE_LARGEINT> col1(expr_node, 10, input);
        expr->_children.push_back(&col1);

        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        auto v = DoubleColumn::dynamic_pointer_cast(ptr);
        ASSERT_NE(nullptr, v);
        ASSERT_EQ(10, v->size());
        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(expected, v->immutable_data()[j]);
        }
    }
}

TEST_F(VectorizedCastExprTest, IntCastToBigInt3) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::BIGINT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_INT> col1(expr_node, 10, INT_MAX);

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [](ColumnPtr const& ptr) {
            ASSERT_FALSE(ptr->is_nullable());

            auto p = ColumnHelper::cast_to<TYPE_BIGINT>(ptr);
            for (int j = 0; j < p->size(); ++j) {
                ASSERT_EQ(INT_MAX, p->get_data()[j]);
            }
        });
    }
}

TEST_F(VectorizedCastExprTest, stringCastToTime) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("15:15:15");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = DoubleColumn::static_pointer_cast(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_EQ(54915, v->get_data()[j]);
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastToTimeNull1) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("15:15:15:");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = ColumnHelper::as_column<NullableColumn>(ptr);

        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastToTimeNull2) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("15:60:15");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = ColumnHelper::as_column<NullableColumn>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastToTimeNull3) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("15:15");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = ColumnHelper::as_column<NullableColumn>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastToTimeNull4) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("      :60:16");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = ColumnHelper::as_column<NullableColumn>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, stringCastToTimeNull5) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    std::string p("15::15:15");

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(expr_node, 10, Slice(p));

    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = ColumnHelper::as_column<NullableColumn>(ptr);
        ASSERT_EQ(10, v->size());

        for (int j = 0; j < v->size(); ++j) {
            ASSERT_TRUE(v->is_null(j));
        }
    }
}

TEST_F(VectorizedCastExprTest, bigintToTime) {
    expr_node.child_type = TPrimitiveType::BIGINT;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    MockMultiVectorizedExpr<TYPE_BIGINT> col1(expr_node, 2, 32020, 346050);
    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto v = ColumnHelper::as_column<NullableColumn>(ptr);
        ASSERT_EQ(2, v->size());

        auto d = ColumnHelper::cast_to<TYPE_TIME>(v->data_column());

        ASSERT_FALSE(v->is_null(0));
        ASSERT_EQ(12020, d->get_data()[0]);
        ASSERT_TRUE(v->is_null(1));
    }
}

// Casts each value to TIME, one by one: the seconds, or nullopt for NULL.
template <LogicalType FromType>
static std::vector<std::optional<double>> cast_to_time(TExprNode expr_node, TPrimitiveType::type from_type,
                                                       const std::vector<RunTimeCppType<FromType>>& values) {
    expr_node.child_type = from_type;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);
    std::vector<std::optional<double>> result;
    for (const auto& value : values) {
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
        MockVectorizedExpr<FromType> col(expr_node, 1, value);
        expr->_children.push_back(&col);
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ColumnViewer<TYPE_TIME> viewer(ptr);
        if (viewer.is_null(0)) {
            result.emplace_back(std::nullopt);
        } else {
            result.emplace_back(viewer.value(0));
        }
        expr->_children.clear();
    }
    return result;
}

TEST_F(VectorizedCastExprTest, negativeBigintToTime) {
    // -21:21:02, -00:00:10, and -00:00:60, whose seconds are not valid
    auto result = cast_to_time<TYPE_BIGINT>(expr_node, TPrimitiveType::BIGINT, {-212102, -10, -60});
    std::vector<std::optional<double>> expected{-76862, -10, std::nullopt};
    ASSERT_EQ(expected, result);
}

TEST_F(VectorizedCastExprTest, doubleToTime) {
    // A fraction of a second is dropped. A NaN, an infinity or a number out of the range of int64_t is not a time.
    auto result = cast_to_time<TYPE_DOUBLE>(
            expr_node, TPrimitiveType::DOUBLE,
            {212102.9, -212102.9, std::nan(""), std::numeric_limits<double>::infinity(), 1e30, -1e30});
    std::vector<std::optional<double>> expected{76862, -76862, std::nullopt, std::nullopt, std::nullopt, std::nullopt};
    ASSERT_EQ(expected, result);
}

TEST_F(VectorizedCastExprTest, largeintToTime) {
    // Out of the range of int64_t: not a time
    auto result = cast_to_time<TYPE_LARGEINT>(expr_node, TPrimitiveType::LARGEINT,
                                              {int128_t(-212102), int128_t(1) << 100, -(int128_t(1) << 100)});
    std::vector<std::optional<double>> expected{-76862, std::nullopt, std::nullopt};
    ASSERT_EQ(expected, result);
}

TEST_F(VectorizedCastExprTest, negativeTimeRoundTrip) {
    // TIME -> BIGINT -> TIME keeps a negative time
    for (double time : {-76862.0, -10.0, -3020399.0}) {
        auto literal = timestamp::time_to_literal(time);
        auto result = cast_to_time<TYPE_BIGINT>(expr_node, TPrimitiveType::BIGINT, {static_cast<int64_t>(literal)});
        ASSERT_EQ(std::optional<double>(time), result[0]) << time;
    }
}

TEST_F(VectorizedCastExprTest, dateToTime) {
    expr_node.child_type = TPrimitiveType::DATE;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));

    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATE> col1(expr_node, 2, DateValue::create(2000, 12, 01));
    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto d = ColumnHelper::cast_to<TYPE_TIME>(ptr);
        ASSERT_EQ(2, d->size());

        ASSERT_EQ(0, d->get_data()[0]);
        ASSERT_EQ(0, d->get_data()[1]);
    }
}

TEST_F(VectorizedCastExprTest, datetimeToTime) {
    expr_node.child_type = TPrimitiveType::DATETIME;
    expr_node.type = gen_type_desc(TPrimitiveType::TIME);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_DATETIME> col1(expr_node, 2, TimestampValue::create(2000, 12, 1, 12, 30, 00));
    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto d = ColumnHelper::cast_to<TYPE_TIME>(ptr);
        ASSERT_EQ(2, d->size());

        ASSERT_EQ(45000, d->get_data()[0]);
        ASSERT_EQ(45000, d->get_data()[1]);
    }
}

TEST_F(VectorizedCastExprTest, timeToInt) {
    expr_node.child_type = TPrimitiveType::TIME;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_TIME> col1(expr_node, 2, 76862);
    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto d = ColumnHelper::cast_to<TYPE_INT>(ptr);
        ASSERT_EQ(2, d->size());

        ASSERT_EQ(212102, d->get_data()[0]);
        ASSERT_EQ(212102, d->get_data()[1]);
    }
}

TEST_F(VectorizedCastExprTest, negativeTimeToInt) {
    expr_node.child_type = TPrimitiveType::TIME;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(expr_node.child_type);
    // -21:21:02
    MockVectorizedExpr<TYPE_TIME> col1(expr_node, 2, -76862);
    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto d = ColumnHelper::cast_to<TYPE_INT>(ptr);
        ASSERT_EQ(2, d->size());

        ASSERT_EQ(-212102, d->immutable_data()[0]);
        ASSERT_EQ(-212102, d->immutable_data()[1]);
    }
}

TEST_F(VectorizedCastExprTest, timeToVarchar) {
    expr_node.child_type = TPrimitiveType::TIME;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
    expr_node.type = gen_type_desc(expr_node.child_type);
    MockVectorizedExpr<TYPE_TIME> col1(expr_node, 2, 8521);
    expr->_children.push_back(&col1);

    {
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);

        // right cast
        auto d = ColumnHelper::cast_to<TYPE_VARCHAR>(ptr);
        ASSERT_EQ(2, d->size());

        ASSERT_EQ("02:22:01", d->get_data()[0]);
        ASSERT_EQ("02:22:01", d->get_data()[1]);
    }
}

template <LogicalType toType, class JsonValueType>
static typename RunTimeColumnType<toType>::Ptr evaluateCastFromJson(TExprNode& cast_expr, JsonValueType json_str) {
    TPrimitiveType::type t_type = to_thrift(toType);
    cast_expr.type = gen_type_desc(t_type);

    std::cerr << "evaluate cast from json: " << json_str << std::endl;

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(cast_expr));

    StatusOr<JsonValue> json = JsonValue::from(json_str);
    if (!json.ok()) {
        return nullptr;
    }
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<TYPE_JSON> col1(cast_expr, 2, &json.value());
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    if (!ptr) {
        return nullptr;
    }
    return ColumnHelper::cast_to<toType>(ptr);
}

template <LogicalType toType, class JsonValueType>
static ColumnPtr evaluateCastJsonNullable(TExprNode& cast_expr, const JsonValueType& json_str) {
    std::cerr << "evaluate castCast: " << json_str << std::endl;
    TPrimitiveType::type t_type = to_thrift(toType);
    cast_expr.type = gen_type_desc(t_type);

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(cast_expr));
    if (!expr) {
        return nullptr;
    }
    StatusOr<JsonValue> json = JsonValue::from(json_str);

    if (!json.ok()) {
        return nullptr;
    }
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<TYPE_JSON> col1(cast_expr, 2, &json.value());
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    return ptr;
}

// Test cast json value to SQL type
TEST_F(VectorizedCastExprTest, jsonToValue) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.child_type = TPrimitiveType::JSON;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    // cast self
    auto jsonCol = evaluateCastFromJson<TYPE_JSON>(cast_expr, "{\"a\": 1}");
    EXPECT_EQ("{\"a\": 1}", jsonCol->get_data()[0]->to_string().value());

    // cast success
    EXPECT_EQ(1, evaluateCastFromJson<TYPE_INT>(cast_expr, 1)->get_data()[0]);
    EXPECT_EQ(1.1, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, 1.1)->get_data()[0]);
    EXPECT_EQ(true, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, true)->get_data()[0]);
    EXPECT_EQ(false, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, false)->get_data()[0]);
    EXPECT_EQ("a", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "\"a\"")->get_data()[0]);
    EXPECT_EQ("1", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "\"1\"")->get_data()[0]);
    EXPECT_EQ("[1, 2, 3]", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "[1,2,3]")->get_data()[0]);
    EXPECT_EQ("1", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "1")->get_data()[0]);
    EXPECT_EQ("1.1", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "1.1")->get_data()[0]);
    EXPECT_EQ("true", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "true")->get_data()[0]);
    EXPECT_EQ("star", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "\"star\"")->get_data()[0]);
    EXPECT_EQ("{\"a\": 1}", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "{\"a\": 1}")->get_data()[0]);

    EXPECT_EQ(true, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, "\"1123\"")->get_data()[0]);
    EXPECT_EQ(true, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, "\"true\"")->get_data()[0]);
    EXPECT_EQ(true, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, 123)->get_data()[0]);
    EXPECT_EQ(true, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, 234.453)->get_data()[0]);

    EXPECT_EQ(false, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, "\"0\"")->get_data()[0]);
    EXPECT_EQ(false, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, "\"false\"")->get_data()[0]);
    EXPECT_EQ(false, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, 0)->get_data()[0]);
    EXPECT_EQ(false, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, 0.000)->get_data()[0]);

    EXPECT_EQ(123123, evaluateCastFromJson<TYPE_INT>(cast_expr, "\"123123\"")->get_data()[0]);
    EXPECT_EQ(123123, evaluateCastFromJson<TYPE_INT>(cast_expr, "123123")->get_data()[0]);
    EXPECT_EQ(123, evaluateCastFromJson<TYPE_INT>(cast_expr, 123.123)->get_data()[0]);
    EXPECT_EQ(1, evaluateCastFromJson<TYPE_INT>(cast_expr, true)->get_data()[0]);
    EXPECT_EQ(0, evaluateCastFromJson<TYPE_INT>(cast_expr, false)->get_data()[0]);

    EXPECT_EQ(123.123, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, "\"123.123\"")->get_data()[0]);
    EXPECT_EQ(123, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, "\"123\"")->get_data()[0]);
    EXPECT_EQ(123.123, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, "123.123")->get_data()[0]);
    EXPECT_EQ(123, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, "123")->get_data()[0]);
    EXPECT_EQ(1, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, true)->get_data()[0]);
    EXPECT_EQ(0, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, false)->get_data()[0]);

    // implicit json type case
    EXPECT_EQ(1.0, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, 1)->get_data()[0]);
    EXPECT_EQ(1, evaluateCastFromJson<TYPE_INT>(cast_expr, 1.1)->get_data()[0]);

    // cast failed
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(cast_expr, "\"a\"")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(cast_expr, "false")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(cast_expr, "null")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(cast_expr, "[1,2]")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_BOOLEAN>(cast_expr, "\"a\"")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_BOOLEAN>(cast_expr, "1.0")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_BOOLEAN>(cast_expr, "null")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_BOOLEAN>(cast_expr, "[]")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_BOOLEAN>(cast_expr, "{}")));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(cast_expr, "\"123.123\"")));

    // overflow
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_TINYINT>(cast_expr, 100000)));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_TINYINT>(cast_expr, -100000)));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(
                         cast_expr, std::to_string(std::numeric_limits<int64_t>::max()))));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_INT>(
                         cast_expr, std::to_string(std::numeric_limits<int64_t>::lowest()))));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_FLOAT>(
                         cast_expr, std::to_string(std::numeric_limits<double>::max()))));
    EXPECT_EQ(2, ColumnHelper::count_nulls(evaluateCastJsonNullable<TYPE_FLOAT>(
                         cast_expr, std::to_string(std::numeric_limits<double>::lowest()))));

    // Not supported
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_DECIMALV2>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_DECIMAL32>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_DECIMAL64>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_DECIMAL128>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_TIME>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_DATE>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_DATETIME>(cast_expr, "1"));
    EXPECT_EQ(nullptr, evaluateCastJsonNullable<TYPE_HLL>(cast_expr, "1"));
}

template <LogicalType fromType>
static std::string evaluateCastToJson(TExprNode& cast_expr, RunTimeCppType<fromType> value) {
    cast_expr.child_type = to_thrift(fromType);
    cast_expr.type = gen_type_desc(to_thrift(TYPE_JSON));

    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(cast_expr));
    if (!expr.get()) {
        return "";
    }
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<fromType> col1(cast_expr, 2, value);
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    if (!ptr) {
        return nullptr;
    }
    if (ptr->has_null()) {
        return "";
    }
    ColumnPtr result_column = ColumnHelper::cast_to<TYPE_JSON>(ptr);
    if (result_column->is_null(0)) {
        return "";
    }
    const JsonValue* json = result_column->get(0).get_json();
    auto json_str = json->to_string();
    if (!json_str.ok()) {
        return "";
    }
    return json_str.value();
}

TEST_F(VectorizedCastExprTest, sqlToJson) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    // boolean
    {
        EXPECT_EQ("true", evaluateCastToJson<TYPE_BOOLEAN>(cast_expr, true));
        EXPECT_EQ("false", evaluateCastToJson<TYPE_BOOLEAN>(cast_expr, false));
    }
    // int
    {
        EXPECT_EQ("123", evaluateCastToJson<TYPE_INT>(cast_expr, 123));
        EXPECT_EQ("-123", evaluateCastToJson<TYPE_INT>(cast_expr, -123));
        EXPECT_EQ("-1", evaluateCastToJson<TYPE_TINYINT>(cast_expr, -1));
        EXPECT_EQ("-1", evaluateCastToJson<TYPE_SMALLINT>(cast_expr, -1));
        EXPECT_EQ("10000000000", evaluateCastToJson<TYPE_BIGINT>(cast_expr, 1E10));
        EXPECT_EQ("10000000000", evaluateCastToJson<TYPE_LARGEINT>(cast_expr, 1E10));
        EXPECT_EQ("", evaluateCastToJson<TYPE_LARGEINT>(cast_expr, RunTimeTypeLimits<TYPE_LARGEINT>::max_value()));
        EXPECT_EQ("", evaluateCastToJson<TYPE_LARGEINT>(cast_expr, RunTimeTypeLimits<TYPE_LARGEINT>::min_value()));
    }

    // double/float
    {
        EXPECT_EQ("1.23", evaluateCastToJson<TYPE_DOUBLE>(cast_expr, 1.23));
        EXPECT_EQ("-1.23", evaluateCastToJson<TYPE_DOUBLE>(cast_expr, -1.23));

        EXPECT_EQ("1.23", evaluateCastToJson<TYPE_FLOAT>(cast_expr, 1.23).substr(0, 4));
        EXPECT_EQ("-1.23", evaluateCastToJson<TYPE_FLOAT>(cast_expr, -1.23).substr(0, 5));
    }

    // string
    {
        EXPECT_EQ(R"("star")", evaluateCastToJson<TYPE_CHAR>(cast_expr, "star"));
        EXPECT_EQ(R"(" star")", evaluateCastToJson<TYPE_VARCHAR>(cast_expr, " star"));

        EXPECT_EQ(R"(" 1")", evaluateCastToJson<TYPE_CHAR>(cast_expr, " 1"));
        EXPECT_EQ(R"("1")", evaluateCastToJson<TYPE_CHAR>(cast_expr, "\"1\""));
        EXPECT_EQ(R"({})", evaluateCastToJson<TYPE_CHAR>(cast_expr, "{}"));
        EXPECT_EQ(R"({})", evaluateCastToJson<TYPE_CHAR>(cast_expr, "   {}"));
        EXPECT_EQ(R"({"star": "rocks"})", evaluateCastToJson<TYPE_CHAR>(cast_expr, R"({"star": "rocks"})"));
        EXPECT_EQ(R"([])", evaluateCastToJson<TYPE_CHAR>(cast_expr, "[]"));

        std::string str = "上海";
        EXPECT_EQ(R"("上海")", evaluateCastToJson<TYPE_CHAR>(cast_expr, str));
        EXPECT_EQ(R"("上海")", evaluateCastToJson<TYPE_VARCHAR>(cast_expr, str));
    }
    // json
    {
        JsonValue json = JsonValue::from_int(1);
        EXPECT_EQ(R"(1)", evaluateCastToJson<TYPE_JSON>(cast_expr, &json));
    }
    // temporal
    {
        EXPECT_EQ(R"("2023-03-14")", evaluateCastToJson<TYPE_DATE>(cast_expr, DateValue::create(2023, 3, 14)));
        EXPECT_EQ(R"("2023-03-14 01:02:03")",
                  evaluateCastToJson<TYPE_DATETIME>(cast_expr, TimestampValue::create(2023, 3, 14, 1, 2, 3)));
    }
}

TTypeDesc gen_multi_array_type_desc(const TPrimitiveType::type field_type, size_t dim) {
    std::vector<TTypeNode> types_list;
    TTypeDesc type_desc;

    for (auto i = 0; i < dim; ++i) {
        TTypeNode type_array;
        type_array.type = TTypeNodeType::ARRAY;
        types_list.push_back(type_array);
    }

    TTypeNode type_scalar;
    TScalarType scalar_type;
    scalar_type.__set_type(field_type);
    scalar_type.__set_precision(0);
    scalar_type.__set_scale(0);
    scalar_type.__set_len(0);
    type_scalar.__set_scalar_type(scalar_type);
    types_list.push_back(type_scalar);

    type_desc.__set_types(types_list);
    return type_desc;
}

static std::string cast_string_to_array(TExprNode& cast_expr, const TTypeDesc& type_desc, const std::string& str) {
    cast_expr.child_type = to_thrift(TYPE_VARCHAR);
    cast_expr.type = type_desc;

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<TYPE_VARCHAR> col1(cast_expr, 1, str);
    expr->_children.push_back(&col1);
    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    if (ptr->size() != 1) {
        return "EMPTY";
    }
    return ptr->debug_item(0);
}

TTypeDesc gen_array_type_desc(const TPrimitiveType::type field_type) {
    std::vector<TTypeNode> types_list;
    TTypeDesc type_desc;

    TTypeNode type_array;
    type_array.type = TTypeNodeType::ARRAY;
    types_list.push_back(type_array);

    TTypeNode type_scalar;
    TScalarType scalar_type;
    scalar_type.__set_type(field_type);
    scalar_type.__set_precision(0);
    scalar_type.__set_scale(0);
    scalar_type.__set_len(0);
    type_scalar.__set_scalar_type(scalar_type);
    types_list.push_back(type_scalar);

    type_desc.__set_types(types_list);
    return type_desc;
}

static std::string cast_string_to_array(TExprNode& cast_expr, LogicalType element_type, const std::string& str) {
    auto type_desc = gen_array_type_desc(to_thrift(element_type));
    return cast_string_to_array(cast_expr, type_desc, str);
}

static ColumnPtr cast_string_to_array_ptr(TExprNode& cast_expr, LogicalType element_type, const ColumnPtr& src) {
    auto type_desc = gen_array_type_desc(to_thrift(element_type));
    cast_expr.child_type = to_thrift(TYPE_VARCHAR);
    cast_expr.type = type_desc;

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));
    std::unique_ptr<starrocks::Expr> child_expr = std::make_unique<MockExpr>(cast_expr, src);
    expr->_children.push_back(child_expr.get());
    return expr->evaluate(nullptr, nullptr);
}

TEST_F(VectorizedCastExprTest, string_to_array) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    EXPECT_EQ("[1,2,3]", cast_string_to_array(cast_expr, TYPE_INT, "[1,2,3]"));
    EXPECT_EQ("[1,2,3]", cast_string_to_array(cast_expr, TYPE_INT, "[1,   2,  3]"));
    EXPECT_EQ("[]", cast_string_to_array(cast_expr, TYPE_INT, "[]"));
    EXPECT_EQ("[NULL,NULL,NULL]", cast_string_to_array(cast_expr, TYPE_INT, "[a,b,c]"));
    EXPECT_EQ("[NULL,NULL]", cast_string_to_array(cast_expr, TYPE_INT, "[\"a\",\"b\"]"));

    EXPECT_EQ("[1.1,2.2,3.3]", cast_string_to_array(cast_expr, TYPE_DOUBLE, "[1.1,2.2,3.3]"));

    // test invalid input
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_INT, ""));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_INT, "1,2,3"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_INT, "[[1,2,3]"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_INT, "[]]"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_INT, "[\"\']"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(['"'"])"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"( 1 )"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"( {} )"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"( {"a": 1} )"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"( "a" )"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"( ]]]] )"));
    EXPECT_EQ("NULL", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(1,2,3)"));

    // test cast to string array
    EXPECT_EQ(R"(['a','b'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(["a","b"])"));
    EXPECT_EQ(R"(['a','b'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"([a,b])"));
    EXPECT_EQ(R"(['"a,"b'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(["a,"b])"));
    EXPECT_EQ(R"(['a','b'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(["a", "b"])"));
    EXPECT_EQ(R"(['a',' b'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(["a", " b"])"));
    EXPECT_EQ(R"(['1','2'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"([1, 2])"));
    EXPECT_EQ(R"(['['])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(['['])"));
    EXPECT_EQ(R"(['"'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(['"'])"));
    EXPECT_EQ(R"(['"xxx'])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(['"xxx'])"));
    EXPECT_EQ(R"(['"', ','])", cast_string_to_array(cast_expr, TYPE_VARCHAR, R"(['"', ','])"));

    // test child type
    {
        // select cast('[[["1"]],[["1,3"],["2"],["1"]]]' as array<array<array<string>>>);
        auto type = gen_multi_array_type_desc(to_thrift(TYPE_VARCHAR), 3);
        EXPECT_EQ(R"([[['1']],[['1,3'],['2'],['1']]])",
                  cast_string_to_array(cast_expr, type, R"([[["1"]],[["1,3"],["2"],["1"]]])"));
        // select  cast('[[["1"]],[["1"],["2"],["1"]]]' as array<array<array<string>>>);
        EXPECT_EQ(R"([[['1']],[['1'],['2'],['1']]])",
                  cast_string_to_array(cast_expr, type, R"([[["1"]],[["1"],["2"],["1"]]])"));
        //  select cast('[[4],[[1, 2]]]' as array<array<array<string>>>);
        EXPECT_EQ(R"([[['4']],[['1','2']]])", cast_string_to_array(cast_expr, type, R"([[[4]],[[1, 2]]])"));
    }
}

// Test string to array with const input
TEST_F(VectorizedCastExprTest, string_to_array_with_const_input) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    // const null
    ColumnPtr src = ColumnHelper::create_const_null_column(2);
    auto result = cast_string_to_array_ptr(cast_expr, TYPE_VARCHAR, src);
    DCHECK_EQ(result->size(), 2);
    DCHECK(result->is_constant());
    DCHECK(result->only_null());

    // const string
    src = ColumnHelper::create_const_column<TYPE_VARCHAR>(R"(["a","b"])", 2);
    result = cast_string_to_array_ptr(cast_expr, TYPE_VARCHAR, src);
    DCHECK(result->is_constant());
    DCHECK_EQ(result->size(), 2);
    EXPECT_EQ("CONST: ['a','b']", result->debug_item(0));

    // const string: multi-dims
    src = ColumnHelper::create_const_column<TYPE_VARCHAR>(R"([[[4]],[[1, 2]]])", 2);
    result = cast_string_to_array_ptr(cast_expr, TYPE_VARCHAR, src);
    DCHECK(result->is_constant());
    DCHECK_EQ(result->size(), 2);
    EXPECT_EQ("CONST: ['[[4]]','[[1, 2]]']", result->debug_item(0));

    src = ColumnHelper::create_const_column<TYPE_VARCHAR>(R"([[1, 2, 3], [1, 2, 3]])", 2);
    result = cast_string_to_array_ptr(cast_expr, TYPE_VARCHAR, src);
    DCHECK(result->is_constant());
    DCHECK_EQ(result->size(), 2);
    EXPECT_EQ("CONST: ['[1, 2, 3]','[1, 2, 3]']", result->debug_item(0));
}

void array_delimeter_split(const Slice& src, std::vector<Slice>& res, std::vector<char>& stack);
TEST_F(VectorizedCastExprTest, string_split_test) {
    // normal test
    Slice a;
    std::vector<Slice> res;
    std::vector<char> stack;
    {
        // case 1
        res.clear();
        a = "a, b,";
        array_delimeter_split(a, res, stack);
        EXPECT_EQ(res[0], Slice("a"));
        EXPECT_EQ(res[1], Slice(" b"));
        EXPECT_EQ(res[2], Slice(""));

        // case 2
        res.clear();
        a = "aaaaa";
        array_delimeter_split(a, res, stack);
        EXPECT_EQ(res[0], Slice("aaaaa"));

        // case 3
        res.clear();
        a = "[a, b],[c, d]";
        array_delimeter_split(a, res, stack);
        EXPECT_EQ(res[0], Slice("[a, b]"));
        EXPECT_EQ(res[1], Slice("[c, d]"));

        // case 4
        res.clear();
        a = R"([["1"]],[["1,3"],["2"],["1"]])";
        array_delimeter_split(a, res, stack);
        EXPECT_EQ(res[0], Slice(R"([["1"]])"));
        EXPECT_EQ(res[1], Slice(R"([["1,3"],["2"],["1"]])"));

        res.clear();
        a = R"(["1"]][["1,3"],["2"],["1"]])";
        array_delimeter_split(a, res, stack);
    }
}

static std::string cast_json_to_array(TExprNode& cast_expr, LogicalType element_type, const std::string& str) {
    cast_expr.child_type = to_thrift(TYPE_JSON);
    cast_expr.type = gen_array_type_desc(to_thrift(element_type));

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));

    auto json = JsonValue::parse(str);
    if (!json.ok()) {
        return "INVALID JSON";
    }
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<TYPE_JSON> col1(cast_expr, 1, &json.value());
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    if (ptr->size() != 1) {
        return "EMPTY";
    }
    return ptr->debug_item(0);
}

TEST_F(VectorizedCastExprTest, json_to_array) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    EXPECT_EQ("[1,2,3]", cast_json_to_array(cast_expr, TYPE_INT, "[1,2,3]"));
    EXPECT_EQ("[1,2,3]", cast_json_to_array(cast_expr, TYPE_INT, "[1,   2,  3]"));
    EXPECT_EQ("[]", cast_json_to_array(cast_expr, TYPE_INT, "[]"));
    EXPECT_EQ("NULL", cast_json_to_array(cast_expr, TYPE_INT, ""));
    EXPECT_EQ("NULL", cast_json_to_array(cast_expr, TYPE_INT, "a"));
    EXPECT_EQ("[NULL,NULL]", cast_json_to_array(cast_expr, TYPE_INT, "[\"a\",\"b\"]"));

    EXPECT_EQ("[1.1,2.2,3.3]", cast_json_to_array(cast_expr, TYPE_DOUBLE, "[1.1,2.2,3.3]"));

    EXPECT_EQ(R"(['a','b'])", cast_json_to_array(cast_expr, TYPE_VARCHAR, R"(["a","b"])"));
    EXPECT_EQ(R"(['a','b'])", cast_json_to_array(cast_expr, TYPE_VARCHAR, R"(["a", "b"])"));
    EXPECT_EQ(R"(['a',' b'])", cast_json_to_array(cast_expr, TYPE_VARCHAR, R"(["a", " b"])"));
    EXPECT_EQ(R"(['1','2'])", cast_json_to_array(cast_expr, TYPE_VARCHAR, R"([1, 2])"));

    EXPECT_EQ(R"([{"a": 1},{"a": 2}])", cast_json_to_array(cast_expr, TYPE_JSON, R"([{"a": 1}, {"a": 2}])"));
    EXPECT_EQ(R"([null,{"a": 2}])", cast_json_to_array(cast_expr, TYPE_JSON, R"( [null, {"a": 2}] )"));
    EXPECT_EQ("NULL", cast_json_to_array(cast_expr, TYPE_JSON, R"( {"a": 1} )"));
}

static ColumnPtr cast_json_to_array_ptr(TExprNode& cast_expr, LogicalType element_type, const ColumnPtr& src) {
    cast_expr.child_type = to_thrift(TYPE_JSON);
    cast_expr.type = gen_array_type_desc(to_thrift(element_type));

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));
    std::unique_ptr<starrocks::Expr> json_col = std::make_unique<MockExpr>(cast_expr, src);
    expr->_children.push_back(json_col.get());

    return expr->evaluate(nullptr, nullptr);
}

static ColumnPtr create_json_const_column(const std::string& str, size_t size) {
    auto json = JsonValue::parse(str);
    if (!json.ok()) {
        return nullptr;
    }
    return ColumnHelper::create_const_column<TYPE_JSON>(&json.value(), size);
}

// Test json to array with const input
TEST_F(VectorizedCastExprTest, json_to_array_with_const_input) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    // const null
    ColumnPtr src = ColumnHelper::create_const_null_column(2);
    auto result = cast_json_to_array_ptr(cast_expr, TYPE_JSON, std::move(src));
    DCHECK_EQ(result->size(), 2);
    DCHECK(result->is_constant());
    DCHECK(result->only_null());

    // const json
    src = create_json_const_column(R"(["a","b"])", 2);
    result = cast_json_to_array_ptr(cast_expr, TYPE_JSON, std::move(src));
    DCHECK(result->is_constant());
    DCHECK_EQ(result->size(), 2);
    EXPECT_EQ("CONST: [\"a\",\"b\"]", result->debug_item(0));

    // const json: multi-dims
    src = create_json_const_column(R"([{"a": 1}, {"a": 2}])", 2);
    result = cast_json_to_array_ptr(cast_expr, TYPE_JSON, std::move(src));
    DCHECK(result->is_constant());
    DCHECK_EQ(result->size(), 2);
    EXPECT_EQ("CONST: [{\"a\": 1},{\"a\": 2}]", result->debug_item(0));

    src = create_json_const_column(R"( [null, {"a": 2}] )", 2);
    result = cast_json_to_array_ptr(cast_expr, TYPE_JSON, std::move(src));
    DCHECK(result->is_constant());
    DCHECK_EQ(result->size(), 2);
    EXPECT_EQ("CONST: [null,{\"a\": 2}]", result->debug_item(0));
}

TEST_F(VectorizedCastExprTest, unsupported_test) {
    TExprNode cast_expr;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.__set_opcode(TExprOpcode::CAST);
    cast_expr.num_children = 1;

    // can't cast arry<array<int>> to array<bool> rather than crash
    cast_expr.type = gen_multi_array_type_desc(to_thrift(TYPE_BOOLEAN), 1);
    cast_expr.__isset.child_type = false;
    cast_expr.__set_child_type_desc(gen_multi_array_type_desc(to_thrift(TYPE_INT), 2));
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(cast_expr));
    ASSERT_TRUE(expr == nullptr);

    // can't cast array<int> to varchar
    cast_expr.type = gen_type_desc(to_thrift(LogicalType::TYPE_VARCHAR));
    cast_expr.__isset.child_type = false;
    cast_expr.__set_child_type_desc(gen_multi_array_type_desc(to_thrift(TYPE_INT), 1));
    std::unique_ptr<Expr> expr2(VectorizedCastExprFactory::from_thrift(cast_expr));
    ASSERT_TRUE(expr2 == nullptr);

    Expr* expr3 = nullptr;
    ObjectPool pool;
    ASSERT_FALSE(Expr::create_vectorized_expr(&pool, cast_expr, &expr3, &runtime_state).ok());
}

TTypeDesc gen_struct_type_desc(const std::vector<TPrimitiveType::type>& field_types,
                               const std::vector<std::string>& field_names) {
    std::vector<TTypeNode> types_list;
    TTypeDesc type_desc;

    TTypeNode type_struct;
    type_struct.type = TTypeNodeType::STRUCT;
    std::vector<TStructField> fields;
    for (const auto& field_name : field_names) {
        TStructField field;
        field.__set_name(field_name);
        fields.push_back(field);
    }
    type_struct.__set_struct_fields(fields);
    types_list.push_back(type_struct);

    for (int index = 0; index < field_types.size(); index++) {
        TTypeNode type_scalar;
        TScalarType scalar_type;
        scalar_type.__set_type(field_types[index]);
        scalar_type.__set_precision(0);
        scalar_type.__set_scale(0);
        scalar_type.__set_len(0);
        type_scalar.__set_scalar_type(scalar_type);
        types_list.push_back(type_scalar);
    }
    type_desc.__set_types(types_list);
    return type_desc;
}

static std::string cast_json_to_struct(TExprNode& cast_expr, const std::vector<LogicalType>& element_types,
                                       const std::vector<std::string>& field_names, const std::string& str) {
    cast_expr.child_type = to_thrift(TYPE_JSON);
    std::vector<TPrimitiveType::type> field_types;
    for (const auto& element_type : element_types) {
        field_types.push_back(to_thrift(element_type));
    }
    cast_expr.type = gen_struct_type_desc(field_types, field_names);
    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));

    auto json = JsonValue::parse(str);
    if (!json.ok()) {
        return "INVALID JSON";
    }
    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<TYPE_JSON> col1(cast_expr, 1, &json.value());
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    if (ptr->size() != 1) {
        return "EMPTY";
    }
    return ptr->debug_item(0);
}

TEST_F(VectorizedCastExprTest, json_to_struct) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;

    EXPECT_EQ("{col1:1,col2:2,col3:3}",
              cast_json_to_struct(cast_expr, {TYPE_INT, TYPE_INT, TYPE_INT}, {"col1", "col2", "col3"}, "[1,2,3]"));
    EXPECT_EQ("{col1:1,col2:2,col3:3}",
              cast_json_to_struct(cast_expr, {TYPE_INT, TYPE_INT, TYPE_INT}, {"col1", "col2", "col3"}, "[1,   2,  3]"));
    EXPECT_EQ("{col1:NULL,col2:NULL,col3:NULL}",
              cast_json_to_struct(cast_expr, {TYPE_INT, TYPE_INT, TYPE_INT}, {"col1", "col2", "col3"}, "[]"));
    EXPECT_EQ("NULL", cast_json_to_struct(cast_expr, {TYPE_INT}, {"col1"}, ""));
    EXPECT_EQ("NULL", cast_json_to_struct(cast_expr, {TYPE_INT}, {"col1"}, "a"));
    EXPECT_EQ("{col1:NULL,col2:NULL}",
              cast_json_to_struct(cast_expr, {TYPE_INT, TYPE_INT}, {"col1", "col2"}, R"(["a","b"])"));

    EXPECT_EQ("{col1:1.1,col2:2.2,col3:3.3}", cast_json_to_struct(cast_expr, {TYPE_DOUBLE, TYPE_DOUBLE, TYPE_DOUBLE},
                                                                  {"col1", "col2", "col3"}, "[1.1,2.2,3.3]"));

    EXPECT_EQ("{col1:'a',col2:'b'}",
              cast_json_to_struct(cast_expr, {TYPE_VARCHAR, TYPE_VARCHAR}, {"col1", "col2"}, R"(["a","b"])"));
    EXPECT_EQ("{col1:'a',col2:' b'}",
              cast_json_to_struct(cast_expr, {TYPE_VARCHAR, TYPE_VARCHAR}, {"col1", "col2"}, R"(["a", " b"])"));
    EXPECT_EQ("{col1:'1',col2:'2'}",
              cast_json_to_struct(cast_expr, {TYPE_VARCHAR, TYPE_VARCHAR}, {"col1", "col2"}, R"([1, 2])"));

    EXPECT_EQ("{star:'rocks',number:1}", cast_json_to_struct(cast_expr, {TYPE_VARCHAR, TYPE_INT}, {"star", "number"},
                                                             R"({"star": "rocks", "number": 1})"));
    EXPECT_EQ("{number:1,star:'rocks'}", cast_json_to_struct(cast_expr, {TYPE_INT, TYPE_VARCHAR}, {"number", "star"},
                                                             R"({"star": "rocks", "number": 1})"));
    EXPECT_EQ("{number:1,not_found:NULL}",
              cast_json_to_struct(cast_expr, {TYPE_INT, TYPE_VARCHAR}, {"number", "not_found"},
                                  R"({"star": "rocks", "number": 1})"));
}

TTypeDesc gen_map_type_desc(TPrimitiveType::type key_type, TPrimitiveType::type value_type) {
    std::vector<TTypeNode> types_list;
    TTypeNode type_map;

    type_map.type = TTypeNodeType::MAP;
    types_list.push_back(type_map);

    TTypeNode type_key;
    TScalarType key_scalar_type;
    key_scalar_type.__set_type(key_type);
    key_scalar_type.__set_precision(0);
    key_scalar_type.__set_scale(0);
    key_scalar_type.__set_len(0);
    type_key.__set_scalar_type(key_scalar_type);
    types_list.push_back(type_key);

    TTypeNode type_value;
    TScalarType value_scalar_type;
    value_scalar_type.__set_type(value_type);
    value_scalar_type.__set_precision(0);
    value_scalar_type.__set_scale(0);
    value_scalar_type.__set_len(0);
    type_value.__set_scalar_type(value_scalar_type);
    types_list.push_back(type_value);

    TTypeDesc type_desc;
    type_desc.__set_types(types_list);
    return type_desc;
}

static std::string cast_json_to_map(LogicalType key_type, LogicalType value_type, const std::string& str) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    cast_expr.child_type = to_thrift(TYPE_JSON);
    cast_expr.type = gen_map_type_desc(to_thrift(key_type), to_thrift(value_type));

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));

    auto json = JsonValue::parse(str);
    if (!json.ok()) {
        return "INVALID JSON";
    }

    cast_expr.type = gen_type_desc(cast_expr.child_type);
    MockVectorizedExpr<TYPE_JSON> col1(cast_expr, 1, &json.value());
    expr->_children.push_back(&col1);

    ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
    if (ptr->size() != 1) {
        return "EMPTY";
    }
    return ptr->debug_item(0);
}

static ColumnPtr cast_to_variant(const TypeDescriptor& from_type, const ColumnPtr& column) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 1;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    cast_expr.child_type = to_thrift(from_type.type);
    cast_expr.type = gen_type_desc(TPrimitiveType::VARIANT);
    cast_expr.__set_child_type_desc(from_type.to_thrift());

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));
    MockExpr child(from_type, column);
    expr->_children.push_back(&child);
    return expr->evaluate(nullptr, nullptr);
}

// A cast may produce a SQL NULL even when its input has no SQL NULL bitmap.
// Exercise the same values with all input wrappers; collection contents must not
// decide whether the row-level bitmap is retained.
TEST_F(VectorizedCastExprTest, complex_cast_preserves_generated_row_nulls) {
    const std::vector<JsonValue> values = {JsonValue::parse(R"({"a":1})").value(),
                                           JsonValue::parse("[1,2]").value(),
                                           JsonValue::from_int(7),
                                           JsonValue::parse("[]").value(),
                                           JsonValue::parse("{}").value(),
                                           JsonValue::parse(R"({"b":7})").value(),
                                           JsonValue::parse(R"({"a":null})").value(),
                                           JsonValue::parse("[null]").value(),
                                           JsonValue::from_null(),
                                           JsonValue::from_bool(true),
                                           JsonValue::from_string("text")};
    const std::vector<std::string> array_expected = {"NULL", "[1,2]",  "NULL", "[]",   "NULL", "NULL",
                                                     "NULL", "[NULL]", "NULL", "NULL", "NULL"};
    const std::vector<std::string> json_struct_expected = {"{a:1}",    "{a:1}",    "NULL",     "{a:NULL}",
                                                           "{a:NULL}", "{a:NULL}", "{a:NULL}", "{a:NULL}",
                                                           "NULL",     "NULL",     "NULL"};
    const std::vector<std::string> variant_struct_expected = {
            "{a:1}", "NULL", "NULL", "NULL", "{a:NULL}", "{a:NULL}", "{a:NULL}", "NULL", "NULL", "NULL", "NULL"};

    for (bool variant : {false, true}) {
        for (bool array : {false, true}) {
            const auto& expected = array ? array_expected : (variant ? variant_struct_expected : json_struct_expected);
            for (bool nullable : {false, true}) {
                for (bool constant : {false, true}) {
                    SCOPED_TRACE(::testing::Message() << "variant=" << variant << ", array=" << array
                                                      << ", nullable=" << nullable << ", constant=" << constant);
                    const size_t batches = constant ? values.size() : 1;
                    for (size_t batch = 0; batch < batches; ++batch) {
                        MutableColumnPtr data = variant ? MutableColumnPtr(VariantColumn::create())
                                                        : MutableColumnPtr(JsonColumn::create());
                        const size_t rows = constant ? 1 : values.size();
                        for (size_t row = 0; row < rows; ++row) {
                            const auto& value = values[constant ? batch : row];
                            if (variant) {
                                auto encoded = VariantEncoder::encode_json_to_variant(value);
                                ASSERT_TRUE(encoded.ok());
                                down_cast<VariantColumn*>(data.get())->append(encoded.value());
                            } else {
                                down_cast<JsonColumn*>(data.get())->append(value);
                            }
                        }
                        if (nullable) {
                            data = NullableColumn::create(std::move(data), NullColumn::create(rows, DATUM_NOT_NULL));
                            if (!constant) {
                                data->append_nulls(1);
                            }
                        }
                        ColumnPtr input = std::move(data);
                        if (constant) {
                            input = ConstColumn::create(std::move(input), 3);
                        }

                        TExprNode node;
                        node.__set_node_type(TExprNodeType::CAST_EXPR);
                        node.__set_opcode(TExprOpcode::CAST);
                        node.__set_num_children(1);
                        node.__set_child_type(variant ? TPrimitiveType::VARIANT : TPrimitiveType::JSON);
                        node.__set_type(array ? gen_array_type_desc(TPrimitiveType::INT)
                                              : gen_struct_type_desc({TPrimitiveType::INT}, {"a"}));
                        ObjectPool pool;
                        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, node));
                        ASSERT_NE(nullptr, expr);
                        // Expr(TypeDescriptor) has no literal node type for VARIANT on this branch, so build
                        // the VARIANT child from a SLOT_REF node, as cast_from_variant() does.
                        TExprNode variant_node;
                        variant_node.node_type = TExprNodeType::SLOT_REF;
                        variant_node.type = gen_type_desc(TPrimitiveType::VARIANT);
                        variant_node.num_children = 0;
                        MockExpr child =
                                variant ? MockExpr(variant_node, input) : MockExpr(TypeDescriptor(TYPE_JSON), input);
                        expr->add_child(&child);
                        auto result = expr->evaluate_checked(nullptr, nullptr);
                        ASSERT_TRUE(result.ok()) << result.status();
                        ASSERT_EQ(input->size(), result.value()->size());
                        ASSERT_EQ(constant, result.value()->is_constant());
                        const Column* output = result.value().get();
                        if (constant) {
                            output = down_cast<const ConstColumn*>(output)->data_column().get();
                        }
                        for (size_t row = 0; row < rows; ++row) {
                            const auto& want = expected[constant ? batch : row];
                            EXPECT_EQ(want, output->debug_item(row));
                            EXPECT_EQ(want == "NULL", output->is_null(row));
                        }
                        if (nullable && !constant) {
                            EXPECT_TRUE(output->is_null(rows));
                        }
                    }
                }
            }
        }
    }
}

TEST_F(VectorizedCastExprTest, json_to_map) {
    EXPECT_EQ(R"({'1':1,'2':true,'3':null,'4':[5, 6, 7],'5':{"k51": "v51"}})",
              cast_json_to_map(TYPE_VARCHAR, TYPE_JSON,
                               R"({"1":1, "2":true, "3":null, "4":[5,6,7], "5":{"k51":"v51"}})"));
    EXPECT_EQ(R"({'1':'1','2':'true','3':NULL,'4':'[5, 6, 7]','5':'{"k51": "v51"}'})",
              cast_json_to_map(TYPE_VARCHAR, TYPE_VARCHAR,
                               R"({"1":1, "2":true, "3":null, "4":[5,6,7], "5":{"k51":"v51"}})"));
    EXPECT_EQ(R"({1:1,2:true,3:null,4:[5, 6, 7],5:{"k51": "v51"}})",
              cast_json_to_map(TYPE_INT, TYPE_JSON, R"({"1":1, "2":true, "3":null, "4":[5,6,7], "5":{"k51":"v51"}})"));
    EXPECT_EQ(
            R"({1:'1',2:'true',3:NULL,4:'[5, 6, 7]',5:'{"k51": "v51"}'})",
            cast_json_to_map(TYPE_INT, TYPE_VARCHAR, R"({"1":1, "2":true, "3":null, "4":[5,6,7], "5":{"k51":"v51"}})"));
    EXPECT_EQ(R"(NULL)", cast_json_to_map(TYPE_VARCHAR, TYPE_JSON, R"([1,2,3])"));
    EXPECT_EQ(R"({1:1,3:NULL,NULL:NULL})",
              cast_json_to_map(TYPE_INT, TYPE_INT, R"({"1":1, "k2":2, "3":"v3", "k4":"v4"})"));
}

// A constant JSON input is viewed as its single row; the map result must still span every input row,
// or an aggregate such as count() reads past the end of its null column.
TEST_F(VectorizedCastExprTest, const_json_to_map_keeps_row_count) {
    constexpr size_t kInputSize = 3;
    for (const auto& [text, expected] :
         std::vector<std::pair<std::string, std::string>>{{R"({"1":2})", "{1:2}"}, {R"(1)", "NULL"}}) {
        TExprNode cast_expr;
        cast_expr.opcode = TExprOpcode::CAST;
        cast_expr.node_type = TExprNodeType::CAST_EXPR;
        cast_expr.num_children = 1;
        cast_expr.__isset.opcode = true;
        cast_expr.__isset.child_type = true;
        cast_expr.child_type = to_thrift(TYPE_JSON);
        cast_expr.type = gen_map_type_desc(to_thrift(TYPE_INT), to_thrift(TYPE_INT));

        ObjectPool pool;
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));

        auto json = JsonValue::parse(text);
        ASSERT_TRUE(json.ok());
        auto json_column = JsonColumn::create();
        json_column->append(&json.value());
        MockExpr child(TypeDescriptor(TYPE_JSON), ConstColumn::create(std::move(json_column), kInputSize));
        expr->_children.push_back(&child);

        ColumnPtr result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kInputSize, result->size());
        for (size_t i = 0; i < kInputSize; ++i) {
            std::string debug = result->debug_item(i);
            constexpr std::string_view kConstPrefix = "CONST: ";
            if (debug.rfind(kConstPrefix.data(), 0) == 0) {
                debug.erase(0, kConstPrefix.size());
            }
            EXPECT_EQ(expected, debug);
        }
    }
}

// Test that struct-to-struct cast correctly reorders fields by name when field order differs
TEST_F(VectorizedCastExprTest, struct_to_struct_field_reorder) {
    // Create source struct type: STRUCT<price INT, product_id VARCHAR>
    TypeDescriptor from_type = TypeDescriptor::create_struct_type(
            {"price", "product_id"}, {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_VARCHAR)});

    // Create target struct type: STRUCT<product_id VARCHAR, price INT>
    // Note: same field names but different order
    TypeDescriptor to_type = TypeDescriptor::create_struct_type(
            {"product_id", "price"}, {TypeDescriptor(TYPE_VARCHAR), TypeDescriptor(TYPE_INT)});

    ObjectPool pool;
    auto expr_result =
            VectorizedCastExprFactory::create_cast_expr(&pool, from_type, to_type, false, /*cast_by_name=*/true);
    ASSERT_TRUE(expr_result.ok()) << expr_result.status().message();
    Expr* expr = expr_result.value();
    pool.add(expr);

    // Verify it's a CastStructExpr with correct field indices
    auto* cast_struct_expr = dynamic_cast<CastStructExpr*>(expr);
    ASSERT_NE(cast_struct_expr, nullptr);

    const auto& indices = cast_struct_expr->source_field_indices();
    ASSERT_EQ(indices.size(), 2);
    // target field 0 (product_id) should come from source field 1
    EXPECT_EQ(indices[0], 1);
    // target field 1 (price) should come from source field 0
    EXPECT_EQ(indices[1], 0);
}

// Test struct-to-struct cast with matching field order (no reordering needed)
TEST_F(VectorizedCastExprTest, struct_to_struct_same_order) {
    // Create source struct type: STRUCT<a INT, b VARCHAR>
    TypeDescriptor from_type =
            TypeDescriptor::create_struct_type({"a", "b"}, {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_VARCHAR)});

    // Create target struct type: STRUCT<a BIGINT, b VARCHAR>
    // Same field order, just different types
    TypeDescriptor to_type =
            TypeDescriptor::create_struct_type({"a", "b"}, {TypeDescriptor(TYPE_BIGINT), TypeDescriptor(TYPE_VARCHAR)});

    ObjectPool pool;
    auto expr_result =
            VectorizedCastExprFactory::create_cast_expr(&pool, from_type, to_type, false, /*cast_by_name=*/true);
    ASSERT_TRUE(expr_result.ok()) << expr_result.status().message();
    Expr* expr = expr_result.value();
    pool.add(expr);

    auto* cast_struct_expr = dynamic_cast<CastStructExpr*>(expr);
    ASSERT_NE(cast_struct_expr, nullptr);

    const auto& indices = cast_struct_expr->source_field_indices();
    ASSERT_EQ(indices.size(), 2);
    // Fields should map to themselves (same order)
    EXPECT_EQ(indices[0], 0);
    EXPECT_EQ(indices[1], 1);
}

// Test struct-to-struct cast with three fields in different order
TEST_F(VectorizedCastExprTest, struct_to_struct_three_fields_reorder) {
    // Create source struct type: STRUCT<x INT, y INT, z INT>
    TypeDescriptor from_type = TypeDescriptor::create_struct_type(
            {"x", "y", "z"}, {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT)});

    // Create target struct type: STRUCT<z INT, x INT, y INT>
    TypeDescriptor to_type = TypeDescriptor::create_struct_type(
            {"z", "x", "y"}, {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT)});

    ObjectPool pool;
    auto expr_result =
            VectorizedCastExprFactory::create_cast_expr(&pool, from_type, to_type, false, /*cast_by_name=*/true);
    ASSERT_TRUE(expr_result.ok()) << expr_result.status().message();
    Expr* expr = expr_result.value();
    pool.add(expr);

    auto* cast_struct_expr = dynamic_cast<CastStructExpr*>(expr);
    ASSERT_NE(cast_struct_expr, nullptr);

    const auto& indices = cast_struct_expr->source_field_indices();
    ASSERT_EQ(indices.size(), 3);
    // target field 0 (z) should come from source field 2
    EXPECT_EQ(indices[0], 2);
    // target field 1 (x) should come from source field 0
    EXPECT_EQ(indices[1], 0);
    // target field 2 (y) should come from source field 1
    EXPECT_EQ(indices[2], 1);
}

// Test that position-based struct cast (different field names) still works.
// When target field names are not in the source, positional mapping must be used.
TEST_F(VectorizedCastExprTest, struct_to_struct_position_cast_different_names) {
    // Source: STRUCT<key INT, value INT>  Target: STRUCT<key1 INT, value1 INT>
    // Names don't overlap, so positional mapping should be used: key→key1 (idx 0), value→value1 (idx 1).
    TypeDescriptor from_type =
            TypeDescriptor::create_struct_type({"key", "value"}, {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT)});
    TypeDescriptor to_type = TypeDescriptor::create_struct_type({"key1", "value1"},
                                                                {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT)});

    ObjectPool pool;
    auto expr_result = VectorizedCastExprFactory::create_cast_expr(&pool, from_type, to_type, false);
    ASSERT_TRUE(expr_result.ok()) << expr_result.status().message();
    Expr* expr = expr_result.value();
    pool.add(expr);

    auto* cast_struct_expr = dynamic_cast<CastStructExpr*>(expr);
    ASSERT_NE(cast_struct_expr, nullptr);

    const auto& indices = cast_struct_expr->source_field_indices();
    ASSERT_EQ(indices.size(), 2);
    // Positional: target[0] comes from source[0], target[1] from source[1]
    EXPECT_EQ(indices[0], 0);
    EXPECT_EQ(indices[1], 1);
}

TEST_F(VectorizedCastExprTest, int_cast_to_variant) {
    auto column = Int32Column::create();
    column->append(123);
    column->append(-7);

    ColumnPtr result = cast_to_variant(TypeDescriptor(TYPE_INT), column);
    auto* data_col = ColumnHelper::get_data_column(result.get());
    auto* variant_col = down_cast<const VariantColumn*>(data_col);

    auto json0 = variant_col->get_object(0)->to_json();
    auto json1 = variant_col->get_object(1)->to_json();
    ASSERT_TRUE(json0.ok());
    ASSERT_TRUE(json1.ok());
    EXPECT_EQ("123", json0.value());
    EXPECT_EQ("-7", json1.value());
}

static ColumnPtr cast_from_variant(const TTypeDesc& to_type_desc, const ColumnPtr& column,
                                   bool allow_throw_exception = false) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 1;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    cast_expr.child_type = to_thrift(TYPE_VARIANT);
    cast_expr.type = to_type_desc;
    cast_expr.__set_child_type_desc(TypeDescriptor(TYPE_VARIANT).to_thrift());

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr, allow_throw_exception));
    // Build the child from a SLOT_REF node: Expr(TypeDescriptor) has no literal node type for VARIANT.
    TExprNode child_node;
    child_node.node_type = TExprNodeType::SLOT_REF;
    child_node.type = gen_type_desc(TPrimitiveType::VARIANT);
    child_node.child_type = TPrimitiveType::VARIANT;
    child_node.num_children = 0;
    child_node.__isset.child_type = true;
    MockExpr child(child_node, column);
    expr->_children.push_back(&child);
    return expr->evaluate(nullptr, nullptr);
}

// Runs a throwing VARIANT cast and returns the error it raised, or "" when it did not raise one.
static std::string cast_from_variant_error(const TTypeDesc& to_type_desc, const ColumnPtr& column) {
    try {
        cast_from_variant(to_type_desc, column, true);
    } catch (const std::exception& e) {
        return e.what();
    }
    return "";
}

static VariantRowValue make_variant_row_from_json(const std::string& json_text) {
    auto json = JsonValue::parse(json_text);
    CHECK(json.ok()) << json.status().to_string();
    auto encoded = VariantEncoder::encode_json_to_variant(json.value());
    CHECK(encoded.ok()) << encoded.status().to_string();
    return encoded.value();
}

static ColumnPtr make_const_variant_column_from_json(const std::string& json_text, size_t size) {
    auto variant_column = VariantColumn::create();
    variant_column->append(make_variant_row_from_json(json_text));
    return ConstColumn::create(std::move(variant_column), size);
}

static void assert_const_or_expanded_result(const ColumnPtr& result, size_t input_size,
                                            const std::string& expected_debug) {
    // A constant input must still cover every input row: the caller reads the result at the chunk's row count.
    ASSERT_EQ(input_size, result->size());
    const size_t rows = result->size();
    for (size_t i = 0; i < rows; ++i) {
        ASSERT_FALSE(result->is_null(i));
        std::string debug = result->debug_item(i);
        constexpr std::string_view kConstPrefix = "CONST: ";
        if (debug.rfind(kConstPrefix.data(), 0) == 0) {
            debug.erase(0, kConstPrefix.size());
        }
        EXPECT_EQ(expected_debug, debug);
    }
}

// Regression test: casting a VARIANT to a STRUCT whose field name is not a "simple key"
// (anything outside [a-zA-Z0-9_]) must not abort the BE. CastVariantToStruct used to format
// each field name into a "$.<name>" path string and re-parse it; the variant path parser
// rejects such names, so the constructor threw "Failed to parse variant path: $.$currency"
// and crashed the backend (before #75355; afterwards a factory precheck rejected the cast as
// NotSupported instead).
// Repro SQL:
//   SELECT CAST(CAST(PARSE_JSON('{"$currency": "USD"}') AS VARIANT) AS STRUCT<`$currency` STRING>);
TEST_F(VectorizedCastExprTest, variant_cast_to_struct_with_special_char_field_name) {
    constexpr size_t kInputSize = 3;
    {
        // Field name starting with '$' (the exact case from the bug report).
        auto const_variant = make_const_variant_column_from_json(R"({"$currency":"USD"})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::VARCHAR}, {"$currency"}), const_variant);
        assert_const_or_expanded_result(result, kInputSize, "{$currency:'USD'}");
    }
    {
        // Field name containing '.' is likewise not a simple key; it must be treated as a
        // single top-level object key rather than a nested "a -> b" path.
        auto const_variant = make_const_variant_column_from_json(R"({"a.b":"v"})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::VARCHAR}, {"a.b"}), const_variant);
        assert_const_or_expanded_result(result, kInputSize, "{a.b:'v'}");
    }
}

// Further non-simple struct field names: space, brackets, quote, multibyte. With the old
// "$.<name>" + reparse approach, space/quote failed to parse (aborting the BE before #75355,
// NotSupported after it) and brackets silently mis-resolved as an array index.
TEST_F(VectorizedCastExprTest, variant_cast_to_struct_more_special_field_names) {
    constexpr size_t kInputSize = 2;
    {
        auto cv = make_const_variant_column_from_json(R"({"a b":"v"})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::VARCHAR}, {"a b"}), cv);
        assert_const_or_expanded_result(result, kInputSize, "{a b:'v'}");
    }
    {
        auto cv = make_const_variant_column_from_json(R"({"a[0]":"v"})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::VARCHAR}, {"a[0]"}), cv);
        assert_const_or_expanded_result(result, kInputSize, "{a[0]:'v'}");
    }
    {
        auto cv = make_const_variant_column_from_json(R"({"a'b":"v"})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::VARCHAR}, {"a'b"}), cv);
        assert_const_or_expanded_result(result, kInputSize, "{a'b:'v'}");
    }
    {
        auto cv = make_const_variant_column_from_json(R"({"名前":"v"})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::VARCHAR}, {"名前"}), cv);
        assert_const_or_expanded_result(result, kInputSize, "{名前:'v'}");
    }
}

// Parity with the JSON->struct edge cases: a field absent from the variant object, and a
// field whose value is JSON null, both yield NULL (no error).
TEST_F(VectorizedCastExprTest, variant_cast_to_struct_missing_and_null_fields) {
    constexpr size_t kInputSize = 2;
    {
        // 'missing' is not present in the object.
        auto cv = make_const_variant_column_from_json(R"({"x":1})", kInputSize);
        auto result = cast_from_variant(
                gen_struct_type_desc({TPrimitiveType::INT, TPrimitiveType::INT}, {"x", "missing"}), cv);
        assert_const_or_expanded_result(result, kInputSize, "{x:1,missing:NULL}");
    }
    {
        // 'x' is present but its value is JSON null.
        auto cv = make_const_variant_column_from_json(R"({"x":null})", kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::INT}, {"x"}), cv);
        assert_const_or_expanded_result(result, kInputSize, "{x:NULL}");
    }
}

// A variant whose root is not an object (array or scalar) cast to a struct yields a NULL row.
TEST_F(VectorizedCastExprTest, variant_cast_non_object_to_struct_returns_null) {
    constexpr size_t kInputSize = 3;
    for (const std::string& json : {std::string(R"([1,2])"), std::string("5")}) {
        auto cv = make_const_variant_column_from_json(json, kInputSize);
        auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::INT}, {"x"}), cv);
        ASSERT_TRUE(result->size() == 1 || result->size() == kInputSize);
        for (size_t i = 0; i < result->size(); ++i) {
            EXPECT_TRUE(result->is_null(i)) << "json: " << json << " row " << i;
        }
    }
}

// A non-constant, non-nullable variant column mixing object and non-object rows. CAST(... AS VARIANT)
// returns such a column whenever a chunk has no NULL, so the NULL rows produced by the cast itself
// must still be marked NULL on the result, aligned with the object rows around them.
TEST_F(VectorizedCastExprTest, variant_cast_mixed_rows_non_nullable_input_to_struct) {
    auto variant_column = VariantColumn::create();
    for (const std::string& json :
         {std::string(R"({"x":1})"), std::string(R"([1,2])"), std::string(R"({"x":3})"), std::string("5")}) {
        variant_column->append(make_variant_row_from_json(json));
    }
    ColumnPtr input = std::move(variant_column);
    ASSERT_FALSE(input->is_nullable());
    ASSERT_FALSE(input->is_constant());

    auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::INT}, {"x"}), input);
    ASSERT_EQ(4, result->size());
    ASSERT_TRUE(result->is_nullable());
    EXPECT_FALSE(result->is_null(0));
    EXPECT_EQ("{x:1}", result->debug_item(0));
    EXPECT_TRUE(result->is_null(1));
    EXPECT_FALSE(result->is_null(2));
    EXPECT_EQ("{x:3}", result->debug_item(2));
    EXPECT_TRUE(result->is_null(3));
}

// Recursion: a nested struct field with a non-simple ('$') field name must work at every
// level. Each nested CastVariantToStruct builds its own single-key path independently.
// A scalar VARIANT casts to the same JSON scalar, not to a JSON string of its text, and a variant null casts to SQL
// NULL, also under a throwing cast.
TEST_F(VectorizedCastExprTest, variant_scalar_cast_to_json_keeps_json_type) {
    const std::vector<JsonValue> inputs = {JsonValue::from_int(1),      JsonValue::from_bool(true),
                                           JsonValue::from_double(1.5), JsonValue::from_string("s"),
                                           JsonValue::from_null(),      JsonValue::parse(R"({"a":null})").value()};
    auto variant_col = VariantColumn::create();
    for (const auto& json : inputs) {
        auto encoded = VariantEncoder::encode_json_to_variant(json);
        ASSERT_TRUE(encoded.ok()) << encoded.status();
        variant_col->append(encoded.value());
    }
    for (const bool allow_throw : {false, true}) {
        ColumnPtr result;
        ASSERT_NO_THROW(
                result = cast_from_variant(gen_type_desc(TPrimitiveType::JSON), variant_col->clone(), allow_throw));
        ASSERT_EQ(inputs.size(), result->size());
        const auto json_at = [&](size_t row) {
            const JsonValue* json = result->get(row).get_json();
            return json == nullptr ? std::string("<null>") : json->to_string_uncheck();
        };
        EXPECT_EQ("1", json_at(0));
        EXPECT_TRUE(result->get(0).get_json()->get_int().ok());
        EXPECT_EQ("true", json_at(1));
        EXPECT_TRUE(result->get(1).get_json()->get_bool().ok());
        EXPECT_EQ("1.5", json_at(2));
        EXPECT_EQ(R"("s")", json_at(3));
        EXPECT_TRUE(result->is_null(4));
        EXPECT_EQ(R"({"a": null})", json_at(5));
    }
}

// A DOUBLE VARIANT casts to the same double in JSON. The JSON parser built a number at the end of its input digit by
// digit, which turned 0.3 into the next double up.
TEST_F(VectorizedCastExprTest, variant_double_cast_to_json_keeps_exact_value) {
    const std::vector<double> values = {0.3, -0.3, 0.7, 1e-5, 123.456, 1e300, 5e-324, -0.0};
    auto variant_col = VariantColumn::create();
    for (double d : values) {
        auto encoded = VariantEncoder::encode_json_to_variant(JsonValue::from_double(d));
        ASSERT_TRUE(encoded.ok()) << encoded.status();
        variant_col->append(encoded.value());
    }
    ColumnPtr result = cast_from_variant(gen_type_desc(TPrimitiveType::JSON), std::move(variant_col));
    ASSERT_EQ(values.size(), result->size());
    for (size_t i = 0; i < values.size(); ++i) {
        const JsonValue* json = result->get(i).get_json();
        ASSERT_NE(nullptr, json) << i;
        auto d = json->get_double();
        ASSERT_TRUE(d.ok()) << i << ": " << json->to_string_uncheck();
        EXPECT_EQ(values[i], d.value()) << i << ": " << json->to_string_uncheck();
    }
}

// A NaN DOUBLE has no JSON form; it casts like CAST(DOUBLE AS JSON) does: SQL NULL, or an error under a throwing
// cast. Only a variant null is always SQL NULL.
TEST_F(VectorizedCastExprTest, variant_nan_cast_to_json_follows_double_cast) {
    const auto make_column = [](bool nan) {
        auto variant_col = VariantColumn::create();
        if (nan) {
            const double value = std::numeric_limits<double>::quiet_NaN();
            std::string bytes(1 + sizeof(double), '\0');
            bytes[0] = static_cast<char>(static_cast<uint8_t>(VariantType::DOUBLE) << 2);
            memcpy(bytes.data() + 1, &value, sizeof(value)); // little-endian host
            variant_col->append(VariantRowValue(VariantMetadata::kEmptyMetadata, bytes));
        } else {
            auto encoded = VariantEncoder::encode_json_to_variant(JsonValue::from_null());
            EXPECT_TRUE(encoded.ok()) << encoded.status();
            variant_col->append(encoded.value());
        }
        return ColumnPtr(std::move(variant_col));
    };
    const TTypeDesc json_type = gen_type_desc(TPrimitiveType::JSON);
    ColumnPtr nan_result = cast_from_variant(json_type, make_column(true));
    ASSERT_EQ(1, nan_result->size());
    EXPECT_TRUE(nan_result->is_null(0));
    EXPECT_FALSE(cast_from_variant_error(json_type, make_column(true)).empty());

    ColumnPtr null_result = cast_from_variant(json_type, make_column(false), true);
    ASSERT_EQ(1, null_result->size());
    EXPECT_TRUE(null_result->is_null(0));
}

TEST_F(VectorizedCastExprTest, variant_cast_to_nested_struct_with_special_field_name) {
    constexpr size_t kInputSize = 2;
    auto cv = make_const_variant_column_from_json(R"({"inner":{"$x":5}})", kInputSize);
    TypeDescriptor inner = TypeDescriptor::create_struct_type({"$x"}, {TypeDescriptor(TYPE_INT)});
    TypeDescriptor outer = TypeDescriptor::create_struct_type({"inner"}, {inner});
    auto result = cast_from_variant(outer.to_thrift(), cv);
    assert_const_or_expanded_result(result, kInputSize, "{inner:{$x:5}}");
}

// A constant JSON source is unpacked by ColumnViewer, so every JSON -> nested type cast only builds
// a single physical row and has to re-wrap the result in a ConstColumn; CastJsonToMap did not, and
// handed a one-row non-constant column into a chunk of many rows (BE SIGSEGV in MapElementExpr).
// cast_nested_to_json in turn had no ConstColumn overload, fell through to the NotSupported
// template and silently produced NULL for to_json() of a constant cast-to-struct.
TEST_F(VectorizedCastExprTest, const_json_to_nested_keeps_row_count) {
    constexpr size_t kNumRows = 10;

    auto json = JsonValue::parse(R"({"c":7})");
    ASSERT_TRUE(json.ok());
    auto json_column = JsonColumn::create();
    json_column->append(&json.value());
    ColumnPtr const_json = ConstColumn::create(std::move(json_column), kNumRows);
    ASSERT_EQ(kNumRows, const_json->size());

    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    cast_expr.child_type = to_thrift(TYPE_JSON);

    TExprNode child_node = cast_expr;
    child_node.type = gen_type_desc(to_thrift(TYPE_JSON));

    // CAST(<constant json> AS STRUCT<c INT>)
    {
        cast_expr.type = gen_struct_type_desc({to_thrift(TYPE_INT)}, {"c"});
        ObjectPool pool;
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));
        ASSERT_TRUE(expr != nullptr);
        MockColumnExpr child(child_node, const_json);
        expr->_children.push_back(&child);

        ColumnPtr result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kNumRows, result->size());

        // to_json() over the constant struct.
        auto json_result = cast_nested_to_json(result, /*allow_throw_exception=*/true);
        ASSERT_TRUE(json_result.ok()) << json_result.status();
        ASSERT_EQ(kNumRows, (*json_result)->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_FALSE((*json_result)->is_null(i)) << "row " << i;
            EXPECT_EQ(R"({"c": 7})", (*json_result)->debug_item(i)) << "row " << i;
        }
    }

    // CAST(<constant json> AS MAP<VARCHAR,INT>)
    {
        cast_expr.type = gen_map_type_desc(to_thrift(TYPE_VARCHAR), to_thrift(TYPE_INT));
        ObjectPool pool;
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr));
        ASSERT_TRUE(expr != nullptr);
        MockColumnExpr child(child_node, const_json);
        expr->_children.push_back(&child);

        ColumnPtr result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kNumRows, result->size());

        auto json_result = cast_nested_to_json(result, /*allow_throw_exception=*/true);
        ASSERT_TRUE(json_result.ok()) << json_result.status();
        ASSERT_EQ(kNumRows, (*json_result)->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_FALSE((*json_result)->is_null(i)) << "row " << i;
            EXPECT_EQ(R"({"c": 7})", (*json_result)->debug_item(i)) << "row " << i;
        }
    }
}

// A float-to-integer cast compiled by JIT compared with the integer max rounded to floating point (2^n), so
// exactly 2^n was not marked NULL and wrapped to the integer min. The JIT and interpreted casts must agree: NULL for
// 2^n and for NaN, the value itself below 2^n.
TEST_F(VectorizedCastExprTest, floatToIntegerOverflowBoundWithJit) {
    auto check = [&](TPrimitiveType::type from, TPrimitiveType::type to, auto input, bool expect_null) {
        expr_node.child_type = from;
        expr_node.type = gen_type_desc(to);
        // as the FE marks it: an overflowing cast is NULL, and JIT only keeps the null flag of a nullable expression
        expr_node.__set_is_nullable(true);
        std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(expr_node));
        expr_node.__set_is_nullable(false);
        expr_node.type = gen_type_desc(expr_node.child_type);
        constexpr LogicalType FromType = std::is_same_v<decltype(input), float> ? TYPE_FLOAT : TYPE_DOUBLE;
        MockVectorizedExpr<FromType> col(expr_node, 4, input);
        expr->_children.push_back(&col);
        ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
        ExprsTestHelper::verify_with_jit(ptr, expr.get(), &runtime_state, [&](ColumnPtr const& ptr) {
            ASSERT_EQ(4, ptr->size());
            for (size_t i = 0; i < ptr->size(); ++i) {
                ASSERT_EQ(expect_null, ptr->is_null(i)) << "from " << from << " to " << to << " row " << i;
            }
        });
    };

    // 2^63 = (double) BIGINT max, 2^31 = (double) INT max: both out of range
    check(TPrimitiveType::DOUBLE, TPrimitiveType::BIGINT, 9223372036854775808.0, true);
    check(TPrimitiveType::DOUBLE, TPrimitiveType::INT, 2147483648.0, true);
    check(TPrimitiveType::FLOAT, TPrimitiveType::INT, 2147483648.0f, true);
    check(TPrimitiveType::DOUBLE, TPrimitiveType::BIGINT, std::numeric_limits<double>::quiet_NaN(), true);
    // the largest values below the bound and the lower bound itself fit
    check(TPrimitiveType::DOUBLE, TPrimitiveType::BIGINT, 9223372036854774784.0, false);
    check(TPrimitiveType::DOUBLE, TPrimitiveType::BIGINT, -9223372036854775808.0, false);
    check(TPrimitiveType::DOUBLE, TPrimitiveType::INT, 2147483647.0, false);
}

// A VARIANT TIMESTAMP_TZ is rendered and converted in the session time zone of the query, not the BE process one.
static ColumnPtr cast_variant_in_session_zone(const TTypeDesc& to_type_desc, const ColumnPtr& column,
                                              const std::string& time_zone) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 1;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    cast_expr.child_type = to_thrift(TYPE_VARIANT);
    cast_expr.type = to_type_desc;
    cast_expr.__set_child_type_desc(TypeDescriptor(TYPE_VARIANT).to_thrift());

    ObjectPool pool;
    Expr* expr = VectorizedCastExprFactory::from_thrift(&pool, cast_expr);
    CHECK(expr != nullptr);
    TExprNode child_node;
    child_node.node_type = TExprNodeType::SLOT_REF;
    child_node.type = gen_type_desc(TPrimitiveType::VARIANT);
    child_node.child_type = TPrimitiveType::VARIANT;
    child_node.num_children = 0;
    child_node.__isset.child_type = true;
    auto* child = pool.add(new MockExpr(child_node, column));
    expr->_children.push_back(child);

    RuntimeState state;
    CHECK(state.set_timezone(time_zone));
    ExprContext ctx(expr);
    CHECK(ctx.prepare(&state).ok());
    auto result = expr->evaluate(&ctx, nullptr);
    ctx.close(&state);
    return result;
}

TEST_F(VectorizedCastExprTest, variant_timestamp_tz_uses_session_time_zone) {
    // 2024-01-02 03:04:05.123456 UTC as a VARIANT TIMESTAMP_TZ (microseconds since the epoch).
    const int64_t micros = 1704164645123456L;
    std::string value(1 + sizeof(int64_t), '\0');
    value[0] = static_cast<char>(static_cast<uint8_t>(VariantType::TIMESTAMP_TZ) << VariantValue::kValueHeaderBitShift);
    memcpy(value.data() + 1, &micros, sizeof(micros)); // little-endian host
    auto make_column = [&]() {
        auto column = VariantColumn::create();
        column->append(VariantRowValue(VariantMetadata::kEmptyMetadata, value));
        return ColumnPtr(std::move(column));
    };

    const auto as_string = [&](const std::string& tz) {
        auto result = cast_variant_in_session_zone(gen_type_desc(TPrimitiveType::VARCHAR), make_column(), tz);
        EXPECT_EQ(1, result->size());
        EXPECT_FALSE(result->is_null(0));
        return ColumnViewer<TYPE_VARCHAR>(result).value(0).to_string();
    };
    EXPECT_EQ(R"("2024-01-02 03:04:05.123456+00:00")", as_string("UTC"));
    EXPECT_EQ(R"("2024-01-02 11:04:05.123456+08:00")", as_string("Asia/Shanghai"));

    const auto as_json = [&](const std::string& tz) {
        auto result = cast_variant_in_session_zone(gen_type_desc(TPrimitiveType::JSON), make_column(), tz);
        EXPECT_EQ(1, result->size());
        EXPECT_FALSE(result->is_null(0));
        return ColumnViewer<TYPE_JSON>(result).value(0)->to_string().value_or("");
    };
    EXPECT_EQ(R"("2024-01-02 03:04:05.123456+00:00")", as_json("UTC"));
    EXPECT_EQ(R"("2024-01-02 11:04:05.123456+08:00")", as_json("Asia/Shanghai"));

    const auto as_datetime = [&](const std::string& tz) {
        auto result = cast_variant_in_session_zone(gen_type_desc(TPrimitiveType::DATETIME), make_column(), tz);
        EXPECT_EQ(1, result->size());
        EXPECT_FALSE(result->is_null(0));
        return ColumnViewer<TYPE_DATETIME>(result).value(0).to_string();
    };
    EXPECT_EQ("2024-01-02 03:04:05.123456", as_datetime("UTC"));
    EXPECT_EQ("2024-01-02 11:04:05.123456", as_datetime("Asia/Shanghai"));
}

} // namespace starrocks
