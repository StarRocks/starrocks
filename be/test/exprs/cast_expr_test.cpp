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
#include <functional>
#include <limits>
#include <optional>
#include <vector>

#include "base/string/slice.h"
#include "base/types/int128.h"
#include "butil/time.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/column_viewer.h"
#include "column/const_column.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/struct_column.h"
#include "column/variant_column.h"
#include "column/variant_encoder.h"
#include "column/variant_path_parser.h"
#include "column/vectorized_fwd.h"
#include "common/object_pool.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/exprs_test_helper.h"
#include "exprs/mock_vectorized_expr.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "types/constexpr.h"
#include "types/date_value.h"
#include "types/datetime_value.h"
#include "types/datum.h"
#include "types/decimalv2_value.h"
#include "types/decimalv3.h"
#include "types/json_value.h"
#include "types/logical_type.h"
#include "types/time_types.h"
#include "types/timestamp_value.h"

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
            ASSERT_EQ(std::string("123"), v->get_slice(j));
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
            ASSERT_EQ(std::string("12345"), v->get_slice(j));
        }

        // error cast
        ASSERT_EQ(nullptr, Int64Column::dynamic_pointer_cast(ptr));
    }
}

// Casts `values` to VARCHAR through a ColumnRef, so each row can hold a different value.
template <LogicalType LT>
static void check_int_cast_to_string(const std::vector<RunTimeCppType<LT>>& values) {
    ObjectPool pool;
    TypeDescriptor from(LT);
    auto* ref = pool.add(new ColumnRef(from, 0));
    Expr* expr = VectorizedCastExprFactory::from_type(from, TypeDescriptor::create_varchar_type(65533), ref, &pool);
    ASSERT_NE(nullptr, expr);

    auto input = RunTimeColumnType<LT>::create();
    for (auto v : values) {
        input->append(v);
    }
    Chunk chunk;
    chunk.append_column(std::move(input), 0);

    auto result = expr->evaluate_checked(nullptr, &chunk);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_TRUE(result.value()->is_binary());
    const auto* binary = down_cast<const BinaryColumn*>(result.value().get());
    ASSERT_EQ(values.size(), binary->size());
    for (size_t i = 0; i < values.size(); ++i) {
        if constexpr (LT == TYPE_LARGEINT) {
            ASSERT_EQ(int128_to_string(values[i]), binary->get_slice(i).to_string()) << "row " << i;
        } else {
            // std::to_string promotes int8_t/uint8_t to int, so it prints them as numbers.
            ASSERT_EQ(std::to_string(values[i]), binary->get_slice(i).to_string()) << "row " << i;
        }
    }
    // The bytes reserved for the longest values are given back when the values are short.
    const auto& bytes = const_cast<BinaryColumn*>(binary)->get_bytes();
    ASSERT_LE(bytes.capacity(), bytes.size() + bytes.size() / 2);
}

template <LogicalType LT>
static void check_int_cast_to_string_extremes() {
    using T = RunTimeCppType<LT>;
    constexpr T lo = std::numeric_limits<T>::min();
    constexpr T hi = std::numeric_limits<T>::max();
    // Mixed lengths in one column, including the longest value at both ends.
    check_int_cast_to_string<LT>({lo, 0, hi, static_cast<T>(-1), static_cast<T>(7), lo, hi});
    // Every row at the longest length fills the bytes reserved for the column exactly.
    check_int_cast_to_string<LT>(std::vector<T>(4096, lo));
    // Every row far shorter than the longest length.
    check_int_cast_to_string<LT>(std::vector<T>(4096, 0));
    check_int_cast_to_string<LT>({});
}

TEST_F(VectorizedCastExprTest, intCastStringExtremes) {
    check_int_cast_to_string<TYPE_BOOLEAN>({0, 1, 1, 0});
    check_int_cast_to_string_extremes<TYPE_TINYINT>();
    check_int_cast_to_string_extremes<TYPE_SMALLINT>();
    check_int_cast_to_string_extremes<TYPE_INT>();
    check_int_cast_to_string_extremes<TYPE_BIGINT>();
    check_int_cast_to_string_extremes<TYPE_LARGEINT>();

    // LARGEINT formats values in the int64 range and wider ones differently: check both sides of
    // that boundary, against literals as well as int128_to_string.
    constexpr int128_t i64_min = std::numeric_limits<int64_t>::min();
    constexpr int128_t i64_max = std::numeric_limits<int64_t>::max();
    check_int_cast_to_string<TYPE_LARGEINT>({i64_min - 1, i64_min, i64_min + 1, i64_max - 1, i64_max, i64_max + 1});

    ObjectPool pool;
    TypeDescriptor from(TYPE_LARGEINT);
    auto* ref = pool.add(new ColumnRef(from, 0));
    Expr* expr = VectorizedCastExprFactory::from_type(from, TypeDescriptor::create_varchar_type(65533), ref, &pool);
    ASSERT_NE(nullptr, expr);
    auto input = Int128Column::create();
    input->append(MIN_INT128);
    input->append(MAX_INT128);
    input->append(i64_max + 1);
    Chunk chunk;
    chunk.append_column(std::move(input), 0);
    auto result = expr->evaluate_checked(nullptr, &chunk);
    ASSERT_TRUE(result.ok()) << result.status();
    const auto* binary = down_cast<const BinaryColumn*>(result.value().get());
    ASSERT_EQ("-170141183460469231731687303715884105728", binary->get_slice(0).to_string());
    ASSERT_EQ("170141183460469231731687303715884105727", binary->get_slice(1).to_string());
    ASSERT_EQ("9223372036854775808", binary->get_slice(2).to_string());
}

// Casts a decimal column to VARCHAR and checks each row against the type's own to_string(), and
// that the result does not keep much more capacity than it uses.
static void check_decimal_cast_to_string(const TypeDescriptor& from, ColumnPtr input,
                                         const std::function<std::string(size_t)>& expected) {
    ObjectPool pool;
    auto* ref = pool.add(new ColumnRef(from, 0));
    Expr* expr = VectorizedCastExprFactory::from_type(from, TypeDescriptor::create_varchar_type(65533), ref, &pool);
    ASSERT_NE(nullptr, expr);
    const size_t num_rows = input->size();
    Chunk chunk;
    chunk.append_column(std::move(input), 0);

    auto result = expr->evaluate_checked(nullptr, &chunk);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_TRUE(result.value()->is_binary());
    const auto* binary = down_cast<const BinaryColumn*>(result.value().get());
    ASSERT_EQ(num_rows, binary->size());
    for (size_t i = 0; i < num_rows; ++i) {
        ASSERT_EQ(expected(i), binary->get_slice(i).to_string()) << "row " << i;
    }
    const auto& bytes = const_cast<BinaryColumn*>(binary)->get_bytes();
    ASSERT_LE(bytes.capacity(), bytes.size() + bytes.size() / 2);
}

template <LogicalType LT>
static void check_decimalv3_cast_to_string(int precision, int scale, const std::vector<RunTimeCppType<LT>>& values) {
    using T = RunTimeCppType<LT>;
    auto make = [&](const std::vector<T>& vs) {
        auto col = RunTimeColumnType<LT>::create(precision, scale);
        for (const auto& v : vs) {
            col->append(v);
        }
        return col;
    };
    const auto from = TypeDescriptor::create_decimalv3_type(LT, precision, scale);
    auto expect = [&](const std::vector<T>& vs) {
        return [&vs, scale, precision](size_t i) { return DecimalV3Cast::to_string<T>(vs[i], precision, scale); };
    };
    check_decimal_cast_to_string(from, make(values), expect(values));
    // Every row far shorter than the longest value.
    const std::vector<T> zeros(4096, T(0));
    check_decimal_cast_to_string(from, make(zeros), expect(zeros));
    const std::vector<T> empty;
    check_decimal_cast_to_string(from, make(empty), expect(empty));
}

TEST_F(VectorizedCastExprTest, decimalCastStringInPlace) {
    check_decimalv3_cast_to_string<TYPE_DECIMAL32>(9, 2, {0, 1, -1, 1205, -999999999, 999999999, 50});
    check_decimalv3_cast_to_string<TYPE_DECIMAL64>(
            18, 2, {0, 1, -1, 1205, -999999999999999999LL, 999999999999999999LL, 100000000});
    const int128_t max38 = get_scale_factor<int128_t>(38) - 1;
    const int128_t u64_max = std::numeric_limits<uint64_t>::max();
    check_decimalv3_cast_to_string<TYPE_DECIMAL128>(38, 6,
                                                    {0, 1, -1, max38, -max38, u64_max, u64_max + 1, -u64_max - 1});
    check_decimalv3_cast_to_string<TYPE_DECIMAL128>(38, 20, {0, 1, -1, max38, -max38, u64_max, u64_max + 1});
    const int256_t max76 = get_scale_factor<int256_t>(76) - 1;
    check_decimalv3_cast_to_string<TYPE_DECIMAL256>(76, 10,
                                                    {int256_t(0), int256_t(1), max76, -max76, int256_t(u64_max)});

    // DECIMALV2 keeps its own formatting (no trailing zeros in the fraction).
    const int128_t one_billion = 1000000000;
    const std::vector<int128_t> v2 = {0,
                                      1,
                                      -1,
                                      12050000000,
                                      -12050000000,
                                      (u64_max + 1) * one_billion + 500000000,
                                      get_scale_factor<int128_t>(27) - 1,
                                      -(get_scale_factor<int128_t>(27) - 1)};
    for (const auto& values : {v2, std::vector<int128_t>(4096, 0), std::vector<int128_t>()}) {
        auto col = DecimalColumn::create();
        for (auto v : values) {
            col->append(DecimalV2Value(v));
        }
        check_decimal_cast_to_string(TypeDescriptor::create_decimalv2_type(27, 9), std::move(col),
                                     [&values](size_t i) { return DecimalV2Value(values[i]).to_string(); });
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
            ASSERT_EQ(std::string("1"), v->get_slice(j));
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
            ASSERT_EQ(std::string("2020-02-03 01:23:45"), v->get_slice(j));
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
            ASSERT_EQ(1234, v->immutable_data()[j]);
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
            ASSERT_EQ(1234.1234, v->immutable_data()[j]);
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
            ASSERT_EQ(d, v->immutable_data()[j]);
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
            ASSERT_EQ(DateValue::create(2023, 12, 02), v->immutable_data()[j]);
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
            ASSERT_EQ(DateValue::create(2023, 12, 02), v->immutable_data()[j]);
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
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->immutable_data()[j]);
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
            v->immutable_data()[j]->to_array(&array);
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
            v->immutable_data()[j]->to_array(&array);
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
            v->immutable_data()[j]->to_array(&array);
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
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->immutable_data()[j]);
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
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->immutable_data()[j]);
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
            ASSERT_EQ(TimestampValue::create(2022, 02, 03, 11, 23, 45), v->immutable_data()[j]);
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
                ASSERT_EQ(10, v->immutable_data()[j]);
            }
        });
    }
}

// The conversion goes through __wrap___floattidf, which the linker must pull out of the Types archive.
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
                ASSERT_EQ(INT_MAX, p->immutable_data()[j]);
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
            ASSERT_EQ(54915, v->immutable_data()[j]);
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
        ASSERT_EQ(12020, d->immutable_data()[0]);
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

        ASSERT_EQ(0, d->immutable_data()[0]);
        ASSERT_EQ(0, d->immutable_data()[1]);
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

        ASSERT_EQ(45000, d->immutable_data()[0]);
        ASSERT_EQ(45000, d->immutable_data()[1]);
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

        ASSERT_EQ(212102, d->immutable_data()[0]);
        ASSERT_EQ(212102, d->immutable_data()[1]);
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

        ASSERT_EQ("02:22:01", d->immutable_data()[0]);
        ASSERT_EQ("02:22:01", d->immutable_data()[1]);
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
    EXPECT_EQ("{\"a\": 1}", jsonCol->immutable_data()[0]->to_string().value());

    // cast success
    EXPECT_EQ(1, evaluateCastFromJson<TYPE_INT>(cast_expr, 1)->get_data()[0]);
    EXPECT_EQ(1.1, evaluateCastFromJson<TYPE_DOUBLE>(cast_expr, 1.1)->get_data()[0]);
    EXPECT_EQ(true, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, true)->get_data()[0]);
    EXPECT_EQ(false, evaluateCastFromJson<TYPE_BOOLEAN>(cast_expr, false)->get_data()[0]);
    EXPECT_EQ("a", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "\"a\"")->immutable_data()[0]);
    EXPECT_EQ("1", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "\"1\"")->immutable_data()[0]);
    EXPECT_EQ("[1, 2, 3]", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "[1,2,3]")->immutable_data()[0]);
    EXPECT_EQ("1", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "1")->immutable_data()[0]);
    EXPECT_EQ("1.1", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "1.1")->immutable_data()[0]);
    EXPECT_EQ("true", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "true")->immutable_data()[0]);
    EXPECT_EQ("star", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "\"star\"")->immutable_data()[0]);
    EXPECT_EQ("{\"a\": 1}", evaluateCastFromJson<TYPE_VARCHAR>(cast_expr, "{\"a\": 1}")->immutable_data()[0]);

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
        return "";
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

// An explicit cast checks the DECIMAL elements it parses from a string against their precision
TEST_F(VectorizedCastExprTest, string_to_decimal_array_past_precision) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 2;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    TTypeDesc type_desc =
            TypeDescriptor::create_array_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 3, 0)).to_thrift();

    EXPECT_EQ("[9999,999]", cast_string_to_array(cast_expr, type_desc, "[9999,999]"));
    cast_expr.__set_cast_decimal_check_precision(true);
    EXPECT_EQ("[NULL,999]", cast_string_to_array(cast_expr, type_desc, "[9999,999]"));

    // An element past the range of DECIMAL32
    cast_expr.__set_cast_decimal_check_precision(false);
    EXPECT_EQ("[NULL,999]", cast_string_to_array(cast_expr, type_desc, "[99999999999,999]"));
    cast_expr.__set_cast_keep_decimal_overflow(true);
    EXPECT_EQ("[1000000000,999,NULL]", cast_string_to_array(cast_expr, type_desc, "[99999999999,999,a]"));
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

static ColumnPtr cast_from_variant(const TTypeDesc& to_type_desc, const ColumnPtr& column,
                                   bool allow_throw_exception = false, bool check_decimal_precision = false,
                                   bool keep_decimal_overflow = false) {
    TExprNode cast_expr;
    cast_expr.opcode = TExprOpcode::CAST;
    cast_expr.node_type = TExprNodeType::CAST_EXPR;
    cast_expr.num_children = 1;
    cast_expr.__isset.opcode = true;
    cast_expr.__isset.child_type = true;
    cast_expr.child_type = to_thrift(TYPE_VARIANT);
    cast_expr.type = to_type_desc;
    cast_expr.__set_child_type_desc(TypeDescriptor(TYPE_VARIANT).to_thrift());
    if (check_decimal_precision) {
        cast_expr.__set_cast_decimal_check_precision(true);
    }
    if (keep_decimal_overflow) {
        cast_expr.__set_cast_keep_decimal_overflow(true);
    }

    ObjectPool pool;
    std::unique_ptr<Expr> expr(VectorizedCastExprFactory::from_thrift(&pool, cast_expr, allow_throw_exception));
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

static ColumnPtr make_const_variant_column_from_json(const std::string& json_text, size_t size) {
    auto json = JsonValue::parse(json_text);
    CHECK(json.ok()) << json.status().to_string();
    auto encoded = VariantEncoder::encode_json_to_variant(json.value());
    CHECK(encoded.ok()) << encoded.status().to_string();

    auto variant_column = VariantColumn::create();
    variant_column->append(encoded.value());
    return ConstColumn::create(std::move(variant_column), size);
}

static VariantRowValue make_variant_row_from_json(const std::string& json_text) {
    auto json = JsonValue::parse(json_text);
    CHECK(json.ok()) << json.status().to_string();
    auto encoded = VariantEncoder::encode_json_to_variant(json.value());
    CHECK(encoded.ok()) << encoded.status().to_string();
    return encoded.value();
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
                        MockExpr child(TypeDescriptor(variant ? TYPE_VARIANT : TYPE_JSON), input);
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

static StatusOr<std::string> variant_json_at(const ColumnPtr& result, size_t row_num) {
    auto* data_col = ColumnHelper::get_data_column(result.get());
    auto* variant_col = down_cast<const VariantColumn*>(data_col);
    VariantRowValue cell;
    const VariantRowValue* row = variant_col->get_row_value(row_num, &cell);
    if (row == nullptr) {
        return Status::InvalidArgument("failed to get variant row value");
    }
    return row->to_json();
}

static ColumnPtr make_root_typed_only_variant_bigint_column(const std::vector<int64_t>& values,
                                                            const std::vector<uint8_t>& is_null) {
    auto data = Int64Column::create();
    auto null = NullColumn::create();
    CHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }

    return cast_to_variant(TYPE_BIGINT_DESC, NullableColumn::create(std::move(data), std::move(null)));
}

static ColumnPtr make_root_typed_only_variant_array_column(const std::vector<DatumArray>& values,
                                                           const std::vector<uint8_t>& is_null) {
    CHECK_EQ(values.size(), is_null.size());
    auto array_col = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i] != 0) {
            array_col->append_nulls(1);
        } else {
            array_col->append_datum(Datum(values[i]));
        }
    }

    return cast_to_variant(TYPE_ARRAY_INT_DESC, array_col);
}

static ColumnPtr make_base_shredded_root_bigint_variant_column(const std::vector<int64_t>& values,
                                                               const std::vector<uint8_t>& is_null) {
    auto data = Int64Column::create();
    auto null = NullColumn::create();
    CHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }

    return cast_to_variant(TYPE_BIGINT_DESC, NullableColumn::create(std::move(data), std::move(null)));
}

static ColumnPtr make_root_typed_only_variant_map_column(const std::vector<DatumMap>& values,
                                                         const std::vector<uint8_t>& is_null) {
    CHECK_EQ(values.size(), is_null.size());
    TypeDescriptor map_type = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC);
    auto map_col = ColumnHelper::create_column(map_type, true);
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i] != 0) {
            map_col->append_nulls(1);
        } else {
            map_col->append_datum(Datum(values[i]));
        }
    }
    return cast_to_variant(map_type, map_col);
}

static ColumnPtr make_root_typed_only_variant_struct_column(const std::vector<DatumStruct>& values,
                                                            const std::vector<uint8_t>& is_null) {
    CHECK_EQ(values.size(), is_null.size());
    TypeDescriptor struct_type = TypeDescriptor::create_struct_type({"x", "y"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});
    auto struct_col = ColumnHelper::create_column(struct_type, true);
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i] != 0) {
            struct_col->append_nulls(1);
        } else {
            struct_col->append_datum(Datum(values[i]));
        }
    }
    return cast_to_variant(struct_type, struct_col);
}

static ColumnPtr make_base_shredded_root_typed_variant_column(const VariantRowValue& typed_variant, size_t rows) {
    auto variant = VariantColumn::create();
    for (size_t i = 0; i < rows; ++i) {
        variant->append(typed_variant);
    }
    return variant;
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
    TypeDescriptor from_type =
            TypeDescriptor::create_struct_type({"price", "product_id"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});

    // Create target struct type: STRUCT<product_id VARCHAR, price INT>
    // Note: same field names but different order
    TypeDescriptor to_type =
            TypeDescriptor::create_struct_type({"product_id", "price"}, {TYPE_VARCHAR_DESC, TYPE_INT_DESC});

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
    TypeDescriptor from_type = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_INT_DESC, TYPE_VARCHAR_DESC});

    // Create target struct type: STRUCT<a BIGINT, b VARCHAR>
    // Same field order, just different types
    TypeDescriptor to_type = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC});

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

// Evaluates a cast under sql_mode ERROR_IF_OVERFLOW
static StatusOr<ColumnPtr> evaluate_with_error_if_overflow(Expr* expr) {
    TQueryOptions query_options;
    query_options.__set_overflow_mode(TOverflowMode::REPORT_ERROR);
    RuntimeState state(TUniqueId(), query_options, TQueryGlobals(), nullptr);
    ExprContext context(expr);
    RETURN_IF_ERROR(context.prepare(&state));
    CHECK(context.error_if_overflow());
    return expr->evaluate_checked(&context, nullptr);
}

static ColumnPtr make_nullable_column(MutableColumnPtr data, const std::vector<uint8_t>& is_null) {
    auto nulls = NullColumn::create();
    for (auto n : is_null) {
        nulls->get_data().push_back(n);
    }
    auto column = NullableColumn::create(std::move(data), std::move(nulls));
    column->update_has_null();
    return column;
}

// A cast that leaves overflows to the sink does so under ERROR_IF_OVERFLOW too, as a CASE may not select the value. A
// string that is not a number is an error of the cast in this mode, so the sink gets a value to report as well.
TEST_F(VectorizedCastExprTest, cast_keeps_decimal_overflow_under_error_if_overflow) {
    TExprNode parent;
    parent.__set_cast_keep_decimal_overflow(true);
    ObjectPool pool;
    auto expr = VectorizedCastExprFactory::create_cast_expr(
            &pool, TYPE_VARCHAR_DESC, TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 7, 2), false,
            /*cast_by_name=*/false, &parent);
    ASSERT_TRUE(expr.ok()) << expr.status();
    pool.add(expr.value());
    auto data = BinaryColumn::create();
    for (const char* value : {"45447405.68", "-1e30", "abc", "", "123456.78"}) {
        data->append(Slice(value));
    }
    MockExpr child(TYPE_VARCHAR_DESC, make_nullable_column(std::move(data), {0, 0, 0, 1, 0}));
    expr.value()->add_child(&child);

    StatusOr<ColumnPtr> result;
    ASSERT_NO_THROW(result = evaluate_with_error_if_overflow(expr.value()));
    ASSERT_TRUE(result.ok()) << result.status();
    const std::vector<std::string> expected = {"10000000.00", "-10000000.00", "10000000.00", "NULL", "123456.78"};
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(expected[i], result.value()->debug_item(i)) << "row " << i;
    }
}

// An explicit cast raises the overflow error for a value past the precision under ERROR_IF_OVERFLOW, not for one
// under a NULL row
TEST_F(VectorizedCastExprTest, explicit_decimal_cast_past_precision_under_error_if_overflow) {
    TypeDescriptor decimal3 = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 3, 0);
    TExprNode parent;
    parent.__set_cast_decimal_check_precision(true);
    auto make_expr = [&](ObjectPool* pool, MockExpr* child) {
        auto expr = VectorizedCastExprFactory::create_cast_expr(pool, TYPE_INT_DESC, decimal3, false,
                                                                /*cast_by_name=*/false, &parent);
        CHECK(expr.ok()) << expr.status();
        pool->add(expr.value());
        expr.value()->add_child(child);
        return expr.value();
    };
    {
        auto data = Int32Column::create();
        data->append(9999);
        MockExpr child(TYPE_INT_DESC, std::move(data));
        ObjectPool pool;
        EXPECT_THROW((void)evaluate_with_error_if_overflow(make_expr(&pool, &child)), std::overflow_error);
    }
    {
        auto data = Int32Column::create();
        data->append(9999);
        data->append(999);
        MockExpr child(TYPE_INT_DESC, make_nullable_column(std::move(data), {1, 0}));
        ObjectPool pool;
        StatusOr<ColumnPtr> result;
        ASSERT_NO_THROW(result = evaluate_with_error_if_overflow(make_expr(&pool, &child)));
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_TRUE(result.value()->is_null(0));
        EXPECT_EQ(999, result.value()->get(1).get_int32());
    }
}

// The field of a NULL struct row holds a value the field cast would reject: it is not part of the result, so it
// raises no error
TEST_F(VectorizedCastExprTest, struct_field_cast_ignores_null_struct_rows_under_error_if_overflow) {
    TypeDescriptor from_type = TypeDescriptor::create_struct_type({"a"}, {TYPE_INT_DESC});
    TypeDescriptor to_type =
            TypeDescriptor::create_struct_type({"a"}, {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 3, 0)});
    auto make_input = [&](const std::vector<uint8_t>& is_null) {
        auto data = ColumnHelper::create_column(from_type, false);
        data->append_datum(Datum(DatumStruct{Datum(int32_t(9999))}));
        data->append_datum(Datum(DatumStruct{Datum(int32_t(999))}));
        return make_nullable_column(std::move(data), is_null);
    };
    TExprNode parent;
    parent.__set_cast_decimal_check_precision(true);
    auto make_expr = [&](ObjectPool* pool, MockExpr* child) {
        auto expr = VectorizedCastExprFactory::create_cast_expr(pool, from_type, to_type, false,
                                                                /*cast_by_name=*/false, &parent);
        CHECK(expr.ok()) << expr.status();
        pool->add(expr.value());
        expr.value()->add_child(child);
        return expr.value();
    };
    {
        MockExpr child(from_type, make_input({1, 0}));
        ObjectPool pool;
        StatusOr<ColumnPtr> result;
        ASSERT_NO_THROW(result = evaluate_with_error_if_overflow(make_expr(&pool, &child)));
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_TRUE(result.value()->is_null(0));
        const auto fields = result.value()->get(1).get_struct();
        ASSERT_EQ(1, fields.size());
        EXPECT_EQ(999, fields[0].get_int32());
    }
    {
        MockExpr child(from_type, make_input({0, 0}));
        ObjectPool pool;
        EXPECT_THROW((void)evaluate_with_error_if_overflow(make_expr(&pool, &child)), std::overflow_error);
    }
}

TEST_F(VectorizedCastExprTest, const_struct_to_struct_keeps_row_count) {
    constexpr size_t kInputSize = 3;
    TypeDescriptor from_type =
            TypeDescriptor::create_struct_type({"a", "b"}, {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_VARCHAR)});
    TypeDescriptor to_type =
            TypeDescriptor::create_struct_type({"a", "b"}, {TypeDescriptor(TYPE_BIGINT), TypeDescriptor(TYPE_VARCHAR)});

    auto source = ColumnHelper::create_column(from_type, false);
    source->append_datum(Datum(DatumStruct{Datum(int32_t(1)), Datum(Slice("a"))}));
    MockExpr child(from_type, ConstColumn::create(std::move(source), kInputSize));

    ObjectPool pool;
    auto expr_result = VectorizedCastExprFactory::create_cast_expr(&pool, from_type, to_type, false);
    ASSERT_TRUE(expr_result.ok()) << expr_result.status();
    Expr* expr = pool.add(expr_result.value());
    expr->add_child(&child);

    auto result = expr->evaluate_checked(nullptr, nullptr);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_TRUE(result.value()->is_constant());
    ASSERT_EQ(kInputSize, result.value()->size());
    const auto* constant = down_cast<const ConstColumn*>(result.value().get());
    ASSERT_EQ(1, constant->data_column()->size());
    for (size_t row = 0; row < kInputSize; ++row) {
        const auto fields = result.value()->get(row).get_struct();
        ASSERT_EQ(2, fields.size());
        EXPECT_EQ(1, fields[0].get_int64());
        EXPECT_EQ("a", fields[1].get_slice().to_string());
    }
}

// Test struct-to-struct cast with three fields in different order
TEST_F(VectorizedCastExprTest, struct_to_struct_three_fields_reorder) {
    // Create source struct type: STRUCT<x INT, y INT, z INT>
    TypeDescriptor from_type =
            TypeDescriptor::create_struct_type({"x", "y", "z"}, {TYPE_INT_DESC, TYPE_INT_DESC, TYPE_INT_DESC});

    // Create target struct type: STRUCT<z INT, x INT, y INT>
    TypeDescriptor to_type =
            TypeDescriptor::create_struct_type({"z", "x", "y"}, {TYPE_INT_DESC, TYPE_INT_DESC, TYPE_INT_DESC});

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
    TypeDescriptor from_type = TypeDescriptor::create_struct_type({"key", "value"}, {TYPE_INT_DESC, TYPE_INT_DESC});
    TypeDescriptor to_type = TypeDescriptor::create_struct_type({"key1", "value1"}, {TYPE_INT_DESC, TYPE_INT_DESC});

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

// Verifies primitive scalar values encode to variant JSON payloads correctly.
TEST_F(VectorizedCastExprTest, int_cast_to_variant) {
    auto column = ColumnTestHelper::build_column<int32_t>({123, -7});

    ColumnPtr result = cast_to_variant(TYPE_INT_DESC, column);
    auto json0 = variant_json_at(result, 0);
    auto json1 = variant_json_at(result, 1);
    ASSERT_TRUE(json0.ok());
    ASSERT_TRUE(json1.ok());
    EXPECT_EQ("123", json0.value());
    EXPECT_EQ("-7", json1.value());
}

// Verifies CAST(ARRAY<VARIANT> AS VARIANT) uses column-aware recursive encoding instead of
// materializing VariantColumn through the legacy Datum/ObjectColumn storage.
TEST_F(VectorizedCastExprTest, array_with_variant_children_cast_to_variant) {
    auto variant_data = VariantColumn::create();
    auto variant_nulls = NullColumn::create();
    for (const auto& json_text : {R"({"a":1})", R"({"b":2})"}) {
        auto encoded = VariantEncoder::encode_json_text_to_variant(json_text);
        ASSERT_TRUE(encoded.ok());
        variant_data->append(encoded.value());
        variant_nulls->append(DATUM_NOT_NULL);
    }
    variant_data->append_default();
    variant_nulls->append(DATUM_NULL);
    auto elements = NullableColumn::create(std::move(variant_data), std::move(variant_nulls));
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(3);
    auto array = ArrayColumn::create(std::move(elements), std::move(offsets));
    TypeDescriptor array_type = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));

    auto result = cast_to_variant(array_type, array);
    auto json = variant_json_at(result, 0);
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    EXPECT_EQ(R"([{"a":1},{"b":2},null])", json.value());
}

TEST_F(VectorizedCastExprTest, nullable_array_with_variant_children_cast_to_variant) {
    auto variant_data = VariantColumn::create();
    auto encoded = VariantEncoder::encode_json_text_to_variant(R"({"a":1})");
    ASSERT_TRUE(encoded.ok());
    variant_data->append(encoded.value());
    auto variant_nulls = NullColumn::create(1, DATUM_NOT_NULL);
    auto elements = NullableColumn::create(std::move(variant_data), std::move(variant_nulls));
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(1);
    offsets->append(1);
    auto arrays = ArrayColumn::create(std::move(elements), std::move(offsets));
    auto array_nulls = NullColumn::create();
    array_nulls->append(DATUM_NOT_NULL);
    array_nulls->append(DATUM_NULL);
    ColumnPtr input = NullableColumn::create(std::move(arrays), std::move(array_nulls));
    TypeDescriptor array_type = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));

    auto result = cast_to_variant(array_type, input);
    ASSERT_FALSE(result->is_null(0));
    ASSERT_TRUE(result->is_null(1));
    auto json = variant_json_at(result, 0);
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    EXPECT_EQ(R"([{"a":1}])", json.value());
}

TEST_F(VectorizedCastExprTest, const_array_with_variant_children_cast_to_variant) {
    auto variant_data = VariantColumn::create();
    auto encoded = VariantEncoder::encode_json_text_to_variant(R"({"a":1})");
    ASSERT_TRUE(encoded.ok());
    variant_data->append(encoded.value());
    auto variant_nulls = NullColumn::create(1, DATUM_NOT_NULL);
    auto elements = NullableColumn::create(std::move(variant_data), std::move(variant_nulls));
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(1);
    auto array = ArrayColumn::create(std::move(elements), std::move(offsets));
    ColumnPtr input = ConstColumn::create(std::move(array), 3);
    TypeDescriptor array_type = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));

    auto result = cast_to_variant(array_type, input);
    ASSERT_TRUE(result->is_constant());
    ASSERT_EQ(3, result->size());
    auto json = variant_json_at(result, 0);
    ASSERT_TRUE(json.ok()) << json.status().to_string();
    EXPECT_EQ(R"([{"a":1}])", json.value());
}

TEST_F(VectorizedCastExprTest, variant_string_cast_constants_and_nullable_rows) {
    auto constant = make_const_variant_column_from_json(R"("35")", 3);
    auto constant_result = cast_from_variant(gen_type_desc(TPrimitiveType::INT), constant);
    ASSERT_EQ(3, constant_result->size());
    for (size_t i = 0; i < constant_result->size(); ++i) {
        ASSERT_FALSE(constant_result->is_null(i));
        EXPECT_EQ(35, constant_result->get(i).get_int32());
    }

    auto strings = BinaryColumn::create();
    for (const auto* value : {"35", "bad", "128", "", "0"}) {
        strings->append(value);
    }
    auto nulls = NullColumn::create(5, 0);
    nulls->get_data()[3] = 1;
    auto variants = cast_to_variant(TYPE_VARCHAR_DESC, NullableColumn::create(std::move(strings), std::move(nulls)));
    auto result = cast_from_variant(gen_type_desc(TPrimitiveType::TINYINT), variants);
    ASSERT_EQ("[35, NULL, NULL, NULL, 0]", result->debug_string());
}

TEST_F(VectorizedCastExprTest, variant_to_decimal_keeps_overflow) {
    const TTypeDesc type_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 7, 2).to_thrift();
    // Unlike make_variant_row_from_json(), which makes a string of a scalar
    const auto make_variant = [](const std::string& json_text) {
        auto json = JsonValue::parse_json_text(json_text);
        CHECK(json.ok()) << json.status();
        auto encoded = VariantEncoder::encode_json_to_variant(json.value());
        CHECK(encoded.ok()) << encoded.status();
        return encoded.value();
    };
    auto variants = VariantColumn::create();
    // The cast of a string in a VARIANT gives NULL past the declared precision too. A JSON null and a string that is not
    // a number do not overflow.
    for (const char* json : {"45447405", "-45447405.68", "1e30", "\"45447405.68\"", "\"-1e30\"", "\"123456.78\"",
                             "123456.78", "123456", "null", "\"abc\"", "\"true\""}) {
        variants->append(make_variant(json));
    }
    const VariantRowValue number = make_variant("45447405");
    ASSERT_NE(VariantType::STRING, number.get_value().type());
    const ColumnPtr column = std::move(variants);
    const std::vector<std::string> expected = {"10000000.00",  "-10000000.00", "10000000.00", "10000000.00",
                                               "-10000000.00", "123456.78",    "123456.78",   "123456.00",
                                               "NULL",         "NULL",         "NULL"};
    ColumnPtr result = cast_from_variant(type_desc, column, false, false, true);
    ASSERT_EQ(expected.size(), result->size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(expected[i], result->debug_item(i)) << "row " << i;
    }

    result = cast_from_variant(type_desc, column);
    for (size_t i : {0, 1, 2, 3, 4, 8, 9, 10}) {
        EXPECT_TRUE(result->is_null(i)) << "row " << i;
    }

    result = cast_from_variant(type_desc, make_const_variant_column_from_json("45447405.68", 3), false, false, true);
    ASSERT_EQ(3, result->size());
    EXPECT_EQ("CONST: 10000000.00", result->debug_item(2));
}

// An explicit cast checks the DECIMAL elements it reads from a VARIANT against their precision
TEST_F(VectorizedCastExprTest, variant_to_decimal_array_past_precision) {
    constexpr size_t kInputSize = 2;
    TTypeDesc type_desc =
            TypeDescriptor::create_array_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 3, 0)).to_thrift();
    auto variants = make_const_variant_column_from_json(R"([9999,999])", kInputSize);
    assert_const_or_expanded_result(cast_from_variant(type_desc, variants), kInputSize, "[9999,999]");
    assert_const_or_expanded_result(cast_from_variant(type_desc, variants, false, true), kInputSize, "[NULL,999]");
}

TEST_F(VectorizedCastExprTest, variant_string_cast_in_array) {
    auto variants = make_const_variant_column_from_json(R"(["35","-2","bad",null])", 2);
    auto result = cast_from_variant(gen_array_type_desc(TPrimitiveType::INT), variants);
    ASSERT_EQ(2, result->size());
    for (size_t row = 0; row < result->size(); ++row) {
        ASSERT_FALSE(result->is_null(row));
        auto values = result->get(row).get_array();
        ASSERT_EQ(4, values.size());
        EXPECT_EQ(35, values[0].get_int32());
        EXPECT_EQ(-2, values[1].get_int32());
        EXPECT_TRUE(values[2].is_null());
        EXPECT_TRUE(values[3].is_null());
    }
}

// Verifies const variant input can cast to complex types with stable semantics.
TEST_F(VectorizedCastExprTest, const_variant_cast_to_complex_types) {
    constexpr size_t kInputSize = 3;
    {
        auto const_variant = make_const_variant_column_from_json(R"([1,2])", kInputSize);
        auto result = cast_from_variant(gen_array_type_desc(TPrimitiveType::INT), const_variant);
        assert_const_or_expanded_result(result, kInputSize, "[1,2]");
    }

    {
        auto const_variant = make_const_variant_column_from_json(R"({"k1":1,"k2":2})", kInputSize);
        auto result = cast_from_variant(gen_map_type_desc(TPrimitiveType::VARCHAR, TPrimitiveType::INT), const_variant);
        assert_const_or_expanded_result(result, kInputSize, "{'k1':1,'k2':2}");
    }

    {
        auto const_variant = make_const_variant_column_from_json(R"({"x":7,"y":"s"})", kInputSize);
        auto result = cast_from_variant(
                gen_struct_type_desc({TPrimitiveType::INT, TPrimitiveType::VARCHAR}, {"x", "y"}), const_variant);
        assert_const_or_expanded_result(result, kInputSize, "{x:7,y:'s'}");
    }
}

TEST_F(VectorizedCastExprTest, variant_array_cast_has_linear_payload_size) {
    for (uint32_t count : {1, 16, 256}) {
        std::string payload;
        std::vector<uint32_t> offsets;
        for (uint32_t i = 0; i < count; ++i) {
            payload.append("\x0c\x07", 2);
            offsets.emplace_back(payload.size());
        }
        std::string array;
        VariantEncoder::append_array_container(&array, offsets, payload);
        auto input = VariantColumn::create();
        input->append(VariantRowValue(VariantMetadata::kEmptyMetadata, array));
        auto result = cast_from_variant(gen_array_type_desc(TPrimitiveType::VARIANT), input);
        ASSERT_NE(nullptr, result);
        const auto* arrays = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.get()));
        const auto* elements =
                down_cast<const VariantColumn*>(ColumnHelper::get_data_column(arrays->elements_column().get()));
        ASSERT_EQ(count, elements->size());
        size_t value_bytes = 0;
        for (size_t i = 0; i < count; ++i) {
            VariantRowRef element;
            ASSERT_TRUE(elements->try_get_row_ref(i, &element));
            EXPECT_EQ(2, element.get_value().raw().size());
            EXPECT_EQ(7, element.get_value().get_int8().value());
            value_bytes += element.get_value().raw().size();
        }
        EXPECT_EQ(payload.size(), value_bytes);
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

// Every struct field must come out exactly as the generic VARIANT -> field type cast of the same value: scalar
// fields are cast in a single pass straight from the object, the others still go through the generic cast. Each
// field sees a well-formed value, a value it cannot be cast from, a JSON null and a missing key; the third row is
// not an object and the fourth is a SQL NULL.
TEST_F(VectorizedCastExprTest, variant_cast_to_struct_fields_match_generic_cast) {
    struct Field {
        std::string name;
        TypeDescriptor type;
        std::vector<std::string> values; // JSON per object row; "" leaves the key out
    };
    const std::vector<Field> fields = {
            {"b", TYPE_BOOLEAN_DESC, {"true", R"("x")", "null", ""}},
            {"ti", TYPE_TINYINT_DESC, {"7", "300", "null", ""}},
            {"si", TYPE_SMALLINT_DESC, {"-7", R"("bad")", "null", ""}},
            {"i", TYPE_INT_DESC, {R"("35")", R"("bad")", "null", ""}},
            {"bi", TYPE_BIGINT_DESC, {"9007199254740993", "1.5", "null", ""}},
            {"li", TypeDescriptor(TYPE_LARGEINT), {"12345678901234567890", "[1]", "null", ""}},
            {"f", TYPE_FLOAT_DESC, {"1.25", R"({"a":1})", "null", ""}},
            {"d", TYPE_DOUBLE_DESC, {"2.5e10", "true", "null", ""}},
            {"s", TYPE_VARCHAR_DESC, {R"("abc")", R"({"k":[1,2]})", "null", ""}},
            {"dt", TYPE_DATE_DESC, {R"("2024-02-29")", R"("2024-13-01")", "null", ""}},
            {"ts", TYPE_DATETIME_DESC, {R"("2024-02-29 01:02:03")", "5", "null", ""}},
            {"tm", TYPE_TIME_DESC, {R"("01:02:03")", R"("x")", "null", ""}},
            {"dec", TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2), {"3.14159", R"("x")", "null", ""}},
            {"c", TypeDescriptor::create_char_type(5), {R"("abcdefg")", "1", "null", ""}},
            {"j", TypeDescriptor::create_json_type(), {R"({"a":[1,2]})", "1", "null", ""}},
            {"arr", TypeDescriptor::create_array_type(TYPE_INT_DESC), {"[1,2]", R"("x")", "null", ""}},
            {"v", TypeDescriptor::create_variant_type(), {R"({"n":1})", "2", "null", ""}},
    };
    constexpr size_t kObjectRows = 4;

    std::vector<std::string> names;
    std::vector<TypeDescriptor> types;
    std::vector<std::string> objects(kObjectRows, "{");
    for (const auto& field : fields) {
        names.push_back(field.name);
        types.push_back(field.type);
        for (size_t row = 0; row < kObjectRows; ++row) {
            if (field.values[row].empty()) continue;
            if (objects[row].size() > 1) objects[row] += ",";
            objects[row] += "\"" + field.name + "\":" + field.values[row];
        }
    }
    auto data = VariantColumn::create();
    auto nulls = NullColumn::create();
    for (const auto& object : objects) {
        data->append(make_variant_row_from_json(object + "}"));
        nulls->append(0);
    }
    data->append(make_variant_row_from_json("[1,2]"));
    nulls->append(0);
    data->append(make_variant_row_from_json("{}"));
    nulls->append(1);
    ColumnPtr input = NullableColumn::create(std::move(data), std::move(nulls));

    auto result = cast_from_variant(TypeDescriptor::create_struct_type(names, types).to_thrift(), input);
    ASSERT_EQ(kObjectRows + 2, result->size());
    for (size_t row = 0; row < kObjectRows; ++row) {
        ASSERT_FALSE(result->is_null(row)) << row;
    }
    ASSERT_TRUE(result->is_null(kObjectRows));
    ASSERT_TRUE(result->is_null(kObjectRows + 1));
    const auto* structs = down_cast<const StructColumn*>(ColumnHelper::get_data_column(result.get()));
    const auto struct_fields = structs->fields();

    const auto* objects_column = down_cast<const VariantColumn*>(ColumnHelper::get_data_column(input.get()));
    for (size_t f = 0; f < fields.size(); ++f) {
        const auto& field = fields[f];
        // Reference: the value as the object holds it (a bare top-level JSON scalar would encode differently),
        // run through the generic VARIANT -> field type cast; a missing key is a SQL NULL input.
        const VariantPath path(std::vector<VariantSegment>{VariantSegment::make_object(field.name)});
        auto values = VariantColumn::create();
        auto value_nulls = NullColumn::create();
        for (size_t row = 0; row < kObjectRows; ++row) {
            VariantRowRef object;
            ASSERT_TRUE(objects_column->try_get_row_ref(row, &object));
            auto value = VariantPath::seek_view(object, path);
            ASSERT_EQ(field.values[row].empty(), !value.ok()) << field.name << " row " << row;
            values->append(value.ok() ? value.value().to_owned() : VariantRowValue::from_null());
            value_nulls->append(value.ok() ? 0 : 1);
        }
        ColumnPtr expected = cast_from_variant(field.type.to_thrift(),
                                               NullableColumn::create(std::move(values), std::move(value_nulls)));
        const ColumnPtr& actual = struct_fields[f];
        ASSERT_TRUE(actual->is_nullable()) << field.name;
        for (size_t row = 0; row < kObjectRows; ++row) {
            EXPECT_EQ(expected->debug_item(row), actual->debug_item(row)) << field.name << " row " << row;
        }
    }
}

// Shredded rows with a typed value cannot be viewed in place and are materialized; rows without one are viewed in
// place. A batch mixing both must read every field right, and only the struct's fields of a materialized row are
// kept (the large unselected key is dropped with the row).
TEST_F(VectorizedCastExprTest, variant_cast_shredded_rows_to_struct) {
    const std::string big(64 * 1024, 'x');
    const std::vector<std::string> remains = {
            R"({"b":"r0","big":")" + big + R"("})",
            R"({"b":"r1","big":")" + big + R"("})",
            R"({"b":"r2"})",
            R"([1,2])",
    };
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    for (const auto& json : remains) {
        VariantRowValue row = make_variant_row_from_json(json);
        auto row_metadata = row.get_metadata().raw();
        auto row_value = row.get_value().raw();
        metadata->append(Slice(row_metadata.data(), row_metadata.size()));
        remain->append(Slice(row_value.data(), row_value.size()));
    }
    auto typed_a = NullableColumn::create(Int64Column::create(), NullColumn::create());
    typed_a->append_datum(Datum(int64_t(10)));
    typed_a->append_nulls(1);
    typed_a->append_datum(Datum(int64_t(30)));
    typed_a->append_nulls(1);
    MutableColumns typed;
    typed.emplace_back(std::move(typed_a));
    auto variants = VariantColumn::create();
    variants->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata), std::move(remain));

    // The shape this test is about: rows 0 and 2 must be materialized, row 1 is viewed in place.
    VariantRowRef ref;
    ASSERT_FALSE(variants->try_get_row_ref(0, &ref));
    ASSERT_TRUE(variants->try_get_row_ref(1, &ref));
    ASSERT_FALSE(variants->try_get_row_ref(2, &ref));

    ColumnPtr input = std::move(variants);
    // BIGINT/VARCHAR fields take the direct cast, DECIMAL fields the generic one.
    TypeDescriptor decimal = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2);
    for (const auto& [a_type, b_type, expected] :
         std::vector<std::tuple<TypeDescriptor, TypeDescriptor, std::vector<std::string>>>{
                 {TYPE_BIGINT_DESC,
                  TYPE_VARCHAR_DESC,
                  {"{a:10,b:'r0',missing:NULL}", "{a:NULL,b:'r1',missing:NULL}", "{a:30,b:'r2',missing:NULL}"}},
                 {decimal,
                  decimal,
                  {"{a:10.00,b:NULL,missing:NULL}", "{a:NULL,b:NULL,missing:NULL}", "{a:30.00,b:NULL,missing:NULL}"}},
         }) {
        auto result = cast_from_variant(
                TypeDescriptor::create_struct_type({"a", "b", "missing"}, {a_type, b_type, TYPE_INT_DESC}).to_thrift(),
                input);
        ASSERT_EQ(4, result->size());
        for (size_t row = 0; row < 3; ++row) {
            EXPECT_EQ(expected[row], result->debug_item(row)) << a_type.debug_string() << " row " << row;
        }
        EXPECT_TRUE(result->is_null(3));
    }
}

// In throw mode a field value that cannot be cast fails the struct cast with the generic cast's error.
// Rebuilt (shredded) rows are released after their selected fields are copied out. Their nested struct and array
// fields must still be read with the metadata of the owned field value, not with the rebuilt row's empty
// placeholder metadata.
TEST_F(VectorizedCastExprTest, variant_cast_shredded_rebuilt_rows_resolve_nested_fields) {
    const std::string big(64 * 1024, 'x');
    const std::vector<std::string> remains = {
            R"({"b":{"x":1},"arr":[{"y":7}],"big":")" + big + R"("})",
            R"({"b":{"x":2},"arr":[{"y":8}]})",
            R"({"b":{"x":3},"arr":[{"y":9}]})",
    };
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    for (const auto& json : remains) {
        VariantRowValue row = make_variant_row_from_json(json);
        auto row_metadata = row.get_metadata().raw();
        auto row_value = row.get_value().raw();
        metadata->append(Slice(row_metadata.data(), row_metadata.size()));
        remain->append(Slice(row_value.data(), row_value.size()));
    }
    auto typed_a = NullableColumn::create(Int64Column::create(), NullColumn::create());
    typed_a->append_datum(Datum(int64_t(10)));
    typed_a->append_nulls(1);
    typed_a->append_datum(Datum(int64_t(30)));
    MutableColumns typed;
    typed.emplace_back(std::move(typed_a));
    auto variants = VariantColumn::create();
    variants->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata), std::move(remain));

    // Rows 0 and 2 must be rebuilt; row 1 can be viewed in place.
    VariantRowRef ref;
    ASSERT_FALSE(variants->try_get_row_ref(0, &ref));
    ASSERT_TRUE(variants->try_get_row_ref(1, &ref));
    ASSERT_FALSE(variants->try_get_row_ref(2, &ref));

    ColumnPtr input = std::move(variants);
    TypeDescriptor type = TypeDescriptor::create_struct_type(
            {"a", "b", "arr"},
            {TYPE_BIGINT_DESC, TypeDescriptor::create_struct_type({"x"}, {TYPE_INT_DESC}),
             TypeDescriptor::create_array_type(TypeDescriptor::create_struct_type({"y"}, {TYPE_INT_DESC}))});
    auto result = cast_from_variant(type.to_thrift(), input);
    ASSERT_EQ(3, result->size());
    for (size_t row = 0; row < 3; ++row) {
        EXPECT_FALSE(result->is_null(row)) << "row " << row;
    }
    EXPECT_EQ("{a:10,b:{x:1},arr:[{y:7}]}", result->debug_item(0));
    EXPECT_EQ("{a:NULL,b:{x:2},arr:[{y:8}]}", result->debug_item(1));
    EXPECT_EQ("{a:30,b:{x:3},arr:[{y:9}]}", result->debug_item(2));
}

TEST_F(VectorizedCastExprTest, variant_cast_to_struct_throw_mode_matches_generic_cast) {
    for (const auto& [type, value] : std::vector<std::pair<TypeDescriptor, std::string>>{
                 {TYPE_INT_DESC, R"("bad")"},
                 {TYPE_DATE_DESC, R"("2024-13-01")"},
                 {TYPE_DOUBLE_DESC, "[1]"},
         }) {
        auto object = VariantColumn::create();
        object->append(make_variant_row_from_json(R"({"ok":1,"x":)" + value + "}"));
        VariantRowRef object_ref;
        ASSERT_TRUE(object->try_get_row_ref(0, &object_ref));
        auto field = VariantPath::seek_view(object_ref,
                                            VariantPath(std::vector<VariantSegment>{VariantSegment::make_object("x")}));
        ASSERT_TRUE(field.ok());
        auto bare = VariantColumn::create();
        bare->append(field.value().to_owned());

        std::string expected = cast_from_variant_error(type.to_thrift(), std::move(bare));
        ASSERT_NE("", expected) << type.debug_string();
        std::string actual = cast_from_variant_error(
                TypeDescriptor::create_struct_type({"ok", "x"}, {TYPE_INT_DESC, type}).to_thrift(), std::move(object));
        EXPECT_EQ(expected, actual) << type.debug_string();
    }
    // Missing keys and JSON nulls are NULL fields, not errors.
    auto object = VariantColumn::create();
    object->append(make_variant_row_from_json(R"({"x":null})"));
    auto result = cast_from_variant(
            TypeDescriptor::create_struct_type({"x", "y"}, {TYPE_INT_DESC, TYPE_DATE_DESC}).to_thrift(),
            std::move(object), true);
    EXPECT_EQ("{x:NULL,y:NULL}", result->debug_item(0));
}

// Recursion: a nested struct field with a non-simple ('$') field name must work at every
// level. Each nested CastVariantToStruct builds its own single-key path independently.
TEST_F(VectorizedCastExprTest, variant_cast_to_nested_struct_with_special_field_name) {
    constexpr size_t kInputSize = 2;
    auto cv = make_const_variant_column_from_json(R"({"inner":{"$x":5}})", kInputSize);
    TypeDescriptor inner = TypeDescriptor::create_struct_type({"$x"}, {TYPE_INT_DESC});
    TypeDescriptor outer = TypeDescriptor::create_struct_type({"inner"}, {inner});
    auto result = cast_from_variant(outer.to_thrift(), cv);
    assert_const_or_expanded_result(result, kInputSize, "{inner:{$x:5}}");
}

// Verifies root typed-only scalar variant uses fast path for same-type cast and preserves null behavior.
TEST_F(VectorizedCastExprTest, root_typed_only_scalar_cast_from_variant) {
    auto variant_col = make_root_typed_only_variant_bigint_column({7, 0, -3}, {0, 1, 0});
    {
        auto result = cast_from_variant(gen_type_desc(TPrimitiveType::BIGINT), variant_col);
        ASSERT_EQ("[7, NULL, -3]", result->debug_string());
    }
    {
        auto result = cast_from_variant(gen_type_desc(TPrimitiveType::DOUBLE), variant_col);
        ASSERT_EQ(3, result->size());
        ASSERT_DOUBLE_EQ(7.0, result->get(0).get_double());
        ASSERT_TRUE(result->is_null(1));
        ASSERT_DOUBLE_EQ(-3.0, result->get(2).get_double());
    }
}

// Verifies const root typed-only scalar column keeps const/expanded cast semantics stable.
TEST_F(VectorizedCastExprTest, const_root_typed_only_scalar_cast_from_variant) {
    auto one_row_variant = make_root_typed_only_variant_bigint_column({11}, {0});
    auto const_variant = ConstColumn::create(std::move(one_row_variant), 3);
    auto result = cast_from_variant(gen_type_desc(TPrimitiveType::BIGINT), const_variant);
    assert_const_or_expanded_result(result, 3, "11");
}

// Verifies root typed-only ARRAY variant can cast to ARRAY<INT> through get_row_value materialization.
TEST_F(VectorizedCastExprTest, root_typed_only_array_cast_from_variant) {
    auto variant_col = make_root_typed_only_variant_array_column(
            {DatumArray{Datum((int32_t)1), Datum((int32_t)2)}, DatumArray{}}, {0, 1});
    auto result = cast_from_variant(gen_array_type_desc(TPrimitiveType::INT), variant_col);
    ASSERT_EQ("[[1,2], NULL]", result->debug_string());
}

// The element cast does not take views here, so a rebuilt array row must be expanded and released while it is
// resolved instead of being retained for the whole batch.
TEST_F(VectorizedCastExprTest, root_typed_only_array_cast_to_varchar_from_variant) {
    TypeDescriptor array_type = TypeDescriptor::create_array_type(TYPE_VARCHAR_DESC);
    auto array_col = ColumnHelper::create_column(array_type, true);
    array_col->append_datum(Datum(DatumArray{Datum(Slice("aa")), Datum(Slice("bb"))}));
    array_col->append_nulls(1);
    auto variant_col = cast_to_variant(array_type, array_col);
    auto result = cast_from_variant(array_type.to_thrift(), variant_col);
    ASSERT_EQ("[['aa','bb'], NULL]", result->debug_string());
}

// An ARRAY<STRUCT<...>> cast over a shredded variant column: the elements are views of the base payload and share
// its decoded dictionary. (A rebuilt array root cannot carry an object-path overlay, so this path is always
// borrowed; the rebuilt array path is covered by the root typed-only ARRAY<INT> case.)
TEST_F(VectorizedCastExprTest, variant_cast_shredded_array_of_struct_rows) {
    const std::vector<std::string> remains = {
            R"([{"a":1,"b":2},{"a":3,"b":4}])",
            R"([{"a":5,"b":6}])",
    };
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    for (const auto& json : remains) {
        VariantRowValue row = make_variant_row_from_json(json);
        auto row_metadata = row.get_metadata().raw();
        auto row_value = row.get_value().raw();
        metadata->append(Slice(row_metadata.data(), row_metadata.size()));
        remain->append(Slice(row_value.data(), row_value.size()));
    }
    auto typed_a = NullableColumn::create(Int64Column::create(), NullColumn::create());
    typed_a->append_nulls(2);
    MutableColumns typed;
    typed.emplace_back(std::move(typed_a));
    auto variants = VariantColumn::create();
    variants->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata), std::move(remain));

    VariantRowRef ref;
    ASSERT_TRUE(variants->try_get_row_ref(0, &ref));
    ASSERT_TRUE(variants->try_get_row_ref(1, &ref));

    ColumnPtr input = std::move(variants);
    TypeDescriptor element_type = TypeDescriptor::create_struct_type({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC});
    TypeDescriptor array_type = TypeDescriptor::create_array_type(element_type);
    auto result = cast_from_variant(array_type.to_thrift(), input);
    ASSERT_EQ(2, result->size());
    EXPECT_EQ("[{a:1,b:2},{a:3,b:4}]", result->debug_item(0));
    EXPECT_EQ("[{a:5,b:6}]", result->debug_item(1));
}

// A damaged dictionary must not be read out of bounds when the array cast decodes it up front: the array payload is
// still valid, so the elements come out with NULL fields instead of failing the query.
TEST_F(VectorizedCastExprTest, variant_cast_truncated_metadata_keeps_null_elements) {
    VariantRowValue row =
            make_variant_row_from_json(R"([{"a":1,"b":2,"c":3,"d":4,"e":5},{"a":6,"b":7,"c":8,"d":9,"e":10}])");
    auto raw_metadata = row.get_metadata().raw();
    std::string truncated_metadata(raw_metadata.data(), 3);
    auto metadata = BinaryColumn::create();
    metadata->append(Slice(truncated_metadata));
    auto raw_value = row.get_value().raw();
    auto remain = BinaryColumn::create();
    remain->append(Slice(raw_value.data(), raw_value.size()));
    auto variants = VariantColumn::create();
    variants->set_shredded_columns({}, {}, {}, std::move(metadata), std::move(remain));

    ColumnPtr input = std::move(variants);
    TypeDescriptor element_type = TypeDescriptor::create_struct_type(
            {"a", "b", "c", "d", "e"}, {TYPE_INT_DESC, TYPE_INT_DESC, TYPE_INT_DESC, TYPE_INT_DESC, TYPE_INT_DESC});
    TypeDescriptor array_type = TypeDescriptor::create_array_type(element_type);
    auto result = cast_from_variant(array_type.to_thrift(), input);
    ASSERT_EQ(1, result->size());
    // Five projected fields and five object fields take the position-table path, which must not read the truncated
    // dictionary: the elements themselves stay non-null, their fields do not resolve.
    EXPECT_EQ("[{a:NULL,b:NULL,c:NULL,d:NULL,e:NULL},{a:NULL,b:NULL,c:NULL,d:NULL,e:NULL}]", result->debug_item(0));
}

// Verifies base_shredded root scalar keeps cast semantics equivalent to typed-only on same/different target types.
TEST_F(VectorizedCastExprTest, base_shredded_root_scalar_cast_from_variant) {
    auto variant_col = make_base_shredded_root_bigint_variant_column({7, 0, -3}, {0, 1, 0});
    {
        auto result = cast_from_variant(gen_type_desc(TPrimitiveType::BIGINT), variant_col);
        ASSERT_EQ("[7, NULL, -3]", result->debug_string());
    }
    {
        auto result = cast_from_variant(gen_type_desc(TPrimitiveType::DOUBLE), variant_col);
        ASSERT_EQ(3, result->size());
        ASSERT_DOUBLE_EQ(7.0, result->get(0).get_double());
        ASSERT_TRUE(result->is_null(1));
        ASSERT_DOUBLE_EQ(-3.0, result->get(2).get_double());
    }
}

// Verifies const base_shredded root scalar keeps stable cast behavior.
TEST_F(VectorizedCastExprTest, const_base_shredded_root_scalar_cast_from_variant) {
    auto one_row_variant = make_base_shredded_root_bigint_variant_column({11}, {0});
    auto const_variant = ConstColumn::create(std::move(one_row_variant), 3);
    auto result = cast_from_variant(gen_type_desc(TPrimitiveType::BIGINT), const_variant);
    assert_const_or_expanded_result(result, 3, "11");
}

// Verifies root typed-only MAP casts to MAP target and preserves nullable row behavior.
TEST_F(VectorizedCastExprTest, root_typed_only_map_cast_from_variant) {
    DatumMap m;
    m[(Slice) "k1"] = (int32_t)1;
    m[(Slice) "k2"] = (int32_t)2;
    auto variant_col = make_root_typed_only_variant_map_column({m}, {0});
    auto result = cast_from_variant(gen_map_type_desc(TPrimitiveType::VARCHAR, TPrimitiveType::INT), variant_col);
    ASSERT_EQ(1, result->size());
    ASSERT_EQ("{'k1':1,'k2':2}", result->debug_item(0));
}

// Verifies root typed-only STRUCT casts to STRUCT target and preserves nullable row behavior.
TEST_F(VectorizedCastExprTest, root_typed_only_struct_cast_from_variant) {
    DatumStruct s{Datum(int32_t(7)), Datum("x")};
    auto variant_col = make_root_typed_only_variant_struct_column({s}, {0});
    auto result = cast_from_variant(gen_struct_type_desc({TPrimitiveType::INT, TPrimitiveType::VARCHAR}, {"x", "y"}),
                                    variant_col);
    ASSERT_EQ(1, result->size());
    ASSERT_EQ("{x:7,y:'x'}", result->debug_item(0));
}

// Verifies TYPE_VARIANT typed overlay cast mismatch returns NULL (no hard error).
TEST_F(VectorizedCastExprTest, base_shredded_typed_variant_overlay_cast_mismatch_returns_null) {
    VariantRowValue typed_obj = make_variant_row_from_json(R"({"x":1})");
    auto variant_col = make_base_shredded_root_typed_variant_column(typed_obj, 1);
    auto result = cast_from_variant(gen_type_desc(TPrimitiveType::BIGINT), variant_col);
    ASSERT_EQ(1, result->size());
    ASSERT_TRUE(result->is_null(0));
}

// A row that exists only in typed shredded columns has no stored row ref: the cast rebuilds it into a
// local buffer. The value must be read while that buffer is alive. The string is longer than the SSO
// limit so a dangling read lands on freed heap memory (caught by ASAN).
static ColumnPtr make_object_typed_only_variant_column(const std::vector<std::string>& values) {
    auto typed = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
    for (const auto& v : values) {
        typed->append_datum(Datum(Slice(v)));
    }
    MutableColumns typed_columns;
    typed_columns.emplace_back(std::move(typed));
    auto variant = VariantColumn::create();
    variant->set_shredded_columns({"a"}, {TYPE_VARCHAR_DESC}, std::move(typed_columns), nullptr, nullptr);
    return variant;
}

TEST_F(VectorizedCastExprTest, variant_cast_to_string_from_rebuilt_shredded_row) {
    const std::string long_value(64, 'x');
    auto variant_col = make_object_typed_only_variant_column({long_value, "short"});
    auto result = cast_from_variant(gen_type_desc(TPrimitiveType::VARCHAR), variant_col);
    ASSERT_EQ(2, result->size());
    ASSERT_FALSE(result->is_null(0));
    EXPECT_EQ(R"({"a":")" + long_value + R"("})", result->get(0).get_slice().to_string());
    EXPECT_EQ(R"({"a":"short"})", result->get(1).get_slice().to_string());
}

TEST_F(VectorizedCastExprTest, variant_cast_to_json_from_rebuilt_shredded_row) {
    const std::string long_value(64, 'y');
    auto variant_col = make_object_typed_only_variant_column({long_value});
    auto result = cast_from_variant(gen_type_desc(TPrimitiveType::JSON), variant_col);
    ASSERT_EQ(1, result->size());
    ASSERT_FALSE(result->is_null(0));
    const JsonValue* json = result->get(0).get_json();
    ASSERT_NE(nullptr, json);
    auto field = json->get_obj("a");
    ASSERT_TRUE(field.ok());
    auto str = field->get_string();
    ASSERT_TRUE(str.ok());
    EXPECT_EQ(long_value, str->to_string());
}

// A scalar VARIANT casts to the same JSON scalar, not to a JSON string of its text, and a variant null casts to SQL
// NULL, also under a throwing cast.
TEST_F(VectorizedCastExprTest, variant_scalar_cast_to_json_keeps_json_type) {
    const std::vector<std::string> inputs = {"1", "true", "1.5", R"("s")", "null", R"({"a":null})"};
    auto variant_col = VariantColumn::create();
    for (const auto& text : inputs) {
        auto encoded = VariantEncoder::encode_json_text_to_variant(text);
        ASSERT_TRUE(encoded.ok()) << encoded.status();
        variant_col->append(&encoded.value());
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
        auto json = JsonValue::from_double(d);
        auto encoded = VariantEncoder::encode_json_to_variant(json);
        ASSERT_TRUE(encoded.ok()) << encoded.status();
        variant_col->append(&encoded.value());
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

// A NaN DOUBLE has no JSON form and prints as null; it casts like CAST(DOUBLE AS JSON) does: SQL NULL, or an error
// under a throwing cast. Only a variant null is always SQL NULL.
TEST_F(VectorizedCastExprTest, variant_nan_cast_to_json_follows_double_cast) {
    const auto make_column = [](bool nan) {
        auto variant_col = VariantColumn::create();
        if (nan) {
            const double value = std::numeric_limits<double>::quiet_NaN();
            std::string bytes(1 + sizeof(double), '\0');
            bytes[0] = static_cast<char>(static_cast<uint8_t>(VariantType::DOUBLE) << 2);
            memcpy(bytes.data() + 1, &value, sizeof(value)); // little-endian host
            VariantRowValue row(VariantMetadata::kEmptyMetadata, bytes);
            variant_col->append(&row);
        } else {
            auto encoded = VariantEncoder::encode_json_text_to_variant("null");
            EXPECT_TRUE(encoded.ok()) << encoded.status();
            variant_col->append(&encoded.value());
        }
        return variant_col;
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

namespace {

TTypeDesc gen_array_of_struct_type_desc(size_t num_fields) {
    std::vector<TTypeNode> types_list;
    TTypeDesc type_desc;

    TTypeNode type_array;
    type_array.type = TTypeNodeType::ARRAY;
    types_list.push_back(type_array);

    TTypeNode type_struct;
    type_struct.type = TTypeNodeType::STRUCT;
    std::vector<TStructField> fields;
    for (size_t i = 0; i < num_fields; i++) {
        TStructField field;
        field.__set_name("c" + std::to_string(i));
        fields.push_back(field);
    }
    type_struct.__set_struct_fields(fields);
    types_list.push_back(type_struct);

    for (size_t i = 0; i < num_fields; i++) {
        TTypeNode type_scalar;
        TScalarType scalar_type;
        scalar_type.__set_type(TPrimitiveType::INT);
        scalar_type.__set_precision(0);
        scalar_type.__set_scale(0);
        scalar_type.__set_len(0);
        type_scalar.__set_scalar_type(scalar_type);
        types_list.push_back(type_scalar);
    }

    type_desc.__set_types(types_list);
    return type_desc;
}

} // namespace

// The struct cast resolves every field of every element up front unless that matrix exceeds its budget. 2100
// elements x 128 fields is larger than the 4 MiB budget, so this exercises the on-demand resolution path.
TEST_F(VectorizedCastExprTest, variant_array_to_wide_struct_uses_bounded_resolution) {
    constexpr size_t kElements = 2100;
    constexpr size_t kFields = 128;
    std::string json = "[";
    json.reserve(kElements * 12 + 2);
    for (size_t i = 0; i < kElements; i++) {
        if (i > 0) {
            json += ",";
        }
        json += (i % 2 == 0) ? R"({"c0":1})" : R"({"c1":2})";
    }
    json += "]";

    auto encoded = VariantEncoder::encode_json_text_to_variant(json);
    ASSERT_TRUE(encoded.ok());
    auto input = VariantColumn::create();
    input->append(encoded.value());
    auto result = cast_from_variant(gen_array_of_struct_type_desc(kFields), input);
    ASSERT_NE(nullptr, result);
    // A non-nullable input keeps the nullable array result, like the pre-existing two-pass cast.
    ASSERT_TRUE(result->is_nullable());

    const auto* arrays = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(result.get()));
    ASSERT_EQ(1, arrays->size());
    ASSERT_EQ(kElements, arrays->offsets().get_data().back());
    const auto* elements =
            down_cast<const StructColumn*>(ColumnHelper::get_data_column(arrays->elements_column().get()));
    ASSERT_EQ(kElements, elements->size());
    const Column* c0 = elements->field_column_raw_ptr(0);
    const Column* c1 = elements->field_column_raw_ptr(1);
    for (size_t i = 0; i < kElements; i++) {
        if (i % 2 == 0) {
            EXPECT_EQ("1", c0->debug_item(i));
            EXPECT_TRUE(c1->is_null(i));
        } else {
            EXPECT_TRUE(c0->is_null(i));
            EXPECT_EQ("2", c1->debug_item(i));
        }
    }
    for (size_t field_idx = 2; field_idx < kFields; field_idx++) {
        EXPECT_TRUE(elements->field_column_raw_ptr(field_idx)->is_null(0));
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

} // namespace starrocks
