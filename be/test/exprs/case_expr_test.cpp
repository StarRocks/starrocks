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

#include "exprs/case_expr.h"

#include <fmt/format.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/fixed_length_column.h"
#include "column/variant_column.h"
#include "column/variant_encoder.h"
#include "column/vectorized_fwd.h"
#include "common/config_expr_fwd.h"
#include "common/object_pool.h"
#include "exprs/column_ref.h"
#include "exprs/exprs_test_helper.h"
#include "exprs/mock_vectorized_expr.h"
#include "runtime/mem_pool.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

namespace starrocks {

template <LogicalType child_type>
struct VectorizedCaseExprTestBuilder {
    VectorizedCaseExprTestBuilder(bool has_else, bool has_case) {
        _has_else = has_else;
        _has_case = has_case;
        _expr.reset(VectorizedCaseExprFactory::from_thrift(case_when_node()));
    }

    template <template <LogicalType Type> typename T, typename... Args>
    VectorizedCaseExprTestBuilder& add_then(Args&&... args) {
        _then_expr_sz++;
        _expr->add_child(_obj_pool.add(new T<child_type>(mock_node(child_type), std::forward<Args>(args)...)));
        return *this;
    }

    template <template <LogicalType Type> typename T, typename... Args>
    VectorizedCaseExprTestBuilder& add_when(Args&&... args) {
        _when_expr_sz++;
        _expr->add_child(_obj_pool.add(new T<TYPE_BOOLEAN>(mock_node(TYPE_BOOLEAN), std::forward<Args>(args)...)));
        return *this;
    }

    Expr* build() {
        if (!_has_else) {
            DCHECK_EQ(_when_expr_sz, _then_expr_sz);
        } else {
            DCHECK_EQ(_when_expr_sz + 1, _then_expr_sz);
        }
        return _expr.release();
    }

private:
    TExprNode case_when_node() {
        TExprNode expr_node;
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = to_thrift(child_type);
        expr_node.node_type = TExprNodeType::CASE_EXPR;
        expr_node.num_children = 0;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(to_thrift(child_type));
        return expr_node;
    }

    TExprNode mock_node(LogicalType type) {
        TExprNode expr_node;
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = to_thrift(type);
        expr_node.node_type = TExprNodeType::FUNCTION_CALL;
        expr_node.num_children = 0;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(to_thrift(type));
        return expr_node;
    }

    bool _has_else;
    bool _has_case;

    int _when_expr_sz = 0;
    int _then_expr_sz = 0;

    std::unique_ptr<Expr> _expr;
    ObjectPool _obj_pool;
    MemPool _mem_pool;
};

class VectorizedCaseExprTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::BOOLEAN;
        expr_node.node_type = TExprNodeType::CASE_EXPR;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
    }

public:
    TExprNode expr_node;
    RuntimeState runtime_state;
};

static MutableColumnPtr create_case_variant_column(const std::vector<std::string>& json_values) {
    auto column = VariantColumn::create();
    for (const auto& json : json_values) {
        auto encoded = VariantEncoder::encode_json_text_to_variant(json);
        CHECK(encoded.ok()) << encoded.status().to_string();
        column->append(encoded.value());
    }
    CHECK(column->is_shredded_variant());
    return column;
}

static void assert_case_variant_result(const ColumnPtr& result,
                                       const std::vector<std::optional<std::string>>& expected) {
    ASSERT_EQ(expected.size(), result->size());

    const Column* data_column = result.get();
    const bool is_const = data_column->is_constant();
    if (is_const) {
        data_column = down_cast<const ConstColumn*>(data_column)->data_column().get();
    }
    if (data_column->is_nullable()) {
        data_column = down_cast<const NullableColumn*>(data_column)->data_column().get();
    }
    const auto* variant_column = down_cast<const VariantColumn*>(data_column);

    for (size_t i = 0; i < expected.size(); ++i) {
        SCOPED_TRACE(i);
        if (!expected[i].has_value()) {
            EXPECT_TRUE(result->is_null(i));
            continue;
        }

        ASSERT_FALSE(result->is_null(i));
        VariantRowValue row_buffer;
        const VariantRowValue* row = variant_column->get_row_value(is_const ? 0 : i, &row_buffer);
        ASSERT_NE(nullptr, row);
        EXPECT_EQ(expected[i].value(), row->to_string());
    }
}

TEST_F(VectorizedCaseExprTest, whenArrayMapCase) {
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = false;

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_MAP, TYPE_ARRAY));

    auto array0 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    array0->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)12)});          // [NULL, 12]
    auto array_expr0 = MockExpr(TYPE_ARRAY_INT_DESC, std::move(array0));

    auto array1 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
    array1->append_datum(DatumArray{Datum((int32_t)11), Datum((int32_t)41)}); // [11,41]
    array1->append_datum(DatumArray{Datum(), Datum()});                       // [NULL, NULL]
    array1->append_datum(DatumArray{Datum(), Datum((int32_t)1)});             // [NULL, 1]
    auto array_expr1 = MockExpr(TYPE_ARRAY_INT_DESC, std::move(array1));

    TypeDescriptor type_map_int_int = map_type(TYPE_INT, TYPE_INT);
    expr->set_type(type_map_int_int);

    auto map_column_not_nullable = ColumnHelper::create_column(type_map_int_int, false);
    {
        DatumMap map1;
        map1[(int32_t)1] = (int32_t)44;
        map1[(int32_t)2] = (int32_t)55;
        map1[(int32_t)4] = (int32_t)66;
        map_column_not_nullable->append_datum(map1);

        DatumMap map2;
        map2[(int32_t)2] = (int32_t)77;
        map2[(int32_t)3] = (int32_t)88;
        map_column_not_nullable->append_datum(map2);

        // {} empty
        map_column_not_nullable->append_datum(DatumMap());
    }
    auto map_expr = MockExpr(type_map_int_int, map_column_not_nullable->clone());

    expr->_children.push_back(&array_expr0); // case
    expr->_children.push_back(&array_expr1); // when1
    expr->_children.push_back(&map_expr);    // then1
    expr->_children.push_back(&array_expr0); // when2
    expr->_children.push_back(&map_expr);    // then2

    {
        Chunk chunk;
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
        ASSERT_EQ(ptr->size(), 3);
        // [1,4] matches itself in the second WHEN. A NULL element makes v = w NULL, so [NULL, NULL] and [NULL, 12]
        // match no WHEN, not even the same value, as in CASE WHEN v = w.
        ASSERT_FALSE(ptr->is_null(0));
        ASSERT_TRUE(ptr->is_null(1));
        ASSERT_TRUE(ptr->is_null(2));
        const Column* data = ColumnHelper::get_data_column(ptr.get());
        ASSERT_TRUE(data->is_map());
        ASSERT_TRUE(data->equals(0, *map_column_not_nullable, 0));
    }
}

TEST_F(VectorizedCaseExprTest, complexCaseValueTypeFromChildTypeDesc) {
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = false;
    expr_node.__isset.case_expr = true;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);

    // child_type has no value for ARRAY: an FE that does not send child_type_desc leaves it INVALID_TYPE
    expr_node.child_type = TPrimitiveType::INVALID_TYPE;
    std::unique_ptr<Expr> legacy(VectorizedCaseExprFactory::from_thrift(expr_node));
    ASSERT_EQ(nullptr, legacy);

    expr_node.__set_child_type_desc(TYPE_ARRAY_INT_DESC.to_thrift());
    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node));
    ASSERT_NE(nullptr, expr);

    auto case_column = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    case_column->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)2)}); // [1,2]
    case_column->append_datum(DatumArray{Datum((int32_t)3)});                    // [3]
    case_column->append_datum(DatumArray{Datum((int32_t)1), Datum()});           // [1,NULL]
    case_column->append_nulls(1);                                                // NULL
    auto case_expr = MockExpr(TYPE_ARRAY_INT_DESC, std::move(case_column));

    auto when_column = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, false);
    for (int i = 0; i < 4; ++i) {
        when_column->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)2)}); // [1,2]
    }
    auto when_expr = MockExpr(TYPE_ARRAY_INT_DESC, std::move(when_column));
    auto when_self = MockExpr(TYPE_ARRAY_INT_DESC, case_expr.evaluate(nullptr, nullptr)->clone()); // the value itself

    const TypeDescriptor varchar_desc = TypeDescriptor::create_varchar_type(10);
    auto then_x_column = ColumnHelper::create_column(varchar_desc, false);
    auto then_self_column = ColumnHelper::create_column(varchar_desc, false);
    for (int i = 0; i < 4; ++i) {
        then_x_column->append_datum(Datum(Slice("x")));
        then_self_column->append_datum(Datum(Slice("self")));
    }
    auto then_x = MockExpr(varchar_desc, std::move(then_x_column));
    auto then_self = MockExpr(varchar_desc, std::move(then_self_column));

    expr->_children.push_back(&case_expr);
    expr->_children.push_back(&when_expr);
    expr->_children.push_back(&then_x);
    expr->_children.push_back(&when_self);
    expr->_children.push_back(&then_self);

    Chunk chunk;
    ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
    ASSERT_EQ(4, ptr->size());
    ASSERT_EQ("x", ptr->get(0).get_slice().to_string());
    ASSERT_EQ("self", ptr->get(1).get_slice().to_string());
    ASSERT_TRUE(ptr->is_null(2));
    ASSERT_TRUE(ptr->is_null(3));
}

// old tests also test _evaluate_complex()
TEST_F(VectorizedCaseExprTest, whenSliceCase) {
    expr_node.child_type = TPrimitiveType::VARCHAR;
    expr_node.type = gen_type_desc(TPrimitiveType::DATETIME);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = false;

    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        std::string v1("test1");
        std::string v2("test2");
        std::string v3("test3");

        Slice s1(v1);
        Slice s2(v2);
        Slice s3(v3);

        MockVectorizedExpr<TYPE_VARCHAR> case1(expr_node, 10, s1);
        MockVectorizedExpr<TYPE_VARCHAR> when2(expr_node, 10, s2);
        MockVectorizedExpr<TYPE_DATETIME> then2(expr_node, 10, TimestampValue::create(2000, 12, 2, 12, 12, 30));
        MockVectorizedExpr<TYPE_VARCHAR> when3(expr_node, 10, s1);
        MockVectorizedExpr<TYPE_DATETIME> then3(expr_node, 10, TimestampValue::create(2002, 12, 2, 12, 12, 30));

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            if (ptr->is_nullable()) {
                ptr = down_cast<const NullableColumn*>(ptr.get())->data_column();
            }
            ASSERT_TRUE(ptr->is_timestamp());

            auto v = ColumnHelper::cast_to_raw<TYPE_DATETIME>(ptr);
            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(TimestampValue::create(2002, 12, 2, 12, 12, 30), v->get_data()[j]);
            }
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenDecimalCase) {
    expr_node.child_type = TPrimitiveType::DECIMAL128;
    auto type_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 15, 4);
    expr_node.type = type_desc.to_thrift();
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = false;

    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        std::string case_v1("1234567890.1234");
        std::string case_v2("1234567890.1230");
        std::string then_v1("123456.9999");
        std::string then_v2("123456.8888");

        int128_t case_decimal1;
        int128_t case_decimal2;
        int64_t then_decimal1;
        int64_t then_decimal2;
        DecimalV3Cast::from_string<int128_t>(&case_decimal1, 33, 11, case_v1.c_str(), case_v1.size());
        DecimalV3Cast::from_string<int128_t>(&case_decimal2, 33, 11, case_v2.c_str(), case_v2.size());
        DecimalV3Cast::from_string<int64_t>(&then_decimal1, 15, 4, then_v1.c_str(), then_v1.size());
        DecimalV3Cast::from_string<int64_t>(&then_decimal2, 15, 4, then_v2.c_str(), then_v2.size());

        MockVectorizedExpr<TYPE_DECIMAL128> case_expr(expr_node, 10, case_decimal1);
        MockVectorizedExpr<TYPE_DECIMAL128> when2_expr(expr_node, 10, case_decimal2);
        MockVectorizedExpr<TYPE_DECIMAL64> then2_expr(expr_node, 10, then_decimal2);
        MockVectorizedExpr<TYPE_DECIMAL128> when1_expr(expr_node, 10, case_decimal1);
        MockVectorizedExpr<TYPE_DECIMAL64> then1_expr(expr_node, 10, then_decimal1);

        expr->_children.push_back(&case_expr);
        expr->_children.push_back(&when2_expr);
        expr->_children.push_back(&then2_expr);
        expr->_children.push_back(&when1_expr);
        expr->_children.push_back(&then1_expr);
        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            if (ptr->is_nullable()) {
                ptr = down_cast<const NullableColumn*>(ptr.get())->data_column();
            }
            ASSERT_TRUE(ptr->is_decimal());

            auto v = ColumnHelper::cast_to_raw<TYPE_DECIMAL64>(ptr);
            ASSERT_EQ(v->precision(), type_desc.precision);
            ASSERT_EQ(v->scale(), type_desc.scale);

            for (int i = 0; i < ptr->size(); ++i) {
                ASSERT_EQ(v->get_data()[i], then_decimal1);
            }
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenIntCaseAllNull) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = false;
    expr_node.is_nullable = true;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> case1(expr_node, 10, 1);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when2(expr_node, 10, 2);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when3(expr_node, 10, 1);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);

        when2.only_null = true;
        when3.only_null = true;

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_nullable());
                        if (ptr->is_constant()) {
                            ASSERT_TRUE(ptr->only_null());
                        } else {
                            for (int j = 0; j < ptr->size(); ++j) {
                                ASSERT_TRUE(ptr->is_null(j));
                            }
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenNullIntCaseAllNull) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = false;
    expr_node.is_nullable = true;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> case1(expr_node, 10, 2);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when2(expr_node, 10, 2);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when3(expr_node, 10, 1);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);

        case1.only_null = true;
        when3.only_null = true;

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_nullable());
                        if (ptr->is_constant()) {
                            ASSERT_TRUE(ptr->only_null());
                        } else {
                            for (int j = 0; j < ptr->size(); ++j) {
                                ASSERT_TRUE(ptr->is_null(j));
                            }
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenTimestampCaseElse) {
    expr_node.child_type = TPrimitiveType::DATETIME;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;

    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        MockVectorizedExpr<TYPE_DATETIME> case1(expr_node, 10, TimestampValue::create(2000, 12, 2, 12, 12, 30));
        MockVectorizedExpr<TYPE_DATETIME> when2(expr_node, 10, TimestampValue::create(2001, 12, 2, 12, 12, 30));
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 1);
        MockVectorizedExpr<TYPE_DATETIME> when3(expr_node, 10, TimestampValue::create(2002, 12, 2, 12, 12, 30));
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 2);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 3);

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ASSERT_TRUE(ptr->is_numeric());

            auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
            for (int j = 0; j < ptr->size(); ++j) {
                ASSERT_EQ(3, v->get_data()[j]);
            }
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenNullIntCaseElse) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::VARCHAR);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;

    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        std::string v1("test1");
        std::string v2("test2");
        std::string v3("test3");

        Slice s1(v1);
        Slice s2(v2);
        Slice s3(v3);

        MockNullVectorizedExpr<TYPE_INT> case1(expr_node, 10, 1);
        MockVectorizedExpr<TYPE_INT> when2(expr_node, 10, 2);
        MockVectorizedExpr<TYPE_VARCHAR> then2(expr_node, 10, s1);
        MockVectorizedExpr<TYPE_INT> when3(expr_node, 10, 1);
        MockVectorizedExpr<TYPE_VARCHAR> then3(expr_node, 10, s2);
        MockVectorizedExpr<TYPE_VARCHAR> else1(expr_node, 10, s3);

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ASSERT_TRUE(ptr->is_binary());

            auto v = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(ptr);
            for (int j = 0; j < ptr->size(); ++j) {
                if (j % 2) {
                    ASSERT_FALSE(ptr->is_null(j));
                    ASSERT_EQ(s3, v->get_slice(j));
                } else {
                    ASSERT_FALSE(ptr->is_null(j));
                    ASSERT_EQ(s2, v->get_slice(j));
                }
            }
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenIntCaseNullElse) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.is_nullable = false;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    //exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> case1(expr_node, 10, 1);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when2(expr_node, 10, 2);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when3(expr_node, 10, 1);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 30);

        //when2.only_null = true;

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            if (j % 2) {
                                ASSERT_EQ(30, v->get_data()[j]);
                            } else {
                                ASSERT_EQ(20, v->get_data()[j]);
                            }
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenIntNullableCaseNullElse) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.is_nullable = false;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> case1(expr_node, 10, 1);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when2(expr_node, 10, 2);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when3(expr_node, 10, 1);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 30);

        when2.only_null = true;

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            if (j % 2) {
                                ASSERT_EQ(30, v->get_data()[j]);
                            } else {
                                ASSERT_EQ(20, v->get_data()[j]);
                            }
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, WhenNoCaseIntNullElse) {
    {
        // No CASE No ELSE
        VectorizedCaseExprTestBuilder<TYPE_INT> builder(false, false);
        builder.add_when<MockVectorizedExpr>(10, uint8_t(true));
        builder.add_then<MockVectorizedExpr>(10, 10);
        std::unique_ptr<Expr> expr(builder.build());

        Chunk chunk;
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
        ASSERT_TRUE(ptr->is_numeric() && !ptr->is_nullable());
    }
    {
        // No CASE Has ELSE
        VectorizedCaseExprTestBuilder<TYPE_INT> builder(true, false);
        builder.add_when<MockVectorizedExpr>(10, uint8_t(false));
        builder.add_then<MockVectorizedExpr>(10, 10);
        builder.add_then<MockNullVectorizedExpr>(10, 40);

        std::unique_ptr<Expr> expr(builder.build());
        Chunk chunk;
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);

        ColumnViewer<TYPE_INT> viewer(ptr);

        for (int j = 0; j < ptr->size(); ++j) {
            ASSERT_TRUE(!viewer.is_null(j));
            ASSERT_EQ(40, viewer.value(j));
        }
    }
    {
        // No CASE Has always NULL ELSE
        VectorizedCaseExprTestBuilder<TYPE_INT> builder(true, false);
        builder.add_when<MockVectorizedExpr>(10, uint8_t(false));
        builder.add_then<MockVectorizedExpr>(10, 10);
        builder.add_then<MockNullVectorizedExpr>(10, 0, true); // only_null

        std::unique_ptr<Expr> expr(builder.build());
        Chunk chunk;
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);

        ColumnViewer<TYPE_INT> viewer(ptr);
        for (int j = 0; j < ptr->size(); ++j) {
            ASSERT_TRUE(viewer.is_null(j));
        }
    }
}

// An expression may return a const column of size 1 for a chunk of N rows (ExprContext::evaluate resizes it only
// when it is the evaluated root). CASE must not take its result size from such a WHEN (RB-1379).
TEST_F(VectorizedCaseExprTest, caseWithSizeOneConstWhen) {
    TExprNode node;
    node.node_type = TExprNodeType::CASE_EXPR;
    node.child_type = TPrimitiveType::INT;
    node.__isset.child_type = true;
    node.type = gen_type_desc(TPrimitiveType::INT);
    node.case_expr.has_case_expr = true;
    node.case_expr.has_else_expr = false;
    node.__isset.case_expr = true;
    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(node));

    TypeDescriptor int_type(TYPE_INT);
    auto case_column = Int32Column::create();
    auto then_column = Int32Column::create();
    for (int32_t v : {7, 8, 7, 9}) {
        case_column->append(v);
        then_column->append(v * 10);
    }
    auto when_data = Int32Column::create();
    when_data->append(7);
    MockExpr case_expr(int_type, std::move(case_column));
    MockExpr when_expr(int_type, ConstColumn::create(std::move(when_data), 1));
    MockExpr then_expr(int_type, std::move(then_column));
    expr->add_child(&case_expr);
    expr->add_child(&when_expr);
    expr->add_child(&then_expr);

    Chunk chunk;
    auto slot_column = Int32Column::create();
    slot_column->resize(4);
    chunk.append_column(std::move(slot_column), 0);

    ColumnPtr result = expr->evaluate(nullptr, &chunk);
    ASSERT_EQ(4, result->size());
    ColumnViewer<TYPE_INT> viewer(result);
    ASSERT_FALSE(viewer.is_null(0));
    ASSERT_EQ(70, viewer.value(0));
    ASSERT_TRUE(viewer.is_null(1));
    ASSERT_FALSE(viewer.is_null(2));
    ASSERT_EQ(70, viewer.value(2));
    ASSERT_TRUE(viewer.is_null(3));

    // A chunk without columns reports 0 rows; the row count then comes from the non-const inputs.
    Chunk no_columns;
    result = expr->evaluate(nullptr, &no_columns);
    ASSERT_EQ(4, result->size());
    expr->_children.clear();
}

TEST_F(VectorizedCaseExprTest, whenConstantAndElseVariable) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.is_nullable = false;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        MockConstVectorizedExpr<TYPE_INT> case1(expr_node, 1);
        MockConstVectorizedExpr<TYPE_INT> when2(expr_node, 2);
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 20);

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&else1);

        {
            ColumnPtr ptr = expr->evaluate(nullptr, nullptr);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            ASSERT_EQ(20, v->get_data()[j]);
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenNullAndElseVariable) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.is_nullable = false;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> case1(expr_node, 10, 2);
        expr_node.is_nullable = false;
        MockConstVectorizedExpr<TYPE_INT> when2(expr_node, 2);
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 20);

        case1.only_null = true;
        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            ASSERT_EQ(20, v->get_data()[j]);
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenIntCaseAllNullElse) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.is_nullable = false;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        MockVectorizedExpr<TYPE_INT> case1(expr_node, 10, 1);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when2(expr_node, 10, 2);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_INT> when3(expr_node, 10, 1);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 30);

        when2.only_null = true;
        when3.only_null = true;

        expr->_children.push_back(&case1);
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            ASSERT_EQ(30, v->get_data()[j]);
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, NoCaseReturnInt) {
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = false;
    expr_node.is_nullable = false;
    expr_node.num_children = 4;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_INT, TYPE_BOOLEAN));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        expr_node.is_nullable = false;
        expr_node.num_children = 1;
        MockVectorizedExpr<TYPE_BOOLEAN> when2(expr_node, 10, false);
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        MockVectorizedExpr<TYPE_BOOLEAN> when3(expr_node, 10, true);
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);

        expr->_children.clear();
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            ASSERT_EQ(20, v->get_data()[j]);
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, NoCaseAllNull) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = false;
    expr_node.is_nullable = true;

    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.is_nullable = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        MockNullVectorizedExpr<TYPE_BOOLEAN> when2(expr_node, 10, true);
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_BOOLEAN> when3(expr_node, 10, false);
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        expr_node.is_nullable = false;
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);

        when2.only_null = true;
        when3.only_null = true;
        expr->_children.clear();
        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        if (ptr->is_nullable() && !ptr->is_constant()) {
                            for (int j = 0; j < ptr->size(); ++j) {
                                ASSERT_TRUE(ptr->is_null(j));
                            }
                        } else {
                            ASSERT_TRUE(ptr->only_null());
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, NoCaseWhenNullReturnIntElse) {
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = gen_type_desc(TPrimitiveType::INT);
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = true;
    expr_node.is_nullable = false;
    std::vector<std::unique_ptr<Expr>> exprs;
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node));
    exprs.emplace_back(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_ARRAY));

    for (auto& expr : exprs) {
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        expr_node.is_nullable = true;
        MockNullVectorizedExpr<TYPE_BOOLEAN> when2(expr_node, 10, true);
        expr_node.is_nullable = false;
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        MockVectorizedExpr<TYPE_INT> then2(expr_node, 10, 10);
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
        MockVectorizedExpr<TYPE_BOOLEAN> when3(expr_node, 10, false);
        expr_node.type = gen_type_desc(TPrimitiveType::INT);
        MockVectorizedExpr<TYPE_INT> then3(expr_node, 10, 20);
        MockVectorizedExpr<TYPE_INT> else1(expr_node, 10, 30);

        expr->_children.push_back(&when2);
        expr->_children.push_back(&then2);
        expr->_children.push_back(&when3);
        expr->_children.push_back(&then3);
        expr->_children.push_back(&else1);

        {
            Chunk chunk;
            ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
            ExprsTestHelper::verify_with_jit(
                    ptr, expr.get(), &runtime_state,
                    [](ColumnPtr const& ptr) {
                        ASSERT_TRUE(ptr->is_numeric());
                        auto v = ColumnHelper::cast_to_raw<TYPE_INT>(ptr);
                        for (int j = 0; j < ptr->size(); ++j) {
                            if (j % 2) {
                                ASSERT_EQ(30, v->get_data()[j]);
                            } else {
                                ASSERT_EQ(10, v->get_data()[j]);
                            }
                        }
                    },
                    ExprsTestHelper::should_verify_with_jit(expr.get(), &runtime_state));
        }
    }
}

TEST_F(VectorizedCaseExprTest, NoCaseWhenFalseReturnElse) {
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = false;
    expr_node.type = TYPE_ARRAY_INT_DESC.to_thrift();
    expr_node.is_nullable = true;

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_BOOLEAN));

    auto array0 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    array0->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)12)});          // [NULL, 12]
    auto array_expr0 = MockExpr(TYPE_ARRAY_INT_DESC, array0);

    auto bo = BooleanColumn::create();
    bo->append_datum(Datum(true));  // [true]
    bo->append_datum(Datum(false)); // [false]
    bo->append_datum(Datum(false)); // [false]
    auto when0 = MockExpr(TYPE_BOOLEAN_DESC, bo);

    expr->_children.push_back(&when0);       // when1
    expr->_children.push_back(&array_expr0); // then1

    {
        Chunk chunk;
        chunk.append_column(array0, 1);
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
        ASSERT_EQ(ptr->size(), 3);
    }
}

TEST_F(VectorizedCaseExprTest, NoCaseWhenNullReturnElse) {
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = false;
    expr_node.type = TYPE_ARRAY_INT_DESC.to_thrift();
    expr_node.is_nullable = true;

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_ARRAY, TYPE_BOOLEAN));

    auto array0 = ColumnHelper::create_column(TYPE_ARRAY_INT_DESC, true);
    array0->append_datum(DatumArray{Datum((int32_t)1), Datum((int32_t)4)}); // [1,4]
    array0->append_datum(DatumArray{Datum(), Datum()});                     // [NULL, NULL]
    array0->append_datum(DatumArray{Datum(), Datum((int32_t)12)});          // [NULL, 12]
    auto array_expr0 = MockExpr(TYPE_ARRAY_INT_DESC, array0);

    auto when0 = MockNullVectorizedExpr<TYPE_BOOLEAN>(expr_node, 3, false, true);

    expr->_children.push_back(&when0);       // when1
    expr->_children.push_back(&array_expr0); // then1

    {
        Chunk chunk;
        chunk.append_column(array0, 1);
        ColumnPtr ptr = expr->evaluate(nullptr, &chunk);
        ASSERT_EQ(ptr->size(), 3);
        for (int j = 0; j < ptr->size(); ++j) {
            ASSERT_TRUE(ptr->is_null(j));
        }
    }
}

TEST_F(VectorizedCaseExprTest, searchedCaseReturnsVariant) {
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = true;
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.type = TypeDescriptor(TYPE_VARIANT).to_thrift();
    expr_node.is_nullable = true;

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_VARIANT, TYPE_BOOLEAN));
    ASSERT_NE(nullptr, expr);

    auto when1_column = BooleanColumn::create();
    when1_column->append(1);
    when1_column->append(0);
    when1_column->append(0);
    when1_column->append(0);
    MockExpr when1(TYPE_BOOLEAN_DESC, when1_column);

    auto when2_column = BooleanColumn::create();
    when2_column->append(0);
    when2_column->append(1);
    when2_column->append(0);
    when2_column->append(0);
    MockExpr when2(TYPE_BOOLEAN_DESC, when2_column);

    MockExpr then1(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"10", "11", "12", "13"}));

    auto then2_data = create_case_variant_column({"20", "21", "22", "23"});
    auto then2_nulls = NullColumn::create();
    then2_nulls->append(0);
    then2_nulls->append(1);
    then2_nulls->append(0);
    then2_nulls->append(0);
    MockExpr then2(TypeDescriptor(TYPE_VARIANT), NullableColumn::create(std::move(then2_data), std::move(then2_nulls)));

    MockExpr else_expr(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"30", "31", "32", "33"}));

    expr->_children.push_back(&when1);
    expr->_children.push_back(&then1);
    expr->_children.push_back(&when2);
    expr->_children.push_back(&then2);
    expr->_children.push_back(&else_expr);

    Chunk chunk;
    ColumnPtr result = expr->evaluate(nullptr, &chunk);
    assert_case_variant_result(result, {"10", std::nullopt, "32", "33"});

    // Also cover the implicit SQL NULL branch when searched CASE has no ELSE.
    expr_node.case_expr.has_else_expr = false;
    std::unique_ptr<Expr> no_else_expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_VARIANT, TYPE_BOOLEAN));
    ASSERT_NE(nullptr, no_else_expr);

    auto dynamic_when_column = BooleanColumn::create();
    dynamic_when_column->append(0);
    dynamic_when_column->append(1);
    dynamic_when_column->append(0);
    MockExpr dynamic_when(TYPE_BOOLEAN_DESC, dynamic_when_column);
    MockExpr dynamic_then(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"40", "41", "42"}));
    no_else_expr->_children.push_back(&dynamic_when);
    no_else_expr->_children.push_back(&dynamic_then);

    Chunk no_else_chunk;
    no_else_chunk.append_column(dynamic_when_column, 0);
    ColumnPtr no_else_result = no_else_expr->evaluate(nullptr, &no_else_chunk);
    assert_case_variant_result(no_else_result, {std::nullopt, "41", std::nullopt});
}

TEST_F(VectorizedCaseExprTest, simpleCaseReturnsVariant) {
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.child_type = TPrimitiveType::INT;
    expr_node.type = TypeDescriptor(TYPE_VARIANT).to_thrift();

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_VARIANT, TYPE_INT));
    ASSERT_NE(nullptr, expr);

    auto case_column = ColumnTestHelper::build_column<int32_t>({1, 2, 3, 4});
    MockExpr case_expr(TYPE_INT_DESC, case_column);

    auto when1_column = Int32Column::create();
    auto when2_column = Int32Column::create();
    for (size_t i = 0; i < case_column->size(); ++i) {
        when1_column->append(1);
        when2_column->append(2);
    }
    MockExpr when1(TYPE_INT_DESC, when1_column);
    MockExpr when2(TYPE_INT_DESC, when2_column);

    MockExpr then1(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"100", "101", "102", "103"}));
    MockExpr then2(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"200", "201", "202", "203"}));
    MockExpr else_expr(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"300", "301", "302", "303"}));

    expr->_children.push_back(&case_expr);
    expr->_children.push_back(&when1);
    expr->_children.push_back(&then1);
    expr->_children.push_back(&when2);
    expr->_children.push_back(&then2);
    expr->_children.push_back(&else_expr);

    Chunk chunk;
    ColumnPtr result = expr->evaluate(nullptr, &chunk);
    assert_case_variant_result(result, {"100", "201", "302", "303"});
}

// `CASE v WHEN v1 THEN ... END` over VARIANT: the WHEN comparison itself runs on VariantColumn, so the
// factory must dispatch WhenType == TYPE_VARIANT. The columns here are shredded, which is the case that
// ColumnViewer<TYPE_VARIANT> cannot serve -- the rows live outside ObjectColumn::_pool, so the equality
// has to go through VariantColumn::equals on the row-wise path.
TEST_F(VectorizedCaseExprTest, simpleCaseWithVariantWhenType) {
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.child_type = TPrimitiveType::VARIANT;
    expr_node.type = TypeDescriptor(TYPE_VARIANT).to_thrift();

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_VARIANT, TYPE_VARIANT));
    ASSERT_NE(nullptr, expr);

    MockExpr case_expr(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"1", "2", "3", "4"}));
    MockExpr when1(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"1", "1", "1", "1"}));
    MockExpr when2(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"2", "2", "2", "2"}));

    MockExpr then1(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"100", "101", "102", "103"}));
    MockExpr then2(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"200", "201", "202", "203"}));
    MockExpr else_expr(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"300", "301", "302", "303"}));

    expr->_children.push_back(&case_expr);
    expr->_children.push_back(&when1);
    expr->_children.push_back(&then1);
    expr->_children.push_back(&when2);
    expr->_children.push_back(&then2);
    expr->_children.push_back(&else_expr);

    Chunk chunk;
    ColumnPtr result = expr->evaluate(nullptr, &chunk);
    // row0 == when1, row1 == when2, rows 2/3 match neither.
    assert_case_variant_result(result, {"100", "201", "302", "303"});
}

// Same dispatch, but with a flat result type: the WHEN side forces the row-wise branch while the result
// column is a plain Int32Column, so the branch must build the result through Column::append() too.
TEST_F(VectorizedCaseExprTest, simpleCaseWithVariantWhenTypeAndIntResult) {
    expr_node.case_expr.has_case_expr = true;
    expr_node.case_expr.has_else_expr = true;
    expr_node.child_type = TPrimitiveType::VARIANT;
    expr_node.type = TYPE_INT_DESC.to_thrift();

    std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_INT, TYPE_VARIANT));
    ASSERT_NE(nullptr, expr);

    MockExpr case_expr(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"1", "2", "3", "4"}));
    MockExpr when1(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"1", "1", "1", "1"}));
    MockExpr when2(TypeDescriptor(TYPE_VARIANT), create_case_variant_column({"2", "2", "2", "2"}));

    auto make_int_column = [](const std::vector<int32_t>& values) {
        auto column = Int32Column::create();
        for (int32_t v : values) {
            column->append(v);
        }
        return column;
    };
    MockExpr then1(TYPE_INT_DESC, make_int_column({100, 101, 102, 103}));
    MockExpr then2(TYPE_INT_DESC, make_int_column({200, 201, 202, 203}));
    MockExpr else_expr(TYPE_INT_DESC, make_int_column({300, 301, 302, 303}));

    expr->_children.push_back(&case_expr);
    expr->_children.push_back(&when1);
    expr->_children.push_back(&then1);
    expr->_children.push_back(&when2);
    expr->_children.push_back(&then2);
    expr->_children.push_back(&else_expr);

    Chunk chunk;
    ColumnPtr result = expr->evaluate(nullptr, &chunk);
    ASSERT_EQ(4, result->size());
    auto viewer = ColumnViewer<TYPE_INT>(result);
    EXPECT_EQ(100, viewer.value(0));
    EXPECT_EQ(201, viewer.value(1));
    EXPECT_EQ(302, viewer.value(2));
    EXPECT_EQ(303, viewer.value(3));
}

// The selective-evaluation path (config::case_when_selective_eval_ratio > 0) must produce exactly the
// same column as evaluating every THEN over the whole chunk. WHEN/THEN read real slots so the branch
// actually takes the gather/scatter path instead of falling back.
TEST_F(VectorizedCaseExprTest, selectiveEvaluationMatchesFullEvaluation) {
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.case_expr.has_case_expr = false;

    const TypeDescriptor type_map_int_int = map_type(TYPE_INT, TYPE_INT);
    constexpr size_t kNumRows = 12;

    // when0 owns rows 0..2, when1 is true on 2..4 but only owns 3 and 4 (row 2 goes to when0),
    // row 5 is null in both, the rest fall through to ELSE.
    auto make_when = [](const std::vector<std::optional<bool>>& values) {
        auto column = ColumnHelper::create_column(TYPE_BOOLEAN_DESC, true);
        for (const auto& v : values) {
            if (v.has_value()) {
                column->append_datum(Datum(static_cast<uint8_t>(*v ? 1 : 0)));
            } else {
                column->append_nulls(1);
            }
        }
        return column;
    };
    auto when0 = make_when({true, true, true, false, false, std::nullopt, false, false, false, false, false, false});
    auto when1 = make_when({false, false, true, true, true, std::nullopt, false, false, false, false, false, false});

    auto make_maps = [&](int32_t base) {
        auto column = ColumnHelper::create_column(type_map_int_int, true);
        for (size_t i = 0; i < kNumRows; ++i) {
            if (i % 5 == 4) {
                column->append_nulls(1);
                continue;
            }
            DatumMap map;
            map[static_cast<int32_t>(base + i)] = static_cast<int32_t>(base * 10 + i);
            map[static_cast<int32_t>(base + i + 1)] = static_cast<int32_t>(base * 10 + i + 1);
            column->append_datum(map);
        }
        return column;
    };

    Chunk chunk;
    chunk.append_column(std::move(when0), 0);
    chunk.append_column(std::move(when1), 1);
    chunk.append_column(make_maps(100), 2);
    chunk.append_column(make_maps(200), 3);
    chunk.append_column(make_maps(300), 4);

    ObjectPool pool;
    auto evaluate = [&](bool has_else) {
        expr_node.case_expr.has_else_expr = has_else;
        Expr* expr = pool.add(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_MAP, TYPE_BOOLEAN));
        expr->set_type(type_map_int_int);
        expr->add_child(pool.add(new ColumnRef(TYPE_BOOLEAN_DESC, 0)));
        expr->add_child(pool.add(new ColumnRef(type_map_int_int, 2)));
        expr->add_child(pool.add(new ColumnRef(TYPE_BOOLEAN_DESC, 1)));
        expr->add_child(pool.add(new ColumnRef(type_map_int_int, 3)));
        if (has_else) {
            expr->add_child(pool.add(new ColumnRef(type_map_int_int, 4)));
        }
        return expr->evaluate(nullptr, &chunk);
    };

    const int32_t saved_ratio = config::case_when_selective_eval_ratio;
    DeferOp restore([&]() { config::case_when_selective_eval_ratio = saved_ratio; });

    for (bool has_else : {true, false}) {
        SCOPED_TRACE(has_else ? "with else" : "without else");
        config::case_when_selective_eval_ratio = 0; // selective evaluation off
        ColumnPtr expected = evaluate(has_else);
        ASSERT_EQ(kNumRows, expected->size());

        // ratio 1 compacts every branch that does not own the whole chunk, 2 is the shipped default.
        for (int32_t ratio : {1, 2}) {
            SCOPED_TRACE(ratio);
            config::case_when_selective_eval_ratio = ratio;
            ColumnPtr actual = evaluate(has_else);
            ASSERT_EQ(expected->size(), actual->size());
            for (size_t i = 0; i < kNumRows; ++i) {
                SCOPED_TRACE(i);
                EXPECT_EQ(expected->is_null(i), actual->is_null(i));
                if (!expected->is_null(i)) {
                    EXPECT_TRUE(expected->equals(i, *actual, i));
                }
            }
        }
    }
}

// A const WHEN column cannot be walked row-wise, so it claims every row still unclaimed. That path has
// to keep `remaining` exact, otherwise the per-branch cursors of the compacted branches drift.
TEST_F(VectorizedCaseExprTest, selectiveEvaluationWithConstWhen) {
    expr_node.child_type = TPrimitiveType::BOOLEAN;
    expr_node.case_expr.has_case_expr = false;
    expr_node.case_expr.has_else_expr = false;

    const TypeDescriptor type_map_int_int = map_type(TYPE_INT, TYPE_INT);
    constexpr size_t kNumRows = 12;

    auto when0 = ColumnHelper::create_column(TYPE_BOOLEAN_DESC, true);
    for (size_t i = 0; i < kNumRows; ++i) {
        when0->append_datum(Datum(static_cast<uint8_t>(i < 3 ? 1 : 0)));
    }
    auto make_maps = [&](int32_t base) {
        auto column = ColumnHelper::create_column(type_map_int_int, true);
        for (size_t i = 0; i < kNumRows; ++i) {
            DatumMap map;
            map[static_cast<int32_t>(base + i)] = static_cast<int32_t>(base * 10 + i);
            column->append_datum(map);
        }
        return column;
    };

    Chunk chunk;
    chunk.append_column(std::move(when0), 0);
    chunk.append_column(make_maps(100), 2);
    chunk.append_column(make_maps(200), 3);

    ObjectPool pool;
    TExprNode bool_node = expr_node;
    bool_node.node_type = TExprNodeType::BOOL_LITERAL;
    bool_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    auto evaluate = [&]() {
        Expr* expr = pool.add(VectorizedCaseExprFactory::from_thrift(expr_node, TYPE_MAP, TYPE_BOOLEAN));
        expr->set_type(type_map_int_int);
        // branch 0 owns rows 0..2 and is sparse enough to be compacted; branch 1's const-true WHEN then
        // has to claim exactly rows 3..11.
        expr->add_child(pool.add(new ColumnRef(TYPE_BOOLEAN_DESC, 0)));
        expr->add_child(pool.add(new ColumnRef(type_map_int_int, 2)));
        expr->add_child(pool.add(new MockConstVectorizedExpr<TYPE_BOOLEAN>(bool_node, 1)));
        expr->add_child(pool.add(new ColumnRef(type_map_int_int, 3)));
        return expr->evaluate(nullptr, &chunk);
    };

    const int32_t saved_ratio = config::case_when_selective_eval_ratio;
    DeferOp restore([&]() { config::case_when_selective_eval_ratio = saved_ratio; });

    config::case_when_selective_eval_ratio = 0; // selective evaluation off
    ColumnPtr expected = evaluate();
    ASSERT_EQ(kNumRows, expected->size());

    for (int32_t ratio : {1, 2}) {
        SCOPED_TRACE(ratio);
        config::case_when_selective_eval_ratio = ratio;
        ColumnPtr actual = evaluate();
        ASSERT_EQ(expected->size(), actual->size());
        for (size_t i = 0; i < kNumRows; ++i) {
            SCOPED_TRACE(i);
            EXPECT_EQ(expected->is_null(i), actual->is_null(i));
            if (!expected->is_null(i)) {
                EXPECT_TRUE(expected->equals(i, *actual, i));
            }
        }
    }
}

template <LogicalType LT>
static void run_date_or_datetime_case_when_test() {
    using CppType = RunTimeCppType<LT>;
    using ColumnType = RunTimeColumnType<LT>;

    constexpr size_t kNumRows = 65; // Crosses two 32-row AVX2 batches + 1-row scalar tail
    auto make_val = [](size_t seed) -> CppType {
        if constexpr (LT == TYPE_DATE) {
            return DateValue{static_cast<int32_t>(DateValue::MIN_DATE_VALUE._julian + seed)};
        } else {
            return TimestampValue{static_cast<int64_t>(TimestampValue::MIN_TIMESTAMP_VALUE._timestamp + seed * 1000)};
        }
    };

    const int32_t saved_ratio = config::case_when_selective_eval_ratio;
    DeferOp restore([&]() { config::case_when_selective_eval_ratio = saved_ratio; });
    config::case_when_selective_eval_ratio = 0;

    // Test SIMD arities (2, 4, 8 <= max_simd_case_when_size) and scalar fallback arity (9 > max_simd_case_when_size).
    for (int arity : {2, 4, 8, 9}) {
        SCOPED_TRACE(arity);
        // Mode 0: all variable non-null columns
        // Mode 1: mixed variable/ConstColumn THEN + ConstColumn ELSE
        // Mode 2: nullable THEN0 with has_null() == true (exercises nullable fallback path)
        // Mode 3: non-canonical boolean WHEN bytes (0x80 and 0xff in raw BooleanColumn buffer via MockExpr)
        // Mode 4: ConstColumn WHEN on last branch (verifies SIMD path unpacks ConstColumn vs scalar fallback)
        // Mode 5: NullableColumn WHEN with has_null() == false and non-canonical truthy bytes (0x02, 0x80, 0xff)
        for (int mode : {0, 1, 2, 3, 4, 5}) {
            SCOPED_TRACE(mode);
            TExprNode node;
            node.opcode = TExprOpcode::ADD;
            node.child_type = TPrimitiveType::BOOLEAN;
            node.node_type = TExprNodeType::CASE_EXPR;
            node.num_children = 2 * arity + 1;
            node.__isset.opcode = true;
            node.__isset.child_type = true;
            node.type = gen_type_desc(to_thrift(LT));
            node.case_expr.has_case_expr = false;
            node.case_expr.has_else_expr = true;

            ObjectPool pool;
            Expr* expr = pool.add(VectorizedCaseExprFactory::from_thrift(node, LT, TYPE_BOOLEAN));
            expr->set_type(TypeDescriptor(LT));

            BooleanColumn::MutablePtr const_when_data;
            const uint8_t non_canonical_truthy[3] = {0x02, 0x80, 0xff};
            for (int b = 0; b < arity; ++b) {
                ColumnPtr when_col;
                if (mode == 4 && b == arity - 1) {
                    const_when_data = BooleanColumn::create();
                    const_when_data->append(1);
                    when_col = ConstColumn::create(const_when_data, kNumRows);
                } else {
                    auto raw_when = BooleanColumn::create();
                    auto& when_bytes = raw_when->get_data();
                    when_bytes.resize(kNumRows);
                    for (size_t i = 0; i < kNumRows; ++i) {
                        const int winner = static_cast<int>(i % (arity + 1));
                        const bool hit = (winner == b) || ((mode == 3 || mode == 5) && winner == b - 1);
                        if (!hit) {
                            when_bytes[i] = 0;
                        } else if (mode == 3) {
                            when_bytes[i] = ((i + b) & 1) ? 0x80 : 0xff;
                        } else if (mode == 5) {
                            when_bytes[i] = non_canonical_truthy[(i + b) % 3];
                        } else {
                            when_bytes[i] = 1;
                        }
                    }
                    if (mode == 5) {
                        auto null_map = NullColumn::create(kNumRows, 0);
                        when_col = NullableColumn::create(std::move(raw_when), std::move(null_map));
                    } else {
                        when_col = std::move(raw_when);
                    }
                }
                expr->add_child(pool.add(new MockExpr(TypeDescriptor(TYPE_BOOLEAN), std::move(when_col))));

                ColumnPtr then_col;
                if (mode == 1 && (b % 2 == 1)) {
                    auto c_then = ColumnType::create();
                    c_then->append(make_val(700 + b));
                    then_col = ConstColumn::create(std::move(c_then), kNumRows);
                } else {
                    auto v_then = ColumnType::create();
                    for (size_t i = 0; i < kNumRows; ++i) {
                        v_then->append(make_val(static_cast<size_t>(b + 1) * 100 + i));
                    }
                    if (mode == 2 && b == 0) {
                        auto null_map = NullColumn::create(kNumRows, 0);
                        null_map->get_data()[0] = 1;
                        then_col = NullableColumn::create(std::move(v_then), std::move(null_map));
                    } else {
                        then_col = std::move(v_then);
                    }
                }
                expr->add_child(pool.add(new MockExpr(TypeDescriptor(LT), std::move(then_col))));
            }

            ColumnPtr else_col;
            const CppType const_else_val = make_val(888);
            if (mode == 1) {
                auto c_else = ColumnType::create();
                c_else->append(const_else_val);
                else_col = ConstColumn::create(std::move(c_else), kNumRows);
            } else {
                auto v_else = ColumnType::create();
                for (size_t i = 0; i < kNumRows; ++i) {
                    v_else->append(make_val(900 + i));
                }
                else_col = std::move(v_else);
            }
            expr->add_child(pool.add(new MockExpr(TypeDescriptor(LT), std::move(else_col))));

            Chunk chunk;
            auto dummy_col = BooleanColumn::create(kNumRows, 0);
            chunk.append_column(std::move(dummy_col), 0);

            ColumnPtr res = expr->evaluate(nullptr, &chunk);
            ASSERT_EQ(kNumRows, res->size());

            if (mode == 4) {
                // evaluate_no_case only enables SIMD_muti_selector for DATE/DATETIME under __AVX2__.
                // When active with arity <= max_simd_case_when_size (8), ConstColumn WHEN inputs are
                // unpacked in place to kNumRows; non-AVX2 builds and arity > 8 keep size 1.
#if defined(__AVX2__)
                const size_t expected_const_when_size = (arity <= 8) ? kNumRows : size_t{1};
#else
                const size_t expected_const_when_size = size_t{1};
#endif
                ASSERT_EQ(expected_const_when_size, const_when_data->size());
            }

            ColumnViewer<LT> viewer(res);
            for (size_t i = 0; i < kNumRows; ++i) {
                if (mode == 2 && i == 0) {
                    ASSERT_TRUE(viewer.is_null(i));
                    continue;
                }
                ASSERT_FALSE(viewer.is_null(i));
                const int winner = static_cast<int>(i % (arity + 1));
                CppType expected_val;
                if (winner < arity) {
                    expected_val = (mode == 1 && (winner % 2 == 1))
                                           ? make_val(700 + winner)
                                           : make_val(static_cast<size_t>(winner + 1) * 100 + i);
                } else if (mode == 4) {
                    expected_val = make_val(static_cast<size_t>(arity) * 100 + i);
                } else {
                    expected_val = (mode == 1) ? const_else_val : make_val(900 + i);
                }
                ASSERT_EQ(expected_val, viewer.value(i)) << "row=" << i;
            }
        }
    }
}

TEST_F(VectorizedCaseExprTest, whenNoCaseDateTimeAndDateSimdAndFallback) {
    run_date_or_datetime_case_when_test<TYPE_DATETIME>();
    run_date_or_datetime_case_when_test<TYPE_DATE>();
}

template <LogicalType Type>
static void verify_simd_multi_selector_non_canonical_truthy_bytes() {
    using CppType = RunTimeCppType<Type>;
    using ColumnType = RunTimeColumnType<Type>;

    TExprNode node;
    node.opcode = TExprOpcode::ADD;
    node.child_type = TPrimitiveType::BOOLEAN;
    node.node_type = TExprNodeType::CASE_EXPR;
    node.num_children = 5;
    node.__isset.opcode = true;
    node.__isset.child_type = true;
    node.case_expr.has_case_expr = false;
    node.case_expr.has_else_expr = true;
    node.is_nullable = false;
    node.type = gen_type_desc(to_thrift(Type));

    constexpr uint8_t kTruthyBytes[] = {0x02, 0x80, 0x81, 0xff};
    const TypeDescriptor result_type(Type);

    for (int n : {33, 64, 65}) {
        // nullable_when = false: raw non-nullable BooleanColumn WHEN branches.
        // nullable_when = true: NullableColumn with all-zero null bitmap (has_null() == false),
        // exercising ColumnHelper::merge_nullable_filter skipping the loop when !has_null().
        for (bool nullable_when : {false, true}) {
            for (int const_mode : {0, 1}) {
                SCOPED_TRACE(testing::Message() << "type=" << Type << " n=" << n << " nullable_when=" << nullable_when
                                                << " const_mode=" << const_mode);

                std::vector<uint8_t> when1_bytes(n);
                std::vector<uint8_t> when2_bytes(n);
                auto when1_data_col = BooleanColumn::create();
                auto when2_data_col = BooleanColumn::create();
                when1_data_col->get_data().resize(n);
                when2_data_col->get_data().resize(n);

                for (int r = 0; r < n; ++r) {
                    if (r % 3 == 0) {
                        when1_bytes[r] = kTruthyBytes[(r / 3) % 4];
                        // Overlap with when1 on even rows to verify first-match-wins.
                        when2_bytes[r] = (r % 2 == 0) ? kTruthyBytes[(r + 1) % 4] : 0x00;
                    } else if (r % 3 == 1) {
                        when1_bytes[r] = 0x00;
                        when2_bytes[r] = kTruthyBytes[(r / 3) % 4];
                    } else {
                        when1_bytes[r] = 0x00;
                        when2_bytes[r] = 0x00;
                    }
                    when1_data_col->get_data()[r] = when1_bytes[r];
                    when2_data_col->get_data()[r] = when2_bytes[r];
                }

                auto wrap_when = [&](BooleanColumn::MutablePtr raw) -> ColumnPtr {
                    if (!nullable_when) {
                        return raw;
                    }
                    auto nullable = NullableColumn::create(std::move(raw), NullColumn::create(n, 0));
                    nullable->update_has_null();
                    return nullable;
                };

                ColumnPtr when1_col = wrap_when(std::move(when1_data_col));
                ColumnPtr when2_col = wrap_when(std::move(when2_data_col));

                auto make_var_col = [&](int offset) -> ColumnPtr {
                    auto col = ColumnType::create();
                    auto& data = col->get_data();
                    data.resize(n);
                    for (int r = 0; r < n; ++r) {
                        data[r] = static_cast<CppType>((r % 30) + offset);
                    }
                    return col;
                };

                constexpr CppType kThen1Const = static_cast<CppType>(42);
                constexpr CppType kThen2Const = static_cast<CppType>(91);
                constexpr CppType kElseConst = static_cast<CppType>(121);

                ColumnPtr then1_col =
                        (const_mode == 1) ? ColumnHelper::create_const_column<Type>(kThen1Const, n) : make_var_col(1);
                ColumnPtr then2_col =
                        (const_mode == 0) ? ColumnHelper::create_const_column<Type>(kThen2Const, n) : make_var_col(50);
                ColumnPtr else_col =
                        (const_mode == 1) ? ColumnHelper::create_const_column<Type>(kElseConst, n) : make_var_col(100);

                std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(node, Type, TYPE_BOOLEAN));
                ASSERT_NE(nullptr, expr);

                MockExpr when1_expr(TYPE_BOOLEAN_DESC, when1_col);
                MockExpr then1_expr(result_type, then1_col);
                MockExpr when2_expr(TYPE_BOOLEAN_DESC, when2_col);
                MockExpr then2_expr(result_type, then2_col);
                MockExpr else_expr(result_type, else_col);

                expr->_children.push_back(&when1_expr);
                expr->_children.push_back(&then1_expr);
                expr->_children.push_back(&when2_expr);
                expr->_children.push_back(&then2_expr);
                expr->_children.push_back(&else_expr);

                Chunk chunk;
                ColumnPtr res = expr->evaluate(nullptr, &chunk);
                ASSERT_NE(nullptr, res);
                ASSERT_EQ(n, res->size());

                ColumnViewer<Type> viewer(res);
                for (int r = 0; r < n; ++r) {
                    ASSERT_FALSE(viewer.is_null(r)) << "r=" << r;
                    CppType expected;
                    if (when1_bytes[r] != 0) {
                        expected = (const_mode == 1) ? kThen1Const : static_cast<CppType>((r % 30) + 1);
                    } else if (when2_bytes[r] != 0) {
                        expected = (const_mode == 0) ? kThen2Const : static_cast<CppType>((r % 30) + 50);
                    } else {
                        expected = (const_mode == 1) ? kElseConst : static_cast<CppType>((r % 30) + 100);
                    }
                    EXPECT_EQ(expected, viewer.value(r)) << "r=" << r;
                }
            }
        }
    }
}

TEST_F(VectorizedCaseExprTest, simdMultiSelectorNonCanonicalTruthyBytes) {
    verify_simd_multi_selector_non_canonical_truthy_bytes<TYPE_TINYINT>();
    verify_simd_multi_selector_non_canonical_truthy_bytes<TYPE_SMALLINT>();
    verify_simd_multi_selector_non_canonical_truthy_bytes<TYPE_INT>();
    verify_simd_multi_selector_non_canonical_truthy_bytes<TYPE_BIGINT>();
}
// CASE WHEN with a string result collects it as slices of the THEN and ELSE columns and appends it at once: check it
// row by row with NULL in WHEN, THEN and ELSE, a constant ELSE and no ELSE.
TEST_F(VectorizedCaseExprTest, whenStringResultMatchesRowByRow) {
    using OptString = std::optional<std::string>;
    constexpr size_t kRows = 4096;
    auto strings_of = [](size_t seed, size_t null_every) {
        std::vector<OptString> values;
        for (size_t i = 0; i < kRows; ++i) {
            if (null_every > 0 && i % null_every == 0) {
                values.emplace_back(std::nullopt);
            } else {
                values.emplace_back(std::string((i * seed) % 23, static_cast<char>('a' + (i + seed) % 26)) +
                                    std::to_string(i % 7));
            }
        }
        return values;
    };
    auto strings_column = [](const std::vector<OptString>& values, bool nullable) -> ColumnPtr {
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
    };
    // when(k) is true on rows where i % k == 0, NULL on rows where i % 13 == 0 if nullable.
    auto when_value = [](size_t k, bool nullable, size_t i) -> std::optional<bool> {
        if (nullable && i % 13 == 0) {
            return std::nullopt;
        }
        return i % k == 0;
    };
    auto when_column = [&](size_t k, bool nullable) -> ColumnPtr {
        auto data = BooleanColumn::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < kRows; ++i) {
            auto v = when_value(k, nullable, i);
            data->append(v.value_or(false));
            nulls->append(v.has_value() ? 0 : 1);
        }
        if (!nullable) {
            return data;
        }
        return NullableColumn::create(std::move(data), std::move(nulls));
    };

    const auto then1 = strings_of(3, 5);
    const auto then2 = strings_of(7, 0);
    const auto else_values = strings_of(11, 4);
    // 0: no ELSE, 1: a constant ELSE, 2: a nullable ELSE column.
    for (int else_kind : {0, 1, 2}) {
        for (bool when_nullable : {false, true}) {
            SCOPED_TRACE(fmt::format("else_kind={} when_nullable={}", else_kind, when_nullable));
            TExprNode node = expr_node;
            node.type = gen_type_desc(TPrimitiveType::VARCHAR);
            node.case_expr.has_case_expr = false;
            node.case_expr.has_else_expr = else_kind != 0;
            std::unique_ptr<Expr> expr(VectorizedCaseExprFactory::from_thrift(node));

            std::vector<std::unique_ptr<MockExpr>> children;
            auto add_child = [&](const TypeDescriptor& type, ColumnPtr column) {
                children.emplace_back(std::make_unique<MockExpr>(type, std::move(column)));
                expr->_children.emplace_back(children.back().get());
            };
            add_child(TYPE_BOOLEAN_DESC, when_column(2, when_nullable));
            add_child(TYPE_VARCHAR_DESC, strings_column(then1, true));
            add_child(TYPE_BOOLEAN_DESC, when_column(3, when_nullable));
            add_child(TYPE_VARCHAR_DESC, strings_column(then2, false));
            if (else_kind == 1) {
                auto data = BinaryColumn::create();
                data->append(Slice("else"));
                add_child(TYPE_VARCHAR_DESC, ConstColumn::create(std::move(data), kRows));
            } else if (else_kind == 2) {
                add_child(TYPE_VARCHAR_DESC, strings_column(else_values, true));
            }

            Chunk chunk;
            ColumnPtr result = expr->evaluate(nullptr, &chunk);
            ASSERT_EQ(kRows, result->size());
            for (size_t i = 0; i < kRows; ++i) {
                OptString expected;
                if (when_value(2, when_nullable, i).value_or(false)) {
                    expected = then1[i];
                } else if (when_value(3, when_nullable, i).value_or(false)) {
                    expected = then2[i];
                } else if (else_kind == 1) {
                    expected = "else";
                } else if (else_kind == 2) {
                    expected = else_values[i];
                }
                OptString actual;
                if (!result->is_null(i)) {
                    actual = result->get(i).get_slice().to_string();
                }
                ASSERT_EQ(expected, actual) << "row " << i;
            }
        }
    }
}

} // namespace starrocks
