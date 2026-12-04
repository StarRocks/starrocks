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

#include "exprs/subfield_expr.h"

#include <gtest/gtest.h>

#include "column/array_column.h"
#include "column/column_helper.h"
#include "column/struct_column.h"
#include "exprs/mock_vectorized_expr.h"

namespace starrocks {

namespace {

std::unique_ptr<Expr> create_subfield_expr(const TypeDescriptor& type,
                                           const std::vector<std::string>& used_subfield_name) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::SUBFIELD_EXPR);
    node.__set_is_nullable(true);
    node.__set_type(type.to_thrift());
    node.__set_num_children(0);
    node.__set_used_subfield_names(used_subfield_name);

    auto* expr = SubfieldExprFactory::from_thrift(node);
    return std::unique_ptr<Expr>(expr);
}

} // anonymous namespace

class SubfieldExprTest : public ::testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override { _objpool.clear(); }

    FakeConstExpr* new_fake_const_expr(MutableColumnPtr&& value, const TypeDescriptor& type) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_num_children(0);
        node.__set_type(type.to_thrift());
        FakeConstExpr* e = _objpool.add(new FakeConstExpr(node));
        e->_column = std::move(value);
        return e;
    }

private:
    ObjectPool _objpool;
};

TEST_F(SubfieldExprTest, subfield_test) {
    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("id");
    struct_type.children.emplace_back(LogicalType::TYPE_VARCHAR);
    struct_type.field_names.emplace_back("name");

    auto column = ColumnHelper::create_column(struct_type, false);

    DatumStruct datum_struct_1;
    datum_struct_1.push_back(1);
    datum_struct_1.push_back("smith");
    column->append_datum(datum_struct_1);

    DatumStruct datum_struct_2;
    datum_struct_2.push_back(2);
    datum_struct_2.push_back("cruise");
    column->append_datum(datum_struct_2);

    {
        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"id"});
        expr->add_child(new_fake_const_expr(column->clone(), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        EXPECT_TRUE(result->is_nullable());
        auto subfield_column = ColumnHelper::get_data_column(result.get());
        EXPECT_TRUE(subfield_column->is_numeric());
        EXPECT_EQ(2, subfield_column->size());
        EXPECT_EQ("1", subfield_column->debug_item(0));
        EXPECT_EQ("2", subfield_column->debug_item(1));
    }

    {
        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"name"});
        expr->add_child(new_fake_const_expr(column->clone(), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        EXPECT_TRUE(result->is_nullable());
        auto subfield_column = ColumnHelper::get_data_column(result.get());
        EXPECT_TRUE(subfield_column->is_binary());
        EXPECT_EQ(2, subfield_column->size());
        EXPECT_EQ("'smith'", subfield_column->debug_item(0));
        EXPECT_EQ("'cruise'", subfield_column->debug_item(1));
    }
}

TEST_F(SubfieldExprTest, subfield_null_test) {
    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("id");
    struct_type.children.emplace_back(LogicalType::TYPE_VARCHAR);
    struct_type.field_names.emplace_back("name");
    {
        auto column = ColumnHelper::create_column(struct_type, false);

        DatumStruct datum_struct_1;
        datum_struct_1.push_back(1);
        datum_struct_1.push_back("smith");
        column->append_datum(datum_struct_1);

        column->append_nulls(1);

        DatumStruct datum_struct_3;
        datum_struct_3.push_back(3);
        datum_struct_3.push_back("cruise");
        column->append_datum(datum_struct_3);

        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"id"});
        expr->add_child(new_fake_const_expr(std::move(column), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        EXPECT_TRUE(result->is_nullable());
        auto subfield_column = ColumnHelper::get_data_column(result.get());
        EXPECT_TRUE(subfield_column->is_numeric());
        EXPECT_EQ(3, subfield_column->size());
        EXPECT_EQ("1", subfield_column->debug_item(0));
        EXPECT_TRUE(result->is_null(1));
        EXPECT_EQ("3", subfield_column->debug_item(2));
    }

    {
        auto column = ColumnHelper::create_column(struct_type, true);

        DatumStruct datum_struct_1;
        datum_struct_1.push_back(1);
        datum_struct_1.push_back("smith");
        column->append_datum(datum_struct_1);

        column->append_nulls(1);

        DatumStruct datum_struct_3;
        datum_struct_3.push_back(3);
        datum_struct_3.push_back("cruise");
        column->append_datum(datum_struct_3);

        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"id"});
        expr->add_child(new_fake_const_expr(std::move(column), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        EXPECT_TRUE(result->is_nullable());
        auto subfield_column = ColumnHelper::get_data_column(result.get());
        EXPECT_TRUE(subfield_column->is_numeric());
        EXPECT_EQ(3, subfield_column->size());
        EXPECT_EQ("1", subfield_column->debug_item(0));
        EXPECT_EQ("0", subfield_column->debug_item(1));
        EXPECT_EQ("3", subfield_column->debug_item(2));
    }
}

TEST_F(SubfieldExprTest, subfield_clone_test) {
    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("id");
    struct_type.children.emplace_back(LogicalType::TYPE_VARCHAR);
    struct_type.field_names.emplace_back("name");
    auto column = ColumnHelper::create_column(struct_type, false);

    DatumStruct datum_struct_1;
    datum_struct_1.push_back(1);
    datum_struct_1.push_back("smith");
    column->append_datum(datum_struct_1);

    column->append_nulls(1);

    DatumStruct datum_struct_3;
    datum_struct_3.push_back(3);
    datum_struct_3.push_back("cruise");
    column->append_datum(datum_struct_3);

    std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"id"});
    expr->add_child(new_fake_const_expr(column->clone(), struct_type));
    auto result = expr->evaluate(nullptr, nullptr);
    EXPECT_TRUE(result->is_nullable());
    auto subfield_column = ColumnHelper::get_data_column(result.get());
    EXPECT_TRUE(subfield_column->is_numeric());
    EXPECT_EQ(3, subfield_column->size());
    EXPECT_EQ("1", subfield_column->debug_item(0));
    EXPECT_TRUE(result->is_null(1));
    EXPECT_EQ("3", subfield_column->debug_item(2));

    // Column must be cloned
    auto struct_column = down_cast<StructColumn*>(column.get());
    EXPECT_TRUE(ColumnHelper::get_data_column(struct_column->field_column("id").get()) != subfield_column);
}

TEST_F(SubfieldExprTest, subfield_multi_level_test) {
    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.field_names.emplace_back("id");
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("level1");
    struct_type.children.emplace_back(LogicalType::TYPE_STRUCT);
    struct_type.children[1].field_names.emplace_back("level2");
    struct_type.children[1].children.emplace_back(LogicalType::TYPE_VARCHAR);
    auto column = ColumnHelper::create_column(struct_type, false);

    DatumStruct datum_struct_1_level1;
    datum_struct_1_level1.push_back(1);
    DatumStruct datum_struct_1_level2;
    datum_struct_1_level2.push_back("smith");
    datum_struct_1_level1.push_back(datum_struct_1_level2);
    column->append_datum(datum_struct_1_level1);

    column->append_nulls(1);

    DatumStruct datum_struct_3_level1;
    datum_struct_3_level1.push_back(3);
    DatumStruct datum_struct_3_level2;
    datum_struct_3_level2.push_back("cruise");
    datum_struct_3_level1.push_back(datum_struct_3_level2);
    column->append_datum(datum_struct_3_level1);

    std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"level1", "level2"});
    expr->add_child(new_fake_const_expr(std::move(column), struct_type));
    auto result = expr->evaluate(nullptr, nullptr);
    EXPECT_TRUE(result->is_nullable());
<<<<<<< HEAD
=======
    EXPECT_EQ("['smith', NULL, 'cruise']", result->debug_string());
>>>>>>> 9b22830 ([BugFix] Keep a constant MAP or STRUCT constant across a second cast (#85374))
    EXPECT_EQ(3, result->size());
    EXPECT_EQ("'smith'", result->debug_item(0));
    EXPECT_EQ("NULL", result->debug_item(1));
    EXPECT_EQ("'cruise'", result->debug_item(2));
}

<<<<<<< HEAD
} // namespace starrocks
=======
// A constant struct column, such as the one CAST(<constant json> AS STRUCT<...>) returns, reports
// `kNumRows` logical rows but keeps a single physical row. SubfieldExpr used to walk straight into
// that single row and pair the resulting one-row field column with a `kNumRows`-sized null column,
// so every row past the first read uninitialized heap memory (an int field) or walked off the end
// of the offsets (a varchar field, a BE SIGSEGV).
TEST_F(SubfieldExprTest, subfield_const_column_test) {
    constexpr size_t kNumRows = 10;

    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("id");
    struct_type.children.emplace_back(LogicalType::TYPE_VARCHAR);
    struct_type.field_names.emplace_back("name");

    auto one_row = ColumnHelper::create_column(struct_type, false);
    DatumStruct datum_struct;
    datum_struct.push_back(7);
    datum_struct.push_back("hello");
    one_row->append_datum(datum_struct);
    auto const_column = ConstColumn::create(std::move(one_row), kNumRows);
    ASSERT_EQ(kNumRows, const_column->size());

    {
        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"id"});
        expr->add_child(new_fake_const_expr(const_column->clone(), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kNumRows, result->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_FALSE(result->is_null(i)) << "row " << i;
            EXPECT_EQ(7, result->get(i).get_int32()) << "row " << i;
        }

        // Keep the expanded-consumer checks as well as the constant logical-row checks above.
        auto unfolded = ColumnHelper::unfold_const_column(TYPE_INT_DESC, kNumRows, result->clone());
        const auto* subfield_column = ColumnHelper::get_data_column(unfolded.get());
        ASSERT_EQ(kNumRows, subfield_column->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_FALSE(unfolded->is_null(i)) << "row " << i;
            EXPECT_EQ("7", subfield_column->debug_item(i)) << "row " << i;
        }
    }

    {
        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_VARCHAR), {"name"});
        expr->add_child(new_fake_const_expr(const_column->clone(), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kNumRows, result->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_FALSE(result->is_null(i)) << "row " << i;
            EXPECT_EQ("hello", result->get(i).get_slice().to_string()) << "row " << i;
        }

        auto unfolded =
                ColumnHelper::unfold_const_column(TypeDescriptor(LogicalType::TYPE_VARCHAR), kNumRows, result->clone());
        const auto* subfield_column = ColumnHelper::get_data_column(unfolded.get());
        ASSERT_EQ(kNumRows, subfield_column->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_FALSE(unfolded->is_null(i)) << "row " << i;
            EXPECT_EQ("'hello'", subfield_column->debug_item(i)) << "row " << i;
        }
    }
}

// Reading one field out of a constant struct must not materialise the fields the expression never
// touches. SubfieldExpr used to unfold the whole constant struct to `kNumRows` rows before picking
// the field out, and unfolding a struct copies every field `kNumRows` times - including a sibling
// nobody reads. That is gigabytes of scratch data per chunk once the unread sibling is large, and
// it grows with the size of a value the query never looks at. Hand the field back as a constant
// instead: `kNumRows` logical rows over a single physical one.
TEST_F(SubfieldExprTest, subfield_const_column_does_not_copy_unread_fields) {
    constexpr size_t kNumRows = 4096;
    constexpr size_t kBigElements = 1000;

    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("small");
    struct_type.children.emplace_back(TypeDescriptor::create_array_type(TypeDescriptor(LogicalType::TYPE_INT)));
    struct_type.field_names.emplace_back("big");

    DatumArray big_value;
    big_value.reserve(kBigElements);
    for (size_t i = 0; i < kBigElements; i++) {
        big_value.emplace_back(Datum(static_cast<int32_t>(i)));
    }
    DatumStruct datum_struct;
    datum_struct.emplace_back(Datum(static_cast<int32_t>(42)));
    datum_struct.emplace_back(Datum(big_value));

    auto one_row = ColumnHelper::create_column(struct_type, false);
    one_row->append_datum(datum_struct);

    // The child hands out the same column on every evaluation, the way a constant expression does.
    FakeConstExpr* child = new_fake_const_expr(ConstColumn::create(std::move(one_row), kNumRows), struct_type);
    std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"small"});
    expr->add_child(child);

    auto result = expr->evaluate(nullptr, nullptr);

    // The logical contract is unchanged: `kNumRows` rows, all of them the same non-null value.
    ASSERT_EQ(kNumRows, result->size());
    for (size_t i = 0; i < kNumRows; i++) {
        ASSERT_FALSE(result->is_null(i)) << "row " << i;
        ASSERT_EQ(42, result->get(i).get_int32()) << "row " << i;
    }

    // ... but only one physical row backs them.
    ASSERT_TRUE(result->is_constant());
    EXPECT_EQ(1, ColumnHelper::get_data_column(result.get())->size());

    // And the constant the child keeps was not unfolded in place, so the unread `big` field is
    // still stored exactly once instead of `kNumRows` times.
    const auto* child_const = down_cast<const ConstColumn*>(child->_column.get());
    ASSERT_EQ(1, child_const->data_column()->size());
    const auto* child_struct =
            down_cast<const StructColumn*>(ColumnHelper::get_data_column(child_const->data_column().get()));
    const Column* big_field = child_struct->field_column_raw_ptr(1);
    const auto* big_array = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(big_field));
    EXPECT_EQ(1, big_array->size());
    EXPECT_EQ(kBigElements, big_array->elements().size());
}

// A constant whose selected field is NULL has to read NULL on every row. A ConstColumn means
// only-null to the rest of the engine as soon as its data column is nullable, so the null case
// cannot take the same shape as the non-null one.
TEST_F(SubfieldExprTest, subfield_const_column_null_field_is_null_on_every_row) {
    constexpr size_t kNumRows = 10;

    TypeDescriptor struct_type;
    struct_type.type = LogicalType::TYPE_STRUCT;
    struct_type.children.emplace_back(LogicalType::TYPE_INT);
    struct_type.field_names.emplace_back("id");
    struct_type.children.emplace_back(LogicalType::TYPE_VARCHAR);
    struct_type.field_names.emplace_back("name");

    DatumStruct datum_struct;
    datum_struct.emplace_back(Datum());
    datum_struct.emplace_back(Datum(Slice("hello")));

    auto one_row = ColumnHelper::create_column(struct_type, false);
    one_row->append_datum(datum_struct);
    auto const_column = ConstColumn::create(std::move(one_row), kNumRows);

    {
        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_INT), {"id"});
        expr->add_child(new_fake_const_expr(const_column->clone(), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kNumRows, result->size());
        for (size_t i = 0; i < kNumRows; i++) {
            EXPECT_TRUE(result->is_null(i)) << "row " << i;
        }
    }

    // The sibling of a NULL field still reads as its own value on every row.
    {
        std::unique_ptr<Expr> expr = create_subfield_expr(TypeDescriptor(LogicalType::TYPE_VARCHAR), {"name"});
        expr->add_child(new_fake_const_expr(const_column->clone(), struct_type));
        auto result = expr->evaluate(nullptr, nullptr);
        ASSERT_EQ(kNumRows, result->size());
        for (size_t i = 0; i < kNumRows; i++) {
            ASSERT_FALSE(result->is_null(i)) << "row " << i;
            EXPECT_EQ("hello", result->get(i).get_slice().to_string()) << "row " << i;
        }
    }
}

} // namespace starrocks
>>>>>>> 9b22830 ([BugFix] Keep a constant MAP or STRUCT constant across a second cast (#85374))
