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

#include <gtest/gtest.h>

#include <algorithm>
#include <numeric>
#include <string>
#include <vector>

#include "base/hash/hash_util.hpp"
#include "base/testutil/assert.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/object_column.h"
#include "column/struct_column.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "exec/aggregate/agg_profile.h"
#include "exec/aggregator.h"
#include "exec/pipeline/aggregate/aggregate_streaming_sink_operator.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/desc_tbl_helper.h"
#include "testutil/exprs_test_helper.h"
#include "types/hll.h"
#include "types/json_value.h"

namespace starrocks {

namespace {

std::vector<std::string> rows_of(const Column& column) {
    std::vector<std::string> rows;
    for (size_t i = 0; i < column.size(); i++) {
        rows.emplace_back(column.debug_item(i));
    }
    return rows;
}

std::vector<std::string> selected_rows_of(const Column& column, const std::vector<uint8_t>& selection) {
    std::vector<std::string> rows;
    for (size_t i = 0; i < column.size(); i++) {
        if (selection[i]) {
            rows.emplace_back(column.debug_item(i));
        }
    }
    return rows;
}

HyperLogLog hll_of(uint64_t value) {
    HyperLogLog hll;
    hll.update(HashUtil::murmur_hash64A(&value, sizeof(value), HashUtil::MURMUR_SEED));
    return hll;
}

NullColumn::MutablePtr null_column_of(const std::vector<uint8_t>& nulls) {
    auto column = NullColumn::create();
    for (auto is_null : nulls) {
        column->append(is_null);
    }
    return column;
}

MutableColumnPtr int_column_of(const std::vector<int32_t>& values) {
    auto column = Int32Column::create();
    for (auto value : values) {
        column->append(value);
    }
    return column;
}

// A deep copy of every column of the chunk, to check later that the chunk was not changed.
std::vector<std::vector<std::string>> snapshot(const Chunk& chunk) {
    std::vector<std::vector<std::string>> columns;
    for (const auto& column : chunk.columns()) {
        columns.emplace_back(rows_of(*column));
    }
    return columns;
}

} // namespace

// Unit tests of the evaluation and of Aggregator::_filter_columns_by_streaming_selection() on hand-made columns.
class AggregatorInputColumnTest : public ::testing::Test {
protected:
    void SetUp() override {
        TUniqueId fragment_id;
        TQueryOptions query_options;
        TQueryGlobals query_globals;
        _state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals, nullptr);
        _state->init_instance_mem_tracker();

        _tnode.__set_node_id(1);
        _tnode.__set_node_type(TPlanNodeType::AGGREGATION_NODE);
        _tnode.__set_num_children(1);
        _tnode.__set_limit(-1);
        _tnode.__set_agg_node(TAggregationNode());
        _aggregator_factory = std::make_shared<AggregatorFactory>(_tnode);
        _aggregator = _aggregator_factory->get_or_create(0);
        _profile = std::make_unique<RuntimeProfile>("AggregatorInputColumnTest");
        _aggregator->_agg_stat = _pool.add(new AggStatistics(_profile.get()));
    }

    // num_args[i] arguments for the i-th aggregate function
    void set_up_arguments(const std::vector<size_t>& num_args) {
        _aggregator->_agg_input_columns.assign(num_args.size(), {});
        _aggregator->_agg_input_raw_columns.assign(num_args.size(), {});
        for (size_t i = 0; i < num_args.size(); i++) {
            _aggregator->_agg_input_columns[i].resize(num_args[i]);
            _aggregator->_agg_input_raw_columns[i].resize(num_args[i], nullptr);
        }
    }

    void set_argument(size_t i, size_t j, const ColumnPtr& column) {
        _aggregator->_agg_input_columns[i][j] = column;
        _aggregator->_agg_input_raw_columns[i][j] = column.get();
    }

    void set_selection(const std::vector<uint8_t>& selection) {
        _aggregator->_streaming_selection.assign(selection.begin(), selection.end());
    }

    void expect_raw_pointers_in_sync() {
        for (size_t i = 0; i < _aggregator->_agg_input_columns.size(); i++) {
            for (size_t j = 0; j < _aggregator->_agg_input_columns[i].size(); j++) {
                EXPECT_EQ(_aggregator->_agg_input_columns[i][j].get(), _aggregator->_agg_input_raw_columns[i][j]);
            }
        }
    }

    std::unique_ptr<RuntimeProfile> _profile;
    ObjectPool _pool;
    std::shared_ptr<RuntimeState> _state;
    TPlanNode _tnode;
    std::shared_ptr<AggregatorFactory> _aggregator_factory;
    AggregatorPtr _aggregator;
};

// A column-reference argument is evaluated to the chunk's own column, not to a copy of it.
TEST_F(AggregatorInputColumnTest, column_ref_argument_is_shared_with_chunk) {
    const SlotId slot_id = 1;
    auto chunk = std::make_shared<Chunk>();
    auto hll_column = HyperLogLogColumn::create();
    for (uint64_t i = 0; i < 4; i++) {
        hll_column->append(hll_of(i));
    }
    chunk->append_column(std::move(hll_column), slot_id);
    const Column* chunk_column = chunk->get_column_by_slot_id(slot_id).get();

    set_up_arguments({1});
    ColumnRef column_ref(TypeDescriptor(TYPE_HLL), slot_id);
    ExprContext expr_context(&column_ref);
    ASSERT_OK(expr_context.prepare(_state.get()));
    ASSERT_OK(expr_context.open(_state.get()));
    std::vector<ExprContext*> agg_expr_ctxs{&expr_context};

    ASSERT_OK(_aggregator->evaluate_agg_input_column(chunk.get(), agg_expr_ctxs, 0));
    EXPECT_EQ(chunk_column, _aggregator->_agg_input_raw_columns[0][0]);
    EXPECT_EQ(chunk_column, _aggregator->_agg_input_columns[0][0].get());
    expr_context.close(_state.get());
}

// Nullable, binary, array, struct and const columns, all shared with the chunk, are replaced by new columns holding
// the selected rows; the chunk's columns keep all their rows.
TEST_F(AggregatorInputColumnTest, selection_filters_composite_columns_into_new_columns) {
    const std::vector<uint8_t> selection{1, 0, 1, 1, 0, 0, 1, 0};
    const size_t num_rows = selection.size();

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(int_column_of({10, 11, 12, 13, 14, 15, 16, 17}), 1);
    chunk->append_column(
            NullableColumn::create(int_column_of({0, 1, 2, 3, 4, 5, 6, 7}), null_column_of({0, 1, 0, 1, 0, 0, 0, 1})),
            2);
    {
        auto binary = BinaryColumn::create();
        for (size_t i = 0; i < num_rows; i++) {
            binary->append(Slice(std::string("v") + std::to_string(i)));
        }
        chunk->append_column(NullableColumn::create(std::move(binary), null_column_of({1, 0, 0, 0, 0, 1, 0, 0})), 3);
    }
    {
        auto array = ColumnHelper::create_column(TypeDescriptor::create_array_type(TypeDescriptor(TYPE_INT)), false);
        for (int32_t i = 0; i < static_cast<int32_t>(num_rows); i++) {
            DatumArray values;
            for (int32_t k = 0; k <= i % 3; k++) {
                values.emplace_back(i * 10 + k);
            }
            array->append_datum(Datum(values));
        }
        chunk->append_column(std::move(array), 4);
    }
    chunk->append_column(ColumnHelper::create_const_column<TYPE_INT>(42, num_rows), 5);
    {
        auto struct_type = TypeDescriptor::create_struct_type(
                {"a", "b"}, {TypeDescriptor(TYPE_INT), TypeDescriptor::create_varchar_type(10)});
        auto structs = ColumnHelper::create_column(struct_type, true);
        for (int32_t i = 0; i < static_cast<int32_t>(num_rows); i++) {
            if (i == 4) {
                structs->append_nulls(1);
            } else {
                structs->append_datum(Datum(DatumStruct{Datum(i), Datum(Slice(i % 2 == 0 ? "even" : "odd"))}));
            }
        }
        chunk->append_column(std::move(structs), 6);
    }
    const auto before = snapshot(*chunk);

    // group by slot 1; f0(slot 2, const slot 5), f1(slot 3), f2(slot 4), f3(slot 6)
    _aggregator->_group_by_columns = {chunk->get_column_by_slot_id(1)};
    set_up_arguments({2, 1, 1, 1});
    set_argument(0, 0, chunk->get_column_by_slot_id(2));
    set_argument(0, 1, chunk->get_column_by_slot_id(5));
    set_argument(1, 0, chunk->get_column_by_slot_id(3));
    set_argument(2, 0, chunk->get_column_by_slot_id(4));
    set_argument(3, 0, chunk->get_column_by_slot_id(6));
    set_selection(selection);

    _aggregator->_filter_columns_by_streaming_selection(num_rows);

    EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(1), selection),
              rows_of(*_aggregator->_group_by_columns[0]));
    EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(2), selection),
              rows_of(*_aggregator->_agg_input_columns[0][0]));
    EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(3), selection),
              rows_of(*_aggregator->_agg_input_columns[1][0]));
    EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(4), selection),
              rows_of(*_aggregator->_agg_input_columns[2][0]));
    EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(6), selection),
              rows_of(*_aggregator->_agg_input_columns[3][0]));
    const auto& const_argument = _aggregator->_agg_input_columns[0][1];
    ASSERT_TRUE(const_argument->is_constant());
    EXPECT_EQ(4u, const_argument->size());
    EXPECT_EQ("42", down_cast<const ConstColumn*>(const_argument.get())->data_column()->debug_item(0));
    // nullable results stay consistent (null map and data have the same size)
    for (const auto& column : {_aggregator->_agg_input_columns[0][0], _aggregator->_agg_input_columns[1][0],
                               _aggregator->_agg_input_columns[3][0]}) {
        const auto* nullable = down_cast<const NullableColumn*>(column.get());
        EXPECT_EQ(nullable->null_column()->size(), nullable->data_column()->size());
    }
    expect_raw_pointers_in_sync();

    EXPECT_EQ(before, snapshot(*chunk));
    EXPECT_EQ(num_rows, chunk->num_rows());
}

// A column held by a group-by column and by two arguments is filtered once; all three get the same new column.
TEST_F(AggregatorInputColumnTest, selection_filters_a_shared_column_once) {
    const std::vector<uint8_t> selection{0, 1, 1, 0, 1, 0};
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(int_column_of({5, 6, 7, 8, 9, 10}), 1);
    const auto before = snapshot(*chunk);
    const ColumnPtr column = chunk->get_column_by_slot_id(1);

    _aggregator->_group_by_columns = {column};
    set_up_arguments({1, 1});
    set_argument(0, 0, column);
    set_argument(1, 0, column);
    set_selection(selection);

    _aggregator->_filter_columns_by_streaming_selection(selection.size());

    const std::vector<std::string> expected{"6", "7", "9"};
    EXPECT_EQ(expected, rows_of(*_aggregator->_group_by_columns[0]));
    EXPECT_EQ(expected, rows_of(*_aggregator->_agg_input_columns[0][0]));
    EXPECT_EQ(expected, rows_of(*_aggregator->_agg_input_columns[1][0]));
    // filtered once (an optimization: filtering it twice would give the same values)
    EXPECT_EQ(_aggregator->_group_by_columns[0].get(), _aggregator->_agg_input_columns[0][0].get());
    EXPECT_EQ(_aggregator->_group_by_columns[0].get(), _aggregator->_agg_input_columns[1][0].get());
    expect_raw_pointers_in_sync();
    EXPECT_EQ(before, snapshot(*chunk));
}

// Two nullable columns over one data column (one a group-by column, one an argument): filtering one must not
// shorten the other's data.
TEST_F(AggregatorInputColumnTest, selection_keeps_nullable_columns_over_one_data_column_consistent) {
    const std::vector<uint8_t> selection{1, 1, 0, 1, 0};
    ColumnPtr data = int_column_of({1, 2, 3, 4, 5});
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(NullableColumn::create(data, null_column_of({0, 0, 0, 0, 0})), 1);
    chunk->append_column(NullableColumn::create(data, null_column_of({0, 1, 0, 0, 1})), 2);
    const auto before = snapshot(*chunk);

    _aggregator->_group_by_columns = {chunk->get_column_by_slot_id(1)};
    set_up_arguments({1});
    set_argument(0, 0, chunk->get_column_by_slot_id(2));
    set_selection(selection);

    _aggregator->_filter_columns_by_streaming_selection(selection.size());

    const std::vector<std::string> expected_key{"1", "2", "4"};
    const std::vector<std::string> expected_argument{"1", "NULL", "4"};
    EXPECT_EQ(expected_key, rows_of(*_aggregator->_group_by_columns[0]));
    EXPECT_EQ(expected_argument, rows_of(*_aggregator->_agg_input_columns[0][0]));
    for (const auto& column : {_aggregator->_group_by_columns[0], _aggregator->_agg_input_columns[0][0]}) {
        const auto* nullable = down_cast<const NullableColumn*>(column.get());
        EXPECT_EQ(3u, nullable->null_column()->size());
        EXPECT_EQ(3u, nullable->data_column()->size());
    }
    EXPECT_EQ(5u, data->size());
    EXPECT_EQ(before, snapshot(*chunk));
}

// A nullable column held by nobody else is filtered correctly too (values only: how it is copied is not specified).
TEST_F(AggregatorInputColumnTest, selection_filters_an_unshared_nullable_column) {
    const std::vector<uint8_t> selection{0, 1, 0, 1};
    _aggregator->_group_by_columns = {int_column_of({1, 2, 3, 4})};
    set_up_arguments({1});
    set_argument(0, 0, NullableColumn::create(int_column_of({7, 8, 9, 10}), null_column_of({0, 0, 1, 1})));
    set_selection(selection);

    _aggregator->_filter_columns_by_streaming_selection(selection.size());

    const std::vector<std::string> expected{"8", "NULL"};
    EXPECT_EQ(expected, rows_of(*_aggregator->_agg_input_columns[0][0]));
    expect_raw_pointers_in_sync();
}

// Map, JSON, decimal and 64-bit-offset binary arguments, shared with the chunk, are filtered into new columns too.
TEST_F(AggregatorInputColumnTest, selection_filters_more_column_types) {
    const std::vector<uint8_t> selection{0, 1, 1, 0, 1, 0};
    const auto num_rows = static_cast<int32_t>(selection.size());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(int_column_of({1, 2, 3, 4, 5, 6}), 1);
    {
        auto map_type =
                TypeDescriptor::create_map_type(TypeDescriptor(TYPE_INT), TypeDescriptor::create_varchar_type(10));
        auto maps = ColumnHelper::create_column(map_type, true);
        for (int32_t i = 0; i < num_rows; i++) {
            if (i == 2) {
                maps->append_nulls(1);
            } else {
                DatumMap map;
                for (int32_t k = 0; k <= i % 2; k++) {
                    map[DatumKey(i * 10 + k)] = Datum(Slice(k == 0 ? "a" : "b"));
                }
                maps->append_datum(Datum(map));
            }
        }
        chunk->append_column(std::move(maps), 2);
    }
    std::vector<JsonValue> json_values;
    for (int32_t i = 0; i < num_rows; i++) {
        json_values.emplace_back(JsonValue::from_int(i * 100));
    }
    {
        auto json = ColumnHelper::create_column(TypeDescriptor::create_json_type(), false);
        for (auto& value : json_values) {
            json->append_datum(Datum(&value));
        }
        chunk->append_column(std::move(json), 3);
    }
    {
        auto decimals =
                ColumnHelper::create_column(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 27, 9), false);
        for (int32_t i = 0; i < num_rows; i++) {
            decimals->append_datum(Datum(static_cast<int128_t>(i) * 1000000007));
        }
        chunk->append_column(std::move(decimals), 4);
    }
    {
        // a binary column whose offsets use the 64-bit storage
        auto large_binary = BinaryColumn::create();
        for (int32_t i = 0; i < num_rows; i++) {
            large_binary->append(Slice(std::string(i + 1, 'x')));
        }
        AdaptiveOffsets::Large wide;
        const auto& offsets = large_binary->get_offset();
        for (size_t i = 0; i < offsets.size(); i++) {
            wide.push_back(offsets[i]);
        }
        large_binary->get_offset().set_large_buffer(std::move(wide));
        ASSERT_TRUE(large_binary->get_offset().is_large());
        chunk->append_column(std::move(large_binary), 5);
    }
    const auto before = snapshot(*chunk);

    _aggregator->_group_by_columns = {chunk->get_column_by_slot_id(1)};
    set_up_arguments({1, 1, 1, 1});
    for (SlotId slot = 2; slot <= 5; slot++) {
        set_argument(slot - 2, 0, chunk->get_column_by_slot_id(slot));
    }
    set_selection(selection);

    _aggregator->_filter_columns_by_streaming_selection(selection.size());

    for (SlotId slot = 2; slot <= 5; slot++) {
        EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(slot), selection),
                  rows_of(*_aggregator->_agg_input_columns[slot - 2][0]))
                << "slot " << slot;
        EXPECT_NE(chunk->get_column_by_slot_id(slot).get(), _aggregator->_agg_input_columns[slot - 2][0].get());
    }
    expect_raw_pointers_in_sync();
    EXPECT_EQ(before, snapshot(*chunk));
}

// Integration: a prepared aggregator with real aggregate functions, driven through the streaming paths with a
// selection (rows whose key is not in the hash table yet are passed through).
//   input tuple 0: k1 INT, v1 VARCHAR NULL, v2 HLL, k2 INT NULL, v3 INT NULL, v4 INT NULL, k3 INT NULL, k4 INT,
//                  k5 INT NULL, d1 DOUBLE NULL
//   update: group by k1; max(k1), max(v1), min(v1), hll_union(v2)
//   merge:  group by k1; max(v4), max(v1), hll_union(v2) in merge mode, each over its own intermediate slot
class AggregatorStreamingSelectionTest : public ::testing::Test {
protected:
    void SetUp() override {
        TUniqueId fragment_id;
        TQueryOptions query_options;
        TQueryGlobals query_globals;
        _state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals, nullptr);
        _state->init_instance_mem_tracker();
        _profile = std::make_unique<RuntimeProfile>("AggregatorStreamingSelectionTest");
    }

    void TearDown() override {
        if (_aggregator != nullptr) {
            _aggregator->close(_state.get());
        }
    }

    struct AggSpec {
        std::string name;
        SlotId input_slot;
        LogicalType type;
        bool input_nullable;
        // percentile_cont(x, 0.5): a constant DOUBLE second argument, a VARBINARY intermediate, a DOUBLE result
        bool percentile = false;
    };

    static LogicalType intermediate_type(const AggSpec& agg) { return agg.percentile ? TYPE_VARBINARY : agg.type; }

    // tuple 0: the input slots; tuple 1 (intermediate) and tuple 2 (output): group-by keys, then one slot per aggregate
    void create_aggregator(const std::vector<std::tuple<std::string, LogicalType, bool>>& input_slots,
                           const std::vector<SlotId>& group_by_slots, const std::vector<AggSpec>& aggs, bool merge) {
        std::vector<SlotTypeInfo> intermediate;
        for (auto slot : group_by_slots) {
            intermediate.emplace_back(input_slots[slot]);
        }
        for (const auto& agg : aggs) {
            intermediate.emplace_back(agg.name, intermediate_type(agg), agg.type != TYPE_HLL);
        }
        auto* desc_tbl = DescTblHelper::generate_desc_tbl(
                _state.get(), _pool,
                DescTblHelper::create_slot_type_desc_info_arrays({input_slots, intermediate, intermediate}));
        _state->set_desc_tbl(desc_tbl);

        auto params = std::make_shared<AggregatorParams>();
        params->needs_finalize = false;
        params->has_outer_join_child = false;
        params->streaming_preaggregation_mode = TStreamingPreaggregationMode::AUTO;
        params->intermediate_tuple_id = 1;
        params->output_tuple_id = 2;
        params->sql_grouping_keys = "";
        params->sql_aggregate_functions = "";
        params->conjuncts = {};
        params->is_testing = true;
        for (auto slot : group_by_slots) {
            const auto& [name, type, nullable] = input_slots[slot];
            auto node = ExprsTestHelper::create_slot_expr_node(0, slot, type_desc(type), nullable);
            params->grouping_exprs.emplace_back(ExprsTestHelper::create_slot_expr(node));
        }
        for (const auto& agg : aggs) {
            auto child =
                    ExprsTestHelper::create_slot_expr_node(0, agg.input_slot, type_desc(agg.type), agg.input_nullable);
            std::vector<TTypeDesc> arg_types{type_desc(agg.type)};
            std::vector<TExprNode> children{child};
            if (agg.percentile) {
                TExprNode half;
                half.node_type = TExprNodeType::FLOAT_LITERAL;
                half.type = type_desc(TYPE_DOUBLE);
                half.num_children = 0;
                half.is_nullable = false;
                TFloatLiteral literal;
                literal.value = 0.5;
                half.__set_float_literal(literal);
                arg_types.emplace_back(type_desc(TYPE_DOUBLE));
                children.emplace_back(half);
            }
            auto fn = ExprsTestHelper::create_builtin_function(agg.name, arg_types, type_desc(intermediate_type(agg)),
                                                               type_desc(agg.type));
            auto expr = ExprsTestHelper::create_aggregate_expr(fn, children);
            expr.nodes[0].has_nullable_child = agg.input_nullable;
            expr.nodes[0].is_nullable = agg.type != TYPE_HLL;
            expr.nodes[0].agg_expr.is_merge_agg = merge;
            params->aggregate_functions.emplace_back(std::move(expr));
        }
        params->init();
        _aggregator = std::make_shared<Aggregator>(std::move(params));
        ASSERT_OK(_aggregator->prepare(_state.get(), _profile.get()));
        ASSERT_OK(_aggregator->open(_state.get()));
        _num_group_by = group_by_slots.size();
    }

    static TTypeDesc type_desc(LogicalType type) {
        if (type == TYPE_VARCHAR) {
            return ExprsTestHelper::create_varchar_type_desc(64);
        }
        auto desc = ExprsTestHelper::create_scalar_type_desc(to_thrift(type));
        if (type == TYPE_VARBINARY) {
            desc.types[0].scalar_type.__set_len(TypeDescriptor::MAX_VARCHAR_LENGTH);
        }
        return desc;
    }

    void close_aggregator() {
        _aggregator->close(_state.get());
        _aggregator.reset();
    }

    SlotId output_slot(size_t index) const { return _state->desc_tbl().get_tuple_descriptor(1)->slots()[index]->id(); }

    // first chunk: aggregate all rows (fills the hash table)
    void aggregate(const ChunkPtr& chunk) {
        ASSERT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
        _aggregator->build_hash_map(chunk->num_rows());
        ASSERT_OK(_aggregator->compute_batch_agg_states(chunk.get(), chunk->num_rows()));
    }

    // next chunk: aggregate the rows whose key is known, pass the others through
    // (force_use_intermediate_as_output as the spill sinks pass it)
    ChunkPtr aggregate_with_selection(const ChunkPtr& chunk, bool force_use_intermediate_as_output = false) {
        ChunkPtr result = std::make_shared<Chunk>();
        EXPECT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
        _aggregator->build_hash_map_with_selection(chunk->num_rows());
        EXPECT_OK(_aggregator->compute_batch_agg_states_with_selection(chunk.get(), chunk->num_rows()));
        EXPECT_OK(_aggregator->output_chunk_by_streaming_with_selection(chunk.get(), &result,
                                                                        force_use_intermediate_as_output));
        return result;
    }

    // every row passed through, no selection (force streaming, or a chunk without any known key)
    ChunkPtr pass_through(const ChunkPtr& chunk, bool force_use_intermediate_as_output = false) {
        ChunkPtr result = std::make_shared<Chunk>();
        EXPECT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
        EXPECT_OK(_aggregator->output_chunk_by_streaming(chunk.get(), &result, force_use_intermediate_as_output));
        return result;
    }

    // a merge input chunk: k1, v1, v2 as make_chunk, and v4 (slot 5) as max's intermediate values (a nullable slot
    // whose column has no NULLs, so it is not a nullable column)
    static ChunkPtr make_merge_chunk(const std::vector<int32_t>& k1, const std::vector<std::string>& v1,
                                     const std::vector<uint8_t>& v1_nulls, const std::vector<uint64_t>& v2,
                                     const std::vector<int32_t>& v4) {
        auto chunk = make_chunk(k1, v1, v1_nulls, v2);
        chunk->append_column(int_column_of(v4), 5);
        return chunk;
    }

    std::vector<uint8_t> selection() const {
        const auto& s = _aggregator->streaming_selection();
        return {s.begin(), s.end()};
    }

    static ChunkPtr make_chunk(const std::vector<int32_t>& k1, const std::vector<std::string>& v1,
                               const std::vector<uint8_t>& v1_nulls, const std::vector<uint64_t>& v2) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(int_column_of(k1), 0);
        auto binary = BinaryColumn::create();
        for (const auto& value : v1) {
            binary->append(Slice(value));
        }
        chunk->append_column(NullableColumn::create(std::move(binary), null_column_of(v1_nulls)), 1);
        auto hll = HyperLogLogColumn::create();
        for (auto value : v2) {
            hll->append(hll_of(value));
        }
        chunk->append_column(std::move(hll), 2);
        return chunk;
    }

    const std::vector<std::tuple<std::string, LogicalType, bool>> _input_slots{
            {"k1", TYPE_INT, false}, {"v1", TYPE_VARCHAR, true}, {"v2", TYPE_HLL, false}, {"k2", TYPE_INT, true},
            {"v3", TYPE_INT, true},  {"v4", TYPE_INT, true},     {"k3", TYPE_INT, true},  {"k4", TYPE_INT, false},
            {"k5", TYPE_INT, true},  {"d1", TYPE_DOUBLE, true}};
    const std::vector<AggSpec> _aggs{{"max", 0, TYPE_INT, false},
                                     {"max", 1, TYPE_VARCHAR, true},
                                     {"min", 1, TYPE_VARCHAR, true},
                                     {"hll_union", 2, TYPE_HLL, false}};
    const std::vector<AggSpec> _merge_aggs{
            {"max", 5, TYPE_INT, true}, {"max", 1, TYPE_VARCHAR, true}, {"hll_union", 2, TYPE_HLL, false}};

    std::unique_ptr<RuntimeProfile> _profile;
    ObjectPool _pool;
    std::shared_ptr<RuntimeState> _state;
    std::shared_ptr<Aggregator> _aggregator;
    size_t _num_group_by = 0;
};

// Update path: the passed-through rows carry the right group keys and per-row intermediate values, the group key that
// is also an argument (max(k1) group by k1) is filtered once, and the input chunk is not changed.
TEST_F(AggregatorStreamingSelectionTest, update_pass_through_keeps_input_chunk) {
    create_aggregator(_input_slots, {0}, _aggs, false);
    aggregate(make_chunk({1, 2, 3}, {"a", "", "c"}, {0, 1, 0}, {1, 2, 3}));

    auto chunk = make_chunk({1, 4, 2, 5, 6, 3, 7, 4}, {"x", "y", "", "w", "v", "u", "", "t"}, {0, 0, 1, 0, 0, 0, 1, 0},
                            {11, 12, 13, 14, 15, 16, 17, 18});
    const auto before = snapshot(*chunk);
    auto result = aggregate_with_selection(chunk);

    const std::vector<uint8_t> expected_selection{0, 1, 0, 1, 1, 0, 1, 1};
    ASSERT_EQ(expected_selection, selection());
    ASSERT_EQ(5u, result->num_rows());
    const std::vector<std::string> keys{"4", "5", "6", "7", "4"};
    const std::vector<std::string> strings{"'y'", "'w'", "'v'", "NULL", "'t'"};
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(strings, rows_of(*result->get_column_by_slot_id(output_slot(2))));
    EXPECT_EQ(strings, rows_of(*result->get_column_by_slot_id(output_slot(3))));
    EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(2), expected_selection),
              rows_of(*result->get_column_by_slot_id(output_slot(4))));
    for (const auto& column : result->columns()) {
        EXPECT_EQ(5u, column->size());
    }
    EXPECT_EQ(before, snapshot(*chunk));
}

// Merge path: each aggregate reads its own intermediate slot, as in a real plan. The passed-through intermediate
// values are the selected input rows in new columns, also with force_use_intermediate_as_output (the spill sinks),
// which makes max's intermediate nullable; the input chunk is not changed.
TEST_F(AggregatorStreamingSelectionTest, merge_pass_through_keeps_input_chunk) {
    create_aggregator(_input_slots, {0}, _merge_aggs, true);
    aggregate(make_merge_chunk({1, 2}, {"a", "b"}, {0, 0}, {1, 2}, {10, 20}));

    for (bool force_use_intermediate_as_output : {false, true}) {
        auto chunk = make_merge_chunk({3, 1, 4, 2, 5}, {"p", "q", "", "s", "t"}, {0, 0, 1, 0, 0}, {21, 22, 23, 24, 25},
                                      {30, 11, 40, 21, 50});
        const auto before = snapshot(*chunk);
        auto result = aggregate_with_selection(chunk, force_use_intermediate_as_output);

        const std::vector<uint8_t> expected_selection{1, 0, 1, 0, 1};
        ASSERT_EQ(expected_selection, selection());
        ASSERT_EQ(3u, result->num_rows());
        const std::vector<std::string> keys{"3", "4", "5"};
        const std::vector<std::string> max_values{"30", "40", "50"};
        EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
        EXPECT_EQ(max_values, rows_of(*result->get_column_by_slot_id(output_slot(1))));
        EXPECT_EQ(force_use_intermediate_as_output, result->get_column_by_slot_id(output_slot(1))->is_nullable());
        EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(1), expected_selection),
                  rows_of(*result->get_column_by_slot_id(output_slot(2))));
        EXPECT_EQ(selected_rows_of(*chunk->get_column_by_slot_id(2), expected_selection),
                  rows_of(*result->get_column_by_slot_id(output_slot(3))));
        EXPECT_EQ(before, snapshot(*chunk));
    }
}

// Without a selection the merge arguments go to the output unchanged, but as copies: the operators downstream modify the
// output in place, e.g. ChunkPipelineAccumulator and the spill mem table append the next chunk to it.
TEST_F(AggregatorStreamingSelectionTest, merge_pass_through_without_selection) {
    create_aggregator(_input_slots, {0}, _merge_aggs, true);
    enum class Output { STREAMING, STREAMING_AS_INTERMEDIATE, SPILL };
    for (auto output : {Output::STREAMING, Output::STREAMING_AS_INTERMEDIATE, Output::SPILL}) {
        auto chunk = make_merge_chunk({3, 1, 4}, {"p", "", "r"}, {0, 1, 0}, {21, 22, 23}, {30, 10, 40});
        const auto before = snapshot(*chunk);
        ChunkPtr result;
        if (output == Output::SPILL) {
            ASSERT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
            ASSERT_OK(_aggregator->convert_to_spill_format(chunk.get(), &result));
        } else {
            result = pass_through(chunk, output == Output::STREAMING_AS_INTERMEDIATE);
        }

        ASSERT_EQ(3u, result->num_rows());
        const std::vector<SlotId> input_slots{0, 5, 1, 2};
        for (size_t i = 0; i < input_slots.size(); i++) {
            EXPECT_EQ(rows_of(*chunk->get_column_by_slot_id(input_slots[i])),
                      rows_of(*result->get_column_by_slot_id(output_slot(i))));
        }
        EXPECT_EQ(output == Output::STREAMING_AS_INTERMEDIATE,
                  result->get_column_by_slot_id(output_slot(1))->is_nullable());
        EXPECT_FALSE(chunk->get_column_by_slot_id(5)->is_nullable());

        for (size_t i = 1; i < input_slots.size(); i++) {
            const auto& input = chunk->get_column_by_slot_id(input_slots[i]);
            const auto& merged = result->get_column_by_slot_id(output_slot(i));
            EXPECT_NE(input.get(), merged.get());
            // Appends to the data column and to the null column of a nullable output.
            merged->as_mutable_raw_ptr()->append(*merged->clone(), 0, 2);
            EXPECT_EQ(5u, merged->size());
        }
        EXPECT_EQ(before, snapshot(*chunk));
    }
}

// Update path without a selection, and convert_to_spill_format: every row becomes an intermediate row; the input
// chunk is not changed.
TEST_F(AggregatorStreamingSelectionTest, update_pass_through_and_spill_format_keep_input_chunk) {
    create_aggregator(_input_slots, {0}, _aggs, false);
    for (bool spill_format : {false, true}) {
        auto chunk = make_chunk({4, 1, 4}, {"x", "", "z"}, {0, 1, 0}, {31, 32, 33});
        const auto before = snapshot(*chunk);
        ChunkPtr result;
        if (spill_format) {
            ASSERT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
            ASSERT_OK(_aggregator->convert_to_spill_format(chunk.get(), &result));
        } else {
            result = pass_through(chunk);
        }

        ASSERT_EQ(3u, result->num_rows());
        const std::vector<std::string> keys{"4", "1", "4"};
        const std::vector<std::string> strings{"'x'", "NULL", "'z'"};
        EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
        EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(1))));
        EXPECT_EQ(strings, rows_of(*result->get_column_by_slot_id(output_slot(2))));
        EXPECT_EQ(strings, rows_of(*result->get_column_by_slot_id(output_slot(3))));
        EXPECT_EQ(rows_of(*chunk->get_column_by_slot_id(2)), rows_of(*result->get_column_by_slot_id(output_slot(4))));
        EXPECT_EQ(before, snapshot(*chunk));
    }
}

// Two nullable slots over one data column, one the group key and one the argument (a projection can produce this):
// the passed-through rows are consistent and the input chunk is not changed.
TEST_F(AggregatorStreamingSelectionTest, nullable_key_and_argument_over_one_data_column) {
    create_aggregator(_input_slots, {3}, {{"max", 4, TYPE_INT, true}}, false);
    auto make = [](const std::vector<int32_t>& values, const std::vector<uint8_t>& key_nulls,
                   const std::vector<uint8_t>& argument_nulls) {
        ColumnPtr data = int_column_of(values);
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(NullableColumn::create(data, null_column_of(key_nulls)), 3);
        chunk->append_column(NullableColumn::create(data, null_column_of(argument_nulls)), 4);
        return chunk;
    };
    aggregate(make({1, 2}, {0, 0}, {0, 0}));

    auto chunk = make({1, 3, 2, 4, 5, 3}, {0, 0, 0, 0, 0, 0}, {0, 1, 0, 0, 1, 0});
    const auto before = snapshot(*chunk);
    auto result = aggregate_with_selection(chunk);

    const std::vector<uint8_t> expected_selection{0, 1, 0, 1, 1, 1};
    ASSERT_EQ(expected_selection, selection());
    ASSERT_EQ(4u, result->num_rows());
    const std::vector<std::string> keys{"3", "4", "5", "3"};
    const std::vector<std::string> values{"NULL", "4", "NULL", "3"};
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ(values, rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(before, snapshot(*chunk));
    EXPECT_EQ(6u, down_cast<const NullableColumn*>(chunk->get_column_by_slot_id(4).get())->data_column()->size());
}

// A nullable group key over a non-nullable chunk column: the aggregator wraps the chunk's column itself, and the
// same slot is the argument of max(), so the key and the argument share their data column.
TEST_F(AggregatorStreamingSelectionTest, wrapped_nullable_key_that_is_also_the_argument) {
    create_aggregator(_input_slots, {6}, {{"max", 6, TYPE_INT, true}}, false);
    auto make = [](const std::vector<int32_t>& values) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(int_column_of(values), 6);
        return chunk;
    };
    aggregate(make({1, 2}));

    auto chunk = make({1, 3, 2, 4, 5, 3});
    const auto before = snapshot(*chunk);
    auto result = aggregate_with_selection(chunk);

    const std::vector<uint8_t> expected_selection{0, 1, 0, 1, 1, 1};
    ASSERT_EQ(expected_selection, selection());
    const std::vector<std::string> keys{"3", "4", "5", "3"};
    ASSERT_EQ(4u, result->num_rows());
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(before, snapshot(*chunk));
    EXPECT_FALSE(chunk->get_column_by_slot_id(6)->is_nullable());
}

// A constant group key (e.g. a constant column of the chunk) is unpacked into a new column; the chunk's const column
// is not changed. Non-nullable (k4) and nullable (k5) key types.
TEST_F(AggregatorStreamingSelectionTest, const_group_key_is_unpacked_into_a_new_column) {
    for (SlotId key_slot : {7, 8}) {
        create_aggregator(_input_slots, {key_slot}, {{"max", 4, TYPE_INT, true}}, false);
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_const_column<TYPE_INT>(7, 4), key_slot);
        chunk->append_column(NullableColumn::create(int_column_of({1, 2, 3, 4}), null_column_of({0, 1, 0, 0})), 4);
        const auto before = snapshot(*chunk);

        ASSERT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
        const auto& key = _aggregator->_group_by_columns[0];
        EXPECT_FALSE(key->is_constant());
        EXPECT_EQ(key_slot == 8, key->is_nullable());
        const std::vector<std::string> keys{"7", "7", "7", "7"};
        EXPECT_EQ(keys, rows_of(*key));

        auto result = pass_through(chunk);
        ASSERT_EQ(4u, result->num_rows());
        EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
        EXPECT_EQ(rows_of(*chunk->get_column_by_slot_id(4)), rows_of(*result->get_column_by_slot_id(output_slot(1))));

        const auto* const_key = down_cast<const ConstColumn*>(chunk->get_column_by_slot_id(key_slot).get());
        EXPECT_EQ(4u, const_key->size());
        EXPECT_EQ(1u, const_key->data_column()->size());
        EXPECT_EQ(before, snapshot(*chunk));
        close_aggregator();
    }
}

// A NULL constant group key stays const; with a second key, the selection keeps it const with the selected size.
TEST_F(AggregatorStreamingSelectionTest, null_const_group_key_through_selection) {
    create_aggregator(_input_slots, {0, 8}, {{"max", 4, TYPE_INT, true}}, false);
    auto make = [](const std::vector<int32_t>& k1, const std::vector<int32_t>& v3) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(int_column_of(k1), 0);
        chunk->append_column(ColumnHelper::create_const_null_column(k1.size()), 8);
        chunk->append_column(NullableColumn::create(int_column_of(v3), null_column_of(std::vector<uint8_t>(v3.size()))),
                             4);
        return chunk;
    };
    aggregate(make({1, 2, 3}, {1, 2, 3}));

    auto chunk = make({1, 4, 2, 5}, {7, 8, 9, 10});
    const auto before = snapshot(*chunk);
    auto result = aggregate_with_selection(chunk);

    const std::vector<uint8_t> expected_selection{0, 1, 0, 1};
    ASSERT_EQ(expected_selection, selection());
    ASSERT_EQ(2u, result->num_rows());
    const std::vector<std::string> keys{"4", "5"};
    const std::vector<std::string> nulls{"NULL", "NULL"};
    const std::vector<std::string> values{"8", "10"};
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ(nulls, rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(values, rows_of(*result->get_column_by_slot_id(output_slot(2))));
    EXPECT_TRUE(chunk->get_column_by_slot_id(8)->is_constant());
    EXPECT_EQ(4u, chunk->get_column_by_slot_id(8)->size());
    EXPECT_EQ(before, snapshot(*chunk));
}

// A constant second argument (percentile_cont(d1, 0.5)) through the selection path: the passed-through
// intermediate values are those of the selected rows. percentile_cont, not percentile_approx: the test compares
// serialized states byte for byte, and a serialized TDigest has bytes that are never written.
TEST_F(AggregatorStreamingSelectionTest, const_second_argument_through_selection) {
    create_aggregator(_input_slots, {0}, {{"percentile_cont", 9, TYPE_DOUBLE, true, true}}, false);
    auto make = [](const std::vector<int32_t>& k1, const std::vector<double>& d1, const std::vector<uint8_t>& nulls) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(int_column_of(k1), 0);
        auto values = DoubleColumn::create();
        for (auto value : d1) {
            values->append(value);
        }
        chunk->append_column(NullableColumn::create(std::move(values), null_column_of(nulls)), 9);
        return chunk;
    };
    aggregate(make({1, 2}, {1.5, 2.5}, {0, 0}));

    auto chunk = make({1, 3, 2, 4, 5}, {0.5, 3.5, 4.5, 5.5, 6.5}, {0, 0, 0, 1, 0});
    const auto before = snapshot(*chunk);
    auto result = aggregate_with_selection(chunk);

    const std::vector<uint8_t> expected_selection{0, 1, 0, 1, 1};
    ASSERT_EQ(expected_selection, selection());
    ASSERT_EQ(3u, result->num_rows());
    const std::vector<std::string> keys{"3", "4", "5"};
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
    // the same function converting the selected rows directly
    auto selected = make({3, 4, 5}, {3.5, 5.5, 6.5}, {0, 1, 0});
    Columns arguments{selected->get_column_by_slot_id(9), ColumnHelper::create_const_column<TYPE_DOUBLE>(0.5, 3)};
    auto expected = result->get_column_by_slot_id(output_slot(1))->clone_empty();
    _aggregator->_agg_functions[0]->convert_to_serialize_format(_aggregator->_agg_fn_ctxs[0], arguments, 3, expected);
    EXPECT_EQ(rows_of(*expected), rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(before, snapshot(*chunk));
}

// Distinct streaming (group-by columns only): rows whose key is not in the hash set yet are passed through.
TEST_F(AggregatorStreamingSelectionTest, distinct_pass_through_keeps_input_chunk) {
    create_aggregator(_input_slots, {0, 1}, {}, false);
    auto first = make_chunk({1, 2}, {"a", ""}, {0, 1}, {1, 2});
    ASSERT_OK(_aggregator->evaluate_groupby_exprs(first.get()));
    _aggregator->build_hash_set(first->num_rows());

    auto chunk = make_chunk({1, 2, 1, 3, 2}, {"a", "", "b", "a", "c"}, {0, 1, 0, 0, 0}, {1, 2, 3, 4, 5});
    const auto before = snapshot(*chunk);
    ASSERT_OK(_aggregator->evaluate_groupby_exprs(chunk.get()));
    _aggregator->build_hash_set_with_selection(chunk->num_rows());
    const std::vector<uint8_t> expected_selection{0, 0, 1, 1, 1};
    ASSERT_EQ(expected_selection, selection());
    ChunkPtr result = std::make_shared<Chunk>();
    ASSERT_OK(_aggregator->output_chunk_by_streaming_with_selection(chunk.get(), &result));

    ASSERT_EQ(3u, result->num_rows());
    const std::vector<std::string> keys{"1", "3", "2"};
    const std::vector<std::string> strings{"'b'", "'a'", "'c'"};
    EXPECT_EQ(keys, rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ(strings, rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(before, snapshot(*chunk));
}

// A first-value-only function (any_value) through the selection path. The rows that build_hash_map marks for it are
// indexed by input row, so they are not used once the columns hold only the selected rows. The passed-through rows
// carry their own values, and the hash table keeps the first non-NULL value of each group.
TEST_F(AggregatorStreamingSelectionTest, first_value_only_function_through_selection) {
    create_aggregator(_input_slots, {0}, {{"any_value", 4, TYPE_INT, true}}, false);
    auto make = [](const std::vector<int32_t>& keys, const std::vector<int32_t>& values,
                   const std::vector<uint8_t>& nulls) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(int_column_of(keys), 0);
        chunk->append_column(NullableColumn::create(int_column_of(values), null_column_of(nulls)), 4);
        return chunk;
    };
    // group 2 has only a NULL value so far
    aggregate(make({1, 2, 1}, {10, 0, 11}, {0, 1, 0}));

    auto chunk = make({2, 3, 1, 3}, {20, 30, 12, 0}, {0, 0, 0, 1});
    const auto before = snapshot(*chunk);
    auto result = aggregate_with_selection(chunk);
    const std::vector<uint8_t> expected_selection{0, 1, 0, 1};
    ASSERT_EQ(expected_selection, selection());
    EXPECT_FALSE(_aggregator->_new_group_selection_ready);
    ASSERT_EQ(2u, result->num_rows());
    EXPECT_EQ((std::vector<std::string>{"3", "3"}), rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ((std::vector<std::string>{"30", "NULL"}), rows_of(*result->get_column_by_slot_id(output_slot(1))));
    EXPECT_EQ(before, snapshot(*chunk));

    aggregate(make({1, 2, 4}, {13, 21, 40}, {0, 0, 0}));

    ChunkPtr groups = std::make_shared<Chunk>();
    _aggregator->it_hash() = _aggregator->state_allocator().begin();
    ASSERT_OK(_aggregator->convert_hash_map_to_chunk(_aggregator->hash_map_variant().size(), &groups, true));
    std::vector<std::pair<std::string, std::string>> values;
    const auto keys = rows_of(*groups->get_column_by_slot_id(output_slot(0)));
    const auto firsts = rows_of(*groups->get_column_by_slot_id(output_slot(1)));
    for (size_t i = 0; i < keys.size(); i++) {
        values.emplace_back(keys[i], firsts[i]);
    }
    std::sort(values.begin(), values.end());
    const std::vector<std::pair<std::string, std::string>> expected{{"1", "10"}, {"2", "20"}, {"4", "40"}};
    EXPECT_EQ(expected, values);
}

// A NULL key first seen by the selection path is passed through like any other new key. Its group is created by the
// chunk that is aggregated later, whose value any_value must take.
TEST_F(AggregatorStreamingSelectionTest, first_null_key_through_selection) {
    create_aggregator(_input_slots, {3}, {{"any_value", 4, TYPE_INT, true}}, false);
    auto make = [](const std::vector<int32_t>& keys, const std::vector<uint8_t>& key_nulls,
                   const std::vector<int32_t>& values, const std::vector<uint8_t>& value_nulls) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(NullableColumn::create(int_column_of(keys), null_column_of(key_nulls)), 3);
        chunk->append_column(NullableColumn::create(int_column_of(values), null_column_of(value_nulls)), 4);
        return chunk;
    };
    aggregate(make({1}, {0}, {10}, {0}));

    auto result = aggregate_with_selection(make({1, 0}, {0, 1}, {11, 0}, {0, 1}));
    EXPECT_EQ((std::vector<uint8_t>{0, 1}), selection());
    ASSERT_EQ(1u, result->num_rows());
    EXPECT_EQ((std::vector<std::string>{"NULL"}), rows_of(*result->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ((std::vector<std::string>{"NULL"}), rows_of(*result->get_column_by_slot_id(output_slot(1))));

    aggregate(make({0}, {1}, {99}, {0}));
    _aggregator->set_ht_eos();
    ChunkPtr groups = std::make_shared<Chunk>();
    _aggregator->it_hash() = _aggregator->state_allocator().begin();
    ASSERT_OK(_aggregator->convert_hash_map_to_chunk(16, &groups, true));
    EXPECT_EQ((std::vector<std::string>{"1", "NULL"}), rows_of(*groups->get_column_by_slot_id(output_slot(0))));
    EXPECT_EQ((std::vector<std::string>{"10", "99"}), rows_of(*groups->get_column_by_slot_id(output_slot(1))));
}

// The ADJUST state of AUTO looks the keys of a chunk up, then aggregates the whole chunk or passes it through. The
// lookup must not create the group of a NULL key: any_value would skip its rows, or the table would output it empty.
TEST_F(AggregatorStreamingSelectionTest, auto_adjust_first_null_key) {
    auto make = [](const std::vector<int32_t>& keys, const std::vector<uint8_t>& key_nulls,
                   const std::vector<int32_t>& values) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(NullableColumn::create(int_column_of(keys), null_column_of(key_nulls)), 3);
        chunk->append_column(int_column_of(values), 7);
        return chunk;
    };
    using Rows = std::vector<std::vector<std::string>>;
    for (bool pass_through : {false, true}) {
        SCOPED_TRACE(pass_through);
        create_aggregator(_input_slots, {3}, {{"any_value", 7, TYPE_INT, false}}, false);
        aggregate(make({1, 2}, {0, 0}, {10, 20}));

        std::vector<RuntimeFilterBuildDescriptor*> no_runtime_filters;
        pipeline::AggregateStreamingSinkOperatorFactory factory(1, 1, nullptr, no_runtime_filters);
        pipeline::AggregateStreamingSinkOperator sink(&factory, 1, 1, 0, _aggregator);
        sink._auto_state = AggrAutoState::ADJUST;
        // 19 of the 20 rows have a known key, or none has one. The last key is NULL.
        std::vector<int32_t> keys(20, 1);
        std::vector<int32_t> values(20, 11);
        std::vector<uint8_t> key_nulls(20, 0);
        if (pass_through) {
            std::iota(keys.begin(), keys.end(), 100);
        }
        key_nulls.back() = 1;
        values.back() = 99;
        ASSERT_OK(sink.push_chunk(_state.get(), make(keys, key_nulls, values)));

        ASSERT_EQ(pass_through, !_aggregator->is_chunk_buffer_empty());
        if (pass_through) {
            EXPECT_EQ(20, _aggregator->poll_chunk_buffer()->num_rows());
        }
        _aggregator->set_ht_eos();
        ChunkPtr groups = std::make_shared<Chunk>();
        _aggregator->it_hash() = _aggregator->state_allocator().begin();
        ASSERT_OK(_aggregator->convert_hash_map_to_chunk(16, &groups, true));
        Rows rows;
        for (size_t i = 0; i < groups->num_rows(); i++) {
            rows.push_back({groups->get_column_by_slot_id(output_slot(0))->debug_item(i),
                            groups->get_column_by_slot_id(output_slot(1))->debug_item(i)});
        }
        std::sort(rows.begin(), rows.end());
        Rows expected{{"1", "10"}, {"2", "20"}};
        if (!pass_through) {
            expected.push_back({"NULL", "99"});
        }
        EXPECT_EQ(expected, rows);
        close_aggregator();
    }
}

} // namespace starrocks
