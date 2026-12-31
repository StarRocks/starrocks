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

#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "common/config_scan_io_fwd.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/load/stream_load_pipe.h"
#include "compute_env/query/scan_conjuncts_manager.h"
#include "exec/tablet_scanner.h"
#include "exprs/binary_predicate.h"
#include "exprs/column_ref.h"
#include "exprs/in_const_predicate.hpp"
#include "formats/parquet/parquet_test_util/util.h"
#include "runtime/runtime_filter.h"
#include "runtime/runtime_state.h"
#include "storage/predicate_parser.h"
#include "testutil/column_test_helper.h"
#include "testutil/exprs_test_helper.h"
#include "testutil/schema_test_helper.h"

namespace starrocks {
class ChunkPredicateBuilderTest : public testing::Test {
public:
    void SetUp() override {
        _int_tablet_schema = SchemaTestHelper::gen_schema_of_dup(TYPE_INT, 1, 3, 1);
        _date_tablet_schema = SchemaTestHelper::gen_schema_of_dup(TYPE_DATE, 1, 3, 1);

        _int_pred_parser = _pool.add(new OlapPredicateParser(_int_tablet_schema));
        _date_pred_parser = _pool.add(new OlapPredicateParser(_date_tablet_schema));

        _opts.runtime_state = &_runtime_state;
        _opts.obj_pool = &_pool;
        _opts.pred_tree_params.enable_or = true;
        _opts.key_column_names = &_key_column_names;
        _opts.conjunct_ctxs_ptr = &_expr_ctxs;
        _fragment_dict_state = std::make_unique<FragmentDictState>();
        _runtime_state.set_fragment_dict_state(_fragment_dict_state.get());
    }

protected:
    template <LogicalType Type>
    StatusOr<RuntimeFilterProbeDescriptor*> _gen_runtime_filter_desc(SlotId slot_id);
    StatusOr<RuntimeFilterProbeDescriptor*> _gen_typed_runtime_filter_desc(SlotId slot_id,
                                                                           TRuntimeFilterBuildType::type filter_type);
    StatusOr<RuntimeFilterProbeCollector*> _gen_runtime_filter_collector(SlotId slot_id, bool has_null);
    StatusOr<RuntimeFilterProbeCollector*> _gen_varchar_runtime_filter_collector(SlotId slot_id, bool has_null);
    template <bool IsMin>
    StatusOr<RuntimeFilterProbeCollector*> _gen_range_runtime_filter_collector(SlotId slot_id, bool has_null);

    ScanConjunctsManagerOptions _opts;
    RuntimeState _runtime_state;
    std::unique_ptr<FragmentDictState> _fragment_dict_state;
    ObjectPool _pool;
    std::vector<std::string> _key_column_names;

    TabletSchemaSPtr _int_tablet_schema;
    TabletSchemaSPtr _date_tablet_schema;

    OlapPredicateParser* _int_pred_parser;
    OlapPredicateParser* _date_pred_parser;

    std::vector<TExpr> _texprs;
    std::vector<ExprContext*> _expr_ctxs;
    ColumnPredicatePtrs _predicate_free_pool;
    std::vector<BoxedExprContext> _expr_containers;
};

static TExprNode create_compound_pred_node(TExprOpcode::type opcode) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::COMPOUND_PRED);
    node.__set_num_children(2);
    node.__set_opcode(opcode);
    node.__set_child_type(TPrimitiveType::BOOLEAN);
    node.__set_type(TYPE_BOOLEAN_DESC.to_thrift());
    node.__set_is_nullable(true);
    return node;
}

static void append_int_eq_pred(std::vector<TExprNode>* nodes, SlotId slot_id, int32_t value) {
    nodes->emplace_back(ExprsTestHelper::create_binary_pred_node(TPrimitiveType::INT, TExprOpcode::EQ));
    nodes->emplace_back(ExprsTestHelper::create_slot_expr_node_t<TYPE_INT>(0, slot_id, true));
    nodes->emplace_back(ExprsTestHelper::create_literal<TYPE_INT, int32_t>(value, false));
}

static TExpr create_or_pred_with_false_and_branch(SlotId slot_id) {
    TExpr texpr;
    texpr.nodes.emplace_back(create_compound_pred_node(TExprOpcode::COMPOUND_OR));
    texpr.nodes.emplace_back(create_compound_pred_node(TExprOpcode::COMPOUND_OR));
    append_int_eq_pred(&texpr.nodes, slot_id, 1);
    append_int_eq_pred(&texpr.nodes, slot_id, 2);
    texpr.nodes.emplace_back(create_compound_pred_node(TExprOpcode::COMPOUND_AND));
    append_int_eq_pred(&texpr.nodes, slot_id, 1);
    append_int_eq_pred(&texpr.nodes, slot_id, 2);
    return texpr;
}

// Appends `slot IN (NULL, NULL)`.
static void append_int_in_all_null_pred(std::vector<TExprNode>* nodes, SlotId slot_id) {
    nodes->emplace_back(ExprsTestHelper::create_in_pred_node<TYPE_INT>(3));
    nodes->emplace_back(ExprsTestHelper::create_slot_expr_node_t<TYPE_INT>(0, slot_id, true));
    nodes->emplace_back(ExprsTestHelper::create_null_literal<TYPE_INT>());
    nodes->emplace_back(ExprsTestHelper::create_null_literal<TYPE_INT>());
}

// (slot IN (NULL, NULL) AND slot = 1) OR slot = 2
static TExpr create_or_pred_with_in_all_null_and_branch(SlotId slot_id) {
    TExpr texpr;
    texpr.nodes.emplace_back(create_compound_pred_node(TExprOpcode::COMPOUND_OR));
    texpr.nodes.emplace_back(create_compound_pred_node(TExprOpcode::COMPOUND_AND));
    append_int_in_all_null_pred(&texpr.nodes, slot_id);
    append_int_eq_pred(&texpr.nodes, slot_id, 1);
    append_int_eq_pred(&texpr.nodes, slot_id, 2);
    return texpr;
}

// slot IN (NULL, NULL) OR slot = 2
static TExpr create_or_pred_with_in_all_null_branch(SlotId slot_id) {
    TExpr texpr;
    texpr.nodes.emplace_back(create_compound_pred_node(TExprOpcode::COMPOUND_OR));
    append_int_in_all_null_pred(&texpr.nodes, slot_id);
    append_int_eq_pred(&texpr.nodes, slot_id, 2);
    return texpr;
}

template <LogicalType Type>
StatusOr<RuntimeFilterProbeDescriptor*> ChunkPredicateBuilderTest::_gen_runtime_filter_desc(SlotId slot_id) {
    TRuntimeFilterDescription tRuntimeFilterDescription;
    tRuntimeFilterDescription.__set_filter_id(1);
    tRuntimeFilterDescription.__set_has_remote_targets(false);
    tRuntimeFilterDescription.__set_build_plan_node_id(1);
    tRuntimeFilterDescription.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
    tRuntimeFilterDescription.__set_filter_type(TRuntimeFilterBuildType::JOIN_FILTER);

    TExpr col_ref = ExprsTestHelper::create_column_ref_t_expr<Type>(slot_id, true);
    tRuntimeFilterDescription.__isset.plan_node_id_to_target_expr = true;
    tRuntimeFilterDescription.plan_node_id_to_target_expr.emplace(1, col_ref);

    auto* runtime_filter_desc = _pool.add(new RuntimeFilterProbeDescriptor());
    RETURN_IF_ERROR(runtime_filter_desc->init(&_pool, tRuntimeFilterDescription, 1, &_runtime_state));

    return runtime_filter_desc;
}

StatusOr<RuntimeFilterProbeCollector*> ChunkPredicateBuilderTest::_gen_runtime_filter_collector(SlotId slot_id,
                                                                                                bool has_null) {
    auto* rf = _pool.add(new ComposedRuntimeBloomFilter<TYPE_INT>());
    rf->insert(10);
    rf->insert(20);
    if (has_null) {
        rf->insert_null();
    }

    ASSIGN_OR_RETURN(auto* rf_desc, _gen_runtime_filter_desc<TYPE_INT>(slot_id));
    rf_desc->set_runtime_filter(rf);

    auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
    rf_collector->add_descriptor(rf_desc);

    return rf_collector;
}

StatusOr<RuntimeFilterProbeCollector*> ChunkPredicateBuilderTest::_gen_varchar_runtime_filter_collector(SlotId slot_id,
                                                                                                        bool has_null) {
    auto* rf = _pool.add(new ComposedRuntimeBloomFilter<TYPE_VARCHAR>());
    rf->insert(Slice("111"));
    rf->insert(Slice("222"));
    if (has_null) {
        rf->insert_null();
    }

    ASSIGN_OR_RETURN(auto* rf_desc, _gen_runtime_filter_desc<TYPE_VARCHAR>(slot_id));
    rf_desc->set_runtime_filter(rf);

    auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
    rf_collector->add_descriptor(rf_desc);

    return rf_collector;
}

template <bool IsMin>
StatusOr<RuntimeFilterProbeCollector*> ChunkPredicateBuilderTest::_gen_range_runtime_filter_collector(SlotId slot_id,
                                                                                                      bool has_null) {
    auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<IsMin>(&_pool, 10, false);
    if (has_null) {
        rf->insert_null();
    }

    ASSIGN_OR_RETURN(auto* rf_desc, _gen_runtime_filter_desc<TYPE_INT>(slot_id));
    rf_desc->set_runtime_filter(rf);

    auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
    rf_collector->add_descriptor(rf_desc);

    return rf_collector;
}

StatusOr<RuntimeFilterProbeDescriptor*> ChunkPredicateBuilderTest::_gen_typed_runtime_filter_desc(
        SlotId slot_id, TRuntimeFilterBuildType::type filter_type) {
    TRuntimeFilterDescription desc;
    desc.__set_filter_id(1);
    desc.__set_has_remote_targets(false);
    desc.__set_build_plan_node_id(1);
    desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
    desc.__set_filter_type(filter_type);

    TExpr col_ref = ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(slot_id, true);
    desc.__isset.plan_node_id_to_target_expr = true;
    desc.__set_plan_node_id_to_target_expr({{1, col_ref}});

    auto* rf_desc = _pool.add(new RuntimeFilterProbeDescriptor());
    RETURN_IF_ERROR(rf_desc->init(&_pool, desc, 1, &_runtime_state));
    return rf_desc;
}

TEST_F(ChunkPredicateBuilderTest, normalized_in_has_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    std::vector<int32_t> values{1, 3, 5, 7, 9};
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_INT, int32_t>(slot_id, values, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[{\"pred\":\"((columnId=1)IN(9,5,1,7,3))\"}]}");
}

TEST_F(ChunkPredicateBuilderTest, normalized_in_has_null_larger_than_1024) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    std::vector<int32_t> values;
    for (int32_t i = 0; i < 2048; i++) {
        values.emplace_back(i);
    }
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_INT, int32_t>(slot_id, values, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

TEST_F(ChunkPredicateBuilderTest, normalized_in_has_null_null_equal) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    std::vector<int32_t> values{1, 3, 5, 7, 9};
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_INT, int32_t>(slot_id, values, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    auto* in_const_expr = reinterpret_cast<VectorizedInConstPredicate<TYPE_INT>*>(_expr_ctxs[0]->root());
    in_const_expr->set_eq_null(true);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

TEST_F(ChunkPredicateBuilderTest, normalized_in_has_null_date) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_DATE_DESC, 1}, {"c2", TYPE_DATE_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_DATE, std::string>(
            slot_id, {"2014-01-01", "2014-01-02", "2014-01-03"}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_date_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[{\"pred\":\"((columnId=1)IN(2014-01-01,2014-01-02,2014-01-03))\"}]}");
}

TEST_F(ChunkPredicateBuilderTest, normalized_in_has_null_date_null_equal) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_DATE_DESC, 1}, {"c2", TYPE_DATE_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_DATE, std::string>(
            slot_id, {"2014-01-01", "2014-01-02", "2014-01-03"}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    auto* in_const_expr = reinterpret_cast<VectorizedInConstPredicate<TYPE_DATE>*>(_expr_ctxs[0]->root());
    in_const_expr->set_eq_null(true);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_date_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

TEST_F(ChunkPredicateBuilderTest, normalize_or_in_has_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_binary_pred_texpr<TYPE_INT, int32_t>(slot_id, 10));
    _texprs.emplace_back(ExprsTestHelper::create_not_in_pred_texpr<TYPE_INT, int32_t>(
            slot_id, std::vector<int32_t>{1, 3, 5, 7, 9}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 2);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[1]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::OR> builder(_opts, _expr_containers, false);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"or\":[{\"pred\":\"(columnId(1)>10)\"}]}");
}

TEST_F(ChunkPredicateBuilderTest, normalize_or_in_has_null_date) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_DATE_DESC, 1}, {"c2", TYPE_DATE_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_binary_pred_texpr<TYPE_DATE, std::string>(slot_id, "2023-01-02"));
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_DATE, std::string>(
            slot_id, {"2014-01-01", "2014-01-02", "2014-01-03"}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 2);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[1]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::OR> builder(_opts, _expr_containers, false);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_FALSE(normalized);
}

TEST_F(ChunkPredicateBuilderTest, normalized_not_in_has_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_not_in_pred_texpr<TYPE_INT, int32_t>(slot_id, {1, 3, 5, 7, 9}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    auto ret = builder.parse_conjuncts();
    ASSERT_TRUE(ret.status().is_end_of_file());
}

TEST_F(ChunkPredicateBuilderTest, normalized_not_in_has_null_larger_than_1024) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    std::vector<int32_t> values;
    for (int32_t i = 0; i < 2048; i++) {
        values.emplace_back(i);
    }

    _texprs.emplace_back(ExprsTestHelper::create_not_in_pred_texpr<TYPE_INT, int32_t>(slot_id, values, false));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

TEST_F(ChunkPredicateBuilderTest, normalize_or_not_in_has_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_binary_pred_texpr<TYPE_INT, int32_t>(slot_id, 10));
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_INT, int32_t>(
            slot_id, std::vector<int32_t>{1, 3, 5, 7, 9}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 2);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[1]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::OR> builder(_opts, _expr_containers, false);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_FALSE(normalized);
}

TEST_F(ChunkPredicateBuilderTest, normalize_or_not_in_has_null_date) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_DATE_DESC, 1}, {"c2", TYPE_DATE_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_binary_pred_texpr<TYPE_DATE, std::string>(slot_id, "2023-01-02"));
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_DATE, std::string>(
            slot_id, {"2014-01-01", "2014-01-02", "2014-01-03"}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 2);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[1]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::OR> builder(_opts, _expr_containers, false);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_FALSE(normalized);
}

TEST_F(ChunkPredicateBuilderTest, normalize_or_with_false_and_branch) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(create_or_pred_with_false_and_branch(slot_id));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);
    ASSERT_FALSE(builder.is_pred_normalized(0));

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

// `c1 IN (NULL, NULL)` is never true, so the scan ends instead of reading every row.
TEST_F(ChunkPredicateBuilderTest, normalized_in_all_null_is_eof) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    TExpr texpr;
    append_int_in_all_null_pred(&texpr.nodes, slot_id);
    _texprs.emplace_back(std::move(texpr));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    auto ret = builder.parse_conjuncts();
    ASSERT_TRUE(ret.status().is_end_of_file()) << ret.status();
}

TEST_F(ChunkPredicateBuilderTest, normalized_in_all_null_date_is_eof) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_DATE_DESC, 1}, {"c2", TYPE_DATE_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_DATE, std::string>(slot_id, {}, true));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    auto ret = builder.parse_conjuncts();
    ASSERT_TRUE(ret.status().is_end_of_file()) << ret.status();
}

// Under OR the always-false branch must not end the scan: `(c1 IN (NULL, NULL) AND c1 = 1) OR c1 = 2`
// keeps the rows where c1 = 2. The OR is left unnormalized and evaluated as an expression.
TEST_F(ChunkPredicateBuilderTest, normalize_or_with_in_all_null_and_branch) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(create_or_pred_with_in_all_null_and_branch(slot_id));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);
    ASSERT_FALSE(builder.is_pred_normalized(0));

    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

// `c1 IN (NULL, NULL) OR c1 = 2`: same, the scan must not end.
TEST_F(ChunkPredicateBuilderTest, normalize_or_with_in_all_null_branch) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    _texprs.emplace_back(create_or_pred_with_in_all_null_branch(slot_id));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);
    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);
    ASSERT_FALSE(builder.is_pred_normalized(0));
}

TEST_F(ChunkPredicateBuilderTest, rt_has_no_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    auto ret1 = _gen_runtime_filter_collector(slot_id, false);
    ASSERT_TRUE(ret1.ok());

    _opts.runtime_filters = ret1.value();

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);

    auto ret2 = builder.parse_conjuncts();
    ASSERT_TRUE(ret1.ok());
    ASSERT_TRUE(ret2.value());

    auto ret3 = builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret3.ok());
    ASSERT_EQ(ret3.value().debug_string(),
              "{\"and\":[{\"pred\":\"(columnId(1)>=10)\"},{\"pred\":\"(columnId(1)<=20)\"}]}");
}

TEST_F(ChunkPredicateBuilderTest, rt_has_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    ASSIGN_OR_ASSERT_FAIL(auto* rf, _gen_runtime_filter_collector(slot_id, true));

    _opts.runtime_filters = rf;

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);

    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    auto ret3 = builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret3.ok());
    ASSERT_EQ(ret3.value().debug_string(),
              "{\"and\":[{\"or\":[{\"pred\":\"(ColumnId(1) IS "
              "NULL)\"},{\"and\":[{\"pred\":\"(columnId(1)>=10)\"},{\"pred\":\"(columnId(1)<=20)\"}]}]}]}");
}

// An IN list over the strings of a dictionary encoded column, too long for normalize_in_or_equal_predicate,
// reaches the join runtime filter pass unnormalized. That pass maps the column through the dictionary, so it
// must not read this predicate as one over dictionary codes.
TEST_F(ChunkPredicateBuilderTest, varchar_long_in_on_dict_column_is_not_read_as_codes) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC, 1}, {"c2", TYPE_VARCHAR_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    std::vector<std::string> dict_words;
    for (int i = 0; i < 50; i++) {
        dict_words.emplace_back("k" + std::to_string(i));
    }
    GlobalDictMap forward;
    RGlobalDictMap reverse;
    for (size_t i = 0; i < dict_words.size(); i++) {
        auto code = static_cast<int32_t>(i + 1);
        forward.emplace(Slice(dict_words[i]), code);
        reverse.emplace(code, Slice(dict_words[i]));
    }
    _fragment_dict_state->mutable_query_global_dicts()->emplace(slot_id,
                                                                std::make_pair(std::move(forward), std::move(reverse)));

    std::vector<std::string> values;
    for (int i = 0; i < 2048; i++) {
        values.emplace_back("k" + std::to_string(i));
    }
    _texprs.emplace_back(ExprsTestHelper::create_in_pred_texpr<TYPE_VARCHAR, std::string>(slot_id, values, false));
    ASSERT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &_texprs, &_expr_ctxs));
    ASSERT_EQ(_expr_ctxs.size(), 1);

    _expr_containers.emplace_back(BoxedExprContext(_expr_ctxs[0]));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);

    // Too long to become a column range, so nothing is pushed down; the conjunct is evaluated as it is.
    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[]}");
}

TEST_F(ChunkPredicateBuilderTest, varchar_rt_has_no_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC, 1}, {"c2", TYPE_VARCHAR_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    auto ret1 = _gen_varchar_runtime_filter_collector(slot_id, false);
    ASSERT_TRUE(ret1.ok());

    _opts.runtime_filters = ret1.value();

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);

    auto ret2 = builder.parse_conjuncts();
    ASSERT_TRUE(ret1.ok());
    ASSERT_TRUE(ret2.value());

    auto ret3 = builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret3.ok());
    ASSERT_EQ(ret3.value().debug_string(),
              "{\"and\":[{\"pred\":\"(columnId(1)>=111)\"},{\"pred\":\"(columnId(1)<=222)\"}]}");
}

TEST_F(ChunkPredicateBuilderTest, varchar_rt_has_null) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC, 1}, {"c2", TYPE_VARCHAR_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    auto ret1 = _gen_varchar_runtime_filter_collector(slot_id, true);
    ASSERT_TRUE(ret1.ok());

    _opts.runtime_filters = ret1.value();

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);

    auto ret2 = builder.parse_conjuncts();
    ASSERT_TRUE(ret1.ok());
    ASSERT_TRUE(ret2.value());

    auto ret3 = builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret3.ok());
    ASSERT_EQ(ret3.value().debug_string(),
              "{\"and\":[{\"or\":[{\"pred\":\"(ColumnId(1) IS "
              "NULL)\"},{\"and\":[{\"pred\":\"(columnId(1)>=111)\"},{\"pred\":\"(columnId(1)<=222)\"}]}]}]}");
}

namespace {
// A constant expression whose result is a plain one-row column rather than a ConstColumn, the way
// get_query_profile(last_query_id()) evaluates.
class PlainColumnConstExpr final : public Expr {
public:
    PlainColumnConstExpr(const TypeDescriptor& type, ColumnPtr column) : Expr(type), _column(std::move(column)) {}

    Expr* clone(ObjectPool* pool) const override { return pool->add(new PlainColumnConstExpr(*this)); }
    StatusOr<ColumnPtr> evaluate_checked(ExprContext*, Chunk*) override { return _column; }
    bool is_constant() const override { return true; }

private:
    ColumnPtr _column;
};
} // namespace

// `c1 > <constant>` where the constant evaluates to a plain column is still a column range on c1.
TEST_F(ChunkPredicateBuilderTest, varchar_binary_pred_with_plain_column_constant) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC, 1}, {"c2", TYPE_VARCHAR_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    auto value = BinaryColumn::create();
    value->append(Slice("U1"));
    ASSERT_FALSE(value->is_constant());
    ASSERT_FALSE(value->is_nullable());

    TExprNode gt_node;
    gt_node.__set_node_type(TExprNodeType::BINARY_PRED);
    gt_node.__set_opcode(TExprOpcode::GT);
    gt_node.__set_num_children(2);
    gt_node.__set_child_type(TPrimitiveType::VARCHAR);
    gt_node.__set_type(TYPE_BOOLEAN_DESC.to_thrift());
    gt_node.__set_is_nullable(true);
    Expr* gt = _pool.add(VectorizedBinaryPredicateFactory::from_thrift(gt_node));
    gt->add_child(_pool.add(new ColumnRef(TYPE_VARCHAR_DESC, slot_id)));
    gt->add_child(_pool.add(new PlainColumnConstExpr(TYPE_VARCHAR_DESC, std::move(value))));

    auto* ctx = _pool.add(new ExprContext(gt));
    ASSERT_OK(ctx->prepare(&_runtime_state));
    ASSERT_OK(ctx->open(&_runtime_state));
    _expr_containers.emplace_back(BoxedExprContext(ctx));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);
    ASSIGN_OR_ASSERT_FAIL(auto normalized, builder.parse_conjuncts());
    ASSERT_TRUE(normalized);
    ASSERT_TRUE(builder.is_pred_normalized(0));

    auto varchar_schema = SchemaTestHelper::gen_schema_of_dup(TYPE_VARCHAR, 1, 3, 1);
    OlapPredicateParser varchar_pred_parser(varchar_schema);
    ASSIGN_OR_ASSERT_FAIL(auto pred, builder.get_predicate_tree_root(&varchar_pred_parser, _predicate_free_pool));
    ASSERT_EQ(pred.debug_string(), "{\"and\":[{\"pred\":\"(columnId(1)>U1)\"}]}");
}

TEST_F(ChunkPredicateBuilderTest, range_rt_has_null_min) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    auto ret1 = _gen_range_runtime_filter_collector<true>(slot_id, true);
    ASSERT_TRUE(ret1.ok());

    _opts.runtime_filters = ret1.value();

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);

    auto ret2 = builder.parse_conjuncts();
    ASSERT_TRUE(ret1.ok());
    ASSERT_TRUE(ret2.value());

    auto ret3 = builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret3.ok());
    ASSERT_EQ(
            ret3.value().debug_string(),
            "{\"and\":[{\"or\":[{\"pred\":\"(ColumnId(1) IS NULL)\"},{\"and\":[{\"pred\":\"(columnId(1)>10)\"}]}]}]}");
}

TEST_F(ChunkPredicateBuilderTest, range_rt_has_null_max) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    auto ret1 = _gen_range_runtime_filter_collector<false>(slot_id, true);
    ASSERT_TRUE(ret1.ok());

    _opts.runtime_filters = ret1.value();

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, _expr_containers, true);

    auto ret2 = builder.parse_conjuncts();
    ASSERT_TRUE(ret1.ok());
    ASSERT_TRUE(ret2.value());

    auto ret3 = builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret3.ok());
    ASSERT_EQ(
            ret3.value().debug_string(),
            "{\"and\":[{\"or\":[{\"pred\":\"(ColumnId(1) IS NULL)\"},{\"and\":[{\"pred\":\"(columnId(1)<10)\"}]}]}]}");
}

TEST_F(ChunkPredicateBuilderTest, in_runtime_filter_has_null) {
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    RuntimeFilterProbeCollector collector;
    _opts.runtime_filters = &collector;

    ColumnRef* col_ref = _pool.add(new ColumnRef(TYPE_INT_DESC, 1));
    VectorizedInConstPredicateBuilder builder(&_runtime_state, &_pool, col_ref);
    builder.set_null_in_set(true);
    builder.use_as_join_runtime_filter();
    Status st = builder.create();

    std::vector<int32_t> values{1, 3, 5, 7, 9};
    ColumnPtr col = ColumnTestHelper::build_column(values);
    builder.add_values(col, 0);

    ExprContext* expr_ctx = builder.get_in_const_predicate();

    _expr_containers.emplace_back(BoxedExprContext(expr_ctx));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> pred_builder(_opts, _expr_containers, true);
    auto ret = pred_builder.parse_conjuncts();
    ASSERT_TRUE(ret.ok());
    ASSERT_TRUE(ret.value());

    auto ret2 = pred_builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret2.ok());
    ASSERT_EQ(ret2.value().debug_string(),
              "{\"and\":[{\"or\":[{\"pred\":\"((columnId=1)IN(9,5,1,7,3))\"},{\"pred\":\"(ColumnId(1) IS NULL)\"}]}]}");
}

TEST_F(ChunkPredicateBuilderTest, in_runtime_filter_has_no_null) {
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    RuntimeFilterProbeCollector collector;
    _opts.runtime_filters = &collector;

    ColumnRef* col_ref = _pool.add(new ColumnRef(TYPE_INT_DESC, 1));
    VectorizedInConstPredicateBuilder builder(&_runtime_state, &_pool, col_ref);
    builder.use_as_join_runtime_filter();
    Status st = builder.create();

    std::vector<int32_t> values{1, 3, 5, 7, 9};
    ColumnPtr col = ColumnTestHelper::build_column(values);
    builder.add_values(col, 0);

    ExprContext* expr_ctx = builder.get_in_const_predicate();

    _expr_containers.emplace_back(BoxedExprContext(expr_ctx));

    ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> pred_builder(_opts, _expr_containers, true);
    auto ret = pred_builder.parse_conjuncts();
    ASSERT_TRUE(ret.ok());
    ASSERT_TRUE(ret.value());

    auto ret2 = pred_builder.get_predicate_tree_root(_int_pred_parser, _predicate_free_pool);
    ASSERT_TRUE(ret2.ok());
    ASSERT_EQ(ret2.value().debug_string(), "{\"and\":[{\"pred\":\"((columnId=1)IN(9,5,1,7,3))\"}]}");
}

static TExprNode varchar_literal(const std::string& value) {
    return ExprsTestHelper::create_literal<TYPE_VARCHAR, std::string>(value, false);
}

static TExpr either(const TExpr& lhs, const TExpr& rhs) {
    TExpr expr;
    expr.nodes.push_back(create_compound_pred_node(TExprOpcode::COMPOUND_OR));
    expr.nodes.insert(expr.nodes.end(), lhs.nodes.begin(), lhs.nodes.end());
    expr.nodes.insert(expr.nodes.end(), rhs.nodes.begin(), rhs.nodes.end());
    return expr;
}

// `c MATCH 'query'` on the VARCHAR slot `c` (id 1).
static TExpr match_expr(const std::string& query) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_EXPR);
    node.__set_opcode(TExprOpcode::MATCH);
    node.__set_type(TypeDescriptor(TYPE_BOOLEAN).to_thrift());
    node.__set_num_children(2);
    node.__set_is_nullable(true);
    TExpr expr;
    expr.nodes.push_back(node);
    expr.nodes.push_back(ExprsTestHelper::create_slot_expr_node_t<TYPE_VARCHAR>(0, 1, true));
    expr.nodes.push_back(varchar_literal(query));
    return expr;
}

// `leaves[0] OR leaves[1] OR ...`, a left-deep tree of binary ORs as the FE sends it.
static TExpr any_of_exprs(const std::vector<TExpr>& leaves) {
    // In preorder a left-deep binary OR has all its OR nodes first, then the leaves in input order.
    TExpr expr;
    size_t node_count = leaves.size() - 1;
    for (const auto& leaf : leaves) {
        node_count += leaf.nodes.size();
    }
    expr.nodes.reserve(node_count);
    for (size_t k = 1; k < leaves.size(); ++k) {
        expr.nodes.push_back(create_compound_pred_node(TExprOpcode::COMPOUND_OR));
    }
    for (const auto& leaf : leaves) {
        expr.nodes.insert(expr.nodes.end(), leaf.nodes.begin(), leaf.nodes.end());
    }
    return expr;
}

// An OR of more than max_pushdown_or_predicates MATCHes is pushed down: only the inverted index evaluates a MATCH, so
// left above the scan it fails the query. An OR without a MATCH stays bound by the limit.
TEST_F(ChunkPredicateBuilderTest, or_holding_match_pushed_down_beyond_or_limit) {
    parquet::Utils::SlotDesc slot_descs[] = {
            {"c", TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH), 1},
            {"i", TypeDescriptor(TYPE_INT), 2},
            {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);
    _opts.enable_column_expr_predicate = true;

    const auto match_or = [](int n) {
        std::vector<TExpr> leaves;
        for (int k = 0; k < n; k++) {
            leaves.push_back(match_expr("w" + std::to_string(k)));
        }
        return any_of_exprs(leaves);
    };
    const auto eq_or = [](int n) {
        std::vector<TExpr> leaves(n);
        for (int k = 0; k < n; k++) {
            append_int_eq_pred(&leaves[k].nodes, 2, k);
        }
        return any_of_exprs(leaves);
    };
    const auto pushed_down = [&](std::vector<TExpr> texprs) {
        std::vector<ExprContext*> ctxs;
        EXPECT_OK(ExprsTestHelper::create_and_open_conjunct_ctxs(&_pool, &_runtime_state, &texprs, &ctxs));
        std::vector<BoxedExprContext> containers(ctxs.begin(), ctxs.end());
        ChunkPredicateBuilder<BoxedExprContext, CompoundNodeType::AND> builder(_opts, containers, true);
        EXPECT_OK(builder.parse_conjuncts().status());
        std::vector<bool> pushed;
        for (size_t i = 0; i < containers.size(); i++) {
            pushed.push_back(builder.is_pred_normalized(i));
        }
        return pushed;
    };

    const int limit = _opts.pred_tree_params.max_pushdown_or_predicates;
    const int over = limit + 6;
    EXPECT_EQ(std::vector<bool>({true}), pushed_down({match_or(over)}));
    EXPECT_EQ(std::vector<bool>({true}), pushed_down({match_or(588)}));
    EXPECT_EQ(std::vector<bool>({true}), pushed_down({either(eq_or(over), match_expr("x"))}));

    // Without a MATCH the limit holds, for one OR or several together.
    EXPECT_EQ(std::vector<bool>({true}), pushed_down({eq_or(8)}));
    EXPECT_EQ(std::vector<bool>({false}), pushed_down({eq_or(over)}));
    EXPECT_EQ(std::vector<bool>({false, false}), pushed_down({eq_or(limit / 2 + 1), eq_or(limit / 2 + 1)}));

    // An OR holding a MATCH stays pushed down when those without one are undone, before or after it.
    EXPECT_EQ(std::vector<bool>({false, true, false}),
              pushed_down({eq_or(limit / 2 + 1), match_or(over), eq_or(limit / 2 + 1)}));
    EXPECT_EQ(std::vector<bool>({false, true}), pushed_down({eq_or(over), match_or(over)}));
}

TEST_F(ChunkPredicateBuilderTest, topn_runtime_filter_pushdown_and_placeholder) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);
    const_cast<TQueryOptions&>(_runtime_state.query_options()).__set_enable_join_runtime_filter_pushdown(true);

    // Subcase 1: TOPN_FILTER unarrived at parse_conjuncts() time, then published before get_runtime_filter_predicates().
    {
        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        ASSERT_TRUE(rf_desc->is_stream_build_filter());
        ASSERT_TRUE(rf_desc->is_topn_filter());

        auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector->add_descriptor(rf_desc);
        _opts.runtime_filters = rf_collector;

        ScanConjunctsManager mgr(_opts);
        ASSERT_OK(mgr.parse_conjuncts());
        ASSERT_EQ(mgr.unarrived_runtime_filters().unarrived_runtime_filters.size(), 1);

        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&_pool, 10, false);
        rf_desc->set_runtime_filter(rf);

        ASSIGN_OR_ASSERT_FAIL(auto pred_tree, mgr.get_predicate_tree(_int_pred_parser, _predicate_free_pool));
        ASSERT_EQ(pred_tree.root().debug_string(), "{\"and\":[{\"pred\":\"placeholder (column_id=1)\"}]}");
        ASSERT_TRUE(pred_tree.contains_column(1));

        ASSIGN_OR_ASSERT_FAIL(auto rf_preds, mgr.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_FALSE(rf_preds.empty());
        ASSERT_EQ(rf_preds.rf_predicates().size(), 1);
        ASSERT_EQ(rf_preds.rf_predicates()[0]->get_column_id(), 1);
        ASSERT_EQ(rf_preds.rf_predicates()[0]->get_rf_desc(), rf_desc);
        ASSERT_TRUE(rf_desc->has_push_down_to_storage());
    }

    // Subcase 2: TOPN_FILTER already arrived at parse_conjuncts() time normalizes its bound, registers in
    // unarrived_runtime_filters for subsequent rf_version updates, AND emits placeholder.
    {
        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&_pool, 10, false);
        rf_desc->set_runtime_filter(rf);

        auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector->add_descriptor(rf_desc);
        _opts.runtime_filters = rf_collector;

        ScanConjunctsManager mgr(_opts);
        ASSERT_OK(mgr.parse_conjuncts());
        ASSERT_EQ(mgr.unarrived_runtime_filters().unarrived_runtime_filters.size(), 1);
        ASSERT_EQ(mgr.unarrived_runtime_filters().unarrived_runtime_filters[0], rf_desc);

        ColumnPredicatePtrs pred_pool;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree, mgr.get_predicate_tree(_int_pred_parser, pred_pool));
        ASSERT_EQ(pred_tree.root().debug_string(),
                  "{\"and\":[{\"pred\":\"(columnId(1)<10)\"},{\"pred\":\"placeholder (column_id=1)\"}]}");
    }
}

TEST_F(ChunkPredicateBuilderTest, topn_runtime_filter_kill_switches_and_agg_filter_exclusion) {
    SlotId slot_id = 1;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC, 1}, {"c2", TYPE_INT_DESC, 2}, {""}};
    _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, slot_descs);

    // Case A: config::enable_topn_runtime_filter_storage_pushdown = false disables storage pushdown while preserving
    // unarrived_runtime_filters registration for RuntimeScanRangePruner.
    {
        const bool old_val = config::enable_topn_runtime_filter_storage_pushdown;
        config::enable_topn_runtime_filter_storage_pushdown = false;
        DeferOp restore([&]() { config::enable_topn_runtime_filter_storage_pushdown = old_val; });
        const_cast<TQueryOptions&>(_runtime_state.query_options()).__set_enable_join_runtime_filter_pushdown(true);

        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector->add_descriptor(rf_desc);
        _opts.runtime_filters = rf_collector;

        ScanConjunctsManager mgr(_opts);
        ASSERT_OK(mgr.parse_conjuncts());
        ASSERT_EQ(mgr.unarrived_runtime_filters().unarrived_runtime_filters.size(), 1);

        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&_pool, 10, false);
        rf_desc->set_runtime_filter(rf);

        ColumnPredicatePtrs pred_pool;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree, mgr.get_predicate_tree(_int_pred_parser, pred_pool));
        ASSERT_EQ(pred_tree.root().debug_string(), "{\"and\":[]}");

        ASSIGN_OR_ASSERT_FAIL(auto rf_preds, mgr.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_TRUE(rf_preds.empty());
        ASSERT_FALSE(rf_desc->has_push_down_to_storage());
    }

    // Case B: session variable enable_join_runtime_filter_pushdown = false disables pushdown.
    {
        const_cast<TQueryOptions&>(_runtime_state.query_options()).__set_enable_join_runtime_filter_pushdown(false);

        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector->add_descriptor(rf_desc);
        _opts.runtime_filters = rf_collector;

        ScanConjunctsManager mgr(_opts);
        ASSERT_OK(mgr.parse_conjuncts());

        auto* rf = MinMaxRuntimeFilter<TYPE_INT>::create_with_range<false>(&_pool, 10, false);
        rf_desc->set_runtime_filter(rf);

        ColumnPredicatePtrs pred_pool;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree, mgr.get_predicate_tree(_int_pred_parser, pred_pool));
        ASSERT_EQ(pred_tree.root().debug_string(), "{\"and\":[]}");

        ASSIGN_OR_ASSERT_FAIL(auto rf_preds, mgr.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_TRUE(rf_preds.empty());
        ASSERT_FALSE(rf_desc->has_push_down_to_storage());
    }

    // Case C: AGG_FILTER remains excluded from both get_predicate_tree() and get_runtime_filter_predicates().
    {
        const_cast<TQueryOptions&>(_runtime_state.query_options()).__set_enable_join_runtime_filter_pushdown(true);

        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::AGG_FILTER));
        ASSERT_TRUE(rf_desc->is_stream_build_filter());
        ASSERT_FALSE(rf_desc->is_topn_filter());

        auto* rf_collector = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector->add_descriptor(rf_desc);
        _opts.runtime_filters = rf_collector;

        ScanConjunctsManager mgr(_opts);
        ASSERT_OK(mgr.parse_conjuncts());

        ColumnPredicatePtrs pred_pool;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree, mgr.get_predicate_tree(_int_pred_parser, pred_pool));
        ASSERT_EQ(pred_tree.root().debug_string(), "{\"and\":[]}");

        ASSIGN_OR_ASSERT_FAIL(auto rf_preds, mgr.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_TRUE(rf_preds.empty());
        ASSERT_FALSE(rf_desc->has_push_down_to_storage());
    }

    // Case D: toggling config::enable_topn_runtime_filter_storage_pushdown mid-preparation (between
    // get_predicate_tree() and get_runtime_filter_predicates()) keeps one consistent pushdown decision
    // per ScanConjunctsManager instance.
    {
        const bool old_val = config::enable_topn_runtime_filter_storage_pushdown;
        DeferOp restore([&]() { config::enable_topn_runtime_filter_storage_pushdown = old_val; });
        const_cast<TQueryOptions&>(_runtime_state.query_options()).__set_enable_join_runtime_filter_pushdown(true);

        // D1: false -> true mid-preparation must NOT push a RuntimeFilterPredicate without a kPlaceHolder.
        config::enable_topn_runtime_filter_storage_pushdown = false;
        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc_d1,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        auto* rf_collector_d1 = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector_d1->add_descriptor(rf_desc_d1);
        _opts.runtime_filters = rf_collector_d1;

        ScanConjunctsManager mgr_d1(_opts);
        ASSERT_OK(mgr_d1.parse_conjuncts());

        ColumnPredicatePtrs pred_pool_d1;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree_d1, mgr_d1.get_predicate_tree(_int_pred_parser, pred_pool_d1));
        ASSERT_EQ(pred_tree_d1.root().debug_string(), "{\"and\":[]}");

        // Concurrent config toggle before get_runtime_filter_predicates().
        config::enable_topn_runtime_filter_storage_pushdown = true;
        ASSIGN_OR_ASSERT_FAIL(auto rf_preds_d1, mgr_d1.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_TRUE(rf_preds_d1.empty());
        ASSERT_FALSE(rf_desc_d1->has_push_down_to_storage());

        // D2: true -> false mid-preparation must keep the RuntimeFilterPredicate matching the emitted kPlaceHolder.
        config::enable_topn_runtime_filter_storage_pushdown = true;
        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc_d2,
                              _gen_typed_runtime_filter_desc(slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        auto* rf_collector_d2 = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector_d2->add_descriptor(rf_desc_d2);
        _opts.runtime_filters = rf_collector_d2;

        ScanConjunctsManager mgr_d2(_opts);
        ASSERT_OK(mgr_d2.parse_conjuncts());

        ColumnPredicatePtrs pred_pool_d2;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree_d2, mgr_d2.get_predicate_tree(_int_pred_parser, pred_pool_d2));
        ASSERT_EQ(pred_tree_d2.root().debug_string(), "{\"and\":[{\"pred\":\"placeholder (column_id=1)\"}]}");

        // Concurrent config toggle before get_runtime_filter_predicates().
        config::enable_topn_runtime_filter_storage_pushdown = false;
        ASSIGN_OR_ASSERT_FAIL(auto rf_preds_d2, mgr_d2.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_FALSE(rf_preds_d2.empty());
        ASSERT_TRUE(rf_desc_d2->has_push_down_to_storage());
    }
    ASSERT_TRUE(config::enable_topn_runtime_filter_storage_pushdown);

    // Case E: TOPN_FILTER on a synthetic slot not present in TabletSchema (e.g. __vector_approx_l2_distance,
    // where parser->can_pushdown(slot_desc) is false and parser->column_id(*slot_desc) is UINT32_MAX) or with
    // num_partition_by_exprs() > 1 must be skipped by get_predicate_tree() as well as get_runtime_filter_predicates().
    {
        SlotId synthetic_slot_id = 3;
        parquet::Utils::SlotDesc ext_slot_descs[] = {{"c1", TYPE_INT_DESC, 1},
                                                     {"c2", TYPE_INT_DESC, 2},
                                                     {"__vector_approx_l2_distance", TYPE_INT_DESC, 3},
                                                     {""}};
        _opts.tuple_desc = parquet::Utils::create_tuple_descriptor(&_runtime_state, &_pool, ext_slot_descs);
        const_cast<TQueryOptions&>(_runtime_state.query_options()).__set_enable_join_runtime_filter_pushdown(true);

        const auto* synthetic_slot = _opts.tuple_desc->get_slot_by_id(synthetic_slot_id);
        ASSERT_NE(synthetic_slot, nullptr);
        ASSERT_FALSE(_int_pred_parser->can_pushdown(synthetic_slot));

        ASSIGN_OR_ASSERT_FAIL(auto* rf_desc_synth,
                              _gen_typed_runtime_filter_desc(synthetic_slot_id, TRuntimeFilterBuildType::TOPN_FILTER));
        auto* rf_collector_synth = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector_synth->add_descriptor(rf_desc_synth);
        _opts.runtime_filters = rf_collector_synth;

        ScanConjunctsManager mgr_synth(_opts);
        ASSERT_OK(mgr_synth.parse_conjuncts());

        ColumnPredicatePtrs pred_pool_synth;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree_synth, mgr_synth.get_predicate_tree(_int_pred_parser, pred_pool_synth));
        ASSERT_EQ(pred_tree_synth.root().debug_string(), "{\"and\":[]}");

        ASSIGN_OR_ASSERT_FAIL(auto rf_preds_synth, mgr_synth.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_TRUE(rf_preds_synth.empty());
        ASSERT_FALSE(rf_desc_synth->has_push_down_to_storage());

        // Multi-partition-by runtime filter (num_partition_by_exprs() > 1) on a valid schema column (slot_id = 1).
        TRuntimeFilterDescription multi_part_desc;
        multi_part_desc.__set_filter_id(2);
        multi_part_desc.__set_has_remote_targets(false);
        multi_part_desc.__set_build_plan_node_id(1);
        multi_part_desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::PARTITIONED);
        multi_part_desc.__set_filter_type(TRuntimeFilterBuildType::TOPN_FILTER);
        TExpr col_ref1 = ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(1, true);
        TExpr col_ref2 = ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(2, true);
        multi_part_desc.__set_plan_node_id_to_target_expr({{1, col_ref1}});
        multi_part_desc.__set_plan_node_id_to_partition_by_exprs({{1, {col_ref1, col_ref2}}});

        auto* rf_desc_mp = _pool.add(new RuntimeFilterProbeDescriptor());
        ASSERT_OK(rf_desc_mp->init(&_pool, multi_part_desc, 1, &_runtime_state));
        ASSERT_EQ(rf_desc_mp->num_partition_by_exprs(), 2);

        auto* rf_collector_mp = _pool.add(new RuntimeFilterProbeCollector());
        rf_collector_mp->add_descriptor(rf_desc_mp);
        _opts.runtime_filters = rf_collector_mp;

        ScanConjunctsManager mgr_mp(_opts);
        ASSERT_OK(mgr_mp.parse_conjuncts());

        ColumnPredicatePtrs pred_pool_mp;
        ASSIGN_OR_ASSERT_FAIL(auto pred_tree_mp, mgr_mp.get_predicate_tree(_int_pred_parser, pred_pool_mp));
        ASSERT_EQ(pred_tree_mp.root().debug_string(), "{\"and\":[]}");

        ASSIGN_OR_ASSERT_FAIL(auto rf_preds_mp, mgr_mp.get_runtime_filter_predicates(&_pool, _int_pred_parser));
        ASSERT_TRUE(rf_preds_mp.empty());
        ASSERT_FALSE(rf_desc_mp->has_push_down_to_storage());
    }
}
} // namespace starrocks
