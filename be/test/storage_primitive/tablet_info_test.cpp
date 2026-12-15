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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/exec/tablet_info_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "storage_primitive/tablet_info.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "testutil/exprs_test_helper.h"
#include "types/logical_type.h"

namespace starrocks {

class OlapTablePartitionParamTest : public testing::Test {
public:
    OlapTablePartitionParamTest() = default;
    ~OlapTablePartitionParamTest() override = default;
    void SetUp() override {}
};

TOlapTableSchemaParam get_schema(TDescriptorTable* desc_tbl) {
    TOlapTableSchemaParam t_schema_param;
    t_schema_param.db_id = 1;
    t_schema_param.table_id = 2;
    t_schema_param.version = 0;

    // descriptor
    {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;

        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("c1").column_pos(1).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("c2").column_pos(2).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder().string_type(20).column_name("c3").column_pos(3).build());

        tuple_builder.build(&dtb);

        *desc_tbl = dtb.desc_tbl();
        t_schema_param.slot_descs = desc_tbl->slotDescriptors;
        t_schema_param.tuple_desc = desc_tbl->tupleDescriptors[0];
    }
    // index
    t_schema_param.indexes.resize(2);
    t_schema_param.indexes[0].id = 4;
    t_schema_param.indexes[0].columns = {"c1", "c2", "c3"};
    t_schema_param.indexes[1].id = 5;
    t_schema_param.indexes[1].columns = {"c1", "c3"};

    return t_schema_param;
}

TEST_F(OlapTablePartitionParamTest, to_protobuf) {
    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    auto st = schema->init(t_schema);
    ASSERT_TRUE(st.ok());
    POlapTableSchemaParam pschema;
    schema->to_protobuf(&pschema);
    {
        std::shared_ptr<OlapTableSchemaParam> schema2(new OlapTableSchemaParam());
        auto st = schema2->init(pschema);
        ASSERT_TRUE(st.ok());

        ASSERT_STREQ(schema->debug_string().c_str(), schema2->debug_string().c_str());
    }
}

TEST_F(OlapTablePartitionParamTest, thrift_column_conversion_status) {
    TDescriptorTable desc_tbl;
    auto t_schema = get_schema(&desc_tbl);

    TColumn valid;
    valid.__set_column_name("c3");
    valid.__set_col_unique_id(3);
    valid.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::VARCHAR, 20));
    valid.__set_index_len(0);
    valid.__set_index_len(12);
    valid.__set_is_allow_null(true);
    valid.__set_aggregation_type(TAggregationType::NONE);

    TOlapTableColumnParam column_param;
    column_param.__set_columns({valid});
    t_schema.indexes.front().__set_column_param(column_param);

    OlapTableSchemaParam schema;
    auto status = schema.init(t_schema);
    ASSERT_TRUE(status.ok()) << status;
    const auto* param = schema.indexes().front()->column_param;
    ASSERT_NE(nullptr, param);
    ASSERT_EQ(1, param->columns.size());
    EXPECT_EQ(TYPE_VARCHAR, param->columns.front()->type());
    EXPECT_EQ("c3", param->columns.front()->name());
    EXPECT_EQ(3, param->columns.front()->unique_id());
    EXPECT_EQ(12, param->columns.front()->index_length());
    EXPECT_TRUE(param->columns.front()->is_nullable());

    TTypeNode array;
    array.__set_type(TTypeNodeType::ARRAY);
    auto unsupported = gen_type_desc(TPrimitiveType::FILE);
    unsupported.types.insert(unsupported.types.begin(), array);
    TColumn invalid = valid;
    invalid.__set_column_name("c1");
    invalid.__set_col_unique_id(1);
    invalid.__set_type_desc(unsupported);
    column_param.__set_columns({valid, invalid});
    t_schema.indexes.front().__set_column_param(column_param);

    OlapTableSchemaParam rejected_schema;
    status = rejected_schema.init(t_schema);
    EXPECT_TRUE(status.is_not_supported()) << status;
    EXPECT_EQ("Native FILE column persistence is not supported", status.message());
    EXPECT_TRUE(rejected_schema.indexes().empty());
}

TEST_F(OlapTablePartitionParamTest, unknown_distributed_col) {
    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    auto st = schema->init(t_schema);
    ASSERT_TRUE(st.ok());

    // (-oo, 10] | [10.50) | [60, +oo)
    TOlapTablePartitionParam t_partition_param;
    t_partition_param.db_id = 1;
    t_partition_param.table_id = 2;
    t_partition_param.version = 0;
    t_partition_param.__set_distributed_columns({"c4"});
    t_partition_param.partitions.resize(1);
    t_partition_param.partitions[0].id = 10;
    t_partition_param.partitions[0].indexes.resize(2);
    t_partition_param.partitions[0].indexes[0].index_id = 4;
    t_partition_param.partitions[0].indexes[0].tablet_ids = {21};
    t_partition_param.partitions[0].indexes[1].index_id = 5;

    OlapTablePartitionParam part(schema, t_partition_param);
    st = part.init(nullptr);
    ASSERT_FALSE(st.ok());
}

TEST_F(OlapTablePartitionParamTest, bad_index) {
    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    auto st = schema->init(t_schema);
    ASSERT_TRUE(st.ok());

    {
        // (-oo, 10] | [10.50) | [60, +oo)
        TOlapTablePartitionParam t_partition_param;
        t_partition_param.db_id = 1;
        t_partition_param.table_id = 2;
        t_partition_param.version = 0;
        t_partition_param.__set_distributed_columns({"c1", "c3"});
        t_partition_param.partitions.resize(1);
        t_partition_param.partitions[0].id = 10;
        t_partition_param.partitions[0].indexes.resize(1);
        t_partition_param.partitions[0].indexes[0].index_id = 4;
        t_partition_param.partitions[0].indexes[0].tablet_ids = {21};

        OlapTablePartitionParam part(schema, t_partition_param);
        st = part.init(nullptr);
        ASSERT_FALSE(st.ok());
    }
    {
        // (-oo, 10] | [10.50) | [60, +oo)
        TOlapTablePartitionParam t_partition_param;
        t_partition_param.db_id = 1;
        t_partition_param.table_id = 2;
        t_partition_param.version = 0;
        t_partition_param.__set_partition_column("c4");
        t_partition_param.__set_distributed_columns({"c1", "c3"});
        t_partition_param.partitions.resize(1);
        t_partition_param.partitions[0].id = 10;
        t_partition_param.partitions[0].indexes.resize(2);
        t_partition_param.partitions[0].indexes[0].index_id = 4;
        t_partition_param.partitions[0].indexes[0].tablet_ids = {21};
        t_partition_param.partitions[0].indexes[1].index_id = 6;

        OlapTablePartitionParam part(schema, t_partition_param);
        st = part.init(nullptr);
        ASSERT_FALSE(st.ok());
    }
}

TEST_F(OlapTablePartitionParamTest, tableLoacation) {
    TOlapTableLocationParam tparam;
    tparam.tablets.resize(1);
    tparam.tablets[0].tablet_id = 1;
    OlapTableLocationParam location(tparam);
    {
        auto loc = location.find_tablet(1);
        ASSERT_TRUE(loc != nullptr);
    }
    {
        auto loc = location.find_tablet(2);
        ASSERT_TRUE(loc == nullptr);
    }
}

TEST_F(OlapTablePartitionParamTest, NodesInfo) {
    TNodesInfo tinfo;
    tinfo.nodes.resize(1);
    tinfo.nodes[0].id = 1;
    StarRocksNodesInfo nodes(tinfo);
    {
        auto node = nodes.find_node(1);
        ASSERT_TRUE(node != nullptr);
    }
    {
        auto node = nodes.find_node(2);
        ASSERT_TRUE(node == nullptr);
    }
}

// Build a single slot-ref TExpr referencing slot 0 of tuple 0, typed INT.
static TExpr make_slot_ref_texpr() {
    TExpr texpr;
    TExprNode node;
    node.node_type = TExprNodeType::SLOT_REF;
    node.type = gen_type_desc(TPrimitiveType::INT);
    node.num_children = 0;
    TSlotRef t_slot_ref = TSlotRef();
    t_slot_ref.slot_id = 0;
    t_slot_ref.tuple_id = 0;
    node.__set_slot_ref(t_slot_ref);
    node.is_nullable = true;
    texpr.nodes.emplace_back(node);
    return texpr;
}

static RuntimeState* make_runtime_state(ObjectPool* pool) {
    TQueryGlobals query_globals;
    auto* state = pool->add(new RuntimeState(query_globals));
    state->init_instance_mem_tracker();
    return state;
}

TEST_F(OlapTablePartitionParamTest, per_index_distributed_exprs_parsed) {
    ObjectPool pool;
    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    t_schema.indexes[0].__set_distributed_exprs({make_slot_ref_texpr()});

    auto* state = make_runtime_state(&pool);
    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    auto st = schema->init(t_schema, state);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // index_id 4 == indexes[0]
    const OlapTableIndexSchema* idx = nullptr;
    for (auto* i : schema->indexes()) {
        if (i->index_id == 4) {
            idx = i;
        }
    }
    ASSERT_TRUE(idx != nullptr);
    ASSERT_TRUE(idx->has_distributed_exprs);
    ASSERT_EQ(1u, idx->distributed_expr_ctxs.size());
}

TEST_F(OlapTablePartitionParamTest, per_index_distributed_exprs_unset_falls_back) {
    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    // no distributed_exprs set on any index
    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    auto st = schema->init(t_schema, nullptr);
    ASSERT_TRUE(st.ok()) << st.to_string();

    for (auto* idx : schema->indexes()) {
        ASSERT_FALSE(idx->has_distributed_exprs);
        ASSERT_TRUE(idx->distributed_expr_ctxs.empty());
    }
}

TEST_F(OlapTablePartitionParamTest, per_index_distributed_exprs_nonempty_requires_state) {
    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    t_schema.indexes[0].__set_distributed_exprs({make_slot_ref_texpr()});

    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    auto st = schema->init(t_schema, nullptr);
    ASSERT_FALSE(st.ok());
}

TEST_F(OlapTablePartitionParamTest, removePartition) {
    MutableColumns columns;
    for (size_t i = 0; i < 2; i++) {
        auto column = FixedLengthColumn<int32_t>::create();
        for (int j = 0; j < 5; j++) {
            column->append(j);
        }
        columns.emplace_back(column);
    }
    ChunkRow row1(&columns, 0);
    ChunkRow row2(&columns, 1);
    ChunkRow row3(&columns, 2);

    OlapTablePartition partition1;
    partition1.id = 10;

    OlapTablePartition partition2;
    partition2.id = 11;
    partition2.end_key = row1;

    OlapTablePartition partition3;
    partition3.id = 12;
    partition3.in_keys.push_back(row2);

    TDescriptorTable t_desc_tbl;
    auto t_schema = get_schema(&t_desc_tbl);
    std::shared_ptr<OlapTableSchemaParam> schema(new OlapTableSchemaParam());
    TOlapTablePartitionParam t_partition_param;
    OlapTablePartitionParam part(schema, t_partition_param);

    ASSERT_TRUE(part.test_add_partitions(&partition1).ok());
    ASSERT_TRUE(part.remove_partitions({10}).ok());

    ASSERT_TRUE(part.test_add_partitions(&partition2).ok());
    ASSERT_TRUE(part.test_add_partitions(&partition3).ok());
    ASSERT_TRUE(part.remove_partitions({11, 12}).ok());
}


// LIST partition keys of a CHAR(5) partition column, sent as string literals of the given type: FE sends VARCHAR, and
// a CHAR literal is accepted the same way.
static void check_char_list_partition_keys(LogicalType key_type) {
    TOlapTableSchemaParam t_schema;
    t_schema.db_id = 1;
    t_schema.table_id = 2;
    t_schema.version = 0;
    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_INT).nullable(false).column_name("c1").column_pos(1).build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_CHAR).length(5).nullable(false).column_name("c2").column_pos(2).build());
    tuple_builder.build(&dtb);
    TDescriptorTable t_desc_tbl = dtb.desc_tbl();
    t_schema.slot_descs = t_desc_tbl.slotDescriptors;
    t_schema.tuple_desc = t_desc_tbl.tupleDescriptors[0];
    t_schema.indexes.resize(1);
    t_schema.indexes[0].id = 4;
    t_schema.indexes[0].columns = {"c1", "c2"};
    auto schema = std::make_shared<OlapTableSchemaParam>();
    ASSERT_OK(schema->init(t_schema));
    SlotId c1_slot = 0;
    SlotId c2_slot = 0;
    for (auto* slot : schema->tuple_desc()->slots()) {
        (slot->col_name() == "c1" ? c1_slot : c2_slot) = slot->id();
    }

    TOlapTablePartitionParam t_param;
    t_param.db_id = 1;
    t_param.table_id = 2;
    t_param.version = 0;
    t_param.__set_partition_columns({"c2"});
    t_param.partitions.resize(2);
    const std::vector<std::string> values = {"a", "b"};
    for (int i = 0; i < 2; ++i) {
        auto& part = t_param.partitions[i];
        part.id = 10 + i;
        part.indexes.resize(1);
        part.indexes[0].index_id = 4;
        part.indexes[0].tablet_ids = {21 + i};
        TExprNode key;
        key.node_type = TExprNodeType::STRING_LITERAL;
        TypeDescriptor key_type_desc(key_type);
        key_type_desc.len = 5;
        key.type = key_type_desc.to_thrift();
        key.num_children = 0;
        key.__set_string_literal(TStringLiteral());
        key.string_literal.value = values[i];
        part.__set_in_keys({{key}});
    }
    OlapTablePartitionParam param(schema, t_param);
    ASSERT_OK(param.init(nullptr));

    auto c1 = Int32Column::create();
    auto c2 = BinaryColumn::create();
    for (const char* v : {"a", "b", "c"}) {
        c1->append(static_cast<int32_t>(c1->size()));
        c2->append(Slice(v));
    }
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(c1), c1_slot);
    chunk->append_column(std::move(c2), c2_slot);
    std::vector<OlapTablePartition*> partitions;
    std::vector<uint32_t> hashes;
    std::vector<uint8_t> selection(chunk->num_rows(), 1);
    std::vector<int> invalid_row_indexs;
    ASSERT_OK(param.find_tablets(chunk.get(), &partitions, &hashes, &selection, &invalid_row_indexs, 0, nullptr));
    ASSERT_EQ(10, partitions[0]->id);
    ASSERT_EQ(11, partitions[1]->id);
    ASSERT_EQ(std::vector<int>{2}, invalid_row_indexs);
}

TEST_F(OlapTablePartitionParamTest, list_partition_char_keys) {
    check_char_list_partition_keys(TYPE_VARCHAR);
    check_char_list_partition_keys(TYPE_CHAR);
}

} // namespace starrocks
