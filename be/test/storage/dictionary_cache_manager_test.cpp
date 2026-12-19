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

#include "compute_env/dictionary_cache/dictionary_cache_manager.h"

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <fstream>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "common/config_exec_flow_fwd.h"
#include "compute_env/compute_env.h"
#include "compute_env/dictionary_cache/chunk_util.h"
#include "exec/dictionary_cache_writer.h"
#include "exec/exec_env.h"
#include "exec/pipeline/sink/dictionary_cache_sink_operator.h"
#include "exprs/mock_vectorized_expr.h"
#include "exprs_ext/dict/dictionary_get_expr.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "storage_primitive/tablet_info.h"
#include "testutil/column_test_helper.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

class DictionaryCacheManagerTest : public testing::Test {
public:
    ~DictionaryCacheManagerTest() override = default;

    void SetUp() override {}

    void TearDown() override {
        if (test_tablet) {
            StorageEngine::instance()->tablet_manager()->drop_tablet(test_tablet->tablet_id());
            test_tablet.reset();
            test_tablet = nullptr;
        }
    }

    static TCreateTabletReq get_create_tablet_request(int64_t tablet_id, int64_t schema_hash,
                                                      const std::vector<TColumn>* tcolumns = nullptr) {
        TCreateTabletReq request;
        request.tablet_id = tablet_id;
        request.__set_version(1);
        request.__set_version_hash(0);
        request.tablet_schema.schema_hash = schema_hash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
        request.tablet_schema.storage_type = TStorageType::COLUMN;

        TColumn k1;
        k1.column_name = "k1";
        k1.__set_is_key(true);
        k1.__set_default_value("1");
        k1.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        request.tablet_schema.columns.push_back(k1);

        TColumn k2;
        k2.column_name = "k2";
        k2.__set_is_key(true);
        k2.__set_default_value("2");
        k2.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        request.tablet_schema.columns.push_back(k2);

        TColumn k3;
        k3.column_name = "k3";
        k3.__set_is_key(true);
        k3.__set_default_value("3");
        k3.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        request.tablet_schema.columns.push_back(k3);

        if (tcolumns != nullptr) {
            for (auto tcolumn : *tcolumns) {
                request.tablet_schema.columns.push_back(tcolumn);
            }
        }

        return request;
    }

    static void create_new_dictionary_cache(starrocks::DictionaryCacheManager* dictionary_cache_manager, int64_t dict,
                                            int64_t txn_id, const TabletSharedPtr& tablet,
                                            const std::vector<TColumn>* tcolumns = nullptr) {
        refresh_dictionary_cache(dictionary_cache_manager, dict, txn_id, tablet, tcolumns, true);
    }

    // Runs BEGIN and one REFRESH with one row. Runs COMMIT too if commit is true.
    static void refresh_dictionary_cache(starrocks::DictionaryCacheManager* dictionary_cache_manager, int64_t dict,
                                         int64_t txn_id, const TabletSharedPtr& tablet,
                                         const std::vector<TColumn>* tcolumns, bool commit) {
        auto schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, 0);
        chunk->reset_slot_id_to_index();
        for (size_t i = 0; i < chunk->num_columns(); ++i) {
            chunk->set_slot_id_to_index(i + 1, i);
            if (i < 3) {
                down_cast<Int64Column*>(chunk->get_column_raw_ptr_by_index(i))->append(i);
            } else {
                std::string s(60000, 'a');
                down_cast<BinaryColumn*>(chunk->get_column_raw_ptr_by_index(i))->append_string(s);
            }
        }

        std::unique_ptr<ChunkPB> pchunk = std::make_unique<ChunkPB>();
        DictionaryCacheChunkUtil::compress_and_serialize_chunk(chunk.get(), pchunk.get());

        TOlapTableSchemaParam tschema;
        tschema.db_id = 1;
        tschema.table_id = 1;
        tschema.version = 0;

        // descriptor
        {
            TDescriptorTableBuilder dtb;
            TTupleDescriptorBuilder tuple_builder;

            tuple_builder.add_slot(
                    TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k1").column_pos(1).id(1).build());
            tuple_builder.add_slot(
                    TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k2").column_pos(2).id(2).build());
            tuple_builder.add_slot(
                    TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k3").column_pos(3).id(3).build());

            if (tcolumns != nullptr) {
                for (int i = 0; i < tcolumns->size(); ++i) {
                    std::string column_name = "large_column_" + std::to_string(i);
                    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                                   .string_type(60000)
                                                   .column_name(column_name)
                                                   .column_pos(i + 4)
                                                   .id(i + 4)
                                                   .build());
                }
            }

            tuple_builder.build(&dtb);

            auto desc_tbl = dtb.desc_tbl();
            tschema.slot_descs = desc_tbl.slotDescriptors;
            tschema.tuple_desc = desc_tbl.tupleDescriptors[0];
        }
        // index
        tschema.indexes.resize(1);
        tschema.indexes[0].id = 4;
        tschema.indexes[0].columns = {"k1", "k2", "k3"};
        if (tcolumns != nullptr) {
            for (const auto& tcolumn : *tcolumns) {
                tschema.indexes[0].columns.emplace_back(tcolumn.column_name);
            }
        }
        auto req = get_create_tablet_request(0, 0, tcolumns);
        TOlapTableColumnParam column_param;
        column_param.columns = (req.tablet_schema).columns;
        tschema.indexes[0].__set_column_param(column_param);

        OlapTableSchemaParam olap_schema;
        olap_schema.init(tschema);
        auto pschema = std::make_unique<POlapTableSchemaParam>();
        olap_schema.to_protobuf(pschema.get());

        PProcessDictionaryCacheRequest request;
        request.set_allocated_chunk(pchunk.get());
        request.set_dict_id(dict);
        request.set_txn_id(txn_id);
        request.set_allocated_schema(pschema.get());
        int64_t memory_limit = 1;
        memory_limit *= 1024;
        memory_limit *= 1024;
        memory_limit *= 1024;
        memory_limit *= 1024;

        request.set_memory_limit(memory_limit);
        request.set_key_size(1);
        request.set_type(PProcessDictionaryCacheRequestType::REFRESH);

        ASSERT_TRUE(dictionary_cache_manager->begin(&request).ok());
        ASSERT_TRUE(dictionary_cache_manager->refresh(&request).ok());
        if (commit) {
            ASSERT_TRUE(dictionary_cache_manager->commit(&request).ok());
        }

        request.release_chunk();
        request.release_schema();
    }

    static TabletSharedPtr create_tablet(int64_t tablet_id, int64_t schema_hash,
                                         const std::vector<TColumn>* tcolumns = nullptr) {
        auto st = StorageEngine::instance()->create_tablet(get_create_tablet_request(tablet_id, schema_hash, tcolumns));
        CHECK(st.ok()) << st.to_string();
        return StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id, false);
    }

    static void read_dictionary(starrocks::DictionaryCacheManager* dictionary_cache_manager,
                                const TabletSharedPtr& tablet, int64_t dict_id, int64_t txn_id) {
        auto res = dictionary_cache_manager->get_dictionary_by_version(dict_id, txn_id);
        ASSERT_TRUE(res.ok());
        DictionaryCachePtr dictionary = std::move(res.value());
        ASSERT_TRUE(dictionary.get() != nullptr);

        auto schema = dictionary_cache_manager->get_dictionary_schema_by_id(dict_id);
        auto chunk = ChunkFactory::new_chunk(*schema, 0);
        chunk->reset_slot_id_to_index();
        for (size_t i = 0; i < chunk->num_columns(); ++i) {
            chunk->set_slot_id_to_index(i + 1, i);
            if (i < 3) {
                down_cast<Int64Column*>(chunk->get_column_raw_ptr_by_index(i))->append(i);
            } else {
                std::string s(60000, 'a');
                down_cast<BinaryColumn*>(chunk->get_column_raw_ptr_by_index(i))->append_string(s);
            }
        }
        std::vector<ColumnId> kids{0};
        std::vector<ColumnId> vids;
        for (ColumnId id = 1; id < chunk->num_columns(); id++) {
            vids.emplace_back(id);
        }

        ChunkPtr key_chunk = ChunkFactory::new_chunk(Schema(schema.get(), kids), 0);
        key_chunk->get_column_raw_ptr_by_index(0)->append(*chunk->get_column_raw_ptr_by_index(0));

        ChunkPtr value_chunk = ChunkFactory::new_chunk(Schema(schema.get(), vids), 0);
        auto st = DictionaryCacheManager::probe_given_dictionary_cache(
                *key_chunk->schema().get(), *value_chunk->schema().get(), dictionary, key_chunk, value_chunk, nullptr);
        ASSERT_TRUE(st.ok());
        ASSERT_TRUE(value_chunk->num_rows() == 1);
        for (int i = 0; i < value_chunk->num_columns(); ++i) {
            auto column_1 = value_chunk->get_column_by_index(i);
            auto column_2 = chunk->get_column_by_index(i + 1);
            ASSERT_TRUE(column_1->equals(0, *column_2, 0));
        }
    }

    static MockExpr* new_mock_expr(ColumnPtr value, const LogicalType& type, ObjectPool& objpool) {
        return new_mock_expr(std::move(value), TypeDescriptor(type), objpool);
    }

    static MockExpr* new_mock_expr(ColumnPtr value, const TypeDescriptor& type, ObjectPool& objpool) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::INT_LITERAL);
        node.__set_num_children(0);
        node.__set_type(type.to_thrift());
        MockExpr* e = objpool.add(new MockExpr(node, std::move(value)));
        return e;
    }

    static std::unique_ptr<DictionaryGetExpr> new_dictionary_get_expr(int64_t dict_id, int64_t txn_id,
                                                                      ColumnPtr key_column, ObjectPool& objpool) {
        TypeDescriptor type;
        type.type = LogicalType::TYPE_STRUCT;
        type.field_names.emplace_back("k2");
        type.field_names.emplace_back("k3");
        type.children.emplace_back();
        type.children.back().type = LogicalType::TYPE_BIGINT;
        type.children.emplace_back();
        type.children.back().type = LogicalType::TYPE_BIGINT;

        TDictionaryGetExpr t_dictionary_get_expr;
        t_dictionary_get_expr.__set_dict_id(dict_id);
        t_dictionary_get_expr.__set_txn_id(txn_id);
        t_dictionary_get_expr.__set_key_size(1);

        TExprNode node;
        node.__set_node_type(TExprNodeType::DICTIONARY_GET_EXPR);
        node.__set_is_nullable(false);
        node.__set_type(type.to_thrift());
        node.__set_num_children(0);
        node.__set_dictionary_get_expr(t_dictionary_get_expr);

        auto dictionary_get_expr = std::make_unique<DictionaryGetExpr>(node);

        TypeDescriptor type_varchar = TypeDescriptor::create_varchar_type(100);
        std::string dictionary_name("dictionary_name");
        Slice slice(dictionary_name);
        dictionary_get_expr->add_child(
                new_mock_expr(ColumnTestHelper::build_column<Slice>({slice}), type_varchar, objpool));

        dictionary_get_expr->add_child(new_mock_expr(std::move(key_column), LogicalType::TYPE_BIGINT, objpool));
        return dictionary_get_expr;
    }

    starrocks::DictionaryCacheManager* dictionary_cache_manager =
            ExecEnv::GetInstance()->compute_env()->dictionary_cache_manager();
    TabletSharedPtr test_tablet = nullptr;
};

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, precheck_value_encode_resets_non_normal_flags_for_zero_byte) {
    Fields fields;
    fields.emplace_back(new Field(0, "v", TYPE_VARCHAR, false));
    auto schema = std::make_shared<Schema>(std::move(fields));
    auto chunk = ChunkFactory::new_chunk(*schema, 4);

    auto* column = down_cast<BinaryColumn*>(chunk->get_column_raw_ptr_by_index(0));
    const std::string with_zero("a\0b", 3);
    column->append_string(with_zero);
    column->append_string(with_zero);
    column->append_string(with_zero);
    column->append_string("plain");

    std::vector<uint8_t> value_encode_flags = {PRIMARY_KEY_DECODE_FAST, PRIMARY_KEY_DECODE_SKIP,
                                               PRIMARY_KEY_DECODE_NORMAL, PRIMARY_KEY_DECODE_SKIP};
    DictionaryCacheUtil::precheck_value_encode(chunk.get(), value_encode_flags);

    EXPECT_EQ(PRIMARY_KEY_DECODE_NORMAL, value_encode_flags[0]);
    EXPECT_EQ(PRIMARY_KEY_DECODE_NORMAL, value_encode_flags[1]);
    EXPECT_EQ(PRIMARY_KEY_DECODE_NORMAL, value_encode_flags[2]);
    EXPECT_EQ(PRIMARY_KEY_DECODE_SKIP, value_encode_flags[3]);
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, concurrent_refresh_and_read) {
    auto test_tablet = create_tablet(9143, 6543);

    int N = 100;
    std::vector<std::thread> pool;
    for (int i = 0; i < N; ++i) {
        pool.emplace_back(create_new_dictionary_cache, dictionary_cache_manager, i + N, 1, test_tablet, nullptr);
    }

    for (int i = 0; i < N; ++i) {
        pool[i].join();
    }

    std::vector<std::thread> read_pool;
    for (int i = 0; i < 1; ++i) {
        read_pool.emplace_back(read_dictionary, dictionary_cache_manager, test_tablet, i + N, 1);
    }

    for (int i = 0; i < 1; ++i) {
        read_pool[i].join();
    }
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, large_column_refresh_and_read) {
    int N = 100;
    std::vector<TColumn> large_string_column;
    for (size_t i = 0; i < N; i++) {
        TColumn k;
        k.column_name = "large_column_" + std::to_string(i);
        k.__set_is_key(true);
        k.__set_default_value("");
        k.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::VARCHAR));
        k.__set_index_len(0);
        large_string_column.emplace_back(k);
    }
    auto test_tablet = create_tablet(9144, 6544, &large_string_column);
    create_new_dictionary_cache(dictionary_cache_manager, 300, 301, test_tablet, &large_string_column);
    read_dictionary(dictionary_cache_manager, test_tablet, 300, 301);
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, dictionary_get_expr_test) {
    test_tablet = create_tablet(9145, 6545);
    create_new_dictionary_cache(dictionary_cache_manager, 400, 1, test_tablet);
    ObjectPool objpool;

    auto dictionary_get_expr = new_dictionary_get_expr(400, 1, ColumnTestHelper::build_column<int64_t>({0}), objpool);

    RuntimeState runtime_state(ExecEnv::GetInstance());
    ASSERT_TRUE(dictionary_get_expr->prepare(&runtime_state, nullptr).ok());
    auto res = dictionary_get_expr->evaluate_checked(nullptr, nullptr);
    ASSERT_TRUE(res.ok());

    auto res_column = std::move(res.value());
    ASSERT_TRUE(res_column->size() == 1);
    auto struct_column =
            down_cast<const StructColumn*>(down_cast<const NullableColumn*>(res_column.get())->data_column().get());
    ASSERT_TRUE(struct_column->fields().size() == 2);
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, dictionary_get_expr_accepts_all_zero_null_bitmap) {
    test_tablet = create_tablet(9146, 6546);
    create_new_dictionary_cache(dictionary_cache_manager, 401, 1, test_tablet);
    ObjectPool objpool;

    auto key_column = NullableColumn::create(ColumnTestHelper::build_column<int64_t>({0}), NullColumn::create(1, 0));
    key_column->set_has_null(true);
    ASSERT_TRUE(key_column->has_null());
    ASSERT_EQ(0, ColumnHelper::count_nulls(key_column));

    auto dictionary_get_expr = new_dictionary_get_expr(401, 1, std::move(key_column), objpool);

    RuntimeState runtime_state(ExecEnv::GetInstance());
    ASSERT_TRUE(dictionary_get_expr->prepare(&runtime_state, nullptr).ok());
    auto res = dictionary_get_expr->evaluate_checked(nullptr, nullptr);
    ASSERT_TRUE(res.ok()) << res.status().message();

    auto res_column = std::move(res.value());
    ASSERT_EQ(1, res_column->size());
    auto struct_column =
            down_cast<const StructColumn*>(down_cast<const NullableColumn*>(res_column.get())->data_column().get());
    ASSERT_EQ(2, struct_column->fields().size());
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, dictionary_get_expr_rejects_real_null) {
    test_tablet = create_tablet(9147, 6547);
    create_new_dictionary_cache(dictionary_cache_manager, 402, 1, test_tablet);
    ObjectPool objpool;

    auto key_column = NullableColumn::create(ColumnTestHelper::build_column<int64_t>({0}), NullColumn::create(1, 1));
    ASSERT_TRUE(key_column->has_null());
    ASSERT_EQ(1, ColumnHelper::count_nulls(key_column));

    auto dictionary_get_expr = new_dictionary_get_expr(402, 1, std::move(key_column), objpool);

    RuntimeState runtime_state(ExecEnv::GetInstance());
    ASSERT_TRUE(dictionary_get_expr->prepare(&runtime_state, nullptr).ok());
    auto res = dictionary_get_expr->evaluate_checked(nullptr, nullptr);
    ASSERT_FALSE(res.ok());
    ASSERT_EQ("invalid parameter for dictionary_get function: get NULL paramenter", res.status().message());
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, statistic_reports_txn_rows_and_version) {
    test_tablet = create_tablet(9148, 6548);
    const int64_t dict = 500;

    // -1 tells the FE that this node has no copy or no such txn. An old BE does not set the fields at all.
    PProcessDictionaryCacheResult empty;
    dictionary_cache_manager->get_info(dict, empty, 501);
    ASSERT_EQ(-1, empty.dictionary_version());
    ASSERT_EQ(-1, empty.txn_rows());

    refresh_dictionary_cache(dictionary_cache_manager, dict, 501, test_tablet, nullptr, false);
    PProcessDictionaryCacheResult open_txn;
    dictionary_cache_manager->get_info(dict, open_txn, 501);
    ASSERT_TRUE(open_txn.has_txn_rows());
    ASSERT_EQ(1, open_txn.txn_rows());
    ASSERT_EQ(-1, open_txn.dictionary_version());

    // Without a txn id, the result has no rows.
    PProcessDictionaryCacheResult no_txn;
    dictionary_cache_manager->get_info(dict, no_txn, std::nullopt);
    ASSERT_FALSE(no_txn.has_txn_rows());

    PProcessDictionaryCacheRequest commit_request;
    commit_request.set_dict_id(dict);
    commit_request.set_txn_id(501);
    ASSERT_TRUE(dictionary_cache_manager->commit(&commit_request).ok());
    PProcessDictionaryCacheResult committed;
    dictionary_cache_manager->get_info(dict, committed, 501);
    ASSERT_EQ(501, committed.dictionary_version());
    ASSERT_EQ(-1, committed.txn_rows());

    // A new txn starts again from zero rows.
    PProcessDictionaryCacheRequest begin_request;
    begin_request.set_dict_id(dict);
    begin_request.set_txn_id(502);
    ASSERT_TRUE(dictionary_cache_manager->begin(&begin_request).ok());
    PProcessDictionaryCacheResult new_txn;
    dictionary_cache_manager->get_info(dict, new_txn, 502);
    ASSERT_EQ(0, new_txn.txn_rows());
    ASSERT_EQ(501, new_txn.dictionary_version());

    dictionary_cache_manager->clear(dict);
    PProcessDictionaryCacheResult cleared;
    dictionary_cache_manager->get_info(dict, cleared, 502);
    ASSERT_EQ(-1, cleared.dictionary_version());
    ASSERT_EQ(-1, cleared.txn_rows());
}

// Every sink driver gets its own writer. With one failed-node set per writer, a driver that lost node 0 and
// another that lost node 1 would both go on, and both nodes would commit part of the data.
TEST_F(DictionaryCacheManagerTest, test_sink_drivers_share_failed_nodes) {
    TDictionaryCacheSink t_sink;
    t_sink.nodes.resize(2);
    t_sink.__set_skip_failed_nodes(true);
    pipeline::DictionaryCacheSinkOperatorFactory factory(1, t_sink, nullptr);
    auto driver0 = std::dynamic_pointer_cast<pipeline::DictionaryCacheSinkOperator>(factory.create(2, 0));
    auto driver1 = std::dynamic_pointer_cast<pipeline::DictionaryCacheSinkOperator>(factory.create(2, 1));
    ASSERT_NE(nullptr, driver0);
    ASSERT_NE(nullptr, driver1);
    ASSERT_NE(nullptr, driver0->_failed_nodes);
    ASSERT_EQ(driver0->_failed_nodes.get(), driver1->_failed_nodes.get());

    DictionaryCacheWriter writer0(t_sink, nullptr, nullptr, driver0->_failed_nodes);
    DictionaryCacheWriter writer1(t_sink, nullptr, nullptr, driver1->_failed_nodes);
    ASSERT_FALSE(writer0._mark_node_failed(0, Status::InternalError("node 0 down")));
    ASSERT_TRUE(writer1._is_node_failed(0));
    ASSERT_FALSE(writer1._is_node_failed(1));
    // Node 0 is out for every driver, so losing node 1 in the other driver leaves no node.
    ASSERT_TRUE(writer1._mark_node_failed(1, Status::InternalError("node 1 down")));
    // Marking a node again neither double-counts it nor logs it again.
    bool newly_failed = true;
    ASSERT_TRUE(driver0->_failed_nodes->mark_failed(0, &newly_failed));
    ASSERT_FALSE(newly_failed);

    // A writer built without a shared set keeps its own.
    DictionaryCacheWriter standalone(t_sink, nullptr, nullptr);
    ASSERT_FALSE(standalone._is_node_failed(0));
    ASSERT_FALSE(standalone._mark_node_failed(0, Status::InternalError("node 0 down")));
}

// NOLINTNEXTLINE
TEST_F(DictionaryCacheManagerTest, test_writer_goes_on_without_unreachable_nodes) {
    const int32_t timeout_ms = config::dictionary_cache_refresh_timeout_ms;
    config::dictionary_cache_refresh_timeout_ms = 5000;
    DeferOp reset_timeout([&]() { config::dictionary_cache_refresh_timeout_ms = timeout_ms; });

    TDictionaryCacheSink t_sink;
    t_sink.nodes.resize(2);
    // No stub can be created for port 70000. Nothing listens on port 1, so the RPC to node 1 fails.
    t_sink.nodes[0].__set_hostname("127.0.0.1");
    t_sink.nodes[0].__set_port(70000);
    t_sink.nodes[1].__set_hostname("127.0.0.1");
    t_sink.nodes[1].__set_port(1);
    t_sink.__set_skip_failed_nodes(true);

    std::vector<RefCountClosure<PProcessDictionaryCacheResult>*> closures;
    for (size_t i = 0; i < t_sink.nodes.size(); i++) {
        closures.push_back(new RefCountClosure<PProcessDictionaryCacheResult>());
        closures.back()->ref();
    }
    DeferOp release_closures([&]() {
        for (auto* closure : closures) {
            if (closure->unref()) {
                delete closure;
            }
        }
    });
    ChunkPB pchunk;
    POlapTableSchemaParam pschema;

    // Without skip_failed_nodes, a node without a stub fails the refresh.
    TDictionaryCacheSink strict_sink = t_sink;
    strict_sink.__set_skip_failed_nodes(false);
    DictionaryCacheWriter strict_writer(strict_sink, nullptr, nullptr);
    std::vector<bool> strict_sent(t_sink.nodes.size(), false);
    ASSERT_FALSE(strict_writer._send_request(&pchunk, &pschema, closures, strict_sent).ok());
    ASSERT_FALSE(strict_sent[0]);
    ASSERT_FALSE(strict_sent[1]);

    DictionaryCacheWriter writer(t_sink, nullptr, nullptr);
    std::vector<bool> sent(t_sink.nodes.size(), false);
    ASSERT_OK(writer._send_request(&pchunk, &pschema, closures, sent));
    ASSERT_FALSE(sent[0]);
    ASSERT_TRUE(sent[1]);
    ASSERT_TRUE(writer._is_node_failed(0));
    ASSERT_FALSE(writer._is_node_failed(1));

    // Node 1 was the last node left, so its failed RPC fails the refresh.
    ASSERT_FALSE(writer._wait_response(closures, sent).ok());
    ASSERT_TRUE(writer._is_node_failed(1));

    std::vector<bool> none_sent(t_sink.nodes.size(), false);
    auto st = writer._send_request(&pchunk, &pschema, closures, none_sent);
    ASSERT_FALSE(st.ok());
    ASSERT_EQ("refreshing dictionary cache failed on every node", st.message());
    ASSERT_OK(writer._wait_response(closures, none_sent));
}

} // namespace starrocks
