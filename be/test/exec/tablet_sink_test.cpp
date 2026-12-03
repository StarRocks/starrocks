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

#include "exec/tablet_sink.h"

#include <gtest/gtest.h>

#include <fstream>
#include <sstream>

#include "column/column.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/tracer.h"
#include "exec/tablet_info.h"
#include "exprs/expr.h"
#include "runtime/decimalv2_value.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "testutil/assert.h"
#include "util/defer_op.h"
#include "util/slice.h"

namespace starrocks {

class TabletSinkTest : public ::testing::Test {
public:
    void SetUp() override {
        _db_id = 1;
        _table_id = 2;
        _txn_id = 3;
        _exec_env = ExecEnv::GetInstance();
        _object_pool = std::make_unique<ObjectPool>();
        _desc_tbl = _build_descriptor_table();
        _data_sink = _build_data_sink();
    }

protected:
    std::unique_ptr<RuntimeState> _build_runtime_state() {
        TQueryOptions query_options;
        query_options.query_type = TQueryType::LOAD;
        TUniqueId fragment_id;
        TQueryGlobals query_globals;
        auto runtime_state = std::make_unique<RuntimeState>(fragment_id, query_options, query_globals, _exec_env);
        TUniqueId id;
        runtime_state->init_mem_trackers(id);
        runtime_state->set_db("test_db");
        runtime_state->set_load_label("test_label");
        runtime_state->set_txn_id(_txn_id);
        return runtime_state;
    }

    TDescriptorTable _build_descriptor_table() {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_VARCHAR)
                                       .column_name("varchar_col")
                                       .column_pos(1)
                                       .length(10)
                                       .build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_DECIMALV2)
                                       .column_name("decimalv2_col")
                                       .column_pos(2)
                                       .precision(10)
                                       .scale(2)
                                       .build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_DECIMAL64)
                                       .column_name("decimal64_col")
                                       .column_pos(3)
                                       .precision(10)
                                       .scale(2)
                                       .build());
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("int_col").column_pos(4).build());
        tuple_builder.build(&dtb);
        return dtb.desc_tbl();
    }

    TDataSink _build_data_sink() {
        TOlapTableSink table_sink;
        table_sink.load_id.hi = 0;
        table_sink.load_id.lo = 0;
        table_sink.db_id = _db_id;
        table_sink.db_name = "test";
        table_sink.table_id = _table_id;
        table_sink.table_name = "test";
        table_sink.txn_id = _txn_id;
        table_sink.num_replicas = 1;
        table_sink.keys_type = TKeysType::DUP_KEYS;
        table_sink.tuple_id = _desc_tbl.tupleDescriptors[0].id;

        TOlapTableSchemaParam& schema = table_sink.schema;
        schema.db_id = _db_id;
        schema.table_id = _table_id;
        schema.version = 0;
        schema.tuple_desc = _desc_tbl.tupleDescriptors[0];
        schema.slot_descs = _desc_tbl.slotDescriptors;
        schema.indexes.resize(1);
        schema.indexes[0].id = 0;
        schema.indexes[0].columns = {"varchar_col", "decimalv2_col", "decimal64_col", "int_col"};

        TOlapTablePartitionParam& partition = table_sink.partition;
        partition.db_id = _db_id;
        partition.table_id = _table_id;
        partition.version = 0;
        partition.distributed_columns.push_back("int_col");
        partition.partitions.resize(1);
        partition.partitions[0].id = 0;
        partition.partitions[0].indexes.resize(1);
        partition.partitions[0].indexes[0].index_id = 0;
        partition.partitions[0].indexes[0].tablet_ids.push_back(0);

        TOlapTableLocationParam& location = table_sink.location;
        location.db_id = _db_id;
        location.table_id = _table_id;
        location.version = 0;
        location.tablets.resize(1);
        location.tablets[0].tablet_id = 0;
        location.tablets[0].node_ids.push_back(0);

        TNodesInfo& nodes_info = table_sink.nodes_info;
        nodes_info.version = 0;
        nodes_info.nodes.resize(1);
        nodes_info.nodes[0].id = 0;
        nodes_info.nodes[0].option = 0;
        nodes_info.nodes[0].host = "127.0.0.1";
        nodes_info.nodes[0].async_internal_port = 8060;

        TDataSink data_sink;
        data_sink.__set_olap_table_sink(table_sink);
        return data_sink;
    }

    std::string _read_error_log_file(const std::string& relative_path, ExecEnv* exec_env) {
        if (relative_path.empty()) {
            return "";
        }
        std::string absolute_path = exec_env->load_path_mgr()->get_load_error_absolute_path(relative_path);
        std::ifstream file(absolute_path);
        if (!file.is_open()) {
            return "";
        }
        std::stringstream buffer;
        buffer << file.rdbuf();
        return buffer.str();
    }

    std::unique_ptr<OlapTableSink> _setup_sink(std::unique_ptr<RuntimeState>& runtime_state, DescriptorTbl*& desc_tbl) {
        runtime_state = _build_runtime_state();
        CHECK_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                       config::vector_chunk_size));
        runtime_state->set_desc_tbl(desc_tbl);

        auto sink =
                std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
        CHECK_OK(sink->init(_data_sink, runtime_state.get()));
        CHECK_OK(sink->prepare(runtime_state.get()));
        return sink;
    }

    void _fill_chunk_base_data(ChunkPtr& chunk, const std::vector<SlotDescriptor*>& slots, size_t num_rows,
                               LogicalType skip_type) {
        for (size_t i = 0; i < slots.size(); ++i) {
            auto* slot = slots[i];
            if (slot->type().type == skip_type) {
                continue; // Skip the column being tested
            }
            auto* column = chunk->get_column_raw_ptr_by_slot_id(slot->id());
            if (slot->type().type == TYPE_INT) {
                for (size_t j = 0; j < num_rows; ++j) {
                    column->append_datum(Datum(static_cast<int32_t>(100 + j * 100)));
                }
            } else {
                // Fill other columns with default values
                for (size_t j = 0; j < num_rows; ++j) {
                    column->append_default();
                }
            }
        }
    }

    void _setup_chunk_slot_map(ChunkPtr& chunk, const std::vector<SlotDescriptor*>& slots) {
        chunk->reset_slot_id_to_index();
        for (size_t i = 0; i < slots.size(); ++i) {
            chunk->set_slot_id_to_index(slots[i]->id(), i);
        }
    }

    void _verify_error_log_contains_row_info(const std::string& error_log_path, ExecEnv* exec_env,
                                             const std::string& expected_row_debug, const std::string& error_keyword1,
                                             const std::string& error_keyword2) {
        std::string error_log_content = _read_error_log_file(error_log_path, exec_env);
        ASSERT_FALSE(error_log_content.empty())
                << "Error log file should not be empty. Relative path: " << error_log_path;
        ASSERT_NE(error_log_content.find("Row:"), std::string::npos) << "Error log should contain 'Row:' marker";
        ASSERT_NE(error_log_content.find(expected_row_debug), std::string::npos)
                << "Error log should contain the row debug information";
        ASSERT_NE(error_log_content.find(error_keyword1), std::string::npos)
                << "Error log should contain '" << error_keyword1 << "'";
        ASSERT_NE(error_log_content.find(error_keyword2), std::string::npos)
                << "Error log should contain '" << error_keyword2 << "'";
    }

    // Generic test helper for error message validation
    template <typename FillColumnFunc>
    void _test_error_log(LogicalType test_type, size_t slot_index, size_t num_rows, size_t error_row_index,
                         FillColumnFunc fill_column, const std::string& error_keyword1,
                         const std::string& error_keyword2) {
        std::unique_ptr<RuntimeState> runtime_state;
        DescriptorTbl* desc_tbl = nullptr;
        auto sink = _setup_sink(runtime_state, desc_tbl);

        ChunkPtr chunk(ChunkHelper::new_chunk(desc_tbl->get_tuple_descriptor(0)->slots(), num_rows).release());
        _fill_chunk_base_data(chunk, desc_tbl->get_tuple_descriptor(0)->slots(), num_rows, test_type);

        auto* slot = desc_tbl->get_tuple_descriptor(0)->slots()[slot_index];
        auto* column = chunk->get_column_raw_ptr_by_slot_id(slot->id());
        fill_column(column);

        chunk->materialized_nullable();
        _setup_chunk_slot_map(chunk, desc_tbl->get_tuple_descriptor(0)->slots());
        std::string expected_row_debug = chunk->debug_row(error_row_index);

        (void)sink->send_chunk(runtime_state.get(), chunk.get());

        std::string error_log_path = runtime_state->get_error_log_file_path();
        ExecEnv* exec_env = runtime_state->exec_env();
        // The destructor will close and flush the error log file
        runtime_state.reset();

        _verify_error_log_contains_row_info(error_log_path, exec_env, expected_row_debug, error_keyword1,
                                            error_keyword2);
    }

    int64_t _db_id;
    int64_t _table_id;
    int64_t _txn_id;
    ExecEnv* _exec_env;
    std::unique_ptr<ObjectPool> _object_pool;
    TDescriptorTable _desc_tbl;
    TDataSink _data_sink;
};

TEST_F(TabletSinkTest, test_varchar_error_log) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    _test_error_log(
            TYPE_VARCHAR, 0, 3, 1,
            [](Column* col) {
                col->append_datum(Datum(Slice("short")));
                col->append_datum(Datum(Slice("this_is_a_very_long_string_that_exceeds_max_length")));
                col->append_datum(Datum(Slice("medium_str")));
            },
            "String", "too long");
}

TEST_F(TabletSinkTest, test_decimal_error_log) {
    _test_error_log(
            TYPE_DECIMALV2, 1, 2, 1,
            [](Column* col) {
                col->append_datum(Datum(DecimalV2Value(12345, 2)));
                col->append_datum(Datum(DecimalV2Value(100000000, 0)));
            },
            "Decimal", "out of range");
}

TEST_F(TabletSinkTest, test_close_wait_twice_after_cancel) {
#ifdef __APPLE__
    GTEST_SKIP() << "OpenTelemetry tracing is disabled on macOS";
#else
    std::string old_jaeger_endpoint = config::jaeger_endpoint;
    config::jaeger_endpoint = "127.0.0.1:16831";
    Tracer::reinitialize_for_test();
    DeferOp defer([&]() {
        config::jaeger_endpoint = old_jaeger_endpoint;
        Tracer::reinitialize_for_test();
    });

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    ASSERT_TRUE(sink->_span->IsRecording());

    // set_cancelled() then pending_finish() both close the sink when a load is cancelled
    Status first = sink->close_wait(runtime_state.get(), Status::Cancelled("Cancelled by pipeline engine"));
    ASSERT_TRUE(first.is_cancelled());
    Status second = sink->close_wait(runtime_state.get(), Status::OK());
    ASSERT_TRUE(second.is_cancelled());
#endif
}

TEST_F(TabletSinkTest, test_close_skipped_after_init_failure) {
    std::unique_ptr<RuntimeState> runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);

    auto& indexes = _data_sink.olap_table_sink.schema.indexes;
    indexes.push_back(indexes.front());
    indexes.back().id = 1;

    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    Status init_status = sink->init(_data_sink, runtime_state.get());
    ASSERT_ERROR(init_status);
    ASSERT_FALSE(sink->_is_initialized);
    ASSERT_EQ(nullptr, sink->_span);
    ASSERT_EQ(nullptr, sink->ts_profile());
    ASSERT_EQ(nullptr, sink->_tablet_sink_sender);
    ASSERT_OK(sink->open(runtime_state.get()));
    ASSERT_OK(sink->try_open(runtime_state.get()));
    ASSERT_TRUE(sink->is_open_done());
    ASSERT_OK(sink->open_wait());
    ASSERT_FALSE(sink->is_full());
    ASSERT_OK(sink->try_close(runtime_state.get()));
    ASSERT_TRUE(sink->is_close_done());
    EXPECT_STATUS(init_status, sink->close_wait(runtime_state.get(), init_status));
    EXPECT_STATUS(init_status, sink->close_wait(runtime_state.get(), Status::OK()));
    EXPECT_STATUS(init_status, sink->close(runtime_state.get(), init_status));
}

TEST_F(TabletSinkTest, test_close_before_prepare) {
    std::unique_ptr<RuntimeState> runtime_state = _build_runtime_state();
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_TRUE(sink->_is_initialized);
    ASSERT_NE(nullptr, sink->_span);
    ASSERT_EQ(nullptr, sink->ts_profile());
    ASSERT_EQ(nullptr, sink->_tablet_sink_sender);

    Status close_status = Status::InternalError("prepare failed");
    ASSERT_OK(sink->try_close(runtime_state.get()));
    ASSERT_TRUE(sink->is_close_done());
    EXPECT_STATUS(close_status, sink->close_wait(runtime_state.get(), close_status));
    EXPECT_STATUS(close_status, sink->close_wait(runtime_state.get(), Status::OK()));
    EXPECT_STATUS(close_status, sink->close(runtime_state.get(), close_status));
}

TEST_F(TabletSinkTest, test_close_after_prepare_failure) {
    std::unique_ptr<RuntimeState> runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);

    _data_sink.olap_table_sink.tuple_id = 999;
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    Status prepare_status = sink->prepare(runtime_state.get());
    ASSERT_ERROR(prepare_status);
    ASSERT_NE(nullptr, sink->_span);
    ASSERT_NE(nullptr, sink->profile());
    ASSERT_NE(nullptr, sink->ts_profile());
    ASSERT_EQ(nullptr, sink->_tablet_sink_sender);

    EXPECT_STATUS(prepare_status, sink->close_wait(runtime_state.get(), prepare_status));
    EXPECT_STATUS(prepare_status, sink->close_wait(runtime_state.get(), Status::OK()));
}

TEST_F(TabletSinkTest, test_decimalv3_error_log) {
    _test_error_log(
            TYPE_DECIMAL64, 2, 2, 1,
            [](Column* col) {
                col->append_datum(Datum(static_cast<int64_t>(12345)));
                col->append_datum(Datum(static_cast<int64_t>(10000000000LL)));
            },
            "Decimal", "out of range");
}

// Automatic partition: a chunk with rows whose partition the table lacks makes the nonblocking send request the
// partition and return EAgain, and OlapTableSinkOperator sends the same chunk again once the partition exists. The
// first send already validated the chunk, and in doing so replaced the nullable column of each NOT NULL slot with
// its data column, so the chunk no longer shows which rows held a NULL there.
class OlapTableSinkAutomaticPartitionTest : public TabletSinkTest {
public:
    void SetUp() override {
        TabletSinkTest::SetUp();
        _desc_tbl = _build_automatic_partition_descriptor_table();
        _data_sink = _build_automatic_partition_data_sink();
    }

protected:
    // Output slot index of each column.
    enum { kK = 0, kP, kV, kS };

    // k BIGINT NOT NULL (the key), p INT NOT NULL (the partition column), v INT NOT NULL, s VARCHAR(3) NULL.
    static TDescriptorTable _build_automatic_partition_descriptor_table() {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k").column_pos(0).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("p").column_pos(1).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("v").column_pos(2).nullable(false).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_VARCHAR)
                                       .length(3)
                                       .column_name("s")
                                       .column_pos(3)
                                       .nullable(true)
                                       .build());
        tuple_builder.build(&dtb);
        return dtb.desc_tbl();
    }

    // Range partitioned on p, and no partition yet: FE sends only the shadow partition of automatic partition,
    // which takes no row.
    TDataSink _build_automatic_partition_data_sink() {
        TDataSink data_sink = _build_data_sink();
        TOlapTableSink& table_sink = data_sink.olap_table_sink;
        table_sink.keys_type = TKeysType::PRIMARY_KEYS;
        table_sink.schema.indexes[0].columns = {"k", "p", "v", "s"};
        TOlapTablePartitionParam& partition = table_sink.partition;
        partition.distributed_columns = {"k"};
        partition.__set_partition_columns({"p"});
        partition.__set_enable_automatic_partition(true);
        partition.partitions[0].__set_is_shadow_partition(true);
        return data_sink;
    }

    static TExprNode _int_literal(int32_t value) {
        TExprNode node;
        node.node_type = TExprNodeType::INT_LITERAL;
        node.num_children = 0;
        node.type = TypeDescriptor(TYPE_INT).to_thrift();
        node.__set_is_nullable(false);
        TIntLiteral literal;
        literal.value = value;
        node.__set_int_literal(literal);
        return node;
    }

    // The partition FE creates for the request: [0, 100) on p, in the tablet of the shadow partition.
    TOlapTablePartition _created_partition() const {
        TOlapTablePartition partition;
        partition.id = 1;
        partition.indexes = _data_sink.olap_table_sink.partition.partitions[0].indexes;
        partition.__set_start_keys({_int_literal(0)});
        partition.__set_end_keys({_int_literal(100)});
        return partition;
    }

    // The chunk the sink is given, every column nullable as the scanner of a load makes them
    // (FileScanner::materialize). Every row goes to p = 1, which no partition takes yet:
    //   row 0: (1, 1, 10, "a")
    //   row 1: (NULL, 1, 20, "b")  a NULL key
    //   row 2: (3, 1, NULL, "c")   a NULL in NOT NULL v
    //   row 3: (4, 1, 40, "long")  a string too long for VARCHAR(3)
    //   row 4: (5, 1, 50, NULL)
    static ChunkPtr _build_chunk(const std::vector<SlotDescriptor*>& slots) {
        auto chunk = std::make_shared<Chunk>();
        auto k = ColumnHelper::create_column(slots[kK]->type(), true);
        k->append_datum(Datum(int64_t(1)));
        k->append_nulls(1);
        for (int64_t v : {3, 4, 5}) {
            k->append_datum(Datum(v));
        }
        chunk->append_column(std::move(k), slots[kK]->id());

        auto p = ColumnHelper::create_column(slots[kP]->type(), true);
        for (int i = 0; i < 5; ++i) {
            p->append_datum(Datum(int32_t(1)));
        }
        chunk->append_column(std::move(p), slots[kP]->id());

        auto v = ColumnHelper::create_column(slots[kV]->type(), true);
        v->append_datum(Datum(int32_t(10)));
        v->append_datum(Datum(int32_t(20)));
        v->append_nulls(1);
        v->append_datum(Datum(int32_t(40)));
        v->append_datum(Datum(int32_t(50)));
        chunk->append_column(std::move(v), slots[kV]->id());

        auto s = ColumnHelper::create_column(slots[kS]->type(), true);
        for (const char* value : {"a", "b", "c", "long"}) {
            s->append_datum(Datum(Slice(value)));
        }
        s->append_nulls(1);
        chunk->append_column(std::move(s), slots[kS]->id());
        return chunk;
    }

    // The output exprs of an INSERT plan: slot refs to the columns of the chunk the sink is given. The sink then
    // validates copies of the columns in a chunk of its own (_output_chunk), and the given chunk keeps its NULLs.
    std::vector<TExpr> _slot_ref_output_exprs() const {
        std::vector<TExpr> texprs;
        for (const auto& slot : _desc_tbl.slotDescriptors) {
            TExprNode node;
            node.node_type = TExprNodeType::SLOT_REF;
            node.type = slot.slotType;
            node.num_children = 0;
            TSlotRef slot_ref;
            slot_ref.slot_id = slot.id;
            slot_ref.tuple_id = slot.parent;
            node.__set_slot_ref(slot_ref);
            node.__set_is_nullable(true);
            TExpr texpr;
            texpr.nodes.emplace_back(std::move(node));
            texprs.emplace_back(std::move(texpr));
        }
        return texprs;
    }

    // Sends the chunk, whose rows need a partition the table lacks: the first send requests it and returns EAgain.
    // Once the partition exists, the second send of the same chunk must keep what the first send's validation
    // filtered: the NULL key and the NULL in v, and the long string, whose error is logged once.
    void _test_resend(bool with_output_exprs) {
        bool old_enable_check_string_lengths = config::enable_check_string_lengths;
        config::enable_check_string_lengths = true;
        DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

        auto runtime_state = _build_runtime_state();
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                        config::vector_chunk_size));
        runtime_state->set_desc_tbl(desc_tbl);
        Status status;
        auto sink = std::make_unique<OlapTableSink>(_object_pool.get(),
                                                    with_output_exprs ? _slot_ref_output_exprs() : std::vector<TExpr>(),
                                                    &status, runtime_state.get());
        ASSERT_OK(status);
        ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
        ASSERT_OK(sink->prepare(runtime_state.get()));
        // OlapTableSink::try_open opens the output exprs, but it also opens the node channels.
        ASSERT_OK(Expr::open(sink->_output_expr_ctxs, runtime_state.get()));
        const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
        ChunkPtr chunk = _build_chunk(slots);

        // No partition takes p = 1: the send requests one and returns EAgain to be called again with the same chunk.
        ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
        ASSERT_TRUE(sink->_has_automatic_partition);
        // Without output exprs the validation unwrapped the NOT NULL columns of the given chunk, NULLs and all.
        EXPECT_EQ(with_output_exprs, chunk->get_column_by_slot_id(slots[kK]->id())->is_nullable());
        EXPECT_EQ(with_output_exprs, chunk->get_column_by_slot_id(slots[kV]->id())->is_nullable());
        EXPECT_EQ(0, runtime_state->num_rows_load_filtered());
        EXPECT_EQ(0, runtime_state->num_rows_load_sink());

        // Without a FE the request fails at once. Give the sink the partition FE would have created instead.
        sink->_automatic_partition_token->wait();
        sink->_automatic_partition_status = Status::OK();
        ASSERT_OK(sink->_vectorized_partition->add_partitions({_created_partition()}));

        // No node channel is open, so sending fails; the rows are counted before that.
        (void)sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
        EXPECT_FALSE(sink->_has_automatic_partition);
        EXPECT_EQ(3, runtime_state->num_rows_load_filtered());
        EXPECT_EQ(2, runtime_state->num_rows_load_sink());
        EXPECT_EQ((std::vector<uint16_t>{0, 4}), sink->_validate_select_idx);

        Expr::close(sink->_output_expr_ctxs, runtime_state.get());
        std::string error_log_path = runtime_state->get_error_log_file_path();
        ExecEnv* exec_env = runtime_state->exec_env();
        sink.reset();
        // The destructor closes and flushes the error log file.
        runtime_state.reset();
        std::string error_log = _read_error_log_file(error_log_path, exec_env);
        size_t long_string_errors = 0;
        for (size_t pos = error_log.find("is too long"); pos != std::string::npos;
             pos = error_log.find("is too long", pos + 1)) {
            ++long_string_errors;
        }
        EXPECT_EQ(1, long_string_errors) << error_log;
    }
};

// A load plan has no output exprs: the sink validates the given chunk in place, so the resend gets a chunk without
// the NULLs that failed the first validation.
TEST_F(OlapTableSinkAutomaticPartitionTest, resend_keeps_the_first_validation) {
    _test_resend(false);
}

// An INSERT plan has output exprs: the resend goes on with the chunk the first send built and validated.
TEST_F(OlapTableSinkAutomaticPartitionTest, resend_with_output_exprs_keeps_the_first_validation) {
    _test_resend(true);
}

} // namespace starrocks
