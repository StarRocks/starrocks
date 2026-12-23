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

#include <filesystem>
#include <fstream>
#include <functional>
#include <optional>
#include <set>
#include <sstream>
#include <string_view>

#include "column/binary_column.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config.h"
#include "common/tracer.h"
#include "exec/tablet_info.h"
#include "exprs/expr.h"
#include "runtime/decimalv2_value.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/storage_engine.h"
#include "testutil/assert.h"
#include "testutil/sync_point.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/starrocks_metrics.h"
#include "util/uid_util.h"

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

// The two sinks of a double write, built as MultiOlapTableSink builds them, on a table with the NOT NULL columns
// id BIGINT and k INT, bucketed by id. Derives from OlapTableSinkAutomaticPartitionTest for _slot_ref_output_exprs().
class OlapTableSinkDoubleWriteTest : public OlapTableSinkAutomaticPartitionTest {
public:
    void SetUp() override {
        TabletSinkTest::SetUp();
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("id").column_pos(0).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("k").column_pos(1).nullable(false).build());
        tuple_builder.build(&dtb);
        _desc_tbl = dtb.desc_tbl();
        _data_sink = _build_data_sink();
        _data_sink.olap_table_sink.schema.indexes[0].columns = {"id", "k"};
        // __set_: a plain assignment leaves the field unset, and the sink falls back to random distribution.
        _data_sink.olap_table_sink.partition.__set_distributed_columns({"id"});
    }

    void TearDown() override {
        if (_first != nullptr) {
            Expr::close(_first->_output_expr_ctxs, _state.get());
        }
        if (_second != nullptr) {
            Expr::close(_second->_output_expr_ctxs, _state.get());
        }
    }

protected:
    // Builds _state, and _first and _second as MultiOlapTableSink builds them: with the output exprs of an INSERT plan
    // or with none, as for a load, the second from a copy of _data_sink with ignore_out_of_partition set, as FE plans
    // it, and taking the rows of the first. Both on `shared_profile` when given, as MultiOlapTableSink::set_profile
    // does.
    void _build_sinks(bool with_output_exprs, RuntimeProfile* shared_profile = nullptr) {
        _state = _build_runtime_state();
        DescriptorTbl* desc_tbl = nullptr;
        CHECK_OK(DescriptorTbl::create(_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                       config::vector_chunk_size));
        _state->set_desc_tbl(desc_tbl);
        TDataSink second_data_sink = _data_sink;
        second_data_sink.olap_table_sink.__set_ignore_out_of_partition(true);
        Status status;
        _first = std::make_unique<OlapTableSink>(_object_pool.get(),
                                                 with_output_exprs ? _slot_ref_output_exprs() : std::vector<TExpr>(),
                                                 &status, _state.get());
        CHECK_OK(status);
        _second = std::make_unique<OlapTableSink>(_object_pool.get(),
                                                  with_output_exprs ? _slot_ref_output_exprs() : std::vector<TExpr>(),
                                                  &status, _state.get());
        CHECK_OK(status);
        CHECK_OK(_first->init(_data_sink, _state.get()));
        CHECK_OK(_second->init(second_data_sink, _state.get()));
        _second->set_first_sink(_first.get());
        if (shared_profile != nullptr) {
            _first->set_profile(shared_profile);
            _second->set_profile(shared_profile);
        }
        CHECK_OK(_first->prepare(_state.get()));
        CHECK_OK(_second->prepare(_state.get()));
        // OlapTableSink::try_open opens the output exprs, but it also opens the node channels.
        CHECK_OK(Expr::open(_first->_output_expr_ctxs, _state.get()));
        CHECK_OK(Expr::open(_second->_output_expr_ctxs, _state.get()));
    }

    // A chunk whose id and k hold `ids` and `ks` (nullopt for NULL), both nullable as the scanner of a load makes them,
    // with its slot map set.
    ChunkPtr _new_chunk(const std::vector<std::optional<int64_t>>& ids, const std::vector<std::optional<int32_t>>& ks) {
        const auto& slots = _state->desc_tbl().get_tuple_descriptor(0)->slots();
        auto chunk = std::make_shared<Chunk>();
        auto id = ColumnHelper::create_column(slots[0]->type(), true);
        for (const auto& value : ids) {
            if (value.has_value()) {
                id->append_datum(Datum(*value));
            } else {
                id->append_nulls(1);
            }
        }
        auto k = ColumnHelper::create_column(slots[1]->type(), true);
        for (const auto& value : ks) {
            if (value.has_value()) {
                k->append_datum(Datum(*value));
            } else {
                k->append_nulls(1);
            }
        }
        chunk->append_column(std::move(id), slots[0]->id());
        chunk->append_column(std::move(k), slots[1]->id());
        _setup_chunk_slot_map(chunk, slots);
        return chunk;
    }

    // Sends `chunk` to the first sink, then to the second, in the order MultiOlapTableSink does. No node channel is
    // open, and none needs to be: a node channel sends no request for rows fewer than a batch, so each send succeeds.
    void _send_both(Chunk* chunk) {
        EXPECT_OK(_first->send_chunk(_state.get(), chunk));
        EXPECT_OK(_second->send_chunk(_state.get(), chunk));
    }

    // The first sink rejects the NULL in the NOT NULL column k. The second sink skips the row too.
    void _test_null_in_a_not_null_column(bool with_output_exprs) {
        _build_sinks(with_output_exprs);
        ChunkPtr chunk = _new_chunk({1, 2, 3}, {10, std::nullopt, 30});
        _send_both(chunk.get());
        EXPECT_EQ((std::vector<uint16_t>{0, 2}), _first->_validate_select_idx);
        EXPECT_EQ((std::vector<uint16_t>{0, 2}), _second->_validate_select_idx);
        EXPECT_EQ(1, _state->num_rows_load_filtered());
        // The second sink converts no chunk: it takes the one the first sink built, or the caller's.
        EXPECT_EQ(nullptr, _second->_output_chunk);
    }

    // An auto-increment id column: the plan puts NULL in id where the load wants an id. The first sink allocates the
    // ids, and the second sends the rows with the same ids.
    void _test_auto_increment_ids(bool with_output_exprs) {
        TOlapTableSink& table_sink = _data_sink.olap_table_sink;
        table_sink.__set_null_expr_in_auto_increment(false);
        table_sink.__set_miss_auto_increment_column(false);
        table_sink.__set_auto_increment_slot_id(_desc_tbl.slotDescriptors[0].id);
        // No FE: give the storage engine an interval of ids, which keep increasing across calls.
        int calls = 0;
        SyncPoint::GetInstance()->SetCallBack("StorageEngine::get_next_increment_id_interval.1", [&](void* arg) {
            ++calls;
            auto& meta = *(std::shared_ptr<AutoIncrementMeta>*)(arg);
            if (meta->max - meta->min < 1000) {
                meta->min = 1000;
                meta->max = 1000000;
            }
        });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("StorageEngine::get_next_increment_id_interval.1");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        _build_sinks(with_output_exprs);
        ChunkPtr chunk = _new_chunk({std::nullopt, std::nullopt, std::nullopt}, {1, 2, 3});
        _send_both(chunk.get());

        ASSERT_TRUE(_first->_vectorized_partition->is_hash_distribution());
        EXPECT_EQ(1, calls);
        // The chunk the sinks sent holds three ids, each allocated.
        Chunk* sent = with_output_exprs ? _first->_output_chunk.get() : chunk.get();
        const ColumnPtr& id = sent->get_column_by_slot_id(_desc_tbl.slotDescriptors[0].id);
        std::set<int64_t> ids;
        for (size_t row = 0; row < 3; ++row) {
            ASSERT_FALSE(id->is_null(row)) << row;
            const int64_t value = id->get(row).get_int64();
            EXPECT_GE(value, 1000) << row;
            ids.insert(value);
        }
        EXPECT_EQ(3, ids.size());
        // Rows are distributed by id, so equal hashes mean the second sink routed the same ids.
        EXPECT_EQ(_first->_record_hashes, _second->_record_hashes);
        EXPECT_EQ((std::vector<uint16_t>{0, 1, 2}), _second->_validate_select_idx);
        // The second sink converts no chunk: it takes the one the first sink built, or the caller's.
        EXPECT_EQ(nullptr, _second->_output_chunk);
    }

    std::unique_ptr<RuntimeState> _state;
    std::unique_ptr<OlapTableSink> _first;
    std::unique_ptr<OlapTableSink> _second;
};

// Load plan: the first sink rejects the NULL in the NOT NULL column k, and unwraps k in the chunk it shares with the
// second sink. The second sink skips the row too.
TEST_F(OlapTableSinkDoubleWriteTest, second_sink_skips_a_null_in_a_not_null_column) {
    _test_null_in_a_not_null_column(false);
}

// INSERT plan: same expectations. Each sink has output exprs, and the second takes the chunk the first built.
TEST_F(OlapTableSinkDoubleWriteTest, second_sink_skips_a_null_in_a_not_null_column_with_output_exprs) {
    _test_null_in_a_not_null_column(true);
}

TEST_F(OlapTableSinkDoubleWriteTest, second_sink_sends_no_row_when_the_first_rejects_every_row) {
    _build_sinks(false);
    ChunkPtr chunk = _new_chunk({1, 2}, {std::nullopt, std::nullopt});
    _send_both(chunk.get());
    EXPECT_TRUE(_first->_validate_select_idx.empty());
    EXPECT_TRUE(_second->_validate_select_idx.empty());
    EXPECT_EQ(2, _state->num_rows_load_filtered());
}

// A double write is one load: the second sink writes again rows the first sink loads, and adds nothing to the counters
// of the load. Counting its rows would lower the filtered fraction that max_filter_ratio checks.
TEST_F(OlapTableSinkDoubleWriteTest, second_sink_adds_nothing_to_the_load_counters) {
    _build_sinks(false);
    ChunkPtr chunk = _new_chunk({1, 2, 3}, {10, std::nullopt, 30});
    ASSERT_OK(_first->send_chunk(_state.get(), chunk.get()));
    EXPECT_EQ(2, _state->num_rows_load_sink());
    EXPECT_EQ(1, _state->num_rows_load_filtered());
    const int64_t loaded_bytes = _state->num_bytes_load_sink();
    EXPECT_GT(loaded_bytes, 0);
    auto* metrics = StarRocksMetrics::instance();
    const int64_t metric_rows = metrics->load_rows_total.value();
    const int64_t metric_bytes = metrics->load_bytes_total.value();
    ASSERT_OK(_second->send_chunk(_state.get(), chunk.get()));
    EXPECT_EQ((std::vector<uint16_t>{0, 2}), _second->_validate_select_idx);
    EXPECT_EQ(2, _state->num_rows_load_sink());
    EXPECT_EQ(1, _state->num_rows_load_filtered());
    EXPECT_EQ(loaded_bytes, _state->num_bytes_load_sink());
    EXPECT_EQ(metric_rows, metrics->load_rows_total.value());
    EXPECT_EQ(metric_bytes, metrics->load_bytes_total.value());
}

// The second sink follows the first sink's decision on each chunk.
TEST_F(OlapTableSinkDoubleWriteTest, second_sink_takes_the_rows_of_each_chunk) {
    _build_sinks(false);
    ChunkPtr chunk1 = _new_chunk({1, 2, 3}, {10, std::nullopt, 30});
    _send_both(chunk1.get());
    EXPECT_EQ((std::vector<uint16_t>{0, 2}), _second->_validate_select_idx);
    ChunkPtr chunk2 = _new_chunk({4, 5, 6}, {std::nullopt, 50, 60});
    _send_both(chunk2.get());
    EXPECT_EQ((std::vector<uint16_t>{1, 2}), _second->_validate_select_idx);
}

// Load plan: the first sink fills the ids in the chunk it shares with the second sink.
TEST_F(OlapTableSinkDoubleWriteTest, auto_increment_ids_are_allocated_once) {
    _test_auto_increment_ids(false);
}

// INSERT plan: the second sink sends the chunk the first sink built and filled, instead of allocating ids of its own.
TEST_F(OlapTableSinkDoubleWriteTest, auto_increment_ids_are_allocated_once_with_output_exprs) {
    _test_auto_increment_ids(true);
}

// The sinks of a double write share a profile, where the last sink to close sets each counter. A later sink neither
// converts nor validates a chunk, and counts no filtered row: the profile keeps the row counts and times of the first.
TEST_F(OlapTableSinkDoubleWriteTest, later_sink_keeps_the_counts_and_times_of_the_first_in_a_shared_profile) {
    RuntimeProfile profile("OlapTableSink");
    _build_sinks(false, &profile);
    ChunkPtr chunk = _new_chunk({1, 2, 3}, {10, std::nullopt, 30});
    _send_both(chunk.get());
    (void)_first->close_wait(_state.get(), Status::Cancelled("test"));
    (void)_second->close_wait(_state.get(), Status::Cancelled("test"));
    EXPECT_GT(_first->_validate_data_ns, 0);
    EXPECT_EQ(0, _second->_validate_data_ns);
    EXPECT_EQ(1, _first->_number_filtered_rows);
    EXPECT_EQ(0, _second->_number_filtered_rows);
    const auto* counters = _first->_ts_profile;
    EXPECT_EQ(_first->_validate_data_ns, counters->validate_data_timer->value());
    EXPECT_EQ(_first->_convert_batch_ns, counters->convert_chunk_timer->value());
    EXPECT_EQ(3, counters->input_rows_counter->value());
    EXPECT_EQ(2, counters->output_rows_counter->value());
    EXPECT_EQ(1, counters->filtered_rows_counter->value());
}

namespace {
using namespace std::string_literals;

// A CHAR column holding `values`, NUL bytes included.
ColumnPtr char_column(const std::vector<std::string>& values) {
    auto column = BinaryColumn::create();
    for (const auto& value : values) {
        column->append(Slice(value));
    }
    return column;
}

ColumnPtr nullable_char_column(const std::vector<std::string>& values, const std::vector<uint8_t>& is_null) {
    auto nulls = NullColumn::create();
    for (uint8_t flag : is_null) {
        nulls->append(flag);
    }
    return NullableColumn::create(char_column(values), std::move(nulls));
}
} // namespace

// Every reader of a CHAR column returns its value cut at the first NUL. A load stores the value cut the same way.
TEST(CutCharValuesAtNulTest, cuts_each_value_at_its_first_nul) {
    ColumnPtr column = char_column({"b\0x"s, "ab"s, ""s, "\0z"s, "abcd"s, "b\0\0\0"s, "中\0x"s});
    ColumnPtr cut = cut_char_values_at_nul(column);
    ASSERT_NE(column.get(), cut.get());
    ASSERT_FALSE(cut->is_nullable());
    const auto* binary = down_cast<const BinaryColumn*>(cut.get());
    ASSERT_EQ(7, binary->size());
    EXPECT_EQ("b", binary->get_slice(0).to_string());
    EXPECT_EQ("ab", binary->get_slice(1).to_string());
    EXPECT_EQ("", binary->get_slice(2).to_string());
    EXPECT_EQ("", binary->get_slice(3).to_string());
    EXPECT_EQ("abcd", binary->get_slice(4).to_string());
    EXPECT_EQ("b", binary->get_slice(5).to_string());
    EXPECT_EQ("中", binary->get_slice(6).to_string());
    // The column passed in is left as it was: whoever else holds it keeps its bytes.
    EXPECT_EQ("b\0x"s, down_cast<const BinaryColumn*>(column.get())->get_slice(0).to_string());
}

// The common case costs no copy: a column with no NUL comes back as it is.
TEST(CutCharValuesAtNulTest, returns_a_column_without_nul_itself) {
    ColumnPtr column = char_column({"a", "bc", "", "abcd"});
    EXPECT_EQ(column.get(), cut_char_values_at_nul(column).get());
    ColumnPtr empty_values = char_column({"", ""});
    EXPECT_EQ(empty_values.get(), cut_char_values_at_nul(empty_values).get());
    ColumnPtr no_rows = char_column({});
    EXPECT_EQ(no_rows.get(), cut_char_values_at_nul(no_rows).get());
}

// NULL rows stay NULL, even when the bytes under one hold a NUL.
TEST(CutCharValuesAtNulTest, keeps_null_rows_null) {
    ColumnPtr column = nullable_char_column({"b\0x"s, "y\0z"s, "c"s}, {0, 1, 0});
    ColumnPtr cut = cut_char_values_at_nul(column);
    ASSERT_NE(column.get(), cut.get());
    ASSERT_TRUE(cut->is_nullable());
    EXPECT_FALSE(cut->is_null(0));
    EXPECT_TRUE(cut->is_null(1));
    EXPECT_FALSE(cut->is_null(2));
    EXPECT_EQ("b", cut->get(0).get_slice().to_string());
    EXPECT_EQ("c", cut->get(2).get_slice().to_string());
    // The NULL flags are not copied: the cut column shares the input's null column.
    EXPECT_EQ(down_cast<const NullableColumn*>(column.get())->null_column().get(),
              down_cast<const NullableColumn*>(cut.get())->null_column().get());

    ColumnPtr clean = nullable_char_column({"b", ""}, {0, 1});
    EXPECT_EQ(clean.get(), cut_char_values_at_nul(clean).get());
}

// A CHAR value ends at its first NUL. The bytes after it count as data only when one of them is not a NUL.
TEST(CutCharValuesAtNulTest, finds_the_first_nul_and_the_bytes_after_it) {
    // An empty value whose data pointer is null.
    const Slice empty(static_cast<const char*>(nullptr), 0);
    EXPECT_EQ(0, first_nul_offset(empty));
    EXPECT_FALSE(has_bytes_after_nul(empty));
    const std::string no_nul = "abc";
    EXPECT_EQ(3, first_nul_offset(no_nul));
    EXPECT_FALSE(has_bytes_after_nul(no_nul));
    const std::string only_nul = "\0"s;
    EXPECT_EQ(0, first_nul_offset(only_nul));
    EXPECT_FALSE(has_bytes_after_nul(only_nul));
    const std::string leading_nul = "\0x"s;
    EXPECT_EQ(0, first_nul_offset(leading_nul));
    EXPECT_TRUE(has_bytes_after_nul(leading_nul));
    const std::string trailing_nuls = "b\0\0"s;
    EXPECT_EQ(1, first_nul_offset(trailing_nuls));
    EXPECT_FALSE(has_bytes_after_nul(trailing_nuls));
    const std::string last_byte_after_nuls = "b\0\0x"s;
    EXPECT_EQ(1, first_nul_offset(last_byte_after_nuls));
    EXPECT_TRUE(has_bytes_after_nul(last_byte_after_nuls));
}

// The bytes after the NUL are scanned 16 or 32 at a time, then one by one. Each suffix length lands on either side of
// those widths, the value starts at aligned and unaligned offsets of a larger buffer, and the bytes just before and
// after the value are not NUL: they are not part of it and must not count.
TEST(CutCharValuesAtNulTest, scans_the_bytes_after_the_nul_in_any_layout) {
    for (size_t suffix : {15, 16, 17, 31, 32, 33, 40, 64}) {
        for (size_t offset : {0, 1, 3, 7}) {
            std::string buffer(offset + 2 + suffix + 8, 'z');
            char* data = buffer.data() + offset;
            data[0] = 'b';
            std::fill_n(data + 1, 1 + suffix, '\0');
            const Slice value(data, 2 + suffix);
            EXPECT_EQ(1, first_nul_offset(value)) << "suffix " << suffix << ", offset " << offset;
            EXPECT_FALSE(has_bytes_after_nul(value)) << "suffix " << suffix << ", offset " << offset;
            // A single byte other than NUL anywhere after the NUL, up to the last byte of the value, high bit or not.
            for (size_t pos = 2; pos < value.size; ++pos) {
                for (int byte : {int{'x'}, 0x80, 0xff}) {
                    data[pos] = static_cast<char>(byte);
                    EXPECT_TRUE(has_bytes_after_nul(value)) << "suffix " << suffix << ", offset " << offset
                                                            << ", position " << pos << ", byte " << byte;
                    data[pos] = '\0';
                }
            }
        }
    }
    // A value without NUL, followed by a NUL that is not part of it.
    const std::string abc_nul = "abc\0"s;
    const Slice abc(abc_nul.data(), 3);
    EXPECT_EQ(3, first_nul_offset(abc));
    EXPECT_FALSE(has_bytes_after_nul(abc));
}

namespace {
// The bytes of the CHAR value of `slot` in `row`, padding included.
std::string stored_bytes(const Chunk& chunk, SlotId slot, size_t row) {
    const auto* binary =
            down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(chunk.get_column_by_slot_id(slot).get()));
    return binary->get_slice(row).to_string();
}

// A partition key of a CHAR(4) column as FE sends it: a STRING_LITERAL TExprNode of type VARCHAR (len 4) holding
// `value`, NUL bytes included.
TExprNode varchar_literal(const std::string& value) {
    TExprNode key;
    key.node_type = TExprNodeType::STRING_LITERAL;
    TypeDescriptor key_type(TYPE_VARCHAR);
    key_type.len = 4;
    key.type = key_type.to_thrift();
    key.num_children = 0;
    key.__set_string_literal(TStringLiteral());
    key.string_literal.value = value;
    return key;
}
} // namespace

// A table with a nullable CHAR(4) column `c` and an INT column `k`. The sink has no output expressions, as for a
// stream load, so it works on the chunk the test holds, which then shows the bytes it routed and padded.
class OlapTableSinkCharNulTest : public TabletSinkTest {
public:
    void SetUp() override {
        TabletSinkTest::SetUp();
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_CHAR)
                                       .length(4)
                                       .nullable(true)
                                       .column_name("c")
                                       .column_pos(1)
                                       .build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).nullable(false).column_name("k").column_pos(2).build());
        tuple_builder.build(&dtb);
        _desc_tbl = dtb.desc_tbl();
        _data_sink = _build_data_sink();
        _data_sink.olap_table_sink.schema.indexes[0].columns = {"c", "k"};
    }

protected:
    // A chunk whose `c` holds `values` (nullopt for NULL) and whose `k` holds the row number, with its slot map set.
    ChunkPtr _new_chunk(DescriptorTbl* desc_tbl, const std::vector<std::optional<std::string>>& values) {
        const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
        auto chunk = std::make_shared<Chunk>();
        auto c = ColumnHelper::create_column(slots[0]->type(), true);
        auto k = ColumnHelper::create_column(slots[1]->type(), true);
        for (size_t row = 0; row < values.size(); ++row) {
            if (values[row].has_value()) {
                c->append_datum(Datum(Slice(*values[row])));
            } else {
                c->append_nulls(1);
            }
            k->append_datum(Datum(static_cast<int32_t>(row)));
        }
        chunk->append_column(std::move(c), slots[0]->id());
        chunk->append_column(std::move(k), slots[1]->id());
        _setup_chunk_slot_map(chunk, slots);
        return chunk;
    }

    // Sends _new_chunk(values) and returns it. No node channel is open, so the send fails after the rows are
    // validated, routed and padded.
    ChunkPtr _send(OlapTableSink* sink, RuntimeState* state, DescriptorTbl* desc_tbl,
                   const std::vector<std::optional<std::string>>& values) {
        ChunkPtr chunk = _new_chunk(desc_tbl, values);
        (void)sink->send_chunk(state, chunk.get());
        return chunk;
    }

    // Partitions the table by LIST on `c`, with one partition (id 0) keyed by varchar_literal(key).
    void _set_list_partition(const std::string& key) {
        auto& partition = _data_sink.olap_table_sink.partition;
        partition.__set_partition_columns({"c"});
        partition.partitions[0].__set_in_keys({{varchar_literal(key)}});
    }

    // The second sink of a double write, built on `state` as MultiOlapTableSink builds it, from a copy of _data_sink
    // with ignore_out_of_partition set, as FE plans the second sink, and taking the rows of `first`. Initialized and
    // prepared.
    std::unique_ptr<OlapTableSink> _second_sink(RuntimeState* state, OlapTableSink* first) {
        TDataSink data_sink = _data_sink;
        data_sink.olap_table_sink.__set_ignore_out_of_partition(true);
        Status status;
        auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), &status, state);
        CHECK_OK(status);
        CHECK_OK(sink->init(data_sink, state));
        sink->set_first_sink(first);
        CHECK_OK(sink->prepare(state));
        return sink;
    }
};

TEST_F(OlapTableSinkCharNulTest, value_with_nul_hashes_and_is_stored_as_its_cut_value) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    ChunkPtr chunk = _send(sink.get(), runtime_state.get(), desc_tbl, {"b"s, "b\0x"s, "b\0yz"s});
    ASSERT_EQ(3, sink->_record_hashes.size());
    EXPECT_EQ(sink->_record_hashes[0], sink->_record_hashes[1]);
    EXPECT_EQ(sink->_record_hashes[0], sink->_record_hashes[2]);
    for (size_t row = 0; row < 3; ++row) {
        EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, row)) << row;
    }
}

TEST_F(OlapTableSinkCharNulTest, value_with_nul_goes_to_the_list_partition_of_its_cut_value) {
    _set_list_partition("b");
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    _send(sink.get(), runtime_state.get(), desc_tbl, {"b"s, "b\0x"s});
    EXPECT_EQ(0, runtime_state->num_rows_load_filtered());
    ASSERT_EQ(2, sink->_partitions.size());
    for (OlapTablePartition* routed : sink->_partitions) {
        ASSERT_NE(nullptr, routed);
        EXPECT_EQ(0, routed->id);
    }
}

// A LIST partition keyed by a value with a NUL in it no longer takes that value: the row is cut, matches no key, and
// is filtered as out of partition.
TEST_F(OlapTableSinkCharNulTest, value_with_nul_misses_a_list_partition_keyed_by_its_raw_bytes) {
    _set_list_partition("b\0x"s);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    _send(sink.get(), runtime_state.get(), desc_tbl, {"b\0x"s});
    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(0, runtime_state->num_rows_load_sink());
    EXPECT_TRUE(sink->_validate_select_idx.empty());
    ASSERT_EQ(1, sink->_partitions.size());
    EXPECT_EQ(nullptr, sink->_partitions[0]);
}

// The length check counts every byte sent. A value too long for the column fails even if it reads as a short one.
// With enable_check_char_bytes_after_nul, the 3-byte value fails too.
TEST_F(OlapTableSinkCharNulTest, length_check_counts_every_byte_sent) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    bool old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
    DeferOp defer_check([&]() { config::enable_check_char_bytes_after_nul = old_enable_check_char_bytes_after_nul; });
    for (bool check_bytes_after_nul : {false, true}) {
        config::enable_check_char_bytes_after_nul = check_bytes_after_nul;
        std::unique_ptr<RuntimeState> runtime_state;
        DescriptorTbl* desc_tbl = nullptr;
        auto sink = _setup_sink(runtime_state, desc_tbl);
        // 6 bytes and 3 bytes into CHAR(4).
        _send(sink.get(), runtime_state.get(), desc_tbl, {"b\0xxxx"s, "b\0x"s});
        EXPECT_EQ(check_bytes_after_nul ? 2 : 1, runtime_state->num_rows_load_filtered()) << check_bytes_after_nul;
        EXPECT_EQ(check_bytes_after_nul ? 0 : 1, runtime_state->num_rows_load_sink()) << check_bytes_after_nul;
    }
}

TEST_F(OlapTableSinkCharNulTest, null_row_stays_null) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    ChunkPtr chunk = _send(sink.get(), runtime_state.get(), desc_tbl, {std::nullopt, "b\0x"s});
    const ColumnPtr& column = chunk->get_column_by_slot_id(c);
    ASSERT_TRUE(column->is_nullable());
    EXPECT_TRUE(column->is_null(0));
    EXPECT_FALSE(column->is_null(1));
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, 1));
}

// A column that is already cut holds no NUL in a value, so cutting it again keeps it as it is.
TEST_F(OlapTableSinkCharNulTest, second_cut_keeps_the_column) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b\0x"s, std::nullopt});
    sink->_cut_char_values_at_nul(chunk.get());
    const Column* cut = chunk->get_column_by_slot_id(c).get();
    EXPECT_EQ("b", stored_bytes(*chunk, c, 0));
    sink->_cut_char_values_at_nul(chunk.get());
    EXPECT_EQ(cut, chunk->get_column_by_slot_id(c).get());
}

// A double write without output expressions hands one chunk to two sinks in turn, and the first sink changes it before
// the second sees it: it pads each CHAR value to the column length. The second sink gets "b\0\0\0", and routes the row
// by the value the first sink routed by.
TEST_F(OlapTableSinkCharNulTest, both_sinks_of_a_double_write_route_the_cut_value) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    // Row 2: six bytes without a NUL into CHAR(4).
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, "b\0x"s, "bxxxxx"s});
    // No node channel is open, and none needs to be: a node channel sends no request for rows fewer than a batch.
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ(first->_record_hashes[0], first->_record_hashes[1]);
    EXPECT_EQ(first->_record_hashes[0], second->_record_hashes[0]);
    EXPECT_EQ(first->_record_hashes[1], second->_record_hashes[1]);
    for (size_t row = 0; row < 2; ++row) {
        EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, row)) << row;
    }
    // The first sink rejects row 2, and the second sink skips it too, though the padding leaves the four bytes "bxxx".
    EXPECT_EQ((std::vector<uint16_t>{0, 1}), first->_validate_select_idx);
    EXPECT_EQ((std::vector<uint16_t>{0, 1}), second->_validate_select_idx);
    EXPECT_EQ("bxxx", stored_bytes(*chunk, c, 2));
}

// The same on a table LIST-partitioned by the CHAR column. Row 2, six bytes into CHAR(4), is rejected by the first
// sink, which still cuts and pads it to "b\0\0\0" with the other rows; the second sink skips it too.
TEST_F(OlapTableSinkCharNulTest, both_sinks_of_a_double_write_route_the_cut_value_to_a_list_partition) {
    _set_list_partition("b");
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, "b\0x"s, "b\0xxxx"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ((std::vector<uint16_t>{0, 1}), first->_validate_select_idx);
    for (size_t row = 0; row < 2; ++row) {
        ASSERT_NE(nullptr, first->_partitions[row]) << row;
        EXPECT_EQ(0, first->_partitions[row]->id) << row;
        ASSERT_NE(nullptr, second->_partitions[row]) << row;
        EXPECT_EQ(0, second->_partitions[row]->id) << row;
        EXPECT_EQ(first->_record_hashes[row], second->_record_hashes[row]) << row;
    }
    // The first sink rejects row 2 but still cuts and pads it with the other rows.
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, 2));
    EXPECT_EQ((std::vector<uint16_t>{0, 1}), second->_validate_select_idx);
}

// With enable_check_char_bytes_after_nul, the first sink of a double write rejects "b\0x", and cuts and pads it with the
// other rows. The second sink takes the first sink's decision and skips the row too. Both accept NUL padding.
TEST_F(OlapTableSinkCharNulTest, both_sinks_of_a_double_write_reject_a_value_with_bytes_after_a_nul) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    bool old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
    config::enable_check_char_bytes_after_nul = true;
    DeferOp defer_check([&]() { config::enable_check_char_bytes_after_nul = old_enable_check_char_bytes_after_nul; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, "b\0x"s, "b\0"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, 1));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ((std::vector<uint16_t>{0, 2}), first->_validate_select_idx);
    EXPECT_EQ((std::vector<uint16_t>{0, 2}), second->_validate_select_idx);
    EXPECT_EQ(first->_record_hashes[0], first->_record_hashes[2]);
    EXPECT_EQ(first->_record_hashes[0], second->_record_hashes[0]);
    EXPECT_EQ(first->_record_hashes[2], second->_record_hashes[2]);
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, 2));
    // Only the first sink counts the rows, so each row counts once.
    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(2, runtime_state->num_rows_load_sink());
}

// Without the length check, "b\0\0\0x" (5 bytes) reaches CHAR(4): the first sink rejects it for the 'x' after a NUL,
// and its padding keeps the first 4 bytes, "b\0\0\0", which read as 'b'. The second sink skips the row too.
TEST_F(OlapTableSinkCharNulTest, double_write_skips_a_value_whose_bytes_after_a_nul_the_padding_drops) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = false;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    bool old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
    config::enable_check_char_bytes_after_nul = true;
    DeferOp defer_check([&]() { config::enable_check_char_bytes_after_nul = old_enable_check_char_bytes_after_nul; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, "b\0\0\0x"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ((std::vector<uint16_t>{0}), first->_validate_select_idx);
    EXPECT_EQ((std::vector<uint16_t>{0}), second->_validate_select_idx);
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c, 1));
    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
}

// With the length check off, a CHAR value longer than its column passes, and the padding cuts it to the column length.
// On a table bucketed by k and c, the second sink buckets each row by the values the table stores, hashed in the order
// of the distribution columns, the NULL included. The first sink buckets "ccccc" by all five bytes.
TEST_F(OlapTableSinkCharNulTest, double_write_buckets_a_composite_key_by_the_stored_values) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"k", "c"});
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = false;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    // k holds 0, 1 and 2.
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, std::nullopt, "ccccc"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));

    std::vector<uint32_t> expected(3, 0);
    auto k = Int32Column::create();
    for (int32_t value : {0, 1, 2}) {
        k->append(value);
    }
    k->crc32_hash(expected.data(), 0, 3);
    nullable_char_column({"b", "", "cccc"}, {0, 1, 0})->crc32_hash(expected.data(), 0, 3);
    ASSERT_TRUE(second->_vectorized_partition->is_hash_distribution());
    EXPECT_EQ(expected, second->_record_hashes);
    EXPECT_EQ(first->_record_hashes[0], second->_record_hashes[0]);
    EXPECT_NE(first->_record_hashes[2], second->_record_hashes[2]);
}

// The first sink keeps the CHAR columns of each chunk for the later sinks: the later sink routes the second chunk by
// the values of the second chunk.
TEST_F(OlapTableSinkCharNulTest, double_write_routes_each_chunk_by_its_own_char_values) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    const SlotId c = desc_tbl->get_tuple_descriptor(0)->slots()[0]->id();
    ChunkPtr chunk1 = _new_chunk(desc_tbl, {"b"s, "b"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk1.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk1.get()));
    // One CHAR column, never more.
    EXPECT_EQ(1, first->_routed_char_columns.size());
    const std::vector<uint32_t> hashes_of_the_first_chunk = first->_record_hashes;

    ChunkPtr chunk2 = _new_chunk(desc_tbl, {"c"s, "c"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk2.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk2.get()));
    EXPECT_EQ(1, first->_routed_char_columns.size());
    EXPECT_EQ(first->_record_hashes, second->_record_hashes);
    EXPECT_NE(first->_record_hashes[0], hashes_of_the_first_chunk[0]);
    EXPECT_EQ(std::string("c\0\0\0", 4), stored_bytes(*chunk2, c, 0));
}

// The first sink keeps the CHAR columns of a chunk whose every row fails too: the later sink puts back the columns of
// that chunk, not those of the chunk before, which has more rows, and sends no row.
TEST_F(OlapTableSinkCharNulTest, double_write_keeps_the_char_columns_of_a_chunk_whose_rows_all_fail) {
    _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    ChunkPtr chunk1 = _new_chunk(desc_tbl, {"a"s, "b"s, "c"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk1.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk1.get()));
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2}), second->_validate_select_idx);

    // Both values are longer than CHAR(4), which the length check rejects.
    ChunkPtr chunk2 = _new_chunk(desc_tbl, {"ccccc"s, "ddddd"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk2.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk2.get()));
    ASSERT_EQ(1, first->_routed_char_columns.size());
    EXPECT_EQ(2, first->_routed_char_columns[0].second->size());
    EXPECT_TRUE(first->_validate_select_idx.empty());
    EXPECT_TRUE(second->_validate_select_idx.empty());
    EXPECT_EQ(2, runtime_state->num_rows_load_filtered());
}

// The second sink copies the rows the first sink loads after its partition lookup: a valid row that no partition of
// the first sink takes stays out of the second sink's partition too, which replaces one of the first sink's.
TEST_F(OlapTableSinkCharNulTest, double_write_skips_a_row_no_partition_of_the_first_sink_takes) {
    _set_list_partition("b");
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    auto second = _second_sink(runtime_state.get(), first.get());
    // A partition of the second sink keyed "c", in the tablet of partition 0: added after prepare, which refuses two
    // partitions in one tablet.
    TOlapTablePartition partition_c;
    partition_c.id = 1;
    partition_c.indexes = _data_sink.olap_table_sink.partition.partitions[0].indexes;
    partition_c.__set_in_keys({{varchar_literal("c")}});
    ASSERT_OK(second->_vectorized_partition->add_partitions({partition_c}));
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, "c"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ((std::vector<uint16_t>{0}), first->_validate_select_idx);
    EXPECT_EQ((std::vector<uint16_t>{0}), second->_validate_select_idx);
    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
}

namespace {
// The rejected records `state` wrote, one line each: the row as the sink saw it, the error message and the source,
// separated by tabs. Removes the file: the next test that resolves the same path must not read these lines.
std::vector<std::string> take_rejected_records(RuntimeState* state) {
    std::vector<std::string> lines;
    const std::string& path = state->get_rejected_record_file_path();
    if (path.empty()) {
        return lines;
    }
    {
        std::ifstream file(path);
        for (std::string line; std::getline(file, line);) {
            lines.push_back(std::move(line));
        }
    }
    std::filesystem::remove(path);
    return lines;
}

constexpr std::string_view kBytesAfterNulMessage =
        "CHAR value has non-NUL bytes after a NUL byte. Column: 'c1'. Set BE config enable_check_char_bytes_after_nul "
        "to false to keep the bytes before the first NUL instead.";
} // namespace

// A row both sinks of a double write would reject is logged once: the second sink takes the decision of the first.
TEST_F(OlapTableSinkCharNulTest, double_write_logs_a_rejected_row_once) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
    bool old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
    config::enable_check_char_bytes_after_nul = true;
    DeferOp defer_check([&]() { config::enable_check_char_bytes_after_nul = old_enable_check_char_bytes_after_nul; });
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    runtime_state->_query_options.log_rejected_record_num = -1;
    // The rejected records go to a file named after the label.
    runtime_state->set_load_label(generate_uuid_string());
    auto second = _second_sink(runtime_state.get(), first.get());
    ChunkPtr chunk = _new_chunk(desc_tbl, {"b"s, "b\0x"s});
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    std::vector<std::string> records = take_rejected_records(runtime_state.get());
    ASSERT_EQ(1, records.size());
    // kBytesAfterNulMessage names column c1; this fixture's column is c.
    EXPECT_NE(std::string::npos, records[0].find("CHAR value has non-NUL bytes after a NUL byte. Column: 'c'."))
            << records[0];
    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
}

// A table with the CHAR(4) columns c1 and c2, a VARCHAR(4) column v and a VARBINARY(4) column vb, all nullable, and an
// INT column k, bucketed by c1. No output expressions, as for a stream load. Each test starts with
// enable_check_char_bytes_after_nul and enable_check_string_lengths on, and both are restored when it ends.
class OlapTableSinkCharBytesAfterNulTest : public TabletSinkTest {
public:
    void SetUp() override {
        TabletSinkTest::SetUp();
        config::enable_check_char_bytes_after_nul = true;
        config::enable_check_string_lengths = true;
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_CHAR)
                                       .length(4)
                                       .nullable(true)
                                       .column_name("c1")
                                       .column_pos(1)
                                       .build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_CHAR)
                                       .length(4)
                                       .nullable(true)
                                       .column_name("c2")
                                       .column_pos(2)
                                       .build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_VARCHAR)
                                       .length(4)
                                       .nullable(true)
                                       .column_name("v")
                                       .column_pos(3)
                                       .build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_VARBINARY)
                                       .length(4)
                                       .nullable(true)
                                       .column_name("vb")
                                       .column_pos(4)
                                       .build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).nullable(false).column_name("k").column_pos(5).build());
        tuple_builder.build(&dtb);
        _desc_tbl = dtb.desc_tbl();
        _data_sink = _build_data_sink();
        _data_sink.olap_table_sink.schema.indexes[0].columns = {"c1", "c2", "v", "vb", "k"};
        _data_sink.olap_table_sink.partition.__set_distributed_columns({"c1"});
    }

protected:
    // One row: the bytes of each string column, and whether c1 is NULL over its bytes.
    struct Row {
        std::string c1;
        std::string c2;
        std::string v;
        std::string vb;
        bool c1_is_null = false;
    };

    // Builds a sink and a runtime state that logs every rejected record, sends a chunk of `rows` (k holds the row
    // number) and returns it. No node channel is open, so the send fails after the rows are validated, routed and
    // padded.
    ChunkPtr _send(std::unique_ptr<RuntimeState>& runtime_state, std::unique_ptr<OlapTableSink>& sink,
                   const std::vector<Row>& rows) {
        DescriptorTbl* desc_tbl = nullptr;
        sink = _setup_sink(runtime_state, desc_tbl);
        runtime_state->_query_options.log_rejected_record_num = -1;
        // The rejected records go to a file named after the label.
        runtime_state->set_load_label(generate_uuid_string());
        const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
        std::vector<std::vector<std::string>> values(4);
        std::vector<uint8_t> c1_is_null;
        for (const Row& row : rows) {
            values[0].push_back(row.c1);
            values[1].push_back(row.c2);
            values[2].push_back(row.v);
            values[3].push_back(row.vb);
            c1_is_null.push_back(row.c1_is_null);
        }
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(nullable_char_column(values[0], c1_is_null), slots[0]->id());
        const std::vector<uint8_t> not_null(rows.size(), 0);
        for (size_t i = 1; i < 4; ++i) {
            chunk->append_column(nullable_char_column(values[i], not_null), slots[i]->id());
        }
        auto k = ColumnHelper::create_column(slots[4]->type(), true);
        for (size_t row = 0; row < rows.size(); ++row) {
            k->append_datum(Datum(static_cast<int32_t>(row)));
        }
        chunk->append_column(std::move(k), slots[4]->id());
        _setup_chunk_slot_map(chunk, slots);
        (void)sink->send_chunk(runtime_state.get(), chunk.get());
        return chunk;
    }

    SlotId _slot(OlapTableSink* sink, size_t index) const { return sink->_output_tuple_desc->slots()[index]->id(); }

private:
    bool _old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
    bool _old_enable_check_string_lengths = config::enable_check_string_lengths;
    DeferOp<std::function<void()>> _restore_config{[this]() {
        config::enable_check_char_bytes_after_nul = _old_enable_check_char_bytes_after_nul;
        config::enable_check_string_lengths = _old_enable_check_string_lengths;
    }};
};

TEST_F(OlapTableSinkCharBytesAfterNulTest, rejects_a_char_value_with_bytes_after_a_nul) {
    std::unique_ptr<RuntimeState> runtime_state;
    std::unique_ptr<OlapTableSink> sink;
    ChunkPtr chunk = _send(runtime_state, sink,
                           {
                                   {.c1 = "b\0x"s},
                                   {.c1 = "\0x"s},
                                   {.c1 = "b\0\0"s},
                                   {.c1 = "b"},
                                   // NULL over bytes the check would reject, and NULL over none.
                                   {.c1 = "b\0x"s, .c1_is_null = true},
                                   {.c1 = "", .c1_is_null = true},
                                   // Two bad CHAR values in one row.
                                   {.c1 = "b\0y"s, .c2 = "b\0z"s},
                                   // VARCHAR and VARBINARY values may hold any bytes.
                                   {.c1 = "b", .v = "b\0x"s, .vb = "b\0x"s},
                           });
    EXPECT_EQ((std::vector<uint16_t>{2, 3, 4, 5, 7}), sink->_validate_select_idx);
    EXPECT_EQ(3, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(5, runtime_state->num_rows_load_sink());

    // "b\0\0" is cut: it hashes as 'b'. The NULL rows hash alike, whatever bytes lie under them.
    EXPECT_EQ(sink->_record_hashes[3], sink->_record_hashes[2]);
    EXPECT_EQ(sink->_record_hashes[5], sink->_record_hashes[4]);
    const SlotId c1 = _slot(sink.get(), 0);
    const SlotId c2 = _slot(sink.get(), 1);
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c1, 2));
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c1, 3));
    EXPECT_TRUE(chunk->get_column_by_slot_id(c1)->is_null(4));
    // The rejected values are cut and padded with the others.
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c1, 0));
    EXPECT_EQ("\0\0\0\0"s, stored_bytes(*chunk, c1, 1));
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c1, 6));
    EXPECT_EQ("b\0\0\0"s, stored_bytes(*chunk, c2, 6));
    EXPECT_EQ("b\0x"s, stored_bytes(*chunk, _slot(sink.get(), 2), 7));
    EXPECT_EQ("b\0x"s, stored_bytes(*chunk, _slot(sink.get(), 3), 7));

    // One record a rejected row, with the bytes it was sent: the row with two bad values fails on c1 only.
    std::vector<std::string> records = take_rejected_records(runtime_state.get());
    ASSERT_EQ(3, records.size());
    for (const std::string& record : records) {
        EXPECT_NE(std::string::npos, record.find(kBytesAfterNulMessage)) << record;
    }
    EXPECT_NE(std::string::npos, records[0].find("'b\0x'"s)) << records[0];
    EXPECT_NE(std::string::npos, records[1].find("'\0x'"s)) << records[1];
    EXPECT_NE(std::string::npos, records[2].find("'b\0y','b\0z'"s)) << records[2];
}

// The check does not depend on the length check.
TEST_F(OlapTableSinkCharBytesAfterNulTest, rejects_a_value_with_bytes_after_a_nul_without_the_length_check) {
    config::enable_check_string_lengths = false;
    std::unique_ptr<RuntimeState> runtime_state;
    std::unique_ptr<OlapTableSink> sink;
    // A value too long for CHAR(4) without NUL, which only the length check would reject.
    _send(runtime_state, sink, {{.c1 = "b\0x"s}, {.c1 = "bxxxxx"}});
    EXPECT_EQ((std::vector<uint16_t>{1}), sink->_validate_select_idx);
    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
    std::vector<std::string> records = take_rejected_records(runtime_state.get());
    ASSERT_EQ(1, records.size());
    EXPECT_NE(std::string::npos, records[0].find(kBytesAfterNulMessage)) << records[0];
}

// The length check runs first and keeps its message: a value too long for the column fails on its length, whether the
// bytes after its first NUL are all NUL or not.
TEST_F(OlapTableSinkCharBytesAfterNulTest, length_check_runs_first) {
    std::unique_ptr<RuntimeState> runtime_state;
    std::unique_ptr<OlapTableSink> sink;
    _send(runtime_state, sink, {{.c1 = "b\0\0\0\0\0"s}, {.c1 = "b\0xxxx"s}, {.c1 = "b"}});
    EXPECT_EQ((std::vector<uint16_t>{2}), sink->_validate_select_idx);
    EXPECT_EQ(2, runtime_state->num_rows_load_filtered());
    std::vector<std::string> records = take_rejected_records(runtime_state.get());
    ASSERT_EQ(2, records.size());
    for (const std::string& record : records) {
        EXPECT_NE(std::string::npos, record.find("String (length=6) is too long. The max length of 'c1' is 4"))
                << record;
        EXPECT_EQ(std::string::npos, record.find(kBytesAfterNulMessage)) << record;
    }
}

// Automatic LIST partitioning on a CHAR(4) column. The table has only the shadow partition, which FE marks as LIST
// by setting empty in_keys on it.
class OlapTableSinkCharNulAutomaticPartitionTest : public OlapTableSinkAutomaticPartitionTest {
public:
    void SetUp() override {
        TabletSinkTest::SetUp();
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k").column_pos(0).nullable(false).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_CHAR)
                                       .length(4)
                                       .column_name("c")
                                       .column_pos(1)
                                       .nullable(true)
                                       .build());
        tuple_builder.build(&dtb);
        _desc_tbl = dtb.desc_tbl();
        _data_sink = _build_data_sink();
        TOlapTableSink& table_sink = _data_sink.olap_table_sink;
        table_sink.keys_type = TKeysType::DUP_KEYS;
        table_sink.schema.indexes[0].columns = {"k", "c"};
        TOlapTablePartitionParam& partition = table_sink.partition;
        partition.__set_partition_columns({"c"});
        partition.__set_enable_automatic_partition(true);
        partition.partitions[0].__set_is_shadow_partition(true);
        partition.partitions[0].__set_in_keys(std::vector<std::vector<TExprNode>>{});
    }

    void TearDown() override {
        if (_first != nullptr) {
            Expr::close(_first->_output_expr_ctxs, _state.get());
        }
        if (_second != nullptr) {
            Expr::close(_second->_output_expr_ctxs, _state.get());
        }
    }

protected:
    // A partition FE creates: in_keys {{varchar_literal(key)}}, in the shadow partition's tablet.
    TOlapTablePartition _created_char_partition(int64_t id, const std::string& key) const {
        TOlapTablePartition partition;
        partition.id = id;
        partition.indexes = _data_sink.olap_table_sink.partition.partitions[0].indexes;
        partition.__set_in_keys({{varchar_literal(key)}});
        return partition;
    }

    // The chunk a load's scanner gives the sink, every column nullable:
    //   row 0: (1, "b\0x")
    //   row 1: (2, "c\0xxxx")  six bytes, too long for CHAR(4)
    //   row 2: (3, "b")
    static ChunkPtr _build_char_chunk(const std::vector<SlotDescriptor*>& slots) {
        auto chunk = std::make_shared<Chunk>();
        auto k = ColumnHelper::create_column(slots[0]->type(), true);
        for (int64_t v : {1, 2, 3}) {
            k->append_datum(Datum(v));
        }
        chunk->append_column(std::move(k), slots[0]->id());
        auto c = ColumnHelper::create_column(slots[1]->type(), true);
        for (const std::string& value : {"b\0x"s, "c\0xxxx"s, "b"s}) {
            c->append_datum(Datum(Slice(value)));
        }
        chunk->append_column(std::move(c), slots[1]->id());
        return chunk;
    }

    void _test_char_resend(bool with_output_exprs) {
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
        ASSERT_OK(Expr::open(sink->_output_expr_ctxs, runtime_state.get()));
        const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
        const SlotId c = slots[1]->id();
        ChunkPtr chunk = _build_char_chunk(slots);

        ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
        // The request names the cut value once: "b\0x" and "b" read the same, and the rejected row asks for nothing.
        EXPECT_EQ((std::vector<std::vector<std::string>>{{"b"}}), sink->_partition_not_exist_row_values);
        // EAgain comes before padding: the chunk the resend goes on with holds the cut value, one byte long.
        Chunk* sent = with_output_exprs ? sink->_output_chunk.get() : chunk.get();
        EXPECT_EQ("b", stored_bytes(*sent, c, 0));
        if (with_output_exprs) {
            // The output expressions copied the columns: the caller's chunk keeps the bytes it was given.
            EXPECT_EQ("b\0x"s, stored_bytes(*chunk, c, 0));
        }

        // Without a FE the request fails at once. Give the sink the partition FE would have created instead, and one
        // for 'c', the cut value of the rejected row, which the request did not ask for: a resend that validated the
        // chunk again would admit that row, as it passes the length check once cut.
        sink->_automatic_partition_token->wait();
        sink->_automatic_partition_status = Status::OK();
        ASSERT_OK(sink->_vectorized_partition->add_partitions(
                {_created_char_partition(1, "b"), _created_char_partition(2, "c")}));

        // No node channel is open, so sending fails; the rows are counted and routed before that.
        (void)sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
        EXPECT_FALSE(sink->_has_automatic_partition);
        // The first validation holds: the six-byte row stays rejected and is routed nowhere.
        EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
        EXPECT_EQ(2, runtime_state->num_rows_load_sink());
        EXPECT_EQ((std::vector<uint16_t>{0, 2}), sink->_validate_select_idx);
        ASSERT_NE(nullptr, sink->_partitions[0]);
        EXPECT_EQ(1, sink->_partitions[0]->id);
        EXPECT_EQ(nullptr, sink->_partitions[1]);
        ASSERT_NE(nullptr, sink->_partitions[2]);
        EXPECT_EQ(1, sink->_partitions[2]->id);
        EXPECT_EQ("b\0\0\0"s, stored_bytes(*sent, c, 0));

        Expr::close(sink->_output_expr_ctxs, runtime_state.get());
    }

    // Builds _state, and _first and _second as MultiOlapTableSink::prepare does, before any send: the first sink keeps
    // the CHAR values it routes by only once set_first_sink() marked it. Both with the output exprs of an INSERT plan
    // or with none, as for a load. The first from _data_sink, the second from a copy with automatic partition off and
    // ignore_out_of_partition set, as FE plans it. Prepared, with their output exprs open.
    void _build_double_write(bool with_output_exprs) {
        _state = _build_runtime_state();
        DescriptorTbl* desc_tbl = nullptr;
        CHECK_OK(DescriptorTbl::create(_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                       config::vector_chunk_size));
        _state->set_desc_tbl(desc_tbl);
        TDataSink second_data_sink = _data_sink;
        second_data_sink.olap_table_sink.partition.__set_enable_automatic_partition(false);
        second_data_sink.olap_table_sink.__set_ignore_out_of_partition(true);
        const std::vector<TExpr> output_exprs = with_output_exprs ? _slot_ref_output_exprs() : std::vector<TExpr>();
        Status status;
        _first = std::make_unique<OlapTableSink>(_object_pool.get(), output_exprs, &status, _state.get());
        CHECK_OK(status);
        _second = std::make_unique<OlapTableSink>(_object_pool.get(), output_exprs, &status, _state.get());
        CHECK_OK(status);
        CHECK_OK(_first->init(_data_sink, _state.get()));
        CHECK_OK(_second->init(second_data_sink, _state.get()));
        _second->set_first_sink(_first.get());
        CHECK_OK(_first->prepare(_state.get()));
        CHECK_OK(_second->prepare(_state.get()));
        // OlapTableSink::try_open opens the output exprs, but it also opens the node channels.
        CHECK_OK(Expr::open(_first->_output_expr_ctxs, _state.get()));
        CHECK_OK(Expr::open(_second->_output_expr_ctxs, _state.get()));
    }

    // A double write whose first sink creates the partition of its rows: the first send returns EAgain, and the resend
    // reaches the first sink, then the second, which writes the partitions FE gave it, keyed "b" (3) and "c" (4). The
    // second sink takes the rows of the resend: the six-byte row stays rejected.
    void _test_second_sink_after_a_resend(bool with_output_exprs) {
        bool old_enable_check_string_lengths = config::enable_check_string_lengths;
        config::enable_check_string_lengths = true;
        DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

        _build_double_write(with_output_exprs);
        // After prepare, which refuses partitions that share a tablet.
        ASSERT_OK(_second->_vectorized_partition->add_partitions(
                {_created_char_partition(3, "b"), _created_char_partition(4, "c")}));

        const auto& slots = _state->desc_tbl().get_tuple_descriptor(0)->slots();
        ChunkPtr chunk = _build_char_chunk(slots);
        // MultiOlapTableSink returns the EAgain of the first sink before it calls the second.
        ASSERT_TRUE(_first->send_chunk_nonblocking(_state.get(), chunk.get()).is_eagain());
        // Without a FE the request fails at once. Give the first sink the partition FE would have created instead.
        _first->_automatic_partition_token->wait();
        _first->_automatic_partition_status = Status::OK();
        ASSERT_OK(_first->_vectorized_partition->add_partitions({_created_char_partition(1, "b")}));
        // The resend reaches the first sink, then the second. No node channel is open, and none needs to be: a node
        // channel sends no request for rows fewer than a batch.
        ASSERT_OK(_first->send_chunk_nonblocking(_state.get(), chunk.get()));
        ASSERT_OK(_second->send_chunk_nonblocking(_state.get(), chunk.get()));

        ASSERT_EQ((std::vector<uint16_t>{0, 2}), _second->_validate_select_idx);
        for (size_t row : {0, 2}) {
            ASSERT_NE(nullptr, _second->_partitions[row]) << row;
            EXPECT_EQ(3, _second->_partitions[row]->id) << row;
        }
        EXPECT_EQ(1, _state->num_rows_load_filtered());
        // The second sink converts no chunk: it takes the one the first sink built, or the caller's.
        EXPECT_EQ(nullptr, _second->_output_chunk);
    }

    // With the length check off, the CHAR(4) value "ccccc" passes, and the padding cuts it to "cccc". Each sink writes
    // a LIST partition keyed "ccccc", a key longer than the column, as FE keeps it, of a table bucketed by c. The
    // second sink finds its partition by the value the first sink routed by, and buckets the row by the value the
    // table stores.
    void _test_over_long_value_of_a_double_write(bool with_output_exprs) {
        bool old_enable_check_string_lengths = config::enable_check_string_lengths;
        config::enable_check_string_lengths = false;
        DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

        _data_sink.olap_table_sink.partition.__set_enable_automatic_partition(false);
        _data_sink.olap_table_sink.partition.__set_distributed_columns({"c"});
        _build_double_write(with_output_exprs);
        // After prepare, which refuses partitions that share a tablet.
        ASSERT_OK(_first->_vectorized_partition->add_partitions({_created_char_partition(1, "ccccc")}));
        ASSERT_OK(_second->_vectorized_partition->add_partitions({_created_char_partition(3, "ccccc")}));

        const auto& slots = _state->desc_tbl().get_tuple_descriptor(0)->slots();
        auto chunk = std::make_shared<Chunk>();
        auto k = ColumnHelper::create_column(slots[0]->type(), true);
        k->append_datum(Datum(int64_t(1)));
        chunk->append_column(std::move(k), slots[0]->id());
        auto c = ColumnHelper::create_column(slots[1]->type(), true);
        c->append_datum(Datum(Slice("ccccc")));
        chunk->append_column(std::move(c), slots[1]->id());
        ASSERT_OK(_first->send_chunk(_state.get(), chunk.get()));
        ASSERT_OK(_second->send_chunk(_state.get(), chunk.get()));

        ASSERT_EQ((std::vector<uint16_t>{0}), _first->_validate_select_idx);
        ASSERT_EQ((std::vector<uint16_t>{0}), _second->_validate_select_idx);
        ASSERT_NE(nullptr, _second->_partitions[0]);
        EXPECT_EQ(3, _second->_partitions[0]->id);
        ASSERT_TRUE(_second->_vectorized_partition->is_hash_distribution());
        uint32_t stored_hash = 0;
        char_column({"cccc"})->crc32_hash(&stored_hash, 0, 1);
        EXPECT_EQ(stored_hash, _second->_record_hashes[0]);
        // The first sink buckets the row by all five bytes.
        EXPECT_NE(_first->_record_hashes[0], _second->_record_hashes[0]);
        // The second sink converts no chunk: it takes the one the first sink built, or the caller's.
        EXPECT_EQ(nullptr, _second->_output_chunk);
    }

    std::unique_ptr<RuntimeState> _state;
    std::unique_ptr<OlapTableSink> _first;
    std::unique_ptr<OlapTableSink> _second;
};

// A load plan has no output exprs: the request, the routing and the padding all use the chunk the load gave.
TEST_F(OlapTableSinkCharNulAutomaticPartitionTest, resend_routes_the_cut_value) {
    _test_char_resend(false);
}

// An INSERT plan has output exprs: the resend goes on with the chunk the first send built and cut.
TEST_F(OlapTableSinkCharNulAutomaticPartitionTest, resend_with_output_exprs_routes_the_cut_value) {
    _test_char_resend(true);
}

// A load plan: the second sink gets the chunk the first sink validated, cut and, on the resend, padded.
TEST_F(OlapTableSinkCharNulAutomaticPartitionTest, second_sink_of_a_double_write_takes_the_rows_of_the_resend) {
    _test_second_sink_after_a_resend(false);
}

// An INSERT plan: the second sink takes the chunk the first sink built.
TEST_F(OlapTableSinkCharNulAutomaticPartitionTest,
       second_sink_of_a_double_write_takes_the_rows_of_the_resend_with_output_exprs) {
    _test_second_sink_after_a_resend(true);
}

// A load plan: the second sink gets the chunk after the first sink's padding cut the value.
TEST_F(OlapTableSinkCharNulAutomaticPartitionTest, double_write_routes_an_over_long_value_as_the_first_sink) {
    _test_over_long_value_of_a_double_write(false);
}

// An INSERT plan: the second sink takes the chunk the first sink built, and buckets the row by the stored value. A
// second sink that converted the chunk itself would bucket the row by its own uncut "ccccc".
TEST_F(OlapTableSinkCharNulAutomaticPartitionTest,
       double_write_routes_an_over_long_value_as_the_first_sink_with_output_exprs) {
    _test_over_long_value_of_a_double_write(true);
}

// enable_check_char_bytes_after_nul changes between a send that returns EAgain and its resend.
class OlapTableSinkCharCheckAutomaticPartitionTest : public OlapTableSinkCharNulAutomaticPartitionTest {
protected:
    // The first send runs with the check on and rejects "b\0x"; the check is off for the resend, which keeps the first
    // decision.
    void _test_resend_after_the_config_changes(bool with_output_exprs) {
        bool old_enable_check_string_lengths = config::enable_check_string_lengths;
        config::enable_check_string_lengths = true;
        DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });
        bool old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
        config::enable_check_char_bytes_after_nul = true;
        DeferOp defer_check(
                [&]() { config::enable_check_char_bytes_after_nul = old_enable_check_char_bytes_after_nul; });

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
        ASSERT_OK(Expr::open(sink->_output_expr_ctxs, runtime_state.get()));
        const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
        const SlotId c = slots[1]->id();
        ChunkPtr chunk = _build_char_chunk(slots);

        ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
        // Rows 0 and 1 are rejected and ask for nothing; row 0 is cut with the others.
        EXPECT_EQ((std::vector<std::vector<std::string>>{{"b"}}), sink->_partition_not_exist_row_values);
        Chunk* sent = with_output_exprs ? sink->_output_chunk.get() : chunk.get();
        EXPECT_EQ("b", stored_bytes(*sent, c, 0));

        config::enable_check_char_bytes_after_nul = false;
        sink->_automatic_partition_token->wait();
        sink->_automatic_partition_status = Status::OK();
        // A partition for 'b', and one keyed by the raw bytes of row 0: a resend that validated row 0 again with the
        // check off would route it to one of them, whether it cut the row or not.
        ASSERT_OK(sink->_vectorized_partition->add_partitions(
                {_created_char_partition(1, "b"), _created_char_partition(2, "b\0x"s)}));

        // No node channel is open, so sending fails; the rows are counted and routed before that.
        (void)sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
        EXPECT_FALSE(sink->_has_automatic_partition);
        EXPECT_EQ(2, runtime_state->num_rows_load_filtered());
        EXPECT_EQ(1, runtime_state->num_rows_load_sink());
        EXPECT_EQ((std::vector<uint16_t>{2}), sink->_validate_select_idx);
        EXPECT_EQ(nullptr, sink->_partitions[0]);
        EXPECT_EQ(nullptr, sink->_partitions[1]);
        ASSERT_NE(nullptr, sink->_partitions[2]);
        EXPECT_EQ(1, sink->_partitions[2]->id);
        EXPECT_EQ("b\0\0\0"s, stored_bytes(*sent, c, 0));

        Expr::close(sink->_output_expr_ctxs, runtime_state.get());
    }
};

TEST_F(OlapTableSinkCharCheckAutomaticPartitionTest, resend_keeps_the_check_of_the_first_send) {
    _test_resend_after_the_config_changes(false);
}

TEST_F(OlapTableSinkCharCheckAutomaticPartitionTest, resend_with_output_exprs_keeps_the_check_of_the_first_send) {
    _test_resend_after_the_config_changes(true);
}

} // namespace starrocks
