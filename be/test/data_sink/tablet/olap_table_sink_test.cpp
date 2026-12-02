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

#include "data_sink/tablet/olap_table_sink.h"

#include <gtest/gtest.h>

#include <fstream>
#include <numeric>
#include <set>
#include <sstream>
#include <vector>

#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_diagnostic_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/tracer.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/load_path/base_load_path_mgr.h"
#include "exec/exec_env.h"
#include "exprs/expr_executor.h"
#include "runtime/chunk_helper.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage_primitive/tablet_info.h"
#include "types/decimalv2_value.h"

namespace starrocks {

class OlapTableSinkTest : public ::testing::Test {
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
        auto runtime_state = std::make_unique<RuntimeState>(fragment_id, query_options, query_globals,
                                                            &_exec_env->query_execution_services(), _exec_env);
        auto* fragment_dict_state = runtime_state->obj_pool()->add(new FragmentDictState());
        runtime_state->set_fragment_dict_state(fragment_dict_state);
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
        table_sink.__set_table_name("test");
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

        ChunkPtr chunk(RuntimeChunkHelper::new_chunk(desc_tbl->get_tuple_descriptor(0)->slots(), num_rows).release());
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

TEST_F(OlapTableSinkTest, test_varchar_error_log) {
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

TEST_F(OlapTableSinkTest, test_decimal_error_log) {
    _test_error_log(
            TYPE_DECIMALV2, 1, 2, 1,
            [](Column* col) {
                col->append_datum(Datum(DecimalV2Value(12345, 2)));
                col->append_datum(Datum(DecimalV2Value(100000000, 0)));
            },
            "Decimal", "out of range");
}

TEST_F(OlapTableSinkTest, test_close_wait_twice_after_cancel) {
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

TEST_F(OlapTableSinkTest, test_close_skipped_after_init_failure) {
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

TEST_F(OlapTableSinkTest, test_close_before_prepare) {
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

TEST_F(OlapTableSinkTest, test_close_after_prepare_failure) {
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

TEST_F(OlapTableSinkTest, test_decimalv3_error_log) {
    _test_error_log(
            TYPE_DECIMAL64, 2, 2, 1,
            [](Column* col) {
                col->append_datum(Datum(static_cast<int64_t>(12345)));
                col->append_datum(Datum(static_cast<int64_t>(10000000000LL)));
            },
            "Decimal", "out of range");
}

<<<<<<< HEAD
=======
// An optimistic DELETE sends each row's primary key and its three position columns. Validation lets every such row
// through, so the sink filters none and counts each one as sent.
TEST_F(OlapTableSinkTest, test_position_delete_filters_no_row) {
    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_INT).column_name("k").column_pos(1).nullable(false).build());
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_BIGINT)
                                   .column_name("_tablet_id_")
                                   .column_pos(2)
                                   .nullable(false)
                                   .build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_INT).column_name("_rss_id_").column_pos(3).nullable(false).build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("_row_id_").column_pos(4).nullable(false).build());
    tuple_builder.build(&dtb);
    _desc_tbl = dtb.desc_tbl();
    _data_sink = _build_data_sink();
    auto& table_sink = _data_sink.olap_table_sink;
    table_sink.keys_type = TKeysType::PRIMARY_KEYS;
    table_sink.__set_is_lake_table(true);
    table_sink.schema.indexes[0].columns = {"k"};
    table_sink.partition.distributed_columns = {"k"};
    table_sink.__set_position_delete_read_versions({{0, 1}});

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 3).release());
    for (int32_t row = 0; row < 3; ++row) {
        chunk->get_column_raw_ptr_by_slot_id(slots[0]->id())->append_datum(Datum(row));
        chunk->get_column_raw_ptr_by_slot_id(slots[1]->id())->append_datum(Datum(int64_t{0}));
        chunk->get_column_raw_ptr_by_slot_id(slots[2]->id())->append_datum(Datum(int32_t{1}));
        chunk->get_column_raw_ptr_by_slot_id(slots[3]->id())->append_datum(Datum(int64_t{row}));
    }
    _setup_chunk_slot_map(chunk, slots);
    // No node channel is open, so sending fails; the rows are counted before that.
    (void)sink->send_chunk(runtime_state.get(), chunk.get());
    EXPECT_EQ(0, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(3, runtime_state->num_rows_load_sink());
}

// Two columns named _tablet_id_ -- one of them a column of the table named so by its id, on which FE fails an
// optimistic DELETE -- fail the sink rather than leave it to their order which one routes the rows.
TEST_F(OlapTableSinkTest, test_position_delete_two_tablet_id_columns) {
    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_INT).column_name("k").column_pos(1).nullable(false).build());
    for (int pos : {2, 3}) {
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_BIGINT)
                                       .column_name("_tablet_id_")
                                       .column_pos(pos)
                                       .nullable(false)
                                       .build());
    }
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_INT).column_name("_rss_id_").column_pos(4).nullable(false).build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("_row_id_").column_pos(5).nullable(false).build());
    tuple_builder.build(&dtb);
    _desc_tbl = dtb.desc_tbl();
    _data_sink = _build_data_sink();
    auto& table_sink = _data_sink.olap_table_sink;
    table_sink.keys_type = TKeysType::PRIMARY_KEYS;
    table_sink.__set_is_lake_table(true);
    table_sink.schema.indexes[0].columns = {"k"};
    table_sink.partition.distributed_columns = {"k"};
    table_sink.__set_position_delete_read_versions({{0, 1}});

    auto runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    OlapTableSink sink(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink.init(_data_sink, runtime_state.get()));
    auto st = sink.prepare(runtime_state.get());
    EXPECT_TRUE(st.is_internal_error()) << st;
    EXPECT_NE(std::string::npos, st.message().find("two columns _tablet_id_")) << st;
}

// Flexible partial update: a row updates only the columns it carries. The json scanner fills the others with a
// NULL placeholder, which the tablet writers never apply, and records the row's column set in "__cset__". In a
// NOT NULL value column the placeholder must not fail the row -- an update that leaves the column alone, a delete
// that carries only the key -- while a NULL the row names, and a key the row omits, still must.
class OlapTableSinkFlexibleTest : public OlapTableSinkTest {
public:
    void SetUp() override {
        OlapTableSinkTest::SetUp();
        // Its own entry in the process-wide column-set registry.
        _txn_id = 6511901;
        _desc_tbl = _build_flexible_descriptor_table();
        _data_sink = _build_flexible_data_sink(true);
    }

    void TearDown() override { FlexiblePartialUpdateRegistry::instance()->erase(_txn_id); }

protected:
    // Output slot index of each column.
    enum { kPk = 0, kC1, kC2, kC3, kCset, kOp };

    // pk BIGINT NOT NULL (key), c1 INT NOT NULL, c2 VARCHAR(3) NOT NULL, c3 INT NULL, then the hidden slots.
    TDescriptorTable _build_flexible_descriptor_table() {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("pk").column_pos(0).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("c1").column_pos(1).nullable(false).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_VARCHAR)
                                       .length(3)
                                       .column_name("c2")
                                       .column_pos(2)
                                       .nullable(false)
                                       .build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("c3").column_pos(3).nullable(true).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_SMALLINT)
                                       .column_name("__cset__")
                                       .column_pos(4)
                                       .nullable(false)
                                       .build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_TINYINT).column_name("__op").column_pos(5).nullable(false).build());
        tuple_builder.build(&dtb);
        return dtb.desc_tbl();
    }

    static TColumn _tcolumn(const std::string& name, TPrimitiveType::type type, bool is_key, bool allow_null,
                            int32_t unique_id) {
        TColumn column;
        column.column_name = name;
        column.column_type.type = type;
        if (type == TPrimitiveType::VARCHAR) {
            column.column_type.__set_len(3);
        }
        column.__set_is_key(is_key);
        column.__set_is_allow_null(allow_null);
        if (!is_key) {
            column.__set_aggregation_type(TAggregationType::REPLACE);
        }
        column.__set_col_unique_id(unique_id);
        return column;
    }

    TDataSink _build_flexible_data_sink(bool flexible) {
        TDataSink data_sink = _build_data_sink();
        TOlapTableSink& table_sink = data_sink.olap_table_sink;
        table_sink.keys_type = TKeysType::PRIMARY_KEYS;
        if (flexible) {
            table_sink.__set_flexible_partial_update(true);
        }
        TOlapTableSchemaParam& schema = table_sink.schema;
        schema.indexes[0].columns = {"pk", "c1", "c2", "c3", "__cset__", "__op"};
        TOlapTableColumnParam column_param;
        column_param.columns.push_back(_tcolumn("pk", TPrimitiveType::BIGINT, true, false, 0));
        column_param.columns.push_back(_tcolumn("c1", TPrimitiveType::INT, false, false, 1));
        column_param.columns.push_back(_tcolumn("c2", TPrimitiveType::VARCHAR, false, false, 2));
        column_param.columns.push_back(_tcolumn("c3", TPrimitiveType::INT, false, true, 3));
        column_param.sort_key_uid.push_back(0);
        column_param.short_key_column_count = 1;
        schema.indexes[0].__set_column_param(column_param);
        table_sink.partition.distributed_columns = {"pk"};
        return data_sink;
    }

    // The column sets of the rows _build_flexible_chunk makes, interned in this order: set-id == row.
    static void _intern_column_sets(ColumnSetDict* dict) {
        ASSERT_EQ(0, dict->intern({"pk", "c1", "c2", "c3"}));
        ASSERT_EQ(1, dict->intern({"pk", "c3"}));
        ASSERT_EQ(2, dict->intern({"pk"}));
        ASSERT_EQ(3, dict->intern({"pk", "c1"}));
        ASSERT_EQ(4, dict->intern({"c1"}));
    }

    // What the json scanner hands the sink, every column nullable (FileScanner::materialize):
    //   row 0: {"pk":1,"c1":10,"c2":"abc","c3":30}  every column
    //   row 1: {"pk":2,"c3":33}                      c1 and c2 omitted
    //   row 2: {"pk":3,"__op":1}                     a delete
    //   row 3: {"pk":4,"c1":null}                    an explicit NULL into NOT NULL c1
    //   row 4: {"c1":5}                              the key omitted
    ChunkPtr _build_flexible_chunk(const std::vector<SlotDescriptor*>& slots, const std::vector<int16_t>& set_ids) {
        auto chunk = std::make_shared<Chunk>();
        auto pk = ColumnHelper::create_column(slots[kPk]->type(), true);
        for (int64_t v : {1, 2, 3, 4}) {
            pk->append_datum(Datum(v));
        }
        pk->append_nulls(1);
        chunk->append_column(std::move(pk), slots[kPk]->id());

        auto c1 = ColumnHelper::create_column(slots[kC1]->type(), true);
        c1->append_datum(Datum(int32_t(10)));
        c1->append_nulls(3);
        c1->append_datum(Datum(int32_t(5)));
        chunk->append_column(std::move(c1), slots[kC1]->id());

        // Whatever lies under the placeholder is not a value: row 1 hides a string too long for VARCHAR(3),
        // which must not fail the row either.
        auto c2_data = BinaryColumn::create();
        for (const char* v : {"abc", "toolong", "", "", ""}) {
            c2_data->append(Slice(v));
        }
        auto c2_nulls = NullColumn::create();
        for (uint8_t v : {0, 1, 1, 1, 1}) {
            c2_nulls->append(v);
        }
        chunk->append_column(NullableColumn::create(std::move(c2_data), std::move(c2_nulls)), slots[kC2]->id());

        auto c3 = ColumnHelper::create_column(slots[kC3]->type(), true);
        c3->append_datum(Datum(int32_t(30)));
        c3->append_datum(Datum(int32_t(33)));
        c3->append_nulls(3);
        chunk->append_column(std::move(c3), slots[kC3]->id());

        auto cset = ColumnHelper::create_column(slots[kCset]->type(), true);
        for (int16_t v : set_ids) {
            cset->append_datum(Datum(v));
        }
        chunk->append_column(std::move(cset), slots[kCset]->id());

        auto op = ColumnHelper::create_column(slots[kOp]->type(), true);
        for (int8_t v : {0, 0, 1, 0, 0}) {
            op->append_datum(Datum(v));
        }
        chunk->append_column(std::move(op), slots[kOp]->id());
        return chunk;
    }
};

TEST_F(OlapTableSinkFlexibleTest, omitted_not_null_columns_pass_validation) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    // prepare() retained the load's dictionary, which the json scanners intern into.
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 1, 2, 3, 4});
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    // The full row, the row that omits c1 and c2, and the delete go on; the explicit NULL in c1 and the row
    // without a key are filtered, as in any other load.
    EXPECT_EQ(2, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(3, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2}), sink->_validate_select_idx);
    // The NOT NULL columns still reach the writers unwrapped, as the tablet schema has them.
    EXPECT_FALSE(chunk->get_column_by_slot_id(slots[kPk]->id())->is_nullable());
    EXPECT_FALSE(chunk->get_column_by_slot_id(slots[kC1]->id())->is_nullable());
    EXPECT_FALSE(chunk->get_column_by_slot_id(slots[kC2]->id())->is_nullable());
    EXPECT_TRUE(chunk->get_column_by_slot_id(slots[kC3]->id())->is_nullable());
}

// The same chunk in a load that is not flexible: every NULL in a NOT NULL column fails its row, as before.
TEST_F(OlapTableSinkFlexibleTest, non_flexible_load_rejects_every_null) {
    _data_sink = _build_flexible_data_sink(false);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    ASSERT_EQ(nullptr, FlexiblePartialUpdateRegistry::instance()->get(_txn_id));

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 1, 2, 3, 4});
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(4, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(1, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0}), sink->_validate_select_idx);
}

// A set-id the dictionary does not hold cannot tell an omitted column from a named one: fail the chunk rather
// than guess.
TEST_F(OlapTableSinkFlexibleTest, unknown_set_id_fails_the_chunk) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 1, 2, 3, 5});
    Status st = sink->send_chunk(runtime_state.get(), chunk.get());
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("not in the column-set dictionary")) << st;

    chunk = _build_flexible_chunk(slots, {0, 1, -1, 3, 4});
    st = sink->send_chunk(runtime_state.get(), chunk.get());
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("invalid set-id")) << st;

    EXPECT_EQ(0, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(0, runtime_state->num_rows_load_sink());
}

// Without the column params the sink cannot tell the keys, whose NULL must always fail the row: refuse the load
// rather than let an omitted key through.
TEST_F(OlapTableSinkFlexibleTest, prepare_fails_without_column_params) {
    _data_sink.olap_table_sink.schema.indexes[0].__isset.column_param = false;
    std::unique_ptr<RuntimeState> runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);

    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), nullptr, runtime_state.get());
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    Status st = sink->prepare(runtime_state.get());
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("flexible partial update")) << st;
    EXPECT_STATUS(st, sink->close_wait(runtime_state.get(), st));
    // close_wait gave back the dictionary prepare() took.
    EXPECT_EQ(nullptr, FlexiblePartialUpdateRegistry::instance()->get(_txn_id));
}

// Automatic partition: a chunk with rows whose partition the table lacks makes the nonblocking send request the
// partition and return EAgain, and OlapTableSinkOperator sends the same chunk again once the partition exists. The
// first send already validated the chunk, and in doing so replaced the nullable column of each NOT NULL slot with
// its data column, so the chunk no longer shows which rows held a NULL there.
class OlapTableSinkAutomaticPartitionTest : public OlapTableSinkTest {
public:
    void SetUp() override {
        OlapTableSinkTest::SetUp();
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
        ASSERT_OK(ExprExecutor::open(sink->_output_expr_ctxs, runtime_state.get()));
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

        ExprExecutor::close(sink->_output_expr_ctxs, runtime_state.get());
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

>>>>>>> bef468e0983... [BugFix][RB-2218] Keep the first validation when the tablet sink resends a chunk after creating partitions (#72095)
// A schema change renames the columns it rewrites to `__starrocks_shadow_<name>` (FE's
// SchemaChangeHandler.SHADOW_NAME_PREFIX) by setting the NAME only, leaving the ColumnId alone. FE
// then emits the slot list under the shadow name and TColumn.column_name under the plain ColumnId,
// so multi-node write's key-slot resolution has to undo the rename to match the two. Getting this
// wrong does not degrade quietly -- it resolves a shadow KEY column to no slot at all, trips the
// "index exposes N of M key columns" check, and fails a load during a key-column schema change.
TEST(StripShadowColumnPrefixTest, strips_only_the_schema_change_prefix) {
    // The case that was broken: a key column being rewritten by a schema change.
    EXPECT_EQ("k1", strip_shadow_column_prefix("__starrocks_shadow_k1"));

    // Every ordinary column must come back byte-for-byte, or this "fix" would break the common path
    // it never had a problem with.
    EXPECT_EQ("k1", strip_shadow_column_prefix("k1"));
    EXPECT_EQ("", strip_shadow_column_prefix(""));
    EXPECT_EQ("__starrocks_k1", strip_shadow_column_prefix("__starrocks_k1"));

    // Only a genuine prefix counts; the same text further along the name is part of the name.
    EXPECT_EQ("k1___starrocks_shadow_x", strip_shadow_column_prefix("k1___starrocks_shadow_x"));

    // The bare prefix names nothing, so stripping it to the empty string would match every column
    // with an empty name rather than none. Leave it alone.
    EXPECT_EQ("__starrocks_shadow_", strip_shadow_column_prefix("__starrocks_shadow_"));
}

// A tablet's writer nodes must all be reachable. The key hash and the hash that picked the tablet are
// computed identically (crc32, seed 0, folded per column), so for `PRIMARY KEY(k) DISTRIBUTED BY
// HASH(k)` they are the same number h: taking the node as h % N against a tablet of h % T confines
// every row of tablet t to N / gcd(T, N) of the N writers -- 3 of 6 at two buckets, 1 of 6 at six --
// while the unreachable nodes still cost an open/close, a delta writer and an empty partial txn log,
// and MultiNodeWriteNodes still reports N.
//
// The raw arm is kept deliberately: it is what the bug looked like, so this test fails if the
// avalanche is ever dropped rather than silently passing on some other property.
TEST(MultiNodeWriteNodeSlotTest, every_writer_is_reachable_whatever_the_bucket_count) {
    constexpr size_t kNodes = 6;
    constexpr uint32_t kSamples = 60000;

    for (size_t buckets : std::vector<size_t>{1, 2, 3, 4, 6}) {
        std::vector<std::set<uint32_t>> mixed(buckets);
        std::vector<std::set<uint32_t>> raw(buckets);
        for (uint32_t h = 0; h < kSamples; ++h) {
            mixed[h % buckets].insert(multi_node_write_node_slot(h, kNodes));
            raw[h % buckets].insert(h % kNodes); // what the modulo on the unmixed hash did
        }
        for (size_t t = 0; t < buckets; ++t) {
            EXPECT_EQ(kNodes, mixed[t].size())
                    << "buckets=" << buckets << " tablet=" << t << " cannot reach every writer";
        }
        const size_t expected_raw = kNodes / std::gcd(buckets, kNodes);
        EXPECT_EQ(expected_raw, raw[0].size())
                << "buckets=" << buckets << ": the unmixed hash should show the N/gcd(T,N) collapse";
    }
}

// The routing exists so that all of a key's rows meet in ONE writer; the mix must not cost that.
TEST(MultiNodeWriteNodeSlotTest, same_key_always_picks_the_same_writer) {
    for (uint32_t h = 0; h < 10000; ++h) {
        EXPECT_EQ(multi_node_write_node_slot(h, 6), multi_node_write_node_slot(h, 6));
    }
    // And the slot must stay inside the node list.
    for (size_t n : std::vector<size_t>{1, 2, 3, 5, 6, 7}) {
        for (uint32_t h = 0; h < 2000; ++h) {
            EXPECT_LT(static_cast<size_t>(multi_node_write_node_slot(h, n)), n);
        }
    }
}

} // namespace starrocks
