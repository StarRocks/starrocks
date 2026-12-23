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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <new>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "base/brpc/ref_count_closure.h"
#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_diagnostic_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/tracer.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/load/stream_load_metrics.h"
#include "compute_env/load_path/base_load_path_mgr.h"
#include "compute_env/load_path/rejected_record_writer.h"
#include "data_sink/tablet/leader_rpc_retry.h"
#include "data_sink/tablet/tablet_sink_index_channel.h"
#include "data_sink/tablet/tablet_sink_sender.h"
#include "exec/exec_env.h"
#include "exprs/expr_executor.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/chunk_helper.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "storage/storage_engine.h"
#include "storage_primitive/tablet_info.h"
#include "testutil/exprs_test_helper.h"
#include "types/decimalv2_value.h"
#include "types/geo_wkb.h"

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
        column.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(type, type == TPrimitiveType::VARCHAR ? 3 : 0));
        column.__set_index_len(0);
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
    // With c2_row1_placeholder false, row 1's c2 holds the string "toolong" rather than the NULL placeholder, as a column
    // a columns mapping computes does in a row that leaves it out of its set.
    ChunkPtr _build_flexible_chunk(const std::vector<SlotDescriptor*>& slots, const std::vector<int16_t>& set_ids,
                                   bool c2_row1_placeholder = true) {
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
        for (uint8_t v : {0, c2_row1_placeholder ? 1 : 0, 1, 1, 1}) {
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

// A key a columns mapping computes is in a row's set only when the row carries every key the mapping reads. A row whose
// set leaves out a key fails even when the key holds a value: computed from the placeholders of the missing keys, it
// would route the row to some other key. Row 1 keeps pk=2 here, but its set {c3} leaves the key out.
TEST_F(OlapTableSinkFlexibleTest, row_without_its_key_fails) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());
    ASSERT_EQ(5, dict->intern({"c3"}));

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 5, 2, 3, 4});
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(3, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(2, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 2}), sink->_validate_select_idx);
}

// A column a columns mapping computes holds a value even in a row that leaves it out of its set: the one computed from
// the placeholders of the keys the row omits. The tablet writers never apply it, so no check fails the row on it: row 1
// leaves c2 out of its set while c2 holds a string too long for VARCHAR(3).
TEST_F(OlapTableSinkFlexibleTest, undeclared_values_skip_the_checks) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 1, 2, 3, 4}, false);
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(2, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(3, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2}), sink->_validate_select_idx);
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

// The slots a chunk holds: the key, "__cset__" and "__op", and the columns some row of the chunk declares. Only these
// are validated, padded when CHAR and sent: a column no row declares holds only placeholders.
TEST_F(OlapTableSinkFlexibleTest, declared_slots_of_a_chunk) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    // The sets {pk, c3} and {pk}: no row declares c1 or c2.
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 2, 2, 1, 2});
    ASSERT_OK(sink->_resolve_flexible_column_sets(chunk.get()));
    EXPECT_EQ((std::vector<uint8_t>{1, 0, 0, 1, 1, 1}), sink->_flexible_chunk_slots);

    // One row declares every column.
    chunk = _build_flexible_chunk(slots, {3, 1, 0, 1, 2});
    ASSERT_OK(sink->_resolve_flexible_column_sets(chunk.get()));
    EXPECT_EQ((std::vector<uint8_t>{1, 1, 1, 1, 1, 1}), sink->_flexible_chunk_slots);

    // The slots of some rows only: positions 1 and 2 of the indexes, rows 1 and 0, declare {pk, c3} and {pk, c1},
    // each with a column the other lacks. Row 2, at position 0, declares every column and is left out.
    std::vector<uint8_t> rows_slots;
    const std::vector<uint32_t> indexes = {2, 1, 0};
    sink->_flexible_slots_of_rows(indexes.data(), 1, 2, &rows_slots);
    EXPECT_EQ((std::vector<uint8_t>{1, 1, 0, 1, 1, 1}), rows_slots);
}

// A column no row of the chunk declares is not checked at all, nor unwrapped from its NULL flags: no node channel sends
// it. Here no row declares c1 or c2, and c2 hides a string too long for VARCHAR(3) in row 1. Only row 4, whose key is
// NULL, fails.
TEST_F(OlapTableSinkFlexibleTest, undeclared_slots_are_not_validated) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 2, 2, 1, 2}, false);
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(4, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2, 3}), sink->_validate_select_idx);
    EXPECT_FALSE(chunk->get_column_by_slot_id(slots[kPk]->id())->is_nullable());
    EXPECT_TRUE(chunk->get_column_by_slot_id(slots[kC1]->id())->is_nullable());
    EXPECT_TRUE(chunk->get_column_by_slot_id(slots[kC2]->id())->is_nullable());
}

// A node channel's chunk holds only the slots that its rows need, and gains a slot when a row needs one; the rows
// before take a placeholder in it. The chunk goes out with its own meta, from which a receiver reads it.
TEST_F(OlapTableSinkFlexibleTest, node_channel_chunk_holds_the_slots_its_rows_need) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    // Rows declare {pk, c1}, {pk, c3}, {pk}, {pk, c3}, {pk}; no row declares c2. Row 0 carries c1 = 10, row 1 c3 = 33.
    ChunkPtr chunk = _build_flexible_chunk(slots, {3, 1, 2, 1, 2});
    ASSERT_OK(sink->_resolve_flexible_column_sets(chunk.get()));
    // VALID_SEL_OK, which olap_table_sink.cpp keeps to itself.
    sink->_validate_selection.assign(chunk->num_rows(), 0x1);
    sink->_validate_data(runtime_state.get(), chunk.get(), false);

    NodeChannel channel(sink.get(), 0, false);
    channel._tuple_desc = sink->_output_tuple_desc;
    channel._reset_cur_chunk(chunk.get());
    const std::vector<uint32_t> indexes = {2, 4, 1, 0};
    // Two rows of {pk}: only the slots every chunk holds.
    channel._append_data_to_cur_chunk(*chunk, indexes.data(), 0, 2);
    EXPECT_EQ(3, channel._cur_chunk->num_columns());
    // The row of {pk, c3}, then the row of {pk, c1}.
    channel._append_data_to_cur_chunk(*chunk, indexes.data(), 2, 1);
    channel._append_data_to_cur_chunk(*chunk, indexes.data(), 3, 1);

    Chunk& sent = *channel._cur_chunk;
    ASSERT_EQ(4, sent.num_rows());
    ASSERT_EQ(5, sent.num_columns());
    EXPECT_FALSE(sent.is_slot_exist(slots[kC2]->id()));
    // In the order of the output tuple, "__op" last.
    size_t column = 0;
    for (const int slot : {kPk, kC1, kC3, kCset, kOp}) {
        EXPECT_EQ(column++, sent.get_index_by_slot_id(slots[slot]->id())) << slots[slot]->col_name();
    }
    // c3 is NULL in the rows before the {pk, c3} row and after it.
    const ColumnPtr& c3 = sent.get_column_by_slot_id(slots[kC3]->id());
    EXPECT_TRUE(c3->is_null(0));
    EXPECT_TRUE(c3->is_null(1));
    EXPECT_EQ(33, c3->get(2).get_int32());
    EXPECT_TRUE(c3->is_null(3));
    // NOT NULL c1 joins last, unwrapped as the sink validated it, and holds the value of the row that declares it.
    const ColumnPtr& c1 = sent.get_column_by_slot_id(slots[kC1]->id());
    EXPECT_FALSE(c1->is_nullable());
    EXPECT_EQ(10, c1->get(3).get_int32());

    ChunkPB chunk_pb;
    ASSERT_OK(channel._serialize_chunk(&sent, &chunk_pb));
    std::unordered_map<SlotId, TypeDescriptor> slot_types;
    for (const SlotDescriptor* slot : slots) {
        slot_types.emplace(slot->id(), slot->type());
    }
    ASSIGN_OR_ABORT(auto meta, serde::build_protobuf_chunk_meta(slot_types, chunk_pb));
    serde::ProtobufChunkDeserializer deserializer(meta, &chunk_pb);
    ASSIGN_OR_ABORT(auto received, deserializer.deserialize(chunk_pb.data()));
    ASSERT_EQ(4, received.num_rows());
    ASSERT_EQ(5, received.num_columns());
    EXPECT_EQ(3, received.get_column_by_slot_id(slots[kPk]->id())->get(0).get_int64());
    EXPECT_EQ(2, received.get_column_by_slot_id(slots[kPk]->id())->get(2).get_int64());
    EXPECT_EQ(1, received.get_column_by_slot_id(slots[kPk]->id())->get(3).get_int64());
    EXPECT_EQ(33, received.get_column_by_slot_id(slots[kC3]->id())->get(2).get_int32());
    EXPECT_TRUE(received.get_column_by_slot_id(slots[kC3]->id())->is_null(3));
    EXPECT_FALSE(received.get_column_by_slot_id(slots[kC1]->id())->is_nullable());
    EXPECT_EQ(10, received.get_column_by_slot_id(slots[kC1]->id())->get(3).get_int32());
}

using FlexibleRpcOpenPair = std::pair<PTabletWriterOpenRequest*, RefCountClosure<PTabletWriterOpenResult>*>;
using FlexibleRpcAddChunkTuple =
        std::tuple<int64_t, PTabletWriterAddChunksRequest*, ReusableClosure<PTabletWriterAddBatchResult>*>;

// Every request with a chunk is flagged, so that the receiver reads the chunk with its own meta, and the chunk holds
// the slots of the rows sent: row 1, the only one to declare c1, fails validation, so c1 is not sent either.
TEST_F(OlapTableSinkFlexibleTest, requests_carry_only_the_slots_of_their_rows) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    int chunks_sent = 0;
    std::vector<int32_t> slot_id_map;
    bool column_subset = true;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_join");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        auto* closure = ((FlexibleRpcOpenPair*)arg)->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [](void* arg) {});
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_send", [&](void* arg) {
        auto* rpc_tuple = (FlexibleRpcAddChunkTuple*)arg;
        auto* request = std::get<1>(*rpc_tuple);
        for (int i = 0; i < request->requests_size(); i++) {
            const auto& sub = request->requests(i);
            if (!sub.has_chunk() || sub.chunk().data().empty()) {
                continue;
            }
            ++chunks_sent;
            column_subset &= sub.flexible_column_subset();
            slot_id_map.assign(sub.chunk().slot_id_map().begin(), sub.chunk().slot_id_map().end());
        }
        auto* closure = std::get<2>(*rpc_tuple);
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [](void* arg) {
        auto* rpc_pair = (std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*)arg;
        *rpc_pair->second = true;
    });

    ASSERT_OK(sink->open(runtime_state.get()));
    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 3, 2, 1, 2});
    ASSERT_OK(sink->send_chunk(runtime_state.get(), chunk.get()));
    // close() flushes the buffered chunk, which is what serializes it.
    (void)sink->close(runtime_state.get(), Status::OK());

    ASSERT_EQ(1, chunks_sent);
    EXPECT_TRUE(column_subset);
    std::set<SlotId> sent_slots;
    for (size_t i = 0; i < slot_id_map.size(); i += 2) {
        sent_slots.insert(slot_id_map[i]);
    }
    EXPECT_EQ((std::set<SlotId>{slots[kPk]->id(), slots[kC3]->id(), slots[kCset]->id(), slots[kOp]->id()}), sent_slots);
}

// A later sink of a double write resolves the column sets of the chunk itself, though it does not validate the chunk:
// its own node channels read them to pick the slots each row needs. No double write runs a flexible partial update
// today.
TEST_F(OlapTableSinkFlexibleTest, later_sink_of_a_double_write_resolves_the_column_sets) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto first = _setup_sink(runtime_state, desc_tbl);
    // The second sink as MultiOlapTableSink builds it. It belongs to the same load, so prepare() retains the same
    // column-set dictionary.
    TDataSink data_sink = _data_sink;
    data_sink.olap_table_sink.__set_ignore_out_of_partition(true);
    Status status;
    auto second =
            std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), &status, runtime_state.get());
    ASSERT_OK(status);
    ASSERT_OK(second->init(data_sink, runtime_state.get()));
    second->set_update_immutable_partitions_inline();
    second->set_first_sink(first.get());
    ASSERT_OK(second->prepare(runtime_state.get()));
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    // The sets {pk, c3} and {pk}: no row declares c1 or c2. Row 4, whose key is NULL, fails.
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 2, 2, 1, 2});
    // No node channel is open, and none needs to be: a node channel sends no request for rows fewer than a batch.
    ASSERT_OK(first->send_chunk(runtime_state.get(), chunk.get()));
    ASSERT_OK(second->send_chunk(runtime_state.get(), chunk.get()));
    EXPECT_EQ((std::vector<uint8_t>{1, 0, 0, 1, 1, 1}), first->_flexible_chunk_slots);
    EXPECT_EQ(first->_row_column_sets, second->_row_column_sets);
    EXPECT_EQ(first->_flexible_chunk_slots, second->_flexible_chunk_slots);
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2, 3}), second->_validate_select_idx);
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

>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999))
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

// With automatic bucket too, a fresh send that needs a new partition also asks FE for the partitions reported full, so
// that in a load whose every chunk brings a new partition value the rows still move off the full ones. Both requests
// run off the test thread on the serial token, the creation first, and the resend routes once both are done.
TEST_F(OlapTableSinkAutomaticPartitionTest, send_that_waits_for_a_partition_also_starts_the_update) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    auto runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    Status status;
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), &status, runtime_state.get());
    ASSERT_OK(status);
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));
    EXPECT_EQ(ThreadPool::ExecutionMode::SERIAL, sink->_automatic_partition_token->mode());

    std::atomic<int> updates = 0;
    std::atomic<bool> update_on_test_thread = false;
    std::atomic<bool> creation_running_during_update = true;
    const std::thread::id test_thread = std::this_thread::get_id();
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer", [&](void*) {
        updates++;
        update_on_test_thread = std::this_thread::get_id() == test_thread;
        creation_running_during_update = sink->_is_automatic_partition_running.load();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });

    sink->_immutable_partition_ids_to_update = {7};
    ChunkPtr chunk = _build_chunk(desc_tbl->get_tuple_descriptor(0)->slots());
    ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
    EXPECT_TRUE(sink->_has_automatic_partition);
    EXPECT_TRUE(sink->_immutable_partition_ids_to_update.empty());
    sink->_automatic_partition_token->wait();
    EXPECT_EQ(1, updates);
    EXPECT_FALSE(update_on_test_thread);
    EXPECT_FALSE(creation_running_during_update);
    EXPECT_FALSE(sink->is_full());

    // Without a FE both requests fail. Let them succeed instead, and give the sink the partition FE would have
    // created. No node channel is open, so the resend fails, after the routing.
    sink->_automatic_partition_status = Status::OK();
    sink->_immutable_partition_update_status = Status::OK();
    ASSERT_OK(sink->_vectorized_partition->add_partitions({_created_partition()}));
    (void)sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
    EXPECT_FALSE(sink->_has_automatic_partition);
    EXPECT_EQ(1, updates);
}

// A blocking send waits on the token for the partition it creates. When the pool shuts down with the BE, it drops the
// request, which then never runs: the send fails, and an error close still cancels the channels.
TEST_F(OlapTableSinkAutomaticPartitionTest, blocking_send_whose_creation_the_pool_drops_fails) {
    auto runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    Status status;
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), &status, runtime_state.get());
    ASSERT_OK(status);
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));
    ThreadPoolToken* token = sink->_automatic_partition_token.get();

    ChunkPtr chunk = _build_chunk(desc_tbl->get_tuple_descriptor(0)->slots());
    Status send_status;

    // A task holds the serial token, so the creation waits in its queue.
    std::promise<void> release_holder;
    std::shared_future<void> holder_released = release_holder.get_future().share();
    std::atomic<bool> holding = false;
    std::thread send;
    std::thread shutdown;
    // On every way out, also a failed assertion: the holder, the send and the shutdown end before what they use goes.
    DeferOp end_threads([&] {
        if (holder_released.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
            release_holder.set_value();
        }
        if (shutdown.joinable()) {
            shutdown.join();
        }
        if (send.joinable()) {
            send.join();
        }
    });
    ASSERT_OK(token->submit_func([&] {
        holding = true;
        holder_released.wait_for(std::chrono::seconds(30));
    }));
    for (int i = 0; i < 1000 && !holding; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(holding);

    send = std::thread([&] { send_status = sink->send_chunk(runtime_state.get(), chunk.get()); });
    for (int i = 0; i < 1000 && token->_pool->num_queued_tasks() == 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GT(token->_pool->num_queued_tasks(), 0);

    // Shutdown takes the creation off the queue, then waits for the holder. The token refuses new tasks once its
    // queue is taken.
    shutdown = std::thread([&] { token->shutdown(); });
    for (int i = 0; i < 1000 && token->submit_func([] {}).ok(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    release_holder.set_value();
    shutdown.join();
    send.join();
    EXPECT_FALSE(send_status.ok());
    EXPECT_TRUE(send_status.is_aborted()) << send_status;
    EXPECT_NE(std::string::npos, send_status.message().find("dropped by a thread pool shutdown")) << send_status;
    EXPECT_FALSE(sink->_is_automatic_partition_running);

    auto channels_cancelled = [&]() {
        bool cancelled = false;
        sink->for_each_index_channel([&cancelled](NodeChannel* ch) { cancelled |= ch->_cancelled; });
        return cancelled;
    };
    EXPECT_FALSE(sink->close(runtime_state.get(), send_status).ok());
    EXPECT_TRUE(sink->_close_wait_done);
    EXPECT_TRUE(channels_cancelled());
}

// Without automatic partition, the lookup filters out the rows no partition takes. A send that starts an update asks
// before it: the resend then filters the rows and logs them, as a send that starts none does.
TEST_F(OlapTableSinkAutomaticPartitionTest, update_starts_before_the_lookup_that_filters_rows) {
    TOlapTablePartitionParam& partition = _data_sink.olap_table_sink.partition;
    partition.__set_enable_automatic_partition(false);
    partition.partitions[0].__set_is_shadow_partition(false);
    partition.partitions[0].__set_start_keys({_int_literal(100)});
    partition.partitions[0].__set_end_keys({_int_literal(200)});
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    auto runtime_state = _build_runtime_state();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_OK(DescriptorTbl::create(runtime_state.get(), _object_pool.get(), _desc_tbl, &desc_tbl,
                                    config::vector_chunk_size));
    runtime_state->set_desc_tbl(desc_tbl);
    Status status;
    auto sink = std::make_unique<OlapTableSink>(_object_pool.get(), std::vector<TExpr>(), &status, runtime_state.get());
    ASSERT_OK(status);
    ASSERT_OK(sink->init(_data_sink, runtime_state.get()));
    ASSERT_OK(sink->prepare(runtime_state.get()));

    // Rows 0 and 4 pass the validation, and no partition takes p = 1 of any row.
    sink->_immutable_partition_ids_to_update = {7};
    ChunkPtr chunk = _build_chunk(desc_tbl->get_tuple_descriptor(0)->slots());
    ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
    // No lookup yet: the two rows the validation passed are still selected.
    EXPECT_EQ(2, std::count_if(sink->_validate_selection.begin(), sink->_validate_selection.end(),
                               [](uint8_t selected) { return selected != 0; }));

    // Without a FE the update fails. Let it succeed instead.
    sink->_automatic_partition_token->wait();
    sink->_immutable_partition_update_status = Status::OK();
    (void)sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
    EXPECT_FALSE(sink->_has_automatic_partition);
    EXPECT_EQ(5, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(0, runtime_state->num_rows_load_sink());

    std::string error_log_path = runtime_state->get_error_log_file_path();
    ExecEnv* exec_env = runtime_state->exec_env();
    sink.reset();
    // The destructor closes and flushes the error log file.
    runtime_state.reset();
    std::string error_log = _read_error_log_file(error_log_path, exec_env);
    EXPECT_NE(std::string::npos, error_log.find("out of partition ranges")) << error_log;
}

// Automatic bucket: a writer reported a partition full, and the leader FE has to give the rows to come a new one. A
// nonblocking send must not wait for FE on the pipeline thread: it starts the update on the automatic partition token
// and returns EAgain, as for a partition the table lacks. Until the update is done the sink is full and its close
// waits. No FE answers here, so the update fails: the resend and the close fail with its error.
TEST_F(OlapTableSinkTest, immutable_partition_update_runs_on_the_automatic_partition_token) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    ASSERT_NE(nullptr, sink->_automatic_partition_token);

    std::atomic<int> updates = 0;
    const std::thread::id test_thread = std::this_thread::get_id();
    std::thread::id update_thread;
    std::promise<void> release_update;
    std::shared_future<void> update_released = release_update.get_future().share();
    bool released = false;
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer", [&](void*) {
        update_thread = std::this_thread::get_id();
        updates++;
        // An update that wrongly runs on the test thread does not wait, and fails the checks below. The wait is
        // bounded, so that a send that wrongly waits for the update fails the checks instead of hanging.
        if (update_thread != test_thread) {
            update_released.wait_for(std::chrono::seconds(30));
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        if (!released) {
            release_update.set_value();
        }
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });

    auto report_full = [&](int64_t partition_id) {
        sink->for_each_index_channel(
                [partition_id](NodeChannel* ch) { ch->_immutable_partition_ids.insert(partition_id); });
    };
    auto set_all_responses_processed = [&](bool processed) {
        sink->for_each_index_channel([processed](NodeChannel* ch) { ch->_all_response_processed = processed; });
    };
    auto channels_closing = [&]() {
        bool closing = false;
        sink->for_each_index_channel([&closing](NodeChannel* ch) { closing |= ch->_closed || ch->_cancelled; });
        return closing;
    };
    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 1).release());
    _fill_chunk_base_data(chunk, slots, 1, TYPE_NULL);
    chunk->materialized_nullable();
    _setup_chunk_slot_map(chunk, slots);

    report_full(0);
    // The update is held until the test releases it, so the send returned without waiting for it.
    ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
    EXPECT_TRUE(sink->_has_automatic_partition);
    for (int i = 0; i < 1000 && updates.load() == 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(1, updates);
    EXPECT_TRUE(sink->is_full());
    // Even with every channel done, the sink is not: the update still uses it.
    set_all_responses_processed(true);
    EXPECT_FALSE(sink->is_close_done());
    set_all_responses_processed(false);
    EXPECT_OK(sink->try_close(runtime_state.get()));
    EXPECT_FALSE(channels_closing());

    release_update.set_value();
    released = true;
    sink->_automatic_partition_token->wait();
    EXPECT_NE(test_thread, update_thread);
    EXPECT_FALSE(sink->is_full());
    Status update_status = sink->_immutable_partition_update_status;
    EXPECT_FALSE(update_status.ok());
    // A later response reports the same partition again: it is not sent to FE twice.
    report_full(0);
    EXPECT_TRUE(sink->_take_new_immutable_partition_ids().empty());

    // The resend fails with the error of the update, as does the close.
    Status resend_status = sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
    EXPECT_EQ(update_status.code(), resend_status.code());
    EXPECT_TRUE(resend_status.message().starts_with(update_status.message())) << resend_status;
    EXPECT_EQ(update_status.code(), sink->try_close(runtime_state.get()).code());
    EXPECT_FALSE(channels_closing());
    EXPECT_EQ(1, updates);
}

// FE answers an update: partition 0 is immutable, and partition 1, with tablet 1 on the same node, takes the rows to
// come. The update applies the answer before the resend routes, so the resent rows go to partition 1, and tablet 1 is
// open by then.
TEST_F(OlapTableSinkTest, resend_routes_to_the_partition_in_the_answer) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);

    TImmutablePartitionResult fe_answer;
    fe_answer.status.__set_status_code(TStatusCode::OK);
    TOlapTablePartition partition;
    partition.id = 1;
    partition.indexes.resize(1);
    partition.indexes[0].index_id = 0;
    partition.indexes[0].tablet_ids.push_back(1);
    fe_answer.__set_partitions({partition});
    TTabletLocation location;
    location.tablet_id = 1;
    location.node_ids.push_back(0);
    fe_answer.__set_tablets({location});
    fe_answer.__set_nodes(_data_sink.olap_table_sink.nodes_info.nodes);

    std::vector<int64_t> opened_tablet_ids;
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        auto* rpc_pair =
                static_cast<std::pair<PTabletWriterOpenRequest*, RefCountClosure<PTabletWriterOpenResult>*>*>(arg);
        EXPECT_TRUE(rpc_pair->first->is_incremental());
        for (const auto& tablet : rpc_pair->first->tablets()) {
            opened_tablet_ids.push_back(tablet.tablet_id());
        }
        RefCountClosure<PTabletWriterOpenResult>* closure = rpc_pair->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [](void*) {});
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer", [&](void* arg) {
        auto* answer = static_cast<std::pair<Status*, TImmutablePartitionResult*>*>(arg);
        *answer->first = Status::OK();
        *answer->second = fe_answer;
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_join");
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    auto new_chunk = [&]() {
        ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 2).release());
        _fill_chunk_base_data(chunk, slots, 2, TYPE_NULL);
        chunk->materialized_nullable();
        _setup_chunk_slot_map(chunk, slots);
        return chunk;
    };
    auto expect_routed_to = [&](int64_t partition_id) {
        ASSERT_EQ(2, sink->_partitions.size());
        for (OlapTablePartition* routed : sink->_partitions) {
            ASSERT_NE(nullptr, routed);
            EXPECT_EQ(partition_id, routed->id);
        }
    };

    ChunkPtr chunk = new_chunk();
    ASSERT_OK(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()));
    expect_routed_to(0);

    sink->for_each_index_channel([](NodeChannel* ch) { ch->_immutable_partition_ids.insert(0); });
    chunk = new_chunk();
    ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
    sink->_automatic_partition_token->wait();
    ASSERT_OK(sink->_immutable_partition_update_status);
    const auto& partitions = sink->_vectorized_partition->get_partitions();
    EXPECT_EQ(0, partitions.count(0));
    EXPECT_EQ(1, partitions.count(1));
    // An incremental open sends every tablet the node channel holds, so the new tablet goes with the old one.
    EXPECT_EQ((std::vector<int64_t>{0, 1}), opened_tablet_ids);

    ASSERT_OK(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()));
    EXPECT_FALSE(sink->_has_automatic_partition);
    expect_routed_to(1);
}

// The resend of a chunk may be the last send, from pending_finish() on the pipeline poller. It starts no update for the
// partitions reported since, which the next fresh send takes, and fails on an update that failed.
TEST_F(OlapTableSinkTest, resend_starts_no_update) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);

    std::atomic<int> updates = 0;
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer",
                                          [&](void*) { updates++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 1).release());
    _fill_chunk_base_data(chunk, slots, 1, TYPE_NULL);
    chunk->materialized_nullable();
    _setup_chunk_slot_map(chunk, slots);
    ASSERT_OK(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()));

    sink->for_each_index_channel([](NodeChannel* ch) { ch->_immutable_partition_ids.insert(1); });
    sink->_has_automatic_partition = true;
    ASSERT_OK(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()));
    sink->_automatic_partition_token->wait();
    EXPECT_EQ(0, updates);
    EXPECT_FALSE(sink->_has_automatic_partition);
    EXPECT_EQ(std::set<int64_t>{1}, sink->_take_new_immutable_partition_ids());

    Status failure = Status::InternalError("update failed");
    sink->_immutable_partition_update_status = failure;
    sink->_has_automatic_partition = true;
    EXPECT_EQ(failure.message(), sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).message());
    EXPECT_EQ(0, updates);
}

// Partitions were reported full after the last fresh send, or waited for room in the pool. No row of this load is left
// for the partitions FE would give in their place, so the close does not ask FE for them and goes on to the channels.
// A later load that writes to them reports them again.
TEST_F(OlapTableSinkTest, close_does_not_send_the_partitions_the_last_sends_found_full) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);

    std::atomic<int> updates = 0;
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer",
                                          [&](void*) { updates++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });
    auto channels_closing = [&]() {
        bool closing = false;
        sink->for_each_index_channel([&closing](NodeChannel* ch) { closing |= ch->_closed || ch->_cancelled; });
        return closing;
    };

    sink->_immutable_partition_ids_to_update = {1};
    sink->for_each_index_channel([](NodeChannel* ch) { ch->_immutable_partition_ids.insert(2); });
    ASSERT_FALSE(channels_closing());
    (void)sink->try_close(runtime_state.get());
    sink->_automatic_partition_token->wait();
    EXPECT_EQ(0, updates);
    EXPECT_FALSE(sink->_is_immutable_partition_update_running);
    EXPECT_TRUE(channels_closing());
}

// The shared automatic partition pool has no room for an update. That is no reason to fail the load: the send routes
// its chunk on the partitions known so far, and the next fresh send asks FE again.
TEST_F(OlapTableSinkTest, update_the_pool_has_no_room_for_waits_for_the_next_send) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);

    std::atomic<int> updates = 0;
    std::atomic<bool> pool_full = true;
    const std::thread::id test_thread = std::this_thread::get_id();
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [&](void* arg) {
        if (pool_full && std::this_thread::get_id() == test_thread) {
            *static_cast<int64_t*>(arg) = 0;
        }
    });
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer",
                                          [&](void*) { updates++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    auto new_chunk = [&]() {
        ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 1).release());
        _fill_chunk_base_data(chunk, slots, 1, TYPE_NULL);
        chunk->materialized_nullable();
        _setup_chunk_slot_map(chunk, slots);
        return chunk;
    };

    sink->for_each_index_channel([](NodeChannel* ch) { ch->_immutable_partition_ids.insert(0); });
    ChunkPtr chunk = new_chunk();
    ASSERT_OK(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()));
    EXPECT_FALSE(sink->_has_automatic_partition);
    EXPECT_FALSE(sink->_is_immutable_partition_update_running);
    EXPECT_OK(sink->_immutable_partition_update_status);
    EXPECT_EQ(std::set<int64_t>{0}, sink->_immutable_partition_ids_to_update);
    EXPECT_EQ(1, sink->_partitions.size());

    pool_full = false;
    chunk = new_chunk();
    ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
    sink->_automatic_partition_token->wait();
    EXPECT_EQ(1, updates);
    EXPECT_TRUE(sink->_immutable_partition_ids_to_update.empty());
}

// An update whose submission throws must not throw on the pipeline thread, nor keep the sink full: the send fails.
// A token that shut down refuses as a full pool does, and the partitions wait.
TEST_F(OlapTableSinkTest, update_that_is_not_queued_leaves_the_sink_free) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);

    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:before_push_entry",
                                          [](void*) { throw std::bad_alloc(); });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:before_push_entry");
    });
    StatusOr<bool> thrown;
    EXPECT_NO_THROW(thrown = sink->_start_immutable_partition_update({0}));
    SyncPoint::GetInstance()->DisableProcessing();
    EXPECT_FALSE(thrown.ok());
    EXPECT_FALSE(thrown.status().is_service_unavailable()) << thrown.status();
    EXPECT_FALSE(sink->_is_immutable_partition_update_running);
    EXPECT_OK(sink->_immutable_partition_update_status);
    EXPECT_TRUE(sink->_immutable_partition_ids_to_update.empty());

    sink->_automatic_partition_token->shutdown();
    StatusOr<bool> refused = sink->_start_immutable_partition_update({1});
    ASSERT_OK(refused.status());
    EXPECT_FALSE(refused.value());
    EXPECT_FALSE(sink->_is_immutable_partition_update_running);
    EXPECT_OK(sink->_immutable_partition_update_status);
    EXPECT_EQ(std::set<int64_t>{1}, sink->_immutable_partition_ids_to_update);
}

// A cancellation can come while a partition request opens channels on the token: the pipeline poller delivers it, and
// must not wait. The close leaves the channels to the request, and the first try_close() after it cancels them.
TEST_F(OlapTableSinkTest, cancel_waits_for_the_partition_request) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);

    std::atomic<bool> update_started = false;
    std::promise<void> release_update;
    std::shared_future<void> update_released = release_update.get_future().share();
    bool released = false;
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer", [&](void*) {
        update_started = true;
        update_released.wait_for(std::chrono::seconds(30));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        if (!released) {
            release_update.set_value();
        }
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
    });

    auto channels_cancelled = [&]() {
        bool cancelled = false;
        sink->for_each_index_channel([&cancelled](NodeChannel* ch) { cancelled |= ch->_cancelled; });
        return cancelled;
    };
    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 1).release());
    _fill_chunk_base_data(chunk, slots, 1, TYPE_NULL);
    chunk->materialized_nullable();
    _setup_chunk_slot_map(chunk, slots);

    sink->for_each_index_channel([](NodeChannel* ch) { ch->_immutable_partition_ids.insert(0); });
    ASSERT_TRUE(sink->send_chunk_nonblocking(runtime_state.get(), chunk.get()).is_eagain());
    for (int i = 0; i < 1000 && !update_started; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(update_started);

    EXPECT_TRUE(sink->close(runtime_state.get(), Status::Cancelled("cancelled by the test")).is_cancelled());
    EXPECT_FALSE(sink->_close_wait_done);
    EXPECT_FALSE(channels_cancelled());
    EXPECT_FALSE(sink->is_close_done());
    EXPECT_OK(sink->try_close(runtime_state.get()));
    EXPECT_FALSE(sink->_close_wait_done);

    release_update.set_value();
    released = true;
    sink->_automatic_partition_token->wait();
    EXPECT_TRUE(sink->try_close(runtime_state.get()).is_cancelled());
    EXPECT_TRUE(sink->_close_wait_done);
    EXPECT_TRUE(channels_cancelled());
}

// A sink of a double write must not return EAgain to update immutable partitions: the operator would send the chunk
// again to every sink, from the pipeline poller when it is the last chunk. It asks FE on the sending thread, as a
// blocking send does, but only once: a retry would wait on the pipeline thread.
TEST_F(OlapTableSinkTest, double_write_sink_updates_on_the_sending_thread) {
    _data_sink.olap_table_sink.__set_automatic_bucket_size(1024);
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    sink->set_update_immutable_partitions_inline();

    std::atomic<int> updates = 0;
    std::thread::id update_thread;
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::_update_immutable_partition:answer", [&](void*) {
        updates++;
        update_thread = std::this_thread::get_id();
    });
    // Every attempt reaches an FE that is not the leader.
    std::atomic<int> attempts = 0;
    SyncPoint::GetInstance()->SetCallBack("OlapTableSink::call_leader:attempt", [&](void* arg) {
        auto* answer = static_cast<std::pair<Status*, TImmutablePartitionResult*>*>(arg);
        *answer->first = Status::OK();
        answer->second->status.__set_status_code(TStatusCode::LEADER_TRANSFERRED);
        // A retry would go on until the budget runs out: stop it at the second attempt.
        if (++attempts >= 2) {
            runtime_state->set_is_cancelled(true);
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        sink->_automatic_partition_token->wait();
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::_update_immutable_partition:answer");
        SyncPoint::GetInstance()->ClearCallBack("OlapTableSink::call_leader:attempt");
    });

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk(RuntimeChunkHelper::new_chunk(slots, 1).release());
    _fill_chunk_base_data(chunk, slots, 1, TYPE_NULL);
    chunk->materialized_nullable();
    _setup_chunk_slot_map(chunk, slots);

    sink->for_each_index_channel([](NodeChannel* ch) { ch->_immutable_partition_ids.insert(0); });
    // The refusal fails the update, and the send with it.
    Status st = sink->send_chunk_nonblocking(runtime_state.get(), chunk.get());
    EXPECT_FALSE(st.ok());
    EXPECT_FALSE(st.is_eagain()) << st;
    EXPECT_FALSE(st.is_cancelled()) << st;
    EXPECT_EQ(1, attempts);
    EXPECT_EQ(1, updates);
    EXPECT_EQ(std::this_thread::get_id(), update_thread);
    EXPECT_FALSE(sink->_has_automatic_partition);
    EXPECT_FALSE(sink->_is_immutable_partition_update_running);
}

<<<<<<< HEAD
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
        TScalarType scalar_type;
        scalar_type.__set_type(type);
        if (type == TPrimitiveType::VARCHAR) {
            scalar_type.__set_len(3);
        }
        TTypeNode type_node;
        type_node.__set_type(TTypeNodeType::SCALAR);
        type_node.__set_scalar_type(scalar_type);
        TTypeDesc type_desc;
        type_desc.types.push_back(type_node);
        column.__set_type_desc(type_desc);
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
    // With c2_row1_placeholder false, row 1's c2 holds the string "toolong" rather than the NULL placeholder, as a column
    // a columns mapping computes does in a row that leaves it out of its set.
    ChunkPtr _build_flexible_chunk(const std::vector<SlotDescriptor*>& slots, const std::vector<int16_t>& set_ids,
                                   bool c2_row1_placeholder = true) {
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
        for (uint8_t v : {0, c2_row1_placeholder ? 1 : 0, 1, 1, 1}) {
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

// A key a columns mapping computes is in a row's set only when the row carries every key the mapping reads. A row whose
// set leaves out a key fails even when the key holds a value: computed from the placeholders of the missing keys, it
// would route the row to some other key. Row 1 keeps pk=2 here, but its set {c3} leaves the key out.
TEST_F(OlapTableSinkFlexibleTest, row_without_its_key_fails) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());
    ASSERT_EQ(5, dict->intern({"c3"}));

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 5, 2, 3, 4});
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(3, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(2, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 2}), sink->_validate_select_idx);
}

// A column a columns mapping computes holds a value even in a row that leaves it out of its set: the one computed from
// the placeholders of the keys the row omits. The tablet writers never apply it, so no check fails the row on it: row 1
// leaves c2 out of its set while c2 holds a string too long for VARCHAR(3).
TEST_F(OlapTableSinkFlexibleTest, undeclared_values_skip_the_checks) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 1, 2, 3, 4}, false);
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(2, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(3, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2}), sink->_validate_select_idx);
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

// The slots a chunk holds: the key, "__cset__" and "__op", and the columns some row of the chunk declares. Only these
// are validated, padded when CHAR and sent: a column no row declares holds only placeholders.
TEST_F(OlapTableSinkFlexibleTest, declared_slots_of_a_chunk) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    // The sets {pk, c3} and {pk}: no row declares c1 or c2.
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 2, 2, 1, 2});
    ASSERT_OK(sink->_resolve_flexible_column_sets(chunk.get()));
    EXPECT_EQ((std::vector<uint8_t>{1, 0, 0, 1, 1, 1}), sink->_flexible_chunk_slots);

    // One row declares every column.
    chunk = _build_flexible_chunk(slots, {3, 1, 0, 1, 2});
    ASSERT_OK(sink->_resolve_flexible_column_sets(chunk.get()));
    EXPECT_EQ((std::vector<uint8_t>{1, 1, 1, 1, 1, 1}), sink->_flexible_chunk_slots);

    // The slots of some rows only: positions 1 and 2 of the indexes, rows 1 and 0, declare {pk, c3} and {pk, c1},
    // each with a column the other lacks. Row 2, at position 0, declares every column and is left out.
    std::vector<uint8_t> rows_slots;
    const std::vector<uint32_t> indexes = {2, 1, 0};
    sink->_flexible_slots_of_rows(indexes.data(), 1, 2, &rows_slots);
    EXPECT_EQ((std::vector<uint8_t>{1, 1, 0, 1, 1, 1}), rows_slots);
}

// A column no row of the chunk declares is not checked at all, nor unwrapped from its NULL flags: no node channel sends
// it. Here no row declares c1 or c2, and c2 hides a string too long for VARCHAR(3) in row 1. Only row 4, whose key is
// NULL, fails.
TEST_F(OlapTableSinkFlexibleTest, undeclared_slots_are_not_validated) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 2, 2, 1, 2}, false);
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    EXPECT_EQ(1, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(4, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{0, 1, 2, 3}), sink->_validate_select_idx);
    EXPECT_FALSE(chunk->get_column_by_slot_id(slots[kPk]->id())->is_nullable());
    EXPECT_TRUE(chunk->get_column_by_slot_id(slots[kC1]->id())->is_nullable());
    EXPECT_TRUE(chunk->get_column_by_slot_id(slots[kC2]->id())->is_nullable());
}

// A node channel's chunk holds only the slots that its rows need, and gains a slot when a row needs one; the rows
// before take a placeholder in it. The chunk goes out with its own meta, from which a receiver reads it.
TEST_F(OlapTableSinkFlexibleTest, node_channel_chunk_holds_the_slots_its_rows_need) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    // Rows declare {pk, c1}, {pk, c3}, {pk}, {pk, c3}, {pk}; no row declares c2. Row 0 carries c1 = 10, row 1 c3 = 33.
    ChunkPtr chunk = _build_flexible_chunk(slots, {3, 1, 2, 1, 2});
    ASSERT_OK(sink->_resolve_flexible_column_sets(chunk.get()));
    // VALID_SEL_OK, which olap_table_sink.cpp keeps to itself.
    sink->_validate_selection.assign(chunk->num_rows(), 0x1);
    sink->_validate_data(runtime_state.get(), chunk.get(), false);

    NodeChannel channel(sink.get(), 0, false);
    channel._tuple_desc = sink->_output_tuple_desc;
    channel._reset_cur_chunk(chunk.get());
    const std::vector<uint32_t> indexes = {2, 4, 1, 0};
    // Two rows of {pk}: only the slots every chunk holds.
    channel._append_data_to_cur_chunk(*chunk, indexes.data(), 0, 2);
    EXPECT_EQ(3, channel._cur_chunk->num_columns());
    // The row of {pk, c3}, then the row of {pk, c1}.
    channel._append_data_to_cur_chunk(*chunk, indexes.data(), 2, 1);
    channel._append_data_to_cur_chunk(*chunk, indexes.data(), 3, 1);

    Chunk& sent = *channel._cur_chunk;
    ASSERT_EQ(4, sent.num_rows());
    ASSERT_EQ(5, sent.num_columns());
    EXPECT_FALSE(sent.is_slot_exist(slots[kC2]->id()));
    // In the order of the output tuple, "__op" last.
    size_t column = 0;
    for (const int slot : {kPk, kC1, kC3, kCset, kOp}) {
        EXPECT_EQ(column++, sent.get_index_by_slot_id(slots[slot]->id())) << slots[slot]->col_name();
    }
    // c3 is NULL in the rows before the {pk, c3} row and after it.
    const ColumnPtr& c3 = sent.get_column_by_slot_id(slots[kC3]->id());
    EXPECT_TRUE(c3->is_null(0));
    EXPECT_TRUE(c3->is_null(1));
    EXPECT_EQ(33, c3->get(2).get_int32());
    EXPECT_TRUE(c3->is_null(3));
    // NOT NULL c1 joins last, unwrapped as the sink validated it, and holds the value of the row that declares it.
    const ColumnPtr& c1 = sent.get_column_by_slot_id(slots[kC1]->id());
    EXPECT_FALSE(c1->is_nullable());
    EXPECT_EQ(10, c1->get(3).get_int32());

    ChunkPB chunk_pb;
    ASSERT_OK(channel._serialize_chunk(&sent, &chunk_pb));
    std::unordered_map<SlotId, TypeDescriptor> slot_types;
    for (const SlotDescriptor* slot : slots) {
        slot_types.emplace(slot->id(), slot->type());
    }
    ASSIGN_OR_ABORT(auto meta, serde::build_protobuf_chunk_meta(slot_types, chunk_pb));
    serde::ProtobufChunkDeserializer deserializer(meta, &chunk_pb);
    ASSIGN_OR_ABORT(auto received, deserializer.deserialize(chunk_pb.data()));
    ASSERT_EQ(4, received.num_rows());
    ASSERT_EQ(5, received.num_columns());
    EXPECT_EQ(3, received.get_column_by_slot_id(slots[kPk]->id())->get(0).get_int64());
    EXPECT_EQ(2, received.get_column_by_slot_id(slots[kPk]->id())->get(2).get_int64());
    EXPECT_EQ(1, received.get_column_by_slot_id(slots[kPk]->id())->get(3).get_int64());
    EXPECT_EQ(33, received.get_column_by_slot_id(slots[kC3]->id())->get(2).get_int32());
    EXPECT_TRUE(received.get_column_by_slot_id(slots[kC3]->id())->is_null(3));
    EXPECT_FALSE(received.get_column_by_slot_id(slots[kC1]->id())->is_nullable());
    EXPECT_EQ(10, received.get_column_by_slot_id(slots[kC1]->id())->get(3).get_int32());
}

using FlexibleRpcOpenPair = std::pair<PTabletWriterOpenRequest*, RefCountClosure<PTabletWriterOpenResult>*>;
using FlexibleRpcAddChunkTuple =
        std::tuple<int64_t, PTabletWriterAddChunksRequest*, ReusableClosure<PTabletWriterAddBatchResult>*>;

// Every request with a chunk is flagged, so that the receiver reads the chunk with its own meta, and the chunk holds
// the slots of the rows sent: row 1, the only one to declare c1, fails validation, so c1 is not sent either.
TEST_F(OlapTableSinkFlexibleTest, requests_carry_only_the_slots_of_their_rows) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    int chunks_sent = 0;
    std::vector<int32_t> slot_id_map;
    bool column_subset = true;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::open_join");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_send");
        SyncPoint::GetInstance()->ClearCallBack("NodeChannel::rpc::add_chunk_join");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_send", [&](void* arg) {
        auto* closure = ((FlexibleRpcOpenPair*)arg)->second;
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::open_join", [](void* arg) {});
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_send", [&](void* arg) {
        auto* rpc_tuple = (FlexibleRpcAddChunkTuple*)arg;
        auto* request = std::get<1>(*rpc_tuple);
        for (int i = 0; i < request->requests_size(); i++) {
            const auto& sub = request->requests(i);
            if (!sub.has_chunk() || sub.chunk().data().empty()) {
                continue;
            }
            ++chunks_sent;
            column_subset &= sub.flexible_column_subset();
            slot_id_map.assign(sub.chunk().slot_id_map().begin(), sub.chunk().slot_id_map().end());
        }
        auto* closure = std::get<2>(*rpc_tuple);
        closure->result.mutable_status()->set_status_code(TStatusCode::OK);
        closure->Run();
    });
    SyncPoint::GetInstance()->SetCallBack("NodeChannel::rpc::add_chunk_join", [](void* arg) {
        auto* rpc_pair = (std::pair<ReusableClosure<PTabletWriterAddBatchResult>*, bool*>*)arg;
        *rpc_pair->second = true;
    });

    ASSERT_OK(sink->open(runtime_state.get()));
    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {1, 3, 2, 1, 2});
    ASSERT_OK(sink->send_chunk(runtime_state.get(), chunk.get()));
    // close() flushes the buffered chunk, which is what serializes it.
    (void)sink->close(runtime_state.get(), Status::OK());

    ASSERT_EQ(1, chunks_sent);
    EXPECT_TRUE(column_subset);
    std::set<SlotId> sent_slots;
    for (size_t i = 0; i < slot_id_map.size(); i += 2) {
        sent_slots.insert(slot_id_map[i]);
    }
    EXPECT_EQ((std::set<SlotId>{slots[kPk]->id(), slots[kC3]->id(), slots[kCset]->id(), slots[kOp]->id()}), sent_slots);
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
=======
// The two sinks of a double write, built as MultiOlapTableSink builds them, on a table with the NOT NULL columns
// id BIGINT and k INT, bucketed by id. Derives from OlapTableSinkAutomaticPartitionTest for _slot_ref_output_exprs().
class OlapTableSinkDoubleWriteTest : public OlapTableSinkAutomaticPartitionTest {
public:
    void SetUp() override {
        OlapTableSinkTest::SetUp();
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
            ExprExecutor::close(_first->_output_expr_ctxs, _state.get());
        }
        if (_second != nullptr) {
            ExprExecutor::close(_second->_output_expr_ctxs, _state.get());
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
        _first->set_update_immutable_partitions_inline();
        _second->set_update_immutable_partitions_inline();
        _second->set_first_sink(_first.get());
        if (shared_profile != nullptr) {
            _first->set_profile(shared_profile);
            _second->set_profile(shared_profile);
        }
        CHECK_OK(_first->prepare(_state.get()));
        CHECK_OK(_second->prepare(_state.get()));
        // OlapTableSink::try_open opens the output exprs, but it also opens the node channels.
        CHECK_OK(ExprExecutor::open(_first->_output_expr_ctxs, _state.get()));
        CHECK_OK(ExprExecutor::open(_second->_output_expr_ctxs, _state.get()));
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
    auto* metrics = StreamLoadMetrics::instance();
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
>>>>>>> 7a39778 ([BugFix] Send the rows the first sink validated to every sink of a double write (#87999))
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
            down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(chunk.get_column_by_slot_id(slot)));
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
class OlapTableSinkCharNulTest : public OlapTableSinkTest {
public:
    void SetUp() override {
        OlapTableSinkTest::SetUp();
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
        sink->set_update_immutable_partitions_inline();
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
// The rejected records `state` wrote, one JSON line each. Removes the file: the next test that resolves the same path
// must not read these lines.
std::vector<std::string> take_rejected_records(RuntimeState* state) {
    std::vector<std::string> lines;
    const RejectedRecordWriter* writer = state->rejected_record_writer_or_null();
    if (writer == nullptr || writer->file_path().empty()) {
        return lines;
    }
    {
        std::ifstream file(writer->file_path());
        for (std::string line; std::getline(file, line);) {
            lines.push_back(std::move(line));
        }
    }
    std::filesystem::remove(writer->file_path());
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
class OlapTableSinkCharBytesAfterNulTest : public OlapTableSinkTest {
public:
    void SetUp() override {
        OlapTableSinkTest::SetUp();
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
    EXPECT_NE(std::string::npos, records[0].find("'b\\u0000x'")) << records[0];
    EXPECT_NE(std::string::npos, records[1].find("'\\u0000x'")) << records[1];
    EXPECT_NE(std::string::npos, records[2].find("'b\\u0000y','b\\u0000z'")) << records[2];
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

// The flexible partial update table of OlapTableSinkFlexibleTest, with c2 a CHAR(4) column, and
// enable_check_char_bytes_after_nul on for each test.
class OlapTableSinkFlexibleCharTest : public OlapTableSinkFlexibleTest {
public:
    void SetUp() override {
        OlapTableSinkFlexibleTest::SetUp();
        _desc_tbl.slotDescriptors[kC2].slotType = TypeDescriptor::create_char_type(4).to_thrift();
        _data_sink = _build_flexible_data_sink(true);
        _data_sink.olap_table_sink.schema.indexes[0].column_param.columns[kC2].__set_type_desc(
                ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::CHAR, 4));
        config::enable_check_char_bytes_after_nul = true;
    }

private:
    bool _old_enable_check_char_bytes_after_nul = config::enable_check_char_bytes_after_nul;
    DeferOp<std::function<void()>> _restore_config{
            [this]() { config::enable_check_char_bytes_after_nul = _old_enable_check_char_bytes_after_nul; }};
};

// A row that leaves c2 out of its set keeps the column's current value, so the check skips its cell, as the other
// checks do: the value a columns mapping computed (row 1) and the NULL placeholder (row 2) hold bytes after a NUL, and
// neither row fails. Row 0 names c2 in its set, so its value with a byte after a NUL fails the row. c2 is a value
// column, so no row is routed by those bytes.
TEST_F(OlapTableSinkFlexibleCharTest, omitted_char_cells_skip_the_check) {
    std::unique_ptr<RuntimeState> runtime_state;
    DescriptorTbl* desc_tbl = nullptr;
    auto sink = _setup_sink(runtime_state, desc_tbl);
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(_txn_id);
    ASSERT_NE(nullptr, dict);
    _intern_column_sets(dict.get());

    const auto& slots = desc_tbl->get_tuple_descriptor(0)->slots();
    ChunkPtr chunk = _build_flexible_chunk(slots, {0, 1, 2, 3, 4}, false);
    chunk->update_column(nullable_char_column({"b\0z"s, "b\0x"s, "b\0y"s, "b\0y"s, "b\0y"s}, {0, 0, 1, 1, 1}),
                         slots[kC2]->id());
    (void)sink->send_chunk(runtime_state.get(), chunk.get());

    // Row 0 fails on c2. As in undeclared_values_skip_the_checks, the explicit NULL in c1 (row 3) and the row without
    // a key (row 4) fail too.
    EXPECT_EQ(3, runtime_state->num_rows_load_filtered());
    EXPECT_EQ(2, runtime_state->num_rows_load_sink());
    EXPECT_EQ((std::vector<uint16_t>{1, 2}), sink->_validate_select_idx);
}

// Automatic LIST partitioning on a CHAR(4) column. The table has only the shadow partition, which FE marks as LIST
// by setting empty in_keys on it.
class OlapTableSinkCharNulAutomaticPartitionTest : public OlapTableSinkAutomaticPartitionTest {
public:
    void SetUp() override {
        OlapTableSinkTest::SetUp();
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
            ExprExecutor::close(_first->_output_expr_ctxs, _state.get());
        }
        if (_second != nullptr) {
            ExprExecutor::close(_second->_output_expr_ctxs, _state.get());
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
        ASSERT_OK(ExprExecutor::open(sink->_output_expr_ctxs, runtime_state.get()));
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

        ExprExecutor::close(sink->_output_expr_ctxs, runtime_state.get());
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
        _first->set_update_immutable_partitions_inline();
        _second->set_update_immutable_partitions_inline();
        _second->set_first_sink(_first.get());
        CHECK_OK(_first->prepare(_state.get()));
        CHECK_OK(_second->prepare(_state.get()));
        // OlapTableSink::try_open opens the output exprs, but it also opens the node channels.
        CHECK_OK(ExprExecutor::open(_first->_output_expr_ctxs, _state.get()));
        CHECK_OK(ExprExecutor::open(_second->_output_expr_ctxs, _state.get()));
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
        ASSERT_OK(ExprExecutor::open(sink->_output_expr_ctxs, runtime_state.get()));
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

        ExprExecutor::close(sink->_output_expr_ctxs, runtime_state.get());
    }
};

TEST_F(OlapTableSinkCharCheckAutomaticPartitionTest, resend_keeps_the_check_of_the_first_send) {
    _test_resend_after_the_config_changes(false);
}

TEST_F(OlapTableSinkCharCheckAutomaticPartitionTest, resend_with_output_exprs_keeps_the_check_of_the_first_send) {
    _test_resend_after_the_config_changes(true);
}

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

// A fake clock and recorders for call_leader_with_retry. Nothing reads the real clock, so every assertion is exact.
struct LeaderRpcRetryRecorder {
    int64_t t = 0;
    std::vector<int64_t> sleeps;
    std::vector<std::string> hosts;
    std::vector<int> timeouts;

    LeaderRpcClock clock() {
        return LeaderRpcClock{[this] { return t; },
                              [this](int64_t ms) {
                                  sleeps.push_back(ms);
                                  t += ms;
                              }};
    }

    void record(const TNetworkAddress& address, int timeout_ms) {
        hosts.push_back(address.hostname);
        timeouts.push_back(timeout_ms);
    }
};

static TNetworkAddress leader_rpc_address(const std::string& host) {
    TNetworkAddress address;
    address.__set_hostname(host);
    address.__set_port(9020);
    return address;
}

static void set_answer(TCreatePartitionResult* result, TStatusCode::type code, const std::string& message = "") {
    TStatus status;
    status.__set_status_code(code);
    if (!message.empty()) {
        status.__set_error_msgs({message});
    }
    result->__set_status(status);
}

TEST(LeaderRpcRetryTest, follows_the_address_read_on_each_attempt) {
    LeaderRpcRetryRecorder rec;
    int lookups = 0;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [&] { return leader_rpc_address(lookups++ == 0 ? "A" : "B"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, address.hostname == "A" ? TStatusCode::LEADER_TRANSFERRED : TStatusCode::OK);
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<std::string>{"A", "B"}), rec.hosts);
    EXPECT_EQ((std::vector<int>{300, 300}), rec.timeouts);
    EXPECT_TRUE(rec.sleeps.empty());
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
}

TEST(LeaderRpcRetryTest, keeps_no_field_of_a_refused_attempt) {
    LeaderRpcRetryRecorder rec;
    int attempts = 0;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                if (attempts++ == 0) {
                    set_answer(res, TStatusCode::LEADER_TRANSFERRED, "this FE is not the leader");
                } else {
                    // A Thrift read sets only the fields the answer carries and leaves the others as they were.
                    res->status.status_code = TStatusCode::OK;
                }
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ(2, attempts);
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_FALSE(result.status.__isset.error_msgs);
    EXPECT_TRUE(result.status.error_msgs.empty());
}

TEST(LeaderRpcRetryTest, gives_up_when_the_deadline_passes) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                rec.t += 50;
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    // Each backoff takes half the time left, so an attempt follows it. The last one starts before the deadline and
    // runs to its own end.
    EXPECT_EQ((std::vector<int>{300, 250, 100, 25}), rec.timeouts);
    EXPECT_EQ((std::vector<int64_t>{100, 25}), rec.sleeps);
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, result.status.status_code);
    EXPECT_EQ(325, rec.t);
}

// Two quick refusals on a short budget: the backoff leaves time for a third attempt, which the leader answers.
TEST(LeaderRpcRetryTest, attempts_again_after_a_backoff_on_a_short_budget) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, rec.hosts.size() <= 2 ? TStatusCode::SERVICE_UNAVAILABLE : TStatusCode::OK);
                return Status::OK();
            },
            4000, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<int>{4000, 4000, 2000}), rec.timeouts);
    EXPECT_EQ((std::vector<int64_t>{2000}), rec.sleeps);
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
}

TEST(LeaderRpcRetryTest, stops_when_a_slow_call_uses_up_the_budget) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                rec.t += timeout_ms;
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<int>{300}), rec.timeouts);
    EXPECT_TRUE(rec.sleeps.empty());
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, result.status.status_code);
    EXPECT_EQ(300, rec.t);
}

TEST(LeaderRpcRetryTest, stops_when_the_address_lookup_uses_up_the_budget) {
    LeaderRpcRetryRecorder rec;
    int lookups = 0;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [&] {
                if (lookups++ > 0) {
                    rec.t += 400;
                }
                return leader_rpc_address("A");
            },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<int>{300}), rec.timeouts);
    EXPECT_TRUE(rec.sleeps.empty());
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, result.status.status_code);
}

TEST(LeaderRpcRetryTest, starts_no_attempt_when_the_first_lookup_uses_up_the_budget) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [&] {
                rec.t += 400;
                return leader_rpc_address("A");
            },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::OK);
                return Status::OK();
            },
            300, &result, rec.clock());
    EXPECT_TRUE(st.is_time_out()) << st;
    EXPECT_TRUE(rec.timeouts.empty());
    EXPECT_TRUE(rec.sleeps.empty());
}

TEST(LeaderRpcRetryTest, returns_a_non_retryable_answer_at_once) {
    {
        LeaderRpcRetryRecorder rec;
        TCreatePartitionResult result;
        Status st = call_leader_with_retry<TCreatePartitionResult>(
                [] { return leader_rpc_address("A"); },
                [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                    rec.record(address, timeout_ms);
                    set_answer(res, TStatusCode::RUNTIME_ERROR, "txn 1 does not exist");
                    return Status::OK();
                },
                300, &result, rec.clock());
        ASSERT_OK(st);
        EXPECT_EQ(1u, rec.timeouts.size());
        EXPECT_TRUE(rec.sleeps.empty());
        EXPECT_EQ(TStatusCode::RUNTIME_ERROR, result.status.status_code);
        EXPECT_EQ((std::vector<std::string>{"txn 1 does not exist"}), result.status.error_msgs);
    }
    {
        LeaderRpcRetryRecorder rec;
        TCreatePartitionResult result;
        Status st = call_leader_with_retry<TCreatePartitionResult>(
                [] { return leader_rpc_address("A"); },
                [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                    rec.record(address, timeout_ms);
                    rec.t += 100;
                    return Status::ThriftRpcError("connection refused");
                },
                300, &result, rec.clock());
        EXPECT_TRUE(st.is_thrift_rpc_error()) << st;
        EXPECT_EQ(1u, rec.timeouts.size());
        EXPECT_TRUE(rec.sleeps.empty());
    }
}

TEST(LeaderRpcRetryTest, returns_ok_on_the_first_attempt) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::OK);
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<int>{300}), rec.timeouts);
    EXPECT_TRUE(rec.sleeps.empty());
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
}

TEST(LeaderRpcRetryTest, retries_an_old_frontend_throttle_as_before) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                if (rec.hosts.size() <= 2) {
                    set_answer(res, TStatusCode::SERVICE_UNAVAILABLE,
                               "Too many create partition requests, please try again later txn_id=1");
                } else {
                    set_answer(res, TStatusCode::OK);
                }
                return Status::OK();
            },
            60000, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<std::string>{"A", "A", "A"}), rec.hosts);
    EXPECT_EQ((std::vector<int64_t>{5000}), rec.sleeps);
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
}

// Cancelled while the second call was refused: no backoff, no third call
TEST(LeaderRpcRetryTest, skips_the_backoff_once_the_load_is_cancelled) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            60000, &result, rec.clock(), [&] { return rec.hosts.size() >= 2; });
    EXPECT_TRUE(st.is_cancelled()) << st;
    EXPECT_EQ((std::vector<std::string>{"A", "A"}), rec.hosts);
    EXPECT_TRUE(rec.sleeps.empty());
}

// Cancelled during the backoff: no call after it
TEST(LeaderRpcRetryTest, starts_no_attempt_after_a_backoff_once_the_load_is_cancelled) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_with_retry<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            60000, &result, rec.clock(), [&] { return !rec.sleeps.empty(); });
    EXPECT_TRUE(st.is_cancelled()) << st;
    EXPECT_EQ((std::vector<std::string>{"A", "A"}), rec.hosts);
    EXPECT_EQ((std::vector<int64_t>{5000}), rec.sleeps);
}

TEST(LeaderRpcRetryTest, sends_nothing_without_budget_once_the_load_is_cancelled) {
    LeaderRpcRetryRecorder rec;
    TCreatePartitionResult result;
    Status st = call_leader_within_budget<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::OK);
                return Status::OK();
            },
            0, &result, rec.clock(), [] { return true; });
    EXPECT_TRUE(st.is_cancelled()) << st;
    EXPECT_TRUE(rec.hosts.empty());
}

TEST(LeaderRpcRetryTest, sends_once_when_the_query_timeout_leaves_no_budget) {
    LeaderRpcRetryRecorder rec;
    rec.t = 1000;
    TCreatePartitionResult result;
    Status st = call_leader_within_budget<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            0, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<int>{0}), rec.timeouts);
    EXPECT_TRUE(rec.sleeps.empty());
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, result.status.status_code);
}

TEST(LeaderRpcRetryTest, counts_a_positive_budget_from_now) {
    LeaderRpcRetryRecorder rec;
    rec.t = 1000;
    TCreatePartitionResult result;
    Status st = call_leader_within_budget<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress& address, int timeout_ms, TCreatePartitionResult* res) {
                rec.record(address, timeout_ms);
                rec.t += 50;
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            300, &result, rec.clock());
    ASSERT_OK(st);
    EXPECT_EQ((std::vector<int>{300, 250, 100, 25}), rec.timeouts);
    EXPECT_EQ((std::vector<int64_t>{100, 25}), rec.sleeps);
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, result.status.status_code);
    EXPECT_EQ(1325, rec.t);
}

// Production passes no clock: the default one reads the monotonic time and sleeps for real, so the refused calls go on
// until the budget is spent.
TEST(LeaderRpcRetryTest, backs_off_on_the_default_clock_within_the_budget) {
    int attempts = 0;
    TCreatePartitionResult result;
    int64_t start_ms = MonotonicMillis();
    Status st = call_leader_within_budget<TCreatePartitionResult>(
            [] { return leader_rpc_address("A"); },
            [&](const TNetworkAddress&, int, TCreatePartitionResult* res) {
                ++attempts;
                set_answer(res, TStatusCode::SERVICE_UNAVAILABLE);
                return Status::OK();
            },
            200, &result);
    ASSERT_OK(st);
    EXPECT_GE(attempts, 3);
    EXPECT_GE(MonotonicMillis() - start_ms, 200);
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, result.status.status_code);
}

namespace {

void put_geo_u32(std::string& bytes, uint32_t value, bool little) {
    for (size_t i = 0; i < sizeof(value); ++i) {
        const size_t index = little ? i : sizeof(value) - 1 - i;
        bytes.push_back(static_cast<char>(value >> (index * 8)));
    }
}

std::string geo_input(uint32_t type, bool little, uint32_t line_points = 2) {
    std::string bytes(1, static_cast<char>(little));
    put_geo_u32(bytes, type, little);
    constexpr size_t kXyBytes = 2 * sizeof(double);
    switch (type) {
    case 1:
        bytes.append(kXyBytes, '\0');
        break;
    case 2:
        put_geo_u32(bytes, line_points, little);
        bytes.append(kXyBytes * line_points, '\0');
        break;
    case 3:
        put_geo_u32(bytes, 1, little);
        put_geo_u32(bytes, 4, little);
        bytes.append(kXyBytes * 4, '\0');
        break;
    default:
        put_geo_u32(bytes, 1, little);
        bytes += geo_input(type == 7 ? 1 : type - 3, !little);
        break;
    }
    return bytes;
}

class CountingGeoSender final : public TabletSinkSender {
public:
    CountingGeoSender() : TabletSinkSender({}, 0, {}, nullptr, {}, {}, {}, false, TWriteQuorumType::MAJORITY, 1) {}

    Status send_chunk(const OlapTableSchemaParam*, const std::vector<OlapTablePartition*>&,
                      const std::vector<uint32_t>&, const std::vector<uint16_t>& selected,
                      std::unordered_map<int64_t, std::set<int64_t>>&, Chunk*) override {
        rows_sent += selected.size();
        ++sends;
        return Status::OK();
    }

    size_t rows_sent = 0;
    size_t sends = 0;
};

} // namespace

class OlapTableSinkGeoIngestTest : public OlapTableSinkAutomaticPartitionTest {
protected:
    void open_geo_sink(const std::vector<LogicalType>& types, bool projections, bool automatic = false) {
        close_geo_sink();
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple;
        tuple.add_slot(
                TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k").column_pos(0).nullable(false).build());
        tuple.add_slot(TSlotDescriptorBuilder().type(TYPE_INT).column_name("p").column_pos(1).nullable(false).build());
        for (size_t i = 0; i < types.size(); ++i) {
            const auto kind = types[i];
            const bool geography = kind == TYPE_GEOGRAPHY;
            const auto type = TypeDescriptor::create_geo_type(
                    kind, GeoTypeDescriptor{geography ? GEO_LOGICAL_TYPE_GEOGRAPHY : GEO_LOGICAL_TYPE_GEOMETRY,
                                            geography ? GEO_EDGE_ALGORITHM_SPHERICAL : GEO_EDGE_ALGORITHM_PLANAR,
                                            geography ? "OGC:CRS84" : "EPSG:3857", geography ? 4326 : 3857});
            tuple.add_slot(TSlotDescriptorBuilder()
                                   .type(type)
                                   .column_name("geo" + std::to_string(i))
                                   .column_pos(i + 2)
                                   .nullable(true)
                                   .build());
        }
        tuple.build(&dtb);
        _desc_tbl = dtb.desc_tbl();
        _data_sink = _build_automatic_partition_data_sink();
        auto& sink = _data_sink.olap_table_sink;
        sink.keys_type = TKeysType::DUP_KEYS;
        auto& columns = sink.schema.indexes[0].columns;
        columns = {"k", "p"};
        for (size_t i = 0; i < types.size(); ++i) {
            columns.push_back("geo" + std::to_string(i));
        }
        if (!automatic) {
            sink.partition.__set_enable_automatic_partition(false);
            sink.partition.partitions = {_created_partition()};
        }

        _geo_state = _build_runtime_state();
        DescriptorTbl* tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(_geo_state.get(), _object_pool.get(), _desc_tbl, &tbl,
                                        config::vector_chunk_size));
        _geo_state->set_desc_tbl(tbl);
        _geo_slots = &tbl->get_tuple_descriptor(0)->slots();
        Status status;
        _geo_sink = std::make_unique<OlapTableSink>(_object_pool.get(),
                                                    projections ? _slot_ref_output_exprs() : std::vector<TExpr>(),
                                                    &status, _geo_state.get());
        ASSERT_OK(status);
        ASSERT_OK(_geo_sink->init(_data_sink, _geo_state.get()));
        ASSERT_OK(_geo_sink->prepare(_geo_state.get()));
        ASSERT_OK(ExprExecutor::open(_geo_sink->_output_expr_ctxs, _geo_state.get()));
        _geo_exprs_open = true;
        auto sender = std::make_unique<CountingGeoSender>();
        _geo_sender = sender.get();
        _geo_sink->_tablet_sink_sender = std::move(sender);
    }

    void close_geo_sink() {
        if (_geo_exprs_open) {
            ExprExecutor::close(_geo_sink->_output_expr_ctxs, _geo_state.get());
            _geo_exprs_open = false;
        }
        _geo_sink.reset();
        _geo_state.reset();
    }

    void TearDown() override { close_geo_sink(); }

    ChunkPtr geo_chunk(const std::vector<std::optional<std::string>>& values, bool nullable = true,
                       bool constant = false, int32_t partition = 1) const {
        auto chunk = std::make_shared<Chunk>();
        auto ids = Int64Column::create();
        auto partitions = Int32Column::create();
        for (size_t row = 0; row < values.size(); ++row) {
            ids->append(static_cast<int64_t>(row));
            partitions->append(partition);
        }
        const auto& slots = *_geo_slots;
        chunk->append_column(std::move(ids), slots[0]->id());
        chunk->append_column(std::move(partitions), slots[1]->id());
        for (size_t i = 2; i < slots.size(); ++i) {
            auto data = ColumnHelper::create_column(slots[i]->type(), nullable);
            data->reserve(constant ? 1 : values.size());
            for (size_t row = 0; row < (constant ? 1 : values.size()); ++row) {
                if (values[row]) {
                    data->append_datum(Datum(Slice(*values[row])));
                } else {
                    data->append_nulls(1);
                }
            }
            ColumnPtr value = std::move(data);
            if (constant) {
                value = ConstColumn::create(std::move(value), values.size());
            }
            chunk->append_column(std::move(value), slots[i]->id());
        }
        return chunk;
    }

    const Column* sent_geo(const Chunk& input, bool projections) const {
        const auto& chunk = projections ? *_geo_sink->_output_chunk : input;
        return chunk.get_column_raw_ptr_by_slot_id((*_geo_slots)[2]->id());
    }

    std::unique_ptr<RuntimeState> _geo_state;
    std::unique_ptr<OlapTableSink> _geo_sink;
    const std::vector<SlotDescriptor*>* _geo_slots = nullptr;
    CountingGeoSender* _geo_sender = nullptr;
    bool _geo_exprs_open = false;
};

TEST_F(OlapTableSinkGeoIngestTest, PreservesWkbAndDescriptor) {
    std::vector<std::optional<std::string>> values;
    for (auto little : {false, true}) {
        for (uint32_t type = 1; type <= 7; ++type) {
            values.emplace_back(geo_input(type, little));
        }
        values.emplace_back(geo_input(2, little, 0)); // LINESTRING EMPTY
    }
    values.emplace_back(std::nullopt);
    for (auto type : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        for (auto projections : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(open_geo_sink({type}, projections));
            auto chunk = geo_chunk(values);
            ASSERT_OK(_geo_sink->send_chunk(_geo_state.get(), chunk.get()));
            const auto* output = sent_geo(*chunk, projections);
            const auto* geo = down_cast<const GeoColumn*>(ColumnHelper::get_data_column(output));
            ASSERT_EQ((*_geo_slots)[2]->type().geo_type.value(), geo->descriptor().type);
            for (size_t row = 0; row < values.size(); ++row) {
                ASSERT_EQ(!values[row], output->is_null(row));
                if (values[row]) {
                    EXPECT_EQ(*values[row], geo->get_wkb(row).to_string());
                }
            }
            for (auto test_values : {std::vector<std::optional<std::string>>(8, values[0]),
                                     std::vector<std::optional<std::string>>(8, std::nullopt)}) {
                // The normal project expands const columns. The no-expr production contract supplies materialized slots.
                auto repeated = geo_chunk(test_values, !test_values[0], projections);
                ASSERT_OK(_geo_sink->send_chunk(_geo_state.get(), repeated.get()));
                EXPECT_EQ(!test_values[0], sent_geo(*repeated, projections)->is_null(7));
            }
        }
    }
}

TEST_F(OlapTableSinkGeoIngestTest, MatchesStructuralInspectorForSelectedRows) {
    std::string little_point = geo_input(1, true);
    std::string bad_order = little_point;
    bad_order[0] = 2;
    std::string bad_type = little_point;
    bad_type[1] = 0;
    std::string over_depth = little_point;
    std::string collection = geo_input(7, true);
    collection.resize(sizeof(uint8_t) + sizeof(uint32_t) * 2);
    for (size_t i = 0; i < GeoWkbLimits{}.max_depth; ++i) {
        over_depth.insert(0, collection);
    }
    std::string over_count = geo_input(2, false, 0);
    over_count.resize(sizeof(uint8_t) + sizeof(uint32_t));
    put_geo_u32(over_count, GeoWkbLimits{}.max_coordinates + 1, false);
    for (auto type : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        for (auto projections : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(open_geo_sink({type}, projections));
            for (const auto& wkb : {little_point, geo_input(1, false), geo_input(7, true), std::string{},
                                    std::string(1, '\0'), little_point.substr(0, little_point.size() - 1), bad_order,
                                    bad_type, little_point + "x", over_depth, over_count}) {
                const bool valid = inspect_geo_wkb(Slice(wkb)).ok();
                auto chunk = geo_chunk({little_point, wkb});
                auto sent_before = _geo_sender->sends;
                const auto status = _geo_sink->send_chunk(_geo_state.get(), chunk.get());
                EXPECT_EQ(valid, status.ok()) << status << ", size=" << wkb.size();
                EXPECT_EQ(sent_before + valid, _geo_sender->sends);
                if (!valid && !status.ok()) {
                    EXPECT_NE(std::string_view::npos, status.message().find("WKB"));
                }
            }
            _geo_sink->_ignore_out_of_partition = true;
            auto unrouted = geo_chunk({std::string(1, '\0')}, false, false, 123);
            ASSERT_OK(_geo_sink->send_chunk(_geo_state.get(), unrouted.get()));
            EXPECT_TRUE(_geo_sink->_validate_select_idx.empty());
        }
    }
}

TEST_F(OlapTableSinkGeoIngestTest, ValidatesSelectedRowsAfterConstantChunk) {
    const auto point = geo_input(1, true);
    const std::string truncated(1, '\0');
    const std::vector<uint16_t> selected{1, 2};
    for (auto type : {TYPE_GEOGRAPHY, TYPE_GEOMETRY}) {
        for (auto projections : {false, true}) {
            SCOPED_TRACE(testing::Message() << "type=" << type << ", projections=" << projections);
            ASSERT_NO_FATAL_FAILURE(open_geo_sink({type}, projections));
            _geo_sink->_ignore_out_of_partition = true;
            const auto send_partial_chunk = [&](const std::string& last) {
                auto chunk = geo_chunk({truncated, std::nullopt, last});
                auto* partitions =
                        down_cast<Int32Column*>(chunk->get_column_raw_ptr_by_slot_id((*_geo_slots)[1]->id()));
                partitions->get_data()[0] = 123; // The other two rows use partition value 1 in [0, 100).
                return _geo_sink->send_chunk(_geo_state.get(), chunk.get());
            };

            ASSERT_OK(send_partial_chunk(point));
            EXPECT_EQ(selected, _geo_sink->_validate_select_idx);
            EXPECT_EQ(1, _geo_sender->sends);
            EXPECT_EQ(2, _geo_sender->rows_sent);

            auto constant = geo_chunk({point, point, point}, false, projections);
            ASSERT_OK(_geo_sink->send_chunk(_geo_state.get(), constant.get()));
            EXPECT_EQ(2, _geo_sender->sends);
            EXPECT_EQ(5, _geo_sender->rows_sent);

            const auto status = send_partial_chunk(truncated);
            EXPECT_TRUE(status.is_invalid_argument()) << status;
            EXPECT_NE(std::string_view::npos, status.message().find("Invalid WKB in GEO column 'geo0'"));
            EXPECT_EQ(selected, _geo_sink->_validate_select_idx);
            EXPECT_EQ(2, _geo_sender->sends);
            EXPECT_EQ(5, _geo_sender->rows_sent);
        }
    }
}

TEST_F(OlapTableSinkGeoIngestTest, ValidatesOnceAfterAutomaticPartitionRetry) {
    for (auto projections : {false, true}) {
        ASSERT_NO_FATAL_FAILURE(open_geo_sink({TYPE_GEOGRAPHY}, projections, true));
        auto chunk = geo_chunk({std::string(1, '\0'), std::string(1, '\0')}, false, projections);
        ASSERT_TRUE(_geo_sink->send_chunk_nonblocking(_geo_state.get(), chunk.get()).is_eagain());
        EXPECT_EQ(0, _geo_sender->sends);
        ASSERT_OK(_geo_sink->_automatic_partition_token->wait());
        _geo_sink->_automatic_partition_status = Status::OK();
        ASSERT_OK(_geo_sink->_vectorized_partition->add_partitions({_created_partition()}));
        const auto status = _geo_sink->send_chunk_nonblocking(_geo_state.get(), chunk.get());
        EXPECT_FALSE(status.ok());
        EXPECT_NE(std::string_view::npos, status.message().find("WKB"));
        EXPECT_EQ(0, _geo_sender->sends);
    }
}

} // namespace starrocks
