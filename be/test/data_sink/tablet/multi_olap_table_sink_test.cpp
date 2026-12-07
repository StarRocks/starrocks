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

#include "data_sink/tablet/multi_olap_table_sink.h"

#include <fstream>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/config_exec_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/load_path/base_load_path_mgr.h"
#include "data_sink/tablet/tablet_sink_sender.h"
#include "exec/exec_env.h"
#include "exprs/expr_executor.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage_primitive/tablet_info.h"

using ::testing::_;
using ::testing::Return;
using ::testing::AtLeast;
using ::testing::DoAll;
using ::testing::SetArgPointee;

namespace starrocks {

class MockOlapTableSink : public OlapTableSink {
public:
    MockOlapTableSink(ObjectPool* pool, const std::vector<TExpr>& texprs, Status* status, RuntimeState* state)
            : OlapTableSink(pool, texprs, status, state) {}

    MOCK_METHOD(Status, init, (const TDataSink& sink, RuntimeState* state), (override));
    MOCK_METHOD(Status, prepare, (RuntimeState * state), (override));
    MOCK_METHOD(Status, open, (RuntimeState * state), (override));
    MOCK_METHOD(Status, send_chunk_nonblocking, (RuntimeState * state, Chunk* chunk), (override));
    MOCK_METHOD(Status, close, (RuntimeState * state, const Status& close_status), (override));
    // Add other methods as needed for your tests
};

class MultiOlapTableSinkTest : public ::testing::Test {
protected:
    std::unique_ptr<MultiOlapTableSink> multi_sink;
    ObjectPool pool;
    std::vector<TExpr> texprs;
    TDataSink t_data_sink;
    RuntimeState state;

    void SetUp() override {
        multi_sink = std::make_unique<MultiOlapTableSink>(&pool, texprs);
        // Configure t_data_sink and state as necessary
    }

    void TearDown() override { multi_sink.reset(); }

    void addMockSinks(int num_sinks) {
        for (int i = 0; i < num_sinks; ++i) {
            auto mock_sink = std::make_unique<MockOlapTableSink>(&pool, texprs, nullptr, &state);
            multi_sink->add_olap_table_sink(std::move(mock_sink));
        }
    }
};

TEST_F(MultiOlapTableSinkTest, SendChunkFailure) {
    addMockSinks(1);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())),
                send_chunk_nonblocking(_, _))
            .WillOnce(Return(Status::InternalError("Send failed")));

    Chunk chunk;
    EXPECT_FALSE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

TEST_F(MultiOlapTableSinkTest, PreparationSuccess) {
    addMockSinks(2); // Assuming multiple sinks could be tested for preparation
    for (int i = 0; i < 2; ++i) {
        EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(i).get())), prepare(_))
                .WillOnce(Return(Status::OK()));
    }

    EXPECT_TRUE(multi_sink->prepare(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, OpenSuccess) {
    addMockSinks(1);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), open(_))
            .WillOnce(Return(Status::OK()));

    EXPECT_TRUE(multi_sink->open(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, CloseSuccess) {
    addMockSinks(1);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), close(_, _))
            .WillOnce(Return(Status::OK()));

    EXPECT_TRUE(multi_sink->close(&state, Status::OK()).ok());
}

TEST_F(MultiOlapTableSinkTest, MultipleSinksSendChunk) {
    addMockSinks(2); // Testing with two sinks
    Chunk chunk;
    for (int i = 0; i < 2; ++i) {
        EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(i).get())),
                    send_chunk_nonblocking(_, &chunk))
                .WillOnce(Return(Status::OK()));
    }

    EXPECT_TRUE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

TEST_F(MultiOlapTableSinkTest, PreparationPartialFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), prepare(_))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())), prepare(_))
            .WillOnce(Return(Status::RuntimeError("Preparation failed")));

    EXPECT_FALSE(multi_sink->prepare(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, OpenPartialFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), open(_))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())), open(_))
            .WillOnce(Return(Status::IOError("Open failed")));

    EXPECT_FALSE(multi_sink->open(&state).ok());
}

TEST_F(MultiOlapTableSinkTest, SendChunkPartialFailure) {
    addMockSinks(2);
    Chunk chunk;
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())),
                send_chunk_nonblocking(_, &chunk))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())),
                send_chunk_nonblocking(_, &chunk))
            .WillOnce(Return(Status::InternalError("Send chunk failed")));

    EXPECT_FALSE(multi_sink->send_chunk_nonblocking(&state, &chunk).ok());
}

TEST_F(MultiOlapTableSinkTest, ClosePartialFailure) {
    addMockSinks(2);
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())), close(_, _))
            .WillOnce(Return(Status::OK()));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())), close(_, _))
            .WillOnce(Return(Status::Cancelled("Close cancelled")));

    EXPECT_FALSE(multi_sink->close(&state, Status::OK()).ok());
}

// Only the first sink creates partitions, and it returns EAgain before the others see the chunk; the operator sends
// the chunk again once the partitions exist.
TEST_F(MultiOlapTableSinkTest, SendChunkEAgainFromFirstSink) {
    addMockSinks(2);
    Chunk chunk;
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(0).get())),
                send_chunk_nonblocking(_, &chunk))
            .WillOnce(Return(Status::EAgain("")));
    EXPECT_CALL(*(static_cast<MockOlapTableSink*>(multi_sink->get_olap_table_sink(1).get())),
                send_chunk_nonblocking(_, _))
            .Times(0);

    EXPECT_TRUE(multi_sink->send_chunk_nonblocking(&state, &chunk).is_eagain());
}

// The double write of an online optimize: FE plans two OlapTableSinks with one output tuple and schema, the first for
// the partition of the table and the second for its temp partition, ignoring the rows of other partitions. Each sink
// sends through a sender that records the rows it is given instead of sending them.
class MultiOlapTableSinkDoubleWriteTest : public ::testing::Test {
protected:
    static constexpr int64_t kDbId = 1;
    static constexpr int64_t kTableId = 2;
    static constexpr int64_t kTxnId = 3;
    static constexpr int64_t kPartitionId = 10;
    static constexpr int64_t kTempPartitionId = 20;
    // The partition automatic partition creates in MultiOlapTableSinkDoubleWriteResendTest.
    static constexpr int64_t kNewPartitionId = 11;

    // Output slot index of each column; p only when _partitioned().
    enum { kK = 0, kV, kS, kP };

    class RecordingSender : public TabletSinkSender {
    public:
        RecordingSender()
                : TabletSinkSender(PUniqueId(), kTxnId, IndexIdToTabletBEMap(), nullptr, {}, {}, {}, false,
                                   TWriteQuorumType::MAJORITY, 1) {}

        Status send_chunk(const OlapTableSchemaParam* /*schema*/, const std::vector<OlapTablePartition*>& partitions,
                          const std::vector<uint32_t>& record_hashes, const std::vector<uint16_t>& validate_select_idx,
                          std::unordered_map<int64_t, std::set<int64_t>>& /*index_id_partition_id*/,
                          Chunk* chunk) override {
            chunks.push_back(chunk);
            chunk_rows.push_back(chunk->num_rows());
            for (uint16_t row : validate_select_idx) {
                rows.push_back(chunk->debug_row(row));
                row_partition_ids.push_back(partitions[row]->id);
                partition_ids.insert(partitions[row]->id);
                row_hashes.push_back(record_hashes[row]);
            }
            return Status::OK();
        }

        // The chunks the sink sent, their sizes (a copy is gone once the send returns), the rows of them it sent, and
        // the partition of each row and the hash that picks its tablet.
        std::vector<Chunk*> chunks;
        std::vector<size_t> chunk_rows;
        std::vector<std::string> rows;
        std::vector<int64_t> row_partition_ids;
        std::set<int64_t> partition_ids;
        std::vector<uint32_t> row_hashes;
    };

    // Whether the table is range partitioned on p: the source partition takes p in [0, 100) and the source sink creates
    // the other partitions by automatic partition. The temp partition mirrors the source one.
    virtual bool _partitioned() const { return false; }

    // Whether s is CHAR(3) and the table is distributed by s, instead of s VARCHAR(3) and the table distributed by k.
    virtual bool _char_distribution() const { return false; }

    void SetUp() override {
        _desc_tbl = _build_descriptor_table();
        TQueryOptions query_options;
        query_options.query_type = TQueryType::LOAD;
        TUniqueId fragment_id;
        TQueryGlobals query_globals;
        ExecEnv* exec_env = ExecEnv::GetInstance();
        _state = std::make_unique<RuntimeState>(fragment_id, query_options, query_globals,
                                                &exec_env->query_execution_services(), exec_env);
        _state->set_fragment_dict_state(_state->obj_pool()->add(new FragmentDictState()));
        TUniqueId id;
        _state->init_mem_trackers(id);
        _state->set_db("test_db");
        _state->set_load_label("test_label");
        _state->set_txn_id(kTxnId);
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_OK(DescriptorTbl::create(_state.get(), &_pool, _desc_tbl, &desc_tbl, config::vector_chunk_size));
        _state->set_desc_tbl(desc_tbl);
        _slots = desc_tbl->get_tuple_descriptor(0)->slots();
    }

    void TearDown() override { _close(); }

    // k BIGINT NOT NULL (the key), v INT NOT NULL, s VARCHAR(3) NULL (CHAR(3) when _char_distribution()), and
    // p INT NOT NULL when partitioned.
    TDescriptorTable _build_descriptor_table() const {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k").column_pos(0).nullable(false).build());
        tuple_builder.add_slot(
                TSlotDescriptorBuilder().type(TYPE_INT).column_name("v").column_pos(1).nullable(false).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(_char_distribution() ? TYPE_CHAR : TYPE_VARCHAR)
                                       .length(3)
                                       .column_name("s")
                                       .column_pos(2)
                                       .nullable(true)
                                       .build());
        if (_partitioned()) {
            tuple_builder.add_slot(
                    TSlotDescriptorBuilder().type(TYPE_INT).column_name("p").column_pos(3).nullable(false).build());
        }
        tuple_builder.build(&dtb);
        return dtb.desc_tbl();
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

    // An inner sink of one partition with one tablet: sink 0 writes the partition of the table, sink 1 its temp
    // partition and ignores the rows of other partitions, as OlapTableSink.complete() plans them.
    TDataSink _build_olap_table_sink(int64_t sink_id, int64_t partition_id, int64_t tablet_id) const {
        TOlapTableSink table_sink;
        table_sink.load_id.hi = 0;
        table_sink.load_id.lo = 0;
        table_sink.db_id = kDbId;
        table_sink.db_name = "test";
        table_sink.table_id = kTableId;
        table_sink.__set_table_name("test");
        table_sink.txn_id = kTxnId;
        table_sink.num_replicas = 1;
        table_sink.keys_type = TKeysType::PRIMARY_KEYS;
        table_sink.tuple_id = _desc_tbl.tupleDescriptors[0].id;
        if (sink_id > 0) {
            table_sink.__set_ignore_out_of_partition(true);
        }

        TOlapTableSchemaParam& schema = table_sink.schema;
        schema.db_id = kDbId;
        schema.table_id = kTableId;
        schema.version = 0;
        schema.tuple_desc = _desc_tbl.tupleDescriptors[0];
        schema.slot_descs = _desc_tbl.slotDescriptors;
        schema.indexes.resize(1);
        schema.indexes[0].id = 0;
        schema.indexes[0].columns = {"k", "v", "s"};
        if (_partitioned()) {
            schema.indexes[0].columns.emplace_back("p");
        }

        TOlapTablePartitionParam& partition = table_sink.partition;
        partition.db_id = kDbId;
        partition.table_id = kTableId;
        partition.version = 0;
        partition.__set_distributed_columns({_char_distribution() ? "s" : "k"});
        partition.partitions.resize(1);
        partition.partitions[0].id = partition_id;
        partition.partitions[0].indexes.resize(1);
        partition.partitions[0].indexes[0].index_id = 0;
        partition.partitions[0].indexes[0].tablet_ids.push_back(tablet_id);
        if (_partitioned()) {
            partition.__set_partition_columns({"p"});
            partition.partitions[0].__set_start_keys({_int_literal(0)});
            partition.partitions[0].__set_end_keys({_int_literal(100)});
            // FE disables automatic partition in the sinks of the temp partitions.
            partition.__set_enable_automatic_partition(sink_id == 0);
        }

        TOlapTableLocationParam& location = table_sink.location;
        location.db_id = kDbId;
        location.table_id = kTableId;
        location.version = 0;
        location.tablets.resize(1);
        location.tablets[0].tablet_id = tablet_id;
        location.tablets[0].node_ids.push_back(0);

        TNodesInfo& nodes_info = table_sink.nodes_info;
        nodes_info.version = 0;
        nodes_info.nodes.resize(1);
        nodes_info.nodes[0].id = 0;
        nodes_info.nodes[0].option = 0;
        nodes_info.nodes[0].host = "127.0.0.1";
        nodes_info.nodes[0].async_internal_port = 8060;

        TDataSink data_sink;
        data_sink.__set_type(TDataSinkType::OLAP_TABLE_SINK);
        data_sink.__set_sink_id(sink_id);
        data_sink.__set_olap_table_sink(table_sink);
        return data_sink;
    }

    // The output exprs of an INSERT plan: slot refs to the columns of the chunk the sink is given. Each sink then
    // validates copies of the columns in a chunk of its own, and the given chunk keeps its NULLs.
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

    // Plans the multi sink with the output exprs of an INSERT plan, or with none, as a load plan.
    void _create_sink(bool with_output_exprs) {
        _texprs = with_output_exprs ? _slot_ref_output_exprs() : std::vector<TExpr>();
        _sink = std::make_unique<MultiOlapTableSink>(&_pool, _texprs);
        TDataSink t_sink;
        t_sink.__set_type(TDataSinkType::MULTI_OLAP_TABLE_SINK);
        t_sink.__set_multi_olap_table_sinks(
                {_build_olap_table_sink(0, kPartitionId, 100), _build_olap_table_sink(1, kTempPartitionId, 200)});
        ASSERT_OK(_sink->init(t_sink, _state.get()));
        ASSERT_OK(_sink->prepare(_state.get()));
        for (int i = 0; i < 2; ++i) {
            auto& sink = _sink->get_olap_table_sink(i);
            // OlapTableSink::try_open opens the output exprs, but it also opens the node channels.
            ASSERT_OK(ExprExecutor::open(sink->_output_expr_ctxs, _state.get()));
            auto sender = std::make_unique<RecordingSender>();
            _senders[i] = sender.get();
            sink->_tablet_sink_sender = std::move(sender);
        }
    }

    // A chunk the sink is given, every column nullable as the scanner of a load makes them. A NULL key or v is
    // std::nullopt; p is the partition column, when partitioned.
    ChunkPtr _build_chunk(const std::vector<std::optional<int64_t>>& k, const std::vector<std::optional<int32_t>>& v,
                          const std::vector<std::optional<std::string>>& s, const std::vector<int32_t>& p = {}) const {
        auto chunk = std::make_shared<Chunk>();
        auto k_column = ColumnHelper::create_column(_slots[kK]->type(), true);
        for (const auto& value : k) {
            if (value.has_value()) {
                k_column->append_datum(Datum(*value));
            } else {
                k_column->append_nulls(1);
            }
        }
        chunk->append_column(std::move(k_column), _slots[kK]->id());
        auto v_column = ColumnHelper::create_column(_slots[kV]->type(), true);
        for (const auto& value : v) {
            if (value.has_value()) {
                v_column->append_datum(Datum(*value));
            } else {
                v_column->append_nulls(1);
            }
        }
        chunk->append_column(std::move(v_column), _slots[kV]->id());
        auto s_column = ColumnHelper::create_column(_slots[kS]->type(), true);
        for (const auto& value : s) {
            if (value.has_value()) {
                s_column->append_datum(Datum(Slice(*value)));
            } else {
                s_column->append_nulls(1);
            }
        }
        chunk->append_column(std::move(s_column), _slots[kS]->id());
        if (_partitioned()) {
            auto p_column = ColumnHelper::create_column(_slots[kP]->type(), true);
            for (int32_t value : p) {
                p_column->append_datum(Datum(value));
            }
            chunk->append_column(std::move(p_column), _slots[kP]->id());
        }
        return chunk;
    }

    //   row 0: (1, 10, "a")
    //   row 1: (NULL, 20, "b")  a NULL key
    //   row 2: (3, NULL, "c")   a NULL in NOT NULL v
    //   row 3: (4, 40, "long")  a string too long for VARCHAR(3)
    //   row 4: (5, 50, NULL)
    ChunkPtr _build_chunk_with_failed_rows() const {
        return _build_chunk({1, std::nullopt, 3, 4, 5}, {10, 20, std::nullopt, 40, 50},
                            {"a", "b", "c", "long", std::nullopt});
    }

    // Closes the sink and the runtime state, which flushes the error log, and returns the log.
    std::string _close() {
        if (_sink == nullptr) {
            return "";
        }
        for (int i = 0; i < 2; ++i) {
            ExprExecutor::close(_sink->get_olap_table_sink(i)->_output_expr_ctxs, _state.get());
        }
        std::string path = _state->get_error_log_file_path();
        ExecEnv* exec_env = _state->exec_env();
        _sink.reset();
        _state.reset();
        if (path.empty()) {
            return "";
        }
        std::ifstream file(exec_env->load_path_mgr()->get_load_error_absolute_path(path));
        std::stringstream buffer;
        buffer << file.rdbuf();
        return buffer.str();
    }

    static size_t _count(const std::string& text, const std::string& word) {
        size_t count = 0;
        for (size_t pos = text.find(word); pos != std::string::npos; pos = text.find(word, pos + 1)) {
            ++count;
        }
        return count;
    }

    // The first sink filters the NULL key, the NULL in v and the long string. The temp partition must get the rows the
    // first sink sent, not the ones under those NULLs, (0, 20, "b") and (3, 0, "c"), and each error is logged once.
    void _test_double_write(bool with_output_exprs, bool nonblocking) {
        bool old_enable_check_string_lengths = config::enable_check_string_lengths;
        config::enable_check_string_lengths = true;
        DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

        ASSERT_NO_FATAL_FAILURE(_create_sink(with_output_exprs));
        ChunkPtr chunk = _build_chunk_with_failed_rows();
        if (nonblocking) {
            ASSERT_OK(_sink->send_chunk_nonblocking(_state.get(), chunk.get()));
        } else {
            ASSERT_OK(_sink->send_chunk(_state.get(), chunk.get()));
        }
        // Without output exprs the first sink unwrapped the NOT NULL columns of the given chunk, NULLs and all.
        EXPECT_EQ(with_output_exprs, chunk->get_column_by_slot_id(_slots[kK]->id())->is_nullable());
        EXPECT_EQ(3, _state->num_rows_load_filtered());

        const std::vector<std::string> sent{"[1, 10, 'a']", "[5, 50, NULL]"};
        EXPECT_EQ(sent, _senders[0]->rows);
        EXPECT_EQ(std::set<int64_t>{kPartitionId}, _senders[0]->partition_ids);
        EXPECT_EQ(sent, _senders[1]->rows);
        EXPECT_EQ(std::set<int64_t>{kTempPartitionId}, _senders[1]->partition_ids);

        std::string error_log = _close();
        EXPECT_EQ(1, _count(error_log, "is too long")) << error_log;
    }

    ObjectPool _pool;
    TDescriptorTable _desc_tbl;
    std::unique_ptr<RuntimeState> _state;
    std::vector<SlotDescriptor*> _slots;
    // Referenced by the sink.
    std::vector<TExpr> _texprs;
    std::unique_ptr<MultiOlapTableSink> _sink;
    RecordingSender* _senders[2] = {nullptr, nullptr};
};

// A load plan has no output exprs, so the first sink validates the given chunk in place (OlapTableSinkOperator).
TEST_F(MultiOlapTableSinkDoubleWriteTest, load_double_writes_the_rows_the_first_sink_sent) {
    _test_double_write(false, true);
}

// The same through the blocking send of the fragment executor (classic Stream Load).
TEST_F(MultiOlapTableSinkDoubleWriteTest, blocking_load_double_writes_the_rows_the_first_sink_sent) {
    _test_double_write(false, false);
}

// An INSERT plan has output exprs: each sink validates a copy of the chunk.
TEST_F(MultiOlapTableSinkDoubleWriteTest, insert_double_writes_the_rows_the_first_sink_sent) {
    _test_double_write(true, true);
}

// The first sink sent every row: unwrapping the NOT NULL columns lost nothing, so the chunk goes on as it is.
TEST_F(MultiOlapTableSinkDoubleWriteTest, chunk_without_failed_rows_is_not_copied) {
    ASSERT_NO_FATAL_FAILURE(_create_sink(false));
    ChunkPtr chunk = _build_chunk({1, 2}, {10, 20}, {"a", std::nullopt});
    ASSERT_OK(_sink->send_chunk_nonblocking(_state.get(), chunk.get()));

    const std::vector<std::string> sent{"[1, 10, 'a']", "[2, 20, NULL]"};
    EXPECT_EQ(sent, _senders[0]->rows);
    EXPECT_EQ(sent, _senders[1]->rows);
    EXPECT_EQ(std::vector<Chunk*>{chunk.get()}, _senders[1]->chunks);
}

// The first sink sent no row: the temp partition gets none either.
TEST_F(MultiOlapTableSinkDoubleWriteTest, chunk_whose_rows_all_failed_is_not_double_written) {
    ASSERT_NO_FATAL_FAILURE(_create_sink(false));
    ChunkPtr chunk = _build_chunk({std::nullopt, 2}, {10, std::nullopt}, {"a", "b"});
    ASSERT_OK(_sink->send_chunk_nonblocking(_state.get(), chunk.get()));

    EXPECT_EQ(2, _state->num_rows_load_filtered());
    EXPECT_TRUE(_senders[0]->rows.empty());
    EXPECT_TRUE(_senders[1]->chunks.empty());
}

class MultiOlapTableSinkDoubleWriteCharTest : public MultiOlapTableSinkDoubleWriteTest {
protected:
    bool _char_distribution() const override { return true; }
};

// Each sink pads the CHAR values with zeros after it routed the rows, as the tablets need them padded. The
// temp-partition sink must route the rows by the values the source sink routed them by: the rewrite of the partition
// routes the values it reads back, from which storage strips the padding, so routed by the padded values a key would
// land in another tablet of the temp partition than its rewritten row. The temp-partition sink gets the chunk itself
// first, then a copy of the rows the source sink sent.
TEST_F(MultiOlapTableSinkDoubleWriteCharTest, temp_partition_routes_by_unpadded_char_values) {
    using namespace std::string_literals;
    ASSERT_NO_FATAL_FAILURE(_create_sink(false));
    ChunkPtr chunk = _build_chunk({1, 2}, {10, 20}, {"a", "abc"});
    ASSERT_OK(_sink->send_chunk_nonblocking(_state.get(), chunk.get()));
    // The source sink padded a copy and handed on the chunk as it routed it; the temp-partition sink, the last one,
    // padded the chunk itself.
    ASSERT_EQ(1u, _senders[0]->chunks.size());
    EXPECT_NE(chunk.get(), _senders[0]->chunks[0]);
    EXPECT_EQ(std::vector<Chunk*>{chunk.get()}, _senders[1]->chunks);
    //   row 1: (4, NULL, "c")  a NULL in NOT NULL v
    ChunkPtr chunk_with_failed_row = _build_chunk({3, 4, 5}, {30, std::nullopt, 50}, {"b", "c", std::nullopt});
    ASSERT_OK(_sink->send_chunk_nonblocking(_state.get(), chunk_with_failed_row.get()));

    const std::vector<std::string> sent{"[1, 10, 'a\0\0']"s, "[2, 20, 'abc']", "[3, 30, 'b\0\0']"s, "[5, 50, NULL]"};
    EXPECT_EQ(sent, _senders[0]->rows);
    EXPECT_EQ(sent, _senders[1]->rows);
    EXPECT_EQ(_senders[0]->row_hashes, _senders[1]->row_hashes);
    EXPECT_EQ((std::vector<size_t>{2, 2}), _senders[1]->chunk_rows);
}

class MultiOlapTableSinkDoubleWriteResendTest : public MultiOlapTableSinkDoubleWriteTest {
protected:
    bool _partitioned() const override { return true; }
};

// A row of a partition the table lacks makes the source sink request the partition and return EAgain, and
// OlapTableSinkOperator sends the same chunk again once the partition exists. The temp partition must get exactly the
// rows the source sink sent to its source partition, on that second send too, though the first one already validated
// the chunk in place. Which rows the source sink sends then is up to OlapTableSink; the long string fails it on both
// sends, so the temp-partition sink gets a copy of fewer rows than the chunk holds.
TEST_F(MultiOlapTableSinkDoubleWriteResendTest, resend_double_writes_the_rows_the_first_sink_sent) {
    bool old_enable_check_string_lengths = config::enable_check_string_lengths;
    config::enable_check_string_lengths = true;
    DeferOp defer([&]() { config::enable_check_string_lengths = old_enable_check_string_lengths; });

    ASSERT_NO_FATAL_FAILURE(_create_sink(false));
    //   row 0: (1, 10, "a", 1)
    //   row 1: (NULL, 20, "b", 1)  a NULL key
    //   row 2: (3, NULL, "c", 1)   a NULL in NOT NULL v
    //   row 3: (4, 40, "d", 200)   p = 200: no partition yet
    //   row 4: (5, 50, NULL, 1)
    //   row 5: (6, 60, "long", 1)  a string too long for VARCHAR(3)
    ChunkPtr chunk = _build_chunk({1, std::nullopt, 3, 4, 5, 6}, {10, 20, std::nullopt, 40, 50, 60},
                                  {"a", "b", "c", "d", std::nullopt, "long"}, {1, 1, 1, 200, 1, 1});
    ASSERT_TRUE(_sink->send_chunk_nonblocking(_state.get(), chunk.get()).is_eagain());
    EXPECT_TRUE(_senders[0]->chunks.empty());
    EXPECT_TRUE(_senders[1]->chunks.empty());

    // Without a FE the request fails at once. Give the source sink the partition FE would have created instead:
    // [100, 300) on p, in the tablet of the source partition.
    auto& source = _sink->get_olap_table_sink(0);
    source->_automatic_partition_token->wait();
    source->_automatic_partition_status = Status::OK();
    TOlapTablePartition created;
    created.id = kNewPartitionId;
    created.indexes.resize(1);
    created.indexes[0].index_id = 0;
    created.indexes[0].tablet_ids.push_back(100);
    created.__set_start_keys({_int_literal(100)});
    created.__set_end_keys({_int_literal(300)});
    ASSERT_OK(source->_vectorized_partition->add_partitions({created}));

    ASSERT_OK(_sink->send_chunk_nonblocking(_state.get(), chunk.get()));
    EXPECT_EQ((std::set<int64_t>{kPartitionId, kNewPartitionId}), _senders[0]->partition_ids);
    std::vector<std::string> source_partition_rows;
    for (size_t i = 0; i < _senders[0]->rows.size(); ++i) {
        if (_senders[0]->row_partition_ids[i] == kPartitionId) {
            source_partition_rows.push_back(_senders[0]->rows[i]);
        }
    }
    ASSERT_FALSE(source_partition_rows.empty());
    EXPECT_EQ(source_partition_rows, _senders[1]->rows);
    EXPECT_EQ(std::set<int64_t>{kTempPartitionId}, _senders[1]->partition_ids);
    // The temp-partition sink was given only the rows the source sink sent, never the long string.
    EXPECT_LT(_senders[0]->rows.size(), chunk->num_rows());
    EXPECT_EQ(std::vector<size_t>{_senders[0]->rows.size()}, _senders[1]->chunk_rows);
}

} // namespace starrocks
