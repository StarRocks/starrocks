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

#include "connector/iceberg/iceberg_row_delta_sink.h"

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <memory>
#include <vector>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/status.h"
#include "connector/iceberg/iceberg_connector.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/io/async_flush_stream_poller.h"
#include "gutil/casts.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

// A mock ConnectorSink that records chunks passed to add().
class MockChunkSink : public PartitionedConnectorChunkSink {
public:
    explicit MockChunkSink(RuntimeState* state)
            : PartitionedConnectorChunkSink({}, {}, std::make_unique<NopPartitionChunkWriterFactory>(), state, true) {}

    void callback_on_commit(const CommitResult& result) override {}

    Status init(formats::AsyncFlushStreamPoller* poller, RuntimeProfile* profile,
                SinkMemoryManager* sink_mem_mgr) override {
        return PartitionedConnectorChunkSink::init(poller, profile, sink_mem_mgr);
    }

    Status add(const ChunkPtr& chunk) override {
        received_chunks.push_back(chunk);
        total_rows += chunk->num_rows();
        return Status::OK();
    }

    void rollback() override { ++rollback_count; }

    Status finish() override {
        ++finish_count;
        return Status::OK();
    }

    bool is_finished() override { return finished; }

    // Expose protected _op_mem_mgr so tests can assert provider-time wiring.
    SinkOperatorMemoryManager* get_op_mem_mgr() const { return _op_mem_mgr; }

    std::vector<ChunkPtr> received_chunks;
    int total_rows = 0;
    int rollback_count = 0;
    int finish_count = 0;
    bool finished = false;
};

class IcebergRowDeltaSinkTest : public ::testing::Test {
protected:
    void SetUp() override {
        _pool = std::make_unique<ObjectPool>();
        TQueryOptions query_options;
        TQueryGlobals query_globals;
        TUniqueId fragment_id;
        fragment_id.hi = 0;
        fragment_id.lo = 0;
        _runtime_state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals,
                                                        static_cast<ExecEnv*>(nullptr));
        // Initialize mem trackers for the runtime state
        _runtime_state->init_instance_mem_tracker();

        // Create and set up a basic descriptor table for the runtime state
        // Need to ensure tuple with ID 0 exists since context->tuple_desc_id is set to 0
        TDescriptorTableBuilder desc_tbl_builder;
        // Create a tuple
        TSlotDescriptorBuilder slot_builder;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(slot_builder.type(TYPE_VARCHAR).column_name("file_path").is_materialized(true).build());
        tuple_builder.add_slot(slot_builder.type(TYPE_BIGINT).column_name("pos").is_materialized(true).build());
        tuple_builder.build(&desc_tbl_builder);
        TDescriptorTable t_desc_tbl = desc_tbl_builder.desc_tbl();
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_TRUE(DescriptorTbl::create(_runtime_state.get(), _pool.get(), t_desc_tbl, &desc_tbl,
                                          config::vector_chunk_size)
                            .ok());
        _runtime_state->set_desc_tbl(desc_tbl);

        _mem_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY_POOL, -1, "IcebergRowDeltaSinkTest");
    }

    // Build a chunk with the layout: [_file(VARCHAR), _pos(BIGINT), data_col(VARCHAR), op_code(TINYINT)]
    // Each row gets its own op_code from the provided vector.
    ChunkPtr build_chunk(const std::vector<std::string>& files, const std::vector<int64_t>& positions,
                         const std::vector<std::string>& data_values, const std::vector<int8_t>& op_codes) {
        auto chunk = std::make_shared<Chunk>();

        // _file column (slot 0)
        auto file_col = BinaryColumn::create();
        for (const auto& f : files) {
            file_col->append(f);
        }
        chunk->append_column(file_col, 0);

        // _pos column (slot 1)
        auto pos_col = FixedLengthColumn<int64_t>::create();
        for (auto p : positions) {
            pos_col->append(p);
        }
        chunk->append_column(pos_col, 1);

        // data column (slot 2)
        auto data_col = BinaryColumn::create();
        for (const auto& v : data_values) {
            data_col->append(v);
        }
        chunk->append_column(data_col, 2);

        // op_code column (slot 3)
        auto op_col = FixedLengthColumn<int8_t>::create();
        for (auto op : op_codes) {
            op_col->append(op);
        }
        chunk->append_column(op_col, 3);

        return chunk;
    }

    ChunkPtr build_update_chunk(const std::vector<std::string>& files, const std::vector<int64_t>& positions,
                                const std::vector<std::string>& data_values) {
        auto chunk = std::make_shared<Chunk>();

        auto file_col = BinaryColumn::create();
        for (const auto& f : files) {
            file_col->append(f);
        }
        chunk->append_column(file_col, 0);

        auto pos_col = FixedLengthColumn<int64_t>::create();
        for (auto p : positions) {
            pos_col->append(p);
        }
        chunk->append_column(pos_col, 1);

        auto data_col = BinaryColumn::create();
        for (const auto& v : data_values) {
            data_col->append(v);
        }
        chunk->append_column(data_col, 2);

        return chunk;
    }

    // Create the IcebergRowDeltaSink with mock sub-sinks.
    // Returns the sink and raw pointers to the mock sinks for verification.
    struct SinkWithMocks {
        std::unique_ptr<IcebergRowDeltaSink> sink;
        MockChunkSink* delete_sink;
        MockChunkSink* data_sink;
    };

    SinkWithMocks create_row_delta_sink_with_mocks(int32_t op_code_slot_id = 3) {
        auto delete_sink = std::make_unique<MockChunkSink>(_runtime_state.get());
        auto data_sink = std::make_unique<MockChunkSink>(_runtime_state.get());
        auto* delete_ptr = delete_sink.get();
        auto* data_ptr = data_sink.get();

        auto row_delta_sink = std::make_unique<IcebergRowDeltaSink>(std::move(delete_sink), std::move(data_sink),
                                                                    op_code_slot_id, _runtime_state.get());

        return {std::move(row_delta_sink), delete_ptr, data_ptr};
    }

    std::unique_ptr<ObjectPool> _pool;
    std::shared_ptr<RuntimeState> _runtime_state;
    std::unique_ptr<MemTracker> _mem_tracker;
};

// Test 1: Verify that IcebergRowDeltaSink can be constructed with mock sub-sinks
TEST_F(IcebergRowDeltaSinkTest, create_row_delta_sink) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    ASSERT_NE(sink, nullptr);

    // Verify the sink is of the correct type
    auto* row_delta_sink = dynamic_cast<IcebergRowDeltaSink*>(sink.get());
    ASSERT_NE(row_delta_sink, nullptr);

    // Verify that the connector rejects a wrong context type before constructing a provider.
    IcebergConnector connector;
    auto bad_ctx = std::make_shared<IcebergDeleteSinkContext>();
    auto result = connector.create_sink_provider(ConnectorSinkProviderType::ROW_DELTA, bad_ctx);
    ASSERT_FALSE(result.ok());
    EXPECT_THAT(std::string(result.status().message()), testing::HasSubstr("requires IcebergRowDeltaSinkContext"));
}

// Test 2: Verify op_code routing sends rows to correct sub-sinks
TEST_F(IcebergRowDeltaSinkTest, op_code_routing) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    // Build a chunk with 4 rows, one per op_code: NO_OP(0), DELETE(1), UPDATE(2), INSERT(3)
    auto chunk = build_chunk({"file1.parquet", "file1.parquet", "file2.parquet", ""}, {0, 1, 2, 0},
                             {"val0", "val1", "val2", "val3"}, {0, 1, 2, 3});

    ASSERT_OK(sink->add(chunk));

    // DELETE(1) and UPDATE(2) go to delete sink => 2 rows
    EXPECT_EQ(delete_mock->total_rows, 2);
    // UPDATE(2) and INSERT(3) go to data sink => 2 rows
    EXPECT_EQ(data_mock->total_rows, 2);
    // DELETE, UPDATE and INSERT each count once; NO_OP does not count.
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 3);

    // Verify delete chunk content: rows 1 and 2 (DELETE and UPDATE).
    // filter_chunk_by_rows preserves all columns and slot_ids, so sub-sinks receive
    // the full 4-column chunk (_file, _pos, data, op_code) filtered to matching rows.
    ASSERT_EQ(delete_mock->received_chunks.size(), 1);
    auto& del_chunk = delete_mock->received_chunks[0];
    EXPECT_EQ(del_chunk->num_rows(), 2);
    EXPECT_EQ(del_chunk->num_columns(), 4);

    // Check _file values in delete chunk
    auto* del_file_col = down_cast<const BinaryColumn*>(del_chunk->get_column_by_index(0).get());
    EXPECT_EQ(del_file_col->get_slice(0).to_string(), "file1.parquet");
    EXPECT_EQ(del_file_col->get_slice(1).to_string(), "file2.parquet");

    // Check _pos values in delete chunk
    auto* del_pos_col = down_cast<const FixedLengthColumn<int64_t>*>(del_chunk->get_column_by_index(1).get());
    EXPECT_EQ(del_pos_col->get_data()[0], 1);
    EXPECT_EQ(del_pos_col->get_data()[1], 2);

    // Verify data chunk content: rows 2 and 3 (UPDATE and INSERT).
    // Same structural preservation as the delete sink — all 4 columns retained.
    ASSERT_EQ(data_mock->received_chunks.size(), 1);
    auto& dat_chunk = data_mock->received_chunks[0];
    EXPECT_EQ(dat_chunk->num_rows(), 2);
    EXPECT_EQ(dat_chunk->num_columns(), 4);

    // Check data values at column index 2 (the data column in the original chunk layout)
    auto* dat_col = down_cast<const BinaryColumn*>(dat_chunk->get_column_by_index(2).get());
    EXPECT_EQ(dat_col->get_slice(0).to_string(), "val2");
    EXPECT_EQ(dat_col->get_slice(1).to_string(), "val3");
}

TEST_F(IcebergRowDeltaSinkTest, update_without_routing_column_forwards_to_both_sub_sinks) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks(/*op_code_slot_id=*/-1);

    auto chunk = build_update_chunk({"file1.parquet", "file2.parquet"}, {0, 7}, {"val0", "val1"});

    ASSERT_OK(sink->add(chunk));

    EXPECT_EQ(delete_mock->total_rows, 2);
    EXPECT_EQ(data_mock->total_rows, 2);
    // Each updated row counts once, although it reaches both sub-sinks.
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 2);
    ASSERT_EQ(delete_mock->received_chunks.size(), 1u);
    ASSERT_EQ(data_mock->received_chunks.size(), 1u);
    EXPECT_EQ(delete_mock->received_chunks[0].get(), chunk.get());
    EXPECT_EQ(data_mock->received_chunks[0].get(), chunk.get());
}

<<<<<<< HEAD
=======
// The data column (slot 2) as an identity partition, as the provider sets it when rows are shuffled by data file:
// split_deletes is false for an Iceberg V3 table and true for a V2 one
static void partition_by_data_column(IcebergRowDeltaSink* sink, bool split_deletes = false) {
    std::vector<std::unique_ptr<ColumnEvaluator>> evaluators;
    evaluators.push_back(std::make_unique<ColumnSlotIdEvaluator>(2, TYPE_VARCHAR_DESC));
    ASSERT_OK(ColumnEvaluator::init(evaluators));
    sink->set_data_partitioning(std::move(evaluators), {"identity"}, split_deletes);
}

// Each chunk the sub-sink gets has one partition value in the data column
static void expect_single_partition_chunks(const MockChunkSink* sub_sink_mock) {
    // Column::EQUALS_TRUE has no out-of-class definition, so EXPECT_EQ cannot bind it by reference
    constexpr int kEqualsTrue = Column::EQUALS_TRUE;
    for (const auto& chunk : sub_sink_mock->received_chunks) {
        auto column = chunk->get_column_by_index(2);
        for (size_t i = 1; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(column->equals(i, *column, 0), kEqualsTrue);
        }
    }
}

// The rows a sub-sink got, as "partition:_file:_pos"
static std::multiset<std::string> received_rows(const MockChunkSink* sub_sink_mock) {
    std::multiset<std::string> rows;
    for (const auto& chunk : sub_sink_mock->received_chunks) {
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            rows.insert(fmt::format("{}:{}:{}", chunk->get_column_by_slot_id(2)->get(i).get_slice().to_string(),
                                    chunk->get_column_by_slot_id(0)->get(i).get_slice().to_string(),
                                    chunk->get_column_by_slot_id(1)->get(i).get_int64()));
        }
    }
    return rows;
}

// Iceberg V3: rows come shuffled by data file, so a MERGE chunk mixes partitions. The data rows reach the data
// sub-sink one partition per chunk; the delete rows and the count are unchanged.
TEST_F(IcebergRowDeltaSinkTest, v3_splits_data_rows_by_partition) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();
    partition_by_data_column(sink.get());

    // UPDATE p1, UPDATE p2, INSERT p1, DELETE p3
    auto rows = build_chunk({"f1.parquet", "f1.parquet", "", "f3.parquet"}, {0, 1, 0, 3}, {"p1", "p2", "p1", "p3"},
                            {2, 2, 3, 1});
    // The chunk's column order need not follow the sink tuple: op_code (slot 3) comes last, after a file shuffle
    // column (slot 4) of all DELETEs. The sink finds op_code by slot id; read at its tuple position 3, every row
    // would be a DELETE.
    auto chunk = std::make_shared<Chunk>();
    for (SlotId id : {0, 1, 2}) {
        chunk->append_column(rows->get_column_by_slot_id(id), id);
    }
    const int8_t op_delete = IcebergRowDeltaSink::OP_DELETE;
    auto shuffle_col = FixedLengthColumn<int8_t>::create();
    shuffle_col->append_value_multiple_times(&op_delete, rows->num_rows());
    chunk->append_column(std::move(shuffle_col), 4);
    chunk->append_column(rows->get_column_by_slot_id(3), 3);
    ASSERT_OK(sink->add(chunk));

    ASSERT_EQ(data_mock->received_chunks.size(), 2u);
    EXPECT_EQ(data_mock->total_rows, 3);
    expect_single_partition_chunks(data_mock);
    std::multiset<std::string> partitions;
    for (const auto& data_chunk : data_mock->received_chunks) {
        auto* column = down_cast<const BinaryColumn*>(data_chunk->get_column_by_index(2).get());
        for (size_t i = 0; i < data_chunk->num_rows(); ++i) {
            partitions.insert(column->get_slice(i).to_string());
        }
    }
    EXPECT_EQ(partitions, (std::multiset<std::string>{"p1", "p1", "p2"}));

    ASSERT_EQ(delete_mock->received_chunks.size(), 1u);
    EXPECT_EQ(delete_mock->total_rows, 3);
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 4);
}

// An UPDATE (no op_code) splits the same way, a chunk of one partition goes through unchanged, and a NULL partition
// value is a different partition from the string "null".
TEST_F(IcebergRowDeltaSinkTest, v3_update_splits_data_rows_by_partition) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks(/*op_code_slot_id=*/-1);
    partition_by_data_column(sink.get());

    ASSERT_OK(sink->add(build_update_chunk({"f1.parquet", "f1.parquet", "f2.parquet"}, {0, 1, 2}, {"p1", "p2", "p1"})));
    ASSERT_EQ(data_mock->received_chunks.size(), 2u);
    expect_single_partition_chunks(data_mock);

    auto single = build_update_chunk({"f3.parquet", "f3.parquet"}, {0, 1}, {"p3", "p3"});
    ASSERT_OK(sink->add(single));
    ASSERT_EQ(data_mock->received_chunks.size(), 3u);
    EXPECT_EQ(data_mock->received_chunks[2].get(), single.get());
    // the delete sub-sink always gets the whole chunk
    EXPECT_EQ(delete_mock->received_chunks.size(), 2u);
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 5);

    auto nulls_chunk = build_update_chunk({"f4.parquet", "f4.parquet"}, {0, 1}, {"null", ""});
    auto values = BinaryColumn::create();
    values->append("null");
    values->append("");
    auto nulls = NullColumn::create();
    nulls->append(0);
    nulls->append(1);
    nulls_chunk->update_column(NullableColumn::create(std::move(values), std::move(nulls)), 2);
    ASSERT_OK(sink->add(nulls_chunk));
    ASSERT_EQ(data_mock->received_chunks.size(), 5u);
    EXPECT_EQ(data_mock->received_chunks[3]->num_rows(), 1u);
    EXPECT_EQ(data_mock->received_chunks[4]->num_rows(), 1u);
}

// Iceberg V2 shuffled by data file: the position-delete sub-sink names a chunk's partition from its first row too, so
// both sub-sinks get one partition per chunk. Rows of one partition need not be adjacent.
TEST_F(IcebergRowDeltaSinkTest, v2_splits_delete_and_data_rows_by_partition) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();
    partition_by_data_column(sink.get(), /*split_deletes=*/true);

    // UPDATE p1, UPDATE p1, UPDATE p2, INSERT p1, DELETE p3, NO_OP p2, INSERT p4
    ASSERT_OK(sink->add(build_chunk({"f1", "f1", "f2", "", "f3", "", ""}, {0, 1, 2, 0, 3, 0, 0},
                                    {"p1", "p1", "p2", "p1", "p3", "p2", "p4"}, {2, 2, 2, 3, 1, 0, 3})));

    EXPECT_EQ(delete_mock->received_chunks.size(), 3u);
    expect_single_partition_chunks(delete_mock);
    EXPECT_EQ(received_rows(delete_mock), (std::multiset<std::string>{"p1:f1:0", "p1:f1:1", "p2:f2:2", "p3:f3:3"}));
    EXPECT_EQ(data_mock->received_chunks.size(), 3u);
    expect_single_partition_chunks(data_mock);
    EXPECT_EQ(received_rows(data_mock),
              (std::multiset<std::string>{"p1:f1:0", "p1:f1:1", "p2:f2:2", "p1::0", "p4::0"}));
    // each statement row counts once, the NO_OP one does not count
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 6);
}

// The chunks of a split hold their own rows only: with a partition per few rows, room for all rows in each is a lot more
TEST_F(IcebergRowDeltaSinkTest, split_chunks_take_the_memory_of_their_rows) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks(/*op_code_slot_id=*/-1);
    partition_by_data_column(sink.get(), /*split_deletes=*/true);

    constexpr int kRows = 4096;
    std::vector<std::string> files(kRows, "f1");
    std::vector<int64_t> positions(kRows);
    std::vector<std::string> partitions(kRows);
    for (int i = 0; i < kRows; ++i) {
        positions[i] = i;
        partitions[i] = "p" + std::to_string(i % 1024);
    }
    auto chunk = build_update_chunk(files, positions, partitions);
    ASSERT_OK(sink->add(chunk));

    ASSERT_EQ(data_mock->received_chunks.size(), 1024u);
    EXPECT_EQ(data_mock->total_rows, kRows);
    size_t memory = 0;
    for (const auto& partition_chunk : data_mock->received_chunks) {
        memory += partition_chunk->memory_usage();
    }
    EXPECT_LT(memory, 10 * chunk->memory_usage());
}

// An UPDATE (no op_code) splits the same way, and a chunk of one partition reaches both sub-sinks uncopied
TEST_F(IcebergRowDeltaSinkTest, v2_update_splits_delete_and_data_rows_by_partition) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks(/*op_code_slot_id=*/-1);
    partition_by_data_column(sink.get(), /*split_deletes=*/true);

    ASSERT_OK(sink->add(build_update_chunk({"f1", "f2", "f1"}, {0, 1, 2}, {"p1", "p2", "p1"})));
    const std::multiset<std::string> expected{"p1:f1:0", "p2:f2:1", "p1:f1:2"};
    for (const auto* sub_sink_mock : {delete_mock, data_mock}) {
        EXPECT_EQ(sub_sink_mock->received_chunks.size(), 2u);
        expect_single_partition_chunks(sub_sink_mock);
        EXPECT_EQ(received_rows(sub_sink_mock), expected);
    }

    auto single = build_update_chunk({"f3", "f3"}, {0, 1}, {"p3", "p3"});
    ASSERT_OK(sink->add(single));
    ASSERT_EQ(delete_mock->received_chunks.size(), 3u);
    EXPECT_EQ(delete_mock->received_chunks[2].get(), single.get());
    ASSERT_EQ(data_mock->received_chunks.size(), 3u);
    EXPECT_EQ(data_mock->received_chunks[2].get(), single.get());
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 5);
}

// A constant partition column holds one value, so a row other than 0 cannot be read from it
TEST_F(IcebergRowDeltaSinkTest, splits_by_partition_next_to_a_constant_partition_column) {
    for (bool null_constant : {false, true}) {
        auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks(/*op_code_slot_id=*/-1);
        std::vector<std::unique_ptr<ColumnEvaluator>> evaluators;
        evaluators.push_back(std::make_unique<ColumnSlotIdEvaluator>(2, TYPE_VARCHAR_DESC));
        evaluators.push_back(std::make_unique<ColumnSlotIdEvaluator>(0, TYPE_VARCHAR_DESC));
        ASSERT_OK(ColumnEvaluator::init(evaluators));
        sink->set_data_partitioning(std::move(evaluators), {"identity", "identity"}, /*split_deletes=*/true);

        auto chunk = build_update_chunk({"a", "b", "b", "b"}, {0, 1, 2, 3}, {"p", "p", "p", "p"});
        chunk->update_column(null_constant ? ColumnHelper::create_const_null_column(4)
                                           : ColumnHelper::create_const_column<TYPE_VARCHAR>("p", 4),
                             2);
        ASSERT_OK(sink->add(chunk));
        for (const auto* sub_sink_mock : {delete_mock, data_mock}) {
            ASSERT_EQ(sub_sink_mock->received_chunks.size(), 2u);
            EXPECT_EQ(sub_sink_mock->received_chunks[0]->num_rows(), 1u);
            EXPECT_EQ(sub_sink_mock->received_chunks[1]->num_rows(), 3u);
        }
    }
}

>>>>>>> f6c998e35f7 ([Enhancement][RB-3341] Spread an Iceberg V2 UPDATE or MERGE INTO of few partitions over more sink drivers (#75929))
// Test 3: Verify add() with an empty chunk returns OK without invoking sub-sinks
TEST_F(IcebergRowDeltaSinkTest, add_empty_chunk) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    auto chunk = std::make_shared<Chunk>();
    ASSERT_OK(sink->add(chunk));

    EXPECT_EQ(delete_mock->total_rows, 0);
    EXPECT_EQ(data_mock->total_rows, 0);
    EXPECT_TRUE(delete_mock->received_chunks.empty());
    EXPECT_TRUE(data_mock->received_chunks.empty());
}

// Test 4: Verify all NO_OP rows produce zero rows to both sub-sinks
TEST_F(IcebergRowDeltaSinkTest, all_no_op) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    auto chunk = build_chunk({"file1.parquet", "file2.parquet", "file3.parquet"}, {0, 1, 2}, {"val0", "val1", "val2"},
                             {0, 0, 0});

    ASSERT_OK(sink->add(chunk));

    EXPECT_EQ(delete_mock->total_rows, 0);
    EXPECT_EQ(data_mock->total_rows, 0);
    EXPECT_TRUE(delete_mock->received_chunks.empty());
    EXPECT_TRUE(data_mock->received_chunks.empty());
}

// Test 5: Verify that an unknown op_code returns an error status
TEST_F(IcebergRowDeltaSinkTest, unknown_op_code) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    auto chunk = build_chunk({"file1.parquet"}, {0}, {"val0"}, {99});

    auto status = sink->add(chunk);
    EXPECT_FALSE(status.ok());
    EXPECT_THAT(std::string(status.message()), testing::HasSubstr("Unknown op_code"));
}

// Test 6: Verify rollback() fans out to both sub-sinks so cancelled queries
// do not leak uncommitted position-delete or data files.
TEST_F(IcebergRowDeltaSinkTest, rollback_forwards_to_both_sub_sinks) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    EXPECT_EQ(delete_mock->rollback_count, 0);
    EXPECT_EQ(data_mock->rollback_count, 0);

    sink->rollback();

    EXPECT_EQ(delete_mock->rollback_count, 1);
    EXPECT_EQ(data_mock->rollback_count, 1);
}

// Test 7: Verify init() gives the composite sink and both sub-sinks distinct
// SinkOperatorMemoryManagers.
TEST_F(IcebergRowDeltaSinkTest, init_wires_distinct_outer_and_sub_sink_mem_managers) {
    auto query_pool_tracker =
            std::make_unique<MemTracker>(MemTrackerType::QUERY_POOL, -1, "IcebergRowDeltaSinkTest_pool");
    auto query_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY, -1, "IcebergRowDeltaSinkTest_query");
    SinkMemoryManager mgr(query_pool_tracker.get(), query_tracker.get());

    auto delete_sink = std::make_unique<MockChunkSink>(_runtime_state.get());
    auto data_sink = std::make_unique<MockChunkSink>(_runtime_state.get());
    auto* delete_ptr = delete_sink.get();
    auto* data_ptr = data_sink.get();

    IcebergRowDeltaSink sink(std::move(delete_sink), std::move(data_sink), /*op_code_slot_id=*/3, _runtime_state.get());
    formats::AsyncFlushStreamPoller poller;

    ASSERT_OK(sink.init(&poller, nullptr, &mgr));

    auto* outer_mgr = sink.op_mem_mgr();
    EXPECT_NE(delete_ptr->get_op_mem_mgr(), nullptr);
    EXPECT_NE(data_ptr->get_op_mem_mgr(), nullptr);
    EXPECT_NE(outer_mgr, nullptr);
    EXPECT_NE(delete_ptr->get_op_mem_mgr(), data_ptr->get_op_mem_mgr());
    EXPECT_NE(delete_ptr->get_op_mem_mgr(), outer_mgr);
    EXPECT_NE(data_ptr->get_op_mem_mgr(), outer_mgr);
}

// Test 8: When every row in a chunk routes to the same sub-sink (pure DELETE or
// pure INSERT), add() should forward the original ChunkPtr without copying.
// This covers the `all_to_delete` / `all_to_data` fast path in add().
TEST_F(IcebergRowDeltaSinkTest, add_fast_path_all_delete_skips_copy) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    auto chunk = build_chunk({"file1.parquet", "file1.parquet", "file2.parquet"}, {0, 1, 2}, {"val0", "val1", "val2"},
                             {1, 1, 1}); // all OP_DELETE

    ASSERT_OK(sink->add(chunk));

    ASSERT_EQ(delete_mock->received_chunks.size(), 1u);
    // Zero-copy: the delete sink received the exact same shared_ptr.
    EXPECT_EQ(delete_mock->received_chunks[0].get(), chunk.get());
    EXPECT_TRUE(data_mock->received_chunks.empty());
}

TEST_F(IcebergRowDeltaSinkTest, add_fast_path_all_insert_skips_copy) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    auto chunk = build_chunk({"", "", ""}, {0, 0, 0}, {"val0", "val1", "val2"}, {3, 3, 3}); // all OP_INSERT

    ASSERT_OK(sink->add(chunk));

    ASSERT_EQ(data_mock->received_chunks.size(), 1u);
    EXPECT_EQ(data_mock->received_chunks[0].get(), chunk.get());
    EXPECT_TRUE(delete_mock->received_chunks.empty());
}

// Test 9: finish() forwards to both sub-sinks.
TEST_F(IcebergRowDeltaSinkTest, finish_forwards_to_both_sub_sinks) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    EXPECT_EQ(delete_mock->finish_count, 0);
    EXPECT_EQ(data_mock->finish_count, 0);

    ASSERT_OK(sink->finish());

    EXPECT_EQ(delete_mock->finish_count, 1);
    EXPECT_EQ(data_mock->finish_count, 1);
}

// Test 10: is_finished() is true only when both sub-sinks report finished.
TEST_F(IcebergRowDeltaSinkTest, is_finished_requires_both_sub_sinks) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    EXPECT_FALSE(sink->is_finished());

    delete_mock->finished = true;
    EXPECT_FALSE(sink->is_finished()); // data sub-sink not yet finished

    data_mock->finished = true;
    EXPECT_TRUE(sink->is_finished());
}

// Test 11: callback_on_commit() is a no-op on the composite sink — sub-sinks
// handle their own commit callbacks.
TEST_F(IcebergRowDeltaSinkTest, callback_on_commit_is_noop) {
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();

    CommitResult result;
    sink->callback_on_commit(result); // must not crash; no observable side effect
    SUCCEED();
}

// Test 12: status() surfaces an async error from either sub-sink.
TEST_F(IcebergRowDeltaSinkTest, status_surfaces_sub_sink_error) {
    {
        auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();
        ASSERT_OK(sink->status());
        delete_mock->set_status(Status::IOError("delete writer close failed"));
        auto st = sink->status();
        ASSERT_TRUE(st.is_io_error()) << st;
        ASSERT_THAT(std::string(st.message()), testing::HasSubstr("delete writer close failed"));
    }
    {
        auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks();
        data_mock->set_status(Status::IOError("data writer close failed"));
        auto st = sink->status();
        ASSERT_TRUE(st.is_io_error()) << st;
        ASSERT_THAT(std::string(st.message()), testing::HasSubstr("data writer close failed"));
    }
}

// Test 13: Verify slot_id-based op_code access works with the actual
// Iceberg MERGE INTO column layout from issue #86814.
//
// The actual physical chunk layout from the EXPLAIN plan is:
//   Sink output expressions: [16, 17, 18, 2, 3, 4, 19]
//   Project output columns: [2, 4, 16, 17, 18, 19, 20]
//   Decode transformation: dictionary slot 20 -> decoded string slot 3
//   Final physical chunk: [2, 4, 16, 17, 18, 19, 3]
//
// Therefore:
//   op_code slot ID = 19, physical index = 5
//   decoded kind slot ID = 3, physical index = 6
//
// The bug was that position-based access (get_column_by_index(total_slots-1))
// would return the decoded_kind column at index 6 instead of the op_code
// column, causing "Unknown op_code" errors when dictionary-optimized columns
// are involved.
TEST_F(IcebergRowDeltaSinkTest, op_code_slot_id_with_reordered_columns) {
    // Create sink with op_code_slot_id=19 (matching the actual EXPLAIN plan)
    auto [sink, delete_mock, data_mock] = create_row_delta_sink_with_mocks(/*op_code_slot_id=*/19);

    // Build a 7-column chunk matching the exact physical order from EXPLAIN:
    // [slot2, slot4, slot16, slot17, slot18, slot19=op_code, slot3=decoded_kind]
    // Physical indices: [0,      1,      2,       3,       4,      5,          6]
    auto chunk = std::make_shared<Chunk>();

    // Column 0: slot 2 (projected column, e.g., partition column)
    auto col2 = BinaryColumn::create();
    for (const auto& v : {"p2_0", "p2_1", "p2_2", "p2_3"}) col2->append(v);
    chunk->append_column(col2, 2);

    // Column 1: slot 4 (another projected column)
    auto col4 = FixedLengthColumn<int64_t>::create();
    for (auto p : {100, 200, 300, 400}) col4->append(p);
    chunk->append_column(col4, 4);

    // Column 2: slot 16 (sink output expression 0: _file)
    auto file_col = BinaryColumn::create();
    for (const auto& f : {"file1.parquet", "file1.parquet", "file2.parquet", ""}) file_col->append(f);
    chunk->append_column(file_col, 16);

    // Column 3: slot 17 (sink output expression 1: _pos)
    auto pos_col = FixedLengthColumn<int64_t>::create();
    for (auto p : {0, 1, 2, 0}) pos_col->append(p);
    chunk->append_column(pos_col, 17);

    // Column 4: slot 18 (sink output expression 2: data column)
    auto data_col = BinaryColumn::create();
    for (const auto& v : {"val0", "val1", "val2", "val3"}) data_col->append(v);
    chunk->append_column(data_col, 18);

    // Column 5: slot 19 = op_code (sink output expression 3) - PHYSICALLY AT INDEX 5
    auto op_col = FixedLengthColumn<int8_t>::create();
    // op_codes: NO_OP(0), DELETE(1), UPDATE(2), INSERT(3)
    for (int8_t op : {0, 1, 2, 3}) op_col->append(op);
    chunk->append_column(op_col, 19); // slot_id 19 - this is op_code

    // Column 6: slot 3 (decoded kind from DictDecodeOperator) - PHYSICALLY AT INDEX 6
    auto kind_col = FixedLengthColumn<int8_t>::create();
    // These values are deliberately outside the range of valid op codes.
    for (int8_t k : {10, 11, 12, 13}) kind_col->append(k);
    chunk->append_column(kind_col, 3); // slot_id 3 - decoded kind

    // Verify column count is correct
    EXPECT_EQ(chunk->num_columns(), 7);
    EXPECT_EQ(chunk->num_rows(), 4);

    // Verify all slot_id mappings are correctly maintained
    EXPECT_TRUE(chunk->is_slot_exist(2));  // project col at physical index 0
    EXPECT_TRUE(chunk->is_slot_exist(4));  // project col at physical index 1
    EXPECT_TRUE(chunk->is_slot_exist(16)); // _file at physical index 2
    EXPECT_TRUE(chunk->is_slot_exist(17)); // _pos at physical index 3
    EXPECT_TRUE(chunk->is_slot_exist(18)); // data col at physical index 4
    EXPECT_TRUE(chunk->is_slot_exist(19)); // op_code at physical index 5
    EXPECT_TRUE(chunk->is_slot_exist(3));  // decoded kind at physical index 6

    // Verify get_column_by_slot_id correctly retrieves op_code column
    // This is the critical assertion: with slot_id=19, we must get the op_code column
    // regardless of it being physically at index 5, not at total_slots-1=6
    auto op_code_column = chunk->get_column_by_slot_id(19);
    ASSERT_NE(op_code_column, nullptr);
    auto* op_data = down_cast<const FixedLengthColumn<int8_t>*>(op_code_column.get());
    ASSERT_NE(op_data, nullptr);
    EXPECT_EQ(op_data->get_data()[0], 0); // NO_OP
    EXPECT_EQ(op_data->get_data()[1], 1); // DELETE
    EXPECT_EQ(op_data->get_data()[2], 2); // UPDATE
    EXPECT_EQ(op_data->get_data()[3], 3); // INSERT

    ASSERT_OK(sink->add(chunk));

    // DELETE(1) and UPDATE(2) go to delete sink => 2 rows
    EXPECT_EQ(delete_mock->total_rows, 2);
    // UPDATE(2) and INSERT(3) go to data sink => 2 rows
    EXPECT_EQ(data_mock->total_rows, 2);
    // DELETE, UPDATE and INSERT each count once; NO_OP does not count.
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 3);

    // Verify delete chunk content: rows 1 and 2 (DELETE and UPDATE)
    ASSERT_EQ(delete_mock->received_chunks.size(), 1);
    auto& del_chunk = delete_mock->received_chunks[0];
    EXPECT_EQ(del_chunk->num_rows(), 2);
    EXPECT_EQ(del_chunk->num_columns(), 7); // All 7 columns preserved

    // Verify data chunk content: rows 2 and 3 (UPDATE and INSERT)
    ASSERT_EQ(data_mock->received_chunks.size(), 1);
    auto& dat_chunk = data_mock->received_chunks[0];
    EXPECT_EQ(dat_chunk->num_rows(), 2);
    EXPECT_EQ(dat_chunk->num_columns(), 7); // All 7 columns preserved

    // Verify op_code values are correctly preserved in filtered chunks
    // Using slot_id 19 to access the op_code column (even though it's physically at index 5)
    auto* del_op_col = down_cast<const FixedLengthColumn<int8_t>*>(del_chunk->get_column_by_slot_id(19).get());
    ASSERT_NE(del_op_col, nullptr);
    // op_codes should be 1 (DELETE) and 2 (UPDATE) for the delete chunk
    EXPECT_EQ(del_op_col->get_data()[0], 1);
    EXPECT_EQ(del_op_col->get_data()[1], 2);

    auto* dat_op_col = down_cast<const FixedLengthColumn<int8_t>*>(dat_chunk->get_column_by_slot_id(19).get());
    ASSERT_NE(dat_op_col, nullptr);
    // op_codes should be 2 (UPDATE) and 3 (INSERT) for the data chunk
    EXPECT_EQ(dat_op_col->get_data()[0], 2);
    EXPECT_EQ(dat_op_col->get_data()[1], 3);

    // Verify decoded_kind column is also correctly accessible via slot_id 3
    auto* del_kind_col = down_cast<const FixedLengthColumn<int8_t>*>(del_chunk->get_column_by_slot_id(3).get());
    ASSERT_NE(del_kind_col, nullptr);
    EXPECT_EQ(del_kind_col->get_data()[0], 11);
    EXPECT_EQ(del_kind_col->get_data()[1], 12);

    auto* dat_kind_col = down_cast<const FixedLengthColumn<int8_t>*>(dat_chunk->get_column_by_slot_id(3).get());
    ASSERT_NE(dat_kind_col, nullptr);
    EXPECT_EQ(dat_kind_col->get_data()[0], 12);
    EXPECT_EQ(dat_kind_col->get_data()[1], 13);

    // Verify data column values in data chunk (slot 18, physical index 4)
    auto* dat_col = down_cast<const BinaryColumn*>(dat_chunk->get_column_by_slot_id(18).get());
    ASSERT_NE(dat_col, nullptr);
    EXPECT_EQ(dat_col->get_slice(0).to_string(), "val2");
    EXPECT_EQ(dat_col->get_slice(1).to_string(), "val3");

    // Verify _file values in delete chunk (slot 16, physical index 2)
    auto* del_file_col = down_cast<const BinaryColumn*>(del_chunk->get_column_by_slot_id(16).get());
    ASSERT_NE(del_file_col, nullptr);
    EXPECT_EQ(del_file_col->get_slice(0).to_string(), "file1.parquet");
    EXPECT_EQ(del_file_col->get_slice(1).to_string(), "file2.parquet");
}

} // namespace starrocks::connector
