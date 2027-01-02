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

#include "connector/common/partition_chunk_writer.h"

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <future>
#include <limits>
#include <set>

#include "base/concurrency/await.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/map_column.h"
#include "column/struct_column.h"
#include "common/config_exec_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/system/cpu_info.h"
#include "compute_env/load_spill/load_spill_block_merge_executor.h"
#include "compute_env/spill/dir_manager.h"
#include "connector/common/connector_sink_executor.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/parquet/parquet_test_util/util.h"
#include "formats/utils.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "runtime/chunk_helper.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"

namespace starrocks::connector {
namespace {

using FileCommitResult = formats::FileCommitResult;
using WriterAndStream = formats::WriterAndStream;
using Stream = formats::AsyncFlushOutputStream;
using ::testing::Return;
using ::testing::ByMove;
using ::testing::_;

class PartitionChunkWriterTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        CpuInfo::init();
        config::vector_chunk_size = 4096;
    }

    void SetUp() override {
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(kLocalSpillDir));
        ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(kLocalSpillDir));
        _local_spill_dir_mgr = std::make_unique<spill::DirManager>(std::vector<std::shared_ptr<spill::Dir>>{
                std::make_shared<spill::Dir>(kLocalSpillDir, local_fs, std::numeric_limits<int64_t>::max())});
        _merge_executor = std::make_unique<LoadSpillBlockMergeExecutor>();
        ASSERT_OK(_merge_executor->init());
        _runtime_services.spill_dir_mgr = _local_spill_dir_mgr.get();
        _runtime_services.load_spill_block_merge_executor = _merge_executor.get();
        _query_execution_services.runtime = &_runtime_services;
        _runtime_state = std::make_unique<RuntimeState>();
        _runtime_state->set_query_execution_services(&_query_execution_services);
        _spill_executor = std::make_unique<ConnectorSinkSpillExecutor>();
        ASSERT_OK(_spill_executor->init());
    }

    void TearDown() override {
        _spill_executor.reset();
        _runtime_state.reset();
        _merge_executor.reset();
        _local_spill_dir_mgr.reset();
        (void)FileSystem::Default()->delete_dir_recursive(kLocalSpillDir);
    }

    // Defined below, once the mock writer/helper types it needs are declared
    void test_sorted_spill_with_null(bool is_asc, bool is_null_first, const std::vector<std::string>& expected);
    void test_sorted_chunk_write(const std::vector<SlotId>& input_slots, int failing_spill_write = 0);

    constexpr static const char* const kLocalSpillDir = "./partition_chunk_writer_local_spill";
    ObjectPool _pool;
    RuntimeServices _runtime_services;
    QueryExecutionServices _query_execution_services;
    std::unique_ptr<spill::DirManager> _local_spill_dir_mgr;
    std::unique_ptr<LoadSpillBlockMergeExecutor> _merge_executor;
    std::unique_ptr<RuntimeState> _runtime_state;
    std::unique_ptr<ConnectorSinkSpillExecutor> _spill_executor;
};

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<WriterAndStream>, create, (const std::string&), (const override));
};

class WriterHelper {
public:
    static WriterHelper* instance() {
        static WriterHelper helper;
        return &helper;
    }

    Status write(Chunk* chunk) {
        if (!_tmp_chunk) {
            _tmp_chunk = chunk->clone_empty();
        }
        _tmp_chunk->append(*chunk, 0, chunk->num_rows());
        ;
        return Status::OK();
    }

    int64_t commit() {
        if (!_tmp_chunk) {
            return 0;
        }
        ChunkPtr result_chunk = _tmp_chunk->clone_empty(_tmp_chunk->num_rows());
        result_chunk->append(*_tmp_chunk, 0, _tmp_chunk->num_rows());
        _result_chunks.push_back(result_chunk);
        size_t num_rows = result_chunk->num_rows();
        _tmp_chunk.reset();
        return num_rows;
    }

    void reset() {
        if (_tmp_chunk) {
            _tmp_chunk.reset();
        }
        _result_chunks.clear();
    }

    int64_t written_bytes() { return _tmp_chunk ? _tmp_chunk->bytes_usage() : 0; }

    int64_t written_rows() { return _tmp_chunk != nullptr ? _tmp_chunk->num_rows() : 0; }

    int64_t result_rows() {
        int64_t num_rows = 0;
        for (auto& chunk : _result_chunks) {
            num_rows += chunk->num_rows();
        }
        return num_rows;
    }

    std::vector<ChunkPtr>& result_chunks() { return _result_chunks; }

private:
    WriterHelper() {}

    ChunkPtr _tmp_chunk = nullptr;
    std::vector<ChunkPtr> _result_chunks;
};

class MockWriter : public formats::FileWriter {
public:
    MockWriter() {}
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(int64_t, get_allocated_bytes, (), (override));

    int64_t get_written_bytes() override { return WriterHelper::instance()->written_bytes(); }

    Status write(Chunk* chunk) override { return WriterHelper::instance()->write(chunk); }

    int64_t get_flush_batch_size() override { return _flush_batch_size; }

    void set_flush_batch_size(int64_t flush_batch_size) { _flush_batch_size = flush_batch_size; }

    FileCommitResult close() override {
        size_t num_rows = WriterHelper::instance()->commit();
        FileCommitResult commit_result = {
                .io_status = Status::OK(),
                .format = formats::PARQUET,
                .file_statistics =
                        {
                                .record_count = static_cast<int64_t>(num_rows),
                        },
                .location = "path/to/directory/data.parquet",
        };
        return commit_result;
    }

private:
    int64_t _flush_batch_size = 128L * 1024 * 1024; // 128MB
};

class MockFile : public WritableFile {
public:
    MOCK_METHOD(Status, append, (const Slice& data), (override));
    MOCK_METHOD(Status, appendv, (const Slice* data, size_t cnt), (override));
    MOCK_METHOD(Status, pre_allocate, (uint64_t size), (override));
    MOCK_METHOD(Status, close, (), (override));
    MOCK_METHOD(Status, flush, (FlushMode mode), (override));
    MOCK_METHOD(Status, sync, (), (override));
    MOCK_METHOD(uint64_t, size, (), (const, override));
    MOCK_METHOD(const std::string&, filename, (), (const, override));
};

class MockPoller : public formats::AsyncFlushStreamPoller {
public:
    MOCK_METHOD(void, enqueue, (std::shared_ptr<Stream> stream), (override));
};

TEST_F(PartitionChunkWriterTest, buffer_partition_chunk_writer) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    {
        writer_helper->reset();
        // Create partition writer
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
        EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
            WriterAndStream ws;
            ws.writer = std::make_unique<MockWriter>();
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        });

        auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
                BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
        auto partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
        std::vector<int8_t> partition_field_null_list;
        auto partition_writer = partition_chunk_writer_factory->create("c1", partition_field_null_list);
        bool commited = false;
        auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
        auto poller = MockPoller();
        partition_writer->set_io_poller(&poller);
        partition_writer->set_commit_callback(commit_callback);
        EXPECT_OK(partition_writer->init());

        // Create a chunk
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa"));

        // Write chunk
        auto ret = partition_writer->write(chunk);
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 1);
        EXPECT_EQ(writer_helper->result_rows(), 0);

        // Flush chunk
        ret = partition_writer->flush();
        EXPECT_EQ(ret.ok(), true);
        ret = partition_writer->wait_flush();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(partition_writer->is_finished(), true);
        EXPECT_EQ(partition_writer->get_written_bytes(), 0);
        EXPECT_EQ(partition_writer->get_flushable_bytes(), 0);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 1);
    }
    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, spill_partition_chunk_writer) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Normal write and flush to file
    {
        writer_helper->reset();
        // Create a chunk
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa"));

        // Write chunk
        auto ret = partition_writer->write(chunk);
        EXPECT_EQ(ret.ok(), true);
        EXPECT_GT(partition_writer->get_written_bytes(), 0);
        EXPECT_EQ(partition_writer->get_flushable_bytes(), chunk->bytes_usage());

        // Flush chunk
        ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 1);
    }

    // Write and spill
    {
        // Reset states
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        // Create a chunk
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa"));

        for (size_t i = 0; i < 3; ++i) {
            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            EXPECT_GT(partition_writer->get_flushable_bytes(), 0);
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        // When is_finished() is true, it guarantees both the merge task is done and commited flag is set
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(partition_writer->is_finished(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 3);
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, spill_partition_chunk_writer_reports_spill_error) {
    class CloseFailingWriter final : public MockWriter {
    public:
        FileCommitResult close() override {
            auto result = MockWriter::close();
            result.io_status = Status::IOError("injected writer close error");
            return result;
        }
    };

    TEST_ENABLE_ERROR_POINT("PosixFileSystem::pre_allocate", Status::IOError("injected local spill write error"));
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp disable_error_point([] {
        TEST_DISABLE_ERROR_POINT("PosixFileSystem::pre_allocate");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto writer_helper = WriterHelper::instance();
    writer_helper->reset();
    Status status;
    MockPoller poller;
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    auto* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(kLocalSpillDir, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(_)).WillOnce([](const std::string&) {
        return WriterAndStream{
                .stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr),
                .writer = std::make_unique<CloseFailingWriter>(),
        };
    });
    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1024, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    SpillPartitionChunkWriter writer("c1", {}, ctx);
    writer.set_io_poller(&poller);
    writer.set_commit_callback([](const CommitResult&) {});
    writer.set_error_handler([&](const Status& s) { status.update(s); });
    ASSERT_OK(writer.init());

    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(1));
    ASSERT_OK(writer.write(chunk));
    ASSERT_OK(writer.flush());
    ASSERT_OK(writer.wait_flush());
    ASSERT_TRUE(status.is_io_error()) << status;
    EXPECT_EQ("injected local spill write error", status.message());
    EXPECT_EQ(0, writer_helper->written_rows());
    ASSERT_OK(writer.finish());
    EXPECT_TRUE(writer.is_finished());
    EXPECT_EQ(nullptr, writer.out_stream());
    EXPECT_EQ("injected local spill write error", status.message());
    EXPECT_EQ(0, writer_helper->result_rows());
}

TEST_F(PartitionChunkWriterTest, preserves_spill_error_when_final_merge_fails) {
    class TestSink final : public PartitionedConnectorChunkSink {
    public:
        using PartitionedConnectorChunkSink::PartitionedConnectorChunkSink;
        MOCK_METHOD(void, callback_on_commit, (const CommitResult&), (override));
    };
    class MergeFailingWriter final : public MockWriter {
    public:
        MOCK_METHOD(Status, write, (Chunk*), (override));
    };

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp disable_error_point([] {
        TEST_DISABLE_ERROR_POINT("PosixFileSystem::pre_allocate");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    WriterHelper::instance()->reset();
    MockPoller poller;
    SinkMemoryManager mem_mgr(nullptr, nullptr);
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    auto* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    auto writer_factory = std::make_shared<MockFileWriterFactory>();
    EXPECT_CALL(*writer_factory, init()).WillOnce(Return(Status::OK()));
    EXPECT_CALL(*writer_factory, create(_)).WillOnce([](const std::string&) {
        auto writer = std::make_unique<MergeFailingWriter>();
        EXPECT_CALL(*writer, write(_)).WillOnce(Return(Status::InternalError("injected merge write error")));
        return WriterAndStream{
                .stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr),
                .writer = std::move(writer),
        };
    });
    auto location_provider = std::make_shared<LocationProvider>(kLocalSpillDir, "ffffff", 0, 0, "parquet");
    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{writer_factory, location_provider, 1024, true},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    TestSink sink({}, {}, std::make_unique<SpillPartitionChunkWriterFactory>(ctx), _runtime_state.get(), true);
    EXPECT_CALL(sink, callback_on_commit(_)).Times(1);
    ASSERT_OK(sink.init(&poller, nullptr, &mem_mgr));

    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(1));
    ASSERT_OK(sink.add(chunk));
    ASSERT_EQ(1, sink._writers.size());
    const auto& writer = sink._writers.front();
    ASSERT_OK(writer->flush());
    ASSERT_OK(writer->wait_flush());
    ASSERT_OK(sink.status());

    // The final spill fails, then the merge of the earlier spill fails before we read the status.
    TEST_ENABLE_ERROR_POINT("PosixFileSystem::pre_allocate", Status::IOError("injected local spill write error"));
    ASSERT_OK(sink.add(chunk));
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(Awaitility().timeout(3000000).until([&sink] { return sink.is_finished(); }));
    EXPECT_EQ(nullptr, writer->out_stream());

    auto status = sink.status();
    ASSERT_TRUE(status.is_io_error()) << status;
    EXPECT_EQ("injected local spill write error", status.message());
}

TEST_F(PartitionChunkWriterTest, spill_writer_for_complex_types) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc c1{"c1", TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY)};
    c1.type.children.push_back(TYPE_INT_DESC);

    parquet::Utils::SlotDesc c2{"c2", TypeDescriptor::from_logical_type(LogicalType::TYPE_MAP)};
    c2.type.children.push_back(TYPE_VARCHAR_DESC);
    c2.type.children.push_back(TYPE_INT_DESC);

    parquet::Utils::SlotDesc c3{"c3", TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT)};
    c3.type.children.push_back(TYPE_VARCHAR_DESC);
    c3.type.children.push_back(TYPE_INT_DESC);
    c3.type.field_names.emplace_back("c3_name");
    c3.type.field_names.emplace_back("c3_age");

    // ARRAY<TIME>: TIME has no storage type and is spilled as DOUBLE.
    parquet::Utils::SlotDesc c4{"c4", TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY)};
    c4.type.children.push_back(TypeDescriptor(TYPE_TIME));

    parquet::Utils::SlotDesc slot_descs[] = {c1, c2, c3, c4, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Write and spill
    {
        // Reset states
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        for (size_t i = 0; i < 3; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);

            // Fill ARRAY<INT>
            {
                auto* nullable_column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_index(0));
                auto* col = down_cast<ArrayColumn*>(nullable_column->data_column_raw_ptr());
                auto* elements = col->elements_column_raw_ptr();
                auto* offsets = col->offsets_column_raw_ptr();

                // row 0: [1,2]
                elements->append_datum(Datum(int32_t(1)));
                elements->append_datum(Datum(int32_t(2)));

                // row 1: [3]
                offsets->append(2);
                elements->append_datum(Datum(int32_t(3)));

                // row 2: []
                offsets->append(3);

                // row 3: [4,5,6]
                offsets->append(3);
                elements->append_datum(Datum(int32_t(4)));
                elements->append_datum(Datum(int32_t(5)));
                elements->append_datum(Datum(int32_t(6)));
                offsets->append(elements->size());
                nullable_column->resize(4);
            }

            // Fill MAP<VARCHAR, INT>
            {
                auto* nullable_column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_index(1));
                auto* col = down_cast<MapColumn*>(nullable_column->data_column_raw_ptr());
                auto* keys = col->keys_column_raw_ptr();
                auto* values = col->values_column_raw_ptr();
                auto* offsets = col->offsets_column_raw_ptr();

                // row 0: {"k1":1,"k2":2}
                keys->append_datum(Datum(Slice("k1")));
                values->append_datum(Datum(int32_t(1)));
                keys->append_datum(Datum(Slice("k2")));
                values->append_datum(Datum(int32_t(2)));

                // row 1: {"k3":3}
                offsets->append(2);
                keys->append_datum(Datum(Slice("k3")));
                values->append_datum(Datum(int32_t(3)));

                // row 2: {}
                offsets->append(3);

                // row 3: {"k4":4}
                offsets->append(3);
                keys->append_datum(Datum(Slice("k4")));
                values->append_datum(Datum(int32_t(4)));
                offsets->append(keys->size());
                nullable_column->resize(4);
            }

            // Fill STRUCT\<c1:VARCHAR,c2:INT\>
            {
                auto* nullable_column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_index(2));
                auto* col = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());

                auto* f0 = col->field_column_raw_ptr(0);
                auto* f1 = col->field_column_raw_ptr(1);

                f0->append_datum(Datum(Slice("s1")));
                f1->append_datum(Datum(int32_t(10)));
                f0->append_datum(Datum(Slice("s2")));
                f1->append_datum(Datum(int32_t(20)));
                f0->append_datum(Datum(Slice("s3")));
                f1->append_datum(Datum(int32_t(30)));
                f0->append_datum(Datum(Slice("s4")));
                f1->append_datum(Datum(int32_t(40)));
                nullable_column->resize(4);
            }

            // Fill ARRAY<TIME>: [1.5,2.5], [], [3.5], []
            {
                auto* times_col = chunk->get_column_raw_ptr_by_index(3);
                times_col->append_datum(Datum(DatumArray{Datum(1.5), Datum(2.5)}));
                times_col->append_datum(Datum(DatumArray{}));
                times_col->append_datum(Datum(DatumArray{Datum(3.5)}));
                times_col->append_datum(Datum(DatumArray{}));
            }

            auto st = partition_writer->write(chunk);
            EXPECT_TRUE(st.ok());
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            st = partition_writer->flush();
            EXPECT_TRUE(st.ok());
            st = partition_writer->wait_flush();
            EXPECT_TRUE(st.ok());
            Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([partition_writer]() {
                return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
            });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_TRUE(status.ok());
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(partition_writer->is_finished(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        // Each chunk has 4 rows, 3 chunks in total
        EXPECT_EQ(writer_helper->result_rows(), 12);

        // The TIME values come back unchanged.
        std::multiset<double> times;
        for (const auto& result : writer_helper->result_chunks()) {
            for (size_t i = 0; i < result->num_rows(); ++i) {
                Datum time_array = result->get_column_by_index(3)->get(i); // get_array() refers into this Datum
                for (const Datum& t : time_array.get_array()) {
                    times.insert(t.get_double());
                }
            }
        }
        EXPECT_EQ(std::multiset<double>({1.5, 1.5, 1.5, 2.5, 2.5, 2.5, 3.5, 3.5, 3.5}), times);
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_column_asc) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Normal write and flush to file
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);
        }

        // Flush chunks directly
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_GT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    // Write and spill multiple chunks
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_GT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_column_desc) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(false, false);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Normal write and flush to file
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);
        }

        // Flush chunks directly
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_LT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    // Write and spill multiple chunks
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_LT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_multiple_columns) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {"c2", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0, 1};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    sort_ordering->sort_descs.descs.emplace_back(false, false);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Write and spill multiple chunks
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("222" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("111" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("222" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("111" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("222" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("111" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 18);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto c1 = result_chunk->get_column_by_index(0);
        auto c2 = result_chunk->get_column_by_index(1);
        std::string c1_last_row;
        std::string c2_last_row;
        for (size_t i = 0; i < c1->size(); ++i) {
            std::string c1_cur_row = c1->get(i).get_slice().to_string();
            std::string c2_cur_row = c2->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << c1_cur_row << ", " << c2_cur_row;
            if (!c1_last_row.empty()) {
                EXPECT_GE(c1_cur_row, c1_last_row);
            }
            if (!c2_last_row.empty() && c1_cur_row == c1_last_row) {
                EXPECT_LE(c2_cur_row, c2_last_row);
            }
            c1_last_row = c1_cur_row;
            c2_last_row = c2_cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_column_with_schema_chunk) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    Fields fields;
    for (auto& slot : tuple_desc->slots()) {
        TypeDescriptor type_desc = slot->type();
        TypeInfoPtr type_info = get_type_info(type_desc.type, type_desc.precision, type_desc.scale);
        auto field = std::make_shared<Field>(slot->id(), slot->col_name(), type_info, slot->is_nullable());
        fields.push_back(field);
    }
    auto schema = std::make_shared<Schema>(std::move(fields), KeysType::DUP_KEYS, std::vector<uint32_t>(), nullptr);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    const size_t max_file_size = 1073741823; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Write and spill multiple chunks
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = ChunkFactory::new_chunk(*schema, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_GT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

// Test connector sink profile metrics
TEST_F(PartitionChunkWriterTest, test_connector_sink_profile_metrics) {
    auto fs_base_path = "./ut_dir_connector_sink_profile";
    std::filesystem::create_directories(fs_base_path);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    // Create partition writer with profile
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    // Create sink profile
    auto profile = _pool.add(new RuntimeProfile("TestProfile"));
    auto sink_profile = _pool.add(new ConnectorSinkProfile());
    sink_profile->runtime_profile = profile;

    // Initialize profile counters
    sink_profile->partition_writer_counter = ADD_COUNTER(profile, "PartitionWriters", TUnit::UNIT);
    sink_profile->write_file_counter = ADD_COUNTER(profile, "WriteFiles", TUnit::UNIT);
    sink_profile->write_file_record_counter = ADD_COUNTER(profile, "WriteFileRecords", TUnit::UNIT);
    sink_profile->write_file_bytes = ADD_COUNTER(profile, "WriteFileBytes", TUnit::BYTES);
    sink_profile->write_file_timer = ADD_TIMER(profile, "WriteFileTime");
    sink_profile->commit_file_timer = ADD_TIMER(profile, "CommitFileTime");
    sink_profile->sort_timer = ADD_TIMER(profile, "SortTime");
    sink_profile->spill_chunk_timer = ADD_TIMER(profile, "SpillChunkTime");
    sink_profile->merge_blocks_timer = ADD_TIMER(profile, "MergeBlocksTime");
    sink_profile->spilling_bytes_usage_peak = ADD_PEAK_COUNTER(profile, "SpillingBytesUsagePeak", TUnit::BYTES);

    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    partition_writer->set_sink_profile(sink_profile);
    EXPECT_OK(partition_writer->init());

    // Write and verify profile metrics
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        // Write some chunks
        for (size_t i = 0; i < 3; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + std::to_string(i)));

            auto ret = partition_writer->write(chunk);
            EXPECT_OK(ret);
        }

        // Flush to trigger file operations
        auto ret = partition_writer->flush();
        EXPECT_OK(ret);
        ret = partition_writer->wait_flush();
        EXPECT_OK(ret);

        // Wait for async operations to complete
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([partition_writer]() {
            return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
        });

        ret = partition_writer->finish();
        EXPECT_OK(ret);

        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([&]() {
            return partition_writer->is_finished();
        });

        // Verify profile metrics are recorded
        EXPECT_GE(sink_profile->write_file_timer->value(), 0) << "WriteFileTime should be non-negative";
        EXPECT_GE(sink_profile->commit_file_timer->value(), 0) << "CommitFileTime should be non-negative";

        // Sorting metrics should be zero
        EXPECT_EQ(sink_profile->sort_timer->value(), 0) << "SortTime should be positive when sorting is enabled";

        // Spill operations should have been tracked
        EXPECT_GE(sink_profile->spill_chunk_timer->value(), 0) << "SpillChunkTime should be non-negative";
        EXPECT_GE(sink_profile->merge_blocks_timer->value(), 0) << "MergeBlocksTime should be non-negative";

        // Spilling memory peak should be tracked
        EXPECT_GE(sink_profile->spilling_bytes_usage_peak->value(), 0)
                << "SpillingBytesUsagePeak should be non-negative";
    }

    std::filesystem::remove_all(fs_base_path);
}

// Test buffer partition writer with profile metrics
TEST_F(PartitionChunkWriterTest, test_buffer_partition_writer_profile_metrics) {
    auto fs_base_path = "./ut_dir_buffer_writer_profile";
    std::filesystem::create_directories(fs_base_path);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    // Create sink profile
    auto profile = _pool.add(new RuntimeProfile("TestProfile"));
    auto sink_profile = _pool.add(new ConnectorSinkProfile());
    sink_profile->runtime_profile = profile;
    sink_profile->write_file_timer = ADD_TIMER(profile, "WriteFileTime");
    sink_profile->commit_file_timer = ADD_TIMER(profile, "CommitFileTime");

    auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
            BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
    auto partition_chunk_writer_factory =
            std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<BufferPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    partition_writer->set_sink_profile(sink_profile);
    EXPECT_OK(partition_writer->init());

    // Write chunks and verify metrics
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        // Write some chunks
        for (size_t i = 0; i < 2; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("data" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("data" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("data" + std::to_string(i)));

            auto ret = partition_writer->write(chunk);
            EXPECT_OK(ret);
        }

        auto ret = partition_writer->finish();
        EXPECT_OK(ret);

        // Wait for is_finished() to ensure all async operations are complete
        // For BufferPartitionChunkWriter, is_finished() always returns true, but we use it for consistency
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([&]() {
            return partition_writer->is_finished();
        });

        // Verify profile metrics are recorded
        EXPECT_GT(sink_profile->write_file_timer->value(), 0) << "WriteFileTime should be positive";
        EXPECT_GT(sink_profile->commit_file_timer->value(), 0) << "CommitFileTime should be positive";
    }

    std::filesystem::remove_all(fs_base_path);
}

// An Iceberg sort order may sort a column descending (IcebergTable.java fills TSortOrder.is_ascs from the
// table's sort fields), and the sorted write spills one sorted run per block and merges them back with a heap
// merge iterator. The run sort and the merge must agree on which end the NULLs go to, otherwise the merged
// file is not sorted at all.
void PartitionChunkWriterTest::test_sorted_spill_with_null(bool is_asc, bool is_null_first,
                                                           const std::vector<std::string>& expected) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    // c2 is TIME (no storage type, sorted and spilled as DOUBLE), derived from c1 so each row's TIME can be checked.
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {"c2", TypeDescriptor(TYPE_TIME)}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    auto time_of = [](const std::string& c1) { return (c1[0] == 'c' ? 3600 : 0) + (c1.back() - '0') + 0.25; };

    auto writer_helper = WriterHelper::instance();
    writer_helper->reset();
    bool commited = false;
    Status status;

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(is_asc, is_null_first);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    ASSERT_OK(partition_chunk_writer_factory->init());
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // One spilled block per chunk, each holding both NULL and non-NULL rows
    for (size_t i = 0; i < 3; ++i) {
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
        std::string suffix = std::to_string(3 - i);
        auto* column = chunk->get_column_raw_ptr_by_index(0);
        column->append_datum(Slice("ccc" + suffix));
        column->append_nulls(1);
        column->append_datum(Slice("aaa" + suffix));
        auto* time_column = chunk->get_column_raw_ptr_by_index(1);
        time_column->append_datum(Datum(time_of("ccc" + suffix)));
        time_column->append_nulls(1);
        time_column->append_datum(Datum(time_of("aaa" + suffix)));

        EXPECT_OK(partition_writer->write(chunk));
        EXPECT_OK(partition_writer->flush());
        EXPECT_OK(partition_writer->wait_flush());
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([partition_writer]() {
            return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
        });
        EXPECT_OK(status);
    }

    // Merge the spilled blocks
    EXPECT_OK(partition_writer->finish());
    Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([&]() { return partition_writer->is_finished(); });
    EXPECT_EQ(commited, true);
    EXPECT_OK(status);
    ASSERT_EQ(writer_helper->result_chunks().size(), 1);

    auto result_chunk = writer_helper->result_chunks()[0];
    auto column = result_chunk->get_column_by_index(0);
    std::vector<std::string> actual;
    for (size_t i = 0; i < column->size(); ++i) {
        auto datum = column->get(i);
        actual.emplace_back(datum.is_null() ? "NULL" : datum.get_slice().to_string());
        auto time = result_chunk->get_column_by_index(1)->get(i);
        ASSERT_EQ(datum.is_null(), time.is_null()) << "row " << i;
        if (!time.is_null()) {
            EXPECT_EQ(time_of(actual.back()), time.get_double()) << "row " << i;
        }
    }
    EXPECT_EQ(expected, actual);
}

TEST_F(PartitionChunkWriterTest, sorted_spill_desc_null_last) {
    test_sorted_spill_with_null(false, false, {"ccc3", "ccc2", "ccc1", "aaa3", "aaa2", "aaa1", "NULL", "NULL", "NULL"});
}

TEST_F(PartitionChunkWriterTest, sorted_spill_desc_null_first) {
    test_sorted_spill_with_null(false, true, {"NULL", "NULL", "NULL", "ccc3", "ccc2", "ccc1", "aaa3", "aaa2", "aaa1"});
}

TEST_F(PartitionChunkWriterTest, sorted_spill_asc_null_first) {
    test_sorted_spill_with_null(true, true, {"NULL", "NULL", "NULL", "aaa1", "aaa2", "aaa3", "ccc1", "ccc2", "ccc3"});
}

// Reads the columns to write by slot id, as the Parquet writer does.
class SlotReadingWriter : public MockWriter {
public:
    SlotReadingWriter(std::vector<SlotId> slots, std::vector<std::string>* rows)
            : _slots(std::move(slots)), _rows(rows) {}

    Status write(Chunk* chunk) override {
        for (SlotId slot : _slots) {
            if (!chunk->is_slot_exist(slot)) {
                return Status::InternalError(fmt::format("slot_id {} not found (known slots: {}, num_columns: {})",
                                                         slot, chunk->get_slot_id_to_index_map().size(),
                                                         chunk->num_columns()));
            }
        }
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            std::string row;
            for (SlotId slot : _slots) {
                row += chunk->get_column_by_slot_id(slot)->get(i).get_slice().to_string() + ";";
            }
            _rows->push_back(std::move(row));
        }
        return Status::OK();
    }

private:
    std::vector<SlotId> _slots;
    std::vector<std::string>* _rows;
};

// Check direct writes at the file-size limit and failed spills with the same input slot layout.
// The spill writes one row at a time and fails starting at the 1-based failing_spill_write when set.
void PartitionChunkWriterTest::test_sorted_chunk_write(const std::vector<SlotId>& input_slots,
                                                       int failing_spill_write) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });
    // Split the 3 rows into 2 chunks.
    DeferOp restore_config(
            [chunk_size = config::vector_chunk_size, spill_bytes = config::load_spill_max_chunk_bytes]() {
                config::vector_chunk_size = chunk_size;
                config::load_spill_max_chunk_bytes = spill_bytes;
            });
    config::vector_chunk_size = 2;
    config::load_spill_max_chunk_bytes = 1;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {"c2", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    const bool has_slot2 = std::find(input_slots.begin(), input_slots.end(), 2) != input_slots.end();
    const std::vector<SlotId> written_slots = {1, has_slot2 ? 2 : 1};
    auto evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>();
    for (SlotId slot : written_slots) {
        evaluators->push_back(std::make_unique<ColumnSlotIdEvaluator>(slot, TYPE_VARCHAR_DESC));
    }

    WriterHelper::instance()->reset();
    std::vector<std::string> rows;
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    EXPECT_CALL(*mock_writer_factory, create(_)).WillRepeatedly([&](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<SlotReadingWriter>(written_slots, &rows);
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, true);
    const int64_t max_file_size = failing_spill_write > 0 ? 1073741824 : 1;
    SpillPartitionChunkWriterFactory factory(std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             evaluators,
                                             sort_ordering}));
    ASSERT_OK(factory.init());
    auto writer = factory.create("c1", std::vector<int8_t>());
    Status status;
    auto poller = MockPoller();
    writer->set_io_poller(&poller);
    writer->set_commit_callback([](const CommitResult&) {});
    writer->set_error_handler([&status](const Status& s) { status.update(s); });
    ASSERT_OK(writer->init());

    auto chunk = std::make_shared<Chunk>();
    for (SlotId slot : input_slots) {
        auto column = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        for (const char* key : {"c", "a", "b"}) {
            column->append_datum(Slice(key + std::to_string(slot)));
        }
        chunk->append_column(std::move(column), slot);
    }

    std::atomic<int> spill_writes = 0;
    if (failing_spill_write > 0) {
        SyncPoint::GetInstance()->EnableProcessing();
        // A full local disk, and then the remote block that replaces the local one fails too.
        SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::appendv", [&](void* arg) {
            if (++spill_writes >= failing_spill_write) {
                *static_cast<Status*>(arg) = Status::CapacityLimitExceed("injected appendv error");
            }
        });
    }
    DeferOp disable_error([&]() {
        if (failing_spill_write > 0) {
            SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::appendv");
            SyncPoint::GetInstance()->DisableProcessing();
        }
    });
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->flush());
    ASSERT_OK(writer->wait_flush());
    ASSERT_OK(writer->finish());
    ASSERT_TRUE(Awaitility().timeout(3 * 1000 * 1000).interval(1000).until([&]() { return writer->is_finished(); }));
    EXPECT_EQ(nullptr, writer->out_stream());
    if (failing_spill_write > 0) {
        ASSERT_TRUE(status.is_capacity_limit_exceeded()) << status;
        EXPECT_EQ("injected appendv error", status.message());
        EXPECT_EQ(failing_spill_write + 1, spill_writes.load());
        EXPECT_TRUE(rows.empty());
        return;
    }
    ASSERT_OK(status);
    EXPECT_EQ(0, spill_writes.load());
    const std::vector<std::string> expected = has_slot2 ? std::vector<std::string>{"a1;a2;", "b1;b2;", "c1;c2;"}
                                                        : std::vector<std::string>{"a1;a1;", "b1;b1;", "c1;c1;"};
    EXPECT_EQ(expected, rows);
}

// A row delta sink's input also has _file, _pos and op_code, which are not written.
TEST_F(PartitionChunkWriterTest, sorted_direct_write_more_slots_than_columns) {
    test_sorted_chunk_write({10, 11, 1, 2, 12});
}

TEST_F(PartitionChunkWriterTest, sorted_spill_error_with_more_slots_than_columns) {
    test_sorted_chunk_write({10, 11, 1, 2, 12}, 1);
}

TEST_F(PartitionChunkWriterTest, sorted_partial_spill_error_does_not_write_rows) {
    test_sorted_chunk_write({10, 11, 1, 2, 12}, 2);
}

// Two table columns can be fed by one input column.
TEST_F(PartitionChunkWriterTest, sorted_direct_write_fewer_slots_than_columns) {
    test_sorted_chunk_write({1});
}

TEST_F(PartitionChunkWriterTest, sorted_direct_write_same_slots_as_columns) {
    test_sorted_chunk_write({1, 2});
}

// VARIANT has no storage type: a sorted write fails at partition writer init and an unsorted one never spills,
// instead of crashing.
TEST_F(PartitionChunkWriterTest, variant_column_is_not_sorted_or_spilled) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });
    auto writer_helper = WriterHelper::instance();
    auto make_factory = [&](TupleDescriptor* tuple_desc, std::shared_ptr<SortOrdering> sort_ordering) {
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        EXPECT_CALL(*mock_writer_factory, create(_)).WillRepeatedly([](const std::string&) {
            WriterAndStream ws;
            ws.writer = std::make_unique<MockWriter>();
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        });
        auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
        return std::make_shared<SpillPartitionChunkWriterFactory>(std::make_shared<SpillPartitionChunkWriterContext>(
                SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1073741824, false},
                                                 nullptr,
                                                 _runtime_state.get(),
                                                 _spill_executor.get(),
                                                 tuple_desc,
                                                 nullptr,
                                                 std::move(sort_ordering)}));
    };
    auto sort_by_c1 = std::make_shared<SortOrdering>();
    sort_by_c1->sort_key_idxes = {0};
    sort_by_c1->sort_descs.descs.emplace_back(true, false);

    // c2 is ARRAY<VARIANT>: a nested VARIANT is found too.
    parquet::Utils::SlotDesc c2{"c2", TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY)};
    c2.type.children.push_back(TypeDescriptor(TYPE_VARIANT));
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, c2, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    // Sorted: the sink inits fine, so a statement that writes no rows succeeds; a partition's writer fails at init.
    {
        auto factory = make_factory(tuple_desc, sort_by_c1);
        ASSERT_OK(factory->init());
        Status st = factory->create("c1", std::vector<int8_t>())->init();
        ASSERT_TRUE(st.is_not_supported()) << st;
        EXPECT_NE(std::string::npos, st.message().find("c2"));
    }
    // Unsorted: every flush commits the file instead of switching to spilling.
    {
        writer_helper->reset();
        Status status;
        auto poller = MockPoller();
        auto factory = make_factory(tuple_desc, nullptr);
        ASSERT_OK(factory->init());
        auto writer = factory->create("c1", std::vector<int8_t>());
        writer->set_io_poller(&poller);
        writer->set_commit_callback([](const CommitResult&) {});
        writer->set_error_handler([&status](const Status& s) { status = s; });
        ASSERT_OK(writer->init());
        for (int32_t i = 0; i < 3; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
            chunk->get_column_raw_ptr_by_index(1)->append_nulls(1);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->flush());
        }
        ASSERT_OK(writer->finish());
        ASSERT_OK(status);
        EXPECT_EQ(3, writer_helper->result_rows());
        EXPECT_EQ(writer_helper->result_chunks().size(), 3);
    }
}

} // namespace
} // namespace starrocks::connector
