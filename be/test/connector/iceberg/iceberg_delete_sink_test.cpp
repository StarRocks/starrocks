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

#include "connector/iceberg/iceberg_delete_sink.h"

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <parquet/file_reader.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <latch>
#include <map>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

#include "base/failpoint/fail_point.h"
#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_connector_sink_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/runtime_profile.h"
#include "common/status.h"
#include "common/thread/priority_thread_pool.hpp"
#include "common/util/thrift_util.h"
#include "connector/common/connector_sink_executor.h"
#include "connector/common/partition_chunk_writer_memory_manager.h"
#include "connector/iceberg/iceberg_row_delta_sink.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/column_evaluator.h"
#include "formats/iceberg/iceberg_delete_builder.h"
#include "formats/io/async_flush_stream_poller.h"
#include "fs/fs.h"
#include "fs/fs_memory.h"
#include "fs/fs_registry.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"
#include "testutil/column_test_helper.h"
#include "types/datum.h"
#include "types/type_descriptor.h"

namespace starrocks::connector {

// Connector sinks ask for direct writes, which a local file system only takes in aligned blocks. Write through the page
// cache instead, so that the tests can produce real files.
class BufferedLocalFileSystem final : public MemoryFileSystem {
public:
    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const WritableFileOptions& opts,
                                                              const std::string& path) override {
        auto buffered_opts = opts;
        buffered_opts.direct_write = false;
        return FileSystem::Default()->new_writable_file(buffered_opts, path);
    }

    Status delete_file(const std::string& path) override { return FileSystem::Default()->delete_file(path); }
};

class IcebergDeleteSinkTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        static fs::FileSystemProviderRegistry registry;
        static const Status registered = registry.register_provider({
                .id = "buffered_local",
                .match_unique = [](std::string_view, const FSOptions&) { return true; },
                .create_unique = [](std::string_view, const FSOptions&) -> StatusOr<std::unique_ptr<FileSystem>> {
                    return std::make_unique<BufferedLocalFileSystem>();
                },
        });
        ASSERT_OK(registered);
        _default_registry = &fs::default_file_system_provider_registry();
        fs::install_default_file_system_provider_registry(registry.freeze());
    }

    static void TearDownTestSuite() { fs::install_default_file_system_provider_registry(*_default_registry); }

    void SetUp() override {
        _pool = std::make_unique<ObjectPool>();
        TQueryOptions query_options;
        TQueryGlobals query_globals;
        TUniqueId fragment_id;
        fragment_id.hi = 0;
        fragment_id.lo = 0;
        _runtime_state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals,
                                                        static_cast<ExecEnv*>(nullptr));
        ASSERT_OK(_write_executor.init());
        _runtime_services.connector_sink_spill_executor = &_write_executor;
        _query_execution_services.runtime = &_runtime_services;
        _runtime_state->set_query_execution_services(&_query_execution_services);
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

        _mem_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY_POOL, -1, "IcebergDeleteSinkTest");
        _test_path = std::filesystem::temp_directory_path() / fmt::format("iceberg_delete_sink_test_{}", getpid());
        std::filesystem::remove_all(_test_path);
        std::filesystem::create_directories(_test_path);
    }

    void TearDown() override { std::filesystem::remove_all(_test_path); }

    std::shared_ptr<IcebergDeleteSinkContext> create_delete_sink_context() {
        auto context = std::make_shared<IcebergDeleteSinkContext>();
        context->path = _test_path.string() + "/";
        context->tuple_desc_id = 0;
        context->runtime_state = _runtime_state.get();
        context->executor = &_io_executor;
        context->compression_type = TCompressionType::SNAPPY;
        context->max_file_size = 128 * 1024 * 1024;

        // Set up output expressions to match the tuple descriptor (2 slots: file_path and pos)
        TExpr file_expr;
        TExpr pos_expr;
        context->output_exprs = {file_expr, pos_expr};

        context->column_evaluators.push_back(create_mock_column_evaluator());
        context->column_evaluators.push_back(std::make_unique<ColumnSlotIdEvaluator>(1, TYPE_BIGINT_DESC));

        // Set up column slot map for _file and _pos columns
        TExprNode file_node;
        file_node.node_type = TExprNodeType::SLOT_REF;
        file_node.__set_slot_ref(TSlotRef());
        file_node.slot_ref.slot_id = 0;
        context->column_slot_map["_file"] = file_node;

        TExprNode pos_node;
        pos_node.node_type = TExprNodeType::SLOT_REF;
        pos_node.__set_slot_ref(TSlotRef());
        pos_node.slot_ref.slot_id = 1;
        context->column_slot_map["_pos"] = pos_node;

        return context;
    }

    std::unique_ptr<ColumnEvaluator> create_mock_column_evaluator() {
        // Mock column evaluator for testing - using ColumnSlotIdEvaluator which is designed for UT
        TypeDescriptor type_desc = TYPE_VARCHAR_DESC; // Use a proper VARCHAR type descriptor for testing
        return std::make_unique<ColumnSlotIdEvaluator>(0, type_desc);
    }

    // Creates and initializes a sink the way ConnectorSinkOperator does.
    std::unique_ptr<ConnectorSink> create_sink(const std::shared_ptr<IcebergDeleteSinkContext>& context) {
        auto sink = IcebergDeleteSinkProvider(context).create_sink(0);
        EXPECT_OK(sink.status());
        EXPECT_OK(sink.value()->init(&_poller, &_profile, &_sink_mem_mgr));
        return std::move(sink).value();
    }

    using DeleteRow = std::pair<std::string, int64_t>;

    static ChunkPtr make_chunk(const std::vector<DeleteRow>& rows) {
        auto file_col = BinaryColumn::create();
        auto pos_col = Int64Column::create();
        for (const auto& [file_path, pos] : rows) {
            file_col->append(Slice(file_path));
            pos_col->append(pos);
        }
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(std::move(file_col), 0);
        chunk->append_column(std::move(pos_col), 1);
        return chunk;
    }

    // Polls the sink the way ConnectorSinkOperator::is_finished() does, and returns the error it would cancel the
    // query with. A sink that never finishes would hang the statement, so that is a timeout here.
    Status wait_finished(ConnectorSink* sink) {
        Status result;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (std::chrono::steady_clock::now() < deadline) {
            auto [status, io_finished] = _poller.poll();
            if (status.ok()) {
                status = sink->status();
            }
            result.update(status);
            if (io_finished && sink->is_finished()) {
                return result;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return Status::TimedOut("the sink did not finish");
    }

    std::map<std::string, std::vector<TIcebergDataFile>> committed_files_by_source() const {
        std::map<std::string, std::vector<TIcebergDataFile>> files;
        for (const auto& info : _runtime_state->sink_commit_infos()) {
            files[info.iceberg_data_file.referenced_data_file].push_back(info.iceberg_data_file);
        }
        for (auto& [_, source_files] : files) {
            std::sort(source_files.begin(), source_files.end(),
                      [](const auto& a, const auto& b) { return a.path < b.path; });
        }
        return files;
    }

    static std::vector<DeleteRow> read_delete_file(const TIcebergDataFile& delete_file) {
        std::vector<DeleteRow> rows;
        auto file = FileSystem::Default()->new_random_access_file(delete_file.path);
        EXPECT_OK(file.status());
        EXPECT_OK(formats::IcebergPositionDeleteReader::read_rows(
                file.value().get(), delete_file.path, delete_file.file_size_in_bytes, delete_file.format, 4096, "UTC",
                FormatScannerOptions{}, nullptr, nullptr,
                [&](const Slice& file_path, int64_t pos) { rows.emplace_back(file_path.to_string(), pos); }));
        return rows;
    }

    size_t num_files_on_disk() const {
        size_t num_files = 0;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(_test_path)) {
            num_files += entry.is_regular_file();
        }
        return num_files;
    }

    int64_t counter_value(const std::string& name) {
        auto* counter = _profile.get_counter(name);
        return counter == nullptr ? -1 : counter->value();
    }

    static inline const fs::FrozenFileSystemProviderRegistry* _default_registry = nullptr;

    static constexpr int32_t kFilePathFieldId = INT32_MAX - 101;
    static constexpr int32_t kPosFieldId = INT32_MAX - 102;

    // Destroyed last: a sink waits for its tasks, which use everything below.
    PriorityThreadPool _io_executor{"delete_sink_io", 2, 1024};
    ConnectorSinkSpillExecutor _write_executor;
    formats::AsyncFlushStreamPoller _poller;
    SinkMemoryManager _sink_mem_mgr{nullptr, nullptr};
    RuntimeProfile _profile{"IcebergDeleteSinkTest"};
    std::unique_ptr<ObjectPool> _pool;
    RuntimeServices _runtime_services;
    QueryExecutionServices _query_execution_services;
    std::shared_ptr<RuntimeState> _runtime_state;
    std::unique_ptr<MemTracker> _mem_tracker;
    std::filesystem::path _test_path;
};

// Test that IcebergDeleteSinkProvider can create a valid IcebergDeleteSink
TEST_F(IcebergDeleteSinkTest, create_delete_sink) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);

    // Should create sink successfully
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    ASSERT_NE(sink, nullptr);

    // Verify the sink is of correct type
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);
}

// Test that IcebergDeleteSink::add handles empty chunk correctly
TEST_F(IcebergDeleteSinkTest, add_empty_chunk) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Create empty chunk
    auto chunk = std::make_shared<Chunk>();
    ASSERT_OK(delete_sink->add(chunk));
}

// Test that IcebergDeleteSink::is_finished returns true when no data was written
TEST_F(IcebergDeleteSinkTest, is_finished_no_data) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Should be finished when no data written
    ASSERT_TRUE(delete_sink->is_finished());
}

// Test file path extraction from column slot map
TEST_F(IcebergDeleteSinkTest, column_slot_map_lookup) {
    auto context = std::make_shared<IcebergDeleteSinkContext>();
    context->tuple_desc_id = 0; // Set tuple_desc_id to match the descriptor table
    // Setup output expressions for this context too
    TExpr file_expr;
    TExpr pos_expr;
    context->output_exprs = {file_expr, pos_expr};

    // Setup column slot map
    TExprNode file_node;
    file_node.node_type = TExprNodeType::SLOT_REF;
    file_node.__set_slot_ref(TSlotRef());
    file_node.slot_ref.slot_id = 5;
    context->column_slot_map["_file"] = file_node;

    TExprNode pos_node;
    pos_node.node_type = TExprNodeType::SLOT_REF;
    pos_node.__set_slot_ref(TSlotRef());
    pos_node.slot_ref.slot_id = 6;
    context->column_slot_map["_pos"] = pos_node;

    // Verify lookup works
    auto file_it = context->column_slot_map.find("_file");
    ASSERT_NE(file_it, context->column_slot_map.end());
    EXPECT_EQ(file_it->second.slot_ref.slot_id, 5);

    auto pos_it = context->column_slot_map.find("_pos");
    ASSERT_NE(pos_it, context->column_slot_map.end());
    EXPECT_EQ(pos_it->second.slot_ref.slot_id, 6);
}

// Test that context has required fields populated
TEST_F(IcebergDeleteSinkTest, context_required_fields) {
    auto context = create_delete_sink_context();

    // Verify all required fields are set
    EXPECT_FALSE(context->path.empty());
    EXPECT_GE(context->tuple_desc_id, 0);
    EXPECT_GT(context->max_file_size, 0);
    EXPECT_FALSE(context->column_evaluators.empty());
    EXPECT_EQ(context->column_slot_map.size(), 2); // _file and _pos

    // Verify required columns are present
    EXPECT_NE(context->column_slot_map.find("_file"), context->column_slot_map.end());
    EXPECT_NE(context->column_slot_map.find("_pos"), context->column_slot_map.end());
}

// Test callback_on_commit function with empty result
TEST_F(IcebergDeleteSinkTest, callback_on_commit_empty) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Call the callback function with empty result
    CommitResult result_obj;
    // Provide a valid location to avoid PathUtils failure.
    result_obj.file_result.location = "/test/path/delete_file.parquet";

    // Get the runtime state before the callback to check sink commit info
    auto runtime_state = _runtime_state;
    size_t initial_sink_commit_info_count = runtime_state->sink_commit_infos().size();

    delete_sink->callback_on_commit(result_obj);

    // Should not crash and should handle empty result gracefully
    // Since io_status is OK by default, it should add a commit info
    ASSERT_EQ(runtime_state->sink_commit_infos().size(), initial_sink_commit_info_count + 1);

    // Verify the last added sink commit info
    const auto& last_commit_info = runtime_state->sink_commit_infos().back();
    ASSERT_TRUE(last_commit_info.__isset.iceberg_data_file);
    const auto& iceberg_data_file = last_commit_info.iceberg_data_file;
    EXPECT_EQ(iceberg_data_file.path, result_obj.file_result.location);
    EXPECT_EQ(iceberg_data_file.file_content, TIcebergFileContent::POSITION_DELETES);
}

// Test callback_on_commit function with complete delete file information
TEST_F(IcebergDeleteSinkTest, callback_on_commit_with_delete_file) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Prepare a complete CommitResult with delete file information
    CommitResult result_obj;
    result_obj.file_result.io_status = Status::OK();
    result_obj.file_result.location = "/test/path/delete_file.parquet";
    result_obj.file_result.format = "parquet";
    result_obj.file_result.file_statistics.record_count = 100;
    result_obj.file_result.file_statistics.file_size = 1024 * 1024;
    result_obj.partition_null_fingerprint = "partition_null_fingerprint";
    result_obj.referenced_data_file = "s3://test-bucket/test-table/data/data_file.parquet";

    // Set column statistics
    result_obj.file_result.file_statistics.column_statistics_by_id =
            std::map<int32_t, formats::FileColumnStatistics>{{1,
                                                              {.column_size = 1000,
                                                               .value_count = 100,
                                                               .null_count = 0,
                                                               .min_value = "min_val",
                                                               .max_value = "max_val"}},
                                                             {2,
                                                              {.column_size = 2000,
                                                               .value_count = 100,
                                                               .null_count = 10,
                                                               .min_value = "min_val2",
                                                               .max_value = "max_val2"}}};

    // Get the runtime state before the callback to check sink commit info
    auto runtime_state = _runtime_state;
    size_t initial_sink_commit_info_count = runtime_state->sink_commit_infos().size();

    // Call the callback function
    delete_sink->callback_on_commit(result_obj);

    // Verify that the sink processed the commit result correctly
    // The callback should have updated the runtime state with sink commit info
    ASSERT_EQ(runtime_state->sink_commit_infos().size(), initial_sink_commit_info_count + 1);
    EXPECT_EQ(runtime_state->num_rows_load_sink(), 100);

    // Verify the last added sink commit info has the expected iceberg data file
    const auto& last_commit_info = runtime_state->sink_commit_infos().back();
    ASSERT_TRUE(last_commit_info.__isset.iceberg_data_file);
    const auto& iceberg_data_file = last_commit_info.iceberg_data_file;
    EXPECT_EQ(iceberg_data_file.path, result_obj.file_result.location);
    EXPECT_EQ(iceberg_data_file.format, result_obj.file_result.format);
    EXPECT_EQ(iceberg_data_file.record_count, result_obj.file_result.file_statistics.record_count);
    EXPECT_EQ(iceberg_data_file.file_size_in_bytes, result_obj.file_result.file_statistics.file_size);
    EXPECT_EQ(iceberg_data_file.partition_null_fingerprint, result_obj.partition_null_fingerprint);
    EXPECT_EQ(iceberg_data_file.referenced_data_file, result_obj.referenced_data_file);
    EXPECT_EQ(iceberg_data_file.file_content, TIcebergFileContent::POSITION_DELETES);
}

// A row-delta delete sub-sink still reports its file but leaves row counting to the composite sink.
TEST_F(IcebergDeleteSinkTest, callback_on_commit_without_row_count) {
    auto context = create_delete_sink_context();
    context->count_loaded_rows = false;
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());
    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    CommitResult result_obj;
    result_obj.file_result.io_status = Status::OK();
    result_obj.file_result.location = "/test/path/delete_file.parquet";
    result_obj.file_result.format = "parquet";
    result_obj.file_result.file_statistics.record_count = 100;
    delete_sink->callback_on_commit(result_obj);

    EXPECT_EQ(_runtime_state->sink_commit_infos().size(), 1u);
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 0);
}

// Test callback_on_commit function with IO failure
TEST_F(IcebergDeleteSinkTest, callback_on_commit_io_failure) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Prepare a CommitResult with IO failure
    CommitResult result_obj;
    result_obj.file_result.io_status = Status::IOError("Write failed");
    result_obj.file_result.location = "/test/path/delete_file.parquet";

    // Get the runtime state before the callback to check sink commit info
    auto runtime_state = _runtime_state;
    size_t initial_sink_commit_info_count = runtime_state->sink_commit_infos().size();

    // Call the callback function - it should handle the failure gracefully
    delete_sink->callback_on_commit(result_obj);

    // Should not crash even with IO failure
    // Since io_status is not OK, no commit info should be added
    ASSERT_EQ(runtime_state->sink_commit_infos().size(), initial_sink_commit_info_count);
}

// Test callback_on_commit function with partial statistics
TEST_F(IcebergDeleteSinkTest, callback_on_commit_partial_stats) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Prepare a CommitResult with partial statistics
    CommitResult result_obj;
    result_obj.file_result.io_status = Status::OK();
    result_obj.file_result.location = "/test/path/delete_file.parquet";
    result_obj.file_result.format = "parquet";
    result_obj.file_result.file_statistics.record_count = 50;
    result_obj.file_result.file_statistics.file_size = 512 * 1024;
    // Only set some statistics, not all
    result_obj.file_result.file_statistics.column_statistics_by_id =
            std::map<int32_t, formats::FileColumnStatistics>{{1, {.value_count = 50, .null_count = 5}}};
    // Lower and upper bounds not set

    // Get the runtime state before the callback to check sink commit info
    auto runtime_state = _runtime_state;
    size_t initial_sink_commit_info_count = runtime_state->sink_commit_infos().size();

    // Call the callback function
    delete_sink->callback_on_commit(result_obj);

    // Should handle partial statistics correctly
    ASSERT_EQ(runtime_state->sink_commit_infos().size(), initial_sink_commit_info_count + 1);

    // Verify the last added sink commit info has the expected iceberg data file
    const auto& last_commit_info = runtime_state->sink_commit_infos().back();
    ASSERT_TRUE(last_commit_info.__isset.iceberg_data_file);
    const auto& iceberg_data_file = last_commit_info.iceberg_data_file;
    EXPECT_EQ(iceberg_data_file.path, result_obj.file_result.location);
    EXPECT_EQ(iceberg_data_file.format, result_obj.file_result.format);
    EXPECT_EQ(iceberg_data_file.record_count, result_obj.file_result.file_statistics.record_count);
    EXPECT_EQ(iceberg_data_file.file_size_in_bytes, result_obj.file_result.file_statistics.file_size);
    EXPECT_EQ(iceberg_data_file.file_content, TIcebergFileContent::POSITION_DELETES);
}

// Test CommitResult set_referenced_data_file method
TEST_F(IcebergDeleteSinkTest, commit_result_set_referenced_data_file) {
    CommitResult result_obj;

    // Test setting referenced data file
    std::string referenced_file = "s3://test-bucket/test-table/data/data_file_001.parquet";
    result_obj.set_referenced_data_file(referenced_file);

    EXPECT_EQ(result_obj.referenced_data_file, referenced_file);

    // Test chaining
    std::string referenced_file2 = "s3://test-bucket/test-table/data/data_file_002.parquet";
    auto& result_ref = result_obj.set_referenced_data_file(referenced_file2);
    EXPECT_EQ(&result_ref, &result_obj); // Should return self reference
    EXPECT_EQ(result_obj.referenced_data_file, referenced_file2);
}

// Test IcebergDeleteSink::finish function
TEST_F(IcebergDeleteSinkTest, finish_function) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Finish should succeed
    ASSERT_OK(delete_sink->finish());
}

// Test error condition: missing _file column in column_slot_map
TEST_F(IcebergDeleteSinkTest, missing_file_column) {
    auto context = std::make_shared<IcebergDeleteSinkContext>();
    context->tuple_desc_id = 0;
    context->runtime_state = _runtime_state.get();

    // Setup output expressions to match tuple descriptor (2 slots)
    TExpr file_expr, pos_expr;
    context->output_exprs = {file_expr, pos_expr};

    // Only add _pos, not _file
    TExprNode pos_node;
    pos_node.node_type = TExprNodeType::SLOT_REF;
    pos_node.__set_slot_ref(TSlotRef());
    pos_node.slot_ref.slot_id = 1;
    context->column_slot_map["_pos"] = pos_node;

    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);

    // Should fail because _file column is missing
    ASSERT_FALSE(result.ok());
    EXPECT_THAT(std::string(result.status().message()), testing::HasSubstr("Could not find _file column"));
}

// Test error condition: missing _pos column in column_slot_map
TEST_F(IcebergDeleteSinkTest, missing_pos_column) {
    auto context = std::make_shared<IcebergDeleteSinkContext>();
    context->tuple_desc_id = 0;
    context->runtime_state = _runtime_state.get();

    // Setup output expressions to match tuple descriptor (2 slots)
    TExpr file_expr, pos_expr;
    context->output_exprs = {file_expr, pos_expr};

    // Only add _file, not _pos
    TExprNode file_node;
    file_node.node_type = TExprNodeType::SLOT_REF;
    file_node.__set_slot_ref(TSlotRef());
    file_node.slot_ref.slot_id = 0;
    context->column_slot_map["_file"] = file_node;

    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);

    // Should fail because _pos column is missing
    ASSERT_FALSE(result.ok());
    EXPECT_THAT(std::string(result.status().message()), testing::HasSubstr("Could not find _pos column"));
}

// Test error condition: not enough column evaluators
TEST_F(IcebergDeleteSinkTest, not_enough_evaluators) {
    auto context = std::make_shared<IcebergDeleteSinkContext>();
    context->tuple_desc_id = 0;
    context->runtime_state = _runtime_state.get();

    // Setup output expressions to match tuple descriptor (2 slots)
    TExpr file_expr, pos_expr;
    context->output_exprs = {file_expr, pos_expr};

    // Setup required columns
    TExprNode file_node;
    file_node.node_type = TExprNodeType::SLOT_REF;
    file_node.__set_slot_ref(TSlotRef());
    file_node.slot_ref.slot_id = 0;
    context->column_slot_map["_file"] = file_node;

    TExprNode pos_node;
    pos_node.node_type = TExprNodeType::SLOT_REF;
    pos_node.__set_slot_ref(TSlotRef());
    pos_node.slot_ref.slot_id = 1;
    context->column_slot_map["_pos"] = pos_node;

    // Add only 1 evaluator instead of required 2
    context->column_evaluators.push_back(create_mock_column_evaluator());

    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);

    // Should fail because not enough evaluators
    ASSERT_FALSE(result.ok());
    EXPECT_THAT(std::string(result.status().message()), testing::HasSubstr("Not enough column evaluators"));
}

// Test error condition: invalid tuple descriptor ID
TEST_F(IcebergDeleteSinkTest, invalid_tuple_descriptor_id) {
    auto context = std::make_shared<IcebergDeleteSinkContext>();
    context->tuple_desc_id = 999; // Invalid ID
    context->runtime_state = _runtime_state.get();

    // Setup output expressions to match tuple descriptor (2 slots)
    TExpr file_expr, pos_expr;
    context->output_exprs = {file_expr, pos_expr};

    // Setup required columns
    TExprNode file_node;
    file_node.node_type = TExprNodeType::SLOT_REF;
    file_node.__set_slot_ref(TSlotRef());
    file_node.slot_ref.slot_id = 0;
    context->column_slot_map["_file"] = file_node;

    TExprNode pos_node;
    pos_node.node_type = TExprNodeType::SLOT_REF;
    pos_node.__set_slot_ref(TSlotRef());
    pos_node.slot_ref.slot_id = 1;
    context->column_slot_map["_pos"] = pos_node;

    // Add required evaluators
    context->column_evaluators.push_back(create_mock_column_evaluator());
    context->column_evaluators.push_back(create_mock_column_evaluator());

    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);

    // Should fail because tuple descriptor ID is invalid
    ASSERT_FALSE(result.ok());
    EXPECT_THAT(std::string(result.status().message()), testing::HasSubstr("Failed to find tuple descriptor"));
}

// Test that Iceberg delete file has REQUIRED columns for file_path and pos
TEST_F(IcebergDeleteSinkTest, verify_required_columns_in_parquet) {
    auto context = create_delete_sink_context();
    auto provider = std::make_unique<IcebergDeleteSinkProvider>(context);
    auto result = provider->create_sink(0);
    ASSERT_TRUE(result.ok());

    auto sink = std::move(result).value();
    auto delete_sink = dynamic_cast<IcebergDeleteSink*>(sink.get());
    ASSERT_NE(delete_sink, nullptr);

    // Verify that the context has the correct tuple descriptor
    auto tuple_desc = _runtime_state->desc_tbl().get_tuple_descriptor(context->tuple_desc_id);
    ASSERT_NE(tuple_desc, nullptr);
    ASSERT_EQ(tuple_desc->slots().size(), 2);

    // Verify that file_path and pos columns are not nullable
    // This is what determines whether Parquet columns will be REQUIRED
    for (auto& slot : tuple_desc->slots()) {
        if (slot->col_name() == "file_path" || slot->col_name() == "pos") {
            EXPECT_FALSE(slot->is_nullable())
                    << "Column " << slot->col_name() << " should be NOT NULL for Iceberg delete files";
        }
    }
}

// Rows of several source files arrive mixed and unordered. Each source file gets one delete file, which holds its
// positions in ascending order and carries everything the Iceberg commit needs.
TEST_F(IcebergDeleteSinkTest, mixed_source_files_write_one_sorted_file_each) {
    const std::string file_a = "s3://bucket/table/data/a.parquet";
    const std::string file_b = "s3://bucket/table/data/b.parquet";
    const std::string file_c = "s3://bucket/table/data/c.parquet";
    std::map<std::string, std::vector<int64_t>> expected{
            // positions in several 2^16 ranges, and one beyond 2^32
            {file_a, {0, 1, 7, 65535, 65536, 200000, (1LL << 33) + 5}},
            {file_b, {3, 4, 5}},
            {file_c, {42}},
    };

    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{file_a, 65536}, {file_b, 5}, {file_a, 7}, {file_a, (1LL << 33) + 5}})));
    ASSERT_OK(sink->add(make_chunk({{file_c, 42}, {file_a, 0}, {file_b, 3}, {file_a, 200000}, {file_b, 4}})));
    ASSERT_OK(sink->add(make_chunk({{file_a, 65535}, {file_a, 1}})));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    auto files = committed_files_by_source();
    ASSERT_EQ(files.size(), expected.size());
    for (const auto& [source_file, positions] : expected) {
        ASSERT_EQ(files[source_file].size(), 1) << source_file;
        const auto& file = files[source_file][0];

        std::vector<DeleteRow> expected_rows;
        for (int64_t pos : positions) {
            expected_rows.emplace_back(source_file, pos);
        }
        EXPECT_EQ(read_delete_file(file), expected_rows);

        EXPECT_EQ(file.format, "parquet");
        EXPECT_EQ(file.file_content, TIcebergFileContent::POSITION_DELETES);
        EXPECT_EQ(file.record_count, positions.size());
        EXPECT_EQ(file.file_size_in_bytes, std::filesystem::file_size(file.path));
        EXPECT_EQ(file.partition_path, _test_path.string());

        const auto& stats = file.column_stats;
        auto pos_bytes = [](int64_t pos) { return std::string(reinterpret_cast<const char*>(&pos), sizeof(pos)); };
        for (int32_t field_id : {kFilePathFieldId, kPosFieldId}) {
            EXPECT_EQ(stats.value_counts.at(field_id), positions.size());
            EXPECT_EQ(stats.null_value_counts.at(field_id), 0);
        }
        EXPECT_EQ(stats.lower_bounds.at(kFilePathFieldId), source_file);
        EXPECT_EQ(stats.upper_bounds.at(kFilePathFieldId), source_file);
        EXPECT_EQ(stats.lower_bounds.at(kPosFieldId), pos_bytes(positions.front()));
        EXPECT_EQ(stats.upper_bounds.at(kPosFieldId), pos_bytes(positions.back()));

        auto parquet_reader = ::parquet::ParquetFileReader::OpenFile(file.path);
        const auto* schema = parquet_reader->metadata()->schema();
        ASSERT_EQ(schema->num_columns(), 2);
        EXPECT_EQ(schema->Column(0)->name(), "file_path");
        EXPECT_EQ(schema->Column(0)->schema_node()->field_id(), kFilePathFieldId);
        EXPECT_TRUE(schema->Column(0)->schema_node()->is_required());
        EXPECT_EQ(schema->Column(1)->name(), "pos");
        EXPECT_EQ(schema->Column(1)->schema_node()->field_id(), kPosFieldId);
        EXPECT_TRUE(schema->Column(1)->schema_node()->is_required());
    }
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 11);
}

// The statement may deliver nullable or constant columns.
TEST_F(IcebergDeleteSinkTest, nullable_and_constant_columns) {
    const std::string source_file = "s3://bucket/table/data/a.parquet";
    auto file_col = BinaryColumn::create();
    file_col->append(Slice(source_file));
    auto pos_col = Int64Column::create();
    for (int64_t pos : {9, 2, 5}) {
        pos_col->append(pos);
    }
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ConstColumn::create(std::move(file_col), 3), 0);
    chunk->append_column(NullableColumn::create(std::move(pos_col), NullColumn::create(3, 0)), 1);

    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(chunk));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    auto files = committed_files_by_source();
    ASSERT_EQ(files[source_file].size(), 1);
    EXPECT_EQ(read_delete_file(files[source_file][0]),
              (std::vector<DeleteRow>{{source_file, 2}, {source_file, 5}, {source_file, 9}}));
}

TEST_F(IcebergDeleteSinkTest, repeated_position_is_written_once) {
    const std::string source_file = "s3://bucket/table/data/a.parquet";
    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{source_file, 4}, {source_file, 4}})));
    ASSERT_OK(sink->add(make_chunk({{source_file, 4}, {source_file, 1}})));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    auto files = committed_files_by_source();
    ASSERT_EQ(files[source_file].size(), 1);
    EXPECT_EQ(read_delete_file(files[source_file][0]), (std::vector<DeleteRow>{{source_file, 1}, {source_file, 4}}));
    // The affected rows of a DELETE count each position once too.
    EXPECT_EQ(files[source_file][0].record_count, 2);
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 2);
}

TEST_F(IcebergDeleteSinkTest, null_file_path_or_position_is_rejected) {
    for (SlotId null_slot : {0, 1}) {
        auto file_col = BinaryColumn::create();
        file_col->append(Slice("s3://bucket/table/data/a.parquet"));
        auto pos_col = Int64Column::create();
        pos_col->append(1);
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(NullableColumn::create(std::move(file_col), NullColumn::create(1, null_slot == 0)), 0);
        chunk->append_column(NullableColumn::create(std::move(pos_col), NullColumn::create(1, null_slot == 1)), 1);

        auto sink = create_sink(create_delete_sink_context());
        auto status = sink->add(chunk);
        EXPECT_THAT(std::string(status.message()),
                    testing::HasSubstr(null_slot == 0 ? "file_path is NULL" : "pos is NULL"));
    }
}

// The deletes of one source file are cut by the size of what is written, about 8 bytes per position before compression,
// and not by their size in memory, which counts the path of every row.
TEST_F(IcebergDeleteSinkTest, large_source_file_is_cut_by_written_size) {
    const std::string source_file = "s3://bucket/table/data/a.parquet";
    constexpr int64_t kRowsPerFile = 5000; // more than one chunk
    constexpr int64_t kRows = 30000;

    auto context = create_delete_sink_context();
    context->max_file_size = kRowsPerFile * sizeof(int64_t);
    auto sink = create_sink(context);
    std::vector<DeleteRow> rows;
    for (int64_t i = kRows - 1; i >= 0; --i) {
        rows.emplace_back(source_file, i * 3);
        if (rows.size() == 4096 || i == 0) {
            ASSERT_OK(sink->add(make_chunk(rows)));
            rows.clear();
        }
    }
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    auto files = committed_files_by_source();
    ASSERT_EQ(files.size(), 1);
    ASSERT_GT(files[source_file].size(), 1);
    std::vector<DeleteRow> written;
    for (const auto& file : files[source_file]) {
        // The size is checked before each chunk, so a file goes over the limit by less than one chunk.
        EXPECT_LT(file.record_count, kRowsPerFile + config::vector_chunk_size);
        if (&file != &files[source_file].back()) {
            EXPECT_GE(file.record_count, kRowsPerFile * 9 / 10); // the path takes a few bytes too
        }
        auto file_content = read_delete_file(file);
        EXPECT_EQ(file_content.size(), file.record_count);
        written.insert(written.end(), file_content.begin(), file_content.end());
    }
    ASSERT_EQ(written.size(), kRows);
    for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_EQ(written[i], DeleteRow(source_file, i * 3));
    }
}

// A single referenced data file whose rows evaluate to different partitions (e.g. across a
// timestamptz month boundary or a partition-column UPDATE) must still emit a single position
// delete file rather than splitting by recomputed partition.
TEST_F(IcebergDeleteSinkTest, same_file_across_different_computed_partitions_writes_single_file) {
    auto context = create_delete_sink_context();
    context->partition_column_names = {"visit_start_time_month"};
    context->transform_exprs = {"month"};
    context->partition_evaluators.push_back(std::make_unique<ColumnSlotIdEvaluator>(2, TYPE_BIGINT_DESC));
    auto sink = create_sink(context);

    auto make_partitioned_chunk = [](const std::string& file_path, int64_t pos, std::optional<int64_t> month) {
        auto chunk = make_chunk({{file_path, pos}});
        auto part_col = Int64Column::create();
        part_col->append(month.value_or(0));
        chunk->append_column(NullableColumn::create(std::move(part_col), NullColumn::create(1, !month.has_value())), 2);
        return chunk;
    };
    for (const char* partition : {"2026-02", "2026-03", "null"}) {
        std::filesystem::create_directories(_test_path / (std::string("visit_start_time_month=") + partition));
    }

    const std::string feb_file = "s3://bucket/table/data/visit_start_time_month=2026-02/a.parquet";
    const std::string other_file = "s3://bucket/table/data/visit_start_time_month=2026-02/b.parquet";
    const std::string null_file = "s3://bucket/table/data/visit_start_time_month=null/c.parquet";

    // Row 0 evaluates to 2026-02 (673), row 1 from the same data file evaluates to 2026-03 (674).
    ASSERT_OK(sink->add(make_partitioned_chunk(feb_file, 10, 673)));
    ASSERT_OK(sink->add(make_partitioned_chunk(feb_file, 20, 674)));
    // Distinct referenced data files still get their own delete files.
    ASSERT_OK(sink->add(make_partitioned_chunk(other_file, 30, 674)));
    ASSERT_OK(sink->add(make_partitioned_chunk(null_file, 40, std::nullopt)));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    auto files = committed_files_by_source();
    ASSERT_EQ(files.size(), 3);
    const auto partition_path = [&](const std::string& partition) {
        return (_test_path / ("visit_start_time_month=" + partition)).string();
    };
    ASSERT_EQ(files[feb_file].size(), 1);
    EXPECT_EQ(files[feb_file][0].record_count, 2);
    EXPECT_EQ(files[feb_file][0].partition_path, partition_path("2026-02"));
    EXPECT_EQ(files[feb_file][0].partition_null_fingerprint, "0");
    ASSERT_EQ(files[other_file].size(), 1);
    EXPECT_EQ(files[other_file][0].record_count, 1);
    EXPECT_EQ(files[other_file][0].partition_path, partition_path("2026-03"));
    ASSERT_EQ(files[null_file].size(), 1);
    EXPECT_EQ(files[null_file][0].partition_path, partition_path("null"));
    EXPECT_EQ(files[null_file][0].partition_null_fingerprint, "1");
}

// UPDATE and MERGE INTO reach the sink through IcebergRowDeltaSink, which counts the affected rows itself.
TEST_F(IcebergDeleteSinkTest, row_delta_sink_writes_position_deletes) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);
    const std::string file_a = "s3://bucket/table/data/a.parquet";
    const std::string file_b = "s3://bucket/table/data/b.parquet";

    auto context = std::make_shared<IcebergRowDeltaSinkContext>();
    context->delete_sink_ctx = create_delete_sink_context();
    context->delete_sink_ctx->writer_tag = "delete";
    context->delete_sink_ctx->count_loaded_rows = false;
    context->data_sink_ctx = std::make_shared<IcebergChunkSinkContext>();
    context->data_sink_ctx->path = _test_path.string();
    context->data_sink_ctx->column_names = {"k"};
    context->data_sink_ctx->column_evaluators.push_back(std::make_unique<ColumnSlotIdEvaluator>(2, TYPE_BIGINT_DESC));
    context->data_sink_ctx->parquet_field_ids.resize(1);
    context->data_sink_ctx->parquet_field_ids[0].field_id = 1;
    context->data_sink_ctx->format = "parquet";
    context->data_sink_ctx->compression_type = TCompressionType::SNAPPY;
    context->data_sink_ctx->executor = &_io_executor;
    context->data_sink_ctx->runtime_state = _runtime_state.get();
    context->data_sink_ctx->writer_tag = "data";
    context->data_sink_ctx->count_loaded_rows = false;
    context->op_code_slot_id = 3;

    ASSIGN_OR_ASSERT_FAIL(auto sink, IcebergRowDeltaSinkProvider(context).create_sink(0));
    ASSERT_OK(sink->init(&_poller, &_profile, &_sink_mem_mgr));

    auto chunk = make_chunk({{file_b, 8}, {file_a, 6}, {file_a, 0}, {file_a, 2}, {file_b, 1}});
    auto data_col = Int64Column::create();
    auto op_col = Int8Column::create();
    for (int8_t op : {IcebergRowDeltaSink::OP_UPDATE, IcebergRowDeltaSink::OP_DELETE, IcebergRowDeltaSink::OP_INSERT,
                      IcebergRowDeltaSink::OP_UPDATE, IcebergRowDeltaSink::OP_NO_OP}) {
        data_col->append(op);
        op_col->append(op);
    }
    chunk->append_column(std::move(data_col), 2);
    chunk->append_column(std::move(op_col), 3);
    ASSERT_OK(sink->add(chunk));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    auto files = committed_files_by_source();
    ASSERT_EQ(files.size(), 3); // the data file references no source file
    ASSERT_EQ(files[file_a].size(), 1);
    EXPECT_EQ(read_delete_file(files[file_a][0]), (std::vector<DeleteRow>{{file_a, 2}, {file_a, 6}}));
    ASSERT_EQ(files[file_b].size(), 1);
    EXPECT_EQ(read_delete_file(files[file_b][0]), (std::vector<DeleteRow>{{file_b, 8}}));
    ASSERT_EQ(files[""].size(), 1);
    EXPECT_EQ(files[""][0].record_count, 3);
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 4);

    // The delete files have their own section, and the general counters keep to the data files.
    EXPECT_EQ(counter_value("IcebergPosDeleteWriteFiles"), 2);
    EXPECT_EQ(counter_value("WriteFiles"), 1);
    EXPECT_EQ(counter_value("WriteFileRecords"), 3);
}

TEST_F(IcebergDeleteSinkTest, profile_reports_position_deletes) {
    const std::string file_a = "s3://bucket/table/data/a.parquet";
    const std::string file_b = "s3://bucket/table/data/b.parquet";
    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{file_a, 1}, {file_b, 1}, {file_a, 2}})));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));

    int64_t written_bytes = 0;
    for (const auto& [_, source_files] : committed_files_by_source()) {
        written_bytes += source_files[0].file_size_in_bytes;
    }
    EXPECT_NE(_profile.get_counter("IcebergPositionDelete"), nullptr);
    EXPECT_EQ(counter_value("IcebergPosDeleteWriteFiles"), 2);
    EXPECT_EQ(counter_value("IcebergPosDeleteWriteRows"), 3);
    EXPECT_EQ(counter_value("IcebergPosDeleteWriteBytes"), written_bytes);
    EXPECT_GT(counter_value("IcebergPosDeleteAddTime"), 0);
    EXPECT_GT(counter_value("IcebergPosDeleteWriteTime"), 0);
    EXPECT_GT(counter_value("IcebergPosDeleteCommitTime"), 0);
    EXPECT_NE(_profile.get_counter("IcebergPosDeleteBitmapPeakBytes"), nullptr);
    EXPECT_EQ(counter_value("WriteFiles"), 0);
}

// The deletes stay in memory until finish(), so memory pressure has nothing to flush here.
TEST_F(IcebergDeleteSinkTest, memory_pressure_does_not_flush_deletes) {
    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
    EXPECT_EQ(sink->op_mem_mgr()->update_writer_occupied_memory(), 0);
    EXPECT_FALSE(sink->op_mem_mgr()->kill_victim());
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));
    EXPECT_EQ(_runtime_state->sink_commit_infos().size(), 1);
}

// The files are opened in the background. A file that cannot be opened reaches the operator through status(), and a
// rollback removes the file written before it but not the one that was already there.
TEST_F(IcebergDeleteSinkTest, open_failure_is_reported) {
    auto context = create_delete_sink_context();
    LocationProvider locations(context->path, print_id(_runtime_state->query_id()), _runtime_state->be_number(), 0,
                               "parquet");
    const std::string first_file = locations.get();
    const std::string second_file = locations.get();
    std::ofstream(second_file).close(); // a delete file never overwrites an existing file

    auto sink = create_sink(context);
    ASSERT_OK(
            sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}, {"s3://bucket/table/data/b.parquet", 1}})));
    ASSERT_OK(sink->finish());
    auto status = wait_finished(sink.get());
    EXPECT_FALSE(status.ok());
    EXPECT_FALSE(status.is_time_out()) << status;
    EXPECT_TRUE(std::filesystem::exists(first_file));
    sink->rollback();
    EXPECT_FALSE(std::filesystem::exists(first_file));
    EXPECT_TRUE(std::filesystem::exists(second_file));
}

TEST_F(IcebergDeleteSinkTest, cancelled_query_stops_writing) {
    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
    _runtime_state->set_is_cancelled(true);
    ASSERT_OK(sink->finish());
    EXPECT_TRUE(wait_finished(sink.get()).is_cancelled());
    EXPECT_EQ(num_files_on_disk(), 0);
}

#ifdef FIU_ENABLE
// Writing and closing happen in the background. A failure there reaches the operator through status(), the file is
// closed so that the sink finishes, and a rollback leaves no file behind.
TEST_F(IcebergDeleteSinkTest, background_failure_is_reported) {
    for (const char* name : {"parquet_writer_rowgroup_write_failed", "parquet_writer_close_failed"}) {
        auto* fp = failpoint::FailPointRegistry::GetInstance()->get(name);
        ASSERT_NE(fp, nullptr);
        PFailPointTriggerMode mode;
        mode.set_mode(FailPointTriggerModeType::ENABLE);
        fp->setMode(mode);
        DeferOp reset([&] {
            mode.set_mode(FailPointTriggerModeType::DISABLE);
            fp->setMode(mode);
        });

        auto sink = create_sink(create_delete_sink_context());
        ASSERT_OK(sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
        ASSERT_OK(sink->finish());
        auto status = wait_finished(sink.get());
        EXPECT_THAT(std::string(status.message()), testing::HasSubstr("fail point")) << name;
        sink->rollback();
        EXPECT_EQ(num_files_on_disk(), 0) << name;
    }
}

// The operator polls the streams and reads status() before is_finished(), and a write may open its last file or fail in
// between. The sink must not report itself finished before the operator has had the chance to see that, or the statement
// commits without the file.
TEST_F(IcebergDeleteSinkTest, failure_is_visible_before_finished) {
    auto* fp = failpoint::FailPointRegistry::GetInstance()->get("parquet_writer_close_failed");
    ASSERT_NE(fp, nullptr);
    PFailPointTriggerMode mode;
    mode.set_mode(FailPointTriggerModeType::ENABLE);
    fp->setMode(mode);
    DeferOp reset([&] {
        mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(mode);
    });

    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
    ASSERT_OK(sink->finish());
    _write_executor.get_thread_pool()->wait();
    EXPECT_FALSE(sink->is_finished());
    EXPECT_FALSE(sink->status().ok());
    EXPECT_TRUE(sink->is_finished());
    EXPECT_FALSE(wait_finished(sink.get()).is_time_out());
}
#endif

// Shutting the thread pool down drops the queued writes, and the loss is reported.
TEST_F(IcebergDeleteSinkTest, dropped_write_is_reported) {
    auto* pool = _write_executor.get_thread_pool();
    ASSERT_OK(pool->update_max_threads(1));
    std::latch running{1};
    std::latch release{1};
    ASSERT_OK(pool->submit_func([&] {
        running.count_down();
        release.wait();
    }));
    running.wait();

    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
    ASSERT_OK(sink->finish());
    EXPECT_FALSE(sink->is_finished());

    std::thread shutdown([&] { pool->shutdown(); });
    while (pool->num_queued_tasks() > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    release.count_down();
    shutdown.join();
    EXPECT_TRUE(wait_finished(sink.get()).is_aborted());

    // A pool that is already shut down takes no write at all.
    auto late_sink = create_sink(create_delete_sink_context());
    ASSERT_OK(late_sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
    ASSERT_FALSE(late_sink->finish().ok());
    EXPECT_FALSE(wait_finished(late_sink.get()).is_time_out());
}

TEST_F(IcebergDeleteSinkTest, rollback_removes_delete_files) {
    auto sink = create_sink(create_delete_sink_context());
    ASSERT_OK(sink->add(make_chunk({{"s3://bucket/table/data/a.parquet", 1}})));
    ASSERT_OK(sink->finish());
    ASSERT_OK(wait_finished(sink.get()));
    ASSERT_EQ(num_files_on_disk(), 1);
    sink->rollback();
    EXPECT_EQ(num_files_on_disk(), 0);
}

} // namespace starrocks::connector
