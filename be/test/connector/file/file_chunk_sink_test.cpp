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

#include "connector/file/file_chunk_sink.h"

#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <future>
#include <thread>

#include "base/testutil/assert.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "connector/common/partition_chunk_writer.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector/common/utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/utils.h"
#include "gutil/casts.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {
namespace {

using WriterAndStream = formats::WriterAndStream;
using ::testing::Return;
using ::testing::ByMove;
using ::testing::_;

class FileChunkSinkTest : public ::testing::Test {
protected:
    void SetUp() override { _runtime_state = std::make_shared<RuntimeState>(); }

    void TearDown() override {}

    ObjectPool _pool;
    std::shared_ptr<RuntimeState> _runtime_state;
};

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<formats::WriterAndStream>, create, (const std::string&), (const override));
};

struct FileSuffixTestCase {
    std::string format;
    TCompressionType::type compression;
    std::string expected_suffix;
};

class FileSuffixBuilderTest : public ::testing::TestWithParam<FileSuffixTestCase> {};

TEST_P(FileSuffixBuilderTest, test_build_canonical_file_suffix) {
    auto test_case = GetParam();
    auto normalized = normalize_format_name(test_case.format);
    ASSIGN_OR_ABORT(auto suffix, build_canonical_file_suffix(normalized, test_case.compression));
    ASSERT_EQ(test_case.expected_suffix, suffix);
    ASSERT_EQ(std::string::npos, suffix.find(".csv.csv"));
}

INSTANTIATE_TEST_SUITE_P(FileChunkSinkSuffix, FileSuffixBuilderTest,
                         ::testing::Values(FileSuffixTestCase{formats::CSV, TCompressionType::NO_COMPRESSION, "csv"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::GZIP, "csv.gz"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::ZSTD, "csv.zst"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::LZ4, "csv.lz4"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::LZ4_FRAME, "csv.lz4"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::SNAPPY, "csv.snappy"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::DEFLATE, "csv.deflate"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::ZLIB, "csv.zlib"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::BZIP2, "csv.bz2"},
                                           FileSuffixTestCase{formats::CSV, TCompressionType::DEFAULT_COMPRESSION,
                                                              "csv"},
                                           FileSuffixTestCase{formats::PARQUET, TCompressionType::GZIP, "parquet"},
                                           FileSuffixTestCase{formats::ORC, TCompressionType::ZSTD, "orc"},
                                           FileSuffixTestCase{"csv.gz.csv", TCompressionType::GZIP, "csv.gz"},
                                           FileSuffixTestCase{"CSV.LZ4.CSV", TCompressionType::LZ4, "csv.lz4"},
                                           FileSuffixTestCase{"  .Csv.zst.csv  ", TCompressionType::ZSTD, "csv.zst"}));

TEST(FileSuffixBuilder, test_invalid_empty_format) {
    auto normalized = normalize_format_name("   ");
    auto st = build_canonical_file_suffix(normalized, TCompressionType::GZIP);
    ASSERT_FALSE(st.ok());
}

TEST_F(FileChunkSinkTest, test_callback) {
    {
        std::vector<std::string> partition_column_names = {"k1"};
        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
                ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        auto location_provider = std::make_shared<LocationProvider>("base_path", "ffffff", 0, 0, "parquet");
        auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
                BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
        auto partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
        auto sink = std::make_unique<FileChunkSink>(partition_column_names, std::move(partition_column_evaluators),
                                                    std::move(partition_chunk_writer_factory), _runtime_state.get());
        sink->init_profile();
        sink->callback_on_commit(CommitResult{
                .file_result =
                        {
                                .io_status = Status::OK(),
                                .format = formats::PARQUET,
                                .file_statistics =
                                        {
                                                .record_count = 100,
                                        },
                                .location = "path/to/directory/data.parquet",
                        },
        });

        EXPECT_EQ(_runtime_state->num_rows_load_sink(), 100);
    }
}

TEST_F(FileChunkSinkTest, test_factory) {
    {
        auto sink_ctx = std::make_shared<connector::FileChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->column_names = {"k1", "k2"};
        sink_ctx->partition_column_indices = {0};
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::PARQUET; // iceberg sink only supports parquet
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        FileChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::FileChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->column_names = {"k1", "k2"};
        sink_ctx->partition_column_indices = {0};
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::PARQUET;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {};
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        FileChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::FileChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->column_names = {"k1", "k2"};
        sink_ctx->partition_column_indices = {0};
        sink_ctx->executor = nullptr;
        sink_ctx->format = "unknown";
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        FileChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_ERROR(sink->init(&poller, nullptr, &mgr));
    }
}

TEST_F(FileChunkSinkTest, test_file_name_prefix) {
    _runtime_state->set_be_number(2);
    // the location of the first file that the sink of driver 3 writes
    auto first_location = [this](const std::string& file_name_prefix, bool write_single_file) {
        auto sink_ctx = std::make_shared<connector::FileChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->file_name_prefix = file_name_prefix;
        sink_ctx->write_single_file = write_single_file;
        sink_ctx->column_names = {"k1"};
        sink_ctx->format = formats::CSV;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        FileChunkSinkProvider provider(sink_ctx);
        auto sink = provider.create_sink(3).value();
        auto* factory = down_cast<BufferPartitionChunkWriterFactory*>(
                down_cast<FileChunkSink*>(sink.get())->_partition_chunk_writer_factory.get());
        return factory->_ctx->location_provider->get();
    };

    EXPECT_EQ("/path/to/directory/orders_0.csv", first_location("orders_", true));
    EXPECT_EQ("/path/to/directory/orders_2_3_0.csv", first_location("orders_", false));
    // without a prefix, the names still start with the query id
    EXPECT_EQ(fmt::format("/path/to/directory/{}_2_3_0.csv", print_id(_runtime_state->query_id())),
              first_location("", false));
    EXPECT_EQ(fmt::format("/path/to/directory/{}_2_3_0.csv", print_id(_runtime_state->query_id())),
              first_location("", true));
}

TEST_F(FileChunkSinkTest, test_allow_overwrite) {
    // whether the writers of a sink may truncate a file that already has the name, see allow_overwrite
    auto overwrites_existing = [this](const std::string& format, bool allow_overwrite) {
        auto sink_ctx = std::make_shared<connector::FileChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->file_name_prefix = "orders_";
        sink_ctx->allow_overwrite = allow_overwrite;
        sink_ctx->column_names = {"k1"};
        sink_ctx->format = format;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        FileChunkSinkProvider provider(sink_ctx);
        auto sink = provider.create_sink(3).value();
        auto* factory = down_cast<BufferPartitionChunkWriterFactory*>(
                down_cast<FileChunkSink*>(sink.get())->_partition_chunk_writer_factory.get());
        return factory->_ctx->file_writer_factory->overwrite_existing();
    };

    for (const auto& format : {formats::CSV, formats::PARQUET, formats::ORC}) {
        EXPECT_FALSE(overwrites_existing(format, false)) << format;
        EXPECT_TRUE(overwrites_existing(format, true)) << format;
    }
}

} // namespace
} // namespace starrocks::connector
