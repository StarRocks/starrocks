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

#include "connector/hive/hive_chunk_sink.h"

#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <future>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "common/config_connector_sink_fwd.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector/common/utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/utils.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {
namespace {

using WriterAndStream = formats::WriterAndStream;
using ::testing::Return;
using ::testing::ByMove;
using ::testing::_;

class HiveChunkSinkTest : public ::testing::Test {
protected:
    RuntimeState _runtime_state_storage;
    RuntimeState* _runtime_state = &_runtime_state_storage;
};

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<formats::WriterAndStream>, create, (const std::string&), (const override));
};

TEST_F(HiveChunkSinkTest, test_callback) {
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
        auto sink = std::make_unique<HiveChunkSink>(partition_column_names, std::move(partition_column_evaluators),
                                                    std::move(partition_chunk_writer_factory), _runtime_state);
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

TEST_F(HiveChunkSinkTest, test_factory) {
    {
        auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->data_column_names = {"k1"};
        sink_ctx->partition_column_names = {"k2"};
        sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        sink_ctx->partition_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::PARQUET;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->runtime_state = _runtime_state;
        HiveChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->data_column_names = {"k1"};
        sink_ctx->partition_column_names = {"k2"};
        sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        sink_ctx->partition_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::ORC;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->runtime_state = _runtime_state;
        HiveChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->data_column_names = {"k1"};
        sink_ctx->partition_column_names = {"k2"};
        sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        sink_ctx->partition_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->executor = nullptr;
        sink_ctx->format = "unknown";
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->runtime_state = _runtime_state;
        HiveChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_ERROR(sink->init(&poller, nullptr, &mgr));
    }
}

TEST_F(HiveChunkSinkTest, test_add_fails_decimal_past_declared_precision) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);

    // A cast is not needed to write a DECIMAL(18, 2) to a DECIMAL(7, 2) column, so the output keeps the source type
    const auto source_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 2);
    const auto declared_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 7, 2);
    auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
    sink_ctx->path = "/path/to/directory/";
    sink_ctx->data_column_names = {"d"};
    sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({source_type});
    sink_ctx->decimal_column_types = {{"d", declared_type.to_thrift()}};
    sink_ctx->format = formats::PARQUET;
    sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
    sink_ctx->max_file_size = 1 << 30;
    sink_ctx->runtime_state = _runtime_state;
    HiveChunkSinkProvider provider(sink_ctx);
    formats::AsyncFlushStreamPoller poller;
    SinkMemoryManager mgr(nullptr, nullptr);
    auto sink = provider.create_sink(0).value();
    ASSERT_OK(sink->init(&poller, nullptr, &mgr));

    auto d = ColumnHelper::create_column(source_type, true);
    d->append_datum(Datum(int64_t(4544740568)));
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(d), 0);
    auto status = sink->add(chunk);
    ASSERT_TRUE(status.is_invalid_argument()) << status;
    EXPECT_EQ("Decimal '45447405.68' is out of range. The type of 'd' is DECIMAL(7,2)", status.message());
}

TEST_F(HiveChunkSinkTest, test_factory_requires_runtime_state) {
    auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
    HiveChunkSinkProvider provider(sink_ctx);

    auto result = provider.create_sink(0);

    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_internal_error());
    EXPECT_THAT(std::string(result.status().message()), ::testing::HasSubstr("requires runtime_state"));
}

} // namespace
} // namespace starrocks::connector
