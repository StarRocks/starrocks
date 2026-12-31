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

#include "connector/iceberg/iceberg_chunk_sink.h"

#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <future>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/utility/defer_op.h"
#include "base/utility/integer_util.h"
#include "column/chunk_extra_data.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "common/config_connector_sink_fwd.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector/common/utils.h"
#include "connector/iceberg/iceberg_utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/utils.h"
#include "runtime/runtime_state.h"
#include "testutil/type_test_helper.h"

namespace starrocks::connector {
namespace {

using FileCommitResult = formats::FileCommitResult;
using WriterAndStream = formats::WriterAndStream;
using Stream = formats::AsyncFlushOutputStream;
using ::testing::Return;
using ::testing::ByMove;
using ::testing::_;

class IcebergChunkSinkTest : public ::testing::Test {
protected:
    void SetUp() override { _runtime_state = std::make_unique<RuntimeState>(); }

    void TearDown() override {}

    ObjectPool _pool;
    std::unique_ptr<RuntimeState> _runtime_state;
};

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<WriterAndStream>, create, (const std::string&), (const override));
};

class MockWriter final : public formats::FileWriter {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(int64_t, get_written_bytes, (), (override));
    MOCK_METHOD(int64_t, get_allocated_bytes, (), (override));
    MOCK_METHOD(int64_t, get_flush_batch_size, (), (override));
    MOCK_METHOD(Status, write, (Chunk * chunk), (override));
    MOCK_METHOD(FileCommitResult, close, (), (override));
};

class MockFile final : public WritableFile {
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

TEST_F(IcebergChunkSinkTest, test_callback) {
    {
        std::vector<std::string> partition_column_names = {"k1"};
        std::vector<std::string> transform = {"identity"};
        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
                ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        auto location_provider = std::make_shared<LocationProvider>("base_path", "ffffff", 0, 0, "parquet");
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        EXPECT_CALL(*mock_writer_factory, init()).WillOnce(Return(Status::OK()));
        EXPECT_CALL(*mock_writer_factory, create(::testing::_))
                .WillRepeatedly(::testing::Return(ByMove(StatusOr<WriterAndStream>(std::move(ws)))));

        auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
                BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
        auto partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
        auto sink = std::make_unique<connector::IcebergChunkSink>(
                partition_column_names, transform, std::move(partition_column_evaluators),
                std::move(partition_chunk_writer_factory), _runtime_state.get());
        auto poller = MockPoller();
        SinkMemoryManager mgr(nullptr, nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));

        Columns partition_key_columns;
        ChunkPtr chunk = std::make_shared<Chunk>();
        std::vector<ChunkExtraColumnsMeta> extra_metas;
        std::string tmp = "abc";
        Datum datum;
        datum.set_slice(tmp);
        auto res = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        res->append_datum(datum);
        auto ptr = ConstColumn::create(std::move(res), 1);
        partition_key_columns.emplace_back(ptr);
        extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_VARCHAR_DESC, true /*useless*/, true /*useless*/});

        auto chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(extra_metas, std::move(partition_key_columns));
        // Unlock during merging partition chunks into a full chunk.
        chunk->set_extra_data(chunk_extra_data);
        auto ret = sink->add(chunk);
        EXPECT_EQ(ret.ok(), true);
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
        }
                                         .set_partition_null_fingerprint("0"));
        sink->set_status(Status::OK());

        EXPECT_EQ(sink->is_finished(), true);
        EXPECT_EQ(sink->status().ok(), true);
        EXPECT_EQ(_runtime_state->num_rows_load_sink(), 100);
    }
}

TEST_F(IcebergChunkSinkTest, test_callback_returns_the_file_key) {
    // An encrypted file's DEK and AAD prefix go back to FE on the commit info: FE records them as the file's
    // Iceberg key_metadata, and without them the file can never be decrypted.
    std::vector<std::string> partition_column_names = {"k1"};
    std::vector<std::string> transform = {"identity"};
    std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
            ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>("base_path", "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, init()).WillOnce(Return(Status::OK()));
    auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
            BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
    auto sink = std::make_unique<connector::IcebergChunkSink>(
            partition_column_names, transform, std::move(partition_column_evaluators),
            std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx), _runtime_state.get());
    auto poller = MockPoller();
    SinkMemoryManager mgr(nullptr, nullptr);
    EXPECT_OK(sink->init(&poller, nullptr, &mgr));

    const std::string dek(16, 'k');
    const std::string aad_prefix(16, 'a');
    sink->callback_on_commit(CommitResult{
            .file_result =
                    {
                            .io_status = Status::OK(),
                            .format = formats::PARQUET,
                            .file_statistics = {.record_count = 1},
                            .location = "path/to/directory/data.parquet",
                            .encryption_dek = dek,
                            .encryption_aad_prefix = aad_prefix,
                    },
    }
                                     .set_partition_null_fingerprint("0"));

    ASSERT_EQ(1, _runtime_state->sink_commit_infos().size());
    const auto& data_file = _runtime_state->sink_commit_infos().back().iceberg_data_file;
    EXPECT_EQ(dek, data_file.file_dek);
    EXPECT_EQ(aad_prefix, data_file.aad_prefix);
}

TEST_F(IcebergChunkSinkTest, test_factory) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);

    {
        auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->column_names = {"k1", "k2"};
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::PARQUET; // iceberg sink only supports parquet
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->parquet_field_ids = {};
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        IcebergChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->column_names = {"k1", "k2"};
        sink_ctx->executor = nullptr;
        sink_ctx->format = "unknown";
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {};
        sink_ctx->parquet_field_ids = {};
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
        sink_ctx->runtime_state = _runtime_state.get();
        IcebergChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_ERROR(sink->init(&poller, nullptr, &mgr)); // format is not supported
    }
}

TEST_F(IcebergChunkSinkTest, test_factory_with_encryption) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);

    // The FE's encryption signal reaches the Parquet writer as factory options; a sink built from an
    // encrypted context must come up like any other.
    auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    sink_ctx->path = "/path/to/directory/";
    sink_ctx->column_names = {"k1", "k2"};
    sink_ctx->executor = nullptr;
    sink_ctx->format = formats::PARQUET;
    sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
    sink_ctx->options = {};
    sink_ctx->parquet_field_ids = {};
    sink_ctx->max_file_size = 1 << 30;
    sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
    sink_ctx->runtime_state = _runtime_state.get();
    sink_ctx->encryption_enabled = true;
    sink_ctx->encryption_algorithm = "AES_GCM_V1";
    sink_ctx->encryption_dek_length = 16;
    IcebergChunkSinkProvider provider(sink_ctx);
    formats::AsyncFlushStreamPoller poller;
    SinkMemoryManager mgr(nullptr, nullptr);
    ASSIGN_OR_ABORT(auto sink, provider.create_sink(0));
    EXPECT_OK(sink->init(&poller, nullptr, &mgr));
    // The options are copied for the writer, not written back into the shared context.
    EXPECT_TRUE(sink_ctx->options.empty());
}

TEST_F(IcebergChunkSinkTest, test_factory_passes_column_encoding) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);

    // Per-column dictionary and value-encoding config must be forwarded from the pipeline
    // builder's context to the Parquet writer factory.
    auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    sink_ctx->path = "/path/to/directory/";
    sink_ctx->column_names = {"k1", "k2"};
    sink_ctx->executor = nullptr;
    sink_ctx->format = formats::PARQUET;
    sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
    sink_ctx->options = {};
    sink_ctx->parquet_field_ids = {};
    sink_ctx->max_file_size = 1 << 30;
    sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_INT_DESC});
    sink_ctx->runtime_state = _runtime_state.get();
    sink_ctx->column_dictionary_enabled = {{"k2", false}};
    sink_ctx->column_encoding = {{"k2", "DELTA_BINARY_PACKED"}};
    IcebergChunkSinkProvider provider(sink_ctx);
    formats::AsyncFlushStreamPoller poller;
    SinkMemoryManager mgr(nullptr, nullptr);
    ASSIGN_OR_ABORT(auto sink, provider.create_sink(0));
    EXPECT_OK(sink->init(&poller, nullptr, &mgr));
    // The per-column maps are consumed by the factory, not written back into the shared context.
    EXPECT_EQ(1, sink_ctx->column_encoding.size());
}

TEST_F(IcebergChunkSinkTest, test_add_fails_decimal_past_declared_precision) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);

    // A cast is not needed to write a DECIMAL(9, 2) to a DECIMAL(7, 2) column, so the output keeps the source type
    const auto source_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2);
    const auto declared_type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 7, 2);
    auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    sink_ctx->path = "/path/to/directory/";
    sink_ctx->column_names = {"id", "d"};
    sink_ctx->format = formats::PARQUET;
    sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
    sink_ctx->max_file_size = 1 << 30;
    sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC, source_type});
    sink_ctx->decimal_column_types = {{"d", declared_type.to_thrift()}};
    sink_ctx->runtime_state = _runtime_state.get();
    IcebergChunkSinkProvider provider(sink_ctx);
    formats::AsyncFlushStreamPoller poller;
    SinkMemoryManager mgr(nullptr, nullptr);
    auto sink = provider.create_sink(0).value();
    ASSERT_OK(sink->init(&poller, nullptr, &mgr));

    auto id = ColumnHelper::create_column(TYPE_INT_DESC, true);
    id->append_datum(Datum(int32_t(1)));
    auto d = ColumnHelper::create_column(source_type, true);
    d->append_datum(Datum(int32_t(12345678)));
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(id), 0);
    chunk->append_column(std::move(d), 1);
    auto status = sink->add(chunk);
    ASSERT_TRUE(status.is_invalid_argument()) << status;
    EXPECT_EQ("Decimal '123456.78' is out of range. The type of 'd' is DECIMAL(7,2)", status.message());
}

// A row-delta data sub-sink still reports its file but leaves row counting to the composite sink.
TEST_F(IcebergChunkSinkTest, test_callback_without_row_count) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_spill, false);

    auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    sink_ctx->path = "/path/to/directory/";
    sink_ctx->column_names = {"k1"};
    sink_ctx->format = formats::PARQUET;
    sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
    sink_ctx->column_evaluators = ColumnSlotIdEvaluator::from_types({TypeDescriptor::from_logical_type(TYPE_INT)});
    sink_ctx->runtime_state = _runtime_state.get();
    sink_ctx->count_loaded_rows = false;
    IcebergChunkSinkProvider provider(sink_ctx);
    auto sink = provider.create_sink(0).value();
    formats::AsyncFlushStreamPoller poller;
    SinkMemoryManager mgr(nullptr, nullptr);
    ASSERT_OK(sink->init(&poller, nullptr, &mgr));
    auto chunk_sink = dynamic_cast<IcebergChunkSink*>(sink.get());
    ASSERT_NE(chunk_sink, nullptr);

    chunk_sink->callback_on_commit(CommitResult{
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

    EXPECT_EQ(_runtime_state->sink_commit_infos().size(), 1u);
    EXPECT_EQ(_runtime_state->num_rows_load_sink(), 0);
}

TEST_F(IcebergChunkSinkTest, test_factory_requires_runtime_state) {
    auto sink_ctx = std::make_shared<connector::IcebergChunkSinkContext>();
    IcebergChunkSinkProvider provider(sink_ctx);

    auto result = provider.create_sink(0);
    ASSERT_FALSE(result.ok());
    EXPECT_THAT(std::string(result.status().message()), testing::HasSubstr("requires runtime_state"));
}

// Path values must match Iceberg's human strings: floor month split and zero-padded years.
TEST_F(IcebergChunkSinkTest, test_time_transform_partition_value_before_epoch) {
    struct Case {
        std::string transform;
        int64_t ordinal;
        std::string expected;
    };
    const std::vector<Case> cases = {
            {"year", -971, "0999"},        {"year", -1, "1969"},           {"year", 0, "1970"},
            {"month", -11641, "0999-12"},  {"month", -12, "1969-01"},      {"month", -7, "1969-06"},
            {"month", -2, "1969-11"},      {"month", -1, "1969-12"},       {"month", 0, "1970-01"},
            {"month", 677, "2026-06"},     {"day", -719162, "0001-01-01"}, {"day", -354286, "0999-12-31"},
            {"day", -1, "1969-12-31"},     {"day", 20619, "2026-06-15"},   {"hour", -8502841, "0999-12-31-23"},
            {"hour", -1, "1969-12-31-23"}, {"hour", 1, "1970-01-01-01"},
    };
    for (const auto& c : cases) {
        SCOPED_TRACE(c.transform + " " + std::to_string(c.ordinal));
        auto column = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
        column->append_datum(Datum(c.ordinal));
        int8_t is_null = true;
        ASSIGN_OR_ABORT(auto value,
                        IcebergUtils::iceberg_column_value(TYPE_BIGINT_DESC, column, 0, c.transform, is_null));
        EXPECT_EQ(c.expected, value);
        EXPECT_FALSE(is_null);
    }
}

TEST_F(IcebergChunkSinkTest, test_utils) {
    int128_t val = 123;
    std::string str128 = integer_to_string(val);
    EXPECT_EQ("123", str128);
    str128 = integer_to_string(-val);
    EXPECT_EQ("-123", str128);

    {
        Columns partition_key_columns;
        ChunkPtr chunk = std::make_shared<Chunk>();
        std::vector<ChunkExtraColumnsMeta> extra_metas;
        {
            Datum datum;
            datum.set_int64(23);
            auto res = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_BIGINT_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int64(40);
            auto res = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_BIGINT_DESC, true /*useless*/, true /*useless*/});
        }
        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
                ColumnSlotIdEvaluator::from_types({TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC});
        auto chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(extra_metas, std::move(partition_key_columns));
        // Unlock during merging partition chunks into a full chunk.
        chunk->set_extra_data(chunk_extra_data);
        std::vector<int8_t> field_is_null;
        auto ret = IcebergUtils::iceberg_make_partition_name({"k1", "k2"}, partition_column_evaluators, {"day", "hour"},
                                                             chunk.get(), true, field_is_null);

        EXPECT_EQ("k1=1970-01-24/k2=1970-01-02-16/", ret.value());
        ret = IcebergUtils::iceberg_make_partition_name({"k1", "k2"}, partition_column_evaluators, {"year", "month"},
                                                        chunk.get(), true, field_is_null);
        EXPECT_EQ("k1=1993/k2=1973-05/", ret.value());
    }

    {
        Columns partition_key_columns;
        ChunkPtr chunk = std::make_shared<Chunk>();
        std::string tmp = "abc";
        std::vector<ChunkExtraColumnsMeta> extra_metas;
        {
            Datum datum;
            datum.set_slice(tmp);
            auto res = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_VARCHAR_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_date(DateValue::create(1999, 12, 31));
            auto res = ColumnHelper::create_column(TYPE_DATE_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_DATE_DESC, true /*useless*/, true /*useless*/});
        }

        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
                ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC, TYPE_DATE_DESC});

        auto chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(extra_metas, std::move(partition_key_columns));
        // Unlock during merging partition chunks into a full chunk.
        chunk->set_extra_data(chunk_extra_data);
        std::vector<int8_t> field_is_null;
        auto ret = IcebergUtils::iceberg_make_partition_name(
                {"k1", "k2"}, partition_column_evaluators, {"identity", "truncate"}, chunk.get(), true, field_is_null);
        EXPECT_EQ("k1=abc/k2=1999-12-31/", ret.value());
    }

    {
        Columns partition_key_columns;
        ChunkPtr chunk = std::make_shared<Chunk>();
        std::string tmp = "abc";
        auto time = TimestampValue::create(2023, 10, 31, 12, 0, 0);
        std::vector<ChunkExtraColumnsMeta> extra_metas;
        {
            Datum datum;
            datum.set_slice(tmp);
            auto res = ColumnHelper::create_column(TYPE_VARBINARY_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_VARBINARY_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_slice(tmp);
            auto res = ColumnHelper::create_column(TypeDescriptor::create_char_type(10), true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(
                    ChunkExtraColumnsMeta{TypeDescriptor::create_char_type(10), true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_timestamp(time);
            auto res = ColumnHelper::create_column(TYPE_DATETIME_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_DATETIME_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int8(12);
            auto res = ColumnHelper::create_column(TYPE_TINYINT_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_TINYINT_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int16(33);
            auto res = ColumnHelper::create_column(TYPE_SMALLINT_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_SMALLINT_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int32(33);
            auto res = ColumnHelper::create_column(TYPE_INT_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_INT_DESC, true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int64(33);
            auto res = ColumnHelper::create_column(TYPE_BIGINT_DESC, true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TYPE_BIGINT_DESC, true /*useless*/, true /*useless*/});
        }

        auto chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(extra_metas, std::move(partition_key_columns));
        // Unlock during merging partition chunks into a full chunk.
        chunk->set_extra_data(chunk_extra_data);
        std::vector<int8_t> field_is_null;
        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
                ColumnSlotIdEvaluator::from_types({TYPE_VARBINARY_DESC, TYPE_CHAR_DESC, TYPE_DATETIME_DESC,
                                                   TYPE_TINYINT_DESC, TYPE_INT_DESC, TYPE_BIGINT_DESC});
        auto ret = IcebergUtils::iceberg_make_partition_name(
                {"k1", "k2", "k3", "k4", "k5", "k6", "k7"}, partition_column_evaluators,
                {"bucket", "identity", "truncate", "truncate", "truncate", "truncate", "truncate"}, chunk.get(), true,
                field_is_null);
        EXPECT_EQ("k1=YWJj/k2=abc%20%20%20%20%20%20%20/k3=2023-10-31%2012%3A00%3A00/k4=12/k5=33/k6=33/k7=33/",
                  ret.value());
    }

    {
        Columns partition_key_columns;
        ChunkPtr chunk = std::make_shared<Chunk>();
        std::vector<ChunkExtraColumnsMeta> extra_metas;
        {
            Datum datum;
            datum.set_int32(1234);
            auto res = ColumnHelper::create_column(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 7, 2), true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 7, 2),
                                                        true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int64(3344);
            auto res = ColumnHelper::create_column(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2), true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2),
                                                        true /*useless*/, true /*useless*/});
        }

        {
            Datum datum;
            datum.set_int128(7893);
            auto res = ColumnHelper::create_column(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 2), true);
            res->append_datum(datum);
            auto ptr = ConstColumn::create(std::move(res), 1);
            partition_key_columns.emplace_back(ptr);
            extra_metas.push_back(ChunkExtraColumnsMeta{TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 2),
                                                        true /*useless*/, true /*useless*/});
        }

        auto chunk_extra_data = std::make_shared<ChunkExtraColumnsData>(extra_metas, std::move(partition_key_columns));
        // Unlock during merging partition chunks into a full chunk.
        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators = ColumnSlotIdEvaluator::from_types(
                {TypeDescriptor::from_logical_type(TYPE_DECIMAL32), TypeDescriptor::from_logical_type(TYPE_DECIMAL64),
                 TypeDescriptor::from_logical_type(TYPE_DECIMAL128)});
        chunk->set_extra_data(chunk_extra_data);
        std::vector<int8_t> field_is_null;
        auto ret = IcebergUtils::iceberg_make_partition_name({"k1", "k2", "k3"}, partition_column_evaluators,
                                                             {"identity", "truncate", "bucket"}, chunk.get(), true,
                                                             field_is_null);
        EXPECT_EQ("k1=12.34/k2=33.44/k3=78.93/", ret.value());
    }
}

} // namespace
} // namespace starrocks::connector
