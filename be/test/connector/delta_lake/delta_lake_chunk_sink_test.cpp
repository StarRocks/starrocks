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

#include "connector/delta_lake/delta_lake_chunk_sink.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <cstring>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "connector/common/partition_chunk_writer.h"
#include "connector/common/utils.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_output_stream.h"
#include "formats/utils.h"
#include "gen_cpp/Exprs_types.h"
#include "runtime/runtime_state.h"
#include "types/date_value.h"
#include "types/timestamp_value.h"

namespace starrocks::connector {
namespace {

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<formats::WriterAndStream>, create, (const std::string&), (const override));
};

template <typename T>
std::string plain(T value) {
    std::string bytes(sizeof(T), '\0');
    std::memcpy(bytes.data(), &value, sizeof(T));
    return bytes;
}

ColumnPtr single_value_column(const TypeDescriptor& type, const Datum& datum) {
    auto column = ColumnHelper::create_column(type, true);
    if (datum.is_null()) {
        column->append_nulls(1);
    } else {
        column->append_datum(datum);
    }
    return column;
}

class DeltaLakeChunkSinkTest : public ::testing::Test {
protected:
    std::unique_ptr<DeltaLakeChunkSink> make_sink(const std::vector<std::string>& partition_columns,
                                                  const std::vector<TypeDescriptor>& partition_types,
                                                  std::map<std::string, TypeDescriptor> stats_column_types) {
        auto location_provider = std::make_shared<LocationProvider>(kRoot, "query", 0, 0, "parquet");
        auto factory = std::make_shared<MockFileWriterFactory>();
        _factory = factory.get();
        auto writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
                BufferPartitionChunkWriterContext{{factory, location_provider, 100, partition_columns.empty()}});
        return std::make_unique<DeltaLakeChunkSink>(
                partition_columns, ColumnSlotIdEvaluator::from_types(partition_types),
                std::make_unique<BufferPartitionChunkWriterFactory>(writer_ctx), &_runtime_state,
                std::string(kRoot) + "/", std::move(stats_column_types));
    }

    static formats::FileCommitResult file_result(const std::string& location) {
        formats::FileCommitResult result;
        result.io_status = Status::OK();
        result.format = formats::PARQUET;
        result.location = location;
        result.file_statistics.record_count = 3;
        result.file_statistics.file_size = 1024;
        return result;
    }

    static constexpr const char* kRoot = "/data/warehouse/t1";
    RuntimeState _runtime_state;
    MockFileWriterFactory* _factory = nullptr;
};

TEST_F(DeltaLakeChunkSinkTest, EscapePathName) {
    EXPECT_EQ("plain value-1_x", DeltaLakeSinkUtils::escape_path_name("plain value-1_x"));
    EXPECT_EQ("a%2Fb%3Dc%25d%3A", DeltaLakeSinkUtils::escape_path_name("a/b=c%d:"));
    EXPECT_EQ("%01%7F%5B%5D%7B%5E%22%23%27%2A%3F%5C", DeltaLakeSinkUtils::escape_path_name("\x01\x7F[]{^\"#'*?\\"));
    EXPECT_EQ("caf\xC3\xA9", DeltaLakeSinkUtils::escape_path_name("caf\xC3\xA9"));
}

TEST_F(DeltaLakeChunkSinkTest, PartitionValue) {
    auto text = [](const TypeDescriptor& type, const Datum& datum) {
        return DeltaLakeSinkUtils::partition_value(type, single_value_column(type, datum), 0);
    };
    ASSIGN_OR_ABORT(auto int_value, text(TYPE_INT_DESC, Datum(int32_t(-42))));
    EXPECT_EQ("-42", int_value.value());
    ASSIGN_OR_ABORT(auto bool_value, text(TypeDescriptor(TYPE_BOOLEAN), Datum(uint8_t(1))));
    EXPECT_EQ("true", bool_value.value());
    ASSIGN_OR_ABORT(auto date_value,
                    text(TypeDescriptor(TYPE_DATE), Datum(DateValue::from_days_since_unix_epoch(19000))));
    EXPECT_EQ("2022-01-08", date_value.value());
    ASSIGN_OR_ABORT(auto decimal_value,
                    text(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 10, 2), Datum(int64_t(12345))));
    EXPECT_EQ("123.45", decimal_value.value());
    ASSIGN_OR_ABORT(auto string_value, text(TYPE_VARCHAR_DESC, Datum(Slice("a/b"))));
    EXPECT_EQ("a/b", string_value.value());

    ASSIGN_OR_ABORT(auto null_value, text(TYPE_INT_DESC, Datum()));
    EXPECT_FALSE(null_value.has_value());
    // The Delta protocol reads an empty partition value as null.
    ASSIGN_OR_ABORT(auto empty_value, text(TYPE_VARCHAR_DESC, Datum(Slice(""))));
    EXPECT_FALSE(empty_value.has_value());

    EXPECT_FALSE(text(TypeDescriptor(TYPE_DOUBLE), Datum(1.5)).ok());
}

TEST_F(DeltaLakeChunkSinkTest, PartitionValueOfNarrowAndWideTypes) {
    auto text = [](const TypeDescriptor& type, const Datum& datum) {
        return DeltaLakeSinkUtils::partition_value(type, single_value_column(type, datum), 0);
    };
    ASSIGN_OR_ABORT(auto tinyint_value, text(TypeDescriptor(TYPE_TINYINT), Datum(int8_t(-7))));
    EXPECT_EQ("-7", tinyint_value.value());
    ASSIGN_OR_ABORT(auto smallint_value, text(TypeDescriptor(TYPE_SMALLINT), Datum(int16_t(300))));
    EXPECT_EQ("300", smallint_value.value());
    ASSIGN_OR_ABORT(auto bigint_value, text(TypeDescriptor(TYPE_BIGINT), Datum(int64_t(9000000000L))));
    EXPECT_EQ("9000000000", bigint_value.value());
    ASSIGN_OR_ABORT(auto false_value, text(TypeDescriptor(TYPE_BOOLEAN), Datum(uint8_t(0))));
    EXPECT_EQ("false", false_value.value());
    ASSIGN_OR_ABORT(auto datetime_value,
                    text(TypeDescriptor(TYPE_DATETIME), Datum(TimestampValue::create(2024, 3, 4, 5, 6, 7))));
    EXPECT_EQ("2024-03-04 05:06:07", datetime_value.value());
    ASSIGN_OR_ABORT(auto decimal32_value,
                    text(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2), Datum(int32_t(-105))));
    EXPECT_EQ("-1.05", decimal32_value.value());
    ASSIGN_OR_ABORT(auto decimal128_value,
                    text(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 2), Datum(int128_t(-5))));
    EXPECT_EQ("-0.05", decimal128_value.value());
    // A value past 64 bits keeps its high half.
    ASSIGN_OR_ABORT(auto wide_value, text(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 0),
                                          Datum((int128_t(1) << 64) + 5)));
    EXPECT_EQ("18446744073709551621", wide_value.value());
}

TEST_F(DeltaLakeChunkSinkTest, AddSendsRowsToThePartitionWriter) {
    // The mock factory fails the file create, which proves where each chunk was routed.
    auto chunk_of = [](const std::vector<std::optional<std::string>>& values) {
        auto column = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
        for (const auto& value : values) {
            if (value.has_value()) {
                column->append_datum(Datum(Slice(*value)));
            } else {
                column->append_nulls(1);
            }
        }
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(std::move(column), 0);
        return chunk;
    };
    auto fail_create = [this](std::vector<std::string>* paths) {
        EXPECT_CALL(*_factory, create(testing::_))
                .WillRepeatedly([paths](const std::string& path) -> StatusOr<formats::WriterAndStream> {
                    paths->push_back(path);
                    return Status::InternalError("no writer in the test");
                });
    };

    // Unpartitioned: the chunk goes to the root directory writer.
    {
        auto sink = make_sink({}, {}, {});
        std::vector<std::string> paths;
        fail_create(&paths);
        EXPECT_FALSE(sink->add(chunk_of({std::string("a")})).ok());
        EXPECT_EQ(1, paths.size());
    }
    // An empty chunk writes nothing, so no empty file is committed.
    {
        auto sink = make_sink({}, {}, {});
        std::vector<std::string> paths;
        fail_create(&paths);
        EXPECT_OK(sink->add(chunk_of({})));
        EXPECT_TRUE(paths.empty());
    }
    // An empty chunk of a partitioned table writes nothing either.
    {
        auto sink = make_sink({"k"}, {TYPE_VARCHAR_DESC}, {});
        std::vector<std::string> paths;
        fail_create(&paths);
        EXPECT_OK(sink->add(chunk_of({})));
        EXPECT_TRUE(paths.empty());
    }
    // One partition in the whole chunk: one writer, in that partition's directory.
    {
        auto sink = make_sink({"k"}, {TYPE_VARCHAR_DESC}, {});
        std::vector<std::string> paths;
        fail_create(&paths);
        EXPECT_FALSE(sink->add(chunk_of({std::string("x"), std::string("x")})).ok());
        ASSERT_EQ(1, paths.size());
        EXPECT_NE(std::string::npos, paths[0].find("/k=x/"));
    }
    // NULL and 'null' in one chunk are split into their own partitions, in directory order: the NULL
    // directory sorts first, while an unsplit chunk would go to the first row's directory, k=null.
    {
        auto sink = make_sink({"k"}, {TYPE_VARCHAR_DESC}, {});
        std::vector<std::string> paths;
        fail_create(&paths);
        EXPECT_FALSE(sink->add(chunk_of({std::string("null"), std::nullopt})).ok());
        ASSERT_FALSE(paths.empty());
        EXPECT_NE(std::string::npos, paths[0].find("/k=__HIVE_DEFAULT_PARTITION__/"));
    }
}

TEST_F(DeltaLakeChunkSinkTest, StatsBound) {
    auto bound = [](const TypeDescriptor& type, const std::string& value, bool is_max = false) {
        return DeltaLakeSinkUtils::stats_bound(type, value, is_max);
    };
    EXPECT_EQ("-7", bound(TYPE_INT_DESC, plain<int32_t>(-7)));
    EXPECT_EQ("-7", bound(TypeDescriptor(TYPE_SMALLINT), plain<int32_t>(-7)));
    EXPECT_EQ("9000000000", bound(TypeDescriptor(TYPE_BIGINT), plain<int64_t>(9000000000L)));
    EXPECT_EQ("2022-01-08", bound(TypeDescriptor(TYPE_DATE), plain<int32_t>(19000)));
    EXPECT_EQ("-1.05", bound(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2), plain<int32_t>(-105)));
    EXPECT_EQ("12.345", bound(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 3), plain<int64_t>(12345)));
    // DECIMAL128 is a big-endian two's complement FIXED_LEN_BYTE_ARRAY.
    EXPECT_EQ("-0.01", bound(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 2),
                             std::string("\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF", 16)));
    EXPECT_EQ("2.56", bound(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 2), std::string("\x01\x00", 2)));

    // A bound of the wrong width is not trusted.
    EXPECT_FALSE(bound(TYPE_INT_DESC, plain<int64_t>(1)).has_value());
    // Floating point and timestamp bounds are left out.
    EXPECT_FALSE(bound(TypeDescriptor(TYPE_DOUBLE), plain<double>(1.0)).has_value());
    EXPECT_FALSE(bound(TypeDescriptor(TYPE_FLOAT), plain<float>(1.0)).has_value());
    EXPECT_FALSE(bound(TypeDescriptor(TYPE_DATETIME), plain<int64_t>(1)).has_value());
    EXPECT_FALSE(bound(TypeDescriptor(TYPE_BOOLEAN), std::string("\x01", 1)).has_value());
}

TEST_F(DeltaLakeChunkSinkTest, StringStatsBoundTruncation) {
    const std::string exact(32, 'a');
    EXPECT_EQ(exact, DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, exact, false));
    EXPECT_EQ(exact, DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, exact, true));

    // 33 characters: the prefix is still a lower bound, but no upper bound is reported.
    const std::string longer = exact + "b";
    EXPECT_EQ(exact, DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, longer, false));
    EXPECT_FALSE(DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, longer, true).has_value());

    // Characters are counted, not bytes: 32 two-byte characters fit.
    std::string wide;
    for (int i = 0; i < 32; i++) {
        wide += "\xC3\xA9";
    }
    EXPECT_EQ(wide, DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, wide, true));
    EXPECT_EQ(wide, DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, wide + "\xC3\xA9", false));

    // Bytes that are not UTF-8 cannot be written to the JSON log as they are.
    EXPECT_FALSE(DeltaLakeSinkUtils::stats_bound(TYPE_VARCHAR_DESC, std::string("\xFF\xFE", 2), false).has_value());
}

TEST_F(DeltaLakeChunkSinkTest, MakeDataFileUnpartitioned) {
    auto sink = make_sink({}, {},
                          {{"id", TYPE_INT_DESC},
                           {"name", TYPE_VARCHAR_DESC},
                           {"score", TypeDescriptor(TYPE_DOUBLE)},
                           {"count_less", TYPE_INT_DESC},
                           {"missing", TYPE_INT_DESC}});
    auto result = file_result(std::string(kRoot) + "/query_0_0_0.parquet");
    std::map<std::string, formats::FileColumnStatistics> by_name;
    by_name["id"] = {
            .value_count = 3, .null_count = 1, .min_value = plain<int32_t>(-3), .max_value = plain<int32_t>(7)};
    by_name["name"] = {.value_count = 3, .null_count = 0, .min_value = "a", .max_value = "zz"};
    by_name["score"] = {
            .value_count = 3, .null_count = 2, .min_value = plain<double>(1), .max_value = plain<double>(2)};
    by_name["not_requested"] = {.value_count = 3, .null_count = 0};
    by_name["count_less"] = {.min_value = plain<int32_t>(1), .max_value = plain<int32_t>(2)};
    result.file_statistics.column_statistics_by_name = by_name;

    ASSIGN_OR_ABORT(auto data_file, sink->make_data_file(result));
    EXPECT_EQ("query_0_0_0.parquet", data_file.path);
    EXPECT_EQ(1024, data_file.file_size_in_bytes);
    EXPECT_EQ(3, data_file.record_count);
    EXPECT_FALSE(data_file.__isset.partition_values);

    // Statistics come in column name order; a column without statistics in the file is left out.
    ASSERT_EQ(4, data_file.column_stats.size());
    // A column without counts keeps its bounds and leaves the null count unset.
    const auto& count_less = data_file.column_stats[0];
    EXPECT_EQ("count_less", count_less.name);
    EXPECT_FALSE(count_less.__isset.null_count);
    EXPECT_EQ("1", count_less.min_value);
    EXPECT_EQ("2", count_less.max_value);
    const auto& id = data_file.column_stats[1];
    EXPECT_EQ("id", id.name);
    EXPECT_EQ(1, id.null_count);
    EXPECT_EQ("-3", id.min_value);
    EXPECT_EQ("7", id.max_value);
    const auto& name = data_file.column_stats[2];
    EXPECT_EQ("name", name.name);
    EXPECT_EQ("a", name.min_value);
    EXPECT_EQ("zz", name.max_value);
    const auto& score = data_file.column_stats[3];
    EXPECT_EQ("score", score.name);
    EXPECT_EQ(2, score.null_count);
    EXPECT_FALSE(score.__isset.min_value);
    EXPECT_FALSE(score.__isset.max_value);

    // A file outside the table location cannot be committed.
    EXPECT_FALSE(sink->make_data_file(file_result("/data/other/query_0_0_0.parquet")).ok());
}

TEST_F(DeltaLakeChunkSinkTest, MakeDataFilePartitioned) {
    auto sink = make_sink({"region", "day"}, {TYPE_VARCHAR_DESC, TYPE_INT_DESC}, {});
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(single_value_column(TYPE_VARCHAR_DESC, Datum(Slice("us/east"))), 0);
    chunk->append_column(single_value_column(TYPE_INT_DESC, Datum()), 1);
    ASSIGN_OR_ABORT(auto partition_dir, sink->resolve_partition(chunk->columns(), 0));
    EXPECT_EQ("region=us%2Feast/day=__HIVE_DEFAULT_PARTITION__/", partition_dir);

    ASSIGN_OR_ABORT(auto data_file, sink->make_data_file(file_result(std::string(kRoot) + "/" + partition_dir +
                                                                     "query_0_0_0.parquet")));
    EXPECT_EQ(partition_dir + "query_0_0_0.parquet", data_file.path);
    ASSERT_EQ(2, data_file.partition_values.size());
    EXPECT_EQ("region", data_file.partition_values[0].name);
    EXPECT_FALSE(data_file.partition_values[0].is_null);
    EXPECT_EQ("us/east", data_file.partition_values[0].value);
    EXPECT_EQ("day", data_file.partition_values[1].name);
    EXPECT_TRUE(data_file.partition_values[1].is_null);
    EXPECT_FALSE(data_file.partition_values[1].__isset.value);
    EXPECT_TRUE(data_file.column_stats.empty());

    // A file under a directory the sink did not write to has no partition values.
    EXPECT_FALSE(sink->make_data_file(file_result(std::string(kRoot) + "/region=eu/day=1/query_0_0_0.parquet")).ok());
}

TEST_F(DeltaLakeChunkSinkTest, NullAndLookalikeValuesGetTheirOwnPartitions) {
    auto sink = make_sink({"k"}, {TYPE_VARCHAR_DESC}, {});
    auto column = ColumnHelper::create_column(TYPE_VARCHAR_DESC, true);
    column->append_nulls(1);
    column->append_datum(Datum(Slice("null")));
    column->append_datum(Datum(Slice("__HIVE_DEFAULT_PARTITION__")));
    column->append_nulls(1);
    Columns columns{std::move(column)};

    // The exchange may hand over NULL and 'null' in one chunk; the sink must see two partitions.
    EXPECT_FALSE(DeltaLakeChunkSink::same_partition_as_first_row(columns, 4));
    EXPECT_FALSE(DeltaLakeChunkSink::same_partition_as_first_row(columns, 2));

    ASSIGN_OR_ABORT(auto null_dir, sink->resolve_partition(columns, 0));
    ASSIGN_OR_ABORT(auto null_text_dir, sink->resolve_partition(columns, 1));
    ASSIGN_OR_ABORT(auto lookalike_dir, sink->resolve_partition(columns, 2));
    ASSIGN_OR_ABORT(auto second_null_dir, sink->resolve_partition(columns, 3));
    EXPECT_EQ("k=__HIVE_DEFAULT_PARTITION__/", null_dir);
    EXPECT_EQ("k=null/", null_text_dir);
    EXPECT_EQ("k=%5F_HIVE_DEFAULT_PARTITION__/", lookalike_dir);
    EXPECT_EQ(null_dir, second_null_dir);

    // Each directory keeps its own partition values.
    ASSIGN_OR_ABORT(auto lookalike_file,
                    sink->make_data_file(file_result(std::string(kRoot) + "/" + lookalike_dir + "f.parquet")));
    ASSERT_EQ(1, lookalike_file.partition_values.size());
    EXPECT_FALSE(lookalike_file.partition_values[0].is_null);
    EXPECT_EQ("__HIVE_DEFAULT_PARTITION__", lookalike_file.partition_values[0].value);
    ASSIGN_OR_ABORT(auto null_file,
                    sink->make_data_file(file_result(std::string(kRoot) + "/" + null_dir + "f.parquet")));
    EXPECT_TRUE(null_file.partition_values[0].is_null);
}

TEST_F(DeltaLakeChunkSinkTest, PartitionDirValue) {
    EXPECT_EQ("__HIVE_DEFAULT_PARTITION__", DeltaLakeSinkUtils::partition_dir_value(std::nullopt));
    EXPECT_EQ("%5F_HIVE_DEFAULT_PARTITION__",
              DeltaLakeSinkUtils::partition_dir_value(std::string("__HIVE_DEFAULT_PARTITION__")));
    EXPECT_EQ("a%2Fb", DeltaLakeSinkUtils::partition_dir_value(std::string("a/b")));
}

TEST_F(DeltaLakeChunkSinkTest, CallbackOnCommitAddsCommitInfo) {
    auto sink = make_sink({}, {}, {});
    sink->init_profile();
    sink->callback_on_commit(CommitResult{.file_result = file_result(std::string(kRoot) + "/f.parquet")});
    EXPECT_EQ(3, _runtime_state.num_rows_load_sink());
    ASSERT_EQ(1, _runtime_state.sink_commit_infos().size());
    const auto& info = _runtime_state.sink_commit_infos()[0];
    ASSERT_TRUE(info.__isset.delta_lake_data_file);
    EXPECT_EQ("f.parquet", info.delta_lake_data_file.path);
    EXPECT_OK(sink->status());

    // A file whose commit info cannot be built fails the sink instead of being dropped silently.
    sink->callback_on_commit(CommitResult{.file_result = file_result("/data/other/f.parquet")});
    EXPECT_EQ(1, _runtime_state.sink_commit_infos().size());
    EXPECT_FALSE(sink->status().ok());
}

TEST_F(DeltaLakeChunkSinkTest, ProviderRejectsUnknownStatsColumn) {
    auto ctx = std::make_shared<DeltaLakeChunkSinkContext>();
    ctx->path = std::string(kRoot) + "/";
    ctx->data_column_names = {"id"};
    ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
    ctx->stats_column_names = {"id"};
    ctx->compression_type = TCompressionType::NO_COMPRESSION;
    ctx->runtime_state = &_runtime_state;
    ASSERT_OK(DeltaLakeChunkSinkProvider(ctx).create_sink(0).status());

    ctx->stats_column_names = {"id", "part"};
    EXPECT_FALSE(DeltaLakeChunkSinkProvider(ctx).create_sink(0).ok());
}

TExpr int_literal_expr(int64_t value) {
    TTypeNode type_node;
    type_node.__set_type(TTypeNodeType::SCALAR);
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BIGINT);
    type_node.__set_scalar_type(scalar_type);
    TTypeDesc type_desc;
    type_desc.__set_types({type_node});

    TIntLiteral literal;
    literal.__set_value(value);
    TExprNode node;
    node.__set_node_type(TExprNodeType::INT_LITERAL);
    node.__set_type(type_desc);
    node.__set_num_children(0);
    node.__set_int_literal(literal);
    node.__set_is_nullable(false);

    TExpr expr;
    expr.__set_nodes({node});
    return expr;
}

// The pipeline builder hands over expression evaluators that nothing has initialized yet.
TEST_F(DeltaLakeChunkSinkTest, ProviderTakesStatsTypesFromUninitializedExpressions) {
    auto ctx = std::make_shared<DeltaLakeChunkSinkContext>();
    ctx->path = std::string(kRoot) + "/";
    ctx->data_column_names = {"id"};
    ctx->data_column_evaluators = ColumnExprEvaluator::from_exprs({int_literal_expr(1)}, &_runtime_state);
    ctx->stats_column_names = {"id"};
    ctx->compression_type = TCompressionType::NO_COMPRESSION;
    ctx->runtime_state = &_runtime_state;

    ASSIGN_OR_ABORT(auto sink, DeltaLakeChunkSinkProvider(ctx).create_sink(0));
    auto* delta_sink = static_cast<DeltaLakeChunkSink*>(sink.get());
    ASSERT_EQ(1, delta_sink->_stats_column_types.size());
    EXPECT_EQ(TYPE_BIGINT, delta_sink->_stats_column_types.at("id").type);
}

TEST_F(DeltaLakeChunkSinkTest, PartitionValueRejectsInvalidUtf8) {
    const std::string invalid(
            "\xFF"
            "A",
            2);
    EXPECT_FALSE(DeltaLakeSinkUtils::partition_value(TYPE_VARCHAR_DESC,
                                                     single_value_column(TYPE_VARCHAR_DESC, Datum(Slice(invalid))), 0)
                         .ok());

    auto sink = make_sink({"k"}, {TYPE_VARCHAR_DESC}, {});
    auto column = single_value_column(TYPE_VARCHAR_DESC, Datum(Slice(invalid)));
    auto st = sink->resolve_partition(Columns{column}, 0).status();
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();
    EXPECT_NE(std::string::npos, st.to_string().find("partition column k")) << st.to_string();
}

} // namespace
} // namespace starrocks::connector
