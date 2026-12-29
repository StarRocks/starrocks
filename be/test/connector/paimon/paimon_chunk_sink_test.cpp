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

#include "connector/hive/paimon/paimon_chunk_sink.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <gtest/gtest.h>
#include <paimon/bucket/bucket_id_calculator.h>
#include <paimon/commit_context.h>
#include <paimon/commit_message.h>
#include <paimon/file_store_commit.h>
#include <paimon/memory/memory_pool.h>
#include <parquet/column_reader.h>
#include <parquet/file_reader.h>

#include <chrono>
#include <filesystem>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "base/testutil/assert.h"
#include "base/uid_util.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "common/thread/priority_thread_pool.hpp"
#include "connector/hive/paimon/paimon_cpp_loader.h"
#include "connector_primitive/sink_memory_manager.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "exprs/paimon_functions.h"
#include "fs/fs.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {

TExpr slot_expr(int slot, const TypeDescriptor& type) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::SLOT_REF);
    node.__set_type(type.to_thrift());
    node.__set_num_children(0);
    node.__set_output_scale(0);
    node.__set_is_nullable(true);
    TSlotRef ref;
    ref.__set_slot_id(slot);
    ref.__set_tuple_id(0);
    node.__set_slot_ref(ref);
    TExpr expr;
    expr.__set_nodes({node});
    return expr;
}

class PaimonChunkSinkTest : public ::testing::Test {
protected:
    void SetUp() override {
        root = std::filesystem::absolute("./ut_dir/paimon_chunk_sink_" + generate_uuid_string()).string();
        fs = FileSystem::Default();
        ASSERT_OK(fs->create_dir_recursive(root + "/schema"));
        state.init_instance_mem_tracker();
        executor = std::make_unique<PriorityThreadPool>("paimon_sink_test", 1, 8);
    }
    void TearDown() override {
        executor.reset();
        ASSERT_OK(fs->delete_dir_recursive(root));
    }

    std::shared_ptr<connector::PaimonChunkSinkContext> context(bool fixed = false, bool partitioned = false,
                                                               bool primary_key = false) {
        auto ctx = std::make_shared<connector::PaimonChunkSinkContext>();
        auto& sink = ctx->sink;
        const int bucket_count = primary_key ? 1 : (fixed ? 8 : -1);
        const std::vector<std::string> primary_keys =
                primary_key ? std::vector<std::string>{"id"} : std::vector<std::string>{};
        sink.__set_writer_protocol_version(1);
        sink.__set_location(root);
        sink.__set_table_identity("db.table");
        sink.__set_schema_id(0);
        sink.__set_column_names(partitioned ? std::vector<std::string>{"id", "p"} : std::vector<std::string>{"id"});
        sink.__set_partition_columns(partitioned ? std::vector<std::string>{"p"} : std::vector<std::string>{});
        sink.__set_bucket_columns(primary_keys); // Append tables default to an empty bucket key.
        sink.__set_primary_key_columns(primary_keys);
        sink.__set_bucket_count(bucket_count);
        sink.__set_options({{"bucket", std::to_string(bucket_count)}, {"file.format", "parquet"}});
        sink.__set_commit_user("starrocks-unit-test");
        sink.__set_operation_id("op-1");
        sink.__set_overwrite_mode("APPEND");
        sink.__set_time_zone("UTC");
        sink.__set_cloud_configuration(TCloudConfiguration{});
        if (bucket_count > 0) {
            sink.__set_routing_bucket_slot_id(99);
            sink.__set_bucket_routed(true);
        }
        std::string fields =
                primary_key ? R"({"id":0,"name":"id","type":"INT NOT NULL"})" : R"({"id":0,"name":"id","type":"INT"})";
        if (partitioned) fields += R"(,{"id":1,"name":"p","type":"STRING"})";
        const std::string schema =
                "{\"version\":3,\"id\":0,\"fields\":[" + fields + "],\"highestFieldId\":" + (partitioned ? "1" : "0") +
                ",\"partitionKeys\":" + (partitioned ? "[\"p\"]" : "[]") +
                ",\"primaryKeys\":" + (primary_key ? "[\"id\"]" : "[]") + ",\"options\":{\"bucket\":\"" +
                std::to_string(bucket_count) + "\",\"file.format\":\"parquet\"},\"timeMillis\":0}";
        sink.__set_schema_json(schema);
        WritableFileOptions writable_options;
        writable_options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
        auto file = fs->new_writable_file(writable_options, root + "/schema/schema-0");
        EXPECT_TRUE(file.ok());
        if (file.ok()) {
            EXPECT_OK(file.value()->append(schema));
            EXPECT_OK(file.value()->close());
        }
        ctx->output_exprs = {slot_expr(0, TypeDescriptor(TYPE_INT))};
        if (partitioned) ctx->output_exprs.push_back(slot_expr(1, TypeDescriptor(TYPE_VARCHAR)));
        ctx->runtime_state = &state;
        ctx->executor = executor.get();
        return ctx;
    }

    ChunkPtr chunk(const std::vector<int32_t>& values) {
        auto chunk = std::make_shared<Chunk>();
        auto ids = Int32Column::create();
        for (auto value : values) ids->append(value);
        chunk->append_column(std::move(ids), 0);
        return chunk;
    }

    bool await(connector::PaimonChunkSink& sink) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!sink.is_finished() && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        return sink.is_finished();
    }

    std::string root;
    FileSystem* fs = nullptr;
    RuntimeState state;
    RuntimeProfile profile{"PaimonChunkSinkTest"};
    connector::SinkMemoryManager manager{nullptr, nullptr};
    std::unique_ptr<PriorityThreadPool> executor;
};

TEST_F(PaimonChunkSinkTest, EmptyDriverReportsVersionedTerminalProducerAndNoSnapshot) {
    auto ctx = context();
    connector::PaimonChunkSink sink(ctx, 3);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    ASSERT_OK(sink.status());
    ASSERT_EQ(1, state.sink_commit_infos().size());
    const auto& info = state.sink_commit_infos()[0].paimon_commit_info;
    EXPECT_TRUE(info.prepare_complete);
    EXPECT_EQ(print_id(state.fragment_instance_id()) + ":3", info.producer_id);
    EXPECT_EQ(0, info.attempt_id);
    EXPECT_EQ(12, info.serializer_version);
    EXPECT_EQ(0, info.row_count);
    EXPECT_EQ(std::string(4, '\0'), info.commit_messages); // SerializeList: big-endian count, no version prefix.
    EXPECT_TRUE(info.owned_files.empty());
    EXPECT_EQ(0, state.num_rows_load_sink());
    EXPECT_EQ(0, COUNTER_VALUE(profile.get_counter("NativeBackgroundThreads")));
    EXPECT_EQ(0, COUNTER_VALUE(profile.get_counter("PaimonWriteBatches")));
    EXPECT_FALSE(std::filesystem::exists(root + "/snapshot"));
    ASSERT_OK(sink.finish()); // one-shot and idempotent at connector lifecycle boundary
    EXPECT_EQ(1, state.sink_commit_infos().size());
}

TEST_F(PaimonChunkSinkTest, WriteModesPrepareNativeFiles) {
    for (const auto mode : {TPaimonOverwriteMode::APPEND, TPaimonOverwriteMode::FULL, TPaimonOverwriteMode::STATIC,
                            TPaimonOverwriteMode::DYNAMIC}) {
        auto ctx = context(false, true);
        ctx->sink.__isset.overwrite_mode = false;
        ctx->sink.__set_write_mode(mode);
        connector::PaimonChunkSink sink(ctx, 0);
        ASSERT_OK(sink.init(nullptr, &profile, &manager));
        auto rows = chunk({1});
        auto partition = BinaryColumn::create();
        partition->append(Slice("p"));
        rows->append_column(std::move(partition), 1);
        ASSERT_OK(sink.add(rows));
        ASSERT_OK(sink.finish());
        ASSERT_TRUE(await(sink));
        ASSERT_OK(sink.status());
    }
}

TEST_F(PaimonChunkSinkTest, PrimaryKeyAppendContinuesSequenceAndOverwriteStartsFresh) {
    auto ctx = context(true, false, true);
    ctx->sink.__isset.overwrite_mode = false;
    auto prepare = [&](TPaimonOverwriteMode::type mode, int64_t& sequence) {
        ctx->sink.__set_write_mode(mode);
        auto rows = chunk({1});
        auto route = Int32Column::create();
        route->append(0); // A single fixed bucket always routes to bucket 0.
        rows->append_column(std::move(route), 99);
        const auto previous_reports = state.sink_commit_infos().size();
        connector::PaimonChunkSink sink(ctx, 0);
        ASSERT_OK(sink.init(nullptr, &profile, &manager));
        ASSERT_OK(sink.add(rows));
        ASSERT_OK(sink.finish());
        ASSERT_TRUE(await(sink));
        ASSERT_OK(sink.status());
        ASSERT_EQ(previous_reports + 1, state.sink_commit_infos().size());
        const auto& files = state.sink_commit_infos().back().paimon_commit_info.owned_files;
        ASSERT_EQ(1, files.size());
        auto file = parquet::ParquetFileReader::OpenFile(files.front(), false);
        const int index = file->metadata()->schema()->ColumnIndex("_SEQUENCE_NUMBER");
        ASSERT_GE(index, 0);
        auto column = file->RowGroup(0)->Column(index);
        ASSERT_EQ(parquet::Type::INT64, column->type());
        int64_t values_read = 0;
        auto* reader = static_cast<parquet::Int64Reader*>(column.get());
        ASSERT_EQ(1, reader->ReadBatch(1, nullptr, nullptr, &sequence, &values_read));
        ASSERT_EQ(1, values_read);
    };

    int64_t original_sequence = 0;
    ASSERT_NO_FATAL_FAILURE(prepare(TPaimonOverwriteMode::APPEND, original_sequence));
    const auto& info = state.sink_commit_infos().back().paimon_commit_info;
    EXPECT_EQ(12, info.serializer_version);
    auto messages = paimon::CommitMessage::DeserializeList(info.serializer_version, info.commit_messages.data(),
                                                           info.commit_messages.size(), paimon::GetDefaultPool());
    ASSERT_TRUE(messages.ok()) << messages.status().ToString();
    auto v13_messages =
            paimon::CommitMessage::DeserializeList(paimon::CommitMessage::CurrentVersion(), info.commit_messages.data(),
                                                   info.commit_messages.size(), paimon::GetDefaultPool());
    ASSERT_TRUE(v13_messages.ok()) << v13_messages.status().ToString();
    auto commit_context = paimon::CommitContextBuilder(root, ctx->sink.commit_user).Finish();
    ASSERT_TRUE(commit_context.ok()) << commit_context.status().ToString();
    auto committer = paimon::FileStoreCommit::Create(std::move(commit_context).value());
    ASSERT_TRUE(committer.ok()) << committer.status().ToString();
    auto status = committer.value()->Commit(messages.value());
    ASSERT_TRUE(status.ok()) << status.ToString();

    int64_t append_sequence = 0;
    int64_t overwrite_sequence = 0;
    ASSERT_NO_FATAL_FAILURE(prepare(TPaimonOverwriteMode::APPEND, append_sequence));
    ASSERT_NO_FATAL_FAILURE(prepare(TPaimonOverwriteMode::FULL, overwrite_sequence));
    EXPECT_EQ(original_sequence + 1, append_sequence);
    EXPECT_EQ(original_sequence, overwrite_sequence);
}

TEST_F(PaimonChunkSinkTest, RejectsConflictingOverwriteModes) {
    auto ctx = context();
    ctx->sink.__set_write_mode(TPaimonOverwriteMode::FULL);
    connector::PaimonChunkSink sink(ctx, 0);
    auto status = sink.init(nullptr, &profile, &manager);
    ASSERT_TRUE(status.is_invalid_argument()) << status;
    EXPECT_EQ("Conflicting Paimon overwrite modes", status.message());
}

TEST_F(PaimonChunkSinkTest, FullRowsGroupedByActualPartitionAndPreparedFilesSurviveLateCancellation) {
    auto ctx = context(false, true);
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    auto rows = chunk({1, 2, 3, 4});
    auto strings = BinaryColumn::create();
    for (const auto& value : {"a/b=c%", "", "a/b=c%", "中文"}) strings->append(Slice(value));
    auto nulls = NullColumn::create();
    for (uint8_t value : {0, 1, 0, 0}) nulls->append(value);
    rows->append_column(NullableColumn::create(std::move(strings), std::move(nulls)), 1);
    ASSERT_OK(sink.add(rows));
    EXPECT_EQ(3, COUNTER_VALUE(profile.get_counter("PaimonWriteBatches")));
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    ASSERT_OK(sink.status());
    ASSERT_EQ(1, state.sink_commit_infos().size());
    const auto& info = state.sink_commit_infos()[0].paimon_commit_info;
    EXPECT_EQ(4, info.row_count);
    EXPECT_EQ(4, state.num_rows_load_sink());
    ASSERT_FALSE(info.owned_files.empty());
    auto pool = paimon::GetDefaultPool();
    EXPECT_EQ(12, info.serializer_version);
    auto messages = paimon::CommitMessage::DeserializeList(info.serializer_version, info.commit_messages.data(),
                                                           info.commit_messages.size(), pool);
    ASSERT_TRUE(messages.ok());
    auto v13_messages = paimon::CommitMessage::DeserializeList(
            paimon::CommitMessage::CurrentVersion(), info.commit_messages.data(), info.commit_messages.size(), pool);
    ASSERT_TRUE(v13_messages.ok());
    EXPECT_EQ(3, messages.value().size());
    EXPECT_TRUE(std::filesystem::exists(root + "/p=a%2Fb%3Dc%25"));
    EXPECT_TRUE(std::filesystem::exists(root + "/p=__DEFAULT_PARTITION__"));
    EXPECT_FALSE(std::filesystem::exists(root + "/snapshot"));
    state.set_is_cancelled(true);
    sink.rollback(); // FE may already have committed. Never locally delete after handoff.
    for (const auto& path : info.owned_files) EXPECT_TRUE(std::filesystem::exists(path));
}

TEST_F(PaimonChunkSinkTest, NativeFixedBucketRoutingMatchesPublicCalculatorAndChecksRouteColumn) {
    auto ctx = context(true);
    auto rows = chunk({1, 2, 100});
    ObjectPool pool;
    auto* expr = pool.add(new ExprContext(pool.add(new ColumnRef(TypeDescriptor(TYPE_INT), 0))));
    ASSERT_OK(ExprExecutor::prepare(expr, &state));
    ASSERT_OK(ExprExecutor::open(expr, &state));
    std::unique_ptr<PaimonBucketCalculator> calculator(starrocks_paimon_bucket_calculator_v1());
    ASSERT_NE(nullptr, calculator);
    ASSERT_OK(calculator->init(
            R"({"version":1,"bucket_count":8,"is_pk":false,"algorithm":"default","time_zone":"UTC","memory_limit":"268435456","fields":[]})",
            TypeDescriptor::create_struct_type({"dummy"}, {TypeDescriptor(TYPE_INT)}), nullptr));
    auto routed = calculator->calculate(StructColumn::create(Columns{rows->get_column_by_slot_id(0)}, {"dummy"}));
    ASSERT_TRUE(routed.ok()) << routed.status();
    auto native_pool = paimon::GetDefaultPool();
    auto calc = paimon::BucketIdCalculator::Create(false, 8, native_pool);
    ASSERT_TRUE(calc.ok());
    auto empty = arrow::RecordBatch::Make(arrow::schema({}), 3, std::vector<std::shared_ptr<arrow::Array>>{});
    ArrowArray array{};
    ArrowSchema schema{};
    ASSERT_TRUE(arrow::ExportRecordBatch(*empty, &array, &schema).ok());
    std::vector<int32_t> expected(3);
    ASSERT_TRUE(calc.value()->CalculateBucketIds(&array, &schema, expected.data()).ok());
    for (size_t i = 0; i < expected.size(); ++i) EXPECT_EQ(expected[i], routed.value()->get(i).get_int32());
    auto route = Int32Column::create();
    for (auto id : expected) route->append(id);
    rows->append_column(std::move(route), 99);
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    ASSERT_OK(sink.add(rows));
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    ASSERT_OK(sink.status());
    EXPECT_EQ(3, state.sink_commit_infos()[0].paimon_commit_info.row_count);
    ExprExecutor::close(expr, &state);
}

TEST_F(PaimonChunkSinkTest, FixedBucketSinkUsesRoutedBucket) {
    auto ctx = context(true);
    auto rows = chunk({1});
    ObjectPool pool;
    auto* expr = pool.add(new ExprContext(pool.add(new ColumnRef(TypeDescriptor(TYPE_INT), 0))));
    ASSERT_OK(ExprExecutor::prepare(expr, &state));
    ASSERT_OK(ExprExecutor::open(expr, &state));
    std::unique_ptr<PaimonBucketCalculator> calculator(starrocks_paimon_bucket_calculator_v1());
    ASSERT_NE(nullptr, calculator);
    ASSERT_OK(calculator->init(
            R"({"version":1,"bucket_count":8,"is_pk":false,"algorithm":"default","time_zone":"UTC","memory_limit":"268435456","fields":[]})",
            TypeDescriptor::create_struct_type({"dummy"}, {TypeDescriptor(TYPE_INT)}), nullptr));
    auto calculated = calculator->calculate(StructColumn::create(Columns{rows->get_column_by_slot_id(0)}, {"dummy"}));
    ASSERT_TRUE(calculated.ok()) << calculated.status();
    // An intentionally different in-range route isolates whether the sink consumes the route
    // column. Real routing must always calculate the native bucket before the exchange.
    const int32_t routed_bucket =
            (down_cast<const Int32Column*>(calculated.value().get())->get_data()[0] + 1) % ctx->sink.bucket_count;
    auto route = Int32Column::create();
    route->append(routed_bucket);
    rows->append_column(std::move(route), 99);
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    ASSERT_OK(sink.add(rows));
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    ASSERT_OK(sink.status());
    ASSERT_EQ(1, state.sink_commit_infos().size());
    const auto& info = state.sink_commit_infos()[0].paimon_commit_info;
    ASSERT_FALSE(info.owned_files.empty());
    EXPECT_TRUE(std::filesystem::exists(root + "/bucket-" + std::to_string(routed_bucket)));
    ExprExecutor::close(expr, &state);
}

TEST_F(PaimonChunkSinkTest, FailedRouteAndWriterBoundsFailBeforeNativeRowWrite) {
    for (int32_t bucket : {-1, 8}) {
        auto ctx = context(true);
        connector::PaimonChunkSink sink(ctx, 0);
        ASSERT_OK(sink.init(nullptr, &profile, &manager));
        auto rows = chunk({1});
        auto bad = Int32Column::create();
        bad->append(bucket);
        rows->append_column(std::move(bad), 99);
        EXPECT_FALSE(sink.add(rows).ok());
        EXPECT_FALSE(sink.finish().ok());
        EXPECT_TRUE(sink.is_finished()); // An add failure must not hang cancellation/pending_finish.
        sink.rollback();
        EXPECT_TRUE(state.sink_commit_infos().empty());
    }
}

TEST_F(PaimonChunkSinkTest, RejectsSchemaChangeBeforeWritingAndNeverRemovesSchema) {
    auto ctx = context();
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    auto changed = ctx->sink.schema_json;
    changed.replace(changed.find("\"id\":0"), 6, "\"id\":1");
    ASSIGN_OR_ABORT(auto file, fs->new_writable_file(root + "/schema/schema-1"));
    ASSERT_OK(file->append(changed));
    ASSERT_OK(file->close());
    EXPECT_FALSE(sink.add(chunk({1})).ok());
    sink.rollback();
    EXPECT_TRUE(std::filesystem::exists(root + "/schema/schema-0"));
    EXPECT_TRUE(std::filesystem::exists(root + "/schema/schema-1"));
    EXPECT_TRUE(state.sink_commit_infos().empty());
}

TEST_F(PaimonChunkSinkTest, RejectsSchemaChangeBetweenWriteAndPrepare) {
    auto ctx = context();
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    ASSERT_OK(sink.add(chunk({1})));
    auto changed = ctx->sink.schema_json;
    changed.replace(changed.find("\"id\":0"), 6, "\"id\":1");
    ASSIGN_OR_ABORT(auto file, fs->new_writable_file(root + "/schema/schema-1"));
    ASSERT_OK(file->append(changed));
    ASSERT_OK(file->close());

    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    EXPECT_FALSE(sink.status().ok());
    EXPECT_TRUE(state.sink_commit_infos().empty());
}

TEST_F(PaimonChunkSinkTest, RejectsNonNullEmptyPartitionInsteadOfWritingNullPartition) {
    auto ctx = context(false, true);
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    auto rows = chunk({1});
    auto strings = BinaryColumn::create();
    strings->append(Slice(""));
    rows->append_column(std::move(strings), 1);
    EXPECT_TRUE(sink.add(rows).is_not_supported());
    sink.rollback();
    EXPECT_TRUE(state.sink_commit_infos().empty());
    EXPECT_FALSE(std::filesystem::exists(root + "/p=__DEFAULT_PARTITION__"));
}

TEST_F(PaimonChunkSinkTest, BoundsActivePartitionWritersWithoutMidStatementPrepareCommit) {
    auto ctx = context(false, true);
    ctx->sink.options["starrocks.paimon.max-active-writers"] = "1";
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    auto rows = chunk({1, 2});
    auto strings = BinaryColumn::create();
    strings->append(Slice("a"));
    strings->append(Slice("b"));
    rows->append_column(std::move(strings), 1);
    EXPECT_TRUE(sink.add(rows).is_mem_limit_exceeded());
    sink.rollback();
    EXPECT_TRUE(state.sink_commit_infos().empty());
}

TEST_F(PaimonChunkSinkTest, CancellationBeforePrepareRollsBackOnlyUnpublishedAttemptFiles) {
    auto ctx = context();
    connector::PaimonChunkSink sink(ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    ASSERT_OK(sink.add(chunk({1, 2})));
    state.set_is_cancelled(true);
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    EXPECT_TRUE(sink.status().is_cancelled());
    sink.rollback();
    EXPECT_TRUE(state.sink_commit_infos().empty());
    EXPECT_TRUE(std::filesystem::exists(root + "/schema/schema-0"));
    EXPECT_FALSE(std::filesystem::exists(root + "/snapshot"));
}

TEST_F(PaimonChunkSinkTest, RejectsUnsupportedDataLayoutBeforePreparingAnyFiles) {
    for (const auto& [key, value] : std::vector<std::pair<std::string, std::string>>{
                 {"data-file.path-directory", "data"}, {"data-file.external-paths", root + "/external"}}) {
        auto ctx = context();
        auto schema = ctx->sink.schema_json;
        const auto options = schema.find("\"options\":{");
        ASSERT_NE(std::string::npos, options);
        schema.insert(options + std::string("\"options\":{").size(), "\"" + key + "\":\"" + value + "\",");
        ctx->sink.__set_schema_json(schema);
        ctx->sink.options[key] = value;
        WritableFileOptions writable_options;
        writable_options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
        ASSIGN_OR_ABORT(auto file, fs->new_writable_file(writable_options, root + "/schema/schema-0"));
        ASSERT_OK(file->append(schema));
        ASSERT_OK(file->close());
        connector::PaimonChunkSink sink(ctx, 0);
        EXPECT_TRUE(sink.init(nullptr, &profile, &manager).is_not_supported());
        sink.rollback();
        EXPECT_TRUE(state.sink_commit_infos().empty());
        EXPECT_FALSE(std::filesystem::exists(root + "/bucket-0"));
        EXPECT_FALSE(std::filesystem::exists(root + "/snapshot"));
    }
}

TEST_F(PaimonChunkSinkTest, RejectsWriteSideFileIndexOptionsBeforePreparingAnyFiles) {
    for (const auto& extra_options : std::vector<std::map<std::string, std::string>>{
                 {{"file-index.bitmap.columns", "k"}},
                 {{"file-index.bitmap.columns", "k"}, {"file-index.in-manifest-threshold", "0b"}},
                 {{"file-index.bitmap.columns", "k"}, {"file-index.format.version", "2"}},
                 {{"file-index.bloom-filter.columns", "k"}},
                 {{"file-index.bitmap.k.foo", "bar"}},
         }) {
        auto ctx = context();
        auto schema = ctx->sink.schema_json;
        const auto options_pos = schema.find("\"options\":{");
        ASSERT_NE(std::string::npos, options_pos);
        std::string injected;
        for (const auto& [key, value] : extra_options) {
            injected += "\"" + key + "\":\"" + value + "\",";
            ctx->sink.options[key] = value;
        }
        schema.insert(options_pos + std::string("\"options\":{").size(), injected);
        ctx->sink.__set_schema_json(schema);
        WritableFileOptions writable_options;
        writable_options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
        ASSIGN_OR_ABORT(auto file, fs->new_writable_file(writable_options, root + "/schema/schema-0"));
        ASSERT_OK(file->append(schema));
        ASSERT_OK(file->close());
        connector::PaimonChunkSink sink(ctx, 0);
        auto status = sink.init(nullptr, &profile, &manager);
        EXPECT_TRUE(status.is_not_supported()) << status;
        sink.rollback();
        EXPECT_TRUE(state.sink_commit_infos().empty());
        EXPECT_FALSE(std::filesystem::exists(root + "/bucket-0"));
        EXPECT_FALSE(std::filesystem::exists(root + "/snapshot"));
    }

    auto read_ctx = context();
    auto read_schema = read_ctx->sink.schema_json;
    const auto options_pos = read_schema.find("\"options\":{");
    ASSERT_NE(std::string::npos, options_pos);
    read_schema.insert(options_pos + std::string("\"options\":{").size(), R"("file-index.read.enabled":"false",)");
    read_ctx->sink.__set_schema_json(read_schema);
    read_ctx->sink.options["file-index.read.enabled"] = "false";
    WritableFileOptions writable_options;
    writable_options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto file, fs->new_writable_file(writable_options, root + "/schema/schema-0"));
    ASSERT_OK(file->append(read_schema));
    ASSERT_OK(file->close());
    connector::PaimonChunkSink sink(read_ctx, 0);
    ASSERT_OK(sink.init(nullptr, &profile, &manager));
    ASSERT_OK(sink.finish());
    ASSERT_TRUE(await(sink));
    ASSERT_OK(sink.status());
}

TEST_F(PaimonChunkSinkTest, PrimaryKeyDeleteWritesDeleteValueKindAndAdvancesSequence) {
    auto ctx = context(true, false, true);
    ctx->sink.__isset.overwrite_mode = false;
    ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);

    auto run_dml = [&](TPaimonDmlType::type dml_type, int32_t key, int8_t& out_value_kind, int64_t& out_sequence) {
        ctx->sink.__set_writer_protocol_version(dml_type == TPaimonDmlType::INSERT ? 1 : 2);
        ctx->sink.__set_dml_type(dml_type);
        auto rows = chunk({key});
        auto route = Int32Column::create();
        route->append(0);
        rows->append_column(std::move(route), 99);
        const auto previous_reports = state.sink_commit_infos().size();
        RuntimeProfile run_profile("paimon_dml_run");
        connector::PaimonChunkSink sink(ctx, 0);
        ASSERT_OK(sink.init(nullptr, &run_profile, &manager));
        const std::string expected_writer = dml_type == TPaimonDmlType::INSERT
                                                    ? "native-cpp/protocol-1; FE publishes snapshots"
                                                    : "native-cpp/protocol-2; FE publishes snapshots";
        const auto writer_info = run_profile.get_info_string("PaimonWriter");
        ASSERT_TRUE(writer_info.has_value());
        EXPECT_EQ(expected_writer, *writer_info);
        ASSERT_OK(sink.add(rows));
        ASSERT_OK(sink.finish());
        ASSERT_TRUE(await(sink));
        ASSERT_OK(sink.status());
        ASSERT_EQ(previous_reports + 1, state.sink_commit_infos().size());
        const auto& info = state.sink_commit_infos().back().paimon_commit_info;
        ASSERT_EQ(1, info.owned_files.size());
        auto file = parquet::ParquetFileReader::OpenFile(info.owned_files.front(), false);
        const int seq_idx = file->metadata()->schema()->ColumnIndex("_SEQUENCE_NUMBER");
        const int kind_idx = file->metadata()->schema()->ColumnIndex("_VALUE_KIND");
        ASSERT_GE(seq_idx, 0);
        ASSERT_GE(kind_idx, 0);
        int64_t values_read = 0;
        int16_t def_level = 0;
        auto seq_col = file->RowGroup(0)->Column(seq_idx);
        ASSERT_EQ(parquet::Type::INT64, seq_col->type());
        ASSERT_EQ(1, static_cast<parquet::Int64Reader*>(seq_col.get())
                             ->ReadBatch(1, &def_level, nullptr, &out_sequence, &values_read));
        ASSERT_EQ(1, values_read);

        auto kind_col = file->RowGroup(0)->Column(kind_idx);
        ASSERT_EQ(parquet::Type::INT32, kind_col->type());
        int32_t raw_kind = -1;
        values_read = 0;
        def_level = 0;
        ASSERT_EQ(1, static_cast<parquet::Int32Reader*>(kind_col.get())
                             ->ReadBatch(1, &def_level, nullptr, &raw_kind, &values_read));
        ASSERT_EQ(1, values_read);
        out_value_kind = static_cast<int8_t>(raw_kind);

        auto messages = paimon::CommitMessage::DeserializeList(info.serializer_version, info.commit_messages.data(),
                                                               info.commit_messages.size(), paimon::GetDefaultPool());
        ASSERT_TRUE(messages.ok()) << messages.status().ToString();
        auto commit_context = paimon::CommitContextBuilder(root, ctx->sink.commit_user).Finish();
        ASSERT_TRUE(commit_context.ok()) << commit_context.status().ToString();
        auto committer = paimon::FileStoreCommit::Create(std::move(commit_context).value());
        ASSERT_TRUE(committer.ok()) << committer.status().ToString();
        auto status = committer.value()->Commit(messages.value());
        ASSERT_TRUE(status.ok()) << status.ToString();
    };

    int8_t insert_kind = -1;
    int8_t delete_kind = -1;
    int64_t insert_seq = 0;
    int64_t delete_seq = 0;
    ASSERT_NO_FATAL_FAILURE(run_dml(TPaimonDmlType::INSERT, 1, insert_kind, insert_seq));
    ASSERT_NO_FATAL_FAILURE(run_dml(TPaimonDmlType::DELETE, 1, delete_kind, delete_seq));
    EXPECT_EQ(0, insert_kind);
    EXPECT_EQ(3, delete_kind);
    EXPECT_EQ(insert_seq + 1, delete_seq);
}

TEST_F(PaimonChunkSinkTest, RejectsInvalidDeleteContractsBeforePreparingFiles) {
    auto v1_delete_ctx = context(true, false, true);
    v1_delete_ctx->sink.__isset.overwrite_mode = false;
    v1_delete_ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);
    v1_delete_ctx->sink.__set_writer_protocol_version(1);
    v1_delete_ctx->sink.__set_dml_type(TPaimonDmlType::DELETE);
    connector::PaimonChunkSink v1_delete_sink(v1_delete_ctx, 0);
    EXPECT_TRUE(v1_delete_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto v2_missing_dml_ctx = context(true, false, true);
    v2_missing_dml_ctx->sink.__set_writer_protocol_version(2);
    v2_missing_dml_ctx->sink.__isset.dml_type = false;
    connector::PaimonChunkSink v2_missing_dml_sink(v2_missing_dml_ctx, 0);
    EXPECT_TRUE(v2_missing_dml_sink.init(nullptr, &profile, &manager).is_invalid_argument());

    auto append_ctx = context(false, false, false);
    append_ctx->sink.__set_writer_protocol_version(2);
    append_ctx->sink.__set_dml_type(TPaimonDmlType::DELETE);
    connector::PaimonChunkSink append_sink(append_ctx, 0);
    EXPECT_TRUE(append_sink.init(nullptr, &profile, &manager).is_not_supported());

    for (const auto bad_mode :
         {TPaimonOverwriteMode::FULL, TPaimonOverwriteMode::STATIC, TPaimonOverwriteMode::DYNAMIC}) {
        auto overwrite_ctx = context(true, false, true);
        overwrite_ctx->sink.__isset.overwrite_mode = false;
        overwrite_ctx->sink.__set_write_mode(bad_mode);
        overwrite_ctx->sink.__set_writer_protocol_version(2);
        overwrite_ctx->sink.__set_dml_type(TPaimonDmlType::DELETE);
        connector::PaimonChunkSink overwrite_sink(overwrite_ctx, 0);
        EXPECT_TRUE(overwrite_sink.init(nullptr, &profile, &manager).is_invalid_argument());
    }

    auto static_ctx = context(true, true, true);
    static_ctx->sink.__isset.overwrite_mode = false;
    static_ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);
    static_ctx->sink.__set_writer_protocol_version(2);
    static_ctx->sink.__set_dml_type(TPaimonDmlType::DELETE);
    static_ctx->sink.__set_static_partition({{"p", "a"}});
    connector::PaimonChunkSink static_sink(static_ctx, 0);
    EXPECT_TRUE(static_sink.init(nullptr, &profile, &manager).is_invalid_argument());

    auto ignore_ctx = context(true, false, true);
    auto schema = ignore_ctx->sink.schema_json;
    const auto options_pos = schema.find("\"options\":{");
    ASSERT_NE(std::string::npos, options_pos);
    schema.insert(options_pos + std::string("\"options\":{").size(), R"("ignore-delete":"true",)");
    ignore_ctx->sink.__set_schema_json(schema);
    ignore_ctx->sink.options["ignore-delete"] = "true";
    WritableFileOptions writable_options;
    writable_options.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ABORT(auto file, fs->new_writable_file(writable_options, root + "/schema/schema-0"));
    ASSERT_OK(file->append(schema));
    ASSERT_OK(file->close());

    ignore_ctx->sink.__set_writer_protocol_version(2);
    ignore_ctx->sink.__set_dml_type(TPaimonDmlType::DELETE);
    connector::PaimonChunkSink delete_sink(ignore_ctx, 0);
    EXPECT_TRUE(delete_sink.init(nullptr, &profile, &manager).is_not_supported());

    // Reject lossy TIMESTAMP(9) / TIMESTAMP_LTZ in primary key or sequence.field for row-level DELETE.
    auto make_ts_delete_ctx = [&](const std::string& fields_json, const std::vector<std::string>& col_names,
                                  const std::vector<std::string>& pks, const std::string& extra_option_json,
                                  const std::map<std::string, std::string>& extra_options) {
        auto ctx = context(true, false, true);
        ctx->sink.__set_writer_protocol_version(2);
        ctx->sink.__set_dml_type(TPaimonDmlType::DELETE);
        ctx->sink.__set_column_names(col_names);
        ctx->sink.__set_primary_key_columns(pks);
        ctx->sink.__set_bucket_columns(pks);
        for (const auto& [k, v] : extra_options) {
            ctx->sink.options[k] = v;
        }
        std::string pk_json = "[";
        for (size_t i = 0; i < pks.size(); ++i) {
            if (i > 0) pk_json += ",";
            pk_json += "\"" + pks[i] + "\"";
        }
        pk_json += "]";
        const std::string schema = "{\"version\":3,\"id\":0,\"fields\":[" + fields_json +
                                   "],\"highestFieldId\":" + std::to_string(col_names.size() - 1) +
                                   ",\"partitionKeys\":[],\"primaryKeys\":" + pk_json +
                                   ",\"options\":{\"bucket\":\"1\",\"file.format\":\"parquet\"" + extra_option_json +
                                   "},\"timeMillis\":0}";
        ctx->sink.__set_schema_json(schema);
        WritableFileOptions opts;
        opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
        auto file = fs->new_writable_file(opts, root + "/schema/schema-0");
        EXPECT_TRUE(file.ok());
        if (file.ok()) {
            EXPECT_OK(file.value()->append(schema));
            EXPECT_OK(file.value()->close());
        }
        ctx->output_exprs.clear();
        for (size_t i = 0; i < col_names.size(); ++i) {
            ctx->output_exprs.push_back(slot_expr(
                    static_cast<int>(i), TypeDescriptor(i == 0 && col_names[0] == "id" ? TYPE_INT : TYPE_DATETIME)));
        }
        return ctx;
    };

    auto ts9_pk_ctx = make_ts_delete_ctx(R"json({"id":0,"name":"ts","type":"TIMESTAMP(9) NOT NULL"})json", {"ts"},
                                         {"ts"}, "", {});
    connector::PaimonChunkSink ts9_pk_sink(ts9_pk_ctx, 0);
    EXPECT_TRUE(ts9_pk_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto ltz_pk_ctx = make_ts_delete_ctx(R"json({"id":0,"name":"ts","type":"TIMESTAMP_LTZ(6) NOT NULL"})json", {"ts"},
                                         {"ts"}, "", {});
    connector::PaimonChunkSink ltz_pk_sink(ltz_pk_ctx, 0);
    EXPECT_TRUE(ltz_pk_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto ts9_seq_ctx = make_ts_delete_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"seq","type":"TIMESTAMP(9)"})json",
            {"id", "seq"}, {"id"}, R"(,"sequence.field":"seq")", {{"sequence.field", "seq"}});
    connector::PaimonChunkSink ts9_seq_sink(ts9_seq_ctx, 0);
    EXPECT_TRUE(ts9_seq_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto ltz_seq_ctx = make_ts_delete_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"seq","type":"TIMESTAMP_LTZ(3)"})json",
            {"id", "seq"}, {"id"}, R"(,"sequence.field":"seq")", {{"sequence.field", "seq"}});
    connector::PaimonChunkSink ltz_seq_sink(ltz_seq_ctx, 0);
    EXPECT_TRUE(ltz_seq_sink.init(nullptr, &profile, &manager).is_not_supported());
}

TEST_F(PaimonChunkSinkTest, PrimaryKeyUpdateWritesUpdateAfterValueKindAndAdvancesSequence) {
    auto ctx = context(true, false, true);
    ctx->sink.__isset.overwrite_mode = false;
    ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);

    auto run_dml = [&](TPaimonDmlType::type dml_type, int32_t key, int8_t& out_value_kind, int64_t& out_sequence) {
        const int32_t protocol = dml_type == TPaimonDmlType::INSERT ? 1 : 3;
        ctx->sink.__set_writer_protocol_version(protocol);
        ctx->sink.__set_dml_type(dml_type);
        auto rows = chunk({key});
        auto route = Int32Column::create();
        route->append(0);
        rows->append_column(std::move(route), 99);
        const auto previous_reports = state.sink_commit_infos().size();
        RuntimeProfile run_profile("paimon_update_run");
        connector::PaimonChunkSink sink(ctx, 0);
        ASSERT_OK(sink.init(nullptr, &run_profile, &manager));
        const std::string expected_writer =
                "native-cpp/protocol-" + std::to_string(protocol) + "; FE publishes snapshots";
        const auto writer_info = run_profile.get_info_string("PaimonWriter");
        ASSERT_TRUE(writer_info.has_value());
        EXPECT_EQ(expected_writer, *writer_info);
        const auto dml_info = run_profile.get_info_string("PaimonDmlType");
        ASSERT_TRUE(dml_info.has_value());
        EXPECT_EQ(dml_type == TPaimonDmlType::INSERT ? "INSERT" : "UPDATE", *dml_info);
        ASSERT_OK(sink.add(rows));
        ASSERT_OK(sink.finish());
        ASSERT_TRUE(await(sink));
        ASSERT_OK(sink.status());
        ASSERT_EQ(previous_reports + 1, state.sink_commit_infos().size());
        const auto& info = state.sink_commit_infos().back().paimon_commit_info;
        ASSERT_EQ(1, info.owned_files.size());
        auto file = parquet::ParquetFileReader::OpenFile(info.owned_files.front(), false);
        const int seq_idx = file->metadata()->schema()->ColumnIndex("_SEQUENCE_NUMBER");
        const int kind_idx = file->metadata()->schema()->ColumnIndex("_VALUE_KIND");
        ASSERT_GE(seq_idx, 0);
        ASSERT_GE(kind_idx, 0);
        int64_t values_read = 0;
        int16_t def_level = 0;
        auto seq_col = file->RowGroup(0)->Column(seq_idx);
        ASSERT_EQ(parquet::Type::INT64, seq_col->type());
        ASSERT_EQ(1, static_cast<parquet::Int64Reader*>(seq_col.get())
                             ->ReadBatch(1, &def_level, nullptr, &out_sequence, &values_read));
        ASSERT_EQ(1, values_read);

        auto kind_col = file->RowGroup(0)->Column(kind_idx);
        ASSERT_EQ(parquet::Type::INT32, kind_col->type());
        int32_t raw_kind = -1;
        values_read = 0;
        def_level = 0;
        ASSERT_EQ(1, static_cast<parquet::Int32Reader*>(kind_col.get())
                             ->ReadBatch(1, &def_level, nullptr, &raw_kind, &values_read));
        ASSERT_EQ(1, values_read);
        out_value_kind = static_cast<int8_t>(raw_kind);

        auto messages = paimon::CommitMessage::DeserializeList(info.serializer_version, info.commit_messages.data(),
                                                               info.commit_messages.size(), paimon::GetDefaultPool());
        ASSERT_TRUE(messages.ok()) << messages.status().ToString();
        auto commit_context = paimon::CommitContextBuilder(root, ctx->sink.commit_user).Finish();
        ASSERT_TRUE(commit_context.ok()) << commit_context.status().ToString();
        auto committer = paimon::FileStoreCommit::Create(std::move(commit_context).value());
        ASSERT_TRUE(committer.ok()) << committer.status().ToString();
        auto status = committer.value()->Commit(messages.value());
        ASSERT_TRUE(status.ok()) << status.ToString();
    };

    int8_t insert_kind = -1;
    int8_t update_kind = -1;
    int64_t insert_seq = 0;
    int64_t update_seq = 0;
    ASSERT_NO_FATAL_FAILURE(run_dml(TPaimonDmlType::INSERT, 1, insert_kind, insert_seq));
    ASSERT_NO_FATAL_FAILURE(run_dml(TPaimonDmlType::UPDATE, 1, update_kind, update_seq));
    EXPECT_EQ(0, insert_kind);
    EXPECT_EQ(2, update_kind);
    EXPECT_EQ(insert_seq + 1, update_seq);
}

TEST_F(PaimonChunkSinkTest, RejectsInvalidUpdateContractsBeforePreparingFiles) {
    for (int32_t old_proto : {1, 2}) {
        auto old_update_ctx = context(true, false, true);
        old_update_ctx->sink.__isset.overwrite_mode = false;
        old_update_ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);
        old_update_ctx->sink.__set_writer_protocol_version(old_proto);
        old_update_ctx->sink.__set_dml_type(TPaimonDmlType::UPDATE);
        connector::PaimonChunkSink sink(old_update_ctx, 0);
        EXPECT_TRUE(sink.init(nullptr, &profile, &manager).is_not_supported());
    }

    auto v3_missing_dml_ctx = context(true, false, true);
    v3_missing_dml_ctx->sink.__set_writer_protocol_version(3);
    v3_missing_dml_ctx->sink.__isset.dml_type = false;
    connector::PaimonChunkSink v3_missing_dml_sink(v3_missing_dml_ctx, 0);
    EXPECT_TRUE(v3_missing_dml_sink.init(nullptr, &profile, &manager).is_invalid_argument());

    auto append_ctx = context(false, false, false);
    append_ctx->sink.__set_writer_protocol_version(3);
    append_ctx->sink.__set_dml_type(TPaimonDmlType::UPDATE);
    connector::PaimonChunkSink append_sink(append_ctx, 0);
    EXPECT_TRUE(append_sink.init(nullptr, &profile, &manager).is_not_supported());

    for (const auto bad_mode :
         {TPaimonOverwriteMode::FULL, TPaimonOverwriteMode::STATIC, TPaimonOverwriteMode::DYNAMIC}) {
        auto overwrite_ctx = context(true, false, true);
        overwrite_ctx->sink.__isset.overwrite_mode = false;
        overwrite_ctx->sink.__set_write_mode(bad_mode);
        overwrite_ctx->sink.__set_writer_protocol_version(3);
        overwrite_ctx->sink.__set_dml_type(TPaimonDmlType::UPDATE);
        connector::PaimonChunkSink overwrite_sink(overwrite_ctx, 0);
        EXPECT_TRUE(overwrite_sink.init(nullptr, &profile, &manager).is_invalid_argument());
    }

    auto static_ctx = context(true, true, true);
    static_ctx->sink.__isset.overwrite_mode = false;
    static_ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);
    static_ctx->sink.__set_writer_protocol_version(3);
    static_ctx->sink.__set_dml_type(TPaimonDmlType::UPDATE);
    static_ctx->sink.__set_static_partition({{"p", "a"}});
    connector::PaimonChunkSink static_sink(static_ctx, 0);
    EXPECT_TRUE(static_sink.init(nullptr, &profile, &manager).is_invalid_argument());

    auto make_update_ctx = [&](const std::string& fields_json, const std::vector<std::string>& col_names,
                               const std::vector<std::string>& pks, const std::string& extra_option_json,
                               const std::map<std::string, std::string>& extra_options) {
        auto ctx = context(true, false, true);
        ctx->sink.__isset.overwrite_mode = false;
        ctx->sink.__set_write_mode(TPaimonOverwriteMode::APPEND);
        ctx->sink.__set_writer_protocol_version(3);
        ctx->sink.__set_dml_type(TPaimonDmlType::UPDATE);
        ctx->sink.__set_column_names(col_names);
        ctx->sink.__set_primary_key_columns(pks);
        ctx->sink.__set_bucket_columns(pks);
        for (const auto& [k, v] : extra_options) {
            ctx->sink.options[k] = v;
        }
        std::string pk_json = "[";
        for (size_t i = 0; i < pks.size(); ++i) {
            if (i > 0) pk_json += ",";
            pk_json += "\"" + pks[i] + "\"";
        }
        pk_json += "]";
        const std::string schema = "{\"version\":3,\"id\":0,\"fields\":[" + fields_json +
                                   "],\"highestFieldId\":" + std::to_string(col_names.size() + 10) +
                                   ",\"partitionKeys\":[],\"primaryKeys\":" + pk_json +
                                   ",\"options\":{\"bucket\":\"1\",\"file.format\":\"parquet\"" + extra_option_json +
                                   "},\"timeMillis\":0}";
        ctx->sink.__set_schema_json(schema);
        WritableFileOptions opts;
        opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
        auto file = fs->new_writable_file(opts, root + "/schema/schema-0");
        EXPECT_TRUE(file.ok());
        if (file.ok()) {
            EXPECT_OK(file.value()->append(schema));
            EXPECT_OK(file.value()->close());
        }
        ctx->output_exprs.clear();
        for (size_t i = 0; i < col_names.size(); ++i) {
            ctx->output_exprs.push_back(slot_expr(
                    static_cast<int>(i), TypeDescriptor(i == 0 && col_names[0] == "id" ? TYPE_INT : TYPE_DATETIME)));
        }
        return ctx;
    };

    // deletion-vectors.enabled=true and rowkind.field are rejected for UPDATE.
    auto dv_ctx = make_update_ctx(R"json({"id":0,"name":"id","type":"INT NOT NULL"})json", {"id"}, {"id"},
                                  R"(,"deletion-vectors.enabled":"true")", {{"deletion-vectors.enabled", "true"}});
    connector::PaimonChunkSink dv_sink(dv_ctx, 0);
    EXPECT_TRUE(dv_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto rowkind_ctx = make_update_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"rk","type":"VARCHAR(16)"})json",
            {"id", "rk"}, {"id"}, R"(,"rowkind.field":"rk")", {{"rowkind.field", "rk"}});
    connector::PaimonChunkSink rowkind_sink(rowkind_ctx, 0);
    EXPECT_TRUE(rowkind_sink.init(nullptr, &profile, &manager).is_not_supported());

    // Any column (including non-PK value columns and nested complex types) using TIMESTAMP(9) / TIMESTAMP_LTZ is rejected.
    auto ts9_val_ctx = make_update_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"ts","type":"TIMESTAMP(9)"})json",
            {"id", "ts"}, {"id"}, "", {});
    connector::PaimonChunkSink ts9_val_sink(ts9_val_ctx, 0);
    EXPECT_TRUE(ts9_val_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto ltz_val_ctx = make_update_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"ts","type":"TIMESTAMP_LTZ(6)"})json",
            {"id", "ts"}, {"id"}, "", {});
    connector::PaimonChunkSink ltz_val_sink(ltz_val_ctx, 0);
    EXPECT_TRUE(ltz_val_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto nested_ts9_ctx = make_update_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"arr","type":{"type":"ARRAY","element":"TIMESTAMP(9)"}})json",
            {"id", "arr"}, {"id"}, "", {});
    connector::PaimonChunkSink nested_ts9_sink(nested_ts9_ctx, 0);
    EXPECT_TRUE(nested_ts9_sink.init(nullptr, &profile, &manager).is_not_supported());

    auto nested_ltz_ctx = make_update_ctx(
            R"json({"id":0,"name":"id","type":"INT NOT NULL"},{"id":1,"name":"st","type":{"type":"ROW","fields":[{"id":2,"name":"t","type":"TIMESTAMP_LTZ(3)"}]}})json",
            {"id", "st"}, {"id"}, "", {});
    connector::PaimonChunkSink nested_ltz_sink(nested_ltz_ctx, 0);
    EXPECT_TRUE(nested_ltz_sink.init(nullptr, &profile, &manager).is_not_supported());

    // ignore-delete=true does not block UPDATE (+U is non-retract).
    auto ignore_del_ctx = make_update_ctx(R"json({"id":0,"name":"id","type":"INT NOT NULL"})json", {"id"}, {"id"},
                                          R"(,"ignore-delete":"true")", {{"ignore-delete", "true"}});
    connector::PaimonChunkSink ignore_del_sink(ignore_del_ctx, 0);
    ASSERT_OK(ignore_del_sink.init(nullptr, &profile, &manager));
    ASSERT_OK(ignore_del_sink.finish());
    ASSERT_TRUE(await(ignore_del_sink));
    ASSERT_OK(ignore_del_sink.status());
}

TEST_F(PaimonChunkSinkTest, LoaderReturnsDeferredSinkRatherThanFailingProviderValueAccess) {
    auto deferred = create_paimon_cpp_chunk_sink(nullptr, 0);
    ASSERT_NE(nullptr, deferred);
    // No dlopen is attempted at construction; prepare/init is the recoverable Status boundary.
    EXPECT_FALSE(deferred->status().ok());
}

} // namespace
} // namespace starrocks
