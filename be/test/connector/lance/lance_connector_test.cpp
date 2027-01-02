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

#include "connector/lance/lance_connector.h"

#include <arrow/api.h>
#include <gtest/gtest.h>

#include <cmath>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "connector/lance/lance_native_reader.h"
#include "exprs/agg/count.h"
#include "exprs/expr_context.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

// Exercise the data-source lifecycle without cloud credentials or a JVM.
class StubLanceScanner final : public LanceNativeReader {
public:
    explicit StubLanceScanner(int* close_count) : _close_count(close_count) {}
    Status open(RuntimeState*, const TupleDescriptor* tuple, const std::string& uri, const TCloudConfiguration& cloud,
                bool empty_projection = false) override {
        this->empty_projection = empty_projection;
        this->tuple = tuple;
        this->uri = uri;
        this->cloud = cloud;
        return open_status;
    }
    Status get_next(RuntimeState* state, ChunkPtr* chunk) override {
        if (!read_status.ok()) return read_status;
        if (empty_projection) {
            auto batch = arrow::RecordBatch::Make(arrow::schema({}), 7, std::vector<std::shared_ptr<arrow::Array>>{});
            return convert_batch(state, tuple, batch, chunk, true);
        }
        auto data = Int32Column::create();
        data->append(42);
        *chunk = std::make_shared<Chunk>();
        (*chunk)->append_column(std::move(data), tuple->slots()[0]->id());
        return Status::OK();
    }
    void close() override { ++*_close_count; }
    bool empty_projection = false;
    const TupleDescriptor* tuple = nullptr;
    std::string uri;
    TCloudConfiguration cloud;
    Status open_status;
    Status read_status;

private:
    int* _close_count;
};

class LanceConnectorTest : public ::testing::Test {
public:
    void SetUp() override {
        _state = std::make_unique<RuntimeState>(TUniqueId(), TQueryOptions(), TQueryGlobals(),
                                                static_cast<ExecEnv*>(nullptr));
        _state->init_instance_mem_tracker();
        _state->set_fragment_runtime_state(&_fragment_state);
        _state->set_fragment_dict_state(&_dict_state);
        _fragment_state.set_pred_tree_params({true, true});
        TDescriptorTableBuilder builder;
        TTupleDescriptorBuilder tuple;
        TSlotDescriptorBuilder slot;
        slot.type(TYPE_INT).nullable(true).column_name("id");
        tuple.add_slot(slot.build());
        tuple.build(&builder);
        DescriptorTbl* descriptors = nullptr;
        ASSERT_OK(DescriptorTbl::create(_state.get(), _state->obj_pool(), builder.desc_tbl(), &descriptors, 4096));
        _state->set_desc_tbl(descriptors);
        _tuple = descriptors->get_tuple_descriptor(0);
        TTableDescriptor table;
        table.__set_id(7);
        table.__set_tableType(TTableType::LANCE_TABLE);
        TLanceTable lance;
        lance.__set_lance_dataset_uri("abfss://data@account.dfs.core.windows.net/rows.lance");
        table.__set_lanceTable(lance);
        _tuple->set_table_desc(_state->obj_pool()->add(new LanceTableDescriptor(table)));
        _plan.hdfs_scan_node.__set_tuple_id(0);
        _range.hdfs_scan_range.__set_offset(0);
        _range.hdfs_scan_range.__set_length(0);
        _range.hdfs_scan_range.__set_file_length(0);
        auto* sync = SyncPoint::GetInstance();
        sync->SetCallBack("LanceDataSource::open:scanner", [this](void* arg) {
            auto* scanner = static_cast<std::unique_ptr<LanceNativeReader>*>(arg);
            auto stub = std::make_unique<StubLanceScanner>(&_close_count);
            stub->open_status = _open_status;
            _scanner = stub.get();
            *scanner = std::move(stub);
        });
        sync->EnableProcessing();
    }

    void TearDown() override {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
    }

protected:
    const TupleDescriptor* tuple_for_type(const TypeDescriptor& type, const std::string& name = "id",
                                          bool nullable = true) {
        TDescriptorTableBuilder builder;
        TTupleDescriptorBuilder tuple;
        TSlotDescriptorBuilder slot;
        tuple.add_slot(slot.type(type).nullable(nullable).column_name(name).build());
        tuple.build(&builder);
        DescriptorTbl* descriptors = nullptr;
        auto status = DescriptorTbl::create(_state.get(), _state->obj_pool(), builder.desc_tbl(), &descriptors, 4096);
        EXPECT_OK(status);
        return status.ok() ? descriptors->get_tuple_descriptor(0) : nullptr;
    }
    pipeline::FragmentRuntimeState _fragment_state;
    FragmentDictState _dict_state;
    std::unique_ptr<RuntimeState> _state;
    TupleDescriptor* _tuple = nullptr;
    TPlanNode _plan;
    TScanRange _range;
    StubLanceScanner* _scanner = nullptr;
    Status _open_status;
    int _close_count = 0;
};

TEST_F(LanceConnectorTest, ProviderAndFullDatasetScan) {
    LanceConnector connector;
    EXPECT_EQ(ConnectorType::LANCE, connector.connector_type());
    auto provider = connector.create_data_source_provider(nullptr, _plan);
    EXPECT_TRUE(provider->insert_local_exchange_operator());
    EXPECT_FALSE(provider->accept_empty_scan_ranges());
    EXPECT_EQ(_tuple, provider->tuple_descriptor(_state.get()));
    auto source = provider->create_data_source(_range);
    EXPECT_EQ("LanceDataSource", source->name());
    source->close(_state.get());
    ASSERT_OK(source->open(_state.get()));
    EXPECT_EQ("abfss://data@account.dfs.core.windows.net/rows.lance", _scanner->uri);
    EXPECT_EQ(TCloudType::DEFAULT, _scanner->cloud.cloud_type);
    EXPECT_EQ(_tuple, _scanner->tuple);
    EXPECT_EQ(0, source->num_rows_read());
    EXPECT_EQ(0, source->num_bytes_read());
    EXPECT_EQ(0, source->cpu_time_spent());
    ChunkPtr chunk;
    ASSERT_OK(source->get_next(_state.get(), &chunk));
    EXPECT_EQ(1, chunk->num_rows());
    EXPECT_EQ(42, chunk->get_column_by_index(0)->get(0).get_int32());
    EXPECT_EQ(1, source->raw_rows_read());
    EXPECT_EQ(1, source->num_rows_read());
    EXPECT_EQ(chunk->bytes_usage(), source->num_bytes_read());
    int64_t bytes = source->num_bytes_read();
    _scanner->read_status = Status::EndOfFile("done");
    EXPECT_TRUE(source->get_next(_state.get(), &chunk).is_end_of_file());
    _scanner->read_status = Status::IOError("read failed");
    EXPECT_TRUE(source->get_next(_state.get(), &chunk).is_io_error());
    EXPECT_EQ(1, source->num_rows_read());
    EXPECT_EQ(bytes, source->num_bytes_read());
    source->close(_state.get());
    source->close(_state.get());
    EXPECT_EQ(1, _close_count);
}

TEST_F(LanceConnectorTest, EmptyProjectionRequiresUnusedValuesAndNoFilters) {
    _plan.hdfs_scan_node.__set_can_use_any_column(true);
    RuntimeFilterProbeCollector filters;
    RuntimeFilterProbeDescriptor filter;
    for (int mode = 0; mode < 4; ++mode) {
        _plan.hdfs_scan_node.__set_can_use_any_column(mode != 3);
        LanceDataSourceProvider provider(nullptr, _plan);
        auto source = provider.create_data_source(_range);
        // The descriptor alone must prevent optimization, even before its filter arrives.
        if (mode == 1) filters.descriptors().emplace(1, &filter);
        if (mode == 2) filters.descriptors().clear();
        source->set_runtime_filters(&filters);
        ExprContext predicate(nullptr);
        if (mode == 2) source->set_predicates({&predicate});
        ASSERT_OK(source->open(_state.get()));
        EXPECT_EQ(mode == 0, _scanner->empty_projection);
        source->close(_state.get());
    }
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    ASSERT_OK(source->open(_state.get()));
    EXPECT_FALSE(_scanner->empty_projection);
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, EmptyProjectionReportsRowsAndProfile) {
    _plan.hdfs_scan_node.__set_can_use_any_column(true);
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    RuntimeProfile profile("test");
    source->set_runtime_profile(&profile);
    ASSERT_OK(source->open(_state.get()));
    EXPECT_EQ("empty", profile.get_child(DataSource::PROFILE_NAME)->get_info_string("LanceProjection").value());
    ChunkPtr chunk;
    ASSERT_OK(source->get_next(_state.get(), &chunk));
    EXPECT_EQ(7, chunk->num_rows());
    EXPECT_EQ(7, source->raw_rows_read());
    EXPECT_EQ(7, source->num_rows_read());
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, EmptyArrowProjectionPreservesRowsAndSlices) {
    auto batch = arrow::RecordBatch::Make(arrow::schema({}), 7, std::vector<std::shared_ptr<arrow::Array>>{});
    for (int64_t rows : {0, 1, 4, 7}) {
        ChunkPtr chunk;
        ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), _tuple, batch->Slice(7 - rows, rows), &chunk, true));
        EXPECT_EQ(rows, chunk->num_rows());
        EXPECT_EQ(1, chunk->num_columns());
        EXPECT_TRUE(chunk->is_slot_exist(_tuple->slots()[0]->id()));
    }
    ChunkPtr chunk;
    // A zero-column batch in the ordinary path is a schema error, not permission to invent values.
    EXPECT_FALSE(LanceNativeReader::convert_batch(_state.get(), _tuple, batch, &chunk).ok());
}

TEST_F(LanceConnectorTest, WideStructPlaceholderIsConstantAndSurvivesChunkOperations) {
    TypeDescriptor type(TYPE_STRUCT);
    for (int i = 0; i < 200; ++i) {
        type.field_names.push_back("field_" + std::to_string(i));
        type.children.emplace_back(TYPE_INT);
    }
    const auto* tuple = tuple_for_type(type, "wide_struct");
    ASSERT_NE(nullptr, tuple);
    ChunkPtr small;
    ChunkPtr large;
    for (auto [rows, output] : {std::pair<int64_t, ChunkPtr*>{1, &small}, {8192, &large}}) {
        auto batch = arrow::RecordBatch::Make(arrow::schema({}), rows, std::vector<std::shared_ptr<arrow::Array>>{});
        ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, output, true));
        ASSERT_TRUE((*output)->get_column_by_index(0)->is_constant());
        EXPECT_EQ(1, down_cast<const ConstColumn*>((*output)->get_column_by_index(0).get())->data_column()->size());
    }
    EXPECT_EQ(small->memory_usage(), large->memory_usage());
    const auto& data = down_cast<const ConstColumn*>(large->get_column_by_index(0).get())->data_column();
    ASSERT_TRUE(data->is_nullable());
    EXPECT_TRUE(down_cast<const NullableColumn*>(data.get())->data_column()->is_struct());
    auto merged = large->clone_empty_with_slot();
    merged->append(*large);
    merged->append(*small);
    EXPECT_EQ(8193, merged->num_rows());
    merged->set_num_rows(4097);
    EXPECT_EQ(4097, merged->num_rows());
    // Local exchange expands constants before buffering them. Preserve type, slot and rows there too.
    merged->unpack_and_duplicate_const_columns();
    EXPECT_EQ(4097, merged->num_rows());
    EXPECT_TRUE(merged->is_slot_exist(tuple->slots()[0]->id()));
    EXPECT_FALSE(merged->get_column_by_index(0)->is_constant());
    EXPECT_TRUE(merged->get_column_by_index(0)->is_null(4096));
    merged->check_or_die();
}

TEST_F(LanceConnectorTest, LargeEmptyProjectionBatchSlicesBeforeCount) {
    LanceNativeReader reader;
    reader._state = _state.get();
    reader._tuple = _tuple;
    reader._empty_projection = true;
    reader._max_chunk_size = 1024;
    reader._arrow_batch =
            arrow::RecordBatch::Make(arrow::schema({}), 32771, std::vector<std::shared_ptr<arrow::Array>>{});
    CountAggregateFunction<false> aggregate;
    AggregateCountFunctionState<false> count;
    size_t batches = 0;
    while (!reader._batch_is_exhausted()) {
        ChunkPtr chunk;
        ASSERT_OK(reader._append_batch_to_read_chunk(&chunk));
        EXPECT_LE(chunk->num_rows(), 1024);
        aggregate.update_batch_single_state(nullptr, chunk->num_rows(), nullptr, reinterpret_cast<AggDataPtr>(&count));
        ++batches;
    }
    EXPECT_EQ(33, batches);
    EXPECT_EQ(32771, count.count);
}

TEST_F(LanceConnectorTest, EmptyProjectionDoesNotReadPlaceholderColumn) {
    // This column does not exist in the dataset. Only an actual empty projection can succeed.
    TypeDescriptor type(TYPE_ARRAY);
    type.children.push_back(TypeDescriptor(TYPE_FLOAT));
    const auto* tuple = tuple_for_type(type, "unused_vector");
    ASSERT_NE(nullptr, tuple);
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    LanceNativeReader reader;
    ASSERT_OK(reader.open(_state.get(), tuple, LANCE_TEST_DATASET, cloud, true));
    // The Rust fixture has multi-row batches. Force C++ slicing after Arrow C Data import.
    reader._max_chunk_size = 1;
    CountAggregateFunction<false> aggregate;
    AggregateCountFunctionState<false> count;
    size_t rows = 0;
    while (true) {
        ChunkPtr chunk;
        auto status = reader.get_next(_state.get(), &chunk);
        if (status.is_end_of_file()) break;
        ASSERT_OK(status);
        ASSERT_EQ(1, chunk->num_rows());
        ASSERT_TRUE(chunk->get_column_by_index(0)->is_constant());
        aggregate.update_batch_single_state(nullptr, chunk->num_rows(), nullptr, reinterpret_cast<AggDataPtr>(&count));
        rows += chunk->num_rows();
    }
    EXPECT_EQ(7, rows);
    EXPECT_EQ(7, count.count);
    // Reopening must restore real projection and conversion.
    ASSERT_OK(reader.open(_state.get(), _tuple, LANCE_TEST_DATASET, cloud));
    ChunkPtr chunk;
    ASSERT_OK(reader.get_next(_state.get(), &chunk));
    EXPECT_FALSE(chunk->get_column_by_index(0)->is_null(0));
    reader.close();
}

TEST_F(LanceConnectorTest, NativeNullableCountReadsActualValues) {
    const auto* tuple = tuple_for_type(TypeDescriptor(TYPE_VARCHAR), "label");
    ASSERT_NE(nullptr, tuple);
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    LanceNativeReader reader;
    ASSERT_OK(reader.open(_state.get(), tuple, LANCE_TEST_DATASET, cloud));
    CountNullableAggregateFunction<false> aggregate;
    AggregateCountFunctionState<false> count;
    while (true) {
        ChunkPtr chunk;
        auto status = reader.get_next(_state.get(), &chunk);
        if (status.is_end_of_file()) break;
        ASSERT_OK(status);
        const Column* column = chunk->get_column_by_index(0).get();
        aggregate.update_batch_single_state(nullptr, chunk->num_rows(), &column, reinterpret_cast<AggDataPtr>(&count));
    }
    EXPECT_EQ(4, count.count); // Seven rows, with NULL labels for 1, 3 and 5.
    reader.close();
}

TEST_F(LanceConnectorTest, ForwardsCatalogCloudProperties) {
    for (auto type : {TCloudType::DEFAULT, TCloudType::AWS, TCloudType::AZURE}) {
        TCloudConfiguration cloud;
        cloud.__set_cloud_type(type);
        cloud.__set_cloud_properties({{"credential", "test-token"}});
        _plan.hdfs_scan_node.__set_cloud_configuration(cloud);
        LanceDataSourceProvider provider(nullptr, _plan);
        auto source = provider.create_data_source(_range);
        ASSERT_OK(source->open(_state.get()));
        EXPECT_EQ(type, _scanner->cloud.cloud_type);
        EXPECT_EQ("test-token", _scanner->cloud.cloud_properties.at("credential"));
        source->close(_state.get());
    }
}

TEST_F(LanceConnectorTest, RejectsUnsupportedCloudBeforeOpeningReader) {
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::HDFS);
    _plan.hdfs_scan_node.__set_cloud_configuration(cloud);
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    EXPECT_TRUE(source->open(_state.get()).is_not_supported());
    EXPECT_EQ(nullptr, _scanner);
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, RejectsFragmentSplitsBeforeOpeningReader) {
    _range.hdfs_scan_range.__set_lance_split_info("fragment");
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    EXPECT_TRUE(source->open(_state.get()).is_not_supported());
    EXPECT_EQ(nullptr, _scanner);
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, RejectsMissingTuple) {
    _plan.hdfs_scan_node.__set_tuple_id(999);
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    EXPECT_TRUE(source->open(_state.get()).is_internal_error());
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, RejectsMissingLanceTable) {
    _tuple->set_table_desc(nullptr);
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    EXPECT_TRUE(source->open(_state.get()).is_internal_error());
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, PreservesReaderOpenFailure) {
    _open_status = Status::IOError("open failed");
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    Status status = source->open(_state.get());
    EXPECT_TRUE(status.is_io_error());
    EXPECT_EQ(_open_status.message(), status.message());
    source->close(_state.get());
    EXPECT_EQ(1, _close_count);
}

TEST_F(LanceConnectorTest, PreservesNonNullableThriftSlotDuringNativeConversion) {
    // Build the same non-nullable Thrift slot emitted by FE planning, then deserialize it.
    const auto* tuple = tuple_for_type(TypeDescriptor(TYPE_INT), "id", false);
    ASSERT_NE(nullptr, tuple);
    ASSERT_FALSE(tuple->slots()[0]->is_nullable());
    arrow::Int32Builder values;
    ASSERT_TRUE(values.Append(42).ok());
    auto array = values.Finish().ValueOrDie();
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), false)});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, arrow::RecordBatch::Make(schema, 1, {array}),
                                               &chunk));
    EXPECT_FALSE(chunk->get_column_by_index(0)->is_nullable());
    EXPECT_EQ(42, chunk->get_column_by_index(0)->get(0).get_int32());

    ASSERT_TRUE(values.AppendNull().ok());
    array = values.Finish().ValueOrDie();
    auto status =
            LanceNativeReader::convert_batch(_state.get(), tuple, arrow::RecordBatch::Make(schema, 1, {array}), &chunk);
    EXPECT_TRUE(status.is_data_quality_error());
}

TEST_F(LanceConnectorTest, DeserializesPinnedDatasetVersion) {
    TTableDescriptor thrift;
    thrift.__set_id(7);
    thrift.__set_tableType(TTableType::LANCE_TABLE);
    TLanceTable lance;
    lance.__set_lance_dataset_uri("/tmp/rows.lance");
    thrift.__set_lanceTable(lance);
    EXPECT_EQ(0, LanceTableDescriptor(thrift).lance_dataset_version());
    lance.__set_lance_dataset_version(17);
    thrift.__set_lanceTable(lance);
    EXPECT_EQ(17, LanceTableDescriptor(thrift).lance_dataset_version());
}

TEST_F(LanceConnectorTest, ConvertsSlicedArrowBatchWithNulls) {
    arrow::Int32Builder builder;
    ASSERT_TRUE(builder.AppendValues({10, 20, 30}).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto schema = arrow::schema({arrow::field("id", arrow::int32())});
    auto batch = arrow::RecordBatch::Make(schema, 4, {array})->Slice(1, 3);
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), _tuple, batch, &chunk));
    EXPECT_EQ(3, chunk->num_rows());
    EXPECT_EQ(20, chunk->get_column_by_index(0)->get(0).get_int32());
    EXPECT_EQ(30, chunk->get_column_by_index(0)->get(1).get_int32());
    EXPECT_TRUE(chunk->get_column_by_index(0)->is_null(2));
}

TEST_F(LanceConnectorTest, ConvertsFixedSizeVectorAndNull) {
    TypeDescriptor type(TYPE_ARRAY);
    type.children.push_back(TypeDescriptor(TYPE_FLOAT));
    const auto* tuple = tuple_for_type(type);
    ASSERT_NE(nullptr, tuple);
    auto values = std::make_shared<arrow::FloatBuilder>();
    arrow::FixedSizeListBuilder builder(arrow::default_memory_pool(), values, 2);
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->AppendValues({1.5f, 2.5f}).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 2, {array});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
    auto result = chunk->get_column_by_index(0)->get(0).get_array();
    ASSERT_EQ(2, result.size());
    EXPECT_FLOAT_EQ(1.5f, result[0].get_float());
    EXPECT_FLOAT_EQ(2.5f, result[1].get_float());
    EXPECT_TRUE(chunk->get_column_by_index(0)->is_null(1));
}

TEST_F(LanceConnectorTest, DecodesHalfFloatBitsIncludingNestedSlices) {
    arrow::HalfFloatBuilder builder;
    // Include a discarded prefix, normal values, subnormal, signed zero, infinity and NaN.
    ASSERT_TRUE(builder.AppendValues({0x4000, 0x3c00, 0xc000, 0x0001, 0x8000, 0x7c00, 0x7e00}).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> halves;
    ASSERT_TRUE(builder.Finish(&halves).ok());
    for (auto target : {TYPE_FLOAT, TYPE_DOUBLE}) {
        for (int shape = 0; shape < 3; ++shape) {
            TypeDescriptor type(target);
            auto array = halves;
            if (shape != 0) {
                TypeDescriptor list(TYPE_ARRAY);
                list.children = {type};
                type = list;
                array = arrow::FixedSizeListArray::FromArrays(array, 1).ValueOrDie();
            }
            if (shape == 2) {
                TypeDescriptor structure(TYPE_STRUCT);
                structure.field_names = {"embedding"};
                structure.children = {type};
                type = structure;
                array = arrow::StructArray::Make({array}, std::vector<std::string>{"embedding"}).ValueOrDie();
            }
            const auto* tuple = tuple_for_type(type);
            ASSERT_NE(nullptr, tuple);
            auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 8, {array});
            ChunkPtr chunk;
            ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch->Slice(1, 7), &chunk));
            ASSERT_EQ(7, chunk->num_rows());
            for (size_t i = 0; i < 7; ++i) {
                const auto row = chunk->get_column_by_index(0)->get(i);
                const Datum* value = &row;
                if (shape == 2) value = &value->get_struct()[0];
                if (shape != 0) value = &value->get_array()[0];
                if (i == 6) {
                    EXPECT_TRUE(value->is_null());
                    continue;
                }
                const double number = target == TYPE_FLOAT ? value->get_float() : value->get_double();
                if (i == 0) {
                    EXPECT_EQ(1.0, number);
                }
                if (i == 1) {
                    EXPECT_EQ(-2.0, number);
                }
                if (i == 2) {
                    EXPECT_EQ(std::ldexp(1.0, -24), number);
                }
                if (i == 3) {
                    EXPECT_TRUE(number == 0 && std::signbit(number));
                }
                if (i == 4) {
                    EXPECT_EQ(std::numeric_limits<double>::infinity(), number);
                }
                if (i == 5) {
                    EXPECT_TRUE(std::isnan(number));
                }
            }
        }
    }
}

TEST_F(LanceConnectorTest, RejectsIncompatibleFallbackCastIncludingNestedColumns) {
    arrow::StringBuilder builder;
    ASSERT_TRUE(builder.AppendValues({"not-an-integer", "42"}).ok());
    std::shared_ptr<arrow::Array> strings;
    ASSERT_TRUE(builder.Finish(&strings).ok());
    for (int shape = 0; shape < 3; ++shape) {
        TypeDescriptor type(TYPE_INT);
        auto array = strings;
        if (shape != 0) {
            TypeDescriptor list(TYPE_ARRAY);
            list.children = {type};
            type = list;
            array = arrow::FixedSizeListArray::FromArrays(array, 1).ValueOrDie();
        }
        if (shape == 2) {
            TypeDescriptor structure(TYPE_STRUCT);
            structure.field_names = {"value"};
            structure.children = {type};
            type = structure;
            array = arrow::StructArray::Make({array}, std::vector<std::string>{"value"}).ValueOrDie();
        }
        const auto* tuple = tuple_for_type(type);
        ASSERT_NE(nullptr, tuple);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 2, {array});
        ChunkPtr chunk;
        EXPECT_TRUE(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk).is_data_quality_error());
        EXPECT_EQ(nullptr, chunk);
    }
}

TEST_F(LanceConnectorTest, RejectsNestedDecimalNarrowingAndScaleChanges) {
    auto source_type = arrow::decimal128(20, 0);
    arrow::Decimal128Builder values(source_type);
    ASSERT_TRUE(values.Append(arrow::Decimal128("10000000000000000000")).ok());
    std::shared_ptr<arrow::Array> decimals;
    ASSERT_TRUE(values.Finish(&decimals).ok());
    for (const auto& target : {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 0),
                               TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 19, 0),
                               TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 1),
                               TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 0)}) {
        for (int shape = 0; shape < 3; ++shape) {
            TypeDescriptor type(TYPE_ARRAY);
            type.children = {target};
            auto offsets = std::make_shared<arrow::Int32Builder>();
            ASSERT_TRUE(offsets->AppendValues({0, 1}).ok());
            auto array = arrow::ListArray::FromArrays(*offsets->Finish().ValueOrDie(), *decimals).ValueOrDie();
            std::shared_ptr<arrow::Array> source = array;
            if (shape == 1) {
                TypeDescriptor structure(TYPE_STRUCT);
                structure.field_names = {"amounts"};
                structure.children = {type};
                type = structure;
                source = arrow::StructArray::Make({source}, std::vector<std::string>{"amounts"}).ValueOrDie();
            } else if (shape == 2) {
                TypeDescriptor list(TYPE_ARRAY);
                list.children = {type};
                type = list;
                source = arrow::FixedSizeListArray::FromArrays(source, 1).ValueOrDie();
            }
            const auto* tuple = tuple_for_type(type);
            ASSERT_NE(nullptr, tuple);
            auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", source->type())}), 1, {source});
            ChunkPtr chunk;
            auto status = LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk);
            if (target.precision == 20 && target.scale == 0) {
                ASSERT_OK(status);
                const auto row = chunk->get_column_by_index(0)->get(0);
                const Datum* value = &row;
                if (shape == 1) value = &value->get_struct()[0];
                if (shape == 2) value = &value->get_array()[0];
                EXPECT_EQ(static_cast<int128_t>(1000000000000000000LL) * 10, value->get_array()[0].get_int128());
            } else {
                EXPECT_TRUE(status.is_data_quality_error()) << status;
                EXPECT_EQ(nullptr, chunk);
            }
        }
    }
}

TEST_F(LanceConnectorTest, PreservesLegacyDecimalMapping) {
    arrow::Decimal128Builder builder(arrow::decimal128(18, 2));
    ASSERT_TRUE(builder.Append(arrow::Decimal128(12345)).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    const auto* tuple = tuple_for_type(TypeDescriptor::create_decimalv2_type(18, 2));
    ASSERT_NE(nullptr, tuple);
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
    EXPECT_EQ("123.45", chunk->get_column_by_index(0)->get(0).get_decimal().to_string());
}

TEST_F(LanceConnectorTest, RejectsLegacyDecimalScaleLossBeforePublishingChunk) {
    arrow::Decimal128Builder builder(arrow::decimal128(10, 10));
    ASSERT_TRUE(builder.Append(arrow::Decimal128(1234567891)).ok());
    std::shared_ptr<arrow::Array> decimals;
    ASSERT_TRUE(builder.Finish(&decimals).ok());
    for (bool nested : {false, true}) {
        auto type = TypeDescriptor::create_decimalv2_type(10, 10);
        std::shared_ptr<arrow::Array> source = decimals;
        if (nested) {
            TypeDescriptor list(TYPE_ARRAY);
            list.children = {type};
            type = list;
            arrow::Int32Builder offsets;
            ASSERT_TRUE(offsets.AppendValues({0, 1}).ok());
            source = arrow::ListArray::FromArrays(*offsets.Finish().ValueOrDie(), *decimals).ValueOrDie();
        }
        const auto* tuple = tuple_for_type(type);
        ASSERT_NE(nullptr, tuple);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", source->type())}), 1, {source});
        ChunkPtr chunk;
        auto status = LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk);
        EXPECT_TRUE(status.is_data_quality_error()) << status;
        EXPECT_NE(std::string::npos, status.message().find("DecimalV2's maximum of 9"));
        EXPECT_EQ(nullptr, chunk);
    }
}

TEST_F(LanceConnectorTest, RejectsLegacyDecimalIntegerOverflowBeforePublishingChunk) {
    for (int precision : {18, 19, 31}) {
        arrow::Decimal128Builder builder(arrow::decimal128(precision, 0));
        const auto value = arrow::Decimal128(precision == 18 ? "999999999999999999"
                                                             : precision == 19 ? "1000000000000000000"
                                                                               : "1000000000000000000000000000000");
        ASSERT_TRUE(builder.Append(value).ok());
        auto decimals = builder.Finish().ValueOrDie();
        for (int shape : {0, 1, 2}) {
            auto type = TypeDescriptor::create_decimalv2_type(precision, 0);
            auto source = decimals;
            if (shape == 1) {
                TypeDescriptor list(TYPE_ARRAY);
                list.children = {type};
                type = list;
                arrow::Int32Builder offsets;
                ASSERT_TRUE(offsets.AppendValues({0, 1}).ok());
                source = arrow::ListArray::FromArrays(*offsets.Finish().ValueOrDie(), *decimals).ValueOrDie();
            } else if (shape == 2) {
                TypeDescriptor record(TYPE_STRUCT);
                record.children = {type};
                record.field_names = {"amount"};
                type = record;
                source = arrow::StructArray::Make({decimals}, std::vector<std::string>{"amount"}).ValueOrDie();
            }
            const auto* tuple = tuple_for_type(type);
            ASSERT_NE(nullptr, tuple);
            auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", source->type())}), 1, {source});
            ChunkPtr chunk;
            auto status = LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk);
            if (precision == 18) {
                ASSERT_OK(status);
                const auto row = chunk->get_column_by_index(0)->get(0);
                const Datum* value = &row;
                if (shape == 1) value = &row.get_array()[0];
                if (shape == 2) value = &row.get_struct()[0];
                EXPECT_EQ("999999999999999999", value->get_decimal().to_string());
            } else {
                EXPECT_TRUE(status.is_data_quality_error()) << status;
                EXPECT_EQ(nullptr, chunk);
            }
        }
    }
}

TEST_F(LanceConnectorTest, PreservesUnsigned64AcrossNestedShapesAndSlices) {
    arrow::UInt64Builder builder;
    ASSERT_TRUE(builder.AppendValues({0, 0, uint64_t(INT64_MAX), uint64_t(INT64_MAX) + 1, UINT64_MAX}).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    auto integers = builder.Finish().ValueOrDie();
    for (int shape : {0, 1, 2, 3, 4}) {
        auto type = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 0);
        auto source = integers;
        if (shape == 1 || shape == 3 || shape == 4) {
            TypeDescriptor list(TYPE_ARRAY);
            list.children = {type};
            type = list;
            if (shape == 1) {
                arrow::Int32Builder offsets;
                ASSERT_TRUE(offsets.AppendValues({0, 1, 2, 3, 4, 5, 6}).ok());
                source = arrow::ListArray::FromArrays(*offsets.Finish().ValueOrDie(), *integers).ValueOrDie();
            } else if (shape == 3) {
                arrow::Int64Builder offsets;
                ASSERT_TRUE(offsets.AppendValues({0, 1, 2, 3, 4, 5, 6}).ok());
                source = arrow::LargeListArray::FromArrays(*offsets.Finish().ValueOrDie(), *integers).ValueOrDie();
            } else {
                source = arrow::FixedSizeListArray::FromArrays(integers, 1).ValueOrDie();
            }
        } else if (shape == 2) {
            TypeDescriptor record(TYPE_STRUCT);
            record.children = {type};
            record.field_names = {"value"};
            type = record;
            source = arrow::StructArray::Make({integers}, std::vector<std::string>{"value"}).ValueOrDie();
        }
        source = source->Slice(1);
        const auto* tuple = tuple_for_type(type);
        ASSERT_NE(nullptr, tuple);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", source->type())}), 5, {source});
        ChunkPtr chunk;
        ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
        std::vector<uint64_t> expected = {0, uint64_t(INT64_MAX), uint64_t(INT64_MAX) + 1, UINT64_MAX};
        for (size_t i = 0; i < 5; ++i) {
            const auto row = chunk->get_column_by_index(0)->get(i);
            const Datum* value = &row;
            if (shape == 1 || shape == 3 || shape == 4) value = &row.get_array()[0];
            if (shape == 2) value = &row.get_struct()[0];
            if (i == 4) {
                EXPECT_TRUE(value->is_null());
            } else {
                EXPECT_EQ(static_cast<int128_t>(expected[i]), value->get_int128());
            }
        }
    }
}

TEST_F(LanceConnectorTest, ConvertsAndValidatesDictionaryColumnsIncludingNested) {
    arrow::Int32Builder index_builder;
    ASSERT_TRUE(index_builder.AppendValues({1, 0}).ok());
    ASSERT_TRUE(index_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> indices;
    ASSERT_TRUE(index_builder.Finish(&indices).ok());

    arrow::StringBuilder str_builder;
    ASSERT_TRUE(str_builder.AppendValues({"alpha", "beta"}).ok());
    std::shared_ptr<arrow::Array> str_values;
    ASSERT_TRUE(str_builder.Finish(&str_values).ok());
    auto str_dict =
            arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int32(), arrow::utf8()), indices, str_values)
                    .ValueOrDie();
    const auto* varchar_tuple = tuple_for_type(TypeDescriptor::create_varchar_type(TypeDescriptor::MAX_VARCHAR_LENGTH));
    ASSERT_NE(nullptr, varchar_tuple);
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(
            _state.get(), varchar_tuple,
            arrow::RecordBatch::Make(arrow::schema({arrow::field("id", str_dict->type())}), 3, {str_dict}), &chunk));
    EXPECT_EQ("beta", chunk->get_column_by_index(0)->get(0).get_slice().to_string());
    EXPECT_EQ("alpha", chunk->get_column_by_index(0)->get(1).get_slice().to_string());
    EXPECT_TRUE(chunk->get_column_by_index(0)->is_null(2));

    // Incompatible dictionary value type must still fail closed with DataQualityError.
    EXPECT_TRUE(LanceNativeReader::convert_batch(
                        _state.get(), _tuple,
                        arrow::RecordBatch::Make(arrow::schema({arrow::field("id", str_dict->type())}), 3, {str_dict}),
                        &chunk)
                        .is_data_quality_error());

    // Nested Date32 dictionary must run Lance temporal range validation.
    for (int32_t days : {0, 2932897}) {
        arrow::Date32Builder date_builder;
        ASSERT_TRUE(date_builder.AppendValues({days, 1}).ok());
        std::shared_ptr<arrow::Array> date_values;
        ASSERT_TRUE(date_builder.Finish(&date_values).ok());
        auto date_dict = arrow::DictionaryArray::FromArrays(arrow::dictionary(arrow::int32(), arrow::date32()), indices,
                                                            date_values)
                                 .ValueOrDie();
        auto struct_array = arrow::StructArray::Make({date_dict}, std::vector<std::string>{"d"}).ValueOrDie();
        TypeDescriptor struct_type(TYPE_STRUCT);
        struct_type.field_names = {"d"};
        struct_type.children = {TypeDescriptor(TYPE_DATE)};
        const auto* struct_tuple = tuple_for_type(struct_type);
        ASSERT_NE(nullptr, struct_tuple);
        auto status = LanceNativeReader::convert_batch(
                _state.get(), struct_tuple,
                arrow::RecordBatch::Make(arrow::schema({arrow::field("id", struct_array->type())}), 3, {struct_array}),
                &chunk);
        if (days > 2932896) {
            EXPECT_TRUE(status.is_data_quality_error());
        } else {
            ASSERT_OK(status);
            EXPECT_EQ("1970-01-02", chunk->get_column_by_index(0)->get(0).get_struct()[0].get_date().to_string());
            EXPECT_EQ("1970-01-01", chunk->get_column_by_index(0)->get(1).get_struct()[0].get_date().to_string());
            EXPECT_TRUE(chunk->get_column_by_index(0)->get(2).get_struct()[0].is_null());
        }
    }
}

TEST_F(LanceConnectorTest, PreservesUnsignedIntegerRange) {
    const auto* tuple = tuple_for_type(TypeDescriptor(TYPE_BIGINT));
    ASSERT_NE(nullptr, tuple);
    arrow::UInt32Builder builder;
    ASSERT_TRUE(builder.Append(UINT32_MAX).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::uint32())}), 1, {array});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
    EXPECT_EQ(int64_t(UINT32_MAX), chunk->get_column_by_index(0)->get(0).get_int64());
}

TEST_F(LanceConnectorTest, RejectsOverflowInsteadOfDroppingRows) {
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Append(INT64_MAX).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::int64())}), 1, {array});
    ChunkPtr chunk;
    EXPECT_FALSE(LanceNativeReader::convert_batch(_state.get(), _tuple, batch, &chunk).ok());
}

TEST_F(LanceConnectorTest, RejectsMissingProjectedColumn) {
    arrow::Int32Builder builder;
    ASSERT_TRUE(builder.Append(10).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("other", arrow::int32())}), 1, {array});
    ChunkPtr chunk;
    EXPECT_TRUE(LanceNativeReader::convert_batch(_state.get(), _tuple, batch, &chunk).is_internal_error());
}

TEST_F(LanceConnectorTest, RejectsNarrowingNestedIntegerSchema) {
    TypeDescriptor type(TYPE_ARRAY);
    type.children.push_back(TypeDescriptor(TYPE_INT));
    const auto* tuple = tuple_for_type(type);
    ASSERT_NE(nullptr, tuple);
    auto values = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), values);
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(values->Append(INT64_MAX).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
    ChunkPtr chunk;
    EXPECT_TRUE(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk).is_data_quality_error());
}

TEST_F(LanceConnectorTest, ReassemblesProjectedLancePathsInSlotOrder) {
    TypeDescriptor type(TYPE_STRUCT);
    type.field_names = {"house.id", "quote`d"};
    type.children = {TypeDescriptor(TYPE_INT), TypeDescriptor(TYPE_INT)};
    const auto* tuple = tuple_for_type(type, "profile", false);
    ASSERT_NE(nullptr, tuple);
    std::vector<std::string> expected = {"profile.`house.id`", "profile.`quote``d`"};
    EXPECT_EQ(expected, LanceNativeReader::projection_columns(tuple));

    arrow::Int32Builder builder;
    ASSERT_TRUE(builder.Append(1).ok());
    ASSERT_TRUE(builder.Append(42).ok());
    std::shared_ptr<arrow::Array> ids;
    ASSERT_TRUE(builder.Finish(&ids).ok());
    ASSERT_TRUE(builder.Append(2).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto schema = arrow::schema({arrow::field(expected[1], values->type()), arrow::field(expected[0], ids->type())});
    auto batch = arrow::RecordBatch::Make(schema, 2, {values, ids});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch->Slice(1, 1), &chunk));
    auto row = chunk->get_column_by_index(0)->get(0);
    ASSERT_FALSE(row.is_null());
    ASSERT_EQ(2, row.get_struct().size());
    EXPECT_EQ(42, row.get_struct()[0].get_int32());
    EXPECT_TRUE(row.get_struct()[1].is_null());

    auto incomplete = arrow::RecordBatch::Make(arrow::schema({arrow::field(expected[0], ids->type())}), 2, {ids});
    EXPECT_TRUE(LanceNativeReader::convert_batch(_state.get(), tuple, incomplete, &chunk).is_internal_error());
}

TEST_F(LanceConnectorTest, KeepsNullableStructsAndArraysIntact) {
    TypeDescriptor profile(TYPE_STRUCT);
    profile.field_names = {"city"};
    profile.children = {TypeDescriptor(TYPE_INT)};
    const auto* nullable = tuple_for_type(profile, "profile", true);
    ASSERT_NE(nullptr, nullable);
    EXPECT_EQ(std::vector<std::string>{"profile"}, LanceNativeReader::projection_columns(nullable));
    TypeDescriptor array(TYPE_ARRAY);
    array.children = {profile};
    const auto* repeated = tuple_for_type(array, "profiles", false);
    ASSERT_NE(nullptr, repeated);
    EXPECT_EQ(std::vector<std::string>{"profiles"}, LanceNativeReader::projection_columns(repeated));
}

TEST_F(LanceConnectorTest, ProjectsStructChildrenByName) {
    arrow::StringBuilder strings;
    arrow::Int32Builder integers;
    ASSERT_TRUE(strings.Append("ignored").ok());
    ASSERT_TRUE(integers.Append(42).ok());
    std::shared_ptr<arrow::Array> a;
    std::shared_ptr<arrow::Array> b;
    ASSERT_TRUE(strings.Finish(&a).ok());
    ASSERT_TRUE(integers.Finish(&b).ok());
    auto fields = arrow::StructArray::Make({a, b}, std::vector<std::string>{"a", "b"}).ValueOrDie();
    TypeDescriptor projected(TYPE_STRUCT);
    projected.field_names = {"b"};
    projected.children = {TypeDescriptor(TYPE_INT)};
    for (bool nested : {false, true}) {
        TypeDescriptor type = projected;
        std::shared_ptr<arrow::Array> array = fields;
        if (nested) {
            type = TypeDescriptor(TYPE_ARRAY);
            type.children = {projected};
            array = arrow::FixedSizeListArray::FromArrays(fields, 1).ValueOrDie();
        }
        const auto* tuple = tuple_for_type(type);
        ASSERT_NE(nullptr, tuple);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
        ChunkPtr chunk;
        ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
        auto value = chunk->get_column_by_index(0)->get(0);
        auto result = nested ? value.get_array()[0].get_struct() : value.get_struct();
        ASSERT_EQ(1, result.size());
        EXPECT_EQ(42, result[0].get_int32());
    }
}

TEST_F(LanceConnectorTest, RejectsNarrowingStructIntegerByName) {
    arrow::Int32Builder first;
    arrow::Int64Builder second;
    ASSERT_TRUE(first.Append(7).ok());
    ASSERT_TRUE(second.Append(INT64_MAX).ok());
    std::shared_ptr<arrow::Array> a;
    std::shared_ptr<arrow::Array> b;
    ASSERT_TRUE(first.Finish(&a).ok());
    ASSERT_TRUE(second.Finish(&b).ok());
    auto fields = arrow::StructArray::Make({a, b}, std::vector<std::string>{"a", "b"}).ValueOrDie();
    TypeDescriptor projected(TYPE_STRUCT);
    projected.field_names = {"b"};
    projected.children = {TypeDescriptor(TYPE_INT)};
    for (bool nested : {false, true}) {
        TypeDescriptor type = projected;
        std::shared_ptr<arrow::Array> array = fields;
        if (nested) {
            type = TypeDescriptor(TYPE_ARRAY);
            type.children = {projected};
            array = arrow::FixedSizeListArray::FromArrays(fields, 1).ValueOrDie();
        }
        const auto* tuple = tuple_for_type(type);
        ASSERT_NE(nullptr, tuple);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
        ChunkPtr chunk;
        EXPECT_TRUE(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk).is_data_quality_error());
    }
}

TEST_F(LanceConnectorTest, PreservesTemporalSemanticsInsideStructs) {
    arrow::Date64Builder dates;
    arrow::TimestampBuilder timestamps(arrow::timestamp(arrow::TimeUnit::NANO, "Asia/Shanghai"),
                                       arrow::default_memory_pool());
    ASSERT_TRUE(dates.Append(-86400001).ok());
    ASSERT_TRUE(timestamps.Append(-1).ok());
    std::shared_ptr<arrow::Array> date;
    std::shared_ptr<arrow::Array> timestamp;
    ASSERT_TRUE(dates.Finish(&date).ok());
    ASSERT_TRUE(timestamps.Finish(&timestamp).ok());
    auto fields =
            arrow::StructArray::Make({date, timestamp}, std::vector<std::string>{"date", "timestamp"}).ValueOrDie();
    TypeDescriptor projected(TYPE_STRUCT);
    // Reverse descriptor order to exercise name-based conversion planning as well as recursion.
    projected.field_names = {"timestamp", "date"};
    projected.children = {TypeDescriptor(TYPE_DATETIME), TypeDescriptor(TYPE_DATE)};
    for (bool nested : {false, true}) {
        TypeDescriptor type = projected;
        std::shared_ptr<arrow::Array> array = fields;
        if (nested) {
            type = TypeDescriptor(TYPE_ARRAY);
            type.children = {projected};
            array = arrow::FixedSizeListArray::FromArrays(fields, 1).ValueOrDie();
        }
        const auto* tuple = tuple_for_type(type);
        ASSERT_NE(nullptr, tuple);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
        ChunkPtr chunk;
        ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
        auto value = chunk->get_column_by_index(0)->get(0);
        auto result = nested ? value.get_array()[0].get_struct() : value.get_struct();
        ASSERT_EQ(2, result.size());
        EXPECT_EQ(-1, result[0].get_timestamp().to_unix_microsecond());
        EXPECT_EQ("1969-12-30", result[1].get_date().to_string());
    }
}

TEST_F(LanceConnectorTest, CancelledQueryDoesNotRead) {
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    ASSERT_OK(source->open(_state.get()));
    _state->set_is_cancelled(true);
    ChunkPtr chunk;
    EXPECT_TRUE(source->get_next(_state.get(), &chunk).is_cancelled());
    EXPECT_EQ(0, source->raw_rows_read());
    source->close(_state.get());
}

TEST_F(LanceConnectorTest, ReadsNativeDatasetAcrossEveryFragment) {
    SyncPoint::GetInstance()->DisableProcessing();
    TTableDescriptor table;
    table.__set_id(7);
    table.__set_tableType(TTableType::LANCE_TABLE);
    TLanceTable lance;
    lance.__set_lance_dataset_uri(LANCE_TEST_DATASET);
    table.__set_lanceTable(lance);
    _tuple->set_table_desc(_state->obj_pool()->add(new LanceTableDescriptor(table)));
    LanceDataSourceProvider provider(nullptr, _plan);
    auto source = provider.create_data_source(_range);
    ASSERT_OK(source->open(_state.get()));
    std::vector<int32_t> ids;
    while (true) {
        ChunkPtr chunk;
        auto status = source->get_next(_state.get(), &chunk);
        if (status.is_end_of_file()) break;
        ASSERT_OK(status);
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            ids.push_back(chunk->get_column_by_index(0)->get(i).get_int32());
        }
    }
    source->close(_state.get());
    source->close(_state.get());
    std::sort(ids.begin(), ids.end());
    EXPECT_EQ((std::vector<int32_t>{0, 1, 2, 3, 4, 5, 6}), ids);
    EXPECT_EQ(7, source->raw_rows_read());
    EXPECT_EQ(7, source->num_rows_read());
}

TEST_F(LanceConnectorTest, NativeReaderUsesDescriptorVersionWithoutLatestFallback) {
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    for (int64_t version : {1, 999999}) {
        TTableDescriptor thrift;
        thrift.__set_id(7);
        thrift.__set_tableType(TTableType::LANCE_TABLE);
        TLanceTable lance;
        lance.__set_lance_dataset_uri(LANCE_TEST_DATASET);
        lance.__set_lance_dataset_version(version);
        thrift.__set_lanceTable(lance);
        _tuple->set_table_desc(_state->obj_pool()->add(new LanceTableDescriptor(thrift)));
        LanceNativeReader reader;
        Status status = reader.open(_state.get(), _tuple, LANCE_TEST_DATASET, cloud);
        if (version == 1) {
            ASSERT_OK(status);
            size_t rows = 0;
            while (true) {
                ChunkPtr chunk;
                status = reader.get_next(_state.get(), &chunk);
                if (status.is_end_of_file()) break;
                ASSERT_OK(status);
                rows += chunk->num_rows();
            }
            EXPECT_EQ(7, rows);
        } else {
            // A missing snapshot must fail, even though the dataset's latest version exists.
            EXPECT_FALSE(status.ok());
        }
    }
}

TEST_F(LanceConnectorTest, ReopenResetsProjectionAndBufferedBatch) {
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    LanceNativeReader reader;
    ASSERT_OK(reader.open(_state.get(), _tuple, LANCE_TEST_DATASET, cloud));
    ChunkPtr chunk;
    ASSERT_OK(reader.get_next(_state.get(), &chunk));
    const auto* tuple = tuple_for_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 0), "u64");
    ASSERT_NE(nullptr, tuple);
    // Reopen before EOF: the old Arrow batch and projected field list must be replaced.
    ASSERT_OK(reader.open(_state.get(), tuple, LANCE_TEST_DATASET, cloud));
    size_t rows = 0;
    while (true) {
        auto status = reader.get_next(_state.get(), &chunk);
        if (status.is_end_of_file()) break;
        ASSERT_OK(status);
        ASSERT_EQ(1, chunk->num_columns());
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            const auto value = chunk->get_column_by_index(0)->get(i).get_int128();
            EXPECT_GE(value, static_cast<int128_t>(UINT64_MAX) - 6);
            EXPECT_LE(value, static_cast<int128_t>(UINT64_MAX));
        }
        rows += chunk->num_rows();
    }
    EXPECT_EQ(7, rows);
    reader.close();
    reader.close();
}

TEST_F(LanceConnectorTest, TracksAndReleasesNativeArrowMemory) {
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    LanceNativeReader reader;
    ASSERT_OK(reader.open(_state.get(), _tuple, LANCE_TEST_DATASET, cloud));
    const int64_t before = _state->instance_mem_tracker()->consumption();
    ChunkPtr chunk;
    ASSERT_OK(reader.get_next(_state.get(), &chunk));
    EXPECT_GT(_state->instance_mem_tracker()->consumption(), before);
    reader.close();
    EXPECT_EQ(before, _state->instance_mem_tracker()->consumption());
}

TEST_F(LanceConnectorTest, RejectsNativeBatchOverMemoryLimit) {
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    LanceNativeReader reader;
    ASSERT_OK(reader.open(_state.get(), _tuple, LANCE_TEST_DATASET, cloud));
    const int64_t before = _state->instance_mem_tracker()->consumption();
    _state->instance_mem_tracker()->set_limit(before);
    ChunkPtr chunk;
    EXPECT_TRUE(reader.get_next(_state.get(), &chunk).is_mem_limit_exceeded());
    reader.close();
    EXPECT_EQ(before, _state->instance_mem_tracker()->consumption());
    _state->instance_mem_tracker()->set_limit(-1);
}

TEST_F(LanceConnectorTest, NativeUnsigned64PreservesDecimalPrecision) {
    const auto* tuple = tuple_for_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 0), "u64");
    ASSERT_NE(nullptr, tuple);
    TCloudConfiguration cloud;
    cloud.__set_cloud_type(TCloudType::DEFAULT);
    LanceNativeReader reader;
    ASSERT_OK(reader.open(_state.get(), tuple, LANCE_TEST_DATASET, cloud));
    ChunkPtr chunk;
    ASSERT_OK(reader.get_next(_state.get(), &chunk));
    const auto value = chunk->get_column_by_index(0)->get(0).get_int128();
    EXPECT_GE(value, static_cast<int128_t>(UINT64_MAX) - 6);
    EXPECT_LE(value, static_cast<int128_t>(UINT64_MAX));
    reader.close();
}

TEST_F(LanceConnectorTest, PreservesDate32BoundariesNullsAndSliceOffset) {
    const auto* tuple = tuple_for_type(TypeDescriptor(TYPE_DATE));
    ASSERT_NE(nullptr, tuple);
    arrow::Date32Builder builder;
    // The out-of-range prefix is outside the slice and must not be read.
    ASSERT_TRUE(builder.Append(INT32_MAX).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.AppendValues({-719528, -1, 0, 2932896}).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());
    array = array->Slice(1);
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 5, {array});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk));
    auto column = chunk->get_column_by_index(0);
    EXPECT_TRUE(column->get(0).is_null());
    EXPECT_EQ("0000-01-01", column->get(1).get_date().to_string());
    EXPECT_EQ("1969-12-31", column->get(2).get_date().to_string());
    EXPECT_EQ("1970-01-01", column->get(3).get_date().to_string());
    EXPECT_EQ("9999-12-31", column->get(4).get_date().to_string());
}

TEST_F(LanceConnectorTest, RejectsOutOfRangeDate32) {
    const auto* tuple = tuple_for_type(TypeDescriptor(TYPE_DATE));
    ASSERT_NE(nullptr, tuple);
    for (int32_t days : {-719529, 2932897, INT32_MIN, INT32_MAX}) {
        SCOPED_TRACE(days);
        arrow::Date32Builder builder;
        ASSERT_TRUE(builder.Append(days).ok());
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
        ChunkPtr chunk;
        EXPECT_TRUE(LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk).is_data_quality_error());
        EXPECT_EQ(nullptr, chunk);
    }
}

TEST_F(LanceConnectorTest, ValidatesDate32InsideListsAndStructs) {
    for (int32_t days : {-719529, -719528, 2932896, 2932897, INT32_MIN, INT32_MAX}) {
        SCOPED_TRACE(days);
        arrow::Date32Builder builder;
        ASSERT_TRUE(builder.Append(days).ok());
        std::shared_ptr<arrow::Array> date;
        ASSERT_TRUE(builder.Finish(&date).ok());
        auto fields = arrow::StructArray::Make({date}, std::vector<std::string>{"date"}).ValueOrDie();
        TypeDescriptor record(TYPE_STRUCT);
        record.field_names = {"date"};
        record.children = {TypeDescriptor(TYPE_DATE)};
        for (bool fixed_size : {false, true}) {
            SCOPED_TRACE(fixed_size);
            TypeDescriptor type(TYPE_ARRAY);
            type.children = {record};
            std::shared_ptr<arrow::Array> array;
            if (fixed_size) {
                array = arrow::FixedSizeListArray::FromArrays(fields, 1).ValueOrDie();
            } else {
                arrow::Int32Builder offsets;
                ASSERT_TRUE(offsets.AppendValues({0, 1}).ok());
                std::shared_ptr<arrow::Array> offset_array;
                ASSERT_TRUE(offsets.Finish(&offset_array).ok());
                array = arrow::ListArray::FromArrays(*offset_array, *fields).ValueOrDie();
            }
            const auto* tuple = tuple_for_type(type);
            ASSERT_NE(nullptr, tuple);
            auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 1, {array});
            ChunkPtr chunk;
            auto status = LanceNativeReader::convert_batch(_state.get(), tuple, batch, &chunk);
            if (days < -719528 || days > 2932896) {
                EXPECT_TRUE(status.is_data_quality_error());
                EXPECT_EQ(nullptr, chunk);
            } else {
                ASSERT_OK(status);
                auto value = chunk->get_column_by_index(0)->get(0).get_array()[0].get_struct()[0].get_date();
                EXPECT_EQ(days == -719528 ? "0000-01-01" : "9999-12-31", value.to_string());
            }
        }
    }
}

TEST_F(LanceConnectorTest, PreservesUtcDateAndNegativeTimestampFractions) {
    const auto* date_tuple = tuple_for_type(TypeDescriptor(TYPE_DATE));
    ASSERT_NE(nullptr, date_tuple);
    arrow::Date64Builder dates;
    ASSERT_TRUE(dates.AppendValues({-1, -86400001, 0}).ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(dates.Finish(&array).ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 3, {array});
    ChunkPtr chunk;
    ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), date_tuple, batch, &chunk));
    EXPECT_EQ("1969-12-31", chunk->get_column_by_index(0)->get(0).get_date().to_string());
    EXPECT_EQ("1969-12-30", chunk->get_column_by_index(0)->get(1).get_date().to_string());
    EXPECT_EQ("1970-01-01", chunk->get_column_by_index(0)->get(2).get_date().to_string());

    const auto* timestamp_tuple = tuple_for_type(TypeDescriptor(TYPE_DATETIME));
    ASSERT_NE(nullptr, timestamp_tuple);
    for (auto unit : {arrow::TimeUnit::SECOND, arrow::TimeUnit::MILLI, arrow::TimeUnit::MICRO, arrow::TimeUnit::NANO}) {
        arrow::TimestampBuilder timestamps(arrow::timestamp(unit, "Asia/Shanghai"), arrow::default_memory_pool());
        ASSERT_TRUE(timestamps.AppendValues({-1, 0}).ok());
        ASSERT_TRUE(timestamps.Finish(&array).ok());
        batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", array->type())}), 2, {array});
        ASSERT_OK(LanceNativeReader::convert_batch(_state.get(), timestamp_tuple, batch, &chunk));
        const auto timestamp = chunk->get_column_by_index(0)->get(0).get_timestamp();
        EXPECT_EQ(unit == arrow::TimeUnit::SECOND ? -1000000 : unit == arrow::TimeUnit::MILLI ? -1000 : -1,
                  timestamp.to_unix_microsecond());
        auto value = timestamp.to_string();
        EXPECT_EQ(0, value.find("1969-12-31 23:59:59"));
        EXPECT_EQ("1970-01-01 00:00:00", chunk->get_column_by_index(0)->get(1).get_timestamp().to_string());
    }
}

} // namespace starrocks::connector
