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

#include "exec/pipeline/scan/olap_scan_operator.h"

#include <cstdlib>
#include <map>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "common/util/table_metrics.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "exec/exec_env.h"
#include "exec/olap_scan_node.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/scan/olap_chunk_source.h"
#include "exec/pipeline/scan/olap_scan_prepare_operator.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"
#include "exec_primitive/runtime_filter/runtime_filter_probe.h"
#include "gtest/gtest.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/delta_column_group.h"
#include "storage/index/inverted/builtin/bm25_scoring.h"
#include "storage/query/olap_fixed_morsel_queue.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "storage/tablet_schema_helper.h"

namespace starrocks::pipeline {

namespace {

void expect_vector_index_counter(RuntimeProfile* profile, const char* name, const char* parent) {
    auto it = profile->_counter_map.find(name);
    ASSERT_NE(it, profile->_counter_map.end()) << name;
    EXPECT_EQ(it->second.second, parent) << name;
    EXPECT_EQ(it->second.first->value(), 0) << name;
}

void expect_vector_index_counters(RuntimeProfile* profile) {
    ASSERT_NE(profile, nullptr);
    expect_vector_index_counter(profile, "VectorIndex", "SegmentInit");
    expect_vector_index_counter(profile, "VectorIndexLoad", "VectorIndex");
    expect_vector_index_counter(profile, "VectorIndexCacheLookup", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexFileOpenAndGetSize", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexFileRead", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexDeserialize", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexSearcherCreate", "VectorIndexLoad");
    expect_vector_index_counter(profile, "VectorIndexCacheHit", "VectorIndexCacheLookup");
    expect_vector_index_counter(profile, "VectorIndexCacheMiss", "VectorIndexCacheLookup");
    expect_vector_index_counter(profile, "VectorIndexSearch", "VectorIndex");
    expect_vector_index_counter(profile, "VectorANNSearch", "VectorIndexSearch");
    expect_vector_index_counter(profile, "VectorResultProcess", "VectorIndexSearch");
    expect_vector_index_counter(profile, "VectorIndexFilterRows", "VectorIndexSearch");
}

void expect_sample_counter(RuntimeProfile* profile, const char* name, TUnit::type unit, int64_t value) {
    auto it = profile->_counter_map.find(name);
    ASSERT_NE(it, profile->_counter_map.end()) << name;
    EXPECT_EQ(it->second.second, "SegmentRead") << name;
    EXPECT_EQ(it->second.first->type(), unit) << name;
    EXPECT_EQ(it->second.first->value(), value) << name;
}

} // namespace

class OlapScanOperatorTest : public ::testing::Test {
public:
    void SetUp() override;

protected:
    ObjectPool _object_pool;
    RuntimeState _runtime_state;
    TDescriptorTable _thrift_tbl;
    const int64_t _chunk_size = 4096;
    DescriptorTbl* _tbl = nullptr;
    TPlanNode _tnode;
    ChunkBufferLimiterPtr _chunk_buffer_limiter;
    QueryContext _query_ctx;
    std::unique_ptr<FragmentDictState> _fragment_dict_state;
};

void OlapScanOperatorTest::SetUp() {
    TTableDescriptor t_table_desc;
    t_table_desc.id = 1;
    t_table_desc.tableType = TTableType::OLAP_TABLE;
    _thrift_tbl.tableDescriptors.emplace_back(t_table_desc);

    TTupleDescriptor t_tuple_desc;
    t_tuple_desc.id = 1;
    t_tuple_desc.tableId = 1;
    _thrift_tbl.tupleDescriptors.emplace_back(t_tuple_desc);

    _tnode.row_tuples.emplace_back(1);

    Status st = DescriptorTbl::create(&_runtime_state, &_object_pool, _thrift_tbl, &_tbl, _chunk_size);
    ASSERT_TRUE(st.ok());

    _runtime_state.set_desc_tbl(_tbl);
    _fragment_dict_state = std::make_unique<FragmentDictState>();
    _runtime_state.set_fragment_dict_state(_fragment_dict_state.get());
    _chunk_buffer_limiter = std::make_unique<UnlimitedChunkBufferLimiter>();

    _query_ctx.init_mem_tracker(-1, RuntimeEnv::GetInstance()->process_mem_tracker());
    _runtime_state.set_query_ctx(&_query_ctx, &_query_ctx.query_runtime_state(), _query_ctx.object_pool());
}

TEST_F(OlapScanOperatorTest, test_finish_sequence) {
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("OlapScanPrepareOperator::prepare",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    SyncPoint::GetInstance()->SetCallBack("ScanOperatorFactory::prepare",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    SyncPoint::GetInstance()->SetCallBack("OlapScanContext::parse_conjuncts",
                                          [](void* arg) { *(Status*)arg = Status::EndOfFile(""); });

    Morsels morsels;
    OlapFixedMorselQueue morsel_queue(std::move(morsels));

    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));

    // create operator factory
    OlapScanPrepareOperatorFactory scan_prepare_operator_factory(1, 1, &scan_node, scan_ctx_factory);
    Status st = scan_prepare_operator_factory.prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());

    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    st = scan_operator_factory.prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());

    // create operator
    auto scan_prepare_operator = scan_prepare_operator_factory.create(1, 0);
    ASSERT_TRUE(scan_prepare_operator != nullptr);
    down_cast<OlapScanPrepareOperator*>(scan_prepare_operator.get())->add_morsel_queue(&morsel_queue);

    auto scan_operator = scan_operator_factory.create(1, 0);
    ASSERT_TRUE(scan_operator != nullptr);

    // operator prepare
    st = scan_prepare_operator->prepare(&_runtime_state);
    ASSERT_TRUE(st.ok());

    // pull chunk
    SyncPoint::GetInstance()->SetCallBack("OlapScnPrepareOperator::pull_chunk::before_set_finished",
                                          [&scan_operator](void* arg) { ASSERT_FALSE(scan_operator->has_output()); });
    SyncPoint::GetInstance()->SetCallBack("OlapScnPrepareOperator::pull_chunk::after_set_finished",
                                          [&scan_operator](void* arg) { ASSERT_FALSE(scan_operator->has_output()); });
    SyncPoint::GetInstance()->SetCallBack("OlapScnPrepareOperator::pull_chunk::after_set_prepare_finished",
                                          [&scan_operator](void* arg) { ASSERT_FALSE(scan_operator->has_output()); });

    auto ret = scan_prepare_operator->pull_chunk(&_runtime_state);
    ASSERT_TRUE(ret.status().is_end_of_file());

    scan_node.close(&_runtime_state);

    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(OlapScanOperatorTest, legacy_scan_registers_vector_index_counters) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    // Legacy Gin counters still attach to the node profile instead of the scan profile.
    ADD_TIMER(scan_node._runtime_profile, "SegmentInit");

    scan_node._init_counter(&_runtime_state);

    expect_vector_index_counters(scan_node._scan_profile);
    scan_node.close(&_runtime_state);
}

TEST_F(OlapScanOperatorTest, pipeline_chunk_source_registers_vector_index_counters) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));
    TScanRange scan_range;
    auto chunk_source = scan_operator->create_chunk_source(std::make_unique<ScanMorsel>(1, scan_range), 0);
    auto* olap_chunk_source = down_cast<OlapChunkSource*>(chunk_source.get());

    ASSERT_TRUE(olap_chunk_source->ChunkSource::prepare(&_runtime_state).ok());
    olap_chunk_source->_init_counter(&_runtime_state);

    expect_vector_index_counters(olap_chunk_source->_runtime_profile);
    scan_node.close(&_runtime_state);
}

// Each sample counter must report its own statistic. SampleTime used to be fed sample_population_size,
// so a block/page count was rendered as a duration in the profile.
TEST_F(OlapScanOperatorTest, sample_counters_report_their_own_statistic) {
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node,
                                                            scan_ctx_factory->get_or_create(0));
    TScanRange scan_range;
    auto chunk_source = scan_operator->create_chunk_source(std::make_unique<ScanMorsel>(1, scan_range), 0);
    auto* olap_chunk_source = down_cast<OlapChunkSource*>(chunk_source.get());

    ASSERT_TRUE(olap_chunk_source->ChunkSource::prepare(&_runtime_state).ok());
    olap_chunk_source->_runtime_state = &_runtime_state;
    olap_chunk_source->_init_counter(&_runtime_state);

    FragmentRuntimeState fragment_runtime_state;
    _runtime_state.set_fragment_runtime_state(&fragment_runtime_state);

    // _update_counter() only reads the reader statistics and the table metrics, so a reader over an empty
    // schema is enough to check how the sample statistics are mapped onto the profile counters.
    olap_chunk_source->_table_metrics = std::make_shared<TableMetrics>(1, false);
    olap_chunk_source->_reader = std::make_shared<TabletReader>(nullptr, Version(0, 1), Schema(),
                                                                TabletSchemaHelper::create_tablet_schema());

    olap_chunk_source->_params.sample_options.__set_enable_sampling(true);
    olap_chunk_source->_params.sample_options.__set_sample_method(SampleMethod::BY_BLOCK);
    olap_chunk_source->_params.sample_options.__set_probability_percent(10);

    // Distinct values so that a counter fed from the wrong statistic is unambiguous.
    auto* stats = olap_chunk_source->_reader->mutable_stats();
    stats->sample_time_ns = 111;
    stats->sample_build_histogram_time_ns = 222;
    stats->sample_size = 333;
    stats->sample_population_size = 444;
    stats->sample_build_histogram_count = 555;

    olap_chunk_source->_update_counter();

    auto* profile = olap_chunk_source->_runtime_profile;
    expect_sample_counter(profile, "SampleTime", TUnit::TIME_NS, 111);
    expect_sample_counter(profile, "SampleBuildHistogramTime", TUnit::TIME_NS, 222);
    expect_sample_counter(profile, "SampleSize", TUnit::UNIT, 333);
    expect_sample_counter(profile, "SamplePopulationSize", TUnit::UNIT, 444);
    expect_sample_counter(profile, "SampleBuildHistogramCount", TUnit::UNIT, 555);

    scan_node.close(&_runtime_state);
}

TEST_F(OlapScanOperatorTest, bm25_prepare_uses_visible_primary_key_column) {
    constexpr int64_t kBaseVersion = 2;
    constexpr int64_t kUpdatedVersion = 3;
    constexpr uint32_t kApplyTimeoutMs = 10000;
    constexpr int32_t kKeyColumn = 0;
    constexpr int32_t kDocColumn = 1;
    constexpr int32_t kUntouchedColumn = 2;
    constexpr SlotId kKeySlot = 0;
    constexpr SlotId kDocSlot = 1;
    constexpr SlotId kScoreSlot = 2;
    auto* engine = StorageEngine::instance();
    TCreateTabletReq request;
    request.tablet_id = rand();
    request.__set_version(1);
    request.tablet_schema.schema_hash = rand();
    request.tablet_schema.short_key_column_count = 1;
    request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
    request.tablet_schema.storage_type = TStorageType::COLUMN;
    for (const auto& [name, type] : {std::pair{"pk", TPrimitiveType::BIGINT},
                                     {"doc", TPrimitiveType::VARCHAR},
                                     {"untouched", TPrimitiveType::INT}}) {
        TColumn column;
        column.column_name = name;
        column.__set_is_key(column.column_name == "pk");
        column.column_type.type = type;
        if (type == TPrimitiveType::VARCHAR) column.column_type.__set_len(255);
        request.tablet_schema.columns.push_back(column);
    }
    TOlapTableIndex index;
    index.__set_index_id(1);
    index.__set_index_name("gin_doc");
    index.__set_columns({"doc"});
    index.__set_index_type(TIndexType::GIN);
    index.__set_common_properties({{"imp_lib", "builtin"}});
    index.__set_index_properties({{"parser", "english"}, {"index_options", "docs_and_freqs"}});
    request.tablet_schema.__set_indexes({index});
    ASSERT_OK(engine->create_tablet(request));
    auto tablet = engine->tablet_manager()->get_tablet(request.tablet_id, false);
    ASSERT_NE(nullptr, tablet);
    DeferOp drop_tablet([&] { EXPECT_OK(engine->tablet_manager()->drop_tablet(tablet->tablet_id())); });

    auto write_rowset = [&](const std::vector<std::string>& docs, bool partial) -> StatusOr<RowsetSharedPtr> {
        RowsetWriterContext context;
        context.rowset_id = engine->next_rowset_id();
        context.tablet_id = tablet->tablet_id();
        context.tablet_schema_hash = tablet->schema_hash();
        context.rowset_path_prefix = tablet->schema_hash_path();
        context.rowset_state = COMMITTED;
        context.segments_overlap = NONOVERLAPPING;
        context.tablet_schema = tablet->tablet_schema();
        if (partial) {
            context.referenced_column_ids = {kKeyColumn, kDocColumn};
            context.full_tablet_schema = tablet->tablet_schema();
            context.tablet_schema = TabletSchema::create(context.full_tablet_schema, context.referenced_column_ids);
            context.is_partial_update = true;
            context.partial_update_mode = PartialUpdateMode::COLUMN_UPDATE_MODE;
        }
        std::unique_ptr<RowsetWriter> writer;
        RETURN_IF_ERROR(RowsetFactory::create_rowset_writer(context, &writer));
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(context.tablet_schema), docs.size());
        for (size_t row = 0; row < docs.size(); ++row) {
            chunk->get_column_raw_ptr_by_index(kKeyColumn)->append_datum(Datum(static_cast<int64_t>(row)));
            chunk->get_column_raw_ptr_by_index(kDocColumn)->append_datum(Datum(Slice(docs[row])));
            if (!partial) chunk->get_column_raw_ptr_by_index(kUntouchedColumn)->append_datum(Datum(int32_t{0}));
        }
        RETURN_IF_ERROR(writer->flush_chunk(*chunk));
        ASSIGN_OR_RETURN(auto rowset, writer->build());
        rowset->set_schema(tablet->tablet_schema());
        return rowset;
    };
    const std::vector<std::string> base_docs = {"apple", "banana banana", "cherry"};
    const std::vector<std::string> updated_docs = {"apple apple apple", "apple", "cherry"};
    ASSIGN_OR_ABORT(auto base, write_rowset(base_docs, false));
    ASSERT_OK(tablet->rowset_commit(kBaseVersion, base, kApplyTimeoutMs));
    ASSIGN_OR_ABORT(auto update, write_rowset({updated_docs[0], updated_docs[1]}, true));
    ASSERT_OK(tablet->rowset_commit(kUpdatedVersion, update, kApplyTimeoutMs));
    DeltaColumnGroupList dcgs;
    ASSERT_OK(base->new_dcg_loader()->load(
            TabletSegmentId{tablet->tablet_id(), base->rowset_meta()->get_rowset_seg_id()}, kUpdatedVersion, &dcgs));
    ASSERT_EQ(1, dcgs.size());
    ASSERT_EQ(kUpdatedVersion, dcgs[0]->version());
    ASSERT_EQ(1, dcgs[0]->relative_column_files().size());
    EXPECT_TRUE(dcgs[0]->relative_column_files()[0].ends_with(".cols"));
    ASSERT_OK(FileSystem::Default()->path_exists(dcgs[0]->column_files(tablet->schema_hash_path())[0]));

    for (const auto& [name, type] :
         {std::pair{"pk", TYPE_BIGINT}, {"doc", TYPE_VARCHAR}, {"__bm25_score", TYPE_DOUBLE}}) {
        TSlotDescriptor slot;
        slot.__set_id(_thrift_tbl.slotDescriptors.size());
        slot.__set_parent(1);
        slot.__set_slotType(TypeDescriptor(type).to_thrift());
        slot.__set_colName(name);
        slot.__set_isMaterialized(true);
        slot.__set_isNullable(false);
        _thrift_tbl.slotDescriptors.push_back(slot);
    }
    _thrift_tbl.tupleDescriptors.front().__set_tableId(_thrift_tbl.tableDescriptors.front().id);
    ASSERT_OK(DescriptorTbl::create(&_runtime_state, &_object_pool, _thrift_tbl, &_tbl, _chunk_size));
    _runtime_state.set_desc_tbl(_tbl);
    _runtime_state.set_exec_env(ExecEnv::GetInstance());
    _runtime_state.set_chunk_size(_chunk_size);
    _runtime_state.init_instance_mem_tracker();
    FragmentRuntimeState fragment_runtime_state;
    _runtime_state.set_fragment_runtime_state(&fragment_runtime_state);
    _tnode.__set_limit(-1);
    _tnode.olap_scan_node.__set_tuple_id(1);
    _tnode.olap_scan_node.__set_is_preaggregation(true);
    TBM25ColumnQuery column_query;
    column_query.__set_column_id("doc");
    column_query.__set_query("apple");
    TBM25SearchOptions bm25;
    bm25.__set_enable(true);
    bm25.__set_columns({column_query});
    bm25.__set_score_column_name("__bm25_score");
    bm25.__set_score_slot_id(kScoreSlot);
    bm25.__set_k1(1.2);
    bm25.__set_b(0.75);
    bm25.__set_topk(0);
    _tnode.olap_scan_node.__set_bm25_search_options(bm25);
    OlapScanNode scan_node(&_object_pool, _tnode, *_tbl);
    DeferOp close_node([&] { scan_node.close(&_runtime_state); });
    auto scan_ctx_factory =
            std::make_shared<OlapScanContextFactory>(&scan_node, 1, false, false, std::move(_chunk_buffer_limiter));
    auto scan_ctx = scan_ctx_factory->get_or_create(0);
    RuntimeFilterProbeCollector runtime_filters;
    ASSERT_OK(scan_ctx->parse_conjuncts(&_runtime_state, {}, &runtime_filters, 0));
    OlapScanOperatorFactory scan_operator_factory(1, &scan_node, scan_ctx_factory);
    auto scan_operator = std::make_shared<OlapScanOperator>(&scan_operator_factory, 1, 0, 1, &scan_node, scan_ctx);

    for (int64_t version : {kBaseVersion, kUpdatedVersion}) {
        SCOPED_TRACE(version);
        TScanRange scan_range;
        scan_range.internal_scan_range.__set_tablet_id(tablet->tablet_id());
        scan_range.internal_scan_range.__set_schema_hash(std::to_string(tablet->schema_hash()));
        scan_range.internal_scan_range.__set_version(std::to_string(version));
        ASSIGN_OR_ABORT(auto rowsets, OlapScanNode::capture_tablet_rowsets(tablet, &scan_range.internal_scan_range));
        DeferOp release_rowsets([&] { Rowset::release_readers(rowsets); });
        auto morsel = std::make_unique<ScanMorsel>(1, scan_range);
        morsel->set_delta_rowsets(std::vector<BaseRowsetSharedPtr>(rowsets.begin(), rowsets.end()));
        auto chunk_source = scan_operator->create_chunk_source(std::move(morsel), 0);
        auto* source = down_cast<OlapChunkSource*>(chunk_source.get());
        DeferOp close_source([&] { source->close(&_runtime_state); });
        auto* previous_dcg_timer = source->_runtime_profile->get_counter("GetDeltaColumnGroup");
        const int64_t previous_dcg_ns = previous_dcg_timer == nullptr ? 0 : previous_dcg_timer->value();
        ASSERT_OK(source->prepare(&_runtime_state));
        const auto& stats = source->_params.bm25_stats;
        ASSERT_NE(nullptr, stats);
        EXPECT_EQ(base_docs.size(), stats->N);
        EXPECT_EQ(std::vector<std::string>{"apple"}, stats->terms);
        const bool updated = version == kUpdatedVersion;
        EXPECT_NEAR(updated ? 5.0 / 3 : 4.0 / 3, stats->avgdl, 1e-9);
        ASSERT_EQ(1, stats->idf.size());
        EXPECT_NEAR(bm25_idf(3, updated ? 2 : 1), stats->idf[0], 1e-9);
        auto* dcg_timer = source->_runtime_profile->get_counter("GetDeltaColumnGroup");
        ASSERT_NE(nullptr, dcg_timer);
        EXPECT_EQ(TUnit::TIME_NS, dcg_timer->type());
        EXPECT_GT(dcg_timer->value(), previous_dcg_ns);

        const auto& expected_docs = updated ? updated_docs : base_docs;
        std::map<int64_t, double> scores;
        while (true) {
            ChunkPtr chunk;
            auto status = source->_read_chunk(&_runtime_state, &chunk);
            if (status.is_end_of_file()) break;
            ASSERT_OK(status);
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                auto key = chunk->get_column_by_slot_id(kKeySlot)->get(row).get_int64();
                ASSERT_GE(key, 0);
                ASSERT_LT(static_cast<size_t>(key), expected_docs.size());
                EXPECT_EQ(expected_docs[key], chunk->get_column_by_slot_id(kDocSlot)->get(row).get_slice().to_string());
                scores.emplace(key, chunk->get_column_by_slot_id(kScoreSlot)->get(row).get_double());
            }
        }
        ASSERT_EQ(base_docs.size(), scores.size());
        EXPECT_NEAR(bm25_term(updated ? 3 : 1, updated ? 3 : 1, stats->idf[0], *stats), scores.at(0), 1e-9);
        EXPECT_NEAR(updated ? bm25_term(1, 1, stats->idf[0], *stats) : 0, scores.at(1), 1e-9);
        EXPECT_DOUBLE_EQ(0, scores.at(2));
        EXPECT_GT(scores.at(0), scores.at(1));
    }
}

} // namespace starrocks::pipeline
