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

#include "storage/rowset_merger.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/global_dict/types.h"
#include "column/raw_data_visitor.h"
#include "column/schema.h"
#include "common/config_compaction_fwd.h"
#include "common/config_exec_fwd.h"
#include "gutil/strings/substitute.h"
#include "gutil/walltime.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "storage/tablet_reader.h"
#include "storage/tablet_updates.h"
#include "storage/update_manager.h"
#include "storage_primitive/empty_iterator.h"
#include "storage_primitive/primary_key_encoder.h"
#include "storage_primitive/union_iterator.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

class TestRowsetWriter : public RowsetWriter {
public:
    ~TestRowsetWriter() override = default;

    Status init() override { return Status::OK(); }

    Status add_chunk(const Chunk& chunk) override {
        std::vector<uint64_t> rssid_rowids;
        return add_chunk(chunk, rssid_rowids);
    }

    Status add_chunk(const Chunk& chunk, const std::vector<uint64_t>& rssid_rowids) override {
        added_chunks.emplace_back(&chunk);
        added_chunk_num_rows.emplace_back(chunk.num_rows());
        all_pks->append(*(chunk.get_column_raw_ptr_by_index(0)), 0, chunk.num_rows());
        return Status::OK();
    }

    Status flush_chunk(const Chunk& chunk, SegmentPB* seg_info = nullptr) override { return Status::NotSupported(""); }

    Status flush_chunk_with_deletes(const Chunk& upserts, const Column& deletes, SegmentPB*) override {
        return Status::NotSupported("");
    }

    Status add_rowset(const RowsetSharedPtr& rowset) override { return Status::NotSupported(""); }

    Status add_rowset_for_linked_schema_change(const RowsetSharedPtr& rowset,
                                               const SchemaMapping& schema_mapping) override {
        return Status::NotSupported("");
    }

    StatusOr<RowsetSharedPtr> build() override { return RowsetSharedPtr(); }

    Version version() override { return {}; }

    int64_t num_rows() override { return all_pks->size(); }

    int64_t total_data_size() override { return 0; }

    RowsetId rowset_id() override { return {}; }

    Status flush() override { return Status::OK(); }
    Status flush_columns() override { return Status::OK(); }
    Status final_flush() override { return Status::OK(); }

    Status add_columns(const Chunk& chunk, const std::vector<uint32_t>& column_indexes, bool is_key) override {
        std::vector<uint64_t> rssid_rowids;
        return add_columns(chunk, column_indexes, is_key, rssid_rowids);
    }

    Status add_columns(const Chunk& chunk, const std::vector<uint32_t>& column_indexes, bool is_key,
                       const std::vector<uint64_t>& rssid_rowids) override {
        if (is_key) {
            all_pks->append(*(chunk.get_column_raw_ptr_by_index(0)), 0, chunk.num_rows());
        } else {
            for (size_t i = 0; i < column_indexes.size(); ++i) {
                auto column_index = column_indexes[i];
                DCHECK_LT(column_index - 1, non_key_columns.size());
                non_key_columns[column_index - 1]->append(*(chunk.get_column_raw_ptr_by_index(i)), 0, chunk.num_rows());
            }
        }
        return Status::OK();
    }

    MutableColumnPtr all_pks;
    vector<uint32_t> all_rssids;
    std::vector<const Chunk*> added_chunks;
    std::vector<size_t> added_chunk_num_rows;

    MutableColumns non_key_columns;
};

class RowsetMergerTest : public testing::Test {
public:
    RowsetSharedPtr create_rowset(const TabletSharedPtr& tablet, const vector<int64_t>& keys,
                                  Column* one_delete = nullptr) {
        // TODO(cbl): test multi-segment rowsets
        RowsetWriterContext writer_context;
        RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
        writer_context.rowset_id = rowset_id;
        writer_context.tablet_id = tablet->tablet_id();
        writer_context.tablet_schema_hash = tablet->schema_hash();
        writer_context.partition_id = 0;
        writer_context.rowset_path_prefix = tablet->schema_hash_path();
        writer_context.rowset_state = COMMITTED;
        writer_context.tablet_schema = tablet->tablet_schema();
        writer_context.version.first = 0;
        writer_context.version.second = 0;
        writer_context.segments_overlap = NONOVERLAPPING;
        std::unique_ptr<RowsetWriter> writer;
        EXPECT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &writer).ok());
        auto schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto cols = chunk->columns();
        for (int64_t key : keys) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(key));
            cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 1000 + 2)));
        }
        if (one_delete == nullptr && !keys.empty()) {
            CHECK_OK(writer->flush_chunk(*chunk));
        } else if (one_delete == nullptr) {
            CHECK_OK(writer->flush());
        } else if (one_delete != nullptr) {
            CHECK_OK(writer->flush_chunk_with_deletes(*chunk, *one_delete));
        }
        return *writer->build();
    }

    void create_tablet(int64_t tablet_id, int32_t schema_hash) {
        TCreateTabletReq request;
        request.tablet_id = tablet_id;
        request.__set_version(1);
        request.__set_version_hash(0);
        request.tablet_schema.schema_hash = schema_hash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
        request.tablet_schema.storage_type = TStorageType::COLUMN;

        TColumn k1;
        k1.column_name = "pk";
        k1.__set_is_key(true);
        k1.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        request.tablet_schema.columns.emplace_back(k1);

        TColumn k2;
        k2.column_name = "v1";
        k2.__set_is_key(false);
        k2.__set_type_desc(ExprsTestHelper::SmallIntTTypeDesc);
        request.tablet_schema.columns.emplace_back(k2);

        TColumn k3;
        k3.column_name = "v2";
        k3.__set_is_key(false);
        k3.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        request.tablet_schema.columns.emplace_back(k3);
        auto st = StorageEngine::instance()->create_tablet(request);
        ASSERT_TRUE(st.ok()) << st.to_string();
        _tablet = StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id);
        ASSERT_TRUE(_tablet);
    }

    void TearDown() override {
        if (_tablet) {
            StorageEngine::instance()->tablet_manager()->drop_tablet(_tablet->tablet_id());
            _tablet.reset();
        }
    }

protected:
    TabletSharedPtr _tablet;
};

static ChunkIteratorPtr create_tablet_iterator(TabletReader& reader, Schema& schema) {
    TabletReaderParams params;
    if (!reader.prepare().ok()) {
        LOG(ERROR) << "reader prepare failed";
        return nullptr;
    }
    std::vector<ChunkIteratorPtr> seg_iters;
    if (!reader.get_segment_iterators(params, &seg_iters).ok()) {
        LOG(ERROR) << "reader get segment iterators fail";
        return nullptr;
    }
    if (seg_iters.empty()) {
        return new_empty_iterator(schema, DEFAULT_CHUNK_SIZE);
    }
    return new_union_iterator(seg_iters);
}

static ssize_t read_until_eof(const ChunkIteratorPtr& iter) {
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    size_t count = 0;
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

static ssize_t read_tablet(const TabletSharedPtr& tablet, int64_t version) {
    Schema schema = ChunkHelper::convert_schema(tablet->tablet_schema());
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    return read_until_eof(iter);
}

static ChunkPtr create_large_varchar_chunk(size_t num_rows, size_t value_size) {
    auto field = std::make_shared<Field>(0, "v", TYPE_VARCHAR, false);
    auto schema = std::make_shared<Schema>(Fields{field});
    auto column = BinaryColumn::create();
    std::string value(value_size, 'x');
    std::vector<Slice> values(num_rows, Slice(value));
    column->append_strings(values.data(), values.size());
    return std::make_shared<Chunk>(Columns{std::move(column)}, schema);
}

TEST_F(RowsetMergerTest, compaction_chunk_clone_empty_releases_capacity) {
    auto chunk = create_large_varchar_chunk(256, 4096);
    const auto memory_before_reset = chunk->memory_usage();
    ASSERT_GT(memory_before_reset, 512 * 1024);

    chunk->reset();
    ASSERT_EQ(0, chunk->num_rows());
    const auto memory_after_reset = chunk->memory_usage();
    ASSERT_GT(memory_after_reset, memory_before_reset / 2);

    chunk = chunk->clone_empty(0);
    EXPECT_EQ(0, chunk->num_rows());
    EXPECT_LT(chunk->memory_usage(), memory_after_reset / 8);
}

TEST_F(RowsetMergerTest, compaction_chunk_reset_memory_tracker_threshold_percent_triggers_output_chunk_release) {
    const auto old_vector_chunk_size = config::vector_chunk_size;
    const auto old_reset_memory_tracker_threshold_percent =
            config::compaction_chunk_reset_memory_tracker_threshold_percent;
    const auto old_vertical_compaction_max_columns_per_group = config::vertical_compaction_max_columns_per_group;
    DeferOp restore_config([&]() {
        config::vector_chunk_size = old_vector_chunk_size;
        config::compaction_chunk_reset_memory_tracker_threshold_percent = old_reset_memory_tracker_threshold_percent;
        config::vertical_compaction_max_columns_per_group = old_vertical_compaction_max_columns_per_group;
    });

    config::vector_chunk_size = 2;
    config::compaction_chunk_reset_memory_tracker_threshold_percent = 0;
    config::vertical_compaction_max_columns_per_group = 5;

    MemTracker tracker(-1, "compaction_chunk_reset_test", nullptr);
    tracker.consume(1);
    MemTracker* old_tracker = tls_thread_status.set_mem_tracker(&tracker);
    DeferOp restore_tracker([&]() { tls_thread_status.set_mem_tracker(old_tracker); });

    create_tablet(GetCurrentTimeMicros(), GetCurrentTimeMicros() & 0x7fffffff);
    std::vector<int64_t> pks = {1, 2, 3, 4, 5};
    auto rowset = create_rowset(_tablet, pks);
    ASSERT_TRUE(_tablet->rowset_commit(2, rowset).ok());
    std::vector<RowsetSharedPtr> applied_rowsets;
    ASSERT_TRUE(_tablet->updates()->get_applied_rowsets(2, &applied_rowsets).ok());

    TestRowsetWriter writer;
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    ASSERT_TRUE(PrimaryKeyEncoder::create_column(schema, &writer.all_pks, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1)
                        .ok());
    MergeConfig cfg;
    ASSERT_TRUE(compaction_merge_rowsets(*_tablet, 2, {rowset}, &writer, cfg).ok());
    ASSERT_EQ(pks.size(), writer.all_pks->size());
    ASSERT_GE(writer.added_chunks.size(), 2);
    EXPECT_NE(writer.added_chunks[0], writer.added_chunks[1]);
}

TEST_F(RowsetMergerTest, chunk_size_estimation_loads_unloaded_rowset) {
    const auto old_compaction_memory_limit_per_worker = config::compaction_memory_limit_per_worker;
    const auto old_vector_chunk_size = config::vector_chunk_size;
    DeferOp restore_config([&]() {
        config::compaction_memory_limit_per_worker = old_compaction_memory_limit_per_worker;
        config::vector_chunk_size = old_vector_chunk_size;
    });
    config::compaction_memory_limit_per_worker = 1;
    config::vector_chunk_size = 4096;

    create_tablet(GetCurrentTimeMicros(), GetCurrentTimeMicros() & 0x7fffffff);
    std::vector<int64_t> pks = {1, 2, 3, 4, 5, 6, 7, 8};
    auto rowset = create_rowset(_tablet, pks);
    ASSERT_OK(_tablet->rowset_commit(2, rowset));
    std::vector<RowsetSharedPtr> applied_rowsets;
    ASSERT_OK(_tablet->updates()->get_applied_rowsets(2, &applied_rowsets));

    RowsetSharedPtr unloaded_rowset;
    ASSERT_OK(RowsetFactory::create_rowset(_tablet->tablet_schema(), rowset->rowset_path(), rowset->rowset_meta(),
                                           &unloaded_rowset, _tablet->data_dir()->get_meta()));
    ASSERT_TRUE(unloaded_rowset->segments().empty());

    TestRowsetWriter writer;
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    ASSERT_OK(PrimaryKeyEncoder::create_column(schema, &writer.all_pks, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1));
    MergeConfig cfg;
    ASSERT_OK(compaction_merge_rowsets(*_tablet, 2, {unloaded_rowset}, &writer, cfg));
    ASSERT_EQ(pks.size(), writer.all_pks->size());
    ASSERT_FALSE(writer.added_chunk_num_rows.empty());
    for (size_t num_rows : writer.added_chunk_num_rows) {
        EXPECT_EQ(1, num_rows);
    }
}

TEST_F(RowsetMergerTest, horizontal_merge) {
    config::vertical_compaction_max_columns_per_group = 5;

    srand(GetCurrentTimeMicros());
    create_tablet(rand(), rand());
    const int max_segments = 8;
    const int num_segment = 1 + rand() % max_segments;
    const int N = 500000 + rand() % 1000000;
    MergeConfig cfg;
    LOG(INFO) << "merge test #rowset:" << num_segment << " #row:" << N;
    vector<uint32_t> rssids(N);
    vector<vector<int64_t>> segments(num_segment);
    for (int i = 0; i < N; i++) {
        rssids[i] = rand() % num_segment;
        segments[rssids[i]].emplace_back(i);
    }
    vector<RowsetSharedPtr> rowsets(num_segment * 2);
    for (int i = 0; i < num_segment; i++) {
        auto rs = create_rowset(_tablet, segments[i]);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2, rs).ok());
        rowsets[i] = rs;
    }

    std::vector<int64_t> pks;
    for (int i = 0; i < num_segment; i++) {
        Int64Column deletes;
        deletes.append_numbers(segments[i].data(), sizeof(int64_t) * (segments[i].size() / 2));
        auto rs = create_rowset(_tablet, {}, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2 + num_segment, rs).ok());
        rowsets[i + num_segment] = rs;
        pks.insert(pks.end(), segments[i].begin() + segments[i].size() / 2, segments[i].end());
    }
    std::sort(pks.begin(), pks.end());

    int64_t version = num_segment * 2 + 1;
    EXPECT_EQ(pks.size(), read_tablet(_tablet, version));
    TestRowsetWriter writer;
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    ASSERT_TRUE(PrimaryKeyEncoder::create_column(schema, &writer.all_pks, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1)
                        .ok());
    ASSERT_TRUE(compaction_merge_rowsets(*_tablet, version, rowsets, &writer, cfg).ok());
    ASSERT_EQ(pks.size(), writer.all_pks->size());
    RawDataVisitor visitor;
    ASSERT_TRUE(writer.all_pks->accept(&visitor).ok());
    const auto* raw_pk_array = reinterpret_cast<const int64_t*>(visitor.result());

    for (int64_t i = 0; i < pks.size(); i++) {
        ASSERT_EQ(pks[i], raw_pk_array[i]);
    }
}

TEST_F(RowsetMergerTest, vertical_merge) {
    const auto old_columns = config::vertical_compaction_max_columns_per_group;
    const auto old_chunk_size = config::vector_chunk_size;
    DeferOp restore_config([&] {
        config::vertical_compaction_max_columns_per_group = old_columns;
        config::vector_chunk_size = old_chunk_size;
    });
    config::vertical_compaction_max_columns_per_group = 1;
    constexpr int chunk_size = 4096;
    config::vector_chunk_size = chunk_size;

    create_tablet(rand(), rand());
    // Use the maximum fan-in of the random fixture. After deleting half of every segment,
    // each input still contributes a full chunk and two more rows to the merge.
    constexpr int num_segment = 9;
    constexpr int N = num_segment * (2 * chunk_size + 3);
    MergeConfig cfg;
    cfg.algorithm = VERTICAL_COMPACTION;
    vector<vector<int64_t>> segments(num_segment);
    for (int i = 0; i < N; i++) {
        // Reverse every other stripe so both consecutive and interleaved keys appear.
        int slot = i % num_segment;
        int segment = (i / num_segment) % 2 == 0 ? slot : num_segment - 1 - slot;
        segments[segment].emplace_back(i);
    }
    vector<RowsetSharedPtr> rowsets(num_segment * 2);
    for (int i = 0; i < num_segment; i++) {
        auto rs = create_rowset(_tablet, segments[i]);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2, rs).ok());
        rowsets[i] = rs;
    }

    std::vector<int64_t> pks;
    for (int i = 0; i < num_segment; i++) {
        Int64Column deletes;
        deletes.append_numbers(segments[i].data(), sizeof(int64_t) * (segments[i].size() / 2));
        auto rs = create_rowset(_tablet, {}, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2 + num_segment, rs).ok());
        rowsets[i + num_segment] = rs;
        pks.insert(pks.end(), segments[i].begin() + segments[i].size() / 2, segments[i].end());
    }
    std::sort(pks.begin(), pks.end());

    int64_t version = num_segment * 2 + 1;
    EXPECT_EQ(pks.size(), read_tablet(_tablet, version));
    TestRowsetWriter writer;
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    ASSERT_TRUE(PrimaryKeyEncoder::create_column(schema, &writer.all_pks, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1)
                        .ok());
    writer.non_key_columns.emplace_back(Int16Column::create());
    writer.non_key_columns.emplace_back(Int32Column::create());
    ASSERT_TRUE(compaction_merge_rowsets(*_tablet, version, rowsets, &writer, cfg).ok());

    ASSERT_EQ(pks.size(), writer.all_pks->size());
    ASSERT_EQ(2, writer.non_key_columns.size());
    ASSERT_EQ(pks.size(), writer.non_key_columns[0]->size());
    ASSERT_EQ(pks.size(), writer.non_key_columns[1]->size());
    RawDataVisitor pk_visitor, k2_visitor, k3_visitor;
    ASSERT_TRUE(writer.all_pks->accept(&pk_visitor).ok());
    ASSERT_TRUE(writer.non_key_columns[0]->accept(&k2_visitor).ok());
    ASSERT_TRUE(writer.non_key_columns[1]->accept(&k3_visitor).ok());
    const auto* raw_pk_array = reinterpret_cast<const int64_t*>(pk_visitor.result());
    const auto* raw_k2_array = reinterpret_cast<const int16_t*>(k2_visitor.result());
    const auto* raw_k3_array = reinterpret_cast<const int32_t*>(k3_visitor.result());
    for (int64_t i = 0; i < pks.size(); i++) {
        ASSERT_EQ(pks[i], raw_pk_array[i]);
        ASSERT_EQ(pks[i] % 100 + 1, raw_k2_array[i]);
        ASSERT_EQ(pks[i] % 1000 + 2, raw_k3_array[i]);
    }
}

TEST_F(RowsetMergerTest, horizontal_merge_seq) {
    config::vertical_compaction_max_columns_per_group = 5;

    srand(GetCurrentTimeMicros());
    create_tablet(rand(), rand());
    const int max_segments = 8;
    const int num_segment = 1 + rand() % max_segments;
    const int N = 500000 + rand() % 1000000;
    MergeConfig cfg;
    // small size test
    //    const int num_segment = 3;
    //    const int N = 30;
    //    MergeConfig cfg;
    LOG(INFO) << "seq merge test #rowset:" << num_segment << " #row:" << N;
    vector<uint32_t> rssids(N);
    vector<vector<int64_t>> segments(num_segment);
    for (int i = 0; i < N; i++) {
        rssids[i] = num_segment * i / N;
        segments[rssids[i]].emplace_back(i);
    }
    vector<RowsetSharedPtr> rowsets(num_segment * 2);
    for (int i = 0; i < num_segment; i++) {
        auto rs = create_rowset(_tablet, segments[i]);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2, rs).ok());
        rowsets[i] = rs;
    }

    std::vector<int64_t> pks;
    for (int i = 0; i < num_segment; i++) {
        Int64Column deletes;
        deletes.append_numbers(segments[i].data(), sizeof(int64_t) * (segments[i].size() / 2));
        auto rs = create_rowset(_tablet, {}, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2 + num_segment, rs).ok());
        rowsets[i + num_segment] = rs;
        pks.insert(pks.end(), segments[i].begin() + segments[i].size() / 2, segments[i].end());
    }
    std::sort(pks.begin(), pks.end());

    int64_t version = num_segment * 2 + 1;
    EXPECT_EQ(pks.size(), read_tablet(_tablet, version));
    TestRowsetWriter writer;
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    ASSERT_TRUE(PrimaryKeyEncoder::create_column(schema, &writer.all_pks, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1)
                        .ok());
    ASSERT_TRUE(compaction_merge_rowsets(*_tablet, version, rowsets, &writer, cfg).ok());
    ASSERT_EQ(pks.size(), writer.all_pks->size());
    RawDataVisitor visitor;
    ASSERT_TRUE(writer.all_pks->accept(&visitor).ok());
    const auto* raw_pk_array = reinterpret_cast<const int64_t*>(visitor.result());
    for (int64_t i = 0; i < pks.size(); i++) {
        ASSERT_EQ(pks[i], raw_pk_array[i]);
    }
}

TEST_F(RowsetMergerTest, vertical_merge_seq) {
    config::vertical_compaction_max_columns_per_group = 1;

    srand(GetCurrentTimeMicros());
    create_tablet(rand(), rand());
    const int max_segments = 8;
    const int num_segment = 2 + rand() % max_segments;
    const int N = 500000 + rand() % 1000000;
    MergeConfig cfg;
    cfg.algorithm = VERTICAL_COMPACTION;
    vector<uint32_t> rssids(N);
    vector<vector<int64_t>> segments(num_segment);
    for (int i = 0; i < N; i++) {
        rssids[i] = num_segment * i / N;
        segments[rssids[i]].emplace_back(i);
    }
    vector<RowsetSharedPtr> rowsets(num_segment * 2);
    for (int i = 0; i < num_segment; i++) {
        auto rs = create_rowset(_tablet, segments[i]);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2, rs).ok());
        rowsets[i] = rs;
    }

    std::vector<int64_t> pks;
    for (int i = 0; i < num_segment; i++) {
        Int64Column deletes;
        deletes.append_numbers(segments[i].data(), sizeof(int64_t) * (segments[i].size() / 2));
        auto rs = create_rowset(_tablet, {}, &deletes);
        ASSERT_TRUE(_tablet->rowset_commit(i + 2 + num_segment, rs).ok());
        rowsets[i + num_segment] = rs;
        pks.insert(pks.end(), segments[i].begin() + segments[i].size() / 2, segments[i].end());
    }
    std::sort(pks.begin(), pks.end());

    int64_t version = num_segment * 2 + 1;
    EXPECT_EQ(pks.size(), read_tablet(_tablet, version));
    TestRowsetWriter writer;
    Schema schema = ChunkHelper::convert_schema(_tablet->tablet_schema());
    ASSERT_TRUE(PrimaryKeyEncoder::create_column(schema, &writer.all_pks, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1)
                        .ok());
    writer.non_key_columns.emplace_back(Int16Column::create());
    writer.non_key_columns.emplace_back(Int32Column::create());
    ASSERT_TRUE(compaction_merge_rowsets(*_tablet, version, rowsets, &writer, cfg).ok());

    ASSERT_EQ(pks.size(), writer.all_pks->size());
    ASSERT_EQ(2, writer.non_key_columns.size());
    ASSERT_EQ(pks.size(), writer.non_key_columns[0]->size());
    ASSERT_EQ(pks.size(), writer.non_key_columns[1]->size());
    RawDataVisitor pk_visitor2, k2_visitor2, k3_visitor2;
    ASSERT_TRUE(writer.all_pks->accept(&pk_visitor2).ok());
    ASSERT_TRUE(writer.non_key_columns[0]->accept(&k2_visitor2).ok());
    ASSERT_TRUE(writer.non_key_columns[1]->accept(&k3_visitor2).ok());
    const auto* raw_pk_array = reinterpret_cast<const int64_t*>(pk_visitor2.result());
    const auto* raw_k2_array = reinterpret_cast<const int16_t*>(k2_visitor2.result());
    const auto* raw_k3_array = reinterpret_cast<const int32_t*>(k3_visitor2.result());
    for (int64_t i = 0; i < pks.size(); i++) {
        ASSERT_EQ(pks[i], raw_pk_array[i]);
        ASSERT_EQ(pks[i] % 100 + 1, raw_k2_array[i]);
        ASSERT_EQ(pks[i] % 1000 + 2, raw_k3_array[i]);
    }
}

} // namespace starrocks
