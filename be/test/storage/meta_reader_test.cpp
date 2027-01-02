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

#include "storage/meta_reader.h"

#include <gtest/gtest.h>

#include <memory>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "platform/key_cache.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment_writer.h"

namespace starrocks {
using fs::delete_file;

class SegmentMetaCollecterTest : public ::testing::Test {
public:
    SegmentMetaCollecterTest() {
        TabletSchemaPB schema_pb;
        auto col = schema_pb.add_column();
        col->set_name("c0");
        col->set_type("INT");
        col->set_is_key(true);
        col->set_is_nullable(false);
        _tablet_schema = TabletSchema::create(schema_pb);

        _segment_name = "segment_meta_collector_test.dat";
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(_segment_name));
        auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
        WritableFileOptions options{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                    .encryption_info = encryption_pair.info};
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(options, _segment_name));
        SegmentWriter writer(std::move(wf), 0, _tablet_schema, SegmentWriterOptions());
        EXPECT_OK(writer.init());
        uint64_t file_size, index_size, footer_pos;
        EXPECT_OK(writer.finalize(&file_size, &index_size, &footer_pos));

        FileInfo file_info{.path = _segment_name, .encryption_meta = encryption_pair.encryption_meta};
        ASSIGN_OR_ABORT(_segment, Segment::open(fs, file_info, 0, _tablet_schema));
    }

    ~SegmentMetaCollecterTest() { delete_file(_segment_name); }

protected:
    static const OlapReaderStatistics& stats_of(const SegmentMetaCollecter& collecter) { return collecter._stats; }

    std::string _segment_name;
    TabletSchemaCSPtr _tablet_schema;
    SegmentSharedPtr _segment;
    std::string _segment_encryption_meta;

    // Helper method to create array column
    MutableColumnPtr create_array_column() {
        auto elements = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto offsets = UInt32Column::create();
        return ArrayColumn::create(std::move(elements), std::move(offsets));
    }
};

TEST_F(SegmentMetaCollecterTest, test_init) {
    SegmentMetaCollecter collecter(_segment);
    SegmentMetaCollectOptions options;
    EXPECT_FALSE(collecter.init(nullptr, options).ok());

    SegmentMetaCollecterParams params;
    EXPECT_FALSE(collecter.init(&params, options).ok());

    params.fields.emplace_back("rows");
    EXPECT_FALSE(collecter.init(&params, options).ok());

    params.field_type.emplace_back(LogicalType::TYPE_INT);
    EXPECT_FALSE(collecter.init(&params, options).ok());

    params.cids.emplace_back(0);
    EXPECT_FALSE(collecter.init(&params, options).ok());

    params.read_page.emplace_back(false);
    EXPECT_FALSE(collecter.init(&params, options).ok());

    params.tablet_schema = _tablet_schema;
    EXPECT_OK(collecter.init(&params, options));
}

TEST_F(SegmentMetaCollecterTest, test_open_and_collect) {
    SegmentMetaCollecter collecter(_segment);

    // init() has not been called
    EXPECT_FALSE(collecter.open().ok());

    SegmentMetaCollecterParams params;
    params.fields.emplace_back("rows");
    params.field_type.emplace_back(LogicalType::TYPE_INT);
    params.cids.emplace_back(0);
    params.read_page.emplace_back(false);
    params.tablet_schema = _tablet_schema;
    SegmentMetaCollectOptions options;
    EXPECT_OK(collecter.init(&params, options));
    EXPECT_OK(collecter.open());

    std::vector<Column*> columns;
    EXPECT_FALSE(collecter.collect(&columns).ok());

    auto col = Int64Column::create();
    columns.emplace_back(col.get());

    EXPECT_OK(collecter.collect(&columns));
    EXPECT_EQ(1, col->size());
    EXPECT_EQ(0, col->get(0).get_int64());
}

TEST_F(SegmentMetaCollecterTest, test_init_with_dcg_options) {
    SegmentMetaCollecter collecter(_segment);
    SegmentMetaCollecterParams params;
    params.fields.emplace_back("rows");
    params.field_type.emplace_back(LogicalType::TYPE_INT);
    params.cids.emplace_back(0);
    params.read_page.emplace_back(false);
    params.tablet_schema = _tablet_schema;

    // Test with DCG options for primary key table
    SegmentMetaCollectOptions pk_options;
    pk_options.is_primary_keys = true;
    pk_options.tablet_id = 12345;
    pk_options.segment_id = 0;
    pk_options.version = 100;
    pk_options.pk_rowsetid = 1;
    // Note: dcg_loader is nullptr, which is valid for segments without DCG
    EXPECT_OK(collecter.init(&params, pk_options));

    // Test with DCG options for non-primary key table
    SegmentMetaCollecter collecter2(_segment);
    SegmentMetaCollectOptions non_pk_options;
    non_pk_options.is_primary_keys = false;
    non_pk_options.tablet_id = 12345;
    non_pk_options.segment_id = 0;
    RowsetId rowset_id;
    rowset_id.init(1, 2, 0, 0);
    non_pk_options.rowsetid = rowset_id;
    EXPECT_OK(collecter2.init(&params, non_pk_options));
}

TEST_F(SegmentMetaCollecterTest, test_collect_flat_json_meta_fields) {
    // Create a proper JSON segment with actual data
    TabletSchemaPB json_schema_pb;
    auto json_col = json_schema_pb.add_column();
    json_col->set_name("json_col");
    json_col->set_type("JSON");
    json_col->set_is_key(false);
    json_col->set_is_nullable(true);
    auto json_tablet_schema = TabletSchema::create(json_schema_pb);

    // Create JSON segment with dictionary-encoded string data
    std::string json_segment_name = "json_meta_collector_test.dat";
    DeferOp defer_op([&] { delete_file(json_segment_name); });
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(json_segment_name));
    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    WritableFileOptions file_options{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                     .encryption_info = encryption_pair.info};
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(file_options, json_segment_name));

    SegmentWriterOptions seg_opts;
    seg_opts.flat_json_config = std::make_shared<FlatJsonConfig>();
    seg_opts.flat_json_config->set_flat_json_enabled(true);
    SegmentWriter json_writer(std::move(wf), 0, json_tablet_schema, seg_opts);
    EXPECT_OK(json_writer.init());

    // Create JSON data with repeated string values for dictionary encoding
    auto json_column = JsonColumn::create();
    std::vector<std::string> json_strings = {R"({"name": "Alice", "city": "Beijing"})",
                                             R"({"name": "Bob", "city": "Beijing"})",
                                             R"({"name": "Alice", "city": "Shanghai"})"};

    for (const auto& json_str : json_strings) {
        JsonValue json_value;
        ASSERT_OK(JsonValue::parse(json_str, &json_value));
        json_column->append(&json_value);
    }

    SchemaPtr chunk_schema = std::make_shared<Schema>(json_tablet_schema->schema());
    auto chunk = std::make_shared<Chunk>(Columns{json_column}, chunk_schema);
    for (int i = 0; i < 100; i++) {
        ASSERT_OK(json_writer.append_chunk(*chunk));
    }

    uint64_t file_size, index_size, footer_pos;
    EXPECT_OK(json_writer.finalize(&file_size, &index_size, &footer_pos));

    // Open the JSON segment
    FileInfo json_file_info{.path = json_segment_name, .encryption_meta = encryption_pair.encryption_meta};
    ASSIGN_OR_ABORT(auto json_segment, Segment::open(fs, json_file_info, 0, json_tablet_schema));
    const auto* root_reader = json_segment->column(0);
    ASSERT_NE(nullptr, root_reader);
    ASSERT_TRUE(root_reader->is_flat_json());
    ASSERT_NE(nullptr, root_reader->sub_readers());

    uint64_t child_mem_footprint = 0;
    for (const auto& child : *root_reader->sub_readers()) {
        child_mem_footprint += child->total_mem_footprint();
    }
    ASSERT_GT(child_mem_footprint, 0);
    ASSERT_EQ(child_mem_footprint, root_reader->total_mem_footprint());

    // Test metadata collection from a Flat JSON column.
    SegmentMetaCollecter json_collecter(json_segment);
    SegmentMetaCollecterParams params;
    params.fields = {META_DICT_MERGE, META_COLUMN_SIZE};
    params.field_type = {LogicalType::TYPE_ARRAY, LogicalType::TYPE_BIGINT};
    params.cids = {0, 0};
    params.read_page = {true, false};
    params.tablet_schema = json_tablet_schema;
    params.low_cardinality_threshold = 1000;
    SegmentMetaCollectOptions options;
    EXPECT_OK(json_collecter.init(&params, options));
    EXPECT_OK(json_collecter.open());

    auto array_col = create_array_column();
    auto column_size_col = Int64Column::create();
    std::vector<Column*> columns{array_col.get(), column_size_col.get()};
    ASSERT_OK(json_collecter.collect(&columns));
    EXPECT_GT(array_col->size(), 0);
    EXPECT_EQ("[['Beijing','Shanghai'], ['Alice','Bob']]", array_col->debug_string());
    ASSERT_EQ(1, column_size_col->size());
    EXPECT_EQ(static_cast<int64_t>(root_reader->total_mem_footprint()), column_size_col->get(0).get_int64());
}

TEST_F(SegmentMetaCollecterTest, test_collect_multiple_meta_fields) {
    // Create a segment with data
    TabletSchemaPB schema_pb;
    auto col0 = schema_pb.add_column();
    col0->set_name("c0");
    col0->set_type("INT");
    col0->set_is_key(true);
    col0->set_is_nullable(false);
    col0->set_unique_id(0);

    auto col1 = schema_pb.add_column();
    col1->set_name("c1");
    col1->set_type("VARCHAR");
    col1->set_length(100);
    col1->set_is_key(false);
    col1->set_is_nullable(true);
    col1->set_unique_id(1);

    auto tablet_schema = TabletSchema::create(schema_pb);

    std::string segment_name = "test_multiple_meta_fields.dat";
    DeferOp defer_op([&] { delete_file(segment_name); });
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(segment_name));
    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    WritableFileOptions file_options{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                     .encryption_info = encryption_pair.info};
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(file_options, segment_name));

    SegmentWriter writer(std::move(wf), 0, tablet_schema, SegmentWriterOptions());
    EXPECT_OK(writer.init());

    // Write some test data
    auto int_col = Int32Column::create();
    auto varchar_col = BinaryColumn::create();
    auto null_col = NullColumn::create();

    for (int i = 0; i < 100; i++) {
        int_col->append(i);
        varchar_col->append(fmt::format("value_{}", i));
        null_col->append(i % 10 == 0); // 10% null values
    }

    auto nullable_varchar = NullableColumn::create(varchar_col, null_col);
    auto chunk = std::make_shared<Chunk>(Columns{int_col, nullable_varchar},
                                         std::make_shared<Schema>(tablet_schema->schema()));
    ASSERT_OK(writer.append_chunk(*chunk));

    uint64_t file_size, index_size, footer_pos;
    EXPECT_OK(writer.finalize(&file_size, &index_size, &footer_pos));

    FileInfo file_info{.path = segment_name, .encryption_meta = encryption_pair.encryption_meta};
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, file_info, 0, tablet_schema));

    // Test collecting multiple meta fields
    SegmentMetaCollecter collecter(segment);
    SegmentMetaCollecterParams params;

    // Collect rows
    params.fields.emplace_back("rows");
    params.field_type.emplace_back(LogicalType::TYPE_BIGINT);
    params.cids.emplace_back(0);
    params.read_page.emplace_back(false);

    // Collect column size
    params.fields.emplace_back("column_size");
    params.field_type.emplace_back(LogicalType::TYPE_BIGINT);
    params.cids.emplace_back(1);
    params.read_page.emplace_back(false);

    params.tablet_schema = tablet_schema;
    SegmentMetaCollectOptions collect_options;
    EXPECT_OK(collecter.init(&params, collect_options));
    EXPECT_OK(collecter.open());

    auto rows_col = Int64Column::create();
    auto size_col = Int64Column::create();
    std::vector<Column*> columns = {rows_col.get(), size_col.get()};

    EXPECT_OK(collecter.collect(&columns));
    EXPECT_EQ(1, rows_col->size());
    EXPECT_EQ(100, rows_col->get(0).get_int64()); // 100 rows written
    EXPECT_EQ(1, size_col->size());
    EXPECT_GT(size_col->get(0).get_int64(), 0); // Column size should be > 0
}

TEST_F(SegmentMetaCollecterTest, test_get_dcg_segment_without_dcg) {
    // Test that _get_dcg_segment returns nullptr when no DCG is present
    SegmentMetaCollecter collecter(_segment);
    SegmentMetaCollecterParams params;
    params.fields.emplace_back("rows");
    params.field_type.emplace_back(LogicalType::TYPE_INT);
    params.cids.emplace_back(0);
    params.read_page.emplace_back(false);
    params.tablet_schema = _tablet_schema;

    SegmentMetaCollectOptions options;
    // No dcg_loader provided, so no DCG will be loaded
    EXPECT_OK(collecter.init(&params, options));
    EXPECT_OK(collecter.open());

    // The collecter should work normally without DCG
    auto col = Int64Column::create();
    std::vector<Column*> columns = {col.get()};
    EXPECT_OK(collecter.collect(&columns));
    EXPECT_EQ(1, col->size());
}

// Mock DeltaColumnGroupLoader for testing
class MockDeltaColumnGroupLoader : public DeltaColumnGroupLoader {
public:
    MockDeltaColumnGroupLoader() = default;
    ~MockDeltaColumnGroupLoader() override = default;

    Status load(const TabletSegmentId& tsid, int64_t version, DeltaColumnGroupList* pdcgs) override {
        if (_dcgs.empty()) {
            return Status::OK();
        }
        *pdcgs = _dcgs;
        return Status::OK();
    }

    Status load(int64_t tablet_id, RowsetId rowsetid, uint32_t segment_id, int64_t version,
                DeltaColumnGroupList* pdcgs) override {
        if (_dcgs.empty()) {
            return Status::OK();
        }
        *pdcgs = _dcgs;
        return Status::OK();
    }

    void set_dcgs(const DeltaColumnGroupList& dcgs) { _dcgs = dcgs; }

private:
    DeltaColumnGroupList _dcgs;
};

TEST_F(SegmentMetaCollecterTest, test_init_with_mock_dcg_loader) {
    // Test that SegmentMetaCollecter can initialize with a DCG loader
    // Even though we don't have actual DCG files, we can test the initialization path

    SegmentMetaCollecter collecter(_segment);
    SegmentMetaCollecterParams params;
    params.fields.emplace_back("rows");
    params.field_type.emplace_back(LogicalType::TYPE_INT);
    params.cids.emplace_back(0);
    params.read_page.emplace_back(false);
    params.tablet_schema = _tablet_schema;

    // Create mock DCG loader
    auto mock_loader = std::make_shared<MockDeltaColumnGroupLoader>();

    // Create a DCG with no actual files (empty DCG list)
    DeltaColumnGroupList empty_dcgs;
    mock_loader->set_dcgs(empty_dcgs);

    SegmentMetaCollectOptions options;
    options.is_primary_keys = true;
    options.tablet_id = 12345;
    options.segment_id = 0;
    options.version = 100;
    options.pk_rowsetid = 1;
    options.dcg_loader = mock_loader;

    // Should initialize successfully even with DCG loader
    EXPECT_OK(collecter.init(&params, options));
    EXPECT_OK(collecter.open());

    // Should still be able to collect metadata
    auto col = Int64Column::create();
    std::vector<Column*> columns = {col.get()};
    EXPECT_OK(collecter.collect(&columns));
    EXPECT_EQ(1, col->size());
}

TEST_F(SegmentMetaCollecterTest, test_collect_with_dcg_loader_non_pk) {
    // Test with DCG loader for non-primary key table
    SegmentMetaCollecter collecter(_segment);
    SegmentMetaCollecterParams params;
    params.fields.emplace_back("rows");
    params.field_type.emplace_back(LogicalType::TYPE_BIGINT);
    params.cids.emplace_back(0);
    params.read_page.emplace_back(false);
    params.tablet_schema = _tablet_schema;

    auto mock_loader = std::make_shared<MockDeltaColumnGroupLoader>();
    DeltaColumnGroupList empty_dcgs;
    mock_loader->set_dcgs(empty_dcgs);

    SegmentMetaCollectOptions options;
    options.is_primary_keys = false;
    options.tablet_id = 67890;
    options.segment_id = 1;
    RowsetId rowset_id;
    rowset_id.init(10, 20, 0, 0);
    options.rowsetid = rowset_id;
    options.dcg_loader = mock_loader;

    EXPECT_OK(collecter.init(&params, options));
    EXPECT_OK(collecter.open());

    auto col = Int64Column::create();
    std::vector<Column*> columns = {col.get()};
    EXPECT_OK(collecter.collect(&columns));
    EXPECT_EQ(1, col->size());
    EXPECT_EQ(0, col->get(0).get_int64());
}

// A metadata scan opens the `.cols` segment again every time it runs. Its footer read has to fill the local
// data cache, like the other reads of the scan, and count towards the scan's statistics.
TEST_F(SegmentMetaCollecterTest, test_dcg_segment_open_fills_data_cache) {
    TabletSchemaPB schema_pb;
    for (int i = 0; i < 2; i++) {
        auto col = schema_pb.add_column();
        col->set_name("c" + std::to_string(i));
        col->set_type("INT");
        col->set_is_key(i == 0);
        col->set_is_nullable(false);
        col->set_unique_id(i);
    }
    auto schema = TabletSchema::create(schema_pb);

    const std::string dir = "./meta_reader_test_dcg_open";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(dir));
    (void)fs->delete_dir_recursive(dir);
    ASSERT_OK(fs->create_dir_recursive(dir));
    DeferOp defer_op([&] { (void)fs->delete_dir_recursive(dir); });
    const std::string segment_path = dir + "/seg.dat";
    const std::string cols_path = dir + "/update.cols";
    auto write_segment = [&](const std::string& path) {
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(path));
        SegmentWriter writer(std::move(wf), 0, schema, SegmentWriterOptions());
        ASSERT_OK(writer.init());
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        for (int v : {1, 2, 3}) {
            c0->append(v);
            c1->append(v * 10);
        }
        auto chunk = std::make_shared<Chunk>(Columns{c0, c1}, std::make_shared<Schema>(schema->schema()));
        ASSERT_OK(writer.append_chunk(*chunk));
        uint64_t file_size, index_size, footer_pos;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_pos));
    };
    ASSERT_NO_FATAL_FAILURE(write_segment(segment_path));
    ASSERT_NO_FATAL_FAILURE(write_segment(cols_path));
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{.path = segment_path}, 0, schema));

    // Column uid 1 lives in `update.cols`.
    auto dcg = std::make_shared<DeltaColumnGroup>();
    dcg->init(1, {{1}}, {"update.cols"});
    auto mock_loader = std::make_shared<MockDeltaColumnGroupLoader>();
    mock_loader->set_dcgs({dcg});

    std::vector<bool> cols_skip_fill;
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("Segment::_open:footer_file_options", [&](void* arg) {
        auto* path_and_opts = static_cast<std::pair<const std::string*, const RandomAccessFileOptions*>*>(arg);
        if (*path_and_opts->first == cols_path) {
            cols_skip_fill.push_back(path_and_opts->second->skip_fill_local_cache);
        }
    });
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });

    SegmentMetaCollecter collecter(segment);
    SegmentMetaCollecterParams params;
    params.fields = {META_COUNT_COL};
    params.field_type = {TYPE_BIGINT};
    params.cids = {1};
    params.read_page = {true};
    params.tablet_schema = schema;
    SegmentMetaCollectOptions options;
    options.is_primary_keys = true;
    options.tablet_id = 12345;
    options.pk_rowsetid = 1;
    options.dcg_loader = mock_loader;
    ASSERT_OK(collecter.init(&params, options));
    ASSERT_OK(collecter.open());

    ASSERT_EQ(1, cols_skip_fill.size());
    EXPECT_FALSE(cols_skip_fill[0]);
    // The base segment was opened before the scan, so the one segment counted is the `.cols` segment.
    EXPECT_EQ(1, stats_of(collecter).segments_opened);

    auto count_col = Int64Column::create();
    std::vector<Column*> columns = {count_col.get()};
    ASSERT_OK(collecter.collect(&columns));
    EXPECT_EQ(3, count_col->get(0).get_int64());
}

// Integration test for reading from DCG segments with actual column files
// Note: This test demonstrates the structure needed for a full DCG integration test
// To fully implement this, you would need to:
// 1. Create actual .cols files using SegmentWriter
// 2. Set up a real LocalDeltaColumnGroupLoader with KVStore
// 3. Write DCG metadata to the KVStore
// 4. Create segments that can read from those .cols files
//
// For now, the mock loader tests above verify that the DCG code path is correctly integrated
// into SegmentMetaCollecter's initialization and collection logic.

TEST_F(SegmentMetaCollecterTest, test_collect_drop_rename_reorder_column_by_uid) {
    TabletSchemaPB schema_pb;
    auto col0 = schema_pb.add_column();
    col0->set_name("c0");
    col0->set_type("INT");
    col0->set_is_key(true);
    col0->set_is_nullable(false);
    col0->set_unique_id(10);

    auto col1 = schema_pb.add_column();
    col1->set_name("c1");
    col1->set_type("INT");
    col1->set_is_key(false);
    col1->set_is_nullable(false);
    col1->set_unique_id(11);

    auto col2 = schema_pb.add_column();
    col2->set_name("c2");
    col2->set_type("INT");
    col2->set_is_key(false);
    col2->set_is_nullable(false);
    col2->set_unique_id(12);

    auto segment_schema = TabletSchema::create(schema_pb);

    std::string segment_name = "test_schema_change_uid_meta.dat";
    DeferOp defer_op([&] { delete_file(segment_name); });
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(segment_name));
    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    WritableFileOptions file_options{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                     .encryption_info = encryption_pair.info};
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(file_options, segment_name));

    SegmentWriter writer(std::move(wf), 0, segment_schema, SegmentWriterOptions());
    EXPECT_OK(writer.init());

    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    auto c2 = Int32Column::create();
    for (int v : {1, 2, 3}) {
        c0->append(v);
    }
    for (int v : {100, 200, 300}) {
        c1->append(v);
    }
    for (int v : {7, 9, 11}) {
        c2->append(v);
    }
    auto chunk = std::make_shared<Chunk>(Columns{c0, c1, c2}, std::make_shared<Schema>(segment_schema->schema()));
    ASSERT_OK(writer.append_chunk(*chunk));

    uint64_t file_size, index_size, footer_pos;
    EXPECT_OK(writer.finalize(&file_size, &index_size, &footer_pos));

    FileInfo file_info{.path = segment_name, .encryption_meta = encryption_pair.encryption_meta};
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, file_info, 0, segment_schema));

    TabletSchemaPB current_schema_pb;
    auto renamed_c2 = current_schema_pb.add_column();
    renamed_c2->set_name("renamed_c2");
    renamed_c2->set_type("INT");
    renamed_c2->set_is_key(false);
    renamed_c2->set_is_nullable(false);
    renamed_c2->set_unique_id(12);

    auto current_c0 = current_schema_pb.add_column();
    current_c0->set_name("c0");
    current_c0->set_type("INT");
    current_c0->set_is_key(true);
    current_c0->set_is_nullable(false);
    current_c0->set_unique_id(10);

    auto current_schema = TabletSchema::create(current_schema_pb);

    SegmentMetaCollecter collecter(segment);
    SegmentMetaCollecterParams params;
    params.fields = {META_MIN, META_MAX, META_COUNT_COL, META_COLUMN_SIZE};
    params.field_type = {TYPE_INT, TYPE_INT, TYPE_BIGINT, TYPE_BIGINT};
    params.cids = {0, 0, 0, 0};
    params.read_page = {false, false, true, false};
    params.tablet_schema = current_schema;

    SegmentMetaCollectOptions options;
    EXPECT_OK(collecter.init(&params, options));
    EXPECT_OK(collecter.open());

    auto min_col = Int32Column::create();
    auto max_col = Int32Column::create();
    auto count_col = Int64Column::create();
    auto size_col = Int64Column::create();
    std::vector<Column*> columns = {min_col.get(), max_col.get(), count_col.get(), size_col.get()};

    EXPECT_OK(collecter.collect(&columns));
    EXPECT_EQ(7, min_col->get(0).get_int32());
    EXPECT_EQ(11, max_col->get(0).get_int32());
    EXPECT_EQ(3, count_col->get(0).get_int64());
    EXPECT_GT(size_col->get(0).get_int64(), 0);
}

TEST_F(SegmentMetaCollecterTest, test_collect_added_column_default_values) {
    TabletSchemaPB schema_pb;
    auto col0 = schema_pb.add_column();
    col0->set_name("c0");
    col0->set_type("INT");
    col0->set_is_key(true);
    col0->set_is_nullable(false);
    col0->set_unique_id(20);

    auto segment_schema = TabletSchema::create(schema_pb);

    std::string segment_name = "test_add_column_default_meta.dat";
    DeferOp defer_op([&] { delete_file(segment_name); });
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(segment_name));
    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    WritableFileOptions file_options{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                     .encryption_info = encryption_pair.info};
    ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(file_options, segment_name));

    SegmentWriter writer(std::move(wf), 0, segment_schema, SegmentWriterOptions());
    EXPECT_OK(writer.init());

    auto c0 = Int32Column::create();
    for (int v : {1, 2, 3}) {
        c0->append(v);
    }
    auto chunk = std::make_shared<Chunk>(Columns{c0}, std::make_shared<Schema>(segment_schema->schema()));
    ASSERT_OK(writer.append_chunk(*chunk));

    uint64_t file_size, index_size, footer_pos;
    EXPECT_OK(writer.finalize(&file_size, &index_size, &footer_pos));

    FileInfo file_info{.path = segment_name, .encryption_meta = encryption_pair.encryption_meta};
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, file_info, 0, segment_schema));

    TabletSchemaPB current_schema_pb;
    auto current_c0 = current_schema_pb.add_column();
    current_c0->set_name("c0");
    current_c0->set_type("INT");
    current_c0->set_is_key(true);
    current_c0->set_is_nullable(false);
    current_c0->set_unique_id(20);

    auto added_null = current_schema_pb.add_column();
    added_null->set_name("added_null");
    added_null->set_type("INT");
    added_null->set_is_key(false);
    added_null->set_is_nullable(true);
    added_null->set_unique_id(21);

    auto added_default = current_schema_pb.add_column();
    added_default->set_name("added_default");
    added_default->set_type("INT");
    added_default->set_is_key(false);
    added_default->set_is_nullable(false);
    added_default->set_default_value("7");
    added_default->set_unique_id(22);

    auto current_schema = TabletSchema::create(current_schema_pb);

    SegmentMetaCollecter collecter(segment);
    SegmentMetaCollecterParams params;
    params.fields = {META_MIN, META_COUNT_COL, META_COLUMN_SIZE, META_MIN, META_COUNT_COL, META_COLUMN_SIZE};
    params.field_type = {TYPE_INT, TYPE_BIGINT, TYPE_BIGINT, TYPE_INT, TYPE_BIGINT, TYPE_BIGINT};
    params.cids = {1, 1, 1, 2, 2, 2};
    params.read_page = {false, true, false, false, true, false};
    params.tablet_schema = current_schema;

    SegmentMetaCollectOptions options;
    EXPECT_OK(collecter.init(&params, options));
    EXPECT_OK(collecter.open());

    auto nullable_min = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto nullable_count = Int64Column::create();
    auto nullable_size = Int64Column::create();
    auto default_min = Int32Column::create();
    auto default_count = Int64Column::create();
    auto default_size = Int64Column::create();
    std::vector<Column*> columns = {nullable_min.get(), nullable_count.get(), nullable_size.get(),
                                    default_min.get(),  default_count.get(),  default_size.get()};

    EXPECT_OK(collecter.collect(&columns));
    EXPECT_TRUE(nullable_min->is_null(0));
    EXPECT_EQ(0, nullable_count->get(0).get_int64());
    EXPECT_EQ(0, nullable_size->get(0).get_int64());
    EXPECT_EQ(7, default_min->get(0).get_int32());
    EXPECT_EQ(3, default_count->get(0).get_int64());
    EXPECT_EQ(0, default_size->get(0).get_int64());

    // String columns declared `DEFAULT 'NULL'`: a nullable key column (cid 1) keeps reading SQL NULL, see
    // TabletColumn::old_rows_read_default(). A NOT NULL key column (cid 2) and a value column (cid 3) read the
    // string "NULL". MIN reads the value through the iterator the data scan uses.
    TabletSchemaPB null_text_schema_pb;
    segment_schema->to_schema_pb(&null_text_schema_pb);
    auto add_null_text_column = [&](int32_t uid, bool is_key, bool is_nullable) {
        auto* col = null_text_schema_pb.add_column();
        col->set_name(fmt::format("c{}", uid));
        col->set_type("VARCHAR");
        col->set_length(10);
        col->set_is_key(is_key);
        col->set_is_nullable(is_nullable);
        col->set_default_value("NULL");
        col->set_unique_id(uid);
    };
    add_null_text_column(23, /*is_key=*/true, /*is_nullable=*/true);
    add_null_text_column(24, /*is_key=*/true, /*is_nullable=*/false);
    add_null_text_column(25, /*is_key=*/false, /*is_nullable=*/true);
    auto null_text_schema = TabletSchema::create(null_text_schema_pb);
    for (ColumnId cid : {1, 2, 3}) {
        SCOPED_TRACE(fmt::format("cid={}", cid));
        SegmentMetaCollecterParams null_text_params;
        null_text_params.fields = {META_MIN, META_COUNT_COL};
        null_text_params.field_type = {TYPE_VARCHAR, TYPE_BIGINT};
        null_text_params.cids = {cid, cid};
        null_text_params.read_page = {false, true};
        null_text_params.tablet_schema = null_text_schema;
        SegmentMetaCollecter null_text_collecter(segment);
        ASSERT_OK(null_text_collecter.init(&null_text_params, options));
        ASSERT_OK(null_text_collecter.open());

        auto min = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto count = Int64Column::create();
        std::vector<Column*> null_text_columns = {min.get(), count.get()};
        ASSERT_OK(null_text_collecter.collect(&null_text_columns));
        if (cid == 1) {
            EXPECT_TRUE(min->is_null(0));
            EXPECT_EQ(0, count->get(0).get_int64());
        } else {
            ASSERT_FALSE(min->is_null(0));
            EXPECT_EQ("NULL", min->get(0).get_slice().to_string());
            EXPECT_EQ(3, count->get(0).get_int64());
        }
    }
}

TEST_F(SegmentMetaCollecterTest, test_collect_count_missing_json_root_in_normalized_segment) {
    TabletSchemaPB old_schema_pb;
    auto* old_k = old_schema_pb.add_column();
    old_k->set_unique_id(0);
    old_k->set_name("k");
    old_k->set_type("INT");
    old_k->set_is_key(true);
    old_k->set_is_nullable(false);
    auto old_tablet_schema = TabletSchema::create(old_schema_pb);

    TabletSchemaPB current_schema_pb = old_schema_pb;
    auto* payload = current_schema_pb.add_column();
    payload->set_unique_id(4);
    payload->set_name("payload");
    payload->set_type("JSON");
    payload->set_is_key(false);
    payload->set_is_nullable(true);
    auto current_tablet_schema = TabletSchema::create(current_schema_pb);

    ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::ROOT, "payload", 1));
    ColumnAccessPath::insert_json_path(path.get(), TYPE_INT, "x");
    TabletSchemaSPtr extended_schema = TabletSchema::copy(*current_tablet_schema);
    TabletColumn field;
    field.set_name("payload.x");
    field.set_unique_id(100);
    field.set_type(TYPE_INT);
    field.set_is_nullable(true);
    field.set_extended_info(std::make_unique<ExtendedColumnInfo>(path.get(), payload->unique_id()));
    extended_schema->append_column(field);

    for (bool historical : {true, false}) {
        SCOPED_TRACE(historical);
        std::string segment_name =
                historical ? "meta_count_normalized_old_json.dat" : "meta_count_normalized_new_json.dat";
        DeferOp defer_op([&] { delete_file(segment_name); });
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(segment_name));
        WritableFileOptions file_options{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(file_options, segment_name));

        SegmentWriterOptions seg_opts;
        seg_opts.flat_json_config = std::make_shared<FlatJsonConfig>();
        seg_opts.flat_json_config->set_flat_json_enabled(true);
        auto write_schema = historical ? old_tablet_schema : current_tablet_schema;
        SegmentWriter writer(std::move(wf), 0, write_schema, seg_opts);
        ASSERT_OK(writer.init());

        auto k_col = Int32Column::create();
        k_col->append(1);
        k_col->append(2);
        Columns write_cols{k_col};
        if (!historical) {
            auto json_col = JsonColumn::create();
            for (const char* text : {R"({"x": 200})", R"({"x": 201})"}) {
                JsonValue v;
                ASSERT_OK(JsonValue::parse(text, &v));
                json_col->append(&v);
            }
            write_cols.emplace_back(NullableColumn::create(json_col, NullColumn::create(2, 0)));
        }
        auto chunk_schema = std::make_shared<Schema>(write_schema->schema());
        auto chunk = std::make_shared<Chunk>(std::move(write_cols), chunk_schema);
        ASSERT_OK(writer.append_chunk(*chunk));

        uint64_t file_size = 0, index_size = 0, footer_pos = 0;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_pos));

        // Open both segments under the normalized current schema (where payload is present in schema
        // metadata even though the historical segment has no physical reader for it).
        ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{segment_name}, 0, current_tablet_schema));

        // 1. MetaScan count on extended column payload.x
        SegmentMetaCollecter collecter(segment);
        SegmentMetaCollecterParams params;
        params.fields = {META_COUNT_COL};
        params.field_type = {TYPE_BIGINT};
        params.cids = {2};
        params.read_page = {true};
        params.tablet_schema = extended_schema;
        SegmentMetaCollectOptions options;
        ASSERT_OK(collecter.init(&params, options));
        ASSERT_OK(collecter.open());
        auto meta_count_col = Int64Column::create();
        std::vector<Column*> dsts = {meta_count_col.get()};
        ASSERT_OK(collecter.collect(&dsts));
        ASSERT_EQ(1, meta_count_col->size());

        // 2. Normal extended column scan non-null count
        ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(segment_name));
        ASSIGN_OR_ABORT(auto iter, segment->new_column_iterator_or_default(field, nullptr));
        OlapReaderStatistics stats;
        ColumnIteratorOptions iter_opts;
        iter_opts.read_file = rf.get();
        iter_opts.stats = &stats;
        ASSERT_OK(iter->init(iter_opts));
        ASSERT_OK(iter->seek_to_first());
        auto scanned = ColumnHelper::create_column(TypeDescriptor(TYPE_INT), true);
        size_t n = 2;
        ASSERT_OK(iter->next_batch(&n, scanned.get()));
        ASSERT_EQ(2, n);
        int64_t scan_non_nulls = 0;
        for (size_t row = 0; row < n; ++row) {
            if (!scanned->is_null(row)) ++scan_non_nulls;
        }

        EXPECT_EQ(historical ? 0 : 2, scan_non_nulls);
        EXPECT_EQ(scan_non_nulls, meta_count_col->get(0).get_int64());
    }
}

// A generated column added by ALTER is in a `.cols` file only, and a column rewritten by a partial update has its old
// values in the base segment. Both take min and max from the `.cols` file.
TEST_F(SegmentMetaCollecterTest, test_min_max_from_dcg_segment) {
    auto make_schema = [](const std::vector<int>& uids) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        for (int uid : uids) {
            auto col = schema_pb.add_column();
            col->set_name("c" + std::to_string(uid));
            col->set_type("INT");
            col->set_is_key(uid == 0);
            col->set_is_nullable(uid != 0);
            col->set_unique_id(uid);
        }
        return TabletSchema::create(schema_pb);
    };
    auto base_schema = make_schema({0, 1});
    auto cols_schema = make_schema({1, 2});
    auto current_schema = make_schema({0, 1, 2});

    const std::string dir = "./meta_reader_test_dcg_min_max";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(dir));
    (void)fs->delete_dir_recursive(dir);
    ASSERT_OK(fs->create_dir_recursive(dir));
    DeferOp defer_op([&] { (void)fs->delete_dir_recursive(dir); });
    // column value = row * factor
    auto write_segment = [&](const std::string& path, const TabletSchemaCSPtr& schema, std::vector<int> factors) {
        ASSIGN_OR_ABORT(auto wf, fs->new_writable_file(path));
        SegmentWriter writer(std::move(wf), 0, schema, SegmentWriterOptions());
        ASSERT_OK(writer.init());
        auto chunk = ChunkFactory::new_chunk(*schema->schema(), 3);
        for (size_t c = 0; c < factors.size(); c++) {
            for (int row : {1, 2, 3}) {
                chunk->get_column_raw_ptr_by_index(c)->append_datum(Datum(int32_t(row * factors[c])));
            }
        }
        ASSERT_OK(writer.append_chunk(*chunk));
        uint64_t file_size, index_size, footer_pos;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_pos));
    };
    const std::string segment_path = dir + "/seg.dat";
    ASSERT_NO_FATAL_FAILURE(write_segment(segment_path, base_schema, {1, 10}));
    ASSERT_NO_FATAL_FAILURE(write_segment(dir + "/update.cols", cols_schema, {100, 1000}));
    ASSIGN_OR_ABORT(auto segment, Segment::open(fs, FileInfo{.path = segment_path}, 0, base_schema));

    auto dcg = std::make_shared<DeltaColumnGroup>();
    dcg->init(1, {{1, 2}}, {"update.cols"});
    auto mock_loader = std::make_shared<MockDeltaColumnGroupLoader>();
    mock_loader->set_dcgs({dcg});

    SegmentMetaCollecter collecter(segment);
    SegmentMetaCollecterParams params;
    params.fields = {META_MIN, META_MAX, META_MIN, META_MAX, META_MIN, META_MAX};
    params.field_type.assign(6, TYPE_INT);
    params.cids = {0, 0, 1, 1, 2, 2};
    params.read_page.assign(6, false);
    params.tablet_schema = current_schema;
    SegmentMetaCollectOptions options;
    options.is_primary_keys = false;
    options.tablet_id = 12345;
    options.dcg_loader = mock_loader;
    ASSERT_OK(collecter.init(&params, options));
    ASSERT_OK(collecter.open());

    MutableColumns results;
    std::vector<Column*> columns;
    for (int i = 0; i < 6; i++) {
        results.emplace_back(NullableColumn::create(Int32Column::create(), NullColumn::create()));
        columns.push_back(results.back().get());
    }
    ASSERT_OK(collecter.collect(&columns));
    const std::vector<int> expected = {1, 3, 100, 300, 1000, 3000};
    for (int i = 0; i < 6; i++) {
        ASSERT_FALSE(results[i]->is_null(0)) << i;
        EXPECT_EQ(expected[i], results[i]->get(0).get_int32()) << i;
    }
}

} // namespace starrocks
