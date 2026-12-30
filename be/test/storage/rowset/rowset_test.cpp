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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/rowset_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "storage/rowset/rowset.h"

#include <butil/iobuf.h>

#include <string>
#include <vector>

#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "common/config_compaction_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/config_vector_index_fwd.h"
#include "exec/exec_env.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gen_cpp/data.pb.h"
#include "gen_cpp/olap_file.pb.h"
#include "gtest/gtest.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_rewriter.h"
#include "storage/rowset_update_state.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "storage/tablet_reader.h"
#include "storage/tablet_schema.h"
#include "storage/tablet_schema_helper.h"
#include "storage/update_manager.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/empty_iterator.h"
#include "storage_primitive/union_iterator.h"
#include "testutil/exprs_test_helper.h"

using std::string;

namespace starrocks {

static StorageEngine* k_engine = nullptr;

class RowsetTest : public testing::Test {
    const decltype(config::storage_root_path) _storage_root_path = config::storage_root_path;
    const decltype(config::tablet_map_shard_size) _tablet_map_shard_size = config::tablet_map_shard_size;
    const decltype(config::txn_map_shard_size) _txn_map_shard_size = config::txn_map_shard_size;
    const decltype(config::txn_shard_size) _txn_shard_size = config::txn_shard_size;
    const decltype(config::vertical_compaction_max_columns_per_group) _vertical_compaction_max_columns_per_group =
            config::vertical_compaction_max_columns_per_group;

public:
    ~RowsetTest() override {
        config::storage_root_path = _storage_root_path;
        config::tablet_map_shard_size = _tablet_map_shard_size;
        config::txn_map_shard_size = _txn_map_shard_size;
        config::txn_shard_size = _txn_shard_size;
        config::vertical_compaction_max_columns_per_group = _vertical_compaction_max_columns_per_group;
    }

protected:
    OlapReaderStatistics _stats;

    void SetUp() override {
        config::tablet_map_shard_size = 1;
        config::txn_map_shard_size = 1;
        config::txn_shard_size = 1;

        static int i = 0;
        config::storage_root_path = std::filesystem::current_path().string() + "/data_test_" + std::to_string(i);

        ASSERT_OK(fs::remove_all(config::storage_root_path));
        ASSERT_TRUE(fs::create_directories(config::storage_root_path).ok());

        std::vector<StorePath> paths;
        paths.emplace_back(config::storage_root_path);

        starrocks::EngineOptions options;
        options.store_paths = paths;
        Status s = starrocks::StorageEngine::open(options, &k_engine);
        ASSERT_TRUE(s.ok()) << s.to_string();

        const std::string rowset_dir = config::storage_root_path + "/data/rowset_test";
        ASSERT_TRUE(fs::create_directories(rowset_dir).ok());
        ASSERT_TRUE(fs::create_directories(config::storage_root_path + "/data/rowset_test_seg").ok());
        ASSERT_TRUE(fs::create_directories(config::storage_root_path + "/data/rowset_test_delete").ok());
        i++;
    }

    void TearDown() override {
        if (k_engine != nullptr) {
            k_engine->stop();
            delete k_engine;
            k_engine = nullptr;
        }
        if (fs::path_exist(config::storage_root_path)) {
            ASSERT_TRUE(fs::remove_all(config::storage_root_path).ok());
        }
    }

    std::shared_ptr<TabletSchema> create_primary_tablet_schema() {
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(PRIMARY_KEYS);
        tablet_schema_pb.set_num_short_key_columns(2);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_next_column_unique_id(4);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("k1");
        column_1->set_type("INT");
        column_1->set_is_key(true);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(false);
        column_1->set_is_bf_column(false);

        ColumnPB* column_2 = tablet_schema_pb.add_column();
        column_2->set_unique_id(2);
        column_2->set_name("k2");
        column_2->set_type("INT");
        column_2->set_length(4);
        column_2->set_index_length(4);
        column_2->set_is_key(true);
        column_2->set_is_nullable(false);
        column_2->set_is_bf_column(false);

        ColumnPB* column_3 = tablet_schema_pb.add_column();
        column_3->set_unique_id(3);
        column_3->set_name("v1");
        column_3->set_type("INT");
        column_3->set_length(4);
        column_3->set_is_key(false);
        column_3->set_is_nullable(false);
        column_3->set_is_bf_column(false);
        column_3->set_aggregation("REPLACE");

        return std::make_shared<TabletSchema>(tablet_schema_pb);
    }

    TabletSharedPtr create_tablet(int64_t tablet_id, int32_t schema_hash) {
        TCreateTabletReq request;
        request.tablet_id = tablet_id;
        request.__set_version(1);
        request.__set_version_hash(0);
        request.tablet_schema.schema_hash = schema_hash;
        request.tablet_schema.short_key_column_count = 2;
        request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
        request.tablet_schema.storage_type = TStorageType::COLUMN;

        TColumn k1;
        k1.column_name = "k1";
        k1.__set_is_key(true);
        k1.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        request.tablet_schema.columns.push_back(k1);

        TColumn k2;
        k2.column_name = "k2";
        k2.__set_is_key(true);
        k2.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        request.tablet_schema.columns.push_back(k2);

        TColumn v1;
        v1.column_name = "v1";
        v1.__set_is_key(false);
        v1.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        v1.aggregation_type = TAggregationType::REPLACE;
        request.tablet_schema.columns.push_back(v1);

        TColumn v2;
        v2.column_name = "v2";
        v2.__set_is_key(false);
        v2.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        v2.aggregation_type = TAggregationType::REPLACE;
        request.tablet_schema.columns.push_back(v2);

        TColumn v3;
        v3.column_name = "v3";
        v3.__set_is_key(false);
        v3.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        v3.aggregation_type = TAggregationType::REPLACE;
        request.tablet_schema.columns.push_back(v3);

        auto st = StorageEngine::instance()->create_tablet(request);
        CHECK(st.ok()) << st.to_string();
        return StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id, false);
    }

    void create_rowset_writer_context(int64_t tablet_id, const TabletSchemaCSPtr& tablet_schema,
                                      RowsetWriterContext* rowset_writer_context) {
        RowsetId rowset_id;
        rowset_id.init(10000);
        rowset_writer_context->rowset_id = rowset_id;
        rowset_writer_context->tablet_id = tablet_id;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_path_prefix = config::storage_root_path + "/data/rowset_test";
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->version.first = 0;
        rowset_writer_context->version.second = 0;
    }

    void create_partial_rowset_writer_context(int64_t tablet_id, const std::vector<int32_t>& column_indexes,
                                              const std::shared_ptr<TabletSchema>& partial_schema,
                                              const TabletSchemaCSPtr& full_schema,
                                              RowsetWriterContext* rowset_writer_context) {
        RowsetId rowset_id;
        rowset_id.init(10000);
        rowset_writer_context->rowset_id = rowset_id;
        rowset_writer_context->tablet_id = tablet_id;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_path_prefix = config::storage_root_path + "/data/rowset_test";
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = partial_schema;
        rowset_writer_context->full_tablet_schema = full_schema;
        rowset_writer_context->is_partial_update = true;
        rowset_writer_context->referenced_column_ids = column_indexes;
        rowset_writer_context->version.first = 0;
        rowset_writer_context->version.second = 0;
    }

    void test_final_merge(bool has_merge_condition);

private:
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

void RowsetTest::test_final_merge(bool has_merge_condition = false) {
    auto tablet = create_tablet(12421, 53242);

    RowsetSharedPtr rowset;
    const uint32_t rows_per_segment = 1024;
    RowsetWriterContext writer_context;
    create_rowset_writer_context(12421, tablet->tablet_schema(), &writer_context);
    writer_context.segments_overlap = OVERLAP_UNKNOWN;
    if (has_merge_condition) {
        writer_context.merge_condition = "v1";
    }

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    auto schema = ChunkHelper::convert_schema(tablet->tablet_schema());

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = 0; i < rows_per_segment; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = rows_per_segment / 2; i < rows_per_segment + rows_per_segment / 2; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = rows_per_segment; i < rows_per_segment * 2; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    rowset = rowset_writer->build().value();
    ASSERT_TRUE(rowset != nullptr);
    ASSERT_EQ(3, rowset->rowset_meta()->num_segments());
    ASSERT_EQ(OVERLAP_UNKNOWN, rowset->rowset_meta()->segments_overlap());
    ASSERT_EQ(rows_per_segment * 3, rowset->rowset_meta()->num_rows());

    {
        size_t count = 0;
        for (size_t seg_id = 0; seg_id < rowset->rowset_meta()->num_segments(); seg_id++) {
            SegmentReadOptions seg_options;
            ASSIGN_OR_ABORT(seg_options.fs, FileSystemFactory::CreateSharedFromString("posix://"));
            seg_options.stats = &_stats;
            std::string segment_file =
                    Rowset::segment_file_path(writer_context.rowset_path_prefix, writer_context.rowset_id, seg_id);
            auto segment = *Segment::open(seg_options.fs, FileInfo{segment_file}, 0, tablet->tablet_schema());
            ASSERT_NE(segment->num_rows(), 0);
            auto res = segment->new_iterator(schema, seg_options);
            ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);
            const auto& seg_iterator = res.value();

            ASSERT_TRUE(seg_iterator->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());

            auto chunk = ChunkFactory::new_chunk(schema, 100);
            while (true) {
                auto st = seg_iterator->get_next(chunk.get());
                if (st.is_end_of_file()) {
                    break;
                }
                ASSERT_FALSE(!st.ok());
                for (auto i = 0; i < chunk->num_rows(); i++) {
                    auto index = count + i;
                    if (0 <= index && index < rows_per_segment) {
                        EXPECT_EQ(1, chunk->get(i)[2].get_int32());
                        EXPECT_EQ(1, chunk->get(i)[3].get_int32());
                        EXPECT_EQ(1, chunk->get(i)[4].get_int32());
                    } else if (rows_per_segment <= index && index < rows_per_segment * 2) {
                        EXPECT_EQ(2, chunk->get(i)[2].get_int32());
                        EXPECT_EQ(2, chunk->get(i)[3].get_int32());
                        EXPECT_EQ(2, chunk->get(i)[4].get_int32());
                    } else if (rows_per_segment * 2 <= index && index < rows_per_segment * 3) {
                        EXPECT_EQ(3, chunk->get(i)[2].get_int32());
                        EXPECT_EQ(3, chunk->get(i)[3].get_int32());
                        EXPECT_EQ(3, chunk->get(i)[4].get_int32());
                    }
                }
                count += chunk->num_rows();
                chunk->reset();
            }
        }
        EXPECT_EQ(count, rows_per_segment * 3);
    }

    ASSERT_EQ(1, tablet->updates()->version_history_count());
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    auto st = tablet->rowset_commit(2, rowset, 0);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_LE(pool->num_threads(), 1);
    ASSERT_EQ(2, tablet->updates()->max_version());
    ASSERT_EQ(2, tablet->updates()->version_history_count());

    {
        TabletReader reader(tablet, Version(0, 2), schema);
        auto iter = create_tablet_iterator(reader, schema);
        ASSERT_TRUE(iter != nullptr);
        auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
        size_t count = 0;
        while (true) {
            auto st = iter->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_FALSE(!st.ok());
            for (auto i = 0; i < chunk->num_rows(); i++) {
                auto index = count + i;
                if (0 <= index && index < rows_per_segment / 2) {
                    EXPECT_EQ(1, chunk->get(i)[2].get_int32());
                    EXPECT_EQ(1, chunk->get(i)[3].get_int32());
                    EXPECT_EQ(1, chunk->get(i)[4].get_int32());
                } else if (rows_per_segment / 2 <= index && index < rows_per_segment) {
                    EXPECT_EQ(2, chunk->get(i)[2].get_int32());
                    EXPECT_EQ(2, chunk->get(i)[3].get_int32());
                    EXPECT_EQ(2, chunk->get(i)[4].get_int32());
                } else if (rows_per_segment <= index && index < rows_per_segment * 2) {
                    EXPECT_EQ(3, chunk->get(i)[2].get_int32());
                    EXPECT_EQ(3, chunk->get(i)[3].get_int32());
                    EXPECT_EQ(3, chunk->get(i)[4].get_int32());
                }
            }
            count += chunk->num_rows();
            chunk->reset();
        }
        EXPECT_EQ(count, rows_per_segment * 2);
    }
}

TEST_F(RowsetTest, FinalMergeTest) {
    test_final_merge(false);
}

TEST_F(RowsetTest, ConditionUpdateWithMultipleSegmentsTest) {
    test_final_merge(true);
}

TEST_F(RowsetTest, UnSupportFuncTest) {
    Chunk chunk;
    std::vector<uint64_t> rssid_rowids;
    std::vector<uint32_t> column_indexes;
    RowsetWriter writer;
    ASSERT_TRUE(writer.add_chunk(chunk, rssid_rowids).is_not_supported());
    ASSERT_TRUE(writer.add_columns(chunk, column_indexes, true, rssid_rowids).is_not_supported());
}

TEST_F(RowsetTest, FinalMergeVerticalTest) {
    auto tablet = create_tablet(12345, 1111);
    RowsetSharedPtr rowset;
    const uint32_t rows_per_segment = 1024;
    config::vertical_compaction_max_columns_per_group = 1;
    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet->tablet_schema(), &writer_context);
    writer_context.segments_overlap = OVERLAP_UNKNOWN;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    auto schema = ChunkHelper::convert_schema(tablet->tablet_schema());

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = 0; i < rows_per_segment; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = rows_per_segment / 2; i < rows_per_segment + rows_per_segment / 2; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = rows_per_segment; i < rows_per_segment * 2; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    rowset = rowset_writer->build().value();
    ASSERT_TRUE(rowset != nullptr);
    ASSERT_EQ(3, rowset->rowset_meta()->num_segments());
    ASSERT_EQ(OVERLAP_UNKNOWN, rowset->rowset_meta()->segments_overlap());
    ASSERT_EQ(rows_per_segment * 3, rowset->rowset_meta()->num_rows());

    {
        size_t count = 0;
        for (size_t seg_id = 0; seg_id < rowset->rowset_meta()->num_segments(); seg_id++) {
            SegmentReadOptions seg_options;
            ASSIGN_OR_ABORT(seg_options.fs, FileSystemFactory::CreateSharedFromString("posix://"));
            seg_options.stats = &_stats;

            std::string segment_file =
                    Rowset::segment_file_path(writer_context.rowset_path_prefix, writer_context.rowset_id, seg_id);
            auto segment = *Segment::open(seg_options.fs, FileInfo{segment_file}, 0, tablet->tablet_schema());

            ASSERT_NE(segment->num_rows(), 0);
            auto res = segment->new_iterator(schema, seg_options);
            ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);

            const auto& seg_iterator = res.value();
            ASSERT_TRUE(seg_iterator->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
            auto chunk = ChunkFactory::new_chunk(seg_iterator->schema(), 100);
            while (true) {
                auto st = seg_iterator->get_next(chunk.get());
                if (st.is_end_of_file()) {
                    break;
                }
                ASSERT_FALSE(!st.ok());
                for (auto i = 0; i < chunk->num_rows(); i++) {
                    auto index = count + i;
                    if (0 <= index && index < rows_per_segment) {
                        EXPECT_EQ(1, chunk->get(i)[2].get_int32());
                        EXPECT_EQ(1, chunk->get(i)[3].get_int32());
                        EXPECT_EQ(1, chunk->get(i)[4].get_int32());
                    } else if (rows_per_segment <= index && index < rows_per_segment * 2) {
                        EXPECT_EQ(2, chunk->get(i)[2].get_int32());
                        EXPECT_EQ(2, chunk->get(i)[3].get_int32());
                        EXPECT_EQ(2, chunk->get(i)[4].get_int32());
                    } else if (rows_per_segment * 2 <= index && index < rows_per_segment * 3) {
                        EXPECT_EQ(3, chunk->get(i)[2].get_int32());
                        EXPECT_EQ(3, chunk->get(i)[3].get_int32());
                        EXPECT_EQ(3, chunk->get(i)[4].get_int32());
                    }
                }
                count += chunk->num_rows();
                chunk->reset();
            }
        }
        EXPECT_EQ(count, rows_per_segment * 3);
    }

    ASSERT_EQ(1, tablet->updates()->version_history_count());
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    auto st = tablet->rowset_commit(2, rowset, 0);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_LE(pool->num_threads(), 1);
    ASSERT_EQ(2, tablet->updates()->max_version());
    ASSERT_EQ(2, tablet->updates()->version_history_count());

    {
        TabletReader reader(tablet, Version(0, 2), schema);
        auto iter = create_tablet_iterator(reader, schema);
        ASSERT_TRUE(iter != nullptr);
        auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
        size_t count = 0;
        while (true) {
            auto st = iter->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_FALSE(!st.ok());
            for (auto i = 0; i < chunk->num_rows(); i++) {
                auto index = count + i;
                if (0 <= index && index < rows_per_segment / 2) {
                    EXPECT_EQ(1, chunk->get(i)[2].get_int32());
                    EXPECT_EQ(1, chunk->get(i)[3].get_int32());
                    EXPECT_EQ(1, chunk->get(i)[4].get_int32());
                } else if (rows_per_segment / 2 <= index && index < rows_per_segment) {
                    EXPECT_EQ(2, chunk->get(i)[2].get_int32());
                    EXPECT_EQ(2, chunk->get(i)[3].get_int32());
                    EXPECT_EQ(2, chunk->get(i)[4].get_int32());
                } else if (rows_per_segment <= index && index < rows_per_segment * 2) {
                    EXPECT_EQ(3, chunk->get(i)[2].get_int32());
                    EXPECT_EQ(3, chunk->get(i)[3].get_int32());
                    EXPECT_EQ(3, chunk->get(i)[4].get_int32());
                }
            }
            count += chunk->num_rows();
            chunk->reset();
        }
        EXPECT_EQ(count, rows_per_segment * 2);
    }
}

static ssize_t read_and_compare(const ChunkIteratorPtr& iter, int64_t nkeys) {
    auto full_chunk = ChunkFactory::new_chunk(iter->schema(), nkeys);
    auto cols = full_chunk->columns();
    for (size_t i = 0; i < nkeys / 4; i++) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
        cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
    }
    for (size_t i = nkeys / 4; i < nkeys / 2; i++) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
        cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
    }
    for (size_t i = nkeys / 2; i < nkeys; i++) {
        cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
        cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
    }
    size_t count = 0;
    auto chunk = ChunkFactory::new_chunk(iter->schema(), 100);
    while (true) {
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        } else if (st.ok()) {
            for (auto i = 0; i < chunk->num_rows(); i++) {
                EXPECT_EQ(full_chunk->get(count + i).compare(iter->schema(), chunk->get(i)), 0);
            }
            count += chunk->num_rows();
            chunk->reset();
        } else {
            return -1;
        }
    }
    return count;
}

static ssize_t read_tablet_and_compare(const TabletSharedPtr& tablet,
                                       const std::shared_ptr<TabletSchema>& partial_schema, int64_t version,
                                       int64_t nkeys) {
    Schema schema = ChunkHelper::convert_schema(partial_schema);
    TabletReader reader(tablet, Version(0, version), schema);
    auto iter = create_tablet_iterator(reader, schema);
    if (iter == nullptr) {
        return -1;
    }
    return read_and_compare(iter, nkeys);
}

TEST_F(RowsetTest, FinalMergeVerticalPartialTest) {
    auto tablet = create_tablet(12345, 1111);
    const uint32_t rows_per_segment = 1024;
    config::vertical_compaction_max_columns_per_group = 1;
    RowsetWriterContext writer_context;
    std::vector<int32_t> column_indexes = {0, 1, 2, 3};
    std::shared_ptr<TabletSchema> partial_schema = TabletSchema::create(tablet->tablet_schema(), column_indexes);
    create_partial_rowset_writer_context(12345, column_indexes, partial_schema, tablet->tablet_schema(),
                                         &writer_context);
    writer_context.segments_overlap = OVERLAP_UNKNOWN;
    writer_context.rowset_path_prefix = tablet->schema_hash_path();

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    auto schema = ChunkHelper::convert_schema(partial_schema);

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = 0; i < rows_per_segment; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = rows_per_segment / 2; i < rows_per_segment + rows_per_segment / 2; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(2)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = rows_per_segment; i < rows_per_segment * 2; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(3)));
        }
        ASSERT_OK(rowset_writer->add_chunk(*chunk.get()));
        ASSERT_OK(rowset_writer->flush());
    }

    auto rowset = rowset_writer->build().value();
    rowset->set_schema(tablet->tablet_schema());
    ASSERT_TRUE(rowset != nullptr);
    ASSERT_EQ(3, rowset->rowset_meta()->num_segments());
    ASSERT_EQ(rows_per_segment * 3, rowset->rowset_meta()->num_rows());

    ASSERT_TRUE(tablet->rowset_commit(2, rowset, 0).ok());
    EXPECT_EQ(rows_per_segment * 2, read_tablet_and_compare(tablet, partial_schema, 2, rows_per_segment * 2));
    ASSERT_OK(starrocks::StorageEngine::instance()->update_manager()->on_rowset_finished(tablet.get(), rowset.get()));
}

TEST_F(RowsetTest, VerticalWriteTest) {
    auto tablet_schema = TabletSchemaHelper::create_tablet_schema();

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.max_rows_per_segment = 5000;
    writer_context.writer_type = kVertical;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    int32_t chunk_size = 3000;
    size_t num_rows = 10000;

    {
        // k1 k2
        std::vector<uint32_t> column_indexes{0, 1};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
            }
            ASSERT_OK(rowset_writer->add_columns(*chunk, column_indexes, true));
        }
        ASSERT_OK(rowset_writer->flush_columns());
    }

    {
        // v1
        std::vector<uint32_t> column_indexes{2};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            ASSERT_OK(rowset_writer->add_columns(*chunk, column_indexes, false));
        }
        ASSERT_OK(rowset_writer->flush_columns());
    }
    ASSERT_OK(rowset_writer->final_flush());

    // check rowset
    RowsetSharedPtr rowset = rowset_writer->build().value();
    ASSERT_EQ(num_rows, rowset->rowset_meta()->num_rows());
    ASSERT_EQ(3, rowset->rowset_meta()->num_segments());

    RowsetReadOptions rs_opts;
    rs_opts.is_primary_keys = false;
    rs_opts.sorted = true;
    rs_opts.version = 0;
    rs_opts.stats = &_stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto res = rowset->new_iterator(schema, rs_opts);
    ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);

    const auto& iterator = res.value();
    int count = 0;
    auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
    while (true) {
        chunk->reset();
        auto st = iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_FALSE(!st.ok());
        for (auto i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(count, chunk->get(i)[0].get_int32());
            EXPECT_EQ(count + 1, chunk->get(i)[1].get_int32());
            EXPECT_EQ(count + 2, chunk->get(i)[2].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(count, num_rows);
}

TEST_F(RowsetTest, LoadFailedTest) {
    auto tablet_schema = TabletSchemaHelper::create_tablet_schema();

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.writer_type = kHorizontal;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    int32_t chunk_size = 3000;
    size_t num_rows = 10000;

    std::vector<std::unique_ptr<SegmentPB>> seg_infos;
    {
        // k1 k2 v
        std::vector<uint32_t> column_indexes{0, 1, 2};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows / chunk_size + 1; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
                cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            seg_infos.emplace_back(std::make_unique<SegmentPB>());
            ASSERT_OK(rowset_writer->flush_chunk(*chunk, seg_infos.back().get()));
        }
    }

    // check rowset
    RowsetSharedPtr rowset = rowset_writer->build().value();
    ASSERT_EQ(num_rows, rowset->rowset_meta()->num_rows());
    ASSERT_EQ(4, rowset->rowset_meta()->num_segments());

    // delete segment file
    string path = seg_infos[0]->path();
    auto delete_st = FileSystem::Default()->delete_file(path);
    LOG(INFO) << "delete file: " << path << " " << delete_st;
    auto st = rowset->load();
    LOG(INFO) << st;
    ASSERT_FALSE(st.ok());
}

TEST_F(RowsetTest, SegmentWriteTest) {
    auto tablet_schema = TabletSchemaHelper::create_tablet_schema();

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.writer_type = kHorizontal;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    int32_t chunk_size = 3000;
    size_t num_rows = 10000;

    std::vector<std::unique_ptr<SegmentPB>> seg_infos;
    {
        // k1 k2 v
        std::vector<uint32_t> column_indexes{0, 1, 2};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows / chunk_size + 1; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
                cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            seg_infos.emplace_back(std::make_unique<SegmentPB>());
            ASSERT_OK(rowset_writer->flush_chunk(*chunk, seg_infos.back().get()));
        }
    }

    // check rowset
    RowsetSharedPtr rowset = rowset_writer->build().value();
    ASSERT_EQ(num_rows, rowset->rowset_meta()->num_rows());
    ASSERT_EQ(4, rowset->rowset_meta()->num_segments());

    RowsetReadOptions rs_opts;
    rs_opts.is_primary_keys = false;
    rs_opts.sorted = true;
    rs_opts.version = 0;
    rs_opts.stats = &_stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto res = rowset->new_iterator(schema, rs_opts);
    ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);

    const auto& iterator = res.value();
    int count = 0;
    auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
    while (true) {
        chunk->reset();
        auto st = iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_FALSE(!st.ok());
        for (auto i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(count, chunk->get(i)[0].get_int32());
            EXPECT_EQ(count + 1, chunk->get(i)[1].get_int32());
            EXPECT_EQ(count + 2, chunk->get(i)[2].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(count, num_rows);

    std::unique_ptr<RowsetWriter> segment_rowset_writer;
    writer_context.rowset_path_prefix = config::storage_root_path + "/data/rowset_test_seg";
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &segment_rowset_writer).ok());

    std::shared_ptr<FileSystem> fs = FileSystemFactory::CreateSharedFromString(rowset->rowset_path()).value();

    for (int i = 0; i < seg_infos.size(); ++i) {
        auto& seg_info = seg_infos[i];
        auto seg_path = rowset->segment_file_path(rowset->rowset_path(), rowset->rowset_id(), i);
        auto rfile = std::move(fs->new_random_access_file(seg_path).value());

        butil::IOBuf data;
        auto buf = new uint8[seg_info->data_size()];
        data.append_user_data(buf, seg_info->data_size(), [](void* buf) { delete[](uint8*) buf; });

        ASSERT_TRUE(rfile->read_fully(buf, seg_info->data_size()).ok());
        auto st = segment_rowset_writer->flush_segment(*seg_info, data);
        LOG(INFO) << st;
        ASSERT_TRUE(st.ok());
    }

    // check rowset
    {
        RowsetSharedPtr rowset = segment_rowset_writer->build().value();
        ASSERT_EQ(num_rows, rowset->rowset_meta()->num_rows());
        ASSERT_EQ(4, rowset->rowset_meta()->num_segments());

        RowsetReadOptions rs_opts;
        rs_opts.is_primary_keys = false;
        rs_opts.sorted = true;
        rs_opts.version = 0;
        rs_opts.stats = &_stats;
        auto schema = ChunkHelper::convert_schema(tablet_schema);
        auto res = rowset->new_iterator(schema, rs_opts);
        ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);

        const auto& iterator = res.value();
        int count = 0;
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        while (true) {
            chunk->reset();
            auto st = iterator->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_FALSE(!st.ok());
            for (auto i = 0; i < chunk->num_rows(); ++i) {
                EXPECT_EQ(count, chunk->get(i)[0].get_int32());
                EXPECT_EQ(count + 1, chunk->get(i)[1].get_int32());
                EXPECT_EQ(count + 2, chunk->get(i)[2].get_int32());
                ++count;
            }
        }
        EXPECT_EQ(count, num_rows);
    }
}

TEST_F(RowsetTest, SegmentRewriterAutoIncrementTest) {
    std::shared_ptr<TabletSchema> partial_tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_key_pb(3)});

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, partial_tablet_schema, &writer_context);
    writer_context.writer_type = kHorizontal;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    int32_t chunk_size = 3000;
    size_t num_rows = 3000;

    std::vector<std::unique_ptr<SegmentPB>> seg_infos;
    {
        std::vector<uint32_t> column_indexes{0, 1, 2};
        auto schema = ChunkHelper::convert_schema(partial_tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows / chunk_size + 1; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
                cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            seg_infos.emplace_back(std::make_unique<SegmentPB>());
            ASSERT_OK(rowset_writer->flush_chunk(*chunk, seg_infos.back().get()));
        }
    }

    RowsetSharedPtr rowset = rowset_writer->build().value();
    ASSERT_EQ(num_rows, rowset->rowset_meta()->num_rows());
    ASSERT_EQ(2, rowset->rowset_meta()->num_segments());
    rowset->load();

    std::shared_ptr<FileSystem> fs = FileSystemFactory::CreateSharedFromString(rowset->rowset_path()).value();
    std::string file_name = Rowset::segment_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);

    auto partial_segment = *Segment::open(fs, FileInfo{file_name}, 0, partial_tablet_schema);
    ASSERT_EQ(partial_segment->num_rows(), num_rows);

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(3), create_int_value_pb(4)});
    std::vector<uint32_t> read_column_ids{2, 3};
    MutableColumns write_columns(read_column_ids.size());
    for (auto i = 0; i < read_column_ids.size(); ++i) {
        const auto read_column_id = read_column_ids[i];
        auto tablet_column = tablet_schema->column(read_column_id);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        write_columns[i] = column->clone_empty();
        for (auto j = 0; j < num_rows; ++j) {
            write_columns[i]->append_datum(Datum(static_cast<int32_t>(j + read_column_ids[i])));
        }
    }

    AutoIncrementPartialUpdateState auto_increment_partial_update_state;
    auto_increment_partial_update_state.init(rowset.get(), partial_tablet_schema, 2, 0);
    auto_increment_partial_update_state.write_column.reset(std::move(write_columns[0]));
    write_columns.erase(write_columns.begin());
    auto dst_file_name = Rowset::segment_temp_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);

    std::vector<uint32_t> column_ids{3};
    ASSERT_OK(SegmentRewriter::rewrite_auto_increment(file_name, dst_file_name, tablet_schema,
                                                      /*flat_json_config=*/nullptr, auto_increment_partial_update_state,
                                                      column_ids, &write_columns));

    auto segment = *Segment::open(fs, FileInfo{dst_file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);
}

// Regression test for the PK auto-increment partial-update 0-row-segment crash (write side / root cause).
// rewrite_auto_increment must NOT swallow a failed read of the partial segment: the read status used to be
// dropped (only a DCHECK guarded the row count, compiled out in release), leaving read_chunk short and letting
// append_chunk emit a corrupt segment (segment num_rows=0 while value columns=N). The read error must surface.
TEST_F(RowsetTest, SegmentRewriterAutoIncrementReadErrorTest) {
    std::shared_ptr<TabletSchema> partial_tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_key_pb(3)});

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, partial_tablet_schema, &writer_context);
    writer_context.writer_type = kHorizontal;
    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    int32_t chunk_size = 3000;
    size_t num_rows = 3000;
    {
        std::vector<uint32_t> column_indexes{0, 1, 2};
        auto schema = ChunkHelper::convert_schema(partial_tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows / chunk_size + 1; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
                cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            std::unique_ptr<SegmentPB> seg_info = std::make_unique<SegmentPB>();
            ASSERT_OK(rowset_writer->flush_chunk(*chunk, seg_info.get()));
        }
    }
    RowsetSharedPtr rowset = rowset_writer->build().value();
    rowset->load();
    std::string file_name = Rowset::segment_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(3), create_int_value_pb(4)});
    std::vector<uint32_t> read_column_ids{2, 3};
    MutableColumns write_columns(read_column_ids.size());
    for (auto i = 0; i < read_column_ids.size(); ++i) {
        auto tablet_column = tablet_schema->column(read_column_ids[i]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        write_columns[i] = column->clone_empty();
        for (auto j = 0; j < num_rows; ++j) {
            write_columns[i]->append_datum(Datum(static_cast<int32_t>(j + read_column_ids[i])));
        }
    }
    AutoIncrementPartialUpdateState auto_increment_partial_update_state;
    auto_increment_partial_update_state.init(rowset.get(), partial_tablet_schema, 2, 0);
    auto_increment_partial_update_state.write_column.reset(std::move(write_columns[0]));
    write_columns.erase(write_columns.begin());
    auto dst_file_name = Rowset::segment_temp_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);
    std::vector<uint32_t> column_ids{3};

    // Inject a failed read at the partial-segment get_next; rewrite_auto_increment must return the error.
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("SegmentRewriter::rewrite_auto_increment:get_next",
                                          [](void* arg) { *(Status*)arg = Status::Corruption("injected read error"); });
    auto st = SegmentRewriter::rewrite_auto_increment(file_name, dst_file_name, tablet_schema,
                                                      /*flat_json_config=*/nullptr, auto_increment_partial_update_state,
                                                      column_ids, &write_columns);
    SyncPoint::GetInstance()->ClearCallBack("SegmentRewriter::rewrite_auto_increment:get_next");
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_FALSE(st.ok()) << "rewrite_auto_increment must not swallow a partial-segment read error";
    ASSERT_TRUE(st.is_corruption()) << st.to_string();
}

// Covers the row-count guard in rewrite_auto_increment: if get_next succeeds but read_chunk comes back with
// fewer rows than the segment (a short read), the rebuilt row would be malformed, so rewrite must reject it.
TEST_F(RowsetTest, SegmentRewriterAutoIncrementRowCountMismatchTest) {
    std::shared_ptr<TabletSchema> partial_tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_key_pb(3)});

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, partial_tablet_schema, &writer_context);
    writer_context.writer_type = kHorizontal;
    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    int32_t chunk_size = 3000;
    size_t num_rows = 3000;
    {
        std::vector<uint32_t> column_indexes{0, 1, 2};
        auto schema = ChunkHelper::convert_schema(partial_tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows / chunk_size + 1; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
                cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            std::unique_ptr<SegmentPB> seg_info = std::make_unique<SegmentPB>();
            ASSERT_OK(rowset_writer->flush_chunk(*chunk, seg_info.get()));
        }
    }
    RowsetSharedPtr rowset = rowset_writer->build().value();
    rowset->load();
    std::string file_name = Rowset::segment_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(3), create_int_value_pb(4)});
    std::vector<uint32_t> read_column_ids{2, 3};
    MutableColumns write_columns(read_column_ids.size());
    for (auto i = 0; i < read_column_ids.size(); ++i) {
        auto tablet_column = tablet_schema->column(read_column_ids[i]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        write_columns[i] = column->clone_empty();
        for (auto j = 0; j < num_rows; ++j) {
            write_columns[i]->append_datum(Datum(static_cast<int32_t>(j + read_column_ids[i])));
        }
    }
    AutoIncrementPartialUpdateState auto_increment_partial_update_state;
    auto_increment_partial_update_state.init(rowset.get(), partial_tablet_schema, 2, 0);
    auto_increment_partial_update_state.write_column.reset(std::move(write_columns[0]));
    write_columns.erase(write_columns.begin());
    auto dst_file_name = Rowset::segment_temp_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);
    std::vector<uint32_t> column_ids{3};

    // get_next succeeds, but the read comes back short (empty read_chunk); rewrite must reject the row-count mismatch.
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("SegmentRewriter::rewrite_auto_increment:read_chunk",
                                          [](void* arg) { ((Chunk*)arg)->reset(); });
    auto st = SegmentRewriter::rewrite_auto_increment(file_name, dst_file_name, tablet_schema,
                                                      /*flat_json_config=*/nullptr, auto_increment_partial_update_state,
                                                      column_ids, &write_columns);
    SyncPoint::GetInstance()->ClearCallBack("SegmentRewriter::rewrite_auto_increment:read_chunk");
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_FALSE(st.ok()) << "rewrite_auto_increment must reject a short partial-segment read";
    ASSERT_TRUE(st.is_internal_error()) << st.to_string();
    EXPECT_NE(st.to_string().find("segment read inconsistency"), std::string::npos) << st.to_string();
}

TEST_F(RowsetTest, SegmentDeleteWriteTest) {
    auto tablet = create_tablet(12345, 1111);
    int64_t num_rows = 1024;
    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet->tablet_schema(), &writer_context);

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer).ok());

    auto schema = ChunkHelper::convert_schema(tablet->tablet_schema());

    Int64Column deletes;
    std::unique_ptr<SegmentPB> seg_info = std::make_unique<SegmentPB>();
    {
        auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
        auto cols = chunk->columns();
        for (auto i = 0; i < num_rows; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            cols[4]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
            if (i % 2 == 1) {
                deletes.append(i);
            }
        }
        ASSERT_OK(rowset_writer->flush_chunk_with_deletes(*chunk, deletes, seg_info.get()));

        LOG(INFO) << "segment " << seg_info->data_size() << " delete " << seg_info->delete_data_size();
    }

    RowsetSharedPtr rowset = rowset_writer->build().value();
    ASSERT_EQ(num_rows, rowset->rowset_meta()->num_rows());
    ASSERT_EQ(1, rowset->rowset_meta()->num_segments());

    std::unique_ptr<RowsetWriter> segment_rowset_writer;
    writer_context.rowset_path_prefix = config::storage_root_path + "/data/rowset_test_delete";
    ASSERT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &segment_rowset_writer).ok());

    std::shared_ptr<FileSystem> fs = FileSystemFactory::CreateSharedFromString(rowset->rowset_path()).value();

    auto seg_path = rowset->segment_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);
    auto seg_del_path = rowset->segment_del_file_path(rowset->rowset_path(), rowset->rowset_id(), 0);

    auto rfile = std::move(fs->new_random_access_file(seg_path).value());
    auto dfile = std::move(fs->new_random_access_file(seg_del_path).value());

    butil::IOBuf data;
    auto buf = new uint8[seg_info->data_size()];
    ASSERT_TRUE(rfile->read_fully(buf, seg_info->data_size()).ok());
    data.append_user_data(buf, seg_info->data_size(), [](void* buf) { delete[](uint8*) buf; });

    auto del_buf = new uint8[seg_info->delete_data_size()];
    ASSERT_TRUE(dfile->read_fully(del_buf, seg_info->delete_data_size()).ok());
    data.append_user_data(del_buf, seg_info->delete_data_size(), [](void* buf) { delete[](uint8*) buf; });

    auto st = segment_rowset_writer->flush_segment(*seg_info, data);
    LOG(INFO) << st;
    ASSERT_TRUE(st.ok());
}

static std::shared_ptr<TabletSchema> create_gin_tablet_schema(const std::string& imp_lib) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(1024);
    schema_pb.set_next_column_unique_id(3);

    ColumnPB* k1 = schema_pb.add_column();
    k1->set_unique_id(1);
    k1->set_name("k1");
    k1->set_type("INT");
    k1->set_is_key(true);
    k1->set_length(4);
    k1->set_index_length(4);
    k1->set_is_nullable(false);

    ColumnPB* v1 = schema_pb.add_column();
    v1->set_unique_id(2);
    v1->set_name("v1");
    v1->set_type("VARCHAR");
    v1->set_is_key(false);
    v1->set_length(64);
    v1->set_is_nullable(false);

    TabletIndexPB* index_pb = schema_pb.add_table_indices();
    index_pb->set_index_id(100);
    index_pb->set_index_name("gin_v1");
    index_pb->set_index_type(GIN);
    index_pb->add_col_unique_id(2);
    index_pb->set_index_properties(R"({"common_properties":{")" + INVERTED_IMP_KEY + R"(":")" + imp_lib + R"("}})");

    return std::make_shared<TabletSchema>(schema_pb);
}

static RowsetSharedPtr create_indexed_rowset(const TabletSchemaCSPtr& schema, const std::string& dir,
                                             const RowsetId& rowset_id, int num_segments = 1) {
    RowsetMetaPB rowset_meta_pb;
    rowset_meta_pb.set_rowset_id(rowset_id.to_string());
    rowset_meta_pb.set_tablet_id(12345);
    rowset_meta_pb.set_tablet_schema_hash(1111);
    rowset_meta_pb.set_partition_id(1);
    rowset_meta_pb.set_rowset_type(BETA_ROWSET);
    rowset_meta_pb.set_rowset_state(VISIBLE);
    rowset_meta_pb.set_start_version(2);
    rowset_meta_pb.set_end_version(2);
    rowset_meta_pb.set_num_rows(1);
    rowset_meta_pb.set_num_segments(num_segments);
    rowset_meta_pb.set_total_disk_size(1);
    rowset_meta_pb.set_data_disk_size(1);
    rowset_meta_pb.set_index_disk_size(0);
    rowset_meta_pb.set_empty(false);
    rowset_meta_pb.set_creation_time(time(nullptr));

    auto rowset_meta = std::make_shared<RowsetMeta>(rowset_meta_pb);
    return Rowset::create(schema, dir, rowset_meta, nullptr);
}

static void create_dummy_segment_file(const std::string& dir, const RowsetId& rowset_id, int segment_id = 0) {
    ASSIGN_OR_ABORT(auto wfile,
                    FileSystem::Default()->new_writable_file(Rowset::segment_file_path(dir, rowset_id, segment_id)));
    ASSERT_OK(wfile->append("dummy segment"));
    ASSERT_OK(wfile->close());
}

// Builtin GIN lives inside the segment file, so there is no standalone .ivt directory to relocate.
TEST_F(RowsetTest, link_files_to_skips_builtin_gin_index) {
    auto schema = create_gin_tablet_schema(TYPE_BUILTIN);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/link_builtin_gin";
    ASSERT_TRUE(fs::create_directories(dst_dir).ok());

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    RowsetId new_rowset_id = StorageEngine::instance()->next_rowset_id();
    ASSERT_OK(rowset->link_files_to(dst_dir, new_rowset_id));
    ASSERT_TRUE(fs::path_exist(Rowset::segment_file_path(dst_dir, new_rowset_id, 0)));
}

// CLucene keeps a standalone directory, so a missing one must still be reported.
TEST_F(RowsetTest, link_files_to_reports_missing_clucene_gin_index) {
    auto schema = create_gin_tablet_schema(TYPE_CLUCENE);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/link_clucene_gin";
    ASSERT_TRUE(fs::create_directories(dst_dir).ok());

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    RowsetId new_rowset_id = StorageEngine::instance()->next_rowset_id();
    auto st = rowset->link_files_to(dst_dir, new_rowset_id);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_not_found()) << st.to_string();
}

TEST_F(RowsetTest, copy_files_to_skips_builtin_gin_index) {
    auto schema = create_gin_tablet_schema(TYPE_BUILTIN);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_builtin_gin";
    ASSERT_TRUE(fs::create_directories(dst_dir).ok());

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_TRUE(res.ok()) << res.status().to_string();
    ASSERT_TRUE(fs::path_exist(Rowset::segment_file_path(dst_dir, rowset_id, 0)));
}

TEST_F(RowsetTest, copy_files_to_reports_missing_clucene_gin_index) {
    auto schema = create_gin_tablet_schema(TYPE_CLUCENE);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_clucene_gin";
    ASSERT_TRUE(fs::create_directories(dst_dir).ok());

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_not_found()) << res.status().to_string();
}

TEST_F(RowsetTest, copy_files_to_reports_existing_index_path) {
    auto schema = create_gin_tablet_schema(TYPE_CLUCENE);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_existing_gin";
    ASSERT_TRUE(fs::create_directories(dst_dir).ok());

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    std::string dst_index_path = IndexDescriptor::inverted_index_file_path(dst_dir, rowset_id.to_string(), 0, 100);
    ASSERT_TRUE(fs::create_directories(dst_index_path).ok());

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_already_exist()) << res.status().to_string();
    std::string err = res.status().to_string();
    ASSERT_TRUE(err.find(dst_index_path) != std::string::npos) << err;
}

TEST_F(RowsetTest, remove_skips_builtin_gin_index) {
    auto schema = create_gin_tablet_schema(TYPE_BUILTIN);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    ASSERT_OK(rowset->remove());
    ASSERT_FALSE(fs::path_exist(Rowset::segment_file_path(src_dir, rowset_id, 0)));
}

// remove() tolerates a missing CLucene directory: merge_status filters is_not_found.
TEST_F(RowsetTest, remove_tolerates_missing_clucene_gin_index) {
    auto schema = create_gin_tablet_schema(TYPE_CLUCENE);
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";

    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(schema, src_dir, rowset_id);

    ASSERT_OK(rowset->remove());
    ASSERT_FALSE(fs::path_exist(Rowset::segment_file_path(src_dir, rowset_id, 0)));
}

TEST_F(RowsetTest, horizontal_writer_dtor_skips_builtin_gin_index) {
    auto tablet_schema = create_gin_tablet_schema(TYPE_BUILTIN);

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.writer_type = kHorizontal;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_OK(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer));

    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(schema, config::vector_chunk_size);
    auto cols = chunk->columns();
    cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
    cols[1]->as_mutable_ptr()->append_datum(Datum(Slice("apple")));
    ASSERT_OK(rowset_writer->add_chunk(*chunk));
    ASSERT_OK(rowset_writer->flush());

    std::string segment_path =
            Rowset::segment_file_path(writer_context.rowset_path_prefix, writer_context.rowset_id, 0);
    ASSERT_TRUE(fs::path_exist(segment_path));

    // Destroying an unbuilt writer runs the garbage cleanup path, which must skip the
    // builtin GIN index directory handling.
    rowset_writer.reset();
    ASSERT_FALSE(fs::path_exist(segment_path));
}

TEST_F(RowsetTest, vertical_writer_dtor_skips_builtin_gin_index) {
    auto tablet_schema = create_gin_tablet_schema(TYPE_BUILTIN);

    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.writer_type = kVertical;
    writer_context.max_rows_per_segment = 4096;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_OK(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer));

    {
        std::vector<uint32_t> column_indexes{0};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, 16);
        chunk->columns()[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(1)));
        ASSERT_OK(rowset_writer->add_columns(*chunk, column_indexes, true));
        ASSERT_OK(rowset_writer->flush_columns());
    }

    std::string segment_path =
            Rowset::segment_file_path(writer_context.rowset_path_prefix, writer_context.rowset_id, 0);
    ASSERT_TRUE(fs::path_exist(segment_path));

    rowset_writer.reset();
    ASSERT_FALSE(fs::path_exist(segment_path));
}

namespace {

constexpr int64_t kVectorIndexId = 100;

// id(BIGINT key) + v(ARRAY<FLOAT>) with an HNSW vector index on v. The index is a standalone
// .vi file next to the segment, not part of the segment file.
std::shared_ptr<TabletSchema> create_vector_index_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(1024);
    schema_pb.set_next_column_unique_id(3);

    auto* col0 = schema_pb.add_column();
    col0->set_unique_id(0);
    col0->set_name("id");
    col0->set_type("BIGINT");
    col0->set_is_key(true);
    col0->set_is_nullable(false);
    col0->set_length(8);
    col0->set_index_length(8);
    col0->set_aggregation("NONE");

    auto* col1 = schema_pb.add_column();
    col1->set_unique_id(1);
    col1->set_name("v");
    col1->set_type("ARRAY");
    col1->set_is_key(false);
    col1->set_is_nullable(false);
    col1->set_length(24);
    col1->set_aggregation("NONE");
    auto* child = col1->add_children_columns();
    child->set_unique_id(2);
    child->set_name("element");
    child->set_type("FLOAT");
    child->set_is_key(false);
    child->set_is_nullable(true);
    child->set_length(4);
    child->set_aggregation("NONE");

    auto* idx = schema_pb.add_table_indices();
    idx->set_index_id(kVectorIndexId);
    idx->set_index_name("idx_v");
    idx->set_index_type(IndexType::VECTOR);
    idx->add_col_unique_id(1);
    idx->set_index_properties(
            R"({"common_properties":{"index_type":"hnsw","dim":"3","metric_type":"l2_distance","is_vector_normed":"false"},"index_properties":{"efconstruction":"40","m":"16"},"search_properties":{"efsearch":"40"}})");

    return TabletSchema::create(schema_pb);
}

void append_vector_rows(Chunk* chunk, const std::vector<uint32_t>& column_indexes, size_t num_rows) {
    for (size_t i = 0; i < num_rows; ++i) {
        size_t c = 0;
        for (uint32_t column_index : column_indexes) {
            if (column_index == 0) {
                chunk->columns()[c]->as_mutable_ptr()->append_datum(Datum(static_cast<int64_t>(i)));
            } else {
                DatumArray arr{Datum(static_cast<float>(i)), Datum(static_cast<float>(i + 1)),
                               Datum(static_cast<float>(i + 2))};
                chunk->columns()[c]->as_mutable_ptr()->append_datum(Datum(arr));
            }
            ++c;
        }
    }
}

// data_disk_size must be the column-data bytes of the segment files: the standalone .vi bytes
// are part of index_disk_size, but subtracting them from the segment file size as well drives
// data_disk_size below zero as soon as the .vi outweighs the data (small vectors + HNSW graph).
// The negative value then wraps through size_t in compaction statistics, produces negative
// compaction scores and finally a SIGFPE in CompactionUtils::get_segment_max_rows.
void check_vector_index_rowset_sizes(const RowsetSharedPtr& rowset, const RowsetWriterContext& ctx,
                                     int64_t expected_num_rows) {
    const auto& meta = rowset->rowset_meta();
    ASSERT_EQ(expected_num_rows, meta->num_rows());
    ASSERT_GE(meta->num_segments(), 1);

    int64_t segment_file_bytes = 0;
    int64_t standalone_index_bytes = 0;
    for (int64_t seg = 0; seg < meta->num_segments(); ++seg) {
        std::string segment_path = Rowset::segment_file_path(ctx.rowset_path_prefix, ctx.rowset_id, seg);
        ASSIGN_OR_ABORT(auto seg_size, FileSystem::Default()->get_file_size(segment_path));
        segment_file_bytes += static_cast<int64_t>(seg_size);

        std::string vi_path = IndexDescriptor::vector_index_file_path(ctx.rowset_path_prefix, ctx.rowset_id.to_string(),
                                                                      seg, kVectorIndexId);
        ASSERT_TRUE(fs::path_exist(vi_path)) << vi_path;
        ASSIGN_OR_ABORT(auto vi_size, FileSystem::Default()->get_file_size(vi_path));
        ASSERT_GT(vi_size, 0);
        standalone_index_bytes += static_cast<int64_t>(vi_size);
    }

    const int64_t data = static_cast<int64_t>(meta->data_disk_size());
    const int64_t index = static_cast<int64_t>(meta->index_disk_size());
    const int64_t total = static_cast<int64_t>(meta->total_disk_size());
    const int64_t standalone = meta->standalone_index_size();
    ASSERT_GT(data, 0) << "data=" << data << " index=" << index << " total=" << total;
    ASSERT_GE(index, standalone_index_bytes);
    ASSERT_EQ(total, data + index);
    // The persisted standalone_index_size must equal the on-disk .vi bytes, so a consumer that
    // starts from the segment file size (e.g. the primary-key apply path) can recover the
    // embedded-only index bytes.
    ASSERT_EQ(standalone, standalone_index_bytes);
    // column data + embedded index == segment file bytes; the .vi is outside the segment files.
    ASSERT_EQ(segment_file_bytes, data + (index - standalone));
}

} // namespace

TEST_F(RowsetTest, copy_files_to_copies_vector_indexes) {
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_vector_indexes";
    ASSERT_OK(fs::create_directories(dst_dir));
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    auto rowset = create_indexed_rowset(create_vector_index_tablet_schema(), src_dir, rowset_id, 3);
    const std::string index_data("vector\0index", 12);
    for (int i = 0; i < 3; ++i) {
        create_dummy_segment_file(src_dir, rowset_id, i);
        // The middle segment has no .vi file because its index build was skipped.
        if (i == 1) continue;
        auto src_index_path =
                IndexDescriptor::vector_index_file_path(src_dir, rowset_id.to_string(), i, kVectorIndexId);
        ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_writable_file(src_index_path));
        ASSERT_OK(file->append(index_data));
        ASSERT_OK(file->close());
    }

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_TRUE(res.ok()) << res.status();
    // Three 13-byte segments and two 12-byte vector index files.
    ASSERT_EQ(63, res.value());
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(fs::path_exist(Rowset::segment_file_path(dst_dir, rowset_id, i)));
        auto dst_index_path =
                IndexDescriptor::vector_index_file_path(dst_dir, rowset_id.to_string(), i, kVectorIndexId);
        if (i == 1) {
            ASSERT_FALSE(fs::path_exist(dst_index_path));
            continue;
        }
        ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(dst_index_path));
        ASSIGN_OR_ABORT(auto contents, file->read_all());
        ASSERT_EQ(index_data, contents);
    }
}

TEST_F(RowsetTest, copy_files_to_skips_missing_vector_index) {
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_missing_vector_index";
    ASSERT_OK(fs::create_directories(dst_dir));
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(create_vector_index_tablet_schema(), src_dir, rowset_id);

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_TRUE(res.ok()) << res.status();
    ASSERT_EQ(13, res.value());
    ASSERT_TRUE(fs::path_exist(Rowset::segment_file_path(dst_dir, rowset_id, 0)));
    ASSERT_FALSE(
            fs::path_exist(IndexDescriptor::vector_index_file_path(dst_dir, rowset_id.to_string(), 0, kVectorIndexId)));
}

TEST_F(RowsetTest, copy_files_to_reports_existing_vector_index) {
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_existing_vector_index";
    ASSERT_OK(fs::create_directories(dst_dir));
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(create_vector_index_tablet_schema(), src_dir, rowset_id);
    for (const auto& dir : {src_dir, dst_dir}) {
        auto index_path = IndexDescriptor::vector_index_file_path(dir, rowset_id.to_string(), 0, kVectorIndexId);
        ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_writable_file(index_path));
        ASSERT_OK(file->append(dir == src_dir ? "source" : "existing"));
        ASSERT_OK(file->close());
    }

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_already_exist()) << res.status();
    auto dst_index_path = IndexDescriptor::vector_index_file_path(dst_dir, rowset_id.to_string(), 0, kVectorIndexId);
    ASSERT_NE(std::string::npos, res.status().to_string().find(dst_index_path));
    ASSIGN_OR_ABORT(auto file, FileSystem::Default()->new_random_access_file(dst_index_path));
    ASSIGN_OR_ABORT(auto contents, file->read_all());
    ASSERT_EQ("existing", contents);
}

TEST_F(RowsetTest, copy_files_to_reports_vector_index_path_error) {
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_vector_index_path_error";
    ASSERT_OK(fs::create_directories(dst_dir));
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(create_vector_index_tablet_schema(), src_dir, rowset_id);
    auto src_index_path = IndexDescriptor::vector_index_file_path(src_dir, rowset_id.to_string(), 0, kVectorIndexId);
    // A symlink loop produces a real I/O error rather than a missing optional index.
    std::filesystem::create_symlink(src_index_path, src_index_path);
    // Recursive fixture cleanup follows symlinks, so unlink this one before TearDown.
    DeferOp cleanup_link([&] { (void)FileSystem::Default()->delete_file(src_index_path); });

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_FALSE(res.ok());
    // The POSIX filesystem reports ELOOP as InternalError; preserve that status.
    ASSERT_TRUE(res.status().is_internal_error()) << res.status();
    ASSERT_NE(std::string::npos, res.status().to_string().find(src_index_path));
}

TEST_F(RowsetTest, copy_files_to_reports_vector_index_copy_error) {
    const std::string src_dir = config::storage_root_path + "/data/rowset_test";
    const std::string dst_dir = config::storage_root_path + "/data/copy_vector_index_copy_error";
    ASSERT_OK(fs::create_directories(dst_dir));
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    create_dummy_segment_file(src_dir, rowset_id);
    auto rowset = create_indexed_rowset(create_vector_index_tablet_schema(), src_dir, rowset_id);
    auto src_index_path = IndexDescriptor::vector_index_file_path(src_dir, rowset_id.to_string(), 0, kVectorIndexId);
    // The path exists, but reading a directory as an index file must fail.
    ASSERT_OK(fs::create_directories(src_index_path));

    auto res = rowset->copy_files_to(dst_dir);
    ASSERT_FALSE(res.ok());
    ASSERT_FALSE(res.status().is_not_found()) << res.status();
    ASSERT_NE(std::string::npos, res.status().to_string().find(src_index_path));
    auto dst_index_path = IndexDescriptor::vector_index_file_path(dst_dir, rowset_id.to_string(), 0, kVectorIndexId);
    ASSERT_NE(std::string::npos, res.status().to_string().find(dst_index_path));
}

TEST_F(RowsetTest, horizontal_writer_standalone_vector_index_not_subtracted_from_data_size) {
    const int32_t saved_threshold = config::config_vector_index_default_build_threshold;
    config::config_vector_index_default_build_threshold = 1;
    DeferOp restore([&] { config::config_vector_index_default_build_threshold = saved_threshold; });

    auto tablet_schema = create_vector_index_tablet_schema();
    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.writer_type = kHorizontal;
    writer_context.max_rows_per_segment = 4096;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_OK(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer));

    const size_t num_rows = 64;
    std::vector<uint32_t> column_indexes{0, 1};
    auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
    auto chunk = ChunkFactory::new_chunk(schema, num_rows);
    append_vector_rows(chunk.get(), column_indexes, num_rows);
    ASSERT_OK(rowset_writer->add_chunk(*chunk));
    ASSERT_OK(rowset_writer->flush());

    RowsetSharedPtr rowset = rowset_writer->build().value();
    check_vector_index_rowset_sizes(rowset, writer_context, num_rows);
}

TEST_F(RowsetTest, vertical_writer_standalone_vector_index_not_subtracted_from_data_size) {
    const int32_t saved_threshold = config::config_vector_index_default_build_threshold;
    config::config_vector_index_default_build_threshold = 1;
    DeferOp restore([&] { config::config_vector_index_default_build_threshold = saved_threshold; });

    auto tablet_schema = create_vector_index_tablet_schema();
    RowsetWriterContext writer_context;
    create_rowset_writer_context(12345, tablet_schema, &writer_context);
    writer_context.rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.writer_type = kVertical;
    writer_context.max_rows_per_segment = 4096;

    std::unique_ptr<RowsetWriter> rowset_writer;
    ASSERT_OK(RowsetFactory::create_rowset_writer(writer_context, &rowset_writer));

    const size_t num_rows = 64;
    {
        std::vector<uint32_t> column_indexes{0};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, num_rows);
        append_vector_rows(chunk.get(), column_indexes, num_rows);
        ASSERT_OK(rowset_writer->add_columns(*chunk, column_indexes, true));
        ASSERT_OK(rowset_writer->flush_columns());
    }
    {
        std::vector<uint32_t> column_indexes{1};
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, num_rows);
        append_vector_rows(chunk.get(), column_indexes, num_rows);
        ASSERT_OK(rowset_writer->add_columns(*chunk, column_indexes, false));
        ASSERT_OK(rowset_writer->flush_columns());
    }
    ASSERT_OK(rowset_writer->final_flush());

    RowsetSharedPtr rowset = rowset_writer->build().value();
    check_vector_index_rowset_sizes(rowset, writer_context, num_rows);
}
} // namespace starrocks
